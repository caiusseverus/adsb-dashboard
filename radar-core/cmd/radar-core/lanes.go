package main

import (
	"log/slog"
	"math"
	"time"

	"github.com/caiusseverus/adsb-dashboard/radar-core/burst"
	"github.com/caiusseverus/adsb-dashboard/radar-core/frame"
	"github.com/caiusseverus/adsb-dashboard/radar-core/iid"
	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

// Per-radar sync, stage 2: lanes in shadow. A code's state follows the radar
// its base period belongs to (the main lane). Every other confirmed radar on
// the code from the backend's radar list gets a lane: its own sync state and
// frame accumulator, started from that radar's period and place, and fed the
// bursts pulse sorting gives to that radar. Lanes send nothing yet; each is
// logged once a minute so that its sync can be compared with the main lane's.

// laneLogInterval is how often each lane's sync is logged.
const laneLogInterval = time.Minute

type radarLane struct {
	iid    uint8
	radar  listedRadar
	state  *iid.IIDState
	acc    *frame.Accumulator
	origin iid.BeamOrigin
	bursts uint64 // fed to the lane
	frames uint64 // frames its accumulator closed
}

// mainRadar is the index of the listed radar whose period the code's base
// period matches, nearest within 1 %, or -1.
func mainRadar(radars []listedRadar, basePeriodS float64) int {
	main, nearest := -1, 0.01
	if basePeriodS <= 0 {
		return -1
	}
	for i, radar := range radars {
		if off := math.Abs(radar.periodS/basePeriodS - 1); off <= nearest {
			main, nearest = i, off
		}
	}
	return main
}

// reconcileLanes gives each listed radar but the main one a lane, and drops
// lanes for radars no longer listed or now followed by the code itself. A lane
// whose radar moves 1 km or more gets the new place and loses its phase, as
// the main lane does. The caller holds burstMu.
func (e *engine) reconcileLanes(iidNum uint8) {
	e.mapMu.RLock()
	s := e.states[iidNum]
	e.mapMu.RUnlock()
	base := 0.0
	if s != nil {
		base = s.BasePeriodSnapshot()
	}
	radars := e.radarLists[iidNum]
	main := mainRadar(radars, base)
	existing := map[int64]*radarLane{}
	for _, lane := range e.lanes[iidNum] {
		existing[lane.radar.id] = lane
	}
	var kept []*radarLane
	for i, radar := range radars {
		if i == main {
			continue
		}
		lane := existing[radar.id]
		delete(existing, radar.id)
		if lane == nil {
			lane = e.newLane(iidNum, radar)
			slog.Info("radar-core: lane opened", "iid", iidNum, "radar", radar.id, "period_s", radar.periodS)
		} else if distanceM(lane.radar.lat, lane.radar.lon, radar.lat, radar.lon) >= fitOriginMoveM {
			e.fitOriginSeq++
			lane.origin = iid.BeamOrigin{Lat: radar.lat, Lon: radar.lon, Generation: fitOriginGenerationBit | e.fitOriginSeq}
		}
		lane.radar = radar
		kept = append(kept, lane)
	}
	for _, lane := range existing {
		delete(e.laneStates, lane.state)
		slog.Info("radar-core: lane closed", "iid", iidNum, "radar", lane.radar.id)
	}
	if len(kept) == 0 {
		delete(e.lanes, iidNum)
		return
	}
	e.lanes[iidNum] = kept
}

func (e *engine) newLane(iidNum uint8, radar listedRadar) *radarLane {
	state := iid.NewIIDState(iidNum)
	state.SetBasePeriod(radar.periodS)
	acc := frame.New(iidNum, e.writer, e.positions)
	acc.SetFrameReadyOutputEnabled(false)
	e.fitOriginSeq++
	lane := &radarLane{
		iid: iidNum, radar: radar, state: state, acc: acc,
		origin: iid.BeamOrigin{Lat: radar.lat, Lon: radar.lon, Generation: fitOriginGenerationBit | e.fitOriginSeq},
	}
	acc.OnFrameEmitted = func(*protocol.FrameReady) { lane.frames++ }
	e.laneStates[state] = lane
	return lane
}

// laneFor is the lane of the radar nearest in period to periodS, within 1 %.
// The caller holds burstMu.
func (e *engine) laneFor(iidNum uint8, periodS float64) *radarLane {
	var chosen *radarLane
	nearest := 0.01
	for _, lane := range e.lanes[iidNum] {
		if off := math.Abs(lane.radar.periodS/periodS - 1); off <= nearest {
			chosen, nearest = lane, off
		}
	}
	return chosen
}

// feedLane runs a burst sorted to another radar through that radar's lane, as
// processFiredBursts runs the code's own bursts, without sending anything.
// The caller holds burstMu.
func (e *engine) feedLane(iidNum uint8, periodS float64, f *burst.FiredBurst, activeAircraft int) {
	lane := e.laneFor(iidNum, periodS)
	if lane == nil {
		return
	}
	lane.bursts++
	s := lane.state
	s.AddBurst(f.ICAO, f.CentroidUS, f.NReplies, activeAircraft)
	ctx := e.buildBurstContext(s, f, activeAircraft)
	e.maybeObserveDF11Verification(s, f, &ctx)
	e.maybeUpdateSync(s, f, &ctx, lane.acc)
	e.maybeObserveRefinementResidual(s, f, &ctx)
	lane.acc.OnBurstContext(f.ICAO, f.CentroidUS, f.NReplies, f.SignalDBFS, s.FrameStateSnapshot(f.ICAO), ctx.position, nil)
}

// emitIfMain sends a state only if it is a code's own, not a lane's. The
// caller holds burstMu.
func (e *engine) emitIfMain(s *iid.IIDState) {
	if _, lane := e.laneStates[s]; lane {
		return
	}
	e.emitIIDState(s.IID, s, uint16(minInt(s.BurstRecordCount(), 65535)))
}

// analyseLanes is analyseAllIIDs for the lanes, without sending: it updates
// each lane's rotation model and reference aircraft, and logs every lane's
// sync once a minute.
func (e *engine) analyseLanes(now time.Time) {
	e.burstMu.Lock()
	for iidNum := range e.radarLists {
		e.reconcileLanes(iidNum)
	}
	for iidNum := range e.lanes {
		if _, listed := e.radarLists[iidNum]; !listed {
			e.reconcileLanes(iidNum)
		}
	}
	var lanes []*radarLane
	mains := map[uint8]*iid.IIDState{}
	for iidNum, list := range e.lanes {
		lanes = append(lanes, list...)
		e.mapMu.RLock()
		mains[iidNum] = e.states[iidNum]
		e.mapMu.RUnlock()
	}
	logNow := now.Sub(e.lanesLogged) >= laneLogInterval
	if logNow {
		e.lanesLogged = now
	}
	e.burstMu.Unlock()

	for _, lane := range lanes {
		s := lane.state
		records := s.TakeIfDirty()
		s.ExpireVerifiedPhase(float64(now.UnixNano()) / 1e9)
		if records != nil {
			s.ApplyRotation(iid.AnalyseBurstRecords(records))
			s.RefreshReference(records, records[len(records)-1].CentroidUS, e.positions)
		}
		if logNow {
			e.logLane(now, laneSync(lane.state, lane.iid, lane.radar.id, lane.radar.periodS, lane.bursts, lane.frames))
		}
	}
	if logNow {
		// The code's own sync beside its lanes, for comparison.
		for iidNum, s := range mains {
			if s != nil {
				e.logLane(now, laneSync(s, iidNum, 0, 0, 0, 0))
			}
		}
	}
}

// laneRecord is one lane's sync, logged once a minute. Radar 0 is the code's
// own sync, the main lane.
type laneRecord struct {
	Kind           string   `json:"kind"`
	TS             float64  `json:"ts"`
	IID            uint8    `json:"iid"`
	Radar          int64    `json:"radar"`
	ListedPeriodS  float64  `json:"listed_period_s,omitempty"`
	Bursts         uint64   `json:"bursts,omitempty"` // fed to a lane since it opened
	Records        int      `json:"records"`          // bursts the state holds now
	Frames         uint64   `json:"frames"`
	Sync           bool     `json:"sync"`
	Usable         bool     `json:"usable"`
	Holdover       bool     `json:"holdover"`
	Quality        float32  `json:"quality"`
	SyncFrames     uint16   `json:"sync_frames"`
	RejectedFrames uint16   `json:"rejected_frames"`
	RefICAO        *uint32  `json:"ref_icao,omitempty"`
	SyncPeriodS    *float64 `json:"sync_period_s,omitempty"`
	JitterDeg      *float32 `json:"jitter_deg,omitempty"`
	ResidualEMA    *float32 `json:"residual_ema,omitempty"`
}

func laneSync(s *iid.IIDState, iidNum uint8, radar int64, listedPeriodS float64, bursts, frames uint64) laneRecord {
	present, usable, periodS, _, _, jitter, residual, _, nFrames, nRejected, holdover := s.SyncProtocolSnapshot()
	quality, ref := s.SyncSnapshot()
	return laneRecord{
		Kind: "lane", IID: iidNum, Radar: radar, ListedPeriodS: listedPeriodS, Bursts: bursts, Records: s.BurstRecordCount(), Frames: frames,
		Sync: present, Usable: usable, Holdover: holdover, Quality: quality, SyncFrames: nFrames, RejectedFrames: nRejected,
		RefICAO: ref, SyncPeriodS: periodS, JitterDeg: jitter, ResidualEMA: residual,
	}
}

// logLane writes a lane's sync to the site-fit log if there is one, else to
// the worker's own log.
func (e *engine) logLane(now time.Time, record laneRecord) {
	record.TS = float64(now.UnixNano()) / 1e9
	if e.siteFamilies != nil && e.siteFamilies.path != "" {
		if err := e.siteFamilies.log(record); err == nil {
			return
		}
	}
	slog.Info("radar-core: lane sync", "iid", record.IID, "radar", record.Radar, "sync", record.Sync,
		"usable", record.Usable, "bursts", record.Bursts, "sync_frames", record.SyncFrames)
}
