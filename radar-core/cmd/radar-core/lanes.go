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

// Per-radar sync: lanes. A code's state follows the radar
// its base period belongs to (the main lane). Every other confirmed radar on
// the code from the backend's radar list gets a lane: its own sync state and
// frame accumulator, started from that radar's period and place, and fed the
// bursts pulse sorting or its phase gate gives to that radar. Each followed
// radar's sync, the main one's included, goes to the backend as RADAR_SYNC on
// every analysis; nothing else a lane does is sent. Lanes are also logged once
// a minute so that their sync can be compared with the main lane's.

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
	gated  uint64 // of bursts, claimed by the lane's phase gate
	seeded uint64 // of bursts, given to it unsynced because the code's own radar ruled them out
}

// laneGateDeg is how far from a synced radar's predicted beam a burst may be
// and still be that radar's.
const laneGateDeg = 10.0

// mainRadar is the index of the listed radar the code's own state follows:
// the one the backend marks as the code's timing radar, if the code's base
// period matches it within 1 %; else -1, and every listed radar has a lane.
// The backend marks none when two radars on the code are too close in period
// to tell apart; the code then measures from its own pin, if that pin marks a
// radar of its period, else it has no beam origin.
func mainRadar(radars []listedRadar, basePeriodS float64) int {
	if basePeriodS <= 0 {
		return -1
	}
	for i, radar := range radars {
		if radar.timing && math.Abs(radar.periodS/basePeriodS-1) <= 0.01 {
			return i
		}
	}
	return -1
}

// reconcileLanes gives each listed radar but the main one a lane, and drops
// lanes for radars no longer listed or now followed by the code itself. A lane
// whose radar moves 1 km or more gets the new place and loses its phase, as
// the main lane does. The caller holds burstMu.
func (e *engine) reconcileLanes(iidNum uint8) {
	defer e.reconcileEqualLanes(iidNum)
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
	if lane := e.laneFor(iidNum, periodS); lane != nil {
		e.feedLaneBurst(lane, f, activeAircraft)
	}
}

func (e *engine) feedLaneBurst(lane *radarLane, f *burst.FiredBurst, activeAircraft int) {
	lane.bursts++
	s := lane.state
	s.AddBurst(f.ICAO, f.CentroidUS, f.NReplies, activeAircraft)
	ctx := e.buildBurstContext(s, f, activeAircraft)
	e.maybeObserveDF11Verification(s, f, &ctx)
	e.maybeUpdateSync(s, f, &ctx, lane.acc)
	e.maybeObserveRefinementResidual(s, f, &ctx)
	lane.acc.OnBurstContext(f.ICAO, f.CentroidUS, f.NReplies, f.SignalDBFS, s.FrameStateSnapshot(f.ICAO), ctx.position, nil)
}

// beamOffDeg is how far an aircraft at bearingDeg from a state's radar is from
// where that radar's beam pointed at arrivalUS; infinite without usable sync.
func beamOffDeg(s *iid.IIDState, bearingDeg, arrivalUS float64) float64 {
	periodS, epochUS, offsetDeg, _, ok := s.BeamPhase()
	if !ok {
		return math.Inf(1)
	}
	predicted := offsetDeg + 360*(arrivalUS-epochUS)/(periodS*1e6)
	return math.Abs(math.Remainder(bearingDeg-predicted, 360))
}

// laneMaxRejectShare is the largest recent share of frames a lane's sync may
// reject as outliers and still be used.
const laneMaxRejectShare = 0.7

// laneUsable says whether a lane's sync is good enough to use: usable, tight
// (the frames it accepted miss by no more than the limit on average), and not
// rejecting most of its frames. A lane that rejects most of them has lost its
// radar: the frames it accepts are ones that fell inside the outlier limit by
// chance. A lane not usable goes on being seeded.
func laneUsable(s *iid.IIDState) bool {
	return laneUnusableReason(s) == ""
}

// laneRejectsMost is laneUnusableReason's answer for a sync rejecting more
// than laneMaxRejectShare of its recent frames.
const laneRejectsMost = "rejects_most_frames"

// laneUnusableReason is why a lane's sync is not good enough to use, or "" if
// it is: the sync's own reason (iid.SyncUnusableReason), else laneRejectsMost.
func laneUnusableReason(s *iid.IIDState) string {
	if reason := s.SyncUnusableReason(); reason != "" {
		return reason
	}
	if share, ok := s.RejectShare(); !ok || share > laneMaxRejectShare {
		return laneRejectsMost
	}
	return ""
}

// gateBurst is the phase gate, for a burst pulse sorting could not place,
// which the code's own state has taken as today. If exactly one synced lane
// predicts its beam on the aircraft, and the code's own radar does not, that
// lane gets the burst too. If none
// does and the code's own synced radar rules it out, every lane not yet
// synced gets it, so that a lane pulse sorting cannot feed can still start.
// So does every burst while the code's own radar has no phase at all: a code
// whose own period follows none of its radars never gets one, and its lanes
// were then fed nothing (75-1 and 78-1 got no burst in 130 minutes on dev,
// 2026-12-13). Sends nothing. The caller holds burstMu.
func (e *engine) gateBurst(s *iid.IIDState, f *burst.FiredBurst, ctx *burstContext, activeAircraft int) {
	lanes := e.lanes[s.IID]
	if len(lanes) == 0 || !ctx.position.Present || !ctx.position.Fresh {
		return
	}
	var claimed, unsynced []*radarLane
	for _, lane := range lanes {
		off := math.Inf(1)
		if laneUsable(lane.state) {
			bearing := bearingDeg(lane.origin.Lat, lane.origin.Lon, ctx.position.Lat, ctx.position.Lon)
			off = beamOffDeg(lane.state, bearing, f.CentroidUS)
		}
		switch {
		case off <= laneGateDeg:
			claimed = append(claimed, lane)
		case math.IsInf(off, 1):
			unsynced = append(unsynced, lane)
		}
	}
	// The code's own radar is asked even when too loose to be reported
	// synced: where a second radar's bursts reach its sync they loosen it, and
	// its phase is still the best guess at which bursts are not its own.
	mainOff := math.Inf(1)
	if ctx.bearingPresent {
		mainOff = beamOffDeg(s, ctx.bearingDeg, f.CentroidUS)
	}
	if mainOff <= laneGateDeg {
		return // the code's own radar could have lit it too
	}
	if len(claimed) == 1 {
		claimed[0].gated++
		e.feedLaneBurst(claimed[0], f, activeAircraft)
		return
	}
	if len(claimed) > 0 {
		return
	}
	if math.IsInf(mainOff, 1) {
		if _, _, _, _, phased := s.BeamPhase(); phased {
			return // placed nowhere, but the code's own radar may have lit it
		}
	}
	for _, lane := range unsynced {
		lane.seeded++
		e.feedLaneBurst(lane, f, activeAircraft)
	}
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
	// Each listed code's own state, by the id of the radar it follows.
	type mainRadarState struct {
		state *iid.IIDState
		id    int64
	}
	var followed []mainRadarState
	e.mapMu.RLock()
	for iidNum, radars := range e.radarLists {
		if s := e.states[iidNum]; s != nil {
			if i := mainRadar(radars, s.BasePeriodSnapshot()); i >= 0 {
				followed = append(followed, mainRadarState{s, radars[i].id})
			}
		}
	}
	e.mapMu.RUnlock()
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
		msg := radarSync(s, lane.radar.id, false, now)
		msg.Gated, msg.Seeded = lane.gated, lane.seeded
		e.writer.SendRadarSync(msg)
		if logNow {
			record := laneSync(lane.state, lane.iid, lane.radar.id, lane.radar.periodS, lane.bursts, lane.frames)
			record.Gated, record.Seeded = lane.gated, lane.seeded
			e.logLane(now, record)
		}
	}
	for _, m := range followed {
		e.writer.SendRadarSync(radarSync(m.state, m.id, true, now))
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

// radarSync is the message giving one radar's sync from the state following it.
func radarSync(s *iid.IIDState, radarID int64, main bool, now time.Time) *protocol.RadarSync {
	present, usable, periodS, epochUS, offsetDeg, jitter, residual, _, nFrames, nRejected, holdover := s.SyncProtocolSnapshot()
	if main {
		// The code's own radar reports the beam its frames are timed with.
		if p, e, o, population, ok := s.BeamPhase(); ok && (population || s.SyncTight()) {
			usable, periodS, epochUS, offsetDeg = true, &p, &e, &o
		} else {
			usable = false
		}
	} else {
		usable = laneUsable(s)
	}
	quality, ref := s.SyncSnapshot()
	return &protocol.RadarSync{
		MsgType: protocol.MsgRadarSync, IID: s.IID, RadarID: radarID, Main: main,
		Present: present, Usable: usable, Holdover: holdover, PeriodS: periodS, PhaseEpochUS: epochUS,
		PhaseOffsetDeg: offsetDeg, Quality: quality, JitterDeg: jitter, ResidualEMA: residual,
		SyncFrames: nFrames, RejectedFrames: nRejected, RefICAO: ref, Bursts: uint64(s.BurstRecordCount()),
		At: float64(now.UnixNano()) / 1e9,
	}
}

// laneRecord is one lane's sync, logged once a minute. Radar 0 is the code's
// own sync, the main lane.
type laneRecord struct {
	Kind           string             `json:"kind"`
	TS             float64            `json:"ts"`
	IID            uint8              `json:"iid"`
	Radar          int64              `json:"radar"`
	ListedPeriodS  float64            `json:"listed_period_s,omitempty"`
	Bursts         uint64             `json:"bursts,omitempty"`      // fed to a lane since it opened
	Gated          uint64             `json:"gated,omitempty"`       // of bursts, by its phase gate
	Seeded         uint64             `json:"seeded,omitempty"`      // of bursts, ruled out by the code's own radar
	Sorted         uint64             `json:"sorted,omitempty"`      // equal lanes: of bursts, by pulse pattern
	Sole           uint64             `json:"sole,omitempty"`        // equal lanes: of bursts, as the code's only lane
	OffBeam        uint64             `json:"off_beam,omitempty"`    // equal lanes: not given to the code's only lane, off its beam
	Unlocated      uint64             `json:"unlocated,omitempty"`   // equal lanes: not seeded (nor given to an unusable only lane), no fresh position
	Timing         bool               `json:"timing,omitempty"`      // equal lanes: the radar the code's own sync follows today
	Periods        *periodScores      `json:"periods,omitempty"`     // equal lanes: the minute's period smoothing scores
	Disciplined    *disciplinedScores `json:"disciplined,omitempty"` // equal lanes: the minute's disciplined-model scores
	Records        int                `json:"records"`               // bursts the state holds now
	Frames         uint64             `json:"frames"`
	Sync           bool               `json:"sync"`
	Usable         bool               `json:"usable"`
	NotUsable      string             `json:"not_usable,omitempty"` // why not, when Usable is false (laneUnusableReason)
	Holdover       bool               `json:"holdover"`
	Quality        float32            `json:"quality"`
	SyncFrames     uint16             `json:"sync_frames"`
	RejectedFrames uint16             `json:"rejected_frames"`
	RefICAO        *uint32            `json:"ref_icao,omitempty"`
	SyncPeriodS    *float64           `json:"sync_period_s,omitempty"`
	JitterDeg      *float32           `json:"jitter_deg,omitempty"`
	ResidualEMA    *float32           `json:"residual_ema,omitempty"`
}

func laneSync(s *iid.IIDState, iidNum uint8, radar int64, listedPeriodS float64, bursts, frames uint64) laneRecord {
	present, _, periodS, _, _, jitter, residual, _, nFrames, nRejected, holdover := s.SyncProtocolSnapshot()
	quality, ref := s.SyncSnapshot()
	reason := laneUnusableReason(s)
	return laneRecord{
		Kind: "lane", IID: iidNum, Radar: radar, ListedPeriodS: listedPeriodS, Bursts: bursts, Records: s.BurstRecordCount(), Frames: frames,
		Sync: present, Usable: reason == "", NotUsable: reason, Holdover: holdover, Quality: quality, SyncFrames: nFrames, RejectedFrames: nRejected,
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
