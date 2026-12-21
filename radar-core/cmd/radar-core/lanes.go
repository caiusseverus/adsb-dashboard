package main

import (
	"log/slog"
	"math"
	"time"

	"github.com/caiusseverus/adsb-dashboard/radar-core/burst"
	rcconfig "github.com/caiusseverus/adsb-dashboard/radar-core/config"
	"github.com/caiusseverus/adsb-dashboard/radar-core/frame"
	"github.com/caiusseverus/adsb-dashboard/radar-core/iid"
	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

// Per-radar sync: lanes. Every confirmed radar on a code's radar list from the
// backend has a lane: its own sync state and frame accumulator, started from
// that radar's period and place. How bursts reach the lanes is in
// equal_lanes.go. Each lane's sync goes to the backend as RADAR_SYNC on every
// analysis, and is logged once a minute.
//
// History. Until 15 Dec 2026 a code's own state followed the radar its base
// period belonged to (the "main lane"), took first claim on every burst, and
// was sent as that radar's RADAR_SYNC with main set; the other radars' lanes
// got only the bursts pulse sorting gave them, or that a phase gate (gateBurst)
// placed once the code's own radar had ruled them out. A code whose own period
// followed none of its radars never got a phase, and its lanes were then fed
// nothing (75-1 and 78-1 got no burst in 130 minutes on dev, 2026-12-13) until
// gateBurst seeded every burst while the code had no phase. Equal lanes ran
// beside them as a shadow and replaced them (stage 3,
// .docs/development/retire_code_sync_plan_2026-12-14.md). The code's own state
// then still ran, for IID_STATE, but decided no radar's bursts; it went on
// 15 Dec 2026 (stage 4b-4e).

// laneLogInterval is how often each lane's sync is logged.
const laneLogInterval = time.Minute

type radarLane struct {
	iid         uint8
	radar       listedRadar
	state       *iid.IIDState
	acc         *frame.Accumulator
	origin      iid.BeamOrigin
	phaseAnchor iid.BeamOrigin // geometry at the last origin-driven phase reset
	originAt    float64
	bursts      uint64 // fed to the lane
	frames      uint64 // frames its accumulator closed
	gated       uint64 // of bursts, claimed by the lane's phase gate
	seeded      uint64 // of bursts, given to it while not usable, no usable lane claiming them
}

// laneGateDeg is how far from a synced radar's predicted beam a burst may be
// and still be that radar's.
const laneGateDeg = 10.0

func (e *engine) newLane(iidNum uint8, radar listedRadar) *radarLane {
	state := iid.NewIIDState(iidNum)
	state.SetBasePeriod(radar.periodS)
	acc := frame.New(iidNum, e.writer, e.positions)
	acc.SetFrameReadyOutputEnabled(false)
	lane := &radarLane{iid: iidNum, state: state, acc: acc}
	e.adoptLaneOrigin(lane, radar)
	// A lane's frames go to the backend tagged with its radar, under the same
	// switch as the code's own (stage 4b-1); its accumulator's own output stays
	// off, so that untagged copies are never sent.
	acc.OnFrameEmitted = func(msg *protocol.FrameReady) {
		lane.frames++
		e.framesEmitted.Add(1) // count completed sweeps even with optional diagnostic output off
		if rcconfig.Get().FrameReadyOutputEnabled {
			msg.Clock = e.clockGeneration
			msg.RadarID = lane.radar.id
			e.writer.SendFrameReady(msg)
		}
	}
	e.laneStates[state] = lane
	return lane
}

// feedLaneBurst runs a burst through a lane, as processFiredBursts ran the
// code's own bursts until 15 Dec 2026, without sending anything. The caller holds burstMu.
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

// radarSync is the message giving one radar's sync from its lane's state.
// Main is never set: no radar's sync is the code's own any more (stage 3).
func radarSync(s *iid.IIDState, radarID int64, now time.Time) *protocol.RadarSync {
	present, _, periodS, epochUS, offsetDeg, jitter, residual, _, nFrames, nRejected, holdover := s.SyncProtocolSnapshot()
	reason := laneUnusableReason(s)
	quality, ref := s.SyncSnapshot()
	return &protocol.RadarSync{
		MsgType: protocol.MsgRadarSync, IID: s.IID, RadarID: radarID,
		Present: present, Usable: reason == "", NotUsable: reason, Holdover: holdover, PeriodS: periodS, PhaseEpochUS: epochUS,
		PhaseOffsetDeg: offsetDeg, Quality: quality, JitterDeg: jitter, ResidualEMA: residual,
		SyncFrames: nFrames, RejectedFrames: nRejected, RefICAO: ref, Bursts: uint64(s.BurstRecordCount()),
		At: float64(now.UnixNano()) / 1e9,
	}
}

// syncMessage pairs the model with its actual origin in the same frame.
// Generation retains the full worker revision, including its namespace bit.
func (lane *radarLane) syncMessage(now time.Time) *protocol.RadarSync {
	msg := radarSync(lane.state, lane.radar.id, now)
	source := "fits"
	if lane.radar.pinned {
		source = "pin"
	}
	msg.Origin = &protocol.RadarOrigin{Lat: lane.origin.Lat, Lon: lane.origin.Lon,
		Generation: lane.origin.Generation, Source: source, AdoptedAt: lane.originAt}
	return msg
}

// laneRecord is one lane's sync, logged once a minute. Radar 0 is the code's
// own sync, kind "lane", logged beside the lanes for comparison while it runs.
type laneRecord struct {
	Kind          string  `json:"kind"`
	TS            float64 `json:"ts"`
	IID           uint8   `json:"iid"`
	Radar         int64   `json:"radar"`
	ListedPeriodS float64 `json:"listed_period_s,omitempty"`
	Bursts        uint64  `json:"bursts,omitempty"`        // fed to a lane since it opened
	Gated         uint64  `json:"gated,omitempty"`         // of bursts, by its phase gate
	Seeded        uint64  `json:"seeded,omitempty"`        // of bursts, given while not usable
	Sorted        uint64  `json:"sorted,omitempty"`        // equal lanes: of bursts, by pulse pattern
	Sole          uint64  `json:"sole,omitempty"`          // equal lanes: of bursts, as the code's only lane
	OffBeam       uint64  `json:"off_beam,omitempty"`      // equal lanes: not given to the code's only lane, off its beam
	SeedOffBeam   uint64  `json:"seed_off_beam,omitempty"` // equal lanes: not seeded, off its running model's beam
	Unlocated     uint64  `json:"unlocated,omitempty"`     // equal lanes: not seeded (nor given to an unusable only lane), no fresh position
	// Until 15 Dec 2026 equal-lane records also had "timing": the radar the
	// backend marked as the one its code's timing followed.
	Periods        *periodScores      `json:"periods,omitempty"`     // equal lanes: the minute's period smoothing scores
	Disciplined    *disciplinedScores `json:"disciplined,omitempty"` // equal lanes: the minute's disciplined-model scores
	Mode           string             `json:"mode,omitempty"`        // equal lanes: "disciplined" when that model routes (sync_mode.go)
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
