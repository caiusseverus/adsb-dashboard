package main

// The sync mode says which model routes a code's bursts and gives each radar's
// RADAR_SYNC (owner, 20 Dec 2026; plan in
// .docs/development/disciplined_mode_plan_2026-12-20.md):
//
//   - reference: each lane's sync (iid.IIDState), as since 15 Dec. The
//     disciplined model runs beside it in shadow on pulse-sorted and sole bursts.
//   - disciplined (default since 31 Dec 2026): each lane's disciplined model (disciplined.go). Routing asks
//     its usableAt() and its beam; it learns from every burst its lane is given;
//     RADAR_SYNC carries its phase. The lane's sync still runs beside it: the
//     model can start from it, and the minute scores compare the two.
//
// RADAR_CORE_SYNC_MODE picks it at start.

import (
	"math"
	"strings"

	"github.com/caiusseverus/adsb-dashboard/radar-core/burst"
	rcclock "github.com/caiusseverus/adsb-dashboard/radar-core/clock"
	"github.com/caiusseverus/adsb-dashboard/radar-core/iid"
	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

type syncMode uint8

const (
	syncReference syncMode = iota
	syncDisciplined
)

func parseSyncMode(value string) syncMode {
	if strings.EqualFold(strings.TrimSpace(value), "reference") {
		return syncReference
	}
	return syncDisciplined
}

func (m syncMode) String() string {
	if m == syncDisciplined {
		return "disciplined"
	}
	return "reference"
}

// laneModel is a lane's disciplined model, nil if the lane has none. The caller
// holds burstMu.
func (e *engine) laneModel(lane *radarLane) *disciplinedModel {
	if c := e.equalCounts[lane]; c != nil {
		return &c.disciplined
	}
	return nil
}

// laneUsableNow says whether routing may trust the lane's beam: its sync's, or
// in the disciplined mode its model's. The caller holds burstMu.
func (e *engine) laneUsableNow(lane *radarLane) bool {
	if e.syncMode != syncDisciplined {
		if !laneUsable(lane.state) {
			return false
		}
		// Not after a long silence: see disciplinedModel.silentAt.
		_, epochUS, _, _, ok := lane.state.BeamPhase()
		return !ok || e.latestArrivalUS-epochUS <= disciplinedGapS*1e6
	}
	m := e.laneModel(lane)
	return m != nil && m.usableAt(e.latestArrivalUS/1e6)
}

// laneBeamOff is how far an aircraft at bearing from the lane's radar is from
// its beam at arrivalUS, as routing sees it; infinite without a beam. The
// caller holds burstMu.
func (e *engine) laneBeamOff(lane *radarLane, bearing, arrivalUS float64) float64 {
	if e.syncMode != syncDisciplined {
		return beamOffDeg(lane.state, bearing, arrivalUS)
	}
	m := e.laneModel(lane)
	if m == nil || !m.on {
		return math.Inf(1)
	}
	return math.Abs(m.beamOff(bearing, arrivalUS))
}

// laneResidualNow is laneResidual from whichever model routes. The caller
// holds burstMu.
func (e *engine) laneResidualNow(lane *radarLane, position iid.PositionSnapshot, arrivalUS float64) *float32 {
	if e.syncMode != syncDisciplined {
		return laneResidual(lane, position, arrivalUS)
	}
	m := e.laneModel(lane)
	if m == nil || !m.on || !position.Present || !position.Fresh {
		return nil
	}
	v := float32(m.beamOff(bearingDeg(lane.origin.Lat, lane.origin.Lon, position.Lat, position.Lon), arrivalUS))
	return &v
}

// learnRouted gives a burst routed to a lane to its model: in the disciplined
// mode every one, in the reference mode none here (scorePeriods gives it the
// sorted and sole ones). sorted: the burst carries the lane's pulse pattern.
// The caller holds burstMu.
func (e *engine) learnRouted(lane *radarLane, f *burst.FiredBurst, sorted bool) {
	if e.syncMode == syncDisciplined {
		e.discipline(lane, f, sorted)
	}
}

// fromModel puts the lane's model in a RADAR_SYNC in the disciplined mode:
// whether it is usable and why not, its phase, and its fit as the residual.
// Frame counts, quality and reference ICAO stay the lane sync's. Every mode
// names itself. The caller holds burstMu.
func (e *engine) fromModel(lane *radarLane, msg *protocol.RadarSync) {
	msg.SyncModel = e.syncMode.String()
	if e.syncMode != syncDisciplined {
		return
	}
	m := e.laneModel(lane)
	if m == nil {
		return
	}
	msg.NotUsable = m.notUsable(e.latestArrivalUS / 1e6)
	msg.Usable = msg.NotUsable == ""
	msg.Present = m.on
	msg.Holdover = false
	msg.PeriodS, msg.PhaseEpochUS, msg.PhaseOffsetDeg, msg.ResidualEMA = nil, nil, nil, nil
	if periodS, epochUS, offsetDeg, ok := m.phase(); ok {
		msg.PeriodS, msg.PhaseEpochUS, msg.PhaseOffsetDeg = &periodS, &epochUS, &offsetDeg
	}
	if fit, ok := m.fitDeg(); ok && m.on {
		v := float32(fit)
		msg.ResidualEMA = &v
	}
}

// onLaneBeam says whether a burst's aircraft is within laneGateDeg of the
// lane's beam, as routing sees it. The caller holds burstMu.
func (e *engine) onLaneBeam(lane *radarLane, f *burst.FiredBurst) bool {
	position := e.positions.SnapshotAt(f.ICAO, rcclock.Now())
	if !position.Present || !position.Fresh {
		return false
	}
	bearing := bearingDeg(lane.origin.Lat, lane.origin.Lon, position.Lat, position.Lon)
	return e.laneBeamOff(lane, bearing, f.CentroidUS) <= laneGateDeg
}
