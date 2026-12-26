package main

import (
	"math"

	rcclock "github.com/caiusseverus/adsb-dashboard/radar-core/clock"
	"github.com/caiusseverus/adsb-dashboard/radar-core/iid"
)

// A lane measures bearings from its radar's position (its beam origin).
//
// Until 15 Dec 2026 (stage 4b-4e) this file also held each code's fit origin:
// IID_FIT_ORIGIN, a radar position the backend chose from its radar list (a pin
// or the median of the site fits), from which the code's own refined model
// measured bearings while its base period agreed with that radar's. The code's
// own sync is gone, and so are setFitOrigin, the fitOrigin type and
// fitPeriodsAgree. The generation bit, the move threshold and distanceM remain
// for the lanes.

// fitOriginGenerationBit keeps fit-origin generations apart from the solver's
// configuration epochs, so that a switch between the two drops the phase.
const fitOriginGenerationBit = uint64(1) << 62

// fitOriginMoveM is the displacement that invalidates phase. Even smaller
// moves are adopted immediately and have their own revision.
const fitOriginMoveM = 1000.0

// laneBasePeriodReach is how far a lane's sync can follow its radar's period
// from its base, relative.
const laneBasePeriodReach = 0.005

func distanceM(lat1, lon1, lat2, lon2 float64) float64 {
	const rad = math.Pi / 180
	dLon := math.Remainder(lon2-lon1, 360) * rad
	return 6371000 * math.Hypot((lat2-lat1)*rad, dLon*math.Cos((lat1+lat2)*rad/2))
}

// beamOrigin is the radar position a lane's refined model measures bearings
// from; a state with no lane has none (generation 0).
func (e *engine) beamOrigin(s *iid.IIDState) iid.BeamOrigin {
	if lane, ok := e.laneStates[s]; ok {
		return lane.origin
	}
	return iid.BeamOrigin{}
}

// adoptLaneOrigin updates geometry and phase together before routing or
// publishing another burst. The caller holds burstMu.
func (e *engine) adoptLaneOrigin(lane *radarLane, radar listedRadar) {
	changed := lane.origin.Generation == 0 || lane.origin.Lat != radar.lat || lane.origin.Lon != radar.lon || lane.radar.pinned != radar.pinned
	lane.radar = radar
	// The sync refines its base period by up to 0.5 %. A radar that turns at
	// another speed now needs that one as its base; smaller changes would only
	// disturb a sync that follows them by itself.
	if base := lane.state.BasePeriodSnapshot(); base > 0 && math.Abs(radar.periodS/base-1) > laneBasePeriodReach {
		lane.state.SetBasePeriod(radar.periodS)
	}
	if !changed {
		return
	}
	e.fitOriginSeq++
	lane.origin = iid.BeamOrigin{Lat: radar.lat, Lon: radar.lon, Generation: fitOriginGenerationBit | e.fitOriginSeq}
	lane.originAt = rcclock.UnixSeconds()
	anchor := lane.phaseAnchor
	reset := anchor.Generation == 0 || distanceM(anchor.Lat, anchor.Lon, radar.lat, radar.lon) >= fitOriginMoveM
	if reset {
		lane.phaseAnchor = lane.origin
		if m := e.laneModel(lane); m != nil {
			m.forgetPlace()
		}
	}
	lane.state.AdoptBeamOrigin(lane.origin, reset)
}
