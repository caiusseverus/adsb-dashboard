package main

import (
	"math"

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

// fitOriginMoveM is how far an origin must move to count as a new one; the
// beam origin keeps its phase for smaller moves too.
const fitOriginMoveM = 1000.0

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
