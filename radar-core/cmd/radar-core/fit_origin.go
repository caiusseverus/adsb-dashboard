package main

import (
	"log/slog"
	"math"
	"strconv"
	"strings"

	"github.com/caiusseverus/adsb-dashboard/radar-core/iid"
	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

// A fit origin is a radar position chosen by the backend from its radar list
// (a pin, or the median of the site fits) for the radar with a given period.
// While the IID's base period agrees with it, the refined model measures
// bearings from it instead of the worker's own solved site.

const fitOriginKeyPrefix = "IID_FIT_ORIGIN:"

// fitOriginGenerationBit keeps fit-origin generations apart from the solver's
// configuration epochs, so that a switch between the two drops the phase.
const fitOriginGenerationBit = uint64(1) << 62

// fitOriginMoveM is how far an origin must move to count as a new one; the
// beam origin keeps its phase for smaller moves too.
const fitOriginMoveM = 1000.0

type fitOrigin struct {
	lat, lon, periodS float64
	generation        uint64
}

func distanceM(lat1, lon1, lat2, lon2 float64) float64 {
	const rad = math.Pi / 180
	dLon := math.Remainder(lon2-lon1, 360) * rad
	return 6371000 * math.Hypot((lat2-lat1)*rad, dLon*math.Cos((lat1+lat2)*rad/2))
}

func fitPeriodsAgree(a, b float64) bool {
	return a > 0 && b > 0 && math.Abs(a-b) <= 0.01*math.Max(a, b)
}

// setFitOrigin applies an IID_FIT_ORIGIN config; a value that is not a usable
// position clears it. The caller holds burstMu.
func (e *engine) setFitOrigin(msg *protocol.ConfigUpdate) {
	number, err := strconv.ParseUint(strings.TrimPrefix(msg.Key, fitOriginKeyPrefix), 10, 8)
	if err != nil {
		slog.Warn("radar-core: invalid fit origin key", "key", msg.Key)
		return
	}
	iidNum := uint8(number)
	value := func(key string) (float64, bool) {
		switch fields := msg.Value.(type) {
		case map[string]interface{}:
			return numericConfigValue(fields[key])
		case map[interface{}]interface{}:
			return numericConfigValue(fields[key])
		default:
			return 0, false
		}
	}
	lat, okLat := value("lat")
	lon, okLon := value("lon")
	period, okPeriod := value("period_s")
	if !okLat || !okLon || !okPeriod || math.IsNaN(lat) || math.IsNaN(lon) || math.Abs(lat) > 90 ||
		math.Abs(lon) > 180 || math.IsNaN(period) || math.IsInf(period, 0) || period <= 0 {
		if _, had := e.fitOrigins[iidNum]; had {
			delete(e.fitOrigins, iidNum)
			slog.Info("radar-core: fit origin cleared", "iid", iidNum)
		}
		return
	}
	previous, had := e.fitOrigins[iidNum]
	next := fitOrigin{lat: lat, lon: lon, periodS: period, generation: previous.generation}
	if !had || !fitPeriodsAgree(previous.periodS, period) ||
		distanceM(previous.lat, previous.lon, lat, lon) >= fitOriginMoveM {
		e.fitOriginSeq++
		next.generation = fitOriginGenerationBit | e.fitOriginSeq
		slog.Info("radar-core: fit origin set", "iid", iidNum, "lat", lat, "lon", lon, "period_s", period)
	}
	e.fitOrigins[iidNum] = next
}

// beamOrigin is the radar position the refined model measures bearings from:
// the fit origin while the IID follows its radar, else the solved site.
func (e *engine) beamOrigin(s *iid.IIDState, wallTS float64) iid.BeamOrigin {
	if lane, ok := e.laneStates[s]; ok {
		return lane.origin
	}
	if origin, ok := e.fitOrigins[s.IID]; ok && fitPeriodsAgree(s.BasePeriodSnapshot(), origin.periodS) {
		if s.AdoptRadarRate(origin.periodS) {
			slog.Info("radar-core: adopted the radar's period as the verified rate", "iid", s.IID, "period_s", origin.periodS)
		}
		return iid.BeamOrigin{Lat: origin.lat, Lon: origin.lon, Generation: origin.generation}
	}
	lat, lon, generation := e.fmState.BeamOrigin(s.IID, wallTS)
	return iid.BeamOrigin{Lat: lat, Lon: lon, Generation: generation}
}
