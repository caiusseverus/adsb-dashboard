package fm

import (
	"log/slog"
	"math"
	"sort"

	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

const (
	siteRevalidationMinAircraft      = 6
	siteRevalidationMinFrameAircraft = 3
	siteRevalidationSweeps           = 3
	siteRevalidationTolerance        = 10.0
	siteRevalidationMinSpread        = 45.0
	siteRevalidationFreshS           = 120
	siteRevalidationRefreshS         = 30
	siteRevalidationWindowUS         = 45e6
)

type siteValidation struct {
	lastFrameUS, firstPassingUS, periodS, lastValidatedAt float64
	passingSweeps                                         int
	aircraft                                              map[uint32]float64
}

func (st *iidState) siteLastValidAt() float64 {
	return math.Max(st.lastAccumulatedAt, st.siteValidation.lastValidatedAt)
}

func freshSiteValidationPosition(sourceTS, now float64) bool {
	return sourceTS > 0 && now-sourceTS >= -5 && now-sourceTS <= 30
}

func finiteSiteValidationNumber(value float64) bool {
	return !math.IsNaN(value) && !math.IsInf(value, 0)
}

func wrappedSiteAngle(degrees float64) float64 {
	return math.Remainder(degrees, 360)
}

func siteFrameVotes(frame *protocol.FrameReady, site centroidResult, now float64) (map[uint32]float64, bool) {
	if frame.Quality != "good" || frame.RefICAO == 0 ||
		!freshSiteValidationPosition(frame.RefPositionSourceTS, now) ||
		!finiteSiteValidationNumber(frame.PeriodS) || frame.PeriodS <= 0 ||
		!finiteSiteValidationNumber(frame.RefArrivalUS) || frame.RefArrivalUS <= 0 ||
		!finiteSiteValidationNumber(frame.RefLat) || !finiteSiteValidationNumber(frame.RefLon) {
		return nil, false
	}
	ref := bearingDeg(site.Lat, site.Lon, frame.RefLat, frame.RefLon)
	periodUS := frame.PeriodS * 1e6
	seen := make(map[uint32]struct{}, len(frame.Observations))
	inliers := make(map[uint32]float64, len(frame.Observations))
	for _, obs := range frame.Observations {
		deltaUS := obs.ArrivalUS - frame.RefArrivalUS
		if obs.ICAO == 0 || obs.ICAO == frame.RefICAO || !freshSiteValidationPosition(obs.PositionSourceTS, now) ||
			!finiteSiteValidationNumber(deltaUS) || deltaUS < 0 || deltaUS > periodUS ||
			!finiteSiteValidationNumber(obs.Lat) || !finiteSiteValidationNumber(obs.Lon) {
			continue
		}
		if _, duplicate := seen[obs.ICAO]; duplicate {
			continue
		}
		seen[obs.ICAO] = struct{}{}
		bearing := bearingDeg(site.Lat, site.Lon, obs.Lat, obs.Lon)
		if math.Abs(wrappedSiteAngle(360*deltaUS/periodUS-(bearing-ref))) <= siteRevalidationTolerance {
			inliers[obs.ICAO] = bearing
		}
	}
	if len(seen) < siteRevalidationMinFrameAircraft {
		return nil, false
	}
	if len(inliers) < siteRevalidationMinFrameAircraft || len(inliers)*4 < len(seen)*3 {
		return nil, true
	}
	return inliers, true
}

func siteAircraftHaveSpread(aircraft map[uint32]float64) bool {
	if len(aircraft) < siteRevalidationMinAircraft {
		return false
	}
	bearings := make([]float64, 0, len(aircraft))
	for _, bearing := range aircraft {
		bearings = append(bearings, bearing)
	}
	sort.Float64s(bearings)
	largestGap := 360 + bearings[0] - bearings[len(bearings)-1]
	for i := 1; i < len(bearings); i++ {
		largestGap = math.Max(largestGap, bearings[i]-bearings[i-1])
	}
	return 360-largestGap >= siteRevalidationMinSpread
}

// Refresh a previously accepted site from fresh, independent sweeps. This is
// a geometry check against a fixed location, not another position solve.
func (st *iidState) revalidateSite(frame *protocol.FrameReady, now float64) {
	site := st.centroid
	lastValidAt := st.siteLastValidAt()
	if !st.centroidCached || !site.Available {
		site = st.establishedSite
		lastValidAt = st.establishedSiteAt
	}
	if !site.Available || site.NInliers < 3 ||
		!finiteSiteValidationNumber(site.SigmaCombinedM) || site.SigmaCombinedM > 5000 ||
		lastValidAt <= 0 || now-lastValidAt < siteRevalidationRefreshS {
		return
	}
	v := &st.siteValidation
	if frame.RefArrivalUS < v.lastFrameUS-siteRevalidationWindowUS {
		// Too old for a late frame: the event clock has stepped back.
		*v = siteValidation{lastValidatedAt: v.lastValidatedAt}
	}
	if !finiteSiteValidationNumber(frame.RefArrivalUS) || frame.RefArrivalUS <= v.lastFrameUS {
		return
	}
	v.lastFrameUS = frame.RefArrivalUS
	inliers, conclusive := siteFrameVotes(frame, site, now)
	if !conclusive {
		return
	}
	if len(inliers) == 0 || frame.RefArrivalUS-v.firstPassingUS > siteRevalidationWindowUS ||
		math.Abs(v.periodS-frame.PeriodS) > 0.001*frame.PeriodS {
		v.passingSweeps = 0
		clear(v.aircraft)
	}
	if len(inliers) == 0 {
		return
	}
	if v.passingSweeps == 0 {
		v.firstPassingUS, v.periodS = frame.RefArrivalUS, frame.PeriodS
	}
	if v.aircraft == nil {
		v.aircraft = make(map[uint32]float64)
	}
	for aircraft, bearing := range inliers {
		if len(v.aircraft) >= 64 {
			break
		}
		v.aircraft[aircraft] = bearing
	}
	v.passingSweeps++
	if v.passingSweeps >= siteRevalidationSweeps && siteAircraftHaveSpread(v.aircraft) {
		wasStale := now-lastValidAt > siteRevalidationFreshS
		v.lastValidatedAt = now
		st.establishedSiteAt = now
		v.passingSweeps = 0
		clear(v.aircraft)
		if wasStale {
			slog.Info("radar-core: FM site revalidated", "iid", frame.IID, "frame", frame.FrameIndex)
		}
	}
}
