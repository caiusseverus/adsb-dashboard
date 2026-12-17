package sitefit

import (
	"errors"
	"fmt"
	"math"

	"github.com/caiusseverus/adsb-dashboard/radar-core/geometry"
)

// ShadowGeometry identifies an offline-only calculation, never a published
// ModelVersion. Live lane phase, global discovery and model authority are
// deliberately unchanged until all consumers can migrate together.
const ShadowGeometry = "wgs84-slant-shadow-v1"

// ShadowObservation is one independent time-aligned position at a burst.
// ArrivalS is raw (not delay-corrected) in one receiver epoch. Callers supply
// ellipsoidal heights at the burst time; a cached barometric reading is not
// enough. This interface does not estimate time alignment or datum offsets.
type ShadowObservation struct {
	ICAO     uint32
	ArrivalS float64
	AtBurst  geometry.Point
}

// ShadowSweep is a preselected group of observations. Both models evaluate
// the exact same group. Reject missing heights, repeats and oversized groups
// rather than silently altering the comparison population.
type ShadowSweep struct {
	PeriodS      float64
	Observations []ShadowObservation
}

// GeometryEstimate has no usability or authority fields: it is a local
// refinement diagnostic, not a discovered or verified site.
type GeometryEstimate struct {
	Model          string
	LatDeg, LonDeg float64
	LossS          float64
}

type shadowAircraft struct {
	position geometry.ECEF
	t        float64 // relative arrival with receive leg removed
}

type shadowSweep struct {
	period float64
	air    []shadowAircraft
}

func prepareShadow(input []ShadowSweep, rx geometry.Point) ([]Sweep, []shadowSweep, error) {
	receiver, ok := rx.Position()
	if !ok || len(input) == 0 {
		return nil, nil, errors.New("need a valid receiver with ellipsoidal height and at least one sweep")
	}
	baseRx := unit(rx.LatDeg, rx.LonDeg)
	base := make([]Sweep, len(input))
	physical := make([]shadowSweep, len(input))
	for i, sweep := range input {
		count := len(sweep.Observations)
		if !finite(sweep.PeriodS) || sweep.PeriodS <= 0 || count < minWindowAircraft || count > maxAircraft {
			return nil, nil, fmt.Errorf("sweep %d: invalid period or group size", i)
		}
		base[i] = Sweep{sweep.PeriodS, rx.LatDeg, rx.LonDeg, make([]aircraft, count)}
		physical[i] = shadowSweep{sweep.PeriodS, make([]shadowAircraft, count)}
		first := sweep.Observations[0].ArrivalS
		seen := make(map[uint32]bool, count)
		for j, o := range sweep.Observations {
			p := o.AtBurst
			pos, valid := p.Position()
			t := o.ArrivalS - first
			if !valid || !finite(t) || seen[o.ICAO] {
				return nil, nil, fmt.Errorf("sweep %d observation %d: missing/invalid position, height, arrival or repeated aircraft", i, j)
			}
			seen[o.ICAO] = true
			// Keep preparation identical to TurnSweeps for the v2 comparison.
			sphere := unit(p.LatDeg, p.LonDeg)
			base[i].aircraft[j] = aircraft{sphere, ellipsoid(p.LatDeg, p.LonDeg), t - chordKM(sphere, baseRx)/lightKMS}
			inboundM, _ := pos.SlantM(receiver) // both positions checked above
			physical[i].air[j] = shadowAircraft{pos, t - inboundM/(1000*lightKMS)}
		}
	}
	return base, physical, nil
}

// shadowLoss retains the established capped circular objective. Each trial
// uses one precomputed aircraft position for both range and azimuth.
func shadowLoss(sweeps []shadowSweep, at geometry.Point, dir int) float64 {
	station, ok := at.Frame()
	if !ok {
		return math.Inf(1)
	}
	var phases [maxAircraft]float64
	total := 0.0
	for _, sweep := range sweeps {
		for j, a := range sweep.air {
			turn, rangeM, valid := station.TurnRange(a.position)
			if !valid {
				return math.Inf(1) // undefined azimuth; don't gain by dropping this point
			}
			phases[j] = wrap(a.t-rangeM/(1000*lightKMS)-float64(dir)*sweep.period*turn, sweep.period)
		}
		_, sum := medoid(phases[:len(sweep.air)], sweep.period)
		total += sum / float64(len(sweep.air))
	}
	return total / float64(len(sweeps))
}

// CompareGeometry refines an identical local latitude/longitude simplex
// using operational v2 and the 3-D shadow objective. Supply the antenna's
// ellipsoidal height explicitly; it is held fixed across the local search.
// Direction is +1 clockwise or -1 anticlockwise. The input must be selected,
// time aligned and in the same receiver epoch before calling. This is not a
// discovery search and its output must not be passed to the live track store.
func CompareGeometry(input []ShadowSweep, rx geometry.Point, antennaHeightM *float64,
	start [3][2]float64, dir int) (baseline, shadow GeometryEstimate, err error) {
	if dir != 1 && dir != -1 {
		return baseline, shadow, errors.New("invalid rotation direction")
	}
	for i, vertex := range start {
		if _, ok := (geometry.Point{LatDeg: vertex[0], LonDeg: vertex[1], EllipsoidHeightM: antennaHeightM}).Position(); !ok {
			return baseline, shadow, errors.New("invalid simplex or missing antenna height")
		}
		// Unwrap around the initial candidate, rather than averaging +179
		// and -179 to make a completely unrelated trial at Greenwich.
		start[i][1] = start[0][1] + math.Remainder(vertex[1]-start[0][1], 360)
	}
	a, b, c := start[0], start[1], start[2]
	if (b[0]-a[0])*(c[1]-a[1]) == (c[0]-a[0])*(b[1]-a[1]) {
		return baseline, shadow, errors.New("degenerate starting simplex")
	}
	base, physical, err := prepareShadow(input, rx)
	if err != nil {
		return baseline, shadow, err
	}
	refine := func(model string, objective func(float64, float64) float64) GeometryEstimate {
		p, score := nelderMead(func(p [2]float64) float64 {
			if math.Abs(p[0]) > 90 {
				return math.Inf(1)
			}
			return objective(p[0], math.Remainder(p[1], 360))
		}, start)
		return GeometryEstimate{model, p[0], math.Remainder(p[1], 360), score}
	}
	baseline = refine("sitefit-v2", func(lat, lon float64) float64 {
		return loss(base, lat, lon, dir)
	})
	shadow = refine(ShadowGeometry, func(lat, lon float64) float64 {
		return shadowLoss(physical, geometry.Point{LatDeg: lat, LonDeg: lon, EllipsoidHeightM: antennaHeightM}, dir)
	})
	if !finite(baseline.LossS, shadow.LossS) {
		return GeometryEstimate{}, GeometryEstimate{}, errors.New("no valid local geometry")
	}
	return baseline, shadow, nil
}
