package sitefit

import (
	"math"
	"slices"
)

// Support describes observations surviving selection, including the final
// sweep cap. Times are inclusive burst centroids on the original Obs clock.
// Aircraft counts unique identities; Occurrences counts retained samples.
// Angles are in degrees. Residuals are uncapped absolute circular distances
// from the solver's capped-loss medoid, pooled over all occurrences.
type Support struct {
	StartS, EndS                                  float64
	Aircraft, Occurrences                         int
	ArcDeg, MedianArcDeg                          float64
	WeakUSM, StrongUSM, WeakBearingDeg            float64
	MedianResidualS, P90ResidualS, CappedFraction float64
}

// MeasureSupport requires the winning candidate's chronological cohort and
// its actual (possibly tail-capped) sweeps. It fails closed on mismatches.
// No solver decisions, pins or independent-sample assumptions are involved.
func MeasureSupport(obs []Obs, sweeps []Sweep, turns int, result Result) (Support, bool) {
	fit := result.Fit
	if len(sweeps) == 0 || !finite(fit.Lat, fit.Lon) || math.Abs(fit.Lat) >= 90 || (fit.Dir != 1 && fit.Dir != -1) {
		return Support{}, false
	}
	for i, o := range obs {
		if !finite(o.T) || i > 0 && o.T < obs[i-1].T {
			return Support{}, false
		}
	}
	var raw [][]Obs
	first := sweeps[0]
	all := turnSweeps(obs, first.period, turns, first.rxLat, first.rxLon, &raw)
	offset := len(all) - len(sweeps)
	if offset < 0 {
		return Support{}, false
	}
	for i, s := range sweeps {
		if s.period != first.period || s.rxLat != first.rxLat || s.rxLon != first.rxLon || !slices.Equal(all[offset+i].aircraft, s.aircraft) {
			return Support{}, false
		}
	}
	raw = raw[offset:]
	support := Support{StartS: raw[0][0].T}
	at := newSite(fit.Lat, fit.Lon)
	// WGS84 geodetic offsets corresponding to one metre east and north.
	sin, cos := math.Sincos(fit.Lat * math.Pi / 180)
	root := math.Sqrt(1 - wgsE2*sin*sin)
	scale := 180 / (math.Pi * wgsA * 1000)
	dLon, dLat := scale*root/cos, scale*root*root*root/(1-wgsE2)
	e, w := newSite(fit.Lat, fit.Lon+dLon), newSite(fit.Lat, fit.Lon-dLon)
	n, south := newSite(fit.Lat+dLat, fit.Lon), newSite(fit.Lat-dLat, fit.Lon)
	seen := make(map[uint32]struct{})
	var angles, arcs, residuals []float64
	var ee, en, nn float64
	capped := 0
	for i, s := range sweeps {
		var cw, ccw, de, dn [maxAircraft]float64
		k := len(s.aircraft)
		s.phases(at, cw[:k], ccw[:k])
		phases := cw[:k]
		if fit.Dir < 0 {
			phases = ccw[:k]
		}
		centre, _ := medoid(phases, s.period)
		start := len(angles)
		var meanE, meanN float64
		for j, a := range s.aircraft {
			o := raw[i][j]
			seen[o.ICAO] = struct{}{}
			support.EndS = o.T
			angles = append(angles, at.turnAt(a.ground))
			r := math.Abs(math.Remainder(phases[j]-centre, s.period))
			residuals = append(residuals, r)
			if r >= capS {
				capped++
			}
			de[j] = phaseDerivative(a, e, w, s.period, fit.Dir)
			dn[j] = phaseDerivative(a, n, south, s.period, fit.Dir)
			meanE += de[j] / float64(k)
			meanN += dn[j] / float64(k)
		}
		arcs = append(arcs, bearingArc(angles[start:]))
		// Remove the free beam phase separately in every sweep and weight
		// sweeps equally, as in the offline geometry diagnostic.
		for j := range k {
			x, y := de[j]-meanE, dn[j]-meanN
			ee += x * x / float64(k)
			en += x * y / float64(k)
			nn += y * y / float64(k)
		}
	}
	support.Aircraft = len(seen)
	support.Occurrences = len(angles)
	support.ArcDeg = bearingArc(angles)
	slices.Sort(arcs)
	support.MedianArcDeg = quantileSorted(arcs, .5)
	slices.Sort(residuals)
	support.MedianResidualS = quantileSorted(residuals, .5)
	support.P90ResidualS = quantileSorted(residuals, .9)
	support.CappedFraction = float64(capped) / float64(len(residuals))
	// Principal RMS phase sensitivities in microseconds/metre (not
	// covariance). The weak axis is clockwise from north modulo 180.
	gap := math.Hypot(ee-nn, 2*en)
	support.WeakUSM = math.Sqrt(max(0, ee+nn-gap) / (2 * float64(len(sweeps))))
	support.StrongUSM = math.Sqrt((ee + nn + gap) / (2 * float64(len(sweeps))))
	support.WeakBearingDeg = wrap(-math.Atan2(2*en, ee-nn)*90/math.Pi, 180)
	return support, finite(support.WeakUSM, support.StrongUSM, support.WeakBearingDeg, support.ArcDeg, support.P90ResidualS)
}

// The aircraft's arrival and receiver leg cancel in the centred difference.
func phaseDerivative(a aircraft, plus, minus site, period float64, dir int) float64 {
	delay := (chordKM(a.pos, minus.up) - chordKM(a.pos, plus.up)) / lightKMS
	turn := plus.turnAt(a.ground) - minus.turnAt(a.ground)
	return math.Remainder(delay-float64(dir)*period*turn, period) * 5e5
}

// Shortest circular interval covering the bearings (supplied in turns).
func bearingArc(turns []float64) float64 {
	slices.Sort(turns)
	gap := 1 + turns[0] - turns[len(turns)-1]
	for i := 1; i < len(turns); i++ {
		gap = max(gap, turns[i]-turns[i-1])
	}
	return (1 - gap) * 360
}

func quantileSorted(v []float64, p float64) float64 {
	at := p * float64(len(v)-1)
	i := int(at)
	return v[i] + (at-float64(i))*(v[min(i+1, len(v)-1)]-v[i])
}
