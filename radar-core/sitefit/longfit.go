package sitefit

import (
	"math"
	"slices"
)

// The long-stretch fit places a radar on a code too quiet for sweeps. A sweep
// needs several aircraft within a few turns; where radars tell aircraft to stop
// answering the all-call, a burst may come only every other turn. Here bursts
// are tied together over stretches of some 40 turns instead. Over a stretch the
// radar turns evenly but at a rate not known well enough, so each stretch's
// start angle and period are solved along with the site.
//
// It is a port of an offline fit scored on 15 recordings from nine receivers
// (23 Dec 2026): of 62 accepted places that could be checked, 60 were within
// 15 km of a known radar and two within 27 km. Those against surveyed sites
// missed by 0.6 km in the middle.

const (
	longStretchS     = 150.0
	longStretchTurns = 40.0
	longMinPerGroup  = 6      // bursts in a stretch, else it is left out
	longMinGroups    = 5      // stretches
	longMaxBursts    = 3000   // per fit; beyond it stretches are skipped evenly
	longPeriodReach  = 0.0025 // relative, either side of the given period
	longPeriodLimit  = 0.004
	longPeriodStep   = 0.05 // of a turn, over a whole stretch

	longHalfLat = 4.5
	longStepLat = 0.13
	longStepLon = 0.16
	longStarts  = 12
	longApartKM = 35.0

	// Aircraft this close to the radar mostly answer outside its beam.
	longNearKM = 30.0

	// LongMinBursts is how many bursts a fit must be given. It uses fewer: those
	// in stretches too thin are left out.
	LongMinBursts = 150

	longFollowS     = 0.06 // a burst this near its predicted time follows the radar
	longLeaveS      = 0.12 // and one this near is not looked at again for another radar
	longMinFollow   = 0.85
	longAgreeKM     = 15.0
	longAgreedParts = 3 // of four
)

// longScales are the widths, in turns, of the successive robust fits of a stretch.
var longScales = [...]float64{.12, .06, .03, .02, .02}

// LongResult is a long-stretch fit with the evidence for trusting it.
type LongResult struct {
	Fit     Fit     `json:"fit"`
	PeriodS float64 `json:"period_s"` // median over the stretches
	Bursts  int     `json:"bursts"`   // that the fit used
	Follow  float64 `json:"follow"`   // the share of them that follow it
	// PartsKM is how far from the fit each part places the radar: the two
	// chronological halves, then aircraft of even and odd address. -1 means it
	// could not be fitted. It is empty when too few bursts follow to go on.
	PartsKM []float64 `json:"parts_km,omitempty"`
	Usable  bool      `json:"usable"`
}

// HalvesKM is how far the worse chronological half is from the fit.
func (r LongResult) HalvesKM() float64 {
	if len(r.PartsKM) < 2 {
		return 0
	}
	return max(r.PartsKM[0], r.PartsKM[1])
}

type longBurst struct {
	aircraft
	icao     uint32
	at       int // index into the caller's bursts
	lat, lon float64
}

// longStretches splits bursts, in time order, into stretches and drops thin ones.
func longStretches(bursts []longBurst, length float64) (out [][]longBurst, used int) {
	for i := 0; i < len(bursts); {
		k, j := math.Floor(bursts[i].t/length), i+1
		for j < len(bursts) && math.Floor(bursts[j].t/length) == k {
			j++
		}
		if j-i >= longMinPerGroup {
			out, used = append(out, bursts[i:j]), used+j-i
		}
		i = j
	}
	return out, used
}

func longLength(period float64) float64 { return max(longStretchS, longStretchTurns*period) }

func longPeriods(period, length float64) []float64 {
	var out []float64
	for d := -longPeriodReach; d <= longPeriodReach+1e-5; d += longPeriodStep * period / length {
		out = append(out, period*(1+d))
	}
	return out
}

// longCoarse scores a grid of sites round the receiver by how well each
// stretch's bursts agree on one beam angle, and returns the best ones apart.
func longCoarse(groups [][]longBurst, period, length, rxLat, rxLon float64, count int) [][2]float64 {
	periods := longPeriods(period, length)
	// Each burst's clock angle at each period, as a unit vector.
	turned := make([][]complex128, len(groups))
	for g, group := range groups {
		turned[g] = make([]complex128, 0, len(group)*len(periods))
		for _, b := range group {
			for _, p := range periods {
				sin, cos := math.Sincos(2 * math.Pi * (b.t - group[0].t) / p)
				turned[g] = append(turned[g], complex(cos, sin))
			}
		}
	}
	type scored struct{ value, lat, lon float64 }
	var all []scored
	sums := make([]complex128, len(periods))
	for _, lat := range steps(rxLat-longHalfLat, rxLat+longHalfLat, longStepLat) {
		for _, lon := range steps(rxLon-halfLon, rxLon+halfLon, longStepLon) {
			at, total := newSite(lat, lon), 0.0
			for g, group := range groups {
				clear(sums)
				for i, b := range group {
					d := vec{b.ground.x - at.ground.x, b.ground.y - at.ground.y, b.ground.z - at.ground.z}
					east, north := d.dot(at.east), d.dot(at.north)
					size := math.Sqrt(east*east + north*north)
					if size == 0 {
						continue
					}
					bearing := complex(north/size, -east/size)
					for k, v := range turned[g][i*len(periods) : (i+1)*len(periods)] {
						sums[k] += bearing * v
					}
				}
				best := 0.0
				for _, v := range sums {
					best = max(best, real(v)*real(v)+imag(v)*imag(v))
				}
				total += math.Sqrt(best)
			}
			all = append(all, scored{total, lat, lon})
		}
	}
	slices.SortStableFunc(all, func(a, b scored) int {
		switch {
		case a.value > b.value:
			return -1
		case a.value < b.value:
			return 1
		}
		return 0
	})
	var out [][2]float64
	for _, c := range all {
		if len(out) == count {
			break
		}
		if !slices.ContainsFunc(out, func(o [2]float64) bool { return DistanceKM(o[0], o[1], c.lat, c.lon) <= longApartKM }) {
			out = append(out, [2]float64{c.lat, c.lon})
		}
	}
	return out
}

// longResiduals times every burst of one stretch against a site, s, and gives
// the stretch's period. turn and res are the caller's, one per burst.
func longResiduals(at site, group []longBurst, periods []float64, period float64, turn, res []float64) float64 {
	arrival := func(i int) float64 {
		return group[i].t - group[0].t - chordKM(group[i].pos, at.up)/lightKMS
	}
	t := make([]float64, len(group))
	for i := range group {
		t[i], turn[i] = arrival(i), at.turnAt(group[i].ground)
	}
	p, start, best := period, 0.0, -1.0
	for _, trial := range periods {
		re, im := 0.0, 0.0
		for i, v := range t {
			sin, cos := math.Sincos(2 * math.Pi * (v/trial - turn[i]))
			re, im = re+cos, im+sin
		}
		if size := re*re + im*im; size > best {
			p, start, best = trial, math.Atan2(im, re)/(2*math.Pi), size
		}
	}
	// off is how many turns a burst is from the beam; whole is the turn it is in.
	off, whole := make([]float64, len(t)), make([]float64, len(t))
	place := func(origin float64) {
		for i, v := range t {
			off[i] = v/p - turn[i] - origin
			whole[i] = math.RoundToEven(off[i])
		}
	}
	place(start)
	// Refine the start and the period on the bursts that follow this radar.
	for _, scale := range longScales {
		n, sw, sx, sy, sxx, sxy := 0, 0.0, 0.0, 0.0, 0.0, 0.0
		for i, v := range t {
			u := (off[i] - whole[i]) / scale
			w := 1 - u*u
			if w <= 0 {
				continue
			}
			w *= w
			x := turn[i] + whole[i]
			n, sw, sx, sy, sxx, sxy = n+1, sw+w, sx+w*x, sy+w*v, sxx+w*x*x, sxy+w*x*v
		}
		det := sw*sxx - sx*sx
		if n < 5 || det <= 1e-9*sw*sxx {
			break
		}
		slope := (sw*sxy - sx*sy) / det
		if math.Abs(slope/period-1) > longPeriodLimit {
			break
		}
		p = slope
		place((sy - slope*sx) / sw / p)
	}
	for i := range res[:len(t)] {
		res[i] = (off[i] - whole[i]) * p
	}
	return p
}

type longFit struct {
	fit    Fit
	period float64
	length float64
	follow float64
	bursts int
}

// longSolve places a radar from bursts in time order. near, if given, is tried too.
func longSolve(bursts []longBurst, period, rxLat, rxLon float64, count int, near *Fit) (longFit, bool) {
	length := longLength(period)
	groups, used := longStretches(bursts, length)
	if float64(used) < 0.6*float64(len(bursts)) {
		length *= 2
		groups, used = longStretches(bursts, length)
	}
	if len(groups) < longMinGroups {
		return longFit{}, false
	}
	if used > longMaxBursts {
		kept := groups[:0:0]
		share, seen := float64(longMaxBursts)/float64(used), 0
		used = 0
		for _, group := range groups {
			seen += len(group)
			if float64(used+len(group)) <= share*float64(seen) {
				kept, used = append(kept, group), used+len(group)
			}
		}
		if len(kept) < longMinGroups {
			return longFit{}, false
		}
		groups = kept
	}
	longest := 0
	for _, group := range groups {
		longest = max(longest, len(group))
	}
	periods, turn, res := longPeriods(period, length), make([]float64, longest), make([]float64, longest)
	score := func(p [2]float64) float64 {
		at, total := newSite(p[0], p[1]), 0.0
		for _, group := range groups {
			longResiduals(at, group, periods, period, turn, res)
			for _, v := range res[:len(group)] {
				total += min(math.Abs(v), capS)
			}
		}
		return total / float64(used)
	}
	var starts [][2]float64
	if near != nil {
		starts = append(starts, [2]float64{near.Lat, near.Lon})
	}
	for _, c := range longCoarse(groups, period, length, rxLat, rxLon, count) {
		if len(starts) < count && (near == nil || DistanceKM(c[0], c[1], near.Lat, near.Lon) > longApartKM) {
			starts = append(starts, c)
		}
	}
	out := longFit{fit: Fit{Dir: 1, LossS: math.Inf(1)}, length: length, bursts: used}
	for _, c := range starts {
		point, value := nelderMead(score, [3][2]float64{c, {c[0] + 0.05, c[1]}, {c[0], c[1] + 0.07}})
		if value < out.fit.LossS {
			out.fit.Lat, out.fit.Lon = onGlobe(point[0], point[1])
			out.fit.LossS = value
		}
	}
	out.fit.AtBound = math.Abs(out.fit.Lat-rxLat) > halfLat || lonApart(out.fit.Lon, rxLon) > halfLon
	at, follow, found := newSite(out.fit.Lat, out.fit.Lon), 0, make([]float64, len(groups))
	for i, group := range groups {
		found[i] = longResiduals(at, group, periods, period, turn, res)
		for _, v := range res[:len(group)] {
			if math.Abs(v) < longFollowS {
				follow++
			}
		}
	}
	slices.Sort(found)
	out.period = (found[(len(found)-1)/2] + found[len(found)/2]) / 2
	out.follow = float64(follow) / float64(used)
	return out, true
}

// onGlobe is the same place in ordinary coordinates: a search may walk over a
// pole, or past 180 degrees.
func onGlobe(lat, lon float64) (float64, float64) {
	lat = math.Remainder(lat, 360)
	if math.Abs(lat) > 90 {
		lat, lon = math.Copysign(180, lat)-lat, lon+180
	}
	return lat, math.Remainder(lon, 360)
}

// EvaluateLong fits one radar to a quiet code's bursts at a period found among
// them, and judges the fit. Bursts must be in time order; give all the code's
// bursts of two or more replies, not only those of one family. It also returns
// the indexes of the bursts seen not to follow the radar, for another search.
//
// Radars turn clockwise (owner decision, 2026-12-10), so only that is tried.
func EvaluateLong(obs []Obs, period, rxLat, rxLon float64) (LongResult, []int, bool) {
	if len(obs) < LongMinBursts || !finite(period, rxLat, rxLon) || period <= 0 {
		return LongResult{}, nil, false
	}
	receiver := unit(rxLat, rxLon)
	all := make([]longBurst, 0, len(obs))
	for i, o := range obs {
		if !finite(o.T, o.Lat, o.Lon) {
			continue
		}
		pos := unit(o.Lat, o.Lon)
		all = append(all, longBurst{aircraft{pos, ellipsoid(o.Lat, o.Lon), o.T - chordKM(pos, receiver)/lightKMS}, o.ICAO, i, o.Lat, o.Lon})
	}
	first, ok := longSolve(all, period, rxLat, rxLon, longStarts, nil)
	if !ok {
		return LongResult{}, nil, false
	}
	pick := func(keep func(longBurst) bool) []longBurst {
		var out []longBurst
		for _, b := range all {
			if keep(b) {
				out = append(out, b)
			}
		}
		return out
	}
	best, beyond := first, func(longBurst) bool { return true }
	clearOf := func(b longBurst) bool { return DistanceKM(first.fit.Lat, first.fit.Lon, b.lat, b.lon) > longNearKM }
	own := all
	if away := pick(clearOf); len(away) >= LongMinBursts {
		beyond, own = clearOf, away
		if again, ok := longSolve(away, period, rxLat, rxLon, longStarts, &first.fit); ok {
			best = again
		}
	}
	result := LongResult{Fit: best.fit, PeriodS: best.period, Bursts: best.bursts, Follow: best.follow}
	if best.follow >= longMinFollow {
		middle, agreed := (own[0].t+own[len(own)-1].t)/2, 0
		for _, part := range []func(longBurst) bool{
			func(b longBurst) bool { return b.t < middle },
			func(b longBurst) bool { return b.t >= middle },
			func(b longBurst) bool { return b.icao%2 == 0 },
			func(b longBurst) bool { return b.icao%2 == 1 },
		} {
			away := -1.0
			if f, ok := longSolve(pick(func(b longBurst) bool { return beyond(b) && part(b) }), period, rxLat, rxLon, longStarts-1, nil); ok {
				away = DistanceKM(best.fit.Lat, best.fit.Lon, f.fit.Lat, f.fit.Lon)
				if away <= longAgreeKM {
					agreed++
				}
			}
			result.PartsKM = append(result.PartsKM, away)
		}
		result.Usable = agreed >= longAgreedParts && withinReach(best.fit, rxLat, rxLon)
	}
	return result, longRest(all, best, period), true
}

// longRest is the bursts timed and found not to be the placed radar's, by the
// caller's index. Those in stretches too thin to time are left out: most are the
// placed radar's, and another search would only find it again.
func longRest(all []longBurst, placed longFit, period float64) []int {
	at, periods := newSite(placed.fit.Lat, placed.fit.Lon), longPeriods(period, placed.length)
	turn, res := make([]float64, len(all)), make([]float64, len(all))
	var out []int
	groups, _ := longStretches(all, placed.length)
	for _, group := range groups {
		longResiduals(at, group, periods, period, turn, res)
		for i, b := range group {
			if math.Abs(res[i]) >= longLeaveS {
				out = append(out, b.at)
			}
		}
	}
	return out
}

// longMinExcess is how far above chance a period's support must be.
const longMinExcess = 0.3

// LongPeriod is the strongest period among a quiet code's bursts, if it stands
// out enough for a long fit.
func LongPeriod(obs []Obs) (float64, bool) {
	bursts := make([]BurstTime, len(obs))
	for i, o := range obs {
		bursts[i] = BurstTime{o.ICAO, o.T}
	}
	found := FindFamilies(bursts, 1)
	if len(found) == 0 || found[0].Explained-2*familyTolS/found[0].PeriodS < longMinExcess {
		return 0, false
	}
	return found[0].PeriodS, true
}
