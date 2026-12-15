package sitefit

import (
	"math"
	"slices"
	"sort"
)

// Period discovery for codes shared by several radars. It is a port of the
// offline period search validated on two captured hours (period_search and
// families in work/radar-site-fit/offline/common.py): intervals between nearby
// bursts of the same aircraft cluster at a radar's period and its multiples,
// so the period with the most excess support is taken, its bursts are removed
// and the search repeats.

const (
	familyTolS      = 0.04 // an interval belongs to a period within this
	periodLowS      = 3.0
	periodHighS     = 15.5
	periodBinS      = 0.004
	periodBins      = 3125 // bins from periodLowS to periodHighS+periodBinS
	pairAhead       = 4
	pairMinS        = 1.5
	pairMaxS        = 30.0
	minIntervals    = 50
	minFamilyExcess = 0.15
	maxSubmultiple  = 10
	// A search over more intervals than this uses an even subsample, to bound
	// the cost for the busiest codes.
	maxSearchIntervals = 60000
)

// BurstTime is one burst of one aircraft, in seconds on the IID's clock.
type BurstTime struct {
	ICAO uint32
	T    float64
}

// Family is one radar sharing the code.
type Family struct {
	PeriodS float64
	// Explained is the share of the searched intervals that fit PeriodS.
	Explained float64
	// Members indexes the input bursts that took part in an interval at PeriodS.
	Members []int
}

// foldAbs is the distance of x from the nearest multiple of p.
func foldAbs(x, p float64) float64 {
	v := x + p/2
	v -= p * math.Floor(v/p)
	return math.Abs(v - p/2)
}

// pairIntervals lists intervals between each burst and the next few bursts of
// the same aircraft, with the indices of the two bursts.
func pairIntervals(b []BurstTime) (dts []float64, first, second []int) {
	order := make([]int, len(b))
	for i := range order {
		order[i] = i
	}
	sort.Slice(order, func(x, y int) bool {
		a, c := b[order[x]], b[order[y]]
		if a.ICAO != c.ICAO {
			return a.ICAO < c.ICAO
		}
		return a.T < c.T
	})
	for k := 1; k <= pairAhead; k++ {
		for p := 0; p+k < len(order); p++ {
			x, y := order[p], order[p+k]
			if b[x].ICAO != b[y].ICAO {
				continue
			}
			if dt := b[y].T - b[x].T; dt > pairMinS && dt < pairMaxS {
				dts = append(dts, dt)
				first = append(first, x)
				second = append(second, y)
			}
		}
	}
	return dts, first, second
}

// percentile is the q quantile, q in [0, 1], by linear interpolation.
func percentile(values []float64, q float64) float64 {
	s := slices.Clone(values)
	slices.Sort(s)
	pos := q * float64(len(s)-1)
	lo := int(math.Floor(pos))
	if lo >= len(s)-1 {
		return s[len(s)-1]
	}
	return s[lo] + (pos-float64(lo))*(s[lo+1]-s[lo])
}

// periodSearch returns the best period for a set of intervals, the share of
// intervals it explains, and its excess over chance.
func periodSearch(dts []float64) (period, explained, excess float64, ok bool) {
	if len(dts) < minIntervals {
		return 0, 0, 0, false
	}
	if len(dts) > maxSearchIntervals {
		stride := (len(dts) + maxSearchIntervals - 1) / maxSearchIntervals
		sub := make([]float64, 0, maxSearchIntervals)
		for i := 0; i < len(dts); i += stride {
			sub = append(sub, dts[i])
		}
		dts = sub
	}
	hist := make([]float64, periodBins)
	populated := false
	for _, dt := range dts {
		for k := 1; k <= maxSubmultiple; k++ {
			c := dt / float64(k)
			if c < periodLowS {
				break
			}
			if c > periodHighS {
				continue
			}
			bin := min(int((c-periodLowS)/periodBinS), periodBins-1)
			hist[bin]++
			populated = true
		}
	}
	if !populated {
		return 0, 0, 0, false
	}
	floor := max(5, percentile(hist, 0.9))
	var trial, scores []float64
	best := math.Inf(-1)
	for i, h := range hist {
		if h < floor {
			continue
		}
		p := periodLowS + (float64(i)+0.5)*periodBinS
		near := 0
		for _, dt := range dts {
			if foldAbs(dt, p) < familyTolS {
				near++
			}
		}
		score := float64(near)/float64(len(dts)) - 2*familyTolS/p
		trial, scores = append(trial, p), append(scores, score)
		best = max(best, score)
	}
	if len(trial) == 0 || best <= 0 {
		return 0, 0, 0, false
	}
	// Among near-equal scores the longest period wins, which rejects
	// sub-multiples; within 30 ms of it the best score decides.
	top := math.Inf(-1)
	for i, s := range scores {
		if s >= 0.85*best {
			top = max(top, trial[i])
		}
	}
	period, bestScore := 0.0, math.Inf(-1)
	for i, s := range scores {
		if s >= 0.85*best && trial[i] > top-0.03 && s > bestScore {
			period, bestScore = trial[i], s
		}
	}
	for range 3 { // least-squares refinement on the intervals it explains
		var num, den float64
		for _, dt := range dts {
			k := math.Round(dt / period)
			if k > 0 && math.Abs(dt-k*period) < familyTolS {
				num += dt * k
				den += k * k
			}
		}
		if den == 0 {
			return 0, 0, 0, false
		}
		period = num / den
	}
	near := 0
	for _, dt := range dts {
		if foldAbs(dt, period) < familyTolS {
			near++
		}
	}
	explained = float64(near) / float64(len(dts))
	return period, explained, explained - 2*familyTolS/period, true
}

// FindFamilies finds up to count periods among the bursts of one IID, strongest
// first. Each burst is claimed by at most one family.
func FindFamilies(bursts []BurstTime, count int) []Family {
	var out []Family
	left := make([]int, len(bursts))
	for i := range left {
		left[i] = i
	}
	for len(out) < count {
		sub := make([]BurstTime, len(left))
		for i, idx := range left {
			sub[i] = bursts[idx]
		}
		dts, first, second := pairIntervals(sub)
		period, explained, excess, ok := periodSearch(dts)
		if !ok || excess < minFamilyExcess {
			break
		}
		member := make([]bool, len(left))
		for n, dt := range dts {
			if foldAbs(dt, period) < familyTolS {
				member[first[n]], member[second[n]] = true, true
			}
		}
		family := Family{PeriodS: period, Explained: explained}
		rest := left[:0:0]
		for i, idx := range left {
			if member[i] {
				family.Members = append(family.Members, idx)
			} else {
				rest = append(rest, idx)
			}
		}
		if len(family.Members) == 0 {
			break
		}
		out = append(out, family)
		left = rest
	}
	return out
}

// StrictMembers is the members of a family that take part in two or more
// intervals at its period, among the bursts FindFamilies was given. One
// interval is enough to join a family, and on a code where other radars send
// most of the bursts many join by a single chance pairing: II-11's 3.96 s
// family on the captures of 8 Dec had 11-14 % of its aircraft at the loss cap
// at the radar's place, which put the fit's loss at 18-20 ms; on these members
// it is 9 ms (.docs/development/far_radars_mirror_2026-12-15.md). Quiet
// families lose too many bursts this way to fit, so it is a second try only.
func StrictMembers(bursts []BurstTime, family Family) []int {
	dts, first, second := pairIntervals(bursts)
	hits := make([]int, len(bursts))
	for n, dt := range dts {
		if foldAbs(dt, family.PeriodS) < familyTolS {
			hits[first[n]]++
			hits[second[n]]++
		}
	}
	var out []int
	for _, idx := range family.Members {
		if hits[idx] >= 2 {
			out = append(out, idx)
		}
	}
	return out
}

// FitsPeriods reports which periods each burst fits, as bits in the order
// given: bit i is set when the burst took part in an interval at periods[i].
func FitsPeriods(bursts []BurstTime, periods []float64) []uint64 {
	out := make([]uint64, len(bursts))
	dts, first, second := pairIntervals(bursts)
	for n, dt := range dts {
		for i, period := range periods {
			if foldAbs(dt, period) < familyTolS {
				out[first[n]] |= 1 << i
				out[second[n]] |= 1 << i
			}
		}
	}
	return out
}
