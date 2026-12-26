package sitefit

import "math"

// Telling radars apart once one is placed. Two radars on a code that turn at
// nearly the same rate (4.004 and 4.010 s on code 7) give intervals that fit
// one period within familyTolS for several turns, so FindFamilies merges them
// and finds a period between the two. Once the fit has placed one of them,
// its bursts line up at one phase of its turn and the other radar's do not:
// the period that lines them up best is that radar's own, and the bursts far
// from that phase belong to something else and can be searched again.

const (
	splitBins     = 200
	splitWindow   = 9     // bins summed for a radar's bursts: ±0.0225 turn
	splitOnTurn   = 0.025 // this close to the radar's phase: its own burst
	splitOffTurn  = 0.05  // further than this: another radar's; between the two, neither
	splitSpan     = 0.003 // relative period range searched either side
	splitMaxDrift = 0.004 // turns of phase drift allowed across the bursts per period step
	splitMaxSteps = 2000
	// SplitMinShare is the share of bursts that must line up before a split is
	// trusted; bursts at random phases give splitWindow/splitBins, 4.5 %.
	SplitMinShare = 0.15
)

// Split is one radar's bursts told from the rest by their phase at its site.
type Split struct {
	PeriodS float64 // the period that lines the radar's bursts up best
	Share   float64 // share of the bursts within ±0.0225 turn of its phase
	On      []int   // indexes of the bursts within splitOnTurn of its phase
	Off     []int   // indexes of those beyond splitOffTurn
}

// SplitByPhase finds the period near period that best lines obs up at the
// fitted site, and divides obs by their distance from that phase. obs need
// not be in order.
func SplitByPhase(obs []Obs, fit Fit, period float64) (Split, bool) {
	if len(obs) == 0 || !finite(period, fit.Lat, fit.Lon) || period <= 0 || fit.Dir == 0 {
		return Split{}, false
	}
	at := newSite(fit.Lat, fit.Lon)
	turn := make([]float64, len(obs)) // bearing from the site, in turns, signed by direction
	first, last := math.Inf(1), math.Inf(-1)
	for i, o := range obs {
		turn[i] = float64(fit.Dir) * at.turnAt(ellipsoid(o.Lat, o.Lon))
		first, last = min(first, o.T), max(last, o.T)
	}
	// Phase drifts by span·dP/P² turns across the bursts for a period error dP.
	span := max(last-first, period)
	step := splitMaxDrift * period * period / span
	low, high := period*(1-splitSpan), period*(1+splitSpan)
	if n := (high - low) / step; n > splitMaxSteps {
		step = (high - low) / splitMaxSteps
	}
	var counts [splitBins]float64
	score := func(p float64) (float64, int) {
		counts = [splitBins]float64{}
		for i, o := range obs {
			phase := (o.T-first)/p - turn[i]
			phase -= math.Floor(phase)
			counts[min(int(phase*splitBins), splitBins-1)]++
		}
		best, peak, sum := -1.0, 0, 0.0
		for i := range splitWindow {
			sum += counts[i]
		}
		for i := range splitBins {
			if sum > best {
				best, peak = sum, i
			}
			sum += counts[(i+splitWindow)%splitBins] - counts[i]
		}
		return best / float64(len(obs)), peak
	}
	bestP, best := period, -1.0
	for p := low; p <= high; p += step {
		if s, _ := score(p); s > best {
			bestP, best = p, s
		}
	}
	for p := bestP - step; p <= bestP+step; p += step / 5 {
		if s, _ := score(p); s > best {
			bestP, best = p, s
		}
	}
	_, peak := score(bestP)
	centre := (float64(peak) + float64(splitWindow)/2) / splitBins
	// A whole plateau of periods lines the bursts up; the drift of the
	// lined-up bursts' phases over time gives the middle of it.
	window := float64(splitWindow) / 2 / splitBins
	for range 2 {
		var n, st, sr, stt, str float64
		for i, o := range obs {
			r := (o.T-first)/bestP - turn[i] - centre
			r -= math.Round(r)
			if math.Abs(r) > window {
				continue
			}
			x := o.T - first
			n, st, sr, stt, str = n+1, st+x, sr+r, stt+x*x, str+x*r
		}
		den := n*stt - st*st
		if n < 3 || den <= 0 {
			break
		}
		slope := (n*str - st*sr) / den // turns per second: 1/bestP - 1/true period
		centre += (sr - slope*st) / n
		bestP = 1 / (1/bestP - slope)
	}
	out := Split{PeriodS: bestP}
	within := 0
	for i, o := range obs {
		phase := (o.T-first)/bestP - turn[i] - centre
		phase -= math.Round(phase)
		d := math.Abs(phase)
		if d <= window {
			within++
		}
		switch {
		case d <= splitOnTurn:
			out.On = append(out.On, i)
		case d > splitOffTurn:
			out.Off = append(out.Off, i)
		}
	}
	// At the final period and phase, not at those they were refined from.
	out.Share = float64(within) / float64(len(obs))
	return out, true
}
