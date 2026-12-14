package main

import (
	"math"
	"sort"
)

// Phase smoothing, measured beside period smoothing in the equal-lane shadow
// (owner request, 14 Dec 2026). A sync re-fits its phase at every update, and on
// code 1 one update moved the predicted beam by 5-68 ms with the period unchanged.
//
// Each usable equal lane's phase updates (epoch, offset) are kept for 10
// minutes. Over the last 2, 5 and 10 minutes they are fitted with a robust line
// (Theil-Sen): the beam angle less what the lane's 30-minute median period
// predicts, against arrival time. Its level is the smoothed phase; its slope, a
// period correction from the same updates. A burst is scored against each line
// beside the lane's own phase, on the same bursts. Nothing here changes a lane.

var phaseWindowsS = [3]float64{120, 300, 600}

const (
	phaseMinSamples = 6
	phaseMinSpan    = 0.5 // of a window the samples must span
)

type phaseSample struct {
	at        float64 // wall seconds
	epochUS   float64
	offsetDeg float64
}

// phaseFit predicts the beam angle at t as alpha + beta*(t-t0) + 360*(t-t0)/period.
type phaseFit struct {
	ok      bool
	t0US    float64
	alpha   float64 // degrees
	beta    float64 // degrees per µs
	periodS float64
}

func (f phaseFit) predict(tUS float64) float64 {
	dt := tUS - f.t0US
	return f.alpha + f.beta*dt + 360*dt/(f.periodS*1e6)
}

type phaseSmoothing struct {
	samples []phaseSample
	fits    [3]phaseFit
	// scores[0] is the lane's own phase on the bursts scored here; 1-3 the fits.
	scores [4][]float64
}

func wrapDeg(d float64) float64 { return math.Remainder(d, 360) }

// sample records a phase update, if it is new, and refits each window against
// periodS (the lane's long median period; nothing is fitted without one).
func (p *phaseSmoothing) sample(now, epochUS, offsetDeg, periodS float64) {
	if n := len(p.samples); n > 0 && p.samples[n-1].epochUS == epochUS && p.samples[n-1].offsetDeg == offsetDeg {
		// unchanged
	} else {
		if n > 0 && epochUS < p.samples[n-1].epochUS-60e6 {
			p.samples = p.samples[:0] // the arrival clock went back
		}
		p.samples = append(p.samples, phaseSample{now, epochUS, offsetDeg})
	}
	cut := 0
	for cut < len(p.samples) && now-p.samples[cut].at > phaseWindowsS[len(phaseWindowsS)-1] {
		cut++
	}
	p.samples = p.samples[cut:]
	for i, window := range phaseWindowsS {
		p.fits[i] = fitPhase(p.samples, now, window, periodS)
	}
}

func fitPhase(samples []phaseSample, now, windowS, periodS float64) phaseFit {
	if periodS <= 0 {
		return phaseFit{}
	}
	var in []phaseSample
	for _, s := range samples {
		if now-s.at <= windowS {
			in = append(in, s)
		}
	}
	if len(in) < phaseMinSamples || in[len(in)-1].at-in[0].at < phaseMinSpan*windowS {
		return phaseFit{}
	}
	t0 := in[len(in)-1].epochUS
	d := make([]float64, len(in))
	var sine, cosine float64
	for i, s := range in {
		d[i] = wrapDeg(s.offsetDeg - 360*(s.epochUS-t0)/(periodS*1e6))
		sine += math.Sin(d[i] * math.Pi / 180)
		cosine += math.Cos(d[i] * math.Pi / 180)
	}
	centre := math.Atan2(sine, cosine) * 180 / math.Pi
	for i := range d {
		d[i] = centre + wrapDeg(d[i]-centre)
	}
	var slopes []float64
	for i := range in {
		for j := i + 1; j < len(in); j++ {
			if dt := in[j].epochUS - in[i].epochUS; math.Abs(dt) >= 1e6 {
				slopes = append(slopes, (d[j]-d[i])/dt)
			}
		}
	}
	if len(slopes) == 0 {
		return phaseFit{}
	}
	beta := medianOf(slopes)
	levels := make([]float64, len(in))
	for i, s := range in {
		levels[i] = d[i] - beta*(s.epochUS-t0)
	}
	return phaseFit{ok: true, t0US: t0, alpha: medianOf(levels), beta: beta, periodS: periodS}
}

func medianOf(values []float64) float64 {
	sorted := append([]float64(nil), values...)
	sort.Float64s(sorted)
	return sorted[len(sorted)/2]
}

// score adds a burst's misses with the lane's own phase (ownOff) and each fit,
// when all three fits are ready, so all four are scored on the same bursts.
func (p *phaseSmoothing) score(ownOff, bearing, arrivalUS float64) {
	for _, fit := range p.fits {
		if !fit.ok {
			return
		}
	}
	p.scores[0] = append(p.scores[0], ownOff)
	for i, fit := range p.fits {
		p.scores[i+1] = append(p.scores[i+1], math.Abs(wrapDeg(bearing-fit.predict(arrivalUS))))
	}
}
