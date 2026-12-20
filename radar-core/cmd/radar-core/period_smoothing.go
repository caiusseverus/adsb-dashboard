package main

import (
	"math"
	"sort"
	"time"

	"github.com/caiusseverus/adsb-dashboard/radar-core/burst"
	rcclock "github.com/caiusseverus/adsb-dashboard/radar-core/clock"
)

// Period smoothing, measured in the equal-lane shadow (owner request, 14 Dec
// 2026; evidence so far in .docs/development/period_smoothing_evidence_2026-12-14.md).
//
// A radar's turn hardly changes from sweep to sweep, yet a sync's refined
// period moves by hundreds of µs a minute. Each equal lane keeps the trailing
// 10- and 30-minute medians of its own beam period, sampled while it is usable.
// Every burst reaching the lane by pulse pattern or as its code's only lane
// (routes that do not depend on the phase) is scored before the lane learns from
// it: how far the aircraft is from the predicted beam with the lane's own
// period, and with each median, the epoch and offset being the lane's own in
// all three. Scores are logged with the lane each minute. Nothing here changes
// what a lane does.

const (
	smoothShortS   = 10 * 60
	smoothLongS    = 30 * 60
	smoothMinShare = 0.5 // of a window that must hold samples before its median is used
)

type periodSample struct {
	at      float64 // wall seconds
	periodS float64
}

type periodSmoothing struct {
	samples         []periodSample
	short, long     float64 // the medians; 0 until enough samples
	plain, sm, lm   []float64
	scored, skipped uint64
	phase           phaseSmoothing
}

// sample records a usable lane's beam period and refreshes the medians.
func (p *periodSmoothing) sample(now float64, periodS float64) {
	p.samples = append(p.samples, periodSample{now, periodS})
	cut := 0
	for cut < len(p.samples) && now-p.samples[cut].at > smoothLongS {
		cut++
	}
	p.samples = p.samples[cut:]
	p.short = p.median(now, smoothShortS)
	p.long = p.median(now, smoothLongS)
}

func (p *periodSmoothing) median(now, windowS float64) float64 {
	var values []float64
	for _, s := range p.samples {
		if now-s.at <= windowS {
			values = append(values, s.periodS)
		}
	}
	// Samples come every analysis (5 s); ask for half the window's worth.
	if float64(len(values)) < smoothMinShare*windowS/rotationAnalysisInterval.Seconds() {
		return 0
	}
	sort.Float64s(values)
	return values[len(values)/2]
}

// score measures a burst against the lane's phase with each period, before the
// lane is fed it. The caller holds burstMu.
func (e *engine) scorePeriods(lane *radarLane, f *burst.FiredBurst) {
	p := &e.equalCounts[lane].smoothing
	if burstTap != nil {
		e.tapBurst(lane, f)
	}
	if e.syncMode != syncDisciplined {
		e.discipline(lane, f, false) // in the disciplined mode every routed burst reaches it (learnRouted)
	}
	if p.short <= 0 || p.long <= 0 || !laneUsable(lane.state) {
		p.skipped++
		return
	}
	periodS, epochUS, offsetDeg, _, ok := lane.state.BeamPhase()
	position := e.positions.SnapshotAt(f.ICAO, rcclock.Now())
	if !ok || !position.Present || !position.Fresh {
		p.skipped++
		return
	}
	bearing := bearingDeg(lane.origin.Lat, lane.origin.Lon, position.Lat, position.Lon)
	off := func(period float64) float64 {
		predicted := offsetDeg + 360*(f.CentroidUS-epochUS)/(period*1e6)
		return math.Abs(math.Remainder(bearing-predicted, 360))
	}
	p.scored++
	p.plain = append(p.plain, off(periodS))
	p.sm = append(p.sm, off(p.short))
	p.lm = append(p.lm, off(p.long))
	p.phase.score(off(periodS), bearing, f.CentroidUS)
}

// periodScores is one minute's scores, for the lane log; it clears them.
type periodScores struct {
	N         int      `json:"n"`
	Skipped   uint64   `json:"skipped,omitempty"`
	ShortS    float64  `json:"median10_s,omitempty"`
	LongS     float64  `json:"median30_s,omitempty"`
	PlainDeg  *float64 `json:"plain_deg,omitempty"` // median |off| with the lane's own period
	ShortDeg  *float64 `json:"median10_deg,omitempty"`
	LongDeg   *float64 `json:"median30_deg,omitempty"`
	PlainNear int      `json:"plain_near,omitempty"` // of N, within laneGateDeg
	ShortNear int      `json:"median10_near,omitempty"`
	LongNear  int      `json:"median30_near,omitempty"`
	// Phase smoothing (phase_smoothing.go), on the bursts scored once all three fits were ready:
	// the lane's own phase, then the 2-, 5- and 10-minute fits.
	PhaseN    int         `json:"phase_n,omitempty"`
	PhaseDeg  [4]*float64 `json:"phase_deg,omitempty"`
	PhaseNear [4]int      `json:"phase_near,omitempty"`
}

func (p *periodSmoothing) take() *periodScores {
	scores := &periodScores{N: len(p.plain), Skipped: p.skipped, ShortS: p.short, LongS: p.long}
	med := func(values []float64) (*float64, int) {
		if len(values) == 0 {
			return nil, 0
		}
		near := 0
		for _, v := range values {
			if v <= laneGateDeg {
				near++
			}
		}
		sorted := append([]float64(nil), values...)
		sort.Float64s(sorted)
		m := sorted[len(sorted)/2]
		return &m, near
	}
	scores.PlainDeg, scores.PlainNear = med(p.plain)
	scores.ShortDeg, scores.ShortNear = med(p.sm)
	scores.LongDeg, scores.LongNear = med(p.lm)
	scores.PhaseN = len(p.phase.scores[0])
	for i := range p.phase.scores {
		scores.PhaseDeg[i], scores.PhaseNear[i] = med(p.phase.scores[i])
		p.phase.scores[i] = p.phase.scores[i][:0]
	}
	p.plain, p.sm, p.lm, p.skipped = p.plain[:0], p.sm[:0], p.lm[:0], 0
	return scores
}

// samplePeriods records each usable equal lane's beam period. The caller
// holds burstMu.
func (e *engine) samplePeriods(now time.Time) {
	at := float64(now.UnixNano()) / 1e9
	for _, list := range e.equalLanes {
		for _, lane := range list {
			if !laneUsable(lane.state) {
				continue
			}
			if periodS, epochUS, offsetDeg, _, ok := lane.state.BeamPhase(); ok && periodS > 0 {
				p := &e.equalCounts[lane].smoothing
				p.sample(at, periodS)
				p.phase.sample(at, epochUS, offsetDeg, p.long)
			}
		}
	}
}

// burstTap, when set (replay experiments only; nil live), sees every burst
// scorePeriods is given, with the aircraft's bearing from the lane's radar and
// the lane's model at that moment, usable or not.
var burstTap func(lane *radarLane, f *burst.FiredBurst, bearingDeg float64, usable bool, periodS, epochUS, offsetDeg float64, haveModel bool)

func (e *engine) tapBurst(lane *radarLane, f *burst.FiredBurst) {
	position := e.positions.SnapshotAt(f.ICAO, rcclock.Now())
	if !position.Present || !position.Fresh {
		return
	}
	bearing := bearingDeg(lane.origin.Lat, lane.origin.Lon, position.Lat, position.Lon)
	periodS, epochUS, offsetDeg, _, ok := lane.state.BeamPhase()
	burstTap(lane, f, bearing, laneUsable(lane.state), periodS, epochUS, offsetDeg, ok)
}
