package main

import (
	"math"
	"sort"

	"github.com/caiusseverus/adsb-dashboard/radar-core/burst"
	rcclock "github.com/caiusseverus/adsb-dashboard/radar-core/clock"
)

// A burst-disciplined radar model, run in the equal-lane shadow beside each
// lane's sync (owner request, 14 Dec 2026; replay evidence in
// .docs/development/period_smoothing_evidence_2026-12-14.md and
// work/radar-site-fit/replay/disciplined.py, which this follows).
//
// Each equal lane keeps its own model of where its radar's beam points: an
// angle and a turn rate, a two-state Kalman filter. It starts from the radar's
// listed period and the first burst, then every burst the lane gets by pulse
// pattern or as its code's only lane nudges it, by as much as the filter
// trusts the burst over its prediction, like a clock disciplined by an outside
// pulse. A burst more than disciplinedGateDeg from the prediction does not
// move it; disciplinedLose such bursts in a row, with none within the gate for
// disciplinedLoseS, restart it from the latest.
// Each burst is scored before it updates the model, beside the lane's own sync
// on the same bursts while that is usable. The minute's scores go into the
// lane's record. Nothing here changes what a lane does.

const (
	// The turn rate is held nearly fixed and the angle takes up the noise: a
	// radar's turn barely changes, and on the replays this predicts as well as a
	// looser rate (0.547/0.591 deg against 0.548/0.590) with a steady period.
	disciplinedQRate   = 1e-8 // turn-rate random walk, (deg/s)^2 per s
	disciplinedQPhase  = 1e-2 // angle random walk, deg^2 per s
	disciplinedR       = 1.0  // a burst's bearing noise, deg (sd)
	disciplinedGateDeg = 4.0
	disciplinedLose    = 8
	// ...and no burst within the gate for this long. Without it, short runs of
	// other radars' bursts on a shared code restarted models that were fine:
	// 4,500-7,200 restarts an hour on the replays, 87-90 with it.
	disciplinedLoseS = 60
	disciplinedWarmS = 600  // after a (re)start, not scored
	disciplinedGapS  = 1800 // a longer silence restarts the model
	disciplinedBackS = 60   // a burst this far before the last is a new receiver clock: restart
)

type disciplinedModel struct {
	on              bool
	angle, rate     float64 // deg at lastS; deg/s
	p               [2][2]float64
	lastS, startedS float64 // receiver seconds
	lastGoodS       float64 // the last burst within the gate
	missesInRow     int
	restarts        uint64
	ownPrev         *[3]float64 // the lane's sync model at its last usable burst: period s, epoch µs, offset deg

	// The minute's scores.
	own, model, modelJump, ownJump []float64 // |miss| deg on bursts with a usable sync; |change| deg
	extraNear, modelScored         int       // model within 10 deg while the sync is unusable; all scored
}

func (m *disciplinedModel) start(tS, bearing, periodS float64) {
	m.on, m.angle, m.rate = true, bearing, 360/periodS
	m.p = [2][2]float64{{disciplinedR * disciplinedR, 0}, {0, math.Pow(360/periodS*2e-3, 2)}}
	m.lastS, m.startedS, m.lastGoodS, m.missesInRow = tS, tS, tS, 0
}

// observe scores a burst at tS (receiver seconds) whose aircraft lies at
// bearing from the radar, then lets it nudge the model. own is the lane's
// sync model (period s, epoch µs, offset deg) when usable, else nil.
func (m *disciplinedModel) observe(tS, bearing, listedPeriodS float64, own *[3]float64) {
	var ownPred float64
	if own != nil {
		ownPred = own[2] + 360*(tS*1e6-own[1])/(own[0]*1e6)
		if m.ownPrev != nil {
			prev := m.ownPrev
			m.ownJump = append(m.ownJump, math.Abs(wrapDeg(ownPred-(prev[2]+360*(tS*1e6-prev[1])/(prev[0]*1e6)))))
		}
	}
	m.ownPrev = own

	if !m.on || tS < m.lastS-disciplinedBackS || tS-m.lastS > disciplinedGapS {
		if m.on {
			m.restarts++
		}
		m.start(tS, bearing, listedPeriodS)
		return
	}
	dt := tS - m.lastS // bursts can fire slightly out of order: a small negative step is allowed
	adt := math.Abs(dt)
	m.angle += m.rate * dt
	p := m.p
	m.p = [2][2]float64{
		{p[0][0] + dt*(p[1][0]+p[0][1]) + dt*dt*p[1][1] + disciplinedQPhase*adt + disciplinedQRate*adt*adt*adt/3,
			p[0][1] + dt*p[1][1] + disciplinedQRate*dt*adt/2},
		{p[1][0] + dt*p[1][1] + disciplinedQRate*dt*adt/2, p[1][1] + disciplinedQRate*adt},
	}
	m.lastS = tS
	y := wrapDeg(bearing - m.angle)

	scored := tS-m.startedS >= disciplinedWarmS
	if scored {
		m.modelScored++
		if own != nil {
			m.model = append(m.model, math.Abs(y))
			m.own = append(m.own, math.Abs(wrapDeg(bearing-ownPred)))
		} else if math.Abs(y) <= laneGateDeg {
			m.extraNear++
		}
	}
	if math.Abs(y) > disciplinedGateDeg {
		m.missesInRow++
		if m.missesInRow >= disciplinedLose && tS-m.lastGoodS >= disciplinedLoseS {
			m.restarts++
			m.start(tS, bearing, listedPeriodS)
		}
		return
	}
	m.missesInRow, m.lastGoodS = 0, tS
	s := m.p[0][0] + disciplinedR*disciplinedR
	k0, k1 := m.p[0][0]/s, m.p[1][0]/s
	m.angle += k0 * y
	m.rate += k1 * y
	if scored {
		m.modelJump = append(m.modelJump, math.Abs(k0*y))
	}
	p = m.p
	m.p = [2][2]float64{{(1 - k0) * p[0][0], (1 - k0) * p[0][1]}, {p[1][0] - k1*p[0][0], p[1][1] - k1*p[0][1]}}
}

// disciplinedScores is one minute's scores, for the lane log.
type disciplinedScores struct {
	N           int      `json:"n"`                 // bursts scored while the sync was usable
	OwnDeg      *float64 `json:"own_deg,omitempty"` // their median |miss| with the lane's sync
	ModelDeg    *float64 `json:"model_deg,omitempty"`
	OwnNear     int      `json:"own_near,omitempty"` // of N, within laneGateDeg
	ModelNear   int      `json:"model_near,omitempty"`
	ExtraNear   int      `json:"extra_near,omitempty"`       // model within laneGateDeg while the sync was unusable
	Scored      int      `json:"scored,omitempty"`           // all bursts the model scored
	ModelJump   *float64 `json:"model_jump_deg,omitempty"`   // median change of the model at a burst
	ModelJump95 *float64 `json:"model_jump95_deg,omitempty"` // 95th percentile
	OwnJump     *float64 `json:"own_jump_deg,omitempty"`     // the sync's model change between usable bursts
	OwnJump95   *float64 `json:"own_jump95_deg,omitempty"`
	PeriodS     float64  `json:"period_s,omitempty"` // the model's current period
	Restarts    uint64   `json:"restarts,omitempty"` // since the worker started
}

func quantileOf(values []float64, q float64) *float64 {
	if len(values) == 0 {
		return nil
	}
	sorted := append([]float64(nil), values...)
	sort.Float64s(sorted)
	v := sorted[int(q*float64(len(sorted)-1)+0.5)]
	return &v
}

func countNear(values []float64) int {
	n := 0
	for _, v := range values {
		if v <= laneGateDeg {
			n++
		}
	}
	return n
}

func (m *disciplinedModel) take() *disciplinedScores {
	if !m.on {
		return nil
	}
	scores := &disciplinedScores{
		N: len(m.model), OwnDeg: quantileOf(m.own, 0.5), ModelDeg: quantileOf(m.model, 0.5),
		OwnNear: countNear(m.own), ModelNear: countNear(m.model), ExtraNear: m.extraNear, Scored: m.modelScored,
		ModelJump: quantileOf(m.modelJump, 0.5), ModelJump95: quantileOf(m.modelJump, 0.95),
		OwnJump: quantileOf(m.ownJump, 0.5), OwnJump95: quantileOf(m.ownJump, 0.95), Restarts: m.restarts,
	}
	if m.rate > 0 {
		scores.PeriodS = 360 / m.rate
	}
	m.own, m.model, m.modelJump, m.ownJump = m.own[:0], m.model[:0], m.modelJump[:0], m.ownJump[:0]
	m.extraNear, m.modelScored = 0, 0
	return scores
}

// discipline gives a burst routed to an equal lane by pulse pattern or as its
// code's only lane to the lane's disciplined model. The caller holds burstMu.
func (e *engine) discipline(lane *radarLane, f *burst.FiredBurst) {
	if lane.radar.periodS <= 0 {
		return
	}
	position := e.positions.SnapshotAt(f.ICAO, rcclock.Now())
	if !position.Present || !position.Fresh {
		return
	}
	bearing := bearingDeg(lane.origin.Lat, lane.origin.Lon, position.Lat, position.Lon)
	var own *[3]float64
	if laneUsable(lane.state) {
		if periodS, epochUS, offsetDeg, _, ok := lane.state.BeamPhase(); ok && periodS > 0 {
			own = &[3]float64{periodS, epochUS, offsetDeg}
		}
	}
	e.equalCounts[lane].disciplined.observe(f.CentroidUS/1e6, bearing, lane.radar.periodS, own)
}
