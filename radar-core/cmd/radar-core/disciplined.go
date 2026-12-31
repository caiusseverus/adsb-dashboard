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
// angle and a turn rate, a two-state Kalman filter. Every burst the lane gets
// by pulse pattern or as its code's only lane nudges it, by as much as the
// filter trusts the burst over its prediction, like a clock disciplined by an
// outside pulse. A burst more than disciplinedGateDeg from the prediction does
// not move it; disciplinedLose such bursts in a row, with none within the gate
// for disciplinedLoseS, mean the model has lost its radar and must start again.
//
// A model starts (and starts again) from the lane's sync when that is usable:
// its predicted beam and period. Otherwise it waits until the bursts of the
// last disciplinedSeedS, carried forward to now at the listed period, gather
// around the newest: at least disciplinedSeedMin of them, and at least
// disciplinedSeedShare of all waiting or more than chance explains (seedNeeded),
// over at least two turns. A radar seen
// turning at more than one speed (Arleuf on II-7: 7.78 and 7.855 s,
// .docs/development/ii7_arleuf_two_speeds_2026-12-20.md) has the bursts carried
// forward at each, and the model starts at the speed that gathers most. It never
// starts from one burst:
// the burst that loses a model is a miss, most likely another radar's, and a
// model started from it was lost again within a minute (19 Dec 2026: most
// restarts in eight replays, .docs/development/disciplined_evidence_2026-12-19.md).
//
// A model can also hold on to the wrong radar: once it sits on another radar's
// beam, that radar's bursts keep it going and the lost rule never fires. It
// shows as a loose fit, because the bursts are timed from another place: the
// median miss of its last disciplinedFitN bursts within laneGateDeg was 0.65-
// 0.77 deg on good models and 2.5-35 deg on locked ones (routing replay, 19 Dec,
// same file). usable says whether the model may be trusted; past
// disciplinedLooseRestartDeg it starts again.
// Each burst is scored before it updates the model, beside the lane's own sync
// on the same bursts while that is usable. The minute's scores go into the
// lane's record. Nothing here changes what a lane does.

const (
	// The turn rate is held nearly fixed and the angle takes up the noise: a
	// radar's turn barely changes, and on the replays this predicts as well as a
	// looser rate (0.547/0.591 deg against 0.548/0.590) with a steady period.
	disciplinedQRate = 1e-8 // turn-rate random walk, (deg/s)^2 per s
	// Some radars change speed for tens of seconds at a time: Newquay (II-1)
	// runs 0.25-0.4 deg/s fast or slow and its bursts, its own included, all miss
	// one way until the fit test restarts it (cap3, 20 Dec 2026). When nearly
	// all of the last disciplinedBoostN misses of bursts with its own pulse
	// pattern share a sign and their mean (each clipped to disciplinedGateDeg)
	// passes disciplinedBoostDeg, the rate may move freely for
	// disciplinedBoostS. On the cap3 replay this took Newquay from 8 restarts in
	// two hours to 1 and left Lakenheath as it was.
	disciplinedQRateBoost = 3e-4
	disciplinedBoostS     = 15.0
	disciplinedBoostN     = 8
	disciplinedBoostSame  = 7
	disciplinedBoostDeg   = 1.0
	disciplinedQPhase     = 1e-2 // angle random walk, deg^2 per s
	disciplinedR          = 1.0  // a burst's bearing noise, deg (sd)
	disciplinedGateDeg    = 4.0
	disciplinedLose       = 8
	// ...and no burst within the gate for this long. Without it, short runs of
	// other radars' bursts on a shared code restarted models that were fine:
	// 4,500-7,200 restarts an hour on the replays, 87-90 with it.
	disciplinedLoseS = 60
	disciplinedWarmS = 600  // after a (re)start, not scored
	disciplinedGapS  = 1800 // a longer silence restarts the model
	disciplinedBackS = 60   // a burst this far before the last is a new receiver clock: restart
	// Without a usable sync, a model starts once enough of the bursts waiting
	// agree with the newest at the listed period (within disciplinedGateDeg).
	// The share matters on a busy lane: among 40 unrelated bursts, three agree
	// by chance most of the time, a fifth of them practically never.
	disciplinedSeedMin   = 3
	disciplinedSeedShare = 0.4
	// A distant radar's bursts are often under a fifth of those on a shared code,
	// so fewer than the share will do when unrelated bursts would agree that well
	// with a chance below disciplinedSeedChance (see seedNeeded).
	disciplinedSeedSureMin = 6
	disciplinedSeedChance  = 1e-8
	disciplinedSeedS       = 120
	disciplinedSeedKeep    = 64 // candidate bursts kept while waiting

	// The fit test: the median miss of the last disciplinedFitN bursts within
	// laneGateDeg of the model. At disciplinedLooseDeg it caught 73-100 % of
	// locked minutes and flagged 0.3-0.6 % of good ones.
	disciplinedFitN            = 30
	disciplinedFitMinN         = 10 // fewer: judged by how it started
	disciplinedLooseDeg        = 1.5
	disciplinedLooseRestartDeg = 3.0
	// A wide beam scatters a radar's own bursts: a burst of one or two replies
	// can come from anywhere in it. II-14/48 (10.4 deg, one reply a burst) missed
	// by 2.1 deg on its own beam, so it was never usable and restarted 300 times
	// an hour; in a day's logs every radar with a fit looser than 1.5 deg had a
	// beam over 7 deg (21 Dec 2026). So past disciplinedWideBeamDeg both limits
	// grow with the beam, up to disciplinedWideMax times and, for the restart,
	// disciplinedWideRestartDeg. On cap1-cap4 those radars went from 68 to 75 %
	// usable with half the restarts. The same looser limits for every radar did
	// better still but accepted radars listed 30 km from their place twice as
	// often (.docs/development/wide_beam_limits_2026-12-21.md).
	disciplinedWideBeamDeg    = 6.0
	disciplinedWideMax        = 5.0 / 3
	disciplinedWideRestartDeg = 4.0
	// A model started from a usable sync is trusted this long (arrival clock)
	// before it must show a fit of its own: II-1/4 on dev (20 Dec 2026), heard
	// once every few minutes, stayed "usable" for half an hour on its start alone.
	disciplinedSyncTrustS = 60.0
)

type disciplinedModel struct {
	on              bool
	angle, rate     float64 // deg at lastS; deg/s
	p               [2][2]float64
	lastS, startedS float64 // receiver seconds
	lastGoodS       float64 // the last burst within the gate
	missesInRow     int
	restarts        uint64
	restartsBy      restartReasons
	ownPrev         *[3]float64 // the lane's sync model at its last usable burst: period s, epoch µs, offset deg
	// While a model is waiting to start: true once it has had one (so its
	// minute records go on), and the bursts it may start from.
	waiting    bool
	candidates []seedBurst
	fromSync   bool // started from a usable sync, so usable before its fit window fills
	// The radar's other speeds (periods s) besides the listed one, from the radar
	// list; a start from bursts tries each.
	otherSpeedsS []float64
	beamDeg      float64   // the radar's beam width, from the radar list; 0 if not known
	fit          []float64 // |miss| of the latest bursts within laneGateDeg, oldest first
	signed       []float64 // the latest disciplinedBoostN of those misses, signed and clipped
	boostUntil   float64   // receiver s: the rate may move freely until then
	usableN      int       // the minute's bursts seen while usable

	// The minute's scores.
	own, model, modelJump, ownJump []float64 // |miss| deg on bursts with a usable sync; |change| deg
	extraNear, modelScored         int       // model within 10 deg while the sync is unusable; all scored
}

// restartReasons counts a model's restarts since the worker started, by what
// set them off. Lost counts those where the model had stopped matching its
// bursts; of them, LostSyncUsable came while the lane's own sync was usable,
// so the sync still held a radar the model had let go of, and LostWarm came
// after the model's warm-up, so a model that had been running.
type restartReasons struct {
	Gap            uint64 `json:"gap,omitempty"`   // no burst for disciplinedGapS
	Loose          uint64 `json:"loose,omitempty"` // its fit past disciplinedLooseRestartDeg: most likely on another radar
	Clock          uint64 `json:"clock,omitempty"` // a burst from before the last: a new receiver clock
	Lost           uint64 `json:"lost,omitempty"`  // disciplinedLose misses in a row, none within the gate for disciplinedLoseS
	LostSyncUsable uint64 `json:"lost_sync_usable,omitempty"`
	LostWarm       uint64 `json:"lost_warm,omitempty"`
	Strayed        uint64 `json:"strayed,omitempty"` // refused bursts agreed on another beam, and none on its own
	Moved          uint64 `json:"moved,omitempty"`   // its radar's place moved by fitOriginMoveM or more
}

// seedBurst is a burst a waiting model may start from: receiver s, deg.
type seedBurst struct{ tS, bearing float64 }

// syncBeam is where a lane's sync (period s, epoch µs, offset deg) says the
// beam points at tS.
func syncBeam(own *[3]float64, tS float64) float64 {
	return wrapDeg(own[2] + 360*(tS*1e6-own[1])/(own[0]*1e6))
}

// acquire starts the model at tS if it can: from the lane's sync when that is
// usable, else from the bursts waiting (see the type's comment), this one the
// newest, at whichever of the radar's speeds gathers most of them. It says
// whether the model started.
func (m *disciplinedModel) acquire(tS, bearing, listedPeriodS float64, own *[3]float64) bool {
	if own != nil {
		m.candidates = m.candidates[:0]
		m.start(tS, syncBeam(own, tS), own[0])
		m.fromSync = true
		return true
	}
	keep := m.candidates[:0]
	for _, c := range m.candidates {
		if tS-c.tS <= disciplinedSeedS && c.tS <= tS {
			keep = append(keep, c)
		}
	}
	if len(keep) == disciplinedSeedKeep {
		keep = append(keep[:0], keep[1:]...)
	}
	m.candidates = append(keep, seedBurst{tS, bearing})
	bestN, bestPeriodS, bestOff := 0, 0.0, 0.0
	for i, periodS := range append([]float64{listedPeriodS}, m.otherSpeedsS...) {
		if i > 0 && math.Abs(periodS/listedPeriodS-1) < 0.005 {
			continue // the listed period already
		}
		if members, off, ok := m.gather(tS, bearing, periodS); ok && members > bestN {
			bestN, bestPeriodS, bestOff = members, periodS, off
		}
	}
	if bestN == 0 {
		return false
	}
	m.candidates = m.candidates[:0]
	m.start(tS, wrapDeg(bearing+bestOff), bestPeriodS)
	return true
}

// strayed keeps a burst that was refused for lying off the beam, and says whether the model started again from
// those: once nothing has agreed with it for disciplinedLoseS and they pass a start's own tests at the listed
// period. Refused bursts never reach observe, so without this a beam that jumped was held until the model fell
// silent (disciplinedGapS). Another radar's bursts seldom pass: they turn at their own period.
func (m *disciplinedModel) strayed(tS, bearing, listedPeriodS float64) bool {
	if tS-m.lastGoodS < disciplinedLoseS {
		m.candidates = m.candidates[:0]
		return false
	}
	if !m.acquire(tS, bearing, listedPeriodS, nil) {
		return false
	}
	m.restarts++
	m.restartsBy.Strayed++
	return true
}

// seedNeeded is how many of n waiting bursts, the newest among them, must agree
// for a model to start: disciplinedSeedShare of them, or, if that is fewer, as
// many as unrelated bursts would reach with a chance below disciplinedSeedChance.
var seedNeeded = func() (needed [disciplinedSeedKeep + 1]int) {
	const p = 2 * disciplinedGateDeg / 360 // an unrelated burst agrees with the newest
	for n := 1; n <= disciplinedSeedKeep; n++ {
		needed[n] = max(disciplinedSeedMin, int(math.Ceil(disciplinedSeedShare*float64(n))))
		// The chance that at least k of the other n-1 agree, adding from the top.
		term, tail := math.Pow(p, float64(n-1)), 0.0
		for k := n - 1; k+1 >= disciplinedSeedSureMin; k-- {
			tail += term
			if tail >= disciplinedSeedChance {
				break
			}
			needed[n] = min(needed[n], k+1)
			term *= float64(k) / float64(n-k) * (1 - p) / p
		}
	}
	return needed
}()

// gather carries each waiting burst forward to tS at periodS and counts those
// within disciplinedGateDeg of the newest (at bearing): how many, their mean
// offset, and whether they pass the seed tests.
func (m *disciplinedModel) gather(tS, bearing, periodS float64) (int, float64, bool) {
	members, sum, earliest := 0, 0.0, tS
	for _, c := range m.candidates {
		off := wrapDeg(c.bearing + 360*(tS-c.tS)/periodS - bearing)
		if math.Abs(off) <= disciplinedGateDeg {
			members++
			sum += off
			earliest = math.Min(earliest, c.tS)
		}
	}
	ok := members >= seedNeeded[len(m.candidates)] && tS-earliest >= 2*periodS
	return members, sum / math.Max(float64(members), 1), ok
}

// fitDeg is the median miss of the model's latest bursts within laneGateDeg,
// and whether there are enough of them to say.
func (m *disciplinedModel) fitDeg() (float64, bool) {
	if len(m.fit) < disciplinedFitMinN {
		return 0, false
	}
	return *quantileOf(m.fit, 0.5), true
}

// wide is how many times the usual fit limits the radar's beam width allows.
func (m *disciplinedModel) wide() float64 {
	return min(disciplinedWideMax, max(1, m.beamDeg/disciplinedWideBeamDeg))
}

// looseDeg is the loosest fit at which the model is usable, deg.
func (m *disciplinedModel) looseDeg() float64 { return disciplinedLooseDeg * m.wide() }

// looseRestartDeg is the fit past which the model starts again, deg.
func (m *disciplinedModel) looseRestartDeg() float64 {
	return min(disciplinedWideRestartDeg, disciplinedLooseRestartDeg*m.wide())
}

// usableAt says whether the model may be trusted, at nowS on the arrival clock,
// to say where its radar's beam points: running and fitting its latest bursts
// tightly. One started from a usable sync is trusted at once, for
// disciplinedSyncTrustS, and after that once it has disciplinedFitMinN fit
// bursts; one started from bursts once its fit window is full. (Waiting for the
// scoring warm-up instead kept models unusable for 6-9 % of the time their sync
// was usable: routing replay, 19 Dec.)
func (m *disciplinedModel) usableAt(nowS float64) bool {
	if !m.on || m.silentAt(nowS) {
		return false
	}
	if fit, ok := m.fitDeg(); ok {
		return fit <= m.looseDeg() && (m.fromSync || len(m.fit) == disciplinedFitN)
	}
	return m.fromSync && nowS-m.startedS < disciplinedSyncTrustS
}

// silentAt says whether the model has had no burst of its own for so long that
// its beam means nothing any more. Routing must then give it bursts again,
// wherever they lie: it starts again from them (observeBurst).
func (m *disciplinedModel) silentAt(nowS float64) bool { return nowS-m.lastS > disciplinedGapS }

// Why a model is not usable, for RADAR_SYNC's NotUsable in the disciplined
// sync mode; "" when it is.
const (
	modelWaiting = "model_waiting" // not running: waiting for a usable sync or agreeing bursts
	modelFilling = "model_filling" // not yet enough fit bursts: window not full, or a sync start's trust ran out
	modelLoose   = "model_loose"   // its latest bursts fit loosely: most likely not its radar
)

func (m *disciplinedModel) notUsable(nowS float64) string {
	switch {
	case !m.on || m.silentAt(nowS):
		return modelWaiting
	case m.usableAt(nowS):
		return ""
	}
	if fit, ok := m.fitDeg(); ok && fit > m.looseDeg() {
		return modelLoose
	}
	return modelFilling
}

// phase is the model as a sync's beam formula, beam = offset + 360·(t −
// epoch)/period on the arrival clock: period s, epoch µs (its last burst),
// offset deg. False while it is not running or has no turn rate.
func (m *disciplinedModel) phase() (periodS, epochUS, offsetDeg float64, ok bool) {
	if !m.on || m.rate <= 0 {
		return 0, 0, 0, false
	}
	return 360 / m.rate, m.lastS * 1e6, math.Mod(math.Mod(m.angle, 360)+360, 360), true
}

// beamOff is how far bearing is from where the model says the beam pointed at
// arrivalUS, in (-180, 180]; NaN while it is not running.
func (m *disciplinedModel) beamOff(bearing, arrivalUS float64) float64 {
	if !m.on {
		return math.NaN()
	}
	r := wrapDeg(bearing - (m.angle + m.rate*(arrivalUS/1e6-m.lastS)))
	if r == -180 {
		r = 180
	}
	return r
}

// holdsBeam says whether a running model still holds its radar's beam though
// it may not be usable: its fit window is full, and a burst came within
// disciplinedGateDeg of it in the last disciplinedLoseS. Routing seeds such a
// model only near its beam (seedOffBeam).
func (m *disciplinedModel) holdsBeam(nowS float64) bool {
	return m.on && len(m.fit) == disciplinedFitN && nowS-m.lastGoodS < disciplinedLoseS
}

// lose ends the model: it waits to start again.
func (m *disciplinedModel) lose() {
	m.on, m.waiting = false, true
}

// forgetPlace drops all that was measured from the radar's old place, when it
// has moved too far for its angles to hold: a running model waits to start again.
func (m *disciplinedModel) forgetPlace() {
	m.candidates, m.ownPrev = m.candidates[:0], nil
	if m.on {
		m.restarts++
		m.restartsBy.Moved++
		m.lose()
	}
}

func (m *disciplinedModel) start(tS, bearing, periodS float64) {
	m.on, m.waiting, m.fromSync, m.angle, m.rate = true, false, false, bearing, 360/periodS
	m.fit, m.signed, m.boostUntil = m.fit[:0], m.signed[:0], 0
	m.p = [2][2]float64{{disciplinedR * disciplinedR, 0}, {0, math.Pow(360/periodS*2e-3, 2)}}
	m.lastS, m.startedS, m.lastGoodS, m.missesInRow = tS, tS, tS, 0
}

// noteSign keeps a burst's signed miss y (deg) and lets the rate move freely
// for a while when the latest misses lean one way.
func (m *disciplinedModel) noteSign(tS, y float64) {
	if len(m.signed) == disciplinedBoostN {
		m.signed = append(m.signed[:0], m.signed[1:]...)
	}
	m.signed = append(m.signed, math.Max(-disciplinedGateDeg, math.Min(y, disciplinedGateDeg)))
	if len(m.signed) < disciplinedBoostN {
		return
	}
	sum, above := 0.0, 0
	for _, v := range m.signed {
		sum += v
		if v > 0 {
			above++
		}
	}
	same := max(above, disciplinedBoostN-above)
	if same >= disciplinedBoostSame && math.Abs(sum) > disciplinedBoostDeg*disciplinedBoostN {
		m.boostUntil = tS + disciplinedBoostS
	}
}

// observe scores a burst at tS (receiver seconds) whose aircraft lies at
// bearing from the radar, then lets it nudge the model. own is the lane's
// sync model (period s, epoch µs, offset deg) when usable, else nil.
func (m *disciplinedModel) observe(tS, bearing, listedPeriodS float64, own *[3]float64) {
	m.observeBurst(tS, bearing, listedPeriodS, own, false)
}

// observeBurst is observe for a burst that may carry the radar's own pulse
// pattern (sorted). Only those may free the rate: on a shared code another
// radar's bursts can lean one way for a while too, and letting them move the
// rate cost II-11, II-18 and II-38 radars restarts on the cap3 replay.
func (m *disciplinedModel) observeBurst(tS, bearing, listedPeriodS float64, own *[3]float64, sorted bool) {
	var ownPred float64
	if own != nil {
		ownPred = syncBeam(own, tS)
		if m.ownPrev != nil {
			m.ownJump = append(m.ownJump, math.Abs(wrapDeg(ownPred-syncBeam(m.ownPrev, tS))))
		}
	}
	m.ownPrev = own

	if m.on && (tS < m.lastS-disciplinedBackS || tS-m.lastS > disciplinedGapS) {
		m.restarts++
		if tS < m.lastS-disciplinedBackS {
			m.restartsBy.Clock++
			m.candidates = m.candidates[:0] // from the old clock
		} else {
			m.restartsBy.Gap++
		}
		m.lose()
	}
	if !m.on {
		m.acquire(tS, bearing, listedPeriodS, own)
		return
	}
	dt := tS - m.lastS // bursts can fire slightly out of order: a small negative step is allowed
	adt := math.Abs(dt)
	qRate := disciplinedQRate
	if tS < m.boostUntil {
		qRate = disciplinedQRateBoost
	}
	m.angle += m.rate * dt
	p := m.p
	m.p = [2][2]float64{
		{p[0][0] + dt*(p[1][0]+p[0][1]) + dt*dt*p[1][1] + disciplinedQPhase*adt + qRate*adt*adt*adt/3,
			p[0][1] + dt*p[1][1] + qRate*dt*adt/2},
		{p[1][0] + dt*p[1][1] + qRate*dt*adt/2, p[1][1] + qRate*adt},
	}
	m.lastS = tS
	y := wrapDeg(bearing - m.angle)

	if math.Abs(y) <= laneGateDeg {
		if len(m.fit) == disciplinedFitN {
			m.fit = append(m.fit[:0], m.fit[1:]...)
		}
		m.fit = append(m.fit, math.Abs(y))
		if fit, ok := m.fitDeg(); ok && len(m.fit) == disciplinedFitN && fit > m.looseRestartDeg() {
			m.restarts++
			m.restartsBy.Loose++
			m.lose()
			m.acquire(tS, bearing, listedPeriodS, own)
			return
		}
		if sorted {
			m.noteSign(tS, y)
		}
	}
	if m.usableAt(tS) {
		m.usableN++
	}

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
			m.restartsBy.Lost++
			if own != nil {
				m.restartsBy.LostSyncUsable++
			}
			if tS-m.startedS >= disciplinedWarmS {
				m.restartsBy.LostWarm++
			}
			m.lose()
			m.acquire(tS, bearing, listedPeriodS, own)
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
	UsableN     int      `json:"usable_n,omitempty"` // bursts seen while the model was usable (fit and warm-up)
	FitDeg      *float64 `json:"fit_deg,omitempty"`  // the fit test's median miss at the end of the minute
	// Restarts by reason, since the worker started; omitted while there are none.
	RestartReasons *restartReasons `json:"restart_reasons,omitempty"`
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
	if !m.on && !m.waiting {
		return nil // never started
	}
	scores := &disciplinedScores{
		N: len(m.model), OwnDeg: quantileOf(m.own, 0.5), ModelDeg: quantileOf(m.model, 0.5),
		OwnNear: countNear(m.own), ModelNear: countNear(m.model), ExtraNear: m.extraNear, Scored: m.modelScored,
		ModelJump: quantileOf(m.modelJump, 0.5), ModelJump95: quantileOf(m.modelJump, 0.95),
		OwnJump: quantileOf(m.ownJump, 0.5), OwnJump95: quantileOf(m.ownJump, 0.95), Restarts: m.restarts,
	}
	if m.restarts > 0 {
		reasons := m.restartsBy
		scores.RestartReasons = &reasons
	}
	if m.on && m.rate > 0 {
		scores.PeriodS = 360 / m.rate
	}
	m.own, m.model, m.modelJump, m.ownJump = m.own[:0], m.model[:0], m.modelJump[:0], m.ownJump[:0]
	scores.UsableN = m.usableN
	if fit, ok := m.fitDeg(); ok && m.on {
		scores.FitDeg = &fit
	}
	m.extraNear, m.modelScored, m.usableN = 0, 0, 0
	return scores
}

// discipline gives a burst routed to an equal lane by pulse pattern or as its
// code's only lane to the lane's disciplined model. The caller holds burstMu.
func (e *engine) discipline(lane *radarLane, f *burst.FiredBurst, sorted bool) {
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
			if f.CentroidUS-epochUS <= disciplinedGapS*1e6 { // else from before a long silence
				own = &[3]float64{periodS, epochUS, offsetDeg}
			}
		}
	}
	model := &e.equalCounts[lane].disciplined
	model.otherSpeedsS, model.beamDeg = lane.radar.otherSpeedsS, lane.radar.beamDeg
	model.observeBurst(f.CentroidUS/1e6, bearing, lane.radar.periodS, own, sorted)
}
