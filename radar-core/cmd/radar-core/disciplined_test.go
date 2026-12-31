package main

import (
	"math"
	"math/rand"
	"testing"
)

// steadyRadar gives bursts every few seconds from aircraft the beam of a
// radar turning with periodS crosses, with bearing noise of sdDeg.
func steadyRadar(m *disciplinedModel, rng *rand.Rand, fromS, toS, periodS, listedS, sdDeg float64, own *[3]float64) {
	for t := fromS; t < toS; t += 1 + 4*rng.Float64() {
		beam := wrapDeg(30 + 360*t/periodS)
		m.observe(t, wrapDeg(beam+sdDeg*rng.NormFloat64()), listedS, own)
	}
}

func TestADisciplinedModelLocksOntoASteadyRadarFromASlightlyWrongPeriod(t *testing.T) {
	var m disciplinedModel
	rng := rand.New(rand.NewSource(1))
	steadyRadar(&m, rng, 0, 3600, 4.8, 4.8*(1+1e-3), 0.7, nil)
	if got := 360 / m.rate; math.Abs(got-4.8) > 4.8*5e-6 {
		t.Fatalf("period %.7f s, want 4.8 within 5 ppm", got)
	}
	scores := m.take()
	if scores.Scored == 0 || scores.ExtraNear < scores.Scored*95/100 {
		t.Fatalf("scored %d, within the gate %d", scores.Scored, scores.ExtraNear)
	}
	if scores.Restarts != 0 {
		t.Fatalf("restarted %d times", scores.Restarts)
	}
}

func TestADisciplinedModelIgnoresAWildBurstAndScoresBesideTheSync(t *testing.T) {
	var m disciplinedModel
	rng := rand.New(rand.NewSource(2))
	steadyRadar(&m, rng, 0, 1200, 4.0, 4.0, 0.5, nil)
	m.take()
	before := m.angle + m.rate*(1201-m.lastS)
	m.observe(1201, wrapDeg(before+90), 4.0, nil) // another radar's burst
	if after := m.angle; math.Abs(wrapDeg(after-before)) > 1e-9 {
		t.Fatalf("a burst 90° off moved the model by %.3f°", wrapDeg(after-before))
	}
	sync := &[3]float64{4.0, 0, 30 + 0.8} // a usable sync 0.8° off the beam
	steadyRadar(&m, rng, 1202, 1800, 4.0, 4.0, 0.5, sync)
	scores := m.take()
	if scores.N == 0 || scores.OwnDeg == nil || scores.ModelDeg == nil {
		t.Fatalf("nothing scored beside the sync: %+v", scores)
	}
	if *scores.ModelDeg >= *scores.OwnDeg {
		t.Fatalf("model %.2f° not closer than a sync 0.8° off (%.2f°)", *scores.ModelDeg, *scores.OwnDeg)
	}
	if scores.OwnJump95 == nil || *scores.OwnJump95 != 0 {
		t.Fatalf("a sync that never changes reports jumps: %v", scores.OwnJump95)
	}
}

func TestADisciplinedModelRestartsWhenItLosesTheRadarOrTheClock(t *testing.T) {
	var m disciplinedModel
	rng := rand.New(rand.NewSource(3))
	steadyRadar(&m, rng, 0, 900, 4.0, 4.0, 0.5, nil)
	steadyRadar(&m, rng, 900, 1000, 4.0, 4.0, 0.5, nil) // same radar: no restart
	if m.restarts != 0 {
		t.Fatalf("restarted on its own radar")
	}
	for t := 1000.0; t < 1030; t += 3 { // a short run of another radar's bursts: no restart
		m.observe(t, wrapDeg(200+360*t/4.0), 4.0, nil)
	}
	if m.restarts != 0 {
		t.Fatalf("restarted on a 30 s run of foreign bursts")
	}
	steadyRadar(&m, rng, 1030, 1100, 4.0, 4.0, 0.5, nil)
	for t := 1100.0; t < 1180; t += 3 { // the beam is now somewhere else entirely
		m.observe(t, wrapDeg(200+360*t/4.0), 4.0, nil)
	}
	if m.restarts != 1 || m.restartsBy != (restartReasons{Lost: 1, LostWarm: 1}) {
		t.Fatalf("restarts %d %+v after losing the radar for 80 s, want 1 lost after warm-up", m.restarts, m.restartsBy)
	}
	m.observe(5, 0, 4.0, nil) // the receiver clock went back
	if m.restarts != 2 || m.restartsBy.Clock != 1 || m.on {
		t.Fatalf("restarts %d %+v, on %v after the clock went back: want waiting", m.restarts, m.restartsBy, m.on)
	}
	steadyRadar(&m, rng, 6, 300, 4.0, 4.0, 0.5, nil)
	if !m.on || m.startedS > 60 {
		t.Fatalf("not started again within a minute of steady bursts (on %v, started %v)", m.on, m.startedS)
	}
	m.observe(300+disciplinedGapS+1, 0, 4.0, nil) // a long silence
	if m.restarts != 3 || m.restartsBy.Gap != 1 {
		t.Fatalf("restarts %d %+v after a silence of %d s", m.restarts, m.restartsBy, disciplinedGapS+1)
	}
	if scores := m.take(); scores.RestartReasons == nil || *scores.RestartReasons != m.restartsBy {
		t.Fatalf("the minute's record does not carry the reasons: %+v", scores.RestartReasons)
	}
}

func TestALostRestartRecordsWhetherTheSyncStillHeldTheRadar(t *testing.T) {
	var m disciplinedModel
	rng := rand.New(rand.NewSource(4))
	own := &[3]float64{4.0, 0, 30}
	steadyRadar(&m, rng, 0, 300, 4.0, 4.0, 0.5, own) // still in its warm-up
	for t := 300.0; t < 380; t += 3 {
		m.observe(t, wrapDeg(200+360*t/4.0), 4.0, own)
	}
	if m.restartsBy != (restartReasons{Lost: 1, LostSyncUsable: 1}) {
		t.Fatalf("reasons %+v, want 1 lost with the sync usable, before warm-up", m.restartsBy)
	}
}

// The case behind most restarts in the replays of 19 Dec: the burst that loses
// a model is another radar's, and a model started from it was lost again.
func TestALostModelStartsAgainFromTheSyncNotFromTheBurstThatLostIt(t *testing.T) {
	var m disciplinedModel
	rng := rand.New(rand.NewSource(5))
	own := &[3]float64{4.0, 0, 30} // the lane's sync, on the beam
	steadyRadar(&m, rng, 0, 700, 4.0, 4.0, 0.5, own)
	for tS := 700.0; tS < 780; tS += 3 { // only another radar's bursts for 80 s: the model is lost
		m.observe(tS, wrapDeg(200+360*tS/4.0), 4.0, own)
	}
	if m.restarts != 1 || !m.on {
		t.Fatalf("restarts %d, on %v: want one restart and a running model", m.restarts, m.on)
	}
	if miss := math.Abs(wrapDeg(m.angle - (30 + 360*m.lastS/4.0))); miss > 2 {
		t.Fatalf("started again %.1f° off the beam", miss)
	}
	steadyRadar(&m, rng, 780, 1500, 4.0, 4.0, 0.5, own) // its own radar's bursts again
	if m.restarts != 1 {
		t.Fatalf("restarted %d times, want 1", m.restarts)
	}
}

func TestAModelWithoutASyncDoesNotStartFromStrayBursts(t *testing.T) {
	var m disciplinedModel
	rng := rand.New(rand.NewSource(6))
	for tS := 0.0; tS < 1800; tS += 1 + 4*rng.Float64() { // unrelated bursts, about 40 in any 2 min
		m.observe(tS, 360*rng.Float64()-180, 4.0, nil)
		if m.on {
			t.Fatalf("started at %.0f s on random bursts", tS)
		}
	}
	if scores := m.take(); scores != nil {
		t.Fatalf("a model that never started reports %+v", scores)
	}
}

func TestAModelWithoutASyncStartsOnARadarAmongStrayBursts(t *testing.T) {
	var m disciplinedModel
	rng := rand.New(rand.NewSource(7))
	for t := 0.0; t < 1800; t += 1 + 4*rng.Float64() {
		if rng.Float64() < 0.5 {
			m.observe(t, 360*rng.Float64()-180, 4.0, nil) // half are someone else's
		} else {
			m.observe(t, wrapDeg(30+360*t/4.0+0.5*rng.NormFloat64()), 4.0, nil)
		}
	}
	if !m.on || m.startedS > 120 {
		t.Fatalf("on %v, started %v: want started within 2 min", m.on, m.startedS)
	}
	if miss := math.Abs(wrapDeg(m.angle - (30 + 360*m.lastS/4.0))); miss > 2 {
		t.Fatalf("model %.1f° off the beam", miss)
	}
	if m.restarts != 0 {
		t.Fatalf("restarted %d times", m.restarts)
	}
}

// A distant radar on a shared code: about one burst in five is its own, so they never reach disciplinedSeedShare.
func TestAModelStartsOnADistantRadarWhoseBurstsAreAFifthOfTheLanes(t *testing.T) {
	for seed := int64(0); seed < 20; seed++ {
		var m disciplinedModel
		rng := rand.New(rand.NewSource(seed))
		for tS := 0.0; tS < 600 && !m.on; tS += 2 {
			bearing := 360 * rng.Float64()
			if rng.Float64() < 0.2 {
				bearing = 30 + 360*tS/6.0 + 0.7*rng.NormFloat64()
			}
			m.observe(tS, wrapDeg(bearing), 6.0, nil)
		}
		if !m.on {
			t.Fatalf("seed %d: not started in ten minutes", seed)
		}
		if off := math.Abs(m.beamOff(wrapDeg(30+360*m.lastS/6.0), m.lastS*1e6)); off > disciplinedGateDeg {
			t.Fatalf("seed %d: started %.1f° off the beam", seed, off)
		}
	}
}

func TestAModelDoesNotStartInAnHourOfUnrelatedBursts(t *testing.T) {
	for seed := int64(0); seed < 20; seed++ {
		var m disciplinedModel
		rng := rand.New(rand.NewSource(seed))
		for tS := 0.0; tS < 3600; tS += 0.5 {
			if m.observe(tS, 360*rng.Float64()-180, 6.0, nil); m.on && tS > 30 {
				t.Fatalf("seed %d: started at %.1f s", seed, tS)
			}
		}
	}
}

func TestSeedNeededIsNeverMoreThanTheShareNorFewerThanThree(t *testing.T) {
	for n := 1; n <= disciplinedSeedKeep; n++ {
		share := max(disciplinedSeedMin, int(math.Ceil(disciplinedSeedShare*float64(n))))
		if got := seedNeeded[n]; got > share || got < disciplinedSeedMin || got < seedNeeded[n-1] {
			t.Errorf("%d waiting: %d needed, by share %d, one fewer waiting %d", n, got, share, seedNeeded[n-1])
		}
	}
	if a, b := seedNeeded[20], seedNeeded[disciplinedSeedKeep]; a != 8 || b != 14 {
		t.Errorf("20 waiting: %d needed, want 8; 64 waiting: %d, want 14", a, b)
	}
}

func TestAModelStartedFromTheSyncIsUsableAtOnceOneFromBurstsOnceItsFitIsFull(t *testing.T) {
	rng := rand.New(rand.NewSource(8))
	var fromSync disciplinedModel
	own := &[3]float64{4.0, 0, 30}
	steadyRadar(&fromSync, rng, 0, 20, 4.0, 4.0, 0.5, own)
	if !fromSync.usableAt(fromSync.lastS) {
		t.Fatalf("a model started from a usable sync is not usable at once")
	}
	var fromBursts disciplinedModel
	for tS := 0.0; !fromBursts.on || len(fromBursts.fit) < disciplinedFitN-1; tS += 3 {
		fromBursts.observe(tS, wrapDeg(30+360*tS/4.0+0.5*rng.NormFloat64()), 4.0, nil)
		if fromBursts.usableAt(fromBursts.lastS) {
			t.Fatalf("usable with %d fit bursts: a model started from bursts must fill its window", len(fromBursts.fit))
		}
	}
	steadyRadar(&fromBursts, rng, 200, 260, 4.0, 4.0, 0.5, nil)
	if !fromBursts.usableAt(fromBursts.lastS) || fromBursts.lastS-fromBursts.startedS >= disciplinedWarmS {
		t.Fatalf("not usable with a full tight window, well before the warm-up ends (fit %d)", len(fromBursts.fit))
	}
}

func TestATightModelStaysUsable(t *testing.T) {
	var m disciplinedModel
	rng := rand.New(rand.NewSource(9))
	steadyRadar(&m, rng, 0, 700, 4.8, 4.8, 0.7, nil)
	for tS := 700.0; tS < 3600; tS += 1 + 4*rng.Float64() {
		m.observe(tS, wrapDeg(30+360*tS/4.8+0.7*rng.NormFloat64()), 4.8, nil)
		if !m.usableAt(m.lastS) {
			t.Fatalf("a model fitting within 0.7 deg turned unusable at %.0f s (fit %v)", tS, m.fit)
		}
	}
	if m.restarts != 0 {
		t.Fatalf("restarted %d times", m.restarts)
	}
}

// A model on another radar's beam, timed from the wrong place: its bursts sit
// near the beam but spread with each aircraft's geometry, so the lost rule never
// fires and only the fit shows it.
func TestAModelOnAnotherRadarsBeamTurnsUnusableThenRestarts(t *testing.T) {
	var m disciplinedModel
	rng := rand.New(rand.NewSource(10))
	steadyRadar(&m, rng, 0, 900, 4.0, 4.0, 0.5, nil)
	if !m.usableAt(m.lastS) {
		t.Fatalf("not usable on its own radar")
	}
	unusableAt := -1.0
	for tS := 900.0; tS < 1500 && m.restartsBy.Loose == 0; tS += 1 + 4*rng.Float64() {
		m.observe(tS, wrapDeg(30+360*tS/4.0+16*(rng.Float64()-0.5)), 4.0, nil)
		if unusableAt < 0 && !m.usableAt(m.lastS) {
			unusableAt = tS
		}
	}
	if unusableAt < 0 || unusableAt > 1000 {
		t.Fatalf("still usable %v s after its bursts went loose", unusableAt-900)
	}
	if m.restartsBy.Loose != 1 || m.restartsBy.Lost != 0 {
		t.Fatalf("reasons %+v: want one loose restart and no lost one", m.restartsBy)
	}
}

func TestEqualLanesRunADisciplinedModelEach(t *testing.T) {
	e := playTwoRadars(t, 1500, true)
	for _, lane := range e.equalLanes[7] {
		scores := e.equalCounts[lane].disciplined.take()
		if scores == nil || scores.Scored == 0 {
			t.Fatalf("radar %d: the model scored nothing: %+v", lane.radar.id, scores)
		}
		want := laneMain.periodS
		if lane.radar.id == 2 {
			want = laneOther.periodS
		}
		if math.Abs(scores.PeriodS-want) > want*1e-4 {
			t.Fatalf("radar %d: model period %.6f, want %.6f", lane.radar.id, scores.PeriodS, want)
		}
		t.Logf("radar %d: %d scored beside the sync, model %v° sync %v°", lane.radar.id, scores.N, nanIfNil(scores.ModelDeg), nanIfNil(scores.OwnDeg))
	}
}

func nanIfNil(v *float64) float64 {
	if v == nil {
		return math.NaN()
	}
	return *v
}

func TestASyncStartIsTrustedOnlyUntilTheModelCanShowItsOwnFit(t *testing.T) {
	// II-1/4 on dev (20 Dec 2026): started from a usable sync, then heard once
	// every few minutes, it was usable for half an hour with no fit of its own.
	own := &[3]float64{4.0, 0, 30}
	var m disciplinedModel
	m.observe(0, 30, 4.0, own)
	if !m.on || !m.usableAt(1) {
		t.Fatal("a model started from a usable sync is usable at once")
	}
	if m.usableAt(disciplinedSyncTrustS + 1) {
		t.Fatalf("still usable %.0f s after a sync start with %d fit bursts", disciplinedSyncTrustS+1, len(m.fit))
	}
	if got := m.notUsable(disciplinedSyncTrustS + 1); got != modelFilling {
		t.Fatalf("reason %q", got)
	}
	// A busy radar shows its fit within the trust: usable throughout.
	var busy disciplinedModel
	rng := rand.New(rand.NewSource(11))
	busy.observe(0, 30, 4.0, own)
	for tS := 1.0; tS < 300; tS += 1 + rng.Float64() {
		busy.observe(tS, wrapDeg(30+360*tS/4.0+0.5*rng.NormFloat64()), 4.0, nil)
		if !busy.usableAt(tS) {
			t.Fatalf("a busy radar started from the sync turned unusable at %.0f s (fit %d)", tS, len(busy.fit))
		}
	}
}

// Arleuf (II-7) turns at 7.855 s or 7.782 s and switches between them. A model
// listed at 7.855 s that knows the other speed starts again at it after the
// switch and stays usable; one that does not cannot hold the radar.
func TestAModelThatKnowsItsRadarsOtherSpeedFollowsASwitch(t *testing.T) {
	usableAfterSwitch := func(otherSpeeds []float64) (float64, uint64) {
		m := disciplinedModel{otherSpeedsS: otherSpeeds}
		rng := rand.New(rand.NewSource(11))
		usable, n := 0, 0
		for tS := 0.0; tS < 5400; tS += 1 + 4*rng.Float64() {
			periodS := 7.855
			if tS >= 1800 {
				periodS = 7.782
			}
			m.observe(tS, wrapDeg(30+360*tS/periodS+0.7*rng.NormFloat64()), 7.855, nil)
			if tS >= 2400 { // ten minutes after the switch
				n++
				if m.usableAt(m.lastS) {
					usable++
				}
			}
		}
		return float64(usable) / float64(n), m.restarts
	}
	with, restartsWith := usableAfterSwitch([]float64{7.782})
	without, restartsWithout := usableAfterSwitch(nil)
	t.Logf("usable after the switch: %.1f %% knowing both speeds (%d restarts), %.1f %% at the listed one (%d)",
		100*with, restartsWith, 100*without, restartsWithout)
	if with < 0.95 || without > 0.5 {
		t.Fatalf("usable %.2f knowing both speeds, %.2f without", with, without)
	}
}

// A radar that runs 0.25 deg/s fast for a minute and a half, as Newquay
// (II-1) does, heard a few times a second: with its
// own bursts (sorted) the model frees its rate and follows; with bursts that
// may be another radar's it keeps the rate fixed.
func TestARadarThatSpeedsUpForAWhileFreesTheRateOnlyOnItsOwnBursts(t *testing.T) {
	run := func(sorted bool) (disciplinedModel, bool, float64) {
		var m disciplinedModel
		rng := rand.New(rand.NewSource(3))
		rate, angle, last := 360/4.8, 30.0, 0.0
		boosted, worst := false, 0.0
		for tS := 0.0; tS < 1800; tS += 0.1 + 0.6*rng.Float64() {
			r := rate
			if tS >= 900 && tS < 990 {
				r += 0.25
			}
			angle += r * (tS - last)
			last = tS
			m.observeBurst(tS, wrapDeg(angle+0.7*rng.NormFloat64()), 4.8, nil, sorted)
			boosted = boosted || m.boostUntil > tS
			if fit, ok := m.fitDeg(); ok {
				worst = math.Max(worst, fit)
			}
		}
		return m, boosted, worst
	}
	own, boosted, ownWorst := run(true)
	if !boosted || own.restarts != 0 {
		t.Fatalf("own bursts: boosted %v, restarts %d (%+v)", boosted, own.restarts, own.restartsBy)
	}
	other, boosted, otherWorst := run(false)
	if boosted {
		t.Fatal("bursts that may be another radar's freed the rate")
	}
	if ownWorst >= otherWorst {
		t.Fatalf("worst fit %.2f deg with the rate freed, %.2f without", ownWorst, otherWorst)
	}
	t.Logf("worst fit %.2f deg freed, %.2f fixed (%d restarts)", ownWorst, otherWorst, other.restarts)
}

// A 10 deg beam with a reply or two a burst: its own bursts miss by about 2 deg
// (II-14/48, 21 Dec 2026: a typical minute's fit was 2.15 deg). Knowing the
// beam, the model may be used and holds.
func TestAWideBeamedRadarsOwnScatterDoesNotMakeItsModelUnusable(t *testing.T) {
	run := func(beamDeg float64) (usable, seen int, m disciplinedModel) {
		rng := rand.New(rand.NewSource(3))
		m.beamDeg = beamDeg
		for tS := 0.0; tS < 1800; tS += 0.5 + 2*rng.Float64() {
			angle := 360 * tS / 4.0
			m.observeBurst(tS, wrapDeg(angle+8*(rng.Float64()-0.5)), 4.0, nil, true)
			if tS > 300 {
				seen++
				if m.usableAt(tS) {
					usable++
				}
			}
		}
		return usable, seen, m
	}
	if usable, seen, _ := run(0); usable > seen/5 {
		t.Fatalf("beam unknown: usable %d of %d, want the usual limit", usable, seen)
	}
	usable, seen, m := run(10.4)
	if usable < seen*2/3 || m.restarts > 1 { // 75-87 % and 0 or 1 over eight seeds
		t.Fatalf("beam known: usable %d of %d with %d restarts", usable, seen, m.restarts)
	}
}

func TestTheFitLimitsGrowWithAWideBeamUpToACap(t *testing.T) {
	for _, c := range []struct{ beam, loose, restart float64 }{
		{0, 1.5, 3}, {4, 1.5, 3}, {6, 1.5, 3}, {7.2, 1.8, 3.6}, {10, 2.5, 4}, {40, 2.5, 4},
	} {
		m := disciplinedModel{beamDeg: c.beam}
		if math.Abs(m.looseDeg()-c.loose) > 1e-9 || math.Abs(m.looseRestartDeg()-c.restart) > 1e-9 {
			t.Errorf("beam %v: limits %v and %v, want %v and %v", c.beam, m.looseDeg(), m.looseRestartDeg(), c.loose, c.restart)
		}
	}
}
