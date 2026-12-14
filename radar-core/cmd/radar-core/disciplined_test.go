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
	if m.restarts != 1 {
		t.Fatalf("restarts %d after losing the radar for 80 s, want 1", m.restarts)
	}
	m.observe(5, 0, 4.0, nil) // the receiver clock went back
	if m.restarts != 2 || m.startedS != 5 {
		t.Fatalf("restarts %d, started %v after the clock went back", m.restarts, m.startedS)
	}
}

func TestEqualLanesRunADisciplinedModelEach(t *testing.T) {
	t.Setenv("RADAR_CORE_EQUAL_LANES", "1")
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
