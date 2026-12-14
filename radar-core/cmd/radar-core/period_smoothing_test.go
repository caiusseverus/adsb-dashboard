package main

import (
	"math"
	"testing"
)

func TestPeriodMediansWaitForHalfTheirWindowAndForgetOldSamples(t *testing.T) {
	var p periodSmoothing
	for i := 0; i < 59; i++ {
		p.sample(float64(i*5), 4.0)
	}
	if p.short != 0 || p.long != 0 {
		t.Fatalf("too few samples for either median: %v %v", p.short, p.long)
	}
	p.sample(295, 4.0)
	if p.short != 4.0 || p.long != 0 {
		t.Fatalf("five minutes is half the short window only: %v %v", p.short, p.long)
	}
	for i := 60; i < 400; i++ {
		period := 4.0
		if i%3 == 0 {
			period = 4.01 // jitter the median ignores
		}
		p.sample(float64(i*5), period)
	}
	if p.short != 4.0 || p.long != 4.0 {
		t.Fatalf("medians ride over the jitter: %v %v", p.short, p.long)
	}
	if oldest := p.samples[0].at; 1995-oldest > smoothLongS {
		t.Fatalf("samples older than the long window are kept: oldest %v", oldest)
	}
}

func TestEqualLanesScoreBurstsWithEachPeriodAndChangeNothing(t *testing.T) {
	t.Setenv("RADAR_CORE_EQUAL_LANES", "1")
	e := playTwoRadars(t, 1500, true)
	for _, lane := range e.equalLanes[7] {
		p := e.equalCounts[lane].smoothing
		want := laneMain.periodS
		if lane.radar.id == 2 {
			want = laneOther.periodS
		}
		if math.Abs(p.long-want) > 0.002 || math.Abs(p.short-want) > 0.002 {
			t.Fatalf("radar %d medians %v %v, want %v", lane.radar.id, p.short, p.long, want)
		}
		if len(p.plain) == 0 || len(p.plain) != len(p.lm) || len(p.plain) != len(p.sm) {
			t.Fatalf("radar %d scored nothing, or unevenly: %d %d %d", lane.radar.id, len(p.plain), len(p.sm), len(p.lm))
		}
		scores := p.take()
		t.Logf("radar %d: %d scored; median off %.2f° own period, %.2f° 10-min, %.2f° 30-min", lane.radar.id, scores.N, *scores.PlainDeg, *scores.ShortDeg, *scores.LongDeg)
		if *scores.LongDeg > laneGateDeg {
			t.Fatalf("a steady radar is predicted within the gate with its median period: %v", *scores.LongDeg)
		}
	}
}
