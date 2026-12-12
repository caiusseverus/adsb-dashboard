package main

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
	"github.com/caiusseverus/adsb-dashboard/radar-core/spacing"
)

func steadyPattern(gapMS float64) *spacing.Pattern {
	var h spacing.Histogram
	for range 200 {
		h.Add(spacing.NewGaps([]float64{gapMS * 1000, gapMS * 2000}))
	}
	return h.Pattern()
}

// twoRadars knows a 4 s radar spaced at 9.83 ms and a 5 s one at 6.8 ms.
func twoRadars() *burstSorter {
	b := newBurstSorter("1")
	b.learn(7, []*spacingRadar{
		{period: 4.0, latest: steadyPattern(9.83)},
		{period: 5.0, latest: steadyPattern(6.8)},
	})
	return b
}

func TestBurstSorterDisabled(t *testing.T) {
	if newBurstSorter("0") != nil {
		t.Fatal("expected disabled by 0")
	}
	if newBurstSorter("") == nil {
		t.Fatal("expected on when not set")
	}
	var b *burstSorter
	b.learn(7, nil)
	if b.judge(7, 4, []float64{9830}) != burstUnknown || !b.times(7, burstUnknown, 1) {
		t.Fatal("without a sorter every burst is treated as before")
	}
}

func TestBurstSorterJudgesAgainstTheRadarFollowed(t *testing.T) {
	b := twoRadars()
	for _, tc := range []struct {
		name string
		iid  uint8
		base float64
		gaps []float64
		want burstVerdict
	}{
		{"own burst", 7, 4.002, []float64{9830}, burstOurs},
		{"the other radar's", 7, 4.002, []float64{6800}, burstOther},
		{"following the other radar", 7, 4.99, []float64{6800}, burstOurs},
		{"lone reply", 7, 4.0, nil, burstUnknown},
		{"gap of neither", 7, 4.0, []float64{4100}, burstUnknown},
		{"followed radar has no pattern", 7, 6.0, []float64{6800}, burstUnknown},
		{"no base period", 7, 0, []float64{6800}, burstUnknown},
		{"nothing learned", 8, 4.0, []float64{6800}, burstUnknown},
	} {
		if got := b.judge(tc.iid, tc.base, tc.gaps); got != tc.want {
			t.Errorf("%s: verdict %d, want %d", tc.name, got, tc.want)
		}
	}
	b.learn(7, nil)
	if b.judge(7, 4, []float64{6800}) != burstUnknown {
		t.Error("a forgotten IID must not be sorted")
	}
}

func TestBurstSorterUsesUnknownBurstsOnlyWhenKnownOnesAreScarce(t *testing.T) {
	b := twoRadars()
	now := 1e9
	if !b.times(7, burstUnknown, now) {
		t.Fatal("with no known bursts, unknown ones are needed")
	}
	for range 200 { // 5 a second
		now += 200_000
		if !b.times(7, burstOurs, now) {
			t.Fatal("a known burst must always be used")
		}
	}
	if b.times(7, burstUnknown, now) {
		t.Fatal("unknown bursts are not needed while known ones are plentiful")
	}
	if !b.times(8, burstUnknown, now) {
		t.Fatal("one IID's supply must not affect another")
	}
	if !b.times(7, burstUnknown, now+180e6) {
		t.Fatal("unknown bursts are needed again once known ones stop")
	}
	if !b.times(7, burstUnknown, now-3600e6) {
		t.Fatal("a clock step must not leave the old supply in force")
	}
}

// TestPulseSortingKeepsAnotherRadarsBurstsOut runs whole bursts through the
// engine: an aircraft lit by both radars sharing the code.
func TestPulseSortingKeepsAnotherRadarsBurstsOut(t *testing.T) {
	for _, sorting := range []bool{false, true} {
		t.Setenv("RADAR_CORE_PULSE_SORTING", map[bool]string{false: "", true: "1"}[sorting])
		e := newEngine()
		defer e.writer.Close()
		if sorting {
			e.sorter.learn(7, []*spacingRadar{
				{period: 4.0, latest: steadyPattern(9.83)},
				{period: 5.0, latest: steadyPattern(6.8)},
			})
		}
		e.onConfigUpdate(&protocol.ConfigUpdate{Key: "IID_BASE_PERIOD_S:7", Value: 4.0})
		now := time.Unix(1_800_000_000, 0)
		for _, b := range []struct{ at, gap float64 }{{1e6, 9830}, {2e6, 6800}, {5e6, 9830}, {7e6, 6800}} {
			for i := range 3 {
				e.burstMu.Lock()
				e.onRadarEventLocked(&protocol.RadarEvent{IID: 7, ICAO: 0xA1, ArrivalUS: b.at + float64(i)*b.gap}, now)
				e.burstMu.Unlock()
			}
		}
		e.burstMu.Lock()
		e.onRadarEventLocked(&protocol.RadarEvent{IID: 7, ICAO: 0xA2, ArrivalUS: 9e6}, now)
		e.burstMu.Unlock()
		want := 4
		if sorting {
			want = 2
		}
		if got := e.states[7].BurstRecordCount(); got != want {
			t.Errorf("sorting %v: %d bursts recorded, want %d", sorting, got, want)
		}
		if got := e.burstsFired.Load(); got != 4 {
			t.Errorf("sorting %v: %d bursts reported, want all 4", sorting, got)
		}
	}
}

func TestFamilyShadowLearnsForSorterWithoutALog(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	sorter := newBurstSorter("1")
	s := newFamilyShadow("", "0", sorter)
	search(s, []famRadar{
		{51.3, 11.7, 4.0, []float64{9.83, 19.66}},
		{49.2, 8.4, 5.3, []float64{6.63, 6.82}},
	}, time.Unix(1_800_000_000, 0))
	if got := sorter.judge(7, 4.0, []float64{6630}); got != burstOther {
		t.Fatalf("verdict %d after learning", got)
	}
	if len(s.queue) != 0 {
		t.Fatal("no site fits are wanted with the search off")
	}
	if files, _ := os.ReadDir(filepath.Clean(dir)); len(files) != 0 {
		t.Fatalf("files written: %v", files)
	}
	s.clear(7)
	if sorter.judge(7, 4.0, []float64{6630}) != burstUnknown {
		t.Fatal("a cleared IID must be forgotten by the sorter")
	}
}

func BenchmarkBurstSorterJudge(b *testing.B) {
	sorter := twoRadars()
	gaps := []float64{9830, 9830, 19660}
	for b.Loop() {
		sorter.judge(7, 4, gaps)
	}
}

func TestTheSearchFitsRadarsWithoutALog(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	s := newFamilyShadow("", "", newBurstSorter(""))
	search(s, []famRadar{
		{51.3, 11.7, 4.0, []float64{9.83, 19.66}},
		{49.2, 8.4, 5.3, []float64{6.63, 6.82}},
	}, time.Unix(1_800_000_000, 0))
	if len(s.queue) == 0 {
		t.Fatal("the radars found are to be fitted without a log")
	}
	if files, _ := os.ReadDir(filepath.Clean(dir)); len(files) != 0 {
		t.Fatalf("files written: %v", files)
	}
}
