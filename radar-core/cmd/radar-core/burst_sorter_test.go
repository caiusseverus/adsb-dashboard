package main

import (
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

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
	if b.whose(7, []float64{9830}) != 0 {
		t.Fatal("without a sorter no burst is matched")
	}
}

// Until 15 Dec 2026 (stage 4b-4e) this was TestBurstSorterJudgesAgainstTheRadarFollowed,
// on judge, which also needed the code's own period, and
// TestBurstSorterUsesUnknownBurstsOnlyWhenKnownOnesAreScarce tested times.
func TestBurstSorterNamesTheRadarWhosePatternMatches(t *testing.T) {
	b := twoRadars()
	for _, tc := range []struct {
		name string
		iid  uint8
		gaps []float64
		want float64
	}{
		{"the 4 s radar's", 7, []float64{9830}, 4.0},
		{"the 5 s radar's", 7, []float64{6800}, 5.0},
		{"lone reply", 7, nil, 0},
		{"gap of neither", 7, []float64{4100}, 0},
		{"nothing learned", 8, []float64{6800}, 0},
	} {
		if got := b.whose(tc.iid, tc.gaps); got != tc.want {
			t.Errorf("%s: period %v, want %v", tc.name, got, tc.want)
		}
	}
	b.learn(7, nil)
	if b.whose(7, []float64{6800}) != 0 {
		t.Error("a forgotten IID must not be sorted")
	}
}

// Until 15 Dec 2026 (stage 4b-4e) TestPulseSortingKeepsAnotherRadarsBurstsOut
// checked that sorting kept another radar's bursts out of the code's own state.
// Bursts no longer feed a code's state; routing them to each radar's lane is
// checked in equal_lanes_test.go.

func TestFamilyShadowLearnsForSorterWithoutALog(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	sorter := newBurstSorter("1")
	s := newFamilyShadow("", "0", sorter)
	search(s, []famRadar{
		{51.3, 11.7, 4.0, []float64{9.83, 19.66}},
		{49.2, 8.4, 5.3, []float64{6.63, 6.82}},
	}, time.Unix(1_800_000_000, 0))
	if got := sorter.whose(7, []float64{6630}); math.Abs(got-5.3) > 0.01 {
		t.Fatalf("period %v after learning, want the 5.3 s radar's", got)
	}
	if len(s.queue) != 0 {
		t.Fatal("no site fits are wanted with the search off")
	}
	if files, _ := os.ReadDir(filepath.Clean(dir)); len(files) != 0 {
		t.Fatalf("files written: %v", files)
	}
	s.clear(7)
	if sorter.whose(7, []float64{6630}) != 0 {
		t.Fatal("a cleared IID must be forgotten by the sorter")
	}
}

func BenchmarkBurstSorterWhose(b *testing.B) {
	sorter := twoRadars()
	gaps := []float64{9830, 9830, 19660}
	for b.Loop() {
		sorter.whose(7, gaps)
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

// Period-only helper for fixtures predating track attribution.
func (b *burstSorter) whose(iid uint8, gapsUS []float64) float64 {
	match, _ := b.match(iid, gapsUS)
	return match.period
}
