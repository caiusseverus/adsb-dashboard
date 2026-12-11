package main

import (
	"bufio"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func readSpacingLog(t *testing.T, path string) (out []spacingRecord) {
	t.Helper()
	file, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		var r spacingRecord
		if err := json.Unmarshal(scanner.Bytes(), &r); err != nil {
			t.Fatal(err)
		}
		if r.Kind == "spacing" {
			out = append(out, r)
		}
	}
	return out
}

// search feeds five minutes of the radars and runs one period search on them.
func search(s *familyShadow, radars []famRadar, base time.Time) {
	if state := s.iids[7]; state != nil {
		state.bursts = nil
	}
	feedSharedCode(s, 7, radars, 300, base)
	s.prepare(7, famRx, base)
}

func TestSpacingShadowRecognisesAndSortsRadars(t *testing.T) {
	path := filepath.Join(t.TempDir(), "fit.ndjson")
	s := newFamilyShadow(path, "1", nil)
	base := time.Unix(1_800_000_000, 0)
	radars := []famRadar{
		{51.3, 11.7, 4.0, []float64{9.83, 19.66}},
		{49.2, 8.4, 5.3, []float64{6.63, 6.82}},
	}
	search(s, radars, base)
	search(s, radars, base.Add(30*time.Minute))

	log := readSpacingLog(t, path)
	if len(log) != 2 {
		t.Fatalf("expected two records, got %d", len(log))
	}
	for _, r := range log[0].Radars {
		if !r.New || r.Sorted != 0 {
			t.Fatalf("the first search has nothing to compare with: %+v", r)
		}
	}
	if len(log[1].Radars) != 2 {
		t.Fatalf("expected two radars: %+v", log[1])
	}
	for _, r := range log[1].Radars {
		want := 9.83
		if math.Abs(r.PeriodS-5.3) < 0.01 {
			want = 6.725
		}
		if math.Abs(r.SpacingMS-want) > 0.1 {
			t.Errorf("period %.2f: spacing %.2f ms, want %.2f", r.PeriodS, r.SpacingMS, want)
		}
		if r.New || r.MatchPrevious < 0.95 || r.MatchOther > 0.3 {
			t.Errorf("not recognised: %+v", r)
		}
		if r.Sorted < r.Bursts*9/10 || r.Right != r.Sorted {
			t.Errorf("sorting: %+v", r)
		}
	}

	// A radar with a known period but another spacing is a different radar.
	radars[0].gapsMS = []float64{2.73, 5.46}
	search(s, radars, base.Add(time.Hour))
	last := readSpacingLog(t, path)[2]
	for _, r := range last.Radars {
		if changed := math.Abs(r.PeriodS-4) < 0.01; r.New != changed {
			t.Errorf("after the change: %+v", r)
		}
	}
}

func TestSpacingShadowForgetsOnClear(t *testing.T) {
	path := filepath.Join(t.TempDir(), "fit.ndjson")
	s := newFamilyShadow(path, "1", nil)
	base := time.Unix(1_800_000_000, 0)
	radars := []famRadar{{51.3, 11.7, 4.0, []float64{9.83}}}
	search(s, radars, base)
	s.clear(7)
	search(s, radars, base.Add(time.Hour))
	if log := readSpacingLog(t, path); len(log) != 2 || !log[1].Radars[0].New {
		t.Fatalf("a cleared IID must start again: %+v", log)
	}
}

func TestSpacingShadowBoundsRememberedRadars(t *testing.T) {
	st := &familyIID{}
	now := time.Unix(1_800_000_000, 0)
	for i := range spacingMaxRadars + 5 {
		at := now.Add(time.Duration(i) * time.Minute)
		st.remember(nil, at).latestAt = at
	}
	if len(st.radars) != spacingMaxRadars {
		t.Fatalf("%d radars remembered", len(st.radars))
	}
	for _, r := range st.radars {
		if r.id <= 5 {
			t.Fatalf("radar %d was unseen for longest but kept", r.id)
		}
	}
}
