package main

import (
	"bufio"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"
	"unsafe"

	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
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

func TestASearchSendsEachRadarsFingerprint(t *testing.T) {
	// Patterns are learned for the sorter alone: no site-fit log, yet fingerprints are sent.
	s := newFamilyShadow("", "", newBurstSorter("1"))
	var got []*protocol.RadarFingerprint
	s.sendPrint = func(fp *protocol.RadarFingerprint) { got = append(got, fp) }
	radars := []famRadar{
		{51.3, 11.7, 4.0, []float64{9.83, 19.66}},
		{49.2, 8.4, 5.3, []float64{6.63, 6.82}},
	}
	search(s, radars, time.Unix(1_800_000_000, 0))

	if len(got) != 2 {
		t.Fatalf("expected a fingerprint for each radar, got %d", len(got))
	}
	for _, fp := range got {
		want := struct{ spacing, span float64 }{9.83, 29.49}
		if math.Abs(fp.PeriodS-5.3) < 0.01 {
			want.spacing, want.span = 6.725, 13.45
		}
		if fp.MsgType != protocol.MsgRadarFingerprint || fp.IID != 7 || fp.At != 1_800_000_000 {
			t.Errorf("header: %+v", fp)
		}
		if math.Abs(fp.SpacingMS-want.spacing) > 0.1 || fp.Replies != 3 || math.Abs(fp.SpanP90MS-want.span) > 0.02 {
			t.Errorf("period %.2f: %+v, want spacing %.2f ms, 3 replies, span %.2f ms", fp.PeriodS, fp, want.spacing, want.span)
		}
		if len(fp.PeakMS) == 0 || len(fp.PeakMS) != len(fp.PeakShare) || fp.Bursts == 0 || fp.Gaps < 2*fp.Bursts || fp.Long != fp.Bursts {
			t.Errorf("period %.2f: peaks or counts: %+v", fp.PeriodS, fp)
		}
	}
}

func TestFamBurstKeepsRepliesAndSpanWithinItsSize(t *testing.T) {
	b := newFamBurst(1, 0, 0, []float64{6450, 6450, 12900})
	if b.replies != 4 || b.span10US != 2580 {
		t.Fatalf("got %d replies, span %d", b.replies, b.span10US)
	}
	long := newFamBurst(1, 0, 0, make([]float64, 400))
	huge := newFamBurst(1, 0, 0, []float64{1e9})
	if long.replies != 255 || huge.span10US != math.MaxUint16 {
		t.Fatalf("caps: %d replies, span %d", long.replies, huge.span10US)
	}
	if size := unsafe.Sizeof(famBurst{}); size != 40 {
		t.Fatalf("famBurst is %d bytes; the ring holds 50,000 per IID", size)
	}
}

func TestQuantileIsByNearestRank(t *testing.T) {
	ten := []float64{150, 30, 30, 30, 30, 30, 30, 30, 30, 30} // one merged burst among ten
	if got := quantile(ten, 0.9); got != 30 {
		t.Fatalf("p90 of ten: got %v, want 30", got)
	}
	twenty := make([]float64, 20)
	for i := range twenty {
		twenty[i] = float64(i + 1)
	}
	if got := quantile(twenty, 0.9); got != 18 {
		t.Fatalf("p90 of 1..20: got %v, want 18", got)
	}
	if got := quantile([]float64{2, 3, 4, 5}, 0.5); got != 3 {
		t.Fatalf("median of four: got %v, want the lower middle 3", got)
	}
	if quantile(nil, 0.5) != 0 || quantile([]float64{7}, 0.9) != 7 {
		t.Fatal("empty or single")
	}
}
