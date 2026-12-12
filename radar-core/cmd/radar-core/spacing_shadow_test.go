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
	// Patterns are learned for the sorter alone: the search is off, yet fingerprints are sent.
	s := newFamilyShadow("", "0", newBurstSorter("1"))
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
	if size := unsafe.Sizeof(famBurst{}); size != 48 {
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

// listWithPatterns is an IID_RADARS value naming each fingerprinted radar
// 100+i, carrying its histogram as the backend saves and sends it.
func listWithPatterns(prints []*protocol.RadarFingerprint) map[string]interface{} {
	var radars []interface{}
	for i, fp := range prints {
		binList := make([]interface{}, len(fp.HistBins))
		countList := make([]interface{}, len(fp.HistCounts))
		for j := range fp.HistBins {
			binList[j], countList[j] = uint64(fp.HistBins[j]), uint64(fp.HistCounts[j])
		}
		radars = append(radars, map[string]interface{}{
			"id": int64(100 + i), "period_s": fp.PeriodS, "lat": 50.0, "lon": 2.0, "source": "fits",
			"pattern": map[string]interface{}{"bins": binList, "counts": countList},
		})
	}
	return map[string]interface{}{"radars": radars, "tentative": 0}
}

func TestARestartedWorkerKnowsItsRadarsFromTheirSavedPatterns(t *testing.T) {
	radars := []famRadar{
		{51.3, 11.7, 4.0, []float64{9.83, 19.66}},
		{49.2, 8.4, 5.3, []float64{6.63, 6.82}},
	}
	base := time.Unix(1_800_000_000, 0)
	before := newFamilyShadow("", "0", newBurstSorter("1"))
	var prints []*protocol.RadarFingerprint
	before.sendPrint = func(fp *protocol.RadarFingerprint) { prints = append(prints, fp) }
	search(before, radars, base)
	if len(prints) != 2 || len(prints[0].HistBins) == 0 || len(prints[0].HistBins) != len(prints[0].HistCounts) {
		t.Fatalf("fingerprints must carry the histogram: %+v", prints)
	}

	// The worker restarts; the backend sends the saved patterns in the radar list.
	path := filepath.Join(t.TempDir(), "fit.ndjson")
	after := newFamilyShadow(path, "1", nil)
	value := listWithPatterns(prints)
	after.setKnown(7, knownFromList(value, parseRadarList(value)))
	search(after, radars, base.Add(time.Hour))

	log := readSpacingLog(t, path)
	if len(log) != 1 || len(log[0].Radars) != 2 {
		t.Fatalf("expected one record of two radars: %+v", log)
	}
	for _, r := range log[0].Radars {
		want := int64(100)
		if math.Abs(r.PeriodS-prints[1].PeriodS) < 0.01 {
			want = 101
		}
		if r.New || r.Track != want || r.MatchSaved < 0.95 {
			t.Errorf("period %.2f: not known again as radar %d: %+v", r.PeriodS, want, r)
		}
		if r.Sorted < r.Bursts*9/10 || r.Right != r.Sorted {
			t.Errorf("period %.2f: the saved patterns must sort the first search: %+v", r.PeriodS, r)
		}
	}
}

func TestLookAlikeRadarsAreNotSortedByPattern(t *testing.T) {
	// Two radars of one make (IIDs 3 and 72): their patterns match about 0.82,
	// alike enough to be the same radar, yet different enough for the bursts
	// with the third gap to be sorted, which is what went wrong on IID 3.
	radars := []famRadar{
		{51.3, 11.7, 4.0, []float64{2.66, 5.32}},
		{49.2, 8.4, 3.962, []float64{2.66, 5.32, 7.98}},
	}
	path := filepath.Join(t.TempDir(), "fit.ndjson")
	sorter := newBurstSorter("1")
	s := newFamilyShadow(path, "1", sorter)
	base := time.Unix(1_800_000_000, 0)
	search(s, radars, base)
	search(s, radars, base.Add(30*time.Minute))

	log := readSpacingLog(t, path)
	last := log[len(log)-1]
	if len(last.Radars) != 2 {
		t.Fatalf("expected both radars found by period: %+v", last)
	}
	if !last.LookAlike {
		t.Errorf("look-alike patterns not marked: %+v", last)
	}
	for _, r := range last.Radars {
		if r.Sorted != 0 {
			t.Errorf("period %.3f: %d bursts sorted by a pattern its look-alike shares", r.PeriodS, r.Sorted)
		}
	}
	if got := sorter.judge(7, 4.0, []float64{2660, 5320, 7980}); got != burstUnknown {
		t.Errorf("the sorter judged a look-alike's burst: verdict %d", got)
	}
}
