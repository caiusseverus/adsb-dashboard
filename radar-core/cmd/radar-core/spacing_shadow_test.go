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
	"github.com/caiusseverus/adsb-dashboard/radar-core/sitefit"
	"github.com/caiusseverus/adsb-dashboard/radar-core/spacing"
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

// The backend merges two entries of one radar: the entry that goes must take its
// pattern with it, or the two look alike and the code's bursts are never sorted.
func TestARadarThatLeavesTheListTakesItsPatternWithIt(t *testing.T) {
	radars := []famRadar{
		{51.3, 11.7, 4.0, []float64{9.83, 19.66}},
		{49.2, 8.4, 5.3, []float64{6.63, 6.82}},
	}
	base := time.Unix(1_800_000_000, 0)
	var prints []*protocol.RadarFingerprint
	before := newFamilyShadow("", "0", newBurstSorter("1"))
	before.sendPrint = func(fp *protocol.RadarFingerprint) { prints = append(prints, fp) }
	search(before, radars, base)
	if len(prints) != 2 {
		t.Fatalf("fixture: want two fingerprints, got %d", len(prints))
	}

	path := filepath.Join(t.TempDir(), "fit.ndjson")
	sorter := newBurstSorter("1")
	s := newFamilyShadow(path, "1", sorter)
	list := func(prints ...*protocol.RadarFingerprint) {
		value := listWithPatterns(prints)
		s.setKnown(7, knownFromList(value, parseRadarList(value)))
	}
	list(prints[0], prints[1], prints[0]) // the first radar is listed twice, as 100 and 102
	search(s, radars, base.Add(time.Hour))
	if got, ok := sorter.match(7, []float64{6630}); ok {
		t.Fatalf("fixture: two entries of one radar must stop the sorting, matched %+v", got)
	}

	// Merged. The sorting comes back at once, not at the next search: a settled
	// code's can be three hours away.
	list(prints[0], prints[1])
	sorted := func(when string) {
		t.Helper()
		for i, fp := range prints {
			// Each radar's own gap: 9.83 ms or 6.63 ms, by its period.
			gap := 9830.0
			if math.Abs(fp.PeriodS-5.3) < 0.1 {
				gap = 6630
			}
			if got, ok := sorter.match(7, []float64{gap}); !ok || got.track != int64(100+i) {
				t.Errorf("%s: a burst of radar %d went to %+v", when, 100+i, got)
			}
		}
	}
	sorted("after the merge")
	search(s, radars, base.Add(2*time.Hour))
	sorted("after the next search")
	log := readSpacingLog(t, path)
	last := log[len(log)-1]
	if last.LookAlike || len(last.Radars) != 2 || last.Radars[0].Ambiguous || last.Radars[1].Ambiguous {
		t.Errorf("the merged entry is still remembered: %+v", last)
	}
}

func TestOnlyNamedRadarsThatLeftTheListAreForgotten(t *testing.T) {
	s := newFamilyShadow("", "0", newBurstSorter("1"))
	unnamed := &spacingRadar{id: 1, period: 4, latest: steadyPattern(9.83)}
	listed := &spacingRadar{id: 2, track: 11, period: 5, latest: steadyPattern(6.8)}
	gone := &spacingRadar{id: 3, track: 22, period: 6, latest: steadyPattern(3.3)}
	s.iids[7] = &familyIID{lastRadar: 3, radars: []*spacingRadar{unnamed, listed, gone}}

	// 11 is listed without a readable pattern, and is still that radar.
	value := map[string]interface{}{"radars": []interface{}{
		map[string]interface{}{"id": int64(11), "period_s": 5.0, "lat": 50.0, "lon": 2.0, "source": "fits"},
	}, "tentative": 0}
	s.setKnown(7, knownFromList(value, parseRadarList(value)))
	if got := s.iids[7].radars; len(got) != 2 || got[0] != unnamed || got[1] != listed {
		t.Fatalf("want the unnamed and the listed radar kept, got %+v", got)
	}
	s.setKnown(7, nil)
	if got := s.iids[7].radars; len(got) != 1 || got[0] != unnamed {
		t.Fatalf("a cleared list names no radar, got %+v", got)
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
	if got := sorter.whose(7, []float64{2660, 5320, 7980}); got != 0 {
		t.Errorf("the sorter matched a look-alike's burst to period %v", got)
	}
}

func TestLookAlikeScoresDoNotEstablishAStableTrack(t *testing.T) {
	p := steadyPattern(9.83)
	var h spacing.Histogram
	for range 200 {
		h.Add(spacing.NewGaps([]float64{9830, 19660}))
	}
	h.Add(spacing.NewGaps([]float64{6800}))
	q := h.Pattern()
	if p.Match(q) >= p.Match(p) || p.Match(q) < spacingSamePattern {
		t.Fatalf("fixture: expected unequal near-matches, got %v", p.Match(q))
	}
	saved := []savedPattern{{track: 11, period: 4, pattern: p}, {track: 22, period: 4, pattern: q}}
	for range 2 {
		provisional := &spacingRadar{id: 1, period: 4, latest: p}
		st := familyIID{lastRadar: 1, radars: []*spacingRadar{provisional}}
		st.seed(saved, time.Now())
		if provisional.track != 0 {
			t.Fatalf("named provisional as %d", provisional.track)
		}
		if r, amb := st.recognise(4, p); r != nil || !amb {
			t.Fatal("near-tied family got an identity")
		}
		s := newFamilyShadow("", "0", newBurstSorter("1"))
		s.setKnown(7, &knownRadars{saved: saved})
		job := familyJob{iid: 7, attributedTrack: saved[0].track, kept: make([]famBurst, 100)}
		for i := range job.kept {
			job.kept[i].gaps = spacing.NewGaps([]float64{9830, 19660})
		}
		makePrint := func(usable bool) *protocol.RadarFingerprint {
			return prepareFitFingerprint(job, 4, allIndexes(100), time.Now(), sitefit.Result{Usable: usable}).forSavedPatterns(s.known[job.iid].saved)
		}
		if fp := makePrint(false); fp != nil {
			t.Fatal("ambiguous unfitted report could be misassigned by period")
		}
		if fp := makePrint(true); fp == nil || fp.RadarID != 0 || fp.FitLat == nil {
			t.Fatal("expected site evidence only")
		}
		s.setKnown(7, &knownRadars{saved: saved[:1]})
		if fp := makePrint(true); fp == nil || fp.RadarID != saved[0].track {
			t.Fatal("lost unambiguous saved identity")
		}
		saved[0], saved[1] = saved[1], saved[0]
	}
}

func TestSpacingBatchRejectsBothClaimantsBeforeLearning(t *testing.T) {
	first, other := steadyPattern(9.83), steadyPattern(6.8)
	saved := []savedPattern{{track: 11, period: 4, pattern: first}, {track: 22, period: 5, pattern: other}}
	for _, order := range []float64{1, -1} {
		st := familyIID{}
		st.seed(saved, time.Now())
		rows := []spacingRadarRecord{{PeriodS: 4 - 0.01*order}, {PeriodS: 5}, {PeriodS: 4 + 0.01*order}}
		matches := st.associateFamilies(saved, []*spacing.Pattern{first, other, first}, rows)
		if !rows[0].Ambiguous || !rows[2].Ambiguous || rows[1].Ambiguous || matches[1].track != 22 {
			t.Fatalf("order %v: %+v", order, rows)
		}
		if st.radars[0].latest != first || !st.radars[0].latestAt.IsZero() {
			t.Fatal("ambiguous search changed prior evidence")
		}
	}
}

func checkedFingerprint(t *testing.T, s *familyShadow, job familyJob, want int64) {
	t.Helper()
	now := time.Now()
	own := allIndexes(len(job.kept))
	saved := s.known[job.iid].saved
	rejected := prepareFitFingerprint(job, 4, own, now, sitefit.Result{}).forSavedPatterns(saved)
	if want == 0 {
		if rejected != nil {
			t.Fatalf("unattributed failed fit published %+v", rejected)
		}
	} else if rejected == nil || rejected.RadarID != want || rejected.FitLat != nil {
		t.Fatalf("authorised failed fit should publish its name without site: %+v", rejected)
	}
	accepted := prepareFitFingerprint(job, 4, own, now, sitefit.Result{Usable: true, Fit: sitefit.Fit{Lat: 51.2, Lon: -1.23}}).forSavedPatterns(saved)
	if accepted == nil || accepted.RadarID != want || accepted.FitLat == nil || accepted.FitLon == nil || *accepted.FitLat != 51.2 || *accepted.FitLon != -1.23 {
		t.Fatalf("usable fit should publish independent site evidence: %+v", accepted)
	}
}

func TestQueuedUnassessedAndSplitFamiliesNeedIndependentSite(t *testing.T) {
	s := newFamilyShadow("", "0", newBurstSorter("1"))
	s.setKnown(7, &knownRadars{saved: []savedPattern{{track: 11, period: 4, pattern: steadyPattern(9.83)}}})
	job := familyJob{iid: 7, kept: make([]famBurst, 100)}
	for i := range job.kept {
		job.kept[i].gaps = spacing.NewGaps([]float64{9830, 19660})
	}
	checkedFingerprint(t, s, job, 0)
	job.attributedTrack = 11
	checkedFingerprint(t, s, job, 11)
	job.split = true
	checkedFingerprint(t, s, job, 0)
	job.split = false
	for i := range job.kept {
		job.kept[i].gaps = spacing.NewGaps([]float64{6800, 13600})
	}
	s.setKnown(7, &knownRadars{saved: []savedPattern{
		{track: 11, period: 4, pattern: steadyPattern(9.83)}, {track: 22, period: 4, pattern: steadyPattern(6.8)},
	}})
	checkedFingerprint(t, s, job, 0) // a refit does not transfer authority to a new radar
}

func TestLogSpacingDoesNotSendOrLearnFirstOfTwoClaims(t *testing.T) {
	for _, direction := range []float64{-1, 1} {
		path := filepath.Join(t.TempDir(), "claims.ndjson")
		s := newFamilyShadow(path, "1", newBurstSorter("1"))
		s.iids[7] = &familyIID{}
		s.setKnown(7, &knownRadars{saved: []savedPattern{{track: 11, period: 4, pattern: steadyPattern(9.83)}}})
		s.sendPrint = func(fp *protocol.RadarFingerprint) { t.Fatalf("published collided fingerprint: %+v", fp) }
		var bursts []sitefit.BurstTime
		var kept []famBurst
		families := []sitefit.Family{{PeriodS: 4 - 0.02*direction}, {PeriodS: 4 + 0.02*direction}}
		for i := range families {
			// Two turns per pair: each interval matches only its own family,
			// yet both families fit the saved pattern and period.
			for j := range 60 {
				families[i].Members = append(families[i].Members, len(bursts))
				bursts = append(bursts, sitefit.BurstTime{ICAO: uint32(i + 1), T: 2 * float64(j) * families[i].PeriodS})
				kept = append(kept, famBurst{gaps: spacing.NewGaps([]float64{9830, 19660})})
			}
		}
		job := familyJob{}
		s.logSpacing(7, 0, bursts, kept, families, []*familyJob{nil, &job}, time.Now())
		log := readSpacingLog(t, path)
		if len(log) != 1 || len(log[0].Radars) != 2 || !log[0].Radars[0].Ambiguous || !log[0].Radars[1].Ambiguous || job.attributedTrack != 0 {
			t.Fatalf("expected two refusals including queued job, got %+v", log)
		}
		if r := s.iids[7].radars; len(r) != 1 || r[0].period != 4 || !r[0].latestAt.IsZero() {
			t.Fatal("learned from competing claims")
		}
	}
}

func TestShortSoleHistogramCannotBypassBatchUsingMoreFitGaps(t *testing.T) {
	s := newFamilyShadow("", "0", newBurstSorter("1"))
	s.iids[7] = &familyIID{}
	s.setKnown(7, &knownRadars{saved: []savedPattern{{track: 11, period: 4, pattern: steadyPattern(9.83)}}})
	var bursts []sitefit.BurstTime
	for i := range 80 {
		bursts = append(bursts, sitefit.BurstTime{ICAO: 1, T: 4 * float64(i)})
	}
	kept := make([]famBurst, len(bursts))
	for i := range kept {
		kept[i].gaps = spacing.NewGaps([]float64{9830, 19660})
	}
	job := familyJob{iid: 7, kept: kept}
	maxSole := spacingMinGaps/2 - 1
	family := sitefit.Family{PeriodS: 4, Members: allIndexes(maxSole)}
	s.logSpacing(7, 0, bursts, kept, []sitefit.Family{family}, []*familyJob{&job}, time.Now())
	if job.attributedTrack != 0 {
		t.Fatal("short histogram obtained authority")
	}
	checkedFingerprint(t, s, job, 0)
	family.Members = allIndexes(len(bursts))
	s.logSpacing(7, 0, bursts, kept, []sitefit.Family{family}, []*familyJob{&job}, time.Now())
	if job.attributedTrack != 11 {
		t.Fatal("uniquely matched family did not obtain authority")
	}
	checkedFingerprint(t, s, job, 11)
}
