package main

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestSettledCodesAreSearchedLessOftenAndLast(t *testing.T) {
	s := newFamilyShadow(filepath.Join(t.TempDir(), "site-fit.ndjson"), "1", nil)
	now := time.Unix(1_800_000_000, 0)
	for _, iid := range []uint8{3, 5} {
		s.iids[iid] = &familyIID{bursts: make([]famBurst, famMinBursts)}
	}
	s.setKnown(3, &knownRadars{periods: []float64{4.0}})
	s.setKnown(5, &knownRadars{periods: []float64{4.8}, tentative: 1})

	s.mu.Lock()
	s.settleLocked(3, []float64{4.002}, now) // found only its confirmed radar
	s.settleLocked(5, []float64{4.8}, now)   // has a tentative radar
	s.mu.Unlock()
	if !s.settled[3] || s.settled[5] {
		t.Fatalf("settled: %v", s.settled)
	}
	if got := s.iids[3].nextDue; !got.Equal(now.Add(famSettledInterval)) {
		t.Fatalf("a settled code is next due in %v", got.Sub(now))
	}

	// Both due: the unsettled one goes first even though it waited less.
	s.iids[3].nextDue, s.iids[5].nextDue = now.Add(-time.Hour), now.Add(-time.Minute)
	if iid, ok := s.due(now); !ok || iid != 5 {
		t.Fatalf("due %d, want 5, the unsettled code", iid)
	}
	if iid, ok := s.due(now); !ok || iid != 3 {
		t.Fatalf("then %d, want 3", iid)
	}

	// A code that finds a period no confirmed radar has is not settled.
	s.mu.Lock()
	s.settleLocked(3, []float64{4.0, 5.0}, now)
	s.mu.Unlock()
	if s.settled[3] {
		t.Fatal("a new period unsettles the code")
	}

	// A tentative radar appearing on a settled code brings its search back.
	s.mu.Lock()
	s.iids[3].lastAttempt = time.Now()
	s.settleLocked(3, []float64{4.0}, time.Now())
	s.mu.Unlock()
	s.setKnown(3, &knownRadars{periods: []float64{4.0}, tentative: 1})
	if s.settled[3] || time.Until(s.iids[3].nextDue) > famInterval {
		t.Fatalf("settled %v, next due in %v", s.settled[3], time.Until(s.iids[3].nextDue))
	}
	s.setKnown(3, nil)
	if _, ok := s.known[3]; ok {
		t.Fatal("a cleared list forgets the code's radars")
	}
}

func TestTheSearchWorksHarderWhenTheMachineIsIdle(t *testing.T) {
	for _, c := range []struct {
		free  float64
		known bool
		want  float64
	}{
		{1.0, true, 1},  // idle machine: half a core
		{0.5, true, 3},  // the old fixed pace
		{0.2, true, 9},  // busy: a tenth of a core
		{0.0, true, 19}, // flat out: a twentieth
		{0.0, false, siteFitIdleFactor},
	} {
		if got := searchIdleFactor(c.free, c.known); got != c.want {
			t.Errorf("free %.1f: idle factor %v, want %v", c.free, got, c.want)
		}
	}
}

func TestTheFirstRoundIsTheFirstSearchOfCodesWithoutAConfirmedRadar(t *testing.T) {
	s := newFamilyShadow("", "1", nil)
	now := time.Unix(1_800_000_000, 0)
	want := func(want bool, when string) {
		t.Helper()
		if got := s.firstRound(now); got != want {
			t.Errorf("%s: first round %v, want %v", when, got, want)
		}
	}
	want(false, "nothing heard")
	s.iids[3] = &familyIID{bursts: make([]famBurst, 8)}
	want(false, "too few bursts to search")
	s.iids[3].bursts = make([]famBurst, famMinBursts)
	want(true, "a new code due")
	s.setKnown(3, &knownRadars{tentative: 1})
	want(true, "its radar not confirmed yet")
	s.setKnown(3, &knownRadars{periods: []float64{4}})
	want(false, "a radar is confirmed there, as after a restart")
	s.setKnown(3, nil)

	if iid, ok := s.due(now); !ok || iid != 3 {
		t.Fatalf("searched code %d, want 3", iid)
	}
	s.queue = []familyJob{{iid: 3}}
	want(true, "a fit of its first search")
	s.queue = nil
	want(false, "searched, nothing due")
	now = now.Add(famInterval)
	want(false, "its second search due")
	s.due(now)
	s.queue = []familyJob{{iid: 3}}
	want(false, "a fit of its second search")
}

func TestHostCPUReadsTheIdleShareBetweenReadings(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stat")
	write := func(line string) {
		if err := os.WriteFile(path, []byte(line+"\ncpu0 1 2 3 4\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	h := hostCPU{path: path}
	write("cpu  100 0 100 700 100 0 0 0 0 0")
	if _, ok := h.freeShare(); ok {
		t.Fatal("no share from one reading")
	}
	// 400 more ticks, of which 250 idle and 50 waiting on I/O.
	write("cpu  150 0 150 950 150 0 0 0 0 0")
	if free, ok := h.freeShare(); !ok || free != 0.75 {
		t.Fatalf("free %v %v, want 0.75", free, ok)
	}
	if _, ok := (&hostCPU{path: filepath.Join(t.TempDir(), "missing")}).freeShare(); ok {
		t.Fatal("no share without the file")
	}
}

func TestARadarListTellsTheSearchWhatIsKnown(t *testing.T) {
	value := map[string]interface{}{"radars": []interface{}{
		map[string]interface{}{"id": 1, "period_s": 4.023, "lat": 49.36, "lon": 1.17},
	}, "tentative": 2}
	known := knownFromList(value, parseRadarList(value))
	if known == nil || known.tentative != 2 || len(known.periods) != 1 || known.periods[0] != 4.023 {
		t.Fatalf("known %+v", known)
	}
	only := map[string]interface{}{"radars": []interface{}{}, "tentative": 1}
	if known := knownFromList(only, parseRadarList(only)); known == nil || known.tentative != 1 || len(known.periods) != 0 {
		t.Fatalf("a code with only tentative radars: %+v", known)
	}
	if knownFromList(nil, nil) != nil {
		t.Fatal("a cleared list knows nothing")
	}
}

func TestASearchOnTooLittleDataDoesNotSettleACode(t *testing.T) {
	s := newFamilyShadow(filepath.Join(t.TempDir(), "fit.ndjson"), "1", nil)
	base := time.Unix(1_800_000_000, 0)
	// A minute of one radar: enough bursts to search, too few turns to fit.
	feedSharedCode(s, 7, []famRadar{{51.3, 11.7, 4.0, nil}}, 60, base)
	s.setKnown(7, &knownRadars{periods: []float64{4.0}})
	now := base.Add(time.Minute)
	s.prepare(7, famRx, now)
	if len(s.queue) != 0 {
		t.Skipf("the minute was enough to fit (%d jobs): this test needs a search that skips", len(s.queue))
	}
	if s.settled[7] {
		t.Fatal("settled on a search that fitted nothing")
	}
	if s.iids[7].nextDue.After(now.Add(famInterval)) {
		t.Fatalf("next search pushed out to %v", s.iids[7].nextDue.Sub(now))
	}
}
