package main

import (
	"math"
	"path/filepath"
	"testing"
	"time"

	rcconfig "github.com/caiusseverus/adsb-dashboard/radar-core/config"
	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

// oneRadarSearched is a code with 11 minutes of one 4 s radar, searched, with
// its fits still queued.
func oneRadarSearched(t *testing.T) (s *familyShadow, sent *int, now time.Time) {
	t.Helper()
	cfg := rcconfig.Defaults()
	cfg.ReceiverLatSet, cfg.ReceiverLonSet, cfg.HasReceiver = true, true, true
	cfg.ReceiverLat, cfg.ReceiverLon = famRx[0], famRx[1]
	t.Cleanup(rcconfig.SetForTest(cfg))
	s = newFamilyShadow(filepath.Join(t.TempDir(), "fit.ndjson"), "1", nil)
	sent = new(int)
	s.send = func(*protocol.SiteFit) { *sent++ }
	s.setKnown(7, &knownRadars{periods: []float64{4}})
	base := time.Unix(1_800_000_000, 0)
	feedSharedCode(s, 7, []famRadar{{51.3, 11.7, 4.0, nil}}, 660, base)
	now = base.Add(660 * time.Second)
	if s.step(now); len(s.queue) == 0 {
		t.Fatal("the search queued no fit")
	}
	return s, sent, now
}

func TestASilentCodeIsNotFoundAgain(t *testing.T) {
	s, sent, now := oneRadarSearched(t)
	for len(s.queue) > 0 {
		s.step(now)
	}
	first := *sent
	if first == 0 {
		t.Fatal("the radar was not found at all")
	}
	for range 10 {
		now = now.Add(famSettledInterval + time.Minute)
		for s.step(now) > 0 {
		}
	}
	if *sent != first {
		t.Fatalf("%d more fits of a radar not heard again", *sent-first)
	}
	if code := s.status(now).Codes[0]; code.State != "waiting" || code.DueS != 0 {
		t.Fatalf("status of a code waiting for new bursts: %+v", code)
	}
}

func TestMovingTheReceiverEndsTheWorkForTheOldPlace(t *testing.T) {
	s, sent, now := oneRadarSearched(t)
	sendConfig(t, &engine{siteFamilies: s}, "RECEIVER_LAT", famRx[0]+1)
	if len(s.queue) != 0 || len(s.iids[7].bursts) != 0 {
		t.Fatalf("%d fits and %d bursts kept", len(s.queue), len(s.iids[7].bursts))
	}
	s.prepare(7, famRx, now) // a search that had read the old position just before
	if s.rx[0] != famRx[0]+1 {
		t.Fatal("the old position came back")
	}
	if s.step(now); *sent != 0 {
		t.Fatal("a fit for the old position was sent")
	}
}

func TestACodeIsNoLongerSettledOnceItsRadarLeavesTheList(t *testing.T) {
	for name, list := range map[string]*knownRadars{"cleared": nil, "another radar": {periods: []float64{5}}} {
		s, _, now := oneRadarSearched(t)
		if !s.settled[7] || !s.iids[7].nextDue.Equal(now.Add(famSettledInterval)) {
			t.Fatal("not settled to begin with")
		}
		s.setKnown(7, &knownRadars{periods: []float64{4.002, 5}})
		if !s.settled[7] {
			t.Fatal("a list that still has the radar unsettled the code")
		}
		s.setKnown(7, list)
		if s.settled[7] || !s.iids[7].nextDue.Equal(now.Add(famInterval)) {
			t.Fatalf("%s: settled %v, next due in %v", name, s.settled[7], s.iids[7].nextDue.Sub(now))
		}
	}
}

func TestALongFitOfAnotherRadarWithTheSamePeriodIsSent(t *testing.T) {
	b := newLongBench(t, "1")
	b.hold(7, quietBursts(1, longLat, longLon, b.base, 7200, 4))
	now := b.base.Add(2 * time.Hour)
	b.iids[7].long.notePlaced(4.006, 49, 9, now.Add(-time.Hour))
	b.iids[7].long.notePlaced(4.006, 49, 9.1, now.Add(-time.Minute)) // the same one again
	if len(b.iids[7].long.placed) != 1 {
		t.Fatalf("one radar remembered as %d", len(b.iids[7].long.placed))
	}
	// The ordinary search found the other one's period and could not fit it.
	b.last[7] = &lastSearch{at: now.Add(-time.Hour), bursts: 1200, periods: []float64{4.006}, outcomes: []string{"few sweeps"}}
	if b.step(now); len(b.sent) != 1 {
		t.Fatalf("%d fits sent, log %+v", len(b.sent), b.logged(t))
	}
	code := b.status(now).Codes[0]
	if len(code.Periods) != 2 || code.Outcomes[0] != "few sweeps" || code.Outcomes[1] != "usable (long fit)" || math.Abs(code.Periods[1]-4) > 0.001 {
		t.Fatalf("the two searches are mixed up: %+v", code)
	}
	if code := b.status(now.Add(famLongShownFor)).Codes[0]; len(code.Periods) != 1 {
		t.Fatalf("an old long search still shown: %+v", code)
	}
}

func TestAFitMadeWhileTheBackendIsAwayIsSentLater(t *testing.T) {
	s, sent, now := oneRadarSearched(t)
	there := false
	s.connected = func() bool { return there }
	for len(s.queue) > 0 {
		s.step(now)
	}
	if *sent != 0 || len(s.unsent) == 0 {
		t.Fatalf("sent %d, kept %d", *sent, len(s.unsent))
	}
	there = true
	kept := len(s.unsent)
	s.step(now)
	if s.step(now); *sent != kept || len(s.unsent) != 0 {
		t.Fatalf("sent %d of %d", *sent, kept)
	}

	// One overtaken by a reset is not.
	s, sent, now = oneRadarSearched(t)
	there, s.connected = false, func() bool { return there }
	for len(s.queue) > 0 {
		s.step(now)
	}
	s.clear(7)
	there = true
	if s.step(now); *sent != 0 {
		t.Fatal("a fit from before a reset was sent")
	}
}
