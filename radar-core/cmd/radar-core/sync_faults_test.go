package main

import (
	"testing"
	"time"

	"github.com/caiusseverus/adsb-dashboard/radar-core/burst"
	"github.com/caiusseverus/adsb-dashboard/radar-core/spacing"
)

func listRadar7(t *testing.T, e *engine, periodS float64, speeds ...interface{}) *radarLane {
	t.Helper()
	sendConfig(t, e, "IID_RADARS:7", map[string]interface{}{"radars": []interface{}{
		map[string]interface{}{"id": 1, "period_s": periodS, "lat": 0, "lon": 0, "speeds_s": speeds},
	}})
	return e.equalLanes[7][0]
}

// A radar silent for over half an hour that comes back at another phase.
func TestARadarBackFromALongSilenceIsFoundAgain(t *testing.T) {
	e := newEngine()
	t.Cleanup(e.writer.Close)
	e.syncMode = syncDisciplined
	lane := listRadar7(t, e, 4)
	m := e.laneModel(lane)
	for i := 1; i <= 40; i++ {
		m.observe(float64(i*4), 0, 4, nil)
	}
	e.latestArrivalUS = 160e6
	if !e.laneUsableNow(lane) {
		t.Fatal("not usable to begin with")
	}
	e.latestArrivalUS = (160 + disciplinedGapS + 1) * 1e6
	if msg := lane.syncMessage(time.Now()); e.laneUsableNow(lane) || e.observedPhase(lane).Reason != modelWaiting || m.holdsBeam(e.latestArrivalUS/1e6) {
		t.Fatal("still usable after the silence")
	} else if e.fromModel(lane, msg); msg.Usable || msg.NotUsable != modelWaiting {
		t.Fatalf("sent as usable: %+v", msg)
	}
	e.positions.Update(1, 0, 1, nil, float64(time.Now().UnixNano())/1e9) // due east
	for i := range 60 {
		e.latestArrivalUS = float64(7360+4*i) * 1e6
		e.routeEqual(7, &burst.FiredBurst{IID: 7, ICAO: 1, CentroidUS: e.latestArrivalUS, NReplies: 3}, 1)
	}
	if off := m.beamOff(90, e.latestArrivalUS); !e.laneUsableNow(lane) || off > 1 || off < -1 || m.restartsBy.Gap != 1 {
		t.Fatalf("not found again: %.1f deg off, restarts %+v", off, m.restartsBy)
	}
}

func TestALanesSyncTakesItsRadarsNewSpeed(t *testing.T) {
	e := newEngine()
	t.Cleanup(e.writer.Close)
	for _, c := range []struct{ listed, base float64 }{{4, 4}, {4.01, 4}, {4.04, 4.04}, {4.03, 4.04}} {
		if got := listRadar7(t, e, c.listed).state.BasePeriodSnapshot(); got != c.base {
			t.Errorf("listed at %v s: based on %v, want %v", c.listed, got, c.base)
		}
	}
}

func TestABurstMatchingARadarsOtherSpeedIsIts(t *testing.T) {
	e := newEngine()
	t.Cleanup(e.writer.Close)
	listRadar7(t, e, 4, 4.0, 4.032)
	e.sorter = newBurstSorter("1")
	for period, want := range map[float64]string{4.052: "sorted", 4.2: "other"} {
		e.sorter.learn(7, []*spacingRadar{{period: period, latest: steadyPattern(9.83)}, {period: 6, latest: steadyPattern(6.8)}})
		f := &burst.FiredBurst{IID: 7, ICAO: 1, CentroidUS: 1e6, NReplies: 3, ReplyGapsUS: []float64{9830, 9830}}
		if route := e.routeEqual(7, f, 1); route.how != want {
			t.Errorf("pattern at %v s: %q, want %q", period, route.how, want)
		}
	}
}

func TestARememberedRadarIsKnownAtItsNewSpeed(t *testing.T) {
	var st familyIID
	p, other := steadyPattern(9.83), steadyPattern(6.8)
	now := time.Now()
	match := func(period float64, saved []savedPattern, found ...*spacing.Pattern) ([]*spacingRadar, []spacingRadarRecord) {
		st.seed(saved, now)
		rows := make([]spacingRadarRecord, len(found))
		for i := range rows {
			rows[i].PeriodS = period
		}
		return st.associateFamilies(saved, found, rows), rows
	}
	match(4, []savedPattern{{1, 4, p}}, p)
	got, rows := match(4.032, []savedPattern{{1, 4.032, p}}, p)
	if rows[0].Ambiguous || got[0] == nil || got[0].track != 1 {
		t.Fatalf("not known: %+v", rows)
	}
	// Two families that both look like it are still not told apart, and nor is
	// one whose remembered pattern has become another.
	if _, rows := match(4.032, []savedPattern{{1, 4.032, p}}, p, p); !rows[0].Ambiguous || !rows[1].Ambiguous {
		t.Fatalf("two of them: %+v", rows)
	}
	st.radars[0].latest = other
	if _, rows := match(4.032, []savedPattern{{1, 4.032, p}}, p); !rows[0].Ambiguous {
		t.Fatalf("conflicting patterns: %+v", rows)
	}
}

func TestAReplayIsNotStoppedByBeamReports(t *testing.T) {
	e := newEngine()
	t.Cleanup(e.writer.Close)
	e.syncMode = syncDisciplined
	m := e.laneModel(listRadar7(t, e, 4))
	s, n := newObservationStream(), 0
	s.replaySink = func(*engine, *burst.FiredBurst, observationEvent) { n++ }
	const seconds = observationQueueSize + 50
	for i := 1; i <= seconds; i++ {
		e.latestArrivalUS = float64(i) * 1e6
		m.observe(float64(i), float64(i%4)*90, 4, &[3]float64{4, 0, 0})
		s.capture(e, &burst.FiredBurst{IID: 7, ICAO: 1, CentroidUS: e.latestArrivalUS, NReplies: 1})
	}
	if n != seconds || s.lost.Load() != 0 {
		t.Fatalf("%d of %d bursts replayed, %d lost", n, seconds, s.lost.Load())
	}
}

// A code's only radar jumps by a quarter turn: its bursts are refused as off
// its beam, but they agree with each other, so the model starts from them.
func TestABeamThatJumpedIsFoundAgainFromTheBurstsItRefuses(t *testing.T) {
	for _, c := range []struct {
		name   string
		everyS float64 // between the refused bursts
		found  bool
	}{{"its own turn", 4, true}, {"another radar's", 5.3, false}} {
		t.Run(c.name, func(t *testing.T) {
			e := newEngine()
			t.Cleanup(e.writer.Close)
			e.syncMode = syncDisciplined
			lane := listRadar7(t, e, 4)
			m := e.laneModel(lane)
			for i := 1; i <= 40; i++ {
				m.observe(float64(i*4), 0, 4, nil)
			}
			e.positions.Update(1, 0, 1, nil, float64(time.Now().UnixNano())/1e9) // due east
			foundAfterS := 0.0
			for tS := 160 + c.everyS; tS < 160+300; tS += c.everyS {
				e.latestArrivalUS = tS * 1e6
				e.routeEqual(7, &burst.FiredBurst{IID: 7, ICAO: 1, CentroidUS: tS * 1e6, NReplies: 3}, 1)
				if off := m.beamOff(90, tS*1e6); foundAfterS == 0 && off < 1 && off > -1 && m.restartsBy.Strayed > 0 {
					foundAfterS = tS - 160
				}
			}
			if c.found && (foundAfterS == 0 || foundAfterS > 90 || !e.laneUsableNow(lane)) {
				t.Fatalf("found again after %v s, usable %v, restarts %+v", foundAfterS, e.laneUsableNow(lane), m.restartsBy)
			}
			if !c.found && m.restarts > 0 {
				t.Fatalf("started again from another radar's bursts: %+v", m.restartsBy)
			}
		})
	}
}
