package main

import (
	"math"
	"testing"

	"github.com/caiusseverus/adsb-dashboard/radar-core/burst"
	rcclock "github.com/caiusseverus/adsb-dashboard/radar-core/clock"
	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
	"github.com/caiusseverus/adsb-dashboard/radar-core/sitefit"
)

func TestTheSyncModeIsDisciplinedUnlessReferenceIsAsked(t *testing.T) {
	for value, want := range map[string]syncMode{
		"": syncDisciplined, "reference": syncReference, " Reference ": syncReference, "nonsense": syncDisciplined,
		"disciplined": syncDisciplined, " Disciplined ": syncDisciplined,
	} {
		if got := parseSyncMode(value); got != want {
			t.Fatalf("%q: %v, want %v", value, got, want)
		}
	}
}

func TestTheFarSearchRunsUnlessSwitchedOff(t *testing.T) {
	before := sitefit.FarSearch
	t.Cleanup(func() { sitefit.FarSearch = before })
	for value, want := range map[string]bool{"": true, "1": true, "0": false} {
		t.Setenv("RADAR_CORE_SITE_FIT_FAR", value)
		if newFamilyShadow("", "1", nil); sitefit.FarSearch != want {
			t.Errorf("%q: far search %v, want %v", value, sitefit.FarSearch, want)
		}
	}
}

// burstLagUS is how far a playRadars burst's time, the centre of its four
// replies, comes after the beam crossed the aircraft.
func burstLagUS(r laneRadar) float64 { return 1.5 * r.gapUS }

// trueBeamDeg is where playRadars' radar r points, as its bursts time it, at
// arrivalUS: each turn starts at 1000e6 µs pointing north.
func trueBeamDeg(r laneRadar, arrivalUS float64) float64 {
	return math.Mod(360*(arrivalUS-burstLagUS(r)-1000e6)/(r.periodS*1e6), 360)
}

// lastArrivalUS is the arrival clock (not the wall clock) at the last burst
// the code's lanes saw. The caller holds burstMu.
func lastArrivalUS(e *engine) float64 {
	var last float64
	for _, lane := range e.equalLanes[7] {
		last = math.Max(last, e.laneModel(lane).lastS*1e6)
	}
	return last
}

func TestTheDisciplinedModeSyncsBothRadarsOnASharedCodeWithoutPatterns(t *testing.T) {
	// Two radars on one code that pulse sorting cannot tell apart: routing by
	// each lane's model alone must still give every radar its own beam, and
	// RADAR_SYNC must carry that model's phase.
	t.Setenv("RADAR_CORE_SYNC_MODE", "disciplined")
	e := playRadars(t, 900, true, false)
	if e.syncMode != syncDisciplined {
		t.Fatal("mode not read")
	}
	e.burstMu.Lock()
	defer e.burstMu.Unlock()
	nowUS := lastArrivalUS(e) + 30e6 // half a minute after the last burst
	for i, r := range []laneRadar{laneMain, laneOther} {
		lane := e.equalLanes[7][i]
		if m := e.laneModel(lane); !m.usableAt(m.lastS) {
			t.Fatalf("radar %d: model not usable (%s)", lane.radar.id, m.notUsable(m.lastS))
		}
		msg := lane.syncMessage(rcclock.Now())
		e.fromModel(lane, msg)
		if msg.SyncModel != "disciplined" || !msg.Usable || msg.NotUsable != "" || msg.PeriodS == nil {
			t.Fatalf("radar %d: %+v", lane.radar.id, msg)
		}
		if *msg.PhaseOffsetDeg < 0 || *msg.PhaseOffsetDeg >= 360 {
			t.Fatalf("radar %d: offset %.1f° not in [0, 360)", lane.radar.id, *msg.PhaseOffsetDeg)
		}
		if math.Abs(*msg.PeriodS/r.periodS-1) > 1e-3 {
			t.Fatalf("radar %d: period %.4f s, want %.4f", lane.radar.id, *msg.PeriodS, r.periodS)
		}
		beam := *msg.PhaseOffsetDeg + 360*(nowUS-*msg.PhaseEpochUS)/(*msg.PeriodS*1e6)
		if off := math.Abs(wrapDeg(beam - trueBeamDeg(r, nowUS))); off > 0.5 {
			t.Fatalf("radar %d: RADAR_SYNC puts the beam %.1f° off", lane.radar.id, off)
		}
	}
}

func TestTheReferenceModeSendsTheLaneSyncAsBefore(t *testing.T) {
	t.Setenv("RADAR_CORE_SYNC_MODE", "reference")
	e := playRadars(t, 900, true, false)
	e.burstMu.Lock()
	defer e.burstMu.Unlock()
	for _, lane := range e.equalLanes[7] {
		want := radarSync(lane.state, lane.radar.id, rcclock.Now())
		msg := lane.syncMessage(rcclock.Now())
		e.fromModel(lane, msg)
		if msg.SyncModel != "reference" {
			t.Fatalf("radar %d: names %q", lane.radar.id, msg.SyncModel)
		}
		if msg.Usable != want.Usable || msg.NotUsable != want.NotUsable || deref64(msg.PeriodS) != deref64(want.PeriodS) ||
			deref64(msg.PhaseEpochUS) != deref64(want.PhaseEpochUS) || deref64(msg.PhaseOffsetDeg) != deref64(want.PhaseOffsetDeg) {
			t.Fatalf("radar %d: %+v, want the lane sync's %+v", lane.radar.id, msg, want)
		}
	}
}

func deref64(v *float64) float64 {
	if v == nil {
		return math.NaN()
	}
	return *v
}

func TestTheDisciplinedModeRoutesByTheModelNotTheSync(t *testing.T) {
	t.Setenv("RADAR_CORE_SYNC_MODE", "disciplined")
	e := playRadars(t, 900, true, false)
	const icao = 0xB00001
	lat, lon := 51.3, 1.6
	e.positions.Update(icao, lat, lon, nil, float64(rcclock.Now().UnixNano())/1e9)
	bearing := bearingDeg(laneMain.lat, laneMain.lon, lat, lon)
	e.burstMu.Lock()
	nowUS := lastArrivalUS(e)
	e.burstMu.Unlock()
	periodUS := laneMain.periodS * 1e6
	// The next arrival at which radar 1's beam points at the aircraft.
	onBeamUS := 1000e6 + (math.Ceil((nowUS-1000e6)/periodUS)+1+bearing/360)*periodUS + burstLagUS(laneMain)
	route := func(arrivalUS float64) burstRoute {
		e.burstMu.Lock()
		defer e.burstMu.Unlock()
		return e.routeEqual(7, &burst.FiredBurst{IID: 7, ICAO: icao, CentroidUS: arrivalUS, NReplies: 2}, 1)
	}
	for _, c := range []struct{ arrivalUS, wantDeg float64 }{{onBeamUS, 0}, {onBeamUS + 4.0/360*periodUS, -4}} {
		r := route(c.arrivalUS)
		if r.how != "gated" || len(r.lanes) != 1 || r.lanes[0].RadarID != 1 || !r.lanes[0].Usable {
			t.Fatalf("want the burst gated to radar 1 alone: %+v", r)
		}
		if m := r.lanes[0].ResidualDeg; m == nil || math.Abs(float64(*m)-c.wantDeg) > 0.5 {
			t.Fatalf("miss %v, want %.0f° from the model", deref(m), c.wantDeg)
		}
	}
	// Radar 1's sync is still usable, but with its model stopped the radar
	// cannot claim a burst on its beam: routing asks the model.
	e.burstMu.Lock()
	lane := e.equalLanes[7][0]
	if !laneUsable(lane.state) {
		e.burstMu.Unlock()
		t.Fatal("radar 1's sync should still be usable")
	}
	e.laneModel(lane).lose()
	e.burstMu.Unlock()
	if r := route(onBeamUS + 2*periodUS); r.how == "gated" && len(r.lanes) == 1 && r.lanes[0].RadarID == 1 {
		t.Fatalf("radar 1 claimed a burst with its model stopped: %+v", r)
	}
}

func TestAWaitingModelSaysWhyItIsNotUsable(t *testing.T) {
	var m disciplinedModel
	if got := m.notUsable(0); got != modelWaiting {
		t.Fatalf("new model: %q", got)
	}
	m.on, m.rate = true, 90
	if got := m.notUsable(0); got != modelFilling {
		t.Fatalf("started from bursts, no fit yet: %q", got)
	}
	for range disciplinedFitN {
		m.fit = append(m.fit, 2.5)
	}
	if got := m.notUsable(0); got != modelLoose {
		t.Fatalf("loose fit: %q", got)
	}
	for i := range m.fit {
		m.fit[i] = 0.5
	}
	if got := m.notUsable(0); got != "" {
		t.Fatalf("tight full fit: %q", got)
	}
}

// A lane whose model still runs but is not usable is seeded only near its own
// predicted beam; once its model has stopped it is seeded with every burst
// again (cap1-cap4, 21 Dec 2026: such lanes were fed other radars' bursts
// until they restarted).
func TestARunningModelIsSeededOnlyNearItsBeam(t *testing.T) {
	t.Setenv("RADAR_CORE_SYNC_MODE", "disciplined")
	e := playRadars(t, 900, true, false)
	const icao = 0xB00002
	lat, lon := 51.3, 1.6
	e.positions.Update(icao, lat, lon, nil, float64(rcclock.Now().UnixNano())/1e9)
	bearing := bearingDeg(laneMain.lat, laneMain.lon, lat, lon)
	e.burstMu.Lock()
	nowUS := lastArrivalUS(e)
	lanes := e.equalLanes[7]
	for _, lane := range lanes {
		m := e.laneModel(lane)
		if !m.on {
			e.burstMu.Unlock()
			t.Fatalf("radar %d: model should be running", lane.radar.id)
		}
		for i := range m.fit {
			m.fit[i] = 2.5 // loose: running, not usable, not yet restarted
		}
	}
	main := lanes[0]
	if main.radar.id != 1 || e.laneUsableNow(main) {
		e.burstMu.Unlock()
		t.Fatalf("radar 1 should be first and not usable")
	}
	e.burstMu.Unlock()
	periodUS := laneMain.periodS * 1e6
	onBeamUS := 1000e6 + (math.Ceil((nowUS-1000e6)/periodUS)+1+bearing/360)*periodUS + burstLagUS(laneMain)
	route := func(arrivalUS float64) burstRoute {
		e.burstMu.Lock()
		defer e.burstMu.Unlock()
		return e.routeEqual(7, &burst.FiredBurst{IID: 7, ICAO: icao, CentroidUS: arrivalUS, NReplies: 2}, 1)
	}
	fed := func(r burstRoute) bool {
		for _, l := range r.lanes {
			if l.RadarID == 1 {
				return true
			}
		}
		return false
	}
	if r := route(onBeamUS); r.how != "seeded" || !fed(r) {
		t.Fatalf("a burst on radar 1's running beam should seed it: %+v", r)
	}
	if r := route(onBeamUS + periodUS + 90.0/360*periodUS); fed(r) {
		t.Fatalf("a burst 90° off radar 1's running beam seeded it: %+v", r)
	}
	e.burstMu.Lock()
	if e.equalCounts[main].seedOffBeam == 0 {
		e.burstMu.Unlock()
		t.Fatal("the refused burst is not counted")
	}
	e.laneModel(main).lastGoodS -= disciplinedLoseS
	e.burstMu.Unlock()
	if r := route(onBeamUS + 2*periodUS + 90.0/360*periodUS); r.how != "seeded" || !fed(r) {
		t.Fatalf("with no burst near its beam for disciplinedLoseS, radar 1 should be seeded with every burst: %+v", r)
	}
	e.burstMu.Lock()
	e.laneModel(main).lose()
	e.burstMu.Unlock()
	if r := route(onBeamUS + 3*periodUS + 90.0/360*periodUS); r.how != "seeded" || !fed(r) {
		t.Fatalf("with its model stopped, radar 1 should be seeded with every burst: %+v", r)
	}
}

func TestAMovedRadarsModelStartsAgain(t *testing.T) {
	// The model's angle is measured from the radar's place: after a move of 1 km
	// or more it must not go on publishing the old angle from the new place.
	t.Setenv("RADAR_CORE_SYNC_MODE", "disciplined")
	e := playRadars(t, 900, true, false)
	e.burstMu.Lock()
	defer e.burstMu.Unlock()
	lane, other := e.equalLanes[7][0], e.equalLanes[7][1]
	model := e.laneModel(lane)
	nowUS := lastArrivalUS(e)
	e.latestArrivalUS = nowUS
	message := func(lane *radarLane) *protocol.RadarSync {
		msg := lane.syncMessage(rcclock.Now())
		e.fromModel(lane, msg)
		return msg
	}
	if !message(lane).Usable || !message(other).Usable {
		t.Fatal("fixture: a model is not usable")
	}
	model.candidates = append(model.candidates, seedBurst{nowUS / 1e6, 10}) // measured from the old place
	move := func(km float64) {
		list := append([]listedRadar(nil), e.radarLists[7]...)
		for i := range list {
			if list[i].id == lane.radar.id {
				list[i].lat += km / 111.2
			}
		}
		e.radarLists[7] = list
		e.reconcileEqualLanes(7)
	}
	restarts := model.restarts
	move(0.4)
	if !model.on || model.restarts != restarts {
		t.Fatal("a 400 m move restarted the model")
	}
	move(33)
	msg := message(lane)
	if msg.Usable || msg.Present || msg.PhaseOffsetDeg != nil || msg.NotUsable != modelWaiting {
		t.Fatalf("the old phase is still published from the new place: %+v", msg)
	}
	if len(model.candidates) != 0 || model.ownPrev != nil || model.restarts != restarts+1 || model.restartsBy.Moved != 1 {
		t.Fatalf("not started afresh: %d candidates, %d restarts %+v", len(model.candidates), model.restarts, model.restartsBy)
	}
	if !message(other).Usable {
		t.Fatal("the radar that did not move lost its model")
	}
	move(33) // still waiting: nothing more to lose
	if model.restarts != restarts+1 {
		t.Fatal("a waiting model counted another restart")
	}
}
