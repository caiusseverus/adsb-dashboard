package main

import (
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/caiusseverus/adsb-dashboard/radar-core/burst"
	rcclock "github.com/caiusseverus/adsb-dashboard/radar-core/clock"
	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

// equalLaneSynced fails unless the code's equal lane for radar id is usable at
// the radar's period.
func equalLaneSynced(t *testing.T, e *engine, id int64, r laneRadar) *radarLane {
	t.Helper()
	for _, lane := range e.equalLanes[7] {
		if lane.radar.id != id {
			continue
		}
		_, usable, periodS, _, _, _, residual, _, nFrames, _, _ := lane.state.SyncProtocolSnapshot()
		counts := e.equalCounts[lane]
		t.Logf("radar %d: %d bursts (%d sorted, %d sole, %d gated, %d seeded), usable %v, %d frames, residual %v",
			id, lane.bursts, counts.sorted, counts.sole, lane.gated, lane.seeded, usable, nFrames, deref(residual))
		if !usable || periodS == nil || math.Abs(*periodS-r.periodS) > 0.002 {
			t.Fatalf("radar %d's equal lane not synced at %.1f s: usable %v, period %v", id, r.periodS, usable, periodS)
		}
		return lane
	}
	t.Fatalf("radar %d has no equal lane: %+v", id, e.equalLanes[7])
	return nil
}

func deref(v *float32) float32 {
	if v == nil {
		return float32(math.NaN())
	}
	return *v
}

func TestEqualLanesSyncEveryRadarOnASharedCode(t *testing.T) {
	e := playTwoRadars(t, 600, true)
	if len(e.equalLanes[7]) != 2 {
		t.Fatalf("want an equal lane for each listed radar, the code's own included: %+v", e.equalLanes[7])
	}
	own := equalLaneSynced(t, e, 1, laneMain)
	other := equalLaneSynced(t, e, 2, laneOther)
	if e.equalCounts[own].sorted == 0 || e.equalCounts[other].sorted == 0 {
		t.Fatal("with both radars' pulse patterns known, bursts are sorted to each")
	}
}

func TestEqualLanesSyncByPhaseWithoutPulsePatterns(t *testing.T) {
	// Radars spaced too alike to tell apart: only the phase gate and seeding
	// can share their bursts out.
	e := playRadars(t, 900, true, false)
	equalLaneSynced(t, e, 1, laneMain)
	equalLaneSynced(t, e, 2, laneOther)
}

func TestLanesLeaveTheCodesOwnSyncAsItWas(t *testing.T) {
	// The code's own state still runs, for IID_STATE, but no lane feeds it:
	// with or without a radar list, and so with or without lanes, its sync
	// and frames are the same; with pulse patterns and without.
	type out struct {
		frames, records, emitted uint64
		usable                   bool
		sync                     [3]float64
	}
	read := func(e *engine) out {
		_, usable, periodS, epochUS, offset, _, _, _, nFrames, _, _ := e.states[7].SyncProtocolSnapshot()
		o := out{frames: e.framesEmitted.Load(), records: uint64(e.states[7].BurstRecordCount()), emitted: uint64(nFrames), usable: usable}
		if periodS != nil {
			o.sync = [3]float64{*periodS, *epochUS, *offset}
		}
		return o
	}
	for _, patterns := range []bool{true, false} {
		without := playRadars(t, 300, false, patterns)
		with := playRadars(t, 300, true, patterns)
		if len(without.equalLanes) != 0 || len(with.equalLanes[7]) != 2 {
			t.Fatal("lanes only with a radar list")
		}
		if a, b := read(without), read(with); a != b {
			t.Fatalf("patterns %v: the code's own sync or frames changed with lanes:\nwithout %+v\nwith    %+v", patterns, a, b)
		}
	}
}

func TestAnEqualLaneSyncsWhereTheCodesOwnPeriodIsStale(t *testing.T) {
	// As SI-59 and SI-62 on dev (2026-12-14), and codes 75 and 78
	// (2026-12-13): the code's own period matches none of its radars, so the
	// code has no place and never syncs, and pulse sorting does not know its
	// one listed radar. Its one radar's equal lane takes every burst.
	t.Setenv("RADAR_CORE_PULSE_SORTING", "1")
	clock := rcclock.NewManual(time.Unix(1_800_000_000, 0))
	t.Cleanup(rcclock.Set(clock))
	e := newEngine()
	t.Cleanup(e.writer.Close)
	e.restoreVerifiedModel(&protocol.ConfigUpdate{
		Key:   "IID_VERIFIED_MODEL:7",
		Value: map[string]interface{}{"base_period_s": 3.6, "verified_period_s": 3.6},
	})
	r := laneOther
	sendConfig(t, e, "IID_RADARS:7", map[string]interface{}{
		"radars": []interface{}{map[string]interface{}{"id": 2, "period_s": r.periodS, "lat": r.lat, "lon": r.lon, "source": "pin"}},
	})
	const aircraft, seconds = 10, 600.0
	type event struct {
		atUS float64
		icao uint32
	}
	var events []event
	for turn := 0; float64(turn)*r.periodS < seconds; turn++ {
		for a := range aircraft {
			bearing := (float64(a) + 0.5) * 2 * math.Pi / aircraft
			atUS := 1000e6 + (float64(turn)+bearingDeg(r.lat, r.lon, 51.0+0.6*math.Cos(bearing), 1.0+1.0*math.Sin(bearing))/360)*r.periodS*1e6
			for reply := range 4 {
				events = append(events, event{atUS + float64(reply)*r.gapUS, uint32(0xA00001 + a)})
			}
		}
	}
	sort.Slice(events, func(i, j int) bool { return events[i].atUS < events[j].atUS })
	lastUS, nextAnalysis := events[0].atUS, events[0].atUS+1e6
	for _, ev := range events {
		clock.Advance(time.Duration(ev.atUS-lastUS) * time.Microsecond)
		lastUS = ev.atUS
		bearing := (float64(ev.icao-0xA00001) + 0.5) * 2 * math.Pi / aircraft
		e.positions.Update(ev.icao, 51.0+0.6*math.Cos(bearing), 1.0+1.0*math.Sin(bearing), nil, float64(rcclock.Now().UnixNano())/1e9)
		e.onRadarEvent(&protocol.RadarEvent{MsgType: protocol.MsgRadarEvent, IID: 7, ICAO: ev.icao, ArrivalUS: ev.atUS})
		if ev.atUS >= nextAnalysis {
			e.analyseAllIIDs()
			e.analyseEqualLanes(rcclock.Now())
			nextAnalysis += 1e6
		}
	}
	lane := equalLaneSynced(t, e, 2, r)
	if e.equalCounts[lane].sole == 0 {
		t.Fatal("the code's only lane takes the bursts no pattern sorts")
	}
}

func TestEachLanesSyncIsLoggedBesideTheCodesOwn(t *testing.T) {
	e := playTwoRadars(t, 300, true)
	path := filepath.Join(t.TempDir(), "site-fit.ndjson")
	e.siteFamilies = newFamilyShadow(path, "1", nil)
	e.equalLogged = time.Time{}
	e.analyseEqualLanes(rcclock.Now())
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	lanes := map[int64]laneRecord{}
	var own []laneRecord
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		var r laneRecord
		if err := json.Unmarshal([]byte(line), &r); err != nil {
			t.Fatal(err)
		}
		switch r.Kind {
		case "equal_lane":
			lanes[r.Radar] = r
		case "lane":
			own = append(own, r)
		default:
			t.Fatalf("unexpected record: %+v", r)
		}
	}
	if len(lanes) != 2 || !lanes[1].Timing || lanes[2].Timing || lanes[1].Bursts == 0 || lanes[2].Bursts == 0 {
		t.Fatalf("want both radars, the code's timing radar marked: %+v", lanes)
	}
	if len(own) != 1 || own[0].IID != 7 || own[0].Radar != 0 || !own[0].Sync || own[0].SyncPeriodS == nil ||
		math.Abs(*own[0].SyncPeriodS-laneMain.periodS) > 0.002 {
		t.Fatalf("want the code's own sync logged beside its lanes, as radar 0: %+v", own)
	}
}

func TestACodesOnlyEqualLaneKeepsAnUnlistedRadarsBurstsOut(t *testing.T) {
	// As II-11 on dev (2026-12-14): the code lists one radar, but most of its
	// bursts come from another, not yet found. Once the listed radar's lane is
	// usable, bursts off its beam are left out rather than fed to it.
	t.Setenv("RADAR_CORE_PULSE_SORTING", "1")
	clock := rcclock.NewManual(time.Unix(1_800_000_000, 0))
	t.Cleanup(rcclock.Set(clock))
	e := newEngine()
	t.Cleanup(e.writer.Close)
	listed, unlisted := laneOther, laneMain
	sendConfig(t, e, "IID_RADARS:7", map[string]interface{}{
		"radars": []interface{}{map[string]interface{}{"id": 2, "period_s": listed.periodS, "lat": listed.lat, "lon": listed.lon, "source": "pin"}},
	})
	const aircraft, seconds = 10, 900.0
	type event struct {
		atUS float64
		icao uint32
	}
	var events []event
	place := func(a int) (float64, float64) {
		bearing := (float64(a) + 0.5) * 2 * math.Pi / aircraft
		return 51.0 + 0.6*math.Cos(bearing), 1.0 + 1.0*math.Sin(bearing)
	}
	for _, r := range []struct {
		radar   laneRadar
		replies int
	}{{listed, 2}, {unlisted, 6}} { // the unlisted radar is heard three times as often
		for turn := 0; float64(turn)*r.radar.periodS < seconds; turn++ {
			for a := range aircraft {
				lat, lon := place(a)
				atUS := 1000e6 + (float64(turn)+bearingDeg(r.radar.lat, r.radar.lon, lat, lon)/360)*r.radar.periodS*1e6
				for reply := range r.replies {
					events = append(events, event{atUS + float64(reply)*r.radar.gapUS, uint32(0xA00001 + a)})
				}
			}
		}
	}
	sort.Slice(events, func(i, j int) bool { return events[i].atUS < events[j].atUS })
	lastUS, nextAnalysis := events[0].atUS, events[0].atUS+1e6
	for _, ev := range events {
		clock.Advance(time.Duration(ev.atUS-lastUS) * time.Microsecond)
		lastUS = ev.atUS
		lat, lon := place(int(ev.icao - 0xA00001))
		e.positions.Update(ev.icao, lat, lon, nil, float64(rcclock.Now().UnixNano())/1e9)
		e.onRadarEvent(&protocol.RadarEvent{MsgType: protocol.MsgRadarEvent, IID: 7, ICAO: ev.icao, ArrivalUS: ev.atUS})
		if ev.atUS >= nextAnalysis {
			e.analyseAllIIDs()
			e.analyseEqualLanes(rcclock.Now())
			nextAnalysis += 1e6
		}
	}
	lane := equalLaneSynced(t, e, 2, listed)
	if e.equalCounts[lane].offBeam == 0 {
		t.Fatal("no burst was kept off the code's only lane")
	}
	t.Logf("only lane: %d bursts taken, %d kept out", e.equalCounts[lane].sole, e.equalCounts[lane].offBeam)
}

func TestEqualLanesSeedOnlyBurstsWithAPosition(t *testing.T) {
	// As II-2/45 on dev (2026-12-15): a lane not usable was seeded with every
	// burst no usable lane claimed, those of aircraft with no fresh position
	// included, 166 a minute against 0 on the old lanes, and could not get back.
	// The old gateBurst seeded nothing without a position; nor do equal lanes,
	// on a shared code or as a code's only lane.
	clock := rcclock.NewManual(time.Unix(1_800_000_000, 0))
	t.Cleanup(rcclock.Set(clock))
	for _, listed := range [][]laneRadar{{laneMain, laneOther}, {laneMain}} {
		e := newEngine()
		t.Cleanup(e.writer.Close)
		radars := make([]interface{}, len(listed))
		for i, r := range listed {
			radars[i] = map[string]interface{}{"id": i + 1, "period_s": r.periodS, "lat": r.lat, "lon": r.lon, "source": "pin"}
		}
		sendConfig(t, e, "IID_RADARS:7", map[string]interface{}{"radars": radars})
		lanes := e.equalLanes[7]
		if len(lanes) != len(listed) {
			t.Fatalf("%d equal lanes for %d radars", len(lanes), len(listed))
		}
		fed := func() (n uint64) {
			for _, lane := range lanes {
				n += lane.bursts
			}
			return n
		}
		e.burstMu.Lock()
		e.routeEqual(7, &burst.FiredBurst{IID: 7, ICAO: 0xA00001, CentroidUS: 1000e6, NReplies: 2}, 1)
		e.burstMu.Unlock()
		if n := fed(); n != 0 {
			t.Fatalf("%d radar(s): a burst with no position was fed %d times", len(listed), n)
		}
		for _, lane := range lanes {
			if e.equalCounts[lane].unlocated != 1 {
				t.Fatalf("%d radar(s): radar %d counted %d bursts with no position, want 1", len(listed), lane.radar.id, e.equalCounts[lane].unlocated)
			}
		}
		e.positions.Update(0xA00002, 51.2, 1.3, nil, float64(rcclock.Now().UnixNano())/1e9)
		e.burstMu.Lock()
		e.routeEqual(7, &burst.FiredBurst{IID: 7, ICAO: 0xA00002, CentroidUS: 1001e6, NReplies: 2}, 1)
		e.burstMu.Unlock()
		if n := fed(); n != uint64(len(lanes)) {
			t.Fatalf("%d radar(s): a burst with a fresh position was fed %d times, want %d", len(listed), n, len(lanes))
		}
	}
}

func TestEachBurstSaysHowItWasRoutedAndItsMissPerLane(t *testing.T) {
	// Stage 4b-1: BURST_FIRED says which radar's lane took a burst and how far
	// the aircraft was from that lane's beam, judged before the burst updated
	// it; the backend cannot rebuild that from the latest RADAR_SYNC.
	e := playRadars(t, 900, true, false) // phase only: no pulse patterns
	lane := equalLaneSynced(t, e, 1, laneMain)
	periodS, epochUS, offsetDeg, _, ok := lane.state.BeamPhase()
	if !ok {
		t.Fatal("no beam phase")
	}
	const icao = 0xB00001
	lat, lon := 51.3, 1.6
	e.positions.Update(icao, lat, lon, nil, float64(rcclock.Now().UnixNano())/1e9)
	bearing := bearingDeg(laneMain.lat, laneMain.lon, lat, lon)
	// The arrival at which radar 1's beam points at the aircraft, a little
	// after the last burst played, then 4° later.
	turn := math.Ceil((float64(rcclock.Now().UnixNano())/1e3-epochUS)/(periodS*1e6)) + 1
	onBeamUS := epochUS + (turn+(bearing-offsetDeg)/360)*periodS*1e6
	for _, c := range []struct{ arrivalUS, wantDeg float64 }{{onBeamUS, 0}, {onBeamUS + 4.0/360*periodS*1e6, -4}} {
		e.burstMu.Lock()
		route := e.routeEqual(7, &burst.FiredBurst{IID: 7, ICAO: icao, CentroidUS: c.arrivalUS, NReplies: 2}, 1)
		e.burstMu.Unlock()
		if route.how != "gated" || len(route.lanes) != 1 || route.lanes[0].RadarID != 1 || !route.lanes[0].Usable {
			t.Fatalf("want the burst gated to radar 1 alone: %+v", route)
		}
		if r := route.lanes[0].ResidualDeg; r == nil || math.Abs(float64(*r)-c.wantDeg) > 0.5 {
			t.Fatalf("miss %v, want %.0f°", deref(r), c.wantDeg)
		}
	}
	// Far off radar 1's beam it is never radar 1's: radar 2's if on its beam
	// (gated, as it happens here), else said to be unclaimed with no lane named.
	e.burstMu.Lock()
	route := e.routeEqual(7, &burst.FiredBurst{IID: 7, ICAO: icao, CentroidUS: onBeamUS + 90.0/360*periodS*1e6, NReplies: 2}, 1)
	e.burstMu.Unlock()
	switch {
	case route.how == "unclaimed" && len(route.lanes) == 0:
	case route.how == "gated" && len(route.lanes) == 1 && route.lanes[0].RadarID == 2 && math.Abs(float64(deref(route.lanes[0].ResidualDeg))) <= laneGateDeg:
	default:
		t.Fatalf("a burst 90° off radar 1's beam: %+v", route)
	}
}
