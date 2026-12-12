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

	rcclock "github.com/caiusseverus/adsb-dashboard/radar-core/clock"
	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

// laneRadar is a synthetic radar: where it is, how fast it turns and how its
// replies are spaced.
type laneRadar struct {
	lat, lon, periodS, gapUS float64
}

var (
	laneMain  = laneRadar{51.0, 0.0, 4.0, 9830}
	laneOther = laneRadar{51.0, 2.0, 5.0, 6800}
)

// playTwoRadars runs both radars on code 7 over the same ring of aircraft for
// the given seconds. With listed set, the backend's radar list names both.
func playTwoRadars(t *testing.T, seconds float64, listed bool) *engine {
	t.Helper()
	t.Setenv("RADAR_CORE_PULSE_SORTING", "1")
	clock := rcclock.NewManual(time.Unix(1_800_000_000, 0))
	t.Cleanup(rcclock.Set(clock))
	e := newEngine()
	t.Cleanup(e.writer.Close)
	e.restoreVerifiedModel(&protocol.ConfigUpdate{
		Key: "IID_VERIFIED_MODEL:7",
		Value: map[string]interface{}{
			"base_period_s": laneMain.periodS, "verified_period_s": laneMain.periodS,
			"lat": laneMain.lat, "lon": laneMain.lon, "cep_m": 100.0, "site_inliers": 18, "site_verified_at": 100.0,
		},
	})
	e.sorter.learn(7, []*spacingRadar{
		{period: laneMain.periodS, latest: steadyPattern(laneMain.gapUS / 1000)},
		{period: laneOther.periodS, latest: steadyPattern(laneOther.gapUS / 1000)},
	})
	if listed {
		radar := func(id int, r laneRadar) map[string]interface{} {
			return map[string]interface{}{"id": id, "period_s": r.periodS, "lat": r.lat, "lon": r.lon, "source": "pin"}
		}
		sendConfig(t, e, "IID_RADARS:7", map[string]interface{}{
			"radars": []interface{}{radar(1, laneMain), radar(2, laneOther)},
		})
	}

	type event struct {
		atUS float64
		icao uint32
	}
	var events []event
	const aircraft = 10
	for _, r := range []laneRadar{laneMain, laneOther} {
		for turn := 0; float64(turn)*r.periodS < seconds; turn++ {
			for a := range aircraft {
				bearing := (float64(a) + 0.5) * 2 * math.Pi / aircraft
				lat, lon := 51.0+0.6*math.Cos(bearing), 1.0+1.0*math.Sin(bearing)
				atUS := 1000e6 + (float64(turn)+bearingDeg(r.lat, r.lon, lat, lon)/360)*r.periodS*1e6
				for reply := range 4 {
					events = append(events, event{atUS + float64(reply)*r.gapUS, uint32(0xA00001 + a)})
				}
			}
		}
	}
	sort.Slice(events, func(i, j int) bool { return events[i].atUS < events[j].atUS })
	lastUS, nextAnalysis := events[0].atUS, events[0].atUS+1e6
	for _, ev := range events {
		clock.Advance(time.Duration(ev.atUS-lastUS) * time.Microsecond)
		lastUS = ev.atUS
		now := float64(rcclock.Now().UnixNano()) / 1e9
		a := ev.icao - 0xA00001
		bearing := (float64(a) + 0.5) * 2 * math.Pi / aircraft
		e.positions.Update(ev.icao, 51.0+0.6*math.Cos(bearing), 1.0+1.0*math.Sin(bearing), nil, now)
		e.onRadarEvent(&protocol.RadarEvent{MsgType: protocol.MsgRadarEvent, IID: 7, ICAO: ev.icao, ArrivalUS: ev.atUS})
		if ev.atUS >= nextAnalysis {
			e.analyseAllIIDs()
			e.analyseLanes(rcclock.Now())
			nextAnalysis += 1e6
		}
	}
	return e
}

func TestALaneSyncsAnotherRadarOnTheCode(t *testing.T) {
	e := playTwoRadars(t, 600, true)
	lanes := e.lanes[7]
	if len(lanes) != 1 || lanes[0].radar.id != 2 {
		t.Fatalf("want one lane, for radar 2: %+v", lanes)
	}
	lane := lanes[0]
	present, _, periodS, _, _, _, _, _, nFrames, _, _ := lane.state.SyncProtocolSnapshot()
	if lane.bursts == 0 || !present || periodS == nil || nFrames == 0 {
		t.Fatalf("lane not synced: %d bursts, sync %v, %d sync frames", lane.bursts, present, nFrames)
	}
	if math.Abs(*periodS-laneOther.periodS) > 0.002 {
		t.Fatalf("lane synced at %.4f s, want %.1f", *periodS, laneOther.periodS)
	}
	present, _, periodS, _, _, _, _, _, _, _, _ = e.states[7].SyncProtocolSnapshot()
	if !present || periodS == nil || math.Abs(*periodS-laneMain.periodS) > 0.002 {
		t.Fatalf("the code's own sync moved: %v %v", present, periodS)
	}
}

func TestLanesLeaveTheCodesOwnSyncAsItWas(t *testing.T) {
	without := playTwoRadars(t, 300, false)
	with := playTwoRadars(t, 300, true)
	if len(without.lanes) != 0 || len(with.lanes[7]) != 1 {
		t.Fatal("lanes only with a radar list")
	}
	type out struct {
		frames, records, emitted uint64
		sync                     [3]float64
	}
	read := func(e *engine) out {
		_, _, periodS, epochUS, offset, _, _, _, nFrames, _, _ := e.states[7].SyncProtocolSnapshot()
		o := out{frames: e.framesEmitted.Load(), records: uint64(e.states[7].BurstRecordCount()), emitted: uint64(nFrames)}
		if periodS != nil {
			o.sync = [3]float64{*periodS, *epochUS, *offset}
		}
		return o
	}
	if a, b := read(without), read(with); a != b {
		t.Fatalf("the code's own output changed with lanes:\nwithout %+v\nwith    %+v", a, b)
	}
}

func TestLanesFollowTheRadarList(t *testing.T) {
	e := newEngine()
	t.Cleanup(e.writer.Close)
	sendConfig(t, e, "IID_BASE_PERIOD_S:7", 4.0)
	list := func(radars ...map[string]interface{}) {
		entries := make([]interface{}, len(radars))
		for i, r := range radars {
			entries[i] = r
		}
		sendConfig(t, e, "IID_RADARS:7", map[string]interface{}{"radars": entries})
	}
	main := map[string]interface{}{"id": 1, "period_s": 4.001, "lat": 51.0, "lon": 0.0}
	other := map[string]interface{}{"id": 2, "period_s": 5.0, "lat": 51.0, "lon": 2.0}
	list(main, other)
	if lanes := e.lanes[7]; len(lanes) != 1 || lanes[0].radar.id != 2 {
		t.Fatalf("the radar the code follows has no lane, the other has one: %+v", lanes)
	}
	first := e.lanes[7][0]
	moved := map[string]interface{}{"id": 2, "period_s": 5.0, "lat": 51.05, "lon": 2.0}
	list(main, moved)
	if lane := e.lanes[7][0]; lane != first || lane.origin.Generation == 0 || lane.origin.Lat != 51.05 {
		t.Fatalf("a moved radar keeps its lane with the new place: %+v", lane)
	}
	list(main)
	if _, ok := e.lanes[7]; ok || len(e.laneStates) != 0 {
		t.Fatal("a radar no longer listed loses its lane")
	}
}

func TestEachLanesSyncIsLoggedBesideTheCodesOwn(t *testing.T) {
	e := playTwoRadars(t, 300, true)
	path := filepath.Join(t.TempDir(), "site-fit.ndjson")
	e.siteFamilies = newFamilyShadow(path, "1", nil)
	e.lanesLogged = time.Time{}
	e.analyseLanes(rcclock.Now())
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	got := map[int64]laneRecord{}
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		var r laneRecord
		if err := json.Unmarshal([]byte(line), &r); err != nil {
			t.Fatal(err)
		}
		if r.Kind == "lane" && r.IID == 7 {
			got[r.Radar] = r
		}
	}
	lane, own := got[2], got[0]
	if len(got) != 2 || !lane.Sync || lane.Bursts == 0 || lane.SyncPeriodS == nil || !own.Sync || own.SyncPeriodS == nil {
		t.Fatalf("want radar 2's lane and the code's own sync, both synced: %+v", got)
	}
	if math.Abs(*lane.SyncPeriodS-laneOther.periodS) > 0.002 || math.Abs(*own.SyncPeriodS-laneMain.periodS) > 0.002 {
		t.Fatalf("periods: lane %.4f, own %.4f", *lane.SyncPeriodS, *own.SyncPeriodS)
	}
}
