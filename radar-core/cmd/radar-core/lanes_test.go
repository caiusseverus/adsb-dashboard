package main

import (
	"bytes"
	"encoding/json"
	"github.com/caiusseverus/adsb-dashboard/radar-core/iid"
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
	return playRadars(t, seconds, listed, true)
}

// playRadars is playTwoRadars; without patterns, pulse sorting knows neither
// radar, as when two radars are spaced too alike to tell apart.
func playRadars(t *testing.T, seconds float64, listed, patterns bool) *engine {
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
		},
	})
	sendConfig(t, e, "IID_FIT_ORIGIN:7", map[string]interface{}{
		"lat": laneMain.lat, "lon": laneMain.lon, "period_s": laneMain.periodS,
	})
	if patterns {
		e.sorter.learn(7, []*spacingRadar{
			{period: laneMain.periodS, latest: steadyPattern(laneMain.gapUS / 1000)},
			{period: laneOther.periodS, latest: steadyPattern(laneOther.gapUS / 1000)},
		})
	}
	if listed {
		radar := func(id int, r laneRadar) map[string]interface{} {
			return map[string]interface{}{"id": id, "period_s": r.periodS, "lat": r.lat, "lon": r.lon, "source": "pin", "timing": r == laneMain}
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
			e.analyseEqualLanes(rcclock.Now())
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
	main := map[string]interface{}{"id": 1, "period_s": 4.001, "lat": 51.0, "lon": 0.0, "timing": true}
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
	unmarked := map[string]interface{}{"id": 1, "period_s": 4.001, "lat": 51.0, "lon": 0.0}
	list(unmarked, moved)
	if lanes := e.lanes[7]; len(lanes) != 2 {
		t.Fatalf("with no radar marked as the code's timing radar, every listed radar has a lane: %+v", lanes)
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

func TestThePhaseGateSyncsALaneSortingCannotFeed(t *testing.T) {
	// Nothing is sorted, so half the code's own sync frames come from the
	// second radar and it misses by more than it may to be reported synced.
	// The gate still uses its phase to seed the lane.
	e := playRadars(t, 900, true, false)
	lanes := e.lanes[7]
	if len(lanes) != 1 {
		t.Fatalf("want one lane: %+v", lanes)
	}
	lane := lanes[0]
	_, usable, periodS, _, _, _, _, _, _, _, _ := lane.state.SyncProtocolSnapshot()
	t.Logf("lane: %d bursts, %d seeded, %d gated, usable %v", lane.bursts, lane.seeded, lane.gated, usable)
	if lane.seeded == 0 || lane.gated == 0 || !usable || periodS == nil || math.Abs(*periodS-laneOther.periodS) > 0.002 {
		t.Fatalf("lane not started by the code's own radar and then held by its gate: period %v", periodS)
	}
	// The gate must give the lane its own radar's bursts: nearly all it was
	// given once synced should be from the 5 s radar, which sweeps 2/3 as often.
	if share := float64(lane.gated) / float64(lane.bursts); share < 0.5 {
		t.Fatalf("only %.0f %% of the lane's bursts came through its gate", share*100)
	}
	// Nearly every burst the lane holds is its own radar's. Bursts where both
	// radars lit an aircraft at once merge into one of 8 replies, either's.
	own, records := 0, 0
	for _, r := range lane.state.BurstRecordsWindow(0, math.Inf(1)) {
		if r.NReplies > 4 {
			continue
		}
		records++
		a := float64(r.ICAO - 0xA00001)
		bearing := (a + 0.5) * 2 * math.Pi / 10
		toAircraft := bearingDeg(laneOther.lat, laneOther.lon, 51.0+0.6*math.Cos(bearing), 1.0+1.0*math.Sin(bearing))
		firstUS := r.CentroidUS - 1.5*laneOther.gapUS
		if math.Abs(math.Remainder((firstUS-1000e6)/(laneOther.periodS*1e6)*360-toAircraft, 360)) < 1 {
			own++

		}
	}
	t.Logf("lane holds %d single-radar bursts, %d its own radar's", records, own)
	if records == 0 || float64(own) < 0.98*float64(records) {
		t.Fatalf("lane holds %d single-radar bursts, only %d its own radar's", records, own)
	}
}

func TestThePhaseGateLeavesTheCodesOwnSyncAsItWas(t *testing.T) {
	without := playRadars(t, 600, false, false)
	with := playRadars(t, 600, true, false)
	a, b := without.states[7], with.states[7]
	_, ua, pa, ea, oa, _, _, _, na, _, _ := a.SyncProtocolSnapshot()
	_, ub, pb, eb, ob, _, _, _, nb, _, _ := b.SyncProtocolSnapshot()
	if ua != ub || na != nb || (pa == nil) != (pb == nil) || (pa != nil && (*pa != *pb || *ea != *eb || *oa != *ob)) ||
		without.framesEmitted.Load() != with.framesEmitted.Load() || a.BurstRecordCount() != b.BurstRecordCount() {
		t.Fatal("the code's own sync or frames changed with the phase gate")
	}
}

func TestEveryFollowedRadarsSyncIsSent(t *testing.T) {
	e := playTwoRadars(t, 300, true)
	conn := &captureConn{}
	e.writer.SetConn(conn)
	e.analyseLanes(rcclock.Now())
	got := map[int64]*protocol.RadarSync{}
	for deadline := time.Now().Add(3 * time.Second); len(got) < 2 && time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		reader := bytes.NewReader(conn.Bytes())
		for reader.Len() > 0 {
			payload, err := protocol.ReadFrame(reader)
			if err != nil {
				break
			}
			if msg, err := protocol.Decode(payload); err == nil {
				if sync, ok := msg.(*protocol.RadarSync); ok {
					got[sync.RadarID] = sync
				}
			}
		}
	}
	own, lane := got[1], got[2]
	if own == nil || lane == nil {
		t.Fatalf("want a RADAR_SYNC for radar 1 (the code's own) and 2 (its lane): %+v", got)
	}
	if !own.Main || lane.Main || own.IID != 7 || lane.IID != 7 {
		t.Fatalf("main flags or codes wrong: %+v %+v", own, lane)
	}
	if !own.Usable || !lane.Usable || math.Abs(*own.PeriodS-laneMain.periodS) > 0.002 ||
		math.Abs(*lane.PeriodS-laneOther.periodS) > 0.002 || lane.Bursts == 0 {
		t.Fatalf("each radar's own sync: own %+v, lane %+v", own, lane)
	}
}

func TestALooseOrLostSyncIsNotUsable(t *testing.T) {
	synced := func(residual float64) *iid.IIDState {
		s := iid.NewIIDState(40)
		s.Sync = &iid.SyncState{
			SyncQuality: 1, PeriodAgreesWithDF: true, LastUpdateEpochStrictGatePass: true,
			BasePeriodS: 4.0, EffectivePeriodS: 4.0, ResidualEMA: residual, AcceptedResidualEMA: residual,
		}
		return s
	}
	tight, loose := synced(2), synced(26)
	strayed := synced(2) // one outlier rejected: the overall average is up, the accepted one is not
	strayed.Sync.ResidualEMA = 17
	lost := synced(2) // most frames rejected: the few accepted ones passed the outlier test by chance
	lost.Sync.RejectShareEMA = 0.8
	now := time.Unix(1_800_000_000, 0)
	for _, main := range []bool{true, false} {
		if !radarSync(tight, 7, main, now).Usable || radarSync(loose, 7, main, now).Usable || !radarSync(strayed, 7, main, now).Usable {
			t.Fatalf("main %v: tight %v, loose %v, strayed %v", main,
				radarSync(tight, 7, main, now).Usable, radarSync(loose, 7, main, now).Usable, radarSync(strayed, 7, main, now).Usable)
		}
	}
	if laneUsable(lost) || !radarSync(lost, 7, true, now).Usable {
		t.Fatal("a lane rejecting most frames is used, or the code's own sync is judged on its reject share")
	}
	if r := radarSync(strayed, 7, false, now).ResidualEMA; r == nil || *r != 2 {
		t.Fatalf("reported residual %v, want the accepted frames' 2", r)
	}
}

func TestALaneRecordSaysWhyItsSyncIsNotUsable(t *testing.T) {
	synced := func(change func(*iid.SyncState)) *iid.IIDState {
		s := iid.NewIIDState(40)
		s.Sync = &iid.SyncState{
			SyncQuality: 1, PeriodAgreesWithDF: true, LastUpdateEpochStrictGatePass: true,
			BasePeriodS: 4.0, EffectivePeriodS: 4.0, ResidualEMA: 2, AcceptedResidualEMA: 2,
		}
		if change != nil {
			change(s.Sync)
		}
		return s
	}
	cases := []struct {
		name  string
		state *iid.IIDState
		want  string
	}{
		{"usable", synced(nil), ""},
		{"no sync", iid.NewIIDState(40), iid.SyncUnusableReasonNoSync},
		{"weak", synced(func(s *iid.SyncState) { s.SyncQuality = 0.1 }), "quality_below_threshold"},
		{"coasting", synced(func(s *iid.SyncState) { s.Holdover = true }), "holdover"},
		{"period", synced(func(s *iid.SyncState) { s.PeriodAgreesWithDF = false }), "period_disagrees_with_df"},
		{"gate", synced(func(s *iid.SyncState) { s.LastUpdateEpochStrictGatePass = false }), "strict_gate_failed"},
		{"loose", synced(func(s *iid.SyncState) { s.AcceptedResidualEMA = 26 }), "residual_above_limit"},
		{"lost", synced(func(s *iid.SyncState) { s.RejectShareEMA = 0.8 }), laneRejectsMost},
	}
	for _, c := range cases {
		record := laneSync(c.state, 40, 9, 4.0, 0, 0)
		if record.NotUsable != c.want || record.Usable != (c.want == "") || laneUsable(c.state) != (c.want == "") {
			t.Errorf("%s: not_usable %q usable %v, want %q", c.name, record.NotUsable, record.Usable, c.want)
		}
		line, err := json.Marshal(record)
		if err != nil {
			t.Fatal(err)
		}
		if has := strings.Contains(string(line), `"not_usable"`); has != (c.want != "") {
			t.Errorf("%s: logged %s", c.name, line)
		}
	}
}

func TestALaneStartsOnACodeWhoseOwnRadarHasNoPhase(t *testing.T) {
	// As codes 75 and 78 on dev (2026-12-13): the code's own period follows
	// none of its radars, so the code has no place and never syncs, and pulse
	// sorting does not know its one listed radar. The lane must still be fed.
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
			e.analyseLanes(rcclock.Now())
			e.analyseEqualLanes(rcclock.Now())
			nextAnalysis += 1e6
		}
	}
	if _, _, _, _, phased := e.states[7].BeamPhase(); phased {
		t.Fatal("the code's own radar has a phase; the test needs it to have none")
	}
	lanes := e.lanes[7]
	if len(lanes) != 1 {
		t.Fatalf("want one lane: %+v", lanes)
	}
	lane := lanes[0]
	_, usable, periodS, _, _, _, _, _, _, _, _ := lane.state.SyncProtocolSnapshot()
	t.Logf("lane: %d bursts, %d seeded, usable %v", lane.bursts, lane.seeded, usable)
	if lane.seeded == 0 || !usable || periodS == nil || math.Abs(*periodS-r.periodS) > 0.002 {
		t.Fatalf("lane not fed and synced: %d seeded, usable %v, period %v", lane.seeded, usable, periodS)
	}
}
