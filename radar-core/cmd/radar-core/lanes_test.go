package main

import (
	"bytes"
	"encoding/json"
	"github.com/caiusseverus/adsb-dashboard/radar-core/iid"
	"math"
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
	// Until 15 Dec 2026 (stage 4b-4e) the code's own model was seeded here with
	// the main radar's period and place (IID_VERIFIED_MODEL, IID_FIT_ORIGIN), and
	// its rotation analysed beside the lanes'. Neither changed what a lane did.
	if patterns {
		e.sorter.learn(7, []*spacingRadar{
			{period: laneMain.periodS, latest: steadyPattern(laneMain.gapUS / 1000)},
			{period: laneOther.periodS, latest: steadyPattern(laneOther.gapUS / 1000)},
		})
	}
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
			e.analyseEqualLanes(rcclock.Now())
			nextAnalysis += 1e6
		}
	}
	return e
}

func TestLanesFollowTheRadarList(t *testing.T) {
	e := newEngine()
	t.Cleanup(e.writer.Close)
	list := func(radars ...map[string]interface{}) {
		entries := make([]interface{}, len(radars))
		for i, r := range radars {
			entries[i] = r
		}
		sendConfig(t, e, "IID_RADARS:7", map[string]interface{}{"radars": entries})
	}
	timed := map[string]interface{}{"id": 1, "period_s": 4.001, "lat": 51.0, "lon": 0.0}
	other := map[string]interface{}{"id": 2, "period_s": 5.0, "lat": 51.0, "lon": 2.0}
	list(timed, other)
	if lanes := e.equalLanes[7]; len(lanes) != 2 || lanes[0].radar.id != 1 || lanes[1].radar.id != 2 {
		t.Fatalf("every listed radar has a lane: %+v", lanes)
	}
	first := e.equalLanes[7][1]
	moved := map[string]interface{}{"id": 2, "period_s": 5.0, "lat": 51.05, "lon": 2.0}
	list(timed, moved)
	if lane := e.equalLanes[7][1]; lane != first || lane.origin.Generation == 0 || lane.origin.Lat != 51.05 {
		t.Fatalf("a moved radar keeps its lane with the new place: %+v", lane)
	}
	list(timed)
	if lanes := e.equalLanes[7]; len(lanes) != 1 || lanes[0].radar.id != 1 || len(e.laneStates) != 1 {
		t.Fatal("a radar no longer listed loses its lane")
	}
	sendConfig(t, e, "IID_RADARS:7", map[string]interface{}{"radars": []interface{}{}})
	if _, ok := e.equalLanes[7]; ok || len(e.laneStates) != 0 {
		t.Fatal("a code whose list is cleared has no lanes")
	}
}

func TestEveryListedRadarsSyncIsSent(t *testing.T) {
	e := playTwoRadars(t, 300, true)
	conn := &captureConn{}
	e.writer.SetConn(conn)
	e.analyseEqualLanes(rcclock.Now())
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
	timed, other := got[1], got[2]
	if timed == nil || other == nil {
		t.Fatalf("want a RADAR_SYNC for radar 1 (the code's timing radar) and 2: %+v", got)
	}
	if timed.Main || other.Main || timed.IID != 7 || other.IID != 7 {
		t.Fatalf("no radar's sync is the code's own: %+v %+v", timed, other)
	}
	for _, sync := range []*protocol.RadarSync{timed, other} {
		if !sync.Usable || sync.Bursts == 0 || sync.Gated == 0 {
			t.Fatalf("each radar's own sync, usable, with the bursts placed to it: %+v", sync)
		}
	}
	if math.Abs(*timed.PeriodS-laneMain.periodS) > 0.002 || math.Abs(*other.PeriodS-laneOther.periodS) > 0.002 {
		t.Fatalf("periods: %v %v", *timed.PeriodS, *other.PeriodS)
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
	if !radarSync(tight, 7, now).Usable || radarSync(loose, 7, now).Usable || !radarSync(strayed, 7, now).Usable {
		t.Fatalf("tight %v, loose %v, strayed %v",
			radarSync(tight, 7, now).Usable, radarSync(loose, 7, now).Usable, radarSync(strayed, 7, now).Usable)
	}
	if laneUsable(lost) || radarSync(lost, 7, now).Usable {
		t.Fatal("a lane rejecting most frames is used")
	}
	if r := radarSync(strayed, 7, now).ResidualEMA; r == nil || *r != 2 {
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

// sent decodes what the engine wrote to conn, waiting up to 3 s for want
// messages that keep says to keep.
func sent(conn *captureConn, want int, keep func(interface{}) bool) []interface{} {
	var got []interface{}
	for deadline := time.Now().Add(3 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		got = got[:0]
		reader := bytes.NewReader(conn.Bytes())
		for reader.Len() > 0 {
			payload, err := protocol.ReadFrame(reader)
			if err != nil {
				break
			}
			if msg, err := protocol.Decode(payload); err == nil && keep(msg) {
				got = append(got, msg)
			}
		}
		if len(got) >= want {
			break
		}
	}
	return got
}

func TestEachLanesFramesGoOutTaggedWithItsRadar(t *testing.T) {
	// Stage 4b-1: a lane's frames reach the backend, tagged with the radar, so
	// that the page can show one radar's sweep. Its accumulator's own, untagged
	// output stays off.
	e := playTwoRadars(t, 120, true)
	conn := &captureConn{}
	e.writer.SetConn(conn)
	for _, lane := range e.equalLanes[7] {
		lane.acc.OnFrameEmitted(&protocol.FrameReady{MsgType: protocol.MsgFrameReady, IID: 7, PeriodS: lane.radar.periodS})
	}
	frames := sent(conn, 2, func(m interface{}) bool { _, ok := m.(*protocol.FrameReady); return ok })
	radars := map[int64]bool{}
	for _, m := range frames {
		radars[m.(*protocol.FrameReady).RadarID] = true
	}
	if len(frames) != 2 || !radars[1] || !radars[2] {
		t.Fatalf("want one frame tagged with each of radars 1 and 2: %+v", frames)
	}
}

func TestANotUsableSyncSaysWhy(t *testing.T) {
	t.Setenv("RADAR_CORE_SYNC_MODE", "reference") // it loses the lane's sync, which only this mode reports
	e := playTwoRadars(t, 300, true)
	conn := &captureConn{}
	e.writer.SetConn(conn)
	lane := e.equalLanes[7][0]
	lane.state.Sync = nil // lost
	e.analyseEqualLanes(rcclock.Now())
	for _, m := range sent(conn, 2, func(m interface{}) bool { _, ok := m.(*protocol.RadarSync); return ok }) {
		sync := m.(*protocol.RadarSync)
		switch {
		case sync.RadarID == lane.radar.id && (sync.Usable || sync.NotUsable == ""):
			t.Fatalf("a lost sync must say why it is not usable: %+v", sync)
		case sync.RadarID != lane.radar.id && (!sync.Usable || sync.NotUsable != ""):
			t.Fatalf("a usable sync gives no reason: %+v", sync)
		}
	}
}

// sendConfig passes a value through the wire encoding, as the backend sends it.
// (It lived in fit_origin_test.go until that file went on 15 Dec 2026.)
func sendConfig(t *testing.T, e *engine, key string, value interface{}) {
	t.Helper()
	raw, err := protocol.Encode(&protocol.ConfigUpdate{MsgType: protocol.MsgConfigUpdate, Key: key, Value: value})
	if err != nil {
		t.Fatal(err)
	}
	msg, err := protocol.Decode(raw)
	if err != nil {
		t.Fatal(err)
	}
	e.onConfigUpdate(msg.(*protocol.ConfigUpdate))
}
