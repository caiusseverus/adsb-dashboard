package main

import (
	"bytes"
	"encoding/hex"
	"io"
	"math"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	rcclock "github.com/caiusseverus/adsb-dashboard/radar-core/clock"
	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

func TestPythonPositionWireWithdrawalRejectsReplayAndRetainsHistory(t *testing.T) {
	const stamp = 1800000000
	const aircraft = 0xabcdef
	restore := rcclock.Set(rcclock.NewManual(time.Unix(stamp+2, 0)))
	defer restore()
	e := newEngine()
	defer e.writer.Close()
	raw, err := os.ReadFile("../../protocol/testdata/position_stream.hex")
	if err != nil {
		t.Fatal(err)
	}
	packet, err := hex.DecodeString(strings.TrimSpace(string(raw)))
	if err != nil {
		t.Fatal(err)
	}
	reader := bytes.NewReader(packet)
	i := 0
	for {
		payload, err := protocol.ReadFrame(reader)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		msg, err := protocol.Decode(payload)
		if err != nil {
			t.Fatal(err)
		}
		switch m := msg.(type) {
		case *protocol.PositionUpdate:
			e.onPositionUpdate(m)
		case *protocol.ConfigUpdate:
			e.onConfigUpdate(m)
		default:
			t.Fatalf("bad message %T", msg)
		}
		if i == 0 {
			if e.positions.Get(aircraft) != nil {
				t.Fatal("native coordinate became current before first matching event")
			}
			e.onRadarEvent(taggedReply("receiver", 0, 125, 7))
			p := e.positions.Get(aircraft)
			if p == nil || p.Provenance.Clock != "receiver" || *p.Provenance.Ticks != 121 || p.Provenance.ReceiptTS == nil {
				t.Fatalf("missing native observation: %+v", p)
			}
		} else if e.positions.Get(aircraft) != nil {
			t.Fatal("withdrawn native position came back")
		}
		i++
	}
	json := e.positions.Get(2)
	if i != 4 || json == nil || json.Provenance.Source != "readsb_adsb" || json.Provenance.Ticks != nil {
		t.Fatal("JSON wall estimate lost or treated as native")
	}
	if len(e.siteFamilies.fixes[aircraft]) != 1 || e.siteFamilies.fixes[aircraft][0].ts != stamp {
		t.Fatal("valid historical sample was erased or stale replay added")
	}
}

func TestPositionDisconnectResetsCurrentNotHistoryAndLegacyExpires(t *testing.T) {
	clock := rcclock.NewManual(time.Unix(1800000000, 0))
	defer rcclock.Set(clock)()
	e := newEngine()
	defer e.writer.Close()
	ts := float64(clock.Now().Unix())
	msg := &protocol.PositionUpdate{ICAO: 1, Lat: 50, Lon: 1, TS: ts}
	e.onPositionUpdate(msg)
	if e.positions.Get(1) == nil {
		t.Fatal("legacy position unavailable")
	}
	clock.Advance(31 * time.Second)
	if e.positions.Get(1) != nil {
		t.Fatal("legacy fallback didn't expire")
	}
	msg.TS = float64(clock.Now().Unix())
	msg.Provenance = &protocol.PositionProvenance{Version: 1, Revision: 100, Source: "readsb_adsb", TimeBasis: "seen_pos_estimate", ExpiresAt: msg.TS + 15}
	e.onPositionUpdate(msg)
	e.burstMu.Lock()
	e.resetPositionConnectionLocked()
	e.burstMu.Unlock()
	if e.positions.Get(1) != nil || len(e.siteFamilies.fixes[1]) != 2 {
		t.Fatal("disconnect didn't isolate current authority")
	}
	msg.Provenance = &protocol.PositionProvenance{Version: 1, Revision: 1, Source: "readsb_adsb", TimeBasis: "seen_pos_estimate", ExpiresAt: msg.TS + 15}
	e.onPositionUpdate(msg)
	if e.positions.Get(1) == nil {
		t.Fatal("new connection's revision one could not reseed")
	}
}

func TestWithdrawWinsConcurrentStaleUpdate(t *testing.T) {
	defer rcclock.Set(rcclock.NewManual(time.Unix(1800000000, 0)))()
	e := newEngine()
	defer e.writer.Close()
	msg := &protocol.PositionUpdate{ICAO: 1, Lat: 50, Lon: 1, TS: 1800000000, Provenance: &protocol.PositionProvenance{
		Version: 1, Revision: 1, Source: "readsb_adsb", TimeBasis: "seen_pos_estimate", ExpiresAt: 1800000015,
	}}
	withdraw := &protocol.ConfigUpdate{Key: "POSITION_WITHDRAW_V1", Value: map[string]interface{}{"c": 1, "r": 2}}
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		for range 100 {
			e.onPositionUpdate(msg)
		}
	}()
	go func() { defer wg.Done(); <-start; e.onConfigUpdate(withdraw) }()
	close(start)
	wg.Wait()
	if e.positions.Get(1) != nil {
		t.Fatal("old update raced past its newer withdrawal")
	}
}

func nativePosition(rev, epoch uint64, src string, addr uint32, lat float64) *protocol.PositionUpdate {
	return &protocol.PositionUpdate{ICAO: addr, Lat: lat, Lon: 1, TS: 1800000000, Provenance: &protocol.PositionProvenance{
		Version: 1, Revision: rev, Source: "beast_adsb", TimeBasis: "native_beast", ExpiresAt: 1800000015,
		Clock: src, Epoch: &epoch, Ticks: &rev,
	}}
}

func TestNativePositionDoesNotLeakIntoEarlierBurstGeneration(t *testing.T) {
	defer rcclock.Set(rcclock.NewManual(time.Unix(1800000002, 0)))()
	e := newEngine()
	defer e.writer.Close()
	conn := &captureConn{}
	e.writer.SetConn(conn)
	e.onPositionUpdate(nativePosition(1, 0, "A", 125, 51))
	e.onRadarEvent(taggedReply("A", 0, 1, 7))              // first so pending epoch zero becomes active
	e.onPositionUpdate(nativePosition(2, 1, "A", 125, 52)) // writer prioritises position over remaining epoch-0 events
	last := taggedReply("A", 0, 3600001, 7)
	last.ICAO = 126
	e.onRadarEvent(last) // closes old burst while future position waits
	waitForCompleteFrames(t, conn, 1)
	check := func(want []float64) {
		r := bytes.NewReader(conn.Bytes())
		for i, lat := range want {
			payload, err := protocol.ReadFrame(r)
			if err != nil {
				t.Fatal(err)
			}
			decoded, err := protocol.Decode(payload)
			if err != nil {
				t.Fatal(err)
			}
			got := decoded.(*protocol.BurstFiredBatch).Events
			if len(got) != 1 || got[0].Lat == nil || *got[0].Lat != lat || got[0].Clock.Epoch != uint64(i) {
				t.Fatalf("wrong position/epoch: %+v, want latitude %.2f in epoch %d", got, lat, i)
			}
		}
	}
	check([]float64{51})
	if list := e.siteFamilies.fixes[125]; len(list) != 1 || list[0].lat != 51 {
		t.Fatal("future fix leaked into family history")
	}
	e.onRadarEvent(taggedReply("A", 1, 3600002, 7))
	last = taggedReply("A", 1, 7200002, 7)
	last.ICAO = 126
	e.onRadarEvent(last)
	waitForCompleteFrames(t, conn, 2)
	check([]float64{51, 52})
	if p := e.positions.Get(125); p == nil || p.Lat != 52 || len(e.pendingNativePositions) != 0 {
		t.Fatal("matching epoch did not promote future fix")
	}
}

func TestPositionNewSourceReconnectAndLegacyFallback(t *testing.T) {
	defer rcclock.Set(rcclock.NewManual(time.Unix(1800000002, 0)))()
	e := newEngine()
	defer e.writer.Close()
	reconnect := func() {
		e.burstMu.Lock()
		e.clockConnected = false
		e.resetPositionConnectionLocked()
		e.burstMu.Unlock()
	}
	e.onRadarEvent(taggedReply("A", 0, 1, 7))
	e.onPositionUpdate(nativePosition(1, 0, "A", 125, 51))
	reconnect()
	e.onPositionUpdate(nativePosition(1, 0, "B", 125, 52))
	if e.positions.Get(125) != nil {
		t.Fatal("fresh socket native position exposed before first event")
	}
	e.onRadarEvent(taggedReply("B", 0, 2, 7))
	if p := e.positions.Get(125); p == nil || p.Lat != 52 {
		t.Fatal("fresh source did not activate")
	}
	reconnect()
	e.onPositionUpdate(nativePosition(1, 0, "B", 125, 53))
	if e.positions.Get(125) != nil {
		t.Fatal("same source/epoch still requires first event on the new socket")
	}
	e.onRadarEvent(taggedReply("B", 0, 3, 7))
	if p := e.positions.Get(125); p == nil || p.Lat != 53 {
		t.Fatal("same clock reconnect did not reseed")
	}
	// Simulate an otherwise connected worker offered a legacy data stream:
	// even when previously active native values exist, retirement must not
	// depend on the non-nil generation pointer that we've just cleared.
	e.clockConnected = false
	e.onPositionUpdate(nativePosition(2, 1, "B", 125, 54))
	e.onRadarEvent(&protocol.RadarEvent{IID: 7, ICAO: 125, ArrivalUS: 2})
	if e.clockGeneration != nil || e.positions.Get(125) != nil || len(e.pendingNativePositions) != 0 {
		t.Fatal("legacy fallback retained native authority")
	}
}

func TestNativeWaitingFixWithdrawnBeforeGenerationActivates(t *testing.T) {
	defer rcclock.Set(rcclock.NewManual(time.Unix(1800000002, 0)))()
	e := newEngine()
	defer e.writer.Close()
	e.onRadarEvent(taggedReply("A", 0, 1, 7))
	e.onPositionUpdate(nativePosition(1, 1, "A", 125, 52))
	e.onConfigUpdate(&protocol.ConfigUpdate{Key: "POSITION_WITHDRAW_V1", Value: map[string]interface{}{"c": 125, "r": 2}})
	e.onRadarEvent(taggedReply("A", 1, 2, 7))
	if e.positions.Get(125) != nil || len(e.siteFamilies.fixes[125]) != 0 {
		t.Fatal("withdrawn staged fix activated")
	}
}

func TestExpiredOrMalformedUpdatesCannotCancelOtherGeneration(t *testing.T) {
	defer rcclock.Set(rcclock.NewManual(time.Unix(1800000002, 0)))()
	e := newEngine()
	defer e.writer.Close()
	e.onRadarEvent(taggedReply("A", 1, 1, 7))
	e.onPositionUpdate(nativePosition(1, 1, "A", 125, 52))
	e.onPositionUpdate(nativePosition(2, 2, "A", 125, 53))
	sendExpired := func(rev, epoch uint64) {
		m := nativePosition(rev, epoch, "A", 125, 54)
		m.Provenance.ExpiresAt = 1800000001
		e.onPositionUpdate(m)
	}
	sendExpired(3, 0) // retired, ignored despite new wire revision
	sendExpired(4, 3) // cannot cancel pending epoch 2 or the active epoch 1
	bad := nativePosition(5, 1, "A", 125, 54)
	bad.Provenance.Ticks = nil
	e.onPositionUpdate(bad)
	if p := e.positions.Get(125); p == nil || p.Lat != 52 {
		t.Fatal("invalid upsert implicitly withdrew active position")
	}
	staged, ok := e.pendingNativePositions[125]
	if !ok || *staged.Provenance.Epoch != 2 || staged.Lat != 53 {
		t.Fatal("other epoch cancelled a waiting position")
	}
	sendExpired(6, 2)
	if _, ok := e.pendingNativePositions[125]; ok {
		t.Fatal("latest expired update left same-epoch staging behind")
	}
	if p := e.positions.Get(125); p == nil || p.Lat != 52 {
		t.Fatal("expired staged fix withdrew active position")
	}
	sendExpired(7, 1)
	if p := e.positions.Get(125); p == nil || p.Lat != 52 {
		t.Fatal("expired upsert erased independently fresh authority")
	}
	e.onConfigUpdate(&protocol.ConfigUpdate{Key: "POSITION_WITHDRAW_V1", Value: map[string]interface{}{"c": 125, "r": 8}})
	if e.positions.Get(125) != nil {
		t.Fatal("explicit withdrawal did not win")
	}
}

func TestOnlyUsablePositionCommandsTakeOverLegacyStream(t *testing.T) {
	const at = 1800000000
	defer rcclock.Set(rcclock.NewManual(time.Unix(at+2, 0)))()
	for _, tc := range []struct {
		name   string
		change func(*protocol.PositionUpdate)
	}{
		{"malformed coordinates", func(m *protocol.PositionUpdate) { m.Lat = math.NaN() }},
		{"invalid basis", func(m *protocol.PositionUpdate) { m.Provenance.Source = "mlat" }},
		{"unknown time", func(m *protocol.PositionUpdate) { m.TS = 0 }},
		{"future time", func(m *protocol.PositionUpdate) { m.TS = at + 5 }},
		{"stale time", func(m *protocol.PositionUpdate) { m.TS = at - 100 }},
		{"invalid expiry", func(m *protocol.PositionUpdate) { m.Provenance.ExpiresAt = math.Inf(1) }},
		{"expired fix", func(m *protocol.PositionUpdate) { m.Provenance.ExpiresAt = at + 1 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEngine()
			defer e.writer.Close()
			legacy := &protocol.PositionUpdate{ICAO: 1, Lat: 50, Lon: 1, TS: at}
			e.onPositionUpdate(legacy)
			bad := nativePosition(999, 0, "A", 125, 52)
			tc.change(bad)
			e.onPositionUpdate(bad)
			legacy.ICAO = 2
			e.onPositionUpdate(legacy)
			if e.positionRevision != 0 || e.positions.Get(1) == nil || e.positions.Get(2) == nil ||
				len(e.pendingNativePositions) != 0 {
				t.Fatal("bad first upsert took over the legacy stream")
			}
			// A genuinely usable waiting fix can establish the v1 stream,
			// even while its position waits for matching DF11 activation.
			e.onPositionUpdate(nativePosition(1, 0, "A", 125, 52))
			if e.positionRevision != 1 || e.positions.Get(1) != nil || e.positions.Get(2) != nil ||
				e.positions.Get(125) != nil || len(e.pendingNativePositions) != 1 {
				t.Fatal("valid waiting upsert did not negotiate v1 safely")
			}
			legacy.ICAO = 3
			e.onPositionUpdate(legacy)
			if e.positions.Get(3) != nil {
				t.Fatal("legacy upsert bypassed negotiation")
			}
			e.onRadarEvent(taggedReply("A", 0, 1, 7))
			if e.positions.Get(125) == nil {
				t.Fatal("waiting position missing after activation")
			}
		})
	}
	for _, tc := range []struct {
		key   string
		value any
	}{
		{"POSITION_RESET_V1", uint64(2)},
		{"POSITION_WITHDRAW_V1", map[string]interface{}{"c": 1, "r": 2}},
	} {
		t.Run(tc.key, func(t *testing.T) {
			e := newEngine()
			defer e.writer.Close()
			legacy := &protocol.PositionUpdate{ICAO: 1, Lat: 50, Lon: 1, TS: at}
			e.onPositionUpdate(legacy)
			e.onConfigUpdate(&protocol.ConfigUpdate{Key: tc.key, Value: tc.value})
			e.onPositionUpdate(legacy)
			e.onPositionUpdate(nativePosition(1, 0, "A", 125, 52))
			if e.positions.Get(1) != nil || e.positionRevision != 2 || len(e.pendingNativePositions) != 0 {
				t.Fatal("valid v1 control did not take authority or protect revision order")
			}
		})
	}
}

func TestReconnectNewSenderRejectsOldEpochAndExpiresStagedPosition(t *testing.T) {
	const stamp = 1800000000
	clock := rcclock.NewManual(time.Unix(stamp+2, 0))
	defer rcclock.Set(clock)()
	e := newEngine()
	defer e.writer.Close()
	h := e.handlers()
	oldConn, newConn := &captureConn{}, &captureConn{}
	h.OnConnect(oldConn)
	h.OnRadarEvent(taggedReply("before", 7, 12_000, 7)) // leave a partial burst
	h.OnPositionUpdate(nativePosition(8, 7, "before", 125, 50))
	if e.positions.Get(125) == nil {
		t.Fatal("initial native position missing")
	}
	h.OnDisconnect()
	if _, ok := e.positions.GetRaw(125); ok {
		t.Fatal("disconnect retained current position authority")
	}

	h.OnConnect(newConn)
	h.OnPositionUpdate(nativePosition(1, 0, "after", 130, 51))
	clock.Advance(16 * time.Second) // first position expires while the replacement sends no DF11s
	fresh := nativePosition(2, 0, "after", 125, 52)
	fresh.TS, fresh.Provenance.ExpiresAt = stamp+18, stamp+33
	h.OnPositionUpdate(fresh)
	if _, ok := e.positions.GetRaw(125); ok {
		t.Fatal("new native position escaped staging before the first event")
	}
	h.OnRadarEvent(taggedReply("after", 0, 12_001, 7))
	if _, ok := e.positions.GetRaw(130); ok {
		t.Fatal("expired staged fix was promoted on restart")
	}
	h.OnRadarEvent(taggedReply("before", 7, 12_002, 7)) // late frame from retired sender
	h.OnRadarEvent(taggedReply("after", 0, 12_003, 7))
	trigger := taggedReply("after", 0, 3_612_003, 7)
	trigger.ICAO = 126
	h.OnRadarEvent(trigger)

	waitForCompleteFrames(t, newConn, 1)
	payload, err := protocol.ReadFrame(bytes.NewReader(newConn.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := protocol.Decode(payload)
	if err != nil {
		t.Fatal(err)
	}
	frames := decoded.(*protocol.BurstFiredBatch).Events
	if len(frames) != 1 {
		t.Fatalf("expected one new-connection burst, got %d", len(frames))
	}
	f := frames[0]
	if f.ICAO != 125 || f.NReplies != 2 || f.Clock == nil || f.Clock.Source != "after" || f.Clock.Epoch != 0 ||
		f.Lat == nil || *f.Lat != 52 {
		t.Fatalf("new-connection burst incorporated retired state: %+v", f)
	}
}

func TestNativeWallReprojectionKeepsCurrentButDoesNotRepeatHistoricalFix(t *testing.T) {
	for _, step := range []int64{-120, 120} {
		func() {
			clk := rcclock.NewManual(time.Unix(1800000002, 0))
			defer rcclock.Set(clk)()
			e := newEngine()
			defer e.writer.Close()
			e.onRadarEvent(taggedReply("A", 1, 1, 7))
			first := nativePosition(1, 1, "A", 125, 52)
			e.onPositionUpdate(first)
			if e.positions.Get(125) == nil || len(e.siteFamilies.fixes[125]) != 1 {
				t.Fatal("initial position was not accepted")
			}

			restoreProjected := rcclock.Set(rcclock.NewManual(time.Unix(1800000002+step, 0)))
			defer restoreProjected()
			meta := *first.Provenance
			meta.FamilyWallTS = &first.TS
			meta.Revision = 2
			meta.ExpiresAt += float64(step)
			projection := *first
			projection.TS += float64(step)
			projection.Provenance = &meta // same native sample; new wire revision
			e.onPositionUpdate(&projection)

			updated := e.positions.Get(125)
			if updated == nil || updated.TS.Unix() != 1800000000+step ||
				len(e.siteFamilies.fixes[125]) != 1 || e.siteFamilies.fixes[125][0].ts != 1800000000 {
				t.Fatalf("step %v: current=%+v historical=%+v", step, updated, e.siteFamilies.fixes[125])
			}

			// A genuinely newer native fix has a distinct stable family time
			// even when the new current wall timestamp is behind the old fix.
			restoreNext := rcclock.Set(rcclock.NewManual(time.Unix(1800000008+step, 0)))
			defer restoreNext()
			newSample := nativePosition(3, 1, "A", 125, 53)
			historyTS := float64(1800000006)
			ticks := *meta.Ticks + 6*12000000
			newSample.Provenance.Ticks = &ticks
			newSample.Provenance.FamilyWallTS = &historyTS
			newSample.TS += float64(6 + step)
			newSample.Provenance.ExpiresAt = newSample.TS + 15
			e.onPositionUpdate(newSample)
			history := e.siteFamilies.fixes[125]
			if pos := e.positions.Get(125); pos == nil || pos.Lat != 53 ||
				len(history) != 2 || history[1].ts != historyTS || history[1].lat != 53 {
				t.Fatalf("step %v: newer native fix current=%+v historical=%+v", step, pos, history)
			}
			bad := *newSample.Provenance
			invalid := math.Inf(1)
			bad.Revision++
			bad.FamilyWallTS = &invalid
			newSample.Provenance = &bad
			newSample.Lat = 54
			e.onPositionUpdate(newSample)
			if pos := e.positions.Get(125); pos == nil || pos.Lat != 54 ||
				len(e.siteFamilies.fixes[125]) != 2 {
				t.Fatal("invalid optional historical coordinate must not affect current authority or history")
			}
		}()
	}
}
