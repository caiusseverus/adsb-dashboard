package main

import (
	"bytes"
	"io"
	"log/slog"
	"math"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/caiusseverus/adsb-dashboard/radar-core/burst"
	rcclock "github.com/caiusseverus/adsb-dashboard/radar-core/clock"
	rcconfig "github.com/caiusseverus/adsb-dashboard/radar-core/config"
	"github.com/caiusseverus/adsb-dashboard/radar-core/iid"
	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
	"github.com/ugorji/go/codec"
)

type captureConn struct {
	buf bytes.Buffer
	mu  sync.Mutex
}

func (c *captureConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.buf.Write(p)
}

func (c *captureConn) Read(_ []byte) (int, error) { return 0, io.EOF }

func (c *captureConn) Close() error { return nil }

func (c *captureConn) LocalAddr() net.Addr { return nil }

func (c *captureConn) RemoteAddr() net.Addr { return nil }

func (c *captureConn) SetDeadline(_ time.Time) error { return nil }

func (c *captureConn) SetReadDeadline(_ time.Time) error { return nil }

func (c *captureConn) SetWriteDeadline(_ time.Time) error { return nil }

func (c *captureConn) Bytes() []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]byte(nil), c.buf.Bytes()...)
}

func decodeRawFrameMap(t *testing.T, data []byte) map[string]interface{} {
	t.Helper()
	frame, err := protocol.ReadFrame(bytes.NewReader(data))
	if err != nil {
		t.Fatalf("ReadFrame failed: %v", err)
	}
	var out map[string]interface{}
	handle := &codec.MsgpackHandle{}
	handle.MapType = nil
	handle.RawToString = true
	if err := codec.NewDecoderBytes(frame, handle).Decode(&out); err != nil {
		t.Fatalf("msgpack decode failed: %v", err)
	}
	return out
}

func TestBearingDegCardinalDirections(t *testing.T) {
	originLat := 51.5
	originLon := -0.1

	north := bearingDeg(originLat, originLon, originLat+0.1, originLon)
	east := bearingDeg(originLat, originLon, originLat, originLon+0.1)
	south := bearingDeg(originLat, originLon, originLat-0.1, originLon)
	west := bearingDeg(originLat, originLon, originLat, originLon-0.1)

	if math.Abs(north-0.0) > 3.0 {
		t.Fatalf("north bearing=%.2f, want near 0", north)
	}
	if math.Abs(east-90.0) > 3.0 {
		t.Fatalf("east bearing=%.2f, want near 90", east)
	}
	if math.Abs(south-180.0) > 3.0 {
		t.Fatalf("south bearing=%.2f, want near 180", south)
	}
	if math.Abs(west-270.0) > 3.0 {
		t.Fatalf("west bearing=%.2f, want near 270", west)
	}
}

func TestBuildBurstContextCopiesInputsAndPreservesFreshnessBoundaries(t *testing.T) {
	now := time.Unix(2_000_000, 0).UTC()
	manual := rcclock.NewManual(now)
	restoreClock := rcclock.Set(manual)
	t.Cleanup(restoreClock)

	cfg := *rcconfig.Defaults()
	cfg.ReceiverLat = 51.5
	cfg.ReceiverLon = -0.1
	cfg.ReceiverLatSet = true
	cfg.ReceiverLonSet = true
	cfg.HasReceiver = true
	restoreConfig := rcconfig.SetForTest(&cfg)
	t.Cleanup(restoreConfig)

	e := newEngine()
	t.Cleanup(func() { e.writer.Close() })
	s := iid.NewIIDState(7)
	periodS := 4.0
	icao := uint32(0xABCDEF)
	s.SetBasePeriod(periodS)
	s.ApplyRotation(&iid.RotationModel{
		DominantPeriodS: &periodS,
		Family: &iid.ICAOFamily{
			FoldedICAOs: map[uint32]struct{}{icao: {}},
		},
	})
	fired := &burst.FiredBurst{IID: 7, ICAO: icao, CentroidUS: 1_000_000}

	missing := e.buildBurstContext(s, fired, 17)
	if missing.position.Present || missing.position.Fresh || missing.bearingPresent {
		t.Fatalf("missing position context=%+v", missing)
	}
	if missing.activeAircraft != 17 {
		t.Fatalf("activeAircraft=%d want 17", missing.activeAircraft)
	}
	if !missing.receiverPresent || missing.receiverLat != cfg.ReceiverLat || missing.receiverLon != cfg.ReceiverLon {
		t.Fatalf("receiver context=%+v", missing)
	}
	if missing.familyEligibility != iid.FamilyEligible {
		t.Fatalf("familyEligibility=%q want eligible", missing.familyEligibility)
	}
	if missing.wallTS != float64(now.UnixNano())/1e9 {
		t.Fatalf("wallTS=%.9f want %.9f", missing.wallTS, float64(now.UnixNano())/1e9)
	}

	for _, tc := range []struct {
		name          string
		age           time.Duration
		wantFresh     bool
		wantDF11Fresh bool
	}{
		{name: "fresh", age: time.Second, wantFresh: true, wantDF11Fresh: true},
		{name: "exactly 8 seconds", age: 8 * time.Second, wantFresh: true, wantDF11Fresh: true},
		{name: "past 8 seconds", age: 8*time.Second + time.Millisecond, wantFresh: true},
		{name: "exactly 30 seconds", age: 30 * time.Second, wantFresh: true},
		{name: "past 30 seconds", age: 30*time.Second + time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := now.Add(-tc.age)
			e.positions.Update(
				icao,
				51.6,
				-0.2,
				nil,
				float64(source.UnixNano())/1e9,
			)
			ctx := e.buildBurstContext(s, fired, 23)
			if !ctx.position.Present {
				t.Fatal("position not present")
			}
			if ctx.position.Fresh != tc.wantFresh {
				t.Fatalf("Fresh=%v want %v (age=%v)", ctx.position.Fresh, tc.wantFresh, tc.age)
			}
			gotDF11Fresh := ctx.position.Fresh && ctx.position.AgeS <= 8.0
			if gotDF11Fresh != tc.wantDF11Fresh {
				t.Fatalf("DF11 fresh=%v want %v (ageS=%.9f)", gotDF11Fresh, tc.wantDF11Fresh, ctx.position.AgeS)
			}
			if math.Abs(ctx.position.AgeS-tc.age.Seconds()) > 1e-6 {
				t.Fatalf("AgeS=%.9f want %.9f", ctx.position.AgeS, tc.age.Seconds())
			}
			if ctx.bearingPresent {
				t.Fatal("receiver geometry must not supply a radar beam bearing")
			}
			if ctx.activeAircraft != 23 {
				t.Fatalf("activeAircraft=%d want 23", ctx.activeAircraft)
			}
		})
	}

	e.positions.Update(icao, 51.61, -0.21, nil, float64(now.Add(-2*time.Second).UnixNano())/1e9)
	copied := e.buildBurstContext(s, fired, 29)
	e.positions.Update(icao, 60.0, 10.0, nil, float64(now.UnixNano())/1e9)
	rcconfig.Apply("RECEIVER_LAT", 40.0)
	s.ApplyRotation(&iid.RotationModel{
		DominantPeriodS: &periodS,
		Family: &iid.ICAOFamily{
			ResidualICAOs: map[uint32]struct{}{icao: {}},
		},
	})
	if copied.position.Lat != 51.61 || copied.position.Lon != -0.21 {
		t.Fatalf("position context mutated after capture: %+v", copied.position)
	}
	if copied.receiverLat != 51.5 || copied.receiverLon != -0.1 {
		t.Fatalf("receiver context mutated after capture: %+v", copied)
	}
	if copied.familyEligibility != iid.FamilyEligible || copied.activeAircraft != 29 {
		t.Fatalf("family/active context mutated after capture: %+v", copied)
	}
}

func BenchmarkBuildBurstContext(b *testing.B) {
	now := time.Unix(2_000_000, 0).UTC()
	manual := rcclock.NewManual(now)
	restoreClock := rcclock.Set(manual)
	defer restoreClock()

	cfg := *rcconfig.Defaults()
	cfg.ReceiverLat = 51.5
	cfg.ReceiverLon = -0.1
	cfg.HasReceiver = true
	restoreConfig := rcconfig.SetForTest(&cfg)
	defer restoreConfig()

	e := newEngine()
	defer e.writer.Close()
	s := iid.NewIIDState(7)
	periodS := 4.0
	icao := uint32(0xABCDEF)
	s.SetBasePeriod(periodS)
	s.ApplyRotation(&iid.RotationModel{
		DominantPeriodS: &periodS,
		Family: &iid.ICAOFamily{
			FoldedICAOs: map[uint32]struct{}{icao: {}},
		},
	})
	e.positions.Update(icao, 51.6, -0.2, nil, float64(now.Add(-time.Second).UnixNano())/1e9)
	fired := &burst.FiredBurst{IID: 7, ICAO: icao, CentroidUS: 1_000_000}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = e.buildBurstContext(s, fired, 16)
	}
}

func TestComputeSyncPopulationDiagnostics_UsesBurstNeighborhoodPositionedDominantCount(t *testing.T) {
	e := newEngine()
	s := iid.NewIIDState(7)
	base := 4.0
	s.SetBasePeriod(base)
	folded := map[uint32]struct{}{
		0xAA: {},
		0xBB: {},
		0xCC: {},
	}
	s.ApplyRotation(&iid.RotationModel{
		DominantPeriodS: &base,
		Family: &iid.ICAOFamily{
			FoldedICAOs:   folded,
			ResidualICAOs: map[uint32]struct{}{0xDD: {}},
		},
	})

	now := float64(time.Now().Unix())
	e.positions.Update(0xAA, 51.5, -0.1, nil, now)
	e.positions.Update(0xBB, 51.6, -0.1, nil, now)
	e.positions.Update(0xCC, 51.7, -0.1, nil, now)

	// Nearby bursts: 3 dominant + positioned aircraft.
	s.AddBurst(0xAA, 100_000_000.0, 3, 3)
	s.AddBurst(0xBB, 100_100_000.0, 3, 3)
	s.AddBurst(0xCC, 100_200_000.0, 3, 3)
	// Residual family burst should be excluded by dominant-family filter.
	s.AddBurst(0xDD, 100_300_000.0, 3, 4)

	diag := e.computeSyncPopulationDiagnostics(s, 0xAA, 100_000_000.0, nil)
	if diag.rawCandidateAircraftCount < 3 {
		t.Fatalf("raw candidate count=%d, want >=3", diag.rawCandidateAircraftCount)
	}
	if diag.positionedAircraftCount != 3 {
		t.Fatalf("positioned count=%d, want 3", diag.positionedAircraftCount)
	}
	if diag.dominantAircraftCount != 3 {
		t.Fatalf("dominant count=%d, want 3", diag.dominantAircraftCount)
	}
	if diag.excludedNotDominant < 1 {
		t.Fatalf("expected excluded_not_dominant >=1, got %d", diag.excludedNotDominant)
	}
}

func TestBurstFamilyEligibilityUsesOneTriStateContract(t *testing.T) {
	s := iid.NewIIDState(7)
	if got := burstFamilyEligibility(s, 0xAAAAAA); got != iid.FamilyUnknown {
		t.Fatalf("missing family eligibility=%q, want unknown", got)
	}

	base := 4.0
	s.SetBasePeriod(base)
	s.ApplyRotation(&iid.RotationModel{
		DominantPeriodS: &base,
		Family: &iid.ICAOFamily{
			FoldedICAOs:   map[uint32]struct{}{0xAAAAAA: {}},
			ResidualICAOs: map[uint32]struct{}{0xBBBBBB: {}},
		},
	})

	if got := burstFamilyEligibility(s, 0xAAAAAA); got != iid.FamilyEligible {
		t.Fatalf("dominant family eligibility=%q, want eligible", got)
	}
	if got := burstFamilyEligibility(s, 0xBBBBBB); got != iid.FamilyIneligible {
		t.Fatalf("residual family eligibility=%q, want ineligible", got)
	}
	if got := burstFamilyEligibility(s, 0xCCCCCC); got != iid.FamilyUnknown {
		t.Fatalf("unclassified family eligibility=%q, want unknown", got)
	}
}

func TestComputeSyncPopulationDiagnostics_MatchesLegacyWindowSemantics(t *testing.T) {
	e := newEngine()
	s := iid.NewIIDState(9)
	base := 4.0
	s.SetBasePeriod(base)
	folded := map[uint32]struct{}{
		0xAA: {},
		0xBB: {},
		0xCC: {},
	}
	s.ApplyRotation(&iid.RotationModel{
		DominantPeriodS: &base,
		Family: &iid.ICAOFamily{
			FoldedICAOs:   folded,
			ResidualICAOs: map[uint32]struct{}{0xDD: {}, 0xEE: {}},
		},
	})

	now := time.Now()
	nowUnix := float64(now.Unix())
	e.positions.Update(0xAA, 51.5, -0.1, nil, nowUnix)
	e.positions.Update(0xBB, 51.6, -0.1, nil, nowUnix)
	e.positions.Update(0xCC, 51.7, -0.1, nil, nowUnix-9.0)

	s.AddBurst(0xAA, 100_000_000.0, 3, 5)
	s.AddBurst(0xBB, 100_050_000.0, 3, 5)
	s.AddBurst(0xAA, 100_100_000.0, 3, 5)
	s.AddBurst(0xCC, 100_150_000.0, 3, 5)
	s.AddBurst(0xDD, 100_200_000.0, 3, 5)
	s.AddBurst(0xEE, 106_500_000.0, 3, 5)

	got := e.computeSyncPopulationDiagnostics(s, 0xAA, 100_100_000.0, nil)

	halfWindowUS := math.Max(base*1_000_000.0, 2_000_000.0)
	records := s.BurstRecordsWindow(100_100_000.0, halfWindowUS)
	snap := s.DebugStateSnapshot()
	seenRaw := map[uint32]struct{}{}
	seenPositioned := map[uint32]struct{}{}
	seenDominant := map[uint32]struct{}{}
	family := s.FamilySnapshot()
	legacyNow := time.Now()
	var want syncPopulationDiagnostics
	for _, rec := range records {
		if _, ok := seenRaw[rec.ICAO]; ok {
			continue
		}
		seenRaw[rec.ICAO] = struct{}{}
		if family != nil && family.FoldedICAOs != nil {
			if _, ok := family.FoldedICAOs[rec.ICAO]; !ok {
				want.excludedNotDominant++
				continue
			}
		}
		seenDominant[rec.ICAO] = struct{}{}
		pos := e.positions.Get(rec.ICAO)
		if pos == nil {
			want.excludedMissingPosition++
			continue
		}
		if legacyNow.Sub(pos.TS).Seconds() > 8.0 {
			want.excludedStalePosition++
			continue
		}
		seenPositioned[rec.ICAO] = struct{}{}
	}
	want.rawCandidateAircraftCount = len(seenRaw)
	want.positionedAircraftCount = len(seenPositioned)
	want.dominantAircraftCount = len(seenDominant)
	if snap.BurstRecordsICAOs > len(seenRaw) {
		want.excludedOutsideWindow = snap.BurstRecordsICAOs - len(seenRaw)
	}

	if got != want {
		t.Fatalf("diag=%+v, want %+v", got, want)
	}
}

func TestComputeSyncPopulationDiagnostics_PreservesObservedZeros(t *testing.T) {
	e := newEngine()
	s := iid.NewIIDState(10)
	base := 4.0
	s.SetBasePeriod(base)

	got := e.computeSyncPopulationDiagnostics(s, 0xAA, 100_000_000.0, nil)

	if got.rawCandidateAircraftCount != 0 {
		t.Fatalf("raw candidate count=%d, want 0", got.rawCandidateAircraftCount)
	}
	if got.positionedAircraftCount != 0 {
		t.Fatalf("positioned count=%d, want 0", got.positionedAircraftCount)
	}
	if got.dominantAircraftCount != 0 {
		t.Fatalf("dominant count=%d, want 0", got.dominantAircraftCount)
	}
}

func TestSnapshotRequestsCoalesceAndReuseCachedFullPayload(t *testing.T) {
	e := newEngine()
	conn := &captureConn{}
	e.writer.SetConn(conn)

	e.onSnapshotReq(&protocol.SnapshotReq{ReqID: 1, Scope: "all"})
	e.onSnapshotReq(&protocol.SnapshotReq{ReqID: 2, Scope: "all"})

	select {
	case scope := <-e.snapshotReqCh:
		if scope != "all" {
			t.Fatalf("scope=%q want all", scope)
		}
		e.processSnapshotRequest(scope)
	default:
		t.Fatalf("snapshot request was not enqueued")
	}

	firstFrames := waitForSnapshotResponses(t, conn, 2)
	if len(firstFrames) != 2 {
		t.Fatalf("responses=%d want 2", len(firstFrames))
	}
	for _, frame := range firstFrames {
		if frame["snapshot_scope"] != "all" {
			t.Fatalf("snapshot_scope=%v want all", frame["snapshot_scope"])
		}
		if got := frame["snapshot_cache_hit"]; got != false {
			t.Fatalf("first snapshot cache hit=%v want false", got)
		}
	}

	conn.mu.Lock()
	conn.buf.Reset()
	conn.mu.Unlock()
	e.onSnapshotReq(&protocol.SnapshotReq{ReqID: 3, Scope: "all"})
	select {
	case scope := <-e.snapshotReqCh:
		e.processSnapshotRequest(scope)
	default:
		t.Fatalf("second snapshot request was not enqueued")
	}
	secondFrames := waitForSnapshotResponses(t, conn, 1)
	if len(secondFrames) != 1 {
		t.Fatalf("responses=%d want 1", len(secondFrames))
	}
	if got := secondFrames[0]["snapshot_cache_hit"]; got != true {
		t.Fatalf("second snapshot cache hit=%v want true", got)
	}
}

func TestStatusSnapshotRequestsKeepLatestReqIDOnly(t *testing.T) {
	e := newEngine()
	conn := &captureConn{}
	e.writer.SetConn(conn)

	e.onSnapshotReq(&protocol.SnapshotReq{ReqID: 10, Scope: "status"})
	e.onSnapshotReq(&protocol.SnapshotReq{ReqID: 11, Scope: "status"})

	select {
	case scope := <-e.snapshotReqCh:
		if scope != "status" {
			t.Fatalf("scope=%q want status", scope)
		}
		e.processSnapshotRequest(scope)
	default:
		t.Fatalf("snapshot request was not enqueued")
	}

	waitForSnapshotResponses(t, conn, 1)
	reader := bytes.NewReader(conn.Bytes())
	payload, err := protocol.ReadFrame(reader)
	if err != nil {
		t.Fatalf("read frame: %v", err)
	}
	msg, err := protocol.Decode(payload)
	if err != nil {
		t.Fatalf("decode frame: %v", err)
	}
	resp, ok := msg.(*protocol.SnapshotResp)
	if !ok {
		t.Fatalf("decoded %T want *protocol.SnapshotResp", msg)
	}
	if resp.ReqID != 11 {
		t.Fatalf("reqID=%d want 11", resp.ReqID)
	}
	if got := e.snapshotStatusRequestsSuperseded.Load(); got != 1 {
		t.Fatalf("status superseded=%d want 1", got)
	}
}

func TestNormalizeSnapshotScopeAcceptsOnlyBoundedCanonicalScopes(t *testing.T) {
	tests := []struct {
		input string
		want  string
		ok    bool
	}{
		{input: "health", want: "health", ok: true},
		{input: " status ", want: "status", ok: true},
		{input: "all", want: "all", ok: true},
		{input: "iid:0", want: "iid:0", ok: true},
		{input: "iid:003", want: "iid:3", ok: true},
		{input: "iid:255", want: "iid:255", ok: true},
		{input: "", ok: false},
		{input: "compact", ok: false},
		{input: "unknown", ok: false},
		{input: "iid:", ok: false},
		{input: "iid:-1", ok: false},
		{input: "iid:+1", ok: false},
		{input: "iid: 1", ok: false},
		{input: "iid:256", ok: false},
		{input: "iid:1:extra", ok: false},
	}
	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			got, ok := normalizeSnapshotScope(tt.input)
			if got != tt.want || ok != tt.ok {
				t.Fatalf("normalizeSnapshotScope(%q)=(%q,%v), want=(%q,%v)", tt.input, got, ok, tt.want, tt.ok)
			}
		})
	}
}

func TestInvalidSnapshotScopeReturnsBoundedProtocolError(t *testing.T) {
	e := newEngine()
	conn := &captureConn{}
	e.writer.SetConn(conn)

	for reqID := uint32(1); reqID <= 3; reqID++ {
		e.onSnapshotReq(&protocol.SnapshotReq{ReqID: reqID, Scope: "unbounded:" + strconv.Itoa(int(reqID))})
	}

	frames := waitForSnapshotResponses(t, conn, 3)
	for _, payload := range frames {
		if payload["snapshot_scope"] != "error" || payload["snapshot_mode"] != "error" {
			t.Fatalf("unexpected error payload: %+v", payload)
		}
		if snapshotErrorCode(payload) != "invalid_scope" {
			t.Fatalf("missing invalid_scope error: %+v", payload)
		}
	}
	e.snapshotMu.Lock()
	defer e.snapshotMu.Unlock()
	if len(e.snapshotState) != 0 || len(e.snapshotCache) != 0 {
		t.Fatalf("invalid scopes allocated snapshot keys: state=%d cache=%d", len(e.snapshotState), len(e.snapshotCache))
	}
}

func TestSnapshotWaitersAndWorkerQueueAreBounded(t *testing.T) {
	t.Run("waiters", func(t *testing.T) {
		e := newEngine()
		conn := &captureConn{}
		e.writer.SetConn(conn)

		for reqID := uint32(1); reqID <= snapshotWaitersPerScopeMax+1; reqID++ {
			e.onSnapshotReq(&protocol.SnapshotReq{ReqID: reqID, Scope: "all"})
		}
		e.snapshotMu.Lock()
		waiters := len(e.snapshotState["all"].waiters)
		e.snapshotMu.Unlock()
		if waiters != snapshotWaitersPerScopeMax {
			t.Fatalf("waiters=%d want %d", waiters, snapshotWaitersPerScopeMax)
		}
		errorFrames := waitForSnapshotResponses(t, conn, 1)
		if snapshotErrorCode(errorFrames[0]) != "waiter_limit" {
			t.Fatalf("waiter limit error=%+v", errorFrames[0])
		}
	})

	t.Run("queue full", func(t *testing.T) {
		e := newEngine()
		conn := &captureConn{}
		e.writer.SetConn(conn)
		for index := 0; index < cap(e.snapshotReqCh); index++ {
			e.snapshotReqCh <- "status"
		}

		e.onSnapshotReq(&protocol.SnapshotReq{ReqID: 77, Scope: "all"})
		e.snapshotMu.Lock()
		_, retained := e.snapshotState["all"]
		e.snapshotMu.Unlock()
		if retained {
			t.Fatal("queue-full request left unreachable snapshot state")
		}
		errorFrames := waitForSnapshotResponses(t, conn, 1)
		if snapshotErrorCode(errorFrames[0]) != "queue_full" {
			t.Fatalf("queue full error=%+v", errorFrames[0])
		}
	})
}

func snapshotErrorCode(payload map[string]interface{}) string {
	switch errorPayload := payload["snapshot_error"].(type) {
	case map[string]interface{}:
		code, _ := errorPayload["code"].(string)
		return code
	case map[interface{}]interface{}:
		code, _ := errorPayload["code"].(string)
		return code
	default:
		return ""
	}
}

func decodeSnapshotResponses(t *testing.T, data []byte) []map[string]interface{} {
	t.Helper()
	reader := bytes.NewReader(data)
	frames := make([]map[string]interface{}, 0, 2)
	for reader.Len() > 0 {
		payload, err := protocol.ReadFrame(reader)
		if err != nil {
			t.Fatalf("read frame: %v", err)
		}
		msg, err := protocol.Decode(payload)
		if err != nil {
			t.Fatalf("decode frame: %v", err)
		}
		resp, ok := msg.(*protocol.SnapshotResp)
		if !ok {
			t.Fatalf("decoded %T want *protocol.SnapshotResp", msg)
		}
		frames = append(frames, resp.Payload)
	}
	return frames
}

func waitForSnapshotResponses(t *testing.T, conn *captureConn, want int) []map[string]interface{} {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		frames := tryDecodeSnapshotResponses(conn.Bytes())
		if len(frames) == want {
			return frames
		}
		time.Sleep(10 * time.Millisecond)
	}
	frames := decodeSnapshotResponses(t, conn.Bytes())
	t.Fatalf("responses=%d want %d", len(frames), want)
	return nil
}

func waitForCompleteFrames(t *testing.T, conn *captureConn, want int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if completeFrameCount(conn.Bytes()) == want {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("frames=%d want %d", completeFrameCount(conn.Bytes()), want)
}

func completeFrameCount(data []byte) int {
	reader := bytes.NewReader(data)
	total := 0
	for reader.Len() > 0 {
		payload, err := protocol.ReadFrame(reader)
		if err != nil {
			return total
		}
		if _, err := protocol.Decode(payload); err != nil {
			return total
		}
		total++
	}
	return total
}

func tryDecodeSnapshotResponses(data []byte) []map[string]interface{} {
	reader := bytes.NewReader(data)
	frames := make([]map[string]interface{}, 0, 2)
	for reader.Len() > 0 {
		payload, err := protocol.ReadFrame(reader)
		if err != nil {
			return frames
		}
		msg, err := protocol.Decode(payload)
		if err != nil {
			return frames
		}
		resp, ok := msg.(*protocol.SnapshotResp)
		if !ok {
			return frames
		}
		frames = append(frames, resp.Payload)
	}
	return frames
}

func TestMaybeObserveDF11VerificationExcludesStalePosition(t *testing.T) {
	e := newEngine()
	rcconfig.Apply("RECEIVER_LAT", 51.5)
	rcconfig.Apply("RECEIVER_LON", -0.1)
	t.Cleanup(func() {
		cfg := rcconfig.Defaults()
		rcconfig.Apply("RECEIVER_LAT", cfg.ReceiverLat)
		rcconfig.Apply("RECEIVER_LON", cfg.ReceiverLon)
	})

	s := iid.NewIIDState(8)
	base := 4.0
	s.SetBasePeriod(base)
	s.Sync = iid.NewSyncState(8, base, 0.0, 0.0, 1.0)
	s.Sync.RefinedState = iid.RefinedStateCandidateVerifying
	s.Sync.CandidateDeltaS = 0.01
	s.Sync.PeriodDeltaS = 0.01
	s.Sync.CandidateEffectivePeriodS = base + 0.01

	oldTS := float64(time.Now().Add(-9 * time.Second).Unix())
	e.positions.Update(0xAA, 51.6, -0.1, nil, oldTS)
	fired := &burst.FiredBurst{IID: 8, ICAO: 0xAA, CentroidUS: 1_000_000.0}
	ctx := e.buildBurstContext(s, fired, 1)
	e.maybeObserveDF11Verification(s, fired, &ctx)

	if snap := s.DebugStateSnapshot(); snap.GoDF11VerificationSampleCount != 0 {
		t.Fatalf("sample count=%d want 0 for stale position exclusion", snap.GoDF11VerificationSampleCount)
	}
}

func BenchmarkOnSnapshotReqEnqueue(b *testing.B) {
	e := newEngine()
	msg := &protocol.SnapshotReq{ReqID: 1, Scope: "all"}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		e.onSnapshotReq(msg)
		select {
		case scope := <-e.snapshotReqCh:
			e.snapshotMu.Lock()
			delete(e.snapshotState, scope)
			e.snapshotMu.Unlock()
		default:
			b.Fatalf("snapshot request was not enqueued")
		}
	}
}

func readyHysteresisTestState() *iid.IIDState {
	s := iid.NewIIDState(42)
	base := 4.0
	s.BasePeriodS = &base
	s.Sync = &iid.SyncState{
		BasePeriodS:                   base,
		EffectivePeriodS:              base,
		PeriodS:                       base,
		SyncQuality:                   1.0,
		SyncUsableQualityOK:           true,
		SyncUsableHoldoverOK:          true,
		SyncUsablePeriodAgrees:        true,
		SyncUsableStrictGatePass:      true,
		LastUpdateEpochStrictGatePass: true,
		PeriodRefinementStatus:        "stable",
		PeriodAgreesWithDF:            true,
		RefinedState:                  iid.RefinedStateLocked,
		OperationalEffectivePeriodS:   4.0,
		OperationalPeriodSource:       "go_refined_locked",
		LastUpdated:                   time.Now(),
		FitObservationCount:           24,
		FitICAOCount:                  6,
		FitSpanS:                      60.0,
		RefinementEligibleCount:       24,
		RefinementLastObservationUnix: float64(time.Now().UnixNano()) / 1e9,
	}
	return s
}

func TestDebugStateSnapshotExportsCandidateInternalGateDiagnostics(t *testing.T) {
	s := readyHysteresisTestState()
	nowUnix := float64(time.Now().UnixNano()) / 1e9
	s.Sync.RefinedState = iid.RefinedStateCandidateObserving
	s.Sync.RefinedStateReason = "strict_gate_failed"
	s.Sync.CandidateInternalGatePass = false
	s.Sync.CandidateInternalGateFirstFailed = "strict_gate_failed"
	s.Sync.CandidateLockEligible = false
	s.Sync.CandidateObservingStartedUnix = nowUnix
	s.Sync.CandidateVerifyEntryReason = ""
	s.Sync.CandidateResetRebaseInvalidated = false
	s.Sync.CandidateStrictGatePass = false
	s.Sync.CandidateRefinementGatePass = false
	s.Sync.CandidateDF11GatePass = false

	snap := s.DebugStateSnapshot()
	if snap.CandidateInternalGatePass {
		t.Fatal("candidate internal gate pass should be false")
	}
	if snap.CandidateInternalGateFirstFailed != "strict_gate_failed" {
		t.Fatalf("first failed=%q", snap.CandidateInternalGateFirstFailed)
	}
	if snap.CandidateLockEligible {
		t.Fatal("candidate lock eligible should be false")
	}
	if snap.CandidateObservingReason != "strict_gate_failed" {
		t.Fatalf("observing reason=%q", snap.CandidateObservingReason)
	}
	if snap.CandidateObservingAgeS < 0 {
		t.Fatalf("observing age=%f, want >= 0", snap.CandidateObservingAgeS)
	}
	if snap.CandidateResetRebaseInvalidated {
		t.Fatal("candidate reset/rebase invalidated should be false")
	}
	if snap.CandidateStrictGatePass {
		t.Fatal("candidate strict gate pass should be false")
	}
	if snap.CandidateRefinementGatePass {
		t.Fatal("candidate refinement gate pass should be false")
	}
	if snap.CandidateDF11GatePass {
		t.Fatal("candidate DF11 gate pass should be false")
	}
	if snap.RefinementStatusDisplay != "stable" {
		t.Fatalf("refinement status display=%q", snap.RefinementStatusDisplay)
	}
	if snap.RefinementStatusRaw != "stable" {
		t.Fatalf("refinement status raw=%q", snap.RefinementStatusRaw)
	}
	if snap.RefinementLockEligible {
		t.Fatal("refinement lock eligible should be false")
	}
	if snap.RefinementLockBlockReason != "refinement_status_stable_display_only" {
		t.Fatalf("refinement lock block reason=%q", snap.RefinementLockBlockReason)
	}
}

func benchmarkReadyEngine() *engine {
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))
	e := newEngine()
	now := float64(time.Now().Unix())
	e.positions.Update(0xAA0001, 51.50, -0.10, nil, now)
	e.positions.Update(0xAA0002, 51.55, -0.12, nil, now)
	e.positions.Update(0xAA0003, 51.60, -0.14, nil, now)
	// Until 15 Dec 2026 (stage 4b-4e) this gave code 7 its own synced state and
	// accumulator; it now lists one radar, so each burst goes to that lane.
	e.onConfigUpdate(&protocol.ConfigUpdate{Key: "IID_RADARS:7", Value: map[string]interface{}{
		"radars": []interface{}{map[string]interface{}{"id": 1.0, "period_s": 4.0, "lat": 51.0, "lon": 0.0, "source": "pin"}},
	}})
	return e
}

func TestEmissionKeepsTheBurstContext(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	manual := rcclock.NewManual(now)
	restoreClock := rcclock.Set(manual)
	t.Cleanup(restoreClock)

	cfg := *rcconfig.Defaults()
	cfg.ReceiverLat = 51.5
	cfg.ReceiverLon = -0.1
	cfg.HasReceiver = true
	restoreConfig := rcconfig.SetForTest(&cfg)
	t.Cleanup(restoreConfig)

	e := newEngine()
	defer e.writer.Close()
	conn := &captureConn{}
	e.writer.SetConn(conn)

	periodS := 4.0
	icao := uint32(0xABCDEF)
	s := iid.NewIIDState(7)
	s.SetBasePeriod(periodS)
	s.ApplyRotation(&iid.RotationModel{
		DominantPeriodS: &periodS,
		Family: &iid.ICAOFamily{
			FoldedICAOs: map[uint32]struct{}{icao: {}},
		},
	})
	source := now.Add(-5 * time.Second)
	e.positions.Update(icao, 51.61, -0.21, nil, float64(source.UnixNano())/1e9)
	signal := -12.5
	weighted := 1_005.0
	strongest := 1_004.0
	midStrong := 1_005.0
	fired := &burst.FiredBurst{
		IID:                7,
		ICAO:               icao,
		CentroidUS:         1_006.0,
		NReplies:           3,
		SignalDBFS:         &signal,
		SimpleCentroidUS:   1_004.0,
		WeightedCentroidUS: &weighted,
		CentroidDeltaUS:    1.0,
		FirstReplyUS:       1_000.0,
		StrongestReplyUS:   &strongest,
		MidStrongWindowUS:  &midStrong,
		LastReplyUS:        1_010.0,
		SpanUS:             10.0,
		PeakAmplitude:      &signal,
	}
	ctx := e.buildBurstContext(s, fired, 9)

	// Mutate every backing source after capture. The message must still have
	// the captured values.
	e.positions.Update(icao, 60.0, 10.0, nil, float64(now.UnixNano())/1e9)
	s.ApplyRotation(&iid.RotationModel{
		DominantPeriodS: &periodS,
		Family: &iid.ICAOFamily{
			ResidualICAOs: map[uint32]struct{}{icao: {}},
		},
	})
	rcconfig.Apply("RECEIVER_LAT", 40.0)

	e.emitBurstFired(fired, &ctx)
	waitForCompleteFrames(t, conn, 1)

	batch := decodeRawFrameMap(t, conn.Bytes())
	events, ok := batch["e"].([]interface{})
	if !ok || len(events) != 1 {
		t.Fatalf("batch events=%T %#v", batch["e"], batch["e"])
	}
	rawEvent, ok := events[0].(map[interface{}]interface{})
	if !ok {
		t.Fatalf("event=%T want map", events[0])
	}
	message := make(map[string]interface{}, len(rawEvent))
	for key, value := range rawEvent {
		message[key.(string)] = value
	}
	number := func(key string) float64 {
		t.Helper()
		switch value := message[key].(type) {
		case int64:
			return float64(value)
		case uint64:
			return float64(value)
		case float32:
			return float64(value)
		case float64:
			return value
		default:
			t.Fatalf("%s=%T want numeric", key, message[key])
			return 0
		}
	}
	if number("cu") != fired.CentroidUS ||
		number("la") != ctx.position.Lat ||
		number("lo") != ctx.position.Lon ||
		math.Abs(number("pa")-ctx.position.AgeS) > 1e-6 ||
		number("s") != float64(float32(signal)) {
		t.Fatalf("emitted burst did not preserve context: %#v", message)
	}
	if message["df"] != true || message["fe"] != string(iid.FamilyEligible) {
		t.Fatalf("emitted family df=%v fe=%v", message["df"], message["fe"])
	}
}

func TestFullProfileOnlyWithDebugTools(t *testing.T) {
	for _, on := range []bool{false, true} {
		t.Setenv("DEBUG_TOOLS", map[bool]string{false: "0", true: "1"}[on])
		e := newEngine()
		payload := e.buildFullSnapshotPayload()
		e.writer.Close()
		if _, ok := payload["profile"]; ok != on {
			t.Fatalf("debug tools %v: full profile present=%v", on, ok)
		}
	}
}

func TestIdleBurstExpiryRunsDownstreamExactlyOnce(t *testing.T) {
	e := newEngine()
	defer e.writer.Close()
	received := time.Unix(1_000, 0)
	msg := &protocol.RadarEvent{
		MsgType: protocol.MsgRadarEvent,
		IID:     7,
		ICAO:    0xABCDEF,
	}
	e.burstMu.Lock()
	e.onRadarEventLocked(msg, received)
	e.burstMu.Unlock()

	builder := e.builders[7]
	if builder == nil || builder.ActiveICAOs() != 1 {
		t.Fatalf("active before expiry=%v", builder)
	}
	gap := time.Duration(rcconfig.Get().BurstGapUS) * time.Microsecond
	e.expireIdleBurstsAt(received.Add(burstExpiryIdleGrace + gap))
	if builder.ActiveICAOs() != 1 {
		t.Fatal("burst fired at exact strict-gap boundary")
	}
	e.expireIdleBurstsAt(received.Add(burstExpiryIdleGrace + gap + time.Microsecond))
	if builder.ActiveICAOs() != 0 {
		t.Fatalf("active after expiry=%d want 0", builder.ActiveICAOs())
	}
	// Until 15 Dec 2026 the code's own state also had to hold one burst record.
	if got := e.burstsFired.Load(); got != 1 {
		t.Fatalf("bursts fired=%d want 1", got)
	}

	e.expireIdleBurstsAt(received.Add(burstExpiryIdleGrace + 2*gap))
	if got := e.burstsFired.Load(); got != 1 {
		t.Fatalf("duplicate idle expiry increased fired count to %d", got)
	}
}

func TestIdleExpiryThenEventClosesOldBurstWithoutLosingNewReply(t *testing.T) {
	e := newEngine()
	defer e.writer.Close()
	received := time.Unix(3_000, 0)
	first := &protocol.RadarEvent{
		MsgType: protocol.MsgRadarEvent,
		IID:     11,
		ICAO:    0xAAAAAA,
	}
	e.burstMu.Lock()
	e.onRadarEventLocked(first, received)
	e.burstMu.Unlock()

	gap := time.Duration(rcconfig.Get().BurstGapUS) * time.Microsecond
	e.expireIdleBurstsAt(received.Add(burstExpiryIdleGrace + gap + time.Microsecond))
	second := *first
	second.ArrivalUS = rcconfig.Get().BurstGapUS + 1
	e.burstMu.Lock()
	e.onRadarEventLocked(&second, received.Add(gap+time.Microsecond))
	e.burstMu.Unlock()

	if got := e.burstsFired.Load(); got != 1 {
		t.Fatalf("old burst fired=%d want 1", got)
	}
	if got := e.builders[11].ActiveICAOs(); got != 1 {
		t.Fatalf("new active replies=%d want 1", got)
	}
}

func TestADeliveryPauseDoesNotSplitABurst(t *testing.T) {
	e := newEngine()
	defer e.writer.Close()
	at := time.Unix(1_000, 0)
	reply := func(us float64, icao uint32, iid uint8) {
		e.burstMu.Lock()
		defer e.burstMu.Unlock()
		e.onRadarEventLocked(&protocol.RadarEvent{MsgType: protocol.MsgRadarEvent, IID: iid, ICAO: icao, ArrivalUS: us}, at)
	}
	reply(1_000_000, 0xABCDEF, 7)
	reply(1_010_000, 0xABCDEF, 7)
	at = at.Add(300 * time.Millisecond)
	e.expireIdleBurstsAt(at)
	reply(1_020_000, 0xABCDEF, 7)
	if got := e.burstsFired.Load(); got != 0 {
		t.Fatalf("a pause of 300 ms in the delivery closed %d bursts", got)
	}
	// Another code's reply shows that the receiver's time has passed the gap.
	reply(1_020_000+rcconfig.Get().BurstGapUS+burstExpiryLateUS+1, 0x123456, 9)
	e.expireIdleBurstsAt(at)
	if got := e.burstsFired.Load(); got != 1 {
		t.Fatalf("bursts closed by the receiver's time=%d want 1", got)
	}
}

func BenchmarkOnRadarEventBurstFiring(b *testing.B) {
	e := benchmarkReadyEngine()
	sig := float32(-18.0)
	events := []protocol.RadarEvent{
		{MsgType: protocol.MsgRadarEvent, IID: 7, ICAO: 0xAA0001, ArrivalUS: 0, SignalDBFS: &sig},
		{MsgType: protocol.MsgRadarEvent, IID: 7, ICAO: 0xAA0002, ArrivalUS: 50_000, SignalDBFS: &sig},
		{MsgType: protocol.MsgRadarEvent, IID: 7, ICAO: 0xAA0003, ArrivalUS: 100_000, SignalDBFS: &sig},
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		base := float64(i) * 300_000.0
		for j := range events {
			msg := events[j]
			msg.ArrivalUS = base + msg.ArrivalUS
			e.onRadarEvent(&msg)
		}
	}
}
