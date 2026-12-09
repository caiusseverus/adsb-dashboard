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
	"github.com/caiusseverus/adsb-dashboard/radar-core/frame"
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
func (c *captureConn) Read(_ []byte) (int, error)         { return 0, io.EOF }
func (c *captureConn) Close() error                       { return nil }
func (c *captureConn) LocalAddr() net.Addr                { return nil }
func (c *captureConn) RemoteAddr() net.Addr               { return nil }
func (c *captureConn) SetDeadline(_ time.Time) error      { return nil }
func (c *captureConn) SetReadDeadline(_ time.Time) error  { return nil }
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

func TestBuildStatusSnapshotPayloadPreservesCompactOperationalFields(t *testing.T) {
	e := newEngine()
	iidNum := uint8(7)
	s := iid.NewIIDState(iidNum)
	base := 4.0
	s.SetBasePeriod(base)
	refICAO := uint32(0xABCDEF)
	s.RefICAO = &refICAO
	s.Sync = iid.NewSyncState(iidNum, base, 0.0, 0.0, 1.0)
	e.mapMu.Lock()
	e.builders[iidNum] = burst.NewBuilder(iidNum)
	e.states[iidNum] = s
	e.accumulators[iidNum] = frame.New(iidNum, e.writer, e.positions)
	e.mapMu.Unlock()

	payload := e.buildStatusSnapshotPayload()
	if got := payload["snapshot_mode"]; got != "status" {
		t.Fatalf("snapshot_mode=%v want status", got)
	}
	if _, ok := payload["handler_profile"]; !ok {
		t.Fatalf("missing handler_profile")
	}
	if _, ok := payload["writer_profile"]; !ok {
		t.Fatalf("missing writer_profile")
	}
	if _, ok := payload["profile"]; ok {
		t.Fatalf("status snapshot unexpectedly exported full profile")
	}
	if _, ok := payload["track_observations"]; ok {
		t.Fatalf("status snapshot unexpectedly exported track observations")
	}

	iidsPayload, ok := payload["iids"].(map[string]interface{})
	if !ok {
		t.Fatalf("iids payload has unexpected type %T", payload["iids"])
	}
	iidPayload, ok := iidsPayload[strconv.Itoa(int(iidNum))].(map[string]interface{})
	if !ok {
		t.Fatalf("iid payload missing for %d", iidNum)
	}
	if _, ok := iidPayload["status"].(string); !ok {
		t.Fatalf("status type=%T want string", iidPayload["status"])
	}
	if _, ok := iidPayload["has_period"].(bool); !ok {
		t.Fatalf("has_period type=%T want bool", iidPayload["has_period"])
	}
	if _, ok := iidPayload["has_reference_icao"].(bool); !ok {
		t.Fatalf("has_reference_icao type=%T want bool", iidPayload["has_reference_icao"])
	}
	if _, ok := iidPayload["retained_state"].(map[string]interface{}); !ok {
		t.Fatalf("missing retained_state")
	}
	if _, ok := iidPayload["frame_accumulator"].(map[string]interface{}); !ok {
		t.Fatalf("missing frame_accumulator")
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

func TestBasePeriodConfigUpdateInvalidatesAccumulatedFMState(t *testing.T) {
	e := newEngine()
	e.fmState.ProcessFrame(&protocol.FrameReady{
		MsgType: protocol.MsgFrameReady,
		IID:     7,
	})
	if e.fmState.Snapshot(7) == nil {
		t.Fatal("expected precondition FM state")
	}

	e.onConfigUpdate(&protocol.ConfigUpdate{
		MsgType: protocol.MsgConfigUpdate,
		Key:     "IID_BASE_PERIOD_S:7",
		Value:   4.0,
	})

	if e.fmState.Snapshot(7) != nil {
		t.Fatal("base-period change retained accumulated FM state")
	}

	e.fmState.ProcessFrame(&protocol.FrameReady{
		MsgType: protocol.MsgFrameReady,
		IID:     7,
	})
	e.onConfigUpdate(&protocol.ConfigUpdate{
		MsgType: protocol.MsgConfigUpdate,
		Key:     "IID_BASE_PERIOD_S:7",
		Value:   4.0,
	})
	if e.fmState.Snapshot(7) == nil {
		t.Fatal("unchanged base-period update reset FM state")
	}

	e.onConfigUpdate(&protocol.ConfigUpdate{
		MsgType: protocol.MsgConfigUpdate,
		Key:     "IID_BASE_PERIOD_S:7",
		Value:   4.1,
	})
	if e.fmState.Snapshot(7) != nil {
		t.Fatal("material base-period change retained FM state")
	}
}

func BenchmarkBuildSnapshotPayloadStatus(b *testing.B) {
	e := newEngine()
	s := iid.NewIIDState(7)
	base := 4.0
	s.SetBasePeriod(base)
	refICAO := uint32(0xABCDEF)
	s.RefICAO = &refICAO
	e.states[7] = s
	e.accumulators[7] = frame.New(7, e.writer, e.positions)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = e.buildSnapshotPayload("status")
	}
}

func BenchmarkBuildSnapshotPayloadFull(b *testing.B) {
	e := newEngine()
	s := iid.NewIIDState(7)
	base := 4.0
	s.SetBasePeriod(base)
	refICAO := uint32(0xABCDEF)
	s.RefICAO = &refICAO
	e.states[7] = s
	e.accumulators[7] = frame.New(7, e.writer, e.positions)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = e.buildSnapshotPayload("all")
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

func TestGoHysteresisPendingReadiness(t *testing.T) {
	e := newEngine()
	s := readyHysteresisTestState()
	_, gateReady, gateReason := deriveGoPrimitiveReadiness(s, true, false)
	if !gateReady {
		t.Fatalf("primitive gate not ready: %s", gateReason)
	}
	diag := e.updateGoHysteresisDiagnostics(42, gateReady, gateReason)
	readiness := deriveGoReadinessFields(s, true, false, diag)
	if diag.Decision != "pending" {
		t.Fatalf("decision=%q, want pending", diag.Decision)
	}
	if diag.CurrentConsec != 1 || diag.RequiredConsec != goOperationalHysteresisRequiredConsecutive {
		t.Fatalf("consecutive=%d/%d", diag.CurrentConsec, diag.RequiredConsec)
	}
	if readiness.State != "pending_hysteresis" || readiness.Reason != "go_ready_pending_hysteresis" {
		t.Fatalf("readiness=%s:%s", readiness.State, readiness.Reason)
	}
	if readiness.BlockingGate != "go_readiness_hysteresis" {
		t.Fatalf("blocking gate=%q", readiness.BlockingGate)
	}
}

func TestGoHysteresisNotStartedReadiness(t *testing.T) {
	e := newEngine()
	s := readyHysteresisTestState()
	_, gateReady, gateReason := deriveGoPrimitiveReadiness(s, true, false)
	diag := e.currentGoHysteresisDiagnostics(42, gateReady, gateReason)
	readiness := deriveGoReadinessFields(s, true, false, diag)
	if diag.Decision != "not_started" {
		t.Fatalf("decision=%q, want not_started", diag.Decision)
	}
	if readiness.State != "hysteresis_not_started" || readiness.Reason != "go_ready_hysteresis_not_started" {
		t.Fatalf("readiness=%s:%s", readiness.State, readiness.Reason)
	}
}

func TestGoHysteresisPassedReadiness(t *testing.T) {
	e := newEngine()
	s := readyHysteresisTestState()
	_, gateReady, gateReason := deriveGoPrimitiveReadiness(s, true, false)
	var diag goHysteresisDiagnostics
	for i := 0; i < goOperationalHysteresisRequiredConsecutive; i++ {
		diag = e.updateGoHysteresisDiagnostics(42, gateReady, gateReason)
	}
	readiness := deriveGoReadinessFields(s, true, false, diag)
	if diag.Decision != "passed" {
		t.Fatalf("decision=%q, want passed", diag.Decision)
	}
	if readiness.State != "operational" || readiness.Reason != "go_runtime_operational" {
		t.Fatalf("readiness=%s:%s", readiness.State, readiness.Reason)
	}
}

func TestBuildOperationalIIDStatePublishesFinalAuthorityAndPhasePrimitives(t *testing.T) {
	snap := readyHysteresisTestState().EmissionSnapshot()
	snap.Status = "SINGLE_RADAR"
	snap.SyncPresent = true
	snap.SyncUsable = true
	snap.SyncHoldover = false
	snap.SyncPhaseEpochUS = 1_234_567.0
	snap.SyncPhaseOffsetDeg = 42.5
	readiness := goReadinessFields{
		State:  "operational",
		Reason: "go_runtime_operational",
	}

	got := buildOperationalIIDState(42, 9, 123.5, &snap, readiness, true)

	if got.Version != operationalIIDStateVersion || got.IID != 42 || got.Revision != 9 {
		t.Fatalf("identity=%+v", got)
	}
	if !got.OwnerEnabled || !got.Operational || !got.Usable || got.Holdover {
		t.Fatalf("operational flags=%+v", got)
	}
	if got.HandoffState != "GO_REFINED_READY" ||
		got.PeriodAuthority != "go_refined" ||
		got.SyncAuthority != "go_runtime" ||
		got.PhaseAuthority != "go_runtime" {
		t.Fatalf("authority=%+v", got)
	}
	if !got.PhaseTimingUsable || got.PhaseAbsolute || got.PhaseBasis != "anchor_relative" {
		t.Fatalf("phase primitives=%+v", got)
	}
	if got.PhaseEpochUS == nil || *got.PhaseEpochUS != snap.SyncPhaseEpochUS ||
		got.PhaseOffsetDeg == nil || *got.PhaseOffsetDeg != snap.SyncPhaseOffsetDeg {
		t.Fatalf("phase values=%+v", got)
	}
}

func TestBuildOperationalIIDStateFailsClosedBeforePromotion(t *testing.T) {
	snap := readyHysteresisTestState().EmissionSnapshot()
	readiness := goReadinessFields{
		State:        "pending_hysteresis",
		Reason:       "go_ready_pending_hysteresis",
		BlockingGate: "go_readiness_hysteresis",
	}

	got := buildOperationalIIDState(42, 1, 10.0, &snap, readiness, true)

	if got.Operational || got.Usable {
		t.Fatalf("pre-promotion state became usable: %+v", got)
	}
	if got.PeriodAuthority != "unavailable" ||
		got.SyncAuthority != "unavailable" ||
		got.PhaseAuthority != "unavailable" {
		t.Fatalf("pre-promotion authority did not fail closed: %+v", got)
	}
	if got.HandoffState != "GO_REFINING" {
		t.Fatalf("handoff=%q", got.HandoffState)
	}
}

func TestBuildOperationalIIDStatePreservesExplicitLegacyOwnerMode(t *testing.T) {
	snap := readyHysteresisTestState().EmissionSnapshot()
	readiness := goReadinessFields{
		State:  "operational",
		Reason: "go_runtime_operational",
	}

	got := buildOperationalIIDState(42, 1, 10.0, &snap, readiness, false)

	if got.OwnerEnabled || got.Operational || got.Usable {
		t.Fatalf("disabled owner became operational: %+v", got)
	}
	if got.ReadinessState != "unavailable" ||
		got.ReadinessReason != "operational_refiner_disabled" ||
		got.ReadinessBlockingGate != "go_operational.enabled" {
		t.Fatalf("disabled owner readiness=%+v", got)
	}
	if got.HandoffState != "BOOTSTRAPPING_PY" ||
		got.PeriodAuthority != "py_base" ||
		got.SyncAuthority != "py_bootstrap" ||
		got.PhaseAuthority != "py_bootstrap" {
		t.Fatalf("legacy owner authority=%+v", got)
	}
}

func TestGoHysteresisUnavailableWhenPrimitiveGateBlocked(t *testing.T) {
	e := newEngine()
	s := iid.NewIIDState(42)
	primitive, gateReady, gateReason := deriveGoPrimitiveReadiness(s, false, false)
	diag := e.updateGoHysteresisDiagnostics(42, gateReady, gateReason)
	if diag.Decision != "unavailable" {
		t.Fatalf("decision=%q, want unavailable", diag.Decision)
	}
	readiness := deriveGoReadinessFields(s, false, false, diag)
	if readiness != primitive {
		t.Fatalf("readiness=%+v, want primitive %+v", readiness, primitive)
	}
}

func TestGoReadinessUnavailableWithoutBasePeriod(t *testing.T) {
	s := iid.NewIIDState(42)
	primitive, gateReady, _ := deriveGoPrimitiveReadiness(s, false, false)
	if gateReady {
		t.Fatal("expected primitive gate blocked")
	}
	if primitive.State != "unavailable" || primitive.Reason != "base_period_unavailable" {
		t.Fatalf("readiness=%+v", primitive)
	}
	if primitive.BlockingGate != "go_readiness.base_period_available" {
		t.Fatalf("blocking gate=%q", primitive.BlockingGate)
	}
}

func TestGoReadinessCandidateRefiningUsesTypedBlocker(t *testing.T) {
	s := readyHysteresisTestState()
	s.Sync.RefinedState = iid.RefinedStateCandidateRefining
	s.Sync.RefinedStateReason = "candidate_refining"
	primitive, gateReady, _ := deriveGoPrimitiveReadiness(s, true, false)
	if gateReady {
		t.Fatal("expected candidate refining to remain blocked")
	}
	if primitive.State != "candidate_refining" || primitive.Reason != "candidate_refining" {
		t.Fatalf("readiness=%+v", primitive)
	}
	if primitive.BlockingGate != "go_readiness.refined_state_locked" {
		t.Fatalf("blocking gate=%q", primitive.BlockingGate)
	}
}

func TestGoReadinessCandidateObservingUsesInternalGateBlocker(t *testing.T) {
	s := readyHysteresisTestState()
	s.Sync.RefinedState = iid.RefinedStateCandidateObserving
	s.Sync.CandidateInternalGateFirstFailed = "strict_gate_failed"
	primitive, gateReady, _ := deriveGoPrimitiveReadiness(s, true, false)
	if gateReady {
		t.Fatal("expected candidate observing to remain blocked")
	}
	if primitive.State != "candidate_observing" || primitive.Reason != "strict_gate_failed" {
		t.Fatalf("readiness=%+v", primitive)
	}
	if primitive.BlockingGate != "go_readiness.candidate_internal_gates" {
		t.Fatalf("blocking gate=%q", primitive.BlockingGate)
	}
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

func TestGoReadinessCandidateVerifyingUnavailableUsesDF11Blocker(t *testing.T) {
	s := readyHysteresisTestState()
	s.Sync.RefinedState = iid.RefinedStateCandidateVerifying
	s.Sync.RefinedStateReason = "candidate_verification_unavailable"
	s.Sync.DF11VerificationState = iid.DF11VerificationUnavailable
	primitive, gateReady, _ := deriveGoPrimitiveReadiness(s, true, false)
	if gateReady {
		t.Fatal("expected candidate verifying to remain blocked")
	}
	if primitive.State != "candidate_verifying" || primitive.Reason != "df11_verification_pending" {
		t.Fatalf("readiness=%+v", primitive)
	}
	if primitive.BlockingGate != "go_readiness.df11_verified" {
		t.Fatalf("blocking gate=%q", primitive.BlockingGate)
	}
}

func TestGoReadinessCandidateVerifyingRefinedWorseUsesDF11Blocker(t *testing.T) {
	s := readyHysteresisTestState()
	s.Sync.RefinedState = iid.RefinedStateCandidateVerifying
	s.Sync.DF11VerificationState = iid.DF11VerificationRefinedWorse
	primitive, gateReady, _ := deriveGoPrimitiveReadiness(s, true, false)
	if gateReady {
		t.Fatal("expected candidate verifying to remain blocked")
	}
	if primitive.State != "candidate_verifying" || primitive.Reason != "df11_refined_worse_than_base" {
		t.Fatalf("readiness=%+v", primitive)
	}
	if primitive.BlockingGate != "go_readiness.df11_verified" {
		t.Fatalf("blocking gate=%q", primitive.BlockingGate)
	}
}

func TestGoReadinessRefinedDegradedUsesTypedBlocker(t *testing.T) {
	s := readyHysteresisTestState()
	s.Sync.RefinedState = iid.RefinedStateDegraded
	s.Sync.RefinedDegradedReason = "candidate_verification_unavailable"
	primitive, gateReady, _ := deriveGoPrimitiveReadiness(s, true, false)
	if gateReady {
		t.Fatal("expected degraded state to remain blocked")
	}
	if primitive.State != "refined_degraded" || primitive.Reason != "candidate_verification_unavailable" {
		t.Fatalf("readiness=%+v", primitive)
	}
	if primitive.BlockingGate != "go_readiness.refined_state_healthy" {
		t.Fatalf("blocking gate=%q", primitive.BlockingGate)
	}
}

func TestGoReadinessHoldoverUsesTypedBlocker(t *testing.T) {
	s := readyHysteresisTestState()
	s.Sync.RefinedState = iid.RefinedStateHoldover
	s.Sync.Holdover = true
	s.Sync.HoldoverReason = "hard_residual_reject"
	primitive, gateReady, _ := deriveGoPrimitiveReadiness(s, true, true)
	if gateReady {
		t.Fatal("expected holdover to remain blocked")
	}
	if primitive.State != "holdover" || primitive.Reason != "hard_residual_reject" {
		t.Fatalf("readiness=%+v", primitive)
	}
	if primitive.BlockingGate != "go_readiness.go_not_holdover" {
		t.Fatalf("blocking gate=%q", primitive.BlockingGate)
	}
}

func benchmarkReadyEngine() *engine {
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))
	e := newEngine()
	const iidNum = 7
	basePeriod := 4.0
	refICAO := uint32(0xAA0001)

	now := float64(time.Now().Unix())
	e.positions.Update(refICAO, 51.50, -0.10, nil, now)
	e.positions.Update(0xAA0002, 51.55, -0.12, nil, now)
	e.positions.Update(0xAA0003, 51.60, -0.14, nil, now)

	s := iid.NewIIDState(iidNum)
	s.SetBasePeriod(basePeriod)
	s.RefICAO = &refICAO
	s.Sync = iid.NewSyncState(iidNum, basePeriod, 1_000_000.0, 0.0, 1.0)
	s.ApplyRotation(&iid.RotationModel{
		DominantPeriodS: &basePeriod,
		Family: &iid.ICAOFamily{
			FoldedICAOs: map[uint32]struct{}{
				refICAO:  {},
				0xAA0002: {},
				0xAA0003: {},
			},
		},
	})

	e.mapMu.Lock()
	e.states[iidNum] = s
	e.builders[iidNum] = burst.NewBuilder(iidNum)
	e.accumulators[iidNum] = frame.New(iidNum, e.writer, e.positions)
	e.mapMu.Unlock()
	return e
}

func TestEmitIIDStateUsesOperationalEnvelopeForAllDiagnosticModes(t *testing.T) {
	for _, deep := range []string{"", "1"} {
		t.Run("deep="+deep, func(t *testing.T) {
			t.Setenv("RADAR_SYNC_DEEP_DIAGNOSTICS_ENABLED", deep)
			e := benchmarkReadyEngine()
			defer e.writer.Close()
			s := e.states[7]
			s.Sync.CandidateDeltaS = 0.0125
			s.Sync.PeriodDeltaS = 0.0125
			s.Sync.CandidateEffectivePeriodS = 4.0125
			expected := s.EmissionSnapshot()
			conn := &captureConn{}
			e.writer.SetConn(conn)

			e.emitIIDState(7, s, 64)

			waitForCompleteFrames(t, conn, 1)
			frameBytes, err := protocol.ReadFrame(bytes.NewReader(conn.Bytes()))
			if err != nil {
				t.Fatalf("ReadFrame failed: %v", err)
			}
			if len(frameBytes) > 768 {
				t.Fatalf("operational IID_STATE payload=%d bytes want <=768", len(frameBytes))
			}
			decoded, err := protocol.Decode(frameBytes)
			if err != nil {
				t.Fatalf("Decode failed: %v", err)
			}
			msg, ok := decoded.(*protocol.IIDState)
			if !ok {
				t.Fatalf("decoded message type %T, want *protocol.IIDState", decoded)
			}
			op := msg.Operational
			if op.Version != operationalIIDStateVersion || op.IID != 7 || op.Revision != 1 {
				t.Fatalf("operational identity=%+v", op)
			}
			if op.RotationStatus != expected.Status ||
				op.BasePeriodS == nil ||
				*op.BasePeriodS != expected.BasePeriodS {
				t.Fatalf("operational rotation/period=%+v", op)
			}
			if op.CandidatePeriodS == nil ||
				*op.CandidatePeriodS != expected.CandidateEffectivePeriodS {
				t.Fatalf(
					"candidate period=%v want %.12f",
					op.CandidatePeriodS,
					expected.CandidateEffectivePeriodS,
				)
			}
			raw := decodeRawFrameMap(t, conn.Bytes())
			if len(raw) != 2 || raw["t"] == nil || raw["op"] == nil {
				t.Fatalf("live IID_STATE keys=%v want only t/op", raw)
			}
		})
	}
}

func TestEmitIIDStateOperationalSnapshotRemainsStableAfterMutation(t *testing.T) {
	e := benchmarkReadyEngine()
	s := e.states[7]
	conn := &captureConn{}
	e.writer.SetConn(conn)

	s.Sync.CandidateEffectivePeriodS = 4.01
	s.Sync.LockedEffectivePeriodS = 4.02
	s.Sync.OperationalEffectivePeriodS = 4.02
	s.Sync.RefinedState = iid.RefinedStateLocked
	expected := s.EmissionSnapshot()
	e.emitIIDState(7, s, 64)

	s.SetBasePeriod(5.0)
	s.Sync.CandidateEffectivePeriodS = 5.25
	s.Sync.LockedEffectivePeriodS = 5.5
	s.Sync.OperationalEffectivePeriodS = 5.5

	waitForCompleteFrames(t, conn, 1)
	frame, err := protocol.ReadFrame(bytes.NewReader(conn.Bytes()))
	if err != nil {
		t.Fatalf("ReadFrame failed: %v", err)
	}
	decoded, err := protocol.Decode(frame)
	if err != nil {
		t.Fatalf("Decode failed: %v", err)
	}
	op := decoded.(*protocol.IIDState).Operational
	if op.BasePeriodS == nil || math.Abs(*op.BasePeriodS-expected.BasePeriodS) > 1e-12 {
		t.Fatalf("BasePeriodS=%v want %.12f", op.BasePeriodS, expected.BasePeriodS)
	}
	if op.CandidatePeriodS == nil ||
		math.Abs(*op.CandidatePeriodS-expected.CandidateEffectivePeriodS) > 1e-12 {
		t.Fatalf(
			"CandidatePeriodS=%v want %.12f",
			op.CandidatePeriodS,
			expected.CandidateEffectivePeriodS,
		)
	}
	if op.LockedPeriodS == nil ||
		math.Abs(*op.LockedPeriodS-expected.LockedEffectivePeriodS) > 1e-12 {
		t.Fatalf("LockedPeriodS=%v want %.12f", op.LockedPeriodS, expected.LockedEffectivePeriodS)
	}
	if op.OperationalPeriodS == nil ||
		math.Abs(*op.OperationalPeriodS-expected.OperationalEffectivePeriodS) > 1e-12 {
		t.Fatalf(
			"OperationalPeriodS=%v want %.12f",
			op.OperationalPeriodS,
			expected.OperationalEffectivePeriodS,
		)
	}
}

func TestDeepIIDDiagnosticsRemainInPullSnapshot(t *testing.T) {
	e := benchmarkReadyEngine()
	s := e.states[7]
	s.Sync.FitObservationCount = 19
	s.Sync.CandidateInternalGateFirstFailed = "strict_gate_failed"

	payload := e.buildFullSnapshotPayload("iid:7")
	iids, ok := payload["iids"].(map[string]interface{})
	if !ok {
		t.Fatalf("snapshot iids=%T", payload["iids"])
	}
	iidPayload, ok := iids["7"].(map[string]interface{})
	if !ok {
		t.Fatalf("snapshot iid 7=%T", iids["7"])
	}
	if got := iidPayload["fit_observation_count"]; got != 19 {
		t.Fatalf("fit_observation_count=%v want 19", got)
	}
	if got := iidPayload["candidate_internal_gate_first_failed"]; got != "strict_gate_failed" {
		t.Fatalf("candidate_internal_gate_first_failed=%v", got)
	}
}

func TestEmitBurstFiredGatesAlternateTimestampDiagnostics(t *testing.T) {
	encodedSizes := make(map[string]int)
	for _, tc := range []struct {
		name         string
		deep         string
		eventHistory string
		wantDetails  bool
	}{
		{name: "default compact"},
		{name: "deep diagnostics", deep: "1", wantDetails: true},
		{name: "event history", eventHistory: "1", wantDetails: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("RADAR_SYNC_DEEP_DIAGNOSTICS_ENABLED", tc.deep)
			t.Setenv("RADAR_SYNC_EVENT_HISTORY_ENABLED", tc.eventHistory)
			t.Setenv("RADAR_SYNC_RESIDUAL_REPLAY_ENABLED", "")
			e := newEngine()
			defer e.writer.Close()
			conn := &captureConn{}
			e.writer.SetConn(conn)
			signal := -12.0
			weighted := 1_010.0
			strongest := 1_000.0
			midStrong := 1_005.0
			e.emitBurstFired(&burst.FiredBurst{
				IID:                7,
				ICAO:               0xABCDEF,
				CentroidUS:         1_006,
				NReplies:           3,
				SignalDBFS:         &signal,
				SimpleCentroidUS:   1_005,
				WeightedCentroidUS: &weighted,
				CentroidDeltaUS:    5,
				FirstReplyUS:       1_000,
				StrongestReplyUS:   &strongest,
				MidStrongWindowUS:  &midStrong,
				LastReplyUS:        1_010,
				SpanUS:             10,
				PeakAmplitude:      &signal,
			}, &burstContext{familyEligibility: iid.FamilyUnknown})
			waitForCompleteFrames(t, conn, 1)
			encodedSizes[tc.name] = len(conn.Bytes())
			batch := decodeRawFrameMap(t, conn.Bytes())
			events, ok := batch["e"].([]interface{})
			if !ok || len(events) != 1 {
				t.Fatalf("batch events=%T %#v", batch["e"], batch["e"])
			}
			rawMessage, ok := events[0].(map[interface{}]interface{})
			if !ok {
				t.Fatalf("event=%T want map", events[0])
			}
			message := make(map[string]interface{}, len(rawMessage))
			for key, value := range rawMessage {
				message[key.(string)] = value
			}
			number := func(value interface{}) float64 {
				switch typed := value.(type) {
				case int64:
					return float64(typed)
				case uint64:
					return float64(typed)
				case float64:
					return typed
				default:
					t.Fatalf("numeric value=%T", value)
					return 0
				}
			}
			if number(message["cu"]) != 1_006 || number(message["n"]) != 3 {
				t.Fatalf("canonical fields changed: cu=%v n=%v", message["cu"], message["n"])
			}
			for _, key := range []string{"cs", "cw", "cd", "cf", "ct", "cm", "cl", "cp", "pk"} {
				_, present := message[key]
				if present != tc.wantDetails {
					t.Fatalf("field %q present=%v want %v", key, present, tc.wantDetails)
				}
			}
		})
	}
	if encodedSizes["default compact"] >= encodedSizes["deep diagnostics"] {
		t.Fatalf("compact bytes=%d detailed bytes=%d", encodedSizes["default compact"], encodedSizes["deep diagnostics"])
	}
}

func TestBurstContextFeedsMatchingEmissionAndExportValues(t *testing.T) {
	t.Setenv("RADAR_SYNC_EVENT_HISTORY_ENABLED", "1")
	t.Setenv("RADAR_SYNC_RESIDUAL_REPLAY_ENABLED", "")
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

	// Mutate every backing source after capture. Both consumers must still use
	// the same immutable context values.
	e.positions.Update(icao, 60.0, 10.0, nil, float64(now.UnixNano())/1e9)
	s.ApplyRotation(&iid.RotationModel{
		DominantPeriodS: &periodS,
		Family: &iid.ICAOFamily{
			ResidualICAOs: map[uint32]struct{}{icao: {}},
		},
	})
	rcconfig.Apply("RECEIVER_LAT", 40.0)

	e.recordObservationExports(fired, &ctx)
	e.emitBurstFired(fired, &ctx)
	waitForCompleteFrames(t, conn, 1)

	tracks, evidence, _ := e.exports.Snapshot(nil)
	if len(tracks) != 1 || len(evidence) != 1 {
		t.Fatalf("export lengths tracks=%d evidence=%d", len(tracks), len(evidence))
	}
	track := tracks[0]
	event := evidence[0]
	if track.TruthLat == nil || track.TruthLon == nil ||
		*track.TruthLat != ctx.position.Lat || *track.TruthLon != ctx.position.Lon {
		t.Fatalf("track position=(%v,%v) want (%.6f,%.6f)", track.TruthLat, track.TruthLon, ctx.position.Lat, ctx.position.Lon)
	}
	if track.PositionAgeS == nil || *track.PositionAgeS != float32(ctx.position.AgeS) {
		t.Fatalf("track age=%v want %.6f", track.PositionAgeS, ctx.position.AgeS)
	}
	if !track.DominantFamily || track.FamilyEligibility != string(iid.FamilyEligible) {
		t.Fatalf("track family dominant=%v eligibility=%q", track.DominantFamily, track.FamilyEligibility)
	}
	if track.WallTS != ctx.wallTS || event.WallTS != ctx.wallTS {
		t.Fatalf("export wall timestamps track=%.9f event=%.9f want %.9f", track.WallTS, event.WallTS, ctx.wallTS)
	}
	if event.ArrivalUS != fired.CentroidUS ||
		event.SignalDBFS == nil || *event.SignalDBFS != float32(signal) ||
		event.TruthLat == nil || *event.TruthLat != ctx.position.Lat ||
		event.FamilyEligibility != string(iid.FamilyEligible) {
		t.Fatalf("evidence did not preserve burst context: %+v", event)
	}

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

func TestBuildFullSnapshotPayloadOmitsHeavyExportsByDefault(t *testing.T) {
	e := newEngine()
	if e.exports != nil {
		t.Fatal("default engine unexpectedly created export retention store")
	}
	payload := e.buildFullSnapshotPayload("all")
	if _, ok := payload["track_observations"]; ok {
		t.Fatal("default full snapshot unexpectedly included track_observations")
	}
	if _, ok := payload["evidence_events"]; ok {
		t.Fatal("default full snapshot unexpectedly included evidence_events")
	}
	if _, ok := payload["sweep_frames"]; ok {
		t.Fatal("default full snapshot unexpectedly included sweep_frames")
	}
	if _, ok := payload["profile"]; ok {
		t.Fatal("default full snapshot unexpectedly included full profile")
	}
}

func TestBuildFullSnapshotPayloadIncludesHeavyExportsWhenEnabled(t *testing.T) {
	t.Setenv("RADAR_SYNC_EVENT_HISTORY_ENABLED", "1")
	t.Setenv("RADAR_SYNC_RESIDUAL_REPLAY_ENABLED", "1")
	t.Setenv("RADAR_CORE_PROFILE_METRICS_ENABLED", "1")
	e := newEngine()
	if e.exports == nil {
		t.Fatal("enabled history/replay engine did not create export retention store")
	}
	payload := e.buildFullSnapshotPayload("all")
	if _, ok := payload["track_observations"]; !ok {
		t.Fatal("full snapshot omitted track_observations with event history enabled")
	}
	if _, ok := payload["evidence_events"]; !ok {
		t.Fatal("full snapshot omitted evidence_events with replay enabled")
	}
	if _, ok := payload["sweep_frames"]; !ok {
		t.Fatal("full snapshot omitted sweep_frames with replay enabled")
	}
	if _, ok := payload["profile"]; !ok {
		t.Fatal("full snapshot omitted full profile with profile metrics enabled")
	}
}

func TestExportRetentionConsumerFlags(t *testing.T) {
	for _, tc := range []struct {
		name            string
		eventHistory    string
		residualReplay  string
		deepDiagnostics string
		wantStore       bool
	}{
		{name: "event history", eventHistory: "1", wantStore: true},
		{name: "residual replay", residualReplay: "1", wantStore: true},
		{name: "deep diagnostics only", deepDiagnostics: "1", wantStore: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("RADAR_SYNC_EVENT_HISTORY_ENABLED", tc.eventHistory)
			t.Setenv("RADAR_SYNC_RESIDUAL_REPLAY_ENABLED", tc.residualReplay)
			t.Setenv("RADAR_SYNC_DEEP_DIAGNOSTICS_ENABLED", tc.deepDiagnostics)
			e := newEngine()
			if got := e.exports != nil; got != tc.wantStore {
				t.Fatalf("store present=%v want %v", got, tc.wantStore)
			}
		})
	}
}

func TestDisabledExportRetentionRecordersAreNoOps(t *testing.T) {
	e := newEngine()
	e.recordObservationExports(nil, nil)
	e.recordSweepFrame(nil)
	e.onResetIID(&protocol.ResetIID{IID: 7})
}

func BenchmarkDisabledObservationExport(b *testing.B) {
	e := newEngine()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		e.recordObservationExports(nil, nil)
	}
}

func BenchmarkEmitIIDStateHotPath(b *testing.B) {
	e := benchmarkReadyEngine()
	s := e.states[7]

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		e.emitIIDState(7, s, 64)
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
	e.expireIdleBurstsAt(received.Add(gap))
	if builder.ActiveICAOs() != 1 {
		t.Fatal("burst fired at exact strict-gap boundary")
	}
	e.expireIdleBurstsAt(received.Add(gap + time.Microsecond))
	if builder.ActiveICAOs() != 0 {
		t.Fatalf("active after expiry=%d want 0", builder.ActiveICAOs())
	}
	if got := e.states[7].BurstRecordCount(); got != 1 {
		t.Fatalf("burst records=%d want 1", got)
	}
	if got := e.burstsFired.Load(); got != 1 {
		t.Fatalf("bursts fired=%d want 1", got)
	}

	e.expireIdleBurstsAt(received.Add(2 * gap))
	if got := e.burstsFired.Load(); got != 1 {
		t.Fatalf("duplicate idle expiry increased fired count to %d", got)
	}
}

func TestResetPreventsScheduledIdleBurstEmission(t *testing.T) {
	e := newEngine()
	defer e.writer.Close()
	received := time.Unix(2_000, 0)
	msg := &protocol.RadarEvent{
		MsgType: protocol.MsgRadarEvent,
		IID:     9,
		ICAO:    0x123456,
	}
	e.burstMu.Lock()
	e.onRadarEventLocked(msg, received)
	e.burstMu.Unlock()

	e.onResetIID(&protocol.ResetIID{IID: 9})
	gap := time.Duration(rcconfig.Get().BurstGapUS) * time.Microsecond
	e.expireIdleBurstsAt(received.Add(gap + time.Microsecond))

	if got := e.burstsFired.Load(); got != 0 {
		t.Fatalf("post-reset idle burst fired=%d want 0", got)
	}
	if got := e.builders[9].ActiveICAOs(); got != 0 {
		t.Fatalf("post-reset active=%d want 0", got)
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
	e.expireIdleBurstsAt(received.Add(gap + time.Microsecond))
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

func TestVerifiedPopulationPhasePublishesWithoutNewPeriodCandidate(t *testing.T) {
	snap := iid.DebugSnapshot{
		BasePeriodS: 4, OperationalEffectivePeriodS: 4.012,
		OperationalPeriodSource: "go_refined_retained", VerifiedPopulationPhase: true,
		SyncPresent: true, SyncUsable: true, SyncPhaseEpochUS: 1e6, SyncPhaseOffsetDeg: 12,
	}
	readiness := deriveGoReadinessFieldsFromSnapshot(&snap, true, false, goHysteresisDiagnostics{Decision: "passed"})
	got := buildOperationalIIDState(61, 1, 50, &snap, readiness, true)
	if !got.Operational || got.PhaseAuthority != "go_runtime" || got.OperationalPeriodS == nil || *got.OperationalPeriodS != 4.012 {
		t.Fatalf("population phase publication did not preserve the verified rate: %+v", got)
	}
}

func TestStatusSnapshotDistinguishesUnobservedSyncEvidence(t *testing.T) {
	e := newEngine()
	state := iid.NewIIDState(7)
	e.states[7] = state

	iidPayload := func() map[string]interface{} {
		return e.buildStatusSnapshotPayload()["iids"].(map[string]interface{})["7"].(map[string]interface{})
	}
	if _, ok := iidPayload()["sync_evidence"]; ok {
		t.Fatal("sync evidence exported before sync exists")
	}

	state.Sync = iid.NewSyncState(7, 4.0, 0.0, 0.0, 1.0)
	state.Sync.CandidateInternalGateFirstFailed = "fit_span"
	evidence := iidPayload()["sync_evidence"].(map[string]interface{})
	if got := evidence["candidate_first_failed_gate"]; got != "fit_span" {
		t.Fatalf("candidate gate = %v, want fit_span", got)
	}
	if _, ok := evidence["positioned_aircraft"]; ok {
		t.Fatal("positioned aircraft count exported before an epoch attempt")
	}
	state.Sync.UpdateEpochAttempts = 1
	state.Sync.LastUpdateEpochPositionedAircraftCount = 3
	evidence = iidPayload()["sync_evidence"].(map[string]interface{})
	if got := evidence["positioned_aircraft"]; got != 3 {
		t.Fatalf("positioned aircraft = %v, want 3", got)
	}
}
