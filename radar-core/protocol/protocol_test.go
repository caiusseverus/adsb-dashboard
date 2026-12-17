package protocol_test

import (
	"bytes"
	"encoding/binary"
	"io"
	"math"
	"reflect"
	"testing"

	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

// roundTrip encodes msg then decodes and returns the result.
func roundTrip(t *testing.T, msg interface{}) interface{} {
	t.Helper()
	payload, err := protocol.Encode(msg)
	if err != nil {
		t.Fatalf("Encode failed: %v", err)
	}
	got, err := protocol.Decode(payload)
	if err != nil {
		t.Fatalf("Decode failed: %v", err)
	}
	return got
}

func pf32(v float32) *float32 { return &v }
func pf64(v float64) *float64 { return &v }
func pu32(v uint32) *uint32   { return &v }
func pi32(v int32) *int32     { return &v }

func TestRadarEventRoundTrip(t *testing.T) {
	orig := &protocol.RadarEvent{
		MsgType:    protocol.MsgRadarEvent,
		ArrivalUS:  123456789.5,
		IID:        7,
		ICAO:       0xABCDEF,
		SignalDBFS: pf32(-45.5),
	}
	got := roundTrip(t, orig).(*protocol.RadarEvent)
	if got.ArrivalUS != orig.ArrivalUS {
		t.Errorf("ArrivalUS: got %v want %v", got.ArrivalUS, orig.ArrivalUS)
	}
	if got.IID != orig.IID {
		t.Errorf("IID: got %v want %v", got.IID, orig.IID)
	}
	if got.ICAO != orig.ICAO {
		t.Errorf("ICAO: got %v want %v", got.ICAO, orig.ICAO)
	}
	if got.SignalDBFS == nil || *got.SignalDBFS != *orig.SignalDBFS {
		t.Errorf("SignalDBFS: got %v want %v", got.SignalDBFS, orig.SignalDBFS)
	}
}

func TestRadarEventNilSignal(t *testing.T) {
	orig := &protocol.RadarEvent{
		MsgType:   protocol.MsgRadarEvent,
		ArrivalUS: 1.0,
		IID:       0,
		ICAO:      0x123456,
	}
	got := roundTrip(t, orig).(*protocol.RadarEvent)
	if got.SignalDBFS != nil {
		t.Errorf("expected nil SignalDBFS, got %v", *got.SignalDBFS)
	}
}

func TestRadarEventBatchRoundTrip(t *testing.T) {
	createdTS := 1714000000.25
	firstArrival := 1000.0
	lastArrival := 1002.0
	orig := &protocol.RadarEventBatch{
		MsgType:        protocol.MsgRadarEventBatch,
		Count:          2,
		BatchCreatedTS: &createdTS,
		FirstArrivalUS: &firstArrival,
		LastArrivalUS:  &lastArrival,
		Events: []protocol.RadarEvent{
			{
				MsgType:    protocol.MsgRadarEvent,
				ArrivalUS:  1000.0,
				IID:        7,
				ICAO:       0xABCDEF,
				SignalDBFS: pf32(-20.5),
			},
			{
				MsgType:   protocol.MsgRadarEvent,
				ArrivalUS: 1002.0,
				IID:       7,
				ICAO:      0xABCDE0,
			},
		},
	}
	got := roundTrip(t, orig).(*protocol.RadarEventBatch)
	if got.Count != 2 {
		t.Fatalf("Count: got %d want 2", got.Count)
	}
	if len(got.Events) != 2 {
		t.Fatalf("len(Events): got %d want 2", len(got.Events))
	}
	if got.Events[0].IID != 7 || got.Events[0].ArrivalUS != 1000.0 {
		t.Fatalf("event[0]=%+v", got.Events[0])
	}
	if got.Events[1].ICAO != 0xABCDE0 {
		t.Fatalf("event[1].ICAO=%06X want %06X", got.Events[1].ICAO, 0xABCDE0)
	}
}

func TestPositionUpdateRoundTrip(t *testing.T) {
	orig := &protocol.PositionUpdate{
		MsgType: protocol.MsgPositionUpdate,
		ICAO:    0x400F3C,
		Lat:     51.4775,
		Lon:     -0.4614,
		AltFt:   pi32(35000),
		TS:      1714000000.123,
	}
	got := roundTrip(t, orig).(*protocol.PositionUpdate)
	if math.Abs(got.Lat-orig.Lat) > 1e-9 {
		t.Errorf("Lat: got %v want %v", got.Lat, orig.Lat)
	}
	if math.Abs(got.Lon-orig.Lon) > 1e-9 {
		t.Errorf("Lon: got %v want %v", got.Lon, orig.Lon)
	}
	if got.AltFt == nil || *got.AltFt != *orig.AltFt {
		t.Errorf("AltFt: got %v want %v", got.AltFt, orig.AltFt)
	}
}

func TestConfigUpdateRoundTrip(t *testing.T) {
	orig := &protocol.ConfigUpdate{
		MsgType: protocol.MsgConfigUpdate,
		Key:     "BURST_RECORD_MAX_AGE_S",
		Value:   float64(120),
	}
	got := roundTrip(t, orig).(*protocol.ConfigUpdate)
	if got.Key != orig.Key {
		t.Errorf("Key: got %v want %v", got.Key, orig.Key)
	}
}

func TestSnapshotReqRoundTrip(t *testing.T) {
	orig := &protocol.SnapshotReq{
		MsgType: protocol.MsgSnapshotReq,
		ReqID:   42,
		Scope:   "iid:3",
	}
	got := roundTrip(t, orig).(*protocol.SnapshotReq)
	if got.ReqID != orig.ReqID || got.Scope != orig.Scope {
		t.Errorf("got %+v want %+v", got, orig)
	}
}

func TestBurstFiredRoundTrip(t *testing.T) {
	orig := &protocol.BurstFired{
		MsgType:        protocol.MsgBurstFired,
		IID:            2,
		ICAO:           0x3C4B4A,
		CentroidUS:     9876543210.75,
		NReplies:       5,
		SignalDBFS:     pf32(-33.0),
		Lat:            pf64(51.5),
		Lon:            pf64(-0.1),
		BearingDeg:     pf32(275.3),
		RangeNM:        pf32(42.1),
		PosAgeS:        pf32(1.2),
		DominantFamily: true,
	}
	got := roundTrip(t, orig).(*protocol.BurstFired)
	if got.CentroidUS != orig.CentroidUS {
		t.Errorf("CentroidUS: got %v want %v", got.CentroidUS, orig.CentroidUS)
	}
	if !got.DominantFamily {
		t.Errorf("bool field lost: DominantFamily=%v", got.DominantFamily)
	}
	if got.Lat == nil || math.Abs(*got.Lat-*orig.Lat) > 1e-9 {
		t.Errorf("Lat: got %v want %v", got.Lat, orig.Lat)
	}
}

func TestBurstFiredBatchRoundTrip(t *testing.T) {
	orig := &protocol.BurstFiredBatch{
		MsgType: protocol.MsgBurstFiredBatch,
		Events: []protocol.BurstFired{
			{MsgType: protocol.MsgBurstFired, IID: 2, ICAO: 0x111111, CentroidUS: 100.5, NReplies: 2},
			{MsgType: protocol.MsgBurstFired, IID: 3, ICAO: 0x222222, CentroidUS: 200.5, NReplies: 4},
		},
		Count:           2,
		FirstCentroidUS: pf64(100.5),
		LastCentroidUS:  pf64(200.5),
	}
	got := roundTrip(t, orig).(*protocol.BurstFiredBatch)
	if got.Count != 2 || len(got.Events) != 2 {
		t.Fatalf("batch count=%d len=%d want 2", got.Count, len(got.Events))
	}
	if got.Events[0].ICAO != 0x111111 || got.Events[1].ICAO != 0x222222 {
		t.Fatalf("events out of order: %#v", got.Events)
	}
	if got.FirstCentroidUS == nil || *got.FirstCentroidUS != 100.5 {
		t.Fatalf("first centroid=%v want 100.5", got.FirstCentroidUS)
	}
	if got.LastCentroidUS == nil || *got.LastCentroidUS != 200.5 {
		t.Fatalf("last centroid=%v want 200.5", got.LastCentroidUS)
	}
}

func TestBurstFiredFamilyEligibilityRoundTrip(t *testing.T) {
	orig := &protocol.BurstFired{
		MsgType:           protocol.MsgBurstFired,
		IID:               2,
		ICAO:              0x3C4B4A,
		CentroidUS:        9876543210.75,
		NReplies:          5,
		DominantFamily:    false,
		FamilyEligibility: "unknown",
	}

	got := roundTrip(t, orig).(*protocol.BurstFired)

	if got.FamilyEligibility != "unknown" {
		t.Fatalf("FamilyEligibility=%q, want unknown", got.FamilyEligibility)
	}
	if got.DominantFamily {
		t.Fatal("unknown family must not project to dominant=true")
	}
}

func TestBurstFiredNoPosition(t *testing.T) {
	orig := &protocol.BurstFired{
		MsgType:    protocol.MsgBurstFired,
		IID:        1,
		ICAO:       0x111111,
		CentroidUS: 1000.0,
		NReplies:   2,
	}
	got := roundTrip(t, orig).(*protocol.BurstFired)
	if got.Lat != nil || got.Lon != nil || got.BearingDeg != nil {
		t.Errorf("expected nil position fields, got lat=%v lon=%v brg=%v", got.Lat, got.Lon, got.BearingDeg)
	}
}

func TestFrameReadyRoundTrip(t *testing.T) {
	orig := &protocol.FrameReady{
		MsgType:             protocol.MsgFrameReady,
		IID:                 4,
		FrameIndex:          100,
		PeriodS:             4.008,
		RefICAO:             0xAA1122,
		RefLat:              52.1,
		RefLon:              0.3,
		RefArrivalUS:        9999999.0,
		RefInterpolated:     true,
		RefPositionSourceTS: 1714000000.25,
		Quality:             "good",
		Observations: []protocol.FrameObservation{
			{ICAO: 0xBB2233, Lat: 51.9, Lon: 0.1, ArrivalUS: 10000020.5, NReplies: 3, PosAgeS: 0.5, Interpolated: true, PositionSourceTS: 1714000000.5},
			{ICAO: 0xCC3344, Lat: 52.3, Lon: 0.5, ArrivalUS: 10000120.0, NReplies: 4, PosAgeS: 1.1},
		},
	}
	got := roundTrip(t, orig).(*protocol.FrameReady)
	if got.FrameIndex != orig.FrameIndex {
		t.Errorf("FrameIndex: got %v want %v", got.FrameIndex, orig.FrameIndex)
	}
	if got.Quality != orig.Quality {
		t.Errorf("Quality: got %v want %v", got.Quality, orig.Quality)
	}
	if len(got.Observations) != len(orig.Observations) {
		t.Fatalf("Observations len: got %d want %d", len(got.Observations), len(orig.Observations))
	}
	if got.Observations[0].ICAO != orig.Observations[0].ICAO {
		t.Errorf("obs[0].ICAO: got %v want %v", got.Observations[0].ICAO, orig.Observations[0].ICAO)
	}
	if !got.RefInterpolated || got.RefPositionSourceTS != orig.RefPositionSourceTS {
		t.Fatalf("reference provenance lost: %+v", got)
	}
	if !got.Observations[0].Interpolated || got.Observations[0].PositionSourceTS != orig.Observations[0].PositionSourceTS {
		t.Fatalf("observation provenance lost: %+v", got.Observations[0])
	}
}

func TestHealthRoundTrip(t *testing.T) {
	orig := &protocol.Health{
		MsgType:       protocol.MsgHealth,
		UptimeS:       3600.5,
		EventsIn:      1_234_567,
		BurstsFired:   89_000,
		FramesEmitted: 4_200,
		ActiveIIDs:    3,
	}
	got := roundTrip(t, orig).(*protocol.Health)
	if !reflect.DeepEqual(got, orig) {
		t.Errorf("Health mismatch:\ngot  %+v\nwant %+v", got, orig)
	}
}

func TestPeekMessageType(t *testing.T) {
	payload, err := protocol.Encode(&protocol.RadarEvent{
		MsgType:   protocol.MsgRadarEvent,
		ArrivalUS: 12.5,
		IID:       7,
		ICAO:      0xABCDEF,
	})
	if err != nil {
		t.Fatalf("Encode failed: %v", err)
	}
	msgType, err := protocol.PeekMessageType(payload)
	if err != nil {
		t.Fatalf("PeekMessageType failed: %v", err)
	}
	if msgType != protocol.MsgRadarEvent {
		t.Fatalf("msgType=%d want %d", msgType, protocol.MsgRadarEvent)
	}
}

func TestPeekMessageTypeBatch(t *testing.T) {
	payload, err := protocol.Encode(&protocol.RadarEventBatch{
		MsgType: protocol.MsgRadarEventBatch,
		Count:   1,
		Events: []protocol.RadarEvent{
			{
				MsgType:   protocol.MsgRadarEvent,
				ArrivalUS: 123.0,
				IID:       5,
				ICAO:      0xABCDEF,
			},
		},
	})
	if err != nil {
		t.Fatalf("Encode batch failed: %v", err)
	}

	msgType, err := protocol.PeekMessageType(payload)
	if err != nil {
		t.Fatalf("PeekMessageType failed: %v", err)
	}
	if msgType != protocol.MsgRadarEventBatch {
		t.Fatalf("msgType=%d want %d", msgType, protocol.MsgRadarEventBatch)
	}
}

// TestFraming verifies that WriteFrame / ReadFrame round-trip arbitrary payloads.
func TestFraming(t *testing.T) {
	cases := [][]byte{
		{},
		{0x01},
		bytes.Repeat([]byte{0xAB}, 1024),
		bytes.Repeat([]byte{0xFF}, 65537),
	}
	for _, payload := range cases {
		var buf bytes.Buffer
		if err := protocol.WriteFrame(&buf, payload); err != nil {
			t.Fatalf("WriteFrame failed: %v", err)
		}
		got, err := protocol.ReadFrame(&buf)
		if err != nil {
			t.Fatalf("ReadFrame failed: %v", err)
		}
		if !bytes.Equal(got, payload) {
			t.Errorf("framing round-trip mismatch (len %d)", len(payload))
		}
	}
}

func TestFramingTooLarge(t *testing.T) {
	// Manually craft a frame header claiming maxFrameBytes+1 with no payload.
	const overLimit = (16 << 20) + 1
	var buf bytes.Buffer
	tooBig := make([]byte, 4)
	binary.BigEndian.PutUint32(tooBig, overLimit)
	buf.Write(tooBig)
	_, err := protocol.ReadFrame(&buf)
	if err != protocol.ErrFrameTooLarge {
		t.Errorf("expected ErrFrameTooLarge, got %v", err)
	}
}

func TestFramingTruncatedPayloadReturnsEOF(t *testing.T) {
	var buf bytes.Buffer
	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], 2<<20)
	buf.Write(lenBuf[:])
	_, err := protocol.ReadFrame(&buf)
	if err != io.EOF && err != io.ErrUnexpectedEOF {
		t.Fatalf("expected EOF-style error for truncated payload, got %v", err)
	}
}

func TestSiteFitRoundTrip(t *testing.T) {
	orig := &protocol.SiteFit{
		MsgType: protocol.MsgSiteFit, IID: 14, PeriodS: 4.0233, Lat: 49.36, Lon: 1.17, Bursts: 2123, At: 1_797_000_000.25, LossS: 0.0083, HalvesKM: 1.4, Model: 2,
	}
	if got := roundTrip(t, orig).(*protocol.SiteFit); *got != *orig {
		t.Fatalf("got %+v, want %+v", got, orig)
	}
}

func TestRadarFingerprintRoundTrip(t *testing.T) {
	lat, lon := 0.0, -1.2
	orig := &protocol.RadarFingerprint{
		FamilyID: 8, RadarID: 33, FitLat: &lat, FitLon: &lon,
		MsgType: protocol.MsgRadarFingerprint, IID: 1, PeriodS: 4.8259, SpacingMS: 6.45, Excess: 0.87,
		PeakMS: []float64{6.45, 12.9}, PeakShare: []float64{0.6, 0.2}, Bursts: 2719, Gaps: 9000,
		Replies: 5, SpanP90MS: 31.2, Long: 812, At: 1_797_000_000.5,
	}
	got := roundTrip(t, orig).(*protocol.RadarFingerprint)
	if !reflect.DeepEqual(got, orig) {
		t.Fatalf("got %+v, want %+v", got, orig)
	}
}

func TestRadarSyncRoundTrip(t *testing.T) {
	period, epoch, offset := 3.9309, 1.2e12, 211.5
	jitter, residual, ref := float32(1.5), float32(0.8), uint32(0x4869C1)
	orig := &protocol.RadarSync{
		Origin:  &protocol.RadarOrigin{Lat: 0, Lon: 0, Source: "pin", Generation: 1<<62 | 7, AdoptedAt: 1_797_000_000},
		MsgType: protocol.MsgRadarSync, IID: 74, RadarID: 33, Present: true, Usable: true,
		PeriodS: &period, PhaseEpochUS: &epoch, PhaseOffsetDeg: &offset, Quality: 0.9,
		JitterDeg: &jitter, ResidualEMA: &residual, SyncFrames: 29, RefICAO: &ref,
		Bursts: 138, Gated: 500, Seeded: 12, At: 1_797_000_000.5,
	}
	got := roundTrip(t, orig).(*protocol.RadarSync)
	if !reflect.DeepEqual(got, orig) {
		t.Fatalf("got %+v, want %+v", got, orig)
	}
	main := &protocol.RadarSync{MsgType: protocol.MsgRadarSync, IID: 1, RadarID: 26, Main: true}
	if got := roundTrip(t, main).(*protocol.RadarSync); !reflect.DeepEqual(got, main) {
		t.Fatalf("got %+v, want %+v", got, main)
	}
}

func TestSearchStatusRoundTrip(t *testing.T) {
	orig := &protocol.SearchStatus{
		MsgType: protocol.MsgSearchStatus, At: 1_797_000_000.5, MinBursts: 1000, MinSpanS: 600, FreeCPU: 0.62, IdleFactor: 2.2,
		Codes: []protocol.CodeSearch{
			{IID: 74, Bursts: 2210, SpanS: 1800, State: "fitting", DueS: 1700, Pending: 2, LastAt: 1_796_999_900,
				LastBursts: 2190, Periods: []float64{3.931, 5.008}, Outcomes: []string{"usable", "queued"}},
			{IID: 14, Bursts: 410, SpanS: 7100, State: "gathering"},
			{IID: 7, Bursts: 3000, SpanS: 1790, State: "due", Place: 1, Settled: true},
		},
	}
	got := roundTrip(t, orig).(*protocol.SearchStatus)
	if !reflect.DeepEqual(got, orig) {
		t.Fatalf("got %+v, want %+v", got, orig)
	}
}

// Until 15 Dec 2026 (stage 4b-4e) TestResetIIDRoundTrip, TestIIDStateRoundTrip,
// TestIIDStateNilFields and TestOperationalIIDStateEnvelopeRoundTrip covered
// RESET_IID and IID_STATE, which went with each code's own sync.
