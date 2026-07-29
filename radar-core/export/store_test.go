package export

import (
	"testing"
	"time"
)

func TestStoreSnapshotFiltersByIIDAndRetention(t *testing.T) {
	store := NewStore(8, 8, 8, 60.0)
	now := float64(time.Now().UnixNano()) / float64(time.Second)
	store.RecordTrackObservation(TrackObservation{IID: 1, ICAO: 0xABCDEF, WallTS: now})
	store.RecordTrackObservation(TrackObservation{IID: 2, ICAO: 0x123456, WallTS: now})
	store.RecordEvidenceEvent(EvidenceEvent{IID: 1, ICAO: 0xABCDEF, WallTS: now})
	store.RecordSweepFrame(SweepFrame{IID: 2, FrameIndex: 7, ExportedAt: now})

	iid := uint8(1)
	track, evidence, frames := store.Snapshot(&iid)
	if len(track) != 1 || track[0].IID != 1 {
		t.Fatalf("unexpected track snapshot: %+v", track)
	}
	if len(evidence) != 1 || evidence[0].IID != 1 {
		t.Fatalf("unexpected evidence snapshot: %+v", evidence)
	}
	if len(frames) != 0 {
		t.Fatalf("unexpected filtered frames: %+v", frames)
	}
}

func TestStoreRetainsOrderAcrossTrimAndCompaction(t *testing.T) {
	store := NewStore(3, 3, 3, 3600.0)
	now := float64(time.Now().UnixNano()) / float64(time.Second)
	for i := 0; i < 6; i++ {
		store.RecordTrackObservation(TrackObservation{
			IID:       1,
			ICAO:      uint32(0xAA0000 + i),
			WallTS:    now + float64(i),
			ArrivalUS: float64(i),
		})
	}

	tracks, _, _ := store.Snapshot(nil)
	if len(tracks) != 3 {
		t.Fatalf("track len=%d, want 3", len(tracks))
	}
	for i, entry := range tracks {
		wantICAO := uint32(0xAA0003 + i)
		if entry.ICAO != wantICAO {
			t.Fatalf("track[%d].icao=%06X want %06X", i, entry.ICAO, wantICAO)
		}
	}
	if store.track.head != 0 {
		t.Fatalf("expected compacted head=0, got %d", store.track.head)
	}
}

func TestStorePrunesExpiredWithoutDroppingFreshOrder(t *testing.T) {
	store := NewStore(16, 16, 16, 10.0)
	now := time.Now()
	oldTS := float64(now.Add(-20*time.Second).UnixNano()) / float64(time.Second)
	fresh1 := float64(now.Add(-5*time.Second).UnixNano()) / float64(time.Second)
	fresh2 := float64(now.Add(-1*time.Second).UnixNano()) / float64(time.Second)

	store.mu.Lock()
	store.track.entries = []TrackObservation{
		{IID: 1, ICAO: 0xAA0001, WallTS: oldTS},
		{IID: 1, ICAO: 0xAA0002, WallTS: fresh1},
		{IID: 1, ICAO: 0xAA0003, WallTS: fresh2},
	}
	store.evidence.entries = []EvidenceEvent{
		{IID: 1, ICAO: 0xAA0001, WallTS: oldTS},
		{IID: 1, ICAO: 0xAA0002, WallTS: fresh1},
		{IID: 1, ICAO: 0xAA0003, WallTS: fresh2},
	}
	store.mu.Unlock()

	tracks, evidence, _ := store.Snapshot(nil)
	if len(tracks) != 2 || tracks[0].ICAO != 0xAA0002 || tracks[1].ICAO != 0xAA0003 {
		t.Fatalf("unexpected pruned tracks: %+v", tracks)
	}
	if len(evidence) != 2 || evidence[0].ICAO != 0xAA0002 || evidence[1].ICAO != 0xAA0003 {
		t.Fatalf("unexpected pruned evidence: %+v", evidence)
	}
}

func TestStoreDeepHeadCompactionPreservesNewestWithoutDuplicates(t *testing.T) {
	store := NewStore(8, 8, 8, 3600.0)
	now := float64(time.Now().UnixNano()) / float64(time.Second)
	for i := 0; i < retainedCompactHeadThreshold+32; i++ {
		store.RecordTrackObservation(TrackObservation{
			IID:       9,
			ICAO:      uint32(0xBB0000 + i),
			WallTS:    now + float64(i),
			ArrivalUS: float64(i),
		})
	}

	tracks, _, _ := store.Snapshot(nil)
	if len(tracks) != 8 {
		t.Fatalf("track len=%d want 8", len(tracks))
	}
	seen := make(map[uint32]struct{}, len(tracks))
	start := retainedCompactHeadThreshold + 24
	for i, entry := range tracks {
		wantICAO := uint32(0xBB0000 + start + i)
		if entry.ICAO != wantICAO {
			t.Fatalf("track[%d].icao=%06X want %06X", i, entry.ICAO, wantICAO)
		}
		if _, ok := seen[entry.ICAO]; ok {
			t.Fatalf("duplicate ICAO retained: %06X", entry.ICAO)
		}
		seen[entry.ICAO] = struct{}{}
	}
	if store.track.head != 0 {
		t.Fatalf("expected compacted head=0 after deep trim, got %d", store.track.head)
	}
	if len(store.track.entries) != 8 {
		t.Fatalf("stored entry len=%d want 8", len(store.track.entries))
	}
}

func BenchmarkStoreRecordBurstActivity(b *testing.B) {
	store := NewStore(4096, 8192, 512, 360.0)
	now := float64(time.Now().UnixNano()) / float64(time.Second)
	track := TrackObservation{
		IID:                   7,
		ICAO:                  0xAA0001,
		ArrivalUS:             1_000_000,
		WallTS:                now,
		AssociationConfidence: 1.0,
		DominantFamily:        true,
	}
	evidence := EvidenceEvent{
		Kind:                  "burst_fired",
		IID:                   7,
		ICAO:                  0xAA0001,
		ArrivalUS:             1_000_000,
		WallTS:                now,
		NReplies:              4,
		AssociationConfidence: 1.0,
		DominantFamily:        true,
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ts := now + float64(i)*0.001
		track.WallTS = ts
		track.ArrivalUS = float64(i)
		evidence.WallTS = ts
		evidence.ArrivalUS = float64(i)
		store.RecordBurstActivity(track, evidence)
	}
}
