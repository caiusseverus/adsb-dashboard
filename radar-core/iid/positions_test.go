package iid

import (
	"math"
	"testing"
	"time"
)

func TestPositionSnapshotAtFreshnessBoundary(t *testing.T) {
	cache := NewPositionCache()
	const icao = uint32(0xABCDEF)
	source := time.Unix(1_700_000_000, 0)
	cache.Update(icao, 51.5, -0.1, nil, float64(source.UnixNano())/1e9)

	tests := []struct {
		name  string
		now   time.Time
		fresh bool
		ageS  float64
	}{
		{name: "exactly maximum age is fresh", now: source.Add(30 * time.Second), fresh: true, ageS: 30},
		{name: "past maximum age is stale", now: source.Add(30*time.Second + time.Millisecond), fresh: false, ageS: 30.001},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := cache.SnapshotAt(icao, tt.now)
			if !got.Present {
				t.Fatal("snapshot reported cached position absent")
			}
			if got.Fresh != tt.fresh {
				t.Fatalf("Fresh=%v, want %v", got.Fresh, tt.fresh)
			}
			if math.Abs(got.AgeS-tt.ageS) > 1e-9 {
				t.Fatalf("AgeS=%.12f, want %.12f", got.AgeS, tt.ageS)
			}
			if got.Lat != 51.5 || got.Lon != -0.1 {
				t.Fatalf("position=(%v,%v), want (51.5,-0.1)", got.Lat, got.Lon)
			}
			if math.Abs(got.SourceUnixS-float64(source.UnixNano())/1e9) > 1e-9 {
				t.Fatalf("SourceUnixS=%.9f, want %.9f", got.SourceUnixS, float64(source.UnixNano())/1e9)
			}
		})
	}

	if got := cache.SnapshotAt(0x123456, source); got != (PositionSnapshot{}) {
		t.Fatalf("missing position snapshot=%+v, want zero value", got)
	}
}

func TestPositionSnapshotAtIsDetachedFromCacheUpdates(t *testing.T) {
	cache := NewPositionCache()
	const icao = uint32(0xABCDEF)
	source := time.Unix(1_700_000_000, 0)
	now := source.Add(5 * time.Second)
	cache.Update(icao, 51.5, -0.1, nil, float64(source.UnixNano())/1e9)

	got := cache.SnapshotAt(icao, now)
	cache.Update(icao, 40.0, 20.0, nil, float64(now.UnixNano())/1e9)

	if !got.Present || !got.Fresh {
		t.Fatalf("original snapshot presence/freshness changed: %+v", got)
	}
	if got.Lat != 51.5 || got.Lon != -0.1 || got.AgeS != 5 {
		t.Fatalf("original snapshot changed after cache update: %+v", got)
	}
	if got.SourceUnixS != float64(source.UnixNano())/1e9 {
		t.Fatalf("original source timestamp changed: %.9f", got.SourceUnixS)
	}
}
