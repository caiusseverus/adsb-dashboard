package profile

import (
	"testing"
	"time"

	"github.com/caiusseverus/adsb-dashboard/radar-core/export"
)

func TestSampleWindowRetainsLatestValuesInOrder(t *testing.T) {
	window := newSampleWindow(4)
	for i := 1; i <= 6; i++ {
		window.Add(float64(i))
	}

	got := window.Snapshot()
	want := []float64{3, 4, 5, 6}
	if len(got) != len(want) {
		t.Fatalf("len=%d want=%d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("snapshot[%d]=%.0f want %.0f", i, got[i], want[i])
		}
	}
}

func TestCollectorHotPathSnapshotUsesBoundedSamples(t *testing.T) {
	c := NewCollector()
	for i := 0; i < stageSampleMax+32; i++ {
		c.Observe("snapshot_export", time.Duration(i+1)*time.Millisecond)
	}

	stats, _, _, _ := c.snapshotState()
	entry := stats["snapshot_export"]
	if len(entry.samples) != stageSampleMax {
		t.Fatalf("sample len=%d want=%d", len(entry.samples), stageSampleMax)
	}
	if entry.samples[0] != 33 {
		t.Fatalf("oldest sample=%.0f want 33", entry.samples[0])
	}
	if entry.samples[len(entry.samples)-1] != float64(stageSampleMax+32) {
		t.Fatalf("newest sample=%.0f want %d", entry.samples[len(entry.samples)-1], stageSampleMax+32)
	}

	hot := c.HotPathSnapshot()
	timings, ok := hot["timings"].(map[string]export.StageProfile)
	if !ok {
		t.Fatalf("timings type=%T want map[string]export.StageProfile", hot["timings"])
	}
	if timings["snapshot_export"].P99MS <= 0 {
		t.Fatalf("expected non-zero p99 for snapshot_export")
	}
}

func BenchmarkCollectorObserveHotPath(b *testing.B) {
	c := NewCollector()
	dur := 250 * time.Microsecond
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c.Observe("snapshot_export", dur)
	}
}

func BenchmarkCollectorSnapshotHotPath(b *testing.B) {
	c := NewCollector()
	for i := 0; i < stageSampleMax; i++ {
		c.Observe("snapshot_export", time.Duration(i+1)*time.Microsecond)
		c.Observe("iid_state_emission", time.Duration(i+1)*time.Microsecond)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = c.HotPathSnapshot()
	}
}
