package ingest

import (
	"fmt"
	"reflect"
	"testing"
)

func TestSampleWindowWrapsInChronologicalOrder(t *testing.T) {
	window := newSampleWindow(3)
	for _, value := range []float64{1, 2, 3} {
		window.Add(value)
	}
	if got := window.Snapshot(); !reflect.DeepEqual(got, []float64{1, 2, 3}) {
		t.Fatalf("initial snapshot=%v", got)
	}

	window.Add(4)
	if got := window.Snapshot(); !reflect.DeepEqual(got, []float64{2, 3, 4}) {
		t.Fatalf("first wrapped snapshot=%v", got)
	}

	window.Add(5)
	if got := window.Snapshot(); !reflect.DeepEqual(got, []float64{3, 4, 5}) {
		t.Fatalf("second wrapped snapshot=%v", got)
	}
}

func TestSampleWindowWithZeroCapacityStaysEmpty(t *testing.T) {
	window := newSampleWindow(0)
	window.Add(1)
	if got := window.Snapshot(); len(got) != 0 {
		t.Fatalf("zero-capacity snapshot=%v", got)
	}
}

func TestRecordBatchDispatchedAggregatesCountAndSamples(t *testing.T) {
	metrics := NewRadarEventMetrics()

	metrics.RecordBatchDispatched([]float64{4, 8, 12, 16}, 40)

	exported := metrics.Export()
	if got := exported["radar_events_dispatch_total"].(uint64); got != 4 {
		t.Fatalf("dispatch total=%d want 4", got)
	}
	if got := exported["radar_event_dispatch_us_p50"].(float64); got != 12 {
		t.Fatalf("per-event dispatch p50=%.1f want 12", got)
	}
	if got := exported["radar_event_dispatch_us_max"].(float64); got != 16 {
		t.Fatalf("per-event dispatch max=%.1f want 16", got)
	}
	if got := exported["radar_event_batch_dispatch_us_p50"].(float64); got != 40 {
		t.Fatalf("batch dispatch p50=%.1f want 40", got)
	}
}

func BenchmarkSampleWindowAddFilled(b *testing.B) {
	for _, capacity := range []int{64, radarEventSampleMax} {
		b.Run(fmt.Sprintf("capacity_%d", capacity), func(b *testing.B) {
			window := newSampleWindow(capacity)
			for idx := 0; idx < capacity; idx++ {
				window.Add(float64(idx))
			}
			b.ReportAllocs()
			b.ResetTimer()
			for idx := 0; idx < b.N; idx++ {
				window.Add(float64(idx))
			}
		})
	}
}
