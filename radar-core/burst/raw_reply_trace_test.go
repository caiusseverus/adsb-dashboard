package burst

import (
	"reflect"
	"testing"
	"time"
)

func TestRawReplyTracePreservesSummaryAndCapsLongBursts(t *testing.T) {
	for _, count := range []int{1, 4, rawReplyTraceLimit + 17} {
		base := NewBuilderWithDiagnostics(61, true)
		traced := NewBuilderWithDiagnostics(61, false)
		traced.EnableRawReplyTrace()

		signal := -13.0
		for index := range count {
			var power *float64
			if index%2 == 0 {
				power = &signal
			}
			for _, b := range []*Builder{base, traced} {
				if got := b.OnEvent(1e6+float64(index)*100, 1, power, 500); len(got) != 0 {
					t.Fatalf("burst closed prematurely after %d replies", index)
				}
			}
		}
		want := base.expireThrough(2e6, time.Time{})[0]
		got := traced.expireThrough(2e6, time.Time{})[0]
		raw, truncated := got.RawReplies, got.RawReplyTruncated
		if len(raw) != min(count, rawReplyTraceLimit) || truncated != (count > rawReplyTraceLimit) ||
			raw[0].OffsetUS != 0 || raw[len(raw)-1].OffsetUS != float64(count-1)*100 ||
			!raw[0].HasSignal || raw[0].SignalDBFS != signal {
			t.Fatalf("unexpected raw trace for %d replies: %v, truncated %v", count, raw, truncated)
		}
		if count == 4 && (raw[1].HasSignal || raw[1].OffsetUS != 100) {
			t.Fatalf("missing-RSSI reply lost: %v", raw[1])
		}
		got.RawReplies, got.RawReplyTruncated = nil, false
		if !reflect.DeepEqual(want, got) {
			t.Fatalf("trace changed burst result: %+v / %+v", want, got)
		}
	}
}
