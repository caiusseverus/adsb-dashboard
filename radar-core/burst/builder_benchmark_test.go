package burst

import (
	"fmt"
	"testing"
)

var benchmarkBurstSummary BurstSummary

func BenchmarkSummarizeModes(b *testing.B) {
	for _, captureDiagnostics := range []bool{false, true} {
		mode := "compact"
		if captureDiagnostics {
			mode = "detailed"
		}
		for _, count := range []int{1, 4, 32, 256} {
			replies := make([]Reply, count)
			for index := range replies {
				replies[index] = Reply{
					ArrivalUS:  float64(index * 100),
					SignalDBFS: -10 - float64(index%20),
					HasSignal:  index%3 != 0,
				}
			}
			b.Run(fmt.Sprintf("%s_%d", mode, count), func(b *testing.B) {
				b.ReportAllocs()
				for iteration := 0; iteration < b.N; iteration++ {
					benchmarkBurstSummary = summarize(replies, captureDiagnostics)
				}
			})
		}
	}
}

func BenchmarkBuilderOnEventActiveSet(b *testing.B) {
	for _, depth := range []int{1, 64, 4096} {
		b.Run(fmt.Sprintf("depth_%d", depth), func(b *testing.B) {
			builder := NewBuilder(12)
			const gapUS = 1e15
			for idx := 0; idx < depth; idx++ {
				builder.OnEvent(float64(idx), uint32(idx+1), nil, gapUS)
			}
			target := builder.pending[1]
			b.ReportAllocs()
			b.ResetTimer()
			for idx := 0; idx < b.N; idx++ {
				target.replies = target.replies[:0]
				builder.OnEvent(float64(depth+idx), 1, nil, gapUS)
			}
		})
	}
}
