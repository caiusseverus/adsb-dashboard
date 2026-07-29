package burst

import (
	"fmt"
	"testing"
)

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
