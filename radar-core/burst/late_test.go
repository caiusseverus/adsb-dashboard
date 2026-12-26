package burst

import (
	"slices"
	"testing"
)

func TestLateRepliesKeepTheirPlace(t *testing.T) {
	b := NewBuilder(1)
	b.EnableReplyGaps()
	var fired []FiredBurst
	for _, us := range []float64{1_000_000, 900_000, 1_150_000, 500_000} {
		fired = append(fired, b.OnEvent(us, 1, nil, 200_000)...)
	}
	fired = append(fired, b.ExpireThrough(2_000_000)...)
	if len(fired) != 1 {
		t.Fatalf("bursts = %d, want one: every gap is under 200 ms and the last reply is too late", len(fired))
	}
	f := fired[0]
	if f.NReplies != 3 || f.FirstArrivalUS != 900_000 || f.LastReplyUS != 1_150_000 ||
		!slices.Equal(f.ReplyGapsUS, []float64{100_000, 150_000}) {
		t.Fatalf("burst = %+v", f)
	}
}
