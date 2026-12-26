package spacing

import (
	"math"
	"math/rand"
	"testing"
)

// radar makes bursts from a repeating list of spacings in milliseconds, missing
// some replies, with a little timing noise.
type radar struct {
	spacings []float64
	rng      *rand.Rand
}

func (r radar) burst() Gaps {
	var gaps []float64
	at, last, step := 0.0, -1.0, r.rng.Intn(len(r.spacings))
	for range 6 {
		if r.rng.Float64() < 0.6 {
			now := at + r.rng.NormFloat64()*2
			if last >= 0 {
				gaps = append(gaps, now-last)
			}
			last = now
		}
		at += r.spacings[step%len(r.spacings)] * 1000
		step++
	}
	return NewGaps(gaps)
}

func (r radar) learn(n int) *Histogram {
	h := &Histogram{}
	for range n {
		h.Add(r.burst())
	}
	return h
}

func newRadar(seed int64, spacings ...float64) radar {
	return radar{spacings, rand.New(rand.NewSource(seed))}
}

func TestNewGapsKeepsOnlyUsableGaps(t *testing.T) {
	got := NewGaps([]float64{-5, 10, 9830, 60000, 19660})
	if want := (Gaps{197, 394}); got != want {
		t.Fatalf("got %v want %v", got, want)
	}
	long := make([]float64, MaxGaps+5)
	for i := range long {
		long[i] = 5000
	}
	if got := NewGaps(long); got[MaxGaps-1] != 101 {
		t.Fatalf("got %v", got)
	}
}

func TestSortTellsSteadyFromVariedSpacing(t *testing.T) {
	steady, varied := newRadar(1, 9.83), newRadar(2, 6.63, 6.75, 6.82, 6.89)
	patterns := []*Pattern{steady.learn(2000).Pattern(), varied.learn(2000).Pattern()}
	for want, r := range []radar{steady, varied} {
		sorted, wrong, usable := 0, 0, 0
		for range 2000 {
			gaps := r.burst()
			if gaps[0] != 0 {
				usable++
			}
			if got := Sort(gaps, patterns); got >= 0 {
				sorted++
				if got != want {
					wrong++
				}
			}
		}
		if sorted < usable*95/100 || wrong*100 > sorted {
			t.Fatalf("radar %d: usable %d sorted %d wrong %d", want, usable, sorted, wrong)
		}
	}
	if m := patterns[0].Match(patterns[1]); m > 0.3 {
		t.Fatalf("different radars match %.2f", m)
	}
}

func TestSortLeavesDoubtfulBursts(t *testing.T) {
	a, b, other := newRadar(1, 2.73), newRadar(2, 2.73), newRadar(3, 9.83)
	twins := []*Pattern{a.learn(2000).Pattern(), b.learn(2000).Pattern()}
	if m := twins[0].Match(twins[1]); m < 0.98 {
		t.Fatalf("the same pattern matches only %.2f", m)
	}
	sorted := 0
	for range 1000 {
		if Sort(a.burst(), twins) >= 0 {
			sorted++
		}
	}
	if sorted > 10 {
		t.Fatalf("%d bursts sorted between two equal radars", sorted)
	}
	patterns := []*Pattern{twins[0], other.learn(2000).Pattern()}
	if Sort(Gaps{}, patterns) != -1 {
		t.Fatal("a single reply cannot be sorted")
	}
	if Sort(NewGaps([]float64{4100}), patterns) != -1 {
		t.Fatal("a gap neither radar makes must not be sorted")
	}
	if Sort(a.burst(), patterns[:1]) != -1 {
		t.Fatal("one known radar is no choice")
	}
}

func TestSpacing(t *testing.T) {
	for _, spacings := range [][]float64{{9.83}, {2.73}, {6.63, 6.75, 6.82, 6.89}} {
		mean := 0.0
		for _, s := range spacings {
			mean += s / float64(len(spacings))
		}
		ms, excess := newRadar(4, spacings...).learn(3000).Spacing()
		if math.Abs(ms-mean) > 0.1 || excess < 0.5 {
			t.Errorf("spacings %v: got %.2f ms, excess %.2f", spacings, ms, excess)
		}
	}
	if ms, excess := (&Histogram{}).Spacing(); ms != 0 || excess != 0 {
		t.Error("an empty histogram has no spacing")
	}
	if (&Histogram{}).Pattern() != nil {
		t.Error("an empty histogram has no pattern")
	}
}

func TestPeaksShowARegularSpacingAndAStagger(t *testing.T) {
	regular := newRadar(5, 6.45).learn(2000).Peaks(3)
	if len(regular) == 0 || math.Abs(regular[0].MS-6.45) > 0.05 || regular[0].Share < 0.3 {
		t.Fatalf("regular radar: got %+v, want 6.45 ms first", regular)
	}
	for _, peak := range regular[1:] {
		if r := peak.MS / 6.45; math.Abs(r-math.Round(r)) > 0.02 {
			t.Fatalf("regular radar: %+v is not a multiple of the spacing", peak)
		}
	}
	stagger := newRadar(6, 2.5, 3.5).learn(4000).Peaks(4)
	found := map[float64]bool{}
	for _, peak := range stagger {
		for _, want := range []float64{2.5, 3.5} {
			if math.Abs(peak.MS-want) < 0.05 {
				found[want] = true
			}
		}
	}
	if len(found) != 2 {
		t.Fatalf("staggered radar: got %+v, want 2.5 and 3.5 ms among them", stagger)
	}
	if (&Histogram{}).Peaks(3) != nil {
		t.Fatal("an empty histogram has no peaks")
	}
}

func TestSpacingIgnoresAFewStrayGapsThatASubMultipleWouldExplain(t *testing.T) {
	// One radar's 6.475 ms gaps with 8 % from another radar at 9.825 ms: 3.24 ms
	// explains both, but the radar's own spacing is 6.475.
	h := &Histogram{}
	for i := range 1000 {
		gap := 6475.0
		if i%12 == 0 {
			gap = 9825
		}
		h.Add(NewGaps([]float64{gap}))
	}
	if ms, _ := h.Spacing(); math.Abs(ms-6.475) > 0.05 {
		t.Fatalf("spacing %.3f ms, want 6.475", ms)
	}
}

func TestAHistogramSurvivesItsSparseForm(t *testing.T) {
	var h Histogram
	for range 50 {
		h.Add(NewGaps([]float64{9830, 19660}))
		h.Add(NewGaps([]float64{6630}))
	}
	binNumbers, counts := h.Sparse()
	if len(binNumbers) != 3 {
		t.Fatalf("expected 3 bins, got %v %v", binNumbers, counts)
	}
	back, ok := HistogramFrom(binNumbers, counts)
	if !ok || back.Total() != h.Total() || h.Pattern().Match(back.Pattern()) < 0.999999 {
		t.Fatalf("round trip lost the pattern: ok %v, total %d of %d", ok, back.Total(), h.Total())
	}
	for _, bad := range []struct {
		bins   []uint16
		counts []uint32
	}{
		{nil, nil},
		{[]uint16{3, 2}, []uint32{1, 1}},  // out of order
		{[]uint16{2, 2}, []uint32{1, 1}},  // repeated
		{[]uint16{0}, []uint32{1}},        // bins count from 1
		{[]uint16{bins + 1}, []uint32{1}}, // past the end
		{[]uint16{5}, []uint32{0}},        // empty bin listed
		{[]uint16{5, 6}, []uint32{1}},     // unequal lengths
	} {
		if _, ok := HistogramFrom(bad.bins, bad.counts); ok {
			t.Errorf("accepted %v %v", bad.bins, bad.counts)
		}
	}
}

// Gaps spread evenly have no spacing, however far they reach.
func TestEvenlySpreadGapsAreNotPeriodic(t *testing.T) {
	for _, limitMS := range []int{15, 30, 60} {
		var h Histogram
		for us := minGapUS; us < float64(limitMS)*1000; us += binUS {
			h.Add(NewGaps([]float64{us}))
		}
		if ms, excess := h.Spacing(); excess > 0.02 {
			t.Errorf("up to %d ms: %.3f beyond chance at %.2f ms", limitMS, excess, ms)
		}
	}
}
