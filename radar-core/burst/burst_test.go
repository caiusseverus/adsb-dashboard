package burst_test

import (
	"fmt"
	"math"
	"testing"

	"github.com/caiusseverus/adsb-dashboard/radar-core/burst"
)

const burstGapUS = 200_000.0

// --- Centroid tests ---

func TestCentroidSingleReplyNoSignal(t *testing.T) {
	replies := []burst.Reply{{ArrivalUS: 1000.0, HasSignal: false}}
	c, sig, n := burst.Centroid(replies)
	if c != 1000.0 {
		t.Errorf("centroid: got %v want 1000.0", c)
	}
	if sig != nil {
		t.Errorf("expected nil signal, got %v", *sig)
	}
	if n != 1 {
		t.Errorf("nReplies: got %v want 1", n)
	}
}

func TestCentroidEqualWeights(t *testing.T) {
	// No signals → equal weights → simple mean.
	replies := []burst.Reply{
		{ArrivalUS: 1000.0, HasSignal: false},
		{ArrivalUS: 2000.0, HasSignal: false},
		{ArrivalUS: 3000.0, HasSignal: false},
	}
	c, _, _ := burst.Centroid(replies)
	if math.Abs(c-2000.0) > 1e-9 {
		t.Errorf("centroid: got %v want 2000.0", c)
	}
}

func TestCentroidSignalWeighted(t *testing.T) {
	// w = 10^(dbfs/20). Two replies at -20dBFS and -40dBFS.
	// w1 = 10^(-20/20) = 0.1,  w2 = 10^(-40/20) = 0.01
	// centroid = (1000*0.1 + 2000*0.01) / (0.1+0.01) = (100+20)/0.11 = 1090.909...
	replies := []burst.Reply{
		{ArrivalUS: 1000.0, SignalDBFS: -20.0, HasSignal: true},
		{ArrivalUS: 2000.0, SignalDBFS: -40.0, HasSignal: true},
	}
	c, sig, _ := burst.Centroid(replies)
	want := (1000.0*math.Pow(10, -20.0/20) + 2000.0*math.Pow(10, -40.0/20)) /
		(math.Pow(10, -20.0/20) + math.Pow(10, -40.0/20))
	if math.Abs(c-want) > 1e-6 {
		t.Errorf("centroid: got %v want %v", c, want)
	}
	if sig == nil || math.Abs(*sig-(-20.0)) > 1e-9 {
		t.Errorf("signal: got %v want -20.0", sig)
	}
}

func TestCentroidMixedSignal(t *testing.T) {
	// One reply has signal, one does not. No-signal reply gets w=1.0.
	replies := []burst.Reply{
		{ArrivalUS: 0.0, HasSignal: false},                    // w=1.0
		{ArrivalUS: 1000.0, SignalDBFS: 0.0, HasSignal: true}, // w=10^0=1.0
	}
	c, sig, _ := burst.Centroid(replies)
	if math.Abs(c-500.0) > 1e-9 {
		t.Errorf("centroid: got %v want 500.0", c)
	}
	if sig == nil || *sig != 0.0 {
		t.Errorf("signal: got %v want 0.0", sig)
	}
}

func TestCentroidEmpty(t *testing.T) {
	c, sig, n := burst.Centroid(nil)
	if c != 0 || sig != nil || n != 0 {
		t.Errorf("empty centroid: got c=%v sig=%v n=%v", c, sig, n)
	}
}

// --- Builder tests ---

func TestBuilderNoFire(t *testing.T) {
	b := burst.NewBuilder(1)
	// Three replies within the gap — no burst fires.
	fired := b.OnEvent(0.0, 0xAA, nil, burstGapUS)
	fired = append(fired, b.OnEvent(100.0, 0xAA, nil, burstGapUS)...)
	fired = append(fired, b.OnEvent(200.0, 0xAA, nil, burstGapUS)...)
	if len(fired) != 0 {
		t.Errorf("expected 0 fired, got %d", len(fired))
	}
}

func TestBuilderFiresOnGap(t *testing.T) {
	b := burst.NewBuilder(2)
	b.OnEvent(0.0, 0xBB, nil, burstGapUS)
	b.OnEvent(100.0, 0xBB, nil, burstGapUS)

	// Arrival 300,000µs later — exceeds BURST_GAP_US.
	fired := b.OnEvent(300_000.0, 0xBB, nil, burstGapUS)
	if len(fired) != 1 {
		t.Fatalf("expected 1 fired burst, got %d", len(fired))
	}
	if fired[0].ICAO != 0xBB {
		t.Errorf("ICAO: got %v want 0xBB", fired[0].ICAO)
	}
	if fired[0].NReplies != 2 {
		t.Errorf("NReplies: got %d want 2", fired[0].NReplies)
	}
	// Centroid of two equal-weight replies at 0 and 100 = 50.
	if math.Abs(fired[0].CentroidUS-50.0) > 1e-9 {
		t.Errorf("CentroidUS: got %v want 50.0", fired[0].CentroidUS)
	}
}

func TestBuilderMultiICAO(t *testing.T) {
	b := burst.NewBuilder(3)
	// Two ICAOs, replies within gap.
	b.OnEvent(0.0, 0xAA, nil, burstGapUS)
	b.OnEvent(50.0, 0xBB, nil, burstGapUS)
	b.OnEvent(100.0, 0xAA, nil, burstGapUS)

	// Large gap: both ICAOs should fire.
	fired := b.OnEvent(400_000.0, 0xCC, nil, burstGapUS)
	if len(fired) != 2 {
		t.Fatalf("expected 2 fired bursts, got %d", len(fired))
	}
	// Centroids sorted ascending.
	if fired[0].CentroidUS > fired[1].CentroidUS {
		t.Errorf("bursts not sorted by centroid")
	}
}

func TestBuilderFiredCentroidWithSignal(t *testing.T) {
	b := burst.NewBuilder(4)
	sig1 := -30.0
	sig2 := -20.0
	b.OnEvent(0.0, 0xDD, &sig1, burstGapUS)
	b.OnEvent(100.0, 0xDD, &sig2, burstGapUS)

	fired := b.OnEvent(400_000.0, 0xEE, nil, burstGapUS)
	if len(fired) != 1 {
		t.Fatalf("expected 1 fired burst, got %d", len(fired))
	}
	fb := fired[0]
	// Strongest signal should be -20 dBFS.
	if fb.SignalDBFS == nil || math.Abs(*fb.SignalDBFS-(-20.0)) > 1e-9 {
		t.Errorf("SignalDBFS: got %v want -20.0", fb.SignalDBFS)
	}
	// Centroid: w1=10^(-30/20)=0.03162, w2=10^(-20/20)=0.1
	w1 := math.Pow(10, -30.0/20)
	w2 := math.Pow(10, -20.0/20)
	want := (0.0*w1 + 100.0*w2) / (w1 + w2)
	if math.Abs(fb.CentroidUS-want) > 1e-6 {
		t.Errorf("CentroidUS: got %v want %v", fb.CentroidUS, want)
	}
}

func TestBuilderReset(t *testing.T) {
	b := burst.NewBuilder(5)
	b.OnEvent(0.0, 0xFF, nil, burstGapUS)
	b.Reset()
	// After reset, no burst fires on gap because state is cleared.
	fired := b.OnEvent(400_000.0, 0xFF, nil, burstGapUS)
	if len(fired) != 0 {
		t.Errorf("expected 0 after reset, got %d", len(fired))
	}
}

func TestBuilderActiveICAOs(t *testing.T) {
	b := burst.NewBuilder(6)
	if b.ActiveICAOs() != 0 {
		t.Errorf("expected 0 active ICAOs, got %d", b.ActiveICAOs())
	}
	b.OnEvent(0.0, 0x11, nil, burstGapUS)
	b.OnEvent(0.0, 0x22, nil, burstGapUS)
	if b.ActiveICAOs() != 2 {
		t.Errorf("expected 2 active ICAOs, got %d", b.ActiveICAOs())
	}
}

func TestBuilderExpireThroughClosesQuietTailExactlyOnce(t *testing.T) {
	b := burst.NewBuilder(7)
	b.OnEvent(1_000.0, 0x33, nil, burstGapUS)

	if deadline, ok := b.NextDeadlineUS(); !ok || deadline != 201_000.0 {
		t.Fatalf("deadline=(%v,%v) want (201000,true)", deadline, ok)
	}
	if fired := b.ExpireThrough(201_000.0); len(fired) != 0 {
		t.Fatalf("fired at exact boundary=%d want 0", len(fired))
	}
	fired := b.ExpireThrough(201_001.0)
	if len(fired) != 1 || fired[0].ICAO != 0x33 {
		t.Fatalf("expired bursts=%v", fired)
	}
	if b.ActiveICAOs() != 0 {
		t.Fatalf("active=%d want 0", b.ActiveICAOs())
	}
	if fired := b.ExpireThrough(400_000.0); len(fired) != 0 {
		t.Fatalf("duplicate expiry=%d", len(fired))
	}
	if _, ok := b.NextDeadlineUS(); ok {
		t.Fatal("empty builder retained a deadline")
	}
}

func TestBuilderRefreshMovesIndexedDeadline(t *testing.T) {
	b := burst.NewBuilder(8)
	b.OnEvent(0.0, 0x44, nil, burstGapUS)
	b.OnEvent(100.0, 0x44, nil, burstGapUS)

	if fired := b.ExpireThrough(200_001.0); len(fired) != 0 {
		t.Fatalf("stale deadline fired %d bursts", len(fired))
	}
	fired := b.ExpireThrough(200_101.0)
	if len(fired) != 1 || fired[0].NReplies != 2 {
		t.Fatalf("refreshed expiry=%v", fired)
	}
}

func TestBuilderExpireThroughSortsByCentroidNotDeadline(t *testing.T) {
	b := burst.NewBuilder(9)
	b.OnEvent(0.0, 0xAA, nil, burstGapUS)
	b.OnEvent(100.0, 0xAA, nil, burstGapUS)
	b.OnEvent(75.0, 0xBB, nil, burstGapUS)

	fired := b.ExpireThrough(200_101.0)
	if len(fired) != 2 {
		t.Fatalf("expired=%d want 2", len(fired))
	}
	if fired[0].CentroidUS != 50.0 || fired[1].CentroidUS != 75.0 {
		t.Fatalf("centroid order=%v,%v", fired[0].CentroidUS, fired[1].CentroidUS)
	}
}

func TestBuilderGapChangeRebuildsActiveDeadlines(t *testing.T) {
	b := burst.NewBuilder(10)
	b.OnEvent(0.0, 0xAA, nil, 200_000.0)
	b.OnEvent(50.0, 0xAA, nil, 300_000.0)
	if fired := b.ExpireThrough(300_051.0); len(fired) != 1 {
		t.Fatalf("grown-gap expiry=%d want 1", len(fired))
	}

	b.OnEvent(400_000.0, 0xBB, nil, 300_000.0)
	b.OnEvent(400_100.0, 0xCC, nil, 100_000.0)
	fired := b.ExpireThrough(500_001.0)
	if len(fired) != 1 || fired[0].ICAO != 0xBB {
		t.Fatalf("shrunk-gap expiry=%v", fired)
	}
}

func TestBuilderUniqueICAOChurnDoesNotRetainHistory(t *testing.T) {
	b := burst.NewBuilder(11)
	const count = 10_000
	for idx := 0; idx < count; idx++ {
		arrivalUS := float64(idx) * 2.0
		b.OnEvent(arrivalUS, uint32(idx+1), nil, 1.0)
	}
	b.ExpireThrough(float64(count)*2.0 + 2.0)

	if b.ActiveICAOs() != 0 {
		t.Fatalf("active after churn=%d want 0", b.ActiveICAOs())
	}
	if _, ok := b.NextDeadlineUS(); ok {
		t.Fatal("deadline heap retained historical ICAOs")
	}
}

func BenchmarkBuilderActiveICAOs(b *testing.B) {
	for _, depth := range []int{1, 4096} {
		b.Run(fmt.Sprintf("depth_%d", depth), func(b *testing.B) {
			builder := burst.NewBuilder(13)
			for idx := 0; idx < depth; idx++ {
				builder.OnEvent(float64(idx), uint32(idx+1), nil, 1e15)
			}
			b.ResetTimer()
			for idx := 0; idx < b.N; idx++ {
				if builder.ActiveICAOs() != depth {
					b.Fatal("active count changed")
				}
			}
		})
	}
}

func TestReplyGapsOnlyWhenEnabled(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		b := burst.NewBuilder(1)
		if enabled {
			b.EnableReplyGaps()
		}
		for _, at := range []float64{0, 9830, 29490} {
			b.OnEvent(at, 7, nil, 200_000)
		}
		b.OnEvent(5000, 8, nil, 200_000) // a lone reply has no gap
		fired := b.ExpireThrough(1e6)
		if len(fired) != 2 {
			t.Fatalf("fired %d bursts", len(fired))
		}
		for _, f := range fired {
			want := 0
			if enabled && f.ICAO == 7 {
				want = 2
			}
			if len(f.ReplyGapsUS) != want {
				t.Fatalf("enabled %v aircraft %d: gaps %v", enabled, f.ICAO, f.ReplyGapsUS)
			}
			if want == 2 && (f.ReplyGapsUS[0] != 9830 || f.ReplyGapsUS[1] != 19660) {
				t.Fatalf("gaps %v", f.ReplyGapsUS)
			}
		}
	}
}

func TestBuilderFirstArrivalComesWithTheGaps(t *testing.T) {
	for _, on := range []bool{true, false} {
		b := burst.NewBuilderWithDiagnostics(4, false)
		if on {
			b.EnableReplyGaps()
		}
		b.OnEvent(10, 0xAA, nil, burstGapUS)
		b.OnEvent(5010, 0xAA, nil, burstGapUS)
		fired := b.ExpireThrough(1e9)
		want := 0.0
		if on {
			want = 10
		}
		if len(fired) != 1 || fired[0].FirstArrivalUS != want || (len(fired[0].ReplyGapsUS) == 1) != on {
			t.Fatalf("gaps %v: %+v", on, fired)
		}
	}
}
