package burst_test

import (
	"math"
	"math/rand"
	"strconv"
	"testing"

	"github.com/caiusseverus/adsb-dashboard/radar-core/burst"
)

func legacyBurstSummary(replies []burst.Reply) burst.BurstSummary {
	centroidUS, signalDBFS, nReplies := legacyCentroid(replies)
	return burst.BurstSummary{
		CentroidUS:  centroidUS,
		SignalDBFS:  signalDBFS,
		NReplies:    nReplies,
		Diagnostics: legacyDiagnostics(replies),
	}
}

func legacyCentroid(replies []burst.Reply) (float64, *float64, int) {
	if len(replies) == 0 {
		return 0, nil, 0
	}
	var totalWeight, weightedSum, bestSignal float64
	hasSignal := false
	for _, reply := range replies {
		weight := 1.0
		if reply.HasSignal {
			weight = math.Pow(10, reply.SignalDBFS/20)
			if !hasSignal || reply.SignalDBFS > bestSignal {
				bestSignal = reply.SignalDBFS
				hasSignal = true
			}
		}
		weightedSum += reply.ArrivalUS * weight
		totalWeight += weight
	}
	centroidUS := replies[len(replies)-1].ArrivalUS
	if totalWeight > 0 {
		centroidUS = weightedSum / totalWeight
	}
	if !hasSignal {
		return centroidUS, nil, len(replies)
	}
	signal := bestSignal
	return centroidUS, &signal, len(replies)
}

func legacyDiagnostics(replies []burst.Reply) burst.Diagnostics {
	if len(replies) == 0 {
		return burst.Diagnostics{}
	}
	arrivals := make([]float64, len(replies))
	var simple float64
	for i, reply := range replies {
		arrivals[i] = reply.ArrivalUS
		simple += reply.ArrivalUS
	}
	simple /= float64(len(replies))
	var weightedSum, weightSum float64
	var strongestSignal, strongestReply *float64
	for _, reply := range replies {
		if !reply.HasSignal {
			continue
		}
		if strongestSignal == nil || reply.SignalDBFS > *strongestSignal {
			signal := reply.SignalDBFS
			arrival := reply.ArrivalUS
			strongestSignal = &signal
			strongestReply = &arrival
		}
		weight := math.Pow(10, reply.SignalDBFS/20)
		if weight > 0 {
			weightedSum += reply.ArrivalUS * weight
			weightSum += weight
		}
	}
	var weighted *float64
	if len(replies) >= 2 && weightSum > 0 {
		value := weightedSum / weightSum
		weighted = &value
	}
	var midStrong *float64
	if strongestSignal != nil {
		threshold := *strongestSignal - 6
		var minArrival, maxArrival float64
		found := false
		for _, reply := range replies {
			if !reply.HasSignal || reply.SignalDBFS < threshold {
				continue
			}
			if !found || reply.ArrivalUS < minArrival {
				minArrival = reply.ArrivalUS
			}
			if !found || reply.ArrivalUS > maxArrival {
				maxArrival = reply.ArrivalUS
			}
			found = true
		}
		if found {
			value := (minArrival + maxArrival) / 2
			midStrong = &value
		}
	}
	delta := 0.0
	if weighted != nil {
		delta = *weighted - simple
	}
	return burst.Diagnostics{
		SimpleCentroidUS:   simple,
		WeightedCentroidUS: weighted,
		CentroidDeltaUS:    delta,
		FirstReplyUS:       arrivals[0],
		StrongestReplyUS:   strongestReply,
		MidStrongWindowUS:  midStrong,
		LastReplyUS:        arrivals[len(arrivals)-1],
		SpanUS:             arrivals[len(arrivals)-1] - arrivals[0],
		PeakAmplitude:      strongestSignal,
	}
}

func assertFloatBits(t *testing.T, name string, got, want float64) {
	t.Helper()
	if math.Float64bits(got) != math.Float64bits(want) {
		t.Fatalf("%s=%0.17g want %0.17g", name, got, want)
	}
}

func assertOptionalFloatBits(t *testing.T, name string, got, want *float64) {
	t.Helper()
	if (got == nil) != (want == nil) {
		t.Fatalf("%s nil=%v want nil=%v", name, got == nil, want == nil)
	}
	if got != nil {
		assertFloatBits(t, name, *got, *want)
	}
}

func assertBurstSummary(t *testing.T, got, want burst.BurstSummary) {
	t.Helper()
	assertFloatBits(t, "centroid", got.CentroidUS, want.CentroidUS)
	assertOptionalFloatBits(t, "signal", got.SignalDBFS, want.SignalDBFS)
	if got.NReplies != want.NReplies {
		t.Fatalf("reply count=%d want %d", got.NReplies, want.NReplies)
	}
	assertFloatBits(t, "simple", got.SimpleCentroidUS, want.SimpleCentroidUS)
	assertOptionalFloatBits(t, "weighted", got.WeightedCentroidUS, want.WeightedCentroidUS)
	assertFloatBits(t, "delta", got.CentroidDeltaUS, want.CentroidDeltaUS)
	assertFloatBits(t, "first", got.FirstReplyUS, want.FirstReplyUS)
	assertOptionalFloatBits(t, "strongest", got.StrongestReplyUS, want.StrongestReplyUS)
	assertOptionalFloatBits(t, "mid strong", got.MidStrongWindowUS, want.MidStrongWindowUS)
	assertFloatBits(t, "last", got.LastReplyUS, want.LastReplyUS)
	assertFloatBits(t, "span", got.SpanUS, want.SpanUS)
	assertOptionalFloatBits(t, "peak", got.PeakAmplitude, want.PeakAmplitude)
}

func TestSummarizeMatchesLegacyAlgorithms(t *testing.T) {
	cases := [][]burst.Reply{
		nil,
		{{ArrivalUS: 100}},
		{{ArrivalUS: 100, HasSignal: true, SignalDBFS: -20}},
		{{ArrivalUS: 100}, {ArrivalUS: 200}, {ArrivalUS: 300}},
		{{ArrivalUS: 100, HasSignal: true, SignalDBFS: -20}, {ArrivalUS: 200}},
		{{ArrivalUS: 300, HasSignal: true, SignalDBFS: -12}, {ArrivalUS: 100, HasSignal: true, SignalDBFS: -12}},
		{{ArrivalUS: 0, HasSignal: true, SignalDBFS: -10}, {ArrivalUS: 10, HasSignal: true, SignalDBFS: -16}, {ArrivalUS: 20, HasSignal: true, SignalDBFS: -16.000001}},
		{{ArrivalUS: 10, HasSignal: true, SignalDBFS: -10_000}, {ArrivalUS: 20, HasSignal: true, SignalDBFS: -10_000}},
	}
	random := rand.New(rand.NewSource(47))
	for sample := 0; sample < 500; sample++ {
		replies := make([]burst.Reply, random.Intn(65))
		for i := range replies {
			replies[i] = burst.Reply{
				ArrivalUS:  random.Float64()*1e9 - 5e8,
				SignalDBFS: random.Float64()*80 - 80,
				HasSignal:  random.Intn(3) != 0,
			}
		}
		cases = append(cases, replies)
	}
	for i, replies := range cases {
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			assertBurstSummary(t, burst.Summarize(replies), legacyBurstSummary(replies))
		})
	}
}

func TestBuilderDiagnosticCaptureModePreservesCanonicalFields(t *testing.T) {
	signal := -20.0
	detailed := burst.NewBuilderWithDiagnostics(7, true)
	compact := burst.NewBuilderWithDiagnostics(7, false)
	for _, builder := range []*burst.Builder{detailed, compact} {
		builder.OnEvent(100, 0xABCDEF, &signal, 1000)
		builder.OnEvent(200, 0xABCDEF, nil, 1000)
	}
	detailedFired := detailed.ExpireThrough(1201)[0]
	compactFired := compact.ExpireThrough(1201)[0]
	assertFloatBits(t, "centroid", compactFired.CentroidUS, detailedFired.CentroidUS)
	assertOptionalFloatBits(t, "signal", compactFired.SignalDBFS, detailedFired.SignalDBFS)
	if compactFired.NReplies != detailedFired.NReplies {
		t.Fatalf("reply count=%d want %d", compactFired.NReplies, detailedFired.NReplies)
	}
	if detailedFired.WeightedCentroidUS == nil {
		t.Fatal("detailed burst omitted weighted centroid")
	}
	if compactFired.WeightedCentroidUS != nil || compactFired.StrongestReplyUS != nil || compactFired.PeakAmplitude != nil {
		t.Fatal("compact burst retained alternate diagnostics")
	}
}

var benchmarkSummary burst.BurstSummary

func BenchmarkSummarize(b *testing.B) {
	for _, count := range []int{1, 4, 32, 256} {
		replies := make([]burst.Reply, count)
		for i := range replies {
			replies[i] = burst.Reply{
				ArrivalUS:  float64(i * 100),
				SignalDBFS: -10 - float64(i%20),
				HasSignal:  i%3 != 0,
			}
		}
		b.Run(strconv.Itoa(count), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				benchmarkSummary = burst.Summarize(replies)
			}
		})
	}
}
