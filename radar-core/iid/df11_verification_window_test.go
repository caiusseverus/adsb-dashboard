package iid

import (
	"math"
	"math/rand"
	"sort"
	"strconv"
	"testing"
)

type df11VerificationOracleResult struct {
	baseScore       float64
	candidateScore  float64
	baseSpread      float64
	candidateSpread float64
	baseOnTime      int
	candidateOnTime int
	state           DF11VerificationState
	confidence      string
	reason          string
}

func df11VerificationOracle(observations []df11VerificationObservation) df11VerificationOracleResult {
	result := df11VerificationOracleResult{
		state:      DF11VerificationInsufficient,
		confidence: "low",
		reason:     "insufficient_same_event_df11_samples",
	}
	if len(observations) == 0 {
		return result
	}
	baseAbs := make([]float64, len(observations))
	candidateAbs := make([]float64, len(observations))
	var baseSin, baseCos, candidateSin, candidateCos float64
	for i, obs := range observations {
		baseAbs[i] = math.Abs(obs.BaseResidualDeg)
		candidateAbs[i] = math.Abs(obs.CandidateResidualDeg)
		if baseAbs[i] <= 6 {
			result.baseOnTime++
		}
		if candidateAbs[i] <= 6 {
			result.candidateOnTime++
		}
		baseRad := obs.BaseResidualDeg * math.Pi / 180
		candidateRad := obs.CandidateResidualDeg * math.Pi / 180
		baseSin += math.Sin(baseRad)
		baseCos += math.Cos(baseRad)
		candidateSin += math.Sin(candidateRad)
		candidateCos += math.Cos(candidateRad)
	}
	sort.Float64s(baseAbs)
	sort.Float64s(candidateAbs)
	percentile := func(values []float64, q float64) float64 {
		if len(values) == 1 {
			return values[0]
		}
		position := q * float64(len(values)-1)
		lower := int(math.Floor(position))
		upper := int(math.Ceil(position))
		fraction := position - float64(lower)
		return values[lower] + (values[upper]-values[lower])*fraction
	}
	spread := func(sumSin, sumCos float64) float64 {
		r := math.Sqrt(sumSin*sumSin+sumCos*sumCos) / float64(len(observations))
		if r <= 0 {
			return 180
		}
		if r > 1 {
			r = 1
		}
		return math.Sqrt(-2*math.Log(r)) * 180 / math.Pi
	}
	result.baseSpread = spread(baseSin, baseCos)
	result.candidateSpread = spread(candidateSin, candidateCos)
	result.baseScore = percentile(baseAbs, 0.50) + percentile(baseAbs, 0.95) + result.baseSpread
	result.candidateScore = percentile(candidateAbs, 0.50) + percentile(candidateAbs, 0.95) + result.candidateSpread
	switch {
	case len(observations) >= 100:
		result.confidence = "high"
	case len(observations) >= 30:
		result.confidence = "medium"
	}
	if len(observations) < 30 {
		return result
	}
	result.reason = "ok"
	switch delta := result.candidateScore - result.baseScore; {
	case delta < -1:
		result.state = DF11VerificationRefinedBetter
	case delta > 1:
		result.state = DF11VerificationRefinedWorse
	default:
		result.state = DF11VerificationTie
	}
	return result
}

func df11WindowObservations(window *df11VerificationWindow) []df11VerificationObservation {
	observations := make([]df11VerificationObservation, 0, window.count)
	window.forEach(func(obs df11VerificationObservation) {
		observations = append(observations, obs)
	})
	return observations
}

func TestDF11VerificationIncrementalSummaryMatchesIndependentOracle(t *testing.T) {
	random := rand.New(rand.NewSource(42))
	for _, count := range []int{1, 2, 29, 30, 99, 100, 333} {
		s := NewSyncState(7, 4, 0, 0, 1)
		for i := 0; i < count; i++ {
			obs := df11VerificationObservation{
				EpochUS:              float64(i+1) * 1000,
				ICAO:                 uint32(0xA00000 + i%23),
				BaseResidualDeg:      random.Float64()*80 - 40,
				CandidateResidualDeg: random.Float64()*40 - 20,
			}
			if !s.df11VerificationHistory.append(obs) {
				t.Fatalf("unexpected capacity rejection at count %d", count)
			}
			s.df11VerificationLastEpochUS = obs.EpochUS
		}
		s.df11VerificationSummaryDirty = true
		s.refreshDF11VerificationSummaryLocked()
		want := df11VerificationOracle(df11WindowObservations(&s.df11VerificationHistory))
		assertClose := func(name string, got, expected float64) {
			t.Helper()
			if math.Abs(got-expected) > 1e-10 {
				t.Fatalf("%s=%0.12f want %0.12f", name, got, expected)
			}
		}
		assertClose("base score", s.DF11VerificationBaseAlignmentScore, want.baseScore)
		assertClose("candidate score", s.DF11VerificationCandidateAlignmentScore, want.candidateScore)
		assertClose("base spread", s.DF11VerificationBaseResidualSpreadDeg, want.baseSpread)
		assertClose("candidate spread", s.DF11VerificationCandidateResidualSpreadDeg, want.candidateSpread)
		if s.DF11VerificationBaseOnTimeCount != want.baseOnTime ||
			s.DF11VerificationCandidateOnTimeCount != want.candidateOnTime {
			t.Fatalf("on-time counts=(%d,%d) want (%d,%d)",
				s.DF11VerificationBaseOnTimeCount,
				s.DF11VerificationCandidateOnTimeCount,
				want.baseOnTime,
				want.candidateOnTime,
			)
		}
		if s.DF11VerificationState != want.state ||
			s.DF11VerificationConfidence != want.confidence ||
			s.DF11VerificationReason != want.reason {
			t.Fatalf("classification=(%q,%q,%q) want (%q,%q,%q)",
				s.DF11VerificationState,
				s.DF11VerificationConfidence,
				s.DF11VerificationReason,
				want.state,
				want.confidence,
				want.reason,
			)
		}
	}
}

func TestDF11VerificationWindowRetentionBoundaryAndWrap(t *testing.T) {
	var window df11VerificationWindow
	first := df11VerificationObservation{EpochUS: 1, ICAO: 1, BaseResidualDeg: 6, CandidateResidualDeg: 7}
	if !window.append(first) {
		t.Fatal("first append rejected")
	}
	for i := 1; i < df11VerificationMaxSamples; i++ {
		if !window.append(df11VerificationObservation{
			EpochUS:              float64(i + 1),
			ICAO:                 uint32(i%16 + 2),
			BaseResidualDeg:      float64(i % 13),
			CandidateResidualDeg: float64(i % 17),
		}) {
			t.Fatalf("append %d rejected", i)
		}
	}
	window.expireBefore(2)
	if window.count != df11VerificationMaxSamples-1 {
		t.Fatalf("count after expiry=%d", window.count)
	}
	if !window.append(df11VerificationObservation{EpochUS: 2000, ICAO: 99}) {
		t.Fatal("wrap append rejected")
	}
	oldest, ok := window.oldest()
	if !ok || oldest.EpochUS != 2 {
		t.Fatalf("oldest=%+v ok=%v want epoch 2", oldest, ok)
	}
	window.expireBefore(2)
	if window.count != df11VerificationMaxSamples {
		t.Fatalf("exact boundary should be retained, count=%d", window.count)
	}
	window.expireBefore(2.000001)
	oldest, ok = window.oldest()
	if !ok || oldest.EpochUS != 3 {
		t.Fatalf("oldest after epsilon expiry=%+v ok=%v want epoch 3", oldest, ok)
	}
}

func TestDF11VerificationWindowGlobalCapacityBound(t *testing.T) {
	var window df11VerificationWindow
	for i := 0; i < df11VerificationMaxSamples; i++ {
		if !window.append(df11VerificationObservation{EpochUS: float64(i), ICAO: uint32(i)}) {
			t.Fatalf("append %d rejected before global capacity", i)
		}
	}
	if window.append(df11VerificationObservation{EpochUS: df11VerificationMaxSamples, ICAO: 0xFFFFFF}) {
		t.Fatal("append beyond global capacity succeeded")
	}
	if window.count != df11VerificationMaxSamples {
		t.Fatalf("count=%d want %d", window.count, df11VerificationMaxSamples)
	}
}

func TestDF11VerificationAggregateRebuildMatchesOracleAfterChurn(t *testing.T) {
	s := NewSyncState(6, 4, 0, 0, 1)
	for i := 0; i < 10_000; i++ {
		if s.df11VerificationHistory.count == df11VerificationMaxSamples {
			s.df11VerificationHistory.removeOldest()
		}
		obs := df11VerificationObservation{
			EpochUS:              float64(i),
			ICAO:                 uint32(i % 128),
			BaseResidualDeg:      float64(i%71) - 35,
			CandidateResidualDeg: float64(i%43) - 21,
		}
		if !s.df11VerificationHistory.append(obs) {
			t.Fatalf("append %d rejected", i)
		}
		s.df11VerificationLastEpochUS = obs.EpochUS
	}
	s.df11VerificationSummaryDirty = true
	s.refreshDF11VerificationSummaryLocked()
	want := df11VerificationOracle(df11WindowObservations(&s.df11VerificationHistory))
	if math.Abs(s.DF11VerificationBaseAlignmentScore-want.baseScore) > 1e-10 ||
		math.Abs(s.DF11VerificationCandidateAlignmentScore-want.candidateScore) > 1e-10 ||
		s.DF11VerificationBaseOnTimeCount != want.baseOnTime ||
		s.DF11VerificationCandidateOnTimeCount != want.candidateOnTime {
		t.Fatalf("churn summary does not match oracle")
	}
}

func TestDF11VerificationCapacityIsFailClosedAndRecovers(t *testing.T) {
	s := NewSyncState(4, 4, 0, 0, 1)
	s.CandidateDeltaS = 0.01
	s.CandidateEffectivePeriodS = 4.01
	for i := 0; i <= df11VerificationMaxSamplesPerICAO; i++ {
		epochUS := float64(i+1) * 1000
		s.ObserveDF11VerificationSameEvent(epochUS, 0xABCDEF, s.predictBearingAt(epochUS, s.CandidateEffectivePeriodS*1e6))
	}
	if s.df11VerificationHistory.count != df11VerificationMaxSamplesPerICAO {
		t.Fatalf("retained=%d want per-ICAO cap %d", s.df11VerificationHistory.count, df11VerificationMaxSamplesPerICAO)
	}
	if s.DF11VerificationState != DF11VerificationUnavailable ||
		s.DF11VerificationReason != "verification_window_capacity_exceeded" {
		t.Fatalf("capacity state=(%q,%q)", s.DF11VerificationState, s.DF11VerificationReason)
	}
	recoveryEpochUS := s.df11VerificationLastCapacityHitEpochUS + df11VerificationWindowS*1e6 + 1
	s.ObserveDF11VerificationSameEvent(
		recoveryEpochUS,
		0xABCDEF,
		s.predictBearingAt(recoveryEpochUS, s.CandidateEffectivePeriodS*1e6),
	)
	if s.df11VerificationHistory.count != 1 {
		t.Fatalf("retained after recovery=%d want 1", s.df11VerificationHistory.count)
	}
	if s.DF11VerificationState != DF11VerificationInsufficient {
		t.Fatalf("state after recovery=%q want insufficient", s.DF11VerificationState)
	}
}

func TestDF11VerificationSummaryCadenceAndThresholdBoundary(t *testing.T) {
	s := NewSyncState(9, 4, 0, 0, 1)
	s.CandidateDeltaS = 0.01
	s.CandidateEffectivePeriodS = 4.01
	for i := 0; i < 29; i++ {
		epochUS := 1_000_000.0 + float64(i)
		s.ObserveDF11VerificationSameEvent(epochUS, uint32(0x100000+i), s.predictBearingAt(epochUS, s.CandidateEffectivePeriodS*1e6))
	}
	if !s.df11VerificationSummaryDirty {
		t.Fatal("sub-cadence observations should leave a dirty cached summary")
	}
	epochUS := 1_000_029.0
	s.ObserveDF11VerificationSameEvent(epochUS, 0x200000, s.predictBearingAt(epochUS, s.CandidateEffectivePeriodS*1e6))
	if s.df11VerificationSummaryDirty {
		t.Fatal("30-sample authority threshold must force an exact summary")
	}
	if s.DF11VerificationSampleCount != 30 ||
		s.DF11VerificationState != DF11VerificationTie ||
		s.DF11VerificationReason != "ok" {
		t.Fatalf("threshold result count=%d state=%q reason=%q",
			s.DF11VerificationSampleCount,
			s.DF11VerificationState,
			s.DF11VerificationReason,
		)
	}
}

func TestDF11VerificationRejectsNonMonotonicEpochFailClosed(t *testing.T) {
	s := NewSyncState(2, 4, 0, 0, 1)
	s.CandidateDeltaS = 0.01
	s.CandidateEffectivePeriodS = 4.01
	s.ObserveDF11VerificationSameEvent(2_000_000, 1, 0)
	s.ObserveDF11VerificationSameEvent(1_999_999, 1, 0)
	if s.DF11VerificationState != DF11VerificationUnavailable ||
		s.DF11VerificationReason != "non_monotonic_df11_epoch" {
		t.Fatalf("non-monotonic state=(%q,%q)", s.DF11VerificationState, s.DF11VerificationReason)
	}
	if s.df11VerificationHistory.count != 1 {
		t.Fatalf("non-monotonic observation was retained, count=%d", s.df11VerificationHistory.count)
	}
}

func TestSetDF11VerificationResultOverridesPendingCadencedSummary(t *testing.T) {
	s := NewSyncState(2, 4, 0, 0, 1)
	s.CandidateDeltaS = 0.01
	s.CandidateEffectivePeriodS = 4.01
	s.ObserveDF11VerificationSameEvent(1_000_000, 1, 0)
	s.ObserveDF11VerificationSameEvent(1_000_001, 2, 0)
	if !s.df11VerificationSummaryDirty {
		t.Fatal("expected pending cadenced summary")
	}
	s.SetDF11VerificationResult(DF11VerificationUnavailable, "missing_df_base_period", "low", 0, 0, 0)
	s.reconcileRefinedStateMachineLocked()
	if s.DF11VerificationState != DF11VerificationUnavailable ||
		s.DF11VerificationReason != "missing_df_base_period" {
		t.Fatalf("explicit result was overwritten: (%q,%q)", s.DF11VerificationState, s.DF11VerificationReason)
	}
}

func BenchmarkDF11VerificationWindowAppendEvict(b *testing.B) {
	var window df11VerificationWindow
	for i := 0; i < df11VerificationMaxSamples; i++ {
		window.append(df11VerificationObservation{EpochUS: float64(i), ICAO: uint32(i)})
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		window.removeOldest()
		window.append(df11VerificationObservation{EpochUS: float64(i + df11VerificationMaxSamples), ICAO: uint32(i + df11VerificationMaxSamples)})
	}
}

func BenchmarkRefreshDF11VerificationSummary(b *testing.B) {
	for _, count := range []int{30, 100, df11VerificationMaxSamples} {
		b.Run(strconv.Itoa(count), func(b *testing.B) {
			s := NewSyncState(1, 4, 0, 0, 1)
			for i := 0; i < count; i++ {
				obs := df11VerificationObservation{
					EpochUS:              float64(i),
					ICAO:                 uint32(i % 513),
					BaseResidualDeg:      float64(i%71) - 35,
					CandidateResidualDeg: float64(i%43) - 21,
				}
				s.df11VerificationHistory.append(obs)
				s.df11VerificationLastEpochUS = obs.EpochUS
			}
			s.df11VerificationSummaryDirty = true
			s.refreshDF11VerificationSummaryLocked()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				s.df11VerificationSummaryDirty = true
				s.refreshDF11VerificationSummaryLocked()
			}
		})
	}
}
