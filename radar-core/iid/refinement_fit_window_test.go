package iid

import (
	"math"
	"sort"
	"sync"
	"testing"
)

type refinementWindowOracle struct {
	observations []residualObservation
}

func (o *refinementWindowOracle) append(obs residualObservation) {
	o.observations = append(o.observations, obs)
	sort.SliceStable(o.observations, func(i, j int) bool {
		return o.observations[i].EpochUS < o.observations[j].EpochUS
	})

	if obs.ICAO != 0 {
		count := 0
		for _, retained := range o.observations {
			if retained.ICAO == obs.ICAO {
				count++
			}
		}
		if count > refinementPerICAOCap {
			for i, retained := range o.observations {
				if retained.ICAO == obs.ICAO {
					o.observations = append(o.observations[:i], o.observations[i+1:]...)
					break
				}
			}
		}
	}

	newestEpochUS := o.observations[len(o.observations)-1].EpochUS
	cutoffUS := newestEpochUS - refinementFitWindowS*1e6
	retained := o.observations[:0]
	for _, candidate := range o.observations {
		if candidate.EpochUS >= cutoffUS {
			retained = append(retained, candidate)
		}
	}
	o.observations = retained
	if len(o.observations) > refinementGlobalCap {
		o.observations = o.observations[len(o.observations)-refinementGlobalCap:]
	}
}

func (o *refinementWindowOracle) distribution() (spanS float64, counts map[uint32]int, hardInliers int) {
	counts = make(map[uint32]int)
	if len(o.observations) > 0 {
		spanS = (o.observations[len(o.observations)-1].EpochUS - o.observations[0].EpochUS) / 1e6
	}
	for _, obs := range o.observations {
		if obs.ICAO != 0 {
			counts[obs.ICAO]++
		}
		if !obs.Soft {
			hardInliers++
		}
	}
	return spanS, counts, hardInliers
}

func oracleResidualSlope(obs []residualObservation) (float64, bool, string) {
	valid := make([]residualObservation, 0, len(obs))
	for _, candidate := range obs {
		if candidate.EpochUS <= 0 || math.IsNaN(candidate.EpochUS) || math.IsInf(candidate.EpochUS, 0) {
			continue
		}
		if math.IsNaN(candidate.ResidualDeg) || math.IsInf(candidate.ResidualDeg, 0) {
			continue
		}
		if candidate.Weight <= 0 || math.IsNaN(candidate.Weight) || math.IsInf(candidate.Weight, 0) {
			continue
		}
		valid = append(valid, candidate)
	}
	if len(valid) < residualFitMinObs {
		return 0, false, "insufficient_history"
	}
	sort.SliceStable(valid, func(i, j int) bool { return valid[i].EpochUS < valid[j].EpochUS })
	t0US := valid[0].EpochUS
	if (valid[len(valid)-1].EpochUS-t0US)/1e6 < residualFitMinSpanS {
		return 0, false, "insufficient_fit_span"
	}

	unwrapped := make([]float64, len(valid))
	unwrapped[0] = valid[0].ResidualDeg
	for i := 1; i < len(valid); i++ {
		value := valid[i].ResidualDeg
		for value-unwrapped[i-1] > 180 {
			value -= 360
		}
		for value-unwrapped[i-1] < -180 {
			value += 360
		}
		unwrapped[i] = value
	}

	var sumW, sumT, sumY float64
	for i, candidate := range valid {
		tS := (candidate.EpochUS - t0US) / 1e6
		sumW += candidate.Weight
		sumT += candidate.Weight * tS
		sumY += candidate.Weight * unwrapped[i]
	}
	if sumW <= 0 {
		return 0, false, "fit_degenerate"
	}
	meanT := sumT / sumW
	meanY := sumY / sumW
	var numerator, denominator float64
	for i, candidate := range valid {
		tS := (candidate.EpochUS - t0US) / 1e6
		deltaT := tS - meanT
		numerator += candidate.Weight * deltaT * (unwrapped[i] - meanY)
		denominator += candidate.Weight * deltaT * deltaT
	}
	if denominator <= 0 || math.IsNaN(denominator) || math.IsInf(denominator, 0) {
		return 0, false, "fit_degenerate"
	}
	slope := numerator / denominator
	if math.IsNaN(slope) || math.IsInf(slope, 0) {
		return 0, false, "fit_invalid"
	}
	return slope, true, ""
}

func assertRefinementWindowMatchesOracle(t *testing.T, state *SyncState, oracle *refinementWindowOracle) {
	t.Helper()
	if len(state.residualHistory) != len(oracle.observations) {
		t.Fatalf("retained length=%d, oracle=%d", len(state.residualHistory), len(oracle.observations))
	}
	for i := range oracle.observations {
		got := state.residualHistory[i]
		want := oracle.observations[i]
		if got != want {
			t.Fatalf("retained[%d]=%+v, oracle=%+v", i, got, want)
		}
	}

	spanS, counts, hardInliers := oracle.distribution()
	if state.FitObservationCount != len(oracle.observations) {
		t.Fatalf("FitObservationCount=%d, oracle=%d", state.FitObservationCount, len(oracle.observations))
	}
	if state.FitSpanS != spanS {
		t.Fatalf("FitSpanS=%v, oracle=%v", state.FitSpanS, spanS)
	}
	if state.FitICAOCount != len(counts) {
		t.Fatalf("FitICAOCount=%d, oracle=%d", state.FitICAOCount, len(counts))
	}
	if state.residualHardInlierCount != hardInliers {
		t.Fatalf("hard inliers=%d, oracle=%d", state.residualHardInlierCount, hardInliers)
	}
	state.computeFitInlierRatio()
	eligible := len(oracle.observations) + state.FitRejectedObservations
	wantRatio := -1.0
	if eligible > 0 {
		wantRatio = float64(hardInliers) / float64(eligible)
	}
	if state.FitInlierRatio != wantRatio {
		t.Fatalf("FitInlierRatio=%v, oracle=%v", state.FitInlierRatio, wantRatio)
	}
	if len(state.residualPerICAO) != len(counts) {
		t.Fatalf("per-ICAO keys=%d, oracle=%d", len(state.residualPerICAO), len(counts))
	}
	per := make([]int, 0, len(counts))
	wantFrequency := [refinementPerICAOCap + 2]int{}
	for icao, want := range counts {
		if got := state.residualPerICAO[icao]; got != want {
			t.Fatalf("ICAO %06X count=%d, oracle=%d", icao, got, want)
		}
		per = append(per, want)
		wantFrequency[want]++
	}
	if state.residualCountFrequency != wantFrequency {
		t.Fatalf("count frequency=%v, oracle=%v", state.residualCountFrequency, wantFrequency)
	}
	if len(per) == 0 {
		if state.FitPerICAOMin != 0 || state.FitPerICAOMedian != 0 || state.FitPerICAOMax != 0 {
			t.Fatalf("empty distribution=(%d, %v, %d)", state.FitPerICAOMin, state.FitPerICAOMedian, state.FitPerICAOMax)
		}
		return
	}
	sort.Ints(per)
	wantMedian := float64(per[len(per)/2])
	if len(per)%2 == 0 {
		wantMedian = float64(per[len(per)/2-1]+per[len(per)/2]) / 2
	}
	if state.FitPerICAOMin != per[0] || state.FitPerICAOMedian != wantMedian || state.FitPerICAOMax != per[len(per)-1] {
		t.Fatalf(
			"distribution=(%d, %v, %d), oracle=(%d, %v, %d)",
			state.FitPerICAOMin,
			state.FitPerICAOMedian,
			state.FitPerICAOMax,
			per[0],
			wantMedian,
			per[len(per)-1],
		)
	}
}

func TestRefinementWindowIncrementalAccountingMatchesOracle(t *testing.T) {
	state := NewSyncState(3, 4, 0, 0, 1)
	state.FitRejectedObservations = 3
	oracle := &refinementWindowOracle{}
	epochs := []float64{
		1_000_000, 3_000_000, 3_000_000, 2_000_000, 121_000_000,
		121_000_001, 241_000_001, 181_000_000, 242_000_002,
	}
	for i, epochUS := range epochs {
		obs := residualObservation{
			EpochUS:     epochUS,
			ResidualDeg: float64((i%5)*12 - 24),
			ICAO:        uint32(0xAA + i%3),
			Dominant:    true,
			Soft:        i%3 == 0,
			Weight:      1,
		}
		if obs.Soft {
			obs.Weight = residualSoftWeight
		}
		state.appendResidualObservationLocked(
			obs.EpochUS,
			obs.ResidualDeg,
			obs.ICAO,
			obs.Dominant,
			obs.Soft,
			obs.Weight,
			0,
			0,
		)
		oracle.append(obs)
		assertRefinementWindowMatchesOracle(t, state, oracle)
	}
}

func TestRefinementWindowExactEvictionBoundaries(t *testing.T) {
	state := NewSyncState(3, 4, 0, 0, 1)
	oracle := &refinementWindowOracle{}
	appendBoth := func(obs residualObservation) {
		t.Helper()
		state.appendResidualObservationLocked(obs.EpochUS, obs.ResidualDeg, obs.ICAO, true, obs.Soft, obs.Weight, 0, 0)
		oracle.append(obs)
		assertRefinementWindowMatchesOracle(t, state, oracle)
	}

	for i := 0; i < refinementPerICAOCap+1; i++ {
		appendBoth(residualObservation{EpochUS: float64(i+1) * 1e6, ResidualDeg: float64(i), ICAO: 0xAA, Dominant: true, Weight: 1})
	}
	if state.residualHistory[0].EpochUS != 2e6 || state.FitLastEvictionReason != "per_icao_cap" {
		t.Fatalf("per-ICAO eviction retained first=%v reason=%q", state.residualHistory[0].EpochUS, state.FitLastEvictionReason)
	}

	state.resetFitEpochLocked("test")
	oracle.observations = nil
	appendBoth(residualObservation{EpochUS: 1e6, ICAO: 0, Dominant: true, Weight: 1})
	appendBoth(residualObservation{EpochUS: (1 + refinementFitWindowS) * 1e6, ICAO: 0, Dominant: true, Weight: 1})
	if len(state.residualHistory) != 2 {
		t.Fatalf("observation exactly at cutoff was evicted: %d retained", len(state.residualHistory))
	}
	appendBoth(residualObservation{EpochUS: (1+refinementFitWindowS)*1e6 + 1, ICAO: 0, Dominant: true, Weight: 1})
	if state.residualHistory[0].EpochUS == 1e6 || state.FitLastEvictionReason != "window_prune" {
		t.Fatalf("strict window eviction failed: first=%v reason=%q", state.residualHistory[0].EpochUS, state.FitLastEvictionReason)
	}

	state.resetFitEpochLocked("test")
	oracle.observations = nil
	for i := 0; i <= refinementGlobalCap; i++ {
		appendBoth(residualObservation{EpochUS: float64(i + 1), ICAO: 0, Dominant: true, Weight: 1})
	}
	if len(state.residualHistory) != refinementGlobalCap || state.residualHistory[0].EpochUS != 2 {
		t.Fatalf("global eviction len=%d first=%v", len(state.residualHistory), state.residualHistory[0].EpochUS)
	}
	if !state.FitGlobalCapHit || state.FitLastEvictionReason != "global_cap" {
		t.Fatalf("global diagnostics hit=%v reason=%q", state.FitGlobalCapHit, state.FitLastEvictionReason)
	}
}

func TestRefinementFitScratchMatchesIndependentOracle(t *testing.T) {
	state := NewSyncState(3, 4, 0, 0, 1)
	for i := 0; i < 160; i++ {
		epochUS := float64(i+1) * 1e6
		if i == 80 {
			epochUS -= 15e6
		}
		unwrapped := -170 + float64(i)*7.25
		residual := circularDiff(unwrapped, 0)
		soft := i%5 == 0
		weight := 1.0
		if soft {
			weight = residualSoftWeight
		}
		state.appendResidualObservationLocked(epochUS, residual, uint32(0xAA+i%24), true, soft, weight, 0, 0)
		wantSlope, wantOK, wantReason := oracleResidualSlope(state.residualHistory)
		gotSlope, gotOK, gotReason := state.fitResidualSlopeDegPerSLocked()
		if gotOK != wantOK || gotReason != wantReason {
			t.Fatalf("i=%d fit=(%v,%q), oracle=(%v,%q)", i, gotOK, gotReason, wantOK, wantReason)
		}
		if gotOK && math.Abs(gotSlope-wantSlope) > 1e-12 {
			t.Fatalf("i=%d slope=%0.15g, oracle=%0.15g", i, gotSlope, wantSlope)
		}
	}
}

func TestRefinementIncrementalStateClearsAcrossResetAndReacquire(t *testing.T) {
	state := NewSyncState(3, 4, 0, 0, 1)
	for i := 0; i < 32; i++ {
		state.appendResidualObservationLocked(float64(i+1)*1e6, float64(i), uint32(0xAA+i%4), true, i%3 == 0, 1, 0, 0)
	}
	historyCap := cap(state.residualHistory)
	validCap := cap(state.fitValidScratch)
	state.resetFitEpochLocked("test_reset")
	if len(state.residualHistory) != 0 || len(state.residualPerICAO) != 0 || state.residualHardInlierCount != 0 {
		t.Fatalf("reset retained private accounting: history=%d ICAOs=%d inliers=%d", len(state.residualHistory), len(state.residualPerICAO), state.residualHardInlierCount)
	}
	if cap(state.residualHistory) != historyCap || cap(state.fitValidScratch) != validCap {
		t.Fatal("reset discarded reusable refinement capacity")
	}

	for i := 0; i < 16; i++ {
		state.appendResidualObservationLocked(float64(i+1)*1e6, float64(i), uint32(0xBA+i%2), true, false, 1, 0, 0)
	}
	state.reacquireClearSlopeFitHistoryLocked()
	if len(state.residualHistory) != 0 || len(state.residualPerICAO) != 0 || state.residualHardInlierCount != 0 {
		t.Fatalf("reacquire retained private accounting: history=%d ICAOs=%d inliers=%d", len(state.residualHistory), len(state.residualPerICAO), state.residualHardInlierCount)
	}
}

func TestRefinementFitAndAccountingReuseScratch(t *testing.T) {
	state := NewSyncState(3, 4, 0, 0, 1)
	for i := 0; i < refinementGlobalCap; i++ {
		state.appendResidualObservationLocked(float64(i+1)*1e6, circularDiff(float64(i)*2, 0), uint32(0xAA+i%40), true, i%4 == 0, 1, 0, 0)
	}
	state.fitResidualSlopeDegPerSLocked()

	fitAllocs := testing.AllocsPerRun(100, func() {
		if _, ok, _ := state.fitResidualSlopeDegPerSLocked(); !ok {
			panic("fit unexpectedly failed")
		}
	})
	if fitAllocs != 0 {
		t.Fatalf("warm fit allocations=%v, want 0", fitAllocs)
	}

	nextEpochUS := float64(refinementGlobalCap+1) * 1e6
	appendAllocs := testing.AllocsPerRun(100, func() {
		state.appendResidualObservationLocked(nextEpochUS, 1, 0xAA, true, false, 1, 0, 0)
		nextEpochUS += 1e6
	})
	if appendAllocs != 0 {
		t.Fatalf("warm append/accounting allocations=%v, want 0", appendAllocs)
	}
}

func TestRefinementScratchRemainsIIDLockOwned(t *testing.T) {
	state := NewIIDState(3)
	periodS := 4.0
	state.BasePeriodS = &periodS
	state.Sync = NewSyncState(3, periodS, 0, 0, 1)

	var workers sync.WaitGroup
	workers.Add(3)
	go func() {
		defer workers.Done()
		for i := 0; i < 2_000; i++ {
			state.RecordBurstResidualValue(
				float64(i+1)*1e6,
				uint32(0xAA+i%40),
				math.Sin(float64(i)*0.01)*10,
				4,
				0.2,
				true,
			)
		}
	}()
	go func() {
		defer workers.Done()
		for i := 0; i < 2_000; i++ {
			snapshot := state.EmissionSnapshot()
			if snapshot.FitObservationCount < 0 || snapshot.FitObservationCount > refinementGlobalCap {
				panic("snapshot exposed invalid refinement count")
			}
		}
	}()
	go func() {
		defer workers.Done()
		for i := 0; i < 200; i++ {
			state.SetBasePeriod(periodS + float64(i%2)*periodS*basePeriodChangeResetThreshold*2)
		}
	}()
	workers.Wait()
}

func BenchmarkRefinementResidualFitAtCap(b *testing.B) {
	state := NewSyncState(3, 4, 0, 0, 1)
	for i := 0; i < refinementGlobalCap; i++ {
		state.appendResidualObservationLocked(float64(i+1)*1e6, circularDiff(float64(i)*2, 0), uint32(0xAA+i%40), true, i%4 == 0, 1, 0, 0)
	}
	state.fitResidualSlopeDegPerSLocked()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		state.fitResidualSlopeDegPerSLocked()
	}
}

func BenchmarkRefinementResidualAppendAccounting(b *testing.B) {
	state := NewSyncState(3, 4, 0, 0, 1)
	for i := 0; i < refinementGlobalCap; i++ {
		state.appendResidualObservationLocked(float64(i+1)*1e6, 1, uint32(0xAA+i%40), true, false, 1, 0, 0)
	}
	nextEpochUS := float64(refinementGlobalCap+1) * 1e6
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		state.appendResidualObservationLocked(nextEpochUS, 1, uint32(0xAA+i%40), true, false, 1, 0, 0)
		nextEpochUS += 1e6
	}
}

func BenchmarkAddRefinementResidualObservationSteady(b *testing.B) {
	state := NewSyncState(3, 4, 0, 0, 1)
	for i := 0; i < 256; i++ {
		state.AddRefinementResidualObservation(
			float64(i+1)*1e6,
			circularDiff(float64(i)*0.05, 0),
			uint32(0xAA+i%40),
			true,
			4,
			0.2,
			0,
			"go_refiner_active",
		)
	}
	nextEpochUS := 257e6
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		state.AddRefinementResidualObservation(
			nextEpochUS,
			math.Sin(float64(i)*0.01)*10,
			uint32(0xAA+i%40),
			true,
			4,
			0.2,
			0,
			"go_refiner_active",
		)
		nextEpochUS += 1e6
	}
}
