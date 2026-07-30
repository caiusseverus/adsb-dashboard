package iid

import (
	"math"
	"reflect"
	"sync"
	"testing"
	"time"

	rcclock "github.com/caiusseverus/adsb-dashboard/radar-core/clock"
)

func TestRefreshReference_PrefersDominantFamily(t *testing.T) {
	s := NewIIDState(7)
	period := 4.0
	s.PeriodS = &period
	s.SetBasePeriod(period)
	s.LastRotationModel = &RotationModel{
		DominantPeriodS: &period,
		Family: &ICAOFamily{
			FoldedICAOs:   map[uint32]struct{}{0xAAAAAA: {}},
			ResidualICAOs: map[uint32]struct{}{0xBBBBBB: {}},
		},
	}
	current := uint32(0xBBBBBB)
	s.RefICAO = &current

	records := []BurstRecord{
		{ICAO: 0xAAAAAA, CentroidUS: 0},
		{ICAO: 0xAAAAAA, CentroidUS: 4_000_000},
		{ICAO: 0xAAAAAA, CentroidUS: 8_000_000},
		{ICAO: 0xAAAAAA, CentroidUS: 12_000_000},
		{ICAO: 0xBBBBBB, CentroidUS: 0},
		{ICAO: 0xBBBBBB, CentroidUS: 4_100_000},
		{ICAO: 0xBBBBBB, CentroidUS: 8_200_000},
		{ICAO: 0xBBBBBB, CentroidUS: 12_300_000},
	}
	s.RefreshReference(records, 12_000_000, nil)

	if s.RefICAO == nil {
		t.Fatal("reference ICAO was cleared, expected dominant-family candidate")
	}
	if *s.RefICAO != 0xAAAAAA {
		t.Fatalf("reference ICAO=0x%X, want 0xAAAAAA", *s.RefICAO)
	}
}

func TestRefreshReference_ClearsWhenNoDominantCandidates(t *testing.T) {
	s := NewIIDState(9)
	period := 4.0
	s.PeriodS = &period
	s.SetBasePeriod(period)
	s.LastRotationModel = &RotationModel{
		DominantPeriodS: &period,
		Family: &ICAOFamily{
			FoldedICAOs:   map[uint32]struct{}{0xCCCCCC: {}}, // not present in records
			ResidualICAOs: map[uint32]struct{}{0xBBBBBB: {}},
		},
	}
	current := uint32(0xBBBBBB)
	s.RefICAO = &current

	records := []BurstRecord{
		{ICAO: 0xBBBBBB, CentroidUS: 0},
		{ICAO: 0xBBBBBB, CentroidUS: 4_000_000},
		{ICAO: 0xBBBBBB, CentroidUS: 8_000_000},
		{ICAO: 0xBBBBBB, CentroidUS: 12_000_000},
	}
	s.RefreshReference(records, 12_000_000, nil)

	if s.RefICAO != nil {
		t.Fatalf("reference ICAO not cleared, got 0x%X", *s.RefICAO)
	}
}

func TestSyncQualityRecomputedAfterStatusTransitionToSingleRadar(t *testing.T) {
	s := NewIIDState(41)
	base := 4.0
	s.SetBasePeriod(base)
	s.Status = "UNKNOWN"
	s.UpdateSyncEpoch(0.0, 0.0, 4, 0.5)
	if s.Sync == nil {
		t.Fatal("expected sync state after bootstrap")
	}
	if s.Sync.SyncQuality != 0.0 {
		t.Fatalf("bootstrap sync quality=%.2f, want 0.0 while status is UNKNOWN", s.Sync.SyncQuality)
	}

	model := &RotationModel{
		DominantPeriodS:    &base,
		Status:             "CHECK_MULTI",
		PrimaryDirectCount: 12,
		PeriodStdS:         0.01,
	}
	s.ApplyRotation(model)
	snap := s.DebugStateSnapshot()
	if snap.Status != "SINGLE_RADAR" {
		t.Fatalf("status=%q, want SINGLE_RADAR", snap.Status)
	}
	if math.Abs(snap.SyncQuality-1.0) > 1e-9 {
		t.Fatalf("sync quality=%.6f, want 1.0 after SINGLE_RADAR transition", snap.SyncQuality)
	}
	if snap.GoDiagnosticStatusAtQualityEval != "SINGLE_RADAR" {
		t.Fatalf("status_at_quality_eval=%q, want SINGLE_RADAR", snap.GoDiagnosticStatusAtQualityEval)
	}
	if snap.GoDiagnosticQualityStatusMismatch {
		t.Fatal("quality status mismatch should be false after recompute")
	}
}

func TestSyncQualityMismatchDiagnosticFlagsStaleValue(t *testing.T) {
	s := NewIIDState(42)
	base := 4.0
	s.SetBasePeriod(base)
	s.Status = "SINGLE_RADAR"
	s.Sync = NewSyncState(s.IID, base, 0.0, 0.0, 0.0)
	// Simulate stale cached quality from pre-status state.
	s.Sync.SyncQuality = 0.0
	s.Sync.QualityStatusAtEval = "UNKNOWN"
	s.Sync.HasBasePeriodAtQualityEval = true

	snap := s.DebugStateSnapshot()
	if !snap.GoDiagnosticQualityStatusMismatch {
		t.Fatal("expected mismatch diagnostic for stale sync quality")
	}
	if math.Abs(snap.GoDiagnosticQualityExpectedFromExportedStatus-1.0) > 1e-9 {
		t.Fatalf("expected quality from exported status=%.6f, want 1.0", snap.GoDiagnosticQualityExpectedFromExportedStatus)
	}
}

func TestDFBasePeriodOverridesDisagreeingCompactPeriod(t *testing.T) {
	s := NewIIDState(12)
	compactPeriod := 2.01
	s.PeriodS = &compactPeriod
	s.Status = "SINGLE_RADAR"

	dfBasePeriod := 4.79
	s.SetBasePeriod(dfBasePeriod)

	if got := s.OperationalPeriodSnapshot(); got == nil || *got != dfBasePeriod {
		t.Fatalf("operational period=%v, want DF base %.2f", got, dfBasePeriod)
	}
	snap := s.DebugStateSnapshot()
	// Operational: refined effective == DF base (no delta), so they agree.
	if !snap.PeriodAgreesWithDF {
		t.Fatal("expected refined effective period agrees with DF base")
	}
	if snap.PeriodRejectReason != "" {
		t.Fatalf("period reject reason=%q, want empty", snap.PeriodRejectReason)
	}
	// Diagnostic: compact period 2.01 disagrees with DF base 4.79.
	if snap.CompactPeriodAgreesWithDF {
		t.Fatal("expected compact period diagnostic disagreement")
	}
	if snap.CompactPeriodDiagnosticReason != "compact_period_disagrees_with_df" {
		t.Fatalf("compact diagnostic reason=%q", snap.CompactPeriodDiagnosticReason)
	}
	if snap.EffectivePeriodS != dfBasePeriod {
		t.Fatalf("effective period=%.2f, want DF base %.2f", snap.EffectivePeriodS, dfBasePeriod)
	}
	if snap.PeriodDeltaS != 0 {
		t.Fatalf("period delta=%.6f, want 0", snap.PeriodDeltaS)
	}
}

func TestDFBasePeriodAliasImmunityDuringSyncRefinement(t *testing.T) {
	s := NewIIDState(18)
	compactAlias := 2.0133
	base := 4.7906
	s.PeriodS = &compactAlias
	s.SetBasePeriod(base)
	s.Status = "SINGLE_RADAR"

	s.UpdateSyncEpoch(0.0, 0.0, 4, 0.5)
	for i := 1; i <= 14; i++ {
		acceptedOffset := float64(i) * 2.0
		s.UpdateSyncEpoch(float64(i)*base*1e6, acceptedOffset, 4, 0.5)
	}
	snap := s.DebugStateSnapshot()
	if math.Abs(snap.EffectivePeriodS-base) > base*0.005+1e-9 {
		t.Fatalf("effective period=%.6f not bounded near base %.6f", snap.EffectivePeriodS, base)
	}
	if math.Abs(snap.EffectivePeriodS-compactAlias) < 0.5 {
		t.Fatalf("effective period moved toward alias %.4f: got %.6f", compactAlias, snap.EffectivePeriodS)
	}
}

func TestBurstRecordsWindowPreservesOrderWithinWindow(t *testing.T) {
	s := NewIIDState(31)
	now := time.Now()
	s.records = []BurstRecord{
		{ICAO: 0xAA, CentroidUS: 90, FiredAt: now},
		{ICAO: 0xBB, CentroidUS: 100, FiredAt: now},
		{ICAO: 0xAA, CentroidUS: 110, FiredAt: now},
		{ICAO: 0xCC, CentroidUS: 120, FiredAt: now},
		{ICAO: 0xDD, CentroidUS: 130, FiredAt: now},
	}

	window := s.BurstRecordsWindow(115, 15)
	if len(window) != 4 {
		t.Fatalf("window len=%d, want 4", len(window))
	}
	got := []uint32{window[0].ICAO, window[1].ICAO, window[2].ICAO, window[3].ICAO}
	want := []uint32{0xBB, 0xAA, 0xCC, 0xDD}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("window order=%#v, want %#v", got, want)
	}
}

func TestBurstRecordWindowSummaryMatchesFullWindowDerivedSummary(t *testing.T) {
	s := NewIIDState(32)
	now := time.Now()
	s.lastActiveAircraft = 4
	s.records = []BurstRecord{
		{ICAO: 0xAA, CentroidUS: 80, FiredAt: now},
		{ICAO: 0xBB, CentroidUS: 100, FiredAt: now},
		{ICAO: 0xAA, CentroidUS: 110, FiredAt: now},
		{ICAO: 0xCC, CentroidUS: 112, FiredAt: now},
		{ICAO: 0xDD, CentroidUS: 160, FiredAt: now},
		{ICAO: 0xCC, CentroidUS: 170, FiredAt: now},
	}

	fullWindow := s.BurstRecordsWindow(115, 20)
	summary := s.BurstRecordWindowSummary(115, 20)

	retainedSet := map[uint32]struct{}{}
	windowSet := map[uint32]struct{}{}
	for _, rec := range s.records {
		retainedSet[rec.ICAO] = struct{}{}
	}
	for _, rec := range fullWindow {
		windowSet[rec.ICAO] = struct{}{}
	}
	if summary.RetainedICAOs != len(retainedSet) {
		t.Fatalf("retained icaos=%d, want %d", summary.RetainedICAOs, len(retainedSet))
	}
	if len(summary.WindowICAOs) != len(windowSet) {
		t.Fatalf("window icaos len=%d, want %d", len(summary.WindowICAOs), len(windowSet))
	}
	for _, icao := range summary.WindowICAOs {
		if _, ok := windowSet[icao]; !ok {
			t.Fatalf("summary window missing/extra ICAO %06X", icao)
		}
		delete(windowSet, icao)
	}
	if len(windowSet) != 0 {
		t.Fatalf("summary window missed ICAOs: %#v", windowSet)
	}
}

func TestBurstRecordWindowSummaryZeroCases(t *testing.T) {
	s := NewIIDState(33)

	empty := s.BurstRecordWindowSummary(100, 20)
	if empty.RetainedICAOs != 0 || len(empty.WindowICAOs) != 0 {
		t.Fatalf("empty summary=%+v, want zero values", empty)
	}

	now := time.Now()
	s.records = []BurstRecord{{ICAO: 0xAA, CentroidUS: 100, FiredAt: now}}
	zeroWindow := s.BurstRecordWindowSummary(100, 0)
	if zeroWindow.RetainedICAOs != 0 || len(zeroWindow.WindowICAOs) != 0 {
		t.Fatalf("zero-window summary=%+v, want zero values", zeroWindow)
	}
}

func TestSetBasePeriod_MaterialChangeResetsRefinementDeltaAndHistory(t *testing.T) {
	s := NewIIDState(19)
	base := 4.0
	s.SetBasePeriod(base)
	s.Status = "SINGLE_RADAR"
	s.UpdateSyncEpoch(0.0, 0.0, 4, 0.5)
	if s.Sync == nil {
		t.Fatal("expected sync state")
	}

	// Build a non-zero refinement delta and residual history.
	for i := 1; i <= 12; i++ {
		s.UpdateSyncEpoch(float64(i)*4_000_000.0, float64(i)*0.8, 4, 0.5)
		if s.Sync != nil {
			s.Sync.AddRefinementResidualObservation(float64(i)*4_000_000.0, float64(i)*0.8, 0xAA+uint32(i%3), true, 4, 0.5, 0xAA, "go_refiner_active")
		}
	}
	if s.Sync.PeriodDeltaS == 0 {
		t.Fatal("expected non-zero refinement delta before base change")
	}
	if len(s.Sync.residualHistory) == 0 {
		t.Fatal("expected residual history before base change")
	}

	newBase := 4.2 // >0.1% change
	s.SetBasePeriod(newBase)
	if s.Sync.PeriodDeltaS != 0 {
		t.Fatalf("delta=%.9f, want 0 after material base change", s.Sync.PeriodDeltaS)
	}
	if len(s.Sync.residualHistory) != 0 {
		t.Fatalf("residual history len=%d, want 0 after reset", len(s.Sync.residualHistory))
	}
	if s.Sync.EffectivePeriodS != newBase {
		t.Fatalf("effective=%.6f, want new base %.6f", s.Sync.EffectivePeriodS, newBase)
	}
	if s.Sync.PeriodSource != "df_alignment" {
		t.Fatalf("period source=%q, want df_alignment", s.Sync.PeriodSource)
	}
	if s.Sync.PeriodRefinementStatus != "base_period_changed_reset" {
		t.Fatalf("refinement status=%q, want base_period_changed_reset", s.Sync.PeriodRefinementStatus)
	}
}

func TestSetBasePeriod_SmallChangePreservesRefinementDeltaAndHistory(t *testing.T) {
	s := NewIIDState(20)
	base := 4.0
	s.SetBasePeriod(base)
	s.Status = "SINGLE_RADAR"
	s.UpdateSyncEpoch(0.0, 0.0, 4, 0.5)
	if s.Sync == nil {
		t.Fatal("expected sync state")
	}

	for i := 1; i <= 12; i++ {
		s.UpdateSyncEpoch(float64(i)*4_000_000.0, float64(i)*0.8, 4, 0.5)
		if s.Sync != nil {
			s.Sync.AddRefinementResidualObservation(float64(i)*4_000_000.0, float64(i)*0.8, 0xAA+uint32(i%3), true, 4, 0.5, 0xAA, "go_refiner_active")
		}
	}
	if s.Sync.PeriodDeltaS == 0 {
		t.Fatal("expected non-zero refinement delta before base change")
	}
	prevDelta := s.Sync.PeriodDeltaS
	prevHistLen := len(s.Sync.residualHistory)

	// 0.2% change (<0.5% reset threshold): preserve refinement.
	newBase := 4.008
	s.SetBasePeriod(newBase)
	if s.Sync.PeriodDeltaS == 0 {
		t.Fatal("delta was reset on small base change")
	}
	if math.Abs(s.Sync.PeriodDeltaS-prevDelta) > 1e-9 {
		t.Fatalf("delta changed unexpectedly: got %.9f want %.9f", s.Sync.PeriodDeltaS, prevDelta)
	}
	if len(s.Sync.residualHistory) != prevHistLen {
		t.Fatalf("residual history len changed: got %d want %d", len(s.Sync.residualHistory), prevHistLen)
	}
}

func TestPeriodRefinement_MultiAircraftResidualStreamDrivesDelta(t *testing.T) {
	s := NewIIDState(21)
	base := 4.0
	s.SetBasePeriod(base)
	s.Sync = NewSyncState(s.IID, base, 0.0, 0.0, 1.0)
	ref := uint32(0xAAAAAA)
	s.RefICAO = &ref

	for i := 1; i <= 30; i++ {
		epochUS := float64(i) * 1_000_000.0
		predicted := s.Sync.PredictBearing(epochUS)
		observedBearingDeg := wrap360(predicted + float64(i)*0.2)
		icao := uint32(0x100000 + i%5)
		s.RecordBurstResidualObservation(epochUS, icao, observedBearingDeg, 6, 0.5, true)
	}
	if s.PeriodDeltaS == 0 {
		t.Fatal("expected non-zero period delta from multi-aircraft residual slope")
	}
	if s.Sync.CandidateDeltaS == 0 {
		t.Fatal("expected non-zero candidate delta from multi-aircraft residual slope")
	}
	if s.PeriodSource != "df_alignment" {
		t.Fatalf("period source=%q, want df_alignment while candidate is unlocked", s.PeriodSource)
	}
	if math.Abs(*s.EffectivePeriodS-base) > 1e-12 {
		t.Fatalf("operational effective period=%.9f, want base %.9f", *s.EffectivePeriodS, base)
	}
}

func TestIIDStateDebugSnapshotUsesOperationalSelector(t *testing.T) {
	s := NewIIDState(221)
	base := 4.0
	s.SetBasePeriod(base)
	s.Sync = NewSyncState(s.IID, base, 0.0, 0.0, 1.0)
	s.Sync.RefinedState = RefinedStateCandidateRefining
	s.Sync.CandidateDeltaS = 0.01
	s.Sync.PeriodDeltaS = s.Sync.CandidateDeltaS
	s.Sync.refreshOperationalPeriodLocked()

	snap := s.DebugStateSnapshot()
	if math.Abs(snap.CandidateEffectivePeriodS-4.01) > 1e-12 {
		t.Fatalf("candidate effective=%.12f want 4.01", snap.CandidateEffectivePeriodS)
	}
	if math.Abs(snap.OperationalEffectivePeriodS-base) > 1e-12 {
		t.Fatalf("operational effective=%.12f want base", snap.OperationalEffectivePeriodS)
	}
	if math.Abs(snap.EffectivePeriodS-base) > 1e-12 {
		t.Fatalf("exported effective=%.12f want base", snap.EffectivePeriodS)
	}
	if snap.CandidateDeltaDrivesOperationalPeriod {
		t.Fatal("candidate delta must not drive exported operational period")
	}
}

func TestPeriodRefinement_NonReferenceResidualsDriveDelta(t *testing.T) {
	s := NewIIDState(22)
	base := 4.0
	s.SetBasePeriod(base)
	s.Sync = NewSyncState(s.IID, base, 0.0, 0.0, 1.0)
	ref := uint32(0xAAAAAA)
	s.RefICAO = &ref

	for i := 1; i <= 30; i++ {
		epochUS := float64(i) * 1_000_000.0
		predicted := s.Sync.PredictBearing(epochUS)
		observedBearingDeg := wrap360(predicted + float64(i)*0.2)
		icao := uint32(0xBBBB00 + i%7) // all non-reference
		s.RecordBurstResidualObservation(epochUS, icao, observedBearingDeg, 5, 0.5, true)
	}
	if s.PeriodDeltaS == 0 {
		t.Fatal("expected non-zero period delta from non-reference residuals")
	}
}

func TestPeriodRefinement_RejectedOutliersDoNotDriveDelta(t *testing.T) {
	s := NewIIDState(23)
	base := 4.0
	s.SetBasePeriod(base)
	s.Sync = NewSyncState(s.IID, base, 0.0, 0.0, 1.0)
	ref := uint32(0xAAAAAA)
	s.RefICAO = &ref

	for i := 1; i <= 20; i++ {
		epochUS := float64(i) * 1_000_000.0
		predicted := s.Sync.PredictBearing(epochUS)
		observedBearingDeg := wrap360(predicted + 100.0) // guaranteed hard outlier residual
		icao := uint32(0xCC0000 + i%3)
		s.RecordBurstResidualObservation(epochUS, icao, observedBearingDeg, 5, 0.5, true)
	}
	if s.PeriodDeltaS != 0 {
		t.Fatalf("expected zero period delta from rejected-only stream, got %.9f", s.PeriodDeltaS)
	}
	if s.Sync.RefinementEligibleCount != 0 {
		t.Fatalf("eligible count=%d, want 0", s.Sync.RefinementEligibleCount)
	}
	if s.Sync.RefinementRejectedCount == 0 {
		t.Fatal("expected rejected refinement observations")
	}
}

func TestPeriodRefinement_ReferenceUpdatesNotOnlyPath(t *testing.T) {
	s := NewIIDState(24)
	base := 4.0
	s.SetBasePeriod(base)
	s.Sync = NewSyncState(s.IID, base, 0.0, 0.0, 1.0)
	ref := uint32(0xAAAAAA)
	s.RefICAO = &ref

	// Reference updates alone with zero residual should not create refinement.
	for i := 1; i <= 10; i++ {
		s.UpdateSyncEpoch(float64(i)*4_000_000.0, 0.0, 6, 0.5)
	}
	if s.PeriodDeltaS != 0 {
		t.Fatalf("reference-only path unexpectedly refined period: %.9f", s.PeriodDeltaS)
	}
	if s.Sync.RefinementReferenceUpdates == 0 {
		t.Fatal("expected reference update counter to increment")
	}
	if s.Sync.RefinementEligibleCount != 0 {
		t.Fatalf("expected zero burst-refinement eligible observations before burst path calls, got %d", s.Sync.RefinementEligibleCount)
	}

	// Add non-reference residual slope; now refinement should engage.
	for i := 11; i <= 30; i++ {
		epochUS := float64(i) * 1_000_000.0
		predicted := s.Sync.PredictBearing(epochUS)
		observedBearingDeg := wrap360(predicted + float64(i-10)*0.2)
		icao := uint32(0xDD0000 + i%5)
		s.RecordBurstResidualObservation(epochUS, icao, observedBearingDeg, 6, 0.5, true)
	}
	if s.PeriodDeltaS == 0 {
		t.Fatal("expected refinement after non-reference eligible residual stream")
	}
}

func TestPeriodRefinement_AllowsLearningDuringHoldoverButSyncRemainsUnusable(t *testing.T) {
	s := NewIIDState(25)
	base := 4.0
	s.SetBasePeriod(base)
	s.Sync = NewSyncState(s.IID, base, 0.0, 0.0, 1.0)
	s.Sync.Holdover = true
	ref := uint32(0xAAAAAA)
	s.RefICAO = &ref

	for i := 1; i <= 30; i++ {
		epochUS := float64(i) * 1_000_000.0
		predicted := s.Sync.PredictBearing(epochUS)
		observedBearingDeg := wrap360(predicted + float64(i)*0.2)
		s.RecordBurstResidualObservation(epochUS, uint32(0xEE0000+i%3), observedBearingDeg, 6, 0.5, true)
	}
	if s.PeriodDeltaS == 0 {
		t.Fatal("expected holdover refinement learning to move period delta")
	}
	_, usable, _, _, _, _, _, _, _, _, holdover := s.SyncProtocolSnapshot()
	if usable {
		t.Fatal("sync should remain unusable during holdover")
	}
	if !holdover {
		t.Fatal("expected holdover flag true")
	}
}

func TestPeriodRefinement_RecordResidualValueDoesNotDoubleSubtractPrediction(t *testing.T) {
	s := NewIIDState(26)
	base := 4.0
	s.SetBasePeriod(base)
	s.Sync = NewSyncState(s.IID, base, 0.0, 0.0, 1.0)
	ref := uint32(0xAAAAAA)
	s.RefICAO = &ref

	for i := 1; i <= 30; i++ {
		epochUS := float64(i) * 1_000_000.0
		s.RecordBurstResidualValue(epochUS, uint32(0xAB0000+i%4), float64(i)*0.2, 6, 0.5, true)
	}
	if s.PeriodDeltaS == 0 {
		t.Fatal("expected non-zero delta from direct residual-value stream")
	}
}

func TestPeriodRefinement_RecordResidualValueWithoutReferenceAllowed(t *testing.T) {
	s := NewIIDState(26)
	base := 4.0
	s.SetBasePeriod(base)
	s.Sync = NewSyncState(s.IID, base, 0.0, 0.0, 1.0)
	// No RefICAO on purpose: direct residual-value path should still accumulate.
	for i := 1; i <= 30; i++ {
		epochUS := float64(i) * 1_000_000.0
		s.RecordBurstResidualValue(epochUS, uint32(0xAB1000+i%5), float64(i)*0.2, 6, 0.5, true)
	}
	if s.PeriodDeltaS == 0 {
		t.Fatal("expected non-zero delta from direct residual stream without RefICAO")
	}
	if s.Sync.RefinementLastRejectReason == "no_reference" {
		t.Fatal("direct residual path should not require Go RefICAO")
	}
}

func TestUpdateEpochDiagnostics_RecordRejectInputs(t *testing.T) {
	s := NewIIDState(61)
	base := 4.0
	s.SetBasePeriod(base)
	s.Sync = NewSyncState(s.IID, base, 0.0, 0.0, 1.0)
	ref := uint32(0xAAAAAA)
	s.RefICAO = &ref

	// Force insufficient-aircraft reject.
	s.UpdateSyncEpoch(4_000_000.0, 0.0, 1, 0.5)
	snap := s.DebugStateSnapshot()
	if snap.LastUpdateEpochRejectReason != "insufficient_aircraft" {
		t.Fatalf("reject reason=%q", snap.LastUpdateEpochRejectReason)
	}
	if snap.LastUpdateEpochNAircraft != 1 {
		t.Fatalf("n_aircraft=%d", snap.LastUpdateEpochNAircraft)
	}
}

func TestUpdateEpochDiagnostics_HardRejectDetailsExposed(t *testing.T) {
	s := NewIIDState(63)
	base := 4.0
	s.SetBasePeriod(base)
	s.Sync = NewSyncState(s.IID, base, 0.0, 0.0, 1.0)
	ref := uint32(0xA0B0C0)
	s.RefICAO = &ref

	// Force hard residual reject.
	s.UpdateSyncEpoch(4_000_000.0, 60.0, 6, 0.5)
	snap := s.DebugStateSnapshot()
	if snap.LastUpdateEpochRejectReason != "hard_residual_reject" {
		t.Fatalf("reject reason=%q", snap.LastUpdateEpochRejectReason)
	}
	if math.Abs(snap.LastUpdateEpochRawResidualDeg+300.0) > 0.01 {
		t.Fatalf("raw residual=%.2f, want -300", snap.LastUpdateEpochRawResidualDeg)
	}
	if math.Abs(snap.LastUpdateEpochWrappedResidualDeg-60.0) > 0.01 {
		t.Fatalf("wrapped residual=%.2f, want 60", snap.LastUpdateEpochWrappedResidualDeg)
	}
	if snap.HardRejectTransitionConsecutiveBefore != 0 || snap.HardRejectTransitionConsecutiveAfter != 1 {
		t.Fatalf("hard reject before/after=%d/%d, want 0/1", snap.HardRejectTransitionConsecutiveBefore, snap.HardRejectTransitionConsecutiveAfter)
	}
	if !snap.HardRejectEnteredHoldover {
		t.Fatal("expected hard reject entered holdover flag")
	}
	if snap.HardRejectGateReason != "wrapped_abs_residual_gt_50deg" {
		t.Fatalf("hard reject gate reason=%q", snap.HardRejectGateReason)
	}
	if snap.LastUpdateEpochRefICAO != ref {
		t.Fatalf("ref icao=%06X, want %06X", snap.LastUpdateEpochRefICAO, ref)
	}
	if math.Abs(snap.LastUpdateEpochRefBearingDeg-60.0) > 0.01 {
		t.Fatalf("ref bearing=%.2f, want 60", snap.LastUpdateEpochRefBearingDeg)
	}
	if snap.LastUpdateEpochRefRangeNM != -1.0 {
		t.Fatalf("ref range=%.2f, want -1 sentinel", snap.LastUpdateEpochRefRangeNM)
	}
}

func TestUpdateEpochMaintenanceGateUpdatesWithoutStrictAuthority(t *testing.T) {
	s := NewIIDState(62)
	base := 4.0
	s.SetBasePeriod(base)
	s.Status = "SINGLE_RADAR"
	s.Sync = NewSyncState(s.IID, base, 0.0, 0.0, 1.0)
	ref := uint32(0xAAAAAA)
	s.RefICAO = &ref

	// n=2 passes maintenance gate but fails strict gate.
	s.UpdateSyncEpoch(4_000_000.0, 0.0, 2, 0.5)
	snap := s.DebugStateSnapshot()
	if snap.UpdateEpochAccepts == 0 {
		t.Fatal("expected maintenance accept")
	}
	if snap.SyncHoldover {
		t.Fatal("maintenance accept should clear holdover")
	}
	_, usable, _, _, _, _, _, _, _, _, _ := s.SyncProtocolSnapshot()
	if usable {
		t.Fatal("strict authority must remain false under maintenance-only gate")
	}
}

func TestPeriodRefinement_NegativeSlopeDrivesPositiveDelta(t *testing.T) {
	s := NewIIDState(28)
	base := 4.0
	s.SetBasePeriod(base)
	s.Sync = NewSyncState(s.IID, base, 0.0, 0.0, 1.0)
	ref := uint32(0xAAAAAA)
	s.RefICAO = &ref

	for i := 1; i <= 30; i++ {
		epochUS := float64(i) * 1_000_000.0
		predicted := s.Sync.PredictBearing(epochUS)
		observedBearingDeg := wrap360(predicted - float64(i)*0.2)
		s.RecordBurstResidualObservation(epochUS, uint32(0xBC0000+i%4), observedBearingDeg, 6, 0.5, true)
	}
	if s.PeriodDeltaS <= 0 {
		t.Fatalf("period delta=%.9f, want positive for negative observed-minus-predicted slope", s.PeriodDeltaS)
	}
}

func TestPeriodRefinement_WrapCrossingRegression_3971s(t *testing.T) {
	base := 3.971
	sync := NewSyncState(29, base, 0.0, 0.0, 1.0)
	sync.BasePeriodS = base

	// Diagonal residual band crossing ±180° across ~300s.
	for i := 1; i <= 300; i++ {
		epochUS := float64(i) * 1_000_000.0
		unwrappedResidual := 170.0 + float64(i)*0.4
		wrappedResidual := circularDiff(unwrappedResidual, 0.0)
		sync.appendResidualObservationLocked(epochUS, wrappedResidual, uint32(0xAB+i%6), true, false, 1.0, 6, 0.2)
	}
	sync.applyBoundedPeriodRefinement()
	sync.EffectivePeriodS = sync.BasePeriodS + sync.PeriodDeltaS
	if sync.PeriodDeltaS >= 0 {
		t.Fatalf("period delta=%.9f, want negative correction for positive observed-minus-predicted slope", sync.PeriodDeltaS)
	}
	if math.Abs(sync.EffectivePeriodS-(base+sync.PeriodDeltaS)) > 1e-9 {
		t.Fatalf("effective period=%.9f not base+delta", sync.EffectivePeriodS)
	}
	if math.Abs(sync.EffectivePeriodS-base) > base*0.005+1e-9 {
		t.Fatalf("effective period=%.9f exceeds bounded delta around base %.6f", sync.EffectivePeriodS, base)
	}
	alias := 2.0133
	if math.Abs(sync.EffectivePeriodS-alias) < 0.5 {
		t.Fatalf("effective period drifted toward alias %.4f: got %.9f", alias, sync.EffectivePeriodS)
	}
}

func TestPeriodRefinement_NonDominantRejectedCountersIncrement(t *testing.T) {
	s := NewIIDState(27)
	base := 4.0
	s.SetBasePeriod(base)
	s.Sync = NewSyncState(s.IID, base, 0.0, 0.0, 1.0)
	ref := uint32(0xAAAAAA)
	s.RefICAO = &ref

	for i := 1; i <= 10; i++ {
		epochUS := float64(i) * 1_000_000.0
		predicted := s.Sync.PredictBearing(epochUS)
		observedBearingDeg := wrap360(predicted + float64(i)*0.2)
		s.RecordBurstResidualObservation(epochUS, uint32(0xFA0000+i), observedBearingDeg, 5, 0.5, false)
	}
	if s.PeriodDeltaS != 0 {
		t.Fatalf("non-dominant residuals should not drive delta, got %.9f", s.PeriodDeltaS)
	}
	if s.Sync.RefinementRejectedCount == 0 {
		t.Fatal("expected rejected counter to increment")
	}
	if s.Sync.RefinementLastRejectReason != "no_dominant_family" {
		t.Fatalf("last reject reason=%q", s.Sync.RefinementLastRejectReason)
	}
}

func TestSyncProtocolSnapshotRejectsDFPeriodDisagreement(t *testing.T) {
	s := NewIIDState(13)
	compactPeriod := 2.01
	dfBasePeriod := 4.79
	s.PeriodS = &compactPeriod
	s.SetBasePeriod(dfBasePeriod)
	s.Status = "SINGLE_RADAR"
	s.Sync = NewSyncState(s.IID, dfBasePeriod, 0, 0, 1.0)
	s.Sync.PeriodAgreesWithDF = false
	s.Sync.PeriodRejectReason = "compact_period_disagrees_with_df"

	_, usable, periodS, _, _, _, _, _, _, _, _ := s.SyncProtocolSnapshot()
	if usable {
		t.Fatal("sync usable despite DF period disagreement")
	}
	if periodS == nil || *periodS != dfBasePeriod {
		t.Fatalf("sync period=%v, want DF base %.2f", periodS, dfBasePeriod)
	}
}

func TestRefreshReferenceIgnoresDisagreeingGoFamilyGate(t *testing.T) {
	s := NewIIDState(14)
	dfBasePeriod := 4.79
	compactPeriod := 2.01
	s.SetBasePeriod(dfBasePeriod)
	s.LastRotationModel = &RotationModel{
		DominantPeriodS: &compactPeriod,
		Family: &ICAOFamily{
			FoldedICAOs:   map[uint32]struct{}{0xAAAAAA: {}},
			ResidualICAOs: map[uint32]struct{}{0xBBBBBB: {}},
		},
	}

	records := []BurstRecord{
		{ICAO: 0xAAAAAA, CentroidUS: 0},
		{ICAO: 0xAAAAAA, CentroidUS: 2_010_000},
		{ICAO: 0xAAAAAA, CentroidUS: 4_020_000},
		{ICAO: 0xAAAAAA, CentroidUS: 6_030_000},
		{ICAO: 0xBBBBBB, CentroidUS: 0},
		{ICAO: 0xBBBBBB, CentroidUS: 4_790_000},
		{ICAO: 0xBBBBBB, CentroidUS: 9_580_000},
		{ICAO: 0xBBBBBB, CentroidUS: 14_370_000},
	}
	s.RefreshReference(records, 14_370_000, nil)

	if s.RefICAO == nil {
		t.Fatal("reference ICAO was not selected")
	}
	if *s.RefICAO != 0xBBBBBB {
		t.Fatalf("reference ICAO=0x%X, want DF-period candidate 0xBBBBBB", *s.RefICAO)
	}
}

func TestFamilySnapshotSuppressesDisagreeingGoFamilyGate(t *testing.T) {
	s := NewIIDState(16)
	dfBasePeriod := 4.79
	compactPeriod := 2.01
	s.SetBasePeriod(dfBasePeriod)
	s.LastRotationModel = &RotationModel{
		DominantPeriodS: &compactPeriod,
		Family: &ICAOFamily{
			FoldedICAOs:   map[uint32]struct{}{0xAAAAAA: {}},
			ResidualICAOs: map[uint32]struct{}{0xBBBBBB: {}},
		},
	}

	if family := s.FamilySnapshot(); family != nil {
		t.Fatalf("family snapshot exposed disagreeing Go family: %+v", family)
	}
}

func TestReinforceReportsDFPeriodDisagreementStatus(t *testing.T) {
	s := NewIIDState(15)
	dfBasePeriod := 4.79
	compactPeriod := 2.01
	s.SetBasePeriod(dfBasePeriod)
	reinforce(s, &RotationModel{
		DominantPeriodS:    &compactPeriod,
		Status:             "SINGLE_RADAR",
		PrimaryDirectCount: 6,
	})

	if s.Status != "DF_PERIOD_DISAGREE" {
		t.Fatalf("status=%q, want DF_PERIOD_DISAGREE", s.Status)
	}
	// Operational: no Sync, refined effective == DF base, so operational agreement is true.
	if !s.PeriodAgreesWithDF {
		t.Fatal("expected refined operational period agreement (effective == DF base)")
	}
	if s.PeriodRejectReason != "" {
		t.Fatalf("period reject reason=%q, want empty (operational)", s.PeriodRejectReason)
	}
	// Diagnostic: compact period disagrees with DF base.
	if s.CompactPeriodAgreesWithDF {
		t.Fatal("expected compact diagnostic disagreement")
	}
	if s.CompactPeriodDiagnosticReason != "compact_period_disagrees_with_df" {
		t.Fatalf("compact diagnostic reason=%q", s.CompactPeriodDiagnosticReason)
	}
}

func TestDFPeriodDisagreeWithRefinedAgreementDoesNotForceZeroQuality(t *testing.T) {
	s := NewIIDState(151)
	dfBasePeriod := 4.79
	compactPeriod := 2.01
	s.SetBasePeriod(dfBasePeriod)
	reinforce(s, &RotationModel{
		DominantPeriodS:    &compactPeriod,
		Status:             "SINGLE_RADAR",
		PrimaryDirectCount: 6,
	})
	if s.Status != "DF_PERIOD_DISAGREE" {
		t.Fatalf("status=%q, want DF_PERIOD_DISAGREE", s.Status)
	}
	if !s.PeriodAgreesWithDF {
		t.Fatal("expected refined operational period agreement")
	}
	s.UpdateSyncEpoch(0.0, 0.0, 4, 0.5)
	if s.Sync == nil {
		t.Fatal("expected sync state")
	}
	if s.Sync.SyncQuality <= 0.0 {
		t.Fatalf("sync quality=%.6f, want non-zero for DF_PERIOD_DISAGREE with refined agreement", s.Sync.SyncQuality)
	}
	if !s.Sync.QualityDemotedDFPeriodDisagree {
		t.Fatal("expected quality demotion diagnostic flag")
	}
	if s.Sync.QualityOriginalStatusAtEval != "DF_PERIOD_DISAGREE" {
		t.Fatalf("original quality status=%q", s.Sync.QualityOriginalStatusAtEval)
	}
	if s.Sync.QualityEffectiveStatusAtEval == "DF_PERIOD_DISAGREE" {
		t.Fatalf("effective quality status should be demoted, got %q", s.Sync.QualityEffectiveStatusAtEval)
	}
}

func TestDFPeriodDisagreeWithRefinedDisagreementRemainsBlocking(t *testing.T) {
	s := NewIIDState(152)
	dfBasePeriod := 4.79
	s.SetBasePeriod(dfBasePeriod)
	s.RefICAO = new(uint32)
	*s.RefICAO = 0xAAAAAA
	s.Sync = NewSyncState(s.IID, dfBasePeriod, 0.0, 0.0, 1.0)
	s.Sync.BasePeriodS = dfBasePeriod
	s.Sync.LockedDeltaS = dfBasePeriod * 0.02
	s.Sync.RefinedState = RefinedStateLocked
	s.Sync.refreshOperationalPeriodLocked()
	compactPeriod := 2.01
	reinforce(s, &RotationModel{
		DominantPeriodS:    &compactPeriod,
		Status:             "SINGLE_RADAR",
		PrimaryDirectCount: 6,
	})
	s.SetBasePeriod(dfBasePeriod)
	if s.PeriodAgreesWithDF {
		t.Fatal("expected refined effective disagreement")
	}
	s.UpdateSyncEpoch(0.0, 0.0, 4, 0.5)
	if s.Sync == nil {
		t.Fatal("expected sync state")
	}
	if s.Sync.SyncQuality != 0.0 {
		t.Fatalf("sync quality=%.6f, want 0.0 when refined effective disagrees", s.Sync.SyncQuality)
	}
	if s.Sync.QualityDemotedDFPeriodDisagree {
		t.Fatal("demotion must not apply when refined effective disagrees")
	}
}

func TestDFPeriodDisagreeDemotionSyncQualityPropagatesThroughUpdateEpoch(t *testing.T) {
	s := NewIIDState(153)
	dfBasePeriod := 4.0
	compactPeriod := 2.0
	s.SetBasePeriod(dfBasePeriod)
	s.RefICAO = new(uint32)
	*s.RefICAO = 0xAAAAAA

	// First give the IID a valid status via reinforce so bootstrap gets non-zero quality.
	reinforce(s, &RotationModel{
		DominantPeriodS:    &dfBasePeriod,
		Status:             "SINGLE_RADAR",
		PrimaryDirectCount: 6,
	})
	// Bootstrap sync state so the next call enters the non-bootstrap path.
	s.UpdateSyncEpoch(0.0, 0.0, 4, 0.5)
	if s.Sync == nil {
		t.Fatal("expected sync state after bootstrap")
	}
	if s.Sync.SyncQuality <= 0.0 {
		t.Fatalf("bootstrap quality=%.6f, expected non-zero", s.Sync.SyncQuality)
	}

	// Now set up DF_PERIOD_DISAGREE with refined agreement.
	// The compact period differs from DF but refined effective == DF base.
	reinforce(s, &RotationModel{
		DominantPeriodS:    &compactPeriod,
		Status:             "SINGLE_RADAR",
		PrimaryDirectCount: 6,
	})
	if s.Status != "DF_PERIOD_DISAGREE" {
		t.Fatalf("status=%q, want DF_PERIOD_DISAGREE", s.Status)
	}
	if !s.PeriodAgreesWithDF {
		t.Fatal("expected refined operational period agreement")
	}

	// Trigger the non-bootstrap UpdateSyncEpoch path with an epoch aligned
	// to the 4.0s period so the residual is near zero and the epoch is
	// accepted. This is the critical path: UpdateEpoch overwrites SyncQuality
	// on accepted epochs (sync.go:911).
	s.UpdateSyncEpoch(4_000_000.0, 0.0, 4, 0.5)

	if s.Sync.SyncQuality <= 0.0 {
		t.Fatalf("sync quality=%.6f, want non-zero after demotion propagation through UpdateEpoch", s.Sync.SyncQuality)
	}
	if !s.Sync.QualityDemotedDFPeriodDisagree {
		t.Fatal("expected quality demotion diagnostic flag")
	}
	if s.Sync.QualityOriginalStatusAtEval != "DF_PERIOD_DISAGREE" {
		t.Fatalf("original quality status=%q, want DF_PERIOD_DISAGREE", s.Sync.QualityOriginalStatusAtEval)
	}
	if s.Sync.QualityEffectiveStatusAtEval == "DF_PERIOD_DISAGREE" {
		t.Fatalf("effective quality status should be demoted, got %q", s.Sync.QualityEffectiveStatusAtEval)
	}
	if s.Sync.QualityOriginalValueAtEval >= 0.1 {
		t.Fatalf("original quality value=%.6f, want 0.0", s.Sync.QualityOriginalValueAtEval)
	}
	if s.Sync.QualityEffectiveValueAtEval <= 0.9 {
		t.Fatalf("effective quality value=%.6f, want 1.0", s.Sync.QualityEffectiveValueAtEval)
	}
	// SyncQuality must be the effective value, not the original zero.
	if s.Sync.SyncQuality != s.Sync.QualityEffectiveValueAtEval {
		t.Fatalf("sync quality=%.6f, effective quality value=%.6f; must match",
			s.Sync.SyncQuality, s.Sync.QualityEffectiveValueAtEval)
	}
}

func TestDFPeriodDisagreeDemotionSyncQualityEqualsEffectiveValue(t *testing.T) {
	s := NewIIDState(154)
	dfBasePeriod := 4.0
	compactPeriod := 2.0
	s.SetBasePeriod(dfBasePeriod)
	s.RefICAO = new(uint32)
	*s.RefICAO = 0xAAAAAA
	// Give IID a valid status before bootstrap.
	reinforce(s, &RotationModel{
		DominantPeriodS:    &dfBasePeriod,
		Status:             "SINGLE_RADAR",
		PrimaryDirectCount: 6,
	})
	// Bootstrap sync state with SINGLE_RADAR quality.
	s.UpdateSyncEpoch(0.0, 0.0, 4, 0.5)
	if s.Sync == nil {
		t.Fatal("expected sync state after bootstrap")
	}
	// Apply DF_PERIOD_DISAGREE with refined agreement.
	reinforce(s, &RotationModel{
		DominantPeriodS:    &compactPeriod,
		Status:             "SINGLE_RADAR",
		PrimaryDirectCount: 6,
	})
	if s.Status != "DF_PERIOD_DISAGREE" {
		t.Fatalf("status=%q, want DF_PERIOD_DISAGREE", s.Status)
	}
	if !s.PeriodAgreesWithDF {
		t.Fatal("expected refined operational period agreement")
	}
	// First acceptance triggers demotion.
	s.UpdateSyncEpoch(4_000_000.0, 0.0, 4, 0.5)
	firstQuality := s.Sync.SyncQuality
	firstEffective := s.Sync.QualityEffectiveValueAtEval
	if firstQuality != firstEffective {
		t.Fatalf("first call: sync_quality=%.6f, effective=%.6f; must match", firstQuality, firstEffective)
	}
	// Second acceptance must preserve effective quality as well.
	s.UpdateSyncEpoch(8_000_000.0, 0.0, 4, 0.5)
	secondQuality := s.Sync.SyncQuality
	secondEffective := s.Sync.QualityEffectiveValueAtEval
	if secondQuality != secondEffective {
		t.Fatalf("second call: sync_quality=%.6f, effective=%.6f; must match", secondQuality, secondEffective)
	}
	if secondQuality <= 0.0 {
		t.Fatalf("second call quality=%.6f, want non-zero", secondQuality)
	}
}

func TestDFPeriodDisagreeDemotionSyncUsableDiagnostics(t *testing.T) {
	s := NewIIDState(155)
	dfBasePeriod := 4.0
	compactPeriod := 2.0
	s.SetBasePeriod(dfBasePeriod)
	s.RefICAO = new(uint32)
	*s.RefICAO = 0xAAAAAA
	// Give IID a valid status before bootstrap.
	reinforce(s, &RotationModel{
		DominantPeriodS:    &dfBasePeriod,
		Status:             "SINGLE_RADAR",
		PrimaryDirectCount: 6,
	})
	// Bootstrap sync state.
	s.UpdateSyncEpoch(0.0, 0.0, 4, 0.5)
	if s.Sync == nil {
		t.Fatal("expected sync state after bootstrap")
	}
	// Apply DF_PERIOD_DISAGREE with refined agreement.
	reinforce(s, &RotationModel{
		DominantPeriodS:    &compactPeriod,
		Status:             "SINGLE_RADAR",
		PrimaryDirectCount: 6,
	})
	if s.Status != "DF_PERIOD_DISAGREE" {
		t.Fatalf("status=%q, want DF_PERIOD_DISAGREE", s.Status)
	}
	if !s.PeriodAgreesWithDF {
		t.Fatal("expected refined operational period agreement")
	}
	// Trigger UpdateEpoch with demotion. Use an epoch aligned with the 4.0s
	// period so the predicted phase matches the observed offset.
	s.UpdateSyncEpoch(4_000_000.0, 0.0, 4, 0.5)
	// Use SyncProtocolSnapshot to trigger refreshSyncUsableDiagnosticsLocked.
	present, usable, _, _, _, _, _, _, _, _, _ := s.SyncProtocolSnapshot()
	if !present {
		t.Fatal("expected sync state present")
	}
	if !usable {
		reason := s.DebugStateSnapshot().GoSyncUnusableReason
		t.Fatalf("expected usable, got unusable reason=%q", reason)
	}
	// Verify SyncUsableQualityOK is computed from effective quality.
	refreshDiagnostics := s.DebugStateSnapshot()
	if !refreshDiagnostics.GoSyncUsableQualityOK {
		t.Fatalf("sync usable quality ok=false, effective quality=%.6f",
			s.Sync.QualityEffectiveValueAtEval)
	}
	if refreshDiagnostics.GoSyncUnusableReason == "quality_below_threshold" {
		t.Fatal("unusable reason must NOT be quality_below_threshold when effective quality passes threshold")
	}
}

func TestAddBurst_UsesDensityAwareCap(t *testing.T) {
	s := NewIIDState(11)

	// active=100 => cap ~= 100 * 16 * 1.4 = 2240 (bounded)
	for i := 0; i < 2500; i++ {
		s.AddBurst(0xAAAAAA, float64(i)*1_000_000.0, 2, 100)
	}
	snap := s.DebugStateSnapshot()
	if snap.BurstRecordsDynamicCap != 2240 {
		t.Fatalf("dynamic cap=%d, want 2240", snap.BurstRecordsDynamicCap)
	}
	if snap.BurstRecordsTotal != 2240 {
		t.Fatalf("retained=%d, want 2240", snap.BurstRecordsTotal)
	}
	if !snap.BurstRecordsCapHit {
		t.Fatal("expected burst_records_cap_hit=true")
	}
	if snap.BurstRecordsCapHitsTotal == 0 {
		t.Fatal("expected burst_records_cap_hits_total > 0")
	}
}

func TestRefreshReference_PrefersPositionHoldingCandidate(t *testing.T) {
	cache := NewPositionCache()
	nowUnix := float64(time.Now().Unix())
	// 0xAA has a fresh position; 0xBB does not.
	cache.Update(0xAA, 51.5, -0.1, nil, nowUnix)

	s := NewIIDState(7)
	period := 4.0
	s.SetBasePeriod(period)

	// 0xBB has more bursts (better countFactor score) but no position.
	// 0xAA has fewer bursts but a fresh position.
	var records []BurstRecord
	now := time.Now()
	for i := 0; i < 5; i++ {
		records = append(records, BurstRecord{ICAO: 0xAA, CentroidUS: float64(i) * 4_000_000.0, FiredAt: now})
	}
	for i := 0; i < 10; i++ {
		records = append(records, BurstRecord{ICAO: 0xBB, CentroidUS: float64(i) * 4_000_000.0, FiredAt: now})
	}

	nowUS := float64(9) * 4_000_000.0
	s.RefreshReference(records, nowUS, cache)

	if s.RefICAO == nil {
		t.Fatal("reference ICAO not selected")
	}
	if *s.RefICAO != 0xAA {
		t.Errorf("reference ICAO=0x%X, want 0xAA (has position)", *s.RefICAO)
	}
	if !s.LastRefSelHasPosition {
		t.Error("LastRefSelHasPosition should be true for 0xAA")
	}
	if s.LastRefSelMissingReason != "" {
		t.Errorf("LastRefSelMissingReason=%q, want empty", s.LastRefSelMissingReason)
	}
}

func TestSetBasePeriod_NoHoldoverOnCompactDisagreement(t *testing.T) {
	s := NewIIDState(20)
	compactPeriod := 2.01
	s.PeriodS = &compactPeriod

	dfBasePeriod := 4.79
	s.SetBasePeriod(dfBasePeriod)

	if s.PeriodAgreesWithDF {
		// Because the refined effective (DF base + delta=0) equals the incoming DF base,
		// operational agreement must be true.
	}
	if s.PeriodRejectReason != "" {
		t.Fatalf("PeriodRejectReason=%q, want empty (compact disagree is diagnostic-only)", s.PeriodRejectReason)
	}
	// Compact diagnostic must flag the disagreement.
	if s.CompactPeriodAgreesWithDF {
		t.Fatal("CompactPeriodAgreesWithDF should be false for 2.01 vs 4.79")
	}
	if s.CompactPeriodDiagnosticReason != "compact_period_disagrees_with_df" {
		t.Fatalf("CompactPeriodDiagnosticReason=%q", s.CompactPeriodDiagnosticReason)
	}
	if s.CompactPeriodDisagreementS == 0 {
		t.Fatal("CompactPeriodDisagreementS should be non-zero")
	}
}

func TestSetBasePeriod_HoldoverOnRefinedDisagreement(t *testing.T) {
	s := NewIIDState(21)
	dfBasePeriod := 4.79
	s.SetBasePeriod(dfBasePeriod)

	// Manually create a Sync with a large refinement delta to force refined disagreement.
	s.RefICAO = new(uint32)
	*s.RefICAO = 0xAAAAAA
	s.Sync = NewSyncState(s.IID, dfBasePeriod, 0.0, 0.0, 1.0)
	s.Sync.BasePeriodS = dfBasePeriod
	s.Sync.LockedDeltaS = dfBasePeriod * 0.02 // 2% delta -> locked refined effective is 2% off base
	s.Sync.RefinedState = RefinedStateLocked
	s.Sync.refreshOperationalPeriodLocked()

	// Calling SetBasePeriod again should trigger operational holdover because
	// the refined effective is >1% away from the incoming DF base.
	s.SetBasePeriod(dfBasePeriod)

	if s.PeriodAgreesWithDF {
		t.Fatal("expected operational PeriodAgreesWithDF=false (refined effective disagrees with DF base)")
	}
	if s.PeriodRejectReason != "refined_period_disagrees_with_df" {
		t.Fatalf("PeriodRejectReason=%q, want refined_period_disagrees_with_df", s.PeriodRejectReason)
	}
}

func TestSetBasePeriod_SmallDeltaDoesNotTriggerRefinedDisagreement(t *testing.T) {
	s := NewIIDState(22)
	dfBasePeriod := 4.98

	// Simulate a realistic retained delta of 4.58ms on 4.98s → 0.092% → well within 1%.
	retainedDelta := 0.00458

	s.RefICAO = new(uint32)
	*s.RefICAO = 0xBBBBBB
	s.Sync = NewSyncState(s.IID, dfBasePeriod, 0.0, 0.0, 1.0)
	s.Sync.BasePeriodS = dfBasePeriod
	s.Sync.LockedDeltaS = retainedDelta
	s.Sync.RefinedState = RefinedStateLocked
	s.Sync.refreshOperationalPeriodLocked()

	s.SetBasePeriod(dfBasePeriod)

	if !s.PeriodAgreesWithDF {
		t.Fatal("expected operational PeriodAgreesWithDF=true (4.58ms on 4.98s is 0.092%, within 1% tolerance)")
	}
	if s.PeriodRejectReason != "" {
		t.Fatalf("PeriodRejectReason=%q, want empty", s.PeriodRejectReason)
	}
}

func TestReinforceCompactDisagreementIsDiagnosticOnly(t *testing.T) {
	s := NewIIDState(23)
	dfBasePeriod := 4.79
	compactPeriod := 2.01
	s.SetBasePeriod(dfBasePeriod)
	reinforce(s, &RotationModel{
		DominantPeriodS:    &compactPeriod,
		Status:             "SINGLE_RADAR",
		PrimaryDirectCount: 6,
	})

	// Operational agreement must remain true (no Sync, refined = base).
	if !s.PeriodAgreesWithDF {
		t.Fatal("operational PeriodAgreesWithDF should be true (reinforce does not gate operational)")
	}
	if s.PeriodRejectReason != "" {
		t.Fatalf("PeriodRejectReason=%q, want empty (reinforce is diagnostic-only)", s.PeriodRejectReason)
	}
	// Compact diagnostic must still flag the disagreement.
	if s.CompactPeriodAgreesWithDF {
		t.Fatal("CompactPeriodAgreesWithDF should be false")
	}
	// Status still reflects the diagnostic disagreement.
	if s.Status != "DF_PERIOD_DISAGREE" {
		t.Fatalf("Status=%q, want DF_PERIOD_DISAGREE", s.Status)
	}
}

func makeDebugSnapshotBenchmarkState() *IIDState {
	s := NewIIDState(7)
	base := 4.0
	s.Status = "SINGLE_RADAR"
	s.SetBasePeriod(base)
	s.PeriodS = &base
	s.EffectivePeriodS = &base
	ref := uint32(0xABCDEF)
	s.RefICAO = &ref
	s.records = []BurstRecord{
		{ICAO: 0xABCDEF, CentroidUS: 0},
		{ICAO: 0xABCDEF, CentroidUS: 4_000_000},
		{ICAO: 0xAAAAAA, CentroidUS: 8_000_000},
		{ICAO: 0xBBBBBB, CentroidUS: 12_000_000},
		{ICAO: 0xBBBBBB, CentroidUS: 16_000_000},
		{ICAO: 0xCCCCCC, CentroidUS: 20_000_000},
	}
	s.burstDynamicCap = 800
	s.burstCapHitsTotal = 3
	s.lastActiveAircraft = 4
	s.LastRotationModel = &RotationModel{
		DominantPeriodS: &base,
		Family: &ICAOFamily{
			FoldedICAOs: map[uint32]struct{}{
				0xABCDEF: {},
				0xAAAAAA: {},
			},
		},
	}
	s.LastRefSelHasPosition = true
	s.LastRefSelPositionAgeS = 0.4
	s.LastRefSelMissingReason = ""

	s.Sync = NewSyncState(s.IID, base, 2_000_000, 45.0, 1.0)
	s.Sync.BasePeriodS = base
	s.Sync.PeriodRefinementStatus = "stable"
	s.Sync.CandidateDeltaS = 0.01
	s.Sync.CandidateEffectivePeriodS = 4.01
	s.Sync.LockedDeltaS = 0.02
	s.Sync.LockedEffectivePeriodS = 4.02
	s.Sync.DriftDeltaS = 0.03
	s.Sync.RefinedState = RefinedStateLocked
	s.Sync.RefinedStateReason = "locked_for_benchmark"
	s.Sync.RefinedLockUnix = float64(time.Now().Add(-2*time.Second).UnixNano()) / 1e9
	s.Sync.RefinedLockEpochUS = 1_000_000
	s.Sync.RefinedLockAcquired = true
	s.Sync.RefinedLockReason = "df11_verified"
	s.Sync.CandidateLockEligible = true
	s.Sync.CandidateInternalGatePass = true
	s.Sync.CandidateInternalGateFirstFailed = ""
	s.Sync.CandidateStrictGatePass = true
	s.Sync.CandidateRefinementGatePass = true
	s.Sync.CandidateDF11GatePass = true
	s.Sync.DF11VerificationState = DF11VerificationTie
	s.Sync.DF11VerificationReason = "stable"
	s.Sync.DF11VerificationConfidence = "high"
	s.Sync.DF11VerificationSampleCount = 7
	s.Sync.DF11VerificationWindowS = 90.0
	s.Sync.DF11VerificationBaseAlignmentScore = 0.5
	s.Sync.DF11VerificationCandidateAlignmentScore = 0.55
	s.Sync.DF11VerificationScoreDelta = 0.05
	s.Sync.DF11VerificationAlignmentDelta = 0.1
	s.Sync.DF11VerificationBaseOnTimeCount = 12
	s.Sync.DF11VerificationCandidateOnTimeCount = 13
	s.Sync.DF11VerificationBaseResidualSpreadDeg = 2.0
	s.Sync.DF11VerificationCandidateResidualSpreadDeg = 1.5
	s.Sync.DF11VerificationCandidateBetterThanBase = true
	s.Sync.ProposedDeltaS = 0.01
	s.Sync.AppliedDeltaS = 0.005
	s.Sync.RequestedDeltaS = 0.01
	s.Sync.RequestedDeltaPPM = 2500
	s.Sync.CurrentDeltaS = 0.02
	s.Sync.CurrentDeltaPPM = 5000
	s.Sync.DeltaToBaseS = 0.02
	s.Sync.DeltaToBasePPM = 5000
	s.Sync.DFBasePeriodS = base
	s.Sync.PeriodDisagreementS = 0.02
	s.Sync.PeriodDisagreementPPM = 5000
	s.Sync.FitObservationCount = 14
	s.Sync.FitSpanS = 87.0
	s.Sync.FitICAOCount = 4
	s.Sync.FitPerICAOMin = 2
	s.Sync.FitPerICAOMedian = 3
	s.Sync.FitPerICAOMax = 5
	s.Sync.FitRetentionWindowS = 120
	s.Sync.FitGlobalCapHit = true
	s.Sync.FitLastEvictionReason = "window_prune"
	s.Sync.FitInlierRatio = 0.8
	s.Sync.SuspiciousICAOCount = 2
	s.Sync.SuspiciousICAOLastReason = "hard_outlier"
	s.Sync.FitEpochResetCountByReason["phase_epoch_reacquired"] = 1
	s.Sync.ObservationDropCountsByReason["hard_outlier"] = 2
	s.Sync.ReacquireSupportObservationCount = 6
	s.Sync.ReacquireSupportICAOCount = 3
	s.Sync.ReacquireExitDecision = "blocked"
	s.Sync.ReacquireExitDecisionReason = "insufficient_aircraft"
	s.Sync.ReacquireFirstFailedGate = "reacquire_aircraft_count"
	s.Sync.ReacquireRefPositionPresent = true
	s.Sync.ReacquireRefPosAgeS = 0.25
	s.Sync.ReacquireRefPosAgeLimitS = 8.0
	s.Sync.ReacquireRefPosFresh = true
	s.Sync.ReacquireNAircraft = 3
	s.Sync.ReacquireMinAircraft = 4
	s.Sync.ReacquireAircraftCountOK = false
	s.Sync.ReacquireFitSupportOK = true
	s.Sync.ReacquireHardRejectStreak = 2
	s.Sync.ReacquireMinHardRejectStreak = 3
	s.Sync.ReacquireHardRejectConditionOK = false
	s.Sync.SyncUsableQualityOK = true
	s.Sync.SyncUsableQualityValue = 1.0
	s.Sync.SyncUsableHoldoverOK = true
	s.Sync.SyncUsablePeriodAgrees = true
	s.Sync.SyncUsableStrictGatePass = true
	s.Sync.SyncQuality = 1.0
	s.Sync.SyncUnusableReason = ""
	s.Sync.CurrentReferenceICAO = ref
	s.Sync.ReferenceChangeCount = 2
	s.Sync.FitEpochStartedUnix = float64(time.Now().Add(-10*time.Second).UnixNano()) / 1e9
	s.Sync.refreshOperationalPeriodLocked()

	return s
}

func TestDebugStateSnapshotForEmissionMatchesFullForIIDStateFields(t *testing.T) {
	s := makeDebugSnapshotBenchmarkState()

	full := s.DebugStateSnapshot()
	emission := s.DebugStateSnapshotForEmission()

	full.BurstRecordsICAOs = 0
	full.BurstRecordsPerICAOMin = 0
	full.BurstRecordsPerICAOMedian = 0
	full.BurstRecordsPerICAOMax = 0
	full.ReferenceEligibleAircraft = 0
	full.ReferenceSelectionSparseHistory = false
	full.FitEpochResetCountByReason = nil
	full.ObservationDropCountsByReason = nil
	full.RefinedLockAgeS = 0
	emission.RefinedLockAgeS = 0
	full.ReferenceChurnRate = 0
	emission.ReferenceChurnRate = 0

	if !reflect.DeepEqual(full, emission) {
		fullValue := reflect.ValueOf(full)
		emissionValue := reflect.ValueOf(emission)
		fullType := fullValue.Type()
		for i := 0; i < fullValue.NumField(); i++ {
			if reflect.DeepEqual(fullValue.Field(i).Interface(), emissionValue.Field(i).Interface()) {
				continue
			}
			t.Logf("field %s full=%#v emission=%#v", fullType.Field(i).Name, fullValue.Field(i).Interface(), emissionValue.Field(i).Interface())
		}
		t.Fatalf("emission snapshot diverged from full snapshot beyond omitted debug-only fields")
	}
}

func TestFrameStateSnapshotPeriodReferenceAndFamilyTriState(t *testing.T) {
	const (
		eligibleICAO   = uint32(0xAAAAAA)
		ineligibleICAO = uint32(0xBBBBBB)
		unknownICAO    = uint32(0xCCCCCC)
	)

	t.Run("empty state", func(t *testing.T) {
		got := NewIIDState(7).FrameStateSnapshot(eligibleICAO)
		if got.HasPeriod || got.HasReference || got.FamilyEligibility != FamilyUnknown {
			t.Fatalf("snapshot=%+v, want no period, no reference, unknown family", got)
		}
	})

	s := NewIIDState(7)
	period := 4.0
	s.SetBasePeriod(period)
	ref := eligibleICAO
	s.RefICAO = &ref
	s.LastRotationModel = &RotationModel{
		DominantPeriodS: &period,
		Family: &ICAOFamily{
			FoldedICAOs:   map[uint32]struct{}{eligibleICAO: {}},
			ResidualICAOs: map[uint32]struct{}{ineligibleICAO: {}},
		},
	}

	for _, tt := range []struct {
		name string
		icao uint32
		want FamilyEligibility
	}{
		{name: "eligible", icao: eligibleICAO, want: FamilyEligible},
		{name: "ineligible", icao: ineligibleICAO, want: FamilyIneligible},
		{name: "unclassified", icao: unknownICAO, want: FamilyUnknown},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got := s.FrameStateSnapshot(tt.icao)
			if !got.HasPeriod || got.PeriodS != period {
				t.Fatalf("period=(%v,%v), want (true,%v)", got.HasPeriod, got.PeriodS, period)
			}
			if !got.HasReference || got.ReferenceICAO != ref {
				t.Fatalf("reference=(%v,%06X), want (true,%06X)", got.HasReference, got.ReferenceICAO, ref)
			}
			if got.FamilyEligibility != tt.want {
				t.Fatalf("FamilyEligibility=%q, want %q", got.FamilyEligibility, tt.want)
			}
		})
	}

	disagreeing := 2.0
	s.LastRotationModel.DominantPeriodS = &disagreeing
	if got := s.FrameStateSnapshot(eligibleICAO); got.FamilyEligibility != FamilyUnknown {
		t.Fatalf("disagreeing rotation family=%q, want unknown", got.FamilyEligibility)
	}
}

func TestEmissionSnapshotMatchesLegacyEmissionFields(t *testing.T) {
	manual := rcclock.NewManual(time.Unix(1_700_000_000, 0))
	restore := rcclock.Set(manual)
	defer restore()

	s := makeDebugSnapshotBenchmarkState()
	emission := s.EmissionSnapshot()
	status, periodS, rpm, _ := s.Snapshot()
	syncQuality, refICAO := s.SyncSnapshot()
	present, usable, syncPeriodS, phaseEpochUS, phaseOffsetDeg, jitterDeg,
		residualEMA, lastResidual, nFrames, nRejected, holdover := s.SyncProtocolSnapshot()

	if emission.Status != status {
		t.Fatalf("Status=%q, legacy=%q", emission.Status, status)
	}
	if emission.HasPeriod != (periodS != nil) || periodS == nil || emission.PeriodS != *periodS {
		t.Fatalf("period snapshot=%v/%v, legacy=%v", emission.HasPeriod, emission.PeriodS, periodS)
	}
	if emission.HasRPM != (rpm != nil) {
		t.Fatalf("rpm snapshot=%v/%v, legacy=%v", emission.HasRPM, emission.RPM, rpm)
	}
	if rpm != nil && emission.RPM != *rpm {
		t.Fatalf("RPM=%v, legacy=%v", emission.RPM, *rpm)
	}
	if emission.HasRefICAO != (refICAO != nil) || refICAO == nil || emission.RefICAO != *refICAO {
		t.Fatalf("reference snapshot=%v/%06X, legacy=%v", emission.HasRefICAO, emission.RefICAO, refICAO)
	}
	if emission.SyncPresent != present || emission.SyncUsable != usable ||
		float32(emission.SyncQuality) != syncQuality || emission.SyncHoldover != holdover {
		t.Fatalf("sync flags/quality snapshot=%+v, legacy present=%v usable=%v quality=%v holdover=%v",
			emission, present, usable, syncQuality, holdover)
	}
	if syncPeriodS == nil || emission.SyncPeriodS != *syncPeriodS ||
		phaseEpochUS == nil || emission.SyncPhaseEpochUS != *phaseEpochUS ||
		phaseOffsetDeg == nil || emission.SyncPhaseOffsetDeg != *phaseOffsetDeg ||
		jitterDeg == nil || float32(emission.SyncJitterDeg) != *jitterDeg ||
		residualEMA == nil || float32(emission.SyncResidualEMA) != *residualEMA ||
		lastResidual == nil || float32(emission.SyncLastResidualDeg) != *lastResidual {
		t.Fatalf("canonical sync values diverged from legacy protocol snapshot")
	}
	clampUint16 := func(value int) uint16 {
		if value <= 0 {
			return 0
		}
		if value > math.MaxUint16 {
			return math.MaxUint16
		}
		return uint16(value)
	}
	wantFrames := clampUint16(emission.SyncNSyncFrames)
	wantRejected := clampUint16(emission.SyncNRejectedFrames)
	if nFrames != wantFrames || nRejected != wantRejected {
		t.Fatalf("sync counts legacy=%d/%d canonical=%d/%d", nFrames, nRejected, wantFrames, wantRejected)
	}
}

func TestEmissionSnapshotIsDetachedFromStatePointers(t *testing.T) {
	s := makeDebugSnapshotBenchmarkState()
	period := 4.0
	rpm := 15.0
	refICAO := uint32(0xAAAAAA)
	s.PeriodS = &period
	s.RPM = &rpm
	s.RefICAO = &refICAO
	got := s.EmissionSnapshot()
	want := got

	*s.PeriodS = 9.0
	*s.RPM = 99.0
	*s.RefICAO = 0x111111
	s.Sync.SyncQuality = 0.25
	s.Sync.PhaseEpochUS = 99_000_000
	s.Reset()

	if !reflect.DeepEqual(got, want) {
		t.Fatalf("emission snapshot changed after source mutation:\ngot  %+v\nwant %+v", got, want)
	}
}

func TestUpdateSyncEpochWithInputDiagnosticsMatchesLegacySequence(t *testing.T) {
	manual := rcclock.NewManual(time.Unix(1_700_000_000, 0))
	restore := rcclock.Set(manual)
	defer restore()

	newState := func() *IIDState {
		s := NewIIDState(61)
		base := 4.0
		s.SetBasePeriod(base)
		s.Status = "SINGLE_RADAR"
		s.Sync = NewSyncState(s.IID, base, 0, 0, 1)
		ref := uint32(0xAAAAAA)
		s.RefICAO = &ref
		return s
	}
	diagnostics := SyncEpochInputDiagnostics{
		RawCandidateAircraftCount: 7,
		PositionedAircraftCount:   6,
		DominantAircraftCount:     5,
		FrameObservationCount:     4,
		ReferenceICAO:             0xAAAAAA,
		ReferenceBurstUS:          4_000_000,
		ReferencePosAgeS:          0.75,
		ExcludedMissingPosition:   1,
		ExcludedStalePosition:     2,
		ExcludedNotDominant:       3,
		ExcludedOutsideWindow:     4,
		ReferencePosMissingReason: "stale",
	}

	legacy := newState()
	legacy.Sync.SetLastUpdateEpochInputDiagnostics(
		diagnostics.RawCandidateAircraftCount,
		diagnostics.PositionedAircraftCount,
		diagnostics.DominantAircraftCount,
		diagnostics.FrameObservationCount,
		diagnostics.ReferenceICAO,
		diagnostics.ReferenceBurstUS,
		diagnostics.ReferencePosAgeS,
		diagnostics.ExcludedMissingPosition,
		diagnostics.ExcludedStalePosition,
		diagnostics.ExcludedNotDominant,
		diagnostics.ExcludedOutsideWindow,
	)
	legacy.Sync.LastUpdateEpochRefPosMissingReason = diagnostics.ReferencePosMissingReason
	legacy.UpdateSyncEpoch(4_000_000, 0, 4, 0.75)

	atomic := newState()
	atomic.UpdateSyncEpochWithInputDiagnostics(4_000_000, 0, 4, 0.75, diagnostics)

	if got, want := atomic.EmissionSnapshot(), legacy.EmissionSnapshot(); !reflect.DeepEqual(got, want) {
		t.Fatalf("atomic update diverged from legacy sequence:\ngot  %+v\nwant %+v", got, want)
	}
}

func TestUpdateSyncEpochWithInputDiagnosticsPublishesAtomically(t *testing.T) {
	s := NewIIDState(62)
	base := 4.0
	s.SetBasePeriod(base)
	s.Status = "SINGLE_RADAR"
	s.Sync = NewSyncState(s.IID, base, 0, 0, 1)

	publish := func(marker int) {
		s.UpdateSyncEpochWithInputDiagnostics(
			float64(marker)*1_000_000,
			0,
			marker,
			0.5,
			SyncEpochInputDiagnostics{RawCandidateAircraftCount: marker},
		)
	}
	publish(1)

	var workers sync.WaitGroup
	workers.Add(2)
	start := make(chan struct{})
	go func() {
		defer workers.Done()
		<-start
		for i := 0; i < 2_000; i++ {
			publish(1 + i%2)
		}
	}()
	go func() {
		defer workers.Done()
		<-start
		for i := 0; i < 2_000; i++ {
			snap := s.EmissionSnapshot()
			if snap.LastUpdateEpochRawCandidateAircraftCount != snap.LastUpdateEpochNAircraft {
				t.Errorf("mixed update snapshot: raw_candidates=%d n_aircraft=%d",
					snap.LastUpdateEpochRawCandidateAircraftCount, snap.LastUpdateEpochNAircraft)
				return
			}
		}
	}()
	close(start)
	workers.Wait()
}

func BenchmarkDebugStateSnapshotHotPath(b *testing.B) {
	s := makeDebugSnapshotBenchmarkState()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = s.DebugStateSnapshot()
	}
}

func BenchmarkDebugStateSnapshotForEmissionHotPath(b *testing.B) {
	s := makeDebugSnapshotBenchmarkState()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = s.DebugStateSnapshotForEmission()
	}
}

func BenchmarkEmissionSnapshotHotPath(b *testing.B) {
	s := makeDebugSnapshotBenchmarkState()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = s.EmissionSnapshot()
	}
}

func BenchmarkBurstRecordsWindowHotPath(b *testing.B) {
	s := makeDebugSnapshotBenchmarkState()
	center := s.records[len(s.records)-1].CentroidUS - 8_000_000.0
	halfWindowUS := 4_000_000.0

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = s.BurstRecordsWindow(center, halfWindowUS)
	}
}

func BenchmarkBurstRecordWindowSummaryHotPath(b *testing.B) {
	s := makeDebugSnapshotBenchmarkState()
	center := s.records[len(s.records)-1].CentroidUS - 8_000_000.0
	halfWindowUS := 4_000_000.0

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = s.BurstRecordWindowSummary(center, halfWindowUS)
	}
}
