// Package frame implements the per-IID sweep-frame accumulator.
//
// Stage 4: when the reference aircraft fires, open a sweep frame; collect
// non-reference aircraft observations within the sweep window; emit
// FRAME_READY when the next reference burst closes the window.
//
// All methods are called from the single ingest goroutine — no locking needed
// on the accumulator itself. The position cache and IIDState are thread-safe.
package frame

import (
	"log/slog"
	"math"
	"sync"
	"time"

	rcclock "github.com/caiusseverus/adsb-dashboard/radar-core/clock"
	rcconfig "github.com/caiusseverus/adsb-dashboard/radar-core/config"
	"github.com/caiusseverus/adsb-dashboard/radar-core/iid"
	"github.com/caiusseverus/adsb-dashboard/radar-core/output"
	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

// Accumulator constants — match sweep.py.
const (
	coSweepWindowUS               = 70_000.0        // max offset for a co-sweep burst
	phaseFamilyToleranceFraction  = 0.15            // period fraction used when coSweepWindow is narrower
	phaseFamilyHistoryMin         = 2               // minimum historical offsets for phase check
	periodMatchTolerance          = 0.15            // max period deviation for dominant-family fallback
	minFrameSeparationFraction    = 0.5             // minimum frame separation as fraction of period
	earlyReferenceFraction        = 0.98            // of a period, after which the reference starts the next sweep
	centroidHistoryMinPerICAO     = 30              // lower bound on retained centroids per ICAO
	centroidHistoryHardMaxPerICAO = 480             // hard ceiling on retained centroids per ICAO
	centroidHistoryIdleLimitUS    = 3_600_000_000.0 // an ICAO silent this long loses its history
	centroidHistorySweepEvery     = 1024            // appends between sweeps for silent ICAOs
	burstPreferenceMaxErrorDeg    = 6.0
	burstPreferenceMinGainDeg     = 2.0
)

// liveFrame is an in-progress sweep frame.
type liveFrame struct {
	periodS             float64
	refICAO             uint32
	refLat              float64
	refLon              float64
	refArrivalUS        float64
	refPosAgeS          float64
	refPositionSourceTS float64
	nAircraft           int // reference counts as 1
	observations        []protocol.FrameObservation
	seenICAOs           map[uint32]struct{}
	timing              iid.FrameTiming
	shadowTiming        iid.FrameTiming
}

// endsAt reports whether a burst belongs to a later sweep than this frame.
func (f *liveFrame) endsAt(icao uint32, centroidUS float64, refICAO uint32) bool {
	sweeps := (centroidUS - f.refArrivalUS) / (f.periodS * 1_000_000)
	return sweeps >= 1 || (sweeps >= earlyReferenceFraction && icao == f.refICAO && icao == refICAO)
}

// DiagnosticsSnapshot is a point-in-time view of frame accumulator gates/state.
type DiagnosticsSnapshot struct {
	FrameIndex                  uint32
	OpenFrame                   bool
	OpenFrameRefICAO            uint32
	OpenFrameNAircraft          int
	OpenFrameNObs               int
	LastFrameStartUS            float64
	LastGateReason              string
	LastGateICAO                uint32
	GateCounts                  map[string]uint64
	CentroidHistoryICAOCount    int
	CentroidHistoryTotal        int
	CentroidHistoryMaxPerICAO   int
	CentroidHistoryCapPerICAO   int
	CentroidHistoryCapHit       bool
	CentroidHistoryCapHitsTotal uint64
}

type stageObservation struct {
	stage    string
	duration time.Duration
}

const maxStageObservationsPerBurst = 4

// GateEarlyReference counts reference bursts dropped because the frame was still
// open and they came too early to belong to the next sweep.
const GateEarlyReference = "reference_early_frame_open"

// Accumulator manages live frame state for one IID.
type Accumulator struct {
	mu               sync.RWMutex
	iidNum           uint8
	writer           *output.Writer
	positions        *iid.PositionCache
	frameIndex       uint32
	frame            *liveFrame
	lastFrameStartUS float64
	emitFrameReady   bool
	// Optional callback invoked after each completed frame, independently of
	// whether external FRAME_READY protocol output is enabled.
	OnFrameEmitted func(*protocol.FrameReady)
	// Per-ICAO centroid history for phase-family checks.
	centroidHistory        map[uint32][]float64
	centroidHistoryCapHits uint64
	centroidAppends        uint64
	gateCounts             map[string]uint64
	lastGateReason         string
	lastGateICAO           uint32
	ObserveStage           func(stage string, dur time.Duration)
	familyTrace            []FamilyTraceEntry
	familyTraceNext        int
}

// New returns an Accumulator for the given IID.
func New(iidNum uint8, writer *output.Writer, positions *iid.PositionCache) *Accumulator {
	return &Accumulator{
		iidNum:          iidNum,
		writer:          writer,
		positions:       positions,
		emitFrameReady:  true,
		centroidHistory: make(map[uint32][]float64),
		gateCounts:      make(map[string]uint64),
	}
}

// SetFrameReadyOutputEnabled controls only external protocol delivery. Internal
// consumers registered through OnFrameEmitted continue receiving every frame.
func (a *Accumulator) SetFrameReadyOutputEnabled(enabled bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.emitFrameReady = enabled
}

// Reset clears all frame state (called on RESET_IID).
func (a *Accumulator) Reset() {
	a.mu.Lock()
	defer a.mu.Unlock()

	a.resetTimingLocked()
	a.centroidHistoryCapHits = 0
	a.centroidAppends = 0
	a.gateCounts = make(map[string]uint64)
	a.lastGateReason = ""
	a.lastGateICAO = 0
	if a.familyTrace != nil {
		a.familyTrace = a.familyTrace[:0]
		a.familyTraceNext = 0
	}
}

// ResetTiming drops the open frame and burst history when the event clock steps
// back. Counters continue.
func (a *Accumulator) ResetTiming() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.resetTimingLocked()
}

func (a *Accumulator) resetTimingLocked() {
	a.frame = nil
	a.lastFrameStartUS = 0
	clear(a.centroidHistory)
}

// OnBurst processes one fired burst. state provides the current period,
// reference ICAO, and family membership.
func (a *Accumulator) OnBurst(
	icao uint32,
	centroidUS float64,
	nReplies int,
	sigPtr *float64,
	state *iid.IIDState,
) {
	a.OnBurstContext(
		icao,
		centroidUS,
		nReplies,
		sigPtr,
		state.FrameStateSnapshot(icao),
		a.positions.SnapshotAt(icao, rcclock.Now()),
	)
}

// OnBurstContext processes one fired burst using immutable state and position
// inputs captured before the accumulator lock is acquired.
func (a *Accumulator) OnBurstContext(
	icao uint32,
	centroidUS float64,
	nReplies int,
	sigPtr *float64,
	state iid.FrameStateSnapshot,
	position iid.PositionSnapshot,
	trace ...*BurstTraceContext,
) {
	var emitted *protocol.FrameReady
	var stages [maxStageObservationsPerBurst]stageObservation
	stageCount := 0
	var observer func(stage string, dur time.Duration)
	var onFrameEmitted func(*protocol.FrameReady)
	var emitFrameReady bool
	var burstTrace *BurstTraceContext
	if len(trace) > 0 {
		burstTrace = trace[0]
	}

	func() {
		a.mu.Lock()
		defer a.mu.Unlock()

		observer = a.ObserveStage
		onFrameEmitted = a.OnFrameEmitted
		emitFrameReady = a.emitFrameReady
		a.onBurstLocked(
			icao,
			centroidUS,
			nReplies,
			sigPtr,
			state,
			position,
			burstTrace,
			&emitted,
			&stages,
			&stageCount,
		)
	}()

	if emitted != nil {
		if emitFrameReady {
			a.writer.SendFrameReady(emitted)
		}
		if onFrameEmitted != nil {
			onFrameEmitted(emitted)
		}
	}
	if observer != nil {
		for i := 0; i < stageCount; i++ {
			observer(stages[i].stage, stages[i].duration)
		}
	}
}

func (a *Accumulator) onBurstLocked(
	icao uint32,
	centroidUS float64,
	nReplies int,
	sigPtr *float64,
	state iid.FrameStateSnapshot,
	position iid.PositionSnapshot,
	trace *BurstTraceContext,
	emitted **protocol.FrameReady,
	stages *[maxStageObservationsPerBurst]stageObservation,
	stageCount *int,
) {
	// Append to centroid history first — used by phase-family check.
	a.appendCentroid(icao, centroidUS)

	if !state.HasPeriod {
		a.recordGate("no_df_base_period", icao)
		return // no DF-authoritative base period — can't accumulate frames
	}
	periodS := state.PeriodS
	periodUS := periodS * 1_000_000.0

	if !state.HasReference {
		a.recordGate("no_reference", icao)
		return // no reference aircraft selected yet
	}
	refICAO := state.ReferenceICAO

	// ---- Frame end: a full period, or the reference's return just before it ----
	// The reference returns early if the period is slightly long or the aircraft
	// moves against the rotation. Dropping it would lose the next sweep.
	if a.frame != nil && a.frame.endsAt(icao, centroidUS, refICAO) {
		*emitted = a.finalizeFrameLocked(stages, stageCount)
		a.frame = nil
	}

	if icao == refICAO {
		// Reference aircraft burst — try to open a new frame.
		if a.frame != nil {
			if !a.shouldSuppressStart(centroidUS, periodUS) {
				a.recordGate(GateEarlyReference, icao)
			}
			return // frame already open; don't restart mid-sweep
		}
		tDominant := time.Now()
		matchesDominant := a.matchesDominantEligibility(icao, periodS, state.FamilyEligibility)
		appendStageObservation(stages, stageCount, "dominant_check", tDominant)
		if !matchesDominant {
			a.recordGate("ref_not_dominant", icao)
			return
		}
		// Suppress frames that start too close to the previous one.
		if a.shouldSuppressStart(centroidUS, periodUS) {
			a.recordGate("start_suppressed", icao)
			return
		}
		if !position.Fresh {
			a.frame = nil
			a.recordGate("missing_ref_position", icao)
			return // can't start frame without ref position
		}

		tMutation := time.Now()
		a.frame = &liveFrame{
			periodS:             periodS,
			refICAO:             icao,
			refLat:              position.Lat,
			refLon:              position.Lon,
			refArrivalUS:        centroidUS,
			refPosAgeS:          position.AgeS,
			refPositionSourceTS: position.SourceUnixS,
			nAircraft:           1,
			seenICAOs:           map[uint32]struct{}{icao: {}},
		}
		if state.Timing.ResidualDeg(centroidUS, position.Lat, position.Lon) <= burstPreferenceMaxErrorDeg {
			a.frame.timing = state.Timing
		}
		if a.familyTrace != nil && trace != nil {
			// The opening burst may have updated sync since the trace snapshot.
			// Freeze the earlier model only if the origin and rate still agree.
			if trace.Before.PeriodS == periodS && trace.Before.Origin == state.Timing.Origin &&
				trace.Before.PeriodS == state.Timing.PeriodS {
				a.frame.shadowTiming = trace.Before
			}
			a.recordFamilyTrace("reference_opened", icao, centroidUS, nReplies, state.FamilyEligibility, position, false, trace)
		}
		appendStageObservation(stages, stageCount, "frame_mutation", tMutation)
		a.lastFrameStartUS = centroidUS
		return
	}

	// Non-reference burst — try to add as observation.
	if a.frame == nil {
		a.recordGate("no_open_frame", icao)
		return
	}
	if centroidUS < a.frame.refArrivalUS {
		a.recordGate("predates_frame", icao)
		return // burst predates this frame
	}
	_, seen := a.frame.seenICAOs[icao]
	replacement := -1
	if seen {
		timing := a.frame.timing
		if position.Fresh && timing.PeriodS > 0 && state.Timing.PeriodS == timing.PeriodS && state.Timing.Origin == timing.Origin {
			newError := timing.ResidualDeg(centroidUS, position.Lat, position.Lon)
			if newError <= burstPreferenceMaxErrorDeg {
				for index, previous := range a.frame.observations {
					if previous.ICAO == icao && timing.ResidualDeg(previous.ArrivalUS, previous.Lat, previous.Lon)-newError >= burstPreferenceMinGainDeg {
						replacement = index
						break
					}
				}
			}
		}
		if replacement < 0 {
			a.recordGate("duplicate_icao", icao)
			if a.familyTrace != nil {
				a.recordFamilyTrace("duplicate_icao", icao, centroidUS, nReplies, state.FamilyEligibility, position, false, trace)
			}
			return
		}
	}
	tDominant := time.Now()
	matchesDominant := a.matchesDominantEligibility(icao, a.frame.periodS, state.FamilyEligibility)
	appendStageObservation(stages, stageCount, "dominant_check", tDominant)
	if !matchesDominant {
		a.recordGate("obs_not_dominant", icao)
		if a.familyTrace != nil {
			a.recordFamilyTrace("obs_not_dominant", icao, centroidUS, nReplies, state.FamilyEligibility, position, replacement >= 0, trace)
		}
		return
	}
	tPhase := time.Now()
	matchesPhase := a.matchesPhaseFamily(a.frame.refICAO, a.frame.refArrivalUS, icao, centroidUS, a.frame.periodS*1_000_000)
	appendStageObservation(stages, stageCount, "phase_check", tPhase)
	if !matchesPhase {
		a.recordGate("phase_mismatch", icao)
		if a.familyTrace != nil {
			a.recordFamilyTrace("phase_mismatch", icao, centroidUS, nReplies, state.FamilyEligibility, position, replacement >= 0, trace)
		}
		return
	}
	if !position.Fresh {
		a.recordGate("missing_obs_position", icao)
		return // no position for this aircraft
	}
	if a.familyTrace != nil {
		a.recordFamilyTrace("observation_admitted", icao, centroidUS, nReplies, state.FamilyEligibility, position, replacement >= 0, trace)
	}

	posAgeS := float32(position.AgeS)

	nR := nReplies
	if nR > 255 {
		nR = 255
	}
	tMutation := time.Now()
	observation := protocol.FrameObservation{
		ICAO:             icao,
		Lat:              position.Lat,
		Lon:              position.Lon,
		ArrivalUS:        centroidUS,
		NReplies:         uint8(nR),
		PosAgeS:          posAgeS,
		Interpolated:     false,
		PositionSourceTS: position.SourceUnixS,
	}
	if replacement >= 0 {
		// Keep observations in ingest order when the later burst wins.
		copy(a.frame.observations[replacement:], a.frame.observations[replacement+1:])
		a.frame.observations[len(a.frame.observations)-1] = observation
		a.recordGate("duplicate_timing_preferred", icao)
		appendStageObservation(stages, stageCount, "frame_mutation", tMutation)
		return
	}
	a.frame.observations = append(a.frame.observations, observation)
	a.frame.seenICAOs[icao] = struct{}{}
	a.frame.nAircraft++
	appendStageObservation(stages, stageCount, "frame_mutation", tMutation)
}

// finalizeFrameLocked closes the current frame and prepares FRAME_READY if
// sufficient. The caller emits the message after releasing a.mu.
func (a *Accumulator) finalizeFrameLocked(
	stages *[maxStageObservationsPerBurst]stageObservation,
	stageCount *int,
) (msg *protocol.FrameReady) {
	tFinalize := time.Now()
	defer func() {
		appendStageObservation(stages, stageCount, "frame_finalisation", tFinalize)
	}()
	f := a.frame
	if f == nil {
		return nil
	}
	nAircraft := f.nAircraft
	if nAircraft < 3 {
		a.recordGate("insufficient_aircraft", f.refICAO)
		return nil // insufficient — discard without emitting
	}
	quality := "marginal"
	if nAircraft >= 4 {
		quality = "good"
	}

	a.frameIndex++
	a.recordGate("frame_emitted", f.refICAO)
	slog.Info("radar-core: FRAME_READY emitted",
		"iid", a.iidNum,
		"frame", a.frameIndex,
		"quality", quality,
		"n_aircraft", nAircraft,
		"ref_icao", f.refICAO,
	)
	refPosAgeF32 := float32(f.refPosAgeS)
	return &protocol.FrameReady{
		MsgType:             protocol.MsgFrameReady,
		IID:                 a.iidNum,
		FrameIndex:          a.frameIndex,
		PeriodS:             f.periodS,
		RefICAO:             f.refICAO,
		RefLat:              f.refLat,
		RefLon:              f.refLon,
		RefArrivalUS:        f.refArrivalUS,
		RefPosAgeS:          &refPosAgeF32,
		RefInterpolated:     false,
		RefPositionSourceTS: f.refPositionSourceTS,
		Observations:        f.observations,
		Quality:             quality,
	}
}

func appendStageObservation(
	stages *[maxStageObservationsPerBurst]stageObservation,
	stageCount *int,
	stage string,
	started time.Time,
) {
	if *stageCount >= len(stages) {
		return
	}
	stages[*stageCount] = stageObservation{
		stage:    stage,
		duration: time.Since(started),
	}
	*stageCount = *stageCount + 1
}

// appendCentroid adds a centroid to the per-ICAO history, capping at max size.
func (a *Accumulator) appendCentroid(icao uint32, centroidUS float64) {
	hist := a.centroidHistory[icao]
	hist = append(hist, centroidUS)
	capPerICAO := a.centroidHistoryCapPerICAO()
	if len(hist) > capPerICAO {
		dropped := len(hist) - capPerICAO
		hist = hist[dropped:]
		a.centroidHistoryCapHits += uint64(dropped)
	}
	a.centroidHistory[icao] = hist
	a.centroidAppends++
	if a.centroidAppends%centroidHistorySweepEvery == 0 {
		a.dropSilentCentroidHistory(centroidUS)
	}
}

// dropSilentCentroidHistory forgets aircraft whose newest centroid is more than
// centroidHistoryIdleLimitUS before nowUS. Per-ICAO lists are capped, but the
// map would otherwise keep every aircraft seen since the last Reset.
func (a *Accumulator) dropSilentCentroidHistory(nowUS float64) {
	for icao, hist := range a.centroidHistory {
		if len(hist) == 0 || hist[len(hist)-1] < nowUS-centroidHistoryIdleLimitUS {
			delete(a.centroidHistory, icao)
		}
	}
}

func (a *Accumulator) centroidHistoryCapPerICAO() int {
	cfgCap := rcconfig.Get().CentroidHistoryMaxPerICAO
	if cfgCap < centroidHistoryMinPerICAO {
		return centroidHistoryMinPerICAO
	}
	if cfgCap > centroidHistoryHardMaxPerICAO {
		return centroidHistoryHardMaxPerICAO
	}
	return cfgCap
}

// matchesDominant checks whether an ICAO belongs to the dominant period family.
// Falls back to burst-history-based check when family snapshot is not yet available.
func (a *Accumulator) matchesDominant(icao uint32, periodS float64, family *iid.ICAOFamily) bool {
	return a.matchesDominantEligibility(icao, periodS, iid.ClassifyFamily(family, icao))
}

func (a *Accumulator) matchesDominantEligibility(
	icao uint32,
	periodS float64,
	eligibility iid.FamilyEligibility,
) bool {
	switch eligibility {
	case iid.FamilyEligible:
		return true
	case iid.FamilyIneligible:
		return false
	}
	// Fallback: check burst history median period.
	hist := a.centroidHistory[icao]
	if len(hist) < 4 {
		return false // insufficient history — conservative reject
	}
	sorted := sortedCopy(hist)
	var intervalsS []float64
	for i := 0; i < len(sorted)-1; i++ {
		iv := (sorted[i+1] - sorted[i]) / 1_000_000.0
		if iv > 0.5 && iv < 30.0 {
			intervalsS = append(intervalsS, iv)
		}
	}
	if len(intervalsS) < 2 {
		return false
	}
	med := median(intervalsS)
	return math.Abs(med-periodS)/periodS <= periodMatchTolerance
}

// matchesPhaseFamily checks that icao's burst is consistent with being in the
// same sweep as refICAO at refArrivalUS. Port of _burst_matches_reference_phase_family().
func (a *Accumulator) matchesPhaseFamily(refICAO uint32, refArrivalUS float64, icao uint32, burstUS, periodUS float64) bool {
	if icao == refICAO || periodUS <= 0 {
		return true
	}
	refHist := a.centroidHistory[refICAO]
	icaoHist := a.centroidHistory[icao]
	if len(refHist) == 0 || len(icaoHist) == 0 {
		return true // insufficient history — optimistic accept
	}

	toleranceUS := math.Max(coSweepWindowUS, periodUS*phaseFamilyToleranceFraction)

	var priorRefs []float64
	for _, c := range refHist {
		if c < refArrivalUS {
			priorRefs = append(priorRefs, c)
		}
	}
	var priorObs []float64
	for _, c := range icaoHist {
		if c < burstUS {
			priorObs = append(priorObs, c)
		}
	}
	if len(priorRefs) == 0 || len(priorObs) < phaseFamilyHistoryMin {
		return true
	}

	// Offsets are signed, within half a sweep either side of the reference, so
	// an aircraft on the reference's bearing that replies sometimes just before
	// it and sometimes just after has a median offset near zero, not half a sweep.
	offsets := make([]float64, 0, len(priorObs))
	for _, obs := range priorObs {
		offsets = append(offsets, signedSweepOffset(obs-nearestInSlice(priorRefs, obs), periodUS))
	}
	expectedOffset := circularMedianOffset(offsets, periodUS)
	delta := signedSweepOffset(burstUS-refArrivalUS-expectedOffset, periodUS)
	return math.Abs(delta) <= toleranceUS
}

// signedSweepOffset wraps offsetUS into [-periodUS/2, periodUS/2).
func signedSweepOffset(offsetUS, periodUS float64) float64 {
	wrapped := math.Mod(offsetUS+periodUS/2, periodUS)
	if wrapped < 0 {
		wrapped += periodUS
	}
	return wrapped - periodUS/2
}

// circularMedianOffset is the median of offsets around the sweep: each is
// unwrapped against their circular mean before the ordinary median is taken.
func circularMedianOffset(offsets []float64, periodUS float64) float64 {
	var sinSum, cosSum float64
	for _, offset := range offsets {
		angle := 2 * math.Pi * offset / periodUS
		sinSum += math.Sin(angle)
		cosSum += math.Cos(angle)
	}
	center := math.Atan2(sinSum, cosSum) * periodUS / (2 * math.Pi)
	unwrapped := make([]float64, len(offsets))
	for i, offset := range offsets {
		unwrapped[i] = center + signedSweepOffset(offset-center, periodUS)
	}
	return signedSweepOffset(median(unwrapped), periodUS)
}

// shouldSuppressStart returns true if a new frame would start too soon
// after the previous one (prevents back-to-back duplicates).
func (a *Accumulator) shouldSuppressStart(startUS, periodUS float64) bool {
	if a.lastFrameStartUS == 0 {
		return false
	}
	return (startUS - a.lastFrameStartUS) < periodUS*minFrameSeparationFraction
}

func (a *Accumulator) recordGate(reason string, icao uint32) {
	a.gateCounts[reason]++
	a.lastGateReason = reason
	a.lastGateICAO = icao
	count := a.gateCounts[reason]
	if count == 1 || count%1000 == 0 {
		slog.Info("radar-core: frame accumulator gate",
			"iid", a.iidNum,
			"reason", reason,
			"count", count,
			"icao", icao,
		)
	}
}

// Diagnostics returns a coherent copy of the current gate counters and frame
// state. Snapshot workers call this concurrently with the ingest goroutine.
func (a *Accumulator) Diagnostics() DiagnosticsSnapshot {
	a.mu.RLock()
	defer a.mu.RUnlock()

	diag := DiagnosticsSnapshot{
		FrameIndex:       a.frameIndex,
		OpenFrame:        a.frame != nil,
		LastFrameStartUS: a.lastFrameStartUS,
		LastGateReason:   a.lastGateReason,
		LastGateICAO:     a.lastGateICAO,
		GateCounts:       make(map[string]uint64, len(a.gateCounts)),
	}
	if a.frame != nil {
		diag.OpenFrameRefICAO = a.frame.refICAO
		diag.OpenFrameNAircraft = a.frame.nAircraft
		diag.OpenFrameNObs = len(a.frame.observations)
	}
	diag.CentroidHistoryCapPerICAO = a.centroidHistoryCapPerICAO()
	diag.CentroidHistoryICAOCount = len(a.centroidHistory)
	diag.CentroidHistoryCapHitsTotal = a.centroidHistoryCapHits
	for _, hist := range a.centroidHistory {
		n := len(hist)
		diag.CentroidHistoryTotal += n
		if n > diag.CentroidHistoryMaxPerICAO {
			diag.CentroidHistoryMaxPerICAO = n
		}
	}
	diag.CentroidHistoryCapHit = diag.CentroidHistoryMaxPerICAO >= diag.CentroidHistoryCapPerICAO
	for k, v := range a.gateCounts {
		diag.GateCounts[k] = v
	}
	return diag
}

// --- small helpers ---

func nearestInSlice(vals []float64, target float64) float64 {
	best := vals[0]
	bestDist := math.Abs(target - best)
	for _, v := range vals[1:] {
		d := math.Abs(target - v)
		if d < bestDist {
			bestDist = d
			best = v
		}
	}
	return best
}

func sortedCopy(vals []float64) []float64 {
	cp := make([]float64, len(vals))
	copy(cp, vals)
	// Simple insertion sort — lists are short (bounded centroid history).
	for i := 1; i < len(cp); i++ {
		v := cp[i]
		j := i - 1
		for j >= 0 && cp[j] > v {
			cp[j+1] = cp[j]
			j--
		}
		cp[j+1] = v
	}
	return cp
}

func median(vals []float64) float64 {
	n := len(vals)
	if n == 0 {
		return 0
	}
	cp := sortedCopy(vals)
	if n%2 == 0 {
		return (cp[n/2-1] + cp[n/2]) / 2
	}
	return cp[n/2]
}
