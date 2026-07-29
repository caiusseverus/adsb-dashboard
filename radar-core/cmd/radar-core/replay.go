package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"reflect"
	"sort"
	"strings"
	"sync"
	"time"

	rcclock "github.com/caiusseverus/adsb-dashboard/radar-core/clock"
	rcconfig "github.com/caiusseverus/adsb-dashboard/radar-core/config"
	"github.com/caiusseverus/adsb-dashboard/radar-core/iid"
	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

var replayIgnoredFields = []string{
	"wall_clock_timestamps",
	"profiling_metrics",
	"queue_metrics",
	"writer_metrics",
	"snapshot_age",
	"runtime_rates",
	"scheduling_counters",
	"memory_addresses",
	"map_iteration_order",
}

type replayFixture struct {
	Version     int              `json:"version"`
	Description string           `json:"description,omitempty"`
	StartUnixS  float64          `json:"start_unix_s"`
	Steps       []replayStep     `json:"steps"`
	Metadata    map[string]any   `json:"metadata,omitempty"`
	Limitations []string         `json:"limitations,omitempty"`
}

type replayStep struct {
	Kind           string             `json:"kind"`
	Label          string             `json:"label,omitempty"`
	AtUnixS        *float64           `json:"at_unix_s,omitempty"`
	AdvanceMS      *float64           `json:"advance_ms,omitempty"`
	Capture        bool               `json:"capture,omitempty"`
	SeedProfile    string             `json:"seed_profile,omitempty"`
	IID            *uint8             `json:"iid,omitempty"`
	ICAO           *uint32            `json:"icao,omitempty"`
	ArrivalUS      *float64           `json:"arrival_us,omitempty"`
	SignalDBFS     *float32           `json:"signal_dbfs,omitempty"`
	Lat            *float64           `json:"lat,omitempty"`
	Lon            *float64           `json:"lon,omitempty"`
	AltFt          *int32             `json:"alt_ft,omitempty"`
	TS             *float64           `json:"ts,omitempty"`
	Key            string             `json:"key,omitempty"`
	Value          any                `json:"value,omitempty"`
	Events         []replayRadarEvent `json:"events,omitempty"`
	ReferenceICAO  *uint32            `json:"reference_icao,omitempty"`
}

type replayRadarEvent struct {
	IID        uint8    `json:"iid"`
	ICAO       uint32   `json:"icao"`
	ArrivalUS  float64  `json:"arrival_us"`
	SignalDBFS *float32 `json:"signal_dbfs,omitempty"`
}

type semanticOutput struct {
	FixturePath  string               `json:"fixture_path"`
	Description  string               `json:"description,omitempty"`
	Ignored      []string             `json:"ignored_fields"`
	Limitations  []string             `json:"limitations"`
	Checkpoints  []semanticCheckpoint `json:"checkpoints"`
	Emissions    []semanticEmission   `json:"emissions"`
}

type semanticCheckpoint struct {
	StepIndex int                `json:"step_index"`
	Label     string             `json:"label"`
	ClockUnix float64            `json:"clock_unix_s"`
	States    []semanticIIDState `json:"states"`
}

type semanticEmission struct {
	StepIndex int              `json:"step_index"`
	IID       uint8            `json:"iid"`
	Fields    semanticEmitted  `json:"fields"`
}

type semanticIIDState struct {
	IID                                  uint8   `json:"iid"`
	Status                               string  `json:"status"`
	PeriodS                              float64 `json:"period_s"`
	PeriodSource                         string  `json:"period_source"`
	OperationalPeriodS                   float64 `json:"operational_period_s"`
	OperationalPeriodSource              string  `json:"operational_period_source"`
	RefinedState                         string  `json:"refined_state"`
	RefinedStateReason                   string  `json:"refined_state_reason"`
	CandidateDeltaS                      float64 `json:"candidate_delta_s"`
	LockedDeltaS                         float64 `json:"locked_delta_s"`
	CandidateLockEligible                bool    `json:"candidate_lock_eligible"`
	CandidateInternalGateFirstFailed     string  `json:"candidate_internal_gate_first_failed"`
	Holdover                             bool    `json:"holdover"`
	HoldoverReason                       string  `json:"holdover_reason"`
	ReacquireDecision                    string  `json:"reacquire_decision"`
	ReacquireDecisionReason              string  `json:"reacquire_decision_reason"`
	ReacquireFirstFailedGate             string  `json:"reacquire_first_failed_gate"`
	HardResidualRejects                  uint64  `json:"hard_residual_rejects"`
	HardBoundReason                      string  `json:"hard_bound_reason"`
	DF11VerificationState                string  `json:"df11_verification_state"`
	DF11VerificationReason               string  `json:"df11_verification_reason"`
	DF11VerificationConfidence           string  `json:"df11_verification_confidence"`
	DF11VerificationSampleCount          int     `json:"df11_verification_sample_count"`
	DF11VerificationScoreDelta           float64 `json:"df11_verification_score_delta"`
	GoReadinessState                     string  `json:"go_readiness_state"`
	GoReadinessReason                    string  `json:"go_readiness_reason"`
	GoReadinessBlockingGate              string  `json:"go_readiness_blocking_gate"`
	RefinedLockAcquired                  bool    `json:"refined_lock_acquired"`
	RefinedLockLost                      bool    `json:"refined_lock_lost"`
	RefinedLockReason                    string  `json:"refined_lock_reason"`
	RefinedLockLostReason                string  `json:"refined_lock_lost_reason"`
	SyncHoldover                         bool    `json:"sync_holdover"`
	LastUpdateEpochRejectReason          string  `json:"last_update_epoch_reject_reason"`
	LastUpdateEpochOutcome               string  `json:"last_update_epoch_outcome"`
	RefinedDegradedReason                string  `json:"refined_degraded_reason"`
	RefinementStatusRaw                  string  `json:"refinement_status_raw"`
	RefinementStatusDisplay              string  `json:"refinement_status_display"`
	RefinementGateFirstFailed            string  `json:"refinement_gate_first_failed"`
	ReacquireSupportObservationCount     int     `json:"reacquire_support_observation_count"`
	ReacquireSupportICAOCount            int     `json:"reacquire_support_icao_count"`
}

type semanticEmitted struct {
	Revision                             uint32  `json:"revision"`
	Status                               string  `json:"status"`
	PeriodS                              float64 `json:"period_s"`
	PeriodSource                         string  `json:"period_source"`
	OperationalPeriodS                   float64 `json:"operational_period_s"`
	OperationalPeriodSource              string  `json:"operational_period_source"`
	RefinedState                         string  `json:"refined_state"`
	RefinedStateReason                   string  `json:"refined_state_reason"`
	CandidateDeltaS                      float64 `json:"candidate_delta_s"`
	LockedDeltaS                         float64 `json:"locked_delta_s"`
	CandidateLockEligible                bool    `json:"candidate_lock_eligible"`
	CandidateInternalGateFirstFailed     string  `json:"candidate_internal_gate_first_failed"`
	HoldoverReason                       string  `json:"holdover_reason"`
	ReacquireDecision                    string  `json:"reacquire_decision"`
	ReacquireDecisionReason              string  `json:"reacquire_decision_reason"`
	ReacquireFirstFailedGate             string  `json:"reacquire_first_failed_gate"`
	DF11VerificationState                string  `json:"df11_verification_state"`
	DF11VerificationReason               string  `json:"df11_verification_reason"`
	DF11VerificationConfidence           string  `json:"df11_verification_confidence"`
	DF11VerificationSampleCount          uint16  `json:"df11_verification_sample_count"`
	DF11VerificationScoreDelta           float64 `json:"df11_verification_score_delta"`
	GoReadinessState                     string  `json:"go_readiness_state"`
	GoReadinessReason                    string  `json:"go_readiness_reason"`
	GoReadinessBlockingGate              string  `json:"go_readiness_blocking_gate"`
	RefinedLockAcquired                  bool    `json:"refined_lock_acquired"`
	RefinedLockLost                      bool    `json:"refined_lock_lost"`
	RefinedLockReason                    string  `json:"refined_lock_reason"`
	RefinedLockLostReason                string  `json:"refined_lock_lost_reason"`
	SyncHoldover                         bool    `json:"sync_holdover"`
	LastUpdateEpochRejectReason          string  `json:"last_update_epoch_reject_reason"`
	LastUpdateEpochOutcome               string  `json:"last_update_epoch_outcome"`
}

type replayDiff struct {
	MatchedRows      int            `json:"matched_rows"`
	MismatchedRows   int            `json:"mismatched_rows"`
	FirstMismatch    string         `json:"first_mismatch,omitempty"`
	FieldSummary     map[string]int `json:"field_mismatch_summary"`
	PerIIDSummary    map[string]int `json:"per_iid_mismatch_summary"`
	IgnoredFields    []string       `json:"allowed_ignored_fields"`
	Details          []string       `json:"details,omitempty"`
}

type replayCaptureConn struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (c *replayCaptureConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.buf.Write(p)
}

func (c *replayCaptureConn) Read(_ []byte) (int, error)         { return 0, io.EOF }
func (c *replayCaptureConn) Close() error                       { return nil }
func (c *replayCaptureConn) LocalAddr() net.Addr                { return nil }
func (c *replayCaptureConn) RemoteAddr() net.Addr               { return nil }
func (c *replayCaptureConn) SetDeadline(_ time.Time) error      { return nil }
func (c *replayCaptureConn) SetReadDeadline(_ time.Time) error  { return nil }
func (c *replayCaptureConn) SetWriteDeadline(_ time.Time) error { return nil }

func (c *replayCaptureConn) bytes() []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]byte(nil), c.buf.Bytes()...)
}

func loadReplayFixture(path string) (*replayFixture, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var fixture replayFixture
	if err := json.Unmarshal(raw, &fixture); err == nil && len(fixture.Steps) > 0 {
		if fixture.Version == 0 {
			fixture.Version = 1
		}
		return &fixture, nil
	}

	lines := bytes.Split(raw, []byte{'\n'})
	if len(lines) == 0 {
		return nil, errors.New("empty replay fixture")
	}
	for _, line := range lines {
		line = bytes.TrimSpace(line)
		if len(line) == 0 {
			continue
		}
		var header struct {
			Version     int     `json:"version"`
			Description string  `json:"description"`
			StartUnixS  float64 `json:"start_unix_s"`
		}
		if fixture.Version == 0 {
			if err := json.Unmarshal(line, &header); err == nil && header.Version != 0 {
				fixture.Version = header.Version
				fixture.Description = header.Description
				fixture.StartUnixS = header.StartUnixS
				continue
			}
		}
		var step replayStep
		if err := json.Unmarshal(line, &step); err != nil {
			return nil, err
		}
		fixture.Steps = append(fixture.Steps, step)
	}
	if fixture.Version == 0 {
		fixture.Version = 1
	}
	if fixture.StartUnixS == 0 {
		fixture.StartUnixS = float64(time.Now().UTC().Unix())
	}
	return &fixture, nil
}

func runReplayFixture(path string) (*semanticOutput, error) {
	fixture, err := loadReplayFixture(path)
	if err != nil {
		return nil, err
	}
	start := time.Unix(0, int64(fixture.StartUnixS*1e9)).UTC()
	manual := rcclock.NewManual(start)
	restore := rcclock.Set(manual)
	defer restore()
	restoreConfig := rcconfig.SetForTest(rcconfig.Defaults())
	defer restoreConfig()

	engine := newEngine()
	defer engine.writer.Close()
	conn := &replayCaptureConn{}
	engine.writer.SetConn(conn)

	out := &semanticOutput{
		FixturePath: path,
		Description: fixture.Description,
		Ignored:     append([]string(nil), replayIgnoredFields...),
		Limitations: append([]string(nil), fixture.Limitations...),
	}

	decodedOffset := 0
	for idx, step := range fixture.Steps {
		advanceReplayClock(manual, step)
		if err := applyReplayStep(engine, step); err != nil {
			return nil, fmt.Errorf("step %d (%s): %w", idx, step.Kind, err)
		}
		waitForReplayWriter(conn)
		emissions, nextOffset, err := decodeReplayEmissions(conn.bytes(), decodedOffset, idx)
		if err != nil {
			return nil, fmt.Errorf("step %d emission decode: %w", idx, err)
		}
		out.Emissions = append(out.Emissions, emissions...)
		decodedOffset = nextOffset
		if step.Capture || step.Kind == "checkpoint" {
			out.Checkpoints = append(out.Checkpoints, semanticCheckpoint{
				StepIndex: idx,
				Label:     checkpointLabel(step, idx),
				ClockUnix: rcclock.UnixSeconds(),
				States:    collectSemanticStates(engine),
			})
		}
	}

	return out, nil
}

func advanceReplayClock(manual *rcclock.Manual, step replayStep) {
	if step.AtUnixS != nil {
		manual.AdvanceTo(time.Unix(0, int64(*step.AtUnixS*1e9)).UTC())
		return
	}
	if step.AdvanceMS != nil {
		manual.Advance(time.Duration(*step.AdvanceMS * float64(time.Millisecond)))
	}
}

func applyReplayStep(engine *engine, step replayStep) error {
	switch step.Kind {
	case "checkpoint":
		return nil
	case "seed_profile":
		return applySeedProfile(engine, step)
	case "position_update":
		if step.ICAO == nil || step.Lat == nil || step.Lon == nil || step.TS == nil {
			return errors.New("position_update requires icao, lat, lon, ts")
		}
		engine.onPositionUpdate(&protocol.PositionUpdate{
			MsgType: protocol.MsgPositionUpdate,
			ICAO:    *step.ICAO,
			Lat:     *step.Lat,
			Lon:     *step.Lon,
			AltFt:   step.AltFt,
			TS:      *step.TS,
		})
		return nil
	case "config_update":
		engine.onConfigUpdate(&protocol.ConfigUpdate{
			MsgType: protocol.MsgConfigUpdate,
			Key:     step.Key,
			Value:   step.Value,
		})
		return nil
	case "reset_iid":
		if step.IID == nil {
			return errors.New("reset_iid requires iid")
		}
		engine.onResetIID(&protocol.ResetIID{MsgType: protocol.MsgResetIID, IID: *step.IID})
		return nil
	case "radar_event":
		if step.IID == nil || step.ICAO == nil || step.ArrivalUS == nil {
			return errors.New("radar_event requires iid, icao, arrival_us")
		}
		engine.onRadarEvent(&protocol.RadarEvent{
			MsgType:    protocol.MsgRadarEvent,
			IID:        *step.IID,
			ICAO:       *step.ICAO,
			ArrivalUS:  *step.ArrivalUS,
			SignalDBFS: step.SignalDBFS,
		})
		return nil
	case "radar_event_batch":
		for _, event := range step.Events {
			evt := event
			engine.onRadarEvent(&protocol.RadarEvent{
				MsgType:    protocol.MsgRadarEvent,
				IID:        evt.IID,
				ICAO:       evt.ICAO,
				ArrivalUS:  evt.ArrivalUS,
				SignalDBFS: evt.SignalDBFS,
			})
		}
		return nil
	default:
		return fmt.Errorf("unsupported step kind %q", step.Kind)
	}
}

func applySeedProfile(engine *engine, step replayStep) error {
	if step.IID == nil {
		return errors.New("seed_profile requires iid")
	}
	iidNum := *step.IID
	engine.mapMu.Lock()
	state, ok := engine.states[iidNum]
	if !ok {
		state = iid.NewIIDState(iidNum)
		engine.states[iidNum] = state
	}
	engine.mapMu.Unlock()
	switch step.SeedProfile {
	case "base_operational":
		ref := uint32(0xAA0001)
		state.SetBasePeriod(4.0)
		state.RefICAO = &ref
		state.UpdateSyncEpoch(4_000_000.0, 90.0, 4, 0.5)
		if state.Sync != nil {
			state.Sync.CurrentReferenceICAO = ref
		}
		engine.positions.Update(ref, 51.5, -0.1, nil, rcclock.UnixSeconds())
	case "candidate_observing":
		ref := uint32(0xAA0002)
		state.SetBasePeriod(4.0)
		state.RefICAO = &ref
		state.UpdateSyncEpoch(4_000_000.0, 100.0, 4, 0.5)
		if state.Sync != nil {
			state.Sync.CurrentReferenceICAO = ref
			state.Sync.CandidateDeltaS = 0.0008
			state.Sync.PeriodDeltaS = state.Sync.CandidateDeltaS
			state.Sync.RefinedState = iid.RefinedStateCandidateObserving
			state.Sync.RefinedStateReason = "strict_gate_failed"
			state.Sync.CandidateInternalGatePass = false
			state.Sync.CandidateInternalGateFirstFailed = "candidate_strict_gate"
			state.Sync.CandidateLockEligible = false
			state.Sync.CandidateObservingStartedUnix = rcclock.UnixSeconds() - 5.0
		}
	case "candidate_verifying_df11_worse":
		ref := uint32(0xAA0003)
		state.SetBasePeriod(4.0)
		state.RefICAO = &ref
		state.UpdateSyncEpoch(4_000_000.0, 110.0, 4, 0.5)
		if state.Sync != nil {
			state.Sync.CurrentReferenceICAO = ref
			state.Sync.CandidateDeltaS = 0.0012
			state.Sync.PeriodDeltaS = state.Sync.CandidateDeltaS
			state.Sync.RefinedState = iid.RefinedStateCandidateVerifying
			state.Sync.RefinedStateReason = "df11_refined_worse_than_base"
			state.Sync.CandidateInternalGatePass = true
			state.Sync.CandidateLockEligible = true
			state.Sync.SetDF11VerificationResult(iid.DF11VerificationRefinedWorse, "ok", "high", 48, 8.0, 12.0)
		}
	case "holdover_reacquire_ready":
		ref := uint32(0xAA0004)
		state.SetBasePeriod(4.0)
		state.RefICAO = &ref
		state.UpdateSyncEpoch(4_000_000.0, 120.0, 4, 0.5)
		if state.Sync != nil {
			state.Sync.CurrentReferenceICAO = ref
			state.Sync.Holdover = true
			state.Sync.RefinedState = iid.RefinedStateHoldover
			state.Sync.RefinedStateReason = "hard_residual_reject_holdover"
			state.Sync.HoldoverReason = "hard_residual_reject_holdover"
			state.Sync.HoldoverEnteredUnix = rcclock.UnixSeconds() - 2.0
			state.Sync.ConsecutiveHardResidualRejects = 3
			state.Sync.ReacquireSupportObservationCount = 24
			state.Sync.ReacquireSupportICAOCount = 4
			state.Sync.ReacquireExitDecision = "reacquired_provisional"
			state.Sync.ReacquireExitDecisionReason = "reacquire_all_gates_passed"
			state.Sync.ReacquireHardRejectConditionOK = true
			state.Sync.ReacquireFitSupportOK = true
			state.Sync.ReacquireAircraftCountOK = true
			state.Sync.ReacquireRefPositionPresent = true
			state.Sync.ReacquireRefPosFresh = true
			state.Sync.ReacquireRefPosAgeS = 0.5
			state.Sync.ReacquireRefPosAgeLimitS = 8.0
		}
	case "holdover_reacquire_stale":
		ref := uint32(0xAA0005)
		state.SetBasePeriod(4.0)
		state.RefICAO = &ref
		state.UpdateSyncEpoch(4_000_000.0, 130.0, 4, 0.5)
		if state.Sync != nil {
			state.Sync.CurrentReferenceICAO = ref
			state.Sync.Holdover = true
			state.Sync.RefinedState = iid.RefinedStateHoldover
			state.Sync.RefinedStateReason = "stale_reference_position"
			state.Sync.HoldoverReason = "stale_reference_position"
			state.Sync.ReacquireExitDecision = "blocked"
			state.Sync.ReacquireExitDecisionReason = "reacquire_ref_position_stale"
			state.Sync.ReacquireFirstFailedGate = "reacquire_ref_position"
			state.Sync.ReacquireRefPositionPresent = true
			state.Sync.ReacquireRefPosFresh = false
			state.Sync.ReacquireRefPosAgeS = 12.0
			state.Sync.ReacquireRefPosAgeLimitS = 8.0
		}
	case "locked_safe":
		ref := uint32(0xAA0006)
		state.SetBasePeriod(4.0)
		state.RefICAO = &ref
		state.UpdateSyncEpoch(4_000_000.0, 140.0, 4, 0.5)
		if state.Sync != nil {
			state.Sync.CurrentReferenceICAO = ref
			state.Sync.CandidateDeltaS = 0.0009
			state.Sync.PeriodDeltaS = state.Sync.CandidateDeltaS
			state.Sync.LockedDeltaS = state.Sync.CandidateDeltaS
			state.Sync.RefinedState = iid.RefinedStateLocked
			state.Sync.RefinedStateReason = "df11_refined_better_than_base"
			state.Sync.RefinedLockAcquired = true
			state.Sync.RefinedLockReason = "df11_refined_better_than_base"
			state.Sync.CandidateLockEligible = true
			state.Sync.SetDF11VerificationResult(iid.DF11VerificationRefinedBetter, "ok", "high", 64, 12.0, 8.0)
		}
	default:
		return fmt.Errorf("unknown seed profile %q", step.SeedProfile)
	}
	engine.emitIIDState(iidNum, state, uint16(minInt(state.BurstRecordCount(), 65535)))
	return nil
}

func collectSemanticStates(engine *engine) []semanticIIDState {
	engine.mapMu.RLock()
	defer engine.mapMu.RUnlock()
	iids := make([]int, 0, len(engine.states))
	for iidNum := range engine.states {
		iids = append(iids, int(iidNum))
	}
	sort.Ints(iids)
	states := make([]semanticIIDState, 0, len(iids))
	for _, iidNum := range iids {
		state := engine.states[uint8(iidNum)]
		status, periodS, _, _ := state.Snapshot()
		snap := state.DebugStateSnapshotForStatus()
		syncPresent, _, _, _, _, _, _, _, _, _, syncHoldover := state.SyncProtocolSnapshot()
		goReadiness := deriveGoReadinessFieldsFromSnapshot(&snap, syncPresent, syncHoldover, engine.hysteresis[uint8(iidNum)])
		states = append(states, semanticIIDState{
			IID:                              uint8(iidNum),
			Status:                           status,
			PeriodS:                          derefFloat(periodS),
			PeriodSource:                     snap.PeriodSource,
			OperationalPeriodS:               snap.OperationalEffectivePeriodS,
			OperationalPeriodSource:          snap.OperationalPeriodSource,
			RefinedState:                     snap.RefinedState,
			RefinedStateReason:               snap.RefinedStateReason,
			CandidateDeltaS:                  snap.CandidateDeltaS,
			LockedDeltaS:                     snap.LockedDeltaS,
			CandidateLockEligible:            snap.CandidateLockEligible,
			CandidateInternalGateFirstFailed: snap.CandidateInternalGateFirstFailed,
			Holdover:                         snap.SyncHoldover,
			HoldoverReason:                   snap.HoldoverReason,
			ReacquireDecision:                snap.ReacquireExitDecision,
			ReacquireDecisionReason:          snap.ReacquireExitDecisionReason,
			ReacquireFirstFailedGate:         snap.ReacquireFirstFailedGate,
			HardResidualRejects:              snap.ConsecutiveHardResidualRejects,
			HardBoundReason:                  snap.HardBoundReason,
			DF11VerificationState:            snap.GoDF11VerificationState,
			DF11VerificationReason:           snap.GoDF11VerificationReason,
			DF11VerificationConfidence:       snap.GoDF11VerificationConfidence,
			DF11VerificationSampleCount:      snap.GoDF11VerificationSampleCount,
			DF11VerificationScoreDelta:       snap.GoDF11VerificationScoreDelta,
			GoReadinessState:                 goReadiness.State,
			GoReadinessReason:                goReadiness.Reason,
			GoReadinessBlockingGate:          goReadiness.BlockingGate,
			RefinedLockAcquired:              snap.RefinedLockAcquired,
			RefinedLockLost:                  snap.RefinedLockLost,
			RefinedLockReason:                snap.RefinedLockReason,
			RefinedLockLostReason:            snap.RefinedLockLostReason,
			SyncHoldover:                     snap.SyncHoldover,
			LastUpdateEpochRejectReason:      snap.LastUpdateEpochRejectReason,
			LastUpdateEpochOutcome:           snap.LastUpdateEpochOutcome,
			RefinedDegradedReason:            snap.RefinedDegradedReason,
			RefinementStatusRaw:              snap.RefinementStatusRaw,
			RefinementStatusDisplay:          snap.RefinementStatusDisplay,
			RefinementGateFirstFailed:        snap.RefinementGateFirstFailed,
			ReacquireSupportObservationCount: snap.ReacquireSupportObservationCount,
			ReacquireSupportICAOCount:        snap.ReacquireSupportICAOCount,
		})
	}
	return states
}

func decodeReplayEmissions(raw []byte, offset int, stepIndex int) ([]semanticEmission, int, error) {
	reader := bytes.NewReader(raw[offset:])
	emissions := []semanticEmission{}
	consumed := 0
	for reader.Len() > 0 {
		before := reader.Len()
		frame, err := protocol.ReadFrame(reader)
		if err != nil {
			return emissions, offset + consumed, nil
		}
		consumed += before - reader.Len()
		msg, err := protocol.Decode(frame)
		if err != nil {
			return nil, offset + consumed, err
		}
		iidMsg, ok := msg.(*protocol.IIDState)
		if !ok {
			continue
		}
		emissions = append(emissions, semanticEmission{
			StepIndex: stepIndex,
			IID:       iidMsg.IID,
			Fields: semanticEmitted{
				Revision:                         iidMsg.Revision,
				Status:                           iidMsg.Status,
				PeriodS:                          derefFloat(iidMsg.PeriodS),
				PeriodSource:                     iidMsg.PeriodSource,
				OperationalPeriodS:               derefFloat(iidMsg.OperationalEffectivePeriodS),
				OperationalPeriodSource:          iidMsg.OperationalPeriodSource,
				RefinedState:                     iidMsg.RefinedState,
				RefinedStateReason:               iidMsg.RefinedStateReason,
				CandidateDeltaS:                  derefFloat(iidMsg.CandidateDeltaS),
				LockedDeltaS:                     derefFloat(iidMsg.LockedDeltaS),
				CandidateLockEligible:            iidMsg.CandidateLockEligible,
				CandidateInternalGateFirstFailed: iidMsg.CandidateInternalGateFirstFailed,
				HoldoverReason:                   iidMsg.HoldoverReason,
				ReacquireDecision:                iidMsg.GoReacquireExitDecision,
				ReacquireDecisionReason:          iidMsg.GoReacquireExitDecisionReason,
				ReacquireFirstFailedGate:         iidMsg.GoReacquireFirstFailedGate,
				DF11VerificationState:            iidMsg.GoDF11VerificationState,
				DF11VerificationReason:           iidMsg.GoDF11VerificationReason,
				DF11VerificationConfidence:       iidMsg.GoDF11VerificationConfidence,
				DF11VerificationSampleCount:      iidMsg.GoDF11VerificationSampleCount,
				DF11VerificationScoreDelta:       derefFloat(iidMsg.GoDF11VerificationScoreDelta),
				GoReadinessState:                 iidMsg.GoReadinessState,
				GoReadinessReason:                iidMsg.GoReadinessReason,
				GoReadinessBlockingGate:          iidMsg.GoReadinessBlockingGate,
				RefinedLockAcquired:              iidMsg.RefinedLockAcquired,
				RefinedLockLost:                  iidMsg.RefinedLockLost,
				RefinedLockReason:                iidMsg.RefinedLockReason,
				RefinedLockLostReason:            iidMsg.RefinedLockLostReason,
				SyncHoldover:                     iidMsg.SyncHoldover,
				LastUpdateEpochRejectReason:      iidMsg.LastUpdateEpochRejectReason,
				LastUpdateEpochOutcome:           iidMsg.LastUpdateEpochOutcome,
			},
		})
	}
	return emissions, offset + consumed, nil
}

func waitForReplayWriter(conn *replayCaptureConn) {
	prevLen := -1
	stable := 0
	for i := 0; i < 40; i++ {
		curLen := len(conn.bytes())
		if curLen == prevLen {
			stable++
			if stable >= 3 {
				return
			}
		} else {
			stable = 0
			prevLen = curLen
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func checkpointLabel(step replayStep, idx int) string {
	if strings.TrimSpace(step.Label) != "" {
		return step.Label
	}
	return fmt.Sprintf("step_%03d", idx)
}

func writeReplayBaseline(path string, out *semanticOutput) error {
	data, err := json.MarshalIndent(out, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, data, 0o644)
}

func loadSemanticOutput(path string) (*semanticOutput, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var out semanticOutput
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func diffSemanticOutputs(expected *semanticOutput, actual *semanticOutput) replayDiff {
	diff := replayDiff{
		FieldSummary:  map[string]int{},
		PerIIDSummary: map[string]int{},
		IgnoredFields: append([]string(nil), replayIgnoredFields...),
	}
	normalizeSemanticOutput(expected)
	normalizeSemanticOutput(actual)
	compareCheckpointRows(&diff, expected.Checkpoints, actual.Checkpoints)
	compareEmissionRows(&diff, expected.Emissions, actual.Emissions)
	return diff
}

func normalizeSemanticOutput(out *semanticOutput) {
	for i := range out.Checkpoints {
		sort.Slice(out.Checkpoints[i].States, func(a, b int) bool {
			return out.Checkpoints[i].States[a].IID < out.Checkpoints[i].States[b].IID
		})
	}
	sort.Slice(out.Emissions, func(a, b int) bool {
		if out.Emissions[a].StepIndex != out.Emissions[b].StepIndex {
			return out.Emissions[a].StepIndex < out.Emissions[b].StepIndex
		}
		if out.Emissions[a].IID != out.Emissions[b].IID {
			return out.Emissions[a].IID < out.Emissions[b].IID
		}
		return out.Emissions[a].Fields.Revision < out.Emissions[b].Fields.Revision
	})
}

func compareCheckpointRows(diff *replayDiff, expected []semanticCheckpoint, actual []semanticCheckpoint) {
	maxLen := len(expected)
	if len(actual) > maxLen {
		maxLen = len(actual)
	}
	for idx := 0; idx < maxLen; idx++ {
		if idx >= len(expected) || idx >= len(actual) {
			recordReplayMismatch(diff, fmt.Sprintf("checkpoint[%d] missing row", idx), "", "")
			continue
		}
		if len(expected[idx].States) != len(actual[idx].States) {
			recordReplayMismatch(diff, fmt.Sprintf("checkpoint[%d] state count", idx), "", "")
			continue
		}
		for stateIdx := range expected[idx].States {
			compareFieldMaps(diff,
				fmt.Sprintf("checkpoint[%d].state[%d]", idx, stateIdx),
				fmt.Sprintf("%d", expected[idx].States[stateIdx].IID),
				structToMap(expected[idx].States[stateIdx]),
				structToMap(actual[idx].States[stateIdx]),
			)
		}
	}
}

func compareEmissionRows(diff *replayDiff, expected []semanticEmission, actual []semanticEmission) {
	maxLen := len(expected)
	if len(actual) > maxLen {
		maxLen = len(actual)
	}
	for idx := 0; idx < maxLen; idx++ {
		if idx >= len(expected) || idx >= len(actual) {
			recordReplayMismatch(diff, fmt.Sprintf("emission[%d] missing row", idx), "", "")
			continue
		}
		compareFieldMaps(diff,
			fmt.Sprintf("emission[%d]", idx),
			fmt.Sprintf("%d", expected[idx].IID),
			structToMap(expected[idx].Fields),
			structToMap(actual[idx].Fields),
		)
	}
}

func compareFieldMaps(diff *replayDiff, prefix string, iidKey string, expected map[string]any, actual map[string]any) {
	fields := map[string]struct{}{}
	for key := range expected {
		fields[key] = struct{}{}
	}
	for key := range actual {
		fields[key] = struct{}{}
	}
	keys := make([]string, 0, len(fields))
	for key := range fields {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	rowMismatch := false
	for _, key := range keys {
		if reflect.DeepEqual(expected[key], actual[key]) {
			continue
		}
		rowMismatch = true
		recordReplayMismatch(diff, fmt.Sprintf("%s.%s", prefix, key), key, iidKey)
	}
	if !rowMismatch {
		diff.MatchedRows++
	}
}

func recordReplayMismatch(diff *replayDiff, detail string, field string, iidKey string) {
	diff.MismatchedRows++
	if diff.FirstMismatch == "" {
		diff.FirstMismatch = detail
	}
	diff.Details = append(diff.Details, detail)
	if field != "" {
		diff.FieldSummary[field]++
	}
	if iidKey != "" {
		diff.PerIIDSummary[iidKey]++
	}
}

func structToMap(v any) map[string]any {
	data, _ := json.Marshal(v)
	out := map[string]any{}
	_ = json.Unmarshal(data, &out)
	return out
}

func derefFloat(v *float64) float64 {
	if v == nil {
		return 0
	}
	return *v
}
