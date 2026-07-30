package frame

import (
	"reflect"
	"testing"
	"time"

	rcclock "github.com/caiusseverus/adsb-dashboard/radar-core/clock"
	"github.com/caiusseverus/adsb-dashboard/radar-core/iid"
	"github.com/caiusseverus/adsb-dashboard/radar-core/output"
	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

type contextParityEvent struct {
	icao       uint32
	centroidUS float64
}

func frameContextState(
	hasPeriod bool,
	hasReference bool,
	refICAO uint32,
	eligible []uint32,
	ineligible []uint32,
) *iid.IIDState {
	state := iid.NewIIDState(3)
	if !hasPeriod {
		return state
	}

	const periodS = 4.0
	state.SetBasePeriod(periodS)
	if hasReference {
		ref := refICAO
		state.RefICAO = &ref
	}
	if len(eligible) == 0 && len(ineligible) == 0 {
		return state
	}

	folded := make(map[uint32]struct{}, len(eligible))
	for _, icao := range eligible {
		folded[icao] = struct{}{}
	}
	residual := make(map[uint32]struct{}, len(ineligible))
	for _, icao := range ineligible {
		residual[icao] = struct{}{}
	}
	period := periodS
	state.LastRotationModel = &iid.RotationModel{
		DominantPeriodS: &period,
		Family: &iid.ICAOFamily{
			FoldedICAOs:   folded,
			ResidualICAOs: residual,
		},
	}
	return state
}

func newParityAccumulators(
	t testing.TB,
	positions *iid.PositionCache,
) (*Accumulator, *Accumulator) {
	t.Helper()
	legacyWriter := output.NewWriter()
	contextWriter := output.NewWriter()
	t.Cleanup(legacyWriter.Close)
	t.Cleanup(contextWriter.Close)
	return New(3, legacyWriter, positions), New(3, contextWriter, positions)
}

func assertAccumulatorParity(t *testing.T, legacy, context *Accumulator) {
	t.Helper()
	legacyDiag := legacy.Diagnostics()
	contextDiag := context.Diagnostics()
	if !reflect.DeepEqual(legacyDiag, contextDiag) {
		t.Fatalf("diagnostics differ:\nlegacy:  %+v\ncontext: %+v", legacyDiag, contextDiag)
	}
}

func TestAccumulatorOnBurstContextMatchesLegacy(t *testing.T) {
	const (
		refICAO = uint32(0xAA)
		obsOne  = uint32(0xBB)
		obsTwo  = uint32(0xCC)
	)
	start := time.Unix(2_000_000_000, 0)
	manual := rcclock.NewManual(start)
	restoreClock := rcclock.Set(manual)
	t.Cleanup(restoreClock)

	tests := []struct {
		name           string
		state          func() *iid.IIDState
		positionICAOs  []uint32
		fallbackICAOs  []uint32
		events         []contextParityEvent
		wantLastGate   string
		wantOpen       bool
		wantNAircraft  int
		wantFrameCount int
	}{
		{
			name:          "no period",
			state:         func() *iid.IIDState { return frameContextState(false, false, refICAO, nil, nil) },
			positionICAOs: []uint32{refICAO},
			events:        []contextParityEvent{{refICAO, 40_000_000}},
			wantLastGate:  "no_df_base_period",
		},
		{
			name:          "no reference",
			state:         func() *iid.IIDState { return frameContextState(true, false, refICAO, nil, nil) },
			positionICAOs: []uint32{refICAO},
			events:        []contextParityEvent{{refICAO, 40_000_000}},
			wantLastGate:  "no_reference",
		},
		{
			name: "eligible reference opens",
			state: func() *iid.IIDState {
				return frameContextState(true, true, refICAO, []uint32{refICAO}, nil)
			},
			positionICAOs: []uint32{refICAO},
			events:        []contextParityEvent{{refICAO, 40_000_000}},
			wantOpen:      true,
			wantNAircraft: 1,
		},
		{
			name: "ineligible reference rejected",
			state: func() *iid.IIDState {
				return frameContextState(true, true, refICAO, nil, []uint32{refICAO})
			},
			positionICAOs: []uint32{refICAO},
			events:        []contextParityEvent{{refICAO, 40_000_000}},
			wantLastGate:  "ref_not_dominant",
		},
		{
			name:          "unknown family uses history fallback",
			state:         func() *iid.IIDState { return frameContextState(true, true, refICAO, nil, nil) },
			positionICAOs: []uint32{refICAO},
			fallbackICAOs: []uint32{refICAO},
			events:        []contextParityEvent{{refICAO, 40_000_000}},
			wantOpen:      true,
			wantNAircraft: 1,
		},
		{
			name: "open add and close",
			state: func() *iid.IIDState {
				return frameContextState(
					true,
					true,
					refICAO,
					[]uint32{refICAO, obsOne, obsTwo},
					nil,
				)
			},
			positionICAOs: []uint32{refICAO, obsOne, obsTwo},
			events: []contextParityEvent{
				{refICAO, 40_000_000},
				{obsOne, 40_500_000},
				{obsTwo, 41_000_000},
				{refICAO, 44_000_000},
			},
			wantLastGate:   "frame_emitted",
			wantOpen:       true,
			wantNAircraft:  1,
			wantFrameCount: 1,
		},
		{
			name: "missing reference position",
			state: func() *iid.IIDState {
				return frameContextState(true, true, refICAO, []uint32{refICAO}, nil)
			},
			events:       []contextParityEvent{{refICAO, 40_000_000}},
			wantLastGate: "missing_ref_position",
		},
		{
			name: "missing observation position",
			state: func() *iid.IIDState {
				return frameContextState(true, true, refICAO, []uint32{refICAO, obsOne}, nil)
			},
			positionICAOs: []uint32{refICAO},
			events: []contextParityEvent{
				{refICAO, 40_000_000},
				{obsOne, 40_500_000},
			},
			wantLastGate:  "missing_obs_position",
			wantOpen:      true,
			wantNAircraft: 1,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			positions := iid.NewPositionCache()
			for index, icao := range tc.positionICAOs {
				positions.Update(
					icao,
					51.0+float64(index)/10.0,
					-0.1-float64(index)/10.0,
					nil,
					float64(start.Unix()),
				)
			}
			state := tc.state()
			legacy, context := newParityAccumulators(t, positions)

			for _, icao := range tc.fallbackICAOs {
				for index := 0; index < 5; index++ {
					centroidUS := float64(index) * 4_000_000
					legacy.appendCentroid(icao, centroidUS)
					context.appendCentroid(icao, centroidUS)
				}
			}

			var legacyFrames []*protocol.FrameReady
			var contextFrames []*protocol.FrameReady
			legacy.OnFrameEmitted = func(frame *protocol.FrameReady) {
				legacyFrames = append(legacyFrames, frame)
			}
			context.OnFrameEmitted = func(frame *protocol.FrameReady) {
				contextFrames = append(contextFrames, frame)
			}

			for _, event := range tc.events {
				legacy.OnBurst(event.icao, event.centroidUS, 2, nil, state)
				context.OnBurstContext(
					event.icao,
					event.centroidUS,
					2,
					nil,
					state.FrameStateSnapshot(event.icao),
					positions.SnapshotAt(event.icao, manual.Now()),
				)
				assertAccumulatorParity(t, legacy, context)
			}

			if !reflect.DeepEqual(legacyFrames, contextFrames) {
				t.Fatalf("emitted frames differ:\nlegacy:  %+v\ncontext: %+v", legacyFrames, contextFrames)
			}
			diag := context.Diagnostics()
			if diag.LastGateReason != tc.wantLastGate {
				t.Fatalf("last gate=%q, want %q", diag.LastGateReason, tc.wantLastGate)
			}
			if diag.OpenFrame != tc.wantOpen {
				t.Fatalf("open frame=%v, want %v", diag.OpenFrame, tc.wantOpen)
			}
			if diag.OpenFrameNAircraft != tc.wantNAircraft {
				t.Fatalf("open frame aircraft=%d, want %d", diag.OpenFrameNAircraft, tc.wantNAircraft)
			}
			if len(contextFrames) != tc.wantFrameCount {
				t.Fatalf("emitted frames=%d, want %d", len(contextFrames), tc.wantFrameCount)
			}
		})
	}
}

func TestAccumulatorOnBurstContextUsesImmutableCapturedInputs(t *testing.T) {
	const (
		refICAO     = uint32(0xAA)
		replacement = uint32(0xDD)
	)
	start := time.Unix(2_000_000_000, 0)
	manual := rcclock.NewManual(start)
	restoreClock := rcclock.Set(manual)
	t.Cleanup(restoreClock)

	positions := iid.NewPositionCache()
	positions.Update(refICAO, 51.5, -0.1, nil, float64(start.Add(-5*time.Second).Unix()))
	state := frameContextState(true, true, refICAO, []uint32{refICAO}, nil)

	capturedState := state.FrameStateSnapshot(refICAO)
	capturedPosition := positions.SnapshotAt(refICAO, manual.Now())

	state.SetBasePeriod(6.0)
	newRef := replacement
	state.RefICAO = &newRef
	replacementPeriod := 6.0
	state.LastRotationModel = &iid.RotationModel{
		DominantPeriodS: &replacementPeriod,
		Family: &iid.ICAOFamily{
			ResidualICAOs: map[uint32]struct{}{refICAO: {}},
		},
	}
	positions.Update(refICAO, 10.0, 20.0, nil, float64(start.Unix()))

	writer := output.NewWriter()
	t.Cleanup(writer.Close)
	acc := New(3, writer, positions)
	acc.OnBurstContext(refICAO, 40_000_000, 2, nil, capturedState, capturedPosition)

	if !capturedState.HasPeriod || capturedState.PeriodS != 4.0 {
		t.Fatalf("captured period changed: %+v", capturedState)
	}
	if !capturedState.HasReference || capturedState.ReferenceICAO != refICAO {
		t.Fatalf("captured reference changed: %+v", capturedState)
	}
	if capturedState.FamilyEligibility != iid.FamilyEligible {
		t.Fatalf("captured eligibility changed: %q", capturedState.FamilyEligibility)
	}
	if capturedPosition.Lat != 51.5 || capturedPosition.Lon != -0.1 || capturedPosition.AgeS != 5.0 {
		t.Fatalf("captured position changed: %+v", capturedPosition)
	}
	if acc.frame == nil {
		t.Fatal("captured inputs did not open a frame after source mutation")
	}
	if acc.frame.refICAO != refICAO || acc.frame.refLat != 51.5 || acc.frame.refLon != -0.1 {
		t.Fatalf("frame used mutated source values: %+v", acc.frame)
	}
	if acc.frame.refPosAgeS != 5.0 || acc.frame.refPositionSourceTS != float64(start.Add(-5*time.Second).Unix()) {
		t.Fatalf("frame lost captured position metadata: %+v", acc.frame)
	}
}

func BenchmarkAccumulatorOnBurstContext(b *testing.B) {
	const refICAO = uint32(0xAA)
	start := time.Unix(2_000_000_000, 0)
	manual := rcclock.NewManual(start)
	restoreClock := rcclock.Set(manual)
	defer restoreClock()

	positions := iid.NewPositionCache()
	positions.Update(refICAO, 51.5, -0.1, nil, float64(start.Unix()))
	state := frameContextState(true, true, refICAO, []uint32{refICAO}, nil)
	stateSnapshot := state.FrameStateSnapshot(refICAO)
	positionSnapshot := positions.SnapshotAt(refICAO, manual.Now())

	b.Run("legacy", func(b *testing.B) {
		writer := output.NewWriter()
		b.Cleanup(writer.Close)
		acc := New(3, writer, positions)
		b.ReportAllocs()
		for index := 0; index < b.N; index++ {
			acc.OnBurst(refICAO, 40_000_000, 2, nil, state)
		}
	})
	b.Run("context", func(b *testing.B) {
		writer := output.NewWriter()
		b.Cleanup(writer.Close)
		acc := New(3, writer, positions)
		b.ReportAllocs()
		for index := 0; index < b.N; index++ {
			acc.OnBurstContext(
				refICAO,
				40_000_000,
				2,
				nil,
				stateSnapshot,
				positionSnapshot,
			)
		}
	})
}
