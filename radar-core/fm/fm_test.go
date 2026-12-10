package fm

import (
	"encoding/json"
	"math"
	"os"
	"testing"

	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

func TestFrameAcceptanceMatchesSharedCases(t *testing.T) {
	raw, err := os.ReadFile("../testdata/frame_acceptance.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct {
		Name          string  `json:"name"`
		CEPKM         float64 `json:"cep_km"`
		Inliers       int     `json:"inliers"`
		Support       float64 `json:"support"`
		Dominance     float64 `json:"dominance"`
		RMSDeg        float64 `json:"rms_deg"`
		Members       int     `json:"members"`
		SecondMembers int     `json:"second_members"`
		MemberRatio   float64 `json:"member_ratio"`
		WeightRatio   float64 `json:"weight_ratio"`
		Reason        string  `json:"reason"`
		Tier          string  `json:"tier"`
	}
	if err := json.Unmarshal(raw, &cases); err != nil {
		t.Fatal(err)
	}
	if len(cases) == 0 {
		t.Fatal("no cases")
	}
	for _, c := range cases {
		t.Run(c.Name, func(t *testing.T) {
			reason, tier := classifyFrameForAccumulation(&SolveResult{
				CentroidUncertaintyKM: c.CEPKM, NInlierPairCircles: c.Inliers, BestClusterSupportScore: c.Support,
				SupportDominanceRatio: c.Dominance, PairwiseWeightedRMSDeg: c.RMSDeg, ClusterMemberCount: c.Members,
				SecondClusterMemberCount: c.SecondMembers, MemberDominanceRatio: c.MemberRatio, WeightDominanceRatio: c.WeightRatio,
			})
			if reason != c.Reason || tier != c.Tier {
				t.Fatalf("got %q %q, want %q %q", reason, tier, c.Reason, c.Tier)
			}
		})
	}
}

func TestSameLobeMetricsMatchPythonFixture(t *testing.T) {
	closeA := cluster{MeanXKM: 0, MeanYKM: 0, RMSKM: 3, TotalWeight: 10, MemberCount: 24, Contributing: set(1, 2, 3, 4, 5, 6)}
	closeB := cluster{MeanXKM: 2.4, MeanYKM: 1.2, RMSKM: 2.8, TotalWeight: 9.7, MemberCount: 22, Contributing: set(2, 3, 4, 6, 7, 8)}
	farC := cluster{MeanXKM: 52, MeanYKM: 50, RMSKM: 3.2, TotalWeight: 9.5, MemberCount: 20, Contributing: set(30, 31, 32, 33, 34)}
	if !sameLobeMetrics(closeA, closeB, 20).sameLobe || !sameLobeMetrics(closeA, closeB, 20).mergeLike {
		t.Fatalf("close clusters should be same-lobe/merge-like")
	}
	if sameLobeMetrics(closeA, farC, 20).sameLobe || sameLobeMetrics(closeA, farC, 20).mergeLike {
		t.Fatalf("far clusters should be distinct")
	}
}

func TestProcessSyntheticFrameFindsTheRadar(t *testing.T) {
	state := NewState(51.0, -1.0, true)
	frame := &protocol.FrameReady{MsgType: protocol.MsgFrameReady, IID: 3, FrameIndex: 1, PeriodS: 10, RefICAO: 0xA00001, RefLat: 51.8, RefLon: -1.6, RefArrivalUS: 1_000_000, Quality: "good"}
	radarLat, radarLon := 51.5, -1.2
	refBearing := bearingDeg(radarLat, radarLon, frame.RefLat, frame.RefLon)
	for _, ac := range []struct {
		icao     uint32
		lat, lon float64
	}{{0xA00002, 51.2, -0.4}, {0xA00003, 50.7, -1.5}, {0xA00004, 51.9, -0.8}, {0xA00005, 50.9, -0.2}} {
		phase := math.Mod(bearingDeg(radarLat, radarLon, ac.lat, ac.lon)-refBearing+360, 360)
		frame.Observations = append(frame.Observations, protocol.FrameObservation{ICAO: ac.icao, Lat: ac.lat, Lon: ac.lon, ArrivalUS: frame.RefArrivalUS + phase/360*frame.PeriodS*1_000_000, NReplies: 4})
	}
	directSolve := solveByIntersection(frame, state.recvLat, state.recvLon)
	if directSolve == nil || !directSolve.Success || directSolve.InterpolatedFraction != 0 {
		t.Fatalf("direct solve interpolation summary=%+v", directSolve)
	}
	for idx := range frame.Observations {
		frame.Observations[idx].Interpolated = true
	}
	interpolatedSolve := solveByIntersection(frame, state.recvLat, state.recvLon)
	if interpolatedSolve == nil || !interpolatedSolve.Success || interpolatedSolve.InterpolatedFraction != 1 {
		t.Fatalf("interpolated solve summary=%+v", interpolatedSolve)
	}
	for idx := range frame.Observations {
		frame.Observations[idx].Interpolated = false
	}
	result, fmState := state.ProcessFrame(frame)
	if result == nil || !result.Success || !result.CandidatePosition {
		t.Fatalf("expected candidate solve, got result=%+v", result)
	}
	// The Python solver picks a mirror image 105 km away for this frame, turning
	// the radar backwards, so it is not a reference here.
	if result.Lat == nil || result.Lon == nil {
		t.Fatalf("no position in %+v", result)
	}
	proj := newProjection(radarLat, radarLon)
	if x, y := proj.toXY(*result.Lat, *result.Lon); math.Hypot(x, y) > 5 {
		t.Fatalf("radar found %.1f km out, at %.4f, %.4f", math.Hypot(x, y), *result.Lat, *result.Lon)
	}
	if fmState == nil || fmState.FramesReachingSolver != 1 || fmState.CandidatePositions != 1 {
		t.Fatalf("bad fm state: %+v", fmState)
	}
	// One good frame is accepted, but is not enough to publish a position.
	if fmState.Valid || fmState.Quality != "unavailable" || fmState.ConfigEpoch == 0 ||
		fmState.SolveEpoch != 1 || fmState.LastValidAt != 0 {
		t.Fatalf("a single accepted frame published valid authority metadata: %+v", fmState)
	}

	// The same aircraft with arrival times that fit no radar: a candidate comes out, but is rejected.
	for idx, phase := range []float64{140, 200, 100, 250} {
		frame.Observations[idx].ArrivalUS = frame.RefArrivalUS + phase/360*frame.PeriodS*1_000_000
	}
	_, rejected := NewState(51.0, -1.0, true).ProcessFrame(frame)
	if rejected == nil || rejected.AccumulationAccepted != 0 || rejected.CandidatePositions != 1 {
		t.Fatalf("scrambled frame was not a rejected candidate: %+v", rejected)
	}
	if rejected.Valid || rejected.Quality != "unavailable" || rejected.ConfigEpoch == 0 ||
		rejected.SolveEpoch != 0 || rejected.LastValidAt != 0 {
		t.Fatalf("rejected accumulation published valid authority metadata: %+v", rejected)
	}
}

func TestProtocolStatePublishesLastAcceptedAuthorityMetadata(t *testing.T) {
	state := NewState(51.0, -1.0, true)
	st := &iidState{
		configEpoch:       state.configEpoch,
		solveEpoch:        2,
		lastAccumulatedAt: 1714000100.25,
		stats:             newStats(),
		positions: frameEstimateWindow{
			entries: []FrameEstimate{
				{SweepStartUS: 1_000_000, Lat: 51.5, Lon: -1.2, CEPKM: 1, NContributingArcs: 4, AzimuthSpreadDeg: 90, ClusterDominanceRatio: 2},
				{SweepStartUS: 6_000_000, Lat: 51.5001, Lon: -1.2001, CEPKM: 1, NContributingArcs: 4, AzimuthSpreadDeg: 90, ClusterDominanceRatio: 2},
			},
		},
	}

	msg := state.protocolState(3, st)

	if !msg.Valid || msg.Quality != "accepted" || msg.ConfigEpoch != state.configEpoch ||
		msg.SolveEpoch != 2 || msg.LastValidAt != st.lastAccumulatedAt || msg.InputWindowS != 5 {
		t.Fatalf("bad FM authority metadata: %+v", msg)
	}
}

func TestResetAndReceiverChangeAdvanceFMConfigEpoch(t *testing.T) {
	state := NewState(51.0, -1.0, true)
	state.mu.Lock()
	initial := state.configEpoch
	state.mu.Unlock()

	state.Reset(3)
	state.mu.Lock()
	resetEpoch := state.iidEpochs[3]
	state.mu.Unlock()
	if resetEpoch <= initial {
		t.Fatalf("reset epoch=%d must exceed initial=%d", resetEpoch, initial)
	}

	state.SetReceiver(52.0, -2.0)
	state.mu.Lock()
	receiverEpoch := state.configEpoch
	_, retainedIIDResetEpoch := state.iidEpochs[3]
	state.mu.Unlock()
	if receiverEpoch <= resetEpoch {
		t.Fatalf("receiver epoch=%d must exceed reset=%d", receiverEpoch, resetEpoch)
	}
	if retainedIIDResetEpoch {
		t.Fatal("receiver change must clear per-IID epochs with accumulated state")
	}
}

func TestComputeCentroidInterpolationStage0ParityBoundaries(t *testing.T) {
	tests := []struct {
		name      string
		fraction  float64
		survivors int
	}{
		{name: "zero", fraction: 0, survivors: 1},
		{name: "exactly_sixty_percent", fraction: 0.60, survivors: 1},
		{name: "greater_than_sixty_percent", fraction: 0.600001, survivors: 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			result := computeCentroid([]FrameEstimate{{
				Lat:                          51.5,
				Lon:                          -1.2,
				CEPKM:                        1,
				NContributingArcs:            4,
				AzimuthSpreadDeg:             90,
				ClusterDominanceRatio:        2,
				InterpolatedPositionFraction: tc.fraction,
			}}, 51.0, -1.0)
			if result.NStage0Survivors != tc.survivors {
				t.Fatalf("stage0 survivors=%d want %d for fraction %.6f", result.NStage0Survivors, tc.survivors, tc.fraction)
			}
		})
	}
}

func set(vals ...int) (out arcSet) {
	for _, v := range vals {
		out.add(v)
	}
	return out
}
