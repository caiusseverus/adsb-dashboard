package fm

import (
	"math"
	"reflect"
	"sync"
	"testing"

	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

func validFrameEstimate(index int) FrameEstimate {
	return FrameEstimate{
		FrameIndex:                   uint32(index),
		SweepStartUS:                 float64(index+1) * 1_000_000,
		Lat:                          51.5 + float64(index%17)*0.0001,
		Lon:                          -1.2 + float64(index%13)*0.0001,
		CEPKM:                        1,
		NContributingArcs:            4,
		AzimuthSpreadDeg:             90,
		ClusterDominanceRatio:        2,
		InterpolatedPositionFraction: 0.1,
	}
}

func assertCentroidEqual(t *testing.T, got, want centroidResult) {
	t.Helper()
	if got.Available != want.Available ||
		got.Lat != want.Lat ||
		got.Lon != want.Lon ||
		got.SigmaCombinedM != want.SigmaCombinedM ||
		got.NInliers != want.NInliers ||
		got.NTotal != want.NTotal ||
		got.NStage0Survivors != want.NStage0Survivors ||
		!reflect.DeepEqual(got.RejectionCounts, want.RejectionCounts) {
		t.Fatalf("centroid mismatch:\n got=%+v\nwant=%+v", got, want)
	}
}

func TestFrameEstimateWindowMatchesLegacyTailOrder(t *testing.T) {
	var window frameEstimateWindow
	legacy := make([]FrameEstimate, 0, bufferMaxFramePositions)
	for i := 0; i < bufferMaxFramePositions+37; i++ {
		estimate := validFrameEstimate(i)
		window.append(estimate)
		legacy = append(legacy, estimate)
		if len(legacy) > bufferMaxFramePositions {
			copy(legacy, legacy[len(legacy)-bufferMaxFramePositions:])
			legacy = legacy[:bufferMaxFramePositions]
		}
		if i == bufferMaxFramePositions-1 || i == bufferMaxFramePositions || i == bufferMaxFramePositions+36 {
			if got := window.copyChronological(); !reflect.DeepEqual(got, legacy) {
				t.Fatalf("i=%d ring order diverged from legacy tail", i)
			}
			first, last, ok := window.firstLast()
			if !ok || first != legacy[0] || last != legacy[len(legacy)-1] {
				t.Fatalf("i=%d first/last=(%+v,%+v,%v), want=(%+v,%+v,true)", i, first, last, ok, legacy[0], legacy[len(legacy)-1])
			}
		}
	}
}

func TestCentroidSpansMatchContiguousOracleAtRingWrap(t *testing.T) {
	var window frameEstimateWindow
	for i := 0; i < bufferMaxFramePositions+3; i++ {
		window.append(validFrameEstimate(i))
	}
	first, second := window.spans()
	got := computeCentroidSpans(first, second, 51, -1)
	want := computeCentroid(window.copyChronological(), 51, -1)
	assertCentroidEqual(t, got, want)
}

func TestProtocolStateCachesCentroidButRefreshesFrameDiagnostics(t *testing.T) {
	state := NewState(51, -1, true)
	st := &iidState{
		stats:       newStats(),
		configEpoch: state.configEpoch,
	}
	for i := 0; i < 64; i++ {
		st.positions.append(validFrameEstimate(i))
	}
	state.perIID[3] = st

	first := state.Snapshot(3)
	if first == nil || !first.CentroidAvailable || !st.centroidCached {
		t.Fatalf("first snapshot did not populate centroid cache: state=%+v cached=%v", first, st.centroidCached)
	}
	wantCentroid := computeCentroid(st.positions.copyChronological(), 51, -1)
	assertCentroidEqual(t, st.centroid, wantCentroid)
	cached := st.centroid

	rejectedFrame := &protocol.FrameReady{
		MsgType: protocol.MsgFrameReady, IID: 3, FrameIndex: 99,
		PeriodS: 4, RefArrivalUS: 100_000_000, Quality: "insufficient",
	}
	_, afterReject := state.ProcessFrame(rejectedFrame)
	if afterReject == nil || afterReject.FramesReachingSolver != 1 || afterReject.LastFrameIndex != 99 {
		t.Fatalf("rejected frame diagnostics were not refreshed: %+v", afterReject)
	}
	assertCentroidEqual(t, st.centroid, cached)
	if !afterReject.CentroidAvailable || afterReject.CentroidTotal != first.CentroidTotal {
		t.Fatalf("rejected frame changed cached centroid: before=%+v after=%+v", first, afterReject)
	}
}

func TestFMStateSnapshotsAreDetachedFromCachedState(t *testing.T) {
	state := NewState(51, -1, true)
	st := &iidState{stats: newStats(), configEpoch: state.configEpoch}
	st.stats.AccumulationRejectionReasons["fixture"] = 2
	st.stats.AccumulationAcceptanceTiers["accepted"] = 3
	for i := 0; i < 8; i++ {
		st.positions.append(validFrameEstimate(i))
	}
	state.perIID[4] = st

	first := state.Snapshot(4)
	if first == nil || first.CentroidLat == nil {
		t.Fatalf("expected detached centroid snapshot, got %+v", first)
	}
	originalLat := *first.CentroidLat
	first.AccumulationRejectionReasons["fixture"] = 999
	first.AccumulationAcceptanceTiers["accepted"] = 999
	first.CentroidRejectionCounts["stage0"] = 999
	*first.CentroidLat = 0

	second := state.Snapshot(4)
	if second.AccumulationRejectionReasons["fixture"] != 2 ||
		second.AccumulationAcceptanceTiers["accepted"] != 3 ||
		second.CentroidRejectionCounts["stage0"] != 0 ||
		second.CentroidLat == nil ||
		*second.CentroidLat != originalLat {
		t.Fatalf("snapshot mutation leaked into cached state: %+v", second)
	}
}

func TestSnapshotDetailsReturnsOneIIDGeneration(t *testing.T) {
	state := NewState(51, -1, true)
	st := &iidState{stats: newStats(), configEpoch: state.configEpoch, solveEpoch: 7, lastAccumulatedAt: 123}
	for i := 0; i < 12; i++ {
		st.positions.append(validFrameEstimate(i))
	}
	outlier := validFrameEstimate(12)
	outlier.Lat += 2
	st.positions.append(outlier)
	state.perIID[5] = st

	fmState, estimates := state.SnapshotDetails(5)
	if fmState == nil || len(estimates) != 13 {
		t.Fatalf("combined snapshot missing data: state=%+v estimates=%d", fmState, len(estimates))
	}
	if fmState.AccumulatedFramePositions != uint32(len(estimates)) || fmState.SolveEpoch != 7 {
		t.Fatalf("combined snapshot generation mismatch: state=%+v estimates=%d", fmState, len(estimates))
	}
	var inliers uint32
	for _, estimate := range estimates {
		if estimate.CentroidMembership == "inlier" {
			inliers++
		}
	}
	if inliers == 0 || inliers != fmState.CentroidInliers || estimates[12].CentroidMembership != "outlier" {
		t.Fatalf("frame membership disagrees with centroid: %d inliers, final frame %q", inliers, estimates[12].CentroidMembership)
	}
	if len(fmState.CentroidFrameMembership) != len(estimates) ||
		fmState.CentroidFrameMembership[0] != estimates[0].SweepStartUS ||
		fmState.CentroidFrameMembership[12] != -outlier.SweepStartUS {
		t.Fatalf("live FM message lost snapshot membership: %v", fmState.CentroidFrameMembership)
	}
	estimates[0].Lat = 0
	_, again := state.SnapshotDetails(5)
	if again[0].Lat == 0 {
		t.Fatal("combined frame estimate snapshot was not detached")
	}
}

func TestFMStateConcurrentProcessSnapshotResetAndReceiverChange(t *testing.T) {
	state := NewState(51, -1, true)
	var workers sync.WaitGroup
	workers.Add(5)
	for worker := 0; worker < 2; worker++ {
		worker := worker
		go func() {
			defer workers.Done()
			for i := 0; i < 1_000; i++ {
				state.ProcessFrame(&protocol.FrameReady{
					MsgType:    protocol.MsgFrameReady,
					IID:        uint8(3 + worker),
					FrameIndex: uint32(i),
					PeriodS:    4,
					Quality:    "insufficient",
				})
			}
		}()
	}
	go func() {
		defer workers.Done()
		for i := 0; i < 1_000; i++ {
			state.Snapshot(uint8(3 + i%2))
			state.SnapshotFrameEstimates(uint8(3 + i%2))
			state.SnapshotDetails(uint8(3 + i%2))
		}
	}()
	go func() {
		defer workers.Done()
		for i := 0; i < 200; i++ {
			state.Reset(uint8(3 + i%2))
		}
	}()
	go func() {
		defer workers.Done()
		for i := 0; i < 100; i++ {
			state.SetReceiver(51+float64(i%2)*0.001, -1)
		}
	}()
	workers.Wait()
}

func benchmarkFMStateWithHistory(size int) (*State, *iidState) {
	state := NewState(51, -1, true)
	st := &iidState{stats: newStats(), configEpoch: state.configEpoch}
	for i := 0; i < size; i++ {
		st.positions.append(validFrameEstimate(i))
	}
	state.perIID[3] = st
	return state, st
}

func BenchmarkFMStateSnapshotWarmAt5000(b *testing.B) {
	state, _ := benchmarkFMStateWithHistory(bufferMaxFramePositions)
	state.Snapshot(3)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		state.Snapshot(3)
	}
}

func BenchmarkFMStateRejectedFrameAt5000(b *testing.B) {
	state, _ := benchmarkFMStateWithHistory(bufferMaxFramePositions)
	state.Snapshot(3)
	frame := &protocol.FrameReady{
		MsgType: protocol.MsgFrameReady, IID: 3, PeriodS: 4, Quality: "insufficient",
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		frame.FrameIndex = uint32(i)
		state.ProcessFrame(frame)
	}
}

func BenchmarkComputeCentroidAt5000(b *testing.B) {
	_, st := benchmarkFMStateWithHistory(bufferMaxFramePositions)
	positions := st.positions.copyChronological()
	want := computeCentroid(positions, 51, -1)
	if !want.Available || math.IsNaN(want.Lat) {
		b.Fatal("fixture centroid unavailable")
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		computeCentroid(positions, 51, -1)
	}
}
