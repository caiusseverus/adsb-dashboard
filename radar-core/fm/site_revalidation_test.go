package fm

import (
	"math"
	"testing"

	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

func siteValidationFrame(epochUS, now float64) *protocol.FrameReady {
	frame := &protocol.FrameReady{
		IID: 61, Quality: "good", PeriodS: 4, RefICAO: 1,
		RefLat: 0.5, RefArrivalUS: epochUS, RefPositionSourceTS: now - 1,
	}
	for index := range 9 {
		radians := float64(index+1) * math.Pi / 6
		lat, lon := 0.5*math.Cos(radians), 0.5*math.Sin(radians)
		angle := bearingDeg(0, 0, lat, lon)
		frame.Observations = append(frame.Observations, protocol.FrameObservation{
			ICAO: uint32(index + 2), Lat: lat, Lon: lon,
			ArrivalUS: epochUS + angle*4e6/360, PositionSourceTS: now - 1,
		})
	}
	return frame
}

func TestSiteRevalidationRefreshesOnlyEligibility(t *testing.T) {
	state := NewState(52, 0, true)
	st := &iidState{
		stats: newStats(), configEpoch: state.configEpoch, solveEpoch: 7, lastAccumulatedAt: 800,
		centroidCached: true,
		centroid:       centroidResult{Available: true, NInliers: 7, SigmaCombinedM: 360},
	}
	state.perIID[61] = st
	state.Snapshot(61)
	if _, _, gen := state.BeamOrigin(61, 1000); gen == 0 {
		t.Fatal("quiet interval discarded an established site")
	}
	for i := range 3 {
		now := 1000 + 4*float64(i)
		frame := siteValidationFrame((20+4*float64(i))*1e6, now)
		st.revalidateSite(frame, now)
		st.revalidateSite(frame, now) // duplicates do not count as another sweep
		got := state.Snapshot(61)
		wantTimestamp := 800.0
		if i == 2 {
			wantTimestamp = now
		}
		if got.LastValidAt != wantTimestamp || got.SolveEpoch != 7 ||
			got.CentroidLat == nil || *got.CentroidLat != 0 ||
			got.CentroidCEPM == nil || *got.CentroidCEPM != 360 {
			t.Fatalf("revalidation changed site evidence or solver data: %+v", got)
		}
	}
	if _, _, gen := state.BeamOrigin(61, 1010); gen != state.configEpoch {
		t.Fatal("confirmed site did not regain beam eligibility")
	}
	if _, _, gen := state.BeamOrigin(61, 1129); gen == 0 {
		t.Fatal("quiet interval discarded a revalidated site")
	}
}

func TestSiteRevalidationRejectsStaleAndContradictorySweeps(t *testing.T) {
	site := centroidResult{Available: true, NInliers: 7, SigmaCombinedM: 360}
	for i := range 3 {
		frame := siteValidationFrame((20+4*float64(i))*1e6, 1000)
		if votes, _ := siteFrameVotes(frame, site, 1000); len(votes) == 0 {
			t.Fatal("control sweep failed")
		}
		if votes, _ := siteFrameVotes(frame, site, 1050); len(votes) != 0 {
			t.Fatal("old positions refreshed site")
		}
		if votes, _ := siteFrameVotes(frame, centroidResult{Lat: 1, Lon: 1}, 1000); len(votes) != 0 {
			t.Fatal("wrong site passed")
		}
	}
	st := iidState{centroidCached: true, centroid: site, lastAccumulatedAt: 800}
	st.revalidateSite(siteValidationFrame(20e6, 1000), 1000)
	bad := siteValidationFrame(24e6, 1004)
	for i := range bad.Observations {
		bad.Observations[i].ArrivalUS = bad.RefArrivalUS
	}
	st.revalidateSite(bad, 1004)
	st.revalidateSite(siteValidationFrame(28e6, 1008), 1008)
	st.revalidateSite(siteValidationFrame(32e6, 1012), 1012)
	if st.siteLastValidAt() != 800 {
		t.Fatal("non-consecutive sweeps refreshed the site")
	}
}

func TestSiteRevalidationNeedsIndependentAircraftAcrossSweeps(t *testing.T) {
	st := iidState{
		centroid:       centroidResult{Available: true, NInliers: 7, SigmaCombinedM: 360},
		centroidCached: true, lastAccumulatedAt: 800,
	}
	for i := range 3 {
		now := 1000 + 4*float64(i)
		frame := siteValidationFrame((20+4*float64(i))*1e6, now)
		frame.Observations = frame.Observations[:3]
		st.revalidateSite(frame, now)
	}
	if st.siteLastValidAt() != 800 {
		t.Fatal("repeated observations of three aircraft refreshed the site")
	}

	frame := siteValidationFrame(32e6, 1012)
	frame.Observations = frame.Observations[3:6]
	st.revalidateSite(frame, 1012)
	if st.siteLastValidAt() != 1012 {
		t.Fatal("additional independent aircraft did not validate the site")
	}
}

func TestRestoredSiteRevalidatesWithoutAnAccumulatedSolve(t *testing.T) {
	state := NewState(52, 0, true)
	if !state.RestoreSite(61, 0, 0, 360, 800, 7) {
		t.Fatal("could not restore the verified site")
	}
	for i := range 3 {
		now := 1000 + 4*float64(i)
		state.perIID[61].revalidateSite(siteValidationFrame((20+4*float64(i))*1e6, now), now)
	}
	got := state.Snapshot(61)
	if !got.Valid || got.LastValidAt != 1008 || got.AccumulatedFramePositions != 0 ||
		got.CentroidLat == nil || *got.CentroidLat != 0 || got.CentroidLon == nil || *got.CentroidLon != 0 {
		t.Fatalf("qualifying sweeps did not refresh the restored site: %+v", got)
	}
}

func TestSiteRevalidationContinuesAfterClockStepsBack(t *testing.T) {
	st := iidState{
		centroidCached: true, lastAccumulatedAt: 800,
		centroid: centroidResult{Available: true, NInliers: 7, SigmaCombinedM: 360},
	}
	st.revalidateSite(siteValidationFrame(1000e6, 1000), 1000)
	st.revalidateSite(siteValidationFrame(996e6, 1000), 1000) // late frame
	if st.siteValidation.passingSweeps != 1 {
		t.Fatalf("late frame counted: %d sweeps", st.siteValidation.passingSweeps)
	}
	for i := range 3 {
		now := 1004 + 4*float64(i)
		st.revalidateSite(siteValidationFrame((800+4*float64(i))*1e6, now), now)
	}
	if got := st.siteValidation.lastValidatedAt; got != 1012 {
		t.Fatalf("site last validated at %v, want 1012", got)
	}
}
