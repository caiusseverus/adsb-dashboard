package iid

import (
	"math"
	"testing"
)

func TestShadowAircraftFitSeparatesRateAndPhase(t *testing.T) {
	for _, tc := range []struct {
		name        string
		slope       float64
		singleShift float64
		sharedShift float64
	}{
		{name: "fixed rate with distinct offsets"},
		{name: "isolated phase jump", singleShift: 95},
		{name: "population phase jump", sharedShift: -65},
		{name: "shared rate error", slope: 0.04},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var history []residualObservation
			for icao, offset := range []float64{175, -120, 38, 91} {
				for i := 0; i < 5; i++ {
					seconds := float64(1 + i*10 + icao)
					phase := offset + tc.slope*seconds
					if i == 4 {
						phase += tc.sharedShift
						if icao == 0 {
							phase += tc.singleShift
						}
					}
					history = append(history, residualObservation{
						ICAO: uint32(icao + 1), EpochUS: seconds * 1e6, ResidualDeg: circularDiff(phase, 0), Weight: 1,
					})
				}
			}
			tracks := shadowAircraftTracks(history, 50e6)
			if len(tracks) != 4 {
				t.Fatalf("got %d tracks, want 4", len(tracks))
			}
			var innovations []float64
			for _, track := range tracks {
				if math.Abs(track.slopeDegPerS-tc.slope) > 1e-9 {
					t.Errorf("slope = %g, want %g", track.slopeDegPerS, tc.slope)
				}
				innovations = append(innovations, track.innovationDeg)
			}
			if got := shadowTrackMedian(innovations); math.Abs(got-tc.sharedShift) > 1e-9 {
				t.Errorf("population innovation = %g, want %g", got, tc.sharedShift)
			}
			if got := tracks[1].innovationDeg; math.Abs(got-tc.singleShift-tc.sharedShift) > 1e-9 {
				t.Errorf("reference innovation = %g, want %g", got, tc.singleShift+tc.sharedShift)
			}
		})
	}
}

func TestFixedPeriodPhaseInnovations(t *testing.T) {
	const period = 4.0
	var history []residualObservation
	for i, offset := range []float64{170, -170, 85, -45} {
		icao := uint32(i + 1)
		shift := 9.0
		if i == 0 {
			shift += 95
		}
		history = append(history,
			residualObservation{ICAO: icao, EpochUS: 4e6, ResidualDeg: offset},
			residualObservation{ICAO: icao, EpochUS: 40.5e6, ResidualDeg: circularDiff(offset+45+shift, 0)},
		)
	}
	tracks, innovations := fixedPeriodPhaseInnovations(history, 48e6, period)
	if len(tracks) != 4 || math.Abs(shadowTrackMedian(innovations)-9) > 1e-9 || math.Abs(tracks[1]-104) > 1e-9 {
		t.Fatalf("expected shared 9° drift and a 104° reference innovation, got %v", tracks)
	}
}
