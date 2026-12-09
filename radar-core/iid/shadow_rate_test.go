package iid

import (
	"math"
	"testing"
)

func TestShadowLongPeriodEvidence(t *testing.T) {
	const period = 4.0
	for _, tc := range []struct {
		name         string
		slope, step  float64
		trackCount   int
		wantProposal bool
	}{
		{name: "stable rotation", trackCount: 5},
		{name: "shared phase step", step: 20, trackCount: 5},
		{name: "stable rate bias with one outlier", slope: -0.12, trackCount: 5, wantProposal: true},
		{name: "too few independent aircraft", slope: -0.12, trackCount: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var consensus shadowRateConsensus
			for window := 0; window < 3; window++ {
				epochUS := float64(300+30*window) * 1e6
				var history []residualObservation
				for aircraft := 0; aircraft < tc.trackCount; aircraft++ {
					for _, age := range []float64{190, 50, 5} {
						phase := 60*float64(aircraft) - age*(360/period+tc.slope)
						if age == 5 {
							phase += tc.step
							if aircraft == 4 {
								phase += 95
							}
						}
						history = append(history, residualObservation{
							ICAO: uint32(aircraft + 1), EpochUS: epochUS - age*1e6, ResidualDeg: circularDiff(phase, 0),
						})
					}
				}
				slopes, matched := longPeriodTrackSlopes(history, epochUS, period)
				proposed, _ := consensus.observe(epochUS, period, slopes, matched)
				if tc.wantProposal && window == 2 {
					want := 360 / (360/period + tc.slope)
					if math.Abs(proposed-want) > 1e-9 {
						t.Fatalf("proposed %.9f s, want %.9f s", proposed, want)
					}
				} else if proposed != 0 {
					t.Fatalf("window %d proposed %.9f s without enough evidence", window, proposed)
				}
			}
		})
	}
}

func TestShadowRateAgreementResets(t *testing.T) {
	var consensus shadowRateConsensus
	slopes := []float64{0.1, 0.11, 0.12}
	consensus.observe(300e6, 4, slopes, 3)
	consensus.observe(330e6, 4, slopes, 3)
	if proposed, _ := consensus.observe(360e6, 4, slopes, 5); proposed != 0 || consensus.windows != 0 {
		t.Fatal("a minority of agreeing aircraft must break the streak")
	}
	consensus.observe(390e6, 4, slopes, 3)
	consensus.observe(420e6, 4, slopes, 3)
	if proposed, _ := consensus.observe(450e6, 4.01, slopes, 3); proposed != 0 || consensus.windows != 1 {
		t.Fatal("a base-period change must start a fresh streak")
	}
}
