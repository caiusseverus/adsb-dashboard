package sitefit

import (
	"math/rand"
	"slices"
	"testing"
)

// BUG-03 characterization, not a target for a future acceptance policy.
// Repeating the same contaminated geometry gives agreeing halves even
// though fewer than half the observations agree with the other aircraft.
// This particular fixture still finds the correct site, so adding a
// blanket cutoff at widenLossS would reject a true site.
func TestCharacterizeHighLossOnRepeatedGeometry(t *testing.T) {
	const lat, lon = 51.3, 11.7
	half := synthetic(rand.New(rand.NewSource(1)), lat, lon, 1, 8, .65)
	r, ok := Evaluate(append(slices.Clone(half), half...))
	if !ok || !r.Usable || r.Fit.LossS <= widenLossS || r.TimingShare >= .5 || r.HalvesKM > 1e-6 {
		t.Fatalf("expected repeatable current-policy fit with large residual and low inlier share: %+v", r)
	}
	if d := DistanceKM(r.Fit.Lat, r.Fit.Lon, lat, lon); d > .1 {
		t.Fatalf("control fixture placed correct radar %.3f km away", d)
	}
	t.Logf("loss %.2f ms, timing share %.4f, halves %.5f km", 1e3*r.Fit.LossS, r.TimingShare, r.HalvesKM)
}
