package frame

import "testing"

// Two aircraft on one bearing reply within tens of milliseconds of each other,
// sometimes one first, sometimes the other. Their offset straddles zero.
func TestASameBearingAircraftStraddlingTheReferenceMatches(t *testing.T) {
	acc, w, _ := newTestAccumulator()
	defer w.Close()
	const periodUS = 4_000_000.0
	const ref, other = uint32(0xA1), uint32(0xB2)
	for i := 0; i < 8; i++ {
		sweep := float64(i) * periodUS
		acc.centroidHistory[ref] = append(acc.centroidHistory[ref], sweep)
		lead := 40_000.0
		if i%2 == 1 {
			lead = -40_000.0
		}
		acc.centroidHistory[other] = append(acc.centroidHistory[other], sweep+lead)
	}
	refUS := 8 * periodUS
	for _, lead := range []float64{40_000, -40_000, 0} {
		if !acc.matchesPhaseFamily(ref, refUS, other, refUS+lead, periodUS) {
			t.Errorf("a burst %+.0f ms from the reference was rejected", lead/1000)
		}
	}
	if acc.matchesPhaseFamily(ref, refUS, other, refUS+periodUS/2, periodUS) {
		t.Error("a burst half a sweep away was accepted")
	}
}
