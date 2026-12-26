package sitefit

import (
	"math"
	"math/rand"
	"sort"
	"testing"
)

// twoCloseRadars gives the bursts of two radars turning 0.15 % apart, as on
// code 7, labelled by radar: true for the first.
func twoCloseRadars(seconds float64) ([]Obs, []bool) {
	a, b := radarSpec{51.3, 11.7, 4.004}, radarSpec{49.2, 8.4, 4.010}
	_, first := sharedCode(rand.New(rand.NewSource(3)), []radarSpec{a}, seconds)
	_, second := sharedCode(rand.New(rand.NewSource(4)), []radarSpec{b}, seconds)
	for i := range second {
		second[i].ICAO += 0x1000 // other aircraft
	}
	type labelled struct {
		o     Obs
		first bool
	}
	var all []labelled
	for _, o := range first {
		all = append(all, labelled{o, true})
	}
	for _, o := range second {
		all = append(all, labelled{o, false})
	}
	sort.Slice(all, func(i, j int) bool { return all[i].o.T < all[j].o.T })
	obs, isFirst := make([]Obs, len(all)), make([]bool, len(all))
	for i, l := range all {
		obs[i], isFirst[i] = l.o, l.first
	}
	return obs, isFirst
}

func burstTimes(obs []Obs) []BurstTime {
	out := make([]BurstTime, len(obs))
	for i, o := range obs {
		out[i] = BurstTime{o.ICAO, o.T}
	}
	return out
}

func TestSplitByPhaseSeparatesTwoRadarsOfNearlyOnePeriod(t *testing.T) {
	obs, isFirst := twoCloseRadars(1800)
	families := FindFamilies(burstTimes(obs), 3)
	if len(families) == 0 {
		t.Fatal("no family")
	}
	merged := families[0]
	if math.Abs(merged.PeriodS-4.004) < 0.0005 || math.Abs(merged.PeriodS-4.010) < 0.0005 {
		t.Logf("the search told them apart by itself (%.4f s); the split must still hold", merged.PeriodS)
	}
	members := make([]Obs, len(merged.Members))
	memberIsFirst := make([]bool, len(merged.Members))
	for i, idx := range merged.Members {
		members[i], memberIsFirst[i] = obs[idx], isFirst[idx]
	}

	split, ok := SplitByPhase(members, Fit{Lat: 51.3, Lon: 11.7, Dir: 1}, merged.PeriodS)
	if !ok {
		t.Fatal("no split")
	}
	if math.Abs(split.PeriodS-4.004) > 0.0002 {
		t.Fatalf("period %.5f, want the placed radar's 4.004", split.PeriodS)
	}
	if split.Share < SplitMinShare {
		t.Fatalf("share %.3f below %.2f", split.Share, SplitMinShare)
	}
	wrongOn, firstOff, secondOff := 0, 0, 0
	for _, i := range split.On {
		if !memberIsFirst[i] {
			wrongOn++
		}
	}
	for _, i := range split.Off {
		if memberIsFirst[i] {
			firstOff++
		} else {
			secondOff++
		}
	}
	if float64(wrongOn) > 0.1*float64(len(split.On)) || float64(firstOff) > 0.05*float64(len(split.Off)+len(split.On)) {
		t.Fatalf("on %d (%d of the other radar), off: %d of the placed radar, %d of the other", len(split.On), wrongOn, firstOff, secondOff)
	}

	// What is left is searched again and gives the other radar's own period.
	rest := make([]Obs, len(split.Off))
	for i, idx := range split.Off {
		rest[i] = members[idx]
	}
	again := FindFamilies(burstTimes(rest), 3)
	if len(again) == 0 || math.Abs(again[0].PeriodS-4.010) > 0.0005 {
		t.Fatalf("searching the rest: %+v, want 4.010 s first", again)
	}
}

func TestSplitByPhaseFindsNothingToSplitInOneRadar(t *testing.T) {
	_, obs := sharedCode(rand.New(rand.NewSource(5)), []radarSpec{{51.3, 11.7, 4.8}}, 1800)
	split, ok := SplitByPhase(obs, Fit{Lat: 51.3, Lon: 11.7, Dir: 1}, 4.801)
	if !ok || math.Abs(split.PeriodS-4.8) > 0.0002 || split.Share < 0.9 || len(split.Off) > len(obs)/50 {
		t.Fatalf("one radar: period %.5f share %.3f, %d of %d off", split.PeriodS, split.Share, len(split.Off), len(obs))
	}
	// Counter-clockwise at the right site does not line up.
	if wrong, _ := SplitByPhase(obs, Fit{Lat: 51.3, Lon: 11.7, Dir: -1}, 4.8); wrong.Share > 0.5 {
		t.Fatalf("wrong direction lined up %.3f", wrong.Share)
	}
	if _, ok := SplitByPhase(nil, Fit{Dir: 1}, 4); ok {
		t.Fatal("empty")
	}
	if _, ok := SplitByPhase(obs, Fit{Lat: 51.3, Lon: 11.7}, 4.8); ok {
		t.Fatal("no direction")
	}
}

// The share that a split is trusted by is that of the period and phase it ends
// with: bursts within the window are all among its own.
func TestASplitsShareIsThatOfItsOwnPhase(t *testing.T) {
	at := newSite(51.3, 11.7)
	for seed := range int64(60) {
		rng := rand.New(rand.NewSource(seed))
		obs := make([]Obs, 400)
		for i := range obs {
			lat, lon := 49+rng.Float64()*4, 8+rng.Float64()*6
			phase := rng.Float64()
			if i%10 == 0 {
				phase = at.turnAt(ellipsoid(lat, lon)) + rng.NormFloat64()*0.009
			}
			obs[i] = Obs{uint32(i), (float64(i) + phase) * 4, lat, lon}
		}
		split, ok := SplitByPhase(obs, Fit{Lat: 51.3, Lon: 11.7, Dir: 1}, 4)
		if on := float64(len(split.On)) / float64(len(obs)); !ok || split.Share > on {
			t.Errorf("seed %d: share %.4f, but only %.4f are its own", seed, split.Share, on)
		}
	}
}

// Two radars taking turns: the halves agree on one, the whole is the other.
func TestHalvesThatAgreeOnAnotherRadarDoNotVouchForTheFit(t *testing.T) {
	seen := false
	for seed := range int64(15) {
		rng := rand.New(rand.NewSource(seed + 1))
		var s []Sweep
		for _, lat := range []float64{51.292, 51.308} {
			s = append(s, synthetic(rng, lat, 11.7, 1, 16, 0)...)
			s = append(s, synthetic(rng, 49.2, 8.4, 1, 16, 0)...)
		}
		r, _ := Evaluate(s)
		apart := DistanceKM(r.Fit.Lat, r.Fit.Lon, r.FirstHalf.Lat, r.FirstHalf.Lon)
		seen = seen || r.HalvesKM < agreeKM && apart > 50
		if r.Usable && apart > 50 {
			t.Errorf("seed %d: usable, though its first half lies %.0f km off", seed, apart)
		}
	}
	if !seen {
		t.Fatal("no such mixture among the seeds")
	}
}
