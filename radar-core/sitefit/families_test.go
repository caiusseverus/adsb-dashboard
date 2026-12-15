package sitefit

import (
	"math"
	"math/rand"
	"slices"
	"sort"
	"testing"
)

type radarSpec struct {
	lat, lon, period float64
}

// sharedCode builds bursts from radars sweeping the same static aircraft, as
// when several radars share an interrogator code. Aircraft positions are
// synthetic, not any real receiver or radar.
func sharedCode(rng *rand.Rand, radars []radarSpec, seconds float64) ([]BurstTime, []Obs) {
	type plane struct {
		icao     uint32
		lat, lon float64
	}
	var planes []plane
	for i := 0; i < 40; i++ {
		planes = append(planes, plane{uint32(0xA00000 + i), 50.5 + rng.Float64()*2, 9.5 + rng.Float64()*3})
	}
	var obs []Obs
	for _, r := range radars {
		phase := rng.Float64() * r.period
		for _, p := range planes {
			turn := bearingTurn(r.lat, r.lon, p.lat, p.lon)
			if turn < 0 {
				turn++
			}
			delay := (DistanceKM(r.lat, r.lon, p.lat, p.lon) + DistanceKM(p.lat, p.lon, rxLat, rxLon)) / lightKMS
			for n := 0; float64(n)*r.period < seconds; n++ {
				if rng.Float64() > 0.7 {
					continue
				}
				obs = append(obs, Obs{ICAO: p.icao, T: float64(n)*r.period + phase + r.period*turn + delay + 1000, Lat: p.lat, Lon: p.lon})
			}
		}
	}
	sort.Slice(obs, func(i, j int) bool { return obs[i].T < obs[j].T })
	bursts := make([]BurstTime, len(obs))
	for i, o := range obs {
		bursts[i] = BurstTime{o.ICAO, o.T}
	}
	return bursts, obs
}

func TestFindFamiliesSeparatesRadarsSharingACode(t *testing.T) {
	radars := []radarSpec{{51.3, 11.7, 4.0}, {49.2, 8.4, 5.3}}
	bursts, _ := sharedCode(rand.New(rand.NewSource(1)), radars, 900)
	families := FindFamilies(bursts, 3)
	if len(families) < 2 {
		t.Fatalf("expected two families, got %d", len(families))
	}
	for _, want := range []float64{4.0, 5.3} {
		found := false
		for _, f := range families[:2] {
			found = found || math.Abs(f.PeriodS-want) < 0.01
		}
		if !found {
			t.Fatalf("no family near %.1f s: %+v", want, []float64{families[0].PeriodS, families[1].PeriodS})
		}
	}
	claimed := map[int]bool{}
	for _, f := range families {
		for _, m := range f.Members {
			if claimed[m] {
				t.Fatalf("burst %d claimed twice", m)
			}
			claimed[m] = true
		}
	}
}

func TestFindFamiliesPrefersLongPeriodOverItsHalf(t *testing.T) {
	// A radar at 8 s also explains every interval at 4 s; the search must report 8 s.
	for _, period := range []float64{6.2, 8.0, 9.9} {
		bursts, _ := sharedCode(rand.New(rand.NewSource(3)), []radarSpec{{51.3, 11.7, period}}, 1200)
		families := FindFamilies(bursts, 1)
		if len(families) != 1 || math.Abs(families[0].PeriodS-period) > 0.01 {
			got := math.NaN()
			if len(families) > 0 {
				got = families[0].PeriodS
			}
			t.Fatalf("period %.1f: found %d families, first %.3f", period, len(families), got)
		}
	}
}

func TestPercentile(t *testing.T) {
	v := []float64{1, 2, 3, 4, 5}
	for q, want := range map[float64]float64{0: 1, 0.5: 3, 0.9: 4.6, 1: 5} {
		if got := percentile(v, q); math.Abs(got-want) > 1e-9 {
			t.Fatalf("q=%v: got %v want %v", q, got, want)
		}
	}
}

func TestFindFamiliesNeedsEnoughIntervals(t *testing.T) {
	if got := FindFamilies([]BurstTime{{1, 0}, {1, 4}, {1, 8}}, 3); len(got) != 0 {
		t.Fatalf("expected no family, got %+v", got)
	}
}

func TestWindowSweepsRecoverEachRadar(t *testing.T) {
	radars := []radarSpec{{51.3, 11.7, 4.0}, {49.2, 8.4, 5.3}}
	bursts, obs := sharedCode(rand.New(rand.NewSource(2)), radars, 900)
	families := FindFamilies(bursts, 2)
	if len(families) != 2 {
		t.Fatalf("expected two families, got %d", len(families))
	}
	for _, f := range families {
		var members []Obs
		for _, i := range f.Members {
			members = append(members, obs[i])
		}
		sweeps := WindowSweeps(members, f.PeriodS, rxLat, rxLon)
		if len(sweeps) > 64 {
			sweeps = sweeps[len(sweeps)-64:]
		}
		result, ok := Evaluate(sweeps)
		if !ok || !result.Usable {
			t.Fatalf("period %.3f not usable: %+v", f.PeriodS, result)
		}
		best := math.Inf(1)
		for _, r := range radars {
			best = min(best, DistanceKM(result.Fit.Lat, result.Fit.Lon, r.lat, r.lon))
		}
		if best > 1 {
			t.Fatalf("period %.3f fitted %.2f km from the nearest radar: %+v", f.PeriodS, best, result.Fit)
		}
	}
}

func TestWindowSweepsLimits(t *testing.T) {
	var obs []Obs
	for i := 0; i < 3; i++ { // three aircraft in one window: too few
		obs = append(obs, Obs{uint32(i + 1), 100 + float64(i)*0.1, 51, 10 + float64(i)})
	}
	if got := WindowSweeps(obs, 4, rxLat, rxLon); len(got) != 0 {
		t.Fatalf("three aircraft must not make a sweep, got %d", len(got))
	}
	obs = append(obs, Obs{4, 100.5, 51, 14}, Obs{1, 100.6, 51, 10}) // a fourth, plus a repeat of the first
	got := WindowSweeps(obs, 4, rxLat, rxLon)
	if len(got) != 1 || got[0].Aircraft() != 4 {
		t.Fatalf("expected one four-aircraft sweep, got %d", len(got))
	}
	if WindowSweeps(obs, 0, rxLat, rxLon) != nil || WindowSweeps(obs, math.NaN(), rxLat, rxLon) != nil {
		t.Fatal("an invalid period must give no sweeps")
	}
}

func TestSweepsOfSeveralTurnsPlaceAQuietRadar(t *testing.T) {
	rng := rand.New(rand.NewSource(11))
	_, all := sharedCode(rng, []radarSpec{{51.3, 11.7, 4.0}}, 3600)
	var obs []Obs // about one aircraft a turn: seldom enough for a sweep of one turn
	for _, o := range all {
		if rng.Float64() < 0.04 {
			obs = append(obs, o)
		}
	}
	sort.Slice(obs, func(i, j int) bool { return obs[i].T < obs[j].T })
	one := WindowSweeps(obs, 4.0, rxLat, rxLon)
	sweeps, turns := BestSweeps(obs, 4.0, rxLat, rxLon)
	if turns < 2 || len(sweeps) < 32 || len(sweeps) < 3*len(one) {
		t.Fatalf("one turn: %d sweeps; best: %d sweeps of %d turns", len(one), len(sweeps), turns)
	}
	if len(sweeps) > 256 {
		sweeps = sweeps[len(sweeps)-256:]
	}
	r, ok := Evaluate(sweeps)
	if !ok || !r.Usable || DistanceKM(r.Fit.Lat, r.Fit.Lon, 51.3, 11.7) > 1 {
		t.Fatalf("site %.3f %.3f usable %v: %+v", r.Fit.Lat, r.Fit.Lon, r.Usable, r)
	}
}

func TestStrictMembersDropBurstsThatLineUpOnlyOnce(t *testing.T) {
	// One aircraft heard on three turns of a 4 s radar: each burst lines up
	// with the period twice. Another heard once by it and once, by chance,
	// 4.01 s later by another radar: each lines up once.
	const period = 4.0
	bursts := []BurstTime{
		{0xA1, 100}, {0xA1, 100 + period}, {0xA1, 100 + 2*period},
		{0xB2, 200}, {0xB2, 200 + period + 0.01},
	}
	family := Family{PeriodS: period, Members: []int{0, 1, 2, 3, 4}}
	if got := StrictMembers(bursts, family); !slices.Equal(got, []int{0, 1, 2}) {
		t.Fatalf("strict members %v, want [0 1 2]", got)
	}
	// Only members are returned, even if others line up.
	family.Members = []int{1, 3}
	if got := StrictMembers(bursts, family); !slices.Equal(got, []int{1}) {
		t.Fatalf("strict members %v, want [1]", got)
	}
}
