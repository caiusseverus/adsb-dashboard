package sitefit

import (
	"math"
	"math/rand"
	"slices"
	"testing"
)

// quietCode is the bursts of one radar on a quiet code: 40 aircraft crossing,
// each answering a run of turns now and then, some two bursts in ten turns
// overall. The radar's rate wanders and dir is its direction.
func quietCode(rng *rand.Rand, radarLat, radarLon, dir, seconds float64) []Obs {
	var out []Obs
	type plane struct{ lat, lon, vLat, vLon float64 }
	planes := make([]plane, 40)
	for i := range planes {
		lat, lon := destination(rxLat, rxLon, rng.Float64()*360, 60+rng.Float64()*240)
		planes[i] = plane{lat, lon, (rng.Float64() - .5) * 0.004, (rng.Float64() - .5) * 0.006}
	}
	receiver, at, start := unit(rxLat, rxLon), newSite(radarLat, radarLon), 0.0
	for start < seconds {
		period := periodS * (1 + 0.0003*math.Sin(start/900))
		for i, p := range planes {
			if rng.Float64() > 0.0045 {
				continue
			}
			lat, lon := p.lat+p.vLat*math.Mod(start, 3000)/10, p.lon+p.vLon*math.Mod(start, 3000)/10
			turn := at.turnAt(ellipsoid(lat, lon)) * dir
			t := start + period*(turn-math.Floor(turn)) + rng.NormFloat64()*0.004
			t += (chordKM(unit(lat, lon), at.up) + chordKM(unit(lat, lon), receiver)) / lightKMS
			out = append(out, Obs{uint32(i + 1), t, lat, lon})
		}
		start += period
	}
	slices.SortFunc(out, func(a, b Obs) int {
		if a.T < b.T {
			return -1
		}
		return 1
	})
	return out
}

func TestTheLongFitPlacesARadarTooQuietForSweeps(t *testing.T) {
	const lat, lon = 51.2, 11.4
	obs := quietCode(rand.New(rand.NewSource(1)), lat, lon, 1, 4*3600)
	if sweeps, _ := BestSweeps(obs, periodS, rxLat, rxLon); len(sweeps) >= 32 {
		t.Fatalf("%d sweeps: not a quiet code", len(sweeps))
	}
	r, rest, ok := EvaluateLong(obs, periodS, rxLat, rxLon)
	if !ok || !r.Usable {
		t.Fatalf("not usable: %+v", r)
	}
	if km := DistanceKM(lat, lon, r.Fit.Lat, r.Fit.Lon); km > 2 {
		t.Errorf("%.1f km from the radar", km)
	}
	if math.Abs(r.PeriodS/periodS-1) > 0.0005 || len(rest) > len(obs)/20 {
		t.Errorf("period %.4f, %d of %d bursts left over", r.PeriodS, len(rest), len(obs))
	}
}

func TestTheLongFitRefusesScrambledTimes(t *testing.T) {
	rng := rand.New(rand.NewSource(2))
	obs := quietCode(rng, 51.2, 11.4, 1, 4*3600)
	for i := range obs {
		obs[i].T += (rng.Float64() - .5) * periodS
	}
	slices.SortFunc(obs, func(a, b Obs) int {
		if a.T < b.T {
			return -1
		}
		return 1
	})
	if r, _, ok := EvaluateLong(obs, periodS, rxLat, rxLon); ok && (r.Usable || r.Follow > 0.5) {
		t.Errorf("followed %.2f, usable %v", r.Follow, r.Usable)
	}
}

func TestTheLongFitRefusesAnAnticlockwiseRadar(t *testing.T) {
	obs := quietCode(rand.New(rand.NewSource(3)), 51.2, 11.4, -1, 4*3600)
	if r, _, ok := EvaluateLong(obs, periodS, rxLat, rxLon); ok && r.Usable {
		t.Errorf("usable at %.2f, %.2f", r.Fit.Lat, r.Fit.Lon)
	}
}

func TestTheLongFitNeedsEnoughBursts(t *testing.T) {
	obs := quietCode(rand.New(rand.NewSource(4)), 51.2, 11.4, 1, 4*3600)
	if _, _, ok := EvaluateLong(obs[:LongMinBursts-1], periodS, rxLat, rxLon); ok {
		t.Error("fitted too few bursts")
	}
	if _, _, ok := EvaluateLong(obs, 0, rxLat, rxLon); ok {
		t.Error("fitted without a period")
	}
}

func TestTheLongFitLeavesASecondRadarsBursts(t *testing.T) {
	rng := rand.New(rand.NewSource(5))
	strong := quietCode(rng, 51.2, 11.4, 1, 4*3600)
	weak := quietCode(rng, 48.6, 8.1, 1, 4*3600)[:200]
	obs := append(slices.Clone(strong), weak...)
	slices.SortFunc(obs, func(a, b Obs) int {
		if a.T < b.T {
			return -1
		}
		return 1
	})
	_, rest, ok := EvaluateLong(obs, periodS, rxLat, rxLon)
	if !ok || len(rest) < 150 || len(rest) > 350 {
		t.Errorf("%d bursts left over, want about the 200 of the other radar", len(rest))
	}
}

func TestPlacesFoundOverAPoleAreWrittenInOrdinaryCoordinates(t *testing.T) {
	for _, c := range [][4]float64{
		{51, -0.1, 51, -0.1}, {122.323, 178.020, 57.677, -1.980}, {-122, 10, -58, -170}, {38, 190, 38, -170}, {-37, -190, -37, 170},
	} {
		lat, lon := onGlobe(c[0], c[1])
		if math.Abs(lat-c[2]) > 1e-9 || math.Abs(lon-c[3]) > 1e-9 || DistanceKM(c[0], c[1], lat, lon) > 1e-3 {
			t.Errorf("%v became %v, %v", c[:2], lat, lon)
		}
	}
}

func TestTheLongFitKeepsToItsBurstLimitWhereTrafficIsUneven(t *testing.T) {
	const lat, lon, period = 51.2, 11.4, 4.0
	rng := rand.New(rand.NewSource(1))
	at := newSite(lat, lon)
	var bursts []longBurst
	for stretch := range 40 {
		each := 4 // aircraft answering every turn, in every other stretch
		if stretch%2 == 1 {
			each = 1
		}
		for turn := range 40 {
			if each == 1 && turn >= 6 {
				break
			}
			for range each {
				pLat, pLon := destination(rxLat, rxLon, rng.Float64()*360, 60+rng.Float64()*240)
				pos := unit(pLat, pLon)
				phase := at.turnAt(ellipsoid(pLat, pLon))
				t := (float64(stretch*40+turn)+phase-math.Floor(phase))*period + chordKM(pos, at.up)/lightKMS
				bursts = append(bursts, longBurst{aircraft{pos, ellipsoid(pLat, pLon), t}, 1, 0, pLat, pLon})
			}
		}
	}
	slices.SortFunc(bursts, func(a, b longBurst) int {
		if a.t < b.t {
			return -1
		}
		return 1
	})
	fit, ok := longSolve(bursts, period, rxLat, rxLon, longStarts, nil)
	if km := DistanceKM(fit.fit.Lat, fit.fit.Lon, lat, lon); len(bursts) <= longMaxBursts || !ok || fit.bursts > longMaxBursts || fit.bursts < longMaxBursts*8/10 || km > 1 {
		t.Fatalf("%d of %d bursts used, %.1f km away", fit.bursts, len(bursts), km)
	}
}
