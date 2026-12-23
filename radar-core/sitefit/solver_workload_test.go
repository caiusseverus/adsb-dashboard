package sitefit

import (
	"math"
	"math/rand"
	"reflect"
	"testing"
)

var (
	workloadFamilies []Family
	workloadSweeps   []Sweep
	workloadTurns    int
	workloadStarts   []candidate
	workloadResult   Result
	workloadLoss     float64
)

func BenchmarkSolverWorkload(b *testing.B) {
	bursts, obs := sharedCode(rand.New(rand.NewSource(10517)), []radarSpec{{51.3, 11.7, 4}, {49.2, 8.4, 5.3}}, 120)
	sweeps := synthetic(rand.New(rand.NewSource(71)), 51.3, 11.7, 1, 12, 0.2)
	b.Run("Intervals", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			workloadFamilies = FindFamilies(bursts, 3)
		}
	})
	b.Run("Sweeps", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			workloadSweeps, workloadTurns = BestSweeps(obs, 4, rxLat, rxLon)
		}
	})
	b.Run("CappedObjective", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			workloadLoss = loss(sweeps, 51.21, 11.73, 1)
		}
	})
	b.Run("Grid", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			workloadStarts = coarse(sweeps)
		}
	})
	b.Run("Evaluate", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			workloadResult, _ = Evaluate(sweeps)
		}
	})
}

// Sparse fast turns may have too little independent evidence, while an
// exact repeat from one point is underdetermined however low its residual.
func TestSolverWorkloadSparseAndDegenerateControls(t *testing.T) {
	t.Run("sparse", func(t *testing.T) {
		o := []Obs{{1, 1000.0, 50, 10.1}, {2, 1000.1, 50.2, 10.3}, {3, 1000.2, 50.4, 10.5}}
		for _, turns := range sweepTurns {
			if got := TurnSweeps(o, periodS, turns, rxLat, rxLon); len(got) != 0 {
				t.Fatalf("%d turns made evidence from only three aircraft: %+v", turns, got)
			}
		}
		s, _ := BestSweeps(o, periodS, rxLat, rxLon)
		if _, ok := Evaluate(s); ok {
			t.Fatal("evaluated insufficient sparse input")
		}
		o = []Obs{{1, 1000.1, 50, 10.1}, {2, 1000.2, 50.2, 10.3},
			{3, 1004.1, 50.4, 10.5}, {4, 1004.2, 50.6, 10.7},
			{1, 1008.1, 50, 10.1}, {2, 1008.2, 50.2, 10.3},
			{3, 1012.1, 50.4, 10.5}, {4, 1012.2, 50.6, 10.7}}
		s, turns := BestSweeps(o, periodS, rxLat, rxLon)
		if turns != 2 || len(s) != 2 || s[0].Aircraft() != 4 || s[1].Aircraft() != 4 {
			t.Fatalf("sparse multi-turn recovery lost history: %d turns, %d sweeps", turns, len(s))
		}
	})
	t.Run("geometry-control", func(t *testing.T) {
		// Exact coincident static points are deliberately degenerate; this
		// characterizes the objective and does not select a new release gate.
		var o []Obs
		for _, ts := range []float64{1001, 1005} {
			for id := uint32(1); id <= 4; id++ {
				o = append(o, Obs{id, ts, 50.1, 10.2})
			}
		}
		s := TurnSweeps(o, periodS, 1, rxLat, rxLon)
		if len(s) != 2 {
			t.Fatalf("expected two chronological windows, got %d", len(s))
		}
		compareCoarseStarts(t, s) // entire grid ties in both rotation directions
		// Opposite hypothetical sites both explain identical observations.
		for _, at := range [][2]float64{{49, 9}, {51, 11}} {
			if got := loss(s, at[0], at[1], 1); got != 0 {
				t.Fatalf("location appears identifiable in degenerate fixture; loss %v at %v", got, at)
			}
		}
	})
}

func unsharedEvaluateForParity(s []Sweep) (Result, bool) {
	if len(s) < 2 {
		return Result{}, false
	}
	half := len(s) / 2
	r := Result{Fit: Solve(s), FirstHalf: Solve(s[:half]), SecondHalf: Solve(s[half:])}
	r.HalvesKM = DistanceKM(r.FirstHalf.Lat, r.FirstHalf.Lon, r.SecondHalf.Lat, r.SecondHalf.Lon)
	r.TimingShare = timingShare(s, r.Fit)
	x, y := s[0].Receiver()
	r.Usable = r.Fit.Dir > 0 && withinReach(r.Fit, x, y) && halvesAgree(r.HalvesKM, r.Fit.LossS, DistanceKM(x, y, r.Fit.Lat, r.Fit.Lon))
	if FarSearch && r.Fit.Dir < 0 {
		if far := evaluateFar(s); far.Fit.LossS < r.Fit.LossS {
			return far, true
		}
	}
	return r, true
}

func TestSolverWorkloadExactFullAndHalves(t *testing.T) {
	for _, tc := range []struct {
		name     string
		dir, n   int
		outliers float64
	}{
		{"odd-clockwise", 1, 5, 0},
		{"even-contaminated", 1, 6, 0.4},
		{"minimum-mirror", -1, 2, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := synthetic(rand.New(rand.NewSource(95)), 51.3, 11.7, tc.dir, tc.n, tc.outliers)
			compareCoarseStarts(t, s)
			previous := FarSearch
			defer func() { FarSearch = previous }()
			for _, far := range []bool{false, true} {
				FarSearch = far
				want, wok := unsharedEvaluateForParity(s)
				got, gok := Evaluate(s)
				if !wok || !gok || !reflect.DeepEqual(got, want) {
					t.Fatalf("far=%v result changed: got %+v (%v); want %+v (%v)", far, got, gok, want, wok)
				}
			}
		})
	}
	for _, dir := range []int{-1, 1, 0} {
		s := synthetic(rand.New(rand.NewSource(74)), 51.3, 11.7, 1, 3, .2)
		site := newSite(51.21, 11.73)
		var total float64
		for i := range s {
			var c, cc [maxAircraft]float64
			n := len(s[i].aircraft)
			s[i].phases(site, c[:n], cc[:n])
			phase := c[:n]
			if dir < 0 {
				phase = cc[:n]
			}
			_, v := medoid(phase, s[i].period)
			total += v / float64(n)
		}
		if got, want := loss(s, 51.21, 11.73, dir), total/float64(len(s)); math.Float64bits(got) != math.Float64bits(want) {
			t.Fatalf("direction %d objective changed: %0.17g != %0.17g", dir, got, want)
		}
	}
}

func compareCoarseStarts(t *testing.T, s []Sweep) {
	t.Helper()
	h := len(s) / 2
	got := coarseWithHalves(s)
	want := [3][]candidate{coarse(s), coarse(s[:h]), coarse(s[h:])}
	for i := range want {
		if len(got[i]) != len(want[i]) {
			t.Fatalf("coarse group %d has %d vs %d starts", i, len(got[i]), len(want[i]))
		}
		for j, x := range want[i] {
			g := got[i][j]
			if g != x || math.Float64bits(g.value) != math.Float64bits(x.value) {
				t.Fatalf("group %d start %d: %+v != %+v", i, j, g, x)
			}
		}
	}
}

func TestSolverWorkloadMixedReceiverLegacyParity(t *testing.T) {
	s := synthetic(rand.New(rand.NewSource(843)), 51.3, 11.7, 1, 4, 0.1)
	s[len(s)/2].rxLon += 0.5
	compareCoarseStarts(t, s)
}

// The quicker search for the middle phase must give the very value the plain
// one gives, ties included, or fits would move.
func TestMedoidMatchesEveryPair(t *testing.T) {
	r := rand.New(rand.NewSource(3))
	for range 200000 {
		period := 0.05 + r.Float64()*13
		phases := make([]float64, r.Intn(maxAircraft+3))
		base := r.Float64() * period
		for i := range phases {
			switch r.Intn(4) {
			case 0:
				phases[i] = wrap(r.Float64()*period, period)
			case 1:
				phases[i] = wrap(base+r.NormFloat64()*0.05, period)
			case 2:
				phases[i] = wrap(base+float64(r.Intn(5))*capS, period)
			default:
				phases[i] = phases[r.Intn(i+1)]
			}
		}
		at, sum := medoid(phases, period)
		wantAt, wantSum := medoidOf(phases, phases, period)
		if math.Float64bits(at) != math.Float64bits(wantAt) || math.Float64bits(sum) != math.Float64bits(wantSum) {
			t.Fatalf("period %v, phases %v: %v, %v; want %v, %v", period, phases, at, sum, wantAt, wantSum)
		}
	}
}
