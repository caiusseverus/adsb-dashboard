package sitefit

import (
	"math"
	"slices"
)

const (
	simplexXTol    = 2e-4
	simplexFTol    = 1e-7
	simplexMaxIter = 120
)

// nelderMead minimises a two-parameter function from an initial simplex.
func nelderMead(f func([2]float64) float64, start [3][2]float64) ([2]float64, float64) {
	type vertex struct {
		x [2]float64
		v float64
	}
	var s [3]vertex
	for i, x := range start {
		s[i] = vertex{x, f(x)}
	}
	sortSimplex := func() {
		slices.SortStableFunc(s[:], func(a, b vertex) int {
			switch {
			case a.v < b.v:
				return -1
			case a.v > b.v:
				return 1
			default:
				return 0
			}
		})
	}
	sortSimplex()
	for iter := 0; iter < simplexMaxIter; iter++ {
		spreadX, spreadF := 0.0, 0.0
		for _, p := range s[1:] {
			spreadX = math.Max(spreadX, math.Max(math.Abs(p.x[0]-s[0].x[0]), math.Abs(p.x[1]-s[0].x[1])))
			spreadF = math.Max(spreadF, math.Abs(p.v-s[0].v))
		}
		if spreadX <= simplexXTol && spreadF <= simplexFTol {
			break
		}
		mid := [2]float64{(s[0].x[0] + s[1].x[0]) / 2, (s[0].x[1] + s[1].x[1]) / 2}
		// along moves from the worst vertex through the opposite edge.
		along := func(k float64) vertex {
			x := [2]float64{mid[0] + k*(mid[0]-s[2].x[0]), mid[1] + k*(mid[1]-s[2].x[1])}
			return vertex{x, f(x)}
		}
		reflected := along(1)
		shrink := false
		switch {
		case reflected.v < s[0].v:
			if expanded := along(2); expanded.v < reflected.v {
				s[2] = expanded
			} else {
				s[2] = reflected
			}
		case reflected.v < s[1].v:
			s[2] = reflected
		case reflected.v < s[2].v:
			if outside := along(0.5); outside.v <= reflected.v {
				s[2] = outside
			} else {
				shrink = true
			}
		default:
			if inside := along(-0.5); inside.v < s[2].v {
				s[2] = inside
			} else {
				shrink = true
			}
		}
		if shrink {
			for i := 1; i < 3; i++ {
				x := [2]float64{(s[0].x[0] + s[i].x[0]) / 2, (s[0].x[1] + s[i].x[1]) / 2}
				s[i] = vertex{x, f(x)}
			}
		}
		sortSimplex()
	}
	return s[0].x, s[0].v
}
