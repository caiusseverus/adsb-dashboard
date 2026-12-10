package fm

import (
	"fmt"
	"math"
	"math/rand"
	"reflect"
	"sort"
	"testing"
)

// referenceCluster and referenceBuildClusters are the direct, all-pairs form of
// buildClusters. They define its answer: the fast version must match them bit
// for bit, because the solver ranks clusters on exact weights.
type referenceCluster struct {
	meanX, meanY, rms, weight float64
	members                   int
	arcs                      map[int]struct{}
}

func referenceBuildClusters(cands []intersectionCandidate, radius float64) []referenceCluster {
	neighborhoods := []referenceCluster{}
	for _, center := range cands {
		members := []intersectionCandidate{}
		for _, c := range cands {
			if math.Hypot(c.XKM-center.XKM, c.YKM-center.YKM) <= radius {
				members = append(members, c)
			}
		}
		tw, mx, my, ss := 0.0, 0.0, 0.0, 0.0
		arcs := map[int]struct{}{}
		for _, m := range members {
			tw += m.Weight
			mx += m.XKM * m.Weight
			my += m.YKM * m.Weight
			arcs[m.ArcI] = struct{}{}
			arcs[m.ArcJ] = struct{}{}
		}
		if tw <= 0 {
			continue
		}
		mx /= tw
		my /= tw
		for _, m := range members {
			ss += m.Weight * (sq(m.XKM-mx) + sq(m.YKM-my))
		}
		neighborhoods = append(neighborhoods, referenceCluster{mx, my, math.Sqrt(ss / tw), tw, len(members), arcs})
	}
	sort.Slice(neighborhoods, func(i, j int) bool {
		a, b := neighborhoods[i], neighborhoods[j]
		if a.weight != b.weight {
			return a.weight > b.weight
		}
		if a.members != b.members {
			return a.members > b.members
		}
		return a.rms < b.rms
	})
	mergeLike := func(a, b referenceCluster) bool {
		inter := 0
		for k := range a.arcs {
			if _, ok := b.arcs[k]; ok {
				inter++
			}
		}
		jac := float64(inter) / float64(len(a.arcs)+len(b.arcs)-inter)
		overlap := float64(inter) / float64(min(len(a.arcs), len(b.arcs)))
		rmsScale := math.Max(math.Max(a.rms, b.rms), 1e-3)
		limit := math.Min(clusterMergeMaxKM, math.Max(clusterMergeDistanceFrac*radius, clusterMergeRMSMult*rmsScale))
		return math.Hypot(a.meanX-b.meanX, a.meanY-b.meanY) <= limit &&
			(jac >= clusterMergeMinJaccard || overlap >= clusterMergeMinOverlap)
	}
	merged := []referenceCluster{}
	for _, c := range neighborhoods {
		into := -1
		for i, kept := range merged {
			if mergeLike(c, kept) {
				into = i
				break
			}
		}
		if into < 0 {
			merged = append(merged, c)
			continue
		}
		dom, other := merged[into], c
		if c.weight > dom.weight || (math.Abs(c.weight-dom.weight) < 1e-9 && c.members > dom.members) {
			dom, other = c, dom
		}
		for k := range other.arcs {
			dom.arcs[k] = struct{}{}
		}
		merged[into] = dom
	}
	return merged
}

// syntheticCircles returns circles that pass near a common radar position, as
// aircraft pairs do. noiseKM spreads them and stray is the unrelated share.
func syntheticCircles(rng *rand.Rand, n int, noiseKM, stray float64) []scoredCircle {
	radarX, radarY := rng.Float64()*400-200, rng.Float64()*400-200
	out := make([]scoredCircle, n)
	for i := range out {
		x, y := rng.Float64()*500-250, rng.Float64()*500-250
		r := math.Hypot(x-radarX, y-radarY) + rng.NormFloat64()*noiseKM
		if rng.Float64() < stray {
			r = 20 + rng.Float64()*300
		}
		out[i] = scoredCircle{
			rawCircle:   rawCircle{CxKM: x, CyKM: y, RKM: math.Abs(r), RxBearing: rng.Float64() * 360},
			CircleScore: rng.Float64(),
		}
	}
	return out
}

func syntheticCandidates(rng *rand.Rand, n int, noiseKM, stray float64) []intersectionCandidate {
	circles := syntheticCircles(rng, n, noiseKM, stray)
	return filterCandidates(intersections(circles), circles)
}

func assertClustersMatchReference(t *testing.T, cands []intersectionCandidate, radius float64) {
	t.Helper()
	want := referenceBuildClusters(cands, radius)
	got := []referenceCluster{}
	for _, c := range buildClusters(cands, radius) {
		arcs := map[int]struct{}{}
		for arc := 0; arc < maxCirclesPerFrame; arc++ {
			if c.Contributing.has(arc) {
				arcs[arc] = struct{}{}
			}
		}
		got = append(got, referenceCluster{c.MeanXKM, c.MeanYKM, c.RMSKM, c.TotalWeight, c.MemberCount, arcs})
	}
	if len(got) != len(want) {
		t.Fatalf("got %d clusters from %d candidates, want %d", len(got), len(cands), len(want))
	}
	for i := range want {
		if clusterBits(got[i]) != clusterBits(want[i]) || !reflect.DeepEqual(got[i].arcs, want[i].arcs) {
			t.Fatalf("cluster %d differs:\n got=%+v\nwant=%+v", i, got[i], want[i])
		}
	}
}

// clusterBits compares exactly, and lets a NaN spread equal itself.
func clusterBits(c referenceCluster) [5]uint64 {
	return [5]uint64{
		math.Float64bits(c.meanX), math.Float64bits(c.meanY), math.Float64bits(c.rms),
		math.Float64bits(c.weight), uint64(c.members),
	}
}

func TestBuildClustersMatchesReference(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	for i := 0; i < 250; i++ {
		n := 2 + rng.Intn(39)
		if i%25 == 0 {
			n = maxCirclesPerFrame
		}
		noise := []float64{0, 0.5, 5, 40}[i%4]
		cands := syntheticCandidates(rng, n, noise, float64(i%5)/4)
		assertClustersMatchReference(t, cands, intersectionClusterRadius)
	}
}

// Points exactly on the radius, equal weights and zero weights are where a
// faster distance test or a different visiting order would show.
func TestBuildClustersMatchesReferenceOnTiesAndBoundaries(t *testing.T) {
	rng := rand.New(rand.NewSource(2))
	weights := []float64{0, 0.25, 0.25, 1}
	for i := 0; i < 200; i++ {
		cands := make([]intersectionCandidate, 1+rng.Intn(200))
		for j := range cands {
			// A 3-4-5 lattice puts many pairs exactly on the 40 km radius.
			cands[j] = intersectionCandidate{
				XKM: float64(rng.Intn(30)-15) * 8, YKM: float64(rng.Intn(30)-15) * 8,
				Weight: weights[rng.Intn(len(weights))],
				ArcI:   rng.Intn(maxCirclesPerFrame), ArcJ: rng.Intn(maxCirclesPerFrame),
			}
		}
		assertClustersMatchReference(t, cands, intersectionClusterRadius)
	}
	assertClustersMatchReference(t, nil, intersectionClusterRadius)
}

// One bad position must not take the worker down.
func TestBuildClustersIgnoresNonFiniteCandidates(t *testing.T) {
	cands := syntheticCandidates(rand.New(rand.NewSource(4)), 12, 5, 0.3)
	for i, bad := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		cands[i*3].XKM = bad
		cands[i*3+1].YKM = bad
	}
	assertClustersMatchReference(t, cands, intersectionClusterRadius)
}

func BenchmarkBuildClusters(b *testing.B) {
	for _, circles := range []int{20, 40, maxCirclesPerFrame} {
		cands := syntheticCandidates(rand.New(rand.NewSource(3)), circles, 5, 0.3)
		b.Run(fmt.Sprintf("circles=%d/cands=%d", circles, len(cands)), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				buildClusters(cands, intersectionClusterRadius)
			}
		})
	}
}
