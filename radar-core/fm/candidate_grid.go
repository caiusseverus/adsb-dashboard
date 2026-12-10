package fm

import (
	"math"
	"math/bits"
)

// arcSet is the set of circles behind a cluster, as indices into the selected
// circles. selectCircles admits at most maxCirclesPerFrame of them.
type arcSet [(maxCirclesPerFrame + 63) / 64]uint64

func (s *arcSet) add(i int)     { s[i/64] |= 1 << (i % 64) }
func (s arcSet) has(i int) bool { return s[i/64]&(1<<(i%64)) != 0 }

func (s *arcSet) union(o arcSet) {
	for i := range s {
		s[i] |= o[i]
	}
}

func (s arcSet) len() (n int) {
	for _, w := range s {
		n += bits.OnesCount64(w)
	}
	return n
}

func (s arcSet) intersectionLen(o arcSet) (n int) {
	for i, w := range s {
		n += bits.OnesCount64(w & o[i])
	}
	return n
}

// candidateGridMaxCells bounds each side of the grid. Cells grow to fit, so a
// far-flung candidate costs speed, not memory.
const candidateGridMaxCells = 64

// candidateGrid finds the candidates near a point without scanning them all.
// Its cells are at least one radius wide, so neighbours are at most one away.
type candidateGrid struct {
	minX, minY, cell float64
	nx, ny           int
	start            []int32 // first entry of each cell, row by row
	entries          []gridEntry
	hit              []uint64 // scratch: one bit per candidate
	members          []int32  // scratch: result of the last query
}

type gridEntry struct {
	x, y  float64
	index int32
}

func newCandidateGrid(cands []intersectionCandidate, radius float64) *candidateGrid {
	g := &candidateGrid{
		minX: math.Inf(1), minY: math.Inf(1),
		hit: make([]uint64, (len(cands)+63)/64),
	}
	maxX, maxY := math.Inf(-1), math.Inf(-1)
	finite := 0
	for _, c := range cands {
		if !isFinite(c.XKM) || !isFinite(c.YKM) {
			continue
		}
		finite++
		g.minX, maxX = math.Min(g.minX, c.XKM), math.Max(maxX, c.XKM)
		g.minY, maxY = math.Min(g.minY, c.YKM), math.Max(maxY, c.YKM)
	}
	if finite == 0 {
		return g
	}
	// The margin keeps a neighbour at exactly one radius from rounding into a
	// cell two away.
	g.cell = math.Max(radius*(1+1e-9), math.Max(maxX-g.minX, maxY-g.minY)/(candidateGridMaxCells-1))
	g.nx, g.ny = int((maxX-g.minX)/g.cell)+1, int((maxY-g.minY)/g.cell)+1

	// Counting sort by cell keeps candidates in order within a cell.
	g.start = make([]int32, g.nx*g.ny+1)
	cellOf := make([]int32, len(cands))
	for i, c := range cands {
		if !isFinite(c.XKM) || !isFinite(c.YKM) {
			cellOf[i] = -1 // near nothing, so left out of the grid
			continue
		}
		col, row := g.locate(c.XKM, c.YKM)
		cellOf[i] = int32(row*g.nx + col)
		g.start[cellOf[i]+1]++
	}
	for i := 1; i < len(g.start); i++ {
		g.start[i] += g.start[i-1]
	}
	next := append([]int32(nil), g.start...)
	g.entries = make([]gridEntry, finite)
	for i, c := range cands {
		if cellOf[i] < 0 {
			continue
		}
		g.entries[next[cellOf[i]]] = gridEntry{c.XKM, c.YKM, int32(i)}
		next[cellOf[i]]++
	}
	return g
}

func (g *candidateGrid) locate(x, y float64) (col, row int) {
	return int((x - g.minX) / g.cell), int((y - g.minY) / g.cell)
}

// within returns the candidates no further than radius from a candidate's
// position, in ascending order. The slice is reused by the next call.
func (g *candidateGrid) within(x, y, radius float64) []int32 {
	if !isFinite(x) || !isFinite(y) {
		return nil
	}
	// Squaring is much cheaper than Hypot but can round differently, so Hypot
	// still decides the few points that are on the boundary.
	inside, outside := radius*radius*(1-1e-12), radius*radius*(1+1e-12)
	col, row := g.locate(x, y)
	firstCol, lastCol := max(col-1, 0), min(col+1, g.nx-1)
	for r := max(row-1, 0); r <= min(row+1, g.ny-1); r++ {
		for _, e := range g.entries[g.start[r*g.nx+firstCol]:g.start[r*g.nx+lastCol+1]] {
			dx, dy := e.x-x, e.y-y
			d2 := dx*dx + dy*dy
			if d2 <= inside || (d2 < outside && math.Hypot(dx, dy) <= radius) {
				g.hit[e.index/64] |= 1 << (e.index % 64)
			}
		}
	}
	g.members = g.members[:0]
	for w, word := range g.hit {
		for ; word != 0; word &= word - 1 {
			g.members = append(g.members, int32(w*64+bits.TrailingZeros64(word)))
		}
		g.hit[w] = 0
	}
	return g.members
}
