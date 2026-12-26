// Package spacing tells radars that share an interrogator code apart by their
// pulse spacing.
//
// A radar interrogates an aircraft several times as its beam passes, so the gaps
// between the replies in one burst are its pulse spacing, or multiples of it
// where a reply was missed. Some radars use one spacing, others vary it in a
// fixed pattern. Either way the distribution of gaps is a fingerprint, which a
// Pattern holds. Two radars of the same make can have the same one, so spacing
// supports the rotation period and does not replace it.
package spacing

import (
	"cmp"
	"math"
	"slices"
)

const (
	// MaxGaps is how many gaps of a burst are kept.
	MaxGaps = 8

	binUS    = 50.0
	minGapUS = 500.0
	bins     = 1200 // up to 60 ms

	// floor is the share of a pattern spread evenly over all bins, so that a
	// stray gap counts against a radar without ruling it out.
	floor = 0.02
	// sureMargin is how far the best radar's log likelihood must lead.
	sureMargin = 3.0

	minSpacingMS    = 2.5
	maxSpacingMS    = 45.0
	spacingStepMS   = 0.02
	spacingTolMS    = 0.25
	spacingMultiple = 6
)

// Gaps are the gaps in one burst as bin numbers from 1; 0 marks an unused place.
type Gaps [MaxGaps]uint16

// NewGaps bins gaps given in microseconds. Gaps outside the range are left out.
func NewGaps(gapsUS []float64) Gaps {
	var out Gaps
	n := 0
	for _, gap := range gapsUS {
		if n == MaxGaps {
			break
		}
		if gap >= minGapUS && gap < bins*binUS {
			out[n] = uint16(gap/binUS) + 1
			n++
		}
	}
	return out
}

// Histogram counts gaps by length.
type Histogram struct {
	counts [bins]float64
	total  float64
}

// Add counts the gaps of one burst.
func (h *Histogram) Add(gaps Gaps) {
	for _, bin := range gaps {
		if bin == 0 {
			return
		}
		h.counts[bin-1]++
		h.total++
	}
}

// Total is the number of gaps counted.
func (h *Histogram) Total() int { return int(h.total) }

// Sparse lists the bins holding gaps, numbered from 1 as in Gaps and in
// increasing order, with how many gaps each holds. HistogramFrom reverses it.
func (h *Histogram) Sparse() (binNumbers []uint16, counts []uint32) {
	for i, count := range h.counts {
		if count > 0 {
			binNumbers = append(binNumbers, uint16(i+1))
			counts = append(counts, uint32(count))
		}
	}
	return binNumbers, counts
}

// HistogramFrom rebuilds a histogram from Sparse's lists. False when they are
// not a histogram: unequal lengths, a bin out of range or out of order, a
// zero count, or no gaps at all.
func HistogramFrom(binNumbers []uint16, counts []uint32) (*Histogram, bool) {
	if len(binNumbers) != len(counts) || len(counts) == 0 {
		return nil, false
	}
	h := &Histogram{}
	last := uint16(0)
	for i, bin := range binNumbers {
		if bin <= last || bin > bins || counts[i] == 0 {
			return nil, false
		}
		h.counts[bin-1] = float64(counts[i])
		h.total += float64(counts[i])
		last = bin
	}
	return h, true
}

// Pattern is the distribution of a radar's gaps.
type Pattern struct {
	share [bins]float64
	log   [bins]float64
}

// Pattern smooths the histogram over neighbouring bins. It is nil when empty.
func (h *Histogram) Pattern() *Pattern {
	if h.total == 0 {
		return nil
	}
	p := &Pattern{}
	for i := range p.share {
		sum := 2 * h.counts[i]
		if i > 0 {
			sum += h.counts[i-1]
		}
		if i < bins-1 {
			sum += h.counts[i+1]
		}
		p.share[i] = (1-floor)*sum/(4*h.total) + floor/bins
		p.log[i] = math.Log(p.share[i])
	}
	return p
}

// Match compares two patterns: 1 when equal, near 0 when they share no gaps.
func (p *Pattern) Match(q *Pattern) float64 {
	sum := 0.0
	for i := range p.share {
		sum += math.Sqrt(p.share[i] * q.share[i])
	}
	return sum
}

// Sort returns the index of the pattern a burst belongs to, or -1 when it has no
// gaps or more than one pattern fits it about as well.
func Sort(gaps Gaps, patterns []*Pattern) int {
	if gaps[0] == 0 || len(patterns) < 2 {
		return -1
	}
	best, first, second := -1, math.Inf(-1), math.Inf(-1)
	for i, p := range patterns {
		score := 0.0
		for _, bin := range gaps {
			if bin == 0 {
				break
			}
			score += p.log[bin-1]
		}
		if score > first {
			best, first, second = i, score, first
		} else if score > second {
			second = score
		}
	}
	if first-second <= sureMargin {
		return -1
	}
	return best
}

// Spacing estimates the pulse spacing in milliseconds: the value whose
// multiples explain the most gaps beyond chance. Excess is that share, from 0
// to 1, and is low for radars whose pattern is not built on one spacing.
func (h *Histogram) Spacing() (ms, excess float64) {
	if h.total == 0 {
		return 0, 0
	}
	var trial, scores []float64
	best := 0.0
	for t := minSpacingMS; t < maxSpacingMS; t += spacingStepMS {
		near := 0.0
		h.eachMultiple(t, func(_, _, count float64) { near += count })
		score := near/h.total - 2*spacingTol(t)/t
		trial, scores = append(trial, t), append(scores, score)
		best = max(best, score)
	}
	// A sub-multiple can explain a few stray gaps the true spacing misses, such
	// as another radar's, and so score a little higher: among near-equal
	// scores the longest spacing wins, as the period search does.
	for i, t := range trial {
		if scores[i] >= spacingNearBest*best && t > ms {
			ms = t
		}
	}
	if ms == 0 {
		return 0, 0
	}
	// Every value close to the true one explains the same gaps, so fit it to them.
	for range 3 {
		num, den := 0.0, 0.0
		h.eachMultiple(ms, func(n, gap, count float64) {
			num += count * n * gap
			den += count * n * n
		})
		if den > 0 {
			ms = num / den
		}
	}
	return ms, max(0, h.beyondChance(ms))
}

// beyondChance is the share of gaps near multiples of ms, less the share that
// gaps spread evenly up to the longest one would have there.
func (h *Histogram) beyondChance(ms float64) float64 {
	last := bins - 1
	for h.counts[last] == 0 {
		last--
	}
	const first = int(minGapUS / binUS)
	near, covered := 0.0, 0.0
	h.eachMultiple(ms, func(_, gapMS, count float64) {
		near += count
		if bin := int(gapMS * 1000 / binUS); bin >= first && bin <= last {
			covered++
		}
	})
	return near/h.total - covered/float64(last-first+1)
}

// spacingNearBest is how close to the best score a longer spacing must come to win.
const spacingNearBest = 0.9

func spacingTol(t float64) float64 { return min(spacingTolMS, 0.12*t) }

// eachMultiple visits the bins near multiples n of a spacing of t milliseconds.
func (h *Histogram) eachMultiple(t float64, visit func(n, gapMS, count float64)) {
	for n := 1.0; n <= spacingMultiple; n++ {
		width := spacingTol(t) * math.Sqrt(n)
		lo := int(math.Ceil((n*t-width)*1000/binUS - 0.5))
		hi := int(math.Floor((n*t+width)*1000/binUS - 0.5))
		for i := max(lo, 0); i <= min(hi, bins-1); i++ {
			visit(n, (float64(i)+0.5)*binUS/1000, h.counts[i])
		}
	}
}

// Peak is a common gap: its length and the share of all gaps near it.
type Peak struct {
	MS    float64
	Share float64
}

const (
	peakHalfWidth = 2    // bins either side counted as the same gap
	peakMinShare  = 0.03 // smaller peaks are noise
)

// Peaks lists up to n of the most common gaps, most common first. A staggered
// radar shows several; a regular one shows its spacing and its multiples.
func (h *Histogram) Peaks(n int) []Peak {
	if h.total == 0 || n <= 0 {
		return nil
	}
	var near [bins]float64
	for i := range near {
		for j := max(i-peakHalfWidth, 0); j <= min(i+peakHalfWidth, bins-1); j++ {
			near[i] += h.counts[j]
		}
	}
	var candidates []int
	for i := range near {
		left := i == 0 || near[i] > near[i-1]
		right := i == bins-1 || near[i] >= near[i+1]
		if left && right && near[i]/h.total >= peakMinShare {
			candidates = append(candidates, i)
		}
	}
	slices.SortStableFunc(candidates, func(a, b int) int { return cmp.Compare(near[b], near[a]) })
	var peaks []Peak
	var taken []int
	for _, i := range candidates {
		if len(peaks) == n {
			break
		}
		if slices.ContainsFunc(taken, func(j int) bool { return abs(i-j) <= 2*peakHalfWidth }) {
			continue
		}
		weighted := 0.0
		for j := max(i-peakHalfWidth, 0); j <= min(i+peakHalfWidth, bins-1); j++ {
			weighted += h.counts[j] * (float64(j) + 0.5) * binUS / 1000
		}
		taken = append(taken, i)
		peaks = append(peaks, Peak{MS: weighted / near[i], Share: near[i] / h.total})
	}
	return peaks
}

func abs(x int) int {
	if x < 0 {
		return -x
	}
	return x
}
