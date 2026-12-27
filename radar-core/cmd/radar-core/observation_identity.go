package main

import (
	"container/list"
	"math"

	"github.com/caiusseverus/adsb-dashboard/radar-core/burst"
	"github.com/caiusseverus/adsb-dashboard/radar-core/spacing"
)

// No target position, production route, sync or estimated aircraft state enters
// the attribution decision. The caller supplies only radars on the burst code
// and resets the history when the catalogue or receiver epoch changes.
type observationMatch struct {
	ID             int64
	Reason, Method string
	CandidateIDs   []int64
	PeriodS        float64
	Recurrences    int
}

const (
	observationHistoryKeys   = 4096
	observationHistoryBursts = 16
)

// Indexed by the packed II/SI code and 24-bit ICAO. The replay/worker owner
// serializes calls. A new key displaces one old key in constant time.
type observationIdentity struct {
	recent map[uint32]*list.Element
	lru    list.List
}

type observationHistory struct {
	key    uint32
	n      int
	events [observationHistoryBursts]struct {
		us      float64
		support uint16 // bit i is set when the ith saved pattern beat background
	}
}

func (s *observationIdentity) history(key uint32) *observationHistory {
	if el := s.recent[key]; el != nil {
		s.lru.MoveToFront(el)
		return el.Value.(*observationHistory)
	}
	if s.recent == nil {
		s.recent = make(map[uint32]*list.Element)
	}
	if len(s.recent) == observationHistoryKeys {
		el := s.lru.Back()
		h := el.Value.(*observationHistory)
		delete(s.recent, h.key)
		*h = observationHistory{key: key}
		s.lru.MoveToFront(el)
		s.recent[key] = el
		return h
	}
	h := &observationHistory{key: key}
	s.recent[key] = s.lru.PushFront(h)
	return h
}

// A relative victory over another listed transmitter can still be an awful
// match. Require a margin over a flat distribution of admissible gaps too.
// Form it through NewGaps so the background follows the worker's binning.
var observationBackground = func() *spacing.Pattern {
	var h spacing.Histogram
	for us := 500.0; us < 60000; us += 50 {
		h.Add(spacing.NewGaps([]float64{us}))
	}
	return h.Pattern()
}()

// Count distinct preceding rotations supported by the same pulse pattern.
// A repeated message in one rotation cannot vote twice. Limit to four turns
// and 30 ms timing error, provisional diagnostics pending bearing validation.
func (h *observationHistory) turns(us, periodS float64, bit uint16) int {
	var seen [5]bool
	n := 0
	for _, event := range h.events[:h.n] {
		if event.support&bit == 0 {
			continue
		}
		dt := (us - event.us) / 1e6
		turn := math.Round(dt / periodS)
		if turn >= 1 && turn <= 4 && math.Abs(dt-turn*periodS) <= 0.030 && !seen[int(turn)] {
			n++
			seen[int(turn)] = true
		}
	}
	return n
}

func (s *observationIdentity) match(radars []listedRadar, f *burst.FiredBurst, tentative int) observationMatch {
	var out observationMatch
	if len(radars) == 0 {
		out.Reason = "unlisted"
		return out
	}
	if len(radars) > spacingMaxRadars {
		out.Reason = "too_many_candidates"
		return out
	}
	var patterns [spacingMaxRadars]*spacing.Pattern
	for i, r := range radars {
		out.CandidateIDs = append(out.CandidateIDs, r.id)
		patterns[i] = r.pattern
	}
	gaps := spacing.NewGaps(f.ReplyGapsUS)
	if gaps[0] == 0 {
		out.Reason = "no_spacing"
		return out
	}
	if f.ICAO == 0 || f.ICAO > 0xffffff || f.CentroidUS < 0 || math.IsNaN(f.CentroidUS) || math.IsInf(f.CentroidUS, 0) {
		out.Reason = "invalid_burst"
		return out
	}
	var support uint16
	for i, r := range radars {
		if r.pattern == nil {
			out.Reason = "missing_pattern"
			return out
		}
		for _, other := range radars[:i] {
			if other.id == r.id {
				out.Reason = "duplicate_identity"
				return out
			}
		}
		if spacing.Sort(gaps, []*spacing.Pattern{r.pattern, observationBackground}) == 0 {
			support |= 1 << i
		}
	}
	if support == 0 {
		out.Reason = "no_clear_match"
		return out
	}
	h := s.history(uint32(f.IID)<<24 | f.ICAO)
	if h.n > 0 && h.events[0].us >= f.CentroidUS {
		out.Reason = "late_or_duplicate"
		return out
	}

	winner := spacing.Sort(gaps, patterns[:len(radars)])
	recurring, recurringS := -1, 0.0
	for i, r := range radars {
		if support&(1<<i) == 0 {
			continue
		}
		// Some radars turn at one of a few known speeds, not always the listed one.
		n, periodS := 0, 0.0
		for _, s := range r.speedsS() {
			if m := h.turns(f.CentroidUS, s, 1<<i); m > n {
				n, periodS = m, s
			}
		}
		if n >= 2 {
			if recurring == -1 {
				recurring, recurringS = i, periodS
				out.Recurrences = n
			} else {
				recurring = -2
			}
		}
	}
	h.n = min(h.n+1, len(h.events))
	copy(h.events[1:h.n], h.events[:h.n-1])
	h.events[0].us, h.events[0].support = f.CentroidUS, support

	if recurring == -2 || (winner >= 0 && recurring >= 0 && winner != recurring) {
		out.Reason = "rotation_conflict"
		return out
	}
	if recurring >= 0 {
		winner = recurring
		out.Method = "code_spacing_rotation"
	} else {
		switch {
		case len(radars) == 1:
			out.Reason = "sole_listing"
			return out
		case tentative > 0:
			out.Reason = "tentative_competitor"
			return out
		case winner < 0 || support&(1<<winner) == 0:
			out.Reason = "no_clear_match"
			return out
		}
		out.Method = "code_spacing"
	}
	chosen := radars[winner]
	chosenS := chosen.speedsS()
	if recurring >= 0 {
		chosenS = []float64{recurringS} // it is known to turn at this one now
	}
	for i, r := range radars {
		if i == winner {
			continue
		}
		// Historical ownership was attached by nearest period within 1%.
		// Do not resolve periods inside normal wander by a spacing win.
		delta := math.Inf(1)
		for _, a := range chosenS {
			for _, b := range r.speedsS() {
				delta = min(delta, math.Abs(a-b)/math.Max(a, b))
			}
		}
		if delta <= spacingSamePeriod || (delta <= 0.01 && recurring < 0) {
			out.Reason = "period_conflict"
			return out
		}
		if recurring < 0 && chosen.pattern.Match(r.pattern) >= spacingSamePattern {
			out.Reason = "lookalike"
			return out
		}
	}
	out.ID, out.PeriodS, out.Reason = chosen.id, chosenS[0], "matched"
	return out
}
