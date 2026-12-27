package main

import (
	"testing"

	"github.com/caiusseverus/adsb-dashboard/radar-core/burst"
)

func observationBurstAt(seconds float64) *burst.FiredBurst {
	return &burst.FiredBurst{IID: 7, ICAO: 101, CentroidUS: seconds * 1e6, NReplies: 3, ReplyGapsUS: []float64{9830, 9830}}
}

func TestObservationIdentitySpacingAndCode(t *testing.T) {
	a := listedRadar{id: 101, periodS: 4, pattern: steadyPattern(9.83)}
	b := listedRadar{id: 102, periodS: 5, pattern: steadyPattern(6.8)}
	for _, list := range [][]listedRadar{{a, b}, {b, a}} {
		var s observationIdentity
		got := s.match(list, observationBurstAt(1), 0)
		if got.ID != a.id || got.Reason != "matched" || got.Method != "code_spacing" || got.PeriodS != 4 || len(got.CandidateIDs) != 2 {
			t.Fatal(got)
		}
	}
	var s observationIdentity
	unknown := observationBurstAt(5)
	unknown.ReplyGapsUS = []float64{3400, 5100}
	if got := s.match([]listedRadar{a, b}, unknown, 0); got.ID != 0 || got.Reason != "no_clear_match" {
		t.Fatal(got)
	}
	if got := s.match(nil, observationBurstAt(5), 0); got.ID != 0 || got.Reason != "unlisted" {
		t.Fatal(got)
	}
}

func TestObservationIdentityRecurrence(t *testing.T) {
	a := listedRadar{id: 101, periodS: 4, pattern: steadyPattern(9.83)}
	b := listedRadar{id: 102, periodS: 5, pattern: steadyPattern(6.8)}
	like := b
	like.pattern = a.pattern
	for _, tc := range []struct {
		name       string
		candidates []listedRadar
		tentative  int
	}{
		{"sole listing", []listedRadar{a}, 0},
		{"tentative competitor", []listedRadar{a, b}, 1},
		{"indistinguishable spacing but different rotation", []listedRadar{like, a}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var s observationIdentity
			for _, sec := range []float64{1, 5, 5} {
				if got := s.match(tc.candidates, observationBurstAt(sec), tc.tentative); got.ID != 0 {
					t.Fatal(got)
				}
			}
			other := observationBurstAt(9)
			other.IID = 8
			if got := s.match(tc.candidates, other, tc.tentative); got.ID != 0 {
				t.Fatal("cross-code history", got)
			}
			other.IID = 7
			other.ICAO = 102
			if got := s.match(tc.candidates, other, tc.tentative); got.ID != 0 {
				t.Fatal("cross-target history", got)
			}
			got := s.match(tc.candidates, observationBurstAt(9), tc.tentative)
			if got.ID != 101 || got.Method != "code_spacing_rotation" || got.Recurrences != 2 {
				t.Fatal(got)
			}
			if got := s.match(tc.candidates, observationBurstAt(60), tc.tentative); got.ID != 0 {
				t.Fatal("stale recurrence", got)
			}
		})
	}
}

// A radar that turns at one of its other known speeds is matched as at its
// listed one; two radars that may turn alike stay apart from neither.
func TestObservationIdentityOtherSpeeds(t *testing.T) {
	a := listedRadar{id: 101, periodS: 7.78, otherSpeedsS: []float64{7.855}, pattern: steadyPattern(9.83)}
	alike := listedRadar{id: 102, periodS: 5, otherSpeedsS: []float64{7.856}, pattern: a.pattern}
	other := listedRadar{id: 102, periodS: 5, otherSpeedsS: []float64{7.856}, pattern: steadyPattern(6.8)}
	last := func(periodS float64, list ...listedRadar) (m observationMatch) {
		var s observationIdentity
		for i := range 5 {
			m = s.match(list, observationBurstAt(1+float64(i)*periodS), 0)
		}
		return m
	}
	for _, periodS := range []float64{7.78, 7.855} {
		if m := last(periodS, a); m.ID != a.id || m.PeriodS != periodS || m.Method != "code_spacing_rotation" {
			t.Errorf("turning in %v s: %+v", periodS, m)
		}
	}
	if m := last(7.855, a, alike); m.ID != 0 || m.Reason != "rotation_conflict" {
		t.Errorf("either could turn so: %+v", m)
	}
	if m := last(7.855, a, other); m.ID != 0 || m.Reason != "period_conflict" {
		t.Errorf("told apart by the pulses alone: %+v", m)
	}
	if m := last(7.78, a, other); m.ID != a.id {
		t.Errorf("the other never turns so: %+v", m)
	}
}

func TestObservationIdentityUnresolvedRotations(t *testing.T) {
	a := listedRadar{id: 101, periodS: 4, pattern: steadyPattern(9.83)}
	for _, period := range []float64{4, 4.00008, 4.02, 2} {
		b := listedRadar{id: 102, periodS: period, pattern: a.pattern}
		var s observationIdentity
		for _, sec := range []float64{1, 5, 9, 13} {
			got := s.match([]listedRadar{a, b}, observationBurstAt(sec), 0)
			if got.ID != 0 {
				t.Fatalf("period %.6f should not win: %+v", period, got)
			}
		}
	}
}

func TestObservationIdentityBounded(t *testing.T) {
	a := listedRadar{id: 101, periodS: 4, pattern: steadyPattern(9.83)}
	var s observationIdentity
	f := observationBurstAt(1)
	for i := uint32(1); i <= observationHistoryKeys+1; i++ {
		f.ICAO = i
		s.match([]listedRadar{a}, f, 0)
	}
	if len(s.recent) != observationHistoryKeys || s.lru.Len() != observationHistoryKeys || s.recent[7<<24|1] != nil {
		t.Fatal("history did not evict least recent key")
	}
}
