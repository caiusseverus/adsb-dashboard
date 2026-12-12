package main

// Learning to tell radars on one code apart by pulse spacing (see
// radar-core/spacing). After each period search it learns the spacing pattern of
// every family found, remembers the radar, and checks how well the patterns
// learned in earlier searches sort the new bursts. Results go to the site-fit
// log as "spacing" records, and the patterns to the burst sorter if it is on.

import (
	"log/slog"
	"math"
	"slices"
	"time"

	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
	"github.com/caiusseverus/adsb-dashboard/radar-core/sitefit"
	"github.com/caiusseverus/adsb-dashboard/radar-core/spacing"
)

const (
	spacingMinGaps     = 100   // per family, to learn a pattern
	spacingSamePeriod  = 0.006 // relative; periods of some radars wander by 0.5 %
	spacingSamePattern = 0.8
	spacingMaxRadars   = 12 // remembered per IID
)

// spacingRadar is a radar recognised from one search to the next.
type spacingRadar struct {
	id       int
	period   float64
	first    *spacing.Pattern
	latest   *spacing.Pattern
	firstAt  time.Time
	latestAt time.Time
}

type spacingRecord struct {
	At      time.Time            `json:"at"`
	Kind    string               `json:"kind"`
	IID     uint8                `json:"iid"`
	Bursts  int                  `json:"bursts"`
	Gaps    int                  `json:"with_gaps"` // bursts with at least one usable gap
	Radars  []spacingRadarRecord `json:"radars"`
	Seconds float64              `json:"seconds"`
}

type spacingRadarRecord struct {
	Radar     int     `json:"radar"`
	New       bool    `json:"new,omitempty"`
	PeriodS   float64 `json:"period_s"`
	Bursts    int     `json:"bursts"` // fitting this period and no other
	SpacingMS float64 `json:"spacing_ms"`
	Excess    float64 `json:"spacing_excess"`
	// How well the pattern matches this radar's first and previous ones, and the
	// most similar other radar of this search. 1 is identical.
	MatchFirst    float64   `json:"match_first,omitempty"`
	MatchPrevious float64   `json:"match_previous,omitempty"`
	MatchOther    float64   `json:"match_other,omitempty"`
	FirstAt       time.Time `json:"first_at"`
	// Bursts sorted by the patterns from earlier searches, and how many of those
	// were given to this radar. Only for a radar that was known before.
	Sorted int `json:"sorted,omitempty"`
	Right  int `json:"right,omitempty"`
}

// soleMembers lists, per family, the bursts that fit its period and no other's.
func soleMembers(bursts []sitefit.BurstTime, families []sitefit.Family) [][]int {
	periods := make([]float64, len(families))
	for i, family := range families {
		periods[i] = family.PeriodS
	}
	fits := sitefit.FitsPeriods(bursts, periods)
	out := make([][]int, len(families))
	for i, family := range families {
		for _, member := range family.Members {
			if fits[member] == 1<<i {
				out[i] = append(out[i], member)
			}
		}
	}
	return out
}

// logSpacing learns and checks the patterns of one search's families.
func (s *familyShadow) logSpacing(
	iid uint8, generation uint64, bursts []sitefit.BurstTime, kept []famBurst, families []sitefit.Family, queued []bool,
	now time.Time,
) {
	started := time.Now()
	record := spacingRecord{At: now.UTC(), Kind: "spacing", IID: iid, Bursts: len(bursts)}
	gaps := make([]spacing.Gaps, len(kept))
	for i, b := range kept {
		gaps[i] = b.gaps
		if b.gaps[0] != 0 {
			record.Gaps++
		}
	}
	var members [][]int
	var patterns []*spacing.Pattern
	var prints []*protocol.RadarFingerprint
	for i, sole := range soleMembers(bursts, families) {
		var h spacing.Histogram
		for _, member := range sole {
			h.Add(gaps[member])
		}
		if h.Total() < spacingMinGaps {
			continue
		}
		ms, excess := h.Spacing()
		if !queued[i] { // a fitted family's fingerprint follows its fit, from its own bursts
			prints = append(prints, fingerprint(iid, families[i].PeriodS, ms, excess, &h, kept, sole, now))
		}
		members = append(members, sole)
		patterns = append(patterns, h.Pattern())
		record.Radars = append(record.Radars, spacingRadarRecord{
			PeriodS: families[i].PeriodS, Bursts: len(sole), SpacingMS: ms, Excess: excess,
		})
	}
	if len(patterns) == 0 {
		return
	}

	s.mu.Lock()
	state := s.iids[iid]
	if state == nil || state.generation != generation {
		s.mu.Unlock()
		return
	}
	// Patterns from earlier searches, and which of them is each family's.
	known := make([]*spacing.Pattern, len(state.radars))
	for i, radar := range state.radars {
		known[i] = radar.latest
	}
	own := make([]int, len(patterns))
	for i, pattern := range patterns {
		r := &record.Radars[i]
		radar := state.recognise(r.PeriodS, pattern, now)
		if radar == nil {
			radar = state.remember(pattern, now)
			r.New, own[i] = true, -1
		} else {
			own[i] = slices.Index(known, radar.latest)
			r.MatchFirst, r.MatchPrevious = pattern.Match(radar.first), pattern.Match(radar.latest)
		}
		radar.period, radar.latest, radar.latestAt = r.PeriodS, pattern, now
		r.Radar, r.FirstAt = radar.id, radar.firstAt.UTC()
	}
	s.sorter.learn(iid, state.radars)
	s.mu.Unlock()
	if s.sendPrint != nil {
		for _, fp := range prints {
			s.sendPrint(fp)
		}
	}

	for i := range patterns {
		r := &record.Radars[i]
		for j, other := range patterns {
			if j != i {
				r.MatchOther = max(r.MatchOther, patterns[i].Match(other))
			}
		}
		if own[i] < 0 {
			continue
		}
		for _, member := range members[i] {
			if got := spacing.Sort(gaps[member], known); got >= 0 {
				r.Sorted++
				if got == own[i] {
					r.Right++
				}
			}
		}
	}
	record.Seconds = time.Since(started).Seconds()
	if err := s.log(record); err != nil {
		slog.Warn("radar-core: spacing log write failed", "error", err)
	}
}

// recognise finds the remembered radar with this period and pattern, other than
// one already seen in this search.
func (st *familyIID) recognise(period float64, pattern *spacing.Pattern, now time.Time) *spacingRadar {
	var found *spacingRadar
	best := spacingSamePattern
	for _, radar := range st.radars {
		if radar.latestAt.Equal(now) || math.Abs(radar.period/period-1) > spacingSamePeriod {
			continue
		}
		if match := pattern.Match(radar.latest); match >= best {
			found, best = radar, match
		}
	}
	return found
}

// remember adds a radar, replacing the one unseen for longest when full.
func (st *familyIID) remember(pattern *spacing.Pattern, now time.Time) *spacingRadar {
	st.lastRadar++
	radar := &spacingRadar{id: st.lastRadar, first: pattern, firstAt: now}
	if len(st.radars) < spacingMaxRadars {
		st.radars = append(st.radars, radar)
		return radar
	}
	oldest := 0
	for i, r := range st.radars {
		if r.latestAt.Before(st.radars[oldest].latestAt) {
			oldest = i
		}
	}
	st.radars[oldest] = radar
	return radar
}

const (
	fingerprintPeaks      = 4
	fingerprintMinReplies = 3 // bursts this long or longer measure the beam
)

// fingerprint describes one family's radar from its own bursts.
func fingerprint(
	iid uint8, period, spacingMS, excess float64, h *spacing.Histogram, kept []famBurst, sole []int, now time.Time,
) *protocol.RadarFingerprint {
	fp := &protocol.RadarFingerprint{
		MsgType: protocol.MsgRadarFingerprint, IID: iid, PeriodS: period, SpacingMS: spacingMS, Excess: excess,
		Bursts: uint32(len(sole)), Gaps: uint32(h.Total()), At: float64(now.UnixMilli()) / 1e3,
	}
	for _, peak := range h.Peaks(fingerprintPeaks) {
		fp.PeakMS = append(fp.PeakMS, peak.MS)
		fp.PeakShare = append(fp.PeakShare, peak.Share)
	}
	replies := make([]float64, 0, len(sole))
	var spans []float64
	for _, member := range sole {
		b := kept[member]
		replies = append(replies, float64(b.replies))
		if b.replies >= fingerprintMinReplies {
			spans = append(spans, float64(b.span10US)/100)
		}
	}
	fp.Replies = quantile(replies, 0.5)
	fp.SpanP90MS = quantile(spans, 0.9)
	fp.Long = uint32(len(spans))
	return fp
}

// quantile of values by nearest rank, the smallest value with at least q of
// them at or below it; 0 when there are none. Sorts values.
func quantile(values []float64, q float64) float64 {
	if len(values) == 0 {
		return 0
	}
	slices.Sort(values)
	rank := int(math.Ceil(q*float64(len(values)))) - 1
	return values[min(max(rank, 0), len(values)-1)]
}

// jobFingerprint describes a fitted radar from the bursts its fit kept, or
// nil when they hold too few gaps.
func jobFingerprint(job familyJob, period float64, own []int, at time.Time) *protocol.RadarFingerprint {
	var h spacing.Histogram
	for _, i := range own {
		h.Add(job.kept[i].gaps)
	}
	if h.Total() < spacingMinGaps {
		return nil
	}
	ms, excess := h.Spacing()
	return fingerprint(job.iid, period, ms, excess, &h, job.kept, own, at)
}
