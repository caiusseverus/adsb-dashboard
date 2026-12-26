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
	track    int64            // the backend's radar id, once its saved pattern names it; 0 before
	saved    *spacing.Pattern // the pattern the backend saved for that radar
}

// savedPattern is a listed radar's pulse pattern as the backend saved it.
type savedPattern struct {
	track   int64
	period  float64
	pattern *spacing.Pattern
}

type spacingRecord struct {
	Generation uint64               `json:"search_generation"`
	At         time.Time            `json:"at"`
	Kind       string               `json:"kind"`
	IID        uint8                `json:"iid"`
	Bursts     int                  `json:"bursts"`
	Gaps       int                  `json:"with_gaps"` // bursts with at least one usable gap
	Radars     []spacingRadarRecord `json:"radars"`
	// The code's radars have patterns too alike to sort bursts by (IIDs 3 and
	// 72), so no burst was sorted; the radars still differ by period.
	LookAlike bool    `json:"look_alike,omitempty"`
	Seconds   float64 `json:"seconds"`
}

type spacingRadarRecord struct {
	Ambiguous bool    `json:"ambiguous,omitempty"`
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
	// The backend's radar id, and how well the pattern matches the one saved for
	// it, which may come from before a restart. Only once a saved pattern names it.
	Track      int64   `json:"track,omitempty"`
	MatchSaved float64 `json:"match_saved,omitempty"`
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
	iid uint8, generation uint64, bursts []sitefit.BurstTime, kept []famBurst, families []sitefit.Family, queued []*familyJob,
	now time.Time,
) {
	s.logSpacingForSearch(familyJob{iid: iid, generation: generation}, bursts, kept, families, queued, now)
}

func (s *familyShadow) logSpacingForSearch(scope familyJob, bursts []sitefit.BurstTime, kept []famBurst, families []sitefit.Family, queued []*familyJob, now time.Time) {
	iid, generation := scope.iid, scope.generation
	started := time.Now()
	record := spacingRecord{Generation: generation, At: now.UTC(), Kind: "spacing", IID: iid, Bursts: len(bursts)}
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
	var jobs []*familyJob
	for i, sole := range soleMembers(bursts, families) {
		var h spacing.Histogram
		for _, member := range sole {
			h.Add(gaps[member])
		}
		if h.Total() < spacingMinGaps {
			continue
		}
		ms, excess := h.Spacing()
		prints = append(prints, nil)
		jobs = append(jobs, queued[i])
		if queued[i] == nil { // a fitted family's fingerprint follows its fit, from its own bursts
			prints[len(prints)-1] = fingerprint(iid, families[i].PeriodS, ms, excess, &h, kept, sole, now)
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
	if !s.currentLocked(scope) {
		s.mu.Unlock()
		return
	}
	if known, ok := s.known[iid]; ok {
		state.seed(known.saved, now)
	}
	// Patterns from earlier searches, and which of them is each family's.
	known := make([]*spacing.Pattern, len(state.radars))
	for i, radar := range state.radars {
		known[i] = radar.latest
	}
	// Resolve both directions against a frozen population, before even
	// the first family's histogram can change the next family's decision.
	matches := state.associateFamilies(s.known[iid].saved, patterns, record.Radars)
	own := make([]int, len(patterns))
	for i, pattern := range patterns {
		r := &record.Radars[i]
		radar := matches[i]
		if r.Ambiguous {
			own[i] = -1
			prints[i] = nil
			continue
		}
		if radar == nil {
			radar = state.remember(pattern, now)
			r.New, own[i] = true, -1
		} else {
			own[i] = slices.Index(known, radar.latest)
			r.MatchFirst, r.MatchPrevious = pattern.Match(radar.first), pattern.Match(radar.latest)
		}
		if radar.saved != nil {
			r.Track, r.MatchSaved = radar.track, pattern.Match(radar.saved)
		}
		radar.period, radar.latest, radar.latestAt = r.PeriodS, pattern, now
		r.Radar, r.FirstAt = radar.id, radar.firstAt.UTC()
		if jobs[i] != nil && radar.track > 0 {
			// An old in-memory match alone cannot authorise a queued job.
			if id, unique := savedIdentity(s.known[iid].saved, r.PeriodS, pattern); unique && id == radar.track {
				jobs[i].attributedTrack = id
			}
		}
		if fp := prints[i]; fp != nil {
			fp.RadarID, fp.FamilyID = radar.track, radar.id
		}
	}
	record.LookAlike = lookAlike(known)
	s.sorter.learn(iid, state.radars)
	if s.sendPrint != nil {
		for _, fp := range prints {
			if fp != nil {
				fp.Clock = s.clock
				s.sendPrint(fp)
			}
		}
	}
	s.mu.Unlock()

	for i := range patterns {
		r := &record.Radars[i]
		for j, other := range patterns {
			if j != i {
				r.MatchOther = max(r.MatchOther, patterns[i].Match(other))
			}
		}
		if own[i] < 0 || record.LookAlike {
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

// lookAlike says whether any two of the patterns are too alike to sort bursts
// by: the burst would go to whichever happened to fit a little better, and to
// the one present whenever the other was missing from a search.
func lookAlike(patterns []*spacing.Pattern) bool {
	for i, p := range patterns {
		for _, q := range patterns[i+1:] {
			if p != nil && q != nil && p.Match(q) >= spacingSamePattern {
				return true
			}
		}
	}
	return false
}

// seed names the remembered radars after the backend's, from the patterns it
// saved, so that a radar is known again after a restart. A saved radar not
// remembered yet is added with its saved pattern; one already named keeps its
// name and takes the newer saved pattern.
func (st *familyIID) seed(saved []savedPattern, now time.Time) {
	for _, sp := range saved {
		radar := st.named(sp.track)
		if radar == nil {
			// A provisional family must map uniquely in both directions.
			// Otherwise retain distinct saved identities, without naming it.
			candidate, ambiguous := st.recognise(sp.period, sp.pattern)
			if !ambiguous && candidate != nil && candidate.track == 0 {
				if id, unique := savedIdentity(saved, candidate.period, candidate.latest); unique && id == sp.track {
					radar = candidate
				}
			}
		}
		if radar == nil {
			if len(st.radars) >= spacingMaxRadars {
				continue
			}
			st.lastRadar++
			radar = &spacingRadar{id: st.lastRadar, period: sp.period, first: sp.pattern, latest: sp.pattern, firstAt: now}
			st.radars = append(st.radars, radar)
		}
		radar.track, radar.saved = sp.track, sp.pattern
	}
}

// named is the remembered radar with a backend id; nil if there is none.
func (st *familyIID) named(track int64) *spacingRadar {
	for _, r := range st.radars {
		if r.track == track {
			return r
		}
	}
	return nil
}

// forgetUnlisted drops the radars named after a backend radar that is not listed
// any more, and says whether there were any. Kept, the pattern of an entry merged
// into another would look like that one's and stop the code's bursts being sorted.
// A radar still heard is remembered again, unnamed, by the next search.
func (st *familyIID) forgetUnlisted(listed []int64) bool {
	before := len(st.radars)
	st.radars = slices.DeleteFunc(st.radars, func(r *spacingRadar) bool {
		return r.track != 0 && !slices.Contains(listed, r.track)
	})
	return len(st.radars) < before
}

// associateFamilies marks both sides of a many-to-one collision. A family
// matching multiple candidates is also ambiguous. Saved and latest patterns
// can differ; neither may silently break a conflict in the other's favour.
func (st *familyIID) associateFamilies(saved []savedPattern, patterns []*spacing.Pattern, rows []spacingRadarRecord) []*spacingRadar {
	matches := make([]*spacingRadar, len(patterns))
	claimed := make(map[*spacingRadar]int)
	named := make(map[int64]int)
	for i, p := range patterns {
		for _, r := range st.radars {
			if !sameFamily(rows[i].PeriodS, p, r.period, r.latest) {
				continue
			}
			if matches[i] != nil {
				rows[i].Ambiguous = true
			}
			matches[i] = r
			if prev, ok := claimed[r]; ok {
				rows[i].Ambiguous = true
				rows[prev].Ambiguous = true
			}
			claimed[r] = i
		}
		for _, sp := range saved {
			if !sameFamily(rows[i].PeriodS, p, sp.period, sp.pattern) {
				continue
			}
			if matches[i] == nil {
				// Its radar may only be remembered at another speed.
				if r := st.named(sp.track); r != nil && p.Match(r.latest) >= spacingSamePattern {
					matches[i] = r
					if prev, ok := claimed[r]; ok {
						rows[i].Ambiguous, rows[prev].Ambiguous = true, true
					}
					claimed[r] = i
				}
			}
			if matches[i] == nil || matches[i].track != sp.track {
				rows[i].Ambiguous = true
			}
			if prev, ok := named[sp.track]; ok {
				rows[i].Ambiguous = true
				rows[prev].Ambiguous = true
			}
			named[sp.track] = i
		}
	}
	return matches
}

// A score marginally higher than another matching family does not prove
// identity. Require exactly one candidate passing both existing gates.
func sameFamily(period float64, pattern *spacing.Pattern, otherPeriod float64, other *spacing.Pattern) bool {
	return math.Abs(otherPeriod/period-1) <= spacingSamePeriod && pattern.Match(other) >= spacingSamePattern
}

// recognise distinguishes no match from a collision. Do not break a tie by
// excluding a radar already updated during this search.
func (st *familyIID) recognise(period float64, pattern *spacing.Pattern) (*spacingRadar, bool) {
	var found *spacingRadar
	for _, radar := range st.radars {
		if sameFamily(period, pattern, radar.period, radar.latest) {
			if found != nil {
				return nil, true
			}
			found = radar
		}
	}
	return found, false
}

// savedIdentity returns zero without a match and false on a collision.
func savedIdentity(saved []savedPattern, period float64, pattern *spacing.Pattern) (int64, bool) {
	var id int64
	for _, sp := range saved {
		if sameFamily(period, pattern, sp.period, sp.pattern) {
			if id != 0 {
				return 0, false
			}
			id = sp.track
		}
	}
	return id, true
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
	fp.HistBins, fp.HistCounts = h.Sparse()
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

// A pending fit fingerprint is not approved for publication. Its final
// histogram is computed outside the generation/configuration lock.
type pendingFitFingerprint struct {
	message  *protocol.RadarFingerprint
	evidence *spacing.Pattern // nil unless this search authorised a named claim
}

func prepareFitFingerprint(job familyJob, period float64, own []int, at time.Time, result sitefit.Result) *pendingFitFingerprint {
	attributed := job.attributedTrack
	if job.split {
		attributed = 0
	}
	if attributed == 0 && !result.Usable {
		return nil
	}
	var h spacing.Histogram
	for _, i := range own {
		h.Add(job.kept[i].gaps)
	}
	if h.Total() < spacingMinGaps {
		return nil
	}
	ms, excess := h.Spacing()
	fp := fingerprint(job.iid, period, ms, excess, &h, job.kept, own, at)
	fp.RadarID = attributed
	if result.Usable {
		fp.FitLat, fp.FitLon = &result.Fit.Lat, &result.Fit.Lon
	}
	pending := &pendingFitFingerprint{message: fp}
	if attributed != 0 {
		pending.evidence = h.Pattern()
	}
	return pending
}

// forSavedPatterns must be called under the same lock as publication. A
// track config can have changed since the batch gave us this ID. If the
// fitted cohort no longer names that exact ID uniquely, retain only usable
// site evidence. Never give a pending fingerprint a different track ID.
func (pending *pendingFitFingerprint) forSavedPatterns(saved []savedPattern) *protocol.RadarFingerprint {
	if pending == nil {
		return nil
	}
	fp := *pending.message
	if fp.RadarID != 0 {
		id, unique := savedIdentity(saved, fp.PeriodS, pending.evidence)
		if !unique || id != fp.RadarID {
			fp.RadarID = 0
		}
	}
	if fp.RadarID == 0 && (fp.FitLat == nil || fp.FitLon == nil) {
		return nil
	}
	return &fp
}
