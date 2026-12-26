package main

import (
	"log/slog"
	"math"
	"slices"
	"time"

	rcconfig "github.com/caiusseverus/adsb-dashboard/radar-core/config"
	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
	"github.com/caiusseverus/adsb-dashboard/radar-core/sitefit"
)

// The second search of quiet codes. The site fit needs several aircraft within
// a few turns of the radar, which a quiet code may never give, above all where
// radars tell aircraft to stop answering the all-call. sitefit.EvaluateLong
// does without. It runs ahead of the next ordinary search, on quiet
// codes only, and reports only radars the ordinary fits have not placed lately.
//
// RADAR_CORE_SITE_FIT_LONG: "1" on, "log" fits and logs but reports nothing,
// anything else off.

const (
	// Scored on separate windows of 14 recordings (23 Dec 2026): windows of 1, 2
	// and 4 h gave no place over 15 km from the radar known there. A quiet code
	// keeps its bursts for famQuietRingAge, 2 h, which gave 38 of 39 radars.
	famLongMinSpan  = time.Hour
	famLongInterval = famQuietRingAge / 2 // so that fits in a row do not all rest on the same bursts
	famLongRetry    = 5 * time.Minute     // before looking again at a code with too few bursts
	famLongRadars   = 3                   // looked for on one code
	// Bursts of one reply are left out: many are another code's, one bit wrong.
	famLongMinReplies = 2
	// A radar an ordinary fit has placed this lately is not reported again: one
	// of this period, this near. Fits of a distant radar can lie 30 km apart.
	famLongPlacedFor  = famSettledInterval
	famLongSamePeriod = 0.003 // relative
	famLongSameSiteKM = 30.0
	// Its result is shown on the Codes panel until the next should have come.
	famLongShownFor = 2 * famLongInterval
)

type longFitMode uint8

const (
	longFitOff longFitMode = iota
	longFitLog
	longFitOn
)

func parseLongFitMode(v string) longFitMode {
	switch v {
	case "1":
		return longFitOn
	case "log":
		return longFitLog
	}
	return longFitOff
}

// placedRadar is a radar an ordinary fit placed, and when.
type placedRadar struct {
	period, lat, lon float64
	at               time.Time
}

func (p placedRadar) same(period, lat, lon float64) bool {
	return samePeriod(p.period, period) && sitefit.DistanceKM(p.lat, p.lon, lat, lon) < famLongSameSiteKM
}

// longState is what the second search knows of one code.
type longState struct {
	nextDue  time.Time
	placed   []placedRadar // by ordinary fits
	at       time.Time     // of the last long search
	inputEnd float64       // the newest burst it took in, receiver µs
	bursts   int
	periods  []float64 // it fitted
	outcomes []string
}

// notePlaced remembers that an ordinary fit placed a radar. The caller holds s.mu.
func (l *longState) notePlaced(period, lat, lon float64, now time.Time) {
	l.placed = slices.DeleteFunc(l.placed, func(p placedRadar) bool {
		return p.same(period, lat, lon) || now.Sub(p.at) >= famLongPlacedFor
	})
	l.placed = append(l.placed, placedRadar{period, lat, lon, now})
}

func (l *longState) placedLately(period, lat, lon float64, now time.Time) bool {
	for _, p := range l.placed {
		if p.same(period, lat, lon) && now.Sub(p.at) < famLongPlacedFor {
			return true
		}
	}
	return false
}

func samePeriod(a, b float64) bool { return math.Abs(a/b-1) < famLongSamePeriod }

// longRecord is a long fit in the local log.
type longRecord struct {
	Generation uint64    `json:"search_generation"`
	At         time.Time `json:"at"`
	Kind       string    `json:"kind"`
	IID        uint8     `json:"iid"`
	Round      int       `json:"round"`    // radars taken out before this one
	Held       int       `json:"held"`     // bursts looked at
	Outcome    string    `json:"outcome"`  // as the Codes panel shows it
	Reported   bool      `json:"reported"` // sent to the backend
	Seconds    float64   `json:"fit_seconds"`
	sitefit.LongResult
}

// longReady says whether a code is quiet and holds enough for a long fit, with
// enough of it new: a steady code renews half of what it holds between two.
func (st *familyIID) longReady(now time.Time) bool {
	if len(st.bursts) < sitefit.LongMinBursts || st.spanS(now) < famLongMinSpan.Seconds() {
		return false
	}
	at := func(b famBurst) float64 { return b.wall }
	newest := st.bursts[len(st.bursts)-1].wall
	if st.clock != nil {
		at = func(b famBurst) float64 { return b.centroidUS / 1e6 }
		newest = st.latestS
	}
	recent, full, fresh := 0, 0, 0
	for _, b := range st.bursts {
		if at(b) >= newest-famRingAge.Seconds() {
			recent++
		}
		if b.replies >= famLongMinReplies {
			full++
			if st.long.at.IsZero() || b.centroidUS > st.long.inputEnd {
				fresh++
			}
		}
	}
	return recent < famBusyBursts && full >= sitefit.LongMinBursts && fresh >= sitefit.LongMinBursts/2
}

// longDue picks the code that has waited longest for a long fit.
func (s *familyShadow) longDue(now time.Time) (chosen uint8, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.long == longFitOff || !s.search {
		return 0, false
	}
	var best *familyIID
	for iid, state := range s.iids {
		if now.Before(state.long.nextDue) {
			continue
		}
		if !state.longReady(now) {
			state.long.nextDue = now.Add(famLongRetry)
			continue
		}
		if best == nil || state.long.nextDue.Before(best.long.nextDue) ||
			state.long.nextDue.Equal(best.long.nextDue) && iid < chosen {
			chosen, best = iid, state
		}
	}
	if best == nil {
		return 0, false
	}
	best.long.nextDue = now.Add(famLongInterval)
	return chosen, true
}

// searchLong looks for up to famLongRadars radars on a quiet code. It leaves
// the ordinary search's own record of the code alone.
func (s *familyShadow) searchLong(iid uint8, rx [2]float64, now time.Time) {
	s.mu.Lock()
	cfg := rcconfig.Get()
	if !cfg.HasReceiver || rx != [2]float64{cfg.ReceiverLat, cfg.ReceiverLon} {
		s.mu.Unlock()
		return
	}
	input := s.captureSnapshotLocked(iid, rx)
	scope := familyJob{iid: iid, rx: rx, receiverEpoch: s.receiverEpoch}
	s.mu.Unlock()
	all, kept, _, generation := input.resolve()
	scope.generation = generation
	obs := make([]sitefit.Obs, 0, len(all))
	for i, o := range all {
		if kept[i].replies >= famLongMinReplies {
			obs = append(obs, o)
		}
	}
	held := len(obs)
	var periods []float64
	var outcomes []string
	for round := range famLongRadars {
		if len(obs) < sitefit.LongMinBursts {
			break
		}
		period, found := sitefit.LongPeriod(obs)
		if !found {
			break
		}
		started := time.Now()
		result, rest, ok := sitefit.EvaluateLong(obs, period, rx[0], rx[1])
		if !ok || !s.current(scope) {
			break
		}
		at := time.Now().UTC()
		outcome, reported := s.reportLong(scope, result, at, now)
		periods, outcomes = append(periods, result.PeriodS), append(outcomes, outcome)
		if err := s.log(longRecord{
			Generation: generation, At: at, Kind: "long", IID: iid, Round: round, Held: held,
			Outcome: outcome, Reported: reported, Seconds: at.Sub(started.UTC()).Seconds(), LongResult: result,
		}); err != nil {
			slog.Warn("radar-core: long fit log write failed", "error", err)
		}
		if result.Follow < longWorthPeeling {
			break // it lines up with nothing, so taking its bursts out leaves no clearer picture
		}
		left := make([]sitefit.Obs, len(rest))
		for i, at := range rest {
			left[i] = obs[at]
		}
		obs = left
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.currentLocked(scope) {
		l := &s.iids[iid].long
		l.at, l.bursts, l.periods, l.outcomes = now, held, periods, outcomes
		if len(kept) > 0 {
			l.inputEnd = kept[len(kept)-1].centroidUS
		}
	}
}

const longWorthPeeling = 0.3

// reportLong sends a usable long fit of a radar that ordinary fits have not
// placed lately, and says what became of it.
func (s *familyShadow) reportLong(scope familyJob, result sitefit.LongResult, at, now time.Time) (string, bool) {
	if !result.Usable {
		return "not usable (long fit)", false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.currentLocked(scope) {
		return "superseded fit", false
	}
	if s.iids[scope.iid].long.placedLately(result.PeriodS, result.Fit.Lat, result.Fit.Lon, now) {
		return "usable (long fit), placed already", false
	}
	if s.long != longFitOn {
		return "usable (long fit), logged only", false
	}
	if s.send == nil {
		return "usable (long fit)", false
	}
	// No evidence block goes with it: the backend then weighs it in the radar's
	// place as one typical fit.
	s.sendFitLocked(scope, &protocol.SiteFit{
		Clock: s.clock, MsgType: protocol.MsgSiteFit, IID: scope.iid, PeriodS: result.PeriodS,
		Lat: result.Fit.Lat, Lon: result.Fit.Lon, Bursts: uint32(result.Bursts), At: float64(at.UnixMilli()) / 1e3,
		LossS: result.Fit.LossS, HalvesKM: result.HalvesKM(), Model: sitefit.ModelVersion,
	})
	return "usable (long fit)", true
}

// addLongOutcomes adds what a recent long search found to a code's status, as
// rows of their own; a period the ordinary search has a usable fit of is left out.
func (st *familyIID) addLongOutcomes(code *protocol.CodeSearch, now time.Time) {
	if len(st.long.periods) == 0 || now.Sub(st.long.at) >= famLongShownFor {
		return
	}
	if code.LastAt == 0 {
		code.LastAt, code.LastBursts = float64(st.long.at.UnixMilli())/1e3, uint32(st.long.bursts)
	}
	ordinary := len(code.Periods)
	for i, period := range st.long.periods {
		known := false
		for j := range ordinary {
			known = known || code.Outcomes[j] == "usable" && samePeriod(period, code.Periods[j])
		}
		if !known {
			code.Periods, code.Outcomes = append(code.Periods, period), append(code.Outcomes, st.long.outcomes[i])
		}
	}
}
