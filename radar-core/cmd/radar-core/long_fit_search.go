package main

import (
	"log/slog"
	"math"
	"time"

	rcconfig "github.com/caiusseverus/adsb-dashboard/radar-core/config"
	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
	"github.com/caiusseverus/adsb-dashboard/radar-core/sitefit"
)

// The second search of quiet codes. The site fit needs several aircraft within
// a few turns of the radar, which a quiet code may never give, above all where
// radars tell aircraft to stop answering the all-call. sitefit.EvaluateLong
// does without. It runs when no ordinary search or fit is waiting, on quiet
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
	// A period an ordinary fit has placed this lately is not reported again.
	famLongPlacedFor  = famSettledInterval
	famLongSamePeriod = 0.003 // relative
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

// placedPeriod is a period an ordinary fit placed, and when.
type placedPeriod struct {
	period float64
	at     time.Time
}

// longState is what the second search knows of one code.
type longState struct {
	nextDue  time.Time
	placed   []placedPeriod // by ordinary fits
	at       time.Time      // of the last long search
	bursts   int
	periods  []float64 // it fitted
	outcomes []string
}

// notePlaced remembers that an ordinary fit placed a period. The caller holds s.mu.
func (l *longState) notePlaced(period float64, now time.Time) {
	for i, p := range l.placed {
		if samePeriod(p.period, period) {
			l.placed[i] = placedPeriod{period, now}
			return
		}
	}
	l.placed = append(l.placed, placedPeriod{period, now})
}

func (l *longState) placedLately(period float64, now time.Time) bool {
	for _, p := range l.placed {
		if samePeriod(p.period, period) && now.Sub(p.at) < famLongPlacedFor {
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

// longReady says whether a code is quiet and holds enough for a long fit.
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
	recent, full := 0, 0
	for _, b := range st.bursts {
		if at(b) >= newest-famRingAge.Seconds() {
			recent++
		}
		if b.replies >= famLongMinReplies {
			full++
		}
	}
	return recent < famBusyBursts && full >= sitefit.LongMinBursts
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
	scope := familyJob{iid: iid, rx: rx, guarded: true, receiverEpoch: s.receiverEpoch}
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
	if s.iids[scope.iid].long.placedLately(result.PeriodS, now) {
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
	s.send(&protocol.SiteFit{
		Clock: s.clock, MsgType: protocol.MsgSiteFit, IID: scope.iid, PeriodS: result.PeriodS,
		Lat: result.Fit.Lat, Lon: result.Fit.Lon, Bursts: uint32(result.Bursts), At: float64(at.UnixMilli()) / 1e3,
		LossS: result.Fit.LossS, HalvesKM: result.HalvesKM(), Model: sitefit.ModelVersion,
	})
	return "usable (long fit)", true
}

// addLongOutcomes puts the last long search in a code's status: in place of what
// the ordinary search made of the same period, unless it was usable there.
func (st *familyIID) addLongOutcomes(code *protocol.CodeSearch) {
	if len(st.long.periods) == 0 {
		return
	}
	if code.LastAt == 0 {
		code.LastAt, code.LastBursts = float64(st.long.at.UnixMilli())/1e3, uint32(st.long.bursts)
	}
	for i, period := range st.long.periods {
		row := -1
		for j, other := range code.Periods {
			if samePeriod(period, other) {
				row = j
				if code.Outcomes[j] == "usable" {
					break
				}
			}
		}
		switch {
		case row < 0:
			code.Periods, code.Outcomes = append(code.Periods, period), append(code.Outcomes, st.long.outcomes[i])
		case code.Outcomes[row] != "usable":
			code.Outcomes[row] = st.long.outcomes[i]
		}
	}
}
