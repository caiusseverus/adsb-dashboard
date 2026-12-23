package main

import (
	"math"
	"slices"
	"time"

	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

// What the radar search is doing on each code, for the backend's Codes panel:
// bursts held, whether a search is due, running or fitting, and what the last
// search found. Sent every searchStatusInterval.

const searchStatusInterval = 30 * time.Second

// searchWork is what the search loop is doing now. Guarded by s.mu, like the
// rest of the status.
type searchWork struct {
	busy, fit bool
	iid       uint8
}

// lastSearch is a code's latest search and what became of each period found.
type lastSearch struct {
	at       time.Time
	bursts   int
	periods  []float64
	outcomes []string
}

// add appends a period found among split-off bursts and returns its row.
func (l *lastSearch) add(period float64, outcome string) int {
	l.periods = append(l.periods, period)
	l.outcomes = append(l.outcomes, outcome)
	return len(l.outcomes) - 1
}

// enqueueLocked records work while the search generation is still current.
func (s *familyShadow) enqueueLocked(job familyJob) {
	s.queue = append(s.queue, job)
	s.pending[job.iid]++
}

// working notes the work the loop starts, a search or a fit; done notes it
// finished.
func (s *familyShadow) working(iid uint8, fit bool) {
	s.mu.Lock()
	s.work = searchWork{busy: true, fit: fit, iid: iid}
	s.mu.Unlock()
}

func (s *familyShadow) done() {
	s.mu.Lock()
	s.work = searchWork{}
	s.mu.Unlock()
}

// fitted records what became of one fit: usable, not usable, same radar or
// no fit, on the row its family has in the last search.
func (s *familyShadow) fitted(job familyJob, outcome string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	// Clearing an IID discards its pending count. A receiver edit while
	// ASAP is off retires guarded work but leaves the same queue in place.
	if state := s.iids[job.iid]; state == nil || state.generation != job.generation {
		return
	}
	if s.pending[job.iid] > 0 {
		s.pending[job.iid]--
	}
	if last := s.last[job.iid]; last != nil && job.outcome < len(last.outcomes) && s.currentLocked(job) {
		last.outcomes[job.outcome] = outcome
	}
}

// pace notes the idle factor the loop chose and the free CPU it chose it by.
func (s *familyShadow) pace(factor, free float64, known bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fitASAP {
		return
	}
	s.idleFactor, s.freeCPU = factor, free
	if !known {
		s.freeCPU = -1
	}
}

// status is every code's search as it stands.
func (s *familyShadow) status(now time.Time) *protocol.SearchStatus {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.statusLocked(now)
}

func (s *familyShadow) statusLocked(now time.Time) *protocol.SearchStatus {
	msg := &protocol.SearchStatus{
		Clock:   s.clock,
		MsgType: protocol.MsgSearchStatus, At: float64(now.UnixMilli()) / 1e3,
		MinBursts: famMinBursts, MinSpanS: famMinSpan.Seconds(), FreeCPU: s.freeCPU, IdleFactor: s.idleFactor, FitASAP: s.fitASAP,
	}
	var due []uint8
	for iid, state := range s.iids {
		if s.dueLocked(state, now) {
			due = append(due, iid)
		}
	}
	slices.SortFunc(due, func(a, b uint8) int {
		if s.dueBefore(a, s.iids[a], b, s.iids[b]) {
			return -1
		}
		return 1
	})
	place := map[uint8]int{}
	for i, iid := range due {
		place[iid] = i + 1
	}
	for iid, state := range s.iids {
		code := protocol.CodeSearch{
			IID: iid, Bursts: uint32(len(state.bursts)), Settled: s.settled[iid],
			Pending: uint16(min(s.pending[iid], math.MaxUint16)), DueS: state.nextDue.Sub(now).Seconds(),
		}
		if state.nextDue.IsZero() || s.fitASAP {
			code.DueS = 0
		}
		code.SpanS = state.spanS(now)
		switch {
		case s.work.busy && s.work.iid == iid && !s.work.fit:
			code.State = "searching"
		case code.Pending > 0 || (s.work.busy && s.work.iid == iid):
			code.State = "fitting"
		case !state.ready(now):
			code.State = "gathering"
		case place[iid] > 0:
			code.State, code.Place = "due", uint16(place[iid])
		default:
			code.State = "waiting"
		}
		if last := s.last[iid]; last != nil {
			code.LastAt = float64(last.at.UnixMilli()) / 1e3
			code.LastBursts = uint32(last.bursts)
			code.Periods = slices.Clone(last.periods)
			code.Outcomes = slices.Clone(last.outcomes)
		}
		state.addLongOutcomes(&code)
		msg.Codes = append(msg.Codes, code)
	}
	slices.SortFunc(msg.Codes, func(a, b protocol.CodeSearch) int { return int(a.IID) - int(b.IID) })
	return msg
}

// runStatus sends the status every searchStatusInterval while anyone listens.
func (s *familyShadow) runStatus(stop <-chan struct{}) {
	ticker := time.NewTicker(searchStatusInterval)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case now := <-ticker.C:
			if s.sendStatus != nil {
				s.mu.Lock()
				s.sendStatus(s.statusLocked(now))
				s.mu.Unlock()
			}
		}
	}
}
