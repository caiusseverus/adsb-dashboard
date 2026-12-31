package main

import (
	"bufio"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Which codes the radar search does first, and how hard it works.
//
// A code is settled once the backend lists no tentative radar on it and its
// latest search found nothing but its confirmed radars. A settled code is
// searched every famSettledInterval; any other is due every famInterval and
// goes first. After each piece of work the search idles in proportion to the
// work, by a factor that follows how much CPU the machine has free, so a
// faster or idler machine searches more often. It does not idle in the first
// round, so that a new installation finds its first radars soon.

const (
	famSettledInterval = 3 * time.Hour
	famSamePeriod      = 0.01 // relative; one radar's period wanders by up to 0.5 %
	// The search may use up to this share of one core on an idle machine, and
	// proportionally less as the machine gets busier.
	searchMaxDuty = 0.5
	// Idle factors either side: the search uses 1/(1+factor) of a core.
	searchMinIdleFactor = 1.0
	searchMaxIdleFactor = 19.0
	// The first round (see firstRound) does not idle while this much is free.
	searchFirstMinFree = 0.25
)

// knownRadars is what the backend has on a code: its confirmed radars'
// periods and how many tentative radars it has.
type knownRadars struct {
	periods   []float64
	listed    []int64 // the listed radars' ids
	tentative int
	saved     []savedPattern // the listed radars' saved pulse patterns, for the spacing learner
}

// knows says whether the backend has told of radars on a code.
func (s *familyShadow) knows(iid uint8) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.known[iid]
	return ok
}

// setKnown records the backend's radars on a code; nil forgets them. A radar no
// longer among them, such as one merged into another, loses its remembered pattern.
func (s *familyShadow) setKnown(iid uint8, known *knownRadars) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if state := s.iids[iid]; state != nil {
		var listed []int64
		if known != nil {
			listed = known.listed
		}
		if state.forgetUnlisted(listed) {
			s.sorter.learn(iid, state.radars)
		}
	}
	if known == nil {
		delete(s.known, iid)
	} else {
		s.known[iid] = *known
	}
	if state := s.iids[iid]; s.settled[iid] && (state == nil || !s.known[iid].explain(state.settledOn)) {
		// A new radar to confirm, or one it was settled on is gone: back to
		// the usual interval.
		delete(s.settled, iid)
		if state != nil {
			if usual := state.lastAttempt.Add(famInterval); state.nextDue.After(usual) {
				state.nextDue = usual
			}
		}
	}
}

// explain says whether the periods a search found are all those of confirmed
// radars, with none left to confirm.
func (k knownRadars) explain(found []float64) bool {
	if k.tentative > 0 || len(k.periods) == 0 || len(found) == 0 {
		return false
	}
	for _, period := range found {
		if !slices.ContainsFunc(k.periods, func(confirmed float64) bool { return math.Abs(period/confirmed-1) < famSamePeriod }) {
			return false
		}
	}
	return true
}

// settle notes whether a search of a code found only its confirmed radars, and
// if so pushes its next search out. The caller holds s.mu.
func (s *familyShadow) settleLocked(iid uint8, found []float64, now time.Time) {
	if !s.known[iid].explain(found) {
		delete(s.settled, iid)
		return
	}
	s.settled[iid] = true
	if state := s.iids[iid]; state != nil {
		state.nextDue, state.settledOn = now.Add(famSettledInterval), slices.Clone(found)
	}
}

// firstRound says whether the next piece of work is the first search of a code
// without a confirmed radar, or a fit that search asked for.
func (s *familyShadow) firstRound(now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.queue) > 0 {
		iid := s.queue[0].iid
		state := s.iids[iid]
		return state != nil && state.searches <= 1 && len(s.known[iid].periods) == 0
	}
	iid, state := s.nextDueLocked(now)
	return state != nil && state.searches == 0 && len(s.known[iid].periods) == 0
}

// hostCPU reads how much of the machine's CPU was idle between two readings.
type hostCPU struct {
	path              string
	lastIdle, lastAll uint64
	read              bool
}

// freeShare is the idle share of all CPUs since the last call, false the
// first time or if it cannot be read.
func (h *hostCPU) freeShare() (float64, bool) {
	file, err := os.Open(h.path)
	if err != nil {
		return 0, false
	}
	defer file.Close()
	line, err := bufio.NewReader(file).ReadString('\n')
	fields := strings.Fields(line)
	if err != nil || len(fields) < 5 || fields[0] != "cpu" {
		return 0, false
	}
	var idle, all uint64
	for i, field := range fields[1:] {
		v, err := strconv.ParseUint(field, 10, 64)
		if err != nil {
			return 0, false
		}
		if i >= 8 { // guest time is already counted in user time
			break
		}
		all += v
		if i == 3 || i == 4 { // idle, iowait
			idle += v
		}
	}
	prevIdle, prevAll, had := h.lastIdle, h.lastAll, h.read
	h.lastIdle, h.lastAll, h.read = idle, all, true
	if !had || all <= prevAll || idle < prevIdle {
		return 0, false
	}
	return min(1, float64(idle-prevIdle)/float64(all-prevAll)), true
}

// searchIdleFactor is how long the search idles after a piece of work, as a
// multiple of its length, given the machine's free CPU share. Unknown free
// share keeps the old fixed factor.
func searchIdleFactor(free float64, known bool) float64 {
	if !known {
		return siteFitIdleFactor
	}
	duty := max(searchMaxDuty*free, 1/(1+searchMaxIdleFactor))
	return min(searchMaxIdleFactor, max(searchMinIdleFactor, 1/duty-1))
}
