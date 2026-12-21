package main

import (
	"bufio"
	"math"
	"os"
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
// faster or idler machine searches more often.

const (
	famSettledInterval = 3 * time.Hour
	famSamePeriod      = 0.01 // relative; one radar's period wanders by up to 0.5 %
	// The search may use up to this share of one core on an idle machine, and
	// proportionally less as the machine gets busier.
	searchMaxDuty = 0.5
	// Idle factors either side: the search uses 1/(1+factor) of a core.
	searchMinIdleFactor = 1.0
	searchMaxIdleFactor = 19.0
)

// knownRadars is what the backend has on a code: its confirmed radars'
// periods and how many tentative radars it has.
type knownRadars struct {
	periods   []float64
	listed    []int64 // the listed radars' ids
	tentative int
	saved     []savedPattern // the listed radars' saved pulse patterns, for the spacing learner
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
		delete(s.settled, iid)
		return
	}
	s.known[iid] = *known
	if known.tentative > 0 && s.settled[iid] {
		// A new radar to confirm: back to the usual interval.
		delete(s.settled, iid)
		if state := s.iids[iid]; state != nil {
			if soon := time.Now().Add(famInterval); state.nextDue.After(soon) {
				state.nextDue = soon
			}
		}
	}
}

// settle notes whether a search of a code found only its confirmed radars, and
// if so pushes its next search out. The caller holds s.mu.
func (s *familyShadow) settleLocked(iid uint8, found []float64, now time.Time) {
	known, ok := s.known[iid]
	settled := ok && known.tentative == 0 && len(known.periods) > 0 && len(found) > 0
	for _, period := range found {
		if !settled {
			break
		}
		settled = false
		for _, confirmed := range known.periods {
			if math.Abs(period/confirmed-1) < famSamePeriod {
				settled = true
				break
			}
		}
	}
	if !settled {
		delete(s.settled, iid)
		return
	}
	s.settled[iid] = true
	if state := s.iids[iid]; state != nil {
		state.nextDue = now.Add(famSettledInterval)
	}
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
