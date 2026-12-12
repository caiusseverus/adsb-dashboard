package main

// Per-burst sorting of radars that share a code. The family shadow learns each
// radar's pulse spacing; the sorter uses those patterns to say, for every closed
// burst, whether it came from the radar the IID follows. Without it a burst is
// judged by its aircraft alone, so an aircraft lit by two radars feeds both
// radars' bursts into sync, refinement and frames.
//
// It is off unless RADAR_CORE_PULSE_SORTING is set.

import (
	"math"
	"sync"

	"github.com/caiusseverus/adsb-dashboard/radar-core/spacing"
)

type burstVerdict uint8

const (
	// burstUnknown is a lone reply, a radar with no pattern yet, or patterns too
	// alike to choose. Such bursts are judged as they are without sorting.
	burstUnknown burstVerdict = iota
	burstOurs
	burstOther
)

const (
	// sorterOwnPeriod is how close a known radar's period must be to the IID's
	// base period to be the radar it follows.
	sorterOwnPeriod = 0.01
	// Bursts of unknown origin stay out of sync and period refinement while at
	// least this many known ones have arrived, counted with a memory of
	// sorterMemoryUS. Radars heard mostly as lone replies never reach it and use
	// every burst that is not known to be another radar's.
	sorterEnoughOurs = 60.0
	sorterMemoryUS   = 60e6
)

type sorterRadar struct {
	period  float64
	pattern *spacing.Pattern
}

// sorterSupply counts recent bursts known to be ours, fading with time.
type sorterSupply struct {
	count float64
	atUS  float64
}

type burstSorter struct {
	mu     sync.RWMutex
	radars map[uint8][]sorterRadar

	// supply is touched only by the burst path, under the engine's burst lock.
	supply map[uint8]*sorterSupply
}

// newBurstSorter returns nil, which leaves every burst unknown, if enabled is "0".
// It is on otherwise: its patterns name each radar's fingerprint.
func newBurstSorter(enabled string) *burstSorter {
	if enabled == "0" {
		return nil
	}
	return &burstSorter{radars: map[uint8][]sorterRadar{}, supply: map[uint8]*sorterSupply{}}
}

// learn replaces the radars known on an IID. None forgets it.
func (b *burstSorter) learn(iid uint8, known []*spacingRadar) {
	if b == nil {
		return
	}
	radars := make([]sorterRadar, len(known))
	patterns := make([]*spacing.Pattern, len(known))
	for i, radar := range known {
		radars[i] = sorterRadar{radar.period, radar.latest}
		patterns[i] = radar.latest
	}
	if lookAlike(patterns) {
		radars = nil // every burst unknown: the patterns cannot say whose it is
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.radars[iid] = radars
}

// judge says whose burst this is, given the base period of the radar followed.
func (b *burstSorter) judge(iid uint8, basePeriodS float64, gapsUS []float64) burstVerdict {
	verdict, _ := b.judgeRadar(iid, basePeriodS, gapsUS)
	return verdict
}

// judgeRadar is judge, also giving the period of the radar whose pattern the
// burst matched; zero unless the verdict is burstOurs or burstOther.
func (b *burstSorter) judgeRadar(iid uint8, basePeriodS float64, gapsUS []float64) (burstVerdict, float64) {
	if b == nil || len(gapsUS) == 0 || basePeriodS <= 0 {
		return burstUnknown, 0
	}
	b.mu.RLock()
	radars := b.radars[iid]
	b.mu.RUnlock()
	own, nearest := -1, sorterOwnPeriod
	for i, radar := range radars {
		if off := math.Abs(radar.period/basePeriodS - 1); off <= nearest {
			own, nearest = i, off
		}
	}
	if own < 0 {
		return burstUnknown, 0
	}
	var buffer [spacingMaxRadars]*spacing.Pattern
	patterns := buffer[:0]
	for _, radar := range radars {
		patterns = append(patterns, radar.pattern)
	}
	switch match := spacing.Sort(spacing.NewGaps(gapsUS), patterns); match {
	case -1:
		return burstUnknown, 0
	case own:
		return burstOurs, radars[own].period
	default:
		return burstOther, radars[match].period
	}
}

// times reports whether a burst may be used for sync and period refinement.
// Known bursts always may; unknown ones only while too few known ones arrive.
func (b *burstSorter) times(iid uint8, verdict burstVerdict, centroidUS float64) bool {
	if b == nil {
		return true
	}
	supply := b.supply[iid]
	if supply == nil {
		supply = &sorterSupply{}
		b.supply[iid] = supply
	}
	elapsed := centroidUS - supply.atUS
	if math.Abs(elapsed) > 10*sorterMemoryUS { // first burst, long silence or a clock step
		supply.count, elapsed = 0, 0
	}
	count := supply.count * math.Exp(-max(elapsed, 0)/sorterMemoryUS)
	if verdict == burstOurs {
		supply.count, supply.atUS = count+1, centroidUS
		return true
	}
	return count < sorterEnoughOurs
}
