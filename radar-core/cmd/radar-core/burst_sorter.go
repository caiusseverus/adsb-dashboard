package main

// Per-burst sorting of radars that share a code. The family shadow learns each
// radar's pulse spacing; the sorter uses those patterns to say, for every closed
// burst, which radar's pattern it matches (whose, in equal_lanes.go), so that it
// goes to that radar's lane.
//
// Until 15 Dec 2026 (stage 4b-4e) it also judged each burst against the radar
// the code's own state followed (judge, judgeRadar: ours, another's or unknown)
// and kept unknown bursts out of that state's sync while enough known ones came
// (times, with a fading supply count). The code's own state is gone.

import (
	"sync"

	"github.com/caiusseverus/adsb-dashboard/radar-core/spacing"
)

type sorterRadar struct {
	track   int64
	period  float64
	pattern *spacing.Pattern
}

type burstSorter struct {
	mu     sync.RWMutex
	radars map[uint8][]sorterRadar
}

// newBurstSorter returns nil, which leaves every burst unknown, if enabled is "0".
// It is on otherwise: its patterns name each radar's fingerprint.
func newBurstSorter(enabled string) *burstSorter {
	if enabled == "0" {
		return nil
	}
	return &burstSorter{radars: map[uint8][]sorterRadar{}}
}

// learn replaces the radars known on an IID. None forgets it.
func (b *burstSorter) learn(iid uint8, known []*spacingRadar) {
	if b == nil {
		return
	}
	radars := make([]sorterRadar, len(known))
	patterns := make([]*spacing.Pattern, len(known))
	for i, radar := range known {
		radars[i] = sorterRadar{track: radar.track, period: radar.period, pattern: radar.latest}
		patterns[i] = radar.latest
	}
	if lookAlike(patterns) {
		radars = nil // every burst unknown: the patterns cannot say whose it is
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.radars[iid] = radars
}
