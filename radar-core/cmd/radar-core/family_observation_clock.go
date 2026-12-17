package main

import (
	"math"
	"time"

	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

const familyTicksPerSecond = 12e6

// familyWallClock distinguishes receipt-wall fallback runs; it is not a
// native-clock conversion. Compare wall and monotonic elapsed at the host,
// not network arrival minus receiver timestamps (buffering changes that).
// The engine's burstMu protects this single observer for both input paths.
type familyWallClock struct {
	last       time.Time
	revision   uint64
	floorS     float64
	elapsedS   float64
	cutoverUS  float64
	cutoverSet bool
}

func familyWallSeconds(t time.Time) float64 { return float64(t.UnixNano()) / 1e9 }

func (c *familyWallClock) observe(t time.Time) {
	if !c.last.IsZero() {
		wall := t.UTC().Sub(c.last.UTC()).Seconds()
		elapsed := t.Sub(c.last).Seconds()
		c.advance(t, wall, elapsed)
	}
	c.last = t
}

func (c *familyWallClock) advance(t time.Time, wall, elapsed float64) {
	c.elapsedS += max(0, elapsed)
	// Wall fallback cannot resolve a sub-sampling-scale step. A
	// monotonic-free caller can only detect a sufficiently backward
	// wall time; native matching does not rely on this detector.
	if elapsed < -famFixSpacingS || math.Abs(wall-elapsed) >= famFixSpacingS {
		// The terminal key always withholds wall fallback. Never wrap into
		// an earlier mapping while that mapping can still be retained.
		if c.revision != unavailableFamilyWallRevision {
			c.revision++
		}
		c.floorS = familyWallSeconds(t)
	}
}

// observeFamilyWall records how far receiver processing had advanced before
// the host's wall mapping changed, before consuming the current input.
func (e *engine) observeFamilyWall(t time.Time) {
	if e.siteFamilies == nil {
		return
	}
	revision := e.familyWall.revision
	e.familyWall.observe(t)
	if e.familyWall.revision != revision {
		e.familyWall.cutoverUS, e.familyWall.cutoverSet = e.latestArrivalUS, e.clockStarted
	}
}

type familyFixBasis uint8

const (
	unknownFamilyBasis familyFixBasis = iota // also means a burst has not been settled
	legacyFamilyWall
	beastFamilyWall
	readsbFamilyWall
	nativeFamilyTicks
)

func (f famFix) basis() familyFixBasis {
	p := f.provenance
	switch {
	case p == nil:
		return legacyFamilyWall
	case p.Source == "beast_adsb" && p.TimeBasis == "native_beast" && p.Clock != "" && p.Epoch != nil && p.Ticks != nil:
		return nativeFamilyTicks
	case p.Source == "beast_adsb" && p.TimeBasis == "host_receipt":
		return beastFamilyWall
	case p.Source == "readsb_adsb" && p.TimeBasis == "seen_pos_estimate":
		return readsbFamilyWall
	default:
		return unknownFamilyBasis
	}
}

func (f famFix) inClock(clock *protocol.ClockGeneration) bool {
	return f.basis() == nativeFamilyTicks && clock != nil &&
		f.provenance.Clock == clock.Source && *f.provenance.Epoch == clock.Epoch
}

func (f famFix) sameCohort(other famFix) bool {
	a, b := f.basis(), other.basis()
	if a != b || a == unknownFamilyBasis {
		return false
	}
	if a == nativeFamilyTicks {
		p, q := f.provenance, other.provenance
		return p.Clock == q.Clock && *p.Epoch == *q.Epoch
	}
	return f.wallRevision == other.wallRevision
}

func (f famFix) observationS() float64 {
	if f.basis() == nativeFamilyTicks {
		return float64(*f.provenance.Ticks) / familyTicksPerSecond
	}
	return f.ts
}
