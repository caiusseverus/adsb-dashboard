package iid

import (
	"sync"
	"time"

	rcclock "github.com/caiusseverus/adsb-dashboard/radar-core/clock"
	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

// PositionMaxAgeS is the worker freshness ceiling, in seconds.
const PositionMaxAgeS = 30.0

// AircraftPosition is the most recently received ADS-B fix for one aircraft.
type AircraftPosition struct {
	ICAO       uint32
	Lat        float64
	Lon        float64
	AltFt      *int32
	TS         time.Time                    // estimated wall time of the coordinate
	Provenance *protocol.PositionProvenance // nil for legacy peers
}

// PositionSnapshot is an immutable point-in-time copy of one cached position.
// Present reports whether a raw cache entry exists; Fresh applies the same
// PositionMaxAgeS boundary as Get.
type PositionSnapshot struct {
	Present     bool
	Fresh       bool
	Lat         float64
	Lon         float64
	AgeS        float64
	SourceUnixS float64
	Provenance  *protocol.PositionProvenance
}

// PositionCache is a thread-safe map of ICAO → latest ADS-B fix.
type PositionCache struct {
	mu        sync.RWMutex
	positions map[uint32]*AircraftPosition
}

// NewPositionCache returns an empty PositionCache.
func NewPositionCache() *PositionCache {
	return &PositionCache{positions: make(map[uint32]*AircraftPosition)}
}

// Update stores a position from a legacy caller.
func (c *PositionCache) Update(icao uint32, lat, lon float64, altFt *int32, ts float64) {
	c.UpdateWithProvenance(icao, lat, lon, altFt, ts, nil)
}

// UpdateWithProvenance stores a position with immutable observation metadata.
func (c *PositionCache) UpdateWithProvenance(icao uint32, lat, lon float64, altFt *int32, ts float64, provenance *protocol.PositionProvenance) {
	wallTS := time.Unix(int64(ts), int64((ts-float64(int64(ts)))*1e9))
	c.mu.Lock()
	c.positions[icao] = &AircraftPosition{
		ICAO: icao, Lat: lat, Lon: lon, AltFt: altFt, TS: wallTS, Provenance: provenance,
	}
	c.mu.Unlock()
}

// Withdraw deletes only the current fix, not the separate family history.
func (c *PositionCache) Withdraw(icao uint32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.positions, icao)
}

func (c *PositionCache) ClearCurrent() {
	c.mu.Lock()
	defer c.mu.Unlock()
	clear(c.positions)
}

func (c *PositionCache) RetireNativeClock(source string, epoch uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for addr, pos := range c.positions {
		meta := pos.Provenance
		if meta != nil && meta.TimeBasis == "native_beast" &&
			(source == "" || meta.Clock != source || meta.Epoch == nil || *meta.Epoch != epoch) {
			delete(c.positions, addr)
		}
	}
}

func (p *AircraftPosition) fresh(now time.Time) bool {
	if p.Provenance != nil {
		if p.TS.After(now) || float64(now.UnixNano())/1e9 > p.Provenance.ExpiresAt {
			return false
		}
	}
	return now.Sub(p.TS).Seconds() <= PositionMaxAgeS
}

// GetRaw returns the position entry for icao without staleness filtering.
// The second return value is true if any entry exists in the cache.
// Use this to distinguish "not in cache" from "stale" (age > PositionMaxAgeS).
func (c *PositionCache) GetRaw(icao uint32) (*AircraftPosition, bool) {
	c.mu.RLock()
	pos := c.positions[icao]
	c.mu.RUnlock()
	return pos, pos != nil
}

// Get returns the position for icao if it exists and is not stale, else nil.
func (c *PositionCache) Get(icao uint32) *AircraftPosition {
	c.mu.RLock()
	pos := c.positions[icao]
	c.mu.RUnlock()
	if pos == nil {
		return nil
	}
	if !pos.fresh(rcclock.Now()) {
		return nil
	}
	return pos
}

// SnapshotAt returns one copied position view using the supplied clock instant.
// It performs one cache lookup and preserves raw-presence versus freshness.
func (c *PositionCache) SnapshotAt(icao uint32, now time.Time) PositionSnapshot {
	c.mu.RLock()
	pos := c.positions[icao]
	if pos == nil {
		c.mu.RUnlock()
		return PositionSnapshot{}
	}
	lat, lon, ts := pos.Lat, pos.Lon, pos.TS
	c.mu.RUnlock()

	ageS := now.Sub(ts).Seconds()
	return PositionSnapshot{
		Present:     true,
		Fresh:       pos.fresh(now),
		Lat:         lat,
		Lon:         lon,
		AgeS:        ageS,
		SourceUnixS: float64(ts.UnixNano()) / 1e9,
		Provenance:  pos.Provenance,
	}
}

// Prune removes positions older than PositionMaxAgeS. Returns count removed.
func (c *PositionCache) Prune() int {
	now := rcclock.Now()
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for icao, pos := range c.positions {
		if !pos.fresh(now) && !pos.TS.After(now) {
			delete(c.positions, icao)
			n++
		}
	}
	return n
}
