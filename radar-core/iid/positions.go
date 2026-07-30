package iid

import (
	"sync"
	"time"

	rcclock "github.com/caiusseverus/adsb-dashboard/radar-core/clock"
)

const positionMaxAgeS = 30.0 // stale after 30s — mirrors ADSB_POSITION_MAX_AGE in Python

// AircraftPosition is the most recently received ADS-B fix for one aircraft.
type AircraftPosition struct {
	ICAO  uint32
	Lat   float64
	Lon   float64
	AltFt *int32
	TS    time.Time // wall-clock time of last update
}

// PositionSnapshot is an immutable point-in-time copy of one cached position.
// Present reports whether a raw cache entry exists; Fresh applies the same
// positionMaxAgeS boundary as Get.
type PositionSnapshot struct {
	Present     bool
	Fresh       bool
	Lat         float64
	Lon         float64
	AgeS        float64
	SourceUnixS float64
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

// Update stores or replaces the latest position for icao.
func (c *PositionCache) Update(icao uint32, lat, lon float64, altFt *int32, ts float64) {
	wallTS := time.Unix(int64(ts), int64((ts-float64(int64(ts)))*1e9))
	c.mu.Lock()
	c.positions[icao] = &AircraftPosition{
		ICAO:  icao,
		Lat:   lat,
		Lon:   lon,
		AltFt: altFt,
		TS:    wallTS,
	}
	c.mu.Unlock()
}

// GetRaw returns the position entry for icao without staleness filtering.
// The second return value is true if any entry exists in the cache.
// Use this to distinguish "not in cache" from "stale" (age > positionMaxAgeS).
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
	if rcclock.Since(pos.TS).Seconds() > positionMaxAgeS {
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
		Fresh:       ageS <= positionMaxAgeS,
		Lat:         lat,
		Lon:         lon,
		AgeS:        ageS,
		SourceUnixS: float64(ts.UnixNano()) / 1e9,
	}
}

// Prune removes positions older than positionMaxAgeS. Returns count removed.
func (c *PositionCache) Prune() int {
	cutoff := rcclock.Now().Add(-positionMaxAgeS * time.Second)
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for icao, pos := range c.positions {
		if pos.TS.Before(cutoff) {
			delete(c.positions, icao)
			n++
		}
	}
	return n
}
