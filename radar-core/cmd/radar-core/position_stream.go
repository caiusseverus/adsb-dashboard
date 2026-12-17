package main

import (
	"math"

	rcclock "github.com/caiusseverus/adsb-dashboard/radar-core/clock"
	"github.com/caiusseverus/adsb-dashboard/radar-core/iid"
	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

// One ordered writer assigns increasing revisions and coalesces into that
// order. A high-water mark suffices; no unbounded per-aircraft tombstones.
// Call only at the commit point for a validated command.
func (e *engine) takePositionRevisionLocked(rev uint64) bool {
	if rev <= e.positionRevision {
		return false
	}
	if e.positionRevision == 0 {
		e.positions.ClearCurrent() // first typed command replaces legacy authority
	}
	e.positionRevision = rev
	return true
}

// The Unix listener dispatches a single socket sequentially. Never carry
// current positions, or accept old commands, across a connection boundary.
func (e *engine) resetPositionConnectionLocked() {
	clear(e.pendingNativePositions)
	e.pendingNativeSweepAt = 0
	e.positionRevision = 0
	e.positions.ClearCurrent()
}

func (e *engine) onPositionUpdate(msg *protocol.PositionUpdate) {
	e.burstMu.Lock()
	defer e.burstMu.Unlock()
	if msg.ICAO == 0 || msg.ICAO > 0xffffff {
		return
	}
	meta := msg.Provenance
	if meta == nil {
		if e.positionRevision != 0 {
			return
		}
	} else if meta.Version != 1 || meta.Revision <= e.positionRevision {
		return
	}
	if !finite(msg.TS) || !(msg.Lat >= -90 && msg.Lat <= 90 && msg.Lon >= -180 && msg.Lon <= 180) {
		return
	}
	if meta == nil {
		e.publishPositionLocked(*msg)
		return
	}
	if !validPositionBasis(meta) || msg.TS <= 0 || !finite(meta.ExpiresAt) || meta.ExpiresAt < msg.TS {
		return // Malformed upsert is not an explicit withdrawal.
	}
	if meta.TimeBasis == "native_beast" {
		switch e.nativePositionStateLocked(meta) {
		case retiredNative:
			// A stale clock cannot replace or cancel a valid position, even
			// if a buggy sender gave it a new stream revision.
			return
		case futureNative:
			if e.positionExpired(meta, msg.TS) {
				if staged, ok := e.pendingNativePositions[msg.ICAO]; ok &&
					staged.Provenance.Clock == meta.Clock && *staged.Provenance.Epoch == *meta.Epoch {
					e.takePositionRevisionLocked(meta.Revision)
					delete(e.pendingNativePositions, msg.ICAO)
				}
				return
			}
			// The sender prioritises positions, so a fix can legitimately
			// beat the first event of its epoch to the worker. Do not store
			// it in either current or search history until activation.
			if e.pendingNativePositions == nil {
				e.pendingNativePositions = make(map[uint32]protocol.PositionUpdate)
			}
			if _, exists := e.pendingNativePositions[msg.ICAO]; !exists && len(e.pendingNativePositions) >= maxPendingNativePositions {
				now := float64(rcclock.Now().UnixNano()) / 1e9
				if now >= e.pendingNativeSweepAt {
					e.pendingNativeSweepAt = now + 1
					for addr, pending := range e.pendingNativePositions {
						if now > pending.Provenance.ExpiresAt {
							delete(e.pendingNativePositions, addr)
						}
					}
				}
				if len(e.pendingNativePositions) >= maxPendingNativePositions {
					e.profiler.AddCounter("native_positions_waiting_dropped_total", 1)
					return
				}
			}
			e.takePositionRevisionLocked(meta.Revision)
			e.pendingNativePositions[msg.ICAO] = *msg
			return
		}
	}
	if e.positionExpired(meta, msg.TS) {
		return // Earlier valid authority has its own expiry.
	}
	e.takePositionRevisionLocked(meta.Revision)
	delete(e.pendingNativePositions, msg.ICAO)
	e.publishPositionLocked(*msg)
}

const maxPendingNativePositions = 10_000

type nativePositionState int

const (
	retiredNative nativePositionState = iota
	futureNative
	activeNative
)

func (e *engine) nativePositionStateLocked(p *protocol.PositionProvenance) nativePositionState {
	g := e.clockGeneration
	if g == nil {
		if e.clockConnected {
			return retiredNative
		} // tagged positions on a legacy stream
		return futureNative
	}
	if p.Clock != g.Source {
		if !e.clockConnected {
			return futureNative
		}
		return retiredNative
	}
	switch {
	case *p.Epoch < g.Epoch:
		return retiredNative
	case *p.Epoch == g.Epoch && e.clockConnected:
		return activeNative
	default:
		return futureNative
	}
}

func (e *engine) activateNativePositionsLocked() {
	g := e.clockGeneration
	for addr, pending := range e.pendingNativePositions {
		m := pending.Provenance
		if m.Clock != g.Source || *m.Epoch < g.Epoch || e.positionExpired(m, pending.TS) {
			delete(e.pendingNativePositions, addr)
		} else if *m.Epoch == g.Epoch {
			e.publishPositionLocked(pending)
			delete(e.pendingNativePositions, addr)
		}
	}
}

func (e *engine) positionExpired(meta *protocol.PositionProvenance, ts float64) bool {
	now := float64(rcclock.Now().UnixNano()) / 1e9
	return ts > now || now-ts > iid.PositionMaxAgeS || now > meta.ExpiresAt
}

func (e *engine) publishPositionLocked(msg protocol.PositionUpdate) {
	meta, altitude := msg.Provenance, msg.AltFt
	if meta != nil && altitude != nil && (meta.AltBaroTS == nil || !finite(*meta.AltBaroTS) || *meta.AltBaroTS <= 0) {
		altitude = nil
	}
	e.positions.UpdateWithProvenance(msg.ICAO, msg.Lat, msg.Lon, altitude, msg.TS, meta)
	familyWall := msg.TS
	if meta != nil && meta.TimeBasis == "native_beast" && meta.FamilyWallTS != nil {
		familyWall = *meta.FamilyWallTS
		if !finite(familyWall) || familyWall <= 0 {
			return // do not pollute historical evidence; live position is valid
		}
	}
	now := rcclock.Now()
	e.observeFamilyWall(now)
	fix := famFix{ts: familyWall, lat: msg.Lat, lon: msg.Lon, provenance: meta, wallRevision: e.familyWall.revision, receiptS: e.familyWall.elapsedS}
	wallNow := familyWallSeconds(now)
	// A wall-only sample must belong to the active receipt-wall mapping.
	// The reprojected live cache remains separate and was already updated.
	if fix.basis() != nativeFamilyTicks && e.familyWall.revision != 0 &&
		(familyWall < e.familyWall.floorS || familyWall > wallNow) {
		return
	}
	e.siteFamilies.observeFamilyFix(msg.ICAO, fix, wallNow, e.familyWall.revision)
}

func validPositionBasis(p *protocol.PositionProvenance) bool {
	switch p.Source {
	case "readsb_adsb":
		// Existing wall-estimate spatial path is kept. No receiver-time
		// association is claimed or inferred from aircraft.json.
		return p.TimeBasis == "seen_pos_estimate" && p.Clock == "" && p.Epoch == nil && p.Ticks == nil
	case "beast_adsb":
		if p.TimeBasis == "host_receipt" {
			return p.Clock == "" && p.Epoch == nil && p.Ticks == nil
		}
		return p.TimeBasis == "native_beast" && p.Clock != "" && p.Epoch != nil && p.Ticks != nil
	}
	return false
}

func finite(v float64) bool { return !math.IsNaN(v) && !math.IsInf(v, 0) }

func positionRevision(v any) uint64 {
	switch n := v.(type) {
	case uint64:
		return n
	case int64:
		if n > 0 {
			return uint64(n)
		}
	case int:
		if n > 0 {
			return uint64(n)
		}
	}
	return 0
}

func (e *engine) applyPositionControlLocked(msg *protocol.ConfigUpdate) bool {
	switch msg.Key {
	case "POSITION_RESET_V1":
		if e.takePositionRevisionLocked(positionRevision(msg.Value)) {
			clear(e.pendingNativePositions)
			e.positions.ClearCurrent()
		}
		return true
	case "POSITION_WITHDRAW_V1":
		var addr, rev uint64
		switch v := msg.Value.(type) {
		case map[interface{}]interface{}:
			addr, rev = positionRevision(v["c"]), positionRevision(v["r"])
		case map[string]interface{}:
			addr, rev = positionRevision(v["c"]), positionRevision(v["r"])
		}
		if addr > 0 && addr <= 0xffffff && e.takePositionRevisionLocked(rev) {
			delete(e.pendingNativePositions, uint32(addr))
			e.positions.Withdraw(uint32(addr))
		}
		return true
	}
	return false
}
