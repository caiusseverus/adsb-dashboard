package main

import (
	"log/slog"
	"math"
	"time"

	"github.com/caiusseverus/adsb-dashboard/radar-core/burst"
	rcclock "github.com/caiusseverus/adsb-dashboard/radar-core/clock"
	"github.com/caiusseverus/adsb-dashboard/radar-core/iid"
	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
	"github.com/caiusseverus/adsb-dashboard/radar-core/spacing"
)

// Equal lanes: per-radar sync with no code-level sync. Built as a shadow
// (stage 1 of retiring the code-level sync,
// .docs/development/retire_code_sync_plan_2026-12-14.md), and the radars' only
// sync since stage 3 (15 Dec 2026).
//
// Every confirmed radar on a code's radar list gets an equal lane, the one the
// code's own state follows included, started from the radar's own period and
// place. Nothing uses the code's own period. Each burst on the code goes,
// first answer wins:
//
//  1. by pulse pattern, to the lane of the radar whose pattern it matches, or
//     to none if that radar has no lane;
//  2. to the code's only lane, if it has one, unless that lane is usable and
//     the aircraft is not within laneGateDeg of its predicted beam (or has no
//     fresh position to tell): such bursts are another radar's, as the old
//     lanes treated them (gateBurst); nor, while the lane is not usable, a
//     burst whose aircraft has no fresh position;
//  3. by phase, to the one usable lane whose predicted beam is within
//     laneGateDeg of the aircraft (more than one: to none);
//  4. otherwise, if the aircraft has a fresh position, to every lane not yet
//     usable (seeding). The old gateBurst seeded nothing without one;
//     seeding such bursts flooded a lane that had dropped out with other
//     radars' bursts, so that it could not get back (dev 15 Dec: II-2/45 fed
//     166 seeded bursts a minute against 0 on the old lanes; replay of both
//     captures: no single-radar code worse than the old lanes with this
//     rule, against 1 and 2).
//
// Each lane's sync goes to the backend as RADAR_SYNC on every analysis. Lanes
// are logged once a minute as kind "equal_lane", beside the code's own sync
// (kind "lane", radar 0), which still runs for IID_STATE but decides no
// radar's bursts. As a shadow they ran only with RADAR_CORE_EQUAL_LANES=1;
// they now always run, and that switch is gone.

// equalLaneCounts says how a lane's bursts reached it.
type equalLaneCounts struct {
	sorted      uint64 // by pulse pattern
	sole        uint64 // as the code's only lane
	offBeam     uint64 // not given to the code's only lane: off its usable beam
	unlocated   uint64 // not seeded, nor given to an unusable only lane: no fresh position
	smoothing   periodSmoothing
	disciplined disciplinedModel
}

// reconcileEqualLanes gives every listed radar on a code an equal lane, and
// drops those of radars no longer listed. A radar moved 1 km or more keeps its
// lane with the new place and loses its phase. The caller holds burstMu.
func (e *engine) reconcileEqualLanes(iidNum uint8) {
	existing := map[int64]*radarLane{}
	for _, lane := range e.equalLanes[iidNum] {
		existing[lane.radar.id] = lane
	}
	var kept []*radarLane
	for _, radar := range e.radarLists[iidNum] {
		lane := existing[radar.id]
		delete(existing, radar.id)
		if lane == nil {
			lane = e.newLane(iidNum, radar)
			e.equalCounts[lane] = &equalLaneCounts{}
			slog.Info("radar-core: equal lane opened", "iid", iidNum, "radar", radar.id, "period_s", radar.periodS)
		} else if distanceM(lane.radar.lat, lane.radar.lon, radar.lat, radar.lon) >= fitOriginMoveM {
			e.fitOriginSeq++
			lane.origin = iid.BeamOrigin{Lat: radar.lat, Lon: radar.lon, Generation: fitOriginGenerationBit | e.fitOriginSeq}
		}
		lane.radar = radar
		kept = append(kept, lane)
	}
	for _, lane := range existing {
		delete(e.laneStates, lane.state)
		delete(e.equalCounts, lane)
		slog.Info("radar-core: equal lane closed", "iid", iidNum, "radar", lane.radar.id)
	}
	if len(kept) == 0 {
		delete(e.equalLanes, iidNum)
		return
	}
	e.equalLanes[iidNum] = kept
}

// burstRoute is how a code's lanes took a burst, for BURST_FIRED: how (see
// protocol.BurstFired.Route) and each lane fed, with the burst's miss against
// it before it was fed.
type burstRoute struct {
	how   string
	lanes []protocol.BurstLane
}

// routeEqual gives a burst on a code to its equal lanes, as the file comment
// says, and says how. The caller holds burstMu.
func (e *engine) routeEqual(iidNum uint8, f *burst.FiredBurst, activeAircraft int) burstRoute {
	lanes := e.equalLanes[iidNum]
	if len(lanes) == 0 {
		return burstRoute{}
	}
	position := e.positions.SnapshotAt(f.ICAO, rcclock.Now())
	located := position.Present && position.Fresh
	var route burstRoute
	feed := func(lane *radarLane, how string) {
		route.how = how
		route.lanes = append(route.lanes, protocol.BurstLane{
			RadarID: lane.radar.id, ResidualDeg: laneResidual(lane, position, f.CentroidUS), Usable: laneUsable(lane.state),
		})
		e.feedLaneBurst(lane, f, activeAircraft)
	}
	if periodS := e.sorter.whose(iidNum, f.ReplyGapsUS); periodS > 0 {
		if lane := nearestLane(lanes, periodS); lane != nil {
			e.equalCounts[lane].sorted++
			e.scorePeriods(lane, f)
			feed(lane, "sorted")
			return route
		}
		return burstRoute{how: "other"} // another radar's, with no lane: none of these
	}
	if len(lanes) == 1 {
		if !located && !laneUsable(lanes[0].state) {
			e.equalCounts[lanes[0]].unlocated++
			return burstRoute{how: "unlocated"}
		}
		if laneUsable(lanes[0].state) && !e.onLaneBeam(lanes[0], f) {
			// Without this, a code's unlisted radars fed its only lane every
			// burst: II-11/70 and SI-59/69 were usable far less often than
			// the old lanes (replay of 12 Dec, II-11/70 16 % against 70 %).
			e.equalCounts[lanes[0]].offBeam++
			return burstRoute{how: "off_beam"}
		}
		e.equalCounts[lanes[0]].sole++
		e.scorePeriods(lanes[0], f)
		feed(lanes[0], "sole")
		return route
	}
	var claimed, unsynced []*radarLane
	for _, lane := range lanes {
		if !laneUsable(lane.state) {
			unsynced = append(unsynced, lane)
			continue
		}
		if located {
			bearing := bearingDeg(lane.origin.Lat, lane.origin.Lon, position.Lat, position.Lon)
			if beamOffDeg(lane.state, bearing, f.CentroidUS) <= laneGateDeg {
				claimed = append(claimed, lane)
			}
		}
	}
	switch {
	case len(claimed) == 1:
		claimed[0].gated++
		feed(claimed[0], "gated")
	case len(claimed) > 1:
		// Two synced radars could have lit it: neither is sure.
		return burstRoute{how: "ambiguous"}
	case !located:
		for _, lane := range unsynced {
			e.equalCounts[lane].unlocated++
		}
		return burstRoute{how: "unlocated"}
	case len(unsynced) == 0:
		return burstRoute{how: "unclaimed"} // every lane usable, none lit it
	default:
		for _, lane := range unsynced {
			lane.seeded++
			feed(lane, "seeded")
		}
	}
	return route
}

// laneResidual is how far an aircraft at a fresh position was from where a
// lane's beam pointed when its burst arrived: its bearing from the radar minus
// the predicted beam, in (-180, 180] degrees. Nil without a fresh position or
// a phase.
func laneResidual(lane *radarLane, position iid.PositionSnapshot, arrivalUS float64) *float32 {
	if !position.Present || !position.Fresh {
		return nil
	}
	periodS, epochUS, offsetDeg, _, ok := lane.state.BeamPhase()
	if !ok {
		return nil
	}
	bearing := bearingDeg(lane.origin.Lat, lane.origin.Lon, position.Lat, position.Lon)
	predicted := offsetDeg + 360*(arrivalUS-epochUS)/(periodS*1e6)
	r := math.Remainder(bearing-predicted, 360)
	if r == -180 {
		r = 180
	}
	v := float32(r)
	return &v
}

// onLaneBeam says whether a burst's aircraft, at a fresh position, is within
// laneGateDeg of where the lane's usable beam pointed when it arrived.
func (e *engine) onLaneBeam(lane *radarLane, f *burst.FiredBurst) bool {
	position := e.positions.SnapshotAt(f.ICAO, rcclock.Now())
	if !position.Present || !position.Fresh {
		return false
	}
	bearing := bearingDeg(lane.origin.Lat, lane.origin.Lon, position.Lat, position.Lon)
	return beamOffDeg(lane.state, bearing, f.CentroidUS) <= laneGateDeg
}

// nearestLane is the lane of the radar nearest in period to periodS, within 1 %.
func nearestLane(lanes []*radarLane, periodS float64) *radarLane {
	var chosen *radarLane
	nearest := 0.01
	for _, lane := range lanes {
		if off := math.Abs(lane.radar.periodS/periodS - 1); off <= nearest {
			chosen, nearest = lane, off
		}
	}
	return chosen
}

// analyseEqualLanes is analyseAllIIDs for the lanes: it updates each one's
// rotation model and reference aircraft, sends each radar's sync as
// RADAR_SYNC, and logs every lane, and each code's own sync beside them, once a
// minute.
func (e *engine) analyseEqualLanes(now time.Time) {
	e.burstMu.Lock()
	for iidNum := range e.equalLanes {
		if _, listed := e.radarLists[iidNum]; !listed {
			e.reconcileEqualLanes(iidNum)
		}
	}
	e.samplePeriods(now)
	logNow := now.Sub(e.equalLogged) >= laneLogInterval
	if logNow {
		e.equalLogged = now
	}
	type laneCounts struct {
		sorted, sole, offBeam, unlocated uint64
		scores                           *periodScores
		disciplined                      *disciplinedScores
	}
	var lanes []*radarLane
	counts := map[*radarLane]laneCounts{}
	var codes map[uint8]*iid.IIDState
	if logNow {
		codes = map[uint8]*iid.IIDState{}
		e.mapMu.RLock()
		for iidNum := range e.equalLanes {
			codes[iidNum] = e.states[iidNum]
		}
		e.mapMu.RUnlock()
	}
	for _, list := range e.equalLanes {
		for _, lane := range list {
			lanes = append(lanes, lane)
			c := e.equalCounts[lane]
			entry := laneCounts{sorted: c.sorted, sole: c.sole, offBeam: c.offBeam, unlocated: c.unlocated}
			if logNow {
				entry.scores = c.smoothing.take()
				entry.disciplined = c.disciplined.take()
			}
			counts[lane] = entry
		}
	}
	e.burstMu.Unlock()

	for _, lane := range lanes {
		s := lane.state
		records := s.TakeIfDirty()
		s.ExpireVerifiedPhase(float64(now.UnixNano()) / 1e9)
		if records != nil {
			s.ApplyRotation(iid.AnalyseBurstRecords(records))
			s.RefreshReference(records, records[len(records)-1].CentroidUS, e.positions)
		}
		c := counts[lane]
		msg := radarSync(s, lane.radar.id, now)
		// RADAR_SYNC has two counts: bursts placed (by pattern, as the code's
		// only lane, or by phase) and bursts given while not usable.
		msg.Gated, msg.Seeded = c.sorted+c.sole+lane.gated, lane.seeded
		e.writer.SendRadarSync(msg)
		if logNow {
			record := laneSync(s, lane.iid, lane.radar.id, lane.radar.periodS, lane.bursts, lane.frames)
			record.Kind = "equal_lane"
			record.Timing = lane.radar.timing
			record.Gated, record.Seeded = lane.gated, lane.seeded
			record.Sorted, record.Sole, record.OffBeam = counts[lane].sorted, counts[lane].sole, counts[lane].offBeam
			record.Unlocated = counts[lane].unlocated
			record.Periods = counts[lane].scores
			record.Disciplined = counts[lane].disciplined
			e.logLane(now, record)
		}
	}
	// The code's own sync beside its lanes, for comparison while it runs.
	for iidNum, s := range codes {
		if s != nil {
			e.logLane(now, laneSync(s, iidNum, 0, 0, 0, 0))
		}
	}
}

// whose is the period of the radar whose pulse pattern a burst on a code
// matches, or 0 if none does or the code's patterns cannot be told apart.
// Unlike judgeRadar it does not need the code's own period.
func (b *burstSorter) whose(iid uint8, gapsUS []float64) float64 {
	if b == nil || len(gapsUS) == 0 {
		return 0
	}
	b.mu.RLock()
	radars := b.radars[iid]
	b.mu.RUnlock()
	if len(radars) == 0 {
		return 0
	}
	var buffer [spacingMaxRadars]*spacing.Pattern
	patterns := buffer[:0]
	for _, radar := range radars {
		patterns = append(patterns, radar.pattern)
	}
	if match := spacing.Sort(spacing.NewGaps(gapsUS), patterns); match >= 0 {
		return radars[match].period
	}
	return 0
}
