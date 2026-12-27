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
//     In the disciplined mode, a lane whose model still holds its beam
//     (holdsBeam: full fit window, a burst within its gate in the last
//     disciplinedLoseS) though not usable is seeded only with bursts within
//     laneSeedGateDeg of its own predicted beam. Fed every unclaimed burst,
//     such a lane took other radars' bursts until it restarted (replay of
//     cap1-cap4, 21 Dec 2026: 335 of 350 loose restarts ended a spell like
//     that, 61 % of its bursts more than 45 degrees off the beam). With the
//     gate the same replays went from 86.1 to 87.7 % usable and 1282 to 1247
//     restarts. Any other lane is seeded with every burst as before: one
//     still filling its fit window (gating those too nearly doubled the
//     restarts), and one that has lost its beam, which must still restart
//     (gating those left SI-56/50 89.5 % usable -> 68 %).
//
// Each lane's sync goes to the backend as RADAR_SYNC on every analysis. Lanes
// are logged once a minute as kind "equal_lane". Until 15 Dec 2026 the code's
// own sync was logged beside them (kind "lane", radar 0); it ran for IID_STATE
// but decided no radar's bursts, and is gone. As a shadow they ran only with RADAR_CORE_EQUAL_LANES=1;
// they now always run, and that switch is gone.

// equalLaneCounts says how a lane's bursts reached it.
type equalLaneCounts struct {
	sorted      uint64 // by pulse pattern
	sole        uint64 // as the code's only lane
	offBeam     uint64 // not given to the code's only lane: off its usable beam
	unlocated   uint64 // not seeded, nor given to an unusable only lane: no fresh position
	seedOffBeam uint64 // not seeded: off the predicted beam of its running model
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
		} else {
			e.adoptLaneOrigin(lane, radar)
		}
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
			RadarID: lane.radar.id, ResidualDeg: e.laneResidualNow(lane, position, f.CentroidUS), Usable: e.laneUsableNow(lane),
		})
		e.feedLaneBurst(lane, f, activeAircraft)
		e.learnRouted(lane, f, how == "sorted")
	}
	if match, ok := e.sorter.match(iidNum, f.ReplyGapsUS); ok {
		lane, ambiguous := matchingLane(lanes, match)
		if ambiguous {
			return burstRoute{how: "ambiguous"}
		}
		if lane != nil {
			e.equalCounts[lane].sorted++
			e.scorePeriods(lane, f)
			feed(lane, "sorted")
			return route
		}
		return burstRoute{how: "other"} // another radar's, with no lane: none of these
	}
	if len(lanes) == 1 {
		if !located && !e.laneUsableNow(lanes[0]) {
			e.equalCounts[lanes[0]].unlocated++
			return burstRoute{how: "unlocated"}
		}
		if e.laneUsableNow(lanes[0]) && !e.onLaneBeam(lanes[0], f) {
			// Without this, a code's unlisted radars fed its only lane every
			// burst: II-11/70 and SI-59/69 were usable far less often than
			// the old lanes (replay of 12 Dec, II-11/70 16 % against 70 %).
			// They are kept aside, in case it is the beam that is wrong.
			e.equalCounts[lanes[0]].offBeam++
			if m := e.laneModel(lanes[0]); located && e.syncMode == syncDisciplined && m != nil {
				m.otherSpeedsS = lanes[0].radar.otherSpeedsS
				m.strayed(f.CentroidUS/1e6, bearingDeg(lanes[0].origin.Lat, lanes[0].origin.Lon, position.Lat, position.Lon), lanes[0].radar.periodS)
			}
			return burstRoute{how: "off_beam"}
		}
		e.equalCounts[lanes[0]].sole++
		e.scorePeriods(lanes[0], f)
		feed(lanes[0], "sole")
		return route
	}
	var claimed, unsynced []*radarLane
	for _, lane := range lanes {
		if !e.laneUsableNow(lane) {
			unsynced = append(unsynced, lane)
			continue
		}
		if located {
			bearing := bearingDeg(lane.origin.Lat, lane.origin.Lon, position.Lat, position.Lon)
			if e.laneBeamOff(lane, bearing, f.CentroidUS) <= laneGateDeg {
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
			if e.seedOffBeam(lane, position.Lat, position.Lon, f.CentroidUS) {
				e.equalCounts[lane].seedOffBeam++
				continue
			}
			lane.seeded++
			feed(lane, "seeded")
		}
		if route.how == "" {
			return burstRoute{how: "unclaimed"} // off every running beam
		}
	}
	return route
}

// laneSeedGateDeg is how far off a running model's predicted beam a burst may
// be and still seed its lane.
const laneSeedGateDeg = 20.0

// seedOffBeam says whether a burst at lat, lon is too far off a lane's
// predicted beam to seed it. Only a disciplined model that still holds its
// radar's beam (holdsBeam) refuses one; any other lane takes every seeded
// burst, so that a model gone wrong still restarts.
func (e *engine) seedOffBeam(lane *radarLane, lat, lon, arrivalUS float64) bool {
	if e.syncMode != syncDisciplined {
		return false
	}
	m := e.laneModel(lane)
	if m == nil || !m.holdsBeam(arrivalUS/1e6) {
		return false
	}
	return math.Abs(m.beamOff(bearingDeg(lane.origin.Lat, lane.origin.Lon, lat, lon), arrivalUS)) > laneSeedGateDeg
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

// A known track is authoritative, including when it has no lane. A provisional
// pattern can name a lane by period only when there is no plausible rival.
// Keep the period gates in step with RadarTracks._fingerprint_track: any of a
// radar's speeds makes it a candidate, rivals are compared by their listed one.
func matchingLane(lanes []*radarLane, match sorterRadar) (*radarLane, bool) {
	var chosen, rival *radarLane
	err := func(l *radarLane) float64 { return math.Abs(l.radar.periodS - match.period) }
	for _, lane := range lanes {
		if match.track > 0 {
			if lane.radar.id == match.track {
				return lane, false
			}
			continue
		}
		if !lane.radar.turnsAt(match.period) {
			continue
		}
		if chosen == nil || err(lane) < err(chosen) {
			chosen, rival = lane, chosen
		} else if rival == nil || err(lane) < err(rival) {
			rival = lane
		}
	}
	if rival != nil && (math.Abs(rival.radar.periodS/chosen.radar.periodS-1) < 0.005 ||
		err(rival) == err(chosen) || err(rival) < 2*err(chosen)) {
		return nil, true
	}
	return chosen, false
}

// analyseEqualLanes was analyseAllIIDs for the lanes, and since 15 Dec 2026 is
// the only analysis: it updates each lane's rotation model and reference
// aircraft, sends each radar's sync as RADAR_SYNC, and logs every lane once a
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
	// Only IIDState is internally synchronised. Never read the surrounding
	// lane or its counters while the ingestion/configuration lock is released.
	var states []*iid.IIDState
	for _, list := range e.equalLanes {
		for _, lane := range list {
			states = append(states, lane.state)
		}
	}
	e.burstMu.Unlock()
	for _, s := range states {
		records := s.TakeIfDirty()
		s.ExpireVerifiedPhase(float64(now.UnixNano()) / 1e9)
		if records != nil {
			s.ApplyRotation(iid.AnalyseBurstRecords(records))
			s.RefreshReference(records, records[len(records)-1].CentroidUS, e.positions)
		}
		if record := e.publishLane(s, now, logNow); record != nil {
			e.logLane(now, *record)
		}
	}
}

// Capture the current lane and counts together, then enqueue while the
// membership check still holds. Never hold burstMu across analysis or disk IO.
// Reopening the same radar ID creates a new state; an old result cannot publish.
func (e *engine) publishLane(s *iid.IIDState, now time.Time, logNow bool) *laneRecord {
	e.burstMu.Lock()
	defer e.burstMu.Unlock()
	lane := e.laneStates[s]
	if lane == nil {
		return nil
	}
	c := e.equalCounts[lane]
	msg := lane.syncMessage(now)
	e.fromModel(lane, msg)
	msg.Gated, msg.Seeded = c.sorted+c.sole+lane.gated, lane.seeded
	msg.Clock = e.clockGeneration
	e.writer.SendRadarSync(msg)
	if !logNow {
		return nil
	}
	record := laneSync(s, lane.iid, lane.radar.id, lane.radar.periodS, lane.bursts, lane.frames)
	record.Kind = "equal_lane"
	record.Gated, record.Seeded = lane.gated, lane.seeded
	record.Sorted, record.Sole, record.OffBeam = c.sorted, c.sole, c.offBeam
	record.Unlocated, record.SeedOffBeam = c.unlocated, c.seedOffBeam
	record.Periods = c.smoothing.take()
	record.Disciplined = c.disciplined.take()
	if e.syncMode == syncDisciplined {
		record.Mode = e.syncMode.String()
	}
	return &record
}

// match preserves the track ID even when two radars have identical periods.
func (b *burstSorter) match(iid uint8, gapsUS []float64) (sorterRadar, bool) {
	if b == nil || len(gapsUS) == 0 {
		return sorterRadar{}, false
	}
	b.mu.RLock()
	radars := b.radars[iid]
	b.mu.RUnlock()
	if len(radars) == 0 {
		return sorterRadar{}, false
	}
	var buffer [spacingMaxRadars]*spacing.Pattern
	patterns := buffer[:0]
	for _, radar := range radars {
		patterns = append(patterns, radar.pattern)
	}
	if match := spacing.Sort(spacing.NewGaps(gapsUS), patterns); match >= 0 {
		return radars[match], true
	}
	return sorterRadar{}, false
}
