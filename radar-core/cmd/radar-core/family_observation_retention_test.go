package main

import (
	"math"
	"testing"
	"time"

	rcclock "github.com/caiusseverus/adsb-dashboard/radar-core/clock"
	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

const familyReviewWall = 1800000000

func TestFamilyCoherentBracketSurvivesSourceSwitch(t *testing.T) {
	s := newFamilyShadow("", "1", nil)
	s.clock = &protocol.ClockGeneration{Source: "test", Epoch: 1}
	set := func(n uint64, lat float64) {
		e, ticks := uint64(1), n*12000000
		p := &protocol.PositionProvenance{Source: "beast_adsb", TimeBasis: "native_beast", Clock: "test", Epoch: &e, Ticks: &ticks}
		s.observeFamilyFix(1, famFix{ts: familyReviewWall + float64(n), lat: lat, provenance: p}, familyReviewWall+float64(n), 0)
	}
	set(10, 51)
	s.observeBurstOnClock(7, 1, 11e6, 11e6, time.Unix(familyReviewWall+11, 0), nil, s.clock, 0)
	set(12, 53)
	a, _, _, _ := s.snapshot(7, [2]float64{})
	if len(a) != 1 || a[0].Lat != 52 {
		t.Fatalf("bad control: %+v", a)
	}
	p := &protocol.PositionProvenance{Source: "readsb_adsb", TimeBasis: "seen_pos_estimate"}
	s.observeFamilyFix(1, famFix{ts: familyReviewWall + 13, lat: 30, provenance: p}, familyReviewWall+13, 0)
	a, _, _, _ = s.snapshot(7, [2]float64{})
	if len(a) != 1 || a[0].Lat != 52 {
		t.Fatalf("coherent earlier bracket lost after switch: %+v", a)
	}
}
func TestFamilyQuietTaggedFallbackSettlesBeforePrune(t *testing.T) {
	s := newFamilyShadow("", "1", nil)
	s.clock = &protocol.ClockGeneration{Source: "test", Epoch: 1}
	p := &protocol.PositionProvenance{Source: "readsb_adsb", TimeBasis: "seen_pos_estimate"}
	s.observeFamilyFix(1, famFix{ts: familyReviewWall + 10, lat: 51, provenance: p}, familyReviewWall+10, 0)
	s.observeBurstOnClock(7, 1, 11e6, 11e6, time.Unix(familyReviewWall+11, 0), nil, s.clock, 0)
	s.observeFamilyFix(1, famFix{ts: familyReviewWall + 12, lat: 53, provenance: p}, familyReviewWall+12, 0)
	a, _, _, _ := s.snapshot(7, [2]float64{})
	if len(a) != 1 || a[0].Lat != 52 {
		t.Fatalf("bad control: %+v", a)
	}
	s.observeFamilyFix(2, famFix{ts: familyReviewWall + 400, lat: 51, provenance: p}, familyReviewWall+400, 0)
	a, _, _, _ = s.snapshot(7, [2]float64{})
	if len(a) != 1 || a[0].Lat != 52 {
		t.Fatalf("quiet tagged fallback position lost on history prune: %+v", a)
	}
}
func TestFamilyPreStepPartialDoesNotEnterNewWallMapping(t *testing.T) {
	clock := rcclock.NewManual(time.Unix(familyReviewWall+100, 0))
	defer rcclock.Set(clock)()
	e := newEngine()
	defer e.writer.Close()
	event := func(icao uint32, ticks uint64) {
		msg := taggedReply("test", 1, ticks, 7)
		msg.ICAO = icao
		e.burstMu.Lock()
		e.onRadarEventLocked(msg, clock.Now())
		e.burstMu.Unlock()
	}
	event(125, 1200000000) // all replies received before the host steps
	clock.Advance(100 * time.Millisecond)
	event(125, 1201200000)
	// Another source's first new-wall fix detects the backward step before the
	// stale Beast receive buffer is drained (the receiver timeline is continuous).
	clock.Advance(-90100 * time.Millisecond) // wall now = 1800000010
	fix := func(rev uint64, lat float64) {
		ts := float64(clock.Now().UnixNano()) / 1e9
		e.onPositionUpdate(&protocol.PositionUpdate{ICAO: 125, Lat: lat, Lon: 0, TS: ts, Provenance: &protocol.PositionProvenance{
			Version: 1, Revision: rev, Source: "readsb_adsb", TimeBasis: "seen_pos_estimate", ExpiresAt: ts + 15,
		}})
	}
	fix(1, 51)
	clock.Advance(2 * time.Second)
	event(126, 1206000000) // closes pre-step burst, after ~seconds of delivery lag
	clock.Advance(time.Second)
	fix(2, 54)
	obs, _, total, _ := e.siteFamilies.snapshot(7, [2]float64{})
	if total != 1 {
		t.Fatalf("expected one old closure, got %d", total)
	}
	if len(obs) != 0 {
		t.Fatalf("old partial was reclassified into new wall revision: %+v", obs)
	}
}

func TestFamilyNativeCohortDoesNotRepeatPhysicalTicksAfterFallback(t *testing.T) {
	s := newFamilyShadow("", "1", nil)
	s.clock = &protocol.ClockGeneration{Source: "test", Epoch: 1}
	native := func(sec uint64, lat float64) {
		epoch, ticks := uint64(1), sec*12000000
		p := &protocol.PositionProvenance{Source: "beast_adsb", TimeBasis: "native_beast", Clock: "test", Epoch: &epoch, Ticks: &ticks}
		s.observeFamilyFix(1, famFix{ts: familyReviewWall + float64(sec), lat: lat, provenance: p}, familyReviewWall+float64(sec), 0)
	}
	native(10, 51)
	native(12, 53)
	s.observeBurstOnClock(7, 1, 11.5e6, 11.5e6, time.Unix(familyReviewWall+11, 500e6), nil, s.clock, 0)
	wall := &protocol.PositionProvenance{Source: "readsb_adsb", TimeBasis: "seen_pos_estimate"}
	s.observeFamilyFix(1, famFix{ts: familyReviewWall + 13, lat: 71, provenance: wall}, familyReviewWall+13, 0)
	native(11, 70) // delayed native data following the wall-only source
	native(12, 73) // re-dating the last native fix after the source changed
	native(14, 55)
	obs, _, _, _ := s.snapshot(7, [2]float64{})
	if n := len(s.fixes[1]); n != 4 || len(obs) != 1 || obs[0].Lat != 52.5 {
		t.Fatalf("an overlapping native run was accepted or collapsed: fixes=%d observations=%+v", n, obs)
	}
}

func TestFamilyNativeRetentionAndQuietReadinessDoNotUseWallAge(t *testing.T) {
	s := newFamilyShadow("", "1", nil)
	s.clock = &protocol.ClockGeneration{Source: "test", Epoch: 1}
	receipt := time.Now()
	for i := range famMinBursts {
		// Nine minutes of usable receiver observations; at normal speed,
		// opening the search after another minute idle preserves pacing.
		offset := 540 * float64(i) / float64(famMinBursts-1)
		at := (100 + offset) * 1e6
		s.observeBurstOnClock(7, 1, at, at, receipt.Add(time.Duration(offset)*time.Second), nil, s.clock, 0)
	}
	st := s.iids[7]
	if st.ready(receipt.Add(540*time.Second)) || !st.ready(receipt.Add(605*time.Second)) ||
		st.ready(time.Unix(receipt.Unix()+86400, 0)) {
		t.Fatal("readiness depends on an unsupported wall alignment")
	}
	// A receiver observation far later must expire older bursts even
	// when the host wall has stepped backwards since the earlier ones.
	later := (640 + famQuietRingAge.Seconds() + 1) * 1e6
	s.observeBurstOnClock(7, 1, later, later, receipt.Add(-24*time.Hour), nil, s.clock, 1)
	st.trim()
	if len(st.bursts) != 1 || st.bursts[0].centroidUS != later || st.oldestS != later/1e6 {
		t.Fatal("retention used receipt wall instead of native evidence")
	}
}

func TestFamilyWallFallbackRevisionUsesElapsedNotReceiverLag(t *testing.T) {
	var wall familyWallClock
	start := time.Unix(familyReviewWall, 0)
	wall.advance(start, 2, 2)
	if wall.revision != 0 {
		t.Fatal("ordinary local elapsed must not retire a mapping")
	}
	now := start.Add(122 * time.Second)
	wall.advance(now, 120, .1)
	if wall.revision != 1 || wall.floorS != familyWallSeconds(now) || wall.elapsedS != 2.1 {
		t.Fatalf("forward wall step not isolated: %+v", wall)
	}
	now = now.Add(-120 * time.Second)
	wall.advance(now, -120, .1)
	if wall.revision != 2 || wall.floorS != familyWallSeconds(now) {
		t.Fatalf("backward wall step not isolated: %+v", wall)
	}
}

func TestFamilyCompactBurstPreservesWallKeyAndSettledPosition(t *testing.T) {
	s := newFamilyShadow("", "1", nil)
	// An ordinary key with its high bit set must retain all of its bits.
	const revision uint64 = 1<<63 | 97
	p := &protocol.PositionProvenance{Source: "readsb_adsb", TimeBasis: "seen_pos_estimate"}
	t0 := float64(familyReviewWall)
	s.observeFamilyFix(1, famFix{ts: t0 + 10, lat: -12.3456789, lon: -72, provenance: p, wallRevision: revision}, t0+10, revision)
	s.observeFamilyFix(1, famFix{ts: t0 + 12, lat: -15, lon: -70, provenance: p, wallRevision: revision}, t0+12, revision)
	s.observeFamilyFix(2, famFix{ts: t0 + 10, lat: 51, lon: 1, provenance: p, wallRevision: unavailableFamilyWallRevision}, t0+10, unavailableFamilyWallRevision)
	s.observeFamilyFix(2, famFix{ts: t0 + 12, lat: 53, lon: 2, provenance: p, wallRevision: unavailableFamilyWallRevision}, t0+12, unavailableFamilyWallRevision)
	// Same wall time for all three; only the exact key can match.
	arrival := time.Unix(familyReviewWall+11, 0)
	for i, key := range []uint64{revision & ((1 << 63) - 1), revision, unavailableFamilyWallRevision} {
		centroid := float64(i+1) * 1e6
		icao := uint32(1)
		if key == unavailableFamilyWallRevision {
			icao = 2 // even equal unavailable keys cannot establish a bracket
		}
		s.observeBurstOnClock(7, icao, centroid, centroid, arrival, nil, nil, key)
	}
	obs, _, total, _ := s.snapshot(7, [2]float64{})
	if total != 3 || len(obs) != 1 || obs[0].T != 2 {
		t.Fatalf("wall revision was truncated or sentinel matched: total=%d observations=%+v", total, obs)
	}
	wantLat, wantLon := float32(obs[0].Lat), float32(obs[0].Lon)
	state := s.iids[7]
	state.settle(s.fixes, 0, t0+30, familyFixExpiry{wallDue: true, wallRevision: unavailableFamilyWallRevision})
	if len(state.bursts) != 1 || !state.bursts[0].placed() {
		t.Fatalf("compact settlement should keep only the placed burst: %+v", state.bursts)
	}
	// Change both the available wall mapping and its coordinates. A placed
	// burst no longer uses either; both negative float32 values round-trip.
	s.fixes[1] = []famFix{{ts: t0 + 10, lat: 51, lon: 1}, {ts: t0 + 12, lat: 53, lon: 2}}
	obs, _, _, _ = s.snapshot(7, [2]float64{})
	if len(obs) != 1 || math.Float32bits(float32(obs[0].Lat)) != math.Float32bits(wantLat) ||
		math.Float32bits(float32(obs[0].Lon)) != math.Float32bits(wantLon) {
		t.Fatalf("settled placement changed or lost coordinate bits: %+v", obs)
	}
}

func TestFamilyWallRevisionNeverWrapsToAnEarlierMapping(t *testing.T) {
	c := familyWallClock{revision: unavailableFamilyWallRevision - 1}
	start := time.Unix(familyReviewWall, 0)
	c.advance(start, 121, 1)
	c.advance(start.Add(time.Second), -119, 1)
	if c.revision != unavailableFamilyWallRevision {
		t.Fatalf("fallback resumed with reused key %d after saturation", c.revision)
	}
}
