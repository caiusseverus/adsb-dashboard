package main

import (
	"testing"

	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

// Full engine test for issue #5. Put the readsb run before both native
// endpoints in *receipt* order so this is not a cross-cohort interpolation.
// The second native fix is measured at receiver second 12 but delivered
// after the host wall step, when the first snapshot had only a wall bracket.
func TestFamilyDelayedNativeCanReplaceWallFallbackAcrossStep(t *testing.T) {
	f := newFamilyDomainFixture(t, true)
	target := domainTestAircraft
	f.event(31, target, 9)
	f.fix(target, 10, 50.0, -1.9, "seen_pos_estimate")
	f.closeBurst(target, 11)
	f.fix(target, 12, 50.02, -1.86, "seen_pos_estimate")

	deliverNative := func(measured, delivered, lat, lon float64) {
		f.setTime(delivered)
		f.rev++
		epoch, ticks := f.epoch, uint64(measured*12e6)
		stableWall := float64(domainTestWall) + measured
		liveWall := stableWall + f.stepS
		f.e.onPositionUpdate(&protocol.PositionUpdate{
			ICAO: target, TS: liveWall, Lat: lat, Lon: lon,
			Provenance: &protocol.PositionProvenance{
				Version: 1, Revision: f.rev, Source: "beast_adsb", TimeBasis: "native_beast",
				Clock: domainTestClock, Epoch: &epoch, Ticks: &ticks, ExpiresAt: liveWall + 15,
				FamilyWallTS: &stableWall,
			},
		})
	}
	deliverNative(10, 13, 50.1, -1.7)
	old := f.snapshot()
	if len(old.bursts) != 1 {
		t.Fatalf("expected one fresh pre-step burst: %+v", old.bursts)
	}
	obs, _, _, _ := old.resolve()
	checkSingleDomainObservation(t, "pre-step wall fallback", obs, 11, 50.01, -1.88)

	// The first post-step update is on a different address; it advances
	// the wall revision and runs a sweep without disrupting target fix runs.
	f.stepS = -120
	f.fix(target+20, 14, 51.50, -2, "seen_pos_estimate")
	if f.e.familyWall.revision != 1 || f.e.clockGeneration.Epoch != f.epoch {
		t.Fatalf("fixture must change only the host wall domain: wall=%+v clock=%+v", f.e.familyWall, f.e.clockGeneration)
	}
	during := f.snapshot()
	if len(during.bursts) != 1 || during.bursts[0].placed() {
		t.Fatalf("a wall cutover alone must not settle the fresh fallback: %+v", during.bursts)
	}
	obs, _, _, _ = during.resolve()
	checkSingleDomainObservation(t, "fallback remains available during native grace", obs, 11, 50.01, -1.88)
	deliverNative(12, 15, 50.12, -1.66)

	after := f.snapshot()
	obs, _, _, _ = after.resolve()
	checkSingleDomainObservation(t, "delayed same-epoch native endpoint after host wall step", obs, 11, 50.11, -1.68)

	// Advancing the native watermark far enough settles the same burst,
	// then evicts its original raw history. No wall revival can repair it.
	f.fix(target+20, 85, 51.50, -2, "native_beast")
	f.fix(target+20, 500, 51.50, -2, "native_beast")
	final := f.snapshot()
	if len(final.bursts) != 1 || len(f.e.siteFamilies.fixes[target]) != 0 {
		t.Fatalf("fixture never reached final settlement and raw eviction: %+v", final.bursts)
	}
	obs, _, _, _ = final.resolve()
	checkSingleDomainObservation(t, "settled and raw history evicted", obs, 11, 50.11, -1.68)
}

// A deliberately quiet receiver has no native evidence watermark to
// advance. It must retain its coherent old-wall fallback when that raw
// bracket really does expire, and must not borrow crossing new-wall fixes
// at numerically identical timestamps after the backwards step.
func TestFamilyOldWallOnlyGracePreservesQuietFallbackAtPrune(t *testing.T) {
	f := newFamilyDomainFixture(t, true)
	target := domainTestAircraft
	f.event(31, target, 9)
	f.fix(target, 10, 50, -1.9, "seen_pos_estimate")
	f.closeBurst(target, 11)
	f.fix(target, 12, 50.02, -1.86, "seen_pos_estimate")
	f.stepS = -120
	f.fix(target+20, 14, 51.50, -2, "seen_pos_estimate")
	if f.e.familyWall.revision != 1 {
		t.Fatal("fixture did not retire the original wall mapping")
	}
	f.fix(target, 130, 60, 1.1, "seen_pos_estimate")
	f.fix(target, 132, 60.02, 1.14, "seen_pos_estimate")
	obs, _, _, _ := f.snapshot().resolve()
	checkSingleDomainObservation(t, "new revision with numerically identical wall bracket", obs, 11, 50.01, -1.88)

	// No further radar events or native positions. Use actual wall fixes on
	// a different address to sweep and strictly expire the old raw bracket.
	f.fix(target+20, 530, 51.5, -2, "seen_pos_estimate")
	final := f.snapshot()
	if len(f.e.siteFamilies.fixes[target]) != 0 || len(final.bursts) != 1 {
		t.Fatalf("quiet fallback vanished when the raw fix history expired: %+v", final.bursts)
	}
	obs, _, total, _ := final.resolve()
	if total != 1 {
		t.Fatalf("expected exactly the original burst, retained=%d", total)
	}
	checkSingleDomainObservation(t, "quiet old-wall fallback after pruning raw fixes", obs, 11, 50.01, -1.88)
}
