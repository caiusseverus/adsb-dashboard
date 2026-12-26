package main

import (
	"fmt"
	"math"
	"testing"
	"time"

	rcclock "github.com/caiusseverus/adsb-dashboard/radar-core/clock"
	rcconfig "github.com/caiusseverus/adsb-dashboard/radar-core/config"
	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
	"github.com/caiusseverus/adsb-dashboard/radar-core/sitefit"
)

const domainTestWall = 1_800_010_000
const domainTestIID uint8 = 7
const domainTestAircraft uint32 = 0xA1D0A1
const domainTestClock = "synthetic-civilian-clock"

type familyDomainFixture struct {
	e      *engine
	wall   *rcclock.Manual
	stepS  float64
	epoch  uint64
	rev    uint64
	tagged bool
}

func newFamilyDomainFixture(t *testing.T, tagged bool) *familyDomainFixture {
	t.Helper()
	t.Setenv("RADAR_CORE_SITE_FIT_FAMILIES", "1")
	t.Setenv("RADAR_CORE_SITE_FIT_PATH", "")
	t.Setenv("RADAR_CORE_SITE_FIT_FAR", "0")
	t.Cleanup(rcconfig.SetForTest(rcconfig.Defaults()))
	f := &familyDomainFixture{
		e: newEngine(), wall: rcclock.NewManual(time.Unix(domainTestWall, 0)),
		epoch: 1, tagged: tagged,
	}
	t.Cleanup(rcclock.Set(f.wall))
	t.Cleanup(f.e.writer.Close)
	return f
}

func (f *familyDomainFixture) setTime(nativeS float64) {
	wall := time.Unix(domainTestWall, 0).Add(time.Duration(math.Round((nativeS + f.stepS) * 1e9)))
	f.wall.Advance(wall.Sub(f.wall.Now()))
}

func (f *familyDomainFixture) event(iid uint8, addr uint32, nativeS float64) {
	f.setTime(nativeS)
	ticks := uint64(math.Round(nativeS * 12e6))
	msg := &protocol.RadarEvent{MsgType: protocol.MsgRadarEvent, IID: iid, ICAO: addr, ArrivalUS: float64(ticks) / 12}
	if f.tagged {
		msg.Clock = &protocol.ReceiverClock{Version: 1, Source: domainTestClock, Epoch: f.epoch, Raw: ticks, Ticks: ticks}
	}
	f.e.burstMu.Lock()
	f.e.onRadarEventLocked(msg, f.wall.Now())
	f.e.burstMu.Unlock()
}

func (f *familyDomainFixture) closeBurst(addr uint32, centerS float64) {
	// A different aircraft's reply closes this burst through the real builder.
	f.event(domainTestIID, addr, centerS-0.000080)
	f.event(domainTestIID, addr, centerS+0.000080)
	f.event(domainTestIID, addr+1, centerS+0.3)
}

func (f *familyDomainFixture) fix(addr uint32, nativeS, lat, lon float64, basis string) {
	f.setTime(nativeS)
	msg := &protocol.PositionUpdate{
		MsgType: protocol.MsgPositionUpdate, ICAO: addr, Lat: lat, Lon: lon,
		TS: float64(domainTestWall) + nativeS + f.stepS,
	}
	if basis != "" {
		f.rev++
		m := &protocol.PositionProvenance{
			Version: 1, Revision: f.rev, Source: "beast_adsb", TimeBasis: basis, ExpiresAt: msg.TS + 15,
		}
		switch basis {
		case "native_beast":
			ticks, epoch, history := uint64(math.Round(nativeS*12e6)), f.epoch, float64(domainTestWall)+nativeS
			m.Clock, m.Epoch, m.Ticks, m.FamilyWallTS = domainTestClock, &epoch, &ticks, &history
		case "seen_pos_estimate":
			m.Source = "readsb_adsb"
		}
		msg.Provenance = m
	}
	f.e.onPositionUpdate(msg)
}

func (f *familyDomainFixture) snapshot() familySnapshot {
	s := f.e.siteFamilies
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.captureSnapshotLocked(domainTestIID, [2]float64{49, -2})
}

func checkSingleDomainObservation(t *testing.T, phase string, obs []sitefit.Obs, when, lat, lon float64) {
	t.Helper()
	if len(obs) != 1 {
		t.Errorf("%s: got %d positioned observations; want 1: %+v", phase, len(obs), obs)
		return
	}
	got := obs[0]
	if got.ICAO != domainTestAircraft || math.Abs(got.T-when) > 1e-8 ||
		math.Abs(got.Lat-lat) > 1e-5 || math.Abs(got.Lon-lon) > 1e-5 {
		t.Errorf("%s: got ICAO=%06x time=%.6f lat=%.7f lon=%.7f; want %06x, %.6f, %.7f, %.7f",
			phase, got.ICAO, got.T, got.Lat, got.Lon, domainTestAircraft, when, lat, lon)
	}
}

func TestFamilyNativeBracketsSurviveHostWallStepAtEngineClosure(t *testing.T) {
	for _, closure := range []string{"next-event", "idle-expiry"} {
		for _, step := range []float64{0, -120, 120} {
			t.Run(fmt.Sprintf("%s_wall_%+.0fs", closure, step), func(t *testing.T) {
				f := newFamilyDomainFixture(t, true)
				f.event(31, domainTestAircraft, 9)
				// Continuous, independently specified motion. At t=131, the aircraft
				// is at (51.131, -1.738); a -120 s error produces (51.011, -1.978).
				track := func(s float64) { f.fix(domainTestAircraft, s, 51+s*.001, -2+s*.002, "native_beast") }
				track(10)
				track(12)
				track(128)
				track(130)
				f.stepS = step
				if closure == "next-event" {
					f.closeBurst(domainTestAircraft, 131)
				} else {
					f.event(domainTestIID, domainTestAircraft, 131-0.000080)
					f.event(domainTestIID, domainTestAircraft, 131+0.000080)
					f.setTime(131.3 + burstExpiryIdleGrace.Seconds())
					f.e.expireIdleBurstsAt(f.wall.Now())
				}
				track(132)

				before := f.snapshot()
				if len(before.bursts) != 1 || before.bursts[0].placed() || before.bursts[0].replies != 2 {
					t.Fatalf("fixture didn't close one unplaced two-reply burst: %+v", before.bursts)
				}
				obs, _, _, _ := before.resolve()
				checkSingleDomainObservation(t, "unsettled", obs, 131, 51.131, -1.738)

				// A later native fix on another aircraft drives the real periodic
				// settlement/trim. No further observations for the tested aircraft.
				f.fix(domainTestAircraft+20, 192, 51, -2, "native_beast")
				f.fix(domainTestAircraft+20, 500, 51, -2, "native_beast")
				after := f.snapshot()
				if len(after.bursts) != 1 || !after.bursts[0].placed() {
					t.Errorf("settlement did not retain one positioned burst: %+v", after.bursts)
				}
				obs, _, _, _ = after.resolve()
				checkSingleDomainObservation(t, "settled after fix eviction", obs, 131, 51.131, -1.738)
			})
		}
	}
}

func TestFamilyBracketsDoNotMixPositionDomains(t *testing.T) {
	for _, c := range []struct {
		name, before, after string
		tagged, want        bool
	}{
		{"legacy-only", "", "", false, true},
		{"readsb-only", "seen_pos_estimate", "seen_pos_estimate", true, true},
		{"host-receipt-only", "host_receipt", "host_receipt", true, true},
		{"native-to-readsb", "native_beast", "seen_pos_estimate", true, false},
		{"readsb-to-native", "seen_pos_estimate", "native_beast", true, false},
		{"native-to-host", "native_beast", "host_receipt", true, false},
		{"host-to-native", "host_receipt", "native_beast", true, false},
		{"readsb-to-host", "seen_pos_estimate", "host_receipt", true, false},
		{"legacy-to-native", "", "native_beast", true, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newFamilyDomainFixture(t, c.tagged)
			f.event(31, domainTestAircraft, 9)
			f.fix(domainTestAircraft, 10, 51.02, -1.10, c.before)
			f.closeBurst(domainTestAircraft, 11)
			f.fix(domainTestAircraft, 12, 51.04, -1.06, c.after)

			// Take ownership of the detached snapshot before settling/evicting
			// the history; resolve it only afterward.
			before := f.snapshot()
			if len(before.bursts) != 1 {
				t.Fatalf("fixture didn't close one burst: %+v", before.bursts)
			}
			sweepBasis := "native_beast"
			if !c.tagged {
				sweepBasis = ""
			}
			f.fix(domainTestAircraft+20, 75, 51, -2, sweepBasis)
			f.fix(domainTestAircraft+20, 400, 51, -2, sweepBasis)
			after := f.snapshot()
			if c.want && (len(after.bursts) != 1 || !after.bursts[0].placed()) {
				t.Errorf("coherent fallback did not survive settlement: %+v", after.bursts)
			}
			for _, phase := range []struct {
				name string
				snap familySnapshot
			}{{"detached", before}, {"settled", after}} {
				obs, _, _, _ := phase.snap.resolve()
				if c.want {
					checkSingleDomainObservation(t, phase.name, obs, 11, 51.03, -1.08)
				} else if len(obs) != 0 {
					t.Errorf("%s fabricated a cross-domain location: %+v", phase.name, obs)
				}
			}
		})
	}
}

func TestFamilyObservationSourceTransitionRecoversWithCoherentEndpoints(t *testing.T) {
	f := newFamilyDomainFixture(t, true)
	f.event(31, domainTestAircraft, 9)
	f.fix(domainTestAircraft, 10, 50, -2, "native_beast")
	f.closeBurst(domainTestAircraft, 11)
	f.fix(domainTestAircraft, 12, 51.02, -1.10, "seen_pos_estimate")
	f.closeBurst(domainTestAircraft, 13)
	f.fix(domainTestAircraft, 14, 51.04, -1.06, "seen_pos_estimate")
	detached := f.snapshot()

	f.fix(domainTestAircraft+20, 75, 51, -2, "native_beast")
	settled := f.snapshot()
	if len(settled.bursts) != 1 || !settled.bursts[0].placed() {
		t.Errorf("only the coherent new-source burst should survive settlement: %+v", settled.bursts)
	}
	obs, _, _, _ := detached.resolve()
	checkSingleDomainObservation(t, "detached after source change", obs, 13, 51.03, -1.08)
	obs, _, _, _ = settled.resolve()
	checkSingleDomainObservation(t, "settled after source change", obs, 13, 51.03, -1.08)
}

func TestFamilyObservationEpochTransitionRejectsOldBracketAndJob(t *testing.T) {
	f := newFamilyDomainFixture(t, true)
	f.event(31, domainTestAircraft, 9)
	f.fix(domainTestAircraft, 10, 50, -2, "native_beast")
	f.closeBurst(domainTestAircraft, 11)
	f.fix(domainTestAircraft, 12, 50.02, -1.96, "native_beast")
	old := f.snapshot()

	f.epoch = 2
	f.event(31, domainTestAircraft, 13)
	// This new burst has no new-epoch endpoint before it. Old history fits
	// numerically, but must not join the new sample or revive the old job.
	f.closeBurst(domainTestAircraft, 14)
	f.fix(domainTestAircraft, 15, 52, 0, "native_beast")
	f.epoch = 1
	f.fix(domainTestAircraft, 16, 45, -4, "native_beast")
	f.epoch = 2
	f.closeBurst(domainTestAircraft, 17)
	f.fix(domainTestAircraft, 19, 52.04, 0.08, "native_beast")
	f.fix(domainTestAircraft+20, 80, 51, -2, "native_beast")

	obs, _, _, generation := f.snapshot().resolve()
	if generation == old.generation || f.e.siteFamilies.current(familyJob{iid: domainTestIID, generation: old.generation}) {
		t.Error("detached pre-reset generation remained publishable")
	}
	checkSingleDomainObservation(t, "fresh epoch", obs, 17, 52.02, 0.04)
	obs, _, _, _ = old.resolve()
	checkSingleDomainObservation(t, "detached old data remain coherent", obs, 11, 50.01, -1.98)
}
