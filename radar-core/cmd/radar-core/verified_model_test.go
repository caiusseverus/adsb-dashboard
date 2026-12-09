package main

import (
	"testing"

	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

func TestVerifiedModelRestoreSeparatesRateSiteAndPhase(t *testing.T) {
	const iidNum uint8 = 61
	const base, rate, lat, lon = 3.976532217, 3.999143781, 50.50611587, -2.52331028
	payload := map[string]interface{}{
		"base_period_s": base, "verified_period_s": rate,
		"lat": lat, "lon": lon, "cep_m": 133.7, "site_inliers": 18, "site_verified_at": 100.0,
	}
	restart := func() *engine {
		e := newEngine()
		t.Cleanup(e.writer.Close)
		raw, err := protocol.Encode(&protocol.ConfigUpdate{
			MsgType: protocol.MsgConfigUpdate, Key: "IID_VERIFIED_MODEL:61", Value: payload,
		})
		if err != nil {
			t.Fatal(err)
		}
		msg, err := protocol.Decode(raw)
		if err != nil {
			t.Fatal(err)
		}
		e.onConfigUpdate(msg.(*protocol.ConfigUpdate))
		return e
	}
	for range 2 {
		e := restart()
		state := e.states[iidNum]
		snapshot := state.DebugStateSnapshot()
		period := state.FrameStateSnapshot(1)
		if !period.HasPeriod || period.PeriodS != rate || snapshot.SyncPresent {
			t.Fatalf("restart did not restore rate independently of phase: %+v", period)
		}
		op := buildOperationalIIDState(iidNum, 1, 1000, &snapshot, goReadinessFields{State: "unavailable"}, true)
		if op.PeriodAuthority != "go_refined" || op.PhaseAuthority != "unavailable" || op.PhaseTimingUsable {
			t.Fatalf("restart published incorrect authority: %+v", op)
		}
		gotLat, gotLon, generation := e.fmState.BeamOrigin(iidNum, 10000)
		if generation == 0 || gotLat != lat || gotLon != lon {
			t.Fatalf("verified site did not survive the quiet interval: %v %v %v", gotLat, gotLon, generation)
		}
		site := e.fmState.Snapshot(iidNum)
		if !site.Valid || site.LastValidAt != 100 || site.CentroidInliers != 18 {
			t.Fatalf("verified site provenance missing after restart: %+v", site)
		}

		e.onConfigUpdate(&protocol.ConfigUpdate{Key: "IID_VERIFIED_MODEL:61", Value: map[string]interface{}{
			"base_period_s": base, "verified_period_s": base, "lat": 52.0, "lon": 0.0,
			"cep_m": 100.0, "site_verified_at": 110.0,
		}})
		if got := state.FrameStateSnapshot(1); got.PeriodS != rate {
			t.Fatal("reconnect replaced a running worker's verified rate")
		}
		if gotLat, _, _ := e.fmState.BeamOrigin(iidNum, 10000); gotLat != lat {
			t.Fatal("reconnect replaced a running worker's verified site")
		}
		e.onConfigUpdate(&protocol.ConfigUpdate{Key: "IID_BASE_PERIOD_S:61", Value: rate})
		if gotLat, _, _ := e.fmState.BeamOrigin(iidNum, 10000); gotLat != lat {
			t.Fatal("same-family reseed discarded the verified site")
		}
		if e.states[iidNum].DebugStateSnapshot().OperationalPeriodSource != "go_refined_retained" {
			t.Fatal("same-family reseed discarded the verified rate")
		}
		e.onConfigUpdate(&protocol.ConfigUpdate{Key: "IID_BASE_PERIOD_S:61", Value: 4.2})
		if e.fmState.Snapshot(iidNum) != nil || state.FrameStateSnapshot(1).PeriodS != 4.2 {
			t.Fatal("incompatible family inherited the verified model")
		}
		e.onConfigUpdate(&protocol.ConfigUpdate{Key: "IID_VERIFIED_MODEL:61", Value: payload})
		if e.fmState.Snapshot(iidNum) != nil || state.FrameStateSnapshot(1).PeriodS != 4.2 {
			t.Fatal("reconnect restored an incompatible model")
		}
		e.onResetIID(&protocol.ResetIID{IID: iidNum})
		if e.fmState.Snapshot(iidNum) != nil || state.FrameStateSnapshot(1).HasPeriod {
			t.Fatal("explicit reset retained learned data")
		}
	}
}
