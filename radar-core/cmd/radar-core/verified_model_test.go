package main

import (
	"testing"

	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

func TestVerifiedModelRestoreSeparatesRateAndPhase(t *testing.T) {
	const iidNum uint8 = 61
	const base, rate = 3.976532217, 3.999143781
	payload := map[string]interface{}{
		"base_period_s": base, "verified_period_s": rate,
		"lat": 50.50611587, "lon": -2.52331028, "cep_m": 133.7, "site_inliers": 18, "site_verified_at": 100.0,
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
		if origin := e.beamOrigin(state, 10000); origin.Generation != 0 {
			t.Fatalf("a saved solver site became a beam origin: %+v", origin)
		}

		e.onConfigUpdate(&protocol.ConfigUpdate{Key: "IID_VERIFIED_MODEL:61", Value: map[string]interface{}{
			"base_period_s": base, "verified_period_s": base,
		}})
		if got := state.FrameStateSnapshot(1); got.PeriodS != rate {
			t.Fatal("reconnect replaced a running worker's verified rate")
		}
		e.onConfigUpdate(&protocol.ConfigUpdate{Key: "IID_BASE_PERIOD_S:61", Value: rate})
		if e.states[iidNum].DebugStateSnapshot().OperationalPeriodSource != "go_refined_retained" {
			t.Fatal("same-family reseed discarded the verified rate")
		}
		e.onConfigUpdate(&protocol.ConfigUpdate{Key: "IID_BASE_PERIOD_S:61", Value: 4.2})
		if state.FrameStateSnapshot(1).PeriodS != 4.2 {
			t.Fatal("incompatible family inherited the verified model")
		}
		e.onConfigUpdate(&protocol.ConfigUpdate{Key: "IID_VERIFIED_MODEL:61", Value: payload})
		if state.FrameStateSnapshot(1).PeriodS != 4.2 {
			t.Fatal("reconnect restored an incompatible model")
		}
		e.onResetIID(&protocol.ResetIID{IID: iidNum})
		if state.FrameStateSnapshot(1).HasPeriod {
			t.Fatal("explicit reset retained learned data")
		}
	}
}
