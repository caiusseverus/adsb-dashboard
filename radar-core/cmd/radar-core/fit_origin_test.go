package main

import (
	"testing"

	"github.com/caiusseverus/adsb-dashboard/radar-core/iid"
	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

// sendConfig passes a value through the wire encoding, as the backend sends it.
func sendConfig(t *testing.T, e *engine, key string, value interface{}) {
	t.Helper()
	raw, err := protocol.Encode(&protocol.ConfigUpdate{MsgType: protocol.MsgConfigUpdate, Key: key, Value: value})
	if err != nil {
		t.Fatal(err)
	}
	msg, err := protocol.Decode(raw)
	if err != nil {
		t.Fatal(err)
	}
	e.onConfigUpdate(msg.(*protocol.ConfigUpdate))
}

func TestFitOriginIsUsedWhileTheBasePeriodAgrees(t *testing.T) {
	e := newEngine()
	t.Cleanup(e.writer.Close)
	const site = 14
	e.fmState.RestoreSite(site, 51.0, 1.0, 300, 100, 10) // the solver's own, wrong, site
	sendConfig(t, e, "IID_BASE_PERIOD_S:14", 4.001)
	s := e.states[site]
	solved := e.beamOrigin(s, 0)
	if solved.Lat != 51.0 || solved.Generation == 0 || solved.Generation&fitOriginGenerationBit != 0 {
		t.Fatalf("without a fit origin the solved site is used: %+v", solved)
	}

	sendConfig(t, e, "IID_FIT_ORIGIN:14", map[string]interface{}{"lat": 51.15, "lon": 3.24, "period_s": 4.003})
	fit := e.beamOrigin(s, 0)
	if fit.Lat != 51.15 || fit.Lon != 3.24 || fit.Generation&fitOriginGenerationBit == 0 {
		t.Fatalf("fit origin not used: %+v", fit)
	}
	if got := s.UseBeamOrigin(fit); got != fit {
		t.Fatalf("beam origin not switched: %+v", got)
	}

	// A small move keeps the generation, so the phase is kept; a large one starts afresh.
	sendConfig(t, e, "IID_FIT_ORIGIN:14", map[string]interface{}{"lat": 51.153, "lon": 3.24, "period_s": 4.003})
	if next := e.beamOrigin(s, 0); next.Generation != fit.Generation || next.Lat != 51.153 {
		t.Fatalf("small move changed generation: %+v", next)
	}
	sendConfig(t, e, "IID_FIT_ORIGIN:14", map[string]interface{}{"lat": 51.3, "lon": 3.24, "period_s": 4.003})
	moved := e.beamOrigin(s, 0)
	if moved.Generation == fit.Generation {
		t.Fatalf("large move kept generation: %+v", moved)
	}

	// Following another radar's period, the IID goes back to its solved site.
	sendConfig(t, e, "IID_BASE_PERIOD_S:14", 4.2)
	if back := e.beamOrigin(s, 0); back.Generation&fitOriginGenerationBit != 0 {
		t.Fatalf("fit origin used for another period: %+v", back)
	}
	sendConfig(t, e, "IID_BASE_PERIOD_S:14", 4.001)
	sendConfig(t, e, "IID_FIT_ORIGIN:14", nil)
	if cleared := e.beamOrigin(s, 0); cleared.Generation&fitOriginGenerationBit != 0 {
		t.Fatalf("cleared fit origin still used: %+v", cleared)
	}
}

func TestBadFitOriginsAreRefused(t *testing.T) {
	e := newEngine()
	t.Cleanup(e.writer.Close)
	for _, value := range []interface{}{
		map[string]interface{}{"lat": 95.0, "lon": 1.0, "period_s": 4.0},
		map[string]interface{}{"lat": 51.0, "lon": 1.0, "period_s": 0.0},
		map[string]interface{}{"lat": 51.0, "lon": 1.0},
		"nonsense",
	} {
		sendConfig(t, e, "IID_FIT_ORIGIN:3", value)
	}
	sendConfig(t, e, "IID_FIT_ORIGIN:300", map[string]interface{}{"lat": 51.0, "lon": 1.0, "period_s": 4.0})
	if len(e.fitOrigins) != 0 {
		t.Fatalf("bad origins accepted: %+v", e.fitOrigins)
	}
	s := iid.NewIIDState(3)
	if got := e.beamOrigin(s, 0); got.Generation != 0 {
		t.Fatalf("unexpected origin: %+v", got)
	}
}

// A code that never locked a rate of its own times frames from its radar's.
func TestACodeFollowingALocatedRadarTakesItsPeriod(t *testing.T) {
	e := newEngine()
	t.Cleanup(e.writer.Close)
	sendConfig(t, e, "IID_BASE_PERIOD_S:18", 5.999)
	s := e.states[18]
	if got := s.FrameStateSnapshot(42).PeriodS; got == 6.0003 {
		t.Fatal("radar period used before a fit origin arrived")
	}
	sendConfig(t, e, "IID_FIT_ORIGIN:18", map[string]interface{}{"lat": 49.31, "lon": 4.05, "period_s": 6.0003})
	e.beamOrigin(s, 0)
	if got := s.FrameStateSnapshot(42).PeriodS; got != 6.0003 {
		t.Fatalf("frame period %v, want the radar's 6.0003", got)
	}
}
