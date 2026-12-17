package main

import (
	"bytes"
	"testing"

	rcconfig "github.com/caiusseverus/adsb-dashboard/radar-core/config"
	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

func TestFrameCompletionCountDoesNotDependOnDiagnosticOutput(t *testing.T) {
	cfg := *rcconfig.Defaults()
	cfg.FrameReadyOutputEnabled = false
	t.Cleanup(rcconfig.SetForTest(&cfg))
	e := newEngine()
	t.Cleanup(e.writer.Close)
	wire := &captureConn{}
	e.writer.SetConn(wire)
	sendConfig(t, e, "IID_RADARS:7", map[string]interface{}{"radars": []interface{}{
		map[string]interface{}{"id": 71, "period_s": 4, "lat": 50, "lon": 10},
	}})
	lane := e.equalLanes[7][0]
	check := func(want uint64) {
		t.Helper()
		health := e.buildHealth()
		full := e.buildFullSnapshotPayload("all")
		if lane.frames != want || health.FramesEmitted != want || full["frames_emitted"] != want {
			t.Fatalf("lane=%d HEALTH.fe=%d full.frames_emitted=%v, want %d",
				lane.frames, health.FramesEmitted, full["frames_emitted"], want)
		}
	}
	complete := func(index uint32) {
		e.burstMu.Lock()
		defer e.burstMu.Unlock()
		lane.acc.OnFrameEmitted(&protocol.FrameReady{MsgType: protocol.MsgFrameReady, IID: 7, FrameIndex: index})
	}
	complete(1)
	check(1)
	sendConfig(t, e, "FRAME_READY_OUTPUT_ENABLED", true)
	complete(2)
	check(2)
	waitForCompleteFrames(t, wire, 1)
	buf := bytes.NewReader(wire.Bytes())
	payload, err := protocol.ReadFrame(buf)
	if err != nil {
		t.Fatal(err)
	}
	message, err := protocol.Decode(payload)
	if err != nil {
		t.Fatal(err)
	}
	got, ok := message.(*protocol.FrameReady)
	if !ok || got.FrameIndex != 2 || got.RadarID != 71 || buf.Len() != 0 {
		t.Fatalf("only the enabled diagnostic frame should be on the wire: %+v", message)
	}
}
