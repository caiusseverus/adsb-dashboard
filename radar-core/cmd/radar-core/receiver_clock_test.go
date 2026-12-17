package main

import (
	"bytes"
	"encoding/hex"
	"math"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

func taggedReply(src string, epoch, ticks uint64, code uint8) *protocol.RadarEvent {
	return &protocol.RadarEvent{MsgType: protocol.MsgRadarEvent, IID: code, ICAO: 125,
		ArrivalUS: float64(ticks) / 12, Clock: &protocol.ReceiverClock{Version: 1, Source: src, Epoch: epoch, Raw: 1 + ticks%(1<<47), Ticks: ticks}}
}

func TestExplicitClockEpochResetsQuietLanesAndSearch(t *testing.T) {
	radars := newSteppedRadar(t, 7, 8)
	e := radars[0].e
	e.onRadarEvent(taggedReply("A", 0, 120000001, 7))
	old := radars[1].lane()
	old.state.AdoptRadarRate(4.0001)
	old.state.AddBurst(125, 1e6, 2, 4)
	counts := e.equalCounts[old]
	counts.disciplined.start(1, 10, 4)
	counts.smoothing.sample(1, 4)
	s := e.siteFamilies
	s.iids[8] = &familyIID{bursts: []famBurst{{centroidUS: 1e6}}}
	job := familyJob{iid: 8, period: 4}
	s.enqueueLocked(job)
	s.last[8] = &lastSearch{}
	// Bridged event time goes FORWARDS across a physical restart.
	e.onRadarEvent(taggedReply("A", 1, 120000002, 7))
	next := radars[1].lane()
	if next == old || e.laneStates[old.state] != nil || next.state.BurstRecordCount() != 0 || next.state.VerifiedRateSnapshot() != 4.0001 ||
		next.radar.id != old.radar.id || e.equalCounts[next].disciplined.on || len(e.equalCounts[next].smoothing.samples) != 0 {
		t.Fatal("old timing survived or stable lane metadata was lost")
	}
	if s.current(job) || len(s.queue) != 0 || len(s.iids[8].bursts) != 0 || s.last[8] != nil || s.status(time.Now()).Clock.Epoch != 1 {
		t.Fatal("search work or status survived the clock reset")
	}
	if e.latestArrivalUS != float64(120000002)/12 {
		t.Fatal("first new event lost")
	}
	for _, stale := range []*protocol.RadarEvent{
		taggedReply("A", 0, 121000000, 9),
		taggedReply("B", 0, 120000003, 9),
		{IID: 9, ArrivalUS: 1e9},
	} {
		e.onRadarEvent(stale)
	}
	if e.builders[9] != nil || e.latestArrivalUS != float64(120000002)/12 {
		t.Fatal("stale, foreign or untagged work accepted")
	}
	e.clockConnected = false // socket reconnect, same process
	e.onRadarEvent(taggedReply("A", 1, 120000003, 7))
	if radars[1].lane() != next {
		t.Fatal("reconnect alone changed clock")
	}
	e.clockConnected = false
	e.onRadarEvent(taggedReply("B", 0, 11, 7))
	if radars[1].lane() == next || e.clockGeneration.Source != "B" || e.latestArrivalUS != float64(11)/12 {
		t.Fatal("new sender could not start from epoch zero")
	}
}

func TestLegacyStepBetweenThresholdsResetsEveryModel(t *testing.T) {
	r := newSteppedRadar(t, 7)[0]
	e := r.e
	e.onRadarEvent(&protocol.RadarEvent{IID: 7, ArrivalUS: 50e6})
	e.equalCounts[r.lane()].disciplined.start(50, 12, 4)
	e.onRadarEvent(&protocol.RadarEvent{IID: 7, ArrivalUS: 10e6})
	if e.equalCounts[r.lane()].disciplined.on {
		t.Fatal("40 second step left stale discipline")
	}
}

func TestExplicitGenerationRejectsContradictoryClock(t *testing.T) {
	r := newSteppedRadar(t, 7)[0]
	e := r.e
	e.onRadarEvent(taggedReply("A", 0, 600000001, 7))
	event := taggedReply("A", 1, 600000002, 7)
	event.ArrivalUS++
	e.onRadarEvent(event)
	event.ArrivalUS--
	event.Clock.Version = 2
	e.onRadarEvent(event)
	e.onRadarEvent(taggedReply("A", 0, 1, 7))
	if e.clockGeneration.Epoch != 0 || e.latestArrivalUS != float64(600000001)/12 {
		t.Fatal("invalid input changed receiver time")
	}
}

// Exactly the packet validated in backend/tests/test_radar_clock_generation.py.
// No socket or live receiver: the real decoder, engine and batched writer run.
func TestPythonEpochBatchThroughWorker(t *testing.T) {
	raw, err := os.ReadFile("../../protocol/testdata/receiver_clock.hex")
	if err != nil {
		t.Fatal(err)
	}
	packet, err := hex.DecodeString(strings.TrimSpace(string(raw)))
	if err != nil {
		t.Fatal(err)
	}
	input, err := protocol.Decode(packet)
	if err != nil {
		t.Fatal(err)
	}
	e := newEngine()
	defer e.writer.Close()
	conn := &captureConn{}
	e.writer.SetConn(conn)
	for i := range input.(*protocol.RadarEventBatch).Events {
		e.onRadarEvent(&input.(*protocol.RadarEventBatch).Events[i])
	}
	waitForCompleteFrames(t, conn, 1)
	payload, err := protocol.ReadFrame(bytes.NewReader(conn.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := protocol.Decode(payload)
	if err != nil {
		t.Fatal(err)
	}
	events := decoded.(*protocol.BurstFiredBatch).Events
	if len(events) != 1 {
		t.Fatalf("got %d bursts", len(events))
	}
	got := events[0]
	if got.Clock == nil || got.Clock.Source != "test" || got.Clock.Epoch != 1 || got.NReplies != 2 || math.Abs(got.CentroidUS-7.0/12) > 1e-7 {
		t.Fatalf("burst crossed epochs, carried wrong generation, or lost sub-microsecond timing: %+v", got)
	}
}

// The integrated A07 publication owns the origin revision and membership
// guard; A03 must stamp the clock on that exact message, not a parallel path.
func TestPublishLaneCarriesBothClockAndOrigin(t *testing.T) {
	e := newEngine()
	defer e.writer.Close()
	e.radarLists[7] = []listedRadar{{id: 11, periodS: 4, lat: 50.125, lon: -1, pinned: true}}
	e.reconcileEqualLanes(7)
	e.onRadarEvent(taggedReply("integration", 2, 1200, 7))
	old := e.equalLanes[7][0]
	// A report whose analysis began before this reset must not be published
	// with the new generation, even though the same radar ID is reopened.
	e.onRadarEvent(taggedReply("integration", 3, 1212, 7))
	current := e.equalLanes[7][0]
	if current == old {
		t.Fatal("receiver reset did not replace the previously analysed lane")
	}
	generation := protocol.ClockGeneration{Source: "integration", Epoch: 3}
	conn := &captureConn{}
	e.writer.SetConn(conn)
	if record := e.publishLane(old.state, time.Now(), true); record != nil {
		t.Fatal("old lane published under the new receiver generation")
	}
	e.publishLane(current.state, time.Now(), false)
	waitForCompleteFrames(t, conn, 1)
	payload, err := protocol.ReadFrame(bytes.NewReader(conn.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := protocol.Decode(payload)
	if err != nil {
		t.Fatal(err)
	}
	got, ok := decoded.(*protocol.RadarSync)
	if !ok || got.Clock == nil || *got.Clock != generation || got.Origin == nil ||
		got.Origin.Generation != current.origin.Generation || got.Origin.Source != "pin" ||
		got.Origin.Lat != 50.125 || got.Origin.Lon != -1 || got.RadarID != current.radar.id {
		t.Fatalf("guarded sync lost identity, clock or origin: %+v", decoded)
	}
}

func TestSnapshotCommitCannotCrossClockChange(t *testing.T) {
	e := newEngine()
	defer e.writer.Close()
	conn := &captureConn{}
	e.writer.SetConn(conn)
	e.onRadarEvent(taggedReply("A", 0, 12, 7))
	_, _, _, _ = e.snapshotPayloadForScope("all")
	payload, _, hit, epoch := e.snapshotPayloadForScope("all")
	if !hit {
		t.Fatal("missing initial snapshot cache hit")
	}
	e.onRadarEvent(taggedReply("A", 1, 13, 7))
	e.publishSnapshot("all", payload, []uint32{100}, epoch)
	got := waitForSnapshotResponses(t, conn, 1)
	if code := snapshotErrorCode(got[0]); code != "clock_changed" {
		t.Fatalf("old snapshot published: %+v", got)
	}
	next, _, hit, epoch := e.snapshotPayloadForScope("all")
	if hit {
		t.Fatal("old snapshot still cached")
	}
	e.publishSnapshot("all", annotateSnapshotPayload(next, "all", 0, false), []uint32{101}, epoch)
	got = waitForSnapshotResponses(t, conn, 2)
	if got[1]["cg"] == nil {
		t.Fatal("fresh snapshot missing receiver generation")
	}
}

func TestLegacyUpgradeAfterIdleExpiryRetiresOldEvidence(t *testing.T) {
	r := newSteppedRadar(t, 7)[0]
	e := r.e
	e.onRadarEvent(&protocol.RadarEvent{IID: 7, ICAO: 125, ArrivalUS: 1e6})
	e.expireIdleBurstsAt(time.Now().Add(time.Minute))
	if len(e.burstAnchors) != 0 {
		t.Fatal("fixture did not expire")
	}
	old := r.lane()
	e.equalCounts[old].disciplined.start(1, 12, 4)
	e.clockConnected = false
	e.onRadarEvent(taggedReply("new", 0, 12000001, 7))
	if r.lane() == old || e.equalCounts[r.lane()].disciplined.on {
		t.Fatal("legacy evidence contaminated tagged clock")
	}
}
