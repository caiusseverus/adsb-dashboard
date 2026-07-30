package output_test

import (
	"bytes"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/caiusseverus/adsb-dashboard/radar-core/output"
	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

type spyConn struct {
	buf bytes.Buffer
	mu  sync.Mutex

	writeDelay   time.Duration
	blockRelease <-chan struct{}
	writeStarted chan<- struct{}

	activeWrites atomic.Int32
	maxWrites    atomic.Int32
}

func (c *spyConn) Write(p []byte) (int, error) {
	active := c.activeWrites.Add(1)
	for {
		prev := c.maxWrites.Load()
		if active <= prev || c.maxWrites.CompareAndSwap(prev, active) {
			break
		}
	}
	defer c.activeWrites.Add(-1)

	if c.writeStarted != nil {
		select {
		case c.writeStarted <- struct{}{}:
		default:
		}
	}
	if c.blockRelease != nil {
		<-c.blockRelease
	}
	if c.writeDelay > 0 {
		time.Sleep(c.writeDelay)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.buf.Write(p)
}

func (c *spyConn) Read(_ []byte) (int, error) { return 0, io.EOF }
func (c *spyConn) Close() error               { return nil }
func (c *spyConn) LocalAddr() net.Addr        { return nil }
func (c *spyConn) RemoteAddr() net.Addr       { return nil }
func (c *spyConn) SetDeadline(_ time.Time) error {
	return nil
}
func (c *spyConn) SetReadDeadline(_ time.Time) error {
	return nil
}
func (c *spyConn) SetWriteDeadline(_ time.Time) error {
	return nil
}

func (c *spyConn) Bytes() []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]byte, c.buf.Len())
	copy(out, c.buf.Bytes())
	return out
}

func TestWriterSendSerializesFrameWrites(t *testing.T) {
	w := output.NewWriter()
	t.Cleanup(w.Close)
	conn := &spyConn{writeDelay: 250 * time.Microsecond}
	w.SetConn(conn)

	const goroutines = 16
	const sendsPerG = 40
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		g := g
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < sendsPerG; i++ {
				w.SendIIDState(&protocol.IIDState{
					MsgType:  protocol.MsgIIDState,
					IID:      uint8(g),
					Status:   "SINGLE_RADAR",
					Revision: uint32(g*sendsPerG + i),
				})
			}
		}()
	}
	wg.Wait()

	want := goroutines * sendsPerG
	waitFor(t, 3*time.Second, func() bool {
		return countFrames(t, conn.Bytes()) == want
	})

	if got := conn.maxWrites.Load(); got != 1 {
		t.Fatalf("concurrent conn.Write calls detected; max active writes=%d, want 1", got)
	}
}

func TestWriterSnapshotQueueDoesNotBlockIIDStateEnqueue(t *testing.T) {
	w := output.NewWriter()
	t.Cleanup(w.Close)

	release := make(chan struct{})
	started := make(chan struct{}, 4)
	conn := &spyConn{blockRelease: release, writeStarted: started}
	w.SetConn(conn)

	w.SendSnapshotResponses("status", "status", map[string]interface{}{
		"snapshot_scope": "status",
		"snapshot_mode":  "status",
		"payload":        stringsOfLen(1 << 20),
	}, []uint32{1})

	waitFor(t, time.Second, func() bool {
		select {
		case <-started:
			return true
		default:
			return false
		}
	})

	start := time.Now()
	w.SendIIDState(&protocol.IIDState{
		MsgType:  protocol.MsgIIDState,
		IID:      7,
		Status:   "SINGLE_RADAR",
		Revision: 1,
	})
	if elapsed := time.Since(start); elapsed > 50*time.Millisecond {
		t.Fatalf("SendIIDState blocked for %v", elapsed)
	}

	close(release)
	waitFor(t, 3*time.Second, func() bool {
		return countFrames(t, conn.Bytes()) == 2
	})
}

func TestWriterCoalescesPendingStatusSnapshots(t *testing.T) {
	w := output.NewWriter()
	t.Cleanup(w.Close)

	release := make(chan struct{})
	started := make(chan struct{}, 4)
	conn := &spyConn{blockRelease: release, writeStarted: started}
	w.SetConn(conn)

	w.SendIIDState(&protocol.IIDState{MsgType: protocol.MsgIIDState, IID: 1, Status: "SINGLE_RADAR", Revision: 1})
	waitFor(t, time.Second, func() bool {
		select {
		case <-started:
			return true
		default:
			return false
		}
	})

	w.SendSnapshotResponses("status", "status", map[string]interface{}{
		"snapshot_scope": "status",
		"snapshot_mode":  "status",
		"marker":         "old",
	}, []uint32{10})
	w.SendSnapshotResponses("status", "status", map[string]interface{}{
		"snapshot_scope": "status",
		"snapshot_mode":  "status",
		"marker":         "new",
	}, []uint32{11})

	stats := w.StatsSnapshot()
	statusStats := messageStatsForTest(t, stats, "SNAPSHOT_RESP:status")
	if got := statusStats["coalesced_total"].(uint64); got != 1 {
		t.Fatalf("coalesced_total=%d want 1", got)
	}
	if got := statusStats["superseded_total"].(uint64); got != 1 {
		t.Fatalf("superseded_total=%d want 1", got)
	}

	close(release)
	waitFor(t, 3*time.Second, func() bool {
		return countFrames(t, conn.Bytes()) == 2
	})

	frames := decodeFrames(t, conn.Bytes())
	var snapshotReqIDs []uint32
	for _, msg := range frames {
		if snap, ok := msg.(*protocol.SnapshotResp); ok {
			snapshotReqIDs = append(snapshotReqIDs, snap.ReqID)
			if got := snap.Payload["marker"]; got != "new" {
				t.Fatalf("snapshot marker=%v want new", got)
			}
		}
	}
	if len(snapshotReqIDs) != 1 || snapshotReqIDs[0] != 11 {
		t.Fatalf("snapshot reqIDs=%v want [11]", snapshotReqIDs)
	}
}

func TestWriterStatusBatchKeepsLatestReqIDOnly(t *testing.T) {
	w := output.NewWriter()
	t.Cleanup(w.Close)
	conn := &spyConn{}
	w.SetConn(conn)

	w.SendSnapshotResponses("status", "status", map[string]interface{}{
		"snapshot_scope": "status",
		"snapshot_mode":  "status",
	}, []uint32{10, 11, 12})

	waitFor(t, 2*time.Second, func() bool {
		return countFrames(t, conn.Bytes()) == 1
	})
	frames := decodeFrames(t, conn.Bytes())
	snap, ok := frames[0].(*protocol.SnapshotResp)
	if !ok {
		t.Fatalf("frame type=%T want *protocol.SnapshotResp", frames[0])
	}
	if snap.ReqID != 12 {
		t.Fatalf("reqID=%d want 12", snap.ReqID)
	}
	stats := messageStatsForTest(t, w.StatsSnapshot(), "SNAPSHOT_RESP:status")
	if got := stats["superseded_total"].(uint64); got != 2 {
		t.Fatalf("superseded_total=%d want 2", got)
	}
}

func TestWriterCoalescesPendingFullSnapshotsByScope(t *testing.T) {
	w := output.NewWriter()
	t.Cleanup(w.Close)

	release := make(chan struct{})
	started := make(chan struct{}, 4)
	conn := &spyConn{blockRelease: release, writeStarted: started}
	w.SetConn(conn)

	w.SendHealth(&protocol.Health{MsgType: protocol.MsgHealth, UptimeS: 1.0})
	waitFor(t, time.Second, func() bool {
		select {
		case <-started:
			return true
		default:
			return false
		}
	})

	w.SendSnapshotResponses("all", "full", map[string]interface{}{
		"snapshot_scope": "all",
		"snapshot_mode":  "full",
		"marker":         "old",
	}, []uint32{21})
	w.SendSnapshotResponses("all", "full", map[string]interface{}{
		"snapshot_scope": "all",
		"snapshot_mode":  "full",
		"marker":         "new",
	}, []uint32{22})

	stats := w.StatsSnapshot()
	fullStats := messageStatsForTest(t, stats, "SNAPSHOT_RESP:all")
	if got := fullStats["coalesced_total"].(uint64); got != 1 {
		t.Fatalf("coalesced_total=%d want 1", got)
	}

	close(release)
	waitFor(t, 3*time.Second, func() bool {
		return countFrames(t, conn.Bytes()) == 3
	})

	frames := decodeFrames(t, conn.Bytes())
	var snapshotReqIDs []uint32
	for _, msg := range frames {
		if snap, ok := msg.(*protocol.SnapshotResp); ok {
			snapshotReqIDs = append(snapshotReqIDs, snap.ReqID)
			if got := snap.Payload["marker"]; got != "new" {
				t.Fatalf("snapshot marker=%v want new", got)
			}
		}
	}
	if len(snapshotReqIDs) != 2 || snapshotReqIDs[0] != 21 || snapshotReqIDs[1] != 22 {
		t.Fatalf("snapshot reqIDs=%v want [21 22]", snapshotReqIDs)
	}
}

func TestWriterServicesLowPriorityStatusAfterNormalQuota(t *testing.T) {
	w := output.NewWriter()
	t.Cleanup(w.Close)
	release := make(chan struct{})
	started := make(chan struct{}, 128)
	conn := &spyConn{blockRelease: release, writeStarted: started}
	w.SetConn(conn)

	w.SendIIDState(&protocol.IIDState{MsgType: protocol.MsgIIDState, IID: 1, Status: "SINGLE_RADAR", Revision: 1})
	waitFor(t, time.Second, func() bool {
		select {
		case <-started:
			return true
		default:
			return false
		}
	})
	w.SendSnapshotResponses("status", "status", map[string]interface{}{
		"snapshot_scope": "status",
		"snapshot_mode":  "status",
	}, []uint32{99})
	for rev := uint32(2); rev <= 80; rev++ {
		w.SendIIDState(&protocol.IIDState{MsgType: protocol.MsgIIDState, IID: 1, Status: "SINGLE_RADAR", Revision: rev})
	}
	close(release)

	waitFor(t, 3*time.Second, func() bool {
		return countFrames(t, conn.Bytes()) == 81
	})
	frames := decodeFrames(t, conn.Bytes())
	snapshotIndex := -1
	normalBeforeSnapshot := 0
	for idx, msg := range frames {
		switch msg.(type) {
		case *protocol.SnapshotResp:
			snapshotIndex = idx
		case *protocol.IIDState:
			if snapshotIndex < 0 {
				normalBeforeSnapshot++
			}
		}
		if snapshotIndex >= 0 {
			break
		}
	}
	if snapshotIndex < 0 {
		t.Fatalf("status snapshot was not written")
	}
	if normalBeforeSnapshot < 50 {
		t.Fatalf("normal messages before status=%d want at least 50", normalBeforeSnapshot)
	}
	if normalBeforeSnapshot >= 80 {
		t.Fatalf("status was starved behind all normal messages")
	}
	stats := w.StatsSnapshot()
	if got := stats["writer_quota_promotions"].(uint64); got == 0 {
		t.Fatalf("writer_quota_promotions=%d want >0", got)
	}
	service := stats["writer_priority_service_counts"].(map[string]uint64)
	if service["normal"] <= service["low"] {
		t.Fatalf("service counts=%v want normal to dominate low", service)
	}
}

func TestWriterPreservesIIDStateOrdering(t *testing.T) {
	w := output.NewWriter()
	t.Cleanup(w.Close)
	conn := &spyConn{}
	w.SetConn(conn)

	for rev := uint32(1); rev <= 3; rev++ {
		w.SendIIDState(&protocol.IIDState{
			MsgType:  protocol.MsgIIDState,
			IID:      7,
			Status:   "SINGLE_RADAR",
			Revision: rev,
		})
	}

	waitFor(t, 2*time.Second, func() bool {
		return countFrames(t, conn.Bytes()) == 3
	})
	frames := decodeFrames(t, conn.Bytes())
	for idx, msg := range frames {
		state, ok := msg.(*protocol.IIDState)
		if !ok {
			t.Fatalf("frame %d type=%T want *protocol.IIDState", idx, msg)
		}
		want := uint32(idx + 1)
		if state.Revision != want {
			t.Fatalf("frame %d revision=%d want %d", idx, state.Revision, want)
		}
	}
}

func TestWriterLabelsIIDStateShapes(t *testing.T) {
	for _, msg := range []interface{}{
		&protocol.IIDState{
			MsgType:  protocol.MsgIIDState,
			IID:      7,
			Status:   "SINGLE_RADAR",
			Revision: 1,
		},
		&protocol.OperationalIIDStateMessage{
			MsgType: protocol.MsgIIDState,
			Operational: protocol.OperationalIIDState{
				Version:  "radar_operational_iid_v1",
				IID:      7,
				Revision: 2,
			},
		},
	} {
		w := output.NewWriter()
		conn := &spyConn{}
		w.SetConn(conn)
		w.Send(msg)

		waitFor(t, 2*time.Second, func() bool {
			return countFrames(t, conn.Bytes()) == 1
		})
		stats := messageStatsForTest(t, w.StatsSnapshot(), "IID_STATE")
		if got := stats["sent_total"].(uint64); got != 1 {
			t.Fatalf("message %T sent_total=%d want 1", msg, got)
		}
		w.Close()
	}
}

func TestWriterBatchesBurstFiredBySize(t *testing.T) {
	w := output.NewWriter()
	t.Cleanup(w.Close)
	conn := &spyConn{}
	w.SetConn(conn)

	for i := 0; i < 64; i++ {
		w.SendBurstFired(testBurst(uint32(i), float64(i)))
	}

	waitFor(t, 2*time.Second, func() bool {
		return countFrames(t, conn.Bytes()) == 1
	})
	frames := decodeFrames(t, conn.Bytes())
	batch, ok := frames[0].(*protocol.BurstFiredBatch)
	if !ok {
		t.Fatalf("frame type=%T want *protocol.BurstFiredBatch", frames[0])
	}
	if len(batch.Events) != 64 || batch.Count != 64 {
		t.Fatalf("batch len=%d count=%d want 64", len(batch.Events), batch.Count)
	}
	for idx, event := range batch.Events {
		if event.ICAO != uint32(idx) {
			t.Fatalf("event %d ICAO=%d want %d", idx, event.ICAO, idx)
		}
	}
	stats := w.StatsSnapshot()
	if got := stats["burst_fired_batches_written"].(uint64); got != 1 {
		t.Fatalf("burst_fired_batches_written=%d want 1", got)
	}
	if got := stats["burst_fired_batch_events_written"].(uint64); got != 64 {
		t.Fatalf("burst_fired_batch_events_written=%d want 64", got)
	}
}

func TestWriterFlushesBurstFiredBatchByTime(t *testing.T) {
	w := output.NewWriter()
	t.Cleanup(w.Close)
	conn := &spyConn{}
	w.SetConn(conn)

	w.SendBurstFired(testBurst(1, 10))
	w.SendBurstFired(testBurst(2, 20))

	waitFor(t, 2*time.Second, func() bool {
		return countFrames(t, conn.Bytes()) == 1
	})
	frames := decodeFrames(t, conn.Bytes())
	batch, ok := frames[0].(*protocol.BurstFiredBatch)
	if !ok {
		t.Fatalf("frame type=%T want *protocol.BurstFiredBatch", frames[0])
	}
	if len(batch.Events) != 2 {
		t.Fatalf("batch len=%d want 2", len(batch.Events))
	}
	if batch.Events[0].ICAO != 1 || batch.Events[1].ICAO != 2 {
		t.Fatalf("events out of order: %#v", batch.Events)
	}
}

func TestWriterFlushesBurstFiredBeforeNonBurst(t *testing.T) {
	w := output.NewWriter()
	t.Cleanup(w.Close)
	conn := &spyConn{}
	w.SetConn(conn)

	w.SendBurstFired(testBurst(1, 10))
	w.SendBurstFired(testBurst(2, 20))
	w.SendIIDState(&protocol.IIDState{MsgType: protocol.MsgIIDState, IID: 1, Status: "SINGLE_RADAR", Revision: 1})

	waitFor(t, 2*time.Second, func() bool {
		return countFrames(t, conn.Bytes()) == 2
	})
	frames := decodeFrames(t, conn.Bytes())
	if _, ok := frames[0].(*protocol.BurstFiredBatch); !ok {
		t.Fatalf("frame 0 type=%T want *protocol.BurstFiredBatch", frames[0])
	}
	if _, ok := frames[1].(*protocol.IIDState); !ok {
		t.Fatalf("frame 1 type=%T want *protocol.IIDState", frames[1])
	}
}

func TestWriterCloseFlushesPendingBurstBatch(t *testing.T) {
	w := output.NewWriter()
	conn := &spyConn{}
	w.SetConn(conn)

	w.SendBurstFired(testBurst(1, 10))
	w.SendBurstFired(testBurst(2, 20))
	w.Close()

	waitFor(t, 2*time.Second, func() bool {
		return countFrames(t, conn.Bytes()) == 1
	})
	frames := decodeFrames(t, conn.Bytes())
	batch, ok := frames[0].(*protocol.BurstFiredBatch)
	if !ok {
		t.Fatalf("frame type=%T want *protocol.BurstFiredBatch", frames[0])
	}
	if len(batch.Events) != 2 {
		t.Fatalf("batch len=%d want 2", len(batch.Events))
	}
}

func TestWriterSingleBurstFiredCompatibilityRemains(t *testing.T) {
	w := output.NewWriter()
	t.Cleanup(w.Close)
	conn := &spyConn{}
	w.SetConn(conn)

	w.Send(&protocol.BurstFired{MsgType: protocol.MsgBurstFired, IID: 1, ICAO: 1, CentroidUS: 10, NReplies: 1})

	waitFor(t, 2*time.Second, func() bool {
		return countFrames(t, conn.Bytes()) == 1
	})
	frames := decodeFrames(t, conn.Bytes())
	batch, ok := frames[0].(*protocol.BurstFiredBatch)
	if !ok {
		t.Fatalf("frame type=%T want *protocol.BurstFiredBatch", frames[0])
	}
	if len(batch.Events) != 1 || batch.Events[0].ICAO != 1 {
		t.Fatalf("batch events=%#v want single ICAO 1", batch.Events)
	}
}

func TestWriterCloseDropsPendingMessagesCleanly(t *testing.T) {
	w := output.NewWriter()
	release := make(chan struct{})
	started := make(chan struct{}, 4)
	conn := &spyConn{blockRelease: release, writeStarted: started}
	w.SetConn(conn)

	w.SendIIDState(&protocol.IIDState{MsgType: protocol.MsgIIDState, IID: 1, Status: "SINGLE_RADAR", Revision: 1})
	waitFor(t, time.Second, func() bool {
		select {
		case <-started:
			return true
		default:
			return false
		}
	})
	w.SendHealth(&protocol.Health{MsgType: protocol.MsgHealth, UptimeS: 2.0})
	w.Close()
	close(release)

	waitFor(t, 2*time.Second, func() bool {
		return countFrames(t, conn.Bytes()) == 1
	})
	stats := w.StatsSnapshot()
	healthStats := messageStatsForTest(t, stats, "HEALTH")
	if got := healthStats["dropped_total"].(uint64); got != 1 {
		t.Fatalf("health dropped_total=%d want 1", got)
	}
}

func testBurst(icao uint32, centroidUS float64) *protocol.BurstFired {
	return &protocol.BurstFired{
		MsgType:    protocol.MsgBurstFired,
		IID:        7,
		ICAO:       icao,
		CentroidUS: centroidUS,
		NReplies:   2,
	}
}

func waitFor(t *testing.T, timeout time.Duration, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("condition not met within %v", timeout)
}

func stringsOfLen(n int) string {
	return string(bytes.Repeat([]byte{'x'}, n))
}

func countFrames(t *testing.T, data []byte) int {
	t.Helper()
	return completeFrameCount(data)
}

func decodeFrames(t *testing.T, data []byte) []interface{} {
	t.Helper()
	reader := bytes.NewReader(data)
	msgs := make([]interface{}, 0, 4)
	for reader.Len() > 0 {
		payload, err := protocol.ReadFrame(reader)
		if err != nil {
			t.Fatalf("ReadFrame failed: %v", err)
		}
		decoded, err := protocol.Decode(payload)
		if err != nil {
			t.Fatalf("Decode failed: %v", err)
		}
		msgs = append(msgs, decoded)
	}
	return msgs
}

func completeFrameCount(data []byte) int {
	reader := bytes.NewReader(data)
	total := 0
	for reader.Len() > 0 {
		payload, err := protocol.ReadFrame(reader)
		if err != nil {
			return total
		}
		if _, err := protocol.Decode(payload); err != nil {
			return total
		}
		total++
	}
	return total
}

func messageStatsForTest(t *testing.T, stats map[string]interface{}, label string) map[string]interface{} {
	t.Helper()
	messages, ok := stats["messages"].(map[string]interface{})
	if !ok {
		t.Fatalf("messages type=%T", stats["messages"])
	}
	entry, ok := messages[label].(map[string]interface{})
	if !ok {
		t.Fatalf("message stats missing for %s", label)
	}
	return entry
}
