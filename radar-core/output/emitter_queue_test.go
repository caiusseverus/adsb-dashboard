package output

import (
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

func TestSnapshotRequestIDsStayBoundedAcrossWriterCoalescing(t *testing.T) {
	firstIDs := make([]uint32, snapshotReqIDsMax)
	secondIDs := make([]uint32, snapshotReqIDsMax)
	for index := 0; index < snapshotReqIDsMax; index++ {
		firstIDs[index] = uint32(index + 1)
		secondIDs[index] = uint32(snapshotReqIDsMax + index + 1)
	}
	pending := &queuedItem{
		snapshotData: &snapshotBatch{
			scope:  "all",
			reqIDs: firstIDs,
		},
	}
	incoming := &queuedItem{
		snapshotData: &snapshotBatch{
			scope:  "all",
			reqIDs: secondIDs,
		},
	}

	if superseded := pending.supersededBy(incoming); superseded != snapshotReqIDsMax {
		t.Fatalf("superseded=%d want %d", superseded, snapshotReqIDsMax)
	}
	pending.merge(incoming)
	if len(pending.snapshotData.reqIDs) != snapshotReqIDsMax {
		t.Fatalf("merged request IDs=%d want %d", len(pending.snapshotData.reqIDs), snapshotReqIDsMax)
	}
	if got := pending.snapshotData.reqIDs[0]; got != uint32(snapshotReqIDsMax+1) {
		t.Fatalf("oldest retained request ID=%d want %d", got, snapshotReqIDsMax+1)
	}
	if got := pending.snapshotData.reqIDs[len(pending.snapshotData.reqIDs)-1]; got != uint32(snapshotReqIDsMax*2) {
		t.Fatalf("latest retained request ID=%d want %d", got, snapshotReqIDsMax*2)
	}
}

type queueBlockingConn struct {
	release <-chan struct{}
	started chan<- struct{}
}

func (c *queueBlockingConn) Write(p []byte) (int, error) {
	select {
	case c.started <- struct{}{}:
	default:
	}
	<-c.release
	return len(p), nil
}

func (c *queueBlockingConn) Read(_ []byte) (int, error)       { return 0, io.EOF }
func (c *queueBlockingConn) Close() error                     { return nil }
func (c *queueBlockingConn) LocalAddr() net.Addr              { return nil }
func (c *queueBlockingConn) RemoteAddr() net.Addr             { return nil }
func (c *queueBlockingConn) SetDeadline(time.Time) error      { return nil }
func (c *queueBlockingConn) SetReadDeadline(time.Time) error  { return nil }
func (c *queueBlockingConn) SetWriteDeadline(time.Time) error { return nil }

func queueTestItem(label string, revision uint32) *queuedItem {
	return &queuedItem{
		priority:   normalPriority,
		label:      label,
		enqueuedAt: time.Now(),
		msg: &protocol.IIDState{
			MsgType:  protocol.MsgIIDState,
			IID:      7,
			Status:   "SINGLE_RADAR",
			Revision: revision,
		},
	}
}

func TestItemQueueWrapsInFIFOOrderAndClearsSlots(t *testing.T) {
	queue := newItemQueue(3)
	items := []*queuedItem{
		queueTestItem("IID_STATE", 1),
		queueTestItem("IID_STATE", 2),
		queueTestItem("IID_STATE", 3),
		queueTestItem("IID_STATE", 4),
	}
	for idx := 0; idx < 3; idx++ {
		if !queue.Push(items[idx], 100) {
			t.Fatalf("push %d rejected", idx)
		}
	}
	if queue.Push(items[3], 100) {
		t.Fatal("push succeeded on full queue")
	}

	first := queue.Pop(100)
	if first != items[0] {
		t.Fatalf("first pop=%p want %p", first, items[0])
	}
	if queue.slots[0] != nil {
		t.Fatal("popped slot retained its item")
	}
	if !queue.Push(items[3], 100) {
		t.Fatal("wrapped push rejected")
	}

	for idx := 1; idx < len(items); idx++ {
		if got := queue.Pop(100); got != items[idx] {
			t.Fatalf("pop %d=%p want %p", idx, got, items[idx])
		}
	}
	if queue.Len() != 0 || queue.Front() != nil || queue.head != 0 {
		t.Fatalf("empty state len=%d front=%p head=%d", queue.Len(), queue.Front(), queue.head)
	}
	if queue.estimatedBytes != 0 || len(queue.messagesByLabel) != 0 {
		t.Fatalf("empty accounting bytes=%d labels=%v", queue.estimatedBytes, queue.messagesByLabel)
	}
	for idx, slot := range queue.slots {
		if slot != nil {
			t.Fatalf("slot %d retained %p", idx, slot)
		}
	}
}

func TestItemQueueMaintainsIncrementalByteEstimate(t *testing.T) {
	queue := newItemQueue(4)
	first := queueTestItem("IID_STATE", 1)
	second := queueTestItem("IID_STATE", 2)
	health := queueTestItem("HEALTH", 3)

	queue.Push(first, 100)
	queue.Push(second, 100)
	queue.Push(health, 40)
	if queue.estimatedBytes != 240 {
		t.Fatalf("estimated bytes=%d want 240", queue.estimatedBytes)
	}

	queue.updateFrameBytes("IID_STATE", 100, 120)
	if queue.estimatedBytes != 280 {
		t.Fatalf("updated estimated bytes=%d want 280", queue.estimatedBytes)
	}
	if got := queue.Pop(120); got != first {
		t.Fatalf("pop=%p want first=%p", got, first)
	}
	if queue.estimatedBytes != 160 {
		t.Fatalf("post-pop estimated bytes=%d want 160", queue.estimatedBytes)
	}

	queue.Clear(nil)
	if queue.estimatedBytes != 0 || len(queue.messagesByLabel) != 0 {
		t.Fatalf("clear accounting bytes=%d labels=%v", queue.estimatedBytes, queue.messagesByLabel)
	}
}

func TestWriterRingPreservesFullQueueSkipAccounting(t *testing.T) {
	release := make(chan struct{})
	started := make(chan struct{}, 1)
	writer := NewWriter()
	writer.SetConn(&queueBlockingConn{release: release, started: started})

	writer.SendIIDState(&protocol.IIDState{
		MsgType: protocol.MsgIIDState,
		IID:     7,
		Status:  "SINGLE_RADAR",
	})
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("writer did not start the blocking write")
	}

	for revision := 1; revision <= normalQueueCap+1; revision++ {
		writer.SendIIDState(&protocol.IIDState{
			MsgType:  protocol.MsgIIDState,
			IID:      7,
			Status:   "SINGLE_RADAR",
			Revision: uint32(revision),
		})
	}

	stats := writer.StatsSnapshot()
	queues := stats["queues"].(map[string]interface{})
	normal := queues["normal"].(map[string]interface{})
	if got := normal["current"].(int); got != normalQueueCap {
		t.Fatalf("normal current=%d want %d", got, normalQueueCap)
	}
	messages := stats["messages"].(map[string]interface{})
	iidStats := messages["IID_STATE"].(map[string]interface{})
	if got := iidStats["skipped_total"].(uint64); got != 1 {
		t.Fatalf("skipped total=%d want 1", got)
	}

	close(release)
	writer.Close()
}

func BenchmarkItemQueuePushPop(b *testing.B) {
	for _, depth := range []int{64, 4096} {
		b.Run(fmt.Sprintf("depth_%d", depth), func(b *testing.B) {
			queue := newItemQueue(depth)
			item := queueTestItem("IID_STATE", 1)
			for idx := 0; idx < depth-1; idx++ {
				queue.Push(item, 128)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for idx := 0; idx < b.N; idx++ {
				popped := queue.Pop(128)
				if !queue.Push(popped, 128) {
					b.Fatal("push rejected")
				}
			}
		})
	}
}
