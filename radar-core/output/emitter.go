// Package output serialises outbound messages and writes them to the client conn.
package output

import (
	"log/slog"
	"net"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

const (
	highPriority writerPriority = iota
	normalPriority
	lowPriority

	highQueueCap   = 64
	normalQueueCap = 4096
	lowQueueCap    = 32

	statsSampleCap = 4096

	lowPriorityNormalQuota = 50
	lowPriorityAgeCap      = 5 * time.Second

	burstFiredBatchMax     = 64
	burstFiredBatchMaxWait = 10 * time.Millisecond
)

type writerPriority int

// MetricsObserver records writer timings in the shared profiler without
// coupling output.Writer to a concrete collector implementation.
type MetricsObserver interface {
	Observe(name string, dur time.Duration)
	AddCounter(name string, value uint64)
}

// Writer holds the current client connection and writes framed msgpack messages.
// Thread-safe: multiple goroutines may enqueue outbound messages concurrently.
type Writer struct {
	mu           sync.Mutex
	cond         *sync.Cond
	conn         net.Conn
	ipcDebug     bool
	closed       bool
	observer     MetricsObserver
	highQueue    []*queuedItem
	normalQueue  []*queuedItem
	lowQueue     []*queuedItem
	lowByKey     map[string]*queuedItem
	burstPending *queuedItem
	burstTimer   *time.Timer
	stats        writerStats
}

type queuedItem struct {
	priority     writerPriority
	label        string
	coalesceKey  string
	enqueuedAt   time.Time
	msg          interface{}
	snapshotMode string
	snapshotData *snapshotBatch
	burstData    *burstBatch
	superseded   int
}

type snapshotBatch struct {
	scope   string
	payload map[string]interface{}
	reqIDs  []uint32
}

type burstBatch struct {
	events    []protocol.BurstFired
	createdAt time.Time
}

type writerStats struct {
	queueCurrent                 map[string]int
	queueDepths                  map[string]*sampleWindow
	queueOldestAgeMS             map[string]*sampleWindow
	queueEstimatedBytes          map[string]*sampleWindow
	byLabel                      map[string]*messageStats
	priorityServiceCounts        map[string]uint64
	lowPriorityStarved           uint64
	agePromotions                uint64
	quotaPromotions              uint64
	consecutiveNormalWrites      int
	burstBatchSizes              *sampleWindow
	burstBatchWaitMS             *sampleWindow
	burstFiredBatchEventsWritten uint64
	burstFiredSingleWritten      uint64
}

type messageStats struct {
	enqueuedTotal     uint64
	startedTotal      uint64
	sentTotal         uint64
	droppedTotal      uint64
	skippedTotal      uint64
	coalescedTotal    uint64
	supersededTotal   uint64
	bytesTotal        uint64
	lastFrameBytes    int
	lastReqIDEnqueued uint32
	lastReqIDStarted  uint32
	lastReqIDWritten  uint32
	writeDurMS        *sampleWindow
	blockedDurMS      *sampleWindow
	sizeBytes         *sampleWindow
}

type sampleWindow struct {
	values []float64
	next   int
	full   bool
}

func NewWriter() *Writer {
	w := &Writer{
		ipcDebug: envDebugEnabled("RADAR_CORE_IPC_DEBUG"),
		lowByKey: make(map[string]*queuedItem),
		stats: writerStats{
			queueCurrent: map[string]int{
				"high":   0,
				"normal": 0,
				"low":    0,
			},
			queueDepths: map[string]*sampleWindow{
				"high":   newSampleWindow(statsSampleCap),
				"normal": newSampleWindow(statsSampleCap),
				"low":    newSampleWindow(statsSampleCap),
			},
			queueOldestAgeMS: map[string]*sampleWindow{
				"high":   newSampleWindow(statsSampleCap),
				"normal": newSampleWindow(statsSampleCap),
				"low":    newSampleWindow(statsSampleCap),
			},
			queueEstimatedBytes: map[string]*sampleWindow{
				"high":   newSampleWindow(statsSampleCap),
				"normal": newSampleWindow(statsSampleCap),
				"low":    newSampleWindow(statsSampleCap),
			},
			byLabel: make(map[string]*messageStats),
			priorityServiceCounts: map[string]uint64{
				"high":   0,
				"normal": 0,
				"low":    0,
			},
			burstBatchSizes:  newSampleWindow(statsSampleCap),
			burstBatchWaitMS: newSampleWindow(statsSampleCap),
		},
	}
	w.cond = sync.NewCond(&w.mu)
	go w.run()
	return w
}

func (w *Writer) SetMetricsObserver(observer MetricsObserver) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.observer = observer
}

// Close stops the writer goroutine and drops any queued outbound messages.
func (w *Writer) Close() {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return
	}
	var burstToFlush *queuedItem
	conn := w.conn
	observer := w.observer
	ipcDebug := w.ipcDebug
	if w.burstPending != nil && conn != nil && !w.hasQueuedItemLocked() {
		burstToFlush = w.burstPending
		w.burstPending = nil
		w.stopBurstTimerLocked()
		w.recordStartedLocked(burstToFlush)
	} else {
		w.dropBurstPendingLocked("writer_closed")
	}
	w.closed = true
	w.dropAllPendingLocked("writer_closed")
	w.mu.Unlock()
	w.cond.Broadcast()
	if burstToFlush != nil {
		if err := w.writeItem(conn, burstToFlush, observer, ipcDebug); err != nil {
			slog.Warn("output: close flush failed", "label", burstToFlush.label, "err", err)
		}
	}
}

// SetConn replaces the active connection. Pass nil to disconnect.
func (w *Writer) SetConn(conn net.Conn) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.conn = conn
	if conn == nil {
		w.dropBurstPendingLocked("disconnected")
		w.dropAllPendingLocked("disconnected")
	}
	w.cond.Broadcast()
}

func (w *Writer) Send(msg interface{}) {
	if msg == nil {
		return
	}
	if snapshot, ok := msg.(*protocol.SnapshotResp); ok {
		scope := snapshotScopeLabel(snapshot.Payload)
		mode := snapshotModeLabel(snapshot.Payload)
		reqID := snapshot.ReqID
		w.SendSnapshotResponses(scope, mode, snapshot.Payload, []uint32{reqID})
		return
	}
	if burst, ok := msg.(*protocol.BurstFired); ok {
		w.enqueueBurstFired(burst)
		return
	}
	w.enqueueSingle(msg)
}

// SendSnapshotResponses enqueues one low-priority snapshot response batch.
// Status snapshots are coalesced by scope while pending; full snapshots share
// the same behavior so repeated debug requests cannot build an unbounded write queue.
func (w *Writer) SendSnapshotResponses(scope string, mode string, payload map[string]interface{}, reqIDs []uint32) {
	if len(reqIDs) == 0 {
		return
	}
	pendingReqIDs := append([]uint32(nil), reqIDs...)
	superseded := 0
	if scope == "status" && len(pendingReqIDs) > 1 {
		superseded = len(pendingReqIDs) - 1
		pendingReqIDs = latestReqIDOnly(pendingReqIDs)
	}
	item := &queuedItem{
		priority:     lowPriority,
		label:        snapshotMessageLabel(scope),
		coalesceKey:  "snapshot:" + scope,
		enqueuedAt:   time.Now(),
		snapshotMode: mode,
		snapshotData: &snapshotBatch{
			scope:   scope,
			payload: payload,
			reqIDs:  pendingReqIDs,
		},
		superseded: superseded,
	}
	w.enqueue(item)
}

// SendBurstFired is a typed convenience wrapper.
func (w *Writer) SendBurstFired(msg *protocol.BurstFired) { w.Send(msg) }

// SendIIDState is a typed convenience wrapper.
func (w *Writer) SendIIDState(msg *protocol.IIDState) { w.Send(msg) }

// SendHealth is a typed convenience wrapper.
func (w *Writer) SendHealth(msg *protocol.Health) { w.Send(msg) }

// SendFrameReady is a typed convenience wrapper.
func (w *Writer) SendFrameReady(msg *protocol.FrameReady) { w.Send(msg) }

// SendFMFrameResult is a typed convenience wrapper.
func (w *Writer) SendFMFrameResult(msg *protocol.FMFrameResult) { w.Send(msg) }

// SendFMState is a typed convenience wrapper.
func (w *Writer) SendFMState(msg *protocol.FMState) { w.Send(msg) }

// SendSnapshotResp is a typed convenience wrapper.
func (w *Writer) SendSnapshotResp(msg *protocol.SnapshotResp) { w.Send(msg) }

// StatsSnapshot returns bounded queue and write metrics for observability.
func (w *Writer) StatsSnapshot() map[string]interface{} {
	w.mu.Lock()
	defer w.mu.Unlock()

	messageKeys := make([]string, 0, len(w.stats.byLabel))
	for key := range w.stats.byLabel {
		messageKeys = append(messageKeys, key)
	}
	sort.Strings(messageKeys)

	messages := make(map[string]interface{}, len(messageKeys))
	for _, key := range messageKeys {
		stats := w.stats.byLabel[key]
		messages[key] = map[string]interface{}{
			"enqueued_total":       stats.enqueuedTotal,
			"started_total":        stats.startedTotal,
			"sent_total":           stats.sentTotal,
			"dropped_total":        stats.droppedTotal,
			"skipped_total":        stats.skippedTotal,
			"coalesced_total":      stats.coalescedTotal,
			"superseded_total":     stats.supersededTotal,
			"bytes_total":          stats.bytesTotal,
			"last_req_id_enqueued": stats.lastReqIDEnqueued,
			"last_req_id_started":  stats.lastReqIDStarted,
			"last_req_id_written":  stats.lastReqIDWritten,
			"write_duration_ms":    stats.writeDurMS.summary(),
			"blocked_duration_ms":  stats.blockedDurMS.summary(),
			"size_bytes":           stats.sizeBytes.summary(),
		}
	}

	statusStats := w.statsForLabelLocked("SNAPSHOT_RESP:status")
	fullStats := w.statsForLabelLocked("SNAPSHOT_RESP:all")
	statusAge := statusStats.blockedDurMS.summary()
	burstBatchStats := w.statsForLabelLocked("BURST_FIRED_BATCH")
	burstSingleStats := w.statsForLabelLocked("BURST_FIRED")
	burstBatchSize := w.stats.burstBatchSizes.summary()
	burstBatchWait := w.stats.burstBatchWaitMS.summary()
	return map[string]interface{}{
		"queues": map[string]interface{}{
			"high": map[string]interface{}{
				"current":         w.stats.queueCurrent["high"],
				"depth":           w.stats.queueDepths["high"].summary(),
				"oldest_age_ms":   w.stats.queueOldestAgeMS["high"].summary(),
				"estimated_bytes": w.stats.queueEstimatedBytes["high"].summary(),
			},
			"normal": map[string]interface{}{
				"current":         w.stats.queueCurrent["normal"],
				"depth":           w.stats.queueDepths["normal"].summary(),
				"oldest_age_ms":   w.stats.queueOldestAgeMS["normal"].summary(),
				"estimated_bytes": w.stats.queueEstimatedBytes["normal"].summary(),
			},
			"low": map[string]interface{}{
				"current":         w.stats.queueCurrent["low"],
				"depth":           w.stats.queueDepths["low"].summary(),
				"oldest_age_ms":   w.stats.queueOldestAgeMS["low"].summary(),
				"estimated_bytes": w.stats.queueEstimatedBytes["low"].summary(),
			},
		},
		"backlog":                            w.backlogByLabelLocked(),
		"messages":                           messages,
		"writer_low_priority_starved_count":  w.stats.lowPriorityStarved,
		"writer_status_coalesced_count":      statusStats.coalescedTotal,
		"writer_status_superseded_count":     statusStats.supersededTotal,
		"writer_status_age_ms":               statusAge,
		"writer_status_age_p50":              statusAge["p50"],
		"writer_status_age_p95":              statusAge["p95"],
		"writer_status_age_max":              statusAge["max"],
		"writer_status_write_count":          statusStats.sentTotal,
		"writer_full_snapshot_write_count":   fullStats.sentTotal,
		"writer_full_snapshot_skipped":       fullStats.skippedTotal,
		"writer_full_snapshot_skipped_count": fullStats.skippedTotal,
		"writer_full_snapshot_count":         fullStats.enqueuedTotal,
		"writer_priority_service_counts":     shallowCopyUint64Map(w.stats.priorityServiceCounts),
		"writer_age_promotions":              w.stats.agePromotions,
		"writer_quota_promotions":            w.stats.quotaPromotions,
		"burst_fired_batches_written":        burstBatchStats.sentTotal,
		"burst_fired_batch_events_written":   w.stats.burstFiredBatchEventsWritten,
		"burst_fired_batch_size_p50":         burstBatchSize["p50"],
		"burst_fired_batch_size_p95":         burstBatchSize["p95"],
		"burst_fired_batch_size_max":         burstBatchSize["max"],
		"burst_fired_batch_wait_ms_p50":      burstBatchWait["p50"],
		"burst_fired_batch_wait_ms_p95":      burstBatchWait["p95"],
		"burst_fired_single_written":         w.stats.burstFiredSingleWritten + burstSingleStats.sentTotal,
		"normal_queue_depth":                 w.stats.queueCurrent["normal"],
		"normal_queue_oldest_age_ms":         queueOldestAgeMS(w.normalQueue),
	}
}

// HealthSnapshot returns compact writer state suitable for the high-priority
// liveness frame, so snapshot starvation can be diagnosed without a snapshot.
func (w *Writer) HealthSnapshot() map[string]uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()

	status := w.statsForLabelLocked("SNAPSHOT_RESP:status")
	return map[string]uint64{
		"normal_depth":                uint64(len(w.normalQueue)),
		"low_depth":                   uint64(len(w.lowQueue)),
		"normal_oldest_age_ms":        uint64(queueOldestAgeMS(w.normalQueue)),
		"low_oldest_age_ms":           uint64(queueOldestAgeMS(w.lowQueue)),
		"status_pending_responses":    uint64(pendingMessagesForLabel(w.lowQueue, "SNAPSHOT_RESP:status")),
		"status_enqueued_total":       status.enqueuedTotal,
		"status_started_total":        status.startedTotal,
		"status_written_total":        status.sentTotal,
		"status_skipped_total":        status.skippedTotal,
		"status_dropped_total":        status.droppedTotal,
		"status_coalesced_total":      status.coalescedTotal,
		"status_superseded_total":     status.supersededTotal,
		"status_last_req_id_enqueued": uint64(status.lastReqIDEnqueued),
		"status_last_req_id_started":  uint64(status.lastReqIDStarted),
		"status_last_req_id_written":  uint64(status.lastReqIDWritten),
	}
}

func (w *Writer) enqueueSingle(msg interface{}) {
	priority := classifyPriority(msg)
	label := messageTypeLabel(msg)
	item := &queuedItem{
		priority:   priority,
		label:      label,
		enqueuedAt: time.Now(),
		msg:        msg,
	}
	w.enqueue(item)
}

func (w *Writer) enqueueBurstFired(msg *protocol.BurstFired) {
	if msg == nil {
		return
	}
	w.mu.Lock()
	defer func() {
		w.cond.Signal()
		w.mu.Unlock()
	}()

	if w.closed {
		w.recordDroppedLocked(singleBurstItem(msg), 1)
		return
	}
	if w.conn == nil {
		w.recordDroppedLocked(singleBurstItem(msg), 1)
		return
	}

	event := *msg
	if w.burstPending == nil {
		w.burstPending = &queuedItem{
			priority:   normalPriority,
			label:      "BURST_FIRED_BATCH",
			enqueuedAt: time.Now(),
			burstData: &burstBatch{
				events:    []protocol.BurstFired{event},
				createdAt: time.Now(),
			},
		}
		w.startBurstTimerLocked()
	} else {
		w.burstPending.burstData.events = append(w.burstPending.burstData.events, event)
	}
	if w.burstPending != nil && len(w.burstPending.burstData.events) >= burstFiredBatchMax {
		w.flushBurstPendingLocked("size")
	}
}

func (w *Writer) enqueue(item *queuedItem) {
	w.mu.Lock()
	defer func() {
		w.cond.Signal()
		w.mu.Unlock()
	}()

	if w.closed {
		w.recordDroppedLocked(item, item.messageCount())
		return
	}
	if w.conn == nil {
		w.recordDroppedLocked(item, item.messageCount())
		return
	}
	w.flushBurstPendingLocked("boundary")

	if item.priority == lowPriority && item.coalesceKey != "" {
		if pending := w.lowByKey[item.coalesceKey]; pending != nil {
			superseded := pending.supersededBy(item) + item.superseded
			pending.merge(item)
			w.recordEnqueuedLocked(item)
			w.recordCoalescedLocked(item.label, item.messageCount())
			w.recordSupersededLocked(item.label, superseded)
			w.recordQueueDepthsLocked()
			return
		}
	}

	w.enqueueQueuedItemLocked(item)
}

func (w *Writer) enqueueQueuedItemLocked(item *queuedItem) {
	queue := w.queueForPriority(item.priority)
	if len(*queue) >= queueCapacity(item.priority) {
		w.recordSkippedLocked(item, item.messageCount())
		return
	}
	*queue = append(*queue, item)
	w.recordEnqueuedLocked(item)
	w.recordSupersededLocked(item.label, item.superseded)
	if item.priority == lowPriority && item.coalesceKey != "" {
		w.lowByKey[item.coalesceKey] = item
	}
	w.recordQueueDepthsLocked()
}

func (w *Writer) startBurstTimerLocked() {
	if w.burstTimer != nil {
		w.burstTimer.Stop()
	}
	w.burstTimer = time.AfterFunc(burstFiredBatchMaxWait, func() {
		w.mu.Lock()
		defer func() {
			w.cond.Signal()
			w.mu.Unlock()
		}()
		w.flushBurstPendingLocked("timer")
	})
}

func (w *Writer) stopBurstTimerLocked() {
	if w.burstTimer != nil {
		w.burstTimer.Stop()
		w.burstTimer = nil
	}
}

func (w *Writer) flushBurstPendingLocked(_ string) {
	item := w.burstPending
	if item == nil {
		return
	}
	w.burstPending = nil
	w.stopBurstTimerLocked()
	w.enqueueQueuedItemLocked(item)
}

func (w *Writer) dropBurstPendingLocked(_ string) {
	item := w.burstPending
	if item == nil {
		return
	}
	w.burstPending = nil
	w.stopBurstTimerLocked()
	w.recordDroppedLocked(item, item.messageCount())
}

func (w *Writer) run() {
	for {
		w.mu.Lock()
		for !w.closed && (w.conn == nil || !w.hasQueuedItemLocked()) {
			w.cond.Wait()
		}
		if w.closed {
			w.mu.Unlock()
			return
		}
		conn := w.conn
		item := w.popNextLocked()
		w.recordStartedLocked(item)
		observer := w.observer
		ipcDebug := w.ipcDebug
		w.mu.Unlock()

		if item == nil || conn == nil {
			continue
		}
		if err := w.writeItem(conn, item, observer, ipcDebug); err != nil {
			slog.Warn("output: write failed", "label", item.label, "err", err)
			w.mu.Lock()
			if w.conn == conn {
				w.conn = nil
				w.dropAllPendingLocked("write_error")
			}
			w.mu.Unlock()
		}
	}
}

func (w *Writer) writeItem(conn net.Conn, item *queuedItem, observer MetricsObserver, ipcDebug bool) error {
	msgs := item.messages()
	blockedMS := float64(time.Since(item.enqueuedAt)) / float64(time.Millisecond)
	for _, msg := range msgs {
		payload, err := protocol.Encode(msg)
		if err != nil {
			slog.Warn("output: encode failed", "label", item.label, "err", err)
			w.mu.Lock()
			w.recordDroppedLocked(item, 1)
			w.mu.Unlock()
			continue
		}
		frameLen := len(payload) + 4
		if ipcDebug {
			slog.Debug(
				"output: write frame",
				"type", item.label,
				"payload_len", len(payload),
				"frame_len", frameLen,
			)
		}
		tWrite := time.Now()
		if err := protocol.WriteFrame(conn, payload); err != nil {
			return err
		}
		writeDur := time.Since(tWrite)
		if observer != nil && strings.HasPrefix(item.label, "SNAPSHOT_RESP:") {
			observer.Observe("snapshot_write", writeDur)
		}
		w.mu.Lock()
		w.recordSentLocked(item.label, snapshotReqID(msg), blockedMS, writeDur, frameLen)
		w.recordBurstSentLocked(msg, item, blockedMS)
		w.mu.Unlock()
	}
	return nil
}

func (w *Writer) hasQueuedItemLocked() bool {
	return len(w.highQueue) > 0 || len(w.normalQueue) > 0 || len(w.lowQueue) > 0
}

func (w *Writer) popNextLocked() *queuedItem {
	var item *queuedItem
	switch {
	case len(w.highQueue) > 0:
		item = w.highQueue[0]
		w.highQueue = w.highQueue[1:]
	case w.shouldServiceLowLocked():
		item = w.lowQueue[0]
		w.lowQueue = w.lowQueue[1:]
	case len(w.normalQueue) > 0:
		item = w.normalQueue[0]
		w.normalQueue = w.normalQueue[1:]
	case len(w.lowQueue) > 0:
		item = w.lowQueue[0]
		w.lowQueue = w.lowQueue[1:]
	}
	if item != nil && item.priority == lowPriority && item.coalesceKey != "" {
		delete(w.lowByKey, item.coalesceKey)
	}
	w.recordPriorityServiceLocked(item)
	w.recordQueueDepthsLocked()
	return item
}

func (w *Writer) shouldServiceLowLocked() bool {
	if len(w.lowQueue) == 0 || len(w.normalQueue) == 0 {
		return false
	}
	age := time.Since(w.lowQueue[0].enqueuedAt)
	if age >= lowPriorityAgeCap {
		w.stats.agePromotions++
		return true
	}
	if w.stats.consecutiveNormalWrites >= lowPriorityNormalQuota {
		w.stats.quotaPromotions++
		return true
	}
	w.stats.lowPriorityStarved++
	return false
}

func (w *Writer) dropAllPendingLocked(reason string) {
	for _, queue := range [][]*queuedItem{w.highQueue, w.normalQueue, w.lowQueue} {
		for _, item := range queue {
			w.recordDroppedLocked(item, item.messageCount())
			_ = reason
		}
	}
	w.highQueue = nil
	w.normalQueue = nil
	w.lowQueue = nil
	w.lowByKey = make(map[string]*queuedItem)
	w.recordQueueDepthsLocked()
}

func (w *Writer) queueForPriority(priority writerPriority) *[]*queuedItem {
	switch priority {
	case highPriority:
		return &w.highQueue
	case lowPriority:
		return &w.lowQueue
	default:
		return &w.normalQueue
	}
}

func (w *Writer) recordQueueDepthsLocked() {
	high := len(w.highQueue)
	normal := len(w.normalQueue)
	low := len(w.lowQueue)
	w.stats.queueCurrent["high"] = high
	w.stats.queueCurrent["normal"] = normal
	w.stats.queueCurrent["low"] = low
	w.stats.queueDepths["high"].append(float64(high))
	w.stats.queueDepths["normal"].append(float64(normal))
	w.stats.queueDepths["low"].append(float64(low))
	w.stats.queueOldestAgeMS["high"].append(queueOldestAgeMS(w.highQueue))
	w.stats.queueOldestAgeMS["normal"].append(queueOldestAgeMS(w.normalQueue))
	w.stats.queueOldestAgeMS["low"].append(queueOldestAgeMS(w.lowQueue))
	w.stats.queueEstimatedBytes["high"].append(float64(w.estimatedQueueBytesLocked(w.highQueue)))
	w.stats.queueEstimatedBytes["normal"].append(float64(w.estimatedQueueBytesLocked(w.normalQueue)))
	w.stats.queueEstimatedBytes["low"].append(float64(w.estimatedQueueBytesLocked(w.lowQueue)))
}

func (w *Writer) statsForLabelLocked(label string) *messageStats {
	stats := w.stats.byLabel[label]
	if stats != nil {
		return stats
	}
	stats = &messageStats{
		writeDurMS:   newSampleWindow(statsSampleCap),
		blockedDurMS: newSampleWindow(statsSampleCap),
		sizeBytes:    newSampleWindow(statsSampleCap),
	}
	w.stats.byLabel[label] = stats
	return stats
}

func (w *Writer) recordEnqueuedLocked(item *queuedItem) {
	if item == nil {
		return
	}
	stats := w.statsForLabelLocked(item.label)
	stats.enqueuedTotal += uint64(item.messageCount())
	if reqID := item.lastReqID(); reqID != 0 {
		stats.lastReqIDEnqueued = reqID
	}
}

func (w *Writer) recordStartedLocked(item *queuedItem) {
	if item == nil {
		return
	}
	stats := w.statsForLabelLocked(item.label)
	stats.startedTotal += uint64(item.messageCount())
	if reqID := item.lastReqID(); reqID != 0 {
		stats.lastReqIDStarted = reqID
	}
}

func (w *Writer) recordSentLocked(label string, reqID uint32, blockedMS float64, writeDur time.Duration, frameLen int) {
	stats := w.statsForLabelLocked(label)
	stats.sentTotal++
	stats.bytesTotal += uint64(frameLen)
	stats.lastFrameBytes = frameLen
	if reqID != 0 {
		stats.lastReqIDWritten = reqID
	}
	stats.blockedDurMS.append(blockedMS)
	stats.writeDurMS.append(float64(writeDur) / float64(time.Millisecond))
	stats.sizeBytes.append(float64(frameLen))
}

func (w *Writer) recordBurstSentLocked(msg interface{}, item *queuedItem, blockedMS float64) {
	count := burstEventCount(msg)
	if count <= 0 {
		return
	}
	if _, ok := msg.(*protocol.BurstFiredBatch); ok {
		w.stats.burstFiredBatchEventsWritten += uint64(count)
		w.stats.burstBatchSizes.append(float64(count))
		if item != nil && item.burstData != nil {
			w.stats.burstBatchWaitMS.append(float64(time.Since(item.burstData.createdAt)) / float64(time.Millisecond))
		} else {
			w.stats.burstBatchWaitMS.append(blockedMS)
		}
		return
	}
	w.stats.burstFiredSingleWritten += uint64(count)
}

func (w *Writer) recordDroppedLocked(item *queuedItem, count int) {
	stats := w.statsForLabelLocked(item.label)
	stats.droppedTotal += uint64(count)
}

func (w *Writer) recordSkippedLocked(item *queuedItem, count int) {
	stats := w.statsForLabelLocked(item.label)
	stats.skippedTotal += uint64(count)
}

func (w *Writer) recordCoalescedLocked(label string, count int) {
	stats := w.statsForLabelLocked(label)
	stats.coalescedTotal += uint64(count)
}

func (w *Writer) recordSupersededLocked(label string, count int) {
	if count <= 0 {
		return
	}
	stats := w.statsForLabelLocked(label)
	stats.supersededTotal += uint64(count)
}

func (w *Writer) recordPriorityServiceLocked(item *queuedItem) {
	if item == nil {
		return
	}
	key := priorityLabel(item.priority)
	w.stats.priorityServiceCounts[key]++
	if item.priority == normalPriority {
		w.stats.consecutiveNormalWrites++
		return
	}
	if item.priority == lowPriority {
		w.stats.consecutiveNormalWrites = 0
	}
}

func (i *queuedItem) merge(other *queuedItem) {
	if i.snapshotData == nil || other.snapshotData == nil {
		return
	}
	i.snapshotData.payload = other.snapshotData.payload
	if i.snapshotData.scope == "status" {
		i.snapshotData.reqIDs = latestReqIDOnly(other.snapshotData.reqIDs)
	} else {
		i.snapshotData.reqIDs = append(i.snapshotData.reqIDs, other.snapshotData.reqIDs...)
	}
	if other.snapshotMode != "" {
		i.snapshotMode = other.snapshotMode
	}
}

func (i *queuedItem) supersededBy(other *queuedItem) int {
	if i == nil || other == nil || i.snapshotData == nil || other.snapshotData == nil {
		return 0
	}
	if i.snapshotData.scope != "status" {
		return 0
	}
	total := len(i.snapshotData.reqIDs) + len(other.snapshotData.reqIDs)
	if total <= 1 {
		return 0
	}
	return total - 1
}

func (i *queuedItem) messageCount() int {
	if i.snapshotData != nil {
		return len(i.snapshotData.reqIDs)
	}
	if i.burstData != nil {
		return len(i.burstData.events)
	}
	if i.msg != nil {
		return 1
	}
	return 0
}

func (i *queuedItem) lastReqID() uint32 {
	if i == nil || i.snapshotData == nil || len(i.snapshotData.reqIDs) == 0 {
		return 0
	}
	return i.snapshotData.reqIDs[len(i.snapshotData.reqIDs)-1]
}

func (i *queuedItem) messages() []interface{} {
	if i.burstData != nil {
		count := len(i.burstData.events)
		events := append([]protocol.BurstFired(nil), i.burstData.events...)
		var firstCentroidUS *float64
		var lastCentroidUS *float64
		if count > 0 {
			first := events[0].CentroidUS
			last := events[count-1].CentroidUS
			firstCentroidUS = &first
			lastCentroidUS = &last
		}
		wireCount := count
		if wireCount > 65535 {
			wireCount = 65535
		}
		return []interface{}{&protocol.BurstFiredBatch{
			MsgType:         protocol.MsgBurstFiredBatch,
			Events:          events,
			Count:           uint16(wireCount),
			FirstCentroidUS: firstCentroidUS,
			LastCentroidUS:  lastCentroidUS,
		}}
	}
	if i.snapshotData == nil {
		return []interface{}{i.msg}
	}
	msgs := make([]interface{}, 0, len(i.snapshotData.reqIDs))
	for _, reqID := range i.snapshotData.reqIDs {
		msgs = append(msgs, &protocol.SnapshotResp{
			MsgType: protocol.MsgSnapshotResp,
			ReqID:   reqID,
			Payload: i.snapshotData.payload,
		})
	}
	return msgs
}

func latestReqIDOnly(reqIDs []uint32) []uint32 {
	if len(reqIDs) == 0 {
		return nil
	}
	return []uint32{reqIDs[len(reqIDs)-1]}
}

func snapshotReqID(msg interface{}) uint32 {
	if snapshot, ok := msg.(*protocol.SnapshotResp); ok {
		return snapshot.ReqID
	}
	return 0
}

func burstEventCount(msg interface{}) int {
	switch typed := msg.(type) {
	case *protocol.BurstFiredBatch:
		return len(typed.Events)
	case *protocol.BurstFired:
		return 1
	default:
		return 0
	}
}

func singleBurstItem(msg *protocol.BurstFired) *queuedItem {
	return &queuedItem{
		priority:   normalPriority,
		label:      "BURST_FIRED",
		enqueuedAt: time.Now(),
		msg:        msg,
	}
}

func queueOldestAgeMS(queue []*queuedItem) float64 {
	if len(queue) == 0 || queue[0] == nil {
		return 0
	}
	return float64(time.Since(queue[0].enqueuedAt)) / float64(time.Millisecond)
}

func pendingMessagesForLabel(queue []*queuedItem, label string) int {
	total := 0
	for _, item := range queue {
		if item != nil && item.label == label {
			total += item.messageCount()
		}
	}
	return total
}

func (w *Writer) estimatedQueueBytesLocked(queue []*queuedItem) int {
	total := 0
	for _, item := range queue {
		if item == nil {
			continue
		}
		stats := w.stats.byLabel[item.label]
		if stats != nil && stats.lastFrameBytes > 0 {
			total += stats.lastFrameBytes * item.messageCount()
		}
	}
	return total
}

func (w *Writer) backlogByLabelLocked() map[string]interface{} {
	type backlog struct {
		items    int
		messages int
		oldest   float64
		bytes    int
	}
	byLabel := make(map[string]*backlog)
	for _, queue := range [][]*queuedItem{w.highQueue, w.normalQueue, w.lowQueue} {
		for _, item := range queue {
			if item == nil {
				continue
			}
			entry := byLabel[item.label]
			if entry == nil {
				entry = &backlog{}
				byLabel[item.label] = entry
			}
			entry.items++
			entry.messages += item.messageCount()
			age := float64(time.Since(item.enqueuedAt)) / float64(time.Millisecond)
			if age > entry.oldest {
				entry.oldest = age
			}
			if stats := w.stats.byLabel[item.label]; stats != nil {
				entry.bytes += stats.lastFrameBytes * item.messageCount()
			}
		}
	}
	out := make(map[string]interface{}, len(byLabel))
	for label, entry := range byLabel {
		out[label] = map[string]interface{}{
			"items":                   entry.items,
			"messages":                entry.messages,
			"oldest_age_ms":           entry.oldest,
			"estimated_bytes_current": entry.bytes,
		}
	}
	return out
}

func classifyPriority(msg interface{}) writerPriority {
	switch msg.(type) {
	case *protocol.Health:
		return highPriority
	case *protocol.SnapshotResp:
		return lowPriority
	default:
		return normalPriority
	}
}

func snapshotScopeLabel(payload map[string]interface{}) string {
	if payload == nil {
		return "all"
	}
	if scope, ok := payload["snapshot_scope"].(string); ok && strings.TrimSpace(scope) != "" {
		return scope
	}
	return "all"
}

func snapshotModeLabel(payload map[string]interface{}) string {
	if payload == nil {
		return ""
	}
	if mode, ok := payload["snapshot_mode"].(string); ok {
		return mode
	}
	return ""
}

func snapshotMessageLabel(scope string) string {
	scope = strings.TrimSpace(scope)
	if scope == "" {
		scope = "all"
	}
	return "SNAPSHOT_RESP:" + scope
}

func queueCapacity(priority writerPriority) int {
	switch priority {
	case highPriority:
		return highQueueCap
	case lowPriority:
		return lowQueueCap
	default:
		return normalQueueCap
	}
}

func priorityLabel(priority writerPriority) string {
	switch priority {
	case highPriority:
		return "high"
	case lowPriority:
		return "low"
	default:
		return "normal"
	}
}

func shallowCopyUint64Map(src map[string]uint64) map[string]uint64 {
	out := make(map[string]uint64, len(src))
	for key, value := range src {
		out[key] = value
	}
	return out
}

func newSampleWindow(capacity int) *sampleWindow {
	if capacity <= 0 {
		capacity = 1
	}
	return &sampleWindow{values: make([]float64, capacity)}
}

func (w *sampleWindow) append(v float64) {
	if len(w.values) == 0 {
		return
	}
	w.values[w.next] = v
	w.next++
	if w.next >= len(w.values) {
		w.next = 0
		w.full = true
	}
}

func (w *sampleWindow) snapshot() []float64 {
	if len(w.values) == 0 {
		return nil
	}
	if w.full {
		out := make([]float64, len(w.values))
		copy(out, w.values)
		return out
	}
	out := make([]float64, w.next)
	copy(out, w.values[:w.next])
	return out
}

func (w *sampleWindow) summary() map[string]float64 {
	values := w.snapshot()
	if len(values) == 0 {
		return map[string]float64{"p50": 0, "p95": 0, "p99": 0, "max": 0}
	}
	sort.Float64s(values)
	return map[string]float64{
		"p50": percentile(values, 0.50),
		"p95": percentile(values, 0.95),
		"p99": percentile(values, 0.99),
		"max": values[len(values)-1],
	}
}

func percentile(values []float64, p float64) float64 {
	if len(values) == 0 {
		return 0
	}
	if p <= 0 {
		return values[0]
	}
	if p >= 1 {
		return values[len(values)-1]
	}
	idx := int(float64(len(values)-1) * p)
	if idx < 0 {
		idx = 0
	}
	if idx >= len(values) {
		idx = len(values) - 1
	}
	return values[idx]
}

func envDebugEnabled(key string) bool {
	v := strings.TrimSpace(strings.ToLower(os.Getenv(key)))
	return v == "1" || v == "true" || v == "yes" || v == "on"
}

func messageTypeLabel(msg interface{}) string {
	switch typed := msg.(type) {
	case *protocol.BurstFired:
		return "BURST_FIRED"
	case *protocol.BurstFiredBatch:
		return "BURST_FIRED_BATCH"
	case *protocol.FrameReady:
		return "FRAME_READY"
	case *protocol.IIDState:
		return "IID_STATE"
	case *protocol.IIDStateCompact:
		return "IID_STATE"
	case *protocol.SnapshotResp:
		return snapshotMessageLabel(snapshotScopeLabel(typed.Payload))
	case *protocol.Health:
		return "HEALTH"
	case *protocol.FMFrameResult:
		return "FM_FRAME_RESULT"
	case *protocol.FMState:
		return "FM_STATE"
	case *protocol.RadarEvent:
		return "RADAR_EVENT"
	case *protocol.PositionUpdate:
		return "POSITION_UPDATE"
	case *protocol.ConfigUpdate:
		return "CONFIG_UPDATE"
	case *protocol.SnapshotReq:
		return "SNAPSHOT_REQ"
	case *protocol.ResetIID:
		return "RESET_IID"
	default:
		return "UNKNOWN"
	}
}
