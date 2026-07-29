package ingest

import (
	"sort"
	"sync"

	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
	"github.com/caiusseverus/adsb-dashboard/radar-core/rawbeast"
)

const radarEventSampleMax = 4096
const radarEventTopN = 8

type sampleWindow struct {
	values []float64
	start  int
	count  int
	max    int
}

func newSampleWindow(max int) sampleWindow {
	return sampleWindow{
		values: make([]float64, max),
		max:    max,
	}
}

func (w *sampleWindow) Add(v float64) {
	if w.max <= 0 {
		return
	}
	if w.count < w.max {
		idx := (w.start + w.count) % w.max
		w.values[idx] = v
		w.count++
		return
	}
	w.values[w.start] = v
	w.start = (w.start + 1) % w.max
}

func (w *sampleWindow) Snapshot() []float64 {
	out := make([]float64, w.count)
	if w.count == 0 {
		return out
	}
	if w.count < w.max || w.start == 0 {
		copy(out, w.values[:w.count])
		return out
	}
	n := copy(out, w.values[w.start:])
	copy(out[n:], w.values[:w.start])
	return out
}

type RadarEventMetrics struct {
	mu sync.Mutex

	receivedTotal                uint64
	decodedTotal                 uint64
	dispatchedTotal              uint64
	decodeErrorsTotal            uint64
	dispatchErrorsTotal          uint64
	batchesReceivedTotal         uint64
	batchEventsReceivedTotal     uint64
	batchDecodeErrorsTotal       uint64
	batchDispatchErrorsTotal     uint64
	rawBeastBatchesReceivedTotal uint64
	rawBeastFramesReceivedTotal  uint64
	rawBeastFramesDecodedTotal   uint64
	rawBeastDecodeErrorsTotal    uint64
	rawBeastDF11ExtractedTotal   uint64
	rawBeastEventsByIID          map[uint8]uint64
	rawBeastDFCounts             map[string]uint64
	eventsByIID                  map[uint8]uint64
	readLatencyUS                sampleWindow
	decodeUS                     sampleWindow
	dispatchUS                   sampleWindow
	batchSize                    sampleWindow
	batchDecodeUS                sampleWindow
	batchDispatchUS              sampleWindow
	rawBeastBatchSize            sampleWindow
	rawBeastDecodeUS             sampleWindow
}

func NewRadarEventMetrics() *RadarEventMetrics {
	return &RadarEventMetrics{
		eventsByIID:         make(map[uint8]uint64),
		rawBeastEventsByIID: make(map[uint8]uint64),
		rawBeastDFCounts:    make(map[string]uint64),
		readLatencyUS:       newSampleWindow(radarEventSampleMax),
		decodeUS:            newSampleWindow(radarEventSampleMax),
		dispatchUS:          newSampleWindow(radarEventSampleMax),
		batchSize:           newSampleWindow(radarEventSampleMax),
		batchDecodeUS:       newSampleWindow(radarEventSampleMax),
		batchDispatchUS:     newSampleWindow(radarEventSampleMax),
		rawBeastBatchSize:   newSampleWindow(radarEventSampleMax),
		rawBeastDecodeUS:    newSampleWindow(radarEventSampleMax),
	}
}

func (m *RadarEventMetrics) RecordReceived(readUS float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.receivedTotal++
	m.readLatencyUS.Add(readUS)
}

func (m *RadarEventMetrics) RecordDecoded(iid uint8, decodeUS float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.decodedTotal++
	m.eventsByIID[iid]++
	m.decodeUS.Add(decodeUS)
}

func (m *RadarEventMetrics) RecordDispatched(dispatchUS float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.dispatchedTotal++
	m.dispatchUS.Add(dispatchUS)
}

func (m *RadarEventMetrics) RecordDecodeError() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.decodeErrorsTotal++
}

func (m *RadarEventMetrics) RecordDispatchError(dispatchUS float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.dispatchErrorsTotal++
	m.dispatchUS.Add(dispatchUS)
}

func (m *RadarEventMetrics) RecordBatchDecoded(events []protocol.RadarEvent, readUS float64, decodeUS float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	size := len(events)
	if size <= 0 {
		return
	}
	m.batchesReceivedTotal++
	m.batchEventsReceivedTotal += uint64(size)
	m.receivedTotal += uint64(size)
	m.decodedTotal += uint64(size)
	m.batchSize.Add(float64(size))
	m.batchDecodeUS.Add(decodeUS)
	m.readLatencyUS.Add(readUS / float64(size))
	m.decodeUS.Add(decodeUS / float64(size))
	for _, event := range events {
		m.eventsByIID[event.IID]++
	}
}

func (m *RadarEventMetrics) RecordBatchDecodeError() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.batchDecodeErrorsTotal++
}

func (m *RadarEventMetrics) RecordBatchDispatched(samples []float64, dispatchUS float64) {
	if len(samples) == 0 {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.dispatchedTotal += uint64(len(samples))
	for _, sample := range samples {
		m.dispatchUS.Add(sample)
	}
	m.batchDispatchUS.Add(dispatchUS)
}

func (m *RadarEventMetrics) RecordBatchDispatchError(dispatchUS float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.batchDispatchErrorsTotal++
	m.batchDispatchUS.Add(dispatchUS)
}

func (m *RadarEventMetrics) RecordRawBeastBatch(results []rawbeast.DecodedFrame, frameCount int, decodeUS float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if frameCount <= 0 {
		return
	}
	m.rawBeastBatchesReceivedTotal++
	m.rawBeastFramesReceivedTotal += uint64(frameCount)
	m.rawBeastBatchSize.Add(float64(frameCount))
	m.rawBeastDecodeUS.Add(decodeUS)
	for _, result := range results {
		if !result.DecodeOK {
			m.rawBeastDecodeErrorsTotal++
			continue
		}
		m.rawBeastFramesDecodedTotal++
		m.rawBeastDFCounts["df"+itoa(int(result.DF))]++
		if result.Event != nil {
			m.rawBeastDF11ExtractedTotal++
			m.rawBeastEventsByIID[result.Event.IID]++
		}
	}
}

func (m *RadarEventMetrics) RecordRawBeastDecodeError() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.rawBeastDecodeErrorsTotal++
}

func (m *RadarEventMetrics) Export() map[string]interface{} {
	m.mu.Lock()
	defer m.mu.Unlock()

	read := percentileSummary(m.readLatencyUS.Snapshot())
	decode := percentileSummary(m.decodeUS.Snapshot())
	dispatch := percentileSummary(m.dispatchUS.Snapshot())
	batchSize := percentileSummary(m.batchSize.Snapshot())
	batchDecode := percentileSummary(m.batchDecodeUS.Snapshot())
	batchDispatch := percentileSummary(m.batchDispatchUS.Snapshot())
	rawBeastBatchSize := percentileSummary(m.rawBeastBatchSize.Snapshot())
	rawBeastDecode := percentileSummary(m.rawBeastDecodeUS.Snapshot())

	top := topIIDCounts(m.eventsByIID, radarEventTopN)
	rawBeastTop := topIIDCounts(m.rawBeastEventsByIID, radarEventTopN)
	ingestHint := "insufficient_samples"
	if m.receivedTotal > 0 {
		switch {
		case dispatch["p95"] > 0 && dispatch["p95"] > decode["p95"]*2 && dispatch["p95"] > read["p95"]*2:
			ingestHint = "handler_processing_bound"
		case read["p95"] > 0 && read["p95"] > dispatch["p95"]*2:
			ingestHint = "input_limited_or_sender_limited"
		default:
			ingestHint = "mixed_or_balanced"
		}
	}

	return map[string]interface{}{
		"radar_events_received_total":             m.receivedTotal,
		"radar_events_decoded_total":              m.decodedTotal,
		"radar_events_dispatch_total":             m.dispatchedTotal,
		"radar_events_decode_errors_total":        m.decodeErrorsTotal,
		"radar_events_dispatch_errors_total":      m.dispatchErrorsTotal,
		"radar_event_read_latency_us_p50":         read["p50"],
		"radar_event_read_latency_us_p95":         read["p95"],
		"radar_event_read_latency_us_p99":         read["p99"],
		"radar_event_read_latency_us_max":         read["max"],
		"radar_event_decode_us_p50":               decode["p50"],
		"radar_event_decode_us_p95":               decode["p95"],
		"radar_event_decode_us_p99":               decode["p99"],
		"radar_event_decode_us_max":               decode["max"],
		"radar_event_dispatch_us_p50":             dispatch["p50"],
		"radar_event_dispatch_us_p95":             dispatch["p95"],
		"radar_event_dispatch_us_p99":             dispatch["p99"],
		"radar_event_dispatch_us_max":             dispatch["max"],
		"radar_event_decode_to_handler_us_p50":    dispatch["p50"],
		"radar_event_decode_to_handler_us_p95":    dispatch["p95"],
		"radar_event_decode_to_handler_us_p99":    dispatch["p99"],
		"radar_event_decode_to_handler_us_max":    dispatch["max"],
		"radar_event_batches_received":            m.batchesReceivedTotal,
		"radar_event_batch_events_received":       m.batchEventsReceivedTotal,
		"radar_event_batch_decode_errors_total":   m.batchDecodeErrorsTotal,
		"radar_event_batch_dispatch_errors_total": m.batchDispatchErrorsTotal,
		"radar_event_batch_size_p50":              batchSize["p50"],
		"radar_event_batch_size_p95":              batchSize["p95"],
		"radar_event_batch_size_max":              batchSize["max"],
		"radar_event_batch_decode_us_p50":         batchDecode["p50"],
		"radar_event_batch_decode_us_p95":         batchDecode["p95"],
		"radar_event_batch_dispatch_us_p50":       batchDispatch["p50"],
		"radar_event_batch_dispatch_us_p95":       batchDispatch["p95"],
		"radar_events_by_iid_top_n":               top,
		"raw_beast_batches_received_total":        m.rawBeastBatchesReceivedTotal,
		"raw_beast_frames_received_total":         m.rawBeastFramesReceivedTotal,
		"raw_beast_frames_decoded_total":          m.rawBeastFramesDecodedTotal,
		"raw_beast_decode_errors_total":           m.rawBeastDecodeErrorsTotal,
		"raw_beast_df11_extracted_total":          m.rawBeastDF11ExtractedTotal,
		"raw_beast_batch_size_p50":                rawBeastBatchSize["p50"],
		"raw_beast_batch_size_p95":                rawBeastBatchSize["p95"],
		"raw_beast_batch_size_max":                rawBeastBatchSize["max"],
		"raw_beast_decode_us_p50":                 rawBeastDecode["p50"],
		"raw_beast_decode_us_p95":                 rawBeastDecode["p95"],
		"raw_beast_df_counts":                     cloneStringCounts(m.rawBeastDFCounts),
		"raw_beast_df11_iids_top_n":               rawBeastTop,
		"radar_event_ingest_hint":                 ingestHint,
	}
}

func percentileSummary(values []float64) map[string]float64 {
	if len(values) == 0 {
		return map[string]float64{"p50": 0.0, "p95": 0.0, "p99": 0.0, "max": 0.0}
	}
	sort.Float64s(values)
	n := len(values)
	return map[string]float64{
		"p50": values[minInt(n-1, int(float64(n)*0.50))],
		"p95": values[minInt(n-1, int(float64(n)*0.95))],
		"p99": values[minInt(n-1, int(float64(n)*0.99))],
		"max": values[n-1],
	}
}

func topIIDCounts(counts map[uint8]uint64, limit int) []map[string]uint64 {
	type pair struct {
		iid   uint8
		count uint64
	}
	items := make([]pair, 0, len(counts))
	for iid, count := range counts {
		items = append(items, pair{iid: iid, count: count})
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].count == items[j].count {
			return items[i].iid < items[j].iid
		}
		return items[i].count > items[j].count
	})
	if len(items) > limit {
		items = items[:limit]
	}
	out := make([]map[string]uint64, 0, len(items))
	for _, item := range items {
		out = append(out, map[string]uint64{
			"iid":   uint64(item.iid),
			"count": item.count,
		})
	}
	return out
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func cloneStringCounts(in map[string]uint64) map[string]uint64 {
	out := make(map[string]uint64, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}

func itoa(value int) string {
	if value == 0 {
		return "0"
	}
	digits := [20]byte{}
	pos := len(digits)
	for value > 0 {
		pos--
		digits[pos] = byte('0' + (value % 10))
		value /= 10
	}
	return string(digits[pos:])
}
