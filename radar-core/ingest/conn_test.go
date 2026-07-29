package ingest

import (
	"net"
	"reflect"
	"testing"
	"time"

	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
	"github.com/caiusseverus/adsb-dashboard/radar-core/rawbeast"
)

type fakeRawBeastDecoder struct {
	results []rawbeast.DecodedFrame
	frames  []protocol.RawBeastFrame
}

func (f *fakeRawBeastDecoder) DecodeBatch(frames []protocol.RawBeastFrame) []rawbeast.DecodedFrame {
	f.frames = append([]protocol.RawBeastFrame(nil), frames...)
	out := make([]rawbeast.DecodedFrame, len(f.results))
	copy(out, f.results)
	return out
}

func TestListenerServeConnRecordsRadarEventMetrics(t *testing.T) {
	listener := NewListener("/tmp/unused.sock", Handlers{}, nil)
	handled := make(chan uint8, 1)
	listener.handlers.OnRadarEvent = func(msg *protocol.RadarEvent) {
		handled <- msg.IID
	}

	server, client := net.Pipe()
	defer client.Close()
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		listener.serveConn(server, stop)
	}()

	payload, err := protocol.Encode(&protocol.RadarEvent{
		MsgType:   protocol.MsgRadarEvent,
		ArrivalUS: 123.0,
		IID:       7,
		ICAO:      0xABCDEF,
	})
	if err != nil {
		t.Fatalf("encode radar event: %v", err)
	}
	if err := protocol.WriteFrame(client, payload); err != nil {
		t.Fatalf("write frame: %v", err)
	}

	select {
	case iid := <-handled:
		if iid != 7 {
			t.Fatalf("handler iid=%d want 7", iid)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for handler")
	}

	client.Close()
	<-done

	exported := listener.Metrics().Export()
	if exported["radar_events_received_total"].(uint64) != 1 {
		t.Fatalf("received=%v want 1", exported["radar_events_received_total"])
	}
	if exported["radar_events_decoded_total"].(uint64) != 1 {
		t.Fatalf("decoded=%v want 1", exported["radar_events_decoded_total"])
	}
	if exported["radar_events_dispatch_total"].(uint64) != 1 {
		t.Fatalf("dispatch=%v want 1", exported["radar_events_dispatch_total"])
	}
}

func TestListenerServeConnRecordsRadarEventDecodeErrors(t *testing.T) {
	listener := NewListener("/tmp/unused.sock", Handlers{}, nil)

	server, client := net.Pipe()
	defer client.Close()
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		listener.serveConn(server, stop)
	}()

	payload, err := protocol.Encode(map[string]interface{}{
		"t": protocol.MsgRadarEvent,
		"a": 123.0,
		"i": "bad",
		"c": 0xABCDEF,
	})
	if err != nil {
		t.Fatalf("encode malformed radar event: %v", err)
	}
	if err := protocol.WriteFrame(client, payload); err != nil {
		t.Fatalf("write frame: %v", err)
	}

	client.Close()
	<-done

	exported := listener.Metrics().Export()
	if exported["radar_events_received_total"].(uint64) != 1 {
		t.Fatalf("received=%v want 1", exported["radar_events_received_total"])
	}
	if exported["radar_events_decode_errors_total"].(uint64) != 1 {
		t.Fatalf("decode_errors=%v want 1", exported["radar_events_decode_errors_total"])
	}
	if exported["radar_events_decoded_total"].(uint64) != 0 {
		t.Fatalf("decoded=%v want 0", exported["radar_events_decoded_total"])
	}
}

func TestListenerServeConnRecordsDispatchErrorsWithoutSwallowingPanic(t *testing.T) {
	listener := NewListener("/tmp/unused.sock", Handlers{}, nil)
	listener.handlers.OnRadarEvent = func(msg *protocol.RadarEvent) {
		panic("boom")
	}

	server, client := net.Pipe()
	defer client.Close()
	stop := make(chan struct{})
	done := make(chan interface{}, 1)
	go func() {
		defer func() {
			done <- recover()
		}()
		listener.serveConn(server, stop)
	}()

	payload, err := protocol.Encode(&protocol.RadarEvent{
		MsgType:   protocol.MsgRadarEvent,
		ArrivalUS: 123.0,
		IID:       9,
		ICAO:      0x123456,
	})
	if err != nil {
		t.Fatalf("encode radar event: %v", err)
	}
	if err := protocol.WriteFrame(client, payload); err != nil {
		t.Fatalf("write frame: %v", err)
	}

	recovered := <-done
	if recovered == nil {
		t.Fatal("expected panic to propagate")
	}

	exported := listener.Metrics().Export()
	if exported["radar_events_received_total"].(uint64) != 1 {
		t.Fatalf("received=%v want 1", exported["radar_events_received_total"])
	}
	if exported["radar_events_decoded_total"].(uint64) != 1 {
		t.Fatalf("decoded=%v want 1", exported["radar_events_decoded_total"])
	}
	if exported["radar_events_dispatch_errors_total"].(uint64) != 1 {
		t.Fatalf("dispatch_errors=%v want 1", exported["radar_events_dispatch_errors_total"])
	}
	if exported["radar_events_dispatch_total"].(uint64) != 0 {
		t.Fatalf("dispatch=%v want 0", exported["radar_events_dispatch_total"])
	}
}

func TestListenerServeConnDispatchesRadarEventBatchInOrder(t *testing.T) {
	listener := NewListener("/tmp/unused.sock", Handlers{}, nil)
	var got []float64
	listener.handlers.OnRadarEvent = func(msg *protocol.RadarEvent) {
		got = append(got, msg.ArrivalUS)
	}

	server, client := net.Pipe()
	defer client.Close()
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		listener.serveConn(server, stop)
	}()

	payload, err := protocol.Encode(&protocol.RadarEventBatch{
		MsgType: protocol.MsgRadarEventBatch,
		Count:   3,
		Events: []protocol.RadarEvent{
			{MsgType: protocol.MsgRadarEvent, ArrivalUS: 100.0, IID: 7, ICAO: 0xAAAAAA},
			{MsgType: protocol.MsgRadarEvent, ArrivalUS: 101.0, IID: 9, ICAO: 0xBBBBBB},
			{MsgType: protocol.MsgRadarEvent, ArrivalUS: 102.0, IID: 7, ICAO: 0xCCCCCC},
		},
	})
	if err != nil {
		t.Fatalf("encode batch: %v", err)
	}
	if err := protocol.WriteFrame(client, payload); err != nil {
		t.Fatalf("write batch: %v", err)
	}

	client.Close()
	<-done

	if !reflect.DeepEqual(got, []float64{100.0, 101.0, 102.0}) {
		t.Fatalf("order=%v", got)
	}
	exported := listener.Metrics().Export()
	if exported["radar_event_batches_received"].(uint64) != 1 {
		t.Fatalf("batches_received=%v want 1", exported["radar_event_batches_received"])
	}
	if exported["radar_event_batch_events_received"].(uint64) != 3 {
		t.Fatalf("batch_events_received=%v want 3", exported["radar_event_batch_events_received"])
	}
	if exported["radar_events_received_total"].(uint64) != 3 {
		t.Fatalf("received=%v want 3", exported["radar_events_received_total"])
	}
	if exported["radar_events_dispatch_total"].(uint64) != 3 {
		t.Fatalf("dispatch=%v want 3", exported["radar_events_dispatch_total"])
	}
}

func TestHandleRadarEventBatchPreservesPrefixMetricsOnPanic(t *testing.T) {
	listener := NewListener("/tmp/unused.sock", Handlers{}, nil)
	handled := 0
	listener.handlers.OnRadarEvent = func(_ *protocol.RadarEvent) {
		handled++
		if handled == 2 {
			panic("boom")
		}
	}
	batch := &protocol.RadarEventBatch{
		MsgType: protocol.MsgRadarEventBatch,
		Count:   3,
		Events: []protocol.RadarEvent{
			{MsgType: protocol.MsgRadarEvent, ArrivalUS: 100.0, IID: 7, ICAO: 0xAAAAAA},
			{MsgType: protocol.MsgRadarEvent, ArrivalUS: 101.0, IID: 7, ICAO: 0xBBBBBB},
			{MsgType: protocol.MsgRadarEvent, ArrivalUS: 102.0, IID: 7, ICAO: 0xCCCCCC},
		},
	}

	var recovered interface{}
	func() {
		defer func() {
			recovered = recover()
		}()
		listener.handleRadarEventBatch(batch, 30, 15)
	}()

	if recovered == nil {
		t.Fatal("expected batch handler panic to propagate")
	}
	exported := listener.Metrics().Export()
	if got := exported["radar_events_dispatch_total"].(uint64); got != 1 {
		t.Fatalf("successful dispatches=%d want 1", got)
	}
	if got := exported["radar_events_dispatch_errors_total"].(uint64); got != 1 {
		t.Fatalf("dispatch errors=%d want 1", got)
	}
	if got := exported["radar_event_batch_dispatch_errors_total"].(uint64); got != 1 {
		t.Fatalf("batch dispatch errors=%d want 1", got)
	}
}

func TestListenerServeConnRecordsRadarEventBatchDecodeErrors(t *testing.T) {
	listener := NewListener("/tmp/unused.sock", Handlers{}, nil)

	server, client := net.Pipe()
	defer client.Close()
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		listener.serveConn(server, stop)
	}()

	payload, err := protocol.Encode(map[string]interface{}{
		"t": protocol.MsgRadarEventBatch,
		"e": []map[string]interface{}{
			{"t": protocol.MsgRadarEvent, "a": 123.0, "i": "bad", "c": 0xABCDEF},
		},
		"n": 1,
	})
	if err != nil {
		t.Fatalf("encode malformed batch: %v", err)
	}
	if err := protocol.WriteFrame(client, payload); err != nil {
		t.Fatalf("write frame: %v", err)
	}

	client.Close()
	<-done

	exported := listener.Metrics().Export()
	if exported["radar_event_batch_decode_errors_total"].(uint64) != 1 {
		t.Fatalf("batch_decode_errors=%v want 1", exported["radar_event_batch_decode_errors_total"])
	}
	if exported["radar_events_received_total"].(uint64) != 0 {
		t.Fatalf("received=%v want 0", exported["radar_events_received_total"])
	}
}

func TestListenerServeConnPreservesPerIIDOrderAcrossBatchAndSingleEvent(t *testing.T) {
	listener := NewListener("/tmp/unused.sock", Handlers{}, nil)
	byIID := map[uint8][]float64{}
	listener.handlers.OnRadarEvent = func(msg *protocol.RadarEvent) {
		byIID[msg.IID] = append(byIID[msg.IID], msg.ArrivalUS)
	}

	server, client := net.Pipe()
	defer client.Close()
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		listener.serveConn(server, stop)
	}()

	batchPayload, err := protocol.Encode(&protocol.RadarEventBatch{
		MsgType: protocol.MsgRadarEventBatch,
		Count:   3,
		Events: []protocol.RadarEvent{
			{MsgType: protocol.MsgRadarEvent, ArrivalUS: 100.0, IID: 7, ICAO: 0xAAAAAA},
			{MsgType: protocol.MsgRadarEvent, ArrivalUS: 200.0, IID: 8, ICAO: 0xBBBBBB},
			{MsgType: protocol.MsgRadarEvent, ArrivalUS: 101.0, IID: 7, ICAO: 0xCCCCCC},
		},
	})
	if err != nil {
		t.Fatalf("encode batch: %v", err)
	}
	if err := protocol.WriteFrame(client, batchPayload); err != nil {
		t.Fatalf("write batch: %v", err)
	}

	singlePayload, err := protocol.Encode(&protocol.RadarEvent{
		MsgType:   protocol.MsgRadarEvent,
		ArrivalUS: 102.0,
		IID:       7,
		ICAO:      0xDDDDDD,
	})
	if err != nil {
		t.Fatalf("encode single event: %v", err)
	}
	if err := protocol.WriteFrame(client, singlePayload); err != nil {
		t.Fatalf("write single event: %v", err)
	}

	client.Close()
	<-done

	if !reflect.DeepEqual(byIID[7], []float64{100.0, 101.0, 102.0}) {
		t.Fatalf("iid7 order=%v", byIID[7])
	}
	if !reflect.DeepEqual(byIID[8], []float64{200.0}) {
		t.Fatalf("iid8 order=%v", byIID[8])
	}
}

func TestListenerServeConnRecordsRawBeastShadowMetrics(t *testing.T) {
	listener := NewListener("/tmp/unused.sock", Handlers{}, nil)
	decoder := &fakeRawBeastDecoder{
		results: []rawbeast.DecodedFrame{
			{DF: 11, IID: 7, ICAO: 0xAAAAAA, DecodeOK: true, Event: &protocol.RadarEvent{MsgType: protocol.MsgRadarEvent, ArrivalUS: 100.0, IID: 7, ICAO: 0xAAAAAA}},
			{DF: 17, DecodeOK: true},
			{DecodeOK: false},
		},
	}
	listener.rawBeastDecoder = decoder

	server, client := net.Pipe()
	defer client.Close()
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		listener.serveConn(server, stop)
	}()

	payload, err := protocol.Encode(&protocol.RawBeastFrameBatch{
		MsgType: protocol.MsgRawBeastFrameBatch,
		Count:   3,
		Frames: []protocol.RawBeastFrame{
			{Payload: []byte{0x01}, Signal: 1, Timestamp: 1},
			{Payload: []byte{0x02}, Signal: 2, Timestamp: 2},
			{Payload: []byte{0x03}, Signal: 3, Timestamp: 3},
		},
	})
	if err != nil {
		t.Fatalf("encode raw beast batch: %v", err)
	}
	if err := protocol.WriteFrame(client, payload); err != nil {
		t.Fatalf("write raw beast batch: %v", err)
	}

	client.Close()
	<-done

	if len(decoder.frames) != 3 {
		t.Fatalf("decoded frames=%d want 3", len(decoder.frames))
	}
	exported := listener.Metrics().Export()
	if exported["raw_beast_batches_received_total"].(uint64) != 1 {
		t.Fatalf("raw_beast_batches_received_total=%v want 1", exported["raw_beast_batches_received_total"])
	}
	if exported["raw_beast_frames_received_total"].(uint64) != 3 {
		t.Fatalf("raw_beast_frames_received_total=%v want 3", exported["raw_beast_frames_received_total"])
	}
	if exported["raw_beast_frames_decoded_total"].(uint64) != 2 {
		t.Fatalf("raw_beast_frames_decoded_total=%v want 2", exported["raw_beast_frames_decoded_total"])
	}
	if exported["raw_beast_decode_errors_total"].(uint64) != 1 {
		t.Fatalf("raw_beast_decode_errors_total=%v want 1", exported["raw_beast_decode_errors_total"])
	}
	if exported["raw_beast_df11_extracted_total"].(uint64) != 1 {
		t.Fatalf("raw_beast_df11_extracted_total=%v want 1", exported["raw_beast_df11_extracted_total"])
	}
}
