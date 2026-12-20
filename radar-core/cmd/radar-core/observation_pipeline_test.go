package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"math"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/caiusseverus/adsb-dashboard/radar-core/iid"
)

// One offline replay with a bounded queue, and a second with the branch
// disabled. The NDJSON sink is optional, exclusive and private.
func TestObservationPairedReplay(t *testing.T) {
	input, catalogue := os.Getenv("LOCALISE_REPLAY_CSV"), os.Getenv("LOCALISE_REPLAY_RADARS")
	if input == "" {
		input = "testdata/localise/epoch1.csv"
		catalogue = "testdata/localise/radars.json"
	}
	off := replayEpoch(t, input, catalogue)
	s := newObservationStream()
	var w *bufio.Writer
	if path := os.Getenv("LOCALISE_TEST_NDJSON"); path != "" {
		file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err != nil {
			t.Fatal(err)
		}
		defer file.Close()
		w = bufio.NewWriter(file)
	}
	summaries := map[string]int{}
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		s.deliver(stop, func(data []byte) error {
			var b observationBatch
			if err := json.Unmarshal(data, &b); err != nil {
				return err
			}
			for _, event := range b.Events {
				summaries[event.Reason]++
			}
			if w != nil {
				if _, err := w.Write(data); err != nil {
					return err
				}
				return w.WriteByte('\n')
			}
			return nil
		})
	}()
	on := replayWithSurvey(t, input, catalogue, nil, s)
	for len(s.queue) > 0 {
		time.Sleep(time.Millisecond)
	}
	close(stop)
	<-done
	if w != nil {
		if err := w.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	if off != on {
		t.Fatalf("production counters changed: %+v vs %+v", off, on)
	}
	var n uint64
	for _, count := range summaries {
		n += uint64(count)
	}
	if n+s.lost.Load() != on.Bursts || n == 0 {
		t.Fatalf("sent=%d lost=%d closed=%d", n, s.lost.Load(), on.Bursts)
	}
	t.Logf("sent=%d lost=%d reasons=%v", n, s.lost.Load(), summaries)
}

func TestObservationSnapshotAndReset(t *testing.T) {
	e := newEngine()
	defer e.writer.Close()
	stream := newObservationStream()
	e.observations = stream
	r := listedRadar{id: 9, periodS: 4, lat: 52, lon: 1, pinned: true, pattern: steadyPattern(9.83)}
	e.radarLists[7] = []listedRadar{r, {id: 11, periodS: 5, pattern: steadyPattern(6.8)}}
	e.reconcileEqualLanes(7)
	lane := e.equalLanes[7][0]
	lane.state.UseBeamOrigin(lane.origin)
	sync := iid.NewSyncState(7, 4, 1e6, 350, 1)
	sync.LastUpdated = time.Now()
	sync.LastUpdateEpochStrictGatePass = true
	sync.PeriodAgreesWithDF = true
	lane.state.Sync = sync
	before := *sync
	f := observationBurstAt(2)
	stream.capture(e, f)
	if !reflect.DeepEqual(before, *sync) {
		t.Fatal("observation mutated sync")
	}
	got := (<-stream.queue).event
	if got.Reason != "used" || got.Bearing == nil || math.Abs(*got.Bearing-80) > 1e-6 {
		t.Fatalf("%+v", got)
	}
	f.ReplyGapsUS[0] = 0
	if got.Gaps[0] != 9830 {
		t.Fatal("aliased burst")
	}
	lane.origin.Generation++
	if x := stream.decide(e, observationBurstAt(6)); x.Reason != "origin_changed" {
		t.Fatalf("%+v", x)
	}
	e.resetTimingLocked(0)
	if stream.epoch != 2 || len(stream.identity.recent) != 0 {
		t.Fatal("clock reset retained evidence")
	}
	sendConfig(t, e, "IID_RADARS:7", map[string]any{"tentative": 2})
	if stream.generation != 2 || stream.tentative[7] != 2 {
		t.Fatal("catalogue reset failed")
	}
}

func TestObservationQueueLoss(t *testing.T) {
	e := newEngine()
	defer e.writer.Close()
	s := newObservationStream()
	for i := range observationQueueSize + 7 {
		s.capture(e, observationBurstAt(float64(i)))
	}
	if len(s.queue) != observationQueueSize || s.lost.Load() != 7 {
		t.Fatal("queue did not shed overload")
	}
	stop := make(chan struct{})
	s.deliver(stop, func([]byte) error {
		if len(s.queue) == 0 {
			close(stop)
		}
		return errors.New("receiver down")
	})
	if s.lost.Load() != observationQueueSize+7 {
		t.Fatal("missing transport losses")
	}
}

func TestObservationSocket(t *testing.T) {
	path := filepath.Join(t.TempDir(), "obs")
	listener, err := net.ListenUnixgram("unixgram", &net.UnixAddr{Name: path, Net: "unixgram"})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	t.Setenv("LOCALISE_OBSERVATION_SOCKET", path)
	e := newEngine()
	defer e.writer.Close()
	stop := make(chan struct{})
	defer close(stop)
	e.startObservations(stop)
	if e.observations == nil {
		t.Fatal("sender disabled")
	}
	e.observations.capture(e, observationBurstAt(2))
	listener.SetReadDeadline(time.Now().Add(time.Second))
	buf := make([]byte, maxObservationBytes)
	n, err := listener.Read(buf)
	if err != nil {
		t.Fatal(err)
	}
	var b observationBatch
	if err := json.Unmarshal(buf[:n], &b); err != nil || b.Version != 1 || len(b.Events) != 1 || b.Events[0].Reason != "unlisted" {
		t.Fatalf("bad batch %s", buf[:n])
	}
}
