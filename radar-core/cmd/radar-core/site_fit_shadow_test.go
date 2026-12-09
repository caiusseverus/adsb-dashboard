package main

import (
	"bufio"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/caiusseverus/adsb-dashboard/radar-core/fm"
	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

var siteFitReceiver = fm.ReceiverGeometry{Lat: 50, Lon: 10, Present: true}

func siteFitFrame(iid uint8) *protocol.FrameReady {
	frame := &protocol.FrameReady{IID: iid, PeriodS: 4, RefLat: 51, RefLon: 11, RefArrivalUS: 1e9}
	for i := 0; i < 3; i++ {
		frame.Observations = append(frame.Observations, protocol.FrameObservation{
			Lat: 50.5 + float64(i)*0.4, Lon: 9 + float64(i), ArrivalUS: 1e9 + float64(i+1)*5e5,
		})
	}
	return frame
}

func addSiteFitFrames(s *siteFitShadow, iid uint8, count int, at time.Time) {
	for i := 0; i < count; i++ {
		s.add(siteFitFrame(iid), siteFitReceiver, at)
	}
}

func TestSiteFitShadowDisabledWithoutPath(t *testing.T) {
	s := newSiteFitShadow("")
	if s != nil {
		t.Fatal("expected disabled")
	}
	s.add(siteFitFrame(1), siteFitReceiver, time.Now())
	s.clear(1)
}

func TestSiteFitShadowEligibility(t *testing.T) {
	s := newSiteFitShadow("unused")
	now := time.Now()
	addSiteFitFrames(s, 7, siteFitMinSweeps-1, now)
	if _, ok := s.take(now); ok {
		t.Fatal("too few sweeps")
	}
	addSiteFitFrames(s, 7, 1, now)
	job, ok := s.take(now)
	if !ok || job.iid != 7 || len(job.sweeps) != siteFitMinSweeps {
		t.Fatalf("unexpected job %+v %v", job.iid, ok)
	}
	addSiteFitFrames(s, 7, siteFitMinNew, now)
	if _, ok := s.take(now.Add(siteFitInterval - time.Second)); ok {
		t.Fatal("refitted too soon")
	}
	if _, ok := s.take(now.Add(siteFitInterval)); !ok {
		t.Fatal("expected a refit")
	}
	if _, ok := s.take(now.Add(2 * siteFitInterval)); ok {
		t.Fatal("refitted without new sweeps")
	}
}

func TestSiteFitShadowBoundsAndExpiry(t *testing.T) {
	s := newSiteFitShadow("unused")
	now := time.Now()
	addSiteFitFrames(s, 7, siteFitMaxSweeps+10, now)
	if got := len(s.iids[7].sweeps); got != siteFitMaxSweeps {
		t.Fatalf("ring holds %d", got)
	}
	if _, ok := s.take(now.Add(siteFitMaxAge + time.Second)); ok || len(s.iids[7].sweeps) != 0 {
		t.Fatal("expired sweeps were kept")
	}
}

func TestSiteFitShadowClearAndReceiverChange(t *testing.T) {
	s := newSiteFitShadow("unused")
	now := time.Now()
	addSiteFitFrames(s, 7, siteFitMinSweeps, now)
	job, _ := s.take(now)
	s.clear(7)
	if s.current(job) || len(s.iids[7].sweeps) != 0 {
		t.Fatal("clear must discard sweeps and in-flight work")
	}
	addSiteFitFrames(s, 7, 5, now)
	s.add(siteFitFrame(9), fm.ReceiverGeometry{Lat: 52, Lon: 10, Present: true}, now)
	if len(s.iids[7].sweeps) != 0 || len(s.iids[9].sweeps) != 1 {
		t.Fatal("a receiver change must discard earlier sweeps")
	}
}

func TestSiteFitShadowLogsAndRotates(t *testing.T) {
	path := filepath.Join(t.TempDir(), "fit.ndjson")
	if err := os.WriteFile(path, make([]byte, siteFitMaxLogBytes), 0o600); err != nil {
		t.Fatal(err)
	}
	s := newSiteFitShadow(path)
	now := time.Now()
	addSiteFitFrames(s, 7, siteFitMinSweeps, now)
	job, _ := s.take(now)
	s.fit(job)
	if _, err := os.Stat(path + ".1"); err != nil {
		t.Fatal("expected rotation:", err)
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	var record map[string]any
	if !scanner.Scan() || json.Unmarshal(scanner.Bytes(), &record) != nil {
		t.Fatal("expected one JSON record")
	}
	for _, key := range []string{"iid", "sweeps", "median_aircraft", "fit", "halves_km", "usable", "timing_share"} {
		if _, ok := record[key]; !ok {
			t.Fatal("missing", key)
		}
	}
}

// The worker must feed the shadow fit for every IID while tracing only the
// selected ones, and must leave both off by default.
func TestFMWorkerFeedsSiteFitShadow(t *testing.T) {
	e := newEngine()
	if e.siteFit != nil {
		t.Fatal("shadow fit must be off without its environment variable")
	}
	e.siteFit = newSiteFitShadow(filepath.Join(t.TempDir(), "fit.ndjson"))
	e.siteTrace = configuredSiteAcquisitionTrace(filepath.Join(t.TempDir(), "trace.json"), "7")
	e.fmState.SetReceiver(siteFitReceiver.Lat, siteFitReceiver.Lon)
	stop := make(chan struct{})
	defer close(stop)
	go e.runFMWorker(stop)
	e.fmQueue <- siteFitFrame(7)
	e.fmQueue <- siteFitFrame(9)
	deadline := time.Now().Add(5 * time.Second)
	for {
		e.siteFit.mu.Lock()
		fed := e.siteFit.iids[7] != nil && e.siteFit.iids[9] != nil
		e.siteFit.mu.Unlock()
		if fed {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("shadow fit did not receive both frames")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := e.siteTraceSnapshot().IIDs; len(got) != 1 || len(got[7].Frames) != 1 {
		t.Fatalf("unexpected trace: %d IIDs", len(got))
	}
}
