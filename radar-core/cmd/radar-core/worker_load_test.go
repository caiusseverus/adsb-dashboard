package main

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

func TestHealthReportsFullSolverQueue(t *testing.T) {
	e := newEngine()
	for i := 0; i < cap(e.fmQueue)+3; i++ {
		e.enqueueFMFrame(&protocol.FrameReady{IID: 7, FrameIndex: uint32(i)})
	}
	health := e.buildHealth()
	if int(health.QueueDepth) != cap(e.fmQueue) {
		t.Fatalf("queue depth=%d, want %d", health.QueueDepth, cap(e.fmQueue))
	}
	if health.DropCount != 3 {
		t.Fatalf("drop count=%d, want 3", health.DropCount)
	}
}

func TestHealthReportsSolverBusyTime(t *testing.T) {
	e := newEngine()
	e.siteFit = newSiteFitShadow(filepath.Join(t.TempDir(), "fit.ndjson"))
	e.fmState.SetReceiver(siteFitReceiver.Lat, siteFitReceiver.Lon)
	if got := e.buildHealth().SolverBusyS; got != 0 {
		t.Fatalf("busy time before any frame=%v, want 0", got)
	}
	stop := make(chan struct{})
	defer close(stop)
	go e.runFMWorker(stop)
	e.enqueueFMFrame(siteFitFrame(7))
	deadline := time.Now().Add(5 * time.Second)
	for e.buildHealth().SolverBusyS <= 0 {
		if time.Now().After(deadline) {
			t.Fatal("solver busy time never advanced")
		}
		time.Sleep(5 * time.Millisecond)
	}
}
