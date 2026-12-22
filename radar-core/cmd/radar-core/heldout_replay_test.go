package main

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/caiusseverus/adsb-dashboard/radar-core/burst"
)

// Replay with target bursts observed outside the reference engine. No synthetic
// trailing clock tick is added. The last unclosed bursts remain unobserved.
func TestHeldoutObservationReplay(t *testing.T) {
	folder := os.Getenv("LOCALISE_HOLDOUT")
	if folder == "" {
		t.Skip("requires private replay folder")
	}
	data, err := os.ReadFile(filepath.Join(folder, "targets"))
	if err != nil {
		t.Fatal(err)
	}
	targets := make(map[uint32]bool)
	for _, token := range strings.Fields(string(data)) {
		id, err := strconv.ParseUint(token, 10, 24)
		if err != nil || id == 0 {
			t.Fatal("invalid address")
		}
		targets[uint32(id)] = true
	}
	if len(targets) == 0 {
		t.Fatal("empty cohort")
	}
	run := func(stream ...*observationStream) replayBaseline {
		s := &blindSurvey{targets: targets, positions: map[uint32]time.Time{}, builders: map[uint8]*burst.Builder{}}
		t.Setenv("SURVEY_OUT", filepath.Join(t.TempDir(), "survey.csv"))
		return replayWithSurvey(t, filepath.Join(folder, "blind.csv"), os.Getenv("LOCALISE_REPLAY_RADARS"), s, stream...)
	}
	off := run()
	file, err := os.OpenFile(filepath.Join(folder, "blind.ndjson"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	s := newObservationStream()
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		s.deliver(stop, func(data []byte) error {
			_, err := file.Write(append(data, '\n'))
			return err
		})
	}()
	defer func() { close(stop); <-done }()
	on := run(s)
	for len(s.queue) > 0 {
		time.Sleep(time.Millisecond)
	}
	if on != off || s.lost.Load() != 0 || s.seq <= on.Bursts {
		t.Fatalf("capture parity failed: %+v %+v loss %d events %d", off, on, s.lost.Load(), s.seq)
	}
	t.Logf("paired counters identical, %d reference bursts, %d total events", on.Bursts, s.seq)
}
