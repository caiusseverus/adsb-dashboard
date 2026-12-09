package main

// Shadow multi-sweep site fit. It collects recent sweeps per IID, fits them in
// the background and appends the outcome to a local log. Nothing it computes is
// sent to the backend or used by the operational solver.

import (
	"encoding/json"
	"log/slog"
	"os"
	"slices"
	"sync"
	"time"

	"github.com/caiusseverus/adsb-dashboard/radar-core/fm"
	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
	"github.com/caiusseverus/adsb-dashboard/radar-core/sitefit"
)

const (
	siteFitMaxSweeps   = 256
	siteFitMinSweeps   = 32
	siteFitMinNew      = 32
	siteFitMaxAge      = 60 * time.Minute
	siteFitInterval    = 10 * time.Minute // per IID
	siteFitPoll        = 5 * time.Second
	siteFitIdleFactor  = 3 // idle after a fit, as a multiple of its duration
	siteFitMaxLogBytes = 10 << 20
)

type siteFitSweep struct {
	at    time.Time
	sweep sitefit.Sweep
}

type siteFitIID struct {
	sweeps     []siteFitSweep
	fresh      int // sweeps added since the last fit
	lastFit    time.Time
	generation uint64
}

type siteFitJob struct {
	iid        uint8
	generation uint64
	sweeps     []sitefit.Sweep
}

type siteFitShadow struct {
	path         string
	mu           sync.Mutex
	iids         map[uint8]*siteFitIID
	rxLat, rxLon float64
}

type siteFitRecord struct {
	At             time.Time `json:"at"`
	IID            uint8     `json:"iid"`
	Sweeps         int       `json:"sweeps"`
	MedianAircraft int       `json:"median_aircraft"`
	Seconds        float64   `json:"fit_seconds"`
	sitefit.Result
}

// newSiteFitShadow returns nil, which disables all collection, without a path.
func newSiteFitShadow(path string) *siteFitShadow {
	if path == "" {
		return nil
	}
	return &siteFitShadow{path: path, iids: map[uint8]*siteFitIID{}}
}

func (s *siteFitShadow) add(frame *protocol.FrameReady, receiver fm.ReceiverGeometry, now time.Time) {
	if s == nil || !receiver.Present {
		return
	}
	sweep, ok := sitefit.NewSweep(frame, receiver.Lat, receiver.Lon)
	if !ok {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if receiver.Lat != s.rxLat || receiver.Lon != s.rxLon {
		for _, state := range s.iids {
			state.clear()
		}
		s.rxLat, s.rxLon = receiver.Lat, receiver.Lon
	}
	state := s.iids[frame.IID]
	if state == nil {
		state = &siteFitIID{}
		s.iids[frame.IID] = state
	}
	state.sweeps = append(state.sweeps, siteFitSweep{now, sweep})
	if excess := len(state.sweeps) - siteFitMaxSweeps; excess > 0 {
		state.sweeps = slices.Delete(state.sweeps, 0, excess)
	}
	state.fresh++
}

func (st *siteFitIID) clear() {
	st.sweeps, st.fresh, st.lastFit = nil, 0, time.Time{}
	st.generation++
}

// clear forgets an IID after a reset or a rotation-family change.
func (s *siteFitShadow) clear(iid uint8) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if state := s.iids[iid]; state != nil {
		state.clear()
	}
}

// take returns the eligible IID that has waited longest.
func (s *siteFitShadow) take(now time.Time) (siteFitJob, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var chosen *siteFitIID
	var chosenIID uint8
	for iid, state := range s.iids {
		expired := 0
		for expired < len(state.sweeps) && now.Sub(state.sweeps[expired].at) > siteFitMaxAge {
			expired++
		}
		state.sweeps = slices.Delete(state.sweeps, 0, expired)
		if len(state.sweeps) < siteFitMinSweeps || state.fresh < siteFitMinNew ||
			(!state.lastFit.IsZero() && now.Sub(state.lastFit) < siteFitInterval) {
			continue
		}
		if chosen == nil || state.lastFit.Before(chosen.lastFit) ||
			(state.lastFit.Equal(chosen.lastFit) && iid < chosenIID) {
			chosen, chosenIID = state, iid
		}
	}
	if chosen == nil {
		return siteFitJob{}, false
	}
	chosen.fresh, chosen.lastFit = 0, now
	job := siteFitJob{iid: chosenIID, generation: chosen.generation, sweeps: make([]sitefit.Sweep, len(chosen.sweeps))}
	for i, entry := range chosen.sweeps {
		job.sweeps[i] = entry.sweep
	}
	return job, true
}

func (s *siteFitShadow) current(job siteFitJob) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.iids[job.iid].generation == job.generation
}

// fit evaluates one job and logs it, unless the IID was cleared meanwhile.
func (s *siteFitShadow) fit(job siteFitJob) {
	started := time.Now()
	result, ok := sitefit.Evaluate(job.sweeps)
	if !ok || !s.current(job) {
		return
	}
	aircraft := make([]int, len(job.sweeps))
	for i, sweep := range job.sweeps {
		aircraft[i] = sweep.Aircraft()
	}
	slices.Sort(aircraft)
	record := siteFitRecord{
		At: time.Now().UTC(), IID: job.iid, Sweeps: len(job.sweeps),
		MedianAircraft: aircraft[len(aircraft)/2], Seconds: time.Since(started).Seconds(), Result: result,
	}
	if err := s.write(record); err != nil {
		slog.Warn("radar-core: site fit log write failed", "error", err)
	}
}

func (s *siteFitShadow) write(record siteFitRecord) error {
	return appendJSONLine(s.path, record)
}

// appendJSONLine appends one record to the log, rotating it at the size limit.
func appendJSONLine(path string, record any) error {
	if info, err := os.Stat(path); err == nil && info.Size() >= siteFitMaxLogBytes {
		if err := os.Rename(path, path+".1"); err != nil {
			return err
		}
	}
	file, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	encodeErr := json.NewEncoder(file).Encode(record)
	closeErr := file.Close()
	if encodeErr != nil {
		return encodeErr
	}
	return closeErr
}

// run fits one IID at a time and idles in proportion to the work done.
func (s *siteFitShadow) run(stop <-chan struct{}) {
	wait := siteFitPoll
	for {
		select {
		case <-stop:
			return
		case <-time.After(wait):
		}
		wait = siteFitPoll
		if job, ok := s.take(time.Now()); ok {
			started := time.Now()
			s.fit(job)
			wait = max(wait, siteFitIdleFactor*time.Since(started))
		}
	}
}
