package main

import (
	"testing"
	"time"

	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
	"github.com/caiusseverus/adsb-dashboard/radar-core/sitefit"
	"github.com/caiusseverus/adsb-dashboard/radar-core/spacing"
)

// Simulate a job that passed the initial generation check, then spent the
// reset doing its strict retry/refit. Both its outputs and its deferred status
// update must be dropped, without consuming a new-generation pending count.
func TestFamilyCommitChecksGenerationAfterRefit(t *testing.T) {
	s := newFamilyShadow("", "1", nil)
	s.iids[7] = &familyIID{}
	s.iids[9] = &familyIID{}
	job := familyJob{iid: 7, period: 4}
	s.enqueueLocked(job)
	s.enqueueLocked(familyJob{iid: 9})
	s.work = searchWork{busy: true, iid: 7, fit: true}
	s.last[7] = &lastSearch{}
	s.settled[7] = true
	if !s.current(job) {
		t.Fatal("job should be current")
	}
	ready := make(chan struct{})
	finished := make(chan struct{})
	sent := 0
	check := func() {
		if s.mu.TryLock() {
			s.mu.Unlock()
			t.Error("reset can interleave with commit")
		}
		sent++
	}
	coord := 0.0
	pending := &pendingFitFingerprint{message: &protocol.RadarFingerprint{FitLat: &coord, FitLon: &coord}}
	s.send = func(*protocol.SiteFit) { check() }
	s.sendPrint = func(*protocol.RadarFingerprint) { check() }
	go func() {
		defer close(finished)
		<-ready
		s.publishFit(job, &protocol.SiteFit{}, pending)
		s.fitted(job, "usable")
	}()
	s.clear(7)
	if len(s.queue) != 1 || s.queue[0].iid != 9 || s.pending[9] != 1 || s.work.busy || s.last[7] != nil || s.settled[7] {
		t.Fatal("reset did not isolate queued work and latest status by code")
	}
	next := job
	next.generation++
	s.enqueueLocked(next)
	s.last[7] = &lastSearch{at: time.Now()}
	close(ready)
	<-finished
	if sent != 0 || s.pending[7] != 1 || len(s.last[7].outcomes) > 0 {
		t.Fatal("stale fit, print or outcome published")
	}
	s.publishFit(next, &protocol.SiteFit{}, pending)
	if sent != 2 {
		t.Fatal("valid fit/print not published")
	}
}

// Pause after the final histogram has been computed. Publish on the same
// generation after setKnown replaces the list. No wall-clock race required.
func TestFitPublicationRechecksNamedEvidenceAfterKnownListChanges(t *testing.T) {
	for _, tc := range []struct {
		name  string
		saved []savedPattern
		want  int64
	}{
		{"removed", nil, 0},
		{"same ID now has a different fingerprint", []savedPattern{{track: 11, period: 4, pattern: steadyPattern(6.8)}}, 0},
		{"another ID now matches", []savedPattern{{track: 22, period: 4, pattern: steadyPattern(9.83)}}, 0},
		{"new rival", []savedPattern{{track: 11, period: 4, pattern: steadyPattern(9.83)}, {track: 22, period: 4, pattern: steadyPattern(9.83)}}, 0},
		{"equivalent reconstructed list", []savedPattern{{track: 11, period: 4, pattern: steadyPattern(9.83)}}, 11},
		{"unrelated track added", []savedPattern{{track: 11, period: 4, pattern: steadyPattern(9.83)}, {track: 22, period: 5, pattern: steadyPattern(6.8)}}, 11},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newFamilyShadow("", "1", nil)
			s.iids[7] = &familyIID{}
			s.setKnown(7, &knownRadars{saved: []savedPattern{{track: 11, period: 4, pattern: steadyPattern(9.83)}}})
			job := familyJob{iid: 7, attributedTrack: 11, kept: make([]famBurst, 100)}
			own := allIndexes(len(job.kept))
			for i := range job.kept {
				job.kept[i].gaps = spacing.NewGaps([]float64{9830, 19660})
			}
			now := time.Now()
			rejected := prepareFitFingerprint(job, 4, own, now, sitefit.Result{})
			usable := prepareFitFingerprint(job, 4, own, now, sitefit.Result{Usable: true, Fit: sitefit.Fit{Lat: 51, Lon: 0}})
			if rejected == nil || rejected.message.RadarID != 11 || usable == nil || usable.message.RadarID != 11 {
				t.Fatal("fixture did not prepare named evidence")
			}
			s.setKnown(7, &knownRadars{saved: tc.saved})
			var got []*protocol.RadarFingerprint
			var fit *protocol.SiteFit
			s.sendPrint = func(fp *protocol.RadarFingerprint) { got = append(got, fp) }
			s.send = func(f *protocol.SiteFit) { fit = f }
			s.publishFit(job, nil, rejected)
			if tc.want == 0 && len(got) != 0 || tc.want != 0 && (len(got) != 1 || got[0].RadarID != tc.want) {
				t.Fatalf("failed-fit result with stale or compatible evidence: %+v", got)
			}
			got = nil
			s.publishFit(job, &protocol.SiteFit{Lat: 51}, usable)
			if fit == nil || fit.Lat != 51 || len(got) != 1 || got[0].RadarID != tc.want || got[0].FitLat == nil || *got[0].FitLat != 51 {
				t.Fatalf("usable fit should retain correctly attributed site evidence, got fit=%+v prints=%+v", fit, got)
			}
		})
	}
}
