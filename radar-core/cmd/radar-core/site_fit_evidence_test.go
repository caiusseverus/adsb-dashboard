package main

import (
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
	"github.com/caiusseverus/adsb-dashboard/radar-core/sitefit"
)

func TestPublishedEvidenceFollowsPhaseSelection(t *testing.T) {
	base := time.Unix(1_800_000_000, 0)
	prepare := func(lat, lon float64) (*familyShadow, familyJob) {
		s := newFamilyShadow(t.TempDir()+"/fit.ndjson", "1", nil)
		feedSharedCode(s, 7, []famRadar{{lat, lon, 4, nil}}, 300, base)
		s.due(base)
		s.prepare(7, famRx, base)
		s.path = "" // independent of the optional debug log
		return s, s.queue[0]
	}
	for _, strict := range []bool{false, true} {
		s, job := prepare(51.3, 11.7)
		basis := job
		stage := "phase"
		if strict {
			_, other := prepare(49.2, 8.4)
			half := len(job.sweeps) / 2
			job.sweeps = append(slices.Clone(job.sweeps[:half]), other.sweeps[half:]...)
			job.strict = allIndexes(len(job.obs))[1:]
			var ok bool
			basis, ok = job.strictJob()
			if !ok {
				t.Fatal("missing strict candidate")
			}
			stage = "strict_phase"
		}
		initial, _ := sitefit.Evaluate(basis.sweeps)
		split, ok := sitefit.SplitByPhase(basis.obs, initial.Fit, basis.period)
		if !ok {
			t.Fatal("missing phase candidate")
		}
		var own []sitefit.Obs
		for _, i := range split.On {
			own = append(own, basis.obs[i])
		}
		sweeps, turns := sitefit.BestSweeps(own, split.PeriodS, famRx[0], famRx[1])
		sweeps = sweeps[max(0, len(sweeps)-famMaxSweeps):]
		result, _ := sitefit.Evaluate(sweeps)
		want, ok := sitefit.MeasureSupport(own, sweeps, turns, result)
		if !ok {
			t.Fatal("missing support")
		}
		s.clock = &protocol.ClockGeneration{Source: "fixture", Epoch: 2}
		var sent []*protocol.SiteFit
		s.send = func(m *protocol.SiteFit) { sent = append(sent, m) }
		s.fit(job)
		if len(sent) != 1 || sent[0].Evidence == nil {
			t.Fatalf("missing %s diagnostics: %+v", stage, sent)
		}
		m := sent[0]
		ev := m.Evidence
		if ev.Stage != stage || ev.Search == nil || *ev.Search != *job.searchWindow || ev.Cohort != [2]float64{own[0].T, own[len(own)-1].T} ||
			ev.Support != [2]float64{want.StartS, want.EndS} || ev.WeakUSM != want.WeakUSM || ev.Sweeps != len(sweeps) ||
			m.Clock != s.clock || m.Lat != result.Fit.Lat || m.Lon != result.Fit.Lon || m.LossS != result.Fit.LossS || int(m.Bursts) != len(own) {
			t.Fatalf("wrong %s evidence: %+v", stage, ev)
		}
		payload, err := protocol.Encode(m)
		if err != nil {
			t.Fatal(err)
		}
		decoded, err := protocol.Decode(payload)
		if err != nil || !reflect.DeepEqual(decoded, m) {
			t.Fatalf("wire round trip: %v %+v", err, decoded)
		}
		job.guarded = true
		job.receiverEpoch = s.receiverEpoch
		s.receiverEpoch++
		s.publishFit(job, m, nil)
		if len(sent) != 1 {
			t.Fatal("stale result crossed a reset")
		}
	}
}

func TestEvidenceForRetainedOriginal(t *testing.T) {
	job := failedPhaseRefitJob(false)
	s := newFamilyShadow(t.TempDir()+"/fit.ndjson", "1", nil)
	s.iids[job.iid] = &familyIID{}
	var got *protocol.SiteFit
	s.send = func(m *protocol.SiteFit) { got = m }
	s.fit(job)
	if got == nil || got.Evidence == nil || got.Evidence.Stage != "initial" || got.Evidence.Sweeps != len(job.sweeps) || got.Evidence.Search != nil {
		t.Fatalf("failed phase candidate displaced original diagnostics: %+v", got)
	}
}
