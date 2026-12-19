package main

import (
	"runtime/debug"
	"testing"
	"time"

	rcconfig "github.com/caiusseverus/adsb-dashboard/radar-core/config"
	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

func TestFitASAPRealScheduler(t *testing.T) {
	cfg := rcconfig.Defaults()
	cfg.HasReceiver, cfg.ReceiverLat, cfg.ReceiverLon = true, famRx[0], famRx[1]
	defer rcconfig.SetForTest(cfg)()
	s := newFamilyShadow("", "1", nil)
	e := &engine{siteFamilies: s}
	now := time.Now()
	base := now.Add(-famMinSpan - time.Minute)
	feedSharedCode(s, 7, []famRadar{{51.3, 11.7, 4.0, nil}}, 300, base)
	st := s.iids[7]
	st.nextDue = now.Add(famSettledInterval)
	s.settled[7] = true
	if s.step(now) != 0 {
		t.Fatal("default bypassed mature cooldown")
	}
	sendConfig(t, e, "FIT_AS_SOON_AS_ELIGIBLE", "true")
	if !s.status(now).FitASAP || s.status(now).IdleFactor != 0 {
		t.Fatal("ASAP not enabled")
	}

	completed := make(chan struct{}, 1)
	s.send = func(*protocol.SiteFit) {
		select {
		case completed <- struct{}{}:
		default:
		}
	}
	// Race instrumentation slows the real solver. Keep the independent
	// wake-up bound below identical in both builds.
	fitTimeout := 45 * time.Second
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, setting := range info.Settings {
			if setting.Key == "-race" && setting.Value == "true" {
				fitTimeout = 2 * time.Minute
			}
		}
	}
	stop, stopped := make(chan struct{}), make(chan struct{})
	go func() { defer close(stopped); s.run(stop) }()
	select {
	case <-completed:
	case <-time.After(fitTimeout):
		close(stop)
		<-stopped
		t.Fatalf("wire toggle did not promptly wake, schedule and complete a real queued fit: %+v", s.last[7])
	}
	close(stop)
	<-stopped
	if st.lastAttempt.Sub(now) >= siteFitPoll {
		t.Fatal("worker waited for an idle poll despite toggle wake")
	}
	if s.step(now) != 0 {
		t.Fatal("unchanged evidence searched twice")
	}
	n := len(st.bursts)
	fresh := famBurst{settledBasis: legacyFamilyWall, centroidUS: st.inputEndUS + 1, wall: float64(now.Unix())}
	for i := 0; i < famMinFamilyBursts-1; i++ {
		fresh.centroidUS++
		st.bursts = append(st.bursts, fresh)
	}
	for i := 0; i < famMinFamilyBursts; i++ {
		st.bursts = append(st.bursts, famBurst{centroidUS: fresh.centroidUS + 1})
	}
	if s.step(now) != 0 {
		t.Fatal("too little new positioned evidence triggered retry")
	}
	st.bursts = st.bursts[:n+famMinFamilyBursts-1]
	fresh.centroidUS++
	st.bursts = append(st.bursts, fresh)
	if _, ok := s.due(now); !ok {
		t.Fatal("fresh positioned evidence did not bypass cooldown")
	}
	sendConfig(t, e, "FIT_AS_SOON_AS_ELIGIBLE", "false")
	if s.status(now).FitASAP || s.step(now) != 0 {
		t.Fatal("normal cooldown was not restored")
	}
}

func TestFitASAPDoesNotRetryUnchangedSibling(t *testing.T) {
	s := newFamilyShadow("", "1", nil)
	s.iids[4] = &familyIID{generation: 9}
	bursts := []famBurst{{icao: 1, centroidUS: 1}, {icao: 2, centroidUS: 2}}
	first := familyJob{iid: 4, generation: 9, period: 4, kept: bursts}
	if !s.recordFitInput(first) || !s.recordFitInput(first) {
		t.Fatal("legacy cadence should not suppress a planned fit")
	}
	if len(s.iids[4].fitInputs) != 0 {
		t.Fatal("disabled path populated candidate fingerprint cache")
	}
	s.setFitASAP(true)
	if !s.recordFitInput(first) {
		t.Fatal("first opted-in candidate was excluded")
	}
	sibling := first
	sibling.period += .001
	if s.recordFitInput(sibling) {
		t.Fatal("period rounding let an unchanged burst set through")
	}
	sibling.split = true
	if !s.recordFitInput(sibling) {
		t.Fatal("parent plan suppressed split-family validation")
	}
	sibling.split = false
	sibling.kept = []famBurst{{icao: 1, centroidUS: 1}, {icao: 2, centroidUS: 3}}
	if !s.recordFitInput(sibling) {
		t.Fatal("changed evidence was suppressed")
	}
	s.clear(4)
	if s.recordFitInput(first) {
		t.Fatal("old-generation input survived reset")
	}
	first.generation++
	if !s.recordFitInput(first) {
		t.Fatal("fresh generation inherited old input history")
	}
}

func TestFitASAPFairnessAndInitialEvidence(t *testing.T) {
	s := newFamilyShadow("", "1", nil)
	s.setFitASAP(true)
	now := time.Unix(1_800_000_000, 0)
	states := []*familyIID{{}, {}}
	for i, state := range states {
		s.iids[uint8(i)] = state
		state.bursts = make([]famBurst, famMinBursts)
		for j := range state.bursts {
			state.bursts[j].wall = float64(now.Unix()) - famMinSpan.Seconds()
		}
	}
	if _, ok := s.due(now); ok {
		t.Fatal("unpositioned initial bursts triggered search")
	}
	for _, state := range states {
		for i := range state.bursts[:famMinFamilyBursts] {
			state.bursts[i].settledBasis = legacyFamilyWall
		}
	}
	states[0].lastAttempt = now
	s.settled[1] = true
	if iid, ok := s.due(now); !ok || iid != 1 {
		t.Fatalf("eligible settled code starved by recently run IID: %d %v", iid, ok)
	}
}

func TestFitASAPReceiverEditFencesBeforeNextEligibleSearch(t *testing.T) {
	cfg := rcconfig.Defaults()
	cfg.ReceiverLatSet, cfg.ReceiverLonSet, cfg.HasReceiver = true, true, true
	cfg.ReceiverLat, cfg.ReceiverLon = famRx[0], famRx[1]
	defer rcconfig.SetForTest(cfg)()
	s := newFamilyShadow("", "1", nil)
	e := &engine{siteFamilies: s}
	s.rx, s.rxSet = famRx, true
	state := &familyIID{
		bursts:        []famBurst{{icao: 10, centroidUS: 50, settledBasis: legacyFamilyWall}},
		searchedInput: true, inputEndUS: 50, generation: 9,
	}
	s.iids[7] = state
	old := familyJob{iid: 7, generation: 9}
	sendConfig(t, e, "FIT_AS_SOON_AS_ELIGIBLE", true)
	sendConfig(t, e, "RECEIVER_LAT", famRx[0])
	if !s.current(old) {
		t.Fatal("unchanged receiver coordinate invalidated input")
	}
	sendConfig(t, e, "FIT_AS_SOON_AS_ELIGIBLE", false)
	sendConfig(t, e, "FIT_AS_SOON_AS_ELIGIBLE", true)
	if !s.current(old) || !state.searchedInput {
		t.Fatal("off/on failed to retain still-current evidence boundary")
	}
	sendConfig(t, e, "RECEIVER_LAT", famRx[0]+1)
	// Emulate prepare finishing due() on the old receiver proposal.
	s.prepare(7, famRx, time.Now())
	if s.rx[0] != famRx[0]+1 || state.generation != 10 || s.last[7] != nil {
		t.Fatal("stale receiver proposal rewound the active coordinates")
	}
	sendConfig(t, e, "RECEIVER_LAT", famRx[0])
	if state.generation != 11 || s.current(old) || state.searchedInput || len(state.bursts) != 0 {
		t.Fatal("receiver coordinate edits did not fence old generation")
	}
}

func TestFitASAPPublicationAndDiscoveryFenceAfterDisable(t *testing.T) {
	cfg := rcconfig.Defaults()
	cfg.ReceiverLatSet, cfg.ReceiverLonSet, cfg.HasReceiver = true, true, true
	cfg.ReceiverLat, cfg.ReceiverLon = famRx[0], famRx[1]
	defer rcconfig.SetForTest(cfg)()
	s := newFamilyShadow("", "1", nil)
	e := &engine{siteFamilies: s}
	s.rx, s.rxSet = famRx, true
	now := time.Now()
	s.iids[7] = &familyIID{generation: 9}
	s.known[7] = knownRadars{periods: []float64{4}}
	sendConfig(t, e, "FIT_AS_SOON_AS_ELIGIBLE", true)
	_, _, _, old := s.snapshotForSearch(7, famRx, false)
	report, fp := &protocol.SiteFit{}, &pendingFitFingerprint{message: &protocol.RadarFingerprint{FitLat: new(float64), FitLon: new(float64)}}
	sent := 0
	count := func() {
		if s.mu.TryLock() {
			s.mu.Unlock()
			t.Error("publication queue callback ran outside generation fence")
		}
		sent++
	}
	s.send = func(*protocol.SiteFit) { count() }
	s.sendPrint = func(*protocol.RadarFingerprint) { count() }
	s.publishFit(old, report, fp)
	if sent != 2 {
		t.Fatal("current fit and fingerprint were not both published")
	}

	sendConfig(t, e, "FIT_AS_SOON_AS_ELIGIBLE", false)
	sendConfig(t, e, "RECEIVER_LAT", famRx[0]+1)
	sendConfig(t, e, "RECEIVER_LAT", famRx[0])
	s.publishFit(old, report, fp)
	if sent != 2 {
		t.Fatal("stale in-flight opt-in fit or fingerprint published after disable")
	}
	if s.commitSearch(old, now, 200, []float64{4}, []string{"queued"}, true, []familyJob{old}) ||
		s.settled[7] || s.last[7] != nil || s.pending[7] != 0 || len(s.queue) != 0 {
		t.Fatal("stale opt-in discovery changed legacy state after disable")
	}
}

func TestFitASAPRetiredJobAccounting(t *testing.T) {
	s := newFamilyShadow("", "1", nil)
	s.iids[7] = &familyIID{generation: 9}
	s.receiverEpoch = 2
	s.pending[7] = 1
	s.last[7] = &lastSearch{}
	job := familyJob{iid: 7, generation: 8, guarded: true, receiverEpoch: 1}
	s.fitted(job, "superseded fit")
	if s.pending[7] != 1 {
		t.Fatal("retired IID consumed new work")
	}
	job.generation = 9
	s.fitted(job, "superseded fit")
	if s.pending[7] != 0 || len(s.last[7].outcomes) != 0 {
		t.Fatal("retired receiver work leaked or published")
	}
}
