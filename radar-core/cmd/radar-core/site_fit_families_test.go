package main

import (
	"bufio"
	"encoding/json"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
	"github.com/caiusseverus/adsb-dashboard/radar-core/sitefit"
)

// Synthetic geometry only; not any real receiver or radar.
var famRx = [2]float64{50, 10}

func famTurn(lat1, lon1, lat2, lon2 float64) float64 {
	a, b, c, d := lat1*math.Pi/180, lon1*math.Pi/180, lat2*math.Pi/180, lon2*math.Pi/180
	turn := math.Atan2(math.Sin(d-b)*math.Cos(c),
		math.Cos(a)*math.Sin(c)-math.Sin(a)*math.Cos(c)*math.Cos(d-b)) / (2 * math.Pi)
	if turn < 0 {
		turn++
	}
	return turn
}

type famRadar struct {
	lat, lon, period float64
	gapsMS           []float64 // reply gaps of every burst
}

// feedSharedCode feeds one IID with bursts from radars sharing its code, and
// fixes for the static aircraft every 2 s, on a common wall clock.
func feedSharedCode(s *familyShadow, iid uint8, radars []famRadar, seconds float64, base time.Time) {
	feedSharedCodeHeard(s, iid, radars, nil, seconds, base)
}

// feedSharedCodeHeard is feedSharedCode with each radar's share of sweeps
// heard per aircraft (0.7 where heard is nil).
func feedSharedCodeHeard(s *familyShadow, iid uint8, radars []famRadar, heard []float64, seconds float64, base time.Time) {
	rng := rand.New(rand.NewSource(7))
	type plane struct {
		icao     uint32
		lat, lon float64
	}
	var planes []plane
	for i := 0; i < 40; i++ {
		planes = append(planes, plane{uint32(0xA00000 + i), 50.5 + rng.Float64()*2, 9.5 + rng.Float64()*3})
	}
	start := float64(base.UnixNano()) / 1e9
	for _, p := range planes {
		for t := 0.0; t <= seconds+10; t += 2 {
			s.observePosition(p.icao, p.lat, p.lon, start+t)
		}
	}
	type burst struct {
		icao uint32
		t    float64
		gaps []float64
	}
	var bursts []burst
	for k, r := range radars {
		keep := 0.7
		if heard != nil {
			keep = heard[k]
		}
		gaps := make([]float64, len(r.gapsMS))
		for i, ms := range r.gapsMS {
			gaps[i] = ms * 1000
		}
		phase := rng.Float64() * r.period
		for _, p := range planes {
			delay := (sitefit.DistanceKM(r.lat, r.lon, p.lat, p.lon) + sitefit.DistanceKM(p.lat, p.lon, famRx[0], famRx[1])) / 299792.458
			for n := 0; float64(n)*r.period < seconds; n++ {
				if rng.Float64() > keep {
					continue
				}
				bursts = append(bursts, burst{p.icao, float64(n)*r.period + phase + r.period*famTurn(r.lat, r.lon, p.lat, p.lon) + delay, gaps})
			}
		}
	}
	for _, b := range bursts {
		if b.t < 0 || b.t > seconds {
			continue
		}
		// The burst's own time is the anchor, so its wall time is exact.
		s.observeBurst(iid, b.icao, (b.t+1000)*1e6, (b.t+1000)*1e6, base.Add(time.Duration(b.t*float64(time.Second))), b.gaps)
	}
}

func readFamilyLog(t *testing.T, path string) (discovery []discoveryRecord, families []familyRecord) {
	t.Helper()
	file, err := os.Open(path)
	if err != nil {
		return nil, nil
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	scanner.Buffer(nil, 1<<20)
	for scanner.Scan() {
		var kind struct{ Kind string }
		if err := json.Unmarshal(scanner.Bytes(), &kind); err != nil {
			t.Fatal(err)
		}
		switch kind.Kind {
		case "discovery":
			var d discoveryRecord
			if err := json.Unmarshal(scanner.Bytes(), &d); err != nil {
				t.Fatal(err)
			}
			discovery = append(discovery, d)
		case "family":
			var f familyRecord
			if err := json.Unmarshal(scanner.Bytes(), &f); err != nil {
				t.Fatal(err)
			}
			families = append(families, f)
		}
	}
	return discovery, families
}

func TestFamilyShadowDisabled(t *testing.T) {
	for _, path := range []string{"", "log"} {
		if s := newFamilyShadow(path, "0", nil); s != nil {
			t.Fatalf("expected disabled by 0 with log %q", path)
		}
	}
	for _, tc := range [][2]string{{"", ""}, {"", "1"}, {"log", ""}} {
		if s := newFamilyShadow(tc[0], tc[1], nil); !s.fits() {
			t.Fatalf("expected the search on for %v: it is how radars are found", tc)
		}
	}
	var s *familyShadow
	s.observePosition(1, 50, 10, 1)
	s.observeBurst(1, 1, 1, 1, time.Now(), nil)
	s.clear(1)
}

func TestFamilyInterpolate(t *testing.T) {
	fixes := []famFix{{ts: 10, lat: 50, lon: 10}, {ts: 12, lat: 52, lon: 12}, {ts: 30, lat: 53, lon: 13}}
	if lat, lon, ok := interpolate(fixes, 11); !ok || math.Abs(lat-51) > 1e-9 || math.Abs(lon-11) > 1e-9 {
		t.Fatalf("midpoint %v %v %v", lat, lon, ok)
	}
	for _, at := range []float64{9, 31, 20} { // before, after, inside a gap over the limit
		if _, _, ok := interpolate(fixes, at); ok {
			t.Fatalf("time %v must not resolve", at)
		}
	}
}

func TestFamilyShadowBoundsMemory(t *testing.T) {
	s := newFamilyShadow("unused", "1", nil)
	now := time.Now()
	for i := 0; i < famRingMax+10; i++ {
		s.observeBurst(3, 1, float64(i), 0, now, nil)
	}
	if n := len(s.iids[3].bursts); n > famRingMax {
		t.Fatalf("ring holds %d", n)
	}
	for i := 0; i < famFixMax+50; i++ {
		s.observePosition(9, 50, 10, float64(i)*2)
	}
	if n := len(s.fixes[9]); n > famFixMax {
		t.Fatalf("fix history holds %d", n)
	}
	s.observePosition(9, 51, 11, 1) // out of order: ignored
	if last := s.fixes[9][len(s.fixes[9])-1]; last.lat != 50 {
		t.Fatalf("out-of-order fix kept: %+v", last)
	}
}

func TestFamilyShadowForgetsSilentAircraft(t *testing.T) {
	s := newFamilyShadow("unused", "1", nil)
	for icao := uint32(1); icao <= 500; icao++ {
		s.observePosition(icao, 50, 10, 100)
	}
	later := 100 + famFixAge.Seconds() + 2*famFixSweepS
	s.observePosition(9999, 50, 10, later)
	if n := len(s.fixes); n != 1 {
		t.Fatalf("%d aircraft kept after they went silent, want 1", n)
	}
	s.observePosition(9999, 50, 10, later+5)
	if _, ok := s.fixes[9999]; !ok {
		t.Fatal("a reporting aircraft was dropped")
	}
}

func TestFamilyShadowFitsEachRadarSharingACode(t *testing.T) {
	path := filepath.Join(t.TempDir(), "fit.ndjson")
	s := newFamilyShadow(path, "1", nil)
	base := time.Unix(1_800_000_000, 0)
	radars := []famRadar{{51.3, 11.7, 4.0, nil}, {49.2, 8.4, 5.3, nil}}
	feedSharedCode(s, 7, radars, 300, base)

	if _, ok := s.due(base.Add(famMinSpan / 2)); ok {
		t.Fatal("due before its bursts reach back far enough")
	}
	if _, ok := s.due(base.Add(famMinSpan + time.Minute)); !ok {
		t.Fatal("expected the IID to be due")
	}
	if _, ok := s.due(base.Add(famMinSpan + 2*time.Minute)); ok {
		t.Fatal("searched again before the interval")
	}
	s.prepare(7, famRx, base)
	if len(s.queue) != 2 {
		t.Fatalf("expected two jobs, got %d", len(s.queue))
	}
	var sent []*protocol.SiteFit
	s.send = func(msg *protocol.SiteFit) { sent = append(sent, msg) }
	for _, job := range s.queue {
		s.fit(job)
	}
	discovery, families := readFamilyLog(t, path)
	if len(sent) != len(families) {
		t.Fatalf("sent %d fits, logged %d", len(sent), len(families))
	}
	for i, f := range families {
		m := sent[i]
		if f.Split == nil {
			t.Fatalf("a usable fit of one radar should split cleanly: %+v", f)
		}
		// The fit reports the radar's own period and bursts, from the split.
		if m.MsgType != protocol.MsgSiteFit || m.IID != 7 || m.PeriodS != f.Split.PeriodS || m.Lat != f.Fit.Lat ||
			m.Lon != f.Fit.Lon || int(m.Bursts) != f.Split.On || math.Abs(m.At-float64(f.At.UnixNano())/1e9) > 0.002 {
			t.Fatalf("sent %+v, logged %+v", m, f)
		}
		if f.Split.Share < 0.9 || f.Split.Off > f.Bursts/20 || len(f.Split.Found) != 0 {
			t.Fatalf("one radar per family, yet: %+v", *f.Split)
		}
	}
	if len(discovery) != 1 || discovery[0].Positioned < famMinBursts {
		t.Fatalf("discovery: %+v", discovery)
	}
	if len(families) != 2 {
		t.Fatalf("expected two family records, got %d", len(families))
	}
	for _, f := range families {
		if !f.Usable {
			t.Fatalf("period %.3f not usable: %+v", f.PeriodS, f.Result)
		}
		best := math.Inf(1)
		for _, r := range radars {
			best = min(best, sitefit.DistanceKM(f.Fit.Lat, f.Fit.Lon, r.lat, r.lon))
		}
		if best > 1 {
			t.Fatalf("period %.3f fitted %.2f km from the nearest radar", f.PeriodS, best)
		}
	}
}

func TestFamilyShadowDropsFitsAfterClear(t *testing.T) {
	path := filepath.Join(t.TempDir(), "fit.ndjson")
	s := newFamilyShadow(path, "1", nil)
	base := time.Unix(1_800_000_000, 0)
	feedSharedCode(s, 7, []famRadar{{51.3, 11.7, 4.0, nil}}, 300, base)
	s.due(base)
	s.prepare(7, famRx, base)
	if len(s.queue) == 0 {
		t.Fatal("expected a job")
	}
	s.clear(7)
	for _, job := range s.queue {
		s.fit(job)
	}
	if _, families := readFamilyLog(t, path); len(families) != 0 {
		t.Fatalf("a cleared IID must not log fits: %+v", families)
	}
}

func TestFamilyShadowSendsOnlyUsableFits(t *testing.T) {
	s := newFamilyShadow(filepath.Join(t.TempDir(), "fit.ndjson"), "1", nil)
	base := time.Unix(1_800_000_000, 0)
	feedSharedCode(s, 7, []famRadar{{51.3, 11.7, 4.0, nil}}, 300, base)
	s.due(base)
	s.prepare(7, famRx, base)
	if len(s.queue) != 1 {
		t.Fatalf("expected one job, got %d", len(s.queue))
	}
	// The second half sees the radar elsewhere, so the halves disagree.
	job := s.queue[0]
	half := len(job.sweeps) / 2
	s2 := newFamilyShadow("unused", "1", nil)
	feedSharedCode(s2, 7, []famRadar{{49.2, 8.4, 4.0, nil}}, 300, base)
	s2.path = s.path
	s2.due(base)
	s2.prepare(7, famRx, base)
	job.sweeps = append(slices.Clone(job.sweeps[:half]), s2.queue[0].sweeps[half:]...)
	// Bursts at random times line up with no site, so nothing is split off and refitted.
	rng := rand.New(rand.NewSource(9))
	job.obs = slices.Clone(job.obs)
	for i := range job.obs {
		job.obs[i].T = rng.Float64() * 300
	}
	s.send = func(msg *protocol.SiteFit) { t.Fatalf("sent an unusable fit: %+v", msg) }
	s.fit(job)
	if _, families := readFamilyLog(t, s.path); len(families) != 1 || families[0].Usable || families[0].Split != nil {
		t.Fatalf("expected one unusable fit, not split: %+v", families)
	}
}

func TestARefusedFitIsTriedAgainOnStrictMembers(t *testing.T) {
	// The family's fit is refused (its halves disagree: the second half's
	// sweeps are another radar's), but its strict members are the radar's own
	// bursts: they are fitted again, and that fit is used, logged and sent.
	path := filepath.Join(t.TempDir(), "fit.ndjson")
	s := newFamilyShadow(path, "1", nil)
	base := time.Unix(1_800_000_000, 0)
	radar := famRadar{51.3, 11.7, 4.0, nil}
	feedSharedCode(s, 7, []famRadar{radar}, 300, base)
	s.due(base)
	s.prepare(7, famRx, base)
	if len(s.queue) != 1 {
		t.Fatalf("expected one job, got %d", len(s.queue))
	}
	job := s.queue[0]
	s2 := newFamilyShadow("unused", "1", nil)
	feedSharedCode(s2, 7, []famRadar{{49.2, 8.4, 4.0, nil}}, 300, base)
	s2.due(base)
	s2.prepare(7, famRx, base)
	half := len(job.sweeps) / 2
	job.sweeps = append(slices.Clone(job.sweeps[:half]), s2.queue[0].sweeps[half:]...)
	job.strict = allIndexes(len(job.obs))[1:]
	var sent []*protocol.SiteFit
	s.send = func(msg *protocol.SiteFit) { sent = append(sent, msg) }
	s.fit(job)
	_, families := readFamilyLog(t, path)
	if len(families) != 1 || len(sent) != 1 {
		t.Fatalf("expected one family record and one fit sent, got %d and %d", len(families), len(sent))
	}
	f := families[0]
	if f.Strict == nil || f.Strict.FirstFit.Usable || f.Strict.Bursts != len(job.obs) || f.Bursts != len(job.obs)-1 {
		t.Fatalf("expected a refused first fit of %d bursts and a second on %d: %+v", len(job.obs), len(job.obs)-1, f.Strict)
	}
	if !f.Usable {
		t.Fatalf("the second try is not usable: %+v", f.Result)
	}
	if d := sitefit.DistanceKM(sent[0].Lat, sent[0].Lon, radar.lat, radar.lon); d > 1 {
		t.Fatalf("sent a fit %.2f km from the radar", d)
	}
}

func TestEngineFitsEachCodeOnceAndReportsRadars(t *testing.T) {
	e := newEngine()
	if !e.siteFamilies.fits() || e.siteFamilies.send == nil {
		t.Fatal("by default, with no log, expected fits per radar, reported to the backend")
	}
	t.Setenv("RADAR_CORE_SITE_FIT_PATH", filepath.Join(t.TempDir(), "fit.ndjson"))
	t.Setenv("RADAR_CORE_SITE_FIT_FAMILIES", "0")
	e = newEngine()
	if e.siteFamilies.fits() {
		t.Fatal("with the search off, expected no fits at all")
	}
}

func TestFamilyShadowReceiverChangeDropsBursts(t *testing.T) {
	s := newFamilyShadow("unused", "1", nil)
	base := time.Unix(1_800_000_000, 0)
	feedSharedCode(s, 7, []famRadar{{51.3, 11.7, 4.0, nil}}, 60, base)
	s.snapshot(7, famRx)
	if len(s.iids[7].bursts) == 0 {
		t.Fatal("bursts must survive a snapshot at the same receiver")
	}
	s.snapshot(7, [2]float64{51, 10})
	if len(s.iids[7].bursts) != 0 {
		t.Fatal("a moved receiver must drop earlier bursts")
	}
}

func TestFamilyShadowSeparatesRadarsTurningAtNearlyOneRate(t *testing.T) {
	if testing.Short() {
		t.Skip("about 40 s of fits")
	}
	path := filepath.Join(t.TempDir(), "fit.ndjson")
	s := newFamilyShadow(path, "1", nil)
	base := time.Unix(1_800_000_000, 0)
	// 0.15 % apart, as on code 7: the period search alone merges them.
	radars := []famRadar{{51.3, 11.7, 4.004, []float64{9.83}}, {49.2, 8.4, 4.010, []float64{6.45}}}
	feedSharedCode(s, 7, radars, 600, base)
	var sent []*protocol.SiteFit
	var prints []*protocol.RadarFingerprint
	s.send = func(msg *protocol.SiteFit) { sent = append(sent, msg) }
	s.sendPrint = func(fp *protocol.RadarFingerprint) { prints = append(prints, fp) }
	s.prepare(7, famRx, base)
	for len(s.queue) > 0 {
		s.step(base)
	}

	for _, want := range radars {
		var got *protocol.SiteFit
		for _, m := range sent {
			if sitefit.DistanceKM(m.Lat, m.Lon, want.lat, want.lon) < 2 {
				got = m
			}
		}
		if got == nil {
			t.Fatalf("radar at %.1f, %.1f not placed; sent %d fits: %+v", want.lat, want.lon, len(sent), sent)
		}
		if math.Abs(got.PeriodS-want.period) > 0.0003 {
			t.Errorf("radar at %.1f, %.1f: period %.5f, want %.3f", want.lat, want.lon, got.PeriodS, want.period)
		}
		var fp *protocol.RadarFingerprint
		for _, p := range prints {
			if math.Abs(p.PeriodS-got.PeriodS) < 1e-9 {
				fp = p
			}
		}
		if fp == nil || math.Abs(fp.SpacingMS-want.gapsMS[0]) > 0.1 {
			t.Errorf("radar at %.1f, %.1f: fingerprint %+v, want spacing %.2f ms", want.lat, want.lon, fp, want.gapsMS[0])
		}
	}
}

// Approach radars in North America nearly all turn at 4.61-4.63 s, and two on
// one code can be closer in period than a radar is to its own leftovers: only
// where a fit lands tells the second radar from the first again.
func TestTwoRadarsCloserInPeriodThanLeftoversAreBothPlaced(t *testing.T) {
	if testing.Short() {
		t.Skip("about a minute of fits")
	}
	path := filepath.Join(t.TempDir(), "fit.ndjson")
	s := newFamilyShadow(path, "1", nil)
	base := time.Unix(1_800_000_000, 0)
	radars := []famRadar{{51.3, 11.7, 4.0040, nil}, {49.2, 8.4, 4.0060, nil}} // 0.05 % apart
	feedSharedCodeHeard(s, 7, radars, []float64{0.9, 0.5}, 1800, base)
	var sent []*protocol.SiteFit
	s.send = func(msg *protocol.SiteFit) { sent = append(sent, msg) }
	s.prepare(7, famRx, base)
	for len(s.queue) > 0 {
		s.step(base)
	}
	for _, want := range radars {
		placed := 0
		for _, m := range sent {
			if sitefit.DistanceKM(m.Lat, m.Lon, want.lat, want.lon) < 2 {
				placed++
			}
		}
		if placed != 1 {
			t.Errorf("radar at %.1f, %.1f (%.4f s) sent %d times, want once; sent %+v", want.lat, want.lon, want.period, placed, sent)
		}
	}
	if len(sent) != len(radars) {
		t.Errorf("sent %d fits for %d radars: %+v", len(sent), len(radars), sent)
	}
	// Each fit has its own row in the Codes panel, near periods or not.
	usable := 0
	for i, outcome := range s.last[7].outcomes {
		switch outcome {
		case "usable":
			usable++
		case "queued", "found":
			t.Errorf("period %.4f left %q after its fit", s.last[7].periods[i], outcome)
		}
	}
	if usable != len(radars) {
		t.Errorf("%d usable outcomes for %d radars: %v %v", usable, len(radars), s.last[7].periods, s.last[7].outcomes)
	}
}

func TestARadarHiddenInTheLeftoversOfALeftoverRadarIsPlaced(t *testing.T) {
	if testing.Short() {
		t.Skip("about a minute of fits")
	}
	path := filepath.Join(t.TempDir(), "fit.ndjson")
	s := newFamilyShadow(path, "1", nil)
	base := time.Unix(1_800_000_000, 0)
	// As on code 7: within one window the three are one family. The first fit
	// places one radar, its leftovers the second, and only the second's
	// leftovers hold the third, 0.02 % from the second's period.
	radars := []famRadar{{51.3, 11.7, 4.0035, nil}, {49.2, 8.4, 4.0090, nil}, {52.1, 8.9, 4.0100, nil}}
	feedSharedCodeHeard(s, 7, radars, []float64{0.9, 0.5, 0.35}, 1800, base)
	var sent []*protocol.SiteFit
	s.send = func(msg *protocol.SiteFit) { sent = append(sent, msg) }
	s.prepare(7, famRx, base)
	for len(s.queue) > 0 {
		s.step(base)
	}
	_, families := readFamilyLog(t, path)
	for _, want := range radars {
		placed := false
		for _, m := range sent {
			placed = placed || sitefit.DistanceKM(m.Lat, m.Lon, want.lat, want.lon) < 2
		}
		if !placed {
			t.Errorf("radar at %.1f, %.1f (%.4f s) not placed; sent %+v", want.lat, want.lon, want.period, sent)
		}
	}
	deep := 0
	for _, f := range families {
		if f.SplitDepth == 2 && f.Usable && !f.SameAsParent {
			deep++
			if sitefit.DistanceKM(f.Fit.Lat, f.Fit.Lon, radars[2].lat, radars[2].lon) > 2 {
				t.Errorf("a fit two splits deep landed away from the hidden radar: %+v", f.Fit)
			}
		}
		if f.SplitDepth > famMaxSplitDepth {
			t.Errorf("searched deeper than %d: %+v", famMaxSplitDepth, f)
		}
	}
	if deep == 0 {
		t.Errorf("the hidden radar was not found two splits deep: %d family records", len(families))
	}
}

func TestAFitSplitOffARadarThatLandsOnItIsThatRadar(t *testing.T) {
	split := familyJob{split: true, depth: 1, ancestors: [][2]float64{{51.40, -3.365}}}
	if !sameAsParent(split, sitefit.Fit{Lat: 51.419, Lon: -3.366}) {
		t.Fatal("a split-off fit 2 km from its parent is the parent, its rate having wandered")
	}
	if sameAsParent(split, sitefit.Fit{Lat: 53.76, Lon: -3.007}) {
		t.Fatal("a split-off fit far from its parent is another radar")
	}
	if sameAsParent(familyJob{ancestors: split.ancestors}, sitefit.Fit{Lat: 51.40, Lon: -3.365}) {
		t.Fatal("only fits of split-off bursts are compared with a parent")
	}
}

func TestAFitSplitOffTwiceThatLandsOnTheFirstRadarIsThatRadar(t *testing.T) {
	twice := familyJob{split: true, depth: 2, ancestors: [][2]float64{{51.40, -3.365}, {52.30, -1.20}}}
	if !sameAsParent(twice, sitefit.Fit{Lat: 51.41, Lon: -3.37}) {
		t.Fatal("a fit of the second leftovers that lands on the first radar is that radar")
	}
	if !sameAsParent(twice, sitefit.Fit{Lat: 52.30, Lon: -1.21}) {
		t.Fatal("a fit of the second leftovers that lands on its parent is the parent")
	}
	if sameAsParent(twice, sitefit.Fit{Lat: 53.0, Lon: -2.0}) {
		t.Fatal("a fit far from both is another radar")
	}
}

func TestBurstsArePlacedOnceAndOutliveTheirFixes(t *testing.T) {
	s := newFamilyShadow(t.TempDir()+"/fits.ndjson", "1", nil)
	anchor := time.Unix(1000, 0)
	for i := 0; i <= 20; i++ { // aircraft 7 reports every second from 1000 s to 1020 s
		s.observePosition(7, 50+float64(i)*0.001, 1, 1000+float64(i))
	}
	s.observeBurst(3, 7, 5e6, 0, anchor, nil)            // at 1005 s: covered by fixes
	s.observeBurst(3, 8, 6e6, 0, anchor, nil)            // aircraft 8 has no fixes
	s.observeBurst(3, 7, 40e6, 0, anchor, nil)           // at 1040 s: too recent to settle
	s.observePosition(7, 50.02, 1, 1000+famFixSweepS+10) // the sweep settles before 1040 s

	bursts := s.iids[3].bursts
	if len(bursts) != 2 || !bursts[0].placed() || bursts[1].placed() {
		t.Fatalf("want the covered burst placed, the bare one dropped and the recent one waiting: %+v", bursts)
	}
	if lat, _ := bursts[0].settledPosition(); math.Abs(lat-50.005) > 1e-5 {
		t.Fatalf("placed at %v, want 50.005", lat)
	}
	delete(s.fixes, 7) // its fixes have aged out
	if lat, _, ok := bursts[0].position(s.fixes); !ok || math.Abs(lat-50.005) > 1e-5 {
		t.Fatal("a placed burst keeps its position without fixes")
	}
}

func TestAQuietCodeKeepsItsBurstsLonger(t *testing.T) {
	state := &familyIID{}
	add := func(n int, from, to float64) {
		for i := range n {
			state.bursts = append(state.bursts, famBurst{wall: from + (to-from)*float64(i)/float64(n)})
		}
	}
	hour := 3600.0
	add(1500, 0, 1.5*hour) // quiet: 1,000 bursts an hour
	add(500, 1.5*hour, 2*hour)
	state.trim()
	if len(state.bursts) != 2000 {
		t.Fatalf("a quiet code keeps up to %v: %d bursts", famQuietRingAge, len(state.bursts))
	}
	add(famBusyBursts, 2*hour, 2.4*hour) // now busy
	state.trim()
	if oldest := state.bursts[0].wall; oldest < 2.4*hour-famRingAge.Seconds()-1 {
		t.Fatalf("a busy code keeps only %v; oldest burst is from %.0f s", famRingAge, oldest)
	}
}

func TestAnAircraftCrossingTheDateLineStaysThere(t *testing.T) {
	lat, lon := interpolateBracket(detachedFamilyFix{10, 0, 179.995}, detachedFamilyFix{16, 0, -179.995}, 14)
	if lat != 0 || math.Abs(lon+179.998333) > 1e-5 {
		t.Fatalf("at 14 s: %v, %v; want longitude -179.998", lat, lon)
	}
}
