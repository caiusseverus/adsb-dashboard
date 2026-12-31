package main

import (
	"bufio"
	"encoding/json"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	rcconfig "github.com/caiusseverus/adsb-dashboard/radar-core/config"
	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
	"github.com/caiusseverus/adsb-dashboard/radar-core/sitefit"
)

// quietBursts is one radar heard on a quiet code, in short runs of turns from
// each of 40 aircraft, placed already, on the wall clock from base.
func quietBursts(seed int64, lat, lon float64, base time.Time, seconds float64, replies int) []famBurst {
	const period = 4.0
	rng := rand.New(rand.NewSource(seed))
	start := float64(base.UnixNano()) / 1e9
	gaps := make([]float64, replies-1)
	for i := range gaps {
		gaps[i] = 5000
	}
	var out []famBurst
	for icao := range 40 {
		pLat, pLon := 48.5+rng.Float64()*4, 7.5+rng.Float64()*6
		delay := (sitefit.DistanceKM(lat, lon, pLat, pLon) + sitefit.DistanceKM(pLat, pLon, famRx[0], famRx[1])) / 299792.458
		answering := 0 // turns left of a run: aircraft answer for a few turns, then not for long
		for n := 0; float64(n)*period < seconds; n++ {
			if rng.Float64() < 0.002 {
				answering = 6
			}
			answering--
			if answering < 0 || rng.Float64() > 0.6 {
				continue
			}
			t := float64(n)*period + period*famTurn(lat, lon, pLat, pLon) + delay + rng.NormFloat64()*0.003
			b := newFamBurst(uint32(0xA00000+icao), (t+1000)*1e6, start+t, gaps)
			b.setPosition(pLat, pLon, legacyFamilyWall)
			out = append(out, b)
		}
	}
	slices.SortFunc(out, func(a, b famBurst) int {
		if a.wall < b.wall {
			return -1
		}
		return 1
	})
	return out
}

type longBench struct {
	*familyShadow
	base time.Time
	sent []*protocol.SiteFit
}

func newLongBench(t *testing.T, mode string) *longBench {
	t.Helper()
	cfg := rcconfig.Defaults()
	cfg.HasReceiver, cfg.ReceiverLat, cfg.ReceiverLon = true, famRx[0], famRx[1]
	t.Cleanup(rcconfig.SetForTest(cfg))
	t.Setenv("RADAR_CORE_SITE_FIT_LONG", mode)
	b := &longBench{familyShadow: newFamilyShadow(filepath.Join(t.TempDir(), "fit.ndjson"), "1", nil), base: time.Unix(1_800_000_000, 0)}
	b.send = func(msg *protocol.SiteFit) { b.sent = append(b.sent, msg) }
	return b
}

func (b *longBench) hold(iid uint8, bursts []famBurst) { b.iids[iid] = &familyIID{bursts: bursts} }

func (b *longBench) logged(t *testing.T) (out []longRecord) {
	t.Helper()
	file, err := os.Open(b.path)
	if err != nil {
		return nil
	}
	defer file.Close()
	for sc := bufio.NewScanner(file); sc.Scan(); {
		var r longRecord
		if err := json.Unmarshal(sc.Bytes(), &r); err != nil {
			t.Fatal(err)
		}
		if r.Kind == "long" {
			out = append(out, r)
		}
	}
	return out
}

const longLat, longLon = 51.3, 11.7

func TestALongFitPlacesARadarOnAQuietCode(t *testing.T) {
	b := newLongBench(t, "1")
	b.hold(7, quietBursts(1, longLat, longLon, b.base, 7200, 4))
	now := b.base.Add(2 * time.Hour)
	if _, ok := b.due(now); ok {
		t.Fatal("the ordinary search should not want so quiet a code")
	}
	if b.step(now) == 0 || len(b.sent) != 1 {
		t.Fatalf("want one fit sent, got %d", len(b.sent))
	}
	if km := sitefit.DistanceKM(b.sent[0].Lat, b.sent[0].Lon, longLat, longLon); km > 3 || b.sent[0].IID != 7 || b.sent[0].Model != sitefit.ModelVersion {
		t.Errorf("%.1f km from the radar: %+v", km, b.sent[0])
	}
	if log := b.logged(t); len(log) != 1 || !log[0].Reported || !log[0].Usable {
		t.Errorf("log: %+v", log)
	}
	code := b.status(now).Codes[0]
	if len(code.Outcomes) != 1 || code.Outcomes[0] != "usable (long fit)" || math.Abs(code.Periods[0]-4) > 0.01 || code.LastAt == 0 {
		t.Errorf("status: %+v", code)
	}
	if b.last[7] != nil || b.iids[7].searchedInput {
		t.Error("the ordinary search's record was touched")
	}
}

func TestALongFitGetsItsTurnWhileOrdinarySearchesWait(t *testing.T) {
	for _, asap := range []bool{false, true} {
		b := newLongBench(t, "1")
		b.setFitASAP(asap)
		b.hold(7, quietBursts(1, longLat, longLon, b.base, 7200, 4))
		busy := quietBursts(2, 50, 9, b.base, 7200, 4)
		for i := range famBusyBursts {
			x := newFamBurst(1, (8100+float64(i)/20)*1e6, float64(b.base.Unix())+7100+float64(i)/20, []float64{5000})
			x.setPosition(50, 10, legacyFamilyWall)
			busy = append(busy, x)
		}
		b.hold(9, busy)
		now := b.base.Add(2 * time.Hour)
		b.step(now)
		if len(b.sent) != 1 || b.sent[0].IID != 7 {
			t.Fatalf("asap %v: the long fit did not run first: %+v", asap, b.sent)
		}
		if b.step(now); !b.iids[9].searchedInput {
			t.Fatalf("asap %v: the ordinary search did not follow", asap)
		}
	}
}

func TestLongFitsOnOneCodeAreSpacedOut(t *testing.T) {
	b := newLongBench(t, "1")
	b.hold(7, quietBursts(1, longLat, longLon, b.base, 7200, 4))
	now := b.base.Add(2 * time.Hour)
	b.step(now)
	b.step(now.Add(famLongInterval - time.Minute))
	if len(b.sent) != 1 {
		t.Fatalf("%d fits within the interval", len(b.sent))
	}
	b.step(now.Add(famLongInterval))
	if len(b.sent) != 1 {
		t.Fatalf("%d fits: a second one on the very same bursts", len(b.sent))
	}
	// Three more hours of the radar, of which the ring keeps the last two.
	later := quietBursts(1, longLat, longLon, b.base, 5*3600, 4)
	b.iids[7].bursts = slices.DeleteFunc(later, func(x famBurst) bool { return x.wall < float64(b.base.Unix())+3*3600 })
	b.step(b.base.Add(5 * time.Hour))
	if len(b.sent) != 2 {
		t.Fatalf("%d fits once there are new bursts", len(b.sent))
	}
}

func TestLongFitsAreOnUnlessSwitchedOffAndLogOnlyInLogMode(t *testing.T) {
	for mode, want := range map[string]struct{ sent, logs int }{"": {1, 1}, "1": {1, 1}, "0": {0, 0}, "log": {0, 1}} {
		b := newLongBench(t, mode)
		b.hold(7, quietBursts(1, longLat, longLon, b.base, 7200, 4))
		b.step(b.base.Add(2 * time.Hour))
		if log := b.logged(t); len(b.sent) != want.sent || len(log) != want.logs || want.logs == 1 && (log[0].Reported != (want.sent == 1) || !log[0].Usable) {
			t.Errorf("mode %q: sent %d, logged %+v", mode, len(b.sent), log)
		}
	}
}

func TestALongFitDoesNotRepeatARadarTheOrdinaryFitPlaced(t *testing.T) {
	b := newLongBench(t, "1")
	b.hold(7, quietBursts(1, longLat, longLon, b.base, 7200, 4))
	now := b.base.Add(2 * time.Hour)
	b.publishFit(familyJob{iid: 7}, &protocol.SiteFit{IID: 7, PeriodS: 4.003, Lat: longLat, Lon: longLon + 0.1}, nil)
	b.sent = nil
	b.iids[7].long.placed[0].at = now.Add(-time.Hour)
	b.step(now)
	if log := b.logged(t); len(b.sent) != 0 || len(log) != 1 || !strings.Contains(log[0].Outcome, "placed already") {
		t.Fatalf("sent %d, log %+v", len(b.sent), log)
	}
	b.iids[7].long = longState{placed: []placedRadar{{4.003, longLat, longLon, now.Add(-famLongPlacedFor)}}}
	b.step(now)
	if len(b.sent) != 1 {
		t.Fatal("a placing long ago should not count")
	}
}

func TestCodesNotFitForALongFitAreLeftAlone(t *testing.T) {
	base := time.Unix(1_800_000_000, 0)
	busy := quietBursts(1, longLat, longLon, base, 7200, 4)
	for i := range famBusyBursts {
		b := newFamBurst(1, 0, float64(base.Unix())+7000+float64(i)/20, []float64{5000})
		b.setPosition(50, 10, legacyFamilyWall)
		busy = append(busy, b)
	}
	for name, bursts := range map[string][]famBurst{
		"busy":                   busy,
		"one reply a burst":      quietBursts(1, longLat, longLon, base, 7200, 1),
		"heard for under 1 hour": quietBursts(1, longLat, longLon, base.Add(70*time.Minute), 3000, 4),
		"too few bursts":         quietBursts(1, longLat, longLon, base, 7200, 4)[:sitefit.LongMinBursts-1],
	} {
		b := newLongBench(t, "1")
		b.hold(7, bursts)
		if iid, ok := b.longDue(base.Add(2 * time.Hour)); ok {
			t.Errorf("%s: code %d is due", name, iid)
		}
	}
}

func TestAResetForgetsTheLongSearch(t *testing.T) {
	b := newLongBench(t, "1")
	b.hold(7, quietBursts(1, longLat, longLon, b.base, 7200, 4))
	now := b.base.Add(2 * time.Hour)
	b.step(now)
	b.clear(7)
	st := b.iids[7]
	if len(st.bursts) != 0 || !st.long.nextDue.IsZero() || len(st.long.periods) != 0 {
		t.Fatalf("kept after a reset: %+v", st.long)
	}
	// A fit under way when the code is cleared is not reported.
	if outcome, sent := b.reportLong(familyJob{iid: 7}, sitefit.LongResult{Usable: true}, now, now); sent || outcome != "superseded fit" {
		t.Fatalf("%q, sent %v", outcome, sent)
	}
}

func TestQuietnessIsJudgedOnTheReceiverClockWhenThereIsOne(t *testing.T) {
	base := time.Unix(1_800_000_000, 0)
	st := &familyIID{bursts: quietBursts(1, longLat, longLon, base, 7200, 4), clock: &protocol.ClockGeneration{}}
	st.oldestS, st.latestS = st.bursts[0].centroidUS/1e6, st.bursts[len(st.bursts)-1].centroidUS/1e6
	for i := range st.bursts {
		st.bursts[i].wall = 0 // no use here
	}
	if !st.longReady(base.Add(2 * time.Hour)) {
		t.Fatal("not ready on receiver time")
	}
	st.oldestS = st.latestS - 600
	if st.longReady(base.Add(2 * time.Hour)) {
		t.Fatal("ready after ten minutes of receiver time")
	}
}
