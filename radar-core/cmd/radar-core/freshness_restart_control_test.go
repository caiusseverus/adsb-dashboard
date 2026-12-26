package main

import (
	"bytes"
	"math"
	"sort"
	"testing"
	"time"

	rcclock "github.com/caiusseverus/adsb-dashboard/radar-core/clock"
	rcconfig "github.com/caiusseverus/adsb-dashboard/radar-core/config"
	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

// This is an in-process seeded worker control, independent of site discovery.
// Wall time is synthetic. Every arm sees the same immutable, tick-ordered replies.
const controlSeconds = 400
const controlRepliesPerBurst = 4
const controlStartTicks uint64 = 12_000_000_000
const controlHz uint64 = 12_000_000

type controlInput struct {
	points  []truthPoint
	radar   truthRadar
	rx      truthPoint
	replies []protocol.RadarEvent
}

func makeControlInput() controlInput {
	in := controlInput{radar: truthRadar{101, truthPoint{0, -30}, 4, .181, 9830}, rx: truthPoint{.2, -29.8}}
	for a := range 12 {
		az := 2 * math.Pi * (float64(a) + .25) / 12
		in.points = append(in.points, truthPoint{.6 * math.Cos(az), -30 + .65*math.Sin(az)})
	}
	for turn := -1; turn <= controlSeconds/4; turn++ {
		for i, pt := range in.points {
			for k := range controlRepliesPerBurst {
				tick := uint64(math.Round((truthCentroid(in.radar, in.rx, pt, turn) + (float64(k)-1.5)*in.radar.gapUS/1e6) * float64(controlHz)))
				if tick < controlStartTicks || tick >= controlStartTicks+controlSeconds*controlHz {
					continue
				}
				in.replies = append(in.replies, protocol.RadarEvent{MsgType: protocol.MsgRadarEvent, IID: truthIID, ICAO: 0xA11000 + uint32(i), ArrivalUS: float64(tick) / 12, Clock: &protocol.ReceiverClock{Version: 1, Source: truthClock, Epoch: truthEpoch, Raw: tick, Ticks: tick}})
			}
		}
	}
	sort.Slice(in.replies, func(i, j int) bool { return in.replies[i].Clock.Ticks < in.replies[j].Clock.Ticks })
	return in
}

type controlResult struct {
	ingress, positioned, olderThan15, bursts                  uint64
	fixesOffered, usableS, holdoverS, firstUsableS, recoveryS int
}

// Verify all emitted bursts were decoded before discarding a worker instance.
// The emitter writes a length prefix and payload separately; the last message
// can be incomplete while the writer is still running.
func collectControlBursts(t *testing.T, e *engine, wire *captureConn, expiry int) (uint64, uint64, uint64) {
	t.Helper()
	want := e.burstsFired.Load()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		var count, positioned, older uint64
		buf := bytes.NewReader(wire.Bytes())
		record := func(b *protocol.BurstFired) {
			count++
			if b.NReplies != controlRepliesPerBurst {
				t.Fatalf("synthetic burst has %d replies; want %d", b.NReplies, controlRepliesPerBurst)
			}
			if (b.Lat == nil) != (b.Lon == nil) || (b.Lat == nil) != (b.PosAgeS == nil) {
				t.Fatal("partial burst position")
			}
			if b.PosAgeS != nil {
				age := float64(*b.PosAgeS)
				if !(age >= 0 && age <= float64(expiry)) {
					t.Fatalf("burst outside requested freshness bound: age=%v expiry=%d", age, expiry)
				}
				if age > 15 {
					older++
				}
				positioned++
			}
		}
		for buf.Len() > 0 {
			p, err := protocol.ReadFrame(buf)
			if err != nil {
				break
			}
			m, err := protocol.Decode(p)
			if err != nil {
				t.Fatal(err)
			}
			switch v := m.(type) {
			case *protocol.BurstFired:
				record(v)
			case *protocol.BurstFiredBatch:
				for i := range v.Events {
					record(&v.Events[i])
				}
			}
		}
		if count == want && want > 0 {
			return count, positioned, older
		}
	}
	t.Fatalf("lost wire evidence: expected %d closed bursts", want)
	return 0, 0, 0
}

func runFreshnessArm(t *testing.T, in *controlInput, expiry, restartAt int) controlResult {
	t.Helper()
	wall := time.Unix(1_800_100_000, 0)
	clock := rcclock.NewManual(wall)
	restore := rcclock.Set(clock)
	defer restore()
	cfg := *rcconfig.Defaults()
	cfg.FrameReadyOutputEnabled = false
	restoreCfg := rcconfig.SetForTest(&cfg)
	defer restoreCfg()
	var e *engine
	var wire *captureConn
	start := func() {
		e = newEngine()
		t.Cleanup(e.writer.Close)
		wire = &captureConn{}
		e.writer.SetConn(wire)
		sendConfig(t, e, "RECEIVER_LAT", in.rx.lat)
		sendConfig(t, e, "RECEIVER_LON", in.rx.lon)
		sendConfig(t, e, "BURST_GAP_US", 45_000.)
		sendConfig(t, e, "IID_RADARS:7", configuredTruthList([]truthRadar{in.radar}, in.radar.point))
	}
	r := controlResult{firstUsableS: -1, recoveryS: -1}
	stop := func() {
		e.expireIdleBurstsAt(clock.Now().Add(burstExpiryIdleGrace)) // what has gone quiet but still waits
		n, p, old := collectControlBursts(t, e, wire, expiry)
		r.olderThan15 += old
		r.bursts += n
		r.positioned += p
		ingress := e.eventsIn.Load()
		// The synthetic burst groups have four replies each and do not
		// straddle either restart offset or the end of the run.
		if n*controlRepliesPerBurst != ingress {
			t.Fatalf("worker segment lost or split a burst: %d emitted bursts for %d replies", n, ingress)
		}
		r.ingress += ingress
		e.writer.Close()
	}
	start()
	// Service the normal idle-expiry poll on the synthetic clock, including
	// before a restart. Jumping straight to the next event could leave an
	// already idle burst pending and falsely attribute its loss to restart.
	nextExpiryPoll := wall.Add(burstExpiryPollInterval)
	advanceThrough := func(at time.Time) {
		for !nextExpiryPoll.After(at) {
			clock.AdvanceTo(nextExpiryPoll)
			e.expireIdleBurstsAt(nextExpiryPoll)
			nextExpiryPoll = nextExpiryPoll.Add(burstExpiryPollInterval)
		}
		clock.AdvanceTo(at)
	}
	pos := 0
	var rev uint64
	for s := 0; s < controlSeconds; s++ {
		at := wall.Add(time.Duration(s) * time.Second)
		advanceThrough(at)
		if s == restartAt {
			stop()
			start()
		}
		// Easy acquisition at both ends; the middle has repeated 25-second
		// position gaps. A cold worker receives only future source fixes.
		if (s < 100 || s >= 300) && s%2 == 0 || s >= 100 && s < 300 && s%25 == 0 {
			epoch, tick := truthEpoch, controlStartTicks+uint64(s)*controlHz
			for i, p := range in.points {
				rev++
				r.fixesOffered++
				ts := float64(at.Unix())
				e.onPositionUpdate(&protocol.PositionUpdate{MsgType: protocol.MsgPositionUpdate, ICAO: 0xA11000 + uint32(i), Lat: p.lat, Lon: p.lon, TS: ts, Provenance: &protocol.PositionProvenance{Version: 1, Source: "beast_adsb", TimeBasis: "native_beast", Clock: truthClock, Epoch: &epoch, Ticks: &tick, Revision: rev, ExpiresAt: ts + float64(expiry)}})
			}
		}
		if s%5 == 0 {
			e.analyseEqualLanes(at)
		}
		m := e.equalLanes[truthIID][0].syncMessage(at) // same payload as RADAR_SYNC, before writer coalescing
		if m.Usable {
			r.usableS++
			if r.firstUsableS < 0 {
				r.firstUsableS = s
			}
			if restartAt >= 0 && s >= restartAt && r.recoveryS < 0 {
				r.recoveryS = s - restartAt
			}
		}
		if m.Holdover {
			r.holdoverS++
		}
		if s == restartAt-1 && !m.Usable {
			t.Fatal("control requires a usable lane immediately before restart")
		}
		if s == restartAt && m.Usable {
			t.Fatal("fresh worker inherited usable sync")
		}
		limit := controlStartTicks + uint64(s+1)*controlHz
		for pos < len(in.replies) && in.replies[pos].Clock.Ticks < limit {
			ev := &in.replies[pos]
			pos++
			ticks := ev.Clock.Ticks - controlStartTicks
			advanceThrough(wall.Add(time.Duration(ticks * 1_000_000_000 / controlHz)))
			e.burstMu.Lock()
			e.onRadarEventLocked(ev, clock.Now())
			e.burstMu.Unlock()
		}
	}
	advanceThrough(wall.Add(controlSeconds * time.Second))
	stop()
	if pos != len(in.replies) || r.ingress != uint64(len(in.replies)) || r.fixesOffered == 0 || r.firstUsableS < 0 || r.positioned == 0 {
		t.Fatalf("incomplete fixture: %+v", r)
	}
	return r
}

func TestPositionFreshnessVersusColdRestart(t *testing.T) {
	t.Setenv("RADAR_CORE_SITE_FIT_PATH", "")
	t.Setenv("RADAR_CORE_SITE_FIT_FAMILIES", "0")
	t.Setenv("RADAR_CORE_PULSE_SORTING", "0")
	in := makeControlInput()
	for _, restart := range []int{-1, 60, 100} {
		a := runFreshnessArm(t, &in, 15, restart)
		b := runFreshnessArm(t, &in, 30, restart)
		t.Logf("restart=%v (seconds; -1 means not observed or not applicable): 15 s %+v ; 30 s %+v", restart, a, b)
		if a.fixesOffered != b.fixesOffered || a.ingress != b.ingress || a.bursts != b.bursts || a.olderThan15 != 0 || b.olderThan15 == 0 || a.positioned != b.positioned-b.olderThan15 {
			t.Fatalf("expiry isolation failed: %+v / %+v", a, b)
		}
		if restart >= 0 && (a.recoveryS <= 0 || b.recoveryS <= 0) {
			t.Fatalf("no sampled reacquisition in positive control: %+v / %+v", a, b)
		}
	}
}
