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

const truthIID = 7
const truthClock = "synthetic-civilian-fixture"
const truthEpoch uint64 = 6
const truthStartS = 1000.0

type truthPoint struct{ lat, lon float64 }
type truthRadar struct {
	id                    int64
	point                 truthPoint
	period, northS, gapUS float64
}

// Test-only spherical truth expressed via independent Cartesian vectors.
// Do not use bearingDeg, sitefit.DistanceKM or the production objective to
// generate or score the synthetic arrivals.
type truthVector struct{ x, y, z float64 }

func truthCartesian(p truthPoint) truthVector {
	lat, lon := p.lat*math.Pi/180, p.lon*math.Pi/180
	return truthVector{math.Cos(lat) * math.Cos(lon), math.Cos(lat) * math.Sin(lon), math.Sin(lat)}
}
func (a truthVector) dot(b truthVector) float64 { return a.x*b.x + a.y*b.y + a.z*b.z }
func truthDistanceKM(a, b truthPoint) float64 {
	u, v := truthCartesian(a), truthCartesian(b)
	d := math.Hypot(math.Hypot(u.x-v.x, u.y-v.y), u.z-v.z)
	return 6371 * 2 * math.Asin(math.Min(1, d/2))
}
func truthBearing(origin, dest truthPoint) float64 {
	lat, lon := origin.lat*math.Pi/180, origin.lon*math.Pi/180
	east := truthVector{-math.Sin(lon), math.Cos(lon), 0}
	north := truthVector{-math.Sin(lat) * math.Cos(lon), -math.Sin(lat) * math.Sin(lon), math.Cos(lat)}
	v := truthCartesian(dest)
	return math.Mod(360+math.Atan2(east.dot(v), north.dot(v))*180/math.Pi, 360)
}
func truthCentroid(r truthRadar, rx, aircraft truthPoint, turn int) float64 {
	travelS := (truthDistanceKM(r.point, aircraft) + truthDistanceKM(aircraft, rx)) / 299792.458
	return truthStartS + r.northS + (float64(turn)+truthBearing(r.point, aircraft)/360)*r.period + travelS
}

type truthFixture struct {
	engine   *engine
	clock    *rcclock.Manual
	wall     time.Time
	rx       truthPoint
	radars   []truthRadar
	training []truthPoint
	revision uint64
}

func (f *truthFixture) advance(elapsed float64) {
	f.clock.AdvanceTo(f.wall.Add(time.Duration(math.Round(elapsed * 1e9))))
}

func (f *truthFixture) refreshPositions(elapsed float64) {
	f.advance(elapsed)
	ts := float64(f.clock.Now().UnixNano()) / 1e9
	epoch, ticks := truthEpoch, uint64(math.Round((truthStartS+elapsed)*12e6))
	for i, point := range f.training {
		f.revision++
		f.engine.onPositionUpdate(&protocol.PositionUpdate{
			MsgType: protocol.MsgPositionUpdate, ICAO: 0xA11000 + uint32(i),
			Lat: point.lat, Lon: point.lon, TS: ts,
			Provenance: &protocol.PositionProvenance{
				Version: 1, Revision: f.revision, Source: "beast_adsb", TimeBasis: "native_beast",
				Clock: truthClock, Epoch: &epoch, Ticks: &ticks, ExpiresAt: ts + 8,
			},
		})
	}
}

func (f *truthFixture) replay(from, through int) {
	type reply struct {
		ticks uint64
		icao  uint32
	}
	var replies []reply
	for _, r := range f.radars {
		for turn := int(float64(from)/r.period) - 2; float64(turn)*r.period < float64(through); turn++ {
			for i, point := range f.training {
				centroid := truthCentroid(r, f.rx, point, turn)
				for k := range 4 {
					at := centroid + (float64(k)-1.5)*r.gapUS/1e6
					if at >= truthStartS+float64(from) && at < truthStartS+float64(through) {
						replies = append(replies, reply{uint64(math.Round(at * 12e6)), 0xA11000 + uint32(i)})
					}
				}
			}
		}
	}
	sort.SliceStable(replies, func(i, j int) bool { return replies[i].ticks < replies[j].ticks })
	nextPositions, nextAnalysis := float64(from), float64(from)+5
	for _, r := range replies {
		elapsed := float64(r.ticks)/12e6 - truthStartS
		for nextPositions <= elapsed {
			f.refreshPositions(nextPositions)
			nextPositions += 2
		}
		f.advance(elapsed)
		// Same production handler used by ingress, with explicit fixture wall time.
		f.engine.burstMu.Lock()
		f.engine.onRadarEventLocked(&protocol.RadarEvent{
			MsgType: protocol.MsgRadarEvent, IID: truthIID, ICAO: r.icao, ArrivalUS: float64(r.ticks) / 12,
			Clock: &protocol.ReceiverClock{Version: 1, Source: truthClock, Epoch: truthEpoch, Raw: r.ticks, Ticks: r.ticks},
		}, f.clock.Now())
		f.engine.burstMu.Unlock()
		if elapsed >= nextAnalysis {
			f.engine.analyseEqualLanes(f.clock.Now())
			nextAnalysis += 5
		}
	}
	f.refreshPositions(float64(through))
}

func configuredTruthList(radars []truthRadar, pin truthPoint) map[string]interface{} {
	entries := make([]interface{}, len(radars))
	for i, r := range radars {
		point, source := r.point, "fits"
		if i == 0 {
			point, source = pin, "pin"
		}
		entries[i] = map[string]interface{}{"id": r.id, "period_s": r.period, "lat": point.lat, "lon": point.lon, "source": source}
	}
	return map[string]interface{}{"radars": entries}
}

type truthReports struct {
	fits       []*protocol.SiteFit
	syncs      map[int64]*protocol.RadarSync
	frames     map[int64]*protocol.FrameReady // latest complete frame per lane
	serialized int                            // decoded FRAME_READY messages, not the worker completion counter
}

func waitTruthReports(t *testing.T, conn *captureConn, fits, syncs, frameLanes int) truthReports {
	t.Helper()
	var got truthReports
	for deadline := time.Now().Add(3 * time.Second); time.Now().Before(deadline); time.Sleep(2 * time.Millisecond) {
		got = truthReports{
			syncs:  make(map[int64]*protocol.RadarSync),
			frames: make(map[int64]*protocol.FrameReady),
		}
		buf := bytes.NewReader(conn.Bytes())
		for buf.Len() > 0 {
			payload, err := protocol.ReadFrame(buf)
			if err != nil {
				break // writer may still be completing this frame
			}
			msg, err := protocol.Decode(payload)
			if err != nil {
				t.Fatal(err)
			}
			switch m := msg.(type) {
			case *protocol.SiteFit:
				got.fits = append(got.fits, m)
			case *protocol.RadarSync:
				got.syncs[m.RadarID] = m
			case *protocol.FrameReady:
				got.frames[m.RadarID] = m
				got.serialized++
			}
		}
		if len(got.fits) >= fits && len(got.syncs) >= syncs && len(got.frames) >= frameLanes {
			return got
		}
	}
	t.Fatalf("worker output incomplete: site fits %d/%d, syncs %d/%d, frame lanes %d/%d",
		len(got.fits), fits, len(got.syncs), syncs, len(got.frames), frameLanes)
	return got
}

func TestConfiguredSolverFindsBothSitesAndTracksHeldOutBearings(t *testing.T) {
	if testing.Short() {
		t.Skip("configured site search can take tens of seconds")
	}
	t.Setenv("RADAR_CORE_SITE_FIT_FAMILIES", "1")
	t.Setenv("RADAR_CORE_SITE_FIT_FAR", "0")
	t.Setenv("RADAR_CORE_SITE_FIT_PATH", "")
	t.Setenv("RADAR_CORE_PULSE_SORTING", "1")
	f := truthFixture{
		wall: time.Unix(1_800_100_000, 0), rx: truthPoint{50.0, 10.0},
		radars: []truthRadar{
			{101, truthPoint{51.3, 11.7}, 4.0, .181, 9830},
			{202, truthPoint{49.2, 8.4}, 5.3, .619, 6800},
		},
		training: []truthPoint{
			{50.3, 8.7}, {50.7, 9.0}, {51.2, 9.1}, {51.5, 9.4}, {52.0, 10.2},
			{52.1, 11.3}, {51.9, 12.3}, {51.4, 12.8}, {50.7, 12.4}, {50.3, 11.9},
			{49.6, 11.3}, {49.2, 10.2}, {48.9, 9.0}, {49.7, 8.2}, {50.2, 10.0},
			{50.8, 10.5}, {51.2, 10.7}, {51.4, 11.2},
		},
	}
	f.clock = rcclock.NewManual(f.wall)
	t.Cleanup(rcclock.Set(f.clock))
	cfg := *rcconfig.Defaults()
	cfg.ReceiverLatSet, cfg.ReceiverLonSet, cfg.HasReceiver = false, false, false
	cfg.FrameReadyOutputEnabled = false
	t.Cleanup(rcconfig.SetForTest(&cfg))
	f.engine = newEngine()
	e := f.engine
	t.Cleanup(e.writer.Close)
	sendConfig(t, e, "RECEIVER_LAT", f.rx.lat)
	sendConfig(t, e, "RECEIVER_LON", f.rx.lon)
	sendConfig(t, e, "BURST_GAP_US", 45_000.0)

	wrongPin := truthPoint{f.radars[0].point.lat + .08, f.radars[0].point.lon}
	sendConfig(t, e, "IID_RADARS:7", configuredTruthList(f.radars, wrongPin))
	f.replay(0, 660)
	discovery := &captureConn{}
	e.writer.SetConn(discovery)
	if e.siteFamilies.step(f.clock.Now()) <= 0 || len(e.siteFamilies.queue) != 2 {
		t.Fatalf("expected two site fits after a configured search; got %d jobs", len(e.siteFamilies.queue))
	}
	for range 2 {
		e.siteFamilies.step(f.clock.Now())
	}
	e.analyseEqualLanes(f.clock.Now())
	got := waitTruthReports(t, discovery, 2, 2, 0)
	if len(got.fits) != len(f.radars) {
		t.Fatalf("expected one site fit per synthetic radar, got %d", len(got.fits))
	}
	generation := protocol.ClockGeneration{Source: truthClock, Epoch: truthEpoch}
	used := make(map[int64]bool, 2)
	for _, fit := range got.fits {
		var match *truthRadar
		for i := range f.radars {
			if math.Abs(fit.PeriodS-f.radars[i].period) < .005 {
				match = &f.radars[i]
				break
			}
		}
		if match == nil || used[match.id] || fit.IID != truthIID || fit.Clock == nil || *fit.Clock != generation || fit.Bursts < 200 || !(fit.LossS < .015) {
			t.Fatalf("missing or duplicate fixture family, or weak fit evidence: %+v", fit)
		}
		used[match.id] = true
		errorKM := truthDistanceKM(match.point, truthPoint{fit.Lat, fit.Lon})
		t.Logf("site %d period %.6f s, error %.3f km, loss %.3f ms, %d bursts", match.id, fit.PeriodS, errorKM, fit.LossS*1000, fit.Bursts)
		if !(errorKM <= 1) || (match.id == f.radars[0].id && !(truthDistanceKM(wrongPin, truthPoint{fit.Lat, fit.Lon}) >= 6)) {
			t.Fatalf("incorrect site %d or fitted output incorrectly followed the pin: %+v", match.id, fit)
		}
	}
	if got.serialized != 0 {
		t.Fatal("diagnostic output is disabled")
	}
	pinned := got.syncs[f.radars[0].id]
	if pinned == nil || pinned.Origin == nil || pinned.Origin.Source != "pin" || pinned.Origin.Generation == 0 ||
		pinned.Origin.Lat != wrongPin.lat || pinned.Origin.Lon != wrongPin.lon {
		t.Fatalf("fitting elsewhere replaced the configured pin: %+v", pinned)
	}

	// Only an explicit configuration change moves a pin; withdrawing the old
	// phase also gives acquisition a clean start at the synthetic truth site.
	reconfigured := &captureConn{}
	e.writer.SetConn(reconfigured)
	sendConfig(t, e, "IID_RADARS:7", configuredTruthList(f.radars, f.radars[0].point))
	e.analyseEqualLanes(f.clock.Now())
	corrected := waitTruthReports(t, reconfigured, 0, 2, 0).syncs[f.radars[0].id]
	if corrected == nil || corrected.Usable || corrected.Present || corrected.Origin == nil ||
		corrected.Origin.Lat != f.radars[0].point.lat || corrected.Origin.Lon != f.radars[0].point.lon ||
		corrected.Origin.Generation <= pinned.Origin.Generation {
		t.Fatalf("corrected pin did not replace geometry and immediately invalidate phase: %+v", corrected)
	}
	e.writer.SetConn(nil)
	f.replay(660, 1080)
	completedBefore := truthWorkerFrameCount(t, e)
	if completedBefore == 0 {
		t.Fatal("disabling FRAME_READY output prevented internal frame completion")
	}

	// Let the real accumulators close sweeps and emit to the worker wire,
	// rather than invoking their callbacks to manufacture proof of output.
	frameCapture := &captureConn{}
	e.writer.SetConn(frameCapture)
	sendConfig(t, e, "FRAME_READY_OUTPUT_ENABLED", true)
	f.replay(1080, 1100)
	frameReport := waitTruthReports(t, frameCapture, 0, 0, 2)
	completedAfter := truthWorkerFrameCount(t, e)
	if completedAfter <= completedBefore {
		t.Fatal("frame completions did not advance during the diagnostic window")
	}
	completedDuring := completedAfter - completedBefore
	if uint64(frameReport.serialized) > completedDuring {
		t.Fatalf("serialized more frames (%d) than completed (%d)", frameReport.serialized, completedDuring)
	}
	t.Logf("completed internally with diagnostic output off: %d; in final window: %d completed, %d captured on wire",
		completedBefore, completedDuring, frameReport.serialized)
	frames := frameReport.frames
	for _, r := range f.radars {
		frame := frames[r.id]
		if frame == nil || frame.IID != truthIID || frame.Clock == nil || *frame.Clock != generation ||
			frame.RefICAO < 0xA11000 || frame.RefICAO >= 0xA11000+uint32(len(f.training)) ||
			frame.RefPositionSourceTS <= 0 || len(frame.Observations) < 3 || !(math.Abs(frame.PeriodS-r.period) <= .003) {
			t.Fatalf("expected nonempty real sweep frame with clock and radar %d: %+v", r.id, frame)
		}
		t.Logf("radar %d emitted a sweep with %d observations", r.id, len(frame.Observations))
	}
	e.writer.SetConn(nil)
	phase := &captureConn{}
	e.writer.SetConn(phase)
	e.analyseEqualLanes(f.clock.Now())
	report := waitTruthReports(t, phase, 0, 2, 0)
	holdout := []truthPoint{{50.5, 11.1}, {51.6, 10.7}, {49.9, 9.1}}
	for _, r := range f.radars {
		s := report.syncs[r.id]
		if s == nil || !s.Usable || !s.Present || s.SyncFrames < 5 || s.Clock == nil || *s.Clock != generation ||
			s.IID != truthIID || s.PeriodS == nil || !(math.Abs(*s.PeriodS-r.period) <= .003) ||
			s.PhaseEpochUS == nil || s.PhaseOffsetDeg == nil || s.Origin == nil ||
			s.Origin.Lat != r.point.lat || s.Origin.Lon != r.point.lon {
			t.Fatalf("fixture radar %d has no usable independently checked phase: %+v", r.id, s)
		}
		if r.id == f.radars[0].id && (s.Origin.Source != "pin" || s.Origin.Generation != corrected.Origin.Generation) {
			t.Fatal("phase recovery used the wrong pin revision")
		}
		if r.id == f.radars[1].id && s.Origin.Source != "fits" {
			t.Fatal("unpinned lane was given a pin")
		}
		for _, point := range holdout {
			// These aircraft were never transmitted or used for calibration.
			turn := int(1100 / r.period)
			atUS := truthCentroid(r, f.rx, point, turn) * 1e6
			predicted := *s.PhaseOffsetDeg + 360*(atUS-*s.PhaseEpochUS)/(*s.PeriodS*1e6)
			errorDeg := math.Abs(math.Remainder(predicted-truthBearing(r.point, point), 360))
			t.Logf("radar %d held-out error %.3f degrees", r.id, errorDeg)
			if !(errorDeg <= 2) {
				t.Fatalf("radar %d predicted held-out bearing %.2f° away from truth", r.id, errorDeg)
			}
		}
	}
}

// The existing HEALTH.fe and full-snapshot frames_emitted fields are lifetime
// completions, even when no diagnostic frames are requested on the socket.
func truthWorkerFrameCount(t *testing.T, e *engine) uint64 {
	t.Helper()
	var want uint64
	for _, lane := range e.equalLanes[truthIID] {
		want += lane.frames
	}
	health := e.buildHealth()
	full := e.buildFullSnapshotPayload("all")
	if health.FramesEmitted != want || full["frames_emitted"] != want {
		t.Fatalf("completed frames: lanes=%d HEALTH.fe=%d full.frames_emitted=%v", want, health.FramesEmitted, full["frames_emitted"])
	}
	return want
}
