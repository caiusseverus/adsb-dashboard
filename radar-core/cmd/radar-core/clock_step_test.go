package main

import (
	"math"
	"testing"
	"time"

	rcclock "github.com/caiusseverus/adsb-dashboard/radar-core/clock"
	"github.com/caiusseverus/adsb-dashboard/radar-core/frame"
	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

// steppedRadar plays a radar at (51, 0) sweeping eight aircraft in a ring
// around it. Its event times run from baseUS, which a test may move.
type steppedRadar struct {
	e      *engine
	clock  *rcclock.Manual
	iid    uint8
	baseUS float64
	sweep  int
}

const (
	steppedPeriodS  = 4.0
	steppedAircraft = 8
	stepBackUS      = 201.3e6 // not a whole number of sweeps
)

func newSteppedRadar(t *testing.T, iids ...uint8) []*steppedRadar {
	t.Helper()
	clock := rcclock.NewManual(time.Now())
	t.Cleanup(rcclock.Set(clock))
	e := newEngine()
	t.Cleanup(e.writer.Close)
	var radars []*steppedRadar
	for _, iidNum := range iids {
		e.restoreVerifiedModel(&protocol.ConfigUpdate{
			Key: "IID_VERIFIED_MODEL:" + string(rune('0'+iidNum)),
			Value: map[string]interface{}{
				"base_period_s": steppedPeriodS, "verified_period_s": steppedPeriodS,
				"lat": 51.0, "lon": 0.0, "cep_m": 100.0, "site_inliers": 18, "site_verified_at": 100.0,
			},
		})
		if e.states[iidNum] == nil {
			t.Fatal("model not restored")
		}
		radars = append(radars, &steppedRadar{e: e, clock: clock, iid: iidNum, baseUS: 1000e6})
	}
	return radars
}

// run plays sweeps and returns how many gave a frame. It includes those lost to
// a reference burst just short of a full period, which is a separate fault:
// this radar is so regular that rounding can put a burst on either side.
func (r *steppedRadar) run(sweeps int) int {
	count := func() uint64 {
		n := r.e.framesEmitted.Load()
		if acc := r.e.accumulators[r.iid]; acc != nil {
			n += acc.Diagnostics().GateCounts[frame.GateEarlyReference]
		}
		return n
	}
	before := count()
	for range sweeps {
		for a := range steppedAircraft {
			bearing := (float64(a) + 0.5) * 2 * math.Pi / steppedAircraft
			lat, lon := 51+0.5*math.Cos(bearing), 0.8*math.Sin(bearing)
			now := float64(rcclock.Now().UnixNano()) / 1e9
			icao := uint32(0xA00001 + a)
			r.e.positions.Update(icao, lat, lon, nil, now)
			atUS := r.baseUS + (float64(r.sweep)+bearingDeg(51, 0, lat, lon)/360)*steppedPeriodS*1e6
			for reply := range 4 {
				r.e.onRadarEvent(&protocol.RadarEvent{
					MsgType: protocol.MsgRadarEvent, IID: r.iid, ICAO: icao, ArrivalUS: atUS + float64(reply)*8000,
				})
			}
			r.clock.Advance(time.Duration(steppedPeriodS*1e6) * time.Microsecond / steppedAircraft)
		}
		r.sweep++
		r.e.analyseAllIIDs()
	}
	return int(count() - before)
}

func TestFramesResumeAfterClockStepsBack(t *testing.T) {
	r := newSteppedRadar(t, 7)[0]
	r.run(10)
	if got := r.run(40); got != 40 {
		t.Fatalf("steady radar gave %d frames in 40 sweeps", got)
	}
	if !r.e.states[7].EmissionSnapshot().VerifiedPopulationPhase {
		t.Fatal("phase not verified before the step")
	}

	r.baseUS -= stepBackUS
	if got := r.run(10); got < 5 {
		t.Errorf("%d frames in the first 10 sweeps after the step, want at least 5", got)
	}
	if got := r.run(20); got != 20 {
		t.Errorf("%d frames in the next 20 sweeps, want 20", got)
	}
	state := r.e.states[7]
	snap := state.EmissionSnapshot()
	if !snap.VerifiedPopulationPhase {
		t.Error("phase not verified again after the step")
	}
	// The radar points north at each whole period after baseUS.
	err := math.Mod(snap.SyncPhaseOffsetDeg-360*(snap.SyncPhaseEpochUS-r.baseUS)/1e6/steppedPeriodS, 360)
	if err = math.Abs(math.Remainder(err, 360)); err > 3 {
		t.Errorf("phase %.1f deg out after the step", err)
	}
	if got := state.FrameStateSnapshot(1).PeriodS; math.Abs(got-steppedPeriodS) > 1e-3 {
		t.Errorf("period became %v", got)
	}
	if _, _, generation := r.e.fmState.BeamOrigin(7, rcclock.UnixSeconds()); generation == 0 {
		t.Error("site lost")
	}
}

// All radars share the receiver's clock, so one that was silent at the step
// must recover too.
func TestQuietRadarRecoversFromClockStep(t *testing.T) {
	radars := newSteppedRadar(t, 7, 8)
	busy, quiet := radars[0], radars[1]
	quiet.run(10)
	busy.sweep = quiet.sweep
	busy.run(10)
	busy.baseUS -= stepBackUS
	busy.run(2)

	quiet.baseUS, quiet.sweep = busy.baseUS, busy.sweep
	quiet.run(10)
	if got := quiet.run(10); got != 10 {
		t.Errorf("%d frames in 10 sweeps, want 10", got)
	}
}

func TestLateEventsKeepTimingState(t *testing.T) {
	r := newSteppedRadar(t, 7)[0]
	r.run(20)
	records := r.e.states[7].BurstRecordCount()
	last := r.baseUS + float64(r.sweep)*steppedPeriodS*1e6
	for _, lateUS := range []float64{2e3, 1e6, 12e6, 29e6} {
		r.e.onRadarEvent(&protocol.RadarEvent{
			MsgType: protocol.MsgRadarEvent, IID: 7, ICAO: 0xB00001, ArrivalUS: last - lateUS,
		})
	}
	if got := r.e.states[7].BurstRecordCount(); got < records {
		t.Fatalf("late events cut burst records from %d to %d", records, got)
	}
	if got := r.run(20); got != 20 {
		t.Errorf("%d frames in 20 sweeps after late events, want 20", got)
	}
}
