package main

import (
	"math"
	"strconv"
	"testing"
	"time"

	rcclock "github.com/caiusseverus/adsb-dashboard/radar-core/clock"
	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

// steppedRadar plays a radar at (51, 0) sweeping eight aircraft in a ring
// around it. Its event times run from baseUS, which a test may move.
//
// Until 15 Dec 2026 (stage 4b-4e) these tests checked the code's own sync and
// frames, seeded with IID_VERIFIED_MODEL and IID_FIT_ORIGIN. They now check the
// radar's lane, from its list (IID_RADARS); only then was it found that a
// clock step reset the code's timing but not the lanes'.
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
		sendConfig(t, e, "IID_RADARS:"+strconv.Itoa(int(iidNum)), map[string]interface{}{
			"radars": []interface{}{map[string]interface{}{
				"id": int(iidNum), "period_s": steppedPeriodS, "lat": 51.0, "lon": 0.0, "source": "pin",
			}},
		})
		if len(e.equalLanes[iidNum]) != 1 {
			t.Fatal("no lane for the listed radar")
		}
		radars = append(radars, &steppedRadar{e: e, clock: clock, iid: iidNum, baseUS: 1000e6})
	}
	return radars
}

// lane is the radar's lane.
func (r *steppedRadar) lane() *radarLane { return r.e.equalLanes[r.iid][0] }

// run plays sweeps and returns how many frames its lane produced.
func (r *steppedRadar) run(sweeps int) int {
	before := r.lane().frames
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
		r.e.analyseEqualLanes(rcclock.Now())
	}
	return int(r.lane().frames - before)
}

func TestFramesResumeAfterClockStepsBack(t *testing.T) {
	r := newSteppedRadar(t, 7)[0]
	r.run(10)
	if got := r.run(40); got != 40 {
		t.Fatalf("steady radar gave %d frames in 40 sweeps", got)
	}
	// A lane's sync is judged usable rather than verified, as the code's was.
	if !laneUsable(r.lane().state) {
		t.Fatalf("sync not usable before the step: %s", laneUnusableReason(r.lane().state))
	}

	r.baseUS -= stepBackUS
	if got := r.run(10); got < 5 {
		t.Errorf("%d frames in the first 10 sweeps after the step, want at least 5", got)
	}
	if got := r.run(20); got != 20 {
		t.Errorf("%d frames in the next 20 sweeps, want 20", got)
	}
	state := r.lane().state
	if !laneUsable(state) {
		t.Errorf("sync not usable again after the step: %s", laneUnusableReason(state))
	}
	_, epochUS, offsetDeg, _, ok := state.BeamPhase()
	if !ok {
		t.Fatal("no beam phase after the step")
	}
	// The radar points north at each whole period after baseUS.
	err := math.Mod(offsetDeg-360*(epochUS-r.baseUS)/1e6/steppedPeriodS, 360)
	if err = math.Abs(math.Remainder(err, 360)); err > 3 {
		t.Errorf("phase %.1f deg out after the step", err)
	}
	if got := state.FrameStateSnapshot(1).PeriodS; math.Abs(got-steppedPeriodS) > 1e-3 {
		t.Errorf("period became %v", got)
	}
	// Until 15 Dec 2026 the code's site (beamOrigin) was checked here too; a
	// lane's place comes from the radar list and is not touched by a step.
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
	records := r.lane().state.BurstRecordCount()
	last := r.baseUS + float64(r.sweep)*steppedPeriodS*1e6
	for _, lateUS := range []float64{2e3, 1e6, 12e6, 29e6} {
		r.e.onRadarEvent(&protocol.RadarEvent{
			MsgType: protocol.MsgRadarEvent, IID: 7, ICAO: 0xB00001, ArrivalUS: last - lateUS,
		})
	}
	if got := r.lane().state.BurstRecordCount(); got < records {
		t.Fatalf("late events cut burst records from %d to %d", records, got)
	}
	if got := r.run(20); got != 20 {
		t.Errorf("%d frames in 20 sweeps after late events, want 20", got)
	}
}
