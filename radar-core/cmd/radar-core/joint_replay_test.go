package main

import (
	"bufio"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/caiusseverus/adsb-dashboard/radar-core/burst"
	"github.com/caiusseverus/adsb-dashboard/radar-core/iid"
	"github.com/caiusseverus/adsb-dashboard/radar-core/spacing"
)

type jointCandidate struct {
	ID      int64   `json:"radar_id"`
	Lat     float64 `json:"lat"`
	Lon     float64 `json:"lon"`
	Bearing float64 `json:"bearing_deg"`
	Jitter  float64 `json:"jitter_deg"`
	Period  float64 `json:"period_s"`
	Source  string  `json:"phase_source"`
	Sorted  bool    `json:"sorted"`
	Pattern bool    `json:"pattern"`
	Turns   int     `json:"turns"`
}

type jointRecord struct {
	Strict observationEvent `json:"strict"`
	Rays   []jointCandidate `json:"rays"`
}

// Count distinct turns even for single replies. A cadence is evidence only,
// never a claim that the pulse pattern or a particular transmitter is known.
func jointRays(e *engine, f *burst.FiredBurst, history *observationHistory) []jointCandidate {
	lanes := e.equalLanes[f.IID]
	// The locator's own pulse sorting, as routeEqual uses it.
	var winner *radarLane
	if match, ok := e.sorter.match(f.IID, f.ReplyGapsUS); ok {
		winner, _ = matchingLane(lanes, match)
	}
	gaps := spacing.NewGaps(f.ReplyGapsUS)
	rays := []jointCandidate{}
	for _, lane := range lanes {
		p := lane.state.ObservationPhase()
		if p.Reason != "" || p.RejectShare > laneMaxRejectShare || p.Timing.Origin != lane.origin {
			continue
		}
		r := lane.radar
		theta := p.Timing.Phase + 360*(f.CentroidUS-p.Timing.EpochUS)/(1e6*p.Timing.PeriodS)
		pattern := r.pattern != nil && gaps[0] != 0 && spacing.Sort(gaps, []*spacing.Pattern{r.pattern, observationBackground}) == 0
		rays = append(rays, jointCandidate{ID: r.id, Lat: lane.origin.Lat, Lon: lane.origin.Lon,
			Bearing: math.Mod(math.Mod(theta, 360)+360, 360), Jitter: p.JitterDeg, Period: r.periodS, Source: p.Source,
			Sorted: lane == winner, Pattern: pattern, Turns: history.turns(f.CentroidUS, r.periodS, 1)})
	}
	if history.n == 0 || f.CentroidUS > history.events[0].us {
		history.n = min(history.n+1, len(history.events))
		copy(history.events[1:history.n], history.events[:history.n-1])
		history.events[0].us = f.CentroidUS
		history.events[0].support = 1
	}
	return rays
}

func TestJointReplay(t *testing.T) {
	folder := os.Getenv("JOINT_INPUT")
	if folder == "" {
		t.Skip("private offline replay")
	}
	data, err := os.ReadFile(filepath.Join(folder, "targets"))
	if err != nil {
		t.Fatal(err)
	}
	targets := map[uint32]bool{}
	for _, token := range strings.Fields(string(data)) {
		id, err := strconv.ParseUint(token, 10, 24)
		if err != nil || id == 0 {
			t.Fatal("bad cohort")
		}
		targets[uint32(id)] = true
	}
	if len(targets) == 0 {
		t.Fatal("missing cohort")
	}
	file, err := os.OpenFile(os.Getenv("JOINT_OUTPUT"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	writer := bufio.NewWriter(file)
	encoder := json.NewEncoder(writer)
	stream := newObservationStream()
	var recurrences observationIdentity
	stream.replaySink = func(e *engine, f *burst.FiredBurst, strict observationEvent) {
		if !targets[f.ICAO] {
			return
		}
		h := recurrences.history(uint32(f.IID)<<24 | f.ICAO)
		if err := encoder.Encode(jointRecord{strict, jointRays(e, f, h)}); err != nil {
			t.Fatal(err)
		}
	}
	s := &blindSurvey{targets: targets, positions: map[uint32]time.Time{}, builders: map[uint8]*burst.Builder{}}
	t.Setenv("SURVEY_OUT", filepath.Join(t.TempDir(), "survey.csv"))
	replayWithSurvey(t, filepath.Join(folder, "blind.csv"), os.Getenv("LOCALISE_REPLAY_RADARS"), s, stream)
	if err := writer.Flush(); err != nil {
		t.Fatal(err)
	}
	if stream.lost.Load() != 0 {
		t.Fatal("lost replay events")
	}
}

func TestJointSingleRecurrenceAndSnapshot(t *testing.T) {
	e := newEngine()
	defer e.writer.Close()
	e.radarLists[7] = []listedRadar{
		{id: 9, periodS: 4, lat: 52, lon: 1, pinned: true, pattern: steadyPattern(9.83)},
		{id: 11, periodS: 5, lat: 50, lon: 1, pinned: true, pattern: steadyPattern(6.8)},
	}
	e.reconcileEqualLanes(7)
	for _, lane := range e.equalLanes[7] {
		lane.state.UseBeamOrigin(lane.origin)
		sync := iid.NewSyncState(7, lane.radar.periodS, 1e6, 350, 1)
		sync.LastUpdated = time.Now()
		sync.LastUpdateEpochStrictGatePass = true
		sync.PeriodAgreesWithDF = true
		lane.state.Sync = sync
	}
	before := *e.equalLanes[7][0].state.Sync
	var history observationHistory
	for i, sec := range []float64{2, 6, 10} {
		f := observationBurstAt(sec)
		f.ReplyGapsUS = nil
		f.NReplies = 1
		rays := jointRays(e, f, &history)
		if len(rays) != 2 {
			t.Fatalf("missing candidate %+v", rays)
		}
		for _, r := range rays {
			if r.Sorted || r.Pattern {
				t.Fatal("single reply claimed pulse evidence")
			}
			if r.ID == 9 && (r.Turns != i || math.Abs(r.Bearing-80) > 1e-6) {
				t.Fatalf("bad cadence or bearing %+v", r)
			}
			if r.ID == 11 && r.Turns != 0 {
				t.Fatal("wrong period matched")
			}
		}
	}
	if !reflect.DeepEqual(before, *e.equalLanes[7][0].state.Sync) {
		t.Fatal("changed reference sync")
	}
}
