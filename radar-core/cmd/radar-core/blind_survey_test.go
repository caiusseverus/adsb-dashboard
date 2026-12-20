package main

import (
	"bufio"
	"fmt"
	"math"
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/caiusseverus/adsb-dashboard/radar-core/burst"
	"github.com/caiusseverus/adsb-dashboard/radar-core/config"
	"github.com/caiusseverus/adsb-dashboard/radar-core/spacing"
)

// Held-out replies have their own builders and never enter the reference engine.
type blindSurvey struct {
	targets   map[uint32]bool
	positions map[uint32]time.Time
	builders  map[uint8]*burst.Builder
	samples   []surveySample
	bursts    []burst.FiredBurst
}
type surveySample struct {
	us                 float64
	positioned, usable int
	phases             map[int64]surveyPhase
}
type surveyPhase struct {
	period, epoch, offset, validUntilUS float64
	source                              string
}

func (s *blindSurvey) reply(code uint8, icao uint32, us float64, signal *float32) {
	b := s.builders[code]
	if b == nil {
		b = burst.NewBuilderWithDiagnostics(code, true)
		b.EnableReplyGaps()
		s.builders[code] = b
	}
	var db *float64
	if signal != nil {
		v := float64(*signal)
		db = &v
	}
	s.bursts = append(s.bursts, b.OnEvent(us, icao, db, config.Get().BurstGapUS)...)
}

// Single-threaded replay, immediately after normal per-lane analysis. Copy
// scalars once per cycle. No observation can refresh the worker's diagnostics.
func (s *blindSurvey) sample(usable []*radarLane, us float64, now time.Time) {
	a := surveySample{us: us, phases: map[int64]surveyPhase{}}
	for id, ts := range s.positions {
		if now.Sub(ts) > 30*time.Second {
			delete(s.positions, id)
		} else {
			a.positioned++
		}
	}
	for _, lane := range usable {
		a.usable++
		sync := lane.state.Sync
		if model := lane.state.VerifiedFrameTimingForTrace(); model.PeriodS > 0 {
			a.phases[lane.radar.id] = surveyPhase{model.PeriodS, model.EpochUS, model.Phase, us + (model.ValidUntilUnix-float64(now.UnixMicro())/1e6)*1e6, "verified"}
		} else if sync != nil && now.Sub(sync.LastUpdated) >= 0 && now.Sub(sync.LastUpdated) <= 30*time.Second {
			period := sync.OperationalEffectivePeriodS
			if period <= 0 {
				period = sync.EffectivePeriodS
			}
			a.phases[lane.radar.id] = surveyPhase{period, sync.PhaseEpochUS, sync.PhaseOffsetDeg, us + 30e6 - float64(now.Sub(sync.LastUpdated).Microseconds()), "frame"}
		}
	}
	s.samples = append(s.samples, a)
}

// Preserve the pattern's owning ID. A stored fingerprint can itself have been
// attached by nearest period, so a competing period invalidates the mapping.
func blindMatch(list []listedRadar, gaps []float64) (int64, string) {
	if len(list) == 0 {
		return 0, "unlisted"
	}
	if spacing.NewGaps(gaps)[0] == 0 {
		return 0, "no_spacing"
	}
	if len(list) < 2 {
		return 0, "sole_listing"
	}
	var patterns []*spacing.Pattern
	for _, r := range list {
		if r.pattern == nil {
			return 0, "missing_pattern"
		}
		patterns = append(patterns, r.pattern)
	}
	if lookAlike(patterns) {
		return 0, "lookalike"
	}
	i := spacing.Sort(spacing.NewGaps(gaps), patterns)
	if i < 0 {
		return 0, "no_clear_match"
	}
	selected := list[i]
	for j, r := range list {
		if j != i && (r.id == selected.id || math.Abs(r.periodS-selected.periodS) <= 0.01*math.Max(r.periodS, selected.periodS)) {
			return 0, "period_conflict"
		}
	}
	return selected.id, "matched"
}

// Connected components, named by the smallest persistent radar ID.
func surveySites(lists map[uint8][]listedRadar) map[int64]int64 {
	ids := map[int64]int64{}
	var all []listedRadar
	for _, list := range lists {
		for _, r := range list {
			ids[r.id] = r.id
			all = append(all, r)
		}
	}
	for i, a := range all {
		for _, b := range all[:i] {
			if distanceM(a.lat, a.lon, b.lat, b.lon) > 3000 {
				continue
			}
			x, y := ids[a.id], ids[b.id]
			for id, g := range ids {
				if g == x || g == y {
					ids[id] = min(x, y)
				}
			}
		}
	}
	return ids
}

func (s *blindSurvey) finish(t *testing.T, e *engine, end float64) {
	for id := range s.targets {
		if e.positions.SnapshotAt(id, time.Now()).Present {
			t.Fatal("target entered sync cache")
		}
	}
	for _, b := range s.builders {
		s.bursts = append(s.bursts, b.ExpireThrough(math.Inf(1))...)
	}
	sort.Slice(s.bursts, func(i, j int) bool {
		a, b := s.bursts[i], s.bursts[j]
		if a.CentroidUS != b.CentroidUS {
			return a.CentroidUS < b.CentroidUS
		}
		if a.ICAO != b.ICAO {
			return a.ICAO < b.ICAO
		}
		return a.IID < b.IID
	})
	sites := surveySites(e.radarLists)
	f, err := os.OpenFile(os.Getenv("SURVEY_OUT"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	w := bufio.NewWriter(f)
	fmt.Fprintln(w, "t_us,icao,code,replies,reason,radar,site,bearing,usable_lanes,positioned,model,sample_us,candidates")
	for _, b := range s.bursts {
		n := sort.Search(len(s.samples), func(i int) bool { return s.samples[i].us >= b.FirstReplyUS })
		var sample surveySample
		if n > 0 {
			sample = s.samples[n-1]
		}
		list := e.radarLists[b.IID]
		var candidates []string
		for _, r := range list {
			candidates = append(candidates, strconv.FormatInt(r.id, 10))
		}
		id, why := blindMatch(list, b.ReplyGapsUS)
		phase := sample.phases[id]
		bearing := ""
		switch {
		case b.LastReplyUS+config.Get().BurstGapUS >= end:
			id, why = 0, "truncated"
		case id == 0:
		case n == 0 || b.CentroidUS-sample.us > 6e6:
			why = "no_recent_sample"
		case phase.period <= 0 || phase.epoch <= 0 || b.CentroidUS > phase.validUntilUS:
			why = "no_usable_phase"
		default:
			theta := phase.offset + 360*(b.CentroidUS-phase.epoch)/(phase.period*1e6)
			bearing = fmt.Sprintf("%.6f", math.Mod(math.Mod(theta, 360)+360, 360))
			why = "used"
		}
		fmt.Fprintf(w, "%.3f,%d,%d,%d,%s,%d,%d,%s,%d,%d,%s,%.3f,%s\n", b.CentroidUS, b.ICAO, b.IID, b.NReplies, why, id, sites[id], bearing, sample.usable, sample.positioned, phase.source, sample.us, strings.Join(candidates, "|"))
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
}

func TestBlindObservationSurvey(t *testing.T) {
	path := os.Getenv("SURVEY_TARGETS")
	if path == "" {
		t.Skip("offline survey requires a frozen target file")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	s := &blindSurvey{targets: map[uint32]bool{}, positions: map[uint32]time.Time{}, builders: map[uint8]*burst.Builder{}}
	for _, line := range strings.Fields(string(data)) {
		id, err := strconv.ParseUint(line, 10, 24)
		if err != nil || id == 0 {
			t.Fatalf("invalid target %q", line)
		}
		s.targets[uint32(id)] = true
	}
	if len(s.targets) == 0 {
		t.Fatal("empty cohort")
	}
	replayWithSurvey(t, os.Getenv("LOCALISE_REPLAY_CSV"), os.Getenv("LOCALISE_REPLAY_RADARS"), s)
}

func TestBlindSurveyIdentity(t *testing.T) {
	a := listedRadar{id: 101, periodS: 4, pattern: steadyPattern(9.83)}
	b := listedRadar{id: 102, periodS: 5, pattern: steadyPattern(6.8)}
	for _, list := range [][]listedRadar{{a, b}, {b, a}} {
		if id, _ := blindMatch(list, []float64{9830}); id != 101 {
			t.Fatal("pattern ID changed with catalogue order")
		}
	}
	tie, near, same := b, b, b
	tie.periodS = 4
	near.periodS = 4.02
	same.pattern = a.pattern
	for _, list := range [][]listedRadar{nil, {a}, {a, tie}, {a, near}, {a, same}} {
		if id, _ := blindMatch(list, []float64{9830}); id != 0 {
			t.Fatal("ambiguous match")
		}
	}
	if id, _ := blindMatch([]listedRadar{a, b}, []float64{4100}); id != 0 {
		t.Fatal("unknown gap accepted")
	}
	groups := surveySites(map[uint8][]listedRadar{7: {a}, 9: {b}})
	if groups[a.id] != groups[b.id] {
		t.Fatal("co-located radars split")
	}
}

func TestSurveyBurstBoundaries(t *testing.T) {
	s := blindSurvey{builders: map[uint8]*burst.Builder{}}
	s.reply(7, 101, 7000000, nil)
	s.reply(7, 101, 7009830, nil)
	s.reply(7, 101, 8000000, nil)
	if len(s.bursts) != 1 || s.bursts[0].FirstReplyUS != 7000000 || s.bursts[0].LastReplyUS != 7009830 || len(s.bursts[0].ReplyGapsUS) != 1 {
		t.Fatal("missing burst boundaries or gaps")
	}
}

// Even inserting truth before the first reply must not move the replay clock.
func TestBlindSurveyTruthIsolation(t *testing.T) {
	const base = "testdata/localise/"
	input, err := os.ReadFile(base + "epoch1.csv")
	if err != nil {
		t.Fatal(err)
	}
	var reference string
	for _, variant := range []string{"original", "changed", "removed"} {
		dir := t.TempDir()
		path, out := dir+"/input.csv", dir+"/output.csv"
		var rows []string
		for _, line := range strings.Split(strings.TrimSpace(string(input)), "\n") {
			if strings.HasPrefix(line, "p,") {
				if variant == "removed" {
					continue
				}
				if variant == "changed" {
					line = strings.Split(line, ",,51.2")[0] + ",,-20,100"
				}
			}
			rows = append(rows, line)
		}
		// A non-target event provides a fixed end time in all three runs.
		rows = append(rows, "p,1700000007.000000,7000000,,1003,,51.0,0.0")
		if err := os.WriteFile(path, []byte(strings.Join(rows, "\n")), 0600); err != nil {
			t.Fatal(err)
		}
		t.Setenv("SURVEY_OUT", out)
		s := &blindSurvey{targets: map[uint32]bool{1001: true, 1002: true}, positions: map[uint32]time.Time{}, builders: map[uint8]*burst.Builder{}}
		counts := replayWithSurvey(t, path, base+"radars.json", s)
		if counts.Positions != 1 || counts.Replies != 0 || counts.LaneFeeds != 0 {
			t.Fatalf("withheld data reached worker: %+v", counts)
		}
		data, err := os.ReadFile(out)
		if err != nil {
			t.Fatal(err)
		}
		if len(s.bursts) != 3 || !strings.Contains(string(data), "unlisted") {
			t.Fatal("missing decisions")
		}
		if variant == "original" {
			reference = string(data)
		} else if reference != string(data) {
			t.Fatal("hidden positions changed decisions")
		}
	}
}
