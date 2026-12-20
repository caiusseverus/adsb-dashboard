package main

import (
	"bufio"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	rcclock "github.com/caiusseverus/adsb-dashboard/radar-core/clock"
	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

// Counts stop at the final input event without inventing a trailing idle interval.
type replayBaseline struct {
	Replies, Positions, Cycles, LaneSamples, UsableSamples int
	Bursts, LaneFeeds, Frames, Sorted, Sole, Gated, Seeded uint64
}

// Replay one cold receiver epoch with saved patterns and normal position updates.
func replayEpoch(t *testing.T, csvPath, radarsPath string) replayBaseline {
	return replayWithSurvey(t, csvPath, radarsPath, nil)
}

func replayWithSurvey(t *testing.T, csvPath, radarsPath string, survey *blindSurvey, capture ...*observationStream) replayBaseline {
	t.Helper()
	t.Setenv("RADAR_CORE_SITE_FIT_PATH", filepath.Join(t.TempDir(), "lanes.ndjson"))
	t.Setenv("RADAR_CORE_PULSE_SORTING", "1")
	var result replayBaseline
	raw, err := os.ReadFile(radarsPath)
	if err != nil {
		t.Fatal(err)
	}
	var codes map[string]struct {
		Radars    []map[string]any
		Tentative int
	}
	if err := json.Unmarshal(raw, &codes); err != nil {
		t.Fatal(err)
	}

	f, err := os.Open(csvPath)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 1<<16), 1<<20)

	var clock *rcclock.Manual
	var e *engine
	var start, expiry, analysis, prune time.Time
	var initialUS, previousUS float64
	line := 0
	for scanner.Scan() {
		line++
		fields := strings.Split(scanner.Text(), ",")
		if len(fields) != 8 {
			t.Fatalf("row %d: expected eight fields", line)
		}
		number := func(i int) float64 {
			n, err := strconv.ParseFloat(fields[i], 64)
			if err != nil || math.IsInf(n, 0) || math.IsNaN(n) {
				t.Fatalf("row %d: invalid column %d", line, i+1)
			}
			return n
		}
		integer := func(i, bits int) uint64 {
			n, err := strconv.ParseUint(fields[i], 10, bits)
			if err != nil {
				t.Fatalf("row %d: %v", line, err)
			}
			return n
		}
		icao := uint32(integer(4, 24))
		// Drop truth before even scheduling expiry or analysis on this row.
		if survey != nil && survey.targets[icao] && fields[0] == "p" {
			continue
		}
		wall, us := number(1), number(2)
		now := time.UnixMicro(int64(math.Round(wall * 1e6)))
		if e == nil {
			start, initialUS = now, us
			expiry, analysis, prune = start, start.Add(5*time.Second), start.Add(time.Minute)
			clock = rcclock.NewManual(start)
			defer rcclock.Set(clock)()
			e = newEngine()
			if len(capture) > 0 {
				e.observations = capture[0]
			}
			defer e.writer.Close()
			var keys []string
			for key := range codes {
				keys = append(keys, key)
			}
			sort.Strings(keys)
			for _, key := range keys {
				code := codes[key]
				radars := make([]interface{}, len(code.Radars))
				for i, r := range code.Radars {
					radars[i] = r
				}
				sendConfig(t, e, "IID_RADARS:"+key, map[string]interface{}{"radars": radars, "tentative": code.Tentative})
			}
			// Live, the sorter learns each code's pulse patterns from the site
			// search, seeded with the saved ones; no search runs here, so it
			// starts from the saved patterns.
			for iidNum, list := range e.radarLists {
				var known []*spacingRadar
				for _, radar := range list {
					if radar.pattern != nil {
						known = append(known, &spacingRadar{period: radar.periodS, latest: radar.pattern, saved: radar.pattern, track: radar.id})
					}
				}
				if len(known) > 0 {
					e.sorter.learn(iidNum, known)
				}
			}

		}
		// Absolute timestamps avoid accumulating fractional nanosecond truncation.
		if now.Before(clock.Now()) || us < previousUS || math.Abs(float64(now.Sub(start).Microseconds())-(us-initialUS)) > 2 {
			t.Fatalf("row %d: clock mismatch, split epochs before replay", line)
		}
		previousUS = us
		clock.AdvanceTo(now)
		if !now.Before(expiry) {
			e.expireIdleBurstsAt(now)
			if survey != nil && e.observations != nil {
				// Independent target builders never feed families or lane sync.
				for code := 0; code < 256; code++ {
					if builder := survey.builders[uint8(code)]; builder != nil {
						for _, fired := range builder.ExpireThrough(us) {
							e.observations.capture(e, &fired)
						}
					}
				}
			}
			expiry = now.Add(burstExpiryPollInterval)
		}
		if !now.Before(analysis) {
			e.analyseEqualLanes(now)
			result.Cycles++
			var usable []*radarLane
			for _, lanes := range e.equalLanes {
				for _, lane := range lanes {
					result.LaneSamples++
					if laneUsable(lane.state) {
						result.UsableSamples++
						if survey != nil {
							usable = append(usable, lane)
						}
					}
				}
			}
			if survey != nil {
				survey.sample(usable, us, now)
			}
			analysis = analysis.Add(rotationAnalysisInterval)
		}
		if !now.Before(prune) {
			e.positions.Prune()
			prune = prune.Add(positionPruneInterval)
		}
		switch fields[0] {
		case "p":
			if survey != nil {
				survey.positions[icao] = now
			}
			e.onPositionUpdate(&protocol.PositionUpdate{MsgType: protocol.MsgPositionUpdate, ICAO: icao, Lat: number(6), Lon: number(7), TS: wall})
			result.Positions++
		case "r":
			var signal *float32
			if fields[5] != "" {
				v := float32(number(5))
				signal = &v
			}
			if survey != nil && survey.targets[icao] {
				survey.reply(uint8(integer(3, 8)), icao, us, signal)
				if e.observations != nil {
					for i := range survey.bursts {
						e.observations.capture(e, &survey.bursts[i])
					}
					survey.bursts = survey.bursts[:0]
				}
				continue
			}
			event := &protocol.RadarEvent{MsgType: protocol.MsgRadarEvent, ArrivalUS: us, IID: uint8(integer(3, 8)), ICAO: icao, SignalDBFS: signal}
			e.burstMu.Lock()
			e.onRadarEventLocked(event, now)
			e.burstMu.Unlock()
			result.Replies++
		default:
			t.Fatalf("row %d: unexpected event", line)
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	if e == nil {
		t.Fatal("empty input")
	}
	if survey != nil {
		survey.finish(t, e, previousUS)
	}
	result.Bursts = e.burstsFired.Load()
	for _, lanes := range e.equalLanes {
		for _, lane := range lanes {
			c := e.equalCounts[lane]
			result.LaneFeeds += lane.bursts
			result.Frames += lane.frames
			result.Sorted += c.sorted
			result.Sole += c.sole
			result.Gated += lane.gated
			result.Seeded += lane.seeded
		}
	}
	if result.LaneFeeds != result.Sorted+result.Sole+result.Gated+result.Seeded {
		t.Fatal("lane counters disagree")
	}
	data, _ := json.Marshal(result)
	t.Logf("baseline %s", data)
	return result
}

func TestLocalisationReplayBaseline(t *testing.T) {
	if input := os.Getenv("LOCALISE_REPLAY_CSV"); input != "" {
		replayEpoch(t, input, os.Getenv("LOCALISE_REPLAY_RADARS"))
		return
	}
	// II-7 has equal periods, II-9 shares site 101, II-11 is unlisted.
	// After a clock restart even the same aircraft must start without a position.
	const base = "testdata/localise/"
	a := replayEpoch(t, base+"epoch1.csv", base+"radars.json")
	b := replayEpoch(t, base+"epoch2.csv", base+"radars.json")
	if a.Replies != 7 || a.Positions != 2 || a.Bursts != 3 || a.Seeded != 2 || a.Sole != 1 || b.Replies != 2 || b.Bursts != 1 || b.LaneFeeds != 0 {
		t.Fatalf("unexpected epochs: %+v and %+v", a, b)
	}
}
