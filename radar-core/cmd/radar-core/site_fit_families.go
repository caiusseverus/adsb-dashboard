package main

// Shadow site fit per (code, period). Several radars can share one interrogator
// code, each with its own rotation period, so one fit per IID mixes them. This
// collector keeps every closed burst of each IID with the aircraft's position at
// that instant, finds the periods present, and fits each one on windows of one
// period (see radar-core/sitefit). Bursts of other radars land at unrelated
// phases and are absorbed by the fit's capped loss. Results go to the same local
// log as the per-IID shadow, as "family" records, and usable ones to the backend,
// which keeps the list of radars. The operational solver does not use them.
//
// It is off unless both RADAR_CORE_SITE_FIT_PATH and RADAR_CORE_SITE_FIT_FAMILIES
// are set. CPU is bounded by running one fit at a time and idling in proportion
// to the time it took, as the per-IID shadow does.

import (
	"cmp"
	"log/slog"
	"math"
	"slices"
	"sort"
	"sync"
	"time"

	rcconfig "github.com/caiusseverus/adsb-dashboard/radar-core/config"
	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
	"github.com/caiusseverus/adsb-dashboard/radar-core/sitefit"
	"github.com/caiusseverus/adsb-dashboard/radar-core/spacing"
)

const (
	famRingMax         = 50000 // bursts kept per IID
	famRingAge         = 30 * time.Minute
	famFixAge          = 35 * time.Minute
	famFixSpacingS     = 1.0 // closer fixes are skipped
	famFixMax          = 2000
	famMinBursts       = 2000 // per IID, before a search is attempted
	famMinFamilyBursts = 200
	famMaxFamilies     = 3
	famInterval        = 30 * time.Minute // per IID
	famMaxSweeps       = 256
	famMinSweeps       = 32
	famFixSweepS       = 60.0 // how often silent aircraft are dropped
	famMaxFixGapS      = 10.0 // fixes further apart than this are not interpolated
)

type famBurst struct {
	icao       uint32
	replies    uint8  // capped at 255; with span10US, fills the padding after icao
	span10US   uint16 // first to last reply, in 10 µs, capped
	centroidUS float64
	wall       float64 // unix seconds
	gaps       spacing.Gaps
}

// newFamBurst keeps what a search needs of one burst.
func newFamBurst(icao uint32, centroidUS, wall float64, gapsUS []float64) famBurst {
	span := 0.0
	for _, gap := range gapsUS {
		span += gap
	}
	return famBurst{
		icao: icao, centroidUS: centroidUS, wall: wall, gaps: spacing.NewGaps(gapsUS),
		replies:  uint8(min(len(gapsUS)+1, math.MaxUint8)),
		span10US: uint16(min(max(span, 0)/10, math.MaxUint16)),
	}
}

type famFix struct{ ts, lat, lon float64 }

type familyIID struct {
	bursts     []famBurst
	nextDue    time.Time
	generation uint64
	radars     []*spacingRadar // known by their pulse spacing, see spacing_shadow.go
	lastRadar  int             // id of the newest of them
}

type familyJob struct {
	iid        uint8
	generation uint64
	period     float64
	explained  float64
	bursts     int
	sweeps     []sitefit.Sweep
}

type familyShadow struct {
	path   string // empty when nothing is logged or fitted, only learned for sorter
	sorter *burstSorter
	mu     sync.Mutex
	iids   map[uint8]*familyIID
	fixes  map[uint32][]famFix
	// nextSweep is the fix time at which silent aircraft are next dropped.
	nextSweep float64
	rx        [2]float64
	rxSet     bool
	// queue is touched only by step.
	queue []familyJob
	send  func(*protocol.SiteFit) // reports usable fits; nil when nobody listens
	// sendPrint reports each radar's fingerprint after a search; nil when nobody listens.
	sendPrint func(*protocol.RadarFingerprint)
}

type familyRecord struct {
	At             time.Time `json:"at"`
	Kind           string    `json:"kind"`
	IID            uint8     `json:"iid"`
	PeriodS        float64   `json:"period_s"`
	Explained      float64   `json:"explained"`
	Bursts         int       `json:"bursts"`
	Sweeps         int       `json:"sweeps"`
	MedianAircraft int       `json:"median_aircraft"`
	Seconds        float64   `json:"fit_seconds"`
	sitefit.Result
}

type discoveryRecord struct {
	At         time.Time `json:"at"`
	Kind       string    `json:"kind"`
	IID        uint8     `json:"iid"`
	Bursts     int       `json:"bursts"`
	Positioned int       `json:"positioned"`
	Periods    []float64 `json:"periods_s"`
	// Skipped names families found but not fitted, with the reason.
	Skipped []string `json:"skipped,omitempty"`
}

// newFamilyShadow returns nil, which disables all collection, unless both a
// log path and the families switch are set, or a sorter needs the patterns.
func newFamilyShadow(path, enabled string, sorter *burstSorter) *familyShadow {
	if path == "" || enabled == "" || enabled == "0" {
		if sorter == nil {
			return nil
		}
		path = ""
	}
	return &familyShadow{path: path, sorter: sorter, iids: map[uint8]*familyIID{}, fixes: map[uint32][]famFix{}}
}

// fits reports whether sites are fitted, not only patterns learned.
func (s *familyShadow) fits() bool { return s != nil && s.path != "" }

// observePosition records an ADS-B fix. Fixes closer than famFixSpacingS, or
// out of order, are ignored.
func (s *familyShadow) observePosition(icao uint32, lat, lon, ts float64) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	list := s.fixes[icao]
	if n := len(list); n > 0 && ts-list[n-1].ts < famFixSpacingS {
		return
	}
	list = append(list, famFix{ts, lat, lon})
	cut := 0
	for cut < len(list)-1 && list[cut].ts < ts-famFixAge.Seconds() {
		cut++
	}
	if over := len(list) - cut - famFixMax; over > 0 {
		cut += over
	}
	if cut > 0 {
		list = slices.Delete(list, 0, cut)
	}
	s.fixes[icao] = list
	if ts >= s.nextSweep {
		// An aircraft that stops reporting is never trimmed by its own fixes, so
		// forget those whose newest fix is past the age limit.
		for id, l := range s.fixes {
			if l[len(l)-1].ts < ts-famFixAge.Seconds() {
				delete(s.fixes, id)
			}
		}
		s.nextSweep = ts + famFixSweepS
	}
}

// observeBurst records a closed burst. anchor is the IID's latest event: its
// arrival time on the receiver clock and when it was received, which places the
// burst on the wall clock the positions use.
func (s *familyShadow) observeBurst(iid uint8, icao uint32, centroidUS, anchorArrivalUS float64, anchorReceived time.Time, gapsUS []float64) {
	if s == nil {
		return
	}
	wall := float64(anchorReceived.UnixNano())/1e9 + (centroidUS-anchorArrivalUS)/1e6
	s.mu.Lock()
	defer s.mu.Unlock()
	state := s.iids[iid]
	if state == nil {
		state = &familyIID{}
		s.iids[iid] = state
	}
	state.bursts = append(state.bursts, newFamBurst(icao, centroidUS, wall, gapsUS))
	if n := len(state.bursts); n > famRingMax {
		state.bursts = slices.Delete(state.bursts, 0, n-famRingMax*9/10)
	} else if n%512 == 0 {
		state.trim()
	}
}

// trim drops bursts older than famRingAge before the newest.
func (st *familyIID) trim() {
	if len(st.bursts) == 0 {
		return
	}
	cutoff := st.bursts[len(st.bursts)-1].wall - famRingAge.Seconds()
	cut := 0
	for cut < len(st.bursts) && st.bursts[cut].wall < cutoff {
		cut++
	}
	if cut > 0 {
		st.bursts = slices.Delete(st.bursts, 0, cut)
	}
}

// clear forgets an IID after a reset, which restarts its clock.
func (s *familyShadow) clear(iid uint8) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if state := s.iids[iid]; state != nil {
		state.bursts, state.nextDue, state.radars = nil, time.Time{}, nil
		state.generation++
	}
	s.sorter.learn(iid, nil)
}

// interpolate places an aircraft at wall time t between the two fixes around
// it, as the offline fits did.
func interpolate(fixes []famFix, t float64) (lat, lon float64, ok bool) {
	j := sort.Search(len(fixes), func(i int) bool { return fixes[i].ts >= t })
	if j == 0 || j == len(fixes) {
		return 0, 0, false
	}
	a, b := fixes[j-1], fixes[j]
	if b.ts-a.ts > famMaxFixGapS {
		return 0, 0, false
	}
	f := (t - a.ts) / max(b.ts-a.ts, 1e-9)
	return a.lat + f*(b.lat-a.lat), a.lon + f*(b.lon-a.lon), true
}

// due returns the IID with enough bursts that has waited longest.
func (s *familyShadow) due(now time.Time) (uint8, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var chosen uint8
	var found *familyIID
	for iid, state := range s.iids {
		if len(state.bursts) < famMinBursts || now.Before(state.nextDue) {
			continue
		}
		if found == nil || state.nextDue.Before(found.nextDue) ||
			(state.nextDue.Equal(found.nextDue) && iid < chosen) {
			chosen, found = iid, state
		}
	}
	if found == nil {
		return 0, false
	}
	found.nextDue = now.Add(famInterval)
	return chosen, true
}

// snapshot resolves the IID's recent bursts to positions, in time order. It
// also returns those bursts, the generation and the number of bursts it
// started from.
func (s *familyShadow) snapshot(iid uint8, rx [2]float64) (obs []sitefit.Obs, kept []famBurst, total int, generation uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.rxSet && rx != s.rx {
		for _, state := range s.iids {
			state.bursts = nil
			state.generation++
		}
	}
	s.rx, s.rxSet = rx, true
	state := s.iids[iid]
	if state == nil {
		return nil, nil, 0, 0
	}
	state.trim()
	total = len(state.bursts)
	obs = make([]sitefit.Obs, 0, total)
	kept = make([]famBurst, 0, total)
	ordered := slices.Clone(state.bursts)
	slices.SortStableFunc(ordered, func(a, b famBurst) int { return cmp.Compare(a.centroidUS, b.centroidUS) })
	for _, b := range ordered {
		if lat, lon, ok := interpolate(s.fixes[b.icao], b.wall); ok {
			obs = append(obs, sitefit.Obs{ICAO: b.icao, T: b.centroidUS / 1e6, Lat: lat, Lon: lon})
			kept = append(kept, b)
		}
	}
	return obs, kept, total, state.generation
}

// prepare searches an IID for periods and queues one fit job for each usable
// family, plus a discovery record.
func (s *familyShadow) prepare(iid uint8, rx [2]float64, now time.Time) {
	obs, kept, total, generation := s.snapshot(iid, rx)
	record := discoveryRecord{At: now.UTC(), Kind: "discovery", IID: iid, Bursts: total, Positioned: len(obs)}
	bursts := make([]sitefit.BurstTime, len(obs))
	for i, o := range obs {
		bursts[i] = sitefit.BurstTime{ICAO: o.ICAO, T: o.T}
	}
	families := sitefit.FindFamilies(bursts, famMaxFamilies)
	for _, family := range families {
		record.Periods = append(record.Periods, family.PeriodS)
		if s.path == "" {
			continue
		}
		if len(family.Members) < famMinFamilyBursts {
			record.Skipped = append(record.Skipped, "few bursts")
			continue
		}
		members := make([]sitefit.Obs, len(family.Members))
		for i, idx := range family.Members {
			members[i] = obs[idx]
		}
		sweeps := sitefit.WindowSweeps(members, family.PeriodS, rx[0], rx[1])
		if len(sweeps) < famMinSweeps {
			record.Skipped = append(record.Skipped, "few sweeps")
			continue
		}
		if len(sweeps) > famMaxSweeps {
			sweeps = sweeps[len(sweeps)-famMaxSweeps:]
		}
		s.queue = append(s.queue, familyJob{
			iid: iid, generation: generation, period: family.PeriodS, explained: family.Explained,
			bursts: len(family.Members), sweeps: sweeps,
		})
	}
	if err := s.log(record); err != nil {
		slog.Warn("radar-core: site fit family log write failed", "error", err)
	}
	s.logSpacing(iid, generation, bursts, kept, families, now)
}

// log appends a record, if there is a log.
func (s *familyShadow) log(record any) error {
	if s.path == "" {
		return nil
	}
	return appendJSONLine(s.path, record)
}

func (s *familyShadow) current(job familyJob) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	state := s.iids[job.iid]
	return state != nil && state.generation == job.generation
}

// fit evaluates one job and logs it, unless the IID was cleared meanwhile.
func (s *familyShadow) fit(job familyJob) {
	started := time.Now()
	result, ok := sitefit.Evaluate(job.sweeps)
	if !ok || !s.current(job) {
		return
	}
	aircraft := make([]int, len(job.sweeps))
	for i, sweep := range job.sweeps {
		aircraft[i] = sweep.Aircraft()
	}
	slices.Sort(aircraft)
	record := familyRecord{
		At: time.Now().UTC(), Kind: "family", IID: job.iid, PeriodS: job.period, Explained: job.explained,
		Bursts: job.bursts, Sweeps: len(job.sweeps), MedianAircraft: aircraft[len(aircraft)/2],
		Seconds: time.Since(started).Seconds(), Result: result,
	}
	if err := s.log(record); err != nil {
		slog.Warn("radar-core: site fit family log write failed", "error", err)
	}
	if s.send != nil && result.Usable {
		s.send(&protocol.SiteFit{
			MsgType: protocol.MsgSiteFit, IID: job.iid, PeriodS: job.period,
			Lat: result.Fit.Lat, Lon: result.Fit.Lon,
			Bursts: uint32(job.bursts), At: float64(record.At.UnixMilli()) / 1e3,
		})
	}
}

// step does one unit of work: a queued fit, otherwise a search of the IID that
// is due. It returns how long the work took, or zero if there was none.
func (s *familyShadow) step(now time.Time) time.Duration {
	started := time.Now()
	if len(s.queue) > 0 {
		job := s.queue[0]
		s.queue = s.queue[1:]
		s.fit(job)
		return time.Since(started)
	}
	cfg := rcconfig.Get()
	if !cfg.HasReceiver {
		return 0
	}
	iid, ok := s.due(now)
	if !ok {
		return 0
	}
	s.prepare(iid, [2]float64{cfg.ReceiverLat, cfg.ReceiverLon}, now)
	return time.Since(started)
}

// run works one step at a time and idles in proportion to the work done.
func (s *familyShadow) run(stop <-chan struct{}) {
	wait := siteFitPoll
	for {
		select {
		case <-stop:
			return
		case <-time.After(wait):
		}
		wait = siteFitPoll
		if took := s.step(time.Now()); took > 0 {
			wait = max(wait, siteFitIdleFactor*took)
		}
	}
}
