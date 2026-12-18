package main

// Radar search: site fit per (code, period). Several radars can share one
// interrogator code, each with its own rotation period, so one fit per IID would
// mix them. This collector keeps every closed burst of each IID with the
// aircraft's position at that instant, finds the periods present, and fits each
// one on windows of one period (see radar-core/sitefit). Bursts of other radars
// land at unrelated phases and are absorbed by the fit's capped loss. Usable fits
// go to the backend, which keeps the list of radars and sends each code's radar
// back as its beam origin.
//
// It is how radars are found and placed, so it runs unless
// RADAR_CORE_SITE_FIT_FAMILIES is "0"; RADAR_CORE_SITE_FIT_PATH, if set, names a
// local log of every search and fit, as "family" records. CPU is bounded by
// running one fit at a time and idling in proportion to the time it took.
// RADAR_CORE_SITE_FIT_FAR=1 tries the far search where a fit turns
// anticlockwise (experiment, see sitefit/far.go).

import (
	"cmp"
	"crypto/sha256"
	"encoding/binary"
	"log/slog"
	"math"
	"os"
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
	famRingMax = 50000 // bursts kept per IID
	famRingAge = 30 * time.Minute
	// A quiet IID, with fewer than famBusyBursts bursts in famRingAge, keeps
	// them this long instead, so that its radars can be searched for at all.
	// Family finding pairs bursts under 30 s apart and fits use the newest
	// famMaxSweeps sweeps, which on a quiet code span several turns each (see
	// sitefit.BestSweeps), so a rate that wanders over the longer time is harmless.
	famQuietRingAge = 2 * time.Hour
	// A burst this old is placed once from its aircraft's fixes, or dropped if
	// they do not cover it. Fixes then need keeping only a few minutes, not as
	// long as the bursts.
	famSettleS     = 30.0
	famFixAge      = 5 * time.Minute
	famFixSpacingS = 1.0 // closer fixes are skipped
	famFixMax      = 600
	famMinBursts   = 1000 // per IID, before a search is attempted
	// and the bursts must reach this far back: a fit needs famMinSweeps turns,
	// over 6 min for a 12 s radar, and a busy code reaches famMinBursts in a
	// minute after a restart.
	famMinSpan = 10 * time.Minute
	// An IID with fewer bursts than this in famRingAge is quiet; see famQuietRingAge.
	famBusyBursts      = 2000
	famMinFamilyBursts = 200
	famMaxFamilies     = 3
	famInterval        = 30 * time.Minute // per IID
	famMaxSweeps       = 256
	famMinSweeps       = 32
	// A family found again among bursts split off a fitted radar is the same
	// radar if its period is this close (relative), or if it is placed this
	// close to it: a radar whose rate wanders splits by time into two periods.
	famSplitSamePeriod = 0.001
	famSplitSameSiteKM = 12.0
	famFixSweepS       = 60.0 // how often silent aircraft are dropped
	famMaxFixGapS      = 10.0 // fixes further apart than this are not interpolated
)

type famBurst struct {
	icao       uint32
	replies    uint8  // capped at 255; with placed and span10US, fills the padding after icao
	placed     bool   // lat and lon are set; see settle
	span10US   uint16 // first to last reply, in 10 µs, capped
	centroidUS float64
	wall       float64 // unix seconds
	gaps       spacing.Gaps
	lat, lon   float32 // the aircraft's position at wall, once placed; float32 is within a metre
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
	bursts        []famBurst
	nextDue       time.Time
	lastAttempt   time.Time
	searchedInput bool
	fitInputs     []fitInput
	inputEndUS    float64
	generation    uint64
	radars        []*spacingRadar // known by their pulse spacing, see spacing_shadow.go
	lastRadar     int             // id of the newest of them
}

type familyJob struct {
	iid           uint8
	generation    uint64
	guarded       bool
	receiverEpoch uint64
	period        float64
	explained     float64
	bursts        int
	sweeps        []sitefit.Sweep
	turns         int           // per sweep; more than one on a quiet code
	obs           []sitefit.Obs // the family's bursts, in time order
	kept          []famBurst    // the same bursts, for their reply gaps
	strict        []int         // of obs, the strict members (sitefit.StrictMembers): the second try
	rx            [2]float64
	// split marks a family found among bursts split off a fitted radar; it is
	// not split again, which bounds the work of one search. parent is where
	// that radar was placed.
	split  bool
	parent [2]float64
}

// splitRecord says how a fitted family divided by phase at its site.
type splitRecord struct {
	PeriodS float64 `json:"period_s"` // the placed radar's own period
	Share   float64 `json:"share"`
	On      int     `json:"on"`
	Off     int     `json:"off"`
	// FirstFit is the fit of the whole family, which placed the radar well
	// enough to split it; the record's fit is the refit on its own bursts.
	FirstFit sitefit.Result `json:"first_fit"`
	Found    []float64      `json:"found_periods_s,omitempty"` // families queued from the bursts split off
}

// sameAsParent reports a fit of bursts split off a radar that lands on that radar.
func sameAsParent(job familyJob, fit sitefit.Fit) bool {
	return job.split && sitefit.DistanceKM(job.parent[0], job.parent[1], fit.Lat, fit.Lon) < famSplitSameSiteKM
}

type familyShadow struct {
	path   string // the local log; empty when nothing is logged
	search bool   // radars are fitted and sent; false when only patterns are learned for the sorter
	sorter *burstSorter
	mu     sync.Mutex
	iids   map[uint8]*familyIID
	fixes  map[uint32][]famFix
	// nextSweep is the fix time at which silent aircraft are next dropped.
	nextSweep     float64
	rx            [2]float64
	rxSet         bool
	receiverEpoch uint64
	// queue is touched only by step.
	queue []familyJob
	send  func(*protocol.SiteFit) // reports usable fits; nil when nobody listens
	// sendPrint reports each radar's fingerprint after a search; nil when nobody listens.
	sendPrint func(*protocol.RadarFingerprint)
	// The backend's radars on each code, and the codes settled on them; see
	// search_pace.go.
	known   map[uint8]knownRadars
	settled map[uint8]bool
	cpu     hostCPU       // touched only by run
	fitASAP bool          // guarded by mu
	fitWake chan struct{} // coalesces work/config notifications
	// Where the search stands, for the Codes panel; see search_status.go.
	pending    map[uint8]int // fits queued, by code
	last       map[uint8]*lastSearch
	work       searchWork
	idleFactor float64
	freeCPU    float64
	sendStatus func(*protocol.SearchStatus)
}

type familyRecord struct {
	At             time.Time     `json:"at"`
	Kind           string        `json:"kind"`
	IID            uint8         `json:"iid"`
	PeriodS        float64       `json:"period_s"`
	Explained      float64       `json:"explained"`
	Bursts         int           `json:"bursts"`
	Sweeps         int           `json:"sweeps"`
	SweepTurns     int           `json:"sweep_turns"`
	MedianAircraft int           `json:"median_aircraft"`
	Seconds        float64       `json:"fit_seconds"`
	FromSplit      bool          `json:"from_split,omitempty"`
	SameAsParent   bool          `json:"same_as_parent,omitempty"`
	Split          *splitRecord  `json:"split,omitempty"`
	Strict         *strictRecord `json:"strict,omitempty"`
	sitefit.Result
}

// strictRecord says that a family's fit was refused and its strict members'
// fit used instead.
type strictRecord struct {
	Bursts   int            `json:"bursts"`    // the family's bursts; the record's are the strict ones
	FirstFit sitefit.Result `json:"first_fit"` // the refused fit of them all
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

// newFamilyShadow searches for radars unless enabled is "0". Then it returns nil,
// which disables all collection, unless a sorter needs the patterns. path is an
// optional log.
func newFamilyShadow(path, enabled string, sorter *burstSorter) *familyShadow {
	search := enabled != "0"
	sitefit.FarSearch = os.Getenv("RADAR_CORE_SITE_FIT_FAR") == "1"
	if !search {
		if sorter == nil {
			return nil
		}
		path = ""
	}
	return &familyShadow{
		path: path, search: search, sorter: sorter, iids: map[uint8]*familyIID{}, fixes: map[uint32][]famFix{},
		known: map[uint8]knownRadars{}, settled: map[uint8]bool{}, cpu: hostCPU{path: "/proc/stat"},
		pending: map[uint8]int{}, last: map[uint8]*lastSearch{}, idleFactor: siteFitIdleFactor, freeCPU: -1, fitWake: make(chan struct{}, 1),
	}
}

// fits reports whether sites are fitted, not only patterns learned.
func (s *familyShadow) fits() bool { return s != nil && s.search }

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
		// Place the bursts old enough, before their fixes go.
		for _, state := range s.iids {
			state.settle(s.fixes, ts-famSettleS)
		}
		// An aircraft that stops reporting is never trimmed by its own fixes, so
		// forget those whose newest fix is past the age limit.
		for id, l := range s.fixes {
			if l[len(l)-1].ts < ts-famFixAge.Seconds() {
				delete(s.fixes, id)
			}
		}
		s.nextSweep = ts + famFixSweepS
		if s.fitASAP {
			s.wakeFit()
		}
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
	if s.fitASAP && len(state.bursts) == famMinBursts {
		s.wakeFit()
	}
}

// trim drops bursts older than famRingAge before the newest, or older than
// famQuietRingAge if that would leave too few to search.
func (st *familyIID) trim() {
	if cut := st.retainedStart(); cut > 0 {
		st.bursts = slices.Delete(st.bursts, 0, cut)
	}
}

// retainedStart is shared with the ASAP eligibility check so bursts about to
// be trimmed by snapshot cannot make a code look newly eligible.
func (st *familyIID) retainedStart() int {
	if len(st.bursts) == 0 {
		return 0
	}
	newest := st.bursts[len(st.bursts)-1].wall
	cut := st.olderThan(newest - famRingAge.Seconds())
	if len(st.bursts)-cut < famBusyBursts {
		cut = st.olderThan(newest - famQuietRingAge.Seconds())
	}
	return cut
}

// olderThan counts the leading bursts before wall time t. Bursts arrive in
// close to time order.
func (st *familyIID) olderThan(t float64) int {
	cut := 0
	for cut < len(st.bursts) && st.bursts[cut].wall < t {
		cut++
	}
	return cut
}

// settle places each burst from before wall time t that is not yet placed, or
// drops it if its aircraft's fixes do not cover it.
func (st *familyIID) settle(fixes map[uint32][]famFix, t float64) {
	out := st.bursts[:0]
	for _, b := range st.bursts {
		if !b.placed && b.wall < t {
			lat, lon, ok := interpolate(fixes[b.icao], b.wall)
			if !ok {
				continue
			}
			b.lat, b.lon, b.placed = float32(lat), float32(lon), true
		}
		out = append(out, b)
	}
	clear(st.bursts[len(out):])
	st.bursts = out
}

// position is where the burst's aircraft was, placed or from the fixes now.
func (b famBurst) position(fixes map[uint32][]famFix) (lat, lon float64, ok bool) {
	if b.placed {
		return float64(b.lat), float64(b.lon), true
	}
	return interpolate(fixes[b.icao], b.wall)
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
		state.searchedInput = false
		state.fitInputs = nil
		state.lastAttempt = time.Time{}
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

// due returns the IID with enough bursts that has waited longest, one not
// settled on its known radars first.
func (s *familyShadow) due(now time.Time) (uint8, bool) {
	iid, _, ok := s.dueInMode(now)
	return iid, ok
}

func (s *familyShadow) dueInMode(now time.Time) (iid uint8, guarded, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var chosen uint8
	var found *familyIID
	for iid, state := range s.iids {
		if !s.dueLocked(state, now) {
			continue
		}
		if found == nil || s.dueBefore(iid, state, chosen, found) {
			chosen, found = iid, state
		}
	}
	if found == nil {
		return 0, s.fitASAP, false
	}
	found.nextDue = now.Add(famInterval)
	found.lastAttempt = now
	return chosen, s.fitASAP, true
}

// dueLocked preserves the normal cooldown unless the user explicitly opts out.
func (s *familyShadow) dueLocked(st *familyIID, now time.Time) bool {
	if !st.ready(now) {
		return false
	}
	if !s.fitASAP {
		return !now.Before(st.nextDue)
	}
	// Count genuinely new positioned bursts still in the retained buffer,
	// excluding everything through the last positioned input watermark.
	retained := st.bursts[st.retainedStart():]
	if len(retained) < famMinBursts ||
		float64(now.UnixNano())/1e9-retained[0].wall < famMinSpan.Seconds() {
		return false
	}
	fresh := 0
	for _, b := range retained {
		if st.searchedInput && b.centroidUS <= st.inputEndUS {
			continue
		}
		if _, _, ok := b.position(s.fixes); ok {
			fresh++
			if fresh >= famMinFamilyBursts {
				return true
			}
		}
	}
	return false
}

// ready says whether a code holds enough bursts, over a long enough time, to
// search.
func (st *familyIID) ready(now time.Time) bool {
	return len(st.bursts) >= famMinBursts && st.spanS(now) >= famMinSpan.Seconds()
}

// spanS is how far back the code's bursts reach, in seconds.
func (st *familyIID) spanS(now time.Time) float64 {
	if len(st.bursts) == 0 {
		return 0
	}
	return max(0, float64(now.UnixNano())/1e9-st.bursts[0].wall)
}

// dueBefore says whether code a goes before code b: unsettled first, then the
// one that has waited longest, then the lower code. The caller holds s.mu.
func (s *familyShadow) dueBefore(a uint8, sa *familyIID, b uint8, sb *familyIID) bool {
	if s.fitASAP {
		if !sa.lastAttempt.Equal(sb.lastAttempt) {
			return sa.lastAttempt.Before(sb.lastAttempt)
		}
		return a < b
	}
	if s.settled[a] != s.settled[b] {
		return !s.settled[a]
	}
	if !sa.nextDue.Equal(sb.nextDue) {
		return sa.nextDue.Before(sb.nextDue)
	}
	return a < b
}

// updateReceiverLocked preserves the existing legacy snapshot reset.
func (s *familyShadow) updateReceiverLocked(rx [2]float64) {
	if s.rxSet && rx != s.rx {
		for _, state := range s.iids {
			state.bursts = nil
			state.generation++
			state.searchedInput = false
			state.fitInputs = nil
			state.lastAttempt = time.Time{}
		}
	}
	s.rx, s.rxSet = rx, true
}

// Receiver updates and opted-in publications share mu. The socket writer's
// callbacks queue messages only, and never perform a socket write here.
func (s *familyShadow) applyReceiverConfig(key string, value interface{}) {
	s.mu.Lock()
	before := rcconfig.Get()
	rcconfig.Apply(key, value)
	cfg := rcconfig.Get()
	rx := [2]float64{cfg.ReceiverLat, cfg.ReceiverLon}
	changed := cfg.HasReceiver && (!before.HasReceiver || rx != [2]float64{before.ReceiverLat, before.ReceiverLon})
	if changed {
		s.receiverEpoch++
	}
	wake := changed && s.fitASAP
	if wake && s.rxSet {
		s.updateReceiverLocked(rx)
	}
	s.mu.Unlock()
	if wake {
		s.wakeFit()
	}
}

// snapshot resolves the IID's recent bursts to positions, in time order. It
// also returns those bursts, the generation and the number of bursts it
// started from.
func (s *familyShadow) snapshot(iid uint8, rx [2]float64) (obs []sitefit.Obs, kept []famBurst, total int, generation uint64) {
	obs, kept, total, scope := s.snapshotForSearch(iid, rx, false)
	return obs, kept, total, scope.generation
}

func (s *familyShadow) snapshotForSearch(iid uint8, rx [2]float64, forceGuard bool) (obs []sitefit.Obs, kept []famBurst, total int, scope familyJob) {
	s.mu.Lock()
	defer s.mu.Unlock()
	scope = familyJob{iid: iid, rx: rx, guarded: s.fitASAP || forceGuard, receiverEpoch: s.receiverEpoch}
	if scope.guarded {
		// The config read by step predates due(). Never roll a newer receiver
		// location back to a stale proposal when the RPC lands between them.
		cfg := rcconfig.Get()
		if !cfg.HasReceiver || rx != [2]float64{cfg.ReceiverLat, cfg.ReceiverLon} {
			return nil, nil, 0, scope
		}
	}
	s.updateReceiverLocked(rx)
	state := s.iids[iid]
	if state == nil {
		return nil, nil, 0, scope
	}
	state.trim()
	total = len(state.bursts)
	obs = make([]sitefit.Obs, 0, total)
	kept = make([]famBurst, 0, total)
	ordered := slices.Clone(state.bursts)
	slices.SortStableFunc(ordered, func(a, b famBurst) int { return cmp.Compare(a.centroidUS, b.centroidUS) })
	for _, b := range ordered {
		if lat, lon, ok := b.position(s.fixes); ok {
			obs = append(obs, sitefit.Obs{ICAO: b.icao, T: b.centroidUS / 1e6, Lat: lat, Lon: lon})
			kept = append(kept, b)
		}
	}
	// A scalar watermark is cheap and preserves the normal search's input
	// boundary on first enable, without hashing legacy candidate members.
	if len(kept) > 0 {
		end := kept[len(kept)-1].centroidUS
		if !state.searchedInput || end > state.inputEndUS {
			state.inputEndUS = end
		}
		state.searchedInput = true
	}
	scope.generation = state.generation
	return obs, kept, total, scope
}

// prepare searches an IID for periods and queues one fit job for each usable
// family, plus a discovery record.
func (s *familyShadow) prepare(iid uint8, rx [2]float64, now time.Time) {
	s.prepareInMode(iid, rx, now, false)
}

func (s *familyShadow) prepareInMode(iid uint8, rx [2]float64, now time.Time, forceGuard bool) {
	obs, kept, total, scope := s.snapshotForSearch(iid, rx, forceGuard)
	if obs == nil && scope.guarded { // e.g. receiver changed since due
		return
	}
	record := discoveryRecord{At: now.UTC(), Kind: "discovery", IID: iid, Bursts: total, Positioned: len(obs)}
	bursts := make([]sitefit.BurstTime, len(obs))
	for i, o := range obs {
		bursts[i] = sitefit.BurstTime{ICAO: o.ICAO, T: o.T}
	}
	families := sitefit.FindFamilies(bursts, famMaxFamilies)
	periods := make([]float64, len(families))
	for i, family := range families {
		periods[i] = family.PeriodS
	}
	queued := make([]bool, len(families))
	outcomes := make([]string, len(families))
	var jobs []familyJob
	qualified := 0
	for i, family := range families {
		record.Periods = append(record.Periods, family.PeriodS)
		outcomes[i] = "found"
		if !s.search {
			continue
		}
		job, skipped := newFamilyJob(iid, scope.generation, family, sitefit.StrictMembers(bursts, family), obs, kept, rx, false)
		if skipped != "" {
			record.Skipped = append(record.Skipped, skipped)
			outcomes[i] = skipped
			continue
		}
		qualified++
		job.guarded, job.receiverEpoch = scope.guarded, scope.receiverEpoch
		if !s.recordFitInput(job) {
			outcomes[i] = "unchanged fit input"
			continue
		}
		jobs = append(jobs, job)
		queued[i] = true
		outcomes[i] = "queued"
	}
	// A search that could not fit a period it found, on too little data say,
	// says nothing about whether the code holds only its confirmed radars.
	if !s.commitSearch(scope, now, total, periods, outcomes, qualified == len(families), jobs) {
		return
	}
	if err := s.log(record); err != nil {
		slog.Warn("radar-core: site fit family log write failed", "error", err)
	}
	s.logSpacing(scope, bursts, kept, families, queued, now)
}

// commitSearch keeps retired discovery work from changing state or queueing jobs.
func (s *familyShadow) commitSearch(scope familyJob, now time.Time, total int, periods []float64, outcomes []string, canSettle bool, jobs []familyJob) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if scope.guarded && !s.currentLocked(scope) {
		return false
	}
	if canSettle {
		s.settleLocked(scope.iid, periods, now)
	} else {
		delete(s.settled, scope.iid)
	}
	s.last[scope.iid] = &lastSearch{at: now, bursts: total, periods: periods, outcomes: outcomes}
	for _, job := range jobs {
		s.enqueueLocked(job)
	}
	return true
}

// newFamilyJob gathers a family's bursts into a fit job, or says why not.
// obs and kept are aligned and in time order.
func newFamilyJob(
	iid uint8, generation uint64, family sitefit.Family, strict []int, obs []sitefit.Obs, kept []famBurst, rx [2]float64, split bool,
) (familyJob, string) {
	if len(family.Members) < famMinFamilyBursts {
		return familyJob{}, "few bursts"
	}
	members := make([]sitefit.Obs, len(family.Members))
	memberBursts := make([]famBurst, len(family.Members))
	for i, idx := range family.Members {
		members[i], memberBursts[i] = obs[idx], kept[idx]
	}
	sweeps, turns := sitefit.BestSweeps(members, family.PeriodS, rx[0], rx[1])
	if len(sweeps) < famMinSweeps {
		return familyJob{}, "few sweeps"
	}
	if len(sweeps) > famMaxSweeps {
		sweeps = sweeps[len(sweeps)-famMaxSweeps:]
	}
	isStrict := make(map[int]bool, len(strict))
	for _, idx := range strict {
		isStrict[idx] = true
	}
	var strictAt []int
	for i, idx := range family.Members {
		if isStrict[idx] {
			strictAt = append(strictAt, i)
		}
	}
	return familyJob{
		iid: iid, generation: generation, period: family.PeriodS, explained: family.Explained,
		bursts: len(family.Members), sweeps: sweeps, turns: turns, obs: members, kept: memberBursts, strict: strictAt,
		rx: rx, split: split,
	}, ""
}

// strictJob is the job on its strict members only, if they are fewer than all
// and enough to fit.
func (job familyJob) strictJob() (familyJob, bool) {
	if len(job.strict) == 0 || len(job.strict) == len(job.obs) {
		return familyJob{}, false
	}
	out := job
	out.obs, out.kept, out.strict = make([]sitefit.Obs, len(job.strict)), make([]famBurst, len(job.strict)), nil
	for i, idx := range job.strict {
		out.obs[i], out.kept[i] = job.obs[idx], job.kept[idx]
	}
	out.bursts = len(out.obs)
	out.sweeps, out.turns = sitefit.BestSweeps(out.obs, job.period, job.rx[0], job.rx[1])
	if len(out.sweeps) < famMinSweeps {
		return familyJob{}, false
	}
	if len(out.sweeps) > famMaxSweeps {
		out.sweeps = out.sweeps[len(out.sweeps)-famMaxSweeps:]
	}
	return out, true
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
	return s.currentLocked(job)
}

func (s *familyShadow) currentLocked(job familyJob) bool {
	state := s.iids[job.iid]
	return state != nil && state.generation == job.generation &&
		(!job.guarded || s.receiverEpoch == job.receiverEpoch)
}

// fit evaluates one job and logs it, unless the IID was cleared meanwhile.
func (s *familyShadow) fit(job familyJob) {
	started := time.Now()
	outcome := "no fit"
	defer func() { s.fitted(job, outcome) }()
	result, ok := sitefit.Evaluate(job.sweeps)
	if !ok || !s.current(job) {
		return
	}
	// A refused fit is tried again on the bursts that line up with the period
	// more than once (sitefit.StrictMembers). On the captures of 8 Dec this
	// gave 10 usable fits where there were none, each within 0.5-6.4 km of a
	// listed radar, and cannot lose one.
	var strict *strictRecord
	if !result.Usable {
		if second, ok := job.strictJob(); ok {
			if again, ok := sitefit.Evaluate(second.sweeps); ok && again.Usable {
				strict = &strictRecord{Bursts: job.bursts, FirstFit: result}
				job, result = second, again
			}
		}
	}
	if job.guarded && !s.current(job) {
		return
	}
	aircraft := make([]int, len(job.sweeps))
	for i, sweep := range job.sweeps {
		aircraft[i] = sweep.Aircraft()
	}
	slices.Sort(aircraft)
	record := familyRecord{
		At: time.Now().UTC(), Kind: "family", IID: job.iid, PeriodS: job.period, Explained: job.explained,
		Bursts: job.bursts, Sweeps: len(job.sweeps), SweepTurns: job.turns, MedianAircraft: aircraft[len(aircraft)/2],
		FromSplit: job.split, Strict: strict, Result: result,
	}
	// Another radar's bursts in the family pull the fit about. Once the fit has
	// placed this radar roughly, its own bursts line up at one phase of its turn:
	// refit on those, at its own period, and search the rest for other radars.
	// A fit beyond the search area is split only when it is usable there.
	period, own := job.period, allIndexes(len(job.obs))
	if !result.Fit.AtBound || result.Usable {
		split, ok := sitefit.SplitByPhase(job.obs, result.Fit, job.period)
		if ok && split.Share >= sitefit.SplitMinShare {
			if refit, ok := s.refit(job, split); ok {
				period, own = split.PeriodS, split.On
				record.Split = &splitRecord{
					PeriodS: split.PeriodS, Share: split.Share, On: len(split.On), Off: len(split.Off), FirstFit: result,
				}
				result, record.Result = refit, refit
				if !job.split && refit.Usable {
					record.Split.Found = s.searchSplitOff(job, split, refit.Fit)
				}
			}
		}
	}
	record.Seconds = time.Since(started).Seconds()
	record.SameAsParent = sameAsParent(job, result.Fit)
	if err := s.log(record); err != nil {
		slog.Warn("radar-core: site fit family log write failed", "error", err)
	}
	outcome = map[bool]string{true: "usable", false: "not usable"}[result.Usable]
	if record.SameAsParent {
		outcome = "same radar"
		return // the radar it was split from, already reported
	}
	var report *protocol.SiteFit
	if s.send != nil && result.Usable {
		report = &protocol.SiteFit{
			MsgType: protocol.MsgSiteFit, IID: job.iid, PeriodS: period,
			Lat: result.Fit.Lat, Lon: result.Fit.Lon,
			Bursts: uint32(len(own)), At: float64(record.At.UnixMilli()) / 1e3,
			LossS: result.Fit.LossS, HalvesKM: result.HalvesKM, Model: sitefit.ModelVersion,
		}
	}
	if !job.guarded && report != nil {
		s.send(report)
		report = nil
	}
	var fp *protocol.RadarFingerprint
	if s.sendPrint != nil {
		fp = jobFingerprint(job, period, own, record.At)
	}
	s.publishFit(job, report, fp)
}

// The prepared messages cross the generation boundary together. Production
// callbacks only enqueue; construction and actual socket writes stay outside mu.
func (s *familyShadow) publishFit(job familyJob, report *protocol.SiteFit, fp *protocol.RadarFingerprint) {
	if job.guarded {
		s.mu.Lock()
		defer s.mu.Unlock()
		if !s.currentLocked(job) {
			return
		}
	}
	if report != nil && s.send != nil {
		s.send(report)
	}
	if fp != nil && s.sendPrint != nil {
		s.sendPrint(fp)
	}
}

// refit fits the radar's own bursts at its own period.
func (s *familyShadow) refit(job familyJob, split sitefit.Split) (sitefit.Result, bool) {
	own := make([]sitefit.Obs, len(split.On))
	for i, idx := range split.On {
		own[i] = job.obs[idx]
	}
	sweeps, _ := sitefit.BestSweeps(own, split.PeriodS, job.rx[0], job.rx[1])
	if len(sweeps) < famMinSweeps {
		return sitefit.Result{}, false
	}
	if len(sweeps) > famMaxSweeps {
		sweeps = sweeps[len(sweeps)-famMaxSweeps:]
	}
	return sitefit.Evaluate(sweeps)
}

func allIndexes(n int) []int {
	out := make([]int, n)
	for i := range out {
		out[i] = i
	}
	return out
}

// searchSplitOff searches the bursts that are not the placed radar's for other
// periods, and queues a fit for each new one. It returns their periods.
func (s *familyShadow) searchSplitOff(job familyJob, split sitefit.Split, placed sitefit.Fit) []float64 {
	if len(split.Off) < famMinFamilyBursts {
		return nil
	}
	obs := make([]sitefit.Obs, len(split.Off))
	kept := make([]famBurst, len(split.Off))
	bursts := make([]sitefit.BurstTime, len(split.Off))
	for i, idx := range split.Off {
		obs[i], kept[i] = job.obs[idx], job.kept[idx]
		bursts[i] = sitefit.BurstTime{ICAO: obs[i].ICAO, T: obs[i].T}
	}
	var found []float64
	for _, family := range sitefit.FindFamilies(bursts, famMaxFamilies) {
		if math.Abs(family.PeriodS/split.PeriodS-1) < famSplitSamePeriod {
			continue // the placed radar again, from bursts near the edge of its phase
		}
		strict := sitefit.StrictMembers(bursts, family)
		if next, skipped := newFamilyJob(job.iid, job.generation, family, strict, obs, kept, job.rx, true); skipped == "" {
			next.guarded, next.receiverEpoch = job.guarded, job.receiverEpoch
			next.parent = [2]float64{placed.Lat, placed.Lon}
			if !s.recordFitInput(next) {
				continue
			}
			s.mu.Lock()
			if next.guarded && !s.currentLocked(next) {
				s.mu.Unlock()
				continue
			}
			s.enqueueLocked(next)
			if last := s.last[job.iid]; last != nil {
				last.set(next.period, "queued")
			}
			s.mu.Unlock()
			found = append(found, family.PeriodS)
		}
	}
	return found
}

// step does one unit of work: a queued fit, otherwise a search of the IID that
// is due. It returns how long the work took, or zero if there was none.
func (s *familyShadow) step(now time.Time) time.Duration {
	started := time.Now()
	if len(s.queue) > 0 {
		job := s.queue[0]
		s.queue = s.queue[1:]
		job.guarded = job.guarded || s.fitASAPEnabled()
		if job.guarded && !s.current(job) {
			s.fitted(job, "superseded fit")
			return time.Since(started)
		}
		s.working(job.iid, true)
		defer s.done()
		s.fit(job)
		return time.Since(started)
	}
	cfg := rcconfig.Get()
	if !cfg.HasReceiver {
		return 0
	}
	iid, forceGuard, ok := s.dueInMode(now)
	if !ok {
		return 0
	}
	s.working(iid, false)
	defer s.done()
	s.prepareInMode(iid, [2]float64{cfg.ReceiverLat, cfg.ReceiverLon}, now, forceGuard)
	return time.Since(started)
}

// Bounded plan history prevents unchanged siblings being refitted merely
// because another family on their IID brought in enough new positioned bursts.
const famRememberFitInputs = 32

type fitInput struct {
	period float64
	split  bool
	rows   [32]byte
}

func (s *familyShadow) recordFitInput(job familyJob) bool {
	if !s.fitASAPEnabled() {
		return true
	}
	h := sha256.New()
	var row [12]byte
	for _, b := range job.kept {
		binary.LittleEndian.PutUint32(row[:4], b.icao)
		binary.LittleEndian.PutUint64(row[4:], math.Float64bits(b.centroidUS))
		h.Write(row[:])
	}
	var digest [32]byte
	h.Sum(digest[:0])
	input := fitInput{period: job.period, split: job.split, rows: digest}

	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.fitASAP {
		return true
	}
	state := s.iids[job.iid]
	if state == nil || !s.currentLocked(job) {
		return false
	}
	for _, prev := range state.fitInputs {
		if prev.rows == input.rows && prev.split == input.split &&
			math.Abs(prev.period/input.period-1) < famSplitSamePeriod {
			return false
		}
	}
	if len(state.fitInputs) == famRememberFitInputs {
		state.fitInputs = slices.Delete(state.fitInputs, 0, 1)
	}
	state.fitInputs = append(state.fitInputs, input)
	return true
}

func (s *familyShadow) wakeFit() {
	select {
	case s.fitWake <- struct{}{}:
	default:
	}
}

func (s *familyShadow) setFitASAP(enabled bool) {
	if s == nil {
		return
	}
	s.mu.Lock()
	changed := s.fitASAP != enabled
	s.fitASAP = enabled
	if changed && enabled {
		s.idleFactor, s.freeCPU = 0, -1
	} else if changed {
		s.idleFactor, s.freeCPU = siteFitIdleFactor, -1
	}
	s.mu.Unlock()
	if changed && enabled {
		s.wakeFit()
	}
}

func (s *familyShadow) fitASAPEnabled() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.fitASAP
}

// run keeps one worker and the existing queue. In ASAP mode it drains eligible
// work without a CPU sleep; idle polling still handles spans growing with time.
func (s *familyShadow) run(stop <-chan struct{}) {
	wait := siteFitPoll
	for {
		timer := time.NewTimer(wait)
		select {
		case <-stop:
			timer.Stop()
			return
		case <-s.fitWake:
			timer.Stop()
		case <-timer.C:
		}
		select {
		case <-stop:
			return
		default:
		}
		wait = siteFitPoll
		if took := s.step(time.Now()); took > 0 {
			if s.fitASAPEnabled() {
				wait = 0
				continue
			}
			free, known := s.cpu.freeShare()
			factor := searchIdleFactor(free, known)
			s.pace(factor, free, known)
			wait = max(wait, time.Duration(factor*float64(took)))
		}
	}
}
