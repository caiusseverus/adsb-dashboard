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
// Where a fit turns anticlockwise it tries the far search (sitefit/far.go),
// unless RADAR_CORE_SITE_FIT_FAR is "0". It also searches quiet codes a second
// way (long_fit_search.go), unless RADAR_CORE_SITE_FIT_LONG is "0".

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
	// ASAP mode takes a fit input as unchanged if its bursts are the same and
	// its period is this close (relative).
	famSameInputPeriod = 0.001
	// A family found among bursts split off a fitted radar is that radar again
	// if it is placed this close to it. Its period cannot tell: approach radars
	// in North America nearly all turn at 4.61-4.63 s, and one code can hold
	// several within 0.02 % of each other. Until 22 Dec 2026 a period within
	// 0.1 % of the placed radar's was dropped unfitted, which lost Cincinnati,
	// O'Hare and six more of 28 radars on one station's 4 h sample.
	famSplitSameSiteKM = 12.0
	// A radar found among split-off bursts has its own leftovers searched
	// once more. Within one search window II-7's 4.0035, 4.0090 and 4.0100 s
	// radars are one family: the first fit places r22, its leftovers r60, and
	// only r60's leftovers hold the third, 98 km from r60 (cap1-cap4, 20 Dec
	// 2026). A third level finds Baltimore behind three others on II-3.
	famMaxSplitDepth = 3
	famFixSweepS     = 60.0 // how often silent aircraft are dropped
	famMaxFixGapS    = 10.0 // fixes further apart than this are not interpolated
)

const unavailableFamilyWallRevision = ^uint64(0)

type famBurst struct {
	icao         uint32
	replies      uint8          // capped at 255
	settledBasis familyFixBasis // unknown until placed; then the bracket's actual basis
	span10US     uint16         // first to last reply, in 10 µs, capped
	centroidUS   float64
	wall         float64 // host-receipt fallback only; native uses centroidUS
	gaps         spacing.Gaps
	// The ring has a 48-byte per-burst budget. Before settlement this
	// holds the complete fallback revision; afterward we no longer bracket
	// the burst, so reuse the slot for its two float32 coordinates.
	positionOrWallRevision uint64
}

func (b famBurst) placed() bool { return b.settledBasis != unknownFamilyBasis }

func (b *famBurst) setPosition(lat, lon float64, basis familyFixBasis) {
	b.positionOrWallRevision = uint64(math.Float32bits(float32(lat)))<<32 |
		uint64(math.Float32bits(float32(lon)))
	b.settledBasis = basis
}

// settledPosition is only valid when placed. Coordinates retain the same
// float32 representation used before position provenance was tracked.
func (b famBurst) settledPosition() (lat, lon float64) {
	return float64(math.Float32frombits(uint32(b.positionOrWallRevision >> 32))),
		float64(math.Float32frombits(uint32(b.positionOrWallRevision)))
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

type famFix struct {
	ts, lat, lon float64
	provenance   *protocol.PositionProvenance
	wallRevision uint64
	receiptS     float64 // monotonic host age only, for retired wall mappings
	cohort       uint64  // unique consecutive provenance run within this aircraft
	runOffset    int
}

type familyIID struct {
	bursts        []famBurst
	lastAttempt   time.Time
	searches      int // begun since the worker or receiver started, or the receiver moved
	searchedInput bool
	fitInputs     []fitInput
	inputEndUS    float64
	clock         *protocol.ClockGeneration // one accepted receiver epoch for the whole ring
	latestS       float64                   // receiver high-water mark, when clock is nonnil
	oldestS       float64
	lastReceipt   time.Time
	nextDue       time.Time
	settledOn     []float64 // the periods it was settled on, see search_pace.go
	generation    uint64
	radars        []*spacingRadar // known by their pulse spacing, see spacing_shadow.go
	lastRadar     int             // id of the newest of them
	long          longState       // the second search, see long_fit_search.go
}

type familyJob struct {
	// Inclusive positioned input bounds of the original period search.
	// Strict and split-off descendants inherit this window.
	searchWindow *[2]float64
	// A permanent ID explicitly authorised by this search's batch
	// arbitration. Zero means no named claim (unassessed, provisional,
	// split-off, or ambiguous); a successful site fit can still discover it.
	attributedTrack int64

	receiverEpoch uint64
	iid           uint8
	generation    uint64
	period        float64
	explained     float64
	bursts        int
	sweeps        []sitefit.Sweep
	turns         int           // per sweep; more than one on a quiet code
	obs           []sitefit.Obs // the family's bursts, in time order
	kept          []famBurst    // the same bursts, for their reply gaps
	strict        []int         // of obs, the strict members (sitefit.StrictMembers): the second try
	rx            [2]float64
	// split marks a family found among bursts split off a fitted radar.
	// depth counts the splits it came through: one found that way is
	// split again only below famMaxSplitDepth, which bounds the work of one
	// search. ancestors are where the radars it was split from were placed,
	// the nearest last.
	split     bool
	depth     int
	ancestors [][2]float64
	// outcome is the family's row in its code's lastSearch, where the fit's
	// result goes. Periods cannot find it: two radars may share one.
	outcome int
}

// splitRecord says how a fitted family divided by phase at its site.
type splitRecord struct {
	PeriodS float64 `json:"period_s"` // the placed radar's own period
	Share   float64 `json:"share"`
	On      int     `json:"on"`
	Off     int     `json:"off"`
	// FirstFit is the fit of the whole family, which placed the radar well
	// enough to split it. Decision says whether the record's fit is the
	// original, a usable refit, or a refused refit.
	FirstFit sitefit.Result      `json:"first_fit"`
	Refit    *sitefit.Result     `json:"refit,omitempty"`
	Evidence *familyFitEvidence  `json:"refit_evidence,omitempty"`
	Decision familyRefitDecision `json:"decision"`
	Found    []float64           `json:"found_periods_s,omitempty"` // families queued from the bursts split off
}

// sameAsParent reports a fit of bursts split off a radar that lands on that
// radar, or on a radar that one was split from.
func sameAsParent(job familyJob, fit sitefit.Fit) bool {
	if !job.split {
		return false
	}
	for _, at := range job.ancestors {
		if sitefit.DistanceKM(at[0], at[1], fit.Lat, fit.Lon) < famSplitSameSiteKM {
			return true
		}
	}
	return false
}

type familyShadow struct {
	clock  *protocol.ClockGeneration // immutable, replaced under mu at reset
	path   string                    // the local log; empty when nothing is logged
	search bool                      // radars are fitted and sent; false when only patterns are learned for the sorter
	sorter *burstSorter
	mu     sync.Mutex
	iids   map[uint8]*familyIID
	fixes  map[uint32][]famFix
	// nextSweep is the fix time at which silent aircraft are next dropped.
	nextSweep       float64
	nativeNextSweep float64
	nativeLatest    float64
	wallRevision    uint64
	rx              [2]float64
	rxSet           bool
	receiverEpoch   uint64
	// queue is guarded by mu; reset also discards queued work.
	queue []familyJob
	send  func(*protocol.SiteFit) // reports usable fits; nil when nobody listens
	// connected says whether what is sent now has anywhere to go; nil means
	// always. Fits made meanwhile wait in unsent.
	connected func() bool
	unsent    []unsentFit
	// sendPrint reports each radar's fingerprint after a search; nil when nobody listens.
	sendPrint func(*protocol.RadarFingerprint)
	// The backend's radars on each code, and the codes settled on them; see
	// search_pace.go.
	known   map[uint8]knownRadars
	settled map[uint8]bool
	cpu     hostCPU       // touched only by run
	fitASAP bool          // guarded by mu
	long    longFitMode   // the second search of quiet codes; set once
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
	Generation     uint64             `json:"search_generation"`
	At             time.Time          `json:"at"`
	Kind           string             `json:"kind"`
	IID            uint8              `json:"iid"`
	PeriodS        float64            `json:"period_s"`
	Explained      float64            `json:"explained"`
	Bursts         int                `json:"bursts"`
	Sweeps         int                `json:"sweeps"`
	SweepTurns     int                `json:"sweep_turns"`
	MedianAircraft int                `json:"median_aircraft"`
	Seconds        float64            `json:"fit_seconds"`
	FromSplit      bool               `json:"from_split,omitempty"`
	SplitDepth     int                `json:"split_depth,omitempty"`
	SameAsParent   bool               `json:"same_as_parent,omitempty"`
	Split          *splitRecord       `json:"split,omitempty"`
	Strict         *strictRecord      `json:"strict,omitempty"`
	Evidence       *familyFitEvidence `json:"first_fit_evidence,omitempty"`
	sitefit.Result
}

// strictRecord says that a family's fit was refused and its strict members'
// fit used instead.
type strictRecord struct {
	Bursts   int            `json:"bursts"`    // the family's bursts; the record's are the strict ones
	FirstFit sitefit.Result `json:"first_fit"` // the refused fit of them all
}

type discoveryRecord struct {
	Generation uint64    `json:"search_generation"`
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
	sitefit.FarSearch = os.Getenv("RADAR_CORE_SITE_FIT_FAR") != "0"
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
		long: parseLongFitMode(os.Getenv("RADAR_CORE_SITE_FIT_LONG")),
	}
}

// fits reports whether sites are fitted, not only patterns learned.
func (s *familyShadow) fits() bool { return s != nil && s.search }

// observePosition is the legacy wall-only path used by synthetic replay tests.
func (s *familyShadow) observePosition(icao uint32, lat, lon, ts float64) {
	s.observeFamilyFix(icao, famFix{ts: ts, lat: lat, lon: lon, receiptS: ts}, ts, 0)
}

func (s *familyShadow) observeFamilyFix(icao uint32, fix famFix, wallNow float64, wallRevision uint64) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	native := fix.basis() == nativeFamilyTicks
	if fix.basis() == unknownFamilyBasis || native && !fix.inClock(s.clock) {
		return
	}
	if wallRevision != s.wallRevision {
		s.wallRevision, s.nextSweep = wallRevision, 0
	}
	list := s.fixes[icao]
	t := fix.observationS()
	fix.cohort = 1
	if n := len(list); n > 0 {
		last := list[n-1]
		if fix.sameCohort(last) {
			if t-last.observationS() < famFixSpacingS {
				return
			}
			fix.cohort, fix.runOffset = last.cohort, last.runOffset+1
		} else {
			// A -> B -> A is not one run. Preserve any older internally
			// coherent bracket, but never join around the foreign run.
			fix.cohort = last.cohort + 1
			if native {
				// A re-projection or delayed sample cannot run native
				// history backwards even when a wall cohort intervened.
				for i := n - 1 - last.runOffset - 1; i >= 0; i -= list[i].runOffset + 1 {
					if list[i].inClock(s.clock) {
						if t <= list[i].observationS() {
							return
						}
						break
					}
				}
			}
		}
	}
	s.fixes[icao] = append(list, fix)
	if native {
		s.nativeLatest = max(s.nativeLatest, t)
	}

	wallDue, nativeDue := wallNow >= s.nextSweep, s.nativeLatest > 0 && s.nativeLatest >= s.nativeNextSweep
	if wallDue || nativeDue {
		if s.fitASAP {
			s.wakeFit()
		}
		// Resolve old bursts while their raw brackets still exist.
		nativeBefore, wallBefore := math.Inf(-1), math.Inf(-1)
		if nativeDue {
			nativeBefore = s.nativeLatest - famSettleS
			s.nativeNextSweep = s.nativeLatest + famFixSweepS
		}
		if wallDue {
			wallBefore = wallNow - famSettleS
			s.nextSweep = wallNow + famFixSweepS
		}
		expiry := familyFixExpiry{
			nativeDue: nativeDue, wallDue: wallDue, wallRevision: s.wallRevision,
			nativeNow: s.nativeLatest, wallNow: wallNow, receiptNow: fix.receiptS,
		}
		for _, state := range s.iids {
			state.settle(s.fixes, nativeBefore, wallBefore, expiry)
		}
		for addr, seq := range s.fixes {
			s.trimFixes(addr, seq, expiry)
		}
	}
	if seq := s.fixes[icao]; len(seq) > famFixMax {
		s.trimFixes(icao, seq, familyFixExpiry{})
	}
}

// The same actual expiry predicate qualifies early retention and deletes
// the raw samples. A changed wall revision is not a timestamp or an age.
type familyFixExpiry struct {
	nativeDue, wallDue             bool
	wallRevision                   uint64
	nativeNow, wallNow, receiptNow float64
}

func (x familyFixExpiry) removes(f *famFix) bool {
	age := famFixAge.Seconds()
	switch {
	case f.basis() == nativeFamilyTicks:
		return x.nativeDue && f.observationS() < x.nativeNow-age
	case f.wallRevision == x.wallRevision:
		return x.wallDue && f.ts < x.wallNow-age
	default:
		// The old wall coordinate is no longer comparable. Age
		// that mapping only by monotonic time since receipt.
		return x.wallDue && f.receiptS < x.receiptNow-age
	}
}

func (s *familyShadow) trimFixes(icao uint32, fixes []famFix, expiry familyFixExpiry) {
	cut := max(0, len(fixes)-famFixMax)
	out := fixes[:0]
	for _, f := range fixes[cut:] {
		if expiry.removes(&f) {
			continue
		}
		if n := len(out); n > 0 && out[n-1].cohort == f.cohort {
			f.runOffset = out[n-1].runOffset + 1
		} else {
			f.runOffset = 0
		}
		out = append(out, f)
	}
	clear(fixes[len(out):])
	if len(out) == 0 {
		delete(s.fixes, icao)
	} else {
		s.fixes[icao] = out
	}
}

// observeBurst records a closed burst. anchor is the IID's latest event: its
// arrival time on the receiver clock and when it was received, which places the
// burst on the wall clock the positions use.
func (s *familyShadow) observeBurst(iid uint8, icao uint32, centroidUS, anchorArrivalUS float64, anchorReceived time.Time, gapsUS []float64) {
	s.observeBurstOnClock(iid, icao, centroidUS, anchorArrivalUS, anchorReceived, gapsUS, nil, 0)
}

func (s *familyShadow) observeBurstOnClock(iid uint8, icao uint32, centroidUS, anchorArrivalUS float64, anchorReceived time.Time, gapsUS []float64, clock *protocol.ClockGeneration, wallRevision uint64) {
	if s == nil {
		return
	}
	wall := familyWallSeconds(anchorReceived) + (centroidUS-anchorArrivalUS)/1e6
	s.mu.Lock()
	defer s.mu.Unlock()
	state := s.iids[iid]
	if state == nil {
		state = &familyIID{}
		s.iids[iid] = state
	}
	state.clock = clock // engine clears the ring before changing this epoch
	b := newFamBurst(icao, centroidUS, wall, gapsUS)
	b.positionOrWallRevision = wallRevision
	if clock != nil {
		t := centroidUS / 1e6
		if len(state.bursts) == 0 {
			state.latestS, state.oldestS, state.lastReceipt = t, t, anchorReceived
		} else {
			state.latestS, state.oldestS = max(state.latestS, t), min(state.oldestS, t)
			if anchorReceived.After(state.lastReceipt) {
				state.lastReceipt = anchorReceived
			}
		}
		s.nativeLatest = max(s.nativeLatest, state.latestS)
	}
	state.bursts = append(state.bursts, b)
	if n := len(state.bursts); n > famRingMax {
		state.bursts = slices.Delete(state.bursts, 0, n-famRingMax*9/10)
		state.recountOldest()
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
	if len(st.bursts) == 0 {
		return
	}
	if st.clock != nil {
		// Late closed bursts need not be ordered at the front of the ring.
		cutoff := st.latestS - famRingAge.Seconds()
		if st.oldestS >= cutoff {
			return
		}
		n := 0
		for _, b := range st.bursts {
			if b.centroidUS/1e6 >= cutoff {
				n++
			}
		}
		if n < famBusyBursts {
			cutoff = st.latestS - famQuietRingAge.Seconds()
		}
		st.bursts = slices.DeleteFunc(st.bursts, func(b famBurst) bool { return b.centroidUS/1e6 < cutoff })
		st.recountOldest()
		return
	}
	newest := st.bursts[len(st.bursts)-1].wall
	cut := st.olderThan(newest - famRingAge.Seconds())
	if len(st.bursts)-cut < famBusyBursts {
		cut = st.olderThan(newest - famQuietRingAge.Seconds())
	}
	if cut > 0 {
		st.bursts = slices.Delete(st.bursts, 0, cut)
	}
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

func (st *familyIID) recountOldest() {
	if st.clock != nil && len(st.bursts) > 0 {
		st.oldestS = st.bursts[0].centroidUS / 1e6
		for _, b := range st.bursts[1:] {
			st.oldestS = min(st.oldestS, b.centroidUS/1e6)
		}
	}
}

// Tagged bursts give native evidence its own settling grace, including
// through a wall step. The wall fallback can already serve a detached
// snapshot. Only materialize it early if its raw bracket would age out
// in this same sweep; otherwise a later native neighbour may replace it.
func (st *familyIID) settle(fixes map[uint32][]famFix, nativeBefore, wallBefore float64, expiry familyFixExpiry) {
	out := st.bursts[:0]
	for _, b := range st.bursts {
		if b.placed() {
			out = append(out, b)
			continue
		}
		nativeDue := st.clock != nil && b.centroidUS/1e6 < nativeBefore
		revision := b.positionOrWallRevision
		wallReady := expiry.wallDue &&
			(revision == expiry.wallRevision && b.wall < wallBefore || revision < expiry.wallRevision)
		if nativeDue || wallReady {
			a, z, t, ok := b.positionBracket(fixes[b.icao], st.clock)
			if !ok {
				if nativeDue || st.clock == nil {
					continue
				}
			} else {
				basis := a.basis()
				if nativeDue || st.clock == nil ||
					(basis != nativeFamilyTicks && (expiry.removes(a) || expiry.removes(z))) {
					lat, lon := interpolateBracket(a.detached(), z.detached(), t)
					b.setPosition(lat, lon, basis)
				}
			}
		}
		out = append(out, b)
	}
	clear(st.bursts[len(out):])
	removed := len(out) != len(st.bursts)
	st.bursts = out
	if removed {
		st.recountOldest()
	}
}

// position is where the burst's aircraft was, placed or from the fixes now.
func (b famBurst) position(fixes map[uint32][]famFix) (lat, lon float64, ok bool) {
	if b.placed() {
		lat, lon = b.settledPosition()
		return lat, lon, true
	}
	return b.positionOnClock(fixes[b.icao], nil)
}

func (b famBurst) positionOnClock(fixes []famFix, clock *protocol.ClockGeneration) (lat, lon float64, ok bool) {
	a, z, t, ok := b.positionBracket(fixes, clock)
	if !ok {
		return 0, 0, false
	}
	lat, lon = interpolateBracket(a.detached(), z.detached(), t)
	return lat, lon, true
}

func (b famBurst) positionBracket(fixes []famFix, clock *protocol.ClockGeneration) (a, z *famFix, observationS float64, ok bool) {
	if b.placed() {
		return nil, nil, 0, false
	}
	revision := b.positionOrWallRevision
	var haveWall, ambiguousWall bool
	for end := len(fixes); end > 0; {
		domain := &fixes[end-1]
		basis := domain.basis()
		start := end - 1 - domain.runOffset
		if domain.cohort == 0 { // legacy manually constructed fixture, one run
			start = 0
		}
		t := b.wall
		if basis == nativeFamilyTicks {
			p := domain.provenance
			if clock == nil || p.Clock != clock.Source || *p.Epoch != clock.Epoch {
				end = start
				continue
			}
			t = b.centroidUS / 1e6
		} else if basis == unknownFamilyBasis || revision == unavailableFamilyWallRevision ||
			domain.wallRevision != revision {
			end = start
			continue
		}
		if p, q, found := positionBracket(fixes[start:end], t, basis == nativeFamilyTicks); found {
			if basis == nativeFamilyTicks {
				return p, q, t, true
			}
			if haveWall {
				ambiguousWall = true // overlapping weak sources are not unique
			} else {
				a, z, observationS, haveWall = p, q, t, true
			}
		}
		end = start
	}
	return a, z, observationS, haveWall && !ambiguousWall
}

// clear forgets an IID after a reset, which restarts its clock.
func (s *familyShadow) clear(iid uint8) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.clearLocked(iid)
}

// In-flight work keeps its original generation. Never delete the state's
// generation counter: a freshly created zero would revive the oldest jobs.
func (s *familyShadow) clearLocked(iid uint8) {
	delete(s.pending, iid)
	delete(s.last, iid)
	delete(s.settled, iid)
	if s.work.iid == iid {
		s.work = searchWork{}
	}
	s.queue = slices.DeleteFunc(s.queue, func(j familyJob) bool { return j.iid == iid })
	if state := s.iids[iid]; state != nil {
		state.bursts, state.nextDue, state.radars = nil, time.Time{}, nil
		state.clock, state.latestS, state.oldestS, state.lastReceipt = nil, 0, 0, time.Time{}
		state.generation++
		state.searchedInput = false
		state.fitInputs = nil
		state.lastAttempt, state.searches = time.Time{}, 0
		state.long = longState{}
	}
	s.sorter.learn(iid, nil)
}

// interpolate places an aircraft at wall time t between the two fixes around
// it, as the offline fits did.
func interpolate(fixes []famFix, t float64) (lat, lon float64, ok bool) {
	before, after, ok := positionBracket(fixes, t, false)
	if !ok {
		return 0, 0, false
	}
	lat, lon = interpolateBracket(before.detached(), after.detached(), t)
	return lat, lon, true
}

// The caller selected one coherent run. Pick the axis once, outside the
// binary search: examining provenance for every probe extends the snapshot
// lock hold on a busy all-unplaced workload.
func positionBracket(fixes []famFix, t float64, native bool) (before, after *famFix, ok bool) {
	var j int
	if native {
		j = sort.Search(len(fixes), func(i int) bool {
			return float64(*fixes[i].provenance.Ticks)/familyTicksPerSecond >= t
		})
	} else {
		j = sort.Search(len(fixes), func(i int) bool { return fixes[i].ts >= t })
	}
	if j == 0 || j == len(fixes) {
		return nil, nil, false
	}
	a, b := &fixes[j-1], &fixes[j]
	gap := b.ts - a.ts
	if native {
		gap = (float64(*b.provenance.Ticks) - float64(*a.provenance.Ticks)) / familyTicksPerSecond
	}
	// Ingest assigned a homogeneous run; zero-cohort legacy test inputs
	// can still use the unlabelled wall-only path.
	if a.cohort != b.cohort || gap > famMaxFixGapS {
		return nil, nil, false
	}
	return a, b, true
}

type detachedFamilyFix struct{ observationS, lat, lon float64 }

func (f famFix) detached() detachedFamilyFix {
	return detachedFamilyFix{f.observationS(), f.lat, f.lon}
}

func interpolateBracket(a, b detachedFamilyFix, t float64) (lat, lon float64) {
	f := (t - a.observationS) / max(b.observationS-a.observationS, 1e-9)
	east := math.Remainder(b.lon-a.lon, 360) // the short way, also across the date line
	return a.lat + f*(b.lat-a.lat), math.Remainder(a.lon+f*east, 360)
}

// due returns the IID with enough bursts that has waited longest, one not
// settled on its known radars first.
func (s *familyShadow) due(now time.Time) (uint8, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	chosen, found := s.nextDueLocked(now)
	if found == nil {
		return 0, false
	}
	found.nextDue = now.Add(famInterval)
	found.lastAttempt = now
	found.searches++
	return chosen, true
}

// nextDueLocked is the code to search next, nil if none is due.
func (s *familyShadow) nextDueLocked(now time.Time) (chosen uint8, found *familyIID) {
	for iid, state := range s.iids {
		if !s.dueLocked(state, now) {
			continue
		}
		if found == nil || s.dueBefore(iid, state, chosen, found) {
			chosen, found = iid, state
		}
	}
	return chosen, found
}

// dueLocked preserves the normal cooldown unless the user explicitly opts out.
// Either way a code is searched again only once enough new bursts have come: a
// radar gone silent would otherwise be found again and again in its old ones.
func (s *familyShadow) dueLocked(st *familyIID, now time.Time) bool {
	if !st.ready(now) {
		return false
	}
	if !s.fitASAP {
		return !now.Before(st.nextDue) && (!st.searchedInput || s.freshLocked(st))
	}
	st.trim()
	return st.ready(now) && s.freshLocked(st)
}

// freshLocked says whether a code has enough new bursts for a family: placed
// ones still held, after the newest its last search took in.
func (s *familyShadow) freshLocked(st *familyIID) bool {
	fresh := 0
	for i := len(st.bursts) - 1; i >= 0; i-- {
		b := &st.bursts[i]
		if st.searchedInput && b.centroidUS <= st.inputEndUS {
			continue
		}
		if _, _, _, ok := b.positionBracket(s.fixes[b.icao], st.clock); b.placed() || ok {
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
	if st.clock != nil {
		idle := 0.0
		// Preserve the original idle search pacing when both host
		// samples carry real monotonic elapsed time. With no monotonic
		// samples (e.g. file fixtures) use observed receiver span only.
		if now != now.Round(0) && st.lastReceipt != st.lastReceipt.Round(0) {
			idle = max(0, now.Sub(st.lastReceipt).Seconds())
		}
		return max(0, st.latestS-st.oldestS+idle)
	}
	return max(0, familyWallSeconds(now)-st.bursts[0].wall)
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

// familySnapshot owns the burst ring and only the raw position brackets it
// needs. A coherent snapshot also carries its original receiver generation.
type familySnapshot struct {
	found      bool
	bursts     []famBurst
	brackets   []indexedFixBracket // sorted in original burst order
	generation uint64
}

type indexedFixBracket struct {
	index         int
	before, after detachedFamilyFix
	observationS  float64
}

func (s *familyShadow) updateReceiverLocked(rx [2]float64) {
	if s.rxSet && rx != s.rx {
		for code := range s.iids {
			s.clearLocked(code)
		}
	}
	s.rx, s.rxSet = rx, true
}

// applyReceiverConfig takes a new receiver position. What was gathered and
// queued for the old one goes at once: its delays are wrong for the new one.
// Receiver updates and publications share mu. The socket writer's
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
	if changed && s.rxSet {
		s.updateReceiverLocked(rx)
	}
	wake := changed && s.fitASAP
	s.mu.Unlock()
	if wake {
		s.wakeFit()
	}
}

// snapshot resolves the IID's recent bursts to positions, in time order. It
// also returns those bursts, the generation and the number of bursts it
// started from.
func (s *familyShadow) snapshot(iid uint8, rx [2]float64) (obs []sitefit.Obs, kept []famBurst, total int, generation uint64) {
	obs, kept, total, scope := s.snapshotForSearch(iid, rx)
	return obs, kept, total, scope.generation
}

func (s *familyShadow) snapshotForSearch(iid uint8, rx [2]float64) (obs []sitefit.Obs, kept []famBurst, total int, scope familyJob) {
	s.mu.Lock()

	scope = familyJob{iid: iid, rx: rx, receiverEpoch: s.receiverEpoch}
	if cfg := rcconfig.Get(); cfg.HasReceiver && rx != [2]float64{cfg.ReceiverLat, cfg.ReceiverLon} {
		s.mu.Unlock() // the receiver was moved since the caller looked
		return nil, nil, 0, scope
	}
	input := s.captureSnapshotLocked(iid, rx)
	s.mu.Unlock()
	obs, kept, total, scope.generation = input.resolve()
	if len(kept) > 0 {
		s.mu.Lock()
		if s.currentLocked(scope) {
			state := s.iids[iid]
			end := kept[len(kept)-1].centroidUS
			if !state.searchedInput || end > state.inputEndUS {
				state.inputEndUS = end
			}
			state.searchedInput = true

		}
		s.mu.Unlock()
	}
	return
}

func (s *familyShadow) captureSnapshotLocked(iid uint8, rx [2]float64) familySnapshot {
	s.updateReceiverLocked(rx)
	state := s.iids[iid]
	if state == nil {
		return familySnapshot{}
	}
	state.trim()
	input := familySnapshot{found: true, bursts: slices.Clone(state.bursts), generation: state.generation}
	for i, b := range input.bursts {
		if b.placed() {
			continue
		}
		if before, after, t, ok := b.positionBracket(s.fixes[b.icao], state.clock); ok {
			input.brackets = append(input.brackets, indexedFixBracket{i, before.detached(), after.detached(), t})
		}
	}
	return input
}

// resolve consumes the captured data. Position arithmetic, materialisation
// and stable sort use only snapshot-owned values, so ingestion can continue.
func (input familySnapshot) resolve() (obs []sitefit.Obs, kept []famBurst, total int, generation uint64) {
	if !input.found {
		return nil, nil, 0, 0
	}
	total = len(input.bursts)
	obs = make([]sitefit.Obs, 0, total)
	kept = input.bursts[:0]
	if kept == nil {
		kept = []famBurst{}
	}
	next := 0
	for i, b := range input.bursts {
		var lat, lon float64
		if b.placed() {
			lat, lon = b.settledPosition()
		} else {
			if next >= len(input.brackets) || input.brackets[next].index != i {
				continue
			}
			bracket := input.brackets[next]
			next++
			lat, lon = interpolateBracket(bracket.before, bracket.after, bracket.observationS)
		}
		kept = append(kept, b)
		obs = append(obs, sitefit.Obs{ICAO: b.icao, T: b.centroidUS / 1e6, Lat: lat, Lon: lon})
	}
	sortPositionedSnapshot(obs, kept)
	return obs, kept, total, input.generation
}

// Sort small indices so the large burst/observation records move only once
// around each cycle of the permutation, without a second full-size buffer.
func sortPositionedSnapshot(obs []sitefit.Obs, bursts []famBurst) {
	if slices.IsSortedFunc(bursts, func(a, b famBurst) int { return cmp.Compare(a.centroidUS, b.centroidUS) }) {
		return
	}
	order := make([]int, len(bursts))
	for i := range order {
		order[i] = i
	}
	slices.SortFunc(order, func(a, b int) int {
		if byTime := cmp.Compare(bursts[a].centroidUS, bursts[b].centroidUS); byTime != 0 {
			return byTime
		}
		return cmp.Compare(a, b) // stable order without moving full records during sort
	})
	for i := range order {
		for j := i; order[j] != j; {
			k := order[j]
			order[j] = j
			if k == i {
				break
			}
			obs[j], obs[k] = obs[k], obs[j]
			bursts[j], bursts[k] = bursts[k], bursts[j]
			j = k
		}
	}
}

// prepare searches an IID for periods and queues one fit job for each usable
// family, plus a discovery record.
func (s *familyShadow) prepare(iid uint8, rx [2]float64, now time.Time) {
	obs, kept, total, scope := s.snapshotForSearch(iid, rx)
	if obs == nil { // e.g. receiver changed since due
		return
	}
	record := discoveryRecord{Generation: scope.generation, At: now.UTC(), Kind: "discovery", IID: iid, Bursts: total, Positioned: len(obs)}
	bursts := make([]sitefit.BurstTime, len(obs))
	for i, o := range obs {
		bursts[i] = sitefit.BurstTime{ICAO: o.ICAO, T: o.T}
	}
	families := sitefit.FindFamilies(bursts, famMaxFamilies)
	periods := make([]float64, len(families))
	for i, family := range families {
		periods[i] = family.PeriodS
	}
	queued := make([]*familyJob, len(families))
	outcomes := make([]string, len(families))
	// Reserve all slots so the per-family pointers remain valid during arbitration.
	jobs := make([]familyJob, 0, len(families))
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
		job.receiverEpoch = scope.receiverEpoch
		job.outcome = i
		if !s.recordFitInput(job) {
			outcomes[i] = "unchanged fit input"
			continue
		}
		jobs = append(jobs, job)
		queued[i] = &jobs[len(jobs)-1]
		outcomes[i] = "queued"
	}
	// Resolve all claims before publishing patterns or enqueuing any fit.
	s.logSpacingForSearch(scope, bursts, kept, families, queued, now)
	// A search that could not fit a period it found, on too little data say,
	// says nothing about whether the code holds only its confirmed radars.
	if !s.commitSearch(scope, now, total, periods, outcomes, qualified == len(families), jobs) {
		return
	}
	if err := s.log(record); err != nil {
		slog.Warn("radar-core: site fit family log write failed", "error", err)
	}
}

// commitSearch keeps retired discovery work from changing state or queueing jobs.
func (s *familyShadow) commitSearch(scope familyJob, now time.Time, total int, periods []float64, outcomes []string, canSettle bool, jobs []familyJob) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.currentLocked(scope) {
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
		searchWindow: centroidWindow(obs),
		iid:          iid, generation: generation, period: family.PeriodS, explained: family.Explained,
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
	return state != nil && state.generation == job.generation && s.receiverEpoch == job.receiverEpoch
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
	if !s.current(job) {
		return
	}
	aircraft := make([]int, len(job.sweeps))
	for i, sweep := range job.sweeps {
		aircraft[i] = sweep.Aircraft()
	}
	slices.Sort(aircraft)
	record := familyRecord{
		Generation: job.generation,
		At:         time.Now().UTC(), Kind: "family", IID: job.iid, PeriodS: job.period, Explained: job.explained,
		Bursts: job.bursts, Sweeps: len(job.sweeps), SweepTurns: job.turns, MedianAircraft: aircraft[len(aircraft)/2],
		FromSplit: job.split, SplitDepth: job.depth, Strict: strict, Result: result,
	}
	if s.path != "" {
		record.Evidence = summarizeFamilyFitEvidence(job.obs, job.sweeps, job.turns)
	}
	// Another radar's bursts in the family pull the fit about. Once the fit has
	// placed this radar roughly, its own bursts line up at one phase of its turn:
	// refit on those, at its own period, and search the rest for other radars.
	// A fit beyond the search area is split only when it is usable there.
	period, own := job.period, allIndexes(len(job.obs))
	selected := fitBasis{job.obs, job.sweeps, job.turns}
	if !result.Fit.AtBound || result.Usable {
		split, ok := sitefit.SplitByPhase(job.obs, result.Fit, job.period)
		if ok && split.Share >= sitefit.SplitMinShare {
			refit, evidence, evaluated, phase := s.refit(job, split)
			decision := decideFamilyRefit(result.Usable, evaluated, refit.Usable, len(split.On) == len(job.obs))
			record.Split = &splitRecord{
				PeriodS: split.PeriodS, Share: split.Share, On: len(split.On), Off: len(split.Off),
				FirstFit: result, Evidence: evidence, Decision: decision,
			}
			if evaluated {
				record.Split.Refit = &refit
			}
			switch decision {
			case usePhaseRefit, refuseBothFits, refuseWithExcludedEvidence:
				period, own = split.PeriodS, split.On
				result, record.Result = refit, refit
				selected = phase
			}
			if job.depth < famMaxSplitDepth && decision == usePhaseRefit {
				record.Split.Found = s.searchSplitOff(job, split, refit.Fit)
			}
		}
	}
	record.Seconds = time.Since(started).Seconds()
	record.SameAsParent = sameAsParent(job, result.Fit)
	if !s.current(job) {
		return
	}
	if err := s.log(record); err != nil {
		slog.Warn("radar-core: site fit family log write failed", "error", err)
	}
	outcome = map[bool]string{true: "usable", false: "not usable"}[result.Usable]
	if record.SameAsParent {
		outcome = "same radar"
		return // the radar it was split from, already reported
	}
	var fit *protocol.SiteFit
	if s.send != nil && result.Usable {
		fit = &protocol.SiteFit{
			Evidence: selected.evidence(job, record),
			MsgType:  protocol.MsgSiteFit, IID: job.iid, PeriodS: period,
			Lat: result.Fit.Lat, Lon: result.Fit.Lon,
			Bursts: uint32(len(own)), At: float64(record.At.UnixMilli()) / 1e3,
			LossS: result.Fit.LossS, HalvesKM: result.HalvesKM, Model: sitefit.ModelVersion,
		}
	}
	var pending *pendingFitFingerprint
	if s.sendPrint != nil {
		pending = prepareFitFingerprint(job, period, own, record.At, result)
	}
	s.publishFit(job, fit, pending)
}

// Only enqueue while holding mu: the writer performs socket I/O separately.
// Evaluate, retries, split searches and fingerprinting can all overlap a reset.
func (s *familyShadow) publishFit(job familyJob, fit *protocol.SiteFit, pending *pendingFitFingerprint) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.currentLocked(job) {
		return
	}
	if fit != nil {
		fit.Clock = s.clock
		s.iids[job.iid].long.notePlaced(fit.PeriodS, fit.Lat, fit.Lon, time.Now())
		s.sendFitLocked(job, fit)
	}
	if fp := pending.forSavedPatterns(s.known[job.iid].saved); fp != nil {
		fp.Clock = s.clock
		s.sendPrint(fp)
	}
}

// unsentFit is a fit made while the backend was away.
type unsentFit struct {
	job familyJob // its scope only
	fit *protocol.SiteFit
}

const famMaxUnsent = 256 // more than a full round of every code finds

// sendFitLocked sends a fit, or keeps it for when the backend is back: the next
// of this radar may be hours away. The caller holds s.mu.
func (s *familyShadow) sendFitLocked(job familyJob, fit *protocol.SiteFit) {
	if s.connected == nil || s.connected() {
		s.send(fit)
	} else if len(s.unsent) < famMaxUnsent {
		scope := familyJob{iid: job.iid, generation: job.generation, receiverEpoch: job.receiverEpoch}
		s.unsent = append(s.unsent, unsentFit{scope, fit})
	}
}

// sendUnsentLocked sends the kept fits that a reset has not overtaken.
func (s *familyShadow) sendUnsentLocked() {
	if len(s.unsent) == 0 || !s.connected() {
		return
	}
	for _, kept := range s.unsent {
		if s.currentLocked(kept.job) {
			s.send(kept.fit)
		}
	}
	s.unsent = nil
}

// refit fits the radar's own bursts at its own period.
func (s *familyShadow) refit(job familyJob, split sitefit.Split) (sitefit.Result, *familyFitEvidence, bool, fitBasis) {
	own := make([]sitefit.Obs, len(split.On))
	for i, idx := range split.On {
		own[i] = job.obs[idx]
	}
	sweeps, turns := sitefit.BestSweeps(own, split.PeriodS, job.rx[0], job.rx[1])
	if len(sweeps) > famMaxSweeps {
		sweeps = sweeps[len(sweeps)-famMaxSweeps:]
	}
	var evidence *familyFitEvidence
	if s.path != "" {
		evidence = summarizeFamilyFitEvidence(own, sweeps, turns)
	}
	if len(sweeps) < famMinSweeps {
		return sitefit.Result{}, evidence, false, fitBasis{}
	}
	result, evaluated := sitefit.Evaluate(sweeps)
	return result, evidence, evaluated, fitBasis{own, sweeps, turns}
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
		strict := sitefit.StrictMembers(bursts, family)
		if next, skipped := newFamilyJob(job.iid, job.generation, family, strict, obs, kept, job.rx, true); skipped == "" {
			next.receiverEpoch = job.receiverEpoch
			next.searchWindow = job.searchWindow
			next.depth = job.depth + 1
			next.ancestors = append(slices.Clone(job.ancestors), [2]float64{placed.Lat, placed.Lon})
			if !s.recordFitInput(next) {
				continue
			}
			s.mu.Lock()
			if !s.currentLocked(next) {
				s.mu.Unlock()
				continue
			}
			if last := s.last[job.iid]; last != nil {
				next.outcome = last.add(next.period, "queued")
			}
			s.enqueueLocked(next)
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
	s.mu.Lock()
	s.sendUnsentLocked()
	if len(s.queue) > 0 {
		job := s.queue[0]
		s.queue[0] = familyJob{}
		s.queue = s.queue[1:]
		if !s.currentLocked(job) {
			s.mu.Unlock()
			s.fitted(job, "superseded fit")
			return time.Since(started)
		}
		s.work = searchWork{busy: true, fit: true, iid: job.iid}
		s.mu.Unlock()
		defer s.done()
		s.fit(job)
		return time.Since(started)
	}
	s.mu.Unlock()
	cfg := rcconfig.Get()
	if !cfg.HasReceiver {
		return 0
	}
	rx := [2]float64{cfg.ReceiverLat, cfg.ReceiverLon}
	// Before the ordinary search, which in ASAP mode always has a code waiting. A
	// long search takes a few seconds, and a code gets one an hour at most.
	if iid, ok := s.longDue(now); ok {
		s.working(iid, true)
		defer s.done()
		s.searchLong(iid, rx, now)
		return time.Since(started)
	}
	iid, ok := s.due(now)
	if !ok {
		return 0
	}
	s.working(iid, false)
	defer s.done()
	s.prepare(iid, rx, now)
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
			math.Abs(prev.period/input.period-1) < famSameInputPeriod {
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
			if (!known || free >= searchFirstMinFree) && s.firstRound(time.Now()) {
				s.pace(0, free, known)
				wait = 0
				continue
			}
			factor := searchIdleFactor(free, known)
			s.pace(factor, free, known)
			wait = max(wait, time.Duration(factor*float64(took)))
		}
	}
}
