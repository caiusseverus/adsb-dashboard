// radar-core — operational radar estimator for the ADS-B dashboard.
//
// Stage 1: ingest RADAR_EVENT messages, assemble bursts, emit BURST_FIRED.
// Stage 2: maintain per-IID burst records, run rotation model analysis, emit IID_STATE.
// Stage 3: position cache, reference aircraft selection, sync epoch tracking.
// Since 15 Dec 2026 stages 2 and 3 run per radar, on each radar's lane, which
// sends RADAR_SYNC; a code (IID) no longer has its own state or IID_STATE.
// Runs either as a backend-managed subprocess or as an externally managed process.
//
// Usage: radar-core [--socket /path/to/radar-core.sock]
package main

import (
	"flag"
	"log/slog"
	"math"
	"net"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/caiusseverus/adsb-dashboard/radar-core/burst"
	rcclock "github.com/caiusseverus/adsb-dashboard/radar-core/clock"
	rcconfig "github.com/caiusseverus/adsb-dashboard/radar-core/config"
	rcexport "github.com/caiusseverus/adsb-dashboard/radar-core/export"
	"github.com/caiusseverus/adsb-dashboard/radar-core/frame"
	"github.com/caiusseverus/adsb-dashboard/radar-core/iid"
	"github.com/caiusseverus/adsb-dashboard/radar-core/ingest"
	"github.com/caiusseverus/adsb-dashboard/radar-core/output"
	rcprofile "github.com/caiusseverus/adsb-dashboard/radar-core/profile"
	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

type syncPopulationDiagnostics struct {
	rawCandidateAircraftCount int
	positionedAircraftCount   int
	dominantAircraftCount     int
	frameObservationCount     int
	excludedMissingPosition   int
	excludedStalePosition     int
	excludedNotDominant       int
	excludedOutsideWindow     int
}

type burstContext struct {
	activeAircraft    int
	receiverPresent   bool
	receiverLat       float64
	receiverLon       float64
	position          iid.PositionSnapshot
	bearingPresent    bool
	bearingDeg        float64
	familyEligibility iid.FamilyEligibility
	wallTS            float64
	route             burstRoute // how the code's radar lanes took the burst
}

const (
	rotationAnalysisInterval   = 5 * time.Second
	healthInterval             = 10 * time.Second
	positionPruneInterval      = 60 * time.Second
	burstExpiryPollInterval    = 10 * time.Millisecond
	snapshotRequestQueueSize   = 64
	snapshotWaitersPerScopeMax = 64
	fullSnapshotCacheMaxAge    = 30 * time.Second
	fullSnapshotFreshAge       = 5 * time.Second
)

type snapshotWaiterState struct {
	waiters []uint32
	queued  bool
	running bool
}

type cachedSnapshot struct {
	payload     map[string]interface{}
	generatedAt time.Time
}

func main() {
	socketPath := flag.String("socket", rcconfig.DefaultSocketPath, "Unix socket path")
	flag.Parse()

	// Until 15 Dec 2026 (stage 4b-4e) --replay-fixture, --replay-baseline and
	// --replay-write-baseline replayed a fixture and compared each code's own
	// sync with a stored baseline; that harness went with the code's sync.

	logLevel := slog.LevelError
	if envDebugEnabled("RADAR_CORE_DEBUG") {
		logLevel = slog.LevelDebug
	}
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{
		Level: logLevel,
	})))

	engine := newEngine()
	defer engine.writer.Close()

	stop := make(chan struct{})
	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGTERM, syscall.SIGINT)
	defer signal.Stop(sigs)
	var stopOnce sync.Once
	requestStop := func(reason string, attrs ...any) {
		stopOnce.Do(func() {
			slog.Info("radar-core: shutting down", append([]any{"reason", reason}, attrs...)...)
			close(stop)
		})
	}
	go func() {
		for sig := range sigs {
			requestStop("signal", "signal", sig)
		}
	}()

	engine.startObservations(stop)
	go engine.runRotationTicker(stop)
	go engine.runBurstExpiryTicker(stop)
	go engine.runHealthTicker(stop)
	go engine.runPositionPruneTicker(stop)
	engine.runSiteSearch(stop)
	go engine.runSnapshotWorker(stop)
	engine.startPprofServer(stop)

	os.Remove(*socketPath)

	listener := ingest.NewListener(*socketPath, engine.handlers(), nil)
	engine.ingestMetrics = listener.Metrics()
	if err := listener.Run(stop); err != nil {
		slog.Error("radar-core: listener failed", "err", err)
		os.Exit(1)
	}
	slog.Info("radar-core: stopped")
}

func envDebugEnabled(key string) bool {
	v := strings.TrimSpace(strings.ToLower(os.Getenv(key)))
	return v == "1" || v == "true" || v == "yes" || v == "on"
}

func envInt(key string, fallback int) int {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(v)
	if err != nil {
		return fallback
	}
	return parsed
}

// engine wires the ingest, burst, output, IID state, position cache, and
// frame accumulator stages.
//
// Until 15 Dec 2026 (stage 4b-4e) it also held each code's own state and
// accumulator (states, accumulators), with its IID_STATE revisions, readiness
// hysteresis and fit origins. Each radar's lane (laneStates, equalLanes) holds
// its sync and frames now.
type engine struct {
	observations               *observationStream
	mapMu                      sync.RWMutex
	burstMu                    sync.Mutex
	writer                     *output.Writer
	builders                   map[uint8]*burst.Builder // per IID; mutation guarded by burstMu
	siteFamilies               *familyShadow
	sorter                     *burstSorter
	syncMode                   syncMode                        // which model routes and gives RADAR_SYNC (sync_mode.go); fixed at start
	fitOriginSeq               uint64                          // lane origin generations; guarded by burstMu
	radarLists                 map[uint8][]listedRadar         // per code, from the backend; guarded by burstMu
	laneStates                 map[*iid.IIDState]*radarLane    // every lane by its state; guarded by burstMu
	equalLanes                 map[uint8][]*radarLane          // per code; guarded by burstMu
	equalCounts                map[*radarLane]*equalLaneCounts // guarded by burstMu
	equalLogged                time.Time                       // guarded by burstMu
	positions                  *iid.PositionCache              // global ADS-B position cache (thread-safe)
	exports                    *rcexport.Store
	ingestMetrics              *ingest.RadarEventMetrics
	profiler                   *rcprofile.Collector
	start                      time.Time
	snapshotReqCh              chan string
	snapshotMu                 sync.Mutex
	snapshotState              map[string]*snapshotWaiterState
	snapshotCache              map[string]cachedSnapshot
	snapshotEpoch              uint64 // write under burstMu + snapshotMu; read under either
	syncDeepDiagnosticsEnabled bool
	residualReplayEnabled      bool
	eventHistoryEnabled        bool
	profileMetricsEnabled      bool
	burstAnchors               map[uint8]burstTimeAnchor
	familyWall                 familyWallClock
	clockGeneration            *protocol.ClockGeneration // immutable once created; guarded by burstMu
	clockStarted               bool                      // a prior event may still contribute evidence, even after idle expiry
	pendingNativeSweepAt       float64
	pendingNativePositions     map[uint32]protocol.PositionUpdate // not visible until matching event generation; burstMu
	positionRevision           uint64                             // highest position-stream revision seen; burstMu
	clockConnected             bool                               // have accepted an event on this socket
	latestArrivalUS            float64                            // over all IIDs; guarded by burstMu

	eventsIn      atomic.Uint64
	burstsFired   atomic.Uint64
	framesEmitted atomic.Uint64 // lifetime completed lane frames, not socket writes

	snapshotStatusRequestsReceived   atomic.Uint64
	snapshotStatusRequestsCoalesced  atomic.Uint64
	snapshotStatusRequestsSuperseded atomic.Uint64
	snapshotStatusWorkerStarts       atomic.Uint64
	snapshotStatusResponsesBuilt     atomic.Uint64
	snapshotStatusLastReqReceived    atomic.Uint32
	snapshotStatusLastReqBuilt       atomic.Uint32
}

// maxLateArrivalUS is how late an event may be. One further behind the latest
// means that the clock has stepped back.
const maxLateArrivalUS = 30e6

type burstTimeAnchor struct {
	arrivalUS    float64
	received     time.Time
	wallRevision uint64
	cutoverUS    float64
	cutoverSet   bool
}

func newEngine() *engine {
	writer := output.NewWriter()
	profiler := rcprofile.NewCollector()
	writer.SetMetricsObserver(profiler)
	residualReplayEnabled := envDebugEnabled("RADAR_SYNC_RESIDUAL_REPLAY_ENABLED")
	eventHistoryEnabled := envDebugEnabled("RADAR_SYNC_EVENT_HISTORY_ENABLED")
	var exportStore *rcexport.Store
	if residualReplayEnabled || eventHistoryEnabled {
		exportStore = rcexport.NewStore(4096, 8192, 360.0)
	}
	sorter := newBurstSorter(os.Getenv("RADAR_CORE_PULSE_SORTING"))
	siteFitPath := os.Getenv("RADAR_CORE_SITE_FIT_PATH")
	siteFamilies := newFamilyShadow(siteFitPath, os.Getenv("RADAR_CORE_SITE_FIT_FAMILIES"), sorter)
	if siteFamilies != nil {
		siteFamilies.sendPrint = writer.SendRadarFingerprint
		siteFamilies.sendStatus = writer.SendSearchStatus
	}
	if siteFamilies.fits() {
		siteFamilies.send = writer.SendSiteFit
	}
	return &engine{
		writer:                     writer,
		builders:                   make(map[uint8]*burst.Builder),
		siteFamilies:               siteFamilies,
		radarLists:                 map[uint8][]listedRadar{},
		laneStates:                 map[*iid.IIDState]*radarLane{},
		equalLanes:                 map[uint8][]*radarLane{},
		equalCounts:                map[*radarLane]*equalLaneCounts{},
		sorter:                     sorter,
		syncMode:                   parseSyncMode(os.Getenv("RADAR_CORE_SYNC_MODE")),
		positions:                  iid.NewPositionCache(),
		exports:                    exportStore,
		profiler:                   profiler,
		start:                      time.Now(),
		snapshotReqCh:              make(chan string, snapshotRequestQueueSize),
		snapshotState:              make(map[string]*snapshotWaiterState),
		snapshotCache:              make(map[string]cachedSnapshot),
		syncDeepDiagnosticsEnabled: envDebugEnabled("RADAR_SYNC_DEEP_DIAGNOSTICS_ENABLED"),
		residualReplayEnabled:      residualReplayEnabled,
		eventHistoryEnabled:        eventHistoryEnabled,
		profileMetricsEnabled:      envDebugEnabled("RADAR_CORE_PROFILE_METRICS_ENABLED"),
		burstAnchors:               make(map[uint8]burstTimeAnchor),
	}
}

func shallowCloneMap(src map[string]interface{}) map[string]interface{} {
	if src == nil {
		return nil
	}
	dst := make(map[string]interface{}, len(src))
	for key, value := range src {
		dst[key] = value
	}
	return dst
}

func (e *engine) writerProfileSnapshot() map[string]interface{} {
	stats := e.writer.StatsSnapshot()
	if e.profileMetricsEnabled || stats == nil {
		e.addSnapshotWriterState(stats)
		return stats
	}
	summary := map[string]interface{}{}
	if queues, ok := stats["queues"].(map[string]interface{}); ok {
		summary["queues"] = shallowCloneMap(queues)
	}
	for _, key := range []string{
		"writer_low_priority_starved_count",
		"writer_status_coalesced_count",
		"writer_status_superseded_count",
		"writer_status_age_ms",
		"writer_status_age_p50",
		"writer_status_age_p95",
		"writer_status_age_max",
		"writer_status_write_count",
		"writer_full_snapshot_write_count",
		"writer_full_snapshot_skipped",
		"writer_full_snapshot_skipped_count",
		"writer_full_snapshot_count",
		"writer_priority_service_counts",
		"writer_age_promotions",
		"writer_quota_promotions",
	} {
		if value, ok := stats[key]; ok {
			summary[key] = value
		}
	}
	e.addSnapshotWriterState(summary)
	return summary
}

func (e *engine) addSnapshotWriterState(stats map[string]interface{}) {
	if stats == nil {
		return
	}
	e.snapshotMu.Lock()
	fullState := e.snapshotState["all"]
	fullInflight := fullState != nil && (fullState.running || fullState.queued)
	e.snapshotMu.Unlock()
	stats["writer_full_snapshot_inflight"] = fullInflight
}

func (e *engine) handlerProfileSnapshot() map[string]interface{} {
	stats := e.profiler.HotPathSnapshot()
	if e.profileMetricsEnabled || stats == nil {
		return stats
	}
	summary := map[string]interface{}{}
	for _, key := range []string{"uptime_s", "timings", "counters", "rates_per_s"} {
		if value, ok := stats[key]; ok {
			summary[key] = value
		}
	}
	return summary
}

func (e *engine) startPprofServer(stop <-chan struct{}) {
	addr := strings.TrimSpace(os.Getenv("RADAR_CORE_PPROF_ADDR"))
	if addr == "" {
		return
	}
	runtime.SetMutexProfileFraction(envInt("RADAR_CORE_MUTEX_PROFILE_FRACTION", 1))
	runtime.SetBlockProfileRate(envInt("RADAR_CORE_BLOCK_PROFILE_RATE", 1))
	server := &http.Server{Addr: addr}
	go func() {
		<-stop
		_ = server.Close()
	}()
	go func() {
		slog.Info("radar-core: pprof listening", "addr", addr)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			slog.Warn("radar-core: pprof server failed", "addr", addr, "err", err)
		}
	}()
}

func (e *engine) handlers() ingest.Handlers {
	return ingest.Handlers{
		OnConnect: func(conn net.Conn) {
			e.burstMu.Lock()
			e.clockConnected = false
			e.resetPositionConnectionLocked()
			if e.observations != nil {
				e.observations.reset(true)
			}
			e.writer.SetConn(conn)
			e.burstMu.Unlock()
		},
		OnDisconnect: func() {
			e.burstMu.Lock()
			e.resetPositionConnectionLocked()
			e.writer.SetConn(nil)
			e.burstMu.Unlock()
		},
		OnRadarEvent:     e.onRadarEvent,
		OnPositionUpdate: e.onPositionUpdate,
		OnConfigUpdate:   e.onConfigUpdate,
		OnSnapshotReq:    e.onSnapshotReq,
		// Until 15 Dec 2026 (stage 4b-4e) RESET_IID cleared a code's own sync.
	}
}

func (e *engine) onRadarEvent(msg *protocol.RadarEvent) {
	e.burstMu.Lock()
	defer e.burstMu.Unlock()
	e.onRadarEventLocked(msg, time.Now())
}

func (e *engine) onRadarEventLocked(msg *protocol.RadarEvent, received time.Time) {
	tHandler := time.Now()
	e.profiler.AddCounter("handler_calls_total", 1)
	defer func() {
		dur := time.Since(tHandler)
		e.profiler.Observe("radar_event_handler_total", dur)
		e.profiler.ObserveHandlerIID(msg.IID, dur)
	}()

	e.eventsIn.Add(1)
	e.observeFamilyWall(received)
	if !e.acceptClockLocked(msg) {
		e.profiler.AddCounter("clock_events_rejected_total", 1)
		return
	}
	e.latestArrivalUS = max(e.latestArrivalUS, msg.ArrivalUS)

	tMapWait := time.Now()
	e.mapMu.Lock()
	e.profiler.Observe("shared_map_lock_wait", time.Since(tMapWait))
	b, ok := e.builders[msg.IID]
	if !ok {
		b = burst.NewBuilderWithDiagnostics(msg.IID, e.syncDeepDiagnosticsEnabled || e.exports != nil)
		if e.siteFamilies != nil || e.observations != nil {
			b.EnableReplyGaps()
		}
		e.builders[msg.IID] = b
	}
	// Until 15 Dec 2026 each code also got its own state and accumulator here.
	e.mapMu.Unlock()

	var sigPtr *float64
	if msg.SignalDBFS != nil {
		v := float64(*msg.SignalDBFS)
		sigPtr = &v
	}

	tGrouping := time.Now()
	fired := b.OnEvent(msg.ArrivalUS, msg.ICAO, sigPtr, rcconfig.Get().BurstGapUS)
	e.burstAnchors[msg.IID] = burstTimeAnchor{
		arrivalUS: msg.ArrivalUS, received: received, wallRevision: e.familyWall.revision,
		cutoverUS: e.familyWall.cutoverUS, cutoverSet: e.familyWall.cutoverSet,
	}
	e.profiler.Observe("burst_grouping", time.Since(tGrouping))
	if len(fired) == 0 {
		e.profiler.AddCounter("events_without_burst_close_total", 1)
		return
	}
	e.profiler.AddCounter("events_with_burst_close_total", 1)
	e.processFiredBursts(msg.IID, b, fired)
}

// acceptClockLocked keeps sender generations monotonic. A new sender process
// may start at epoch zero, but only on a new socket (one sequential listener).
// Untagged peers retain the old step detector; never infer a restart from a
// late event inside a tagged generation.
func (e *engine) acceptClockLocked(msg *protocol.RadarEvent) bool {
	prev := e.clockGeneration
	if c := msg.Clock; c != nil {
		if c.Version != 1 || c.Source == "" || c.Raw >= 1<<48 || c.Raw == 0 || msg.ArrivalUS != float64(c.Ticks)/12 {
			return false
		}
		if prev != nil && c.Source == prev.Source {
			if c.Epoch < prev.Epoch {
				return false
			}
			if c.Epoch == prev.Epoch {
				if msg.ArrivalUS < e.latestArrivalUS-maxLateArrivalUS {
					return false
				}
				if !e.clockConnected {
					e.activateNativePositionsLocked()
				}
				e.clockConnected = true
				return true
			}
		} else if e.clockConnected {
			return false
		}
		e.clockGeneration = &protocol.ClockGeneration{Source: c.Source, Epoch: c.Epoch}
		if e.clockStarted {
			e.resetTimingLocked(msg.ArrivalUS)
		} else {
			e.invalidateSnapshotsLocked()
			if e.siteFamilies != nil {
				e.siteFamilies.mu.Lock()
				e.siteFamilies.clock = e.clockGeneration
				e.siteFamilies.mu.Unlock()
			}
		}
		e.activateNativePositionsLocked()
	} else if prev != nil {
		if e.clockConnected {
			return false
		}
		e.clockGeneration = nil
		clear(e.pendingNativePositions)
		e.resetTimingLocked(msg.ArrivalUS)
	} else {
		if !e.clockConnected {
			clear(e.pendingNativePositions)
		}
		if msg.ArrivalUS < e.latestArrivalUS-maxLateArrivalUS {
			e.resetTimingLocked(msg.ArrivalUS)
		}
	}
	e.clockConnected, e.clockStarted = true, true
	return true
}

// resetTimingLocked drops everything measured on a clock that has changed,
// for every IID because they share it. Base periods, verified rates and sites
// remain. Without this, no frame opens until the clock passes its old value.
func (e *engine) resetTimingLocked(arrivalUS float64) {
	slog.Warn("radar-core: receiver clock changed; timing state reset",
		"step_s", (e.latestArrivalUS-arrivalUS)/1e6)
	e.profiler.AddCounter("clock_step_resets_total", 1)
	e.latestArrivalUS = arrivalUS
	if cg := e.clockGeneration; cg != nil {
		e.positions.RetireNativeClock(cg.Source, cg.Epoch)
	} else {
		e.positions.RetireNativeClock("", 0)
	}
	clear(e.burstAnchors)
	e.familyWall.cutoverSet = false // receiver generations have unrelated ticks
	if s := e.siteFamilies; s != nil {
		s.mu.Lock()
		s.clock = e.clockGeneration
		for code := range s.iids {
			s.clearLocked(code)
		}
		clear(s.fixes)
		s.nextSweep, s.nativeNextSweep, s.nativeLatest = 0, 0, 0
		s.mu.Unlock()
	}
	if e.exports != nil {
		e.exports.ResetTiming()
	}
	e.invalidateSnapshotsLocked()
	if e.observations != nil {
		e.observations.reset(true)
	}

	e.mapMu.RLock()
	defer e.mapMu.RUnlock()
	for _, b := range e.builders {
		b.Reset()
	}
	// Replace state pointers so in-flight analyses cannot repopulate live
	// lanes. Preserve site metadata, verified rate and cumulative counters,
	// never phase, smoothing, discipline state or a partial frame.
	for code, lanes := range e.equalLanes {
		for i, old := range lanes {
			delete(e.laneStates, old.state)
			next := e.newLane(code, old.radar)
			next.state.RestoreVerifiedRate(old.radar.periodS, old.state.VerifiedRateSnapshot())
			next.bursts, next.frames, next.gated, next.seeded = old.bursts, old.frames, old.gated, old.seeded
			c := e.equalCounts[old]
			e.equalCounts[next] = &equalLaneCounts{sorted: c.sorted, sole: c.sole, offBeam: c.offBeam, unlocated: c.unlocated}
			delete(e.equalCounts, old)
			lanes[i] = next
		}
	}
}

// processFiredBursts routes each closed burst to its code's radar lanes and
// reports it (BURST_FIRED).
//
// Until 15 Dec 2026 (stage 4b-4e) each burst also fed the code's own state and
// accumulator: the sorter's verdict on whether the code's radar sent it, DF11
// verification, the code's sync and refinement, and the code's frames. Each
// radar now syncs on its own lane (equal_lanes.go), and nothing reads the code's.
func (e *engine) processFiredBursts(
	iidNum uint8,
	b *burst.Builder,
	fired []burst.FiredBurst,
) {
	e.profiler.AddCounter("bursts_closed_total", uint64(len(fired)))
	e.profiler.AddBurstFiredIID(iidNum, uint64(len(fired)))
	for i := range fired {
		f := &fired[i]
		tBurst := time.Now()
		activeAircraft := b.ActiveICAOs()
		if e.observations != nil {
			e.observations.capture(e, f)
			// Preserve the original routing inputs when only observation capture requested gaps.
			if e.siteFamilies == nil {
				f.ReplyGapsUS = nil
			}
		}
		e.observeFamilyBurst(f)
		ctx := e.reportContext(f, activeAircraft)
		ctx.route = e.routeEqual(iidNum, f, activeAircraft)
		tExport := time.Now()
		e.recordObservationExports(f, &ctx)
		e.profiler.Observe("observation_export", time.Since(tExport))
		tEmit := time.Now()
		e.emitBurstFired(f, &ctx)
		e.profiler.Observe("burst_emission", time.Since(tEmit))
		e.profiler.Observe("burst_processing", time.Since(tBurst))
	}
}

// observeFamilyBurst gives the family shadow every burst, whoever's it is.
func (e *engine) observeFamilyBurst(f *burst.FiredBurst) {
	if e.siteFamilies == nil {
		return
	}
	if anchor, ok := e.burstAnchors[f.IID]; ok {
		wallRevision := anchor.wallRevision
		if anchor.cutoverSet {
			// General path includes canonical summaries that don't
			// expose FirstReplyUS. Sum of absolute consecutive gaps
			// bounds the distance from the centroid to the first reply
			// even when reply arrival order is imperfect.
			earliest := f.CentroidUS
			for _, gap := range f.ReplyGapsUS {
				earliest -= math.Abs(gap)
			}
			if math.Nextafter(earliest, math.Inf(-1)) <= anchor.cutoverUS {
				wallRevision = unavailableFamilyWallRevision
			}
		}
		e.siteFamilies.observeBurstOnClock(f.IID, f.ICAO, f.CentroidUS, anchor.arrivalUS, anchor.received,
			f.ReplyGapsUS, e.clockGeneration, wallRevision)
	}
}

// reportContext gathers what a burst's report (BURST_FIRED) needs. Until 15 Dec
// 2026 the report took the aircraft's family eligibility from the code's own
// state; it is now "unknown". Each lane still builds its own context, with its
// state's family and bearing (buildBurstContext).
func (e *engine) reportContext(f *burst.FiredBurst, activeAircraft int) burstContext {
	now := rcclock.Now()
	cfg := rcconfig.Get()
	return burstContext{
		activeAircraft:    activeAircraft,
		receiverPresent:   cfg.HasReceiver,
		receiverLat:       cfg.ReceiverLat,
		receiverLon:       cfg.ReceiverLon,
		position:          e.positions.SnapshotAt(f.ICAO, now),
		familyEligibility: iid.FamilyUnknown,
		wallTS:            float64(now.UnixNano()) / 1e9,
	}
}

func (e *engine) buildBurstContext(
	s *iid.IIDState,
	f *burst.FiredBurst,
	activeAircraft int,
) burstContext {
	now := rcclock.Now()
	cfg := rcconfig.Get()
	position := e.positions.SnapshotAt(f.ICAO, now)
	ctx := burstContext{
		activeAircraft:    activeAircraft,
		receiverPresent:   cfg.HasReceiver,
		receiverLat:       cfg.ReceiverLat,
		receiverLon:       cfg.ReceiverLon,
		position:          position,
		familyEligibility: burstFamilyEligibility(s, f.ICAO),
		wallTS:            float64(now.UnixNano()) / 1e9,
	}
	origin := s.UseBeamOrigin(e.beamOrigin(s))
	if origin.Generation != 0 && position.Present {
		ctx.bearingPresent = true
		ctx.bearingDeg = bearingDeg(
			origin.Lat,
			origin.Lon,
			position.Lat,
			position.Lon,
		)
	}
	return ctx
}

func (e *engine) maybeObserveDF11Verification(
	s *iid.IIDState,
	f *burst.FiredBurst,
	ctx *burstContext,
) {
	if !ctx.bearingPresent || !ctx.position.Fresh {
		return
	}
	if ctx.position.AgeS > 8.0 {
		return
	}
	if ctx.familyEligibility != iid.FamilyIneligible {
		// Until 15 Dec 2026 a code's own state was re-sent (IID_STATE) when this
		// verified its phase; a lane's is sent by analyseEqualLanes.
		s.ObserveSparsePhase(f.CentroidUS, f.ICAO, ctx.bearingDeg)
	}
	if ctx.familyEligibility != iid.FamilyEligible {
		return
	}
	s.RecordDF11VerificationObservation(f.CentroidUS, f.ICAO, ctx.bearingDeg)
}

// maybeUpdateSync advances the sync epoch when the reference aircraft fires.
func (e *engine) maybeUpdateSync(
	s *iid.IIDState,
	f *burst.FiredBurst,
	ctx *burstContext,
	acc *frame.Accumulator,
) {
	syncQ, refICAO := s.SyncSnapshot()
	_ = syncQ
	if refICAO == nil || *refICAO != f.ICAO {
		return
	}
	if !ctx.bearingPresent {
		return
	}

	// Look up the reference aircraft's ADS-B position for age estimate.
	// Use GetRaw (no staleness filter) so we can distinguish "not in cache"
	// (sentinel -1.0) from a genuinely stale position (positive age > 8s).
	refPosAgeS := -1.0 // sentinel: not in Go position cache
	refPosMissingReason := "not_in_cache"
	if ctx.position.Present {
		refPosAgeS = ctx.position.AgeS
		if ctx.position.AgeS > 8.0 {
			refPosMissingReason = "stale"
		} else {
			refPosMissingReason = ""
		}
	}

	popDiag := e.computeSyncPopulationDiagnostics(s, f.ICAO, f.CentroidUS, acc)
	effectiveAircraftCount := popDiag.positionedAircraftCount
	if effectiveAircraftCount < 1 {
		effectiveAircraftCount = 1
	}

	phaseOffsetDeg := ctx.bearingDeg
	s.UpdateSyncEpochWithInputDiagnostics(
		f.CentroidUS,
		phaseOffsetDeg,
		effectiveAircraftCount,
		refPosAgeS,
		iid.SyncEpochInputDiagnostics{
			RawCandidateAircraftCount: popDiag.rawCandidateAircraftCount,
			PositionedAircraftCount:   popDiag.positionedAircraftCount,
			DominantAircraftCount:     popDiag.dominantAircraftCount,
			FrameObservationCount:     popDiag.frameObservationCount,
			ReferenceICAO:             f.ICAO,
			ReferenceBurstUS:          f.CentroidUS,
			ReferencePosAgeS:          refPosAgeS,
			ExcludedMissingPosition:   popDiag.excludedMissingPosition,
			ExcludedStalePosition:     popDiag.excludedStalePosition,
			ExcludedNotDominant:       popDiag.excludedNotDominant,
			ExcludedOutsideWindow:     popDiag.excludedOutsideWindow,
			ReferencePosMissingReason: refPosMissingReason,
		},
	)
	// Until 15 Dec 2026 a code's own state was sent (IID_STATE) here; a lane's
	// is sent by analyseEqualLanes.
}

func (e *engine) computeSyncPopulationDiagnostics(
	s *iid.IIDState,
	refICAO uint32,
	refEpochUS float64,
	acc *frame.Accumulator,
) syncPopulationDiagnostics {
	var diag syncPopulationDiagnostics
	periodS := 4.0
	if p := s.OperationalPeriodSnapshot(); p != nil && *p > 0 {
		periodS = *p
	}
	halfWindowUS := math.Max(periodS*1_000_000.0, 2_000_000.0)
	windowSummary := s.BurstRecordWindowSummary(refEpochUS, halfWindowUS)
	seenPositioned := map[uint32]struct{}{}
	seenDominant := map[uint32]struct{}{}
	family := s.FamilySnapshot()
	now := rcclock.Now()
	for _, icao := range windowSummary.WindowICAOs {
		if family != nil && family.FoldedICAOs != nil {
			if _, ok := family.FoldedICAOs[icao]; !ok {
				diag.excludedNotDominant++
				continue
			}
		}
		seenDominant[icao] = struct{}{}
		pos := e.positions.Get(icao)
		if pos == nil {
			diag.excludedMissingPosition++
			continue
		}
		ageS := now.Sub(pos.TS).Seconds()
		if ageS > 8.0 {
			diag.excludedStalePosition++
			continue
		}
		seenPositioned[icao] = struct{}{}
	}
	diag.rawCandidateAircraftCount = len(windowSummary.WindowICAOs)
	diag.positionedAircraftCount = len(seenPositioned)
	diag.dominantAircraftCount = len(seenDominant)
	if windowSummary.RetainedICAOs > len(windowSummary.WindowICAOs) {
		diag.excludedOutsideWindow = windowSummary.RetainedICAOs - len(windowSummary.WindowICAOs)
	}
	if acc != nil {
		accDiag := acc.Diagnostics()
		diag.frameObservationCount = accDiag.OpenFrameNObs
	}
	return diag
}

func (e *engine) maybeObserveRefinementResidual(
	s *iid.IIDState,
	f *burst.FiredBurst,
	ctx *burstContext,
) {
	if !ctx.bearingPresent || !ctx.position.Fresh {
		return
	}
	if ctx.familyEligibility != iid.FamilyEligible {
		return
	}
	s.RecordBurstResidualObservation(
		f.CentroidUS,
		f.ICAO,
		ctx.bearingDeg,
		ctx.activeAircraft,
		ctx.position.AgeS,
		true,
	)
}

func bearingDeg(lat1, lon1, lat2, lon2 float64) float64 {
	phi1 := lat1 * math.Pi / 180.0
	phi2 := lat2 * math.Pi / 180.0
	dlam := (lon2 - lon1) * math.Pi / 180.0
	y := math.Sin(dlam) * math.Cos(phi2)
	x := math.Cos(phi1)*math.Sin(phi2) - math.Sin(phi1)*math.Cos(phi2)*math.Cos(dlam)
	b := math.Atan2(y, x) * 180.0 / math.Pi
	b = math.Mod(b+360.0, 360.0)
	if b < 0 {
		b += 360.0
	}
	return b
}

func (e *engine) emitBurstFired(f *burst.FiredBurst, ctx *burstContext) {
	e.burstsFired.Add(1)

	var sig *float32
	if f.SignalDBFS != nil {
		v := float32(*f.SignalDBFS)
		sig = &v
	}

	nReplies := f.NReplies
	if nReplies > 255 {
		nReplies = 255
	}

	var latPtr, lonPtr *float64
	var posAgePtr *float32
	if ctx.position.Fresh {
		lat, lon := ctx.position.Lat, ctx.position.Lon
		latPtr, lonPtr = &lat, &lon
		posAge := float32(ctx.position.AgeS)
		posAgePtr = &posAge
	}
	dominantFamily := ctx.familyEligibility == iid.FamilyEligible
	message := &protocol.BurstFired{
		Clock:             e.clockGeneration,
		MsgType:           protocol.MsgBurstFired,
		IID:               f.IID,
		ICAO:              f.ICAO,
		CentroidUS:        f.CentroidUS,
		NReplies:          uint8(nReplies),
		SignalDBFS:        sig,
		Lat:               latPtr,
		Lon:               lonPtr,
		PosAgeS:           posAgePtr,
		DominantFamily:    dominantFamily,
		FamilyEligibility: string(ctx.familyEligibility),
		Route:             ctx.route.how,
		Lanes:             ctx.route.lanes,
	}
	if e.syncDeepDiagnosticsEnabled || e.exports != nil {
		simpleCentroid := f.SimpleCentroidUS
		centroidDelta := f.CentroidDeltaUS
		firstReply := f.FirstReplyUS
		lastReply := f.LastReplyUS
		spanUS := f.SpanUS
		message.SimpleCentroidUS = &simpleCentroid
		message.WeightedCentroidUS = f.WeightedCentroidUS
		message.CentroidDeltaUS = &centroidDelta
		message.FirstReplyUS = &firstReply
		message.StrongestReplyUS = f.StrongestReplyUS
		message.MidStrongWindowUS = f.MidStrongWindowUS
		message.LastReplyUS = &lastReply
		message.SpanUS = &spanUS
		if f.PeakAmplitude != nil {
			value := float32(*f.PeakAmplitude)
			message.PeakAmplitude = &value
		}
	}
	e.writer.Send(message)
}

func (e *engine) recordObservationExports(f *burst.FiredBurst, ctx *burstContext) {
	if e.exports == nil {
		return
	}
	var sig *float32
	if f.SignalDBFS != nil {
		v := float32(*f.SignalDBFS)
		sig = &v
	}
	var latPtr, lonPtr *float64
	var posAgePtr *float32
	assoc := float32(0.0)
	if ctx.position.Fresh {
		lat, lon := ctx.position.Lat, ctx.position.Lon
		latPtr, lonPtr = &lat, &lon
		posAge := float32(ctx.position.AgeS)
		posAgePtr = &posAge
		assoc = 1.0
	}
	dominantFamily := ctx.familyEligibility == iid.FamilyEligible
	wallTS := ctx.wallTS
	track := rcexport.TrackObservation{
		IID:                   f.IID,
		ICAO:                  f.ICAO,
		ArrivalUS:             f.CentroidUS,
		WallTS:                wallTS,
		SignalDBFS:            sig,
		TruthLat:              latPtr,
		TruthLon:              lonPtr,
		PositionAgeS:          posAgePtr,
		AssociationConfidence: assoc,
		DominantFamily:        dominantFamily,
		FamilyEligibility:     string(ctx.familyEligibility),
	}
	tExport := time.Now()
	e.exports.RecordBurstActivity(track, rcexport.EvidenceEvent{
		Kind:               "burst_fired",
		IID:                f.IID,
		ICAO:               f.ICAO,
		ArrivalUS:          f.CentroidUS,
		SimpleCentroidUS:   &f.SimpleCentroidUS,
		WeightedCentroidUS: f.WeightedCentroidUS,
		CentroidDeltaUS:    &f.CentroidDeltaUS,
		FirstReplyUS:       &f.FirstReplyUS,
		StrongestReplyUS:   f.StrongestReplyUS,
		MidStrongWindowUS:  f.MidStrongWindowUS,
		LastReplyUS:        &f.LastReplyUS,
		SpanUS:             &f.SpanUS,
		PeakAmplitude: func() *float32 {
			if f.PeakAmplitude == nil {
				return nil
			}
			v := float32(*f.PeakAmplitude)
			return &v
		}(),
		WallTS:                wallTS,
		NReplies:              uint8(minInt(f.NReplies, 255)),
		SignalDBFS:            sig,
		TruthLat:              latPtr,
		TruthLon:              lonPtr,
		PositionAgeS:          posAgePtr,
		DominantFamily:        dominantFamily,
		FamilyEligibility:     string(ctx.familyEligibility),
		AssociationConfidence: assoc,
	})
	e.profiler.Observe("evidence_export", time.Since(tExport))
}

func burstFamilyEligibility(s *iid.IIDState, icao uint32) iid.FamilyEligibility {
	if s == nil {
		return iid.FamilyUnknown
	}
	return iid.ClassifyFamily(s.FamilySnapshot(), icao)
}

func (e *engine) onConfigUpdate(msg *protocol.ConfigUpdate) {
	// Until 15 Dec 2026 (stage 4b-4e) the backend also sent IID_VERIFIED_MODEL,
	// IID_BASE_PERIOD_S and IID_FIT_ORIGIN to seed each code's own sync, and
	// FRAME_READY_OUTPUT_ENABLED switched that code's frame output. Each radar
	// now syncs on its own lane; those keys are ignored like any unknown one.
	e.burstMu.Lock()
	defer e.burstMu.Unlock()
	if e.applyPositionControlLocked(msg) {
		return
	}
	if strings.HasPrefix(msg.Key, radarListKeyPrefix) {
		e.setRadarList(msg)
		return
	}
	if msg.Key == "FIT_AS_SOON_AS_ELIGIBLE" {
		switch v := msg.Value.(type) {
		case bool:
			e.siteFamilies.setFitASAP(v)
		case string:
			if v == "true" || v == "false" {
				e.siteFamilies.setFitASAP(v == "true")
			}
		}
		return
	}
	if e.siteFamilies != nil && (msg.Key == "RECEIVER_LAT" || msg.Key == "RECEIVER_LON") {
		e.siteFamilies.applyReceiverConfig(msg.Key, msg.Value)
		return
	}
	rcconfig.Apply(msg.Key, msg.Value)
	cfg := rcconfig.Get()
	if msg.Key == "BURST_GAP_US" {
		e.mapMu.RLock()
		for _, builder := range e.builders {
			builder.ConfigureGap(cfg.BurstGapUS)
		}
		e.mapMu.RUnlock()
	}
	slog.Info("radar-core: config updated", "key", msg.Key)
}

func numericConfigValue(v interface{}) (float64, bool) {
	switch x := v.(type) {
	case float64:
		return x, true
	case float32:
		return float64(x), true
	case int:
		return float64(x), true
	case int64:
		return float64(x), true
	case uint64:
		return float64(x), true
	default:
		return 0, false
	}
}

func (e *engine) onSnapshotReq(msg *protocol.SnapshotReq) {
	tReq := time.Now()
	scope, valid := normalizeSnapshotScope(msg.Scope)
	if !valid {
		e.profiler.AddCounter("snapshot_requests_total", 1)
		e.profiler.AddCounter("snapshot_requests_rejected_total", 1)
		e.sendSnapshotError([]uint32{msg.ReqID}, "invalid_scope")
		e.profiler.Observe("snapshot_request_enqueue", time.Since(tReq))
		return
	}
	if scope == "status" {
		e.snapshotStatusRequestsReceived.Add(1)
		e.snapshotStatusLastReqReceived.Store(msg.ReqID)
	}
	e.profiler.AddCounter("snapshot_requests_total", 1)
	e.profiler.AddCounter(snapshotScopeCounter(scope), 1)
	e.enqueueSnapshotRequest(scope, msg.ReqID)
	e.profiler.Observe("snapshot_request_enqueue", time.Since(tReq))
}

func (e *engine) buildSnapshotPayload(scope string) map[string]interface{} {
	switch {
	case scope == "health":
		tSnapshot := time.Now()
		defer func() {
			e.profiler.Observe("snapshot_export", time.Since(tSnapshot))
		}()
		return e.buildHealthSnapshotPayload()
	case scope == "status":
		return e.buildStatusSnapshotPayload()
	default:
		return e.buildFullSnapshotPayload(scope)
	}
}

func (e *engine) enqueueSnapshotRequest(scope string, reqID uint32) {
	coalesced := false
	superseded := 0

	e.snapshotMu.Lock()
	state := e.snapshotState[scope]
	if state == nil {
		state = &snapshotWaiterState{}
		e.snapshotState[scope] = state
	}
	if scope == "status" {
		superseded = len(state.waiters)
		state.waiters = []uint32{reqID}
	} else {
		if len(state.waiters) >= snapshotWaitersPerScopeMax {
			e.snapshotMu.Unlock()
			e.profiler.AddCounter("snapshot_requests_rejected_total", 1)
			e.profiler.AddCounter("snapshot_waiter_limit_rejections_total", 1)
			e.sendSnapshotError([]uint32{reqID}, "waiter_limit")
			return
		}
		state.waiters = append(state.waiters, reqID)
	}
	if state.running || state.queued {
		coalesced = true
		e.snapshotMu.Unlock()
		if coalesced {
			e.profiler.AddCounter("snapshot_requests_coalesced_total", 1)
			if scope == "status" {
				e.snapshotStatusRequestsCoalesced.Add(1)
				if superseded > 0 {
					e.snapshotStatusRequestsSuperseded.Add(uint64(superseded))
				}
			}
		}
		return
	}
	state.queued = true
	e.snapshotMu.Unlock()

	select {
	case e.snapshotReqCh <- scope:
	default:
		e.snapshotMu.Lock()
		state = e.snapshotState[scope]
		var dropped []uint32
		if state != nil && state.queued && !state.running {
			dropped = append(dropped, state.waiters...)
			delete(e.snapshotState, scope)
		}
		e.snapshotMu.Unlock()
		e.profiler.AddCounter("snapshot_requests_rejected_total", uint64(len(dropped)))
		e.profiler.AddCounter("snapshot_queue_full_rejections_total", uint64(len(dropped)))
		e.sendSnapshotError(dropped, "queue_full")
	}
}

func (e *engine) sendSnapshotError(reqIDs []uint32, code string) {
	if len(reqIDs) == 0 {
		return
	}
	payload := map[string]interface{}{
		"snapshot_scope": "error",
		"snapshot_mode":  "error",
		"snapshot_error": map[string]interface{}{
			"code": code,
		},
	}
	e.writer.SendSnapshotResponses("error:"+code, "error", payload, reqIDs)
}

func (e *engine) runSnapshotWorker(stop <-chan struct{}) {
	for {
		select {
		case <-stop:
			return
		case scope := <-e.snapshotReqCh:
			e.processSnapshotRequest(scope)
		}
	}
}

func (e *engine) processSnapshotRequest(scope string) {
	if scope == "status" {
		e.snapshotStatusWorkerStarts.Add(1)
	}
	e.snapshotMu.Lock()
	state := e.snapshotState[scope]
	if state == nil {
		e.snapshotMu.Unlock()
		return
	}
	state.queued = false
	state.running = true
	e.snapshotMu.Unlock()

	payload, generatedAt, cacheHit, epoch := e.snapshotPayloadForScope(scope)

	e.snapshotMu.Lock()
	state = e.snapshotState[scope]
	waiters := append([]uint32(nil), state.waiters...)
	delete(e.snapshotState, scope)
	e.snapshotMu.Unlock()

	if len(waiters) == 0 {
		return
	}
	if scope == "status" {
		e.snapshotStatusResponsesBuilt.Add(uint64(len(waiters)))
		e.snapshotStatusLastReqBuilt.Store(waiters[len(waiters)-1])
	}

	age := time.Since(generatedAt)
	responsePayload := annotateSnapshotPayload(payload, scope, age, cacheHit)
	e.profiler.Observe("snapshot_age", age)
	e.profiler.AddCounter("snapshot_responses_total", uint64(len(waiters)))

	e.publishSnapshot(scope, responsePayload, waiters, epoch)
}

// invalidateSnapshotsLocked retires builds and cache hits alike. Called with
// burstMu held, including when the first tagged clock replaces startup state.
func (e *engine) invalidateSnapshotsLocked() {
	e.snapshotMu.Lock()
	e.snapshotEpoch++
	clear(e.snapshotCache)
	e.snapshotMu.Unlock()
}

// A reset during a build cannot be fixed by evicting the cache alone. Check
// at enqueue, and echo the originating generation for already queued replies.
func (e *engine) publishSnapshot(scope string, responsePayload map[string]interface{}, waiters []uint32, epoch uint64) {
	e.burstMu.Lock()
	defer e.burstMu.Unlock()
	if e.snapshotEpoch != epoch {
		e.sendSnapshotError(waiters, "clock_changed")
		return
	}
	if e.clockGeneration != nil {
		responsePayload["cg"] = e.clockGeneration
	}
	mode, _ := responsePayload["snapshot_mode"].(string)
	e.writer.SendSnapshotResponses(scope, mode, responsePayload, waiters)
}

func (e *engine) snapshotPayloadForScope(scope string) (map[string]interface{}, time.Time, bool, uint64) {
	e.snapshotMu.Lock()
	epoch := e.snapshotEpoch
	cached, ok := e.snapshotCache[scope]
	e.snapshotMu.Unlock()
	if maxAge := snapshotCacheMaxAge(scope); maxAge > 0 && ok && time.Since(cached.generatedAt) <= maxAge {
		e.profiler.AddCounter("snapshot_cache_hits_total", 1)
		return cached.payload, cached.generatedAt, true, epoch
	}

	payload := e.buildSnapshotPayload(scope)
	generatedAt := snapshotGeneratedAt(payload)
	if generatedAt.IsZero() {
		generatedAt = time.Now()
	}
	e.snapshotMu.Lock()
	if e.snapshotEpoch == epoch {
		e.snapshotCache[scope] = cachedSnapshot{payload: payload, generatedAt: generatedAt}
	}
	e.snapshotMu.Unlock()
	return payload, generatedAt, false, epoch
}

func normalizeSnapshotScope(scope string) (string, bool) {
	scope = strings.TrimSpace(scope)
	switch {
	case scope == "all":
		return "all", true
	case scope == "health":
		return "health", true
	case scope == "status":
		return "status", true
	case strings.HasPrefix(scope, "iid:"):
		rawIID := strings.TrimPrefix(scope, "iid:")
		if rawIID == "" {
			return "", false
		}
		for _, char := range rawIID {
			if char < '0' || char > '9' {
				return "", false
			}
		}
		iidNum, err := strconv.Atoi(rawIID)
		if err != nil || iidNum < 0 || iidNum > 255 {
			return "", false
		}
		return "iid:" + strconv.Itoa(iidNum), true
	default:
		return "", false
	}
}

func snapshotCacheMaxAge(scope string) time.Duration {
	switch {
	case scope == "all" || strings.HasPrefix(scope, "iid:"):
		return fullSnapshotCacheMaxAge
	default:
		return 0
	}
}

func snapshotFreshAge(scope string) time.Duration {
	switch {
	case scope == "all" || strings.HasPrefix(scope, "iid:"):
		return fullSnapshotFreshAge
	default:
		return 0
	}
}

func snapshotScopeCounter(scope string) string {
	switch {
	case scope == "status":
		return "snapshot_status_requests_total"
	case scope == "health":
		return "snapshot_health_requests_total"
	case strings.HasPrefix(scope, "iid:"):
		return "snapshot_iid_requests_total"
	default:
		return "snapshot_full_requests_total"
	}
}

func annotateSnapshotPayload(payload map[string]interface{}, scope string, age time.Duration, cacheHit bool) map[string]interface{} {
	annotated := make(map[string]interface{}, len(payload)+5)
	for key, value := range payload {
		annotated[key] = value
	}
	annotated["snapshot_scope"] = scope
	annotated["snapshot_age_s"] = age.Seconds()
	annotated["snapshot_stale"] = snapshotFreshAge(scope) > 0 && age > snapshotFreshAge(scope)
	annotated["snapshot_cache_hit"] = cacheHit
	return annotated
}

func snapshotGeneratedAt(payload map[string]interface{}) time.Time {
	raw, ok := payload["snapshot_generated_at"]
	if !ok {
		return time.Time{}
	}
	secs, ok := raw.(float64)
	if !ok || secs <= 0 {
		return time.Time{}
	}
	sec, dec := math.Modf(secs)
	return time.Unix(int64(sec), int64(dec*float64(time.Second)))
}

func (e *engine) buildHealthSnapshotPayload() map[string]interface{} {
	e.mapMu.RLock()
	activeIIDs := len(e.builders)
	e.mapMu.RUnlock()
	payload := map[string]interface{}{
		"uptime_s":       time.Since(e.start).Seconds(),
		"events_in":      e.eventsIn.Load(),
		"bursts_fired":   e.burstsFired.Load(),
		"frames_emitted": e.framesEmitted.Load(),
		"active_iids":    activeIIDs,
	}
	if e.ingestMetrics != nil {
		payload["ingest"] = e.ingestMetrics.Export()
	}
	payload["writer_profile"] = e.writerProfileSnapshot()
	payload["snapshot_generated_at"] = float64(time.Now().UnixNano()) / float64(time.Second)
	payload["snapshot_mode"] = "health"
	return payload
}

func parseSnapshotTargetIID(scope string) *uint8 {
	var targetIID *uint8
	if strings.HasPrefix(scope, "iid:") {
		if parsed, err := strconv.Atoi(strings.TrimPrefix(scope, "iid:")); err == nil && parsed >= 0 && parsed <= 255 {
			v := uint8(parsed)
			targetIID = &v
		}
	}
	return targetIID
}

func (e *engine) buildStatusSnapshotPayload() map[string]interface{} {
	tSnapshot := time.Now()
	defer func() {
		e.profiler.Observe("snapshot_export", time.Since(tSnapshot))
	}()

	payload := e.buildHealthSnapshotPayload()
	payload["snapshot_mode"] = "status"
	payload["handler_profile"] = e.handlerProfileSnapshot()

	// Until 15 Dec 2026 (stage 4b-4e) the status snapshot also had "iids": each
	// code's own sync and frame accumulator. Each radar's sync is RADAR_SYNC now.
	return payload
}

func (e *engine) buildFullSnapshotPayload(scope string) map[string]interface{} {
	tSnapshot := time.Now()
	defer func() {
		e.profiler.Observe("snapshot_export", time.Since(tSnapshot))
	}()
	payload := e.buildHealthSnapshotPayload()
	payload["snapshot_mode"] = "full"

	targetIID := parseSnapshotTargetIID(scope)

	// Until 15 Dec 2026 (stage 4b-4e) the full snapshot also had "iids": each
	// code's own sync, readiness and frame accumulator, in full.
	stableSnapshot := rcexport.RadarSnapshot{
		GeneratedAt:       float64(time.Now().UnixNano()) / float64(time.Second),
		UptimeS:           payload["uptime_s"].(float64),
		EventsIn:          payload["events_in"].(uint64),
		BurstsFired:       payload["bursts_fired"].(uint64),
		FramesEmitted:     payload["frames_emitted"].(uint64),
		ActiveIIDs:        payload["active_iids"].(int),
		EvidenceEvents:    nil,
		TrackObservations: nil,
		Profile:           nil,
	}
	if e.exports != nil && (e.eventHistoryEnabled || e.residualReplayEnabled) {
		trackObservations, evidenceEvents := e.exports.Snapshot(targetIID)
		stableSnapshot.EvidenceEvents = evidenceEvents
		stableSnapshot.TrackObservations = trackObservations
		payload["radar_snapshot"] = stableSnapshot
		payload["track_observations"] = trackObservations
		payload["evidence_events"] = evidenceEvents
	}
	if e.profileMetricsEnabled {
		stableSnapshot.Profile = e.profiler.Snapshot()
		payload["profile"] = stableSnapshot.Profile
		if _, ok := payload["radar_snapshot"]; ok {
			payload["radar_snapshot"] = stableSnapshot
		}
	}
	payload["handler_profile"] = e.handlerProfileSnapshot()
	return payload
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

const goReadinessSourceVersion = "go_readiness_stage_c_v1"
const operationalIIDStateVersion = "radar_operational_iid_v1"
const goOperationalHysteresisRequiredConsecutive = 3

type goReadinessFields struct {
	State        string
	Reason       string
	BlockingGate string
}

type goHysteresisDiagnostics struct {
	ReadyStreak        int
	PromotionThreshold int
	Decision           string
	Reason             string
	Blocking           bool
	RequiredConsec     int
	CurrentConsec      int
	GateReady          bool
	GateReason         string
}

// runSiteSearch runs the radar search and its status reports until stop.
func (e *engine) runSiteSearch(stop <-chan struct{}) {
	if e.siteFamilies != nil {
		go e.siteFamilies.run(stop)
		go e.siteFamilies.runStatus(stop)
	}
}

// runRotationTicker runs every 5s and analyses dirty IID states.
func (e *engine) runRotationTicker(stop <-chan struct{}) {
	ticker := time.NewTicker(rotationAnalysisInterval)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			// Until 15 Dec 2026 analyseAllIIDs ran each code's own rotation analysis here.
			e.analyseEqualLanes(time.Now())
		}
	}
}

func (e *engine) runBurstExpiryTicker(stop <-chan struct{}) {
	ticker := time.NewTicker(burstExpiryPollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case now := <-ticker.C:
			e.expireIdleBurstsAt(now)
		}
	}
}

func (e *engine) expireIdleBurstsAt(now time.Time) {
	e.burstMu.Lock()
	defer e.burstMu.Unlock()

	cfg := rcconfig.Get()
	e.mapMu.RLock()
	type expiryTarget struct {
		iid     uint8
		builder *burst.Builder
	}
	targets := make([]expiryTarget, 0, len(e.builders))
	for iidNum, builder := range e.builders {
		targets = append(targets, expiryTarget{iid: iidNum, builder: builder})
	}
	e.mapMu.RUnlock()

	for _, target := range targets {
		anchor, ok := e.burstAnchors[target.iid]
		if !ok {
			continue
		}
		target.builder.ConfigureGap(cfg.BurstGapUS)
		elapsed := now.Sub(anchor.received)
		if elapsed < 0 {
			elapsed = 0
		}
		cutoffUS := anchor.arrivalUS + float64(elapsed)/float64(time.Microsecond)
		fired := target.builder.ExpireThrough(cutoffUS)
		if len(fired) == 0 {
			continue
		}
		e.profiler.AddCounter("idle_bursts_closed_total", uint64(len(fired)))
		e.processFiredBursts(target.iid, target.builder, fired)
		if target.builder.ActiveICAOs() == 0 {
			delete(e.burstAnchors, target.iid)
		}
	}
}

func (e *engine) buildHealth() *protocol.Health {
	e.mapMu.RLock()
	activeIIDs := len(e.builders)
	e.mapMu.RUnlock()
	writerHealth := e.writer.HealthSnapshot()
	return &protocol.Health{
		MsgType:                          protocol.MsgHealth,
		UptimeS:                          time.Since(e.start).Seconds(),
		EventsIn:                         e.eventsIn.Load(),
		BurstsFired:                      e.burstsFired.Load(),
		FramesEmitted:                    e.framesEmitted.Load(),
		ActiveIIDs:                       uint8(activeIIDs),
		SnapshotStatusRequestsReceived:   e.snapshotStatusRequestsReceived.Load(),
		SnapshotStatusRequestsCoalesced:  e.snapshotStatusRequestsCoalesced.Load(),
		SnapshotStatusRequestsSuperseded: e.snapshotStatusRequestsSuperseded.Load(),
		SnapshotStatusWorkerStarts:       e.snapshotStatusWorkerStarts.Load(),
		SnapshotStatusResponsesBuilt:     e.snapshotStatusResponsesBuilt.Load(),
		SnapshotStatusLastReqReceived:    e.snapshotStatusLastReqReceived.Load(),
		SnapshotStatusLastReqBuilt:       e.snapshotStatusLastReqBuilt.Load(),
		SnapshotStatusWriterEnqueued:     writerHealth["status_enqueued_total"],
		SnapshotStatusWriterStarted:      writerHealth["status_started_total"],
		SnapshotStatusWriterWritten:      writerHealth["status_written_total"],
		SnapshotStatusWriterSkipped:      writerHealth["status_skipped_total"],
		SnapshotStatusWriterDropped:      writerHealth["status_dropped_total"],
		SnapshotStatusWriterCoalesced:    writerHealth["status_coalesced_total"],
		SnapshotStatusWriterPending:      uint32(writerHealth["status_pending_responses"]),
		SnapshotStatusLastReqEnqueued:    uint32(writerHealth["status_last_req_id_enqueued"]),
		SnapshotStatusLastReqStarted:     uint32(writerHealth["status_last_req_id_started"]),
		SnapshotStatusLastReqWritten:     uint32(writerHealth["status_last_req_id_written"]),
		WriterNormalDepth:                uint32(writerHealth["normal_depth"]),
		WriterLowDepth:                   uint32(writerHealth["low_depth"]),
		WriterNormalOldestAgeMS:          writerHealth["normal_oldest_age_ms"],
		WriterLowOldestAgeMS:             writerHealth["low_oldest_age_ms"],
	}
}

// runHealthTicker emits a Health message every 10s.
func (e *engine) runHealthTicker(stop <-chan struct{}) {
	ticker := time.NewTicker(healthInterval)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			e.writer.SendHealth(e.buildHealth())
		}
	}
}

// runPositionPruneTicker evicts stale ADS-B positions every minute.
func (e *engine) runPositionPruneTicker(stop <-chan struct{}) {
	ticker := time.NewTicker(positionPruneInterval)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			n := e.positions.Prune()
			if n > 0 {
				slog.Debug("radar-core: pruned stale positions", "count", n)
			}
		}
	}
}
