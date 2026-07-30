// radar-core — operational radar estimator for the ADS-B dashboard.
//
// Stage 1: ingest RADAR_EVENT messages, assemble bursts, emit BURST_FIRED.
// Stage 2: maintain per-IID burst records, run rotation model analysis, emit IID_STATE.
// Stage 3: position cache, reference aircraft selection, sync epoch tracking.
// Runs either as a backend-managed subprocess or as an externally managed process.
//
// Usage: radar-core [--socket /path/to/radar-core.sock]
package main

import (
	"encoding/json"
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
	"github.com/caiusseverus/adsb-dashboard/radar-core/fm"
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
	replayFixturePath := flag.String("replay-fixture", "", "Replay fixture JSON path")
	replayBaselinePath := flag.String("replay-baseline", "", "Semantic baseline JSON path")
	replayWriteBaseline := flag.Bool("replay-write-baseline", false, "Write the current replay output to --replay-baseline and exit")
	flag.Parse()

	if strings.TrimSpace(*replayFixturePath) != "" {
		out, err := runReplayFixture(*replayFixturePath)
		if err != nil {
			slog.Error("radar-core: replay failed", "err", err)
			os.Exit(1)
		}
		if *replayWriteBaseline {
			if strings.TrimSpace(*replayBaselinePath) == "" {
				slog.Error("radar-core: --replay-baseline is required with --replay-write-baseline")
				os.Exit(1)
			}
			if err := writeReplayBaseline(*replayBaselinePath, out); err != nil {
				slog.Error("radar-core: baseline write failed", "err", err, "path", *replayBaselinePath)
				os.Exit(1)
			}
			slog.Info("radar-core: replay baseline written", "fixture", *replayFixturePath, "baseline", *replayBaselinePath)
			return
		}
		if strings.TrimSpace(*replayBaselinePath) != "" {
			expected, err := loadSemanticOutput(*replayBaselinePath)
			if err != nil {
				slog.Error("radar-core: baseline load failed", "err", err, "path", *replayBaselinePath)
				os.Exit(1)
			}
			diff := diffSemanticOutputs(expected, out)
			if err := json.NewEncoder(os.Stdout).Encode(diff); err != nil {
				slog.Error("radar-core: replay diff write failed", "err", err)
				os.Exit(1)
			}
			if diff.MismatchedRows > 0 {
				os.Exit(2)
			}
			return
		}
		if err := json.NewEncoder(os.Stdout).Encode(out); err != nil {
			slog.Error("radar-core: replay output write failed", "err", err)
			os.Exit(1)
		}
		return
	}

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

	go engine.runRotationTicker(stop)
	go engine.runBurstExpiryTicker(stop)
	go engine.runHealthTicker(stop)
	go engine.runPositionPruneTicker(stop)
	go engine.runFMWorker(stop)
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
type engine struct {
	mapMu                      sync.RWMutex
	burstMu                    sync.Mutex
	writer                     *output.Writer
	builders                   map[uint8]*burst.Builder     // per IID; mutation guarded by burstMu
	states                     map[uint8]*iid.IIDState      // per IID; thread-safe via IIDState.mu
	accumulators               map[uint8]*frame.Accumulator // per IID; mutation guarded by burstMu
	fmState                    *fm.State
	fmQueue                    chan *protocol.FrameReady
	revisions                  map[uint8]uint32 // monotonic IID_STATE revision counter
	hysteresis                 map[uint8]goHysteresisDiagnostics
	positions                  *iid.PositionCache // global ADS-B position cache (thread-safe)
	exports                    *rcexport.Store
	ingestMetrics              *ingest.RadarEventMetrics
	profiler                   *rcprofile.Collector
	start                      time.Time
	snapshotReqCh              chan string
	snapshotMu                 sync.Mutex
	snapshotState              map[string]*snapshotWaiterState
	snapshotCache              map[string]cachedSnapshot
	syncDeepDiagnosticsEnabled bool
	residualReplayEnabled      bool
	eventHistoryEnabled        bool
	profileMetricsEnabled      bool
	burstAnchors               map[uint8]burstTimeAnchor

	eventsIn      atomic.Uint64
	burstsFired   atomic.Uint64
	framesEmitted atomic.Uint64

	snapshotStatusRequestsReceived   atomic.Uint64
	snapshotStatusRequestsCoalesced  atomic.Uint64
	snapshotStatusRequestsSuperseded atomic.Uint64
	snapshotStatusWorkerStarts       atomic.Uint64
	snapshotStatusResponsesBuilt     atomic.Uint64
	snapshotStatusLastReqReceived    atomic.Uint32
	snapshotStatusLastReqBuilt       atomic.Uint32
}

type burstTimeAnchor struct {
	arrivalUS float64
	received  time.Time
}

func newEngine() *engine {
	writer := output.NewWriter()
	profiler := rcprofile.NewCollector()
	writer.SetMetricsObserver(profiler)
	residualReplayEnabled := envDebugEnabled("RADAR_SYNC_RESIDUAL_REPLAY_ENABLED")
	eventHistoryEnabled := envDebugEnabled("RADAR_SYNC_EVENT_HISTORY_ENABLED")
	var exportStore *rcexport.Store
	if residualReplayEnabled || eventHistoryEnabled {
		exportStore = rcexport.NewStore(4096, 8192, 512, 360.0)
	}
	return &engine{
		writer:                     writer,
		builders:                   make(map[uint8]*burst.Builder),
		states:                     make(map[uint8]*iid.IIDState),
		accumulators:               make(map[uint8]*frame.Accumulator),
		fmState:                    fm.NewState(rcconfig.Get().ReceiverLat, rcconfig.Get().ReceiverLon, rcconfig.Get().HasReceiver),
		fmQueue:                    make(chan *protocol.FrameReady, 256),
		revisions:                  make(map[uint8]uint32),
		hysteresis:                 make(map[uint8]goHysteresisDiagnostics),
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
		OnConnect:        func(conn net.Conn) { e.writer.SetConn(conn) },
		OnDisconnect:     func() { e.writer.SetConn(nil) },
		OnRadarEvent:     e.onRadarEvent,
		OnPositionUpdate: e.onPositionUpdate,
		OnConfigUpdate:   e.onConfigUpdate,
		OnSnapshotReq:    e.onSnapshotReq,
		OnResetIID:       e.onResetIID,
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

	tMapWait := time.Now()
	e.mapMu.Lock()
	e.profiler.Observe("shared_map_lock_wait", time.Since(tMapWait))
	b, ok := e.builders[msg.IID]
	if !ok {
		b = burst.NewBuilderWithDiagnostics(msg.IID, e.syncDeepDiagnosticsEnabled || e.exports != nil)
		e.builders[msg.IID] = b
	}
	s, ok := e.states[msg.IID]
	if !ok {
		s = iid.NewIIDState(msg.IID)
		e.states[msg.IID] = s
	}
	acc, ok := e.accumulators[msg.IID]
	if !ok {
		acc = frame.New(msg.IID, e.writer, e.positions)
		acc.SetFrameReadyOutputEnabled(rcconfig.Get().FrameReadyOutputEnabled)
		acc.ObserveStage = e.profiler.Observe
		acc.OnFrameEmitted = func(frameMsg *protocol.FrameReady) {
			e.framesEmitted.Add(1)
			e.recordSweepFrame(frameMsg)
			select {
			case e.fmQueue <- frameMsg:
			default:
				slog.Warn("radar-core: FM queue full; dropping frame", "iid", frameMsg.IID, "frame", frameMsg.FrameIndex)
			}
		}
		e.accumulators[msg.IID] = acc
	}
	e.mapMu.Unlock()

	var sigPtr *float64
	if msg.SignalDBFS != nil {
		v := float64(*msg.SignalDBFS)
		sigPtr = &v
	}

	tGrouping := time.Now()
	fired := b.OnEvent(msg.ArrivalUS, msg.ICAO, sigPtr, rcconfig.Get().BurstGapUS)
	e.burstAnchors[msg.IID] = burstTimeAnchor{arrivalUS: msg.ArrivalUS, received: received}
	e.profiler.Observe("burst_grouping", time.Since(tGrouping))
	if len(fired) == 0 {
		e.profiler.AddCounter("events_without_burst_close_total", 1)
		return
	}
	e.profiler.AddCounter("events_with_burst_close_total", 1)
	e.processFiredBursts(s, b, acc, fired)
}

func (e *engine) processFiredBursts(
	s *iid.IIDState,
	b *burst.Builder,
	acc *frame.Accumulator,
	fired []burst.FiredBurst,
) {
	e.profiler.AddCounter("bursts_closed_total", uint64(len(fired)))
	e.profiler.AddBurstFiredIID(s.IID, uint64(len(fired)))
	for i := range fired {
		f := &fired[i]
		tBurst := time.Now()
		tAddBurst := time.Now()
		activeAircraft := b.ActiveICAOs()
		s.AddBurst(f.ICAO, f.CentroidUS, f.NReplies, activeAircraft)
		e.profiler.Observe("add_burst", time.Since(tAddBurst))
		ctx := e.buildBurstContext(s, f, activeAircraft)

		tDF11 := time.Now()
		e.maybeObserveDF11Verification(s, f, &ctx)
		e.profiler.Observe("df11_verification", time.Since(tDF11))

		// Stage 3: advance sync epoch when reference ICAO fires.
		tSync := time.Now()
		e.maybeUpdateSync(s, f, &ctx, acc)
		e.profiler.Observe("sync_update", time.Since(tSync))
		tResidual := time.Now()
		e.maybeObserveRefinementResidual(s, f, &ctx)
		e.profiler.Observe("refinement_residual", time.Since(tResidual))

		// Stage 4: feed the frame accumulator.
		tFrame := time.Now()
		acc.OnBurstContext(
			f.ICAO,
			f.CentroidUS,
			f.NReplies,
			f.SignalDBFS,
			s.FrameStateSnapshot(f.ICAO),
			ctx.position,
		)
		e.profiler.Observe("frame_accumulator", time.Since(tFrame))
		tExport := time.Now()
		e.recordObservationExports(f, &ctx)
		e.profiler.Observe("observation_export", time.Since(tExport))
		tEmit := time.Now()
		e.emitBurstFired(f, &ctx)
		e.profiler.Observe("burst_emission", time.Since(tEmit))

		e.profiler.Observe("burst_processing", time.Since(tBurst))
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
	if ctx.receiverPresent && position.Present {
		ctx.bearingPresent = true
		ctx.bearingDeg = bearingDeg(
			ctx.receiverLat,
			ctx.receiverLon,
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

	phaseOffsetDeg := 0.0
	if ctx.bearingPresent {
		phaseOffsetDeg = ctx.bearingDeg
	}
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
	e.emitIIDState(s.IID, s, uint16(minInt(s.BurstRecordCount(), 65535)))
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

func (e *engine) recordSweepFrame(frameMsg *protocol.FrameReady) {
	if e.exports == nil {
		return
	}
	obs := make([]rcexport.SweepFrameObservation, 0, len(frameMsg.Observations))
	for _, entry := range frameMsg.Observations {
		obs = append(obs, rcexport.SweepFrameObservation{
			ICAO:             entry.ICAO,
			Lat:              entry.Lat,
			Lon:              entry.Lon,
			ArrivalUS:        entry.ArrivalUS,
			NReplies:         entry.NReplies,
			PosAgeS:          entry.PosAgeS,
			Interpolated:     entry.Interpolated,
			PositionSourceTS: entry.PositionSourceTS,
		})
	}
	e.exports.RecordSweepFrame(rcexport.SweepFrame{
		IID:                 frameMsg.IID,
		FrameIndex:          frameMsg.FrameIndex,
		PeriodS:             frameMsg.PeriodS,
		RefICAO:             frameMsg.RefICAO,
		RefLat:              frameMsg.RefLat,
		RefLon:              frameMsg.RefLon,
		RefArrivalUS:        frameMsg.RefArrivalUS,
		RefPosAgeS:          frameMsg.RefPosAgeS,
		RefInterpolated:     frameMsg.RefInterpolated,
		RefPositionSourceTS: frameMsg.RefPositionSourceTS,
		Quality:             frameMsg.Quality,
		ExportedAt:          rcclock.UnixSeconds(),
		Observations:        obs,
	})
}

func (e *engine) onPositionUpdate(msg *protocol.PositionUpdate) {
	e.positions.Update(msg.ICAO, msg.Lat, msg.Lon, msg.AltFt, msg.TS)
}

func (e *engine) onConfigUpdate(msg *protocol.ConfigUpdate) {
	e.burstMu.Lock()
	defer e.burstMu.Unlock()
	if strings.HasPrefix(msg.Key, "IID_BASE_PERIOD_S:") {
		rawIID := strings.TrimPrefix(msg.Key, "IID_BASE_PERIOD_S:")
		parsed, err := strconv.Atoi(rawIID)
		if err != nil || parsed < 0 || parsed > 255 {
			slog.Warn("radar-core: invalid IID base period key", "key", msg.Key)
			return
		}
		period, ok := numericConfigValue(msg.Value)
		if !ok {
			slog.Warn("radar-core: invalid IID base period value", "key", msg.Key)
			return
		}
		iidNum := uint8(parsed)
		e.mapMu.Lock()
		s, ok := e.states[iidNum]
		if !ok {
			s = iid.NewIIDState(iidNum)
			e.states[iidNum] = s
		}
		e.mapMu.Unlock()
		if s.SetBasePeriod(period) {
			e.fmState.Reset(iidNum)
		}
		e.emitIIDState(iidNum, s, 0)
		slog.Info("radar-core: IID DF base period updated", "iid", iidNum, "base_period_s", period)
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
	if msg.Key == "FRAME_READY_OUTPUT_ENABLED" {
		e.mapMu.RLock()
		for _, accumulator := range e.accumulators {
			accumulator.SetFrameReadyOutputEnabled(cfg.FrameReadyOutputEnabled)
		}
		e.mapMu.RUnlock()
	}
	if cfg.HasReceiver {
		e.fmState.SetReceiver(cfg.ReceiverLat, cfg.ReceiverLon)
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

	payload, generatedAt, cacheHit := e.snapshotPayloadForScope(scope)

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

	mode, _ := responsePayload["snapshot_mode"].(string)
	e.writer.SendSnapshotResponses(scope, mode, responsePayload, waiters)
}

func (e *engine) snapshotPayloadForScope(scope string) (map[string]interface{}, time.Time, bool) {
	if cacheMaxAge := snapshotCacheMaxAge(scope); cacheMaxAge > 0 {
		e.snapshotMu.Lock()
		cached, ok := e.snapshotCache[scope]
		e.snapshotMu.Unlock()
		if ok && time.Since(cached.generatedAt) <= cacheMaxAge {
			e.profiler.AddCounter("snapshot_cache_hits_total", 1)
			return cached.payload, cached.generatedAt, true
		}
	}

	payload := e.buildSnapshotPayload(scope)
	generatedAt := snapshotGeneratedAt(payload)
	if generatedAt.IsZero() {
		generatedAt = time.Now()
	}
	e.snapshotMu.Lock()
	e.snapshotCache[scope] = cachedSnapshot{payload: payload, generatedAt: generatedAt}
	e.snapshotMu.Unlock()
	return payload, generatedAt, false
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

	iidsPayload := map[string]interface{}{}
	e.mapMu.RLock()
	states := make(map[uint8]*iid.IIDState, len(e.states))
	for iidNum, s := range e.states {
		states[iidNum] = s
	}
	accumulators := make(map[uint8]*frame.Accumulator, len(e.accumulators))
	for iidNum, acc := range e.accumulators {
		accumulators[iidNum] = acc
	}
	e.mapMu.RUnlock()

	for iidNum, s := range states {
		key := strconv.Itoa(int(iidNum))
		snap := s.DebugStateSnapshotForStatus()
		iidPayload := map[string]interface{}{
			"status":             snap.Status,
			"has_period":         snap.HasPeriod,
			"period_s":           nil,
			"has_reference_icao": snap.HasRefICAO,
			"reference_icao":     nil,
			"sync_state_present": snap.SyncPresent,
			"sync_quality":       snap.SyncQuality,
			"sync_state_usable":  snap.SyncUsable,
			"sync_period_s":      nil,
			"retained_state": map[string]interface{}{
				"active_aircraft_estimate":           snap.ActiveAircraftEstimate,
				"burst_records_total":                snap.BurstRecordsTotal,
				"burst_records_dynamic_cap":          snap.BurstRecordsDynamicCap,
				"burst_records_cap_hit":              snap.BurstRecordsCapHit,
				"burst_records_cap_hits_total":       snap.BurstRecordsCapHitsTotal,
				"burst_records_retained_span_s":      snap.BurstRecordsRetainedSpanS,
				"burst_records_icaos":                snap.BurstRecordsICAOs,
				"burst_records_per_icao_min":         snap.BurstRecordsPerICAOMin,
				"burst_records_per_icao_median":      snap.BurstRecordsPerICAOMedian,
				"burst_records_per_icao_max":         snap.BurstRecordsPerICAOMax,
				"reference_eligible_aircraft_count":  snap.ReferenceEligibleAircraft,
				"dominant_family_aircraft_count":     snap.DominantFamilyAircraft,
				"reference_selection_sparse_history": snap.ReferenceSelectionSparseHistory,
			},
		}
		if snap.HasPeriod {
			iidPayload["period_s"] = snap.PeriodS
		}
		if snap.HasRefICAO {
			iidPayload["reference_icao"] = snap.RefICAO
		}
		if snap.SyncPresent {
			iidPayload["sync_period_s"] = snap.SyncPeriodS
		}
		if acc, ok := accumulators[iidNum]; ok {
			accDiag := acc.Diagnostics()
			iidPayload["frame_accumulator"] = map[string]interface{}{
				"completed_frames":                accDiag.FrameIndex,
				"open_frame":                      accDiag.OpenFrame,
				"open_frame_ref_icao":             accDiag.OpenFrameRefICAO,
				"open_frame_n_aircraft":           accDiag.OpenFrameNAircraft,
				"open_frame_n_obs":                accDiag.OpenFrameNObs,
				"last_frame_start_us":             accDiag.LastFrameStartUS,
				"last_gate_reason":                accDiag.LastGateReason,
				"last_gate_icao":                  accDiag.LastGateICAO,
				"gate_counts":                     accDiag.GateCounts,
				"centroid_history_icao_count":     accDiag.CentroidHistoryICAOCount,
				"centroid_history_total":          accDiag.CentroidHistoryTotal,
				"centroid_history_max_per_icao":   accDiag.CentroidHistoryMaxPerICAO,
				"centroid_history_cap_per_icao":   accDiag.CentroidHistoryCapPerICAO,
				"centroid_history_cap_hit":        accDiag.CentroidHistoryCapHit,
				"centroid_history_cap_hits_total": accDiag.CentroidHistoryCapHitsTotal,
			}
		}
		iidsPayload[key] = iidPayload
	}
	payload["iids"] = iidsPayload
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

	iidsPayload := map[string]interface{}{}
	stableIIDs := map[string]rcexport.IIDSnapshot{}
	e.mapMu.RLock()
	states := make(map[uint8]*iid.IIDState, len(e.states))
	for iidNum, s := range e.states {
		states[iidNum] = s
	}
	accumulators := make(map[uint8]*frame.Accumulator, len(e.accumulators))
	for iidNum, acc := range e.accumulators {
		accumulators[iidNum] = acc
	}
	e.mapMu.RUnlock()

	for iidNum, s := range states {
		if targetIID != nil && iidNum != *targetIID {
			continue
		}
		key := strconv.Itoa(int(iidNum))
		snap := s.DebugStateSnapshot()
		_, goHysteresisGateReady, goHysteresisGateReason := deriveGoPrimitiveReadinessFromSnapshot(&snap, snap.SyncPresent, snap.SyncHoldover)
		goHysteresis := e.currentGoHysteresisDiagnostics(iidNum, goHysteresisGateReady, goHysteresisGateReason)
		goReadiness := deriveGoReadinessFieldsFromSnapshot(&snap, snap.SyncPresent, snap.SyncHoldover, goHysteresis)
		var goHoldoverEnteredTS interface{}
		if snap.HoldoverEnteredUnix > 0 {
			goHoldoverEnteredTS = snap.HoldoverEnteredUnix
		}
		var goHoldoverAgeS interface{}
		if snap.SyncHoldover && snap.HoldoverAgeS >= 0 && snap.HoldoverEnteredUnix > 0 {
			goHoldoverAgeS = snap.HoldoverAgeS
		}
		var goReacquireRefPosAgeS interface{}
		if snap.ReacquireRefPositionPresent {
			goReacquireRefPosAgeS = snap.ReacquireRefPosAgeS
		}
		var goReacquireRefPosAgeLimitS interface{}
		if snap.ReacquireRefPosAgeLimitS > 0 {
			goReacquireRefPosAgeLimitS = snap.ReacquireRefPosAgeLimitS
		}
		iidPayload := map[string]interface{}{
			"status":                                            snap.Status,
			"has_period":                                        snap.HasPeriod,
			"period_s":                                          nil,
			"has_reference_icao":                                snap.HasRefICAO,
			"reference_icao":                                    nil,
			"sync_state_present":                                snap.SyncPresent,
			"sync_quality":                                      snap.SyncQuality,
			"sync_state_usable":                                 snap.SyncUsable,
			"sync_period_s":                                     nil,
			"sync_phase_epoch_us":                               nil,
			"sync_phase_offset_deg":                             nil,
			"sync_jitter_deg":                                   nil,
			"sync_residual_ema_deg":                             nil,
			"sync_last_residual_deg":                            nil,
			"sync_holdover":                                     snap.SyncHoldover,
			"sync_n_frames":                                     snap.SyncNSyncFrames,
			"sync_n_rejected_frames":                            snap.SyncNRejectedFrames,
			"sync_last_updated":                                 nil,
			"period_source":                                     snap.PeriodSource,
			"base_period_s":                                     nil,
			"period_delta_s":                                    snap.PeriodDeltaS,
			"effective_period_s":                                nil,
			"refined_state":                                     snap.RefinedState,
			"refined_state_reason":                              snap.RefinedStateReason,
			"candidate_delta_s":                                 snap.CandidateDeltaS,
			"candidate_effective_period_s":                      snap.CandidateEffectivePeriodS,
			"locked_delta_s":                                    snap.LockedDeltaS,
			"locked_effective_period_s":                         snap.LockedEffectivePeriodS,
			"drift_delta_s":                                     snap.DriftDeltaS,
			"operational_effective_period_s":                    snap.OperationalEffectivePeriodS,
			"operational_period_source":                         snap.OperationalPeriodSource,
			"candidate_delta_drives_operational_period":         snap.CandidateDeltaDrivesOperationalPeriod,
			"refined_degraded_reason":                           snap.RefinedDegradedReason,
			"refined_lock_acquired":                             snap.RefinedLockAcquired,
			"refined_lock_lost":                                 snap.RefinedLockLost,
			"refined_lock_reason":                               snap.RefinedLockReason,
			"refined_lock_lost_reason":                          snap.RefinedLockLostReason,
			"refined_lock_df11_score_delta":                     snap.RefinedLockDF11ScoreDelta,
			"refined_lock_df11_sample_count":                    snap.RefinedLockDF11SampleCount,
			"refined_lock_candidate_delta_s":                    snap.RefinedLockCandidateDeltaS,
			"refined_lock_locked_delta_s":                       snap.RefinedLockLockedDeltaS,
			"refined_lock_candidate_locked_delta_diff_s":        snap.RefinedLockCandidateLockedDeltaDiffS,
			"refined_lock_demote_to_base":                       snap.RefinedLockDemoteToBase,
			"candidate_internal_gate_pass":                      snap.CandidateInternalGatePass,
			"candidate_internal_gate_first_failed":              snap.CandidateInternalGateFirstFailed,
			"candidate_lock_eligible":                           snap.CandidateLockEligible,
			"candidate_observing_reason":                        snap.CandidateObservingReason,
			"candidate_verify_entry_reason":                     snap.CandidateVerifyEntryReason,
			"candidate_observing_age_s":                         snap.CandidateObservingAgeS,
			"candidate_verify_age_s":                            snap.CandidateVerifyAgeS,
			"candidate_reset_rebase_invalidated":                snap.CandidateResetRebaseInvalidated,
			"candidate_strict_gate_pass":                        snap.CandidateStrictGatePass,
			"candidate_refinement_gate_pass":                    snap.CandidateRefinementGatePass,
			"candidate_df11_gate_pass":                          snap.CandidateDF11GatePass,
			"refinement_status_raw":                             snap.RefinementStatusRaw,
			"refinement_status_display":                         snap.RefinementStatusDisplay,
			"refinement_fit_status":                             snap.RefinementFitStatus,
			"refinement_lock_eligible":                          snap.RefinementLockEligible,
			"refinement_lock_block_reason":                      snap.RefinementLockBlockReason,
			"refinement_gate_pass":                              snap.RefinementGatePass,
			"refinement_gate_first_failed":                      snap.RefinementGateFirstFailed,
			"refinement_reset_rebase_active":                    snap.RefinementResetRebaseActive,
			"refinement_out_of_bounds_active":                   snap.RefinementOutOfBoundsActive,
			"refinement_slope_gate_pass":                        snap.RefinementSlopeGatePass,
			"refinement_candidate_stability_pass":               snap.RefinementCandidateStabilityPass,
			"residual_slope_deg_per_s":                          snap.ResidualSlopeDegPerS,
			"slope_ema_deg_per_s":                               snap.ResidualSlopeEMADegPerS,
			"slope_std_deg_per_s":                               snap.ResidualSlopeStdDegPerS,
			"proposed_delta_s":                                  snap.ProposedDeltaS,
			"applied_delta_s":                                   snap.AppliedDeltaS,
			"last_slew_limited":                                 snap.LastSlewLimited,
			"last_hard_bound":                                   snap.LastHardBound,
			"hard_bound_reason":                                 snap.HardBoundReason,
			"hard_bound_limit_s":                                snap.HardBoundLimitS,
			"hard_bound_limit_ppm":                              snap.HardBoundLimitPPM,
			"last_rejected_delta_s":                             snap.LastRejectedDeltaS,
			"last_rejected_delta_ppm":                           snap.LastRejectedDeltaPPM,
			"last_rejected_delta_reason":                        snap.LastRejectedDeltaReason,
			"last_rejected_delta_epoch_id":                      snap.LastRejectedDeltaEpochID,
			"requested_delta_s":                                 snap.RequestedDeltaS,
			"requested_delta_ppm":                               snap.RequestedDeltaPPM,
			"current_delta_s":                                   snap.CurrentDeltaS,
			"current_delta_ppm":                                 snap.CurrentDeltaPPM,
			"delta_to_base_s":                                   snap.DeltaToBaseS,
			"delta_to_base_ppm":                                 snap.DeltaToBasePPM,
			"df_base_period_s":                                  snap.DFBasePeriodS,
			"period_disagreement_s":                             snap.PeriodDisagreementS,
			"period_disagreement_ppm":                           snap.PeriodDisagreementPPM,
			"period_refinement_status":                          snap.PeriodRefinementStatus,
			"period_agrees_with_df":                             snap.PeriodAgreesWithDF,
			"period_reject_reason":                              snap.PeriodRejectReason,
			"compact_period_agrees_with_df":                     snap.CompactPeriodAgreesWithDF,
			"compact_period_diagnostic_reason":                  snap.CompactPeriodDiagnosticReason,
			"compact_period_disagreement_s":                     snap.CompactPeriodDisagreementS,
			"compact_period_disagreement_ppm":                   snap.CompactPeriodDisagreementPPM,
			"holdover_reason":                                   snap.HoldoverReason,
			"go_holdover_active":                                snap.SyncHoldover,
			"go_holdover_reason":                                snap.HoldoverReason,
			"go_holdover_entered_ts":                            goHoldoverEnteredTS,
			"go_holdover_age_s":                                 goHoldoverAgeS,
			"holdover_quality_gate_failed":                      snap.HoldoverQualityGateFailed,
			"holdover_missing_df_base_period":                   snap.HoldoverMissingDFBasePeriod,
			"holdover_hard_residual_reject":                     snap.HoldoverHardResidualReject,
			"holdover_no_reference":                             snap.HoldoverNoReference,
			"holdover_stale_reference_position":                 snap.HoldoverStaleReferencePosition,
			"holdover_period_disagreement":                      snap.HoldoverPeriodDisagreement,
			"holdover_insufficient_aircraft":                    snap.HoldoverInsufficientAircraft,
			"holdover_no_dominant_family":                       snap.HoldoverNoDominantFamily,
			"holdover_sync_state_missing":                       snap.HoldoverSyncStateMissing,
			"update_epoch_attempts":                             snap.UpdateEpochAttempts,
			"update_epoch_accepts":                              snap.UpdateEpochAccepts,
			"update_epoch_rejects":                              snap.UpdateEpochRejects,
			"last_update_epoch_reject_reason":                   snap.LastUpdateEpochRejectReason,
			"last_update_epoch_n_aircraft":                      snap.LastUpdateEpochNAircraft,
			"last_update_epoch_ref_pos_age_s":                   snap.LastUpdateEpochRefPosAgeS,
			"last_update_epoch_ref_icao":                        snap.LastUpdateEpochRefICAO,
			"last_update_epoch_residual_deg":                    snap.LastUpdateEpochResidualDeg,
			"last_update_epoch_raw_residual_deg":                snap.LastUpdateEpochRawResidualDeg,
			"last_update_epoch_wrapped_residual_deg":            snap.LastUpdateEpochWrappedResidualDeg,
			"last_update_epoch_predicted_deg":                   snap.LastUpdateEpochPredictedDeg,
			"last_update_epoch_predicted_wrapped_deg":           snap.LastUpdateEpochPredictedWrappedDeg,
			"last_update_epoch_observed_deg":                    snap.LastUpdateEpochObservedDeg,
			"last_update_epoch_outcome":                         snap.LastUpdateEpochOutcome,
			"last_update_epoch_candidate_epoch_age_s":           snap.LastUpdateEpochCandidateEpochAgeS,
			"phase_offset_candidate_raw_deg":                    snap.LastUpdateEpochPhaseOffsetCandidateRawDeg,
			"phase_offset_candidate_wrapped_deg":                snap.LastUpdateEpochPhaseOffsetCandidateWrappedDeg,
			"phase_offset_blended_deg":                          snap.LastUpdateEpochPhaseOffsetBlendedDeg,
			"phase_offset_blend_delta_deg":                      snap.LastUpdateEpochPhaseOffsetBlendDeltaDeg,
			"phase_offset_delta_before_blend_deg":               snap.LastUpdateEpochPhaseOffsetDeltaBeforeBlendDeg,
			"phase_offset_delta_after_blend_deg":                snap.LastUpdateEpochPhaseOffsetDeltaAfterBlendDeg,
			"phase_offset_previous_deg":                         snap.LastUpdateEpochPreviousPhaseOffsetDeg,
			"phase_offset_previous_fit_epoch_deg":               snap.LastUpdateEpochPreviousFitEpochPhaseOffsetDeg,
			"last_update_epoch_ref_bearing_deg":                 snap.LastUpdateEpochRefBearingDeg,
			"last_update_epoch_ref_range_nm":                    snap.LastUpdateEpochRefRangeNM,
			"hard_reject_transition_consecutive_before":         snap.HardRejectTransitionConsecutiveBefore,
			"hard_reject_transition_consecutive_after":          snap.HardRejectTransitionConsecutiveAfter,
			"hard_reject_entered_holdover_bool":                 snap.HardRejectEnteredHoldover,
			"hard_reject_gate_reason":                           snap.HardRejectGateReason,
			"consecutive_hard_residual_rejects":                 snap.ConsecutiveHardResidualRejects,
			"consecutive_hard_bound_rejects":                    snap.ConsecutiveHardBoundRejects,
			"last_accepted_epoch_age_s":                         snap.LastAcceptedEpochAgeS,
			"sync_epoch_age_s":                                  snap.SyncEpochAgeS,
			"current_phase_epoch_us":                            snap.CurrentPhaseEpochUS,
			"candidate_epoch_us":                                snap.CandidateEpochUS,
			"sync_reacquired_provisional":                       snap.ReacquiredProvisional,
			"last_update_epoch_raw_candidate_aircraft_count":    snap.LastUpdateEpochRawCandidateAircraftCount,
			"last_update_epoch_positioned_aircraft_count":       snap.LastUpdateEpochPositionedAircraftCount,
			"last_update_epoch_dominant_aircraft_count":         snap.LastUpdateEpochDominantAircraftCount,
			"last_update_epoch_frame_observation_count":         snap.LastUpdateEpochFrameObservationCount,
			"last_update_epoch_input_reference_icao":            snap.LastUpdateEpochInputReferenceICAO,
			"last_update_epoch_input_reference_burst_us":        snap.LastUpdateEpochInputReferenceBurstUS,
			"last_update_epoch_input_reference_pos_age_s":       snap.LastUpdateEpochInputReferencePosAgeS,
			"last_update_epoch_excluded_missing_position":       snap.LastUpdateEpochExcludedMissingPosition,
			"last_update_epoch_excluded_stale_position":         snap.LastUpdateEpochExcludedStalePosition,
			"last_update_epoch_excluded_not_dominant":           snap.LastUpdateEpochExcludedNotDominant,
			"last_update_epoch_excluded_outside_window":         snap.LastUpdateEpochExcludedOutsideWindow,
			"update_epoch_reject_quality_gate":                  snap.UpdateEpochRejectQualityGate,
			"update_epoch_reject_missing_base":                  snap.UpdateEpochRejectMissingBase,
			"update_epoch_reject_hard_residual":                 snap.UpdateEpochRejectHardResidual,
			"update_epoch_reject_no_reference":                  snap.UpdateEpochRejectNoReference,
			"update_epoch_reject_stale_ref_pos":                 snap.UpdateEpochRejectStaleRefPos,
			"update_epoch_reject_insufficient_aircraft":         snap.UpdateEpochRejectInsufficientAC,
			"update_epoch_last_strict_gate_pass":                snap.UpdateEpochLastStrictGatePass,
			"period_refinement_plotted_count":                   snap.RefinementPlottedCount,
			"period_refinement_eligible_count":                  snap.RefinementEligibleCount,
			"period_refinement_rejected_count":                  snap.RefinementRejectedCount,
			"sync_reference_update_count":                       snap.RefinementReferenceUpdates,
			"refinement_plotted_count":                          snap.RefinementPlottedCount,
			"refinement_eligible_count":                         snap.RefinementEligibleCount,
			"refinement_rejected_count":                         snap.RefinementRejectedCount,
			"refinement_reference_updates":                      snap.RefinementReferenceUpdates,
			"refinement_last_reject_reason":                     snap.RefinementLastRejectReason,
			"refinement_last_observation_age_s":                 snap.RefinementLastObservationAgeS,
			"refinement_history_len":                            snap.RefinementHistoryLen,
			"fit_observation_count":                             snap.FitObservationCount,
			"fit_span_s":                                        snap.FitSpanS,
			"fit_icao_count":                                    snap.FitICAOCount,
			"fit_observations_per_icao_min":                     snap.FitObservationsPerICAOMin,
			"fit_observations_per_icao_median":                  snap.FitObservationsPerICAOMedian,
			"fit_observations_per_icao_max":                     snap.FitObservationsPerICAOMax,
			"fit_retention_window_s":                            snap.FitRetentionWindowS,
			"fit_global_cap_hit":                                snap.FitGlobalCapHit,
			"fit_last_eviction_reason":                          snap.FitLastEvictionReason,
			"fit_inlier_ratio":                                  snap.FitInlierRatio,
			"suspicious_icao_count":                             snap.SuspiciousICAOCount,
			"suspicious_icao_last_reason":                       snap.SuspiciousICAOLastReason,
			"fit_epoch_id":                                      snap.FitEpochID,
			"fit_epoch_started_ts":                              snap.FitEpochStartedUnix,
			"fit_epoch_reset_reason":                            snap.FitEpochResetReason,
			"fit_epoch_observation_count":                       snap.FitEpochObservationCount,
			"fit_epoch_span_s":                                  snap.FitEpochSpanS,
			"fit_dropped_on_epoch_reset":                        snap.FitDroppedOnEpochReset,
			"fit_segment_count":                                 snap.FitSegmentCount,
			"fit_epoch_reset_count_by_reason":                   snap.FitEpochResetCountByReason,
			"last_fit_epoch_reset_age_s":                        snap.LastFitEpochResetAgeS,
			"fit_observations_added_since_reset":                snap.FitObservationsAddedSinceReset,
			"fit_observations_rejected_since_reset":             snap.FitObservationsRejectedSinceReset,
			"last_fit_observation_reject_reason":                snap.LastFitObservationRejectReason,
			"phase_offset_discontinuity_old_deg":                snap.PhaseOffsetDiscontinuityOldDeg,
			"phase_offset_discontinuity_new_deg":                snap.PhaseOffsetDiscontinuityNewDeg,
			"phase_offset_discontinuity_delta_deg":              snap.PhaseOffsetDiscontinuityDeltaDeg,
			"phase_offset_discontinuity_threshold_deg":          snap.PhaseOffsetDiscontinuityThresholdDeg,
			"phase_offset_discontinuity_fit_epoch_id":           snap.PhaseOffsetDiscontinuityFitEpochID,
			"phase_offset_discontinuity_current_phase_epoch_us": snap.PhaseOffsetDiscontinuityCurrentEpochUS,
			"phase_offset_discontinuity_candidate_epoch_us":     snap.PhaseOffsetDiscontinuityCandidateEpochUS,
			"phase_offset_discontinuity_previous_ref_icao":      snap.PhaseOffsetDiscontinuityPreviousRefICAO,
			"phase_offset_discontinuity_current_ref_icao":       snap.PhaseOffsetDiscontinuityCurrentRefICAO,
			"phase_offset_discontinuity_reference_changed":      snap.PhaseOffsetDiscontinuityReferenceChanged,
			"phase_offset_discontinuity_basis_note":             snap.PhaseOffsetDiscontinuityBasisNote,
			"weak_fit_discontinuity_ignored_count":              snap.WeakFitDiscontinuityIgnoredCount,
			"last_weak_fit_discontinuity_delta_deg":             snap.LastWeakFitDiscontinuityDeltaDeg,
			"last_weak_fit_discontinuity_old_deg":               snap.LastWeakFitDiscontinuityOldDeg,
			"last_weak_fit_discontinuity_new_deg":               snap.LastWeakFitDiscontinuityNewDeg,
			"last_weak_fit_discontinuity_fit_obs":               snap.LastWeakFitDiscontinuityFitObs,
			"last_weak_fit_discontinuity_fit_icaos":             snap.LastWeakFitDiscontinuityFitICAOs,
			"go_sync_unusable_reason":                           snap.GoSyncUnusableReason,
			"go_sync_usable_quality_ok":                         snap.GoSyncUsableQualityOK,
			"go_sync_usable_quality_value":                      snap.GoSyncUsableQualityValue,
			"go_sync_usable_holdover_ok":                        snap.GoSyncUsableHoldoverOK,
			"go_sync_usable_period_agrees":                      snap.GoSyncUsablePeriodAgrees,
			"go_sync_usable_period_reject_reason":               snap.GoSyncUsablePeriodRejectReason,
			"go_sync_usable_strict_gate_pass":                   snap.GoSyncUsableStrictGatePass,
			"go_reacquire_exit_decision":                        snap.ReacquireExitDecision,
			"go_reacquire_exit_decision_reason":                 snap.ReacquireExitDecisionReason,
			"go_reacquire_first_failed_gate":                    snap.ReacquireFirstFailedGate,
			"go_reacquire_hidden_gate_name":                     snap.ReacquireHiddenGateName,
			"go_reacquire_temporal_pending":                     snap.ReacquireTemporalPending,
			"go_reacquire_valid_ref_icao":                       snap.ReacquireValidRefICAO,
			"go_reacquire_ref_position_present":                 snap.ReacquireRefPositionPresent,
			"go_reacquire_ref_pos_age_s":                        goReacquireRefPosAgeS,
			"go_reacquire_ref_pos_age_limit_s":                  goReacquireRefPosAgeLimitS,
			"go_reacquire_ref_pos_fresh":                        snap.ReacquireRefPosFresh,
			"go_reacquire_n_aircraft":                           snap.ReacquireNAircraft,
			"go_reacquire_min_aircraft":                         snap.ReacquireMinAircraft,
			"go_reacquire_aircraft_count_ok":                    snap.ReacquireAircraftCountOK,
			"go_reacquire_support_obs_count":                    snap.ReacquireSupportObservationCount,
			"go_reacquire_support_icao_count":                   snap.ReacquireSupportICAOCount,
			"go_reacquire_fit_support_ok":                       snap.ReacquireFitSupportOK,
			"go_reacquire_hard_reject_streak":                   snap.ReacquireHardRejectStreak,
			"go_reacquire_min_hard_reject_streak":               snap.ReacquireMinHardRejectStreak,
			"go_reacquire_hard_reject_condition_ok":             snap.ReacquireHardRejectConditionOK,
			"go_operational_ready_streak":                       goHysteresis.ReadyStreak,
			"go_operational_promotion_threshold":                goHysteresis.PromotionThreshold,
			"go_operational_hysteresis_decision":                goHysteresis.Decision,
			"go_operational_hysteresis_reason":                  goHysteresis.Reason,
			"go_operational_hysteresis_blocking":                goHysteresis.Blocking,
			"go_operational_hysteresis_required_consecutive":    goHysteresis.RequiredConsec,
			"go_operational_hysteresis_current_consecutive":     goHysteresis.CurrentConsec,
			"go_operational_hysteresis_gate_ready":              goHysteresis.GateReady,
			"go_operational_hysteresis_gate_reason":             goHysteresis.GateReason,
			"go_readiness_state":                                goReadiness.State,
			"go_readiness_reason":                               goReadiness.Reason,
			"go_readiness_blocking_gate":                        goReadiness.BlockingGate,
			"go_readiness_source_version":                       goReadinessSourceVersion,
			"go_df11_verification_state":                        snap.GoDF11VerificationState,
			"go_df11_verification_reason":                       snap.GoDF11VerificationReason,
			"go_df11_verification_confidence":                   snap.GoDF11VerificationConfidence,
			"go_df11_verification_sample_count":                 snap.GoDF11VerificationSampleCount,
			"go_df11_verification_window_s":                     snap.GoDF11VerificationWindowS,
			"go_df11_verification_base_alignment_score":         snap.GoDF11VerificationBaseAlignmentScore,
			"go_df11_verification_candidate_alignment_score":    snap.GoDF11VerificationCandidateAlignmentScore,
			"go_df11_verification_score_delta":                  snap.GoDF11VerificationScoreDelta,
			"go_df11_alignment_delta":                           snap.GoDF11VerificationAlignmentDelta,
			"go_df11_base_on_time_count":                        snap.GoDF11VerificationBaseOnTimeCount,
			"go_df11_candidate_on_time_count":                   snap.GoDF11VerificationCandidateOnTimeCount,
			"go_df11_base_residual_spread_deg":                  snap.GoDF11VerificationBaseResidualSpreadDeg,
			"go_df11_candidate_residual_spread_deg":             snap.GoDF11VerificationCandidateResidualSpreadDeg,
			"go_df11_verification_candidate_better_than_base":   snap.GoDF11VerificationCandidateBetterThanBase,
			"status_at_quality_eval":                            snap.GoDiagnosticStatusAtQualityEval,
			"exported_rotation_status":                          snap.GoDiagnosticExportedRotationStatus,
			"has_base_period_at_quality_eval":                   snap.GoDiagnosticHasBasePeriodAtQualityEval,
			"quality_formula_path":                              snap.GoDiagnosticQualityFormulaPath,
			"quality_status_mismatch":                           snap.GoDiagnosticQualityStatusMismatch,
			"quality_expected_from_exported_status":             snap.GoDiagnosticQualityExpectedFromExportedStatus,
			"go_diagnostic_sync_quality":                        snap.GoDiagnosticSyncQuality,
			"quality_eval_seq":                                  snap.GoDiagnosticQualityEvalSeq,
			"quality_eval_age_s":                                snap.GoDiagnosticQualityEvalAgeS,
			"quality_demoted_df_period_disagree":                snap.GoDiagnosticQualityDemotedDFPeriodDisagree,
			"quality_demoted_df_period_disagree_reason":         snap.GoDiagnosticQualityDemotedReason,
			"quality_original_status":                           snap.GoDiagnosticQualityOriginalStatus,
			"quality_effective_status":                          snap.GoDiagnosticQualityEffectiveStatus,
			"quality_original_value":                            snap.GoDiagnosticQualityOriginalValue,
			"quality_effective_value":                           snap.GoDiagnosticQualityEffectiveValue,
			"go_sync_usable_reacquired_provisional":             snap.ReacquiredProvisional,
			"go_sync_usable_fit_obs":                            snap.FitObservationCount,
			"go_sync_usable_fit_icaos":                          snap.FitICAOCount,
			"go_sync_usable_reacquire_support_obs":              snap.ReacquireSupportObservationCount,
			"go_sync_usable_reacquire_support_icaos":            snap.ReacquireSupportICAOCount,
			"current_reference_icao":                            snap.CurrentReferenceICAO,
			"previous_reference_icao":                           snap.PreviousReferenceICAO,
			"reference_change_count":                            snap.ReferenceChangeCount,
			"reference_churn_rate":                              snap.ReferenceChurnRate,
			"observation_drop_counts_by_reason":                 snap.ObservationDropCountsByReason,
			"holdover_missing_reference_position":               snap.HoldoverMissingReferencePosition,
			"update_epoch_reject_missing_ref_pos":               snap.UpdateEpochRejectMissingRefPos,
			"last_ref_sel_has_position":                         snap.LastRefSelHasPosition,
			"last_ref_sel_position_age_s":                       snap.LastRefSelPositionAgeS,
			"last_ref_sel_missing_reason":                       snap.LastRefSelMissingReason,
			"retained_state": map[string]interface{}{
				"active_aircraft_estimate":           snap.ActiveAircraftEstimate,
				"burst_records_total":                snap.BurstRecordsTotal,
				"burst_records_dynamic_cap":          snap.BurstRecordsDynamicCap,
				"burst_records_cap_hit":              snap.BurstRecordsCapHit,
				"burst_records_cap_hits_total":       snap.BurstRecordsCapHitsTotal,
				"burst_records_retained_span_s":      snap.BurstRecordsRetainedSpanS,
				"burst_records_icaos":                snap.BurstRecordsICAOs,
				"burst_records_per_icao_min":         snap.BurstRecordsPerICAOMin,
				"burst_records_per_icao_median":      snap.BurstRecordsPerICAOMedian,
				"burst_records_per_icao_max":         snap.BurstRecordsPerICAOMax,
				"reference_eligible_aircraft_count":  snap.ReferenceEligibleAircraft,
				"dominant_family_aircraft_count":     snap.DominantFamilyAircraft,
				"reference_selection_sparse_history": snap.ReferenceSelectionSparseHistory,
			},
		}
		if snap.HasPeriod {
			iidPayload["period_s"] = snap.PeriodS
		}
		if snap.HasRefICAO {
			iidPayload["reference_icao"] = snap.RefICAO
		}
		if snap.SyncPresent {
			iidPayload["sync_period_s"] = snap.SyncPeriodS
			iidPayload["sync_phase_epoch_us"] = snap.SyncPhaseEpochUS
			iidPayload["sync_phase_offset_deg"] = snap.SyncPhaseOffsetDeg
			iidPayload["sync_jitter_deg"] = snap.SyncJitterDeg
			iidPayload["sync_residual_ema_deg"] = snap.SyncResidualEMA
			iidPayload["sync_last_residual_deg"] = snap.SyncLastResidualDeg
			iidPayload["sync_last_updated"] = snap.SyncLastUpdatedUnix
		}
		if snap.BasePeriodS > 0 {
			iidPayload["base_period_s"] = snap.BasePeriodS
		}
		if snap.EffectivePeriodS > 0 {
			iidPayload["effective_period_s"] = snap.EffectivePeriodS
		}
		if snap.RefinedLockEpochUS > 0 {
			iidPayload["refined_lock_epoch_us"] = snap.RefinedLockEpochUS
		}
		if snap.RefinedLockAgeS > 0 {
			iidPayload["refined_lock_age_s"] = snap.RefinedLockAgeS
		}
		stableIIDs[key] = rcexport.IIDSnapshot{
			IID:    iidNum,
			Status: snap.Status,
			PeriodS: func() *float64 {
				if snap.HasPeriod {
					v := snap.PeriodS
					return &v
				}
				return nil
			}(),
			ReferenceICAO: func() *uint32 {
				if snap.HasRefICAO {
					v := snap.RefICAO
					return &v
				}
				return nil
			}(),
			SyncQuality:      snap.SyncQuality,
			SyncStateUsable:  snap.SyncUsable,
			SyncStatePresent: snap.SyncPresent,
			SyncPeriodS: func() *float64 {
				if snap.SyncPresent {
					v := snap.SyncPeriodS
					return &v
				}
				return nil
			}(),
			SyncPhaseEpochUS: func() *float64 {
				if snap.SyncPresent {
					v := snap.SyncPhaseEpochUS
					return &v
				}
				return nil
			}(),
			SyncPhaseOffsetDeg: func() *float64 {
				if snap.SyncPresent {
					v := snap.SyncPhaseOffsetDeg
					return &v
				}
				return nil
			}(),
			SyncJitterDeg: func() *float64 {
				if snap.SyncPresent {
					v := snap.SyncJitterDeg
					return &v
				}
				return nil
			}(),
			SyncResidualEMADeg: func() *float64 {
				if snap.SyncPresent {
					v := snap.SyncResidualEMA
					return &v
				}
				return nil
			}(),
			SyncLastResidualDeg: func() *float64 {
				if snap.SyncPresent {
					v := snap.SyncLastResidualDeg
					return &v
				}
				return nil
			}(),
			SyncNFrames:         snap.SyncNSyncFrames,
			SyncNRejectedFrames: snap.SyncNRejectedFrames,
			SyncHoldover:        snap.SyncHoldover,
			SyncLastUpdated: func() *float64 {
				if snap.SyncPresent {
					v := snap.SyncLastUpdatedUnix
					return &v
				}
				return nil
			}(),
			RetainedBurstSpan: snap.BurstRecordsRetainedSpanS,
		}

		if acc, ok := accumulators[iidNum]; ok {
			accDiag := acc.Diagnostics()
			iidPayload["frame_accumulator"] = map[string]interface{}{
				"completed_frames":                accDiag.FrameIndex,
				"open_frame":                      accDiag.OpenFrame,
				"open_frame_ref_icao":             accDiag.OpenFrameRefICAO,
				"open_frame_n_aircraft":           accDiag.OpenFrameNAircraft,
				"open_frame_n_obs":                accDiag.OpenFrameNObs,
				"last_frame_start_us":             accDiag.LastFrameStartUS,
				"last_gate_reason":                accDiag.LastGateReason,
				"last_gate_icao":                  accDiag.LastGateICAO,
				"gate_counts":                     accDiag.GateCounts,
				"centroid_history_icao_count":     accDiag.CentroidHistoryICAOCount,
				"centroid_history_total":          accDiag.CentroidHistoryTotal,
				"centroid_history_max_per_icao":   accDiag.CentroidHistoryMaxPerICAO,
				"centroid_history_cap_per_icao":   accDiag.CentroidHistoryCapPerICAO,
				"centroid_history_cap_hit":        accDiag.CentroidHistoryCapHit,
				"centroid_history_cap_hits_total": accDiag.CentroidHistoryCapHitsTotal,
			}
		}
		if fmState, estimates := e.fmState.SnapshotDetails(iidNum); fmState != nil {
			iidPayload["forward_model"] = map[string]interface{}{
				"has_position":          fmState.CentroidAvailable,
				"lat":                   fmState.CentroidLat,
				"lon":                   fmState.CentroidLon,
				"cep_m":                 fmState.CentroidCEPM,
				"source":                "go_frame_accumulation",
				"n_observations":        fmState.CentroidInliers,
				"window_s":              0.0,
				"updated_ts":            fmState.UpdatedAt,
				"last_run":              map[string]interface{}{"ts": fmState.UpdatedAt, "success": fmState.LastFrameSuccess, "stage": fmState.LastSolveStatus, "reason": fmState.LastFrameReason, "source": "go_frame_accumulation", "lat": fmState.CentroidLat, "lon": fmState.CentroidLon, "cep_m": fmState.CentroidCEPM},
				"coincident_validation": nil,
			}
			iidPayload["frame_position_pipeline"] = map[string]interface{}{
				"frames_reaching_solver":           fmState.FramesReachingSolver,
				"solver_success":                   fmState.SolverSuccess,
				"candidate_positions":              fmState.CandidatePositions,
				"solver_no_candidate":              fmState.SolverNoCandidate,
				"accumulation_rejected":            fmState.AccumulationRejected,
				"accumulation_rejection_reasons":   fmState.AccumulationRejectionReasons,
				"accumulation_accepted":            fmState.AccumulationAccepted,
				"accumulation_acceptance_tiers":    fmState.AccumulationAcceptanceTiers,
				"accumulation_written":             fmState.AccumulationWritten,
				"storage_errors":                   0,
				"last_rejection_reason":            fmState.LastRejectionReason,
				"last_admission_tier":              fmState.LastAdmissionTier,
				"accumulated_frame_positions":      fmState.AccumulatedFramePositions,
				"centroid_available":               fmState.CentroidAvailable,
				"centroid_rejection_counts":        fmState.CentroidRejectionCounts,
				"centroid_inliers":                 fmState.CentroidInliers,
				"centroid_stage0_survivors":        fmState.CentroidStage0Survivors,
				"last_ambiguity_same_lobe_bypass":  fmState.LastAmbiguitySameLobeBypass,
				"last_cluster_member_count":        fmState.LastClusterMemberCount,
				"last_second_cluster_member_count": fmState.LastSecondClusterMemberCount,
				"last_support_dominance_ratio":     fmState.LastSupportDominanceRatio,
				"last_pairwise_rms_deg":            fmState.LastPairwiseRMSDeg,
			}
			if len(estimates) > 0 {
				framePositions := make([]map[string]interface{}, 0, len(estimates))
				for _, est := range estimates {
					framePositions = append(framePositions, map[string]interface{}{
						"frame_index":         est.FrameIndex,
						"sweep_start_us":      est.SweepStartUS,
						"lat":                 est.Lat,
						"lon":                 est.Lon,
						"cep_km":              est.CEPKM,
						"n_contributing_arcs": est.NContributingArcs,
						"azimuth_spread_deg":  est.AzimuthSpreadDeg,
						"weight":              est.Weight,
					})
				}
				iidPayload["frame_positions"] = framePositions
			}
		}
		iidsPayload[key] = iidPayload
	}
	payload["iids"] = iidsPayload
	stableSnapshot := rcexport.RadarSnapshot{
		GeneratedAt:       float64(time.Now().UnixNano()) / float64(time.Second),
		UptimeS:           payload["uptime_s"].(float64),
		EventsIn:          payload["events_in"].(uint64),
		BurstsFired:       payload["bursts_fired"].(uint64),
		FramesEmitted:     payload["frames_emitted"].(uint64),
		ActiveIIDs:        payload["active_iids"].(int),
		IIDs:              stableIIDs,
		SweepFrames:       nil,
		EvidenceEvents:    nil,
		TrackObservations: nil,
		Profile:           nil,
	}
	if e.exports != nil && (e.eventHistoryEnabled || e.residualReplayEnabled) {
		trackObservations, evidenceEvents, sweepFrames := e.exports.Snapshot(targetIID)
		stableSnapshot.SweepFrames = sweepFrames
		stableSnapshot.EvidenceEvents = evidenceEvents
		stableSnapshot.TrackObservations = trackObservations
		payload["radar_snapshot"] = stableSnapshot
		payload["track_observations"] = trackObservations
		payload["evidence_events"] = evidenceEvents
		payload["sweep_frames"] = sweepFrames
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

func (e *engine) onResetIID(msg *protocol.ResetIID) {
	e.burstMu.Lock()
	defer e.burstMu.Unlock()
	e.mapMu.RLock()
	b, bOK := e.builders[msg.IID]
	s, sOK := e.states[msg.IID]
	a, aOK := e.accumulators[msg.IID]
	e.mapMu.RUnlock()
	e.mapMu.Lock()
	delete(e.hysteresis, msg.IID)
	e.mapMu.Unlock()
	if bOK {
		b.Reset()
	}
	delete(e.burstAnchors, msg.IID)
	if sOK {
		s.Reset()
	}
	if aOK {
		a.Reset()
	}
	e.fmState.Reset(msg.IID)
	if e.exports != nil {
		e.exports.ResetIID(msg.IID)
	}
	slog.Info("radar-core: IID reset", "iid", msg.IID)
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func minUint64(a, b uint64) uint64 {
	if a < b {
		return a
	}
	return b
}

func positiveFloatPtr(v *float64) *float64 {
	if v == nil || *v <= 0 || math.IsNaN(*v) || math.IsInf(*v, 0) {
		return nil
	}
	return v
}

func floatPtr(v *float64) *float64 {
	if v == nil || math.IsNaN(*v) || math.IsInf(*v, 0) {
		return nil
	}
	return v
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

func defaultGoHysteresisDiagnostics(gateReady bool, gateReason string) goHysteresisDiagnostics {
	decision := "unavailable"
	reason := gateReason
	blocking := false
	current := 0
	if gateReady {
		decision = "not_started"
		reason = "go_ready_hysteresis_not_started"
		blocking = true
	}
	return goHysteresisDiagnostics{
		ReadyStreak:        current,
		PromotionThreshold: goOperationalHysteresisRequiredConsecutive,
		Decision:           decision,
		Reason:             reason,
		Blocking:           blocking,
		RequiredConsec:     goOperationalHysteresisRequiredConsecutive,
		CurrentConsec:      current,
		GateReady:          gateReady,
		GateReason:         reason,
	}
}

func (e *engine) updateGoHysteresisDiagnostics(iidNum uint8, gateReady bool, gateReason string) goHysteresisDiagnostics {
	e.mapMu.Lock()
	defer e.mapMu.Unlock()
	prev := e.hysteresis[iidNum]
	diag := defaultGoHysteresisDiagnostics(gateReady, gateReason)
	if !gateReady {
		e.hysteresis[iidNum] = diag
		return diag
	}
	current := prev.CurrentConsec + 1
	if current < 1 {
		current = 1
	}
	diag.ReadyStreak = current
	diag.CurrentConsec = current
	if current < goOperationalHysteresisRequiredConsecutive {
		diag.Decision = "pending"
		diag.Reason = "go_ready_pending_hysteresis"
		diag.Blocking = true
		diag.GateReason = "go_ready_pending_hysteresis"
	} else {
		diag.Decision = "passed"
		diag.Reason = "go_runtime_operational"
		diag.Blocking = false
		diag.GateReason = "go_runtime_operational"
	}
	e.hysteresis[iidNum] = diag
	return diag
}

func (e *engine) currentGoHysteresisDiagnostics(iidNum uint8, gateReady bool, gateReason string) goHysteresisDiagnostics {
	e.mapMu.RLock()
	diag, ok := e.hysteresis[iidNum]
	e.mapMu.RUnlock()
	if ok {
		return diag
	}
	return defaultGoHysteresisDiagnostics(gateReady, gateReason)
}

func deriveGoPrimitiveReadinessFromSnapshot(snap *iid.DebugSnapshot, syncPresent bool, syncHoldover bool) (goReadinessFields, bool, string) {
	if snap.BasePeriodS <= 0 {
		fields := goReadinessFields{
			State:        "unavailable",
			Reason:       "base_period_unavailable",
			BlockingGate: "go_readiness.base_period_available",
		}
		return fields, false, fields.Reason
	}
	if !syncPresent {
		fields := goReadinessFields{
			State:        "unavailable",
			Reason:       "sync_state_absent",
			BlockingGate: "go_readiness.go_sync_state_present",
		}
		return fields, false, fields.Reason
	}
	if syncHoldover || !snap.GoSyncUsableHoldoverOK {
		reason := snap.ReacquireFirstFailedGate
		if reason == "" {
			reason = snap.HoldoverReason
		}
		if reason == "" {
			reason = "go_holdover"
		}
		fields := goReadinessFields{
			State:        "holdover",
			Reason:       reason,
			BlockingGate: "go_readiness.go_not_holdover",
		}
		return fields, false, fields.Reason
	}
	if snap.GoSyncUnusableReason != "" {
		fields := goReadinessFields{
			State:        "sync_unusable",
			Reason:       snap.GoSyncUnusableReason,
			BlockingGate: "go_readiness.go_sync_state_usable",
		}
		return fields, false, fields.Reason
	}
	if !snap.GoSyncUsableQualityOK {
		fields := goReadinessFields{
			State:        "sync_unusable",
			Reason:       "quality_below_threshold",
			BlockingGate: "go_readiness.go_sync_state_usable",
		}
		return fields, false, fields.Reason
	}
	if !snap.GoSyncUsablePeriodAgrees {
		reason := snap.GoSyncUsablePeriodRejectReason
		if reason == "" {
			reason = "period_disagreement"
		}
		fields := goReadinessFields{
			State:        "sync_unusable",
			Reason:       reason,
			BlockingGate: "go_readiness.go_sync_state_usable",
		}
		return fields, false, fields.Reason
	}
	switch snap.RefinedState {
	case string(iid.RefinedStateLocked), string(iid.RefinedStateDriftTracking):
		return goReadinessFields{}, true, "go_refined_state_locked"
	case string(iid.RefinedStateBaseOnly), "":
		reason := snap.RefinedStateReason
		if reason == "" {
			reason = "candidate_not_locked"
		}
		fields := goReadinessFields{
			State:        "base_only",
			Reason:       reason,
			BlockingGate: "go_readiness.refined_state_locked",
		}
		return fields, false, fields.Reason
	case string(iid.RefinedStateCandidateRefining):
		reason := snap.RefinedStateReason
		if reason == "" {
			reason = "candidate_refining"
		}
		fields := goReadinessFields{
			State:        "candidate_refining",
			Reason:       reason,
			BlockingGate: "go_readiness.refined_state_locked",
		}
		return fields, false, fields.Reason
	case string(iid.RefinedStateCandidateObserving):
		reason := snap.CandidateInternalGateFirstFailed
		if reason == "" {
			reason = snap.RefinedStateReason
		}
		if reason == "" {
			reason = "candidate_internal_gates_pending"
		}
		fields := goReadinessFields{
			State:        "candidate_observing",
			Reason:       reason,
			BlockingGate: "go_readiness.candidate_internal_gates",
		}
		return fields, false, fields.Reason
	case string(iid.RefinedStateCandidateVerifying):
		reason := snap.RefinedStateReason
		switch snap.GoDF11VerificationState {
		case string(iid.DF11VerificationUnavailable), string(iid.DF11VerificationInsufficient), "":
			reason = "df11_verification_pending"
		case string(iid.DF11VerificationRefinedWorse):
			reason = "df11_refined_worse_than_base"
		default:
			if snap.GoDF11VerificationConfidence == "low" {
				reason = "df11_verification_low_confidence"
			}
		}
		if reason == "" {
			reason = "df11_verification_pending"
		}
		fields := goReadinessFields{
			State:        "candidate_verifying",
			Reason:       reason,
			BlockingGate: "go_readiness.df11_verified",
		}
		return fields, false, fields.Reason
	case string(iid.RefinedStateDegraded):
		reason := snap.RefinedDegradedReason
		if reason == "" {
			reason = snap.RefinedStateReason
		}
		if reason == "" {
			reason = "go_refined_degraded"
		}
		fields := goReadinessFields{
			State:        "refined_degraded",
			Reason:       reason,
			BlockingGate: "go_readiness.refined_state_healthy",
		}
		return fields, false, fields.Reason
	case string(iid.RefinedStateHoldover):
		reason := snap.ReacquireFirstFailedGate
		if reason == "" {
			reason = snap.HoldoverReason
		}
		if reason == "" {
			reason = "go_holdover"
		}
		fields := goReadinessFields{
			State:        "holdover",
			Reason:       reason,
			BlockingGate: "go_readiness.go_not_holdover",
		}
		return fields, false, fields.Reason
	}
	return goReadinessFields{}, true, "go_hysteresis_gate_ready"
}

func deriveGoPrimitiveReadiness(s *iid.IIDState, syncPresent bool, syncHoldover bool) (goReadinessFields, bool, string) {
	snap := s.DebugStateSnapshot()
	return deriveGoPrimitiveReadinessFromSnapshot(&snap, syncPresent, syncHoldover)
}

func deriveGoReadinessFieldsFromSnapshot(snap *iid.DebugSnapshot, syncPresent bool, syncHoldover bool, hysteresis goHysteresisDiagnostics) goReadinessFields {
	if fields, gateReady, _ := deriveGoPrimitiveReadinessFromSnapshot(snap, syncPresent, syncHoldover); !gateReady {
		return fields
	}
	switch hysteresis.Decision {
	case "pending":
		return goReadinessFields{
			State:        "pending_hysteresis",
			Reason:       "go_ready_pending_hysteresis",
			BlockingGate: "go_readiness_hysteresis",
		}
	case "not_started", "":
		return goReadinessFields{
			State:        "hysteresis_not_started",
			Reason:       "go_ready_hysteresis_not_started",
			BlockingGate: "go_readiness_hysteresis",
		}
	case "passed":
		return goReadinessFields{
			State:        "operational",
			Reason:       "go_runtime_operational",
			BlockingGate: "",
		}
	}
	return goReadinessFields{
		State:        "not_go_owned_yet",
		Reason:       "hysteresis_or_contamination_not_go_owned_yet",
		BlockingGate: "go_readiness.not_go_owned_yet",
	}
}

func deriveGoReadinessFields(s *iid.IIDState, syncPresent bool, syncHoldover bool, hysteresis goHysteresisDiagnostics) goReadinessFields {
	snap := s.DebugStateSnapshot()
	return deriveGoReadinessFieldsFromSnapshot(&snap, syncPresent, syncHoldover, hysteresis)
}

func buildOperationalIIDState(
	iidNum uint8,
	revision uint32,
	updatedAt float64,
	snap *iid.DebugSnapshot,
	readiness goReadinessFields,
	ownerEnabled bool,
) protocol.OperationalIIDState {
	operationalReadiness := readiness
	phaseTimingUsable := snap.SyncPresent &&
		snap.SyncUsable &&
		!snap.SyncHoldover &&
		snap.SyncPhaseEpochUS > 0 &&
		!math.IsNaN(snap.SyncPhaseEpochUS) &&
		!math.IsInf(snap.SyncPhaseEpochUS, 0) &&
		!math.IsNaN(snap.SyncPhaseOffsetDeg) &&
		!math.IsInf(snap.SyncPhaseOffsetDeg, 0)
	handoffState := "UNAVAILABLE"
	if snap.BasePeriodS > 0 {
		handoffState = "GO_REFINING"
	}
	periodAuthority := "unavailable"
	syncAuthority := "unavailable"
	phaseAuthority := "unavailable"
	usable := false
	operational := false
	if !ownerEnabled {
		operationalReadiness = goReadinessFields{
			State:        "unavailable",
			Reason:       "operational_refiner_disabled",
			BlockingGate: "go_operational.enabled",
		}
		handoffState = "BOOTSTRAPPING_PY"
		if snap.BasePeriodS > 0 {
			periodAuthority = "py_base"
			syncAuthority = "py_bootstrap"
			phaseAuthority = "py_bootstrap"
		}
	} else if readiness.State == "operational" {
		handoffState = "GO_REFINED_READY"
		periodAuthority = "go_refined"
		syncAuthority = "go_runtime"
		if phaseTimingUsable {
			phaseAuthority = "go_runtime"
		}
		usable = true
		operational = true
	} else if readiness.State == "holdover" {
		handoffState = "HOLDOVER"
		periodAuthority = "holdover"
		syncAuthority = "holdover"
		phaseAuthority = "holdover"
	}
	phaseBasis := "unavailable"
	var phaseEpochUS, phaseOffsetDeg *float64
	if phaseTimingUsable {
		phaseBasis = "anchor_relative"
		phaseEpochUS = floatPtr(&snap.SyncPhaseEpochUS)
		phaseOffsetDeg = floatPtr(&snap.SyncPhaseOffsetDeg)
	}
	var referenceICAO *uint32
	if snap.HasRefICAO {
		referenceICAO = &snap.RefICAO
	}
	return protocol.OperationalIIDState{
		Version:               operationalIIDStateVersion,
		IID:                   iidNum,
		Revision:              revision,
		RotationStatus:        snap.Status,
		BasePeriodS:           positiveFloatPtr(&snap.BasePeriodS),
		CandidatePeriodS:      positiveFloatPtr(&snap.CandidateEffectivePeriodS),
		LockedPeriodS:         positiveFloatPtr(&snap.LockedEffectivePeriodS),
		OperationalPeriodS:    positiveFloatPtr(&snap.OperationalEffectivePeriodS),
		PeriodSource:          snap.OperationalPeriodSource,
		ReferenceICAO:         referenceICAO,
		ReadinessState:        operationalReadiness.State,
		ReadinessReason:       operationalReadiness.Reason,
		ReadinessBlockingGate: operationalReadiness.BlockingGate,
		OwnerEnabled:          ownerEnabled,
		Operational:           operational,
		HandoffState:          handoffState,
		PeriodAuthority:       periodAuthority,
		SyncAuthority:         syncAuthority,
		PhaseAuthority:        phaseAuthority,
		Usable:                usable,
		Holdover:              operationalReadiness.State == "holdover",
		PhaseBasis:            phaseBasis,
		PhaseEpochUS:          phaseEpochUS,
		PhaseOffsetDeg:        phaseOffsetDeg,
		PhaseTimingUsable:     phaseTimingUsable,
		PhaseAbsolute:         false,
		UpdatedAt:             updatedAt,
	}
}

func (e *engine) emitIIDState(iidNum uint8, s *iid.IIDState, nBurstRecords uint16) {
	tEmit := time.Now()
	defer func() {
		e.profiler.Observe("iid_state_emission", time.Since(tEmit))
	}()

	tMapWait := time.Now()
	e.mapMu.Lock()
	e.profiler.Observe("shared_map_lock_wait", time.Since(tMapWait))
	e.revisions[iidNum]++
	rev := e.revisions[iidNum]
	e.mapMu.Unlock()

	snap := s.EmissionSnapshot()
	snapPtr := &snap
	status := snap.Status
	var periodS *float64
	if snap.HasPeriod {
		periodS = &snap.PeriodS
	}
	var refICAO *uint32
	if snap.HasRefICAO {
		refICAO = &snap.RefICAO
	}
	syncQuality := float32(snap.SyncQuality)
	syncPresent := snap.SyncPresent
	syncUsable := snap.SyncUsable
	syncHoldover := snap.SyncHoldover
	var syncPeriodS, syncPhaseEpochUS, syncPhaseOffsetDeg *float64
	var syncJitterDeg, syncResidualEMA, syncLastResidual *float32
	var syncNFrames, syncNRejected uint16
	if syncPresent {
		if snap.OperationalEffectivePeriodS > 0 {
			syncPeriodS = &snap.OperationalEffectivePeriodS
		} else {
			syncPeriodS = &snap.SyncPeriodS
		}
		jitterValue := float32(snap.SyncJitterDeg)
		residualEMAValue := float32(snap.SyncResidualEMA)
		lastResidualValue := float32(snap.SyncLastResidualDeg)
		syncPhaseEpochUS = &snap.SyncPhaseEpochUS
		syncPhaseOffsetDeg = &snap.SyncPhaseOffsetDeg
		syncJitterDeg = &jitterValue
		syncResidualEMA = &residualEMAValue
		syncLastResidual = &lastResidualValue
		syncNFrames = uint16(minInt(snap.SyncNSyncFrames, 65535))
		syncNRejected = uint16(minInt(snap.SyncNRejectedFrames, 65535))
	}
	_, goHysteresisGateReady, goHysteresisGateReason := deriveGoPrimitiveReadinessFromSnapshot(snapPtr, syncPresent, syncHoldover)
	goHysteresis := e.updateGoHysteresisDiagnostics(iidNum, goHysteresisGateReady, goHysteresisGateReason)
	goReadiness := deriveGoReadinessFieldsFromSnapshot(snapPtr, syncPresent, syncHoldover, goHysteresis)
	updatedAt := rcclock.UnixSeconds()
	operational := buildOperationalIIDState(
		iidNum,
		rev,
		updatedAt,
		snapPtr,
		goReadiness,
		rcconfig.Get().OperationalRefinerEnabled,
	)
	var goReacquireRefPosAgeS *float64
	if snap.ReacquireRefPositionPresent {
		goReacquireRefPosAgeS = &snap.ReacquireRefPosAgeS
	}

	var rpmMsg *float32
	if snap.HasRPM {
		v := float32(snap.RPM)
		rpmMsg = &v
	}

	if e.syncDeepDiagnosticsEnabled {
		msg := &protocol.IIDState{
			MsgType:                                      protocol.MsgIIDState,
			IID:                                          iidNum,
			PeriodS:                                      periodS,
			RPM:                                          rpmMsg,
			Status:                                       status,
			RefICAO:                                      refICAO,
			SyncQuality:                                  syncQuality,
			SyncStatePresent:                             syncPresent,
			SyncStateUsable:                              syncUsable,
			SyncPeriodS:                                  syncPeriodS,
			SyncPhaseEpochUS:                             syncPhaseEpochUS,
			SyncPhaseOffsetDeg:                           syncPhaseOffsetDeg,
			SyncJitterDeg:                                syncJitterDeg,
			SyncResidualEMA:                              syncResidualEMA,
			SyncLastResidual:                             syncLastResidual,
			SyncNFrames:                                  syncNFrames,
			SyncNRejected:                                syncNRejected,
			SyncHoldover:                                 syncHoldover,
			PeriodSource:                                 snapPeriodSource(snapPtr),
			BasePeriodS:                                  snapBasePeriod(snapPtr),
			PeriodDeltaS:                                 snapPeriodDelta(snapPtr),
			EffectivePeriodS:                             snapEffectivePeriod(snapPtr),
			RefinedState:                                 snap.RefinedState,
			RefinedStateReason:                           snap.RefinedStateReason,
			CandidateDeltaS:                              floatPtr(&snap.CandidateDeltaS),
			CandidateEffectivePeriodS:                    positiveFloatPtr(&snap.CandidateEffectivePeriodS),
			LockedDeltaS:                                 floatPtr(&snap.LockedDeltaS),
			LockedEffectivePeriodS:                       positiveFloatPtr(&snap.LockedEffectivePeriodS),
			DriftDeltaS:                                  floatPtr(&snap.DriftDeltaS),
			OperationalEffectivePeriodS:                  positiveFloatPtr(&snap.OperationalEffectivePeriodS),
			OperationalPeriodSource:                      snap.OperationalPeriodSource,
			CandidateDeltaDrivesOperationalPeriod:        snap.CandidateDeltaDrivesOperationalPeriod,
			RefinedLockEpochUS:                           positiveFloatPtr(&snap.RefinedLockEpochUS),
			RefinedLockAgeS:                              positiveFloatPtr(&snap.RefinedLockAgeS),
			RefinedLockAcquired:                          snap.RefinedLockAcquired,
			RefinedLockLost:                              snap.RefinedLockLost,
			RefinedLockReason:                            snap.RefinedLockReason,
			RefinedLockLostReason:                        snap.RefinedLockLostReason,
			RefinedLockDF11ScoreDelta:                    floatPtr(&snap.RefinedLockDF11ScoreDelta),
			RefinedLockDF11SampleCount:                   uint16(minInt(snap.RefinedLockDF11SampleCount, 65535)),
			RefinedLockCandidateDeltaS:                   floatPtr(&snap.RefinedLockCandidateDeltaS),
			RefinedLockLockedDeltaS:                      floatPtr(&snap.RefinedLockLockedDeltaS),
			RefinedLockCandidateLockedDeltaDiffS:         floatPtr(&snap.RefinedLockCandidateLockedDeltaDiffS),
			RefinedLockDemoteToBase:                      snap.RefinedLockDemoteToBase,
			RefinedDegradedReason:                        snap.RefinedDegradedReason,
			CandidateInternalGatePass:                    snap.CandidateInternalGatePass,
			CandidateInternalGateFirstFailed:             snap.CandidateInternalGateFirstFailed,
			CandidateLockEligible:                        snap.CandidateLockEligible,
			CandidateObservingReason:                     snap.CandidateObservingReason,
			CandidateVerifyEntryReason:                   snap.CandidateVerifyEntryReason,
			CandidateObservingAgeS:                       positiveFloatPtr(&snap.CandidateObservingAgeS),
			CandidateVerifyAgeS:                          positiveFloatPtr(&snap.CandidateVerifyAgeS),
			CandidateResetRebaseInvalidated:              snap.CandidateResetRebaseInvalidated,
			CandidateStrictGatePass:                      snap.CandidateStrictGatePass,
			CandidateRefinementGatePass:                  snap.CandidateRefinementGatePass,
			CandidateDF11GatePass:                        snap.CandidateDF11GatePass,
			RefinementStatusRaw:                          snap.RefinementStatusRaw,
			RefinementStatusDisplay:                      snap.RefinementStatusDisplay,
			RefinementFitStatus:                          snap.RefinementFitStatus,
			RefinementLockEligible:                       snap.RefinementLockEligible,
			RefinementLockBlockReason:                    snap.RefinementLockBlockReason,
			RefinementGatePass:                           snap.RefinementGatePass,
			RefinementGateFirstFailed:                    snap.RefinementGateFirstFailed,
			RefinementResetRebaseActive:                  snap.RefinementResetRebaseActive,
			RefinementOutOfBoundsActive:                  snap.RefinementOutOfBoundsActive,
			RefinementSlopeGatePass:                      snap.RefinementSlopeGatePass,
			RefinementCandidateStabilityPass:             snap.RefinementCandidateStabilityPass,
			ResidualSlopeDegPS:                           snapResidualSlope(snapPtr),
			ResidualSlopeEMADegPS:                        snapResidualSlopeEMA(snapPtr),
			ResidualSlopeStdDegPS:                        snapResidualSlopeStd(snapPtr),
			ProposedDeltaS:                               snapProposedDelta(snapPtr),
			AppliedDeltaS:                                snapAppliedDelta(snapPtr),
			LastSlewLimited:                              snapLastSlewLimited(snapPtr),
			LastHardBound:                                snapLastHardBound(snapPtr),
			HardBoundReason:                              snapHardBoundReason(snapPtr),
			HardBoundLimitS:                              snapHardBoundLimitS(snapPtr),
			HardBoundLimitPPM:                            snapHardBoundLimitPPM(snapPtr),
			RequestedDeltaS:                              snapRequestedDeltaS(snapPtr),
			RequestedDeltaPPM:                            snapRequestedDeltaPPM(snapPtr),
			CurrentDeltaS:                                snapCurrentDeltaS(snapPtr),
			CurrentDeltaPPM:                              snapCurrentDeltaPPM(snapPtr),
			DeltaToBaseS:                                 snapDeltaToBaseS(snapPtr),
			DeltaToBasePPM:                               snapDeltaToBasePPM(snapPtr),
			DFBasePeriodS:                                snapDFBasePeriodS(snapPtr),
			PeriodDisagreementS:                          snapPeriodDisagreementS(snapPtr),
			PeriodDisagreementPPM:                        snapPeriodDisagreementPPM(snapPtr),
			PeriodRefineStatus:                           snapPeriodRefineStatus(snapPtr),
			PeriodAgreesWithDF:                           snapPeriodAgrees(snapPtr),
			PeriodRejectReason:                           snapPeriodRejectReason(snapPtr),
			FitObservationCount:                          snapFitObservationCount(snapPtr),
			FitSpanS:                                     snapFitSpanS(snapPtr),
			FitICAOCount:                                 snapFitICAOCount(snapPtr),
			FitPerICAOMin:                                snapFitPerICAOMin(snapPtr),
			FitPerICAOMedian:                             snapFitPerICAOMedian(snapPtr),
			FitPerICAOMax:                                snapFitPerICAOMax(snapPtr),
			FitRetentionWindowS:                          snapFitRetentionWindowS(snapPtr),
			FitGlobalCapHit:                              snapFitGlobalCapHit(snapPtr),
			FitLastEvictionReason:                        snapFitLastEvictionReason(snapPtr),
			FitInlierRatio:                               snapFitInlierRatio(snapPtr),
			SuspiciousICAOCount:                          snapSuspiciousICAOCount(snapPtr),
			SuspiciousICAOLastReason:                     snapSuspiciousICAOLastReason(snapPtr),
			FitEpochID:                                   snapFitEpochID(snapPtr),
			FitEpochStartedUnix:                          snapFitEpochStartedUnix(snapPtr),
			FitEpochResetReason:                          snapFitEpochResetReason(snapPtr),
			FitEpochObservationCount:                     snapFitEpochObservationCount(snapPtr),
			FitEpochSpanS:                                snapFitEpochSpanS(snapPtr),
			FitDroppedOnEpochReset:                       snapFitDroppedOnEpochReset(snapPtr),
			FitSegmentCount:                              snapFitSegmentCount(snapPtr),
			SlopeSignConvention:                          snapSlopeSignConvention(snapPtr),
			HoldoverReason:                               snapHoldoverReason(snapPtr),
			HoldoverQualityGateFailed:                    snapHoldoverCount(snapPtr, "quality_gate_failed"),
			HoldoverMissingDFBasePeriod:                  snapHoldoverCount(snapPtr, "missing_df_base_period"),
			HoldoverHardResidualReject:                   snapHoldoverCount(snapPtr, "hard_residual_reject"),
			HoldoverNoReference:                          snapHoldoverCount(snapPtr, "no_reference"),
			HoldoverStaleReferencePosition:               snapHoldoverCount(snapPtr, "stale_reference_position"),
			HoldoverPeriodDisagreement:                   snapHoldoverCount(snapPtr, "period_disagreement"),
			HoldoverInsufficientAircraft:                 snapHoldoverCount(snapPtr, "insufficient_aircraft"),
			HoldoverNoDominantFamily:                     snapHoldoverCount(snapPtr, "no_dominant_family"),
			HoldoverSyncStateMissing:                     snapHoldoverCount(snapPtr, "sync_state_missing"),
			UpdateEpochAttempts:                          snapUpdateEpochAttempts(snapPtr),
			UpdateEpochAccepts:                           snapUpdateEpochAccepts(snapPtr),
			UpdateEpochRejects:                           snapUpdateEpochRejects(snapPtr),
			LastUpdateEpochRejectReason:                  snapLastUpdateEpochRejectReason(snapPtr),
			LastUpdateEpochNAircraft:                     snapLastUpdateEpochNAircraft(snapPtr),
			LastUpdateEpochRefPosAgeS:                    snapLastUpdateEpochRefPosAgeS(snapPtr),
			LastUpdateEpochRefICAO:                       snapLastUpdateEpochRefICAO(snapPtr),
			LastUpdateEpochResidualDeg:                   snapLastUpdateEpochResidualDeg(snapPtr),
			LastUpdateEpochPredictedDeg:                  snapLastUpdateEpochPredictedDeg(snapPtr),
			LastUpdateEpochObservedDeg:                   snapLastUpdateEpochObservedDeg(snapPtr),
			LastUpdateEpochOutcome:                       snapLastUpdateEpochOutcome(snapPtr),
			LastUpdateEpochCandidateEpochAgeS:            snapLastUpdateEpochCandidateEpochAgeS(snapPtr),
			PhaseOffsetCandidateRawDeg:                   snapPhaseOffsetCandidateRawDeg(snapPtr),
			PhaseOffsetCandidateWrappedDeg:               snapPhaseOffsetCandidateWrappedDeg(snapPtr),
			PhaseOffsetBlendedDeg:                        snapPhaseOffsetBlendedDeg(snapPtr),
			PhaseOffsetBlendDeltaDeg:                     snapPhaseOffsetBlendDeltaDeg(snapPtr),
			PhaseOffsetDeltaBeforeBlendDeg:               snapPhaseOffsetDeltaBeforeBlendDeg(snapPtr),
			PhaseOffsetDeltaAfterBlendDeg:                snapPhaseOffsetDeltaAfterBlendDeg(snapPtr),
			PhaseOffsetPreviousDeg:                       snapPhaseOffsetPreviousDeg(snapPtr),
			PhaseOffsetPreviousFitEpochDeg:               snapPhaseOffsetPreviousFitEpochDeg(snapPtr),
			ConsecutiveHardResidualRejects:               snapConsecutiveHardResidualRejects(snapPtr),
			LastAcceptedEpochAgeS:                        snapLastAcceptedEpochAgeS(snapPtr),
			SyncEpochAgeS:                                snapSyncEpochAgeS(snapPtr),
			CurrentPhaseEpochUS:                          snapCurrentPhaseEpochUS(snapPtr),
			CandidateEpochUS:                             snapCandidateEpochUS(snapPtr),
			SyncReacquiredProvisional:                    snapSyncReacquiredProvisional(snapPtr),
			UpdateEpochRejectQualityGate:                 snapUpdateEpochRejectCount(snapPtr, "quality_gate_failed"),
			UpdateEpochRejectMissingBase:                 snapUpdateEpochRejectCount(snapPtr, "missing_df_base_period"),
			UpdateEpochRejectHardResidual:                snapUpdateEpochRejectCount(snapPtr, "hard_residual_reject"),
			UpdateEpochRejectNoReference:                 snapUpdateEpochRejectCount(snapPtr, "no_reference"),
			UpdateEpochRejectStaleRefPos:                 snapUpdateEpochRejectCount(snapPtr, "stale_reference_position"),
			UpdateEpochRejectInsufficientAC:              snapUpdateEpochRejectCount(snapPtr, "insufficient_aircraft"),
			UpdateEpochLastStrictGatePass:                snapUpdateEpochLastStrictGatePass(snapPtr),
			ReacquireSupportObsCount:                     snapReacquireSupportObsCount(snapPtr),
			ReacquireSupportICAOCount:                    snapReacquireSupportICAOCount(snapPtr),
			PhaseOffsetDiscontinuityOldDeg:               snapPhaseOffsetDiscontinuityOldDeg(snapPtr),
			PhaseOffsetDiscontinuityNewDeg:               snapPhaseOffsetDiscontinuityNewDeg(snapPtr),
			PhaseOffsetDiscontinuityDeltaDeg:             snapPhaseOffsetDiscontinuityDeltaDeg(snapPtr),
			PhaseOffsetDiscontinuityThresholdDeg:         snapPhaseOffsetDiscontinuityThresholdDeg(snapPtr),
			PhaseOffsetDiscontinuityFitEpochID:           snapPhaseOffsetDiscontinuityFitEpochID(snapPtr),
			PhaseOffsetDiscontinuityCurrentEpochUS:       snapPhaseOffsetDiscontinuityCurrentEpochUS(snapPtr),
			PhaseOffsetDiscontinuityCandidateEpochUS:     snapPhaseOffsetDiscontinuityCandidateEpochUS(snapPtr),
			PhaseOffsetDiscontinuityPreviousRefICAO:      snapPhaseOffsetDiscontinuityPreviousRefICAO(snapPtr),
			PhaseOffsetDiscontinuityCurrentRefICAO:       snapPhaseOffsetDiscontinuityCurrentRefICAO(snapPtr),
			PhaseOffsetDiscontinuityReferenceChanged:     snapPhaseOffsetDiscontinuityReferenceChanged(snapPtr),
			PhaseOffsetDiscontinuityBasisNote:            snapPhaseOffsetDiscontinuityBasisNote(snapPtr),
			WeakFitDiscontinuityIgnoredCount:             snapWeakFitDiscontinuityIgnoredCount(snapPtr),
			LastWeakFitDiscontinuityDeltaDeg:             snapLastWeakFitDiscontinuityDeltaDeg(snapPtr),
			LastWeakFitDiscontinuityOldDeg:               snapLastWeakFitDiscontinuityOldDeg(snapPtr),
			LastWeakFitDiscontinuityNewDeg:               snapLastWeakFitDiscontinuityNewDeg(snapPtr),
			LastWeakFitDiscontinuityFitObs:               snapLastWeakFitDiscontinuityFitObs(snapPtr),
			LastWeakFitDiscontinuityFitICAOs:             snapLastWeakFitDiscontinuityFitICAOs(snapPtr),
			GoSyncUnusableReason:                         snapGoSyncUnusableReason(snapPtr),
			GoSyncUsableQualityOK:                        snapGoSyncUsableQualityOK(snapPtr),
			GoSyncUsableQualityValue:                     snapGoSyncUsableQualityValue(snapPtr),
			GoSyncUsableHoldoverOK:                       snapGoSyncUsableHoldoverOK(snapPtr),
			GoSyncUsablePeriodAgrees:                     snapGoSyncUsablePeriodAgrees(snapPtr),
			GoSyncUsablePeriodRejectReason:               snapGoSyncUsablePeriodRejectReason(snapPtr),
			GoSyncUsableStrictGatePass:                   snapGoSyncUsableStrictGatePass(snapPtr),
			GoHoldoverActive:                             snap.SyncHoldover,
			GoHoldoverReason:                             snap.HoldoverReason,
			GoHoldoverEnteredTS:                          positiveFloatPtr(&snap.HoldoverEnteredUnix),
			GoHoldoverAgeS:                               positiveFloatPtr(&snap.HoldoverAgeS),
			GoReacquireExitDecision:                      snap.ReacquireExitDecision,
			GoReacquireExitDecisionReason:                snap.ReacquireExitDecisionReason,
			GoReacquireFirstFailedGate:                   snap.ReacquireFirstFailedGate,
			GoReacquireHiddenGateName:                    snap.ReacquireHiddenGateName,
			GoReacquireTemporalPending:                   snap.ReacquireTemporalPending,
			GoReacquireValidRefICAO:                      snap.ReacquireValidRefICAO,
			GoReacquireRefPositionPresent:                snap.ReacquireRefPositionPresent,
			GoReacquireRefPosAgeS:                        goReacquireRefPosAgeS,
			GoReacquireRefPosAgeLimitS:                   positiveFloatPtr(&snap.ReacquireRefPosAgeLimitS),
			GoReacquireRefPosFresh:                       snap.ReacquireRefPosFresh,
			GoReacquireNAircraft:                         uint16(minInt(snap.ReacquireNAircraft, 65535)),
			GoReacquireMinAircraft:                       uint16(minInt(snap.ReacquireMinAircraft, 65535)),
			GoReacquireAircraftCountOK:                   snap.ReacquireAircraftCountOK,
			GoReacquireSupportObsCount:                   uint16(minInt(snap.ReacquireSupportObservationCount, 65535)),
			GoReacquireSupportICAOCount:                  uint16(minInt(snap.ReacquireSupportICAOCount, 65535)),
			GoReacquireFitSupportOK:                      snap.ReacquireFitSupportOK,
			GoReacquireHardRejectStreak:                  uint32(minUint64(snap.ReacquireHardRejectStreak, 4294967295)),
			GoReacquireMinHardRejectStreak:               uint32(minUint64(snap.ReacquireMinHardRejectStreak, 4294967295)),
			GoReacquireHardRejectConditionOK:             snap.ReacquireHardRejectConditionOK,
			GoOperationalReadyStreak:                     uint16(minInt(goHysteresis.ReadyStreak, 65535)),
			GoOperationalPromotionThreshold:              uint16(minInt(goHysteresis.PromotionThreshold, 65535)),
			GoOperationalHysteresisDecision:              goHysteresis.Decision,
			GoOperationalHysteresisReason:                goHysteresis.Reason,
			GoOperationalHysteresisBlocking:              goHysteresis.Blocking,
			GoOperationalHysteresisRequiredConsec:        uint16(minInt(goHysteresis.RequiredConsec, 65535)),
			GoOperationalHysteresisCurrentConsec:         uint16(minInt(goHysteresis.CurrentConsec, 65535)),
			GoOperationalHysteresisGateReady:             goHysteresis.GateReady,
			GoOperationalHysteresisGateReason:            goHysteresis.GateReason,
			GoReadinessState:                             goReadiness.State,
			GoReadinessReason:                            goReadiness.Reason,
			GoReadinessBlockingGate:                      goReadiness.BlockingGate,
			GoReadinessSourceVersion:                     goReadinessSourceVersion,
			GoDF11VerificationState:                      snap.GoDF11VerificationState,
			GoDF11VerificationReason:                     snap.GoDF11VerificationReason,
			GoDF11VerificationConfidence:                 snap.GoDF11VerificationConfidence,
			GoDF11VerificationSampleCount:                uint16(minInt(snap.GoDF11VerificationSampleCount, 65535)),
			GoDF11VerificationWindowS:                    positiveFloatPtr(&snap.GoDF11VerificationWindowS),
			GoDF11VerificationBaseAlignmentScore:         floatPtr(&snap.GoDF11VerificationBaseAlignmentScore),
			GoDF11VerificationCandidateAlignmentScore:    floatPtr(&snap.GoDF11VerificationCandidateAlignmentScore),
			GoDF11VerificationScoreDelta:                 floatPtr(&snap.GoDF11VerificationScoreDelta),
			GoDF11VerificationAlignmentDelta:             floatPtr(&snap.GoDF11VerificationAlignmentDelta),
			GoDF11VerificationBaseOnTimeCount:            uint16(minInt(snap.GoDF11VerificationBaseOnTimeCount, 65535)),
			GoDF11VerificationCandidateOnTimeCount:       uint16(minInt(snap.GoDF11VerificationCandidateOnTimeCount, 65535)),
			GoDF11VerificationBaseResidualSpreadDeg:      floatPtr(&snap.GoDF11VerificationBaseResidualSpreadDeg),
			GoDF11VerificationCandidateResidualSpreadDeg: floatPtr(&snap.GoDF11VerificationCandidateResidualSpreadDeg),
			GoDF11VerificationCandidateBetterThanBase:    snap.GoDF11VerificationCandidateBetterThanBase,
			QualityStatusAtEval:                          snapQualityStatusAtEval(snapPtr),
			ExportedRotationStatusAtQualityEval:          snapExportedRotationStatusAtQualityEval(snapPtr),
			HasBasePeriodAtQualityEval:                   snapHasBasePeriodAtQualityEval(snapPtr),
			QualityFormulaPath:                           snapQualityFormulaPath(snapPtr),
			QualityStatusMismatch:                        snapQualityStatusMismatch(snapPtr),
			QualityExpectedFromExportedStatus:            snapQualityExpectedFromExportedStatus(snapPtr),
			GoDiagnosticSyncQuality:                      snapGoDiagnosticSyncQuality(snapPtr),
			QualityEvalSeq:                               snapQualityEvalSeq(snapPtr),
			QualityEvalAgeS:                              snapQualityEvalAgeS(snapPtr),
			QualityDemotedDFPeriodDisagree:               snapQualityDemotedDFPeriodDisagree(snapPtr),
			QualityDemotedDFPeriodDisagreeReason:         snapQualityDemotedDFPeriodDisagreeReason(snapPtr),
			QualityOriginalStatus:                        snapQualityOriginalStatus(snapPtr),
			QualityEffectiveStatus:                       snapQualityEffectiveStatus(snapPtr),
			QualityOriginalValue:                         snapQualityOriginalValue(snapPtr),
			QualityEffectiveValue:                        snapQualityEffectiveValue(snapPtr),
			Operational:                                  operational,
			NBurstRecords:                                nBurstRecords,
			LastUpdated:                                  updatedAt,
			Revision:                                     rev,
		}
		e.writer.SendIIDState(msg)
	} else {
		msg := &protocol.IIDStateCompact{
			MsgType:                                protocol.MsgIIDState,
			IID:                                    iidNum,
			PeriodS:                                periodS,
			RPM:                                    rpmMsg,
			Status:                                 status,
			RefICAO:                                refICAO,
			SyncQuality:                            syncQuality,
			SyncStatePresent:                       syncPresent,
			SyncStateUsable:                        syncUsable,
			SyncPeriodS:                            syncPeriodS,
			SyncPhaseEpochUS:                       syncPhaseEpochUS,
			SyncPhaseOffsetDeg:                     syncPhaseOffsetDeg,
			SyncJitterDeg:                          syncJitterDeg,
			SyncResidualEMA:                        syncResidualEMA,
			SyncLastResidual:                       syncLastResidual,
			SyncNFrames:                            syncNFrames,
			SyncNRejected:                          syncNRejected,
			SyncHoldover:                           syncHoldover,
			PeriodSource:                           snapPeriodSource(snapPtr),
			BasePeriodS:                            snapBasePeriod(snapPtr),
			PeriodDeltaS:                           snapPeriodDelta(snapPtr),
			EffectivePeriodS:                       snapEffectivePeriod(snapPtr),
			RefinedState:                           snap.RefinedState,
			RefinedStateReason:                     snap.RefinedStateReason,
			CandidateDeltaS:                        floatPtr(&snap.CandidateDeltaS),
			CandidateEffectivePeriodS:              positiveFloatPtr(&snap.CandidateEffectivePeriodS),
			LockedDeltaS:                           floatPtr(&snap.LockedDeltaS),
			LockedEffectivePeriodS:                 positiveFloatPtr(&snap.LockedEffectivePeriodS),
			DriftDeltaS:                            floatPtr(&snap.DriftDeltaS),
			OperationalEffectivePeriodS:            positiveFloatPtr(&snap.OperationalEffectivePeriodS),
			OperationalPeriodSource:                snap.OperationalPeriodSource,
			CandidateDeltaDrivesOperationalPeriod:  snap.CandidateDeltaDrivesOperationalPeriod,
			RefinedLockAcquired:                    snap.RefinedLockAcquired,
			RefinedLockLost:                        snap.RefinedLockLost,
			RefinedLockReason:                      snap.RefinedLockReason,
			RefinedLockLostReason:                  snap.RefinedLockLostReason,
			CandidateInternalGateFirstFailed:       snap.CandidateInternalGateFirstFailed,
			CandidateLockEligible:                  snap.CandidateLockEligible,
			HoldoverReason:                         snapHoldoverReason(snapPtr),
			LastUpdateEpochRejectReason:            snapLastUpdateEpochRejectReason(snapPtr),
			LastUpdateEpochOutcome:                 snapLastUpdateEpochOutcome(snapPtr),
			GoSyncUnusableReason:                   snapGoSyncUnusableReason(snapPtr),
			GoHoldoverActive:                       snap.SyncHoldover,
			GoHoldoverReason:                       snap.HoldoverReason,
			GoReacquireExitDecision:                snap.ReacquireExitDecision,
			GoReacquireExitDecisionReason:          snap.ReacquireExitDecisionReason,
			GoReacquireFirstFailedGate:             snap.ReacquireFirstFailedGate,
			GoReacquireRefPositionPresent:          snap.ReacquireRefPositionPresent,
			GoReacquireRefPosAgeS:                  goReacquireRefPosAgeS,
			GoReacquireRefPosAgeLimitS:             positiveFloatPtr(&snap.ReacquireRefPosAgeLimitS),
			GoReacquireRefPosFresh:                 snap.ReacquireRefPosFresh,
			GoOperationalReadyStreak:               uint16(minInt(goHysteresis.ReadyStreak, 65535)),
			GoOperationalPromotionThreshold:        uint16(minInt(goHysteresis.PromotionThreshold, 65535)),
			GoOperationalHysteresisDecision:        goHysteresis.Decision,
			GoOperationalHysteresisReason:          goHysteresis.Reason,
			GoOperationalHysteresisBlocking:        goHysteresis.Blocking,
			GoOperationalHysteresisRequiredConsec:  uint16(minInt(goHysteresis.RequiredConsec, 65535)),
			GoOperationalHysteresisCurrentConsec:   uint16(minInt(goHysteresis.CurrentConsec, 65535)),
			GoOperationalHysteresisGateReady:       goHysteresis.GateReady,
			GoOperationalHysteresisGateReason:      goHysteresis.GateReason,
			GoReadinessState:                       goReadiness.State,
			GoReadinessReason:                      goReadiness.Reason,
			GoReadinessBlockingGate:                goReadiness.BlockingGate,
			GoReadinessSourceVersion:               goReadinessSourceVersion,
			GoDF11VerificationState:                snap.GoDF11VerificationState,
			GoDF11VerificationReason:               snap.GoDF11VerificationReason,
			GoDF11VerificationConfidence:           snap.GoDF11VerificationConfidence,
			GoDF11VerificationSampleCount:          uint16(minInt(snap.GoDF11VerificationSampleCount, 65535)),
			GoDF11VerificationScoreDelta:           floatPtr(&snap.GoDF11VerificationScoreDelta),
			GoDF11VerificationBaseOnTimeCount:      uint16(minInt(snap.GoDF11VerificationBaseOnTimeCount, 65535)),
			GoDF11VerificationCandidateOnTimeCount: uint16(minInt(snap.GoDF11VerificationCandidateOnTimeCount, 65535)),
			Operational:                            operational,
			NBurstRecords:                          nBurstRecords,
			LastUpdated:                            updatedAt,
			Revision:                               rev,
		}
		e.writer.Send(msg)
	}

	slog.Debug("radar-core: IID_STATE emitted",
		"iid", iidNum,
		"status", status,
		"period_s", periodS,
		"n_records", nBurstRecords,
		"sync_present", syncPresent,
		"revision", rev,
	)
}

func snapBasePeriod(snap *iid.DebugSnapshot) *float64 {
	if snap.BasePeriodS <= 0 {
		return nil
	}
	return &snap.BasePeriodS
}

func snapPeriodDelta(snap *iid.DebugSnapshot) *float64 {
	return &snap.PeriodDeltaS
}

func snapEffectivePeriod(snap *iid.DebugSnapshot) *float64 {
	if snap.EffectivePeriodS <= 0 {
		return nil
	}
	return &snap.EffectivePeriodS
}

func snapPeriodSource(snap *iid.DebugSnapshot) string {
	return snap.PeriodSource
}

func snapPeriodAgrees(snap *iid.DebugSnapshot) bool {
	return snap.PeriodAgreesWithDF
}

func snapResidualSlope(snap *iid.DebugSnapshot) *float64 {
	return &snap.ResidualSlopeDegPerS
}

func snapPeriodRefineStatus(snap *iid.DebugSnapshot) string {
	return snap.PeriodRefinementStatus
}

func snapPeriodRejectReason(snap *iid.DebugSnapshot) string {
	return snap.PeriodRejectReason
}
func snapResidualSlopeEMA(snap *iid.DebugSnapshot) *float64 {
	return &snap.ResidualSlopeEMADegPerS
}
func snapResidualSlopeStd(snap *iid.DebugSnapshot) *float64 {
	return &snap.ResidualSlopeStdDegPerS
}
func snapProposedDelta(snap *iid.DebugSnapshot) *float64 {
	return &snap.ProposedDeltaS
}
func snapAppliedDelta(snap *iid.DebugSnapshot) *float64 {
	return &snap.AppliedDeltaS
}
func snapLastSlewLimited(snap *iid.DebugSnapshot) bool { return snap.LastSlewLimited }
func snapLastHardBound(snap *iid.DebugSnapshot) bool   { return snap.LastHardBound }
func snapHardBoundReason(snap *iid.DebugSnapshot) string {
	return snap.HardBoundReason
}
func snapHardBoundLimitS(snap *iid.DebugSnapshot) *float64 {
	return &snap.HardBoundLimitS
}
func snapHardBoundLimitPPM(snap *iid.DebugSnapshot) *float64 {
	return &snap.HardBoundLimitPPM
}
func snapRequestedDeltaS(snap *iid.DebugSnapshot) *float64 {
	return &snap.RequestedDeltaS
}
func snapRequestedDeltaPPM(snap *iid.DebugSnapshot) *float64 {
	return &snap.RequestedDeltaPPM
}
func snapCurrentDeltaS(snap *iid.DebugSnapshot) *float64 {
	return &snap.CurrentDeltaS
}
func snapCurrentDeltaPPM(snap *iid.DebugSnapshot) *float64 {
	return &snap.CurrentDeltaPPM
}
func snapDeltaToBaseS(snap *iid.DebugSnapshot) *float64 {
	return &snap.DeltaToBaseS
}
func snapDeltaToBasePPM(snap *iid.DebugSnapshot) *float64 {
	return &snap.DeltaToBasePPM
}
func snapDFBasePeriodS(snap *iid.DebugSnapshot) *float64 {
	return &snap.DFBasePeriodS
}
func snapPeriodDisagreementS(snap *iid.DebugSnapshot) *float64 {
	return &snap.PeriodDisagreementS
}
func snapPeriodDisagreementPPM(snap *iid.DebugSnapshot) *float64 {
	return &snap.PeriodDisagreementPPM
}
func snapFitObservationCount(snap *iid.DebugSnapshot) uint16 {
	v := snap.FitObservationCount
	if v < 0 {
		return 0
	}
	if v > math.MaxUint16 {
		return math.MaxUint16
	}
	return uint16(v)
}
func snapFitSpanS(snap *iid.DebugSnapshot) *float64 { return &snap.FitSpanS }
func snapFitICAOCount(snap *iid.DebugSnapshot) uint16 {
	v := snap.FitICAOCount
	if v < 0 {
		return 0
	}
	if v > math.MaxUint16 {
		return math.MaxUint16
	}
	return uint16(v)
}
func snapFitPerICAOMin(snap *iid.DebugSnapshot) uint16 {
	v := snap.FitObservationsPerICAOMin
	if v < 0 {
		return 0
	}
	if v > math.MaxUint16 {
		return math.MaxUint16
	}
	return uint16(v)
}
func snapFitPerICAOMedian(snap *iid.DebugSnapshot) *float64 {
	return &snap.FitObservationsPerICAOMedian
}
func snapFitPerICAOMax(snap *iid.DebugSnapshot) uint16 {
	v := snap.FitObservationsPerICAOMax
	if v < 0 {
		return 0
	}
	if v > math.MaxUint16 {
		return math.MaxUint16
	}
	return uint16(v)
}
func snapFitRetentionWindowS(snap *iid.DebugSnapshot) *float64 {
	return &snap.FitRetentionWindowS
}
func snapFitGlobalCapHit(snap *iid.DebugSnapshot) bool { return snap.FitGlobalCapHit }
func snapFitLastEvictionReason(snap *iid.DebugSnapshot) string {
	return snap.FitLastEvictionReason
}
func snapFitInlierRatio(snap *iid.DebugSnapshot) *float64 {
	if snap.FitInlierRatio < 0.0 {
		return nil // sentinel for "no data" — Python maps to None
	}
	return &snap.FitInlierRatio
}
func snapSuspiciousICAOCount(snap *iid.DebugSnapshot) uint16 {
	v := snap.SuspiciousICAOCount
	if v < 0 {
		return 0
	}
	if v > math.MaxUint16 {
		return math.MaxUint16
	}
	return uint16(v)
}
func snapSuspiciousICAOLastReason(snap *iid.DebugSnapshot) string {
	return snap.SuspiciousICAOLastReason
}
func snapFitEpochID(snap *iid.DebugSnapshot) uint32 {
	v := snap.FitEpochID
	if v > math.MaxUint32 {
		return math.MaxUint32
	}
	return uint32(v)
}
func snapFitEpochStartedUnix(snap *iid.DebugSnapshot) *float64 {
	return &snap.FitEpochStartedUnix
}
func snapFitEpochResetReason(snap *iid.DebugSnapshot) string {
	return snap.FitEpochResetReason
}
func snapFitEpochObservationCount(snap *iid.DebugSnapshot) uint16 {
	v := snap.FitEpochObservationCount
	if v < 0 {
		return 0
	}
	if v > math.MaxUint16 {
		return math.MaxUint16
	}
	return uint16(v)
}
func snapFitEpochSpanS(snap *iid.DebugSnapshot) *float64 {
	return &snap.FitEpochSpanS
}
func snapFitDroppedOnEpochReset(snap *iid.DebugSnapshot) uint32 {
	v := snap.FitDroppedOnEpochReset
	if v < 0 {
		return 0
	}
	if v > math.MaxUint32 {
		return math.MaxUint32
	}
	return uint32(v)
}
func snapFitSegmentCount(snap *iid.DebugSnapshot) uint32 {
	v := snap.FitSegmentCount
	if v > math.MaxUint32 {
		return math.MaxUint32
	}
	return uint32(v)
}
func snapSlopeSignConvention(snap *iid.DebugSnapshot) string {
	return snap.SlopeSignConvention
}
func snapHoldoverReason(snap *iid.DebugSnapshot) string { return snap.HoldoverReason }
func snapHoldoverCount(snap *iid.DebugSnapshot, reason string) uint32 {
	var v uint64
	switch reason {
	case "quality_gate_failed":
		v = snap.HoldoverQualityGateFailed
	case "missing_df_base_period":
		v = snap.HoldoverMissingDFBasePeriod
	case "hard_residual_reject":
		v = snap.HoldoverHardResidualReject
	case "no_reference":
		v = snap.HoldoverNoReference
	case "stale_reference_position":
		v = snap.HoldoverStaleReferencePosition
	case "period_disagreement":
		v = snap.HoldoverPeriodDisagreement
	case "insufficient_aircraft":
		v = snap.HoldoverInsufficientAircraft
	case "no_dominant_family":
		v = snap.HoldoverNoDominantFamily
	case "sync_state_missing":
		v = snap.HoldoverSyncStateMissing
	}
	if v > math.MaxUint32 {
		return math.MaxUint32
	}
	return uint32(v)
}
func snapUpdateEpochAttempts(snap *iid.DebugSnapshot) uint32 {
	v := snap.UpdateEpochAttempts
	if v > math.MaxUint32 {
		return math.MaxUint32
	}
	return uint32(v)
}
func snapUpdateEpochAccepts(snap *iid.DebugSnapshot) uint32 {
	v := snap.UpdateEpochAccepts
	if v > math.MaxUint32 {
		return math.MaxUint32
	}
	return uint32(v)
}
func snapUpdateEpochRejects(snap *iid.DebugSnapshot) uint32 {
	v := snap.UpdateEpochRejects
	if v > math.MaxUint32 {
		return math.MaxUint32
	}
	return uint32(v)
}
func snapLastUpdateEpochRejectReason(snap *iid.DebugSnapshot) string {
	return snap.LastUpdateEpochRejectReason
}
func snapLastUpdateEpochNAircraft(snap *iid.DebugSnapshot) uint16 {
	v := snap.LastUpdateEpochNAircraft
	if v < 0 {
		return 0
	}
	if v > math.MaxUint16 {
		return math.MaxUint16
	}
	return uint16(v)
}
func snapLastUpdateEpochRefPosAgeS(snap *iid.DebugSnapshot) *float64 {
	return &snap.LastUpdateEpochRefPosAgeS
}
func snapLastUpdateEpochRefICAO(snap *iid.DebugSnapshot) *uint32 {
	if snap.LastUpdateEpochRefICAO == 0 {
		return nil
	}
	return &snap.LastUpdateEpochRefICAO
}
func snapLastUpdateEpochResidualDeg(snap *iid.DebugSnapshot) *float64 {
	return &snap.LastUpdateEpochResidualDeg
}
func snapLastUpdateEpochPredictedDeg(snap *iid.DebugSnapshot) *float64 {
	return &snap.LastUpdateEpochPredictedDeg
}
func snapLastUpdateEpochObservedDeg(snap *iid.DebugSnapshot) *float64 {
	return &snap.LastUpdateEpochObservedDeg
}
func snapLastUpdateEpochOutcome(snap *iid.DebugSnapshot) string {
	return snap.LastUpdateEpochOutcome
}
func snapLastUpdateEpochCandidateEpochAgeS(snap *iid.DebugSnapshot) *float64 {
	return &snap.LastUpdateEpochCandidateEpochAgeS
}
func snapPhaseOffsetCandidateRawDeg(snap *iid.DebugSnapshot) *float64 {
	return &snap.LastUpdateEpochPhaseOffsetCandidateRawDeg
}
func snapPhaseOffsetCandidateWrappedDeg(snap *iid.DebugSnapshot) *float64 {
	return &snap.LastUpdateEpochPhaseOffsetCandidateWrappedDeg
}
func snapPhaseOffsetBlendedDeg(snap *iid.DebugSnapshot) *float64 {
	return &snap.LastUpdateEpochPhaseOffsetBlendedDeg
}
func snapPhaseOffsetBlendDeltaDeg(snap *iid.DebugSnapshot) *float64 {
	return &snap.LastUpdateEpochPhaseOffsetBlendDeltaDeg
}
func snapPhaseOffsetDeltaBeforeBlendDeg(snap *iid.DebugSnapshot) *float64 {
	return &snap.LastUpdateEpochPhaseOffsetDeltaBeforeBlendDeg
}
func snapPhaseOffsetDeltaAfterBlendDeg(snap *iid.DebugSnapshot) *float64 {
	return &snap.LastUpdateEpochPhaseOffsetDeltaAfterBlendDeg
}
func snapPhaseOffsetPreviousDeg(snap *iid.DebugSnapshot) *float64 {
	return &snap.LastUpdateEpochPreviousPhaseOffsetDeg
}
func snapPhaseOffsetPreviousFitEpochDeg(snap *iid.DebugSnapshot) *float64 {
	return &snap.LastUpdateEpochPreviousFitEpochPhaseOffsetDeg
}
func snapConsecutiveHardResidualRejects(snap *iid.DebugSnapshot) uint32 {
	v := snap.ConsecutiveHardResidualRejects
	if v > math.MaxUint32 {
		return math.MaxUint32
	}
	return uint32(v)
}
func snapLastAcceptedEpochAgeS(snap *iid.DebugSnapshot) *float64 {
	return &snap.LastAcceptedEpochAgeS
}
func snapSyncEpochAgeS(snap *iid.DebugSnapshot) *float64 {
	return &snap.SyncEpochAgeS
}
func snapCurrentPhaseEpochUS(snap *iid.DebugSnapshot) *float64 {
	if snap.CurrentPhaseEpochUS <= 0 {
		return nil
	}
	return &snap.CurrentPhaseEpochUS
}
func snapCandidateEpochUS(snap *iid.DebugSnapshot) *float64 {
	if snap.CandidateEpochUS <= 0 {
		return nil
	}
	return &snap.CandidateEpochUS
}
func snapSyncReacquiredProvisional(snap *iid.DebugSnapshot) bool {
	return snap.ReacquiredProvisional
}
func snapUpdateEpochRejectCount(snap *iid.DebugSnapshot, reason string) uint32 {
	var v uint64
	switch reason {
	case "quality_gate_failed":
		v = snap.UpdateEpochRejectQualityGate
	case "missing_df_base_period":
		v = snap.UpdateEpochRejectMissingBase
	case "hard_residual_reject":
		v = snap.UpdateEpochRejectHardResidual
	case "no_reference":
		v = snap.UpdateEpochRejectNoReference
	case "stale_reference_position":
		v = snap.UpdateEpochRejectStaleRefPos
	case "insufficient_aircraft":
		v = snap.UpdateEpochRejectInsufficientAC
	}
	if v > math.MaxUint32 {
		return math.MaxUint32
	}
	return uint32(v)
}
func snapUpdateEpochLastStrictGatePass(snap *iid.DebugSnapshot) bool {
	return snap.UpdateEpochLastStrictGatePass
}

func snapReacquireSupportObsCount(snap *iid.DebugSnapshot) uint16 {
	return uint16(snap.ReacquireSupportObservationCount)
}

func snapReacquireSupportICAOCount(snap *iid.DebugSnapshot) uint16 {
	return uint16(snap.ReacquireSupportICAOCount)
}

func snapPhaseOffsetDiscontinuityOldDeg(snap *iid.DebugSnapshot) *float64 {
	return &snap.PhaseOffsetDiscontinuityOldDeg
}

func snapPhaseOffsetDiscontinuityNewDeg(snap *iid.DebugSnapshot) *float64 {
	return &snap.PhaseOffsetDiscontinuityNewDeg
}

func snapPhaseOffsetDiscontinuityDeltaDeg(snap *iid.DebugSnapshot) *float64 {
	return &snap.PhaseOffsetDiscontinuityDeltaDeg
}

func snapPhaseOffsetDiscontinuityThresholdDeg(snap *iid.DebugSnapshot) *float64 {
	return &snap.PhaseOffsetDiscontinuityThresholdDeg
}

func snapPhaseOffsetDiscontinuityFitEpochID(snap *iid.DebugSnapshot) uint32 {
	return uint32(snap.PhaseOffsetDiscontinuityFitEpochID)
}

func snapPhaseOffsetDiscontinuityCurrentEpochUS(snap *iid.DebugSnapshot) *float64 {
	return &snap.PhaseOffsetDiscontinuityCurrentEpochUS
}

func snapPhaseOffsetDiscontinuityCandidateEpochUS(snap *iid.DebugSnapshot) *float64 {
	return &snap.PhaseOffsetDiscontinuityCandidateEpochUS
}

func snapPhaseOffsetDiscontinuityPreviousRefICAO(snap *iid.DebugSnapshot) *uint32 {
	return &snap.PhaseOffsetDiscontinuityPreviousRefICAO
}

func snapPhaseOffsetDiscontinuityCurrentRefICAO(snap *iid.DebugSnapshot) *uint32 {
	return &snap.PhaseOffsetDiscontinuityCurrentRefICAO
}

func snapPhaseOffsetDiscontinuityReferenceChanged(snap *iid.DebugSnapshot) bool {
	return snap.PhaseOffsetDiscontinuityReferenceChanged
}

func snapPhaseOffsetDiscontinuityBasisNote(snap *iid.DebugSnapshot) string {
	return snap.PhaseOffsetDiscontinuityBasisNote
}

func snapWeakFitDiscontinuityIgnoredCount(snap *iid.DebugSnapshot) uint32 {
	v := snap.WeakFitDiscontinuityIgnoredCount
	if v > math.MaxUint32 {
		return math.MaxUint32
	}
	return uint32(v)
}

func snapLastWeakFitDiscontinuityDeltaDeg(snap *iid.DebugSnapshot) *float64 {
	return &snap.LastWeakFitDiscontinuityDeltaDeg
}

func snapLastWeakFitDiscontinuityOldDeg(snap *iid.DebugSnapshot) *float64 {
	return &snap.LastWeakFitDiscontinuityOldDeg
}

func snapLastWeakFitDiscontinuityNewDeg(snap *iid.DebugSnapshot) *float64 {
	return &snap.LastWeakFitDiscontinuityNewDeg
}

func snapLastWeakFitDiscontinuityFitObs(snap *iid.DebugSnapshot) uint16 {
	v := snap.LastWeakFitDiscontinuityFitObs
	if v < 0 {
		return 0
	}
	if v > math.MaxUint16 {
		return math.MaxUint16
	}
	return uint16(v)
}

func snapLastWeakFitDiscontinuityFitICAOs(snap *iid.DebugSnapshot) uint16 {
	v := snap.LastWeakFitDiscontinuityFitICAOs
	if v < 0 {
		return 0
	}
	if v > math.MaxUint16 {
		return math.MaxUint16
	}
	return uint16(v)
}

func snapGoSyncUnusableReason(snap *iid.DebugSnapshot) string {
	return snap.GoSyncUnusableReason
}

func snapGoSyncUsableQualityOK(snap *iid.DebugSnapshot) bool {
	return snap.GoSyncUsableQualityOK
}

func snapGoSyncUsableQualityValue(snap *iid.DebugSnapshot) *float64 {
	return &snap.GoSyncUsableQualityValue
}

func snapGoSyncUsableHoldoverOK(snap *iid.DebugSnapshot) bool {
	return snap.GoSyncUsableHoldoverOK
}

func snapGoSyncUsablePeriodAgrees(snap *iid.DebugSnapshot) bool {
	return snap.GoSyncUsablePeriodAgrees
}

func snapGoSyncUsablePeriodRejectReason(snap *iid.DebugSnapshot) string {
	return snap.GoSyncUsablePeriodRejectReason
}

func snapGoSyncUsableStrictGatePass(snap *iid.DebugSnapshot) bool {
	return snap.GoSyncUsableStrictGatePass
}

func snapQualityStatusAtEval(snap *iid.DebugSnapshot) string {
	return snap.GoDiagnosticStatusAtQualityEval
}

func snapExportedRotationStatusAtQualityEval(snap *iid.DebugSnapshot) string {
	return snap.GoDiagnosticExportedRotationStatus
}

func snapHasBasePeriodAtQualityEval(snap *iid.DebugSnapshot) bool {
	return snap.GoDiagnosticHasBasePeriodAtQualityEval
}

func snapQualityFormulaPath(snap *iid.DebugSnapshot) string {
	return snap.GoDiagnosticQualityFormulaPath
}

func snapQualityStatusMismatch(snap *iid.DebugSnapshot) bool {
	return snap.GoDiagnosticQualityStatusMismatch
}

func snapQualityExpectedFromExportedStatus(snap *iid.DebugSnapshot) *float64 {
	return &snap.GoDiagnosticQualityExpectedFromExportedStatus
}

func snapGoDiagnosticSyncQuality(snap *iid.DebugSnapshot) *float64 {
	return &snap.GoDiagnosticSyncQuality
}

func snapQualityEvalSeq(snap *iid.DebugSnapshot) uint32 {
	v := snap.GoDiagnosticQualityEvalSeq
	if v > math.MaxUint32 {
		return math.MaxUint32
	}
	return uint32(v)
}

func snapQualityEvalAgeS(snap *iid.DebugSnapshot) *float64 {
	return &snap.GoDiagnosticQualityEvalAgeS
}

func snapQualityDemotedDFPeriodDisagree(snap *iid.DebugSnapshot) bool {
	return snap.GoDiagnosticQualityDemotedDFPeriodDisagree
}

func snapQualityDemotedDFPeriodDisagreeReason(snap *iid.DebugSnapshot) string {
	return snap.GoDiagnosticQualityDemotedReason
}

func snapQualityOriginalStatus(snap *iid.DebugSnapshot) string {
	return snap.GoDiagnosticQualityOriginalStatus
}

func snapQualityEffectiveStatus(snap *iid.DebugSnapshot) string {
	return snap.GoDiagnosticQualityEffectiveStatus
}

func snapQualityOriginalValue(snap *iid.DebugSnapshot) *float64 {
	return &snap.GoDiagnosticQualityOriginalValue
}

func snapQualityEffectiveValue(snap *iid.DebugSnapshot) *float64 {
	return &snap.GoDiagnosticQualityEffectiveValue
}

func (e *engine) runFMWorker(stop <-chan struct{}) {
	for {
		select {
		case <-stop:
			return
		case frameMsg := <-e.fmQueue:
			frameResult, state := e.fmState.ProcessFrame(frameMsg)
			if frameResult != nil {
				e.writer.SendFMFrameResult(frameResult)
			}
			if state != nil {
				e.writer.SendFMState(state)
			}
		}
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
			e.analyseAllIIDs()
		}
	}
}

func (e *engine) analyseAllIIDs() {
	e.mapMu.RLock()
	states := make(map[uint8]*iid.IIDState, len(e.states))
	for iidNum, s := range e.states {
		states[iidNum] = s
	}
	e.mapMu.RUnlock()

	for iidNum, s := range states {
		records := s.TakeIfDirty()
		if records == nil {
			continue
		}

		// Rotation model analysis.
		model := iid.AnalyseBurstRecords(records)
		s.ApplyRotation(model)

		// Reference aircraft selection — use the most recent centroid as nowUS.
		nowUS := 0.0
		if len(records) > 0 {
			nowUS = records[len(records)-1].CentroidUS
		}
		s.RefreshReference(records, nowUS, e.positions)

		e.emitIIDState(iidNum, s, uint16(minInt(len(records), 65535)))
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
		state   *iid.IIDState
		acc     *frame.Accumulator
	}
	targets := make([]expiryTarget, 0, len(e.builders))
	for iidNum, builder := range e.builders {
		state := e.states[iidNum]
		acc := e.accumulators[iidNum]
		if state != nil && acc != nil {
			targets = append(targets, expiryTarget{
				iid: iidNum, builder: builder, state: state, acc: acc,
			})
		}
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
		e.processFiredBursts(target.state, target.builder, target.acc, fired)
		if target.builder.ActiveICAOs() == 0 {
			delete(e.burstAnchors, target.iid)
		}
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
			e.mapMu.RLock()
			activeIIDs := len(e.builders)
			e.mapMu.RUnlock()
			writerHealth := e.writer.HealthSnapshot()
			e.writer.SendHealth(&protocol.Health{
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
			})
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
