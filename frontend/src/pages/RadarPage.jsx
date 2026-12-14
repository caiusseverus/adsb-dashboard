/**
 * RadarPage — Passive radar characterisation and positioning.
 *
 * Stage 1 is visual-first:
 *  - select an IID from the summary table
 *  - inspect all ICAOs on that IID against the detected cycle
 *  - use the later sections as secondary context
 */

import { memo, startTransition, useCallback, useEffect, useMemo, useRef, useState } from 'react'
import styles from './RadarPage.module.css'
import CodesPanel from '../components/CodesPanel'
import RadarListPanel from '../components/RadarListPanel'
import { useRadarTracks } from '../hooks/useRadarTracks'
import { attributeReply, beamBearingDeg, burstRadarIndexes, codeRadars, radarTurnUs, timedRadarSite } from '../utils/radarList'
import SweepResidualPanel from '../components/SweepResidualPanel'
import BurstIntervalHistogram from '../components/BurstIntervalHistogram'
import { useTimingEventStream } from '../hooks/useTimingEventStream'
import { selectTimingEventWindow, useTimingEventBuffer } from '../hooks/useTimingEventBuffer'
import {
  MESSAGE_FIELD_RENDER_HOLDBACK_US,
  selectMessageFieldEvents,
} from '../utils/messageField'
import { destinationPoint } from '../utils/geo'
import { describeEventLosses, describeRadarOff } from '../utils/radarEventLosses'
import {
  humanizeSyncReason,
  formatAuthorityLabel,
  collectBlockingHandoffGates,
  authorityModeLabel,
  getOperationalPeriodTriple,
  isFiniteValue,
  fmtNumber,
  selectCurrentSyncState,
  isWindowedPopulationAnchorMismatch,
  formatHardResidualRejectCounters,
  formatOperationalBlocker,
  classifyResidualDiagnosticRow,
  summarizeResidualDiagnostics,
} from '../utils/radarSync'
import {
  buildResidualChartViewModel,
  downsampleScatterByPixel,
  residualTimeTicks,
} from '../utils/radarChartView'

const API_BASE = import.meta.env.PROD ? '' : 'http://localhost:8000'
const RADAR_SYNC_WS_BASE = import.meta.env.PROD
  ? `${window.location.protocol === 'https:' ? 'wss' : 'ws'}://${window.location.host}`
  : 'ws://localhost:8000'
const BURST_SYNC_POLL_MS = 1500
const RADAR_ATTRIBUTION_POLL_MS = 10_000
const NO_RADARS = []
const NO_RADAR_COLOUR = '#8b949e'
const RADAR_LIVE_STALE_MS = 7500
const RADAR_LIVE_FALLBACK_CHECK_MS = 1000
const RADAR_LIVE_FALLBACK_POLL_MS = 5000
const RADAR_SYNC_SCHEMA_VERSION = 1
const RADAR_SYNC_STALE_MS = 2500
const RADAR_SYNC_FALLBACK_CHECK_MS = 1000
const RADAR_SYNC_FALLBACK_POLL_MS = 5000
const BURST_SYNC_ALIGNMENT_WINDOW_S = 300
const CHART_BURST_POINTS_PER_PIXEL = 2
const CHART_DF11_POINTS_PER_PIXEL = 1
const CHART_MIN_BURST_POINTS = 480
const CHART_MAX_BURST_POINTS = 2400
const CHART_MIN_DF11_POINTS = 240
const CHART_MAX_DF11_POINTS = 1200
const POSITION_VERIFICATION_ON_TIME_THRESHOLD_DEG = 6
const RADAR_FIELD_PERSISTENCE_US = 3_000_000
const RADAR_FIELD_BUFFER_MAX = 60_000
const RADAR_FIELD_AXIS_HEADROOM = 1.08
const RADAR_FIELD_AXIS_SHRINK_HOLD_MS = 45_000
const RADAR_FIELD_AXIS_SHRINK_TIME_CONSTANT_MS = 12_000
const BURST_SYNC_VIEW_MODE_RESIDUALS = 'burst_sync_residuals'
const BURST_SYNC_VIEW_MODE_LEGACY = 'legacy_live_df_alignment'
const BURST_SYNC_VIEW_MODE_HISTOGRAM = 'burst_interval_histogram'
const RESIDUAL_BASIS_RECORDED_EVENT = 'recorded_event_basis'
const RESIDUAL_BASIS_COMPACT_BOOTSTRAP = 'compact_bootstrap'
const RESIDUAL_BASIS_RUNTIME_EFFECTIVE = 'runtime_effective'
const RESIDUAL_BASIS_GO_RUNTIME_DIAGNOSTIC = 'go_runtime_diagnostic'
const RESIDUAL_CHART_MODE_RECORDED = 'recorded'
const RESIDUAL_CHART_MODE_RECOMPUTED = 'recomputed'
const RADAR_WORKSPACE_OPERATOR = 'operator'
const RADAR_WORKSPACE_DIAGNOSTICS = 'diagnostics'
function getRadarPageMetricsStore() {
  if (typeof window === 'undefined') return null
  if (!window.__RADAR_PAGE_REQUEST_METRICS__) {
    window.__RADAR_PAGE_REQUEST_METRICS__ = {
      requests: {},
      streams: {},
      recent: [],
    }
  }
  return window.__RADAR_PAGE_REQUEST_METRICS__
}

function recordRadarPageRequest(endpoint, trigger, status, startedAt, meta = {}) {
  const store = getRadarPageMetricsStore()
  if (!store || !endpoint) return
  const bucket = store.requests[endpoint] ?? {
    started: 0,
    completed: 0,
    aborted: 0,
    failed: 0,
    inflight: 0,
    maxInflight: 0,
    cached: 0,
    recomputed: 0,
    triggers: {},
    lastStatus: null,
    lastDurationMs: null,
    lastMeta: null,
  }
  if (status === 'start') {
    bucket.started += 1
    bucket.inflight += 1
    bucket.maxInflight = Math.max(bucket.maxInflight, bucket.inflight)
  } else {
    bucket.inflight = Math.max(0, bucket.inflight - 1)
    if (status === 'completed') bucket.completed += 1
    else if (status === 'aborted') bucket.aborted += 1
    else bucket.failed += 1
  }
  if (trigger) {
    bucket.triggers[trigger] = (bucket.triggers[trigger] ?? 0) + 1
  }
  if (meta.cached === true) bucket.cached += 1
  if (meta.cached === false) bucket.recomputed += 1
  bucket.lastStatus = status
  bucket.lastDurationMs = startedAt != null ? Math.round(performance.now() - startedAt) : null
  bucket.lastMeta = meta
  store.requests[endpoint] = bucket
  store.recent.push({
    kind: 'request',
    endpoint,
    trigger,
    status,
    durationMs: bucket.lastDurationMs,
    at: Date.now(),
    ...meta,
  })
  if (store.recent.length > 100) {
    store.recent.splice(0, store.recent.length - 100)
  }
}

function recordRadarPageStream(endpoint, event, meta = {}) {
  const store = getRadarPageMetricsStore()
  if (!store || !endpoint) return
  const bucket = store.streams[endpoint] ?? {
    opens: 0,
    closes: 0,
    messages: 0,
    heartbeats: 0,
    lastEvent: null,
    lastMeta: null,
  }
  if (event === 'open') bucket.opens += 1
  else if (event === 'close') bucket.closes += 1
  else if (event === 'message') bucket.messages += 1
  else if (event === 'heartbeat') bucket.heartbeats += 1
  bucket.lastEvent = event
  bucket.lastMeta = meta
  store.streams[endpoint] = bucket
}

async function trackedRadarFetchJson(url, { endpoint, trigger, signal, ...options } = {}) {
  const startedAt = performance.now()
  recordRadarPageRequest(endpoint, trigger, 'start', startedAt)
  try {
    const response = await fetch(url, { ...options, signal })
    if (!response.ok) {
      recordRadarPageRequest(endpoint, trigger, 'failed', startedAt, { httpStatus: response.status })
      return null
    }
    const payload = await response.json()
    let schemaMismatch = false
    let schemaMismatchReason = null
    if (
      endpoint === 'iid_sync_snapshot'
      && (payload?.type !== 'radar_sync' || payload?.schema_version !== RADAR_SYNC_SCHEMA_VERSION)
    ) {
      schemaMismatch = true
      schemaMismatchReason = 'expected_radar_sync_v1'
    } else if (endpoint === 'iid_position_accumulation' && !Array.isArray(payload?.frame_positions)) {
      schemaMismatch = true
      schemaMismatchReason = 'missing_frame_positions_array'
    } else if (endpoint === 'iid_timeline' && !Array.isArray(payload?.icaos)) {
      schemaMismatch = true
      schemaMismatchReason = 'missing_icaos_array'
    }
    if (schemaMismatch) {
      console.warn('RadarPage schema mismatch', { endpoint, url, schemaMismatchReason, payload })
    }
    const payloadCount = (
      Array.isArray(payload?.frames) ? payload.frames.length
        : Array.isArray(payload?.observations) ? payload.observations.length
          : Array.isArray(payload?.icaos) ? payload.icaos.length
            : Array.isArray(payload?.frame_positions) ? payload.frame_positions.length
              : (typeof payload?.n_frames === 'number' ? payload.n_frames
                : (typeof payload?.frame_position_count === 'number' ? payload.frame_position_count : null))
    )
    if (schemaMismatch) {
      recordRadarPageRequest(endpoint, trigger, 'failed', startedAt, {
        httpStatus: response.status,
        url,
        schemaMismatch: true,
        schemaMismatchReason,
        payloadSequence: payload?.sequence ?? null,
        payloadTimestamp: payload?.server_ts ?? payload?.last_updated ?? null,
        payloadCount,
      })
      return null
    }
    recordRadarPageRequest(endpoint, trigger, 'completed', startedAt, {
      httpStatus: response.status,
      url,
      cached: payload?.transport?.cached,
      schemaMismatch,
      schemaMismatchReason,
      payloadSequence: payload?.sequence ?? null,
      payloadTimestamp: payload?.server_ts ?? payload?.last_updated ?? null,
      payloadCount,
      payloadEmpty: Array.isArray(payload?.observations) ? payload.observations.length === 0 : null,
    })
    return payload
  } catch (error) {
    const aborted = signal?.aborted || error?.name === 'AbortError'
    recordRadarPageRequest(endpoint, trigger, aborted ? 'aborted' : 'failed', startedAt)
    return null
  }
}

function statusColor(status) {
  switch (status) {
    case 'SINGLE_RADAR': return '#3fb950'
    case 'LIKELY_SINGLE': return '#d29922'
    case 'MULTI_RADAR': return '#ff7b72'
    case 'CHECK_MULTI': return '#d29922'
    default: return '#484f58'
  }
}


function useRadarLiveStream() {
  const [iidMap, setIidMap] = useState({})

  useEffect(() => {
    let ws = null
    let closed = false
    let retryTimeout = null
    let streamRevision = 0
    let lastStreamMessageAt = 0
    let lastFallbackAttemptAt = 0
    let fallbackInFlight = false
    const controller = new AbortController()

    async function pollFallback(force = false) {
      if (closed || fallbackInFlight) return
      const now = performance.now()
      if (!force && now - lastStreamMessageAt < RADAR_LIVE_STALE_MS) return
      if (!force && now - lastFallbackAttemptAt < RADAR_LIVE_FALLBACK_POLL_MS) return
      fallbackInFlight = true
      lastFallbackAttemptAt = now
      const streamRevisionAtRequest = streamRevision
      try {
        const payload = await trackedRadarFetchJson(`${API_BASE}/api/radar/live/latest`, {
          endpoint: 'radar_live_latest',
          trigger: 'radar_live_fallback_poll',
          signal: controller.signal,
        })
        const iids = Array.isArray(payload?.iids) ? payload.iids : []
        if (closed || streamRevision !== streamRevisionAtRequest) return
        setIidMap(Object.fromEntries(iids.map(entry => [entry.iid, entry])))
      } finally {
        fallbackInFlight = false
      }
    }

    function connect() {
      if (closed) return
      ws = new WebSocket(`${RADAR_SYNC_WS_BASE}/ws/radar/live`)

      ws.onmessage = event => {
        try {
          const msg = JSON.parse(event.data)
          if (msg.type === 'radar_live_heartbeat') {
            streamRevision += 1
            lastStreamMessageAt = performance.now()
            return
          }
          if (msg.type !== 'radar_live') return
          streamRevision += 1
          lastStreamMessageAt = performance.now()
          const iids = Array.isArray(msg.iids) ? msg.iids : []
          setIidMap(Object.fromEntries(iids.map(entry => [entry.iid, entry])))
        } catch {}
      }

      ws.onclose = () => {
        if (!closed) {
          pollFallback(true)
          retryTimeout = setTimeout(connect, 3000)
        }
      }
    }

    connect()
    pollFallback(true)
    const fallbackInterval = setInterval(pollFallback, RADAR_LIVE_FALLBACK_CHECK_MS)
    return () => {
      closed = true
      controller.abort()
      clearTimeout(retryTimeout)
      clearInterval(fallbackInterval)
      ws?.close()
    }
  }, [])

  const rows = useMemo(
    () => Object.values(iidMap).sort((a, b) => a.iid - b.iid).map(entry => {
      const loc = entry.localiser ?? {}
      const syncCoherent = entry.sync?.fit_support_count ?? null
      const syncResidual = entry.sync?.fit_reject_count ?? null
      const syncTotal = syncCoherent != null && syncResidual != null ? syncCoherent + syncResidual : null
      return {
        iid: entry.iid,
        status: entry.status,
        effective_period_s: entry.sync?.effective_period_s ?? null,
        base_period_s: entry.sync?.base_period_s ?? null,
        period_delta_s: entry.sync?.period_delta_s ?? null,
        period_authority: entry.sync?.period_authority ?? null,
        period_source: entry.sync?.period_source ?? null,
        period_refinement_status: entry.sync?.period_refinement_status ?? null,
        sync_authority: entry.sync?.sync_authority ?? null,
        phase_authority: entry.sync?.phase_authority ?? null,
        period_std_s: entry.period_std_s,
        rpm: entry.rpm,
        last_updated: entry.last_updated,
        ref_icao: entry.ref_icao,
        display_lat: loc.lat,
        display_lon: loc.lon,
        display_source: loc.source,
        display_place: loc.place ?? null,
        site_verified: loc.verified === true,
        manual_lat: loc.source === 'manual' ? loc.lat : null,
        manual_lon: loc.source === 'manual' ? loc.lon : null,
        manual_note: entry.manual_note,
        unresolvable_reason: entry.unresolvable_reason,
        sync: entry.sync,
        quality_pct: syncTotal != null && syncTotal > 0 ? Math.round(100 * syncCoherent / syncTotal) : null,
        quality_coherent: syncCoherent,
        quality_residual: syncResidual,
        quality_low_sample: syncTotal != null && syncTotal < 3,
      }
    }),
    [iidMap],
  )

  return { rows }
}

function smoothAxisMax(nextTarget, axisState, nowMs) {
  const safeTarget = Math.max(1, nextTarget)
  if (!axisState || !Number.isFinite(axisState.value) || axisState.value <= 0) {
    return { value: safeTarget, belowSinceMs: null, lastSampleMs: nowMs }
  }

  const previousValue = axisState.value
  const lastSampleMs = Number.isFinite(axisState.lastSampleMs) ? axisState.lastSampleMs : nowMs

  if (safeTarget >= previousValue) {
    return { value: safeTarget, belowSinceMs: null, lastSampleMs: nowMs }
  }

  const belowSinceMs = Number.isFinite(axisState.belowSinceMs) ? axisState.belowSinceMs : nowMs
  if (nowMs - belowSinceMs < RADAR_FIELD_AXIS_SHRINK_HOLD_MS) {
    return { value: previousValue, belowSinceMs, lastSampleMs: nowMs }
  }

  const deltaMs = Math.max(0, nowMs - lastSampleMs)
  const shrinkFraction = 1 - Math.exp(-deltaMs / RADAR_FIELD_AXIS_SHRINK_TIME_CONSTANT_MS)
  const nextValue = previousValue - (previousValue - safeTarget) * shrinkFraction
  return { value: nextValue, belowSinceMs, lastSampleMs: nowMs }
}

function useRadarStatus() {
  const [receiverPosition, setReceiverPosition] = useState(null)
  const [eventLosses, setEventLosses] = useState(null)
  const [radarOff, setRadarOff] = useState(null)

  useEffect(() => {
    const controller = new AbortController()
    async function fetchStatus() {
      const d = await trackedRadarFetchJson(`${API_BASE}/api/status`, {
        endpoint: 'status',
        trigger: 'page_load_or_poll',
        signal: controller.signal,
      })
      const lat = d?.config?.receiver_lat
      const lon = d?.config?.receiver_lon
      if (controller.signal.aborted) return
      if (lat != null && lon != null) setReceiverPosition({ lat, lon })
      if (d?.radar_core?.event_losses) setEventLosses(d.radar_core.event_losses)
      if (d) setRadarOff(describeRadarOff(d.radar_core))
    }
    fetchStatus()
    const id = setInterval(fetchStatus, 60_000)
    return () => {
      controller.abort()
      clearInterval(id)
    }
  }, [])

  return { receiverPosition, eventLosses, radarOff }
}

function EventLossNotice({ losses }) {
  const summary = describeEventLosses(losses)
  if (!summary) return null
  return (
    <div className={styles.eventLossNotice} role="status">
      <strong>{summary.title}</strong>
      <span>{summary.detail}</span>
    </div>
  )
}

/** Shared hook: fetch sweep frames for an IID, polling every 10s. */
function useSweepFrames(iid) {
  const [data, setData] = useState(null)

  useEffect(() => {
    if (iid == null) { setData(null); return }
    const controller = new AbortController()
    async function poll() {
      const d = await trackedRadarFetchJson(`${API_BASE}/api/radar/iids/${iid}/sweep-frames`, {
        endpoint: 'iid_sweep_frames',
        trigger: 'iid_change_or_poll',
        signal: controller.signal,
      })
      if (!controller.signal.aborted && d) setData(d)
    }
    poll()
    const id = setInterval(poll, 2_000)
    return () => { controller.abort(); clearInterval(id) }
  }, [iid])

  return data
}

// The page's shared radar list (useRadarTracks), refreshed often enough that each radar's beam
// model stays current: the timed radar's site and every confirmed radar on the code. failed and
// loaded say whether the list could be read, so "no radar timed" is only said when it was.
function useCodeRadars(iid) {
  const { radars, failed, loadedAt } = useRadarTracks()
  return useMemo(() => ({
    timedSite: timedRadarSite(radars, iid), radars: codeRadars(radars, iid), loaded: radars != null, failed, loadedAt,
  }), [radars, iid, failed, loadedAt])
}

function useIidSyncSnapshot(iid, windowS, debugLimit = 120) {
  const [data, setData] = useState(null)
  const [status, setStatus] = useState({
    connected: false,
    mode: 'idle',
    lastUpdateAt: null,
    sequence: null,
    fallback: false,
  })

  useEffect(() => {
    if (iid == null) {
      setData(null)
      setStatus({
        connected: false,
        mode: 'idle',
        lastUpdateAt: null,
        sequence: null,
        fallback: false,
      })
      return
    }

    let closed = false
    let ws = null
    let retryId = null
    let streamRevision = 0
    let lastStreamSnapshotAt = performance.now()
    let lastFallbackAttemptAt = 0
    let fallbackInFlight = false
    const controller = new AbortController()

    setData(null)
    setStatus({
      connected: false,
      mode: 'connecting',
      lastUpdateAt: null,
      sequence: null,
      fallback: false,
    })

    const isValidSnapshot = payload => (
      payload?.type === 'radar_sync'
      && payload?.schema_version === RADAR_SYNC_SCHEMA_VERSION
      && payload?.iid === iid
    )

    const ingestStreamSnapshot = payload => {
      if (!isValidSnapshot(payload)) {
        setStatus(prev => ({ ...prev, mode: 'schema_mismatch' }))
        return
      }
      streamRevision += 1
      lastStreamSnapshotAt = performance.now()
      recordRadarPageStream('ws_iid_sync_snapshot', 'message', {
        iid,
        sequence: payload.sequence ?? null,
        schemaVersion: payload.schema_version,
      })
      startTransition(() => setData(payload))
      setStatus({
        connected: true,
        mode: 'stream',
        lastUpdateAt: Date.now(),
        sequence: payload.sequence ?? null,
        fallback: false,
      })
    }

    const pollFallback = async () => {
      if (closed || fallbackInFlight) return
      const now = performance.now()
      if (now - lastStreamSnapshotAt < RADAR_SYNC_STALE_MS) return
      if (now - lastFallbackAttemptAt < RADAR_SYNC_FALLBACK_POLL_MS) return

      fallbackInFlight = true
      lastFallbackAttemptAt = now
      const streamRevisionAtRequest = streamRevision
      try {
        const payload = await trackedRadarFetchJson(
          `${API_BASE}/api/radar/iids/${iid}/sync-snapshot?window_s=${windowS}&debug_limit=${debugLimit}`,
          {
            endpoint: 'iid_sync_snapshot',
            trigger: 'sync_snapshot_stream_fallback',
            signal: controller.signal,
          },
        )
        if (closed || !isValidSnapshot(payload) || streamRevision !== streamRevisionAtRequest) return
        startTransition(() => setData(payload))
        setStatus({
          connected: ws?.readyState === WebSocket.OPEN,
          mode: 'fallback',
          lastUpdateAt: Date.now(),
          sequence: payload.sequence ?? null,
          fallback: true,
        })
      } finally {
        fallbackInFlight = false
      }
    }

    const connect = () => {
      if (closed) return
      ws = new WebSocket(`${RADAR_SYNC_WS_BASE}/ws/radar/iids/${iid}/sync`)
      ws.onopen = () => {
        recordRadarPageStream('ws_iid_sync_snapshot', 'open', { iid })
        try {
          ws.send(JSON.stringify({ window_s: windowS, debug_limit: debugLimit }))
        } catch {}
        setStatus(prev => ({
          ...prev,
          connected: true,
          mode: prev.fallback ? 'fallback' : 'connecting',
        }))
      }
      ws.onmessage = event => {
        try {
          ingestStreamSnapshot(JSON.parse(event.data))
        } catch {
          setStatus(prev => ({ ...prev, mode: 'schema_mismatch' }))
        }
      }
      ws.onclose = () => {
        recordRadarPageStream('ws_iid_sync_snapshot', 'close', { iid })
        if (closed) return
        setStatus(prev => ({
          ...prev,
          connected: false,
          mode: prev.fallback ? 'fallback' : 'reconnecting',
        }))
        retryId = setTimeout(connect, 1000)
      }
      ws.onerror = () => ws.close()
    }

    connect()
    const fallbackId = setInterval(pollFallback, RADAR_SYNC_FALLBACK_CHECK_MS)

    return () => {
      closed = true
      controller.abort()
      clearTimeout(retryId)
      clearInterval(fallbackId)
      ws?.close()
    }
  }, [debugLimit, iid, windowS])

  return { data, status }
}

function useChartHistory(iid, windowS, maxBurstPoints, maxDf11Points, mode, basis) {
  const [data, setData] = useState(null)
  const cursorsRef = useRef({ burstSeq: 0, df11Seq: 0, bootstrapped: false })

  useEffect(() => {
    if (iid == null) {
      setData(null)
      cursorsRef.current = { burstSeq: 0, df11Seq: 0, bootstrapped: false }
      return
    }
    setData(null)
    cursorsRef.current = { burstSeq: 0, df11Seq: 0, bootstrapped: false }
    const controller = new AbortController()
    let inFlight = false
    async function poll() {
      if (inFlight) return
      inFlight = true
      const cursor = cursorsRef.current
      const params = new URLSearchParams({
        window_s: String(windowS),
        max_burst_points: String(maxBurstPoints),
        max_df11_points: String(maxDf11Points),
        mode: mode ?? 'recorded',
        basis: basis ?? 'runtime_effective',
      })
      if (cursor.bootstrapped && (mode ?? 'recorded') === 'recorded') {
        params.set('incremental', 'true')
        params.set('since_burst_seq', String(cursor.burstSeq))
        params.set('since_df11_seq', String(cursor.df11Seq))
      }
      try {
        const d = await trackedRadarFetchJson(
          `${API_BASE}/api/radar/iids/${iid}/chart-history?${params}`,
          {
            endpoint: 'chart_history',
            trigger: cursor.bootstrapped ? 'cursor_poll' : 'iid_change_or_bootstrap',
            signal: controller.signal,
          },
        )
        if (controller.signal.aborted || !d) return
        setData(previous => mergeChartHistoryPayload(
          previous,
          d,
          windowS,
          maxBurstPoints,
          maxDf11Points,
        ))
        const nextCursors = d.chart_cursors ?? {}
        cursorsRef.current = {
          burstSeq: Number(nextCursors.burst_seq ?? 0),
          df11Seq: Number(nextCursors.df11_seq ?? 0),
          bootstrapped: true,
        }
      } finally {
        inFlight = false
      }
    }
    poll()
    const id = setInterval(poll, BURST_SYNC_POLL_MS)
    return () => { controller.abort(); clearInterval(id) }
  }, [iid, windowS, maxBurstPoints, maxDf11Points, mode, basis])

  return { data }
}

function mergeChartEvents(existing, incoming, timeKey, windowS, maxPoints) {
  const merged = new Map()
  for (const event of [...(existing ?? []), ...(incoming ?? [])]) {
    const eventUs = Number(event?.[timeKey] ?? 0)
    if (!Number.isFinite(eventUs) || eventUs <= 0) continue
    const key = String(
      event?.event_id
      ?? `${event?.event_kind ?? timeKey}:${event?.event_seq ?? 0}:${event?.icao ?? 'unknown'}:${eventUs}`,
    )
    merged.set(key, event)
  }
  const ordered = [...merged.values()].sort(
    (left, right) => Number(left?.[timeKey] ?? 0) - Number(right?.[timeKey] ?? 0),
  )
  const latestUs = Number(ordered.at(-1)?.[timeKey] ?? 0)
  const cutoffUs = latestUs > 0 ? latestUs - Number(windowS) * 1_000_000 : 0
  const windowed = ordered.filter(event => Number(event?.[timeKey] ?? 0) >= cutoffUs)
  return windowed.length > maxPoints ? windowed.slice(-maxPoints) : windowed
}

function mergeChartHistoryPayload(previous, incoming, windowS, maxBurstPoints, maxDf11Points) {
  const cursors = incoming?.chart_cursors ?? {}
  if (
    !previous
    || !cursors.delta
    || cursors.reset_required
    || previous.iid !== incoming.iid
  ) {
    return incoming
  }
  return {
    ...previous,
    ...incoming,
    recorded_observations: mergeChartEvents(
      previous.recorded_observations,
      incoming.recorded_observations,
      'beam_center_us',
      windowS,
      maxBurstPoints,
    ),
    recorded_df11_residual_observations: mergeChartEvents(
      previous.recorded_df11_residual_observations,
      incoming.recorded_df11_residual_observations,
      'arrival_beast_us',
      windowS,
      maxDf11Points,
    ),
  }
}

function useChartPointBudgets() {
  const calculate = useCallback(() => {
    const viewportWidth = typeof window === 'undefined' ? 720 : window.innerWidth
    const plotWidth = Math.max(320, Math.min(1200, viewportWidth - 96))
    return {
      burst: Math.max(
        CHART_MIN_BURST_POINTS,
        Math.min(CHART_MAX_BURST_POINTS, Math.round(plotWidth * CHART_BURST_POINTS_PER_PIXEL)),
      ),
      df11: Math.max(
        CHART_MIN_DF11_POINTS,
        Math.min(CHART_MAX_DF11_POINTS, Math.round(plotWidth * CHART_DF11_POINTS_PER_PIXEL)),
      ),
    }
  }, [])
  const [budgets, setBudgets] = useState(calculate)

  useEffect(() => {
    function update() {
      setBudgets(calculate())
    }
    window.addEventListener('resize', update)
    return () => window.removeEventListener('resize', update)
  }, [calculate])

  return budgets
}

function useIidTimeline(iid, enabled, windowS = BURST_SYNC_ALIGNMENT_WINDOW_S, pollMs = BURST_SYNC_POLL_MS) {
  const [data, setData] = useState(null)
  const [loading, setLoading] = useState(false)

  useEffect(() => {
    if (iid == null) {
      setData(null)
      setLoading(false)
      return
    }
    if (!enabled) {
      setLoading(false)
      return
    }
    const controller = new AbortController()
    let firstPoll = true
    async function poll() {
      if (firstPoll) setLoading(true)
      const payload = await trackedRadarFetchJson(
        `${API_BASE}/api/radar/iids/${iid}/timeline?window_s=${windowS}`,
        {
          endpoint: 'iid_timeline',
          trigger: 'df_alignment_panel_poll',
          signal: controller.signal,
        },
      )
      firstPoll = false
      if (!controller.signal.aborted && payload) {
        startTransition(() => setData(payload))
      }
      if (!controller.signal.aborted) {
        setLoading(false)
      }
    }

    poll()
    const intervalId = setInterval(poll, pollMs)
    return () => {
      controller.abort()
      clearInterval(intervalId)
    }
  }, [enabled, iid, pollMs, windowS])

  return { data, loading }
}

function RadarEndpointDiagnostics({ iid }) {
  const [tick, setTick] = useState(0)
  useEffect(() => {
    const id = setInterval(() => setTick(v => v + 1), 1000)
    return () => clearInterval(id)
  }, [])
  const _ = tick
  const store = getRadarPageMetricsStore()
  const requests = store?.requests ?? {}
  const rows = Object.entries(requests)
    .filter(([endpoint]) => endpoint.startsWith('iid_'))
    .sort(([a], [b]) => a.localeCompare(b))
  if (iid == null) return null
  return (
    <section className={styles.card}>
      <div className={styles.cardHeader}>
        <div><div className={styles.cardTitle}>Selected-IID Fetch Diagnostics</div></div>
      </div>
      <div className={styles.tableWrap}>
        <table className={styles.table}>
          <thead>
            <tr>
              <th>Endpoint</th><th>Status</th><th>Age</th><th>Seq/TS</th><th>Empty</th><th>Schema</th><th>Polling</th>
            </tr>
          </thead>
          <tbody>
            {rows.map(([endpoint, bucket]) => {
              const meta = bucket.lastMeta ?? {}
              const recentTrigger = Object.keys(bucket.triggers ?? {}).some(key => key.includes('poll'))
              return (
                <tr key={endpoint}>
                  <td className={styles.monoCell}>{endpoint}</td>
                  <td className={styles.monoCell}>{meta.httpStatus ?? '—'}</td>
                  <td className={styles.monoCell}>{bucket.lastDurationMs != null ? `${bucket.lastDurationMs}ms` : '—'}</td>
                  <td className={styles.monoCell}>{meta.payloadSequence ?? meta.payloadTimestamp ?? '—'}</td>
                  <td className={styles.monoCell}>{meta.payloadEmpty === true ? 'yes' : meta.payloadEmpty === false ? 'no' : '—'}</td>
                  <td className={styles.monoCell}>{meta.schemaMismatch ? 'rejected' : 'ok'}</td>
                  <td className={styles.monoCell}>{recentTrigger ? 'active' : 'idle'}</td>
                </tr>
              )
            })}
            {rows.length === 0 && (
              <tr><td colSpan={7} className={styles.monoCell}>No selected-IID fetch activity yet.</td></tr>
            )}
          </tbody>
        </table>
      </div>
    </section>
  )
}

async function resetIid(iid) {
  const response = await fetch(`${API_BASE}/api/radar/iids/${iid}/reset`, {
    method: 'POST',
  })
  if (!response.ok) {
    throw new Error(`Failed to reset IID ${iid}`)
  }
  return response.json()
}

async function resetAllRadarLearning() {
  const response = await fetch(`${API_BASE}/api/radar/reset`, {
    method: 'POST',
  })
  if (!response.ok) {
    throw new Error('Failed to purge radar learning')
  }
  return response.json()
}

function burstSyncClassColor(classification) {
  switch (classification) {
    case 'inlier': return '#3fb950'
    case 'soft': return '#d29922'
    case 'rejected': return '#ff7b72'
    default: return '#8b949e'
  }
}

function wrapSignedResidualDeg(observedDeg, predictedDeg) {
  return ((observedDeg - predictedDeg + 540) % 360) - 180
}

function circularDeltaDeg(valueDeg, referenceDeg) {
  const value = Number(valueDeg)
  const reference = Number(referenceDeg)
  if (!Number.isFinite(value) || !Number.isFinite(reference)) return null
  return wrapSignedResidualDeg(value, reference)
}

function classifyTimingResidual(residualDeg, thresholdDeg) {
  if (!Number.isFinite(residualDeg)) return 'unknown'
  if (residualDeg > thresholdDeg) return 'early'
  if (residualDeg < -thresholdDeg) return 'late'
  return 'on_time'
}

function timingClassColor(timingClass) {
  switch (timingClass) {
    case 'early': return '#58a6ff'
    case 'on_time': return '#3fb950'
    case 'late': return '#ff7b72'
    default: return '#8b949e'
  }
}

const legendDotStyle = {
  width: '0.55rem',
  height: '0.55rem',
  borderRadius: '999px',
  display: 'inline-block',
}

function phaseStatusDisplayLabel(value) {
  switch (value) {
    case 'anchor_trusted': return 'anchor_trusted'
    case 'anchor_provisional': return 'anchor_provisional'
    case 'anchor_untrusted': return 'anchor_untrusted'
    case 'anchor_retained_stale': return 'anchor_retained_stale'
    case 'trusted': return 'anchor_trusted'
    case 'provisional': return 'anchor_provisional'
    case 'untrusted': return 'anchor_untrusted'
    default: return 'unavailable'
  }
}

function phaseTrustDisplay(syncState) {
  const display = phaseStatusDisplayLabel(syncState?.phase_status_display ?? syncState?.phase_status)
  const color = (
    display === 'anchor_trusted' ? '#3fb950' :
    display === 'anchor_provisional' ? '#e3b341' :
    display === 'anchor_retained_stale' ? '#ff7b72' :
    '#8b949e'
  )
  return { display, color }
}

function PopulationResidualMonitorPanel({ monitor, identity, currentAnchorIcao }) {
  if (!monitor) return null
  const { status, reason, anchor_icao, contributing_icao_count, disagreeing_icao_count,
    anchor_population_delta_deg, population_residual_spread_deg, worst_icao,
    worst_icao_delta_deg, observation_count, eligible_observation_count,
    window_s, per_icao, per_icao_omitted_count } = monitor

  const isDisagreement = status === 'population_disagrees'
  const isUnavailable = status === 'unavailable' || status === 'insufficient_data' || status === 'anchor_unavailable'

  const statusLabel = {
    population_agrees: 'Agrees',
    population_disagrees: 'Disagrees',
    population_mixed: 'Mixed',
    insufficient_data: 'Insufficient data',
    anchor_unavailable: 'Anchor unavailable',
    unavailable: 'Unavailable',
  }[status] ?? status

  const statusColor = isDisagreement ? '#ff7b72' : status === 'population_mixed' ? '#d29922' : isUnavailable ? '#8b949e' : '#3fb950'
  const hasAnchorMismatch = isWindowedPopulationAnchorMismatch(currentAnchorIcao, anchor_icao)
  const snapshotTsLabel = Number.isFinite(Number(identity?.snapshotTs))
    ? new Date(Number(identity.snapshotTs) * 1000).toLocaleTimeString()
    : '—'
  const summaryTsLabel = Number.isFinite(Number(identity?.summaryTs))
    ? new Date(Number(identity.summaryTs) * 1000).toLocaleTimeString()
    : '—'

  return (
    <div style={{
      padding: '6px 8px', marginBottom: '0.5rem',
      border: `1px solid ${isDisagreement ? '#ff7b7240' : '#30363d'}`,
      borderRadius: '4px',
      background: isDisagreement ? '#1a0d0d' : '#0b0f14',
    }}>
      <div style={{ display: 'flex', alignItems: 'baseline', justifyContent: 'space-between', gap: '8px', marginBottom: '0.35rem' }}>
        <div>
          <div style={{ color: '#c9d1d9', fontWeight: 600 }}>Population phase agreement (windowed/event-history)</div>
          <div style={{ color: '#8b949e', fontSize: '0.72rem' }}>
            Event-window diagnostics from chart history; can lag current sync snapshot.
          </div>
        </div>
        <span style={{
          fontSize: '0.78rem', fontWeight: 700, color: statusColor,
          padding: '2px 8px', borderRadius: '3px',
          background: `${statusColor}18`, border: `1px solid ${statusColor}44`,
        }}>
          {statusLabel}
        </span>
      </div>
      <div style={{ display: 'flex', flexWrap: 'wrap', gap: '4px', marginBottom: '6px', fontSize: '0.72rem' }}>
        <span className={styles.metricPill}>Source <span className={styles.metricValue}>{identity?.source ?? 'chart_history'}</span></span>
        <span className={styles.metricPill}>Chart seq <span className={styles.metricValue}>{identity?.chartSequence ?? '—'}</span></span>
        <span className={styles.metricPill}>Sync seq (current) <span className={styles.metricValue}>{identity?.syncSequence ?? '—'}</span></span>
        <span className={styles.metricPill}>Chart snapshot ts <span className={styles.metricValue}>{snapshotTsLabel}</span></span>
        <span className={styles.metricPill}>Summary ts <span className={styles.metricValue}>{summaryTsLabel}</span></span>
        <span className={styles.metricPill}>Window <span className={styles.metricValue}>{identity?.summaryWindowS ?? window_s ?? '—'}s</span></span>
        <span className={styles.metricPill}>Summary source <span className={styles.metricValue}>{monitor?.population_summary_source ?? '—'}</span></span>
        <span className={styles.metricPill}>Anchor source <span className={styles.metricValue}>{monitor?.population_anchor_source ?? '—'}</span></span>
        <span className={styles.metricPill}>Summary lag <span className={styles.metricValue}>{monitor?.population_summary_lag_s != null ? `${Number(monitor.population_summary_lag_s).toFixed(1)}s` : '—'}</span></span>
        <span className={styles.metricPill}>Population used for authority <span className={styles.metricValue}>{monitor?.population_used_for_authority ? 'yes' : 'no'}</span></span>
        <span className={styles.metricPill}>Anchor (windowed) <span className={styles.metricValue}>{anchor_icao ?? '—'}</span></span>
        <span className={styles.metricPill}>Anchor (current sync) <span className={styles.metricValue}>{currentAnchorIcao ?? '—'}</span></span>
        <span className={styles.metricPill}>Anchor age (current) <span className={styles.metricValue}>{monitor?.population_anchor_age_s != null ? `${Number(monitor.population_anchor_age_s).toFixed(1)}s` : '—'}</span></span>
      </div>
      {hasAnchorMismatch && (
        <div style={{
          marginBottom: '6px', padding: '5px 8px',
          background: '#d2992218', border: '1px solid #d2992240', borderRadius: '3px',
          color: '#e3b341', fontSize: '0.74rem',
        }}>
          Windowed population anchor differs from current sync anchor; these are different snapshots.
        </div>
      )}

      {isDisagreement && (
        <div style={{
          marginBottom: '6px', padding: '5px 8px',
          background: '#ff7b7218', border: '1px solid #ff7b7240', borderRadius: '3px',
          color: '#ff9090', fontSize: '0.74rem',
        }}>
          Population residuals disagree with selected anchor ({anchor_icao ?? '—'}); possible bad anchor or same-IID contamination.
          {reason ? ` Reason: ${reason}.` : ''}
        </div>
      )}

      <div style={{ display: 'flex', flexWrap: 'wrap', gap: '4px', marginBottom: isUnavailable ? 0 : '6px', fontSize: '0.72rem' }}>
        <span className={styles.metricPill}>Status <span style={{ color: statusColor }}>{statusLabel}</span></span>
        {anchor_icao && <span className={styles.metricPill}>Anchor <span className={styles.metricValue}>{anchor_icao}</span></span>}
        {!isUnavailable && (
          <>
            <span className={styles.metricPill}>Contributing ICAOs <span className={styles.metricValue}>{contributing_icao_count ?? '—'}</span></span>
            <span className={styles.metricPill}>Disagreeing ICAOs <span style={{ color: disagreeing_icao_count > 0 ? '#d29922' : '#3fb950' }}>{disagreeing_icao_count ?? 0}</span></span>
            {anchor_population_delta_deg != null && (
              <span className={styles.metricPill}>Anchor ↔ population Δ <span style={{ color: Math.abs(anchor_population_delta_deg) > 25 ? '#ff7b72' : '#c9d1d9' }}>{anchor_population_delta_deg > 0 ? '+' : ''}{anchor_population_delta_deg.toFixed(1)}°</span></span>
            )}
            {population_residual_spread_deg != null && (
              <span className={styles.metricPill}>Spread <span className={styles.metricValue}>{population_residual_spread_deg.toFixed(1)}°</span></span>
            )}
            {worst_icao && worst_icao_delta_deg != null && (
              <span className={styles.metricPill}>Worst ICAO <span className={styles.metricValue}>{worst_icao} ({worst_icao_delta_deg > 0 ? '+' : ''}{worst_icao_delta_deg.toFixed(1)}°)</span></span>
            )}
            <span className={styles.metricPill}>Eligible obs <span className={styles.metricValue}>{eligible_observation_count ?? 0}/{observation_count ?? 0}</span></span>
            {window_s != null && window_s > 0 && (
              <span className={styles.metricPill}>Window <span className={styles.metricValue}>{window_s.toFixed(0)}s</span></span>
            )}
          </>
        )}
        {isUnavailable && reason && (
          <span className={styles.metricPill} style={{ color: '#8b949e' }}>Reason <span className={styles.metricValue}>{reason}</span></span>
        )}
      </div>

      {!isUnavailable && Array.isArray(per_icao) && per_icao.length > 0 && (
        <div style={{ marginTop: '4px', paddingTop: '4px', borderTop: '1px solid #30363d' }}>
          <div style={{ color: '#8b949e', fontSize: '0.70rem', marginBottom: '3px' }}>
            Per-ICAO residuals
            <span style={{ color: '#555', fontSize: '0.65rem', marginLeft: '6px' }}>
              main=circular mean of corrected residuals; Δ=delta from anchor residual mean
            </span>
          </div>
          <div style={{ display: 'flex', flexWrap: 'wrap', gap: '3px' }}>
            {per_icao.map(row => (
              <span
                key={row.icao}
                className={styles.metricPill}
                title={
                  `${row.icao}: residual_mean=${row.residual_mean_deg != null ? (row.residual_mean_deg > 0 ? '+' : '') + row.residual_mean_deg.toFixed(1) + '°' : '—'} (round mean of bearing − predicted_bearing, includes corrections). ` +
                  `Δ from anchor=${row.delta_from_anchor_deg != null ? (row.delta_from_anchor_deg > 0 ? '+' : '') + row.delta_from_anchor_deg.toFixed(1) + '°' : '—'}. ` +
                  `${row.disagrees ? 'DISAGREES (>25° from anchor).' : row.is_anchor ? 'ANCHOR AIRCRAFT — non-zero values expected due to correction terms.' : ''}`
                }
                style={{
                  border: row.disagrees ? '1px solid #ff7b7255' : row.is_anchor ? '1px solid #388bfd55' : undefined,
                  background: row.disagrees ? '#ff7b7210' : row.is_anchor ? '#388bfd10' : undefined,
                }}
              >
                <span style={{ color: row.is_anchor ? '#58a6ff' : row.disagrees ? '#ff7b72' : '#8b949e' }}>
                  {row.icao}
                </span>
                {row.residual_mean_deg != null && (
                  <span className={styles.metricValue}> {row.residual_mean_deg > 0 ? '+' : ''}{row.residual_mean_deg.toFixed(1)}°</span>
                )}
                {row.delta_from_anchor_deg != null && (
                  <span style={{ color: '#8b949e' }}> Δ{row.delta_from_anchor_deg > 0 ? '+' : ''}{row.delta_from_anchor_deg.toFixed(1)}°</span>
                )}
                <span style={{ color: '#555' }}> n={row.count}</span>
                {row.is_anchor && <span style={{ color: '#388bfd', fontSize: '0.65rem' }}> ⚓</span>}
              </span>
            ))}
            {per_icao_omitted_count > 0 && (
              <span className={styles.metricPill} style={{ color: '#555' }}>+{per_icao_omitted_count} more</span>
            )}
          </div>
        </div>
      )}
    </div>
  )
}

function SyncModeStatusPanel({
  syncState,
  modeDiagnostics,
  alignmentStatus,
  residualChartMode,
  recordedEventTimeNotice,
}) {
  if (!syncState || !modeDiagnostics) return null
  const compact = modeDiagnostics.compact ?? {}
  const pythonSync = modeDiagnostics.python_sync ?? {}
  const operationalPeriod = getOperationalPeriodTriple(syncState)
  const authoritySummary = authorityModeLabel(syncState)
  const goDeltaVisible = Number.isFinite(Number(syncState.go_diagnostic_period_delta_s))
  const recordedMode = residualChartMode === RESIDUAL_CHART_MODE_RECORDED
  const periodReadiness = syncState.period_readiness ?? null
  return (
    <div style={{ padding: '6px 8px', marginBottom: '0.5rem', border: '1px solid #30363d', borderRadius: '4px', background: '#0b0f14' }}>
      <div style={{ display: 'flex', alignItems: 'baseline', justifyContent: 'space-between', gap: '8px', marginBottom: '0.35rem' }}>
        <div>
          <div style={{ color: '#c9d1d9', fontWeight: 600 }}>Sync Source</div>
          <div style={{ color: '#8b949e', fontSize: '0.72rem' }}>
            {modeDiagnostics.active_mode === 'refined_multi_aircraft'
              ? 'Residuals are driven by the Python live sync state.'
              : 'Residuals are driven by compact sweep-frame sync.'}
          </div>
        </div>
        <div style={{ display: 'flex', flexWrap: 'wrap', justifyContent: 'flex-end', gap: '4px', fontSize: '0.72rem' }}>
          <span className={styles.metricPill}>Mode <span className={styles.metricValue}>{modeDiagnostics.active_label ?? '—'}</span></span>
          <span className={styles.metricPill}>Source <span className={styles.metricValue}>{modeDiagnostics.active_source ?? '—'}</span></span>
          <span className={styles.metricPill}>Operational period mode <span className={styles.metricValue}>{authoritySummary}</span></span>
          <span className={styles.metricPill}>Sync authority <span className={styles.metricValue}>{formatAuthorityLabel(syncState.sync_authority)}</span></span>
          <span className={styles.metricPill}>Period authority <span className={styles.metricValue}>{formatAuthorityLabel(syncState.period_authority)}</span></span>
          <span className={styles.metricPill}>Period readiness <span className={styles.metricValue}>{formatAuthorityLabel(periodReadiness?.state)}</span></span>
          <span className={styles.metricPill}>Period readiness reason <span className={styles.metricValue}>{humanizeSyncReason(periodReadiness?.reason ?? 'unavailable')}</span></span>
          {periodReadiness?.blocking_gate && (
            <span className={styles.metricPill} style={{ color: '#ff7b72' }}>Period blocking gate <span className={styles.metricValue}>{periodReadiness.blocking_gate}</span></span>
          )}
          <span className={styles.metricPill} title="Handoff/operational-level authority. Separate from anchor-relative phase trust. py_bootstrap / unavailable when RADAR_SYNC_GO_REFINER_OPERATIONAL is disabled, even if anchor-relative phase is trusted.">Phase authority <span className={styles.metricValue}>{formatAuthorityLabel(syncState.phase_authority)}</span></span>
          <span className={styles.metricPill}>Handoff state <span className={styles.metricValue}>{formatAuthorityLabel(syncState.handoff_state)}</span></span>
          <span className={styles.metricPill}>Handoff reason <span className={styles.metricValue}>{formatAuthorityLabel(syncState.handoff_reason)}</span></span>
          <span className={styles.metricPill}>Go operational flag <span className={styles.metricValue}>{syncState.go_operational_enabled ? 'enabled' : 'disabled'}</span></span>
          <span className={styles.metricPill}>Go operational active <span className={styles.metricValue}>{syncState.go_operational_active ? 'yes' : 'no'}</span></span>
          {syncState.blocking_gate && (
            <span className={styles.metricPill} style={{ color: '#ff7b72' }}>Blocking gate <span className={styles.metricValue}>{syncState.blocking_gate}</span></span>
          )}
          <span className={styles.metricPill}>Refinement status <span className={styles.metricValue}>{formatAuthorityLabel(syncState.period_refinement_status)}</span></span>
          <span className={styles.metricPill}>Effective period source <span className={styles.metricValue}>{formatAuthorityLabel(syncState.effective_period_source)}</span></span>
          <span className={styles.metricPill}>Period Δ source <span className={styles.metricValue}>{formatAuthorityLabel(syncState.period_delta_source)}</span></span>
          <span className={styles.metricPill}>Python sync <span className={styles.metricValue}>{pythonSync.usable ? 'usable' : pythonSync.present ? 'present' : 'absent'}</span></span>
          <span className={styles.metricPill}>Holdover <span className={styles.metricValue}>{syncState.holdover ? 'yes' : 'no'}</span></span>
        </div>
      </div>

      <div style={{ display: 'grid', gridTemplateColumns: 'repeat(auto-fit, minmax(280px, 1fr))', gap: '10px' }}>
        <div style={{ border: '1px solid #30363d', background: '#0f141b', padding: '6px 8px' }}>
          <div style={{ color: '#8b949e', fontSize: '0.72rem', marginBottom: '4px' }}>Current operational state</div>
          <div style={{ display: 'flex', flexWrap: 'wrap', gap: '4px', marginBottom: '6px' }}>
            <span className={styles.metricPill}>Operational mode <span className={styles.metricValue}>{authoritySummary}</span></span>
            <span className={styles.metricPill}>Period authority <span className={styles.metricValue}>{formatAuthorityLabel(syncState.period_authority)}</span></span>
            <span className={styles.metricPill}>Sync authority <span className={styles.metricValue}>{formatAuthorityLabel(syncState.sync_authority)}</span></span>
          <span className={styles.metricPill} title="Handoff/operational-level authority. Separate from anchor-relative phase trust. py_bootstrap / unavailable when RADAR_SYNC_GO_REFINER_OPERATIONAL is disabled, even if anchor-relative phase is trusted.">Phase authority <span className={styles.metricValue}>{formatAuthorityLabel(syncState.phase_authority)}</span></span>
            <span className={styles.metricPill}>Base <span className={styles.metricValue}>{fmtNumber(operationalPeriod?.base, 4, 's')}</span></span>
            <span className={styles.metricPill}>Δ <span className={styles.metricValue}>{fmtNumber(operationalPeriod?.delta != null ? operationalPeriod.delta * 1000 : null, 2, 'ms')}</span></span>
            <span className={styles.metricPill}>Effective <span className={styles.metricValue}>{fmtNumber(operationalPeriod?.effective, 4, 's')}</span></span>
            <span className={styles.metricPill}>Handoff <span className={styles.metricValue}>{formatAuthorityLabel(syncState.handoff_state)}</span></span>
            <span className={styles.metricPill}>Handoff reason <span className={styles.metricValue}>{formatAuthorityLabel(syncState.handoff_reason)}</span></span>
            <span className={styles.metricPill}>Operational fit obs <span className={styles.metricValue}>
              {syncState.operational_fit_total_observations != null
                ? `${syncState.operational_fit_eligible_observations ?? 0}/${syncState.operational_fit_total_observations ?? 0}`
                : 'unavailable'}
            </span></span>
            <span className={styles.metricPill}>Operational refinement <span className={styles.metricValue}>{formatAuthorityLabel(syncState.period_refinement_status)}</span></span>
          </div>
          {!operationalPeriod && (isFiniteValue(syncState.base_period_s) || isFiniteValue(syncState.period_delta_s) || isFiniteValue(syncState.effective_period_s)) && (
            <div style={{ marginTop: '6px', paddingTop: '6px', borderTop: '1px solid #30363d' }}>
              <div style={{ color: '#8b949e', fontSize: '0.72rem', marginBottom: '4px' }}>Retained diagnostic values</div>
              <div style={{ display: 'flex', flexWrap: 'wrap', gap: '4px' }}>
                <span className={styles.metricPill}>Retained base <span className={styles.metricValue}>{fmtNumber(syncState.base_period_s, 4, 's')}</span></span>
                <span className={styles.metricPill}>Retained Δ <span className={styles.metricValue}>{fmtNumber(isFiniteValue(syncState.period_delta_s) ? Number(syncState.period_delta_s) * 1000 : null, 2, 'ms')}</span></span>
                <span className={styles.metricPill}>Retained effective <span className={styles.metricValue}>{fmtNumber(syncState.effective_period_s, 4, 's')}</span></span>
              </div>
            </div>
          )}
          <div style={{ color: '#8b949e', fontSize: '0.72rem', lineHeight: 1.45 }}>
            {syncState.operational_refinement_unavailable_reason
              ? `Operational refinement unavailable: ${humanizeSyncReason(syncState.operational_refinement_unavailable_reason)}. `
              : ''}
            {syncState.handoff_reason === 'go_sync_unusable' && (
              `Go sync unusable: ${humanizeSyncReason(syncState.go_diagnostic_go_sync_unusable_reason || 'go_sync_unusable')}. ` +
              `quality ${syncState.go_diagnostic_go_sync_usable_quality_ok ? 'ok' : 'fail'} (${fmtNumber(syncState.go_diagnostic_go_sync_usable_quality_value, 3)}), ` +
              `holdover ${syncState.go_diagnostic_go_sync_usable_holdover_ok ? 'ok' : 'fail'}, ` +
              `period ${syncState.go_diagnostic_go_sync_usable_period_agrees ? 'ok' : 'fail'} ` +
              `${syncState.go_diagnostic_go_sync_usable_period_reject_reason ? `(${humanizeSyncReason(syncState.go_diagnostic_go_sync_usable_period_reject_reason)})` : ''}, ` +
              `strict gate ${syncState.go_diagnostic_go_sync_usable_strict_gate_pass ? 'ok' : 'fail'}.`
            )}
            {compact.period_reject_reason ? `Period refinement rejected: ${humanizeSyncReason(compact.period_reject_reason)}. ` : ''}
            {syncState.last_handoff_transition_ts ? `Last handoff transition: ${new Date(Number(syncState.last_handoff_transition_ts) * 1000).toLocaleTimeString()}. ` : ''}
            {collectBlockingHandoffGates(syncState).length ? `Blocking gates: ${collectBlockingHandoffGates(syncState).join(', ')}. ` : ''}
            {compact.last_sync_reset_reason ? `Last reset: ${humanizeSyncReason(compact.last_sync_reset_reason)}.` : (alignmentStatus?.detail ?? '')}
          </div>
        </div>

        <div style={{ border: '1px solid #30363d', background: '#0f141b', padding: '6px 8px' }}>
          <div style={{ color: '#8b949e', fontSize: '0.72rem', marginBottom: '4px' }}>Go diagnostic refiner</div>
          <div style={{ display: 'flex', flexWrap: 'wrap', gap: '4px', marginBottom: '6px' }}>
            <span className={styles.metricPill}>Status <span className={styles.metricValue}>{formatAuthorityLabel(syncState.go_diagnostic_refinement_status)}</span></span>
            <span className={styles.metricPill}>Source <span className={styles.metricValue}>{formatAuthorityLabel(syncState.go_diagnostic_period_source)}</span></span>
            <span className={styles.metricPill}>Fit obs <span className={styles.metricValue}>{syncState.go_diagnostic_fit_observation_count ?? 0}</span></span>
            <span className={styles.metricPill}>Fit span <span className={styles.metricValue}>{fmtNumber(syncState.go_diagnostic_fit_span_s, 1, 's')}</span></span>
            <span className={styles.metricPill}>Fit ICAOs <span className={styles.metricValue}>{syncState.go_diagnostic_fit_icao_count ?? 0}</span></span>
            {goDeltaVisible && (
              <span className={styles.metricPill}>Retained Go Δ <span className={styles.metricValue}>{fmtNumber(Number(syncState.go_diagnostic_retained_delta_s ?? syncState.go_diagnostic_period_delta_s) * 1000, 2, 'ms')}</span></span>
            )}
            <span className={styles.metricPill}>Proposed Δ <span className={styles.metricValue}>{syncState.go_diagnostic_proposed_delta_s != null ? fmtNumber(Number(syncState.go_diagnostic_proposed_delta_s) * 1000, 3, 'ms') : '—'}</span></span>
            <span className={styles.metricPill}>Applied Δ <span className={styles.metricValue}>{syncState.go_diagnostic_applied_delta_s != null ? fmtNumber(Number(syncState.go_diagnostic_applied_delta_s) * 1000, 3, 'ms') : '—'}</span></span>
            <span className={styles.metricPill}>Hard bound <span className={styles.metricValue}>{syncState.go_diagnostic_last_hard_bound ? 'yes' : 'no'}</span></span>
            <span className={styles.metricPill}>Slew limited <span className={styles.metricValue}>{syncState.go_diagnostic_last_slew_limited ? 'yes' : 'no'}</span></span>
            <span className={styles.metricPill}>Epoch id <span className={styles.metricValue}>{syncState.go_diagnostic_fit_epoch_id ?? '—'}</span></span>
            {syncState.go_diagnostic_last_rejected_delta_s != null && syncState.go_diagnostic_last_rejected_delta_s !== 0 && (
              <span className={styles.metricPill}>Last rejected Δ <span className={styles.metricValue}>{fmtNumber(Number(syncState.go_diagnostic_last_rejected_delta_s) * 1000, 3, 'ms')} / {fmtNumber(syncState.go_diagnostic_last_rejected_delta_ppm, 1, 'ppm')} (epoch {syncState.go_diagnostic_last_rejected_delta_epoch_id})</span></span>
            )}
            {syncState.go_diagnostic_consecutive_hard_bound_rejects != null && syncState.go_diagnostic_consecutive_hard_bound_rejects > 0 && (
              <span className={styles.metricPill}>Consec. hard bounds <span className={styles.metricValue}>{syncState.go_diagnostic_consecutive_hard_bound_rejects}</span></span>
            )}
          </div>
          <div style={{ color: '#8b949e', fontSize: '0.72rem', lineHeight: 1.45 }}>
            Non-operational values in this section do not drive current frame timing or effective period.{' '}
            {(syncState.go_diagnostic_refinement_status || '').startsWith('insufficient_')
              ? `Proposal unavailable — current fit epoch is insufficient (${formatAuthorityLabel(syncState.go_diagnostic_refinement_status)}). `
              : ''}
            {syncState.go_diagnostic_last_hard_bound && !(syncState.go_diagnostic_refinement_status || '').startsWith('insufficient_')
              ? `Requested correction rejected by hard bound (${fmtNumber(syncState.go_diagnostic_requested_delta_s != null ? Number(syncState.go_diagnostic_requested_delta_s) * 1000 : null, 3, 'ms')} requested vs ${fmtNumber(syncState.go_diagnostic_hard_bound_limit_s != null ? Number(syncState.go_diagnostic_hard_bound_limit_s) * 1000 : null, 3, 'ms')} limit, ${fmtNumber(syncState.go_diagnostic_requested_delta_ppm, 1, 'ppm')}). `
              : ''}
            {syncState.go_diagnostic_hard_bound_reason ? `Reason: ${humanizeSyncReason(syncState.go_diagnostic_hard_bound_reason)}. ` : ''}
            {syncState.go_diagnostic_fit_epoch_reset_reason ? `Fit epoch reset: ${humanizeSyncReason(syncState.go_diagnostic_fit_epoch_reset_reason)}.` : ''}
            {syncState.go_diagnostic_fit_epoch_reset_reason === 'phase_offset_discontinuity' ? (
              ` discontinuity old/new/Δ/thr = ` +
              `${fmtNumber(syncState.go_diagnostic_phase_offset_discontinuity_old_deg, 2)} / ` +
              `${fmtNumber(syncState.go_diagnostic_phase_offset_discontinuity_new_deg, 2)} / ` +
              `${fmtNumber(syncState.go_diagnostic_phase_offset_discontinuity_delta_deg, 2)} / ` +
              `${fmtNumber(syncState.go_diagnostic_phase_offset_discontinuity_threshold_deg, 2)} deg; ` +
              `epoch ${syncState.go_diagnostic_phase_offset_discontinuity_fit_epoch_id ?? '—'} ` +
              `current/candidate ${fmtNumber(syncState.go_diagnostic_phase_offset_discontinuity_current_phase_epoch_us, 0, 'us')} / ${fmtNumber(syncState.go_diagnostic_phase_offset_discontinuity_candidate_epoch_us, 0, 'us')}; ` +
              `ref ${syncState.go_diagnostic_phase_offset_discontinuity_previous_ref_icao || '—'} -> ${syncState.go_diagnostic_phase_offset_discontinuity_current_ref_icao || '—'} ` +
              `${syncState.go_diagnostic_phase_offset_discontinuity_reference_changed ? '(changed)' : ''}; ` +
              `basis ${syncState.go_diagnostic_phase_offset_discontinuity_basis_note || '—'}.`
            ) : ''}
          </div>
        </div>

        <div style={{ border: '1px solid #30363d', background: '#0f141b', padding: '6px 8px' }}>
          <div style={{ color: '#8b949e', fontSize: '0.72rem', marginBottom: '4px' }}>Recorded event chart semantics</div>
          <div style={{ display: 'flex', flexWrap: 'wrap', gap: '4px', marginBottom: '6px' }}>
            <span className={styles.metricPill}>Chart mode <span className={styles.metricValue}>{recordedMode ? 'recorded' : 'recomputed'}</span></span>
            <span className={styles.metricPill}>Residual basis <span className={styles.metricValue}>{recordedMode ? 'event-time immutable' : 'current projection'}</span></span>
            <span className={styles.metricPill}>Current authority <span className={styles.metricValue}>{formatAuthorityLabel(syncState.period_authority)}</span></span>
          </div>
          <div style={{ color: '#8b949e', fontSize: '0.72rem', lineHeight: 1.45 }}>
            {recordedMode
              ? (recordedEventTimeNotice ?? 'Chart points use event-time authority snapshots; current authority is shown separately.')
              : 'Chart points use current recomputed projection values. Current authority above remains authoritative.'}
          </div>
        </div>
      </div>
    </div>
  )
}

// A code with no usable data can be marked so that no work is spent on it.
function UnresolvableActions({ iid, reason }) {
  const [draft, setDraft] = useState(reason ?? '')
  const [busy, setBusy] = useState(false)
  // The outcome of the last Mark or Clear: { ok, text }. A failure keeps the reason typed.
  const [outcome, setOutcome] = useState(null)

  useEffect(() => {
    setDraft(reason ?? '')
  }, [reason])

  async function call(path, options, done) {
    if (iid == null) return
    setBusy(true)
    setOutcome(null)
    try {
      const response = await fetch(`${API_BASE}/api/radar/iids/${iid}${path}`, options)
      if (!response.ok) throw new Error(`HTTP ${response.status}`)
      setOutcome({ ok: true, text: `${done} It shows here when code ${iid}'s state next refreshes.` })
    } catch (error) {
      setOutcome({ ok: false, text: `Code ${iid} could not be changed (${error.message || 'no answer'}). Nothing was changed; try again.` })
    }
    setBusy(false)
  }

  return (
    <section className={styles.actionSection}>
      <div className={styles.actionSectionHeader}>
        <div>
          <h3>Unresolvable</h3>
          <p>Stop work on a code that has no usable data. Pins are set per radar, in the Radars list.</p>
        </div>
        {reason && <span className={styles.metricPill}>Marked <span className={styles.metricValue}>{reason}</span></span>}
      </div>
      <div className={styles.actionInlineForm}>
        <label>
          <span>Reason</span>
          <input value={draft} onChange={e => setDraft(e.target.value)} className={styles.controlInput} />
        </label>
        <button
          type="button"
          className={styles.actionButton}
          disabled={busy}
          onClick={() => call('/mark-unresolvable', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ reason: draft || null }),
          }, 'Marked unresolvable.')}
        >
          Mark unresolvable
        </button>
        <button type="button" className={styles.actionButton} onClick={() => call('/clear-unresolvable', { method: 'POST' }, 'Mark cleared.')} disabled={busy || !reason}>Clear</button>
      </div>
      {outcome && (
        <div className={outcome.ok ? styles.actionNote : styles.actionError} role={outcome.ok ? 'status' : 'alert'}>{outcome.text}</div>
      )}
    </section>
  )
}

function RadarActionsModal({
  open,
  onClose,
  iid,
  unresolvableReason,
  onResetIid,
  resettingIid,
  debugMode,
  onResetAll,
  resettingAll,
}) {
  const closeButtonRef = useRef(null)

  useEffect(() => {
    if (!open) return undefined
    closeButtonRef.current?.focus()
    const handleKeyDown = event => {
      if (event.key === 'Escape') onClose()
    }
    window.addEventListener('keydown', handleKeyDown)
    return () => window.removeEventListener('keydown', handleKeyDown)
  }, [onClose, open])

  if (!open) return null

  return (
    <div
      className={styles.actionOverlay}
      onMouseDown={event => {
        if (event.target === event.currentTarget) onClose()
      }}
    >
      <div
        className={styles.actionModal}
        role="dialog"
        aria-modal="true"
        aria-labelledby="radar-actions-title"
      >
        <div className={styles.actionModalHeader}>
          <div>
            <h2 id="radar-actions-title">Actions for IID {iid}</h2>
            <p>Operator changes are grouped here to keep the live workspace focused on radar state.</p>
          </div>
          <button
            ref={closeButtonRef}
            type="button"
            className={styles.actionClose}
            onClick={onClose}
            aria-label="Close actions"
          >
            ×
          </button>
        </div>
        <div className={styles.actionModalBody}>
          <UnresolvableActions iid={iid} reason={unresolvableReason} />

          {debugMode && (
            <section className={`${styles.actionSection} ${styles.actionDanger}`}>
              <div className={styles.actionSectionHeader}>
                <div>
                  <h3>Advanced learning controls</h3>
                  <p>These diagnostic actions change or delete learned radar state.</p>
                </div>
              </div>

              <div className={styles.actionDangerRow}>
                <div>
                  <strong>Reset this IID</strong>
                  <p>Clears the backend's learned rotation model and stored frame positions for this code. The Go worker's timing and the radar list are not reset. Keeps pins and the unresolvable mark.</p>
                </div>
                <button
                  type="button"
                  className={styles.actionDangerButton}
                  onClick={onResetIid}
                  disabled={resettingIid}
                >
                  {resettingIid ? 'Resetting…' : 'Reset IID'}
                </button>
              </div>

              <div className={styles.actionDangerRow}>
                <div>
                  <strong>Purge all radar learning</strong>
                  <p>Clears the backend's learned rotation models and stored frame positions for every code. The Go worker's timing and the radar list are not reset. Keeps pins and unresolvable marks.</p>
                </div>
                <button
                  type="button"
                  className={styles.actionDangerButton}
                  onClick={onResetAll}
                  disabled={resettingAll}
                >
                  {resettingAll ? 'Purging…' : 'Purge Radar Learning'}
                </button>
              </div>
            </section>
          )}
        </div>
      </div>
    </div>
  )
}

function PhaseAnchorPanel({ syncState, observations, candidates, identity }) {
  if (!syncState) {
    return (
      <div style={{ padding: '6px 8px', marginBottom: '0.5rem', border: '1px solid #30363d', borderRadius: '4px', background: '#0b0f14' }}>
        <div style={{ color: '#c9d1d9', fontWeight: 600, marginBottom: '0.25rem' }}>Phase Anchor</div>
        <div style={{ color: '#8b949e', fontSize: '0.74rem' }}>No live sync state received yet.</div>
      </div>
    )
  }
  const anchorIcao = syncState.phase_anchor_icao
  const candidateRowsRaw = Array.isArray(candidates) && candidates.length > 0
    ? candidates
    : (Array.isArray(syncState.phase_anchor_candidates) ? syncState.phase_anchor_candidates : [])
  const anchorObs = (observations || []).filter(obs => obs?.phase_anchor_contributor)
  const impliedRows = (observations || [])
    .filter(obs => isFiniteValue(obs?.implied_phase_offset_deg))
    .slice(-160)
  const anchorReferenceOffsetDeg = (() => {
    if (!anchorIcao) return null
    let latest = null
    let latestTs = -Infinity
    for (const obs of impliedRows) {
      if (obs?.icao !== anchorIcao || !isFiniteValue(obs?.implied_phase_offset_deg)) continue
      const ts = Number(obs?.beam_center_us ?? obs?.raw_arrival_us ?? obs?.effective_beast_us ?? obs?.wall_ts ?? 0)
      if (!latest || ts >= latestTs) {
        latest = obs
        latestTs = Number.isFinite(ts) ? ts : 0
      }
    }
    return latest ? Number(latest.implied_phase_offset_deg) : null
  })()
  const anchorRelativeDelta = (obs) => {
    if (!obs || !isFiniteValue(obs.implied_phase_offset_deg) || !Number.isFinite(Number(anchorReferenceOffsetDeg))) {
      return null
    }
    return circularDeltaDeg(obs.implied_phase_offset_deg, anchorReferenceOffsetDeg)
  }
  const candidateStatusPriority = (status) => {
    if (status === 'selected') return 0
    if (status === 'candidate') return 1
    if (status === 'rejected') return 2
    return 3
  }
  const candidateRows = (() => {
    return [...candidateRowsRaw].sort((a, b) => {
      const aAnchor = a?.icao === anchorIcao ? 0 : 1
      const bAnchor = b?.icao === anchorIcao ? 0 : 1
      if (aAnchor !== bAnchor) return aAnchor - bAnchor
      const statusDiff = candidateStatusPriority(a?.status) - candidateStatusPriority(b?.status)
      if (statusDiff !== 0) return statusDiff
      return String(a?.icao ?? '').localeCompare(String(b?.icao ?? ''))
    })
  })()
  const latestImpliedRows = (() => {
    const latestByIcao = new Map()
    for (const obs of impliedRows) {
      const key = String(obs?.icao ?? '')
      const ts = Number(obs?.beam_center_us ?? obs?.raw_arrival_us ?? 0)
      const current = latestByIcao.get(key)
      const currentTs = Number(current?.beam_center_us ?? current?.raw_arrival_us ?? 0)
      if (!current || ts >= currentTs) {
        latestByIcao.set(key, obs)
      }
    }
    const candidateByIcao = new Map(candidateRows.map(row => [String(row?.icao ?? ''), row]))
    return [...latestByIcao.values()].sort((a, b) => {
      const aIcao = String(a?.icao ?? '')
      const bIcao = String(b?.icao ?? '')
      const aAnchor = aIcao === anchorIcao ? 0 : 1
      const bAnchor = bIcao === anchorIcao ? 0 : 1
      if (aAnchor !== bAnchor) return aAnchor - bAnchor
      const statusDiff = candidateStatusPriority(candidateByIcao.get(aIcao)?.status) - candidateStatusPriority(candidateByIcao.get(bIcao)?.status)
      if (statusDiff !== 0) return statusDiff
      return aIcao.localeCompare(bIcao)
    })
  })()

  const scatterW = 520
  const scatterH = 132
  const times = impliedRows.map(obs => Number(obs.beam_center_us ?? obs.raw_arrival_us)).filter(Number.isFinite)
  const tMin = times.length ? Math.min(...times) : 0
  const tMax = times.length ? Math.max(...times) : 1
  const tSpan = Math.max(1, tMax - tMin)
  const sinceTs = Number(syncState.phase_anchor_since_ts)
  const sinceAgeS = Number.isFinite(sinceTs) ? (Date.now() / 1000 - sinceTs) : null
  const tableStyle = { width: '100%', borderCollapse: 'collapse', fontSize: '0.72rem' }
  const thStyle = { textAlign: 'right', color: '#8b949e', fontWeight: 500, padding: '2px 5px', borderBottom: '1px solid #21262d' }
  const tdRight = { textAlign: 'right', padding: '2px 5px', fontFamily: 'SFMono-Regular, Consolas, monospace', borderTop: '1px solid #21262d' }
  const tdLeft = { textAlign: 'left', padding: '2px 5px', borderTop: '1px solid #21262d' }

  const phaseBasis = syncState.phase_basis ?? 'unavailable'
  const localisationSafePhase = Boolean(syncState.localisation_safe_phase)
  const geographicPhaseStatus = syncState.geographic_phase_status ?? 'unavailable'
  const geographicPhaseReason = syncState.geographic_phase_invalid_reason ?? syncState.localisation_safe_phase_reason ?? null
  const geographicPhaseAgeS = Number(syncState.geographic_phase_age_s)
  const phaseLabel = phaseBasis === 'sweep_epoch_only' ? 'Sweep-relative phase'
    : phaseBasis === 'anchor_relative' ? 'Anchor-relative phase'
    : phaseBasis === 'geographic' ? 'Geographic phase'
    : 'Phase unavailable'
  const phaseDescription = phaseBasis === 'sweep_epoch_only'
    ? 'Geographic radar beam direction is not known'
    : phaseBasis === 'anchor_relative'
    ? 'Referenced to selected anchor aircraft; not geographic'
    : phaseBasis === 'geographic'
    ? 'Radar beam direction known'
    : 'Phase is unavailable'
  const trustDisplay = phaseTrustDisplay(syncState)
  const phaseReadiness = syncState.phase_readiness ?? null

  return (
    <div style={{ padding: '6px 8px', marginBottom: '0.5rem', border: '1px solid #30363d', borderRadius: '4px', background: '#0b0f14' }}>
      <div style={{ display: 'flex', alignItems: 'baseline', justifyContent: 'space-between', gap: '8px', marginBottom: '0.35rem' }}>
        <div>
          <div style={{ color: '#c9d1d9', fontWeight: 600 }}>{phaseLabel}</div>
          <div style={{ color: '#8b949e', fontSize: '0.72rem' }}>{phaseDescription}</div>
        </div>
        <div style={{ display: 'flex', flexWrap: 'wrap', justifyContent: 'flex-end', gap: '4px', fontSize: '0.72rem' }}>
          <span className={styles.metricPill}>Phase readiness <span className={styles.metricValue}>{formatAuthorityLabel(phaseReadiness?.state)}</span></span>
          <span className={styles.metricPill}>Phase readiness reason <span className={styles.metricValue}>{humanizeSyncReason(phaseReadiness?.reason ?? 'unavailable')}</span></span>
          {phaseReadiness?.blocking_gate && (
            <span className={styles.metricPill} style={{ color: '#ff7b72' }}>Phase blocking gate <span className={styles.metricValue}>{phaseReadiness.blocking_gate}</span></span>
          )}
          {phaseBasis === 'sweep_epoch_only' && (
            <>
              <span className={styles.metricPill}>Current phase basis: sweep epoch only</span>
              <span className={styles.metricPill}>No anchor selected</span>
              <span className={styles.metricPill}>Geographic beam direction is not known</span>
            </>
          )}
          {phaseBasis === 'anchor_relative' && (
            <>
              <span className={styles.metricPill}>Anchor <span className={styles.metricValue}>{anchorIcao || '—'}</span></span>
              <span className={styles.metricPill}>Status <span className={styles.metricValue}>{syncState.phase_anchor_status || '—'}</span></span>
              <span className={styles.metricPill}>Score <span className={styles.metricValue}>{fmtNumber(syncState.phase_anchor_score, 1)}</span></span>
              <span className={styles.metricPill}>Spread <span className={styles.metricValue}>{fmtNumber(syncState.phase_anchor_spread_deg, 2, '°')}</span></span>
              <span className={styles.metricPill}>Obs <span className={styles.metricValue}>{syncState.phase_anchor_obs_count ?? anchorObs.length ?? '—'}</span></span>
              <span className={styles.metricPill}>Since <span className={styles.metricValue}>{Number.isFinite(sinceAgeS) ? `${Math.max(0, sinceAgeS).toFixed(0)}s` : '—'}</span></span>
              <span className={styles.metricPill}>Validation <span className={styles.metricValue}>{syncState.phase_validation_status || '—'}</span></span>
              <span className={styles.metricPill} title="Phase is anchor-relative only. Geographic radar beam direction is unavailable.">Phase basis <span className={styles.metricValue}>{phaseBasis}</span></span>
              <span className={styles.metricPill}>Not geographic</span>
              <span className={styles.metricPill}>Anchor age <span className={styles.metricValue}>{Number.isFinite(sinceAgeS) ? `${Math.max(0, sinceAgeS).toFixed(0)}s` : '—'}</span></span>
              <span className={styles.metricPill} title="Background: trusted = population validates the anchor offset; provisional = anchor selected but insufficient population validation; retained_stale = retained diagnostic anchor without current evidence; untrusted = no usable anchor-relative basis">Anchor-relative phase trust <span className={styles.metricValue} style={{ color: trustDisplay.color }}>{trustDisplay.display}</span></span>
              <span className={styles.metricPill}>Agree/reject <span className={styles.metricValue}>{syncState.phase_validation_contributors ?? 0}/{syncState.phase_validation_reject_count ?? 0}</span></span>
              <span className={styles.metricPill}>Median Δ <span className={styles.metricValue}>{fmtNumber(syncState.phase_validation_median_error_deg, 2, '°')}</span></span>
              <span className={styles.metricPill}>Candidates <span className={styles.metricValue}>{syncState.phase_anchor_candidate_count ?? candidateRows.length}</span></span>
              {syncState.phase_trust_reason && (
                <span className={styles.metricPill} title="Machine-readable trust derivation reason">Trust reason <span className={styles.metricValue}>{syncState.phase_trust_reason}</span></span>
              )}
              {syncState.phase_blocking_gate && (
                <span className={styles.metricPill} style={{ color: '#ff7b72' }} title="Gate that is currently blocking phase authority">Blocking <span className={styles.metricValue}>{syncState.phase_blocking_gate}</span></span>
              )}
              {syncState.phase_blocking_reason && (
                <span className={styles.metricPill} style={{ color: '#ff7b72' }} title="Why the gate is failing">Reason <span className={styles.metricValue}>{syncState.phase_blocking_reason}</span></span>
              )}
              <span className={styles.metricPill}>Geographic calibration <span className={styles.metricValue}>{geographicPhaseStatus}</span></span>
              <span className={styles.metricPill}>Localisation-safe phase <span className={styles.metricValue} style={{ color: localisationSafePhase ? '#3fb950' : '#ff7b72' }}>{localisationSafePhase ? 'yes' : 'no'}</span></span>
              <span className={styles.metricPill}>Calibration age <span className={styles.metricValue}>{Number.isFinite(geographicPhaseAgeS) ? `${Math.max(0, geographicPhaseAgeS).toFixed(0)}s` : '—'}</span></span>
              <span className={styles.metricPill}>Calibration source <span className={styles.metricValue}>{syncState.geographic_phase_source ?? '—'}</span></span>
              {syncState.geographic_phase_notes && (
                <span className={styles.metricPill}>Calibration notes <span className={styles.metricValue}>{syncState.geographic_phase_notes}</span></span>
              )}
              {geographicPhaseReason && (
                <span className={styles.metricPill} style={{ color: '#ff7b72' }}>Geo reason <span className={styles.metricValue}>{geographicPhaseReason}</span></span>
              )}
            </>
          )}
          {phaseBasis === 'geographic' && (
            <>
              <span className={styles.metricPill} style={{ color: '#3fb950' }}>Geographic phase</span>
              <span className={styles.metricPill}>Phase absolute? <span className={styles.metricValue} style={{ color: '#3fb950' }}>yes</span></span>
              <span className={styles.metricPill}>Radar beam direction known</span>
              <span className={styles.metricPill}>Offset <span className={styles.metricValue}>{fmtNumber(syncState.phase_offset_geographic_deg, 2, '°')}</span></span>
              <span className={styles.metricPill}>Validation <span className={styles.metricValue}>{syncState.phase_validation_status || '—'}</span></span>
              <span className={styles.metricPill}>Geographic calibration <span className={styles.metricValue}>{geographicPhaseStatus}</span></span>
              <span className={styles.metricPill}>Localisation-safe phase <span className={styles.metricValue} style={{ color: localisationSafePhase ? '#3fb950' : '#ff7b72' }}>{localisationSafePhase ? 'yes' : 'no'}</span></span>
              <span className={styles.metricPill}>Calibration age <span className={styles.metricValue}>{Number.isFinite(geographicPhaseAgeS) ? `${Math.max(0, geographicPhaseAgeS).toFixed(0)}s` : '—'}</span></span>
              <span className={styles.metricPill}>Calibration source <span className={styles.metricValue}>{syncState.geographic_phase_source ?? '—'}</span></span>
              {syncState.geographic_phase_notes && (
                <span className={styles.metricPill}>Calibration notes <span className={styles.metricValue}>{syncState.geographic_phase_notes}</span></span>
              )}
            </>
          )}
          {phaseBasis === 'unavailable' && (
            <>
              <span className={styles.metricPill}>Phase unavailable</span>
              <span className={styles.metricPill}>No usable phase basis</span>
              <span className={styles.metricPill}>Geographic beam direction is not known</span>
            </>
          )}
        </div>
      </div>
      <div style={{ display: 'flex', flexWrap: 'wrap', gap: '4px', marginBottom: '6px', fontSize: '0.72rem' }}>
        <span className={styles.metricPill}>Source <span className={styles.metricValue}>{identity?.source ?? 'compact_sync_snapshot'}</span></span>
        <span className={styles.metricPill}>Sync seq <span className={styles.metricValue}>{identity?.syncSequence ?? '—'}</span></span>
        <span className={styles.metricPill}>Sync snapshot ts <span className={styles.metricValue}>
          {Number.isFinite(Number(identity?.snapshotTs)) ? new Date(Number(identity.snapshotTs) * 1000).toLocaleTimeString() : '—'}
        </span></span>
        <span className={styles.metricPill}>Phase state ts <span className={styles.metricValue}>
          {Number.isFinite(Number(identity?.phaseStateTs)) ? new Date(Number(identity.phaseStateTs) * 1000).toLocaleTimeString() : '—'}
        </span></span>
        <span className={styles.metricPill}>Anchor ICAO <span className={styles.metricValue}>{identity?.anchorIcao ?? anchorIcao ?? '—'}</span></span>
      </div>
      {phaseBasis === 'anchor_relative' && syncState.phase_anchor_replacement_reason && (
        <div style={{ color: '#8b949e', fontSize: '0.72rem', marginBottom: '0.35rem' }}>
          Replacement reason <span className={styles.metricValue}>{syncState.phase_anchor_replacement_reason}</span>
        </div>
      )}
      {phaseBasis === 'anchor_relative' && !anchorIcao && (
        <div style={{ color: '#8b949e', fontSize: '0.72rem', marginBottom: '0.35rem' }}>
          No anchor selected: <span className={styles.metricValue}>{humanizeSyncReason(syncState.phase_anchor_no_candidate_reason)}</span>
        </div>
      )}
      {phaseBasis !== 'anchor_relative' && phaseBasis !== 'geographic' && (
        <div style={{ color: '#8b949e', fontSize: '0.72rem', marginBottom: '0.35rem' }}>
          Geographic radar beam direction is not known — phase is {phaseBasis === 'sweep_epoch_only' ? 'sweep-relative' : 'unavailable'}
        </div>
      )}

      {phaseBasis === 'anchor_relative' && (
        <div style={{ display: 'grid', gridTemplateColumns: 'repeat(auto-fit, minmax(320px, 1fr))', gap: '10px' }}>
          <div style={{ overflow: 'auto', border: '1px solid #30363d', background: '#0f141b', minWidth: 0 }}>
            <div style={{ color: '#8b949e', fontSize: '0.72rem', padding: '4px 6px' }}>Anchor candidates</div>
            <table style={tableStyle}>
              <thead>
                <tr>
                  <th style={{ ...thStyle, textAlign: 'left' }}>ICAO</th>
                  <th style={thStyle}>score</th>
                  <th style={thStyle}>spread</th>
                  <th style={thStyle}>count</th>
                  <th style={thStyle}>fit</th>
                  <th style={{ ...thStyle, textAlign: 'left' }}>status</th>
                </tr>
              </thead>
              <tbody>
                {candidateRows.slice(0, 12).map(row => (
                  <tr key={row.icao} style={{ background: row.icao === anchorIcao ? '#388bfd18' : 'transparent' }}>
                    <td style={{ ...tdLeft, fontFamily: 'SFMono-Regular, Consolas, monospace' }}>{row.icao}</td>
                    <td style={tdRight}>{fmtNumber(row.score, 1)}</td>
                    <td style={tdRight}>{fmtNumber(row.spread_deg, 2, '°')}</td>
                    <td style={tdRight}>{row.obs_count ?? '—'}</td>
                    <td style={tdRight}>{fmtNumber(Number(row.fit_eligible_fraction) * 100, 0, '%')}</td>
                    <td style={tdLeft}>{row.status === 'rejected' ? humanizeSyncReason(row.reject_reasons?.join(', ') || 'rejected') : humanizeSyncReason(row.status || 'candidate')}</td>
                  </tr>
                ))}
                {candidateRows.length === 0 && (
                  <tr><td colSpan={6} style={{ ...tdLeft, color: '#8b949e' }}>No candidate ranking yet. {humanizeSyncReason(syncState.phase_anchor_no_candidate_reason)}</td></tr>
                )}
              </tbody>
            </table>
          </div>

          <div style={{ minWidth: 0 }}>
            <div style={{ color: '#8b949e', fontSize: '0.72rem', marginBottom: '2px' }}>Implied phase offset by observation</div>
            <svg width="100%" height={scatterH} viewBox={`0 0 ${scatterW} ${scatterH}`} style={{ background: '#0f141b', border: '1px solid #30363d', display: 'block' }}>
              {[0, 90, 180, 270, 360].map(v => {
                const y = scatterH - (v / 360) * scatterH
                return <line key={v} x1={0} y1={y} x2={scatterW} y2={y} stroke={v === 0 || v === 360 ? '#30363d' : '#21262d'} />
              })}
              {impliedRows.map((obs, idx) => {
                const t = Number(obs.beam_center_us ?? obs.raw_arrival_us)
                const off = Number(obs.implied_phase_offset_deg)
                const anchorDelta = anchorRelativeDelta(obs)
                const x = Number.isFinite(t) ? ((t - tMin) / tSpan) * scatterW : 0
                const y = scatterH - (((off % 360) + 360) % 360 / 360) * scatterH
                const isAnchor = obs.icao === anchorIcao
                const rejected = Boolean(obs.phase_anchor_reject_reason)
                return (
                  <circle
                    key={`${obs.icao}-${t}-${idx}`}
                    cx={x}
                    cy={y}
                    r={isAnchor ? 2.6 : 1.8}
                    fill={isAnchor ? '#ffd166' : rejected ? '#ff7b72' : '#58a6ff'}
                    fillOpacity={isAnchor ? 0.95 : 0.65}
                  >
                    <title>{`${obs.icao || '—'} implied ${off.toFixed(2)}°${Number.isFinite(Number(anchorDelta)) ? ` | anchor Δ ${Number(anchorDelta).toFixed(2)}°` : ''}`}</title>
                  </circle>
                )
              })}
              <text x={2} y={10} fontSize="9" fill="#8b949e">360°</text>
              <text x={2} y={scatterH - 2} fontSize="9" fill="#8b949e">0°</text>
            </svg>
          </div>

          <div style={{ overflow: 'auto', border: '1px solid #30363d', background: '#0f141b', minWidth: 0 }}>
            <div style={{ color: '#8b949e', fontSize: '0.72rem', padding: '4px 6px' }}>Per-aircraft implied offsets</div>
            <table style={tableStyle}>
              <thead>
                <tr>
                  <th style={{ ...thStyle, textAlign: 'left' }}>ICAO</th>
                  <th style={thStyle}>latest offset</th>
                  <th style={thStyle}>anchor Δ</th>
                  <th style={{ ...thStyle, textAlign: 'left' }}>role</th>
                </tr>
              </thead>
              <tbody>
                {latestImpliedRows.slice(0, 20).map((obs, idx) => (
                  <tr key={`${obs.icao}-${obs.beam_center_us}-${idx}`}>
                    <td style={{ ...tdLeft, fontFamily: 'SFMono-Regular, Consolas, monospace' }}>{obs.icao}</td>
                    <td style={tdRight}>{isFiniteValue(obs.implied_phase_offset_deg) ? fmtNumber(obs.implied_phase_offset_deg, 2, '°') : '—'}</td>
                    <td style={tdRight}>{isFiniteValue(anchorRelativeDelta(obs)) ? fmtNumber(anchorRelativeDelta(obs), 2, '°') : '—'}</td>
                    <td style={tdLeft}>{obs.phase_anchor_contributor ? 'anchor contributor' : (obs.phase_anchor_reject_reason || 'validator')}</td>
                  </tr>
                ))}
                {latestImpliedRows.length === 0 && (
                  <tr><td colSpan={4} style={{ ...tdLeft, color: '#8b949e' }}>No implied-offset observations yet.</td></tr>
                )}
              </tbody>
            </table>
          </div>
        </div>
      )}
    </div>
  )
}

// What the code's timing measures from. "No radar timed yet" is only said once the list of
// radars has been read: without it, nothing is known either way.
function timingSourceLabel(timedSite, radarList) {
  if (timedSite) return `Radar ${timedSite.label}, ${timedSite.source === 'pin' ? 'its pin' : 'its fitted place'}`
  if (!radarList.loaded) return radarList.failed ? 'Unknown: the list of radars could not be read' : 'Reading the list of radars…'
  return 'No radar timed yet'
}

function OperatorRadarSummary({
  selectedRow,
  timedSite = null,
  radarList = { loaded: true, failed: false, loadedAt: null },
  syncSnapshot,
  syncFeedStatus,
  onOpenActions,
}) {
  const syncState = selectCurrentSyncState(syncSnapshot)
  const operationalBlocker = formatOperationalBlocker(syncState)
  const operationalPeriod = getOperationalPeriodTriple(syncState)
  const periodContract = syncState?.operational_contract
  const retainedPeriod = periodContract?.period_source === 'go_refined_retained'
    ? periodContract.operational_period_s
    : !syncState && selectedRow?.period_source === 'go_refined_retained'
      ? selectedRow.effective_period_s
      : null
  const retainedRate = isFiniteValue(retainedPeriod)
  const displayedPeriod = retainedRate ? Number(retainedPeriod) : operationalPeriod?.effective
  const syncFeedAgeS = syncFeedStatus?.lastUpdateAt != null
    ? Math.max(0, (Date.now() - syncFeedStatus.lastUpdateAt) / 1000)
    : null
  const operational = syncState?.go_operational_active === true
  const holdover = !operational && syncState?.holdover === true
  const usabilityLabel = operational ? 'Usable' : holdover ? 'Holdover' : syncState ? 'Not usable' : 'Waiting'
  const usabilityStatus = operational ? 'operational' : holdover ? 'holdover' : syncState ? 'unavailable' : 'waiting'
  const hasLatitude = selectedRow?.display_lat != null
  const hasLongitude = selectedRow?.display_lon != null
  const displayLat = Number(selectedRow?.display_lat)
  const displayLon = Number(selectedRow?.display_lon)
  const hasLocation = hasLatitude && hasLongitude && Number.isFinite(displayLat) && Number.isFinite(displayLon)
  const locationSource = selectedRow?.display_source
  const sourceLabel = !hasLocation ? 'No location available'
    : locationSource === 'manual' ? "The code's own pin"
      : locationSource === 'radar'
        ? (selectedRow?.display_place === 'pin' ? "The radar's pin" : 'Found by the radar search')
        : formatAuthorityLabel(locationSource)
  const qualityPct = Number(selectedRow?.quality_pct)
  const hasQuality = selectedRow?.quality_pct != null && Number.isFinite(qualityPct)
  const phaseSafe = syncState?.localisation_safe_phase === true
  const phaseAuthority = syncState?.phase_authority ?? selectedRow?.phase_authority
  const phaseLabel = phaseSafe ? 'Geographic phase safe'
    : phaseAuthority === 'go_runtime' ? 'Beam synced'
      : phaseAuthority === 'holdover' ? 'Beam phase holdover'
        : retainedRate ? 'Awaiting beam sync' : 'Phase unavailable for localisation'
  const blockerTitle = operational ? 'Operational' : operationalBlocker.title
  const blockerExplanation = operational
    ? 'Maintained Go sync is active and available to the radar pipeline.'
    : operationalBlocker.explanation

  return (
    <section className={`${styles.card} ${styles.operatorOverview}`} data-view="operator-workspace">
      <div className={styles.cardHeader}>
        <div>
          <div className={styles.cardTitle}>Radar overview</div>
          <div className={styles.sectionLead}>
            Operational trust, location, timing authority, freshness, and the primary blocker.
          </div>
        </div>
        <button type="button" className={styles.actionsButton} onClick={onOpenActions}>
          Actions
        </button>
      </div>
      <div className={styles.operatorSummary}>
        <div className={styles.operatorSummaryCard}>
          <div className={styles.operatorSummaryLabel}>Usability</div>
          <div className={styles.operatorSummaryValue} data-status={usabilityStatus}>{usabilityLabel}</div>
          <div className={styles.operatorSummaryDetail}>
            {syncFeedAgeS != null ? `Sync updated ${syncFeedAgeS.toFixed(1)}s ago` : 'Waiting for sync state'}
          </div>
        </div>
        <div className={styles.operatorSummaryCard}>
          <div className={styles.operatorSummaryLabel}>Timing measures from</div>
          <div className={styles.operatorSummaryValue}>
            {timingSourceLabel(timedSite, radarList)}
          </div>
          {radarList.loaded && radarList.failed && (
            <div className={styles.operatorSummaryDetail}>
              {`The list of radars could not be refreshed; this is as read at ${new Date(radarList.loadedAt).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' })}.`}
            </div>
          )}
          {timedSite?.overrideKm != null && (
            <div className={styles.operatorSummaryDetail}>
              {`Its fits sit ${timedSite.overrideKm.toFixed(1)} km from its pin, far beyond their spread: check the pin.`}
            </div>
          )}
          <div className={styles.operatorSummaryDetail}>
            {'Aircraft positions use '}
            {hasLocation ? `${displayLat.toFixed(5)}, ${displayLon.toFixed(5)}` : 'no site yet'}
            {hasLocation ? ` (${sourceLabel.toLowerCase()}` : ''}
            {hasLocation ? ')' : ''}
          </div>
        </div>
        <div className={`${styles.operatorSummaryCard} ${styles.operatorBlockerCard}`}>
          <div className={styles.operatorSummaryLabel}>Primary reason</div>
          <div className={styles.operatorSummaryValue}>{blockerTitle}</div>
          <div className={styles.operatorSummaryDetail}>{blockerExplanation}</div>
        </div>
        <div className={styles.operatorSummaryCard}>
          <div className={styles.operatorSummaryLabel}>Timing &amp; phase</div>
          <div className={styles.operatorSummaryValue}>
            {displayedPeriod != null ? `${Number(displayedPeriod).toFixed(4)}s` : 'Period unavailable'}
          </div>
          <div className={styles.operatorSummaryDetail}>
            {retainedRate ? 'Verified period retained · ' : ''}
            {hasQuality ? `${qualityPct}% coherent · ` : ''}
            {phaseLabel}
          </div>
        </div>
      </div>
    </section>
  )
}

function useObservedWidth(fallbackWidth = 980) {
  const elementRef = useRef(null)
  const [width, setWidth] = useState(fallbackWidth)

  useEffect(() => {
    const element = elementRef.current
    if (!element) return undefined

    const applyWidth = nextWidth => {
      if (!Number.isFinite(nextWidth) || nextWidth <= 0) return
      setWidth(current => {
        const measured = Math.max(160, Math.floor(nextWidth))
        return current === measured ? current : measured
      })
    }

    applyWidth(element.getBoundingClientRect().width)
    if (typeof ResizeObserver === 'undefined') return undefined

    const observer = new ResizeObserver(entries => {
      applyWidth(entries[0]?.contentRect?.width)
    })
    observer.observe(element)
    return () => observer.disconnect()
  }, [])

  return [elementRef, width]
}

const CanvasScatterLayer = memo(function CanvasScatterLayer({ width, height, points, label }) {
  const canvasRef = useRef(null)

  useEffect(() => {
    const canvas = canvasRef.current
    if (!canvas) return
    const ratio = Math.max(1, Number(window.devicePixelRatio) || 1)
    canvas.width = Math.round(width * ratio)
    canvas.height = Math.round(height * ratio)
    const context = canvas.getContext('2d')
    if (!context) return
    context.setTransform(ratio, 0, 0, ratio, 0, 0)
    context.clearRect(0, 0, width, height)
    for (const point of points) {
      context.globalAlpha = point.opacity ?? 1
      context.beginPath()
      context.arc(point.x, point.y, point.radius ?? 2, 0, Math.PI * 2)
      context.fillStyle = point.fill
      context.fill()
      if (point.stroke && (point.strokeWidth ?? 0) > 0) {
        context.lineWidth = point.strokeWidth
        context.strokeStyle = point.stroke
        context.stroke()
      }
    }
    context.globalAlpha = 1
  }, [height, points, width])

  return (
    <canvas
      ref={canvasRef}
      className={styles.chartCanvas}
      role="img"
      aria-label={label}
    />
  )
})

// One chip per radar on the code (its colour, label, turn and how many bursts are its), then the bursts no radar explains.
function RadarBurstChips({ radars, counts }) {
  if (radars.length === 0) return null
  return (
    <div style={{ display: 'flex', flexWrap: 'wrap', justifyContent: 'center', gap: '0.4rem', margin: '0.5rem 0' }}>
      {radars.map((radar, index) => (
        <span key={radar.id} className={styles.metricPill}>
          <span style={{ display: 'inline-block', width: 8, height: 8, borderRadius: '50%', background: radar.colour, marginRight: 6 }} />
          {radar.label} · {(radarTurnUs(radar) / 1e6).toFixed(3)} s{radar.timing ? ' · timing' : ''}
          <span className={styles.metricValue}>{counts.byRadar[index] ?? 0}</span>
        </span>
      ))}
      <span className={styles.metricPill}>
        <span style={{ display: 'inline-block', width: 8, height: 8, borderRadius: '50%', background: NO_RADAR_COLOUR, marginRight: 6 }} />
        No radar
        <span className={styles.metricValue}>{counts.none}</span>
      </span>
    </div>
  )
}

function countByRadar(radars, indexes) {
  const counts = { byRadar: radars.map(() => 0), none: 0 }
  for (const index of indexes) {
    if (index == null) counts.none += 1
    else counts.byRadar[index] += 1
  }
  return counts
}

function RotationAlignmentPanel({
  iid,
  selectedIcao,
  onSelectIcao,
  syncSnapshot,
  chartHistory,
  syncFeedStatus,
  timingNowUs,
  codeRadars = NO_RADARS,
  debugMode = false,
}) {
  const [workspaceView, setWorkspaceView] = useState(RADAR_WORKSPACE_OPERATOR)
  const [alignmentMode, setAlignmentMode] = useState(BURST_SYNC_VIEW_MODE_RESIDUALS)
  const [residualChartMode, setResidualChartMode] = useState(RESIDUAL_CHART_MODE_RECORDED)
  const [syncDrivingOnlyMode, setSyncDrivingOnlyMode] = useState('sync')
  const [showDf11Overlay, setShowDf11Overlay] = useState('show')
  const [residualBasisMode, setResidualBasisMode] = useState(RESIDUAL_BASIS_RUNTIME_EFFECTIVE)
  const [chartHostRef, chartW] = useObservedWidth()
  const diagnosticsVisible = debugMode && workspaceView === RADAR_WORKSPACE_DIAGNOSTICS
  const timelineShown = alignmentMode === BURST_SYNC_VIEW_MODE_LEGACY || alignmentMode === BURST_SYNC_VIEW_MODE_HISTOGRAM
  // The residuals view needs the timeline only to tell which radar each burst came from, so it polls slowly.
  const { data: legacyTimeline, loading: legacyLoading } = useIidTimeline(
    iid,
    timelineShown || codeRadars.length > 0,
    BURST_SYNC_ALIGNMENT_WINDOW_S,
    timelineShown ? BURST_SYNC_POLL_MS : RADAR_ATTRIBUTION_POLL_MS,
  )
  const streamStatus = syncFeedStatus ?? {
    connected: false,
    mode: 'idle',
    lastUpdateAt: null,
    sequence: null,
    fallback: false,
  }
  const burstTimeline = chartHistory
  const rotation = syncSnapshot?.rotation ?? null
  const rawRecordedObservations = Array.isArray(burstTimeline?.recorded_observations)
    ? burstTimeline.recorded_observations
    : []
  const rawRecordedDf11ResidualDots = Array.isArray(burstTimeline?.recorded_df11_residual_observations)
    ? burstTimeline.recorded_df11_residual_observations
    : []
  const recomputedObservationsByBasis = burstTimeline?.recomputed_observations_by_basis ?? {}
  const recomputedDf11ByBasis = burstTimeline?.recomputed_df11_residual_observations_by_basis ?? {}
  const backendRecordedEventDiagnostics = burstTimeline?.recorded_event_diagnostics ?? null
  const projectionBasisOptions = useMemo(
    () => Array.isArray(burstTimeline?.projection_basis_options)
      ? burstTimeline.projection_basis_options
      : [],
    [burstTimeline?.projection_basis_options],
  )
  const availableRecomputedBasisIds = useMemo(
    () => projectionBasisOptions
      .filter(option => (
        option?.mode === RESIDUAL_CHART_MODE_RECOMPUTED
        && option?.available
        && (
          Array.isArray(recomputedObservationsByBasis?.[option.id])
          || Array.isArray(recomputedDf11ByBasis?.[option.id])
        )
      ))
      .map(option => option.id),
    [projectionBasisOptions, recomputedDf11ByBasis, recomputedObservationsByBasis],
  )
  const activeRecomputedBasis = availableRecomputedBasisIds.includes(residualBasisMode)
    ? residualBasisMode
    : (availableRecomputedBasisIds[0] ?? '')
  const recomputedObservations = Array.isArray(recomputedObservationsByBasis?.[activeRecomputedBasis])
    ? recomputedObservationsByBasis[activeRecomputedBasis]
    : []
  const recomputedDf11ResidualDots = Array.isArray(recomputedDf11ByBasis?.[activeRecomputedBasis])
    ? recomputedDf11ByBasis[activeRecomputedBasis]
    : []
  const alignmentStatus = burstTimeline?.alignment_status ?? null
  const syncModeDiagnostics = burstTimeline?.sync_mode_diagnostics ?? null
  const burstSyncDiagnostic = burstTimeline?.burst_sync_diagnostic ?? null
  const displayRetentionDiagnostic = burstTimeline?.display_retention_diagnostic ?? null
  const syncHorizons = burstTimeline?.sync_horizons ?? null
  const legacyIcaosRaw = Array.isArray(legacyTimeline?.icaos) ? legacyTimeline.icaos : []
  const syncState = selectCurrentSyncState(syncSnapshot)
  const hardRejectCounters = formatHardResidualRejectCounters(syncState)
  const operationalBlocker = useMemo(
    () => formatOperationalBlocker(syncState),
    [syncState],
  )
  const phaseIdentity = useMemo(() => ({
    source: syncSnapshot?.transport?.source ?? 'compact_sync_snapshot',
    syncSequence: syncSnapshot?.sequence ?? streamStatus.sequence ?? null,
    snapshotTs: syncSnapshot?.server_ts ?? null,
    phaseStateTs: syncState?.last_sync_update_ts ?? null,
    anchorIcao: syncState?.phase_anchor_icao ?? null,
  }), [syncSnapshot, streamStatus.sequence, syncState])
  const populationIdentity = useMemo(() => ({
    source: chartHistory?.transport?.source ?? 'chart_history',
    chartSequence: chartHistory?.sequence ?? null,
    syncSequence: syncSnapshot?.sequence ?? streamStatus.sequence ?? null,
    snapshotTs: chartHistory?.server_ts ?? null,
    summaryTs: chartHistory?.server_ts ?? null,
    summaryWindowS: chartHistory?.window_s ?? chartHistory?.population_residual_monitor?.window_s ?? null,
  }), [chartHistory, syncSnapshot, streamStatus.sequence, burstTimeline])
  const loading = legacyLoading || streamStatus.mode === 'connecting' || streamStatus.mode === 'reconnecting'
  const operationalPeriod = getOperationalPeriodTriple(syncState)
  const periodS = operationalPeriod?.effective ?? null
  // Compatibility-only view: this legacy timeline is never used by operational mode.
  const legacyCompatibilityPeriodS = legacyTimeline?.dominant_period_s ?? rotation?.period_s ?? null
  const secondaryCandidate = legacyTimeline?.secondary_candidate ?? null
  const bufferWindowUs = Math.max(
    10 * 1_000_000,
    Number(burstTimeline?.window_s ?? BURST_SYNC_ALIGNMENT_WINDOW_S) * 1_000_000,
  )
  const recordedObservations = rawRecordedObservations
  const recordedDf11ResidualDots = rawRecordedDf11ResidualDots
  const frontendRecordedBufferSize = recordedObservations.length + recordedDf11ResidualDots.length
  const recordedEventDiagnostics = {
    ...(backendRecordedEventDiagnostics ?? {}),
    frontend_recorded_buffer_size: frontendRecordedBufferSize,
  }
  const observations = residualChartMode === RESIDUAL_CHART_MODE_RECOMPUTED
    ? recomputedObservations
    : recordedObservations
  const activeDf11ResidualDots = residualChartMode === RESIDUAL_CHART_MODE_RECOMPUTED
    ? recomputedDf11ResidualDots
    : recordedDf11ResidualDots
  const latestResidualUs = useMemo(() => {
    let latestUs = 0
    for (const observation of observations) {
      const value = Number(observation?.beam_center_us ?? 0)
      if (Number.isFinite(value)) latestUs = Math.max(latestUs, value)
    }
    for (const dot of activeDf11ResidualDots) {
      const value = Number(dot?.arrival_beast_us ?? 0)
      if (Number.isFinite(value)) latestUs = Math.max(latestUs, value)
    }
    return latestUs
  }, [activeDf11ResidualDots, observations])
  const windowSpanUs = bufferWindowUs
  const windowEndUs = latestResidualUs > 0 ? latestResidualUs : timingNowUs
  const windowStartUs = Math.max(0, windowEndUs - windowSpanUs)
  const residualChartView = useMemo(
    () => buildResidualChartViewModel({
      observations,
      df11Dots: activeDf11ResidualDots,
      windowStartUs,
      windowEndUs,
      selectedIcao,
      syncDrivingOnly: syncDrivingOnlyMode === 'sync',
      classifyObservation: classifyResidualDiagnosticRow,
    }),
    [
      observations,
      activeDf11ResidualDots,
      selectedIcao,
      syncDrivingOnlyMode,
      windowEndUs,
      windowStartUs,
    ],
  )
  const {
    allObservations: allFilteredObs,
    allDf11Dots: allDf11ResidualDots,
    visibleObservations: filteredObservations,
    inlierCount,
    softCount,
    rejectedCount,
    syncDrivingCount,
    nonSyncDrivingCount,
    fullInlierCount,
    fullSoftCount,
    fullRejectedCount,
    fullSyncFitCount,
    fullNonSyncBurstCount,
    fullDfEarlyCount,
    fullDfOnTimeCount,
    fullDfLateCount,
    phaseBasisCounts,
    sourceCounts,
    phaseResidualRows,
    rangeResidualRows,
    foldedPhaseCurve,
    maxAbsResidualBursts,
    maxAbsResidualDf11: visibleDf11MaxAbsResidual,
  } = residualChartView
  const activeProjectionOption = projectionBasisOptions.find(option => option?.id === activeRecomputedBasis)
  const displayedResidualBasis = residualChartMode === RESIDUAL_CHART_MODE_RECORDED
    ? 'recorded event basis'
    : (activeProjectionOption?.label ?? 'recomputed basis unavailable')
  const burstResidualValue = (obs) => Number(obs?.residual_deg)
  const burstResidualLabel = residualChartMode === RESIDUAL_CHART_MODE_RECORDED
    ? 'recorded event residual'
    : `${displayedResidualBasis} residual`
  const visibleDf11ResidualDots = useMemo(
    () => showDf11Overlay === 'show' ? residualChartView.visibleDf11Dots : [],
    [residualChartView.visibleDf11Dots, showDf11Overlay],
  )
  const maxAbsResidualDf11 = showDf11Overlay === 'show' ? visibleDf11MaxAbsResidual : 0
  const dfEarlyCount = visibleDf11ResidualDots.length > 0 ? fullDfEarlyCount : 0
  const dfOnTimeCount = visibleDf11ResidualDots.length > 0 ? fullDfOnTimeCount : 0
  const dfLateCount = visibleDf11ResidualDots.length > 0 ? fullDfLateCount : 0
  const residualDiagSummary = useMemo(
    () => summarizeResidualDiagnostics(allFilteredObs, allDf11ResidualDots),
    [allFilteredObs, allDf11ResidualDots],
  )
  const sortedLegacyIcaos = useMemo(() => [...legacyIcaosRaw].sort((a, b) => {
    if ((b.arrivals_us?.length ?? 0) !== (a.arrivals_us?.length ?? 0)) {
      return (b.arrivals_us?.length ?? 0) - (a.arrivals_us?.length ?? 0)
    }
    return a.icao.localeCompare(b.icao)
  }), [legacyIcaosRaw])
  // Which of the code's radars each burst came from, judged per aircraft from all its bursts (see burstRadarIndexes).
  const legacyIcaosForCode = legacyTimeline?.iid === iid ? legacyIcaosRaw : NO_RADARS
  const legacyRadarIndexes = useMemo(() => new Map(legacyIcaosForCode.map(entry => [
    entry.icao,
    codeRadars.length > 0 ? burstRadarIndexes(codeRadars, entry.arrivals_us ?? []) : [],
  ])), [codeRadars, legacyIcaosForCode])
  const burstRadarOf = useMemo(() => {
    const result = new Map()
    if (codeRadars.length === 0) return result
    const byIcao = new Map()
    const add = (icao, t, observation) => {
      if (!icao || !Number.isFinite(t)) return
      if (!byIcao.has(icao)) byIcao.set(icao, [])
      byIcao.get(icao).push([t, observation])
    }
    for (const entry of legacyIcaosForCode) for (const t of entry.arrivals_us ?? []) add(entry.icao, Number(t), null)
    for (const observation of observations) add(observation?.icao, Number(observation?.beam_center_us), observation)
    for (const rows of byIcao.values()) {
      const indexes = burstRadarIndexes(codeRadars, rows.map(([t]) => t))
      rows.forEach(([, observation], index) => { if (observation) result.set(observation, indexes[index]) })
    }
    return result
  }, [codeRadars, legacyIcaosForCode, observations])
  const legacyRadarCounts = useMemo(
    () => countByRadar(codeRadars, [...legacyRadarIndexes.values()].flat()),
    [codeRadars, legacyRadarIndexes],
  )
  const sortedIcaos = useMemo(() => {
    const counts = new Map()
    for (const obs of observations) {
      if (!obs?.icao) continue
      counts.set(obs.icao, (counts.get(obs.icao) ?? 0) + 1)
    }
    if (counts.size === 0) {
      for (const entry of sortedLegacyIcaos) {
        if (!entry?.icao) continue
        counts.set(entry.icao, Number(entry.arrivals_us?.length ?? 0))
      }
    }
    return [...counts.entries()]
      .map(([icao, count]) => ({ icao, count }))
      .sort((a, b) => (b.count - a.count) || a.icao.localeCompare(b.icao))
  }, [observations, sortedLegacyIcaos])
  const recordedBurstEventsInWindow = useMemo(
    () => recordedObservations.filter(obs => {
      const sampleUs = Number(obs?.beam_center_us ?? 0)
      return Number.isFinite(sampleUs) && sampleUs >= windowStartUs && sampleUs <= windowEndUs
    }),
    [recordedObservations, windowEndUs, windowStartUs],
  )

  useEffect(() => {
    if (residualChartMode === RESIDUAL_CHART_MODE_RECORDED) {
      setResidualBasisMode(RESIDUAL_BASIS_RECORDED_EVENT)
      return
    }
    if (!availableRecomputedBasisIds.includes(residualBasisMode)) {
      setResidualBasisMode(availableRecomputedBasisIds[0] ?? '')
    }
  }, [availableRecomputedBasisIds, residualBasisMode, residualChartMode])

  function handleWorkspaceView(nextView) {
    setWorkspaceView(nextView)
    if (nextView === RADAR_WORKSPACE_OPERATOR) {
      setAlignmentMode(BURST_SYNC_VIEW_MODE_RESIDUALS)
      setResidualChartMode(RESIDUAL_CHART_MODE_RECORDED)
      setResidualBasisMode(RESIDUAL_BASIS_RECORDED_EVENT)
      setSyncDrivingOnlyMode('sync')
      setShowDf11Overlay('hide')
    }
  }

  const residualChartH = 340
  const padL = 58
  const padR = 26
  const padT = 24
  const padB = 40
  const chartH = residualChartH
  const plotW = chartW - padL - padR
  const plotH = chartH - padT - padB
  // The time axis runs from the oldest point shown to the latest, so the points fill the chart.
  const plotStartUs = useMemo(() => {
    let oldestUs = Infinity
    for (const observation of filteredObservations) oldestUs = Math.min(oldestUs, Number(observation?.beam_center_us))
    for (const dot of visibleDf11ResidualDots) oldestUs = Math.min(oldestUs, Number(dot?.arrival_beast_us))
    return Number.isFinite(oldestUs) && oldestUs < windowEndUs ? Math.max(windowStartUs, oldestUs) : windowStartUs
  }, [filteredObservations, visibleDf11ResidualDots, windowEndUs, windowStartUs])
  const spanUs = Math.max(1, windowEndUs - plotStartUs)
  const residualRadarCounts = useMemo(
    () => countByRadar(codeRadars, filteredObservations.map(observation => burstRadarOf.get(observation))),
    [burstRadarOf, codeRadars, filteredObservations],
  )
  const jitterDeg = Number(syncState?.sync_jitter_deg)
  const yAbs = Math.min(
    180,
    Math.max(45, Math.max(maxAbsResidualBursts, maxAbsResidualDf11) * 1.25, Number.isFinite(jitterDeg) ? jitterDeg * 4 : 0),
  )
  const recomputedPointsNote = sourceCounts.recomputed > 0
    ? `${sourceCounts.recomputed} points from before this chart was opened are recalculated with the sync state of that moment. Newer points are recorded as they arrive.`
    : null
  const df11DotsNote = burstSyncDiagnostic?.radar_position_available === false && allDf11ResidualDots.length === 0
    ? 'DF11 early/late dots need a radar position, which this IID does not have yet.'
    : null
  const recordedPhaseEmptyReason = (() => {
    if (residualChartMode !== RESIDUAL_CHART_MODE_RECORDED) {
      return phaseResidualRows.length === 0 ? 'No projected residual-vs-bearing rows for this view.' : null
    }
    if (recordedObservations.length === 0) return 'no recorded burst events'
    if (recordedBurstEventsInWindow.length === 0) return 'events outside display window'
    if (selectedIcao && filteredObservations.length === 0) return 'all events filtered by ICAO selection'
    if (phaseResidualRows.length === 0) {
      if (burstSyncDiagnostic?.radar_position_available === false) {
        return `recorded events missing bearing/range because radar position is unavailable (${recordedEventDiagnostics?.recorded_events_missing_bearing ?? recordedBurstEventsInWindow.length})`
      }
      return `recorded events missing bearing (${recordedEventDiagnostics?.recorded_events_missing_bearing ?? recordedBurstEventsInWindow.length})`
    }
    return null
  })()
  const recordedRangeEmptyReason = (() => {
    if (residualChartMode !== RESIDUAL_CHART_MODE_RECORDED) {
      return rangeResidualRows.length === 0 ? 'No projected residual-vs-range rows for this view.' : null
    }
    if (recordedObservations.length === 0) return 'no recorded burst events'
    if (recordedBurstEventsInWindow.length === 0) return 'events outside display window'
    if (selectedIcao && filteredObservations.length === 0) return 'all events filtered by ICAO selection'
    if (burstSyncDiagnostic?.radar_position_available === false && filteredObservations.length > 0) {
      return `recorded events missing bearing/range because radar position is unavailable (${recordedEventDiagnostics?.recorded_events_missing_range ?? filteredObservations.length})`
    }
    if (filteredObservations.length > 0 && filteredObservations.every(obs => !Number.isFinite(Number(obs?.range_nm)))) {
      return `recorded events missing range (${recordedEventDiagnostics?.recorded_events_missing_range ?? filteredObservations.length})`
    }
    if (filteredObservations.length > 0 && filteredObservations.every(obs => !Number.isFinite(Number(obs?.corrected_residual_deg)))) {
      return `recorded events missing corrected residual (${recordedEventDiagnostics?.recorded_events_missing_corrected_residual ?? filteredObservations.length})`
    }
    if (rangeResidualRows.length === 0) {
      return 'all events filtered by classification'
    }
    return null
  })()
  const burstIntervalMaxS = 20
  const shownPeriodS = alignmentMode === BURST_SYNC_VIEW_MODE_LEGACY ? legacyCompatibilityPeriodS : periodS
  const phaseChartH = 220
  const auxChartH = 220
  const phasePadL = 58
  const phasePadR = 26
  const phasePadT = 24
  const phasePadB = 40
  const phasePlotW = chartW - phasePadL - phasePadR
  const phasePlotH = phaseChartH - phasePadT - phasePadB
  const maxRangeNm = rangeResidualRows.length > 0
    ? Math.max(10, ...rangeResidualRows.map(row => row.rangeNm))
    : 10

  function sampleUsToX(sampleUs) {
    return padL + ((sampleUs - plotStartUs) / spanUs) * plotW
  }

  function obsToX(obs) {
    return sampleUsToX(Number(obs.beam_center_us ?? plotStartUs))
  }

  function residualToY(residualDeg) {
    return padT + ((yAbs - residualDeg) / (2 * yAbs)) * plotH
  }

  function phaseToX(phaseDeg) {
    const normalized = ((Number(phaseDeg) % 360) + 360) % 360
    return phasePadL + (normalized / 360) * phasePlotW
  }

  function phaseResidualToY(residualDeg) {
    return phasePadT + ((yAbs - residualDeg) / (2 * yAbs)) * phasePlotH
  }

  function rangeToX(rangeNm) {
    return phasePadL + (Math.max(0, Number(rangeNm)) / Math.max(1, maxRangeNm)) * phasePlotW
  }

  const mainCanvasPoints = useMemo(() => {
    const burstRows = downsampleScatterByPixel(filteredObservations, {
      x: observation => (
        (Number(observation?.beam_center_us ?? plotStartUs) - plotStartUs)
        / spanUs
      ) * plotW,
      y: observation => Number(observation?.residual_deg),
      series: observation => {
        const meta = classifyResidualDiagnosticRow(observation)
        return `burst:${observation?.classification ?? 'unknown'}:${meta.familyRole}:${meta.classifierInput}:${burstRadarOf.get(observation) ?? 'none'}`
      },
      width: plotW,
    })
    const df11Rows = downsampleScatterByPixel(visibleDf11ResidualDots, {
      x: dot => (
        (Number(dot?.arrival_beast_us ?? plotStartUs) - plotStartUs)
        / spanUs
      ) * plotW,
      y: dot => Number(dot?.residual_deg),
      series: dot => `df11:${dot?.timing_class ?? 'unknown'}`,
      width: plotW,
    })
    return [
      ...df11Rows.map(dot => ({
        x: padL + (
          (Number(dot?.arrival_beast_us ?? plotStartUs) - plotStartUs)
          / spanUs
        ) * plotW,
        y: padT + ((yAbs - Number(dot?.residual_deg ?? 0)) / (2 * yAbs)) * plotH,
        radius: 1.9,
        fill: timingClassColor(dot?.timing_class),
        opacity: 0.35,
      })),
      ...burstRows.map(observation => {
        const meta = classifyResidualDiagnosticRow(observation)
        const syncEligible = meta.classifierInput
        // With the code's radars known, each burst takes its radar's colour; otherwise the old family accent.
        const radarIndex = burstRadarOf.get(observation)
        const radarFill = codeRadars.length > 0
          ? (radarIndex == null ? NO_RADAR_COLOUR : codeRadars[radarIndex].colour)
          : null
        const familyAccent = radarFill
          ? null
          : meta.familyRole === 'dominant'
          ? '#3fb950'
          : (meta.familyRole === 'secondary' || meta.familyRole === 'outlier')
            ? '#d29922'
            : null
        const radiusBase = syncEligible ? 2.7 : 2.1
        const weight = Number(observation?.weight ?? 0)
        return {
          x: padL + (
            (Number(observation?.beam_center_us ?? plotStartUs) - plotStartUs)
            / spanUs
          ) * plotW,
          y: padT + ((yAbs - Number(observation?.residual_deg ?? 0)) / (2 * yAbs)) * plotH,
          radius: Math.max(radiusBase, Math.min(5.4, radiusBase + weight * 2.2)),
          fill: radarFill ?? burstSyncClassColor(observation?.classification),
          opacity: syncEligible ? 0.92 : 0.45,
          stroke: selectedIcao === observation?.icao
            ? '#ffd166'
            : (familyAccent ?? (syncEligible ? null : '#30363d')),
          strokeWidth: selectedIcao === observation?.icao ? 1.2 : (familyAccent ? 1.1 : (syncEligible ? 0 : 0.8)),
        }
      }),
    ]
  }, [
    burstRadarOf,
    codeRadars,
    filteredObservations,
    padL,
    padT,
    plotH,
    plotW,
    plotStartUs,
    selectedIcao,
    spanUs,
    visibleDf11ResidualDots,
    yAbs,
  ])
  // A residual point takes its burst's radar colour once the code's radars are known, as on the timeline.
  const residualFill = useCallback(row => {
    if (codeRadars.length === 0) return burstSyncClassColor(row?.classification)
    const radarIndex = burstRadarOf.get(row?.observation)
    return radarIndex == null ? NO_RADAR_COLOUR : codeRadars[radarIndex].colour
  }, [burstRadarOf, codeRadars])
  const residualSeries = useCallback(
    row => `${row?.classification ?? 'unknown'}:${burstRadarOf.get(row?.observation) ?? 'none'}`,
    [burstRadarOf],
  )
  const phaseCanvasPoints = useMemo(() => {
    const rows = downsampleScatterByPixel(phaseResidualRows, {
      x: row => (((Number(row?.phaseDeg) % 360) + 360) % 360) / 360 * phasePlotW,
      y: row => Number(row?.residualDeg),
      series: residualSeries,
      width: phasePlotW,
    })
    return rows.map(row => ({
      x: phasePadL + (((Number(row?.phaseDeg) % 360) + 360) % 360) / 360 * phasePlotW,
      y: phasePadT + ((yAbs - Number(row?.residualDeg)) / (2 * yAbs)) * phasePlotH,
      radius: 2.2,
      fill: residualFill(row),
      opacity: 0.78,
    }))
  }, [phasePadL, phasePadT, phasePlotH, phasePlotW, phaseResidualRows, residualFill, residualSeries, yAbs])
  const rangeCanvasPoints = useMemo(() => {
    const rows = downsampleScatterByPixel(rangeResidualRows, {
      x: row => Math.max(0, Number(row?.rangeNm)) / Math.max(1, maxRangeNm) * phasePlotW,
      y: row => Number(row?.residualCorrectedDeg),
      series: residualSeries,
      width: phasePlotW,
    })
    return rows.map(row => ({
      x: phasePadL + Math.max(0, Number(row?.rangeNm)) / Math.max(1, maxRangeNm) * phasePlotW,
      y: phasePadT + ((yAbs - Number(row?.residualCorrectedDeg)) / (2 * yAbs)) * phasePlotH,
      radius: 2.2,
      fill: residualFill(row),
      opacity: 0.78,
    }))
  }, [maxRangeNm, phasePadL, phasePadT, phasePlotH, phasePlotW, rangeResidualRows, residualFill, residualSeries, yAbs])
  const latestBurstAnnotation = filteredObservations.at(-1) ?? null

  function legacyClassColor(classification, selected) {
    switch (classification) {
      case 'primary': return '#58a6ff'
      case 'primary_harmonic': return '#3fb950'
      case 'secondary': return '#d2a8ff'
      case 'residual': return '#ff7b72'
      default: return selected ? '#ffd166' : '#8b949e'
    }
  }
  // The shared-code rows need room on the left for each aircraft's address and burst count.
  const legacyPadL = 104
  const legacyPlotW = chartW - legacyPadL - padR
  const legacyDisplayIcaos = selectedIcao
    ? sortedLegacyIcaos.filter(entry => entry.icao === selectedIcao)
    : [...sortedLegacyIcaos].sort((a, b) => a.icao.localeCompare(b.icao))
  const syncFeedAgeS = streamStatus.lastUpdateAt != null
    ? Math.max(0, (Date.now() - streamStatus.lastUpdateAt) / 1000)
    : null

  if (iid == null) {
    return (
      <section className={styles.card}>
        <div className={styles.cardHeader}>
          <div>
            <div className={styles.cardTitle}>Radar Operator Workspace</div>
            <div className={styles.sectionLead}>
              Select an IID to review radar usability, location, and the primary operational blocker.
            </div>
          </div>
        </div>
        <div className={styles.empty}>Choose an IID from the selector above.</div>
      </section>
    )
  }

  return (
    <section ref={chartHostRef} className={styles.card} data-panel="rotation-alignment">
      <div className={styles.cardHeader}>
        <div>
          <div className={styles.cardTitle}>
            {workspaceView === RADAR_WORKSPACE_OPERATOR ? 'Alignment evidence' : 'Burst Sync Diagnostics'}
          </div>
          <div className={styles.sectionLead}>
            {alignmentMode !== BURST_SYNC_VIEW_MODE_RESIDUALS
              ? 'Compare recurring burst intervals across aircraft.'
              : workspaceView === RADAR_WORKSPACE_OPERATOR
                ? 'Recorded sync-driving residuals show whether the maintained timing model remains aligned.'
                : `Chart mode: ${residualChartMode === RESIDUAL_CHART_MODE_RECORDED ? 'Recorded immutable event history' : 'Recomputed current projection'}. Residual basis: ${displayedResidualBasis}.`}
          </div>
        </div>
        <div className={styles.workspaceControls}>
          <label className={styles.metricPill}>
            Alignment view
            <select
              value={alignmentMode}
              onChange={e => setAlignmentMode(e.target.value)}
              className={styles.diagnosticSelect}
            >
              <option value={BURST_SYNC_VIEW_MODE_RESIDUALS}>Burst Sync Residuals</option>
              <option value={BURST_SYNC_VIEW_MODE_HISTOGRAM}>Burst interval histogram</option>
              <option value={BURST_SYNC_VIEW_MODE_LEGACY}>Shared-IID evidence</option>
            </select>
          </label>
          {/* Only in debug mode is there a second view to switch to. */}
          {debugMode && (
            <div className={styles.workspaceTabs} role="tablist" aria-label="Radar workspace view">
              <button
                type="button"
                role="tab"
                aria-selected={workspaceView === RADAR_WORKSPACE_OPERATOR}
                className={`${styles.workspaceTab} ${workspaceView === RADAR_WORKSPACE_OPERATOR ? styles.workspaceTabActive : ''}`}
                onClick={() => handleWorkspaceView(RADAR_WORKSPACE_OPERATOR)}
              >
                Operator
              </button>
              <button
                type="button"
                role="tab"
                aria-selected={diagnosticsVisible}
                className={`${styles.workspaceTab} ${diagnosticsVisible ? styles.workspaceTabActive : ''}`}
                onClick={() => handleWorkspaceView(RADAR_WORKSPACE_DIAGNOSTICS)}
              >
                Diagnostics
              </button>
            </div>
          )}
        </div>
        {diagnosticsVisible && (
        <div className={styles.metricRow} data-view="diagnostics-workspace">
          <span className={styles.metricPill}>
            Sync mode <span className={styles.metricValue}>{syncModeDiagnostics?.active_label ?? '—'}</span>
          </span>
          {alignmentMode === BURST_SYNC_VIEW_MODE_RESIDUALS && (
            <span className={styles.metricPill} title="Recorded keeps immutable history captured at event time. Recomputed redraws retained burst buffer against current sync state.">
              Chart mode
              <select
                value={residualChartMode}
                onChange={e => setResidualChartMode(e.target.value)}
                className={styles.diagnosticSelect}
              >
                <option value={RESIDUAL_CHART_MODE_RECORDED}>Recorded residuals</option>
                <option value={RESIDUAL_CHART_MODE_RECOMPUTED}>Recomputed residuals</option>
              </select>
            </span>
          )}
          {alignmentMode === BURST_SYNC_VIEW_MODE_RESIDUALS && (
            <span className={styles.metricPill} title="When sync-driving only, only burst-centre observations with sync_update_eligible=true AND fit_eligible=true are plotted. DF11 overlay dots are hidden. Excluded burst diagnostics have different opacity and stroke in all-diagnostics mode.">
              Sync-driving only
              <select
                value={syncDrivingOnlyMode}
                onChange={e => setSyncDrivingOnlyMode(e.target.value)}
                className={styles.diagnosticSelect}
              >
                <option value="all">All diagnostics</option>
                <option value="sync">Sync-driving only</option>
              </select>
            </span>
          )}
          {alignmentMode === BURST_SYNC_VIEW_MODE_RESIDUALS && (
            <span className={styles.metricPill} title="Show individual DF11 reply residual dots as an overlay on the burst-centre chart.">
              DF11 overlay
              <select
                value={showDf11Overlay}
                onChange={e => setShowDf11Overlay(e.target.value)}
                className={styles.diagnosticSelect}
              >
                <option value="show">Show DF11 dots</option>
                <option value="hide">Hide DF11 dots</option>
              </select>
            </span>
          )}
          {alignmentMode === BURST_SYNC_VIEW_MODE_RESIDUALS && (
            <span className={styles.metricPill} title="Recorded mode always uses stored event values. Recomputed mode projects retained events against the selected current model basis.">
              Residual basis
              <select
                value={residualChartMode === RESIDUAL_CHART_MODE_RECORDED ? RESIDUAL_BASIS_RECORDED_EVENT : activeRecomputedBasis}
                onChange={e => setResidualBasisMode(e.target.value)}
                className={styles.diagnosticSelect}
              >
                {residualChartMode === RESIDUAL_CHART_MODE_RECORDED ? (
                  <option value={RESIDUAL_BASIS_RECORDED_EVENT}>recorded event basis</option>
                ) : (
                  <>
                    {availableRecomputedBasisIds.length === 0 && (
                      <option value="">recomputed basis unavailable</option>
                    )}
                    {projectionBasisOptions
                      .filter(option => option?.mode === RESIDUAL_CHART_MODE_RECOMPUTED)
                      .map(option => (
                        <option
                          key={option.id}
                          value={option.id}
                          disabled={!availableRecomputedBasisIds.includes(option.id)}
                        >
                          {option.label}
                        </option>
                      ))}
                  </>
                )}
              </select>
            </span>
          )}
          <span className={styles.metricPill}>
            Status <span className={styles.metricValue}>{rotation?.status ?? '—'}</span>
          </span>
          <span className={styles.metricPill}>
            Readiness <span className={styles.metricValue}>{rotation?.primary_readiness ?? '—'}</span>
          </span>
          <span className={styles.metricPill}>
            Period <span className={styles.metricValue}>{shownPeriodS != null ? `${shownPeriodS.toFixed(4)}s` : '—'}</span>
          </span>
          <div
            style={{
              flexBasis: '100%',
              border: '1px solid #30363d',
              borderRadius: '8px',
              padding: '0.6rem 0.7rem',
              background: '#0f141b',
            }}
          >
            <div style={{ color: '#8b949e', fontSize: '0.72rem', marginBottom: '4px' }}>Why not operational?</div>
            <div style={{ display: 'flex', gap: '0.55rem', alignItems: 'center', flexWrap: 'wrap' }}>
              <span className={styles.metricPill} style={{ margin: 0 }}>
                Primary reason <span className={styles.metricValue}>{operationalBlocker.title}</span>
              </span>
              <span style={{ color: '#c9d1d9', fontSize: '0.8rem' }}>{operationalBlocker.explanation}</span>
            </div>
            <div style={{ display: 'flex', gap: '0.45rem', flexWrap: 'wrap', marginTop: '0.45rem' }}>
              {operationalBlocker.facts.map((fact, idx) => (
                <span key={`${fact.label}-${idx}`} className={styles.metricPill} style={{ margin: 0 }}>
                  {fact.label} <span className={styles.metricValue}>{fact.value}</span>
                </span>
              ))}
            </div>
            <details style={{ marginTop: '0.45rem' }}>
              <summary style={{ cursor: 'pointer', color: '#8b949e', fontSize: '0.75rem' }}>Raw diagnostics</summary>
              <pre
                style={{
                  marginTop: '0.4rem',
                  padding: '0.5rem',
                  border: '1px solid #21262d',
                  borderRadius: '6px',
                  background: '#0b1016',
                  color: '#8b949e',
                  fontSize: '0.7rem',
                  overflowX: 'auto',
                }}
              >
                {JSON.stringify(operationalBlocker.raw ?? {}, null, 2)}
              </pre>
            </details>
          </div>
          {alignmentMode === BURST_SYNC_VIEW_MODE_RESIDUALS && residualChartMode === RESIDUAL_CHART_MODE_RECOMPUTED && (
            <span className={styles.metricPill} style={{ color: '#d29922' }}>
              Recomputed current projection
            </span>
          )}
          {alignmentMode === BURST_SYNC_VIEW_MODE_RESIDUALS && residualChartMode === RESIDUAL_CHART_MODE_RECORDED && (
            <span className={styles.metricPill} style={{ color: '#3fb950' }}>
              Recorded immutable event history
            </span>
          )}
          {alignmentMode === BURST_SYNC_VIEW_MODE_RESIDUALS && residualChartMode === RESIDUAL_CHART_MODE_RECORDED && (
            <span className={styles.metricPill} style={{ color: '#8b949e' }}>
              Chart points use event-time authority snapshots
            </span>
          )}
          <span className={styles.metricPill} title="Short local solver window used for fitting only.">
            Fit window <span className={styles.metricValue}>{syncHorizons?.fit_window_s != null ? `${Number(syncHorizons.fit_window_s).toFixed(0)}s` : '—'}</span>
          </span>
          <span className={styles.metricPill} title="Retained diagnostic history window shown in this panel.">
            Display window <span className={styles.metricValue}>{syncHorizons?.display_window_s != null ? `${Number(syncHorizons.display_window_s).toFixed(0)}s` : `${BURST_SYNC_ALIGNMENT_WINDOW_S}s`}</span>
          </span>
          {displayRetentionDiagnostic && (
            <span
              className={styles.metricPill}
              title="Realised plotted-point retention. If oldest age is much smaller than the display window, the chart is silently truncated."
              style={{
                color: (() => {
                  const oldest = Number(displayRetentionDiagnostic.oldest_point_age_s ?? 0)
                  const axis = Number(displayRetentionDiagnostic.axis_window_s ?? 300)
                  if (!Number.isFinite(oldest) || axis <= 0) return undefined
                  return oldest >= axis * 0.5 ? '#3fb950' : '#d29922'
                })(),
              }}
            >
              Plotted span <span className={styles.metricValue}>
                {displayRetentionDiagnostic.oldest_point_age_s != null
                  ? `${Number(displayRetentionDiagnostic.oldest_point_age_s).toFixed(0)}s (${displayRetentionDiagnostic.plotted_point_count ?? 0} pts)`
                  : 'no points yet'}
              </span>
            </span>
          )}
          <span className={styles.metricPill} title="Age of the slow authoritative sync state, when available.">
            Authority age <span className={styles.metricValue}>{syncHorizons?.authoritative_state_age_s != null ? `${Number(syncHorizons.authoritative_state_age_s).toFixed(0)}s` : '—'}</span>
          </span>
          <span className={styles.metricPill}>
            Jitter <span className={styles.metricValue}>
              {syncState?.sync_jitter_deg != null ? `±${syncState.sync_jitter_deg.toFixed(1)}°` : '—'}
            </span>
          </span>
          <span className={styles.metricPill}>Diag: sync authority <span className={styles.metricValue}>{formatAuthorityLabel(syncState?.sync_authority)}</span></span>
          <span className={styles.metricPill}>Diag: period authority <span className={styles.metricValue}>{formatAuthorityLabel(syncState?.period_authority)}</span></span>
          <span className={styles.metricPill}>Diag: phase authority <span className={styles.metricValue}>{formatAuthorityLabel(syncState?.phase_authority)}</span></span>
          <span className={styles.metricPill}>Diag: handoff state <span className={styles.metricValue}>{formatAuthorityLabel(syncState?.handoff_state)}</span></span>
          <span className={styles.metricPill}>Diag: handoff reason <span className={styles.metricValue}>{formatAuthorityLabel(syncState?.handoff_reason)}</span></span>
          <span className={styles.metricPill}>Diag: holdover reason <span className={styles.metricValue}>{formatAuthorityLabel(syncState?.holdover_reason ?? syncState?.last_sync_reject_reason)}</span></span>
          <span className={styles.metricPill}>Diag: reacquired provisional <span className={styles.metricValue}>{syncState?.go_diagnostic_sync_reacquired_provisional ? 'yes' : 'no'}</span></span>
          <span className={styles.metricPill}>Diag: epoch update A/R <span className={styles.metricValue}>{syncState?.update_epoch_accepts ?? 0}/{syncState?.update_epoch_rejects ?? 0}</span></span>
          <span className={styles.metricPill}>Diag: last epoch reject <span className={styles.metricValue}>{formatAuthorityLabel(syncState?.last_update_epoch_reject_reason)}</span></span>
          <span className={styles.metricPill}>Diag: hard residual rejects <span className={styles.metricValue}>{hardRejectCounters.primaryLabel}</span></span>
          <span className={styles.metricPill}>Diag: holdover hard residual rejects <span className={styles.metricValue}>{hardRejectCounters.holdoverLabel}</span></span>
          <span className={styles.metricPill}>Diag: last epoch nAircraft/refAge <span className={styles.metricValue}>
            {syncState?.last_update_epoch_n_aircraft != null
              ? `${syncState.last_update_epoch_n_aircraft}/${fmtNumber(syncState?.last_update_epoch_ref_pos_age_s, 1, 's')}`
              : '—'}
          </span></span>
          <span className={styles.metricPill}>Diag: last epoch residual o-p-r <span className={styles.metricValue}>
            {syncState?.go_diagnostic_last_update_epoch_observed_deg != null
              ? `${fmtNumber(syncState?.go_diagnostic_last_update_epoch_observed_deg, 2)} / ${fmtNumber(syncState?.go_diagnostic_last_update_epoch_predicted_deg, 2)} / ${fmtNumber(syncState?.go_diagnostic_last_update_epoch_residual_deg, 2)}`
              : '—'}
          </span></span>
          <span className={styles.metricPill}>Diag: effective period source <span className={styles.metricValue}>{formatAuthorityLabel(syncState?.effective_period_source)}</span></span>
          <span className={styles.metricPill}>Diag: period Δ source <span className={styles.metricValue}>{formatAuthorityLabel(syncState?.period_delta_source)}</span></span>
          <span className={styles.metricPill}>Phase basis <span className={styles.metricValue}>{syncState?.phase_basis ?? 'unavailable'}</span></span>
          <span className={styles.metricPill}>Phase absolute? <span className={styles.metricValue}>{syncState?.phase_is_absolute ? 'yes' : 'no'}</span></span>
          <span className={styles.metricPill}>Anchor ICAO <span className={styles.metricValue}>{syncState?.phase_anchor_icao ?? '—'}</span></span>
          <span className={styles.metricPill}>Anchor age <span className={styles.metricValue}>{syncState?.phase_anchor_since_ts ? `${Math.max(0, (Date.now() / 1000) - Number(syncState.phase_anchor_since_ts)).toFixed(0)}s` : '—'}</span></span>
          <span className={styles.metricPill}>Chart semantics <span className={styles.metricValue}>{residualChartMode === RESIDUAL_CHART_MODE_RECORDED ? 'immutable' : 'reprojected'}</span></span>
          <span className={styles.metricPill}>Diag: Go convergence <span className={styles.metricValue}>{syncState?.go_diagnostic_fit_observation_count != null ? `${syncState.go_diagnostic_fit_observation_count} obs / ${fmtNumber(syncState.go_diagnostic_fit_span_s, 1, 's')}` : '—'}</span></span>
          <span className={styles.metricPill}>Diag: Go fit ICAOs <span className={styles.metricValue}>{syncState?.go_diagnostic_fit_icao_count ?? '—'}</span></span>
          <span className={styles.metricPill}>Diag: Reacquire support obs/ICAOs <span className={styles.metricValue}>{syncState?.go_diagnostic_reacquire_support_obs_count ?? 0}/{syncState?.go_diagnostic_reacquire_support_icao_count ?? 0}</span></span>
          <span className={styles.metricPill}>Diag: Current fit epoch obs/ICAOs <span className={styles.metricValue}>{syncState?.go_diagnostic_fit_epoch_observation_count ?? 0}/{syncState?.go_diagnostic_fit_icao_count ?? 0}</span></span>
          <span className={styles.metricPill}>Diag: Current fit epoch age <span className={styles.metricValue}>
            {syncState?.go_diagnostic_fit_epoch_started_ts ? `${Math.max(0, (Date.now() / 1000) - Number(syncState.go_diagnostic_fit_epoch_started_ts)).toFixed(1)}s` : '—'}
          </span></span>
          <span className={styles.metricPill}>Diag: Go obs/ICAO min|med|max <span className={styles.metricValue}>
            {syncState?.go_diagnostic_fit_observations_per_icao_median != null
              ? `${syncState.go_diagnostic_fit_observations_per_icao_min}|${Number(syncState.go_diagnostic_fit_observations_per_icao_median).toFixed(1)}|${syncState.go_diagnostic_fit_observations_per_icao_max}`
              : '—'}
          </span></span>
          <span className={styles.metricPill}>Diag: slope sign <span className={styles.metricValue}>{syncState?.slope_sign_convention ?? '—'}</span></span>
          <span className={styles.metricPill}>Diag: Go slope/EMA/σ <span className={styles.metricValue}>
            {syncState?.go_diagnostic_residual_slope_deg_per_s != null
              ? `${Number(syncState.go_diagnostic_residual_slope_deg_per_s).toFixed(3)} / ${fmtNumber(syncState?.go_diagnostic_slope_ema_deg_per_s, 3)} / ${fmtNumber(syncState?.go_diagnostic_slope_std_deg_per_s, 3)}`
              : '—'}
          </span></span>
          <span className={styles.metricPill}>Diag: Go Δ proposed/applied <span className={styles.metricValue}>
            {syncState?.go_diagnostic_proposed_delta_s != null
              ? `${Number(syncState.go_diagnostic_proposed_delta_s).toExponential(2)} / ${fmtNumber(syncState?.go_diagnostic_applied_delta_s, 6)}`
              : '—'}
          </span></span>
          <span className={styles.metricPill}>Diag: hard-bound reason <span className={styles.metricValue}>{formatAuthorityLabel(syncState?.go_diagnostic_hard_bound_reason)}</span></span>
          {alignmentMode === BURST_SYNC_VIEW_MODE_RESIDUALS ? (
            <>
              <span className={styles.metricPill}>
                Burst obs <span className={styles.metricValue}>{filteredObservations.length}</span>
              </span>
              <span className={styles.metricPill}>
                DF11 residual dots <span className={styles.metricValue}>{visibleDf11ResidualDots.length}</span>
              </span>
              {residualChartMode === RESIDUAL_CHART_MODE_RECORDED && (
                <>
                  <span className={styles.metricPill}>
                    Recorded in window <span className={styles.metricValue}>{recordedEventDiagnostics?.recorded_event_count_in_window ?? frontendRecordedBufferSize}</span>
                  </span>
                  <span className={styles.metricPill}>
                    Pruning <span className={styles.metricValue}>{recordedEventDiagnostics?.window_pruning_status ?? '—'}</span>
                  </span>
                  <span className={styles.metricPill}>
                    Appended/pruned <span className={styles.metricValue}>
                      {(recordedEventDiagnostics?.recorded_events_appended_last_poll ?? 0)}/{(recordedEventDiagnostics?.recorded_events_pruned_last_poll ?? 0)}
                    </span>
                  </span>
                  <span className={styles.metricPill}>
                    Frontend buffer <span className={styles.metricValue}>
                      {recordedEventDiagnostics?.frontend_recorded_buffer_size ?? frontendRecordedBufferSize}
                      {recordedEventDiagnostics?.frontend_recorded_buffer_last_append_age_s != null
                        ? ` · ${Number(recordedEventDiagnostics.frontend_recorded_buffer_last_append_age_s).toFixed(1)}s`
                        : ''}
                    </span>
                  </span>
                </>
              )}
              <span className={styles.metricPill}>
                Residual basis <span className={styles.metricValue}>{displayedResidualBasis}</span>
              </span>
            </>
          ) : (
            <span className={styles.metricPill}>
              ICAOs <span className={styles.metricValue}>{sortedLegacyIcaos.length}</span>
            </span>
          )}
          <span className={styles.metricPill}>
            Sync feed <span className={styles.metricValue}>
              {streamStatus.fallback ? 'fallback' : streamStatus.connected ? 'stream' : (streamStatus.mode || 'idle')}
            </span>
          </span>
          <span className={styles.metricPill}>
            Last sync <span className={styles.metricValue}>{syncFeedAgeS != null ? `${syncFeedAgeS.toFixed(1)}s` : '—'}</span>
          </span>
          <span className={styles.metricPill}>
            Seq <span className={styles.metricValue}>{streamStatus.sequence ?? '—'}</span>
          </span>
          {alignmentMode === BURST_SYNC_VIEW_MODE_RESIDUALS ? (
            <>
              <span className={styles.legendChip}><span style={{ ...legendDotStyle, background: '#3fb950' }} />Burst inlier (classifier-fit)</span>
              <span className={styles.legendChip}><span style={{ ...legendDotStyle, background: '#d29922' }} />Burst soft (diagnostic)</span>
              <span className={styles.legendChip}><span style={{ ...legendDotStyle, background: '#ff7b72' }} />Burst rejected (diagnostic)</span>
              <span className={styles.legendChip}><span style={{ ...legendDotStyle, background: '#58a6ff' }} />DF11 early (diagnostic-only)</span>
              <span className={styles.legendChip}><span style={{ ...legendDotStyle, background: '#3fb950' }} />DF11 on time</span>
              <span className={styles.legendChip}><span style={{ ...legendDotStyle, background: '#ff7b72' }} />DF11 late (diagnostic-only)</span>
              <span className={styles.legendChip}><span style={{ ...legendDotStyle, border: '1px solid #ffd166', background: '#3fb950' }} />Stage 8 dominant family</span>
              <span className={styles.legendChip}><span style={{ ...legendDotStyle, border: '1px solid #ffd166', background: '#d29922' }} />Stage 8 secondary/outlier</span>
            </>
          ) : (
            <>
              <span className={styles.legendChip}><span className={styles.legendDotPrimary} />Primary</span>
              <span className={styles.legendChip}><span className={styles.legendDotHarmonic} />Primary harmonic</span>
              <span className={styles.legendChip}><span className={styles.legendDotResidual} />Residual</span>
            </>
          )}
        </div>
        )}
      </div>

      {workspaceView === RADAR_WORKSPACE_OPERATOR && (
        <div className={styles.operatorChartContext}>
          Recorded sync-driving burst residuals are shown below. Select an aircraft to focus both operational charts.
        </div>
      )}

      {diagnosticsVisible && (
      <>
      <SyncModeStatusPanel
        syncState={syncState}
        modeDiagnostics={syncModeDiagnostics}
        alignmentStatus={alignmentStatus}
        residualChartMode={residualChartMode}
        recordedEventTimeNotice={recomputedPointsNote ?? burstTimeline?.recorded_event_time_notice}
      />

      <PopulationResidualMonitorPanel
        monitor={chartHistory?.population_residual_monitor ?? null}
        identity={populationIdentity}
        currentAnchorIcao={syncState?.phase_anchor_icao ?? null}
      />

      <PhaseAnchorPanel
        syncState={syncState}
        observations={filteredObservations}
        candidates={burstTimeline?.phase_anchor_candidates}
        identity={phaseIdentity}
      />
      </>
      )}

      {alignmentMode === BURST_SYNC_VIEW_MODE_RESIDUALS ? (
        <>
          {filteredObservations.length === 0 && visibleDf11ResidualDots.length === 0 ? (
            <div className={styles.empty}>
              <div>
                {residualChartMode === RESIDUAL_CHART_MODE_RECORDED
                  ? (df11DotsNote ?? 'Recorded residual data is unavailable or still insufficient for this IID.')
                  : (alignmentStatus?.detail
                    ?? (syncState
                      ? 'No recomputed burst-sync or DF11 residual data yet for this IID.'
                      : 'Waiting for a maintained sync model before recomputed residual projections can be built.'))}
              </div>
              {diagnosticsVisible && burstSyncDiagnostic && (
                <div style={{ marginTop: '0.5rem', fontSize: '0.74rem', color: '#8b949e', fontFamily: 'SFMono-Regular, Consolas, monospace' }}>
                  <span style={{ marginRight: '1rem' }}>
                    reason: <span style={{ color: '#d29922' }}>{burstSyncDiagnostic.no_obs_reason ?? '—'}</span>
                  </span>
                  <span style={{ marginRight: '1rem' }}>
                    evidence: {burstSyncDiagnostic.evidence_total ?? 0} total / {burstSyncDiagnostic.evidence_with_position ?? 0} with pos
                  </span>
                  <span style={{ marginRight: '1rem' }}>
                    radar pos: <span style={{ color: burstSyncDiagnostic.radar_position_available ? '#3fb950' : '#ff7b72' }}>
                      {burstSyncDiagnostic.radar_position_available ? 'ok' : 'unavailable'}
                    </span>
                    {burstSyncDiagnostic.radar_position_source ? ` (${burstSyncDiagnostic.radar_position_source})` : ''}
                  </span>
                  <span style={{ marginRight: '1rem' }}>
                    multisync age: {burstSyncDiagnostic.last_multisync_ts != null
                      ? `${Math.max(0, (Date.now() / 1000) - burstSyncDiagnostic.last_multisync_ts).toFixed(0)}s`
                      : 'never'}
                  </span>
                  <span>
                    anchor candidates: {burstSyncDiagnostic.anchor_candidate_count ?? 0} · per-ICAO offsets: {burstSyncDiagnostic.per_icao_offsets_count ?? 0}
                  </span>
                </div>
              )}
            </div>
          ) : (
            <>
              <div style={{ display: 'flex', flexWrap: 'wrap', gap: '0.4rem', marginBottom: '0.7rem' }}>
              <button
                type="button"
                className={styles.metricPill}
                onClick={() => onSelectIcao(null)}
                style={{
                  cursor: 'pointer',
                  background: selectedIcao == null ? '#388bfd22' : '#0f141b',
                  color: selectedIcao == null ? '#d2e4ff' : '#8b949e',
                }}
              >
                All ICAOs ({sortedIcaos.length})
              </button>
              {sortedIcaos.slice(0, 12).map(entry => (
                <button
                  key={entry.icao}
                  type="button"
                  className={styles.metricPill}
                  onClick={() => onSelectIcao(selectedIcao === entry.icao ? null : entry.icao)}
                  style={{
                    cursor: 'pointer',
                    background: selectedIcao === entry.icao ? '#388bfd22' : '#0f141b',
                    color: selectedIcao === entry.icao ? '#d2e4ff' : '#8b949e',
                  }}
                >
                  <span style={{ fontFamily: 'SFMono-Regular, Consolas, monospace' }}>{entry.icao}</span>
                  <span className={styles.metricValue}>{entry.count}</span>
                </button>
              ))}
              </div>
              {diagnosticsVisible && filteredObservations.length === 0 && burstSyncDiagnostic && (
                <div style={{
                  background: '#161b22',
                  border: '1px solid #30363d',
                  borderRadius: '6px',
                  padding: '0.6rem 0.9rem',
                  marginBottom: '0.6rem',
                  fontSize: '0.74rem',
                  color: '#8b949e',
                  fontFamily: 'SFMono-Regular, Consolas, monospace',
                  display: 'flex',
                  flexWrap: 'wrap',
                  gap: '0.8rem',
                  alignItems: 'center',
                }}>
                  <span style={{ color: '#c9d1d9', fontWeight: 600 }}>No burst sync alignment rows received</span>
                  <span>
                    reason: <span style={{ color: '#d29922' }}>{burstSyncDiagnostic.no_obs_reason ?? '—'}</span>
                  </span>
                  <span>
                    evidence: {burstSyncDiagnostic.evidence_total ?? 0} total / {burstSyncDiagnostic.evidence_with_position ?? 0} with pos
                  </span>
                  <span>
                    radar pos: <span style={{ color: burstSyncDiagnostic.radar_position_available ? '#3fb950' : '#ff7b72' }}>
                      {burstSyncDiagnostic.radar_position_available ? 'ok' : 'unavailable'}
                    </span>
                    {burstSyncDiagnostic.radar_position_source ? ` (${burstSyncDiagnostic.radar_position_source})` : ''}
                  </span>
                  <span>
                    multisync age: {burstSyncDiagnostic.last_multisync_ts != null
                      ? `${Math.max(0, (Date.now() / 1000) - burstSyncDiagnostic.last_multisync_ts).toFixed(0)}s`
                      : 'never'}
                  </span>
                  <span>
                    anchor candidates: {burstSyncDiagnostic.anchor_candidate_count ?? 0} · per-ICAO offsets: {burstSyncDiagnostic.per_icao_offsets_count ?? 0}
                  </span>
                </div>
              )}
              <div className={styles.alignmentWrap}>
                <div className={styles.chartLayer} style={{ height: chartH }}>
                <CanvasScatterLayer
                  width={chartW}
                  height={chartH}
                  points={mainCanvasPoints}
                  label={`${mainCanvasPoints.length} residual chart points`}
                />
                <svg
                  width={chartW}
                  height={chartH}
                  viewBox={`0 0 ${chartW} ${chartH}`}
                  className={`${styles.alignmentSvg} ${styles.chartAxes}`}
                >
                  {[1, 0.5, 0, -0.5, -1].map(f => {
                    const residual = yAbs * f
                    const y = residualToY(residual)
                    return (
                      <g key={f}>
                        <line
                          x1={padL}
                          y1={y}
                          x2={chartW - padR}
                          y2={y}
                          stroke={residual === 0 ? '#58a6ff88' : '#30363d'}
                          strokeDasharray={residual === 0 ? '0' : '4 4'}
                        />
                        <text x={padL - 8} y={y + 4} textAnchor="end" className={styles.axisLabel}>
                          {residual.toFixed(0)}°
                        </text>
                      </g>
                    )
                  })}
                  {Number.isFinite(jitterDeg) && jitterDeg > 0 && (
                    <rect
                      x={padL}
                      y={residualToY(jitterDeg)}
                      width={plotW}
                      height={Math.max(1, residualToY(-jitterDeg) - residualToY(jitterDeg))}
                      fill="rgba(63, 185, 80, 0.08)"
                    />
                  )}
                  {residualTimeTicks(spanUs / 1_000_000).map(({ agoS, label }) => {
                    const x = sampleUsToX(windowEndUs - agoS * 1_000_000)
                    return (
                      <g key={agoS}>
                        <line
                          x1={x}
                          y1={padT}
                          x2={x}
                          y2={chartH - padB}
                          stroke="#21262d"
                          strokeDasharray="3 5"
                        />
                        <text x={x} y={chartH - 18} textAnchor="middle" className={styles.axisLabel}>
                          {label}
                        </text>
                      </g>
                    )
                  })}
                  <text x={padL + plotW / 2} y={18} textAnchor="middle" className={styles.axisLabel}>
                    {workspaceView === RADAR_WORKSPACE_OPERATOR
                      ? 'Burst-centre residuals — recorded event basis'
                      : residualChartMode === RESIDUAL_CHART_MODE_RECORDED
                      ? 'Burst-centre and DF11 residuals — recorded event basis'
                      : `Burst-centre and DF11 residuals — ${displayedResidualBasis}`}
                  </text>
                  <text x={padL + plotW / 2} y={chartH - 4} textAnchor="middle" className={styles.axisLabel}>
                    Time before the latest burst
                  </text>
                  {latestBurstAnnotation && (
                    <circle
                      cx={obsToX(latestBurstAnnotation)}
                      cy={residualToY(burstResidualValue(latestBurstAnnotation))}
                      r={5}
                      fill="none"
                      stroke="#ffd166"
                      strokeWidth={1.4}
                      style={{ pointerEvents: 'auto' }}
                    >
                      <title>
                        {`${latestBurstAnnotation.icao ?? '—'} latest ${burstResidualLabel} ${Number(burstResidualValue(latestBurstAnnotation)).toFixed(2)}°`}
                      </title>
                    </circle>
                  )}
                </svg>
                </div>
              </div>
              <RadarBurstChips radars={codeRadars} counts={residualRadarCounts} />
              <div style={{ fontSize: '0.74rem', color: '#8b949e', marginTop: '0.5rem', textAlign: 'center' }}>
                {codeRadars.length > 0 && (
                  <div>Each burst takes the colour of the radar whose turn separates it from the aircraft's other bursts; residuals are against the timing radar's sweep.</div>
                )}
                {df11DotsNote && <div>{df11DotsNote}</div>}
                {recomputedPointsNote && <div>{recomputedPointsNote}</div>}
                {workspaceView === RADAR_WORKSPACE_OPERATOR ? (
                  <>
                    Sync-driving observations {syncDrivingCount}
                    {syncState?.sync_jitter_deg != null ? ` · jitter ±${syncState.sync_jitter_deg.toFixed(1)}°` : ''}
                    {selectedIcao ? ` · focused on ${selectedIcao}` : ' · all aircraft'}
                  </>
                ) : (
                  <>
                    Burst inlier {inlierCount} · Soft {softCount} · Rejected {rejectedCount}
                    {' · '}Sync-driving fit points {syncDrivingCount}
                    {nonSyncDrivingCount > 0 ? ` · Excluded burst diagnostics ${nonSyncDrivingCount}` : ''}
                    {` · DF11 early ${dfEarlyCount} · on time ${dfOnTimeCount} · late ${dfLateCount}`}
                    {syncState?.sync_jitter_deg != null ? ` · Sync jitter ±${syncState.sync_jitter_deg.toFixed(1)}°` : ''}
                    {residualChartMode === RESIDUAL_CHART_MODE_RECORDED && recordedEventDiagnostics?.recorded_event_count_total != null
                      ? ` · total retained ${recordedEventDiagnostics.recorded_event_count_total} · oldest age ${recordedEventDiagnostics.oldest_recorded_event_age_s != null ? `${Number(recordedEventDiagnostics.oldest_recorded_event_age_s).toFixed(0)}s` : '—'}`
                      : ''}
                    {syncDrivingOnlyMode !== 'sync'
                      ? ` · Full: inlier ${fullInlierCount} · soft ${fullSoftCount} · rejected ${fullRejectedCount} · sync-fit ${fullSyncFitCount} · excluded diagnostics ${fullNonSyncBurstCount}${fullDfOnTimeCount + fullDfEarlyCount + fullDfLateCount > 0 ? ` · DF11 on-time ${fullDfOnTimeCount} early ${fullDfEarlyCount} late ${fullDfLateCount}` : ''}`
                      : ` · Sync-fit only: ${syncDrivingCount} of ${fullInlierCount + fullSoftCount + fullRejectedCount} burst points · ${fullNonSyncBurstCount} excluded diagnostics · ${fullDfOnTimeCount + fullDfEarlyCount + fullDfLateCount} DF11 hidden`}
                  </>
                )}
              </div>
              {diagnosticsVisible && (
              <>
              <div style={{ fontSize: '0.74rem', color: '#8b949e', marginTop: '0.3rem', textAlign: 'center' }}>
                Classifier inputs {residualDiagSummary.classifierInputs} · Chart-only diagnostics {residualDiagSummary.chartOnlyDiagnostics}
                {` · DF11 early/late diagnostics ${residualDiagSummary.df11Early + residualDiagSummary.df11Late}`}
                {` · Stage 8 ${residualDiagSummary.contaminationState} (${residualDiagSummary.contaminationReason})`}
                {` · Families dominant ${residualDiagSummary.dominantFamilyCount} secondary ${residualDiagSummary.secondaryFamilyCount} outlier ${residualDiagSummary.outlierFamilyCount}`}
              </div>
              <div style={{ fontSize: '0.70rem', color: '#8b949e', marginTop: '0.2rem', textAlign: 'center' }}>
                Large DF11 early/late bands are diagnostic only and are not used for Stage 8 contamination classification.
              </div>
              {allFilteredObs.length + allDf11ResidualDots.length > 0 && (
                <div style={{ color: '#8b949e', fontSize: '0.66rem', marginTop: '2px', display: 'flex', flexWrap: 'wrap', gap: '8px' }}>
                  <span>Phase basis counts: {Object.entries(phaseBasisCounts).map(([pb, n]) => `${pb}=${n}`).join(' · ') || 'none'}</span>
                  {sourceCounts.go > 0 || sourceCounts.python > 0 || sourceCounts.holdover > 0 || sourceCounts.recomputed > 0 ? (
                    <span>Source: Go={sourceCounts.go} · Python={sourceCounts.python}{sourceCounts.holdover > 0 ? ` · Holdover=${sourceCounts.holdover}` : ''}{sourceCounts.unknown > 0 ? ` · Unknown=${sourceCounts.unknown}` : ''}{sourceCounts.recomputed > 0 ? ` · Recalculated=${sourceCounts.recomputed}` : ''}</span>
                  ) : null}
                </div>
              )}
              </>
              )}
              <div className={styles.chartGrid}>
                {diagnosticsVisible && (
                <div className={styles.alignmentWrap}>
                  <div className={styles.chartLayer} style={{ height: phaseChartH }}>
                  <CanvasScatterLayer
                    width={chartW}
                    height={phaseChartH}
                    points={phaseCanvasPoints}
                    label={`${phaseCanvasPoints.length} residual-by-bearing chart points`}
                  />
                  <svg
                    width="100%"
                    height={phaseChartH}
                    viewBox={`0 0 ${chartW} ${phaseChartH}`}
                    className={`${styles.alignmentSvg} ${styles.chartAxes}`}
                  >
                    {[1, 0.5, 0, -0.5, -1].map(f => {
                      const residual = yAbs * f
                      const y = phaseResidualToY(residual)
                      return (
                        <g key={`phase-y-${f}`}>
                          <line
                            x1={phasePadL}
                            y1={y}
                            x2={chartW - phasePadR}
                            y2={y}
                            stroke={residual === 0 ? '#58a6ff88' : '#30363d'}
                            strokeDasharray={residual === 0 ? '0' : '4 4'}
                          />
                          <text x={phasePadL - 8} y={y + 4} textAnchor="end" className={styles.axisLabel}>
                            {residual.toFixed(0)}°
                          </text>
                        </g>
                      )
                    })}
                    {[0, 90, 180, 270, 360].map(phaseDeg => {
                      const x = phasePadL + (phaseDeg / 360) * phasePlotW
                      return (
                        <g key={`phase-x-${phaseDeg}`}>
                          <line
                            x1={x}
                            y1={phasePadT}
                            x2={x}
                            y2={phaseChartH - phasePadB}
                            stroke={phaseDeg === 0 || phaseDeg === 360 ? '#58a6ff66' : '#21262d'}
                            strokeDasharray={phaseDeg === 0 || phaseDeg === 360 ? '0' : '3 5'}
                          />
                          <text x={x} y={phaseChartH - 10} textAnchor="middle" className={styles.axisLabel}>
                            {phaseDeg}°
                          </text>
                        </g>
                      )
                    })}
                    <text x={phasePadL + phasePlotW / 2} y={18} textAnchor="middle" className={styles.axisLabel}>
                      {`Folded residual vs bearing — ${displayedResidualBasis}`}
                    </text>
                    <text x={phasePadL + phasePlotW / 2} y={phaseChartH - 4} textAnchor="middle" className={styles.axisLabel}>
                      {'Static 0-360° rotation domain'}
                    </text>
                    {foldedPhaseCurve.length > 1 && (
                      <polyline
                        fill="none"
                        stroke="#ffd166"
                        strokeWidth={1.9}
                        points={foldedPhaseCurve
                          .map(bin => `${phaseToX(bin.phaseCenterDeg).toFixed(1)},${phaseResidualToY(bin.residualDeg).toFixed(1)}`)
                          .join(' ')}
                      />
                    )}
                  </svg>
                  </div>
                  {recordedPhaseEmptyReason && (
                    <div style={{ marginTop: '0.45rem', fontSize: '0.72rem', color: '#8b949e', textAlign: 'center' }}>
                      {`Residual-vs-bearing empty: ${recordedPhaseEmptyReason}.`}
                    </div>
                  )}
                </div>
                )}
                <div className={styles.alignmentWrap}>
                  <div className={styles.chartLayer} style={{ height: auxChartH }}>
                  <CanvasScatterLayer
                    width={chartW}
                    height={auxChartH}
                    points={rangeCanvasPoints}
                    label={`${rangeCanvasPoints.length} residual-by-range chart points`}
                  />
                  <svg
                    width="100%"
                    height={auxChartH}
                    viewBox={`0 0 ${chartW} ${auxChartH}`}
                    className={`${styles.alignmentSvg} ${styles.chartAxes}`}
                  >
                    {[1, 0.5, 0, -0.5, -1].map(f => {
                      const residual = yAbs * f
                      const y = phaseResidualToY(residual)
                      return (
                        <g key={`range-y-${f}`}>
                          <line
                            x1={phasePadL}
                            y1={y}
                            x2={chartW - phasePadR}
                            y2={y}
                            stroke={residual === 0 ? '#58a6ff88' : '#30363d'}
                            strokeDasharray={residual === 0 ? '0' : '4 4'}
                          />
                          <text x={phasePadL - 8} y={y + 4} textAnchor="end" className={styles.axisLabel}>
                            {residual.toFixed(0)}°
                          </text>
                        </g>
                      )
                    })}
                    {[0, 0.25, 0.5, 0.75, 1].map(f => {
                      const rangeNm = maxRangeNm * f
                      const x = rangeToX(rangeNm)
                      return (
                        <g key={`range-x-${f}`}>
                          <line
                            x1={x}
                            y1={phasePadT}
                            x2={x}
                            y2={auxChartH - phasePadB}
                            stroke={f === 0 ? '#58a6ff66' : '#21262d'}
                            strokeDasharray={f === 0 ? '0' : '3 5'}
                          />
                          <text x={x} y={auxChartH - 10} textAnchor="middle" className={styles.axisLabel}>
                            {rangeNm.toFixed(0)} NM
                          </text>
                        </g>
                      )
                    })}
                    <text x={phasePadL + phasePlotW / 2} y={18} textAnchor="middle" className={styles.axisLabel}>
                      {`Residual vs range — ${displayedResidualBasis}`}
                    </text>
                    <text x={phasePadL + phasePlotW / 2} y={auxChartH - 4} textAnchor="middle" className={styles.axisLabel}>
                      {'Corrected residual by aircraft range'}
                    </text>
                  </svg>
                  </div>
                  {recordedRangeEmptyReason && (
                    <div style={{ marginTop: '0.45rem', fontSize: '0.72rem', color: '#8b949e', textAlign: 'center' }}>
                      {`Residual-vs-range empty: ${recordedRangeEmptyReason}.`}
                    </div>
                  )}
                </div>
              </div>
            </>
          )}
        </>
      ) : alignmentMode === BURST_SYNC_VIEW_MODE_HISTOGRAM ? (
        <BurstIntervalHistogram
          timeline={legacyTimeline?.iid === iid ? legacyTimeline : null}
          loading={legacyLoading}
          radars={codeRadars}
        />
      ) : (
        <>
          {sortedLegacyIcaos.length === 0 ? (
            <div className={styles.empty}>No burst timeline data yet for this IID.</div>
          ) : (
            <>
              <div style={{ display: 'flex', flexWrap: 'wrap', gap: '0.4rem', marginBottom: '0.7rem' }}>
                <button
                  type="button"
                  className={styles.metricPill}
                  onClick={() => onSelectIcao(null)}
                  style={{
                    cursor: 'pointer',
                    background: selectedIcao == null ? '#388bfd22' : '#0f141b',
                    color: selectedIcao == null ? '#d2e4ff' : '#8b949e',
                  }}
                >
                  All ICAOs ({sortedLegacyIcaos.length})
                </button>
                {sortedLegacyIcaos.slice(0, 12).map(entry => (
                  <button
                    key={entry.icao}
                    type="button"
                    className={styles.metricPill}
                    onClick={() => onSelectIcao(selectedIcao === entry.icao ? null : entry.icao)}
                    style={{
                      cursor: 'pointer',
                      background: selectedIcao === entry.icao ? '#388bfd22' : '#0f141b',
                      color: selectedIcao === entry.icao ? '#d2e4ff' : '#8b949e',
                    }}
                  >
                    <span style={{ fontFamily: 'SFMono-Regular, Consolas, monospace' }}>{entry.icao}</span>
                    <span className={styles.metricValue}>{entry.arrivals_us?.length ?? 0}</span>
                  </button>
                ))}
              </div>
              <RadarBurstChips radars={codeRadars} counts={legacyRadarCounts} />
              <div className={styles.metricRow}>
                {codeRadars.length === 0 && <span className={styles.metricPill}>
                  {secondaryCandidate
                    ? `Secondary candidate ${secondaryCandidate.period_s.toFixed(3)} s · ${secondaryCandidate.supporting_aircraft} aircraft · ${secondaryCandidate.held_out_bursts} later bursts`
                    : 'No supported secondary period in this window'}
                </span>}
                <button type="button" className={styles.metricPill}
                  onClick={() => setAlignmentMode(BURST_SYNC_VIEW_MODE_RESIDUALS)}>
                  View phase residuals
                </button>
              </div>
              <div className={styles.alignmentWrap}>
                <svg
                  width={chartW}
                  height={padT + padB + Math.max(legacyDisplayIcaos.length, 1) * 18}
                  viewBox={`0 0 ${chartW} ${padT + padB + Math.max(legacyDisplayIcaos.length, 1) * 18}`}
                  className={styles.alignmentSvg}
                >
                  {[0, 5, 10, 15, burstIntervalMaxS].map(seconds => {
                    const x = legacyPadL + (seconds / burstIntervalMaxS) * legacyPlotW
                    return (
                      <g key={seconds}>
                        <line
                          x1={x}
                          y1={padT - 10}
                          x2={x}
                          y2={padT + Math.max(legacyDisplayIcaos.length, 1) * 18}
                          stroke={seconds === 0 ? '#58a6ff66' : '#30363d'}
                          strokeDasharray={seconds === 0 ? '0' : '4 4'}
                        />
                        <text x={x} y={18} textAnchor="middle" className={styles.axisLabel}>
                          {seconds}s
                        </text>
                      </g>
                    )
                  })}
                  {codeRadars.map(radar => {
                    const turnS = radarTurnUs(radar) / 1e6
                    if (!(turnS < burstIntervalMaxS)) return null
                    const x = legacyPadL + (turnS / burstIntervalMaxS) * legacyPlotW
                    return (
                      <line key={radar.id} x1={x} y1={padT - 4} x2={x}
                        y2={padT + Math.max(legacyDisplayIcaos.length, 1) * 18}
                        stroke={radar.colour} strokeOpacity={0.55} strokeDasharray="2 3" />
                    )
                  })}
                  <text
                    x={legacyPadL + legacyPlotW / 2}
                    y={padT + Math.max(legacyDisplayIcaos.length, 1) * 18 + 18}
                    textAnchor="middle"
                    className={styles.axisLabel}
                  >
                    Time between consecutive bursts in each series
                  </text>
                  {legacyDisplayIcaos.map((entry, rowIdx) => {
                    const rowH = 18
                    const y = padT + rowIdx * rowH + rowH / 2
                    const arrivals = Array.isArray(entry.arrivals_us) ? entry.arrivals_us : []
                    const radarIndexes = legacyRadarIndexes.get(entry.icao) ?? []
                    const familySeries = codeRadars.length > 0
                      ? [
                          ...codeRadars.map((radar, index) => ({
                            family: radar.label,
                            colour: radar.colour,
                            arrivals_us: arrivals.filter((_, i) => radarIndexes[i] === index),
                          })),
                          { family: 'No radar', colour: NO_RADAR_COLOUR, arrivals_us: arrivals.filter((_, i) => radarIndexes[i] == null) },
                        ]
                      : Array.isArray(entry.family_series) && entry.family_series.length > 0
                      ? entry.family_series
                      : [{
                          family: entry.classification ?? 'unclassified',
                          arrivals_us: arrivals,
                          multiplier: entry.multiplier,
                        }]
                    const isSelected = selectedIcao === entry.icao
                    return (
                      <g key={entry.icao}>
                        <rect
                          x={legacyPadL}
                          y={padT + rowIdx * rowH + 1}
                          width={legacyPlotW}
                          height={rowH - 2}
                          fill={isSelected ? '#388bfd12' : rowIdx % 2 === 0 ? '#0f1720' : '#111820'}
                          rx={3}
                        />
                        <text
                          x={legacyPadL - 10}
                          y={y + 4}
                          textAnchor="end"
                          className={styles.alignmentLabel}
                          fill={isSelected ? '#ffd166' : '#c9d1d9'}
                          onClick={() => onSelectIcao(entry.icao === selectedIcao ? null : entry.icao)}
                        >
                          {entry.icao}  {arrivals.length}
                        </text>
                        {familySeries.map((series, seriesIdx) => {
                          const seriesArrivals = [...(series.arrivals_us ?? [])].sort((a, b) => a - b)
                          const intervalCounts = new Map()
                          for (let i = 1; i < seriesArrivals.length; i++) {
                            const seconds = (seriesArrivals[i] - seriesArrivals[i - 1]) / 1_000_000
                            if (seconds <= 0 || seconds > burstIntervalMaxS) continue
                            const bin = Math.round(seconds * 20)
                            intervalCounts.set(bin, (intervalCounts.get(bin) ?? 0) + 1)
                          }
                          const pointColor = series.colour ?? legacyClassColor(series.family, isSelected)
                          const yOffset = series.colour
                            ? (seriesIdx - (familySeries.length - 1) / 2) * Math.min(4, 12 / familySeries.length)
                            : series.family.startsWith('primary') ? -4 : 4
                          return [...intervalCounts].map(([bin, count]) => (
                            <circle
                              key={`${entry.icao}-${series.family}-${seriesIdx}-${bin}`}
                              cx={legacyPadL + (bin / 20 / burstIntervalMaxS) * legacyPlotW}
                              cy={y + yOffset}
                              r={series.colour === NO_RADAR_COLOUR ? 1.4 : Math.min(4, 1.5 + Math.sqrt(count))}
                              fill={pointColor}
                              opacity={series.colour === NO_RADAR_COLOUR ? 0.4 : 0.9}
                              stroke={isSelected ? '#ffd166' : 'none'}
                              strokeWidth={isSelected ? 1 : 0}
                            >
                              <title>{`${entry.icao} · ${series.family} · ${(bin / 20).toFixed(2)} s · ${count} gap${count === 1 ? '' : 's'}`}</title>
                            </circle>
                          ))
                        })}
                      </g>
                    )
                  })}
                </svg>
              </div>
              <div style={{ fontSize: '0.74rem', color: '#8b949e', marginTop: '0.5rem', textAlign: 'center' }}>
                <span>Dot size shows how often a gap occurred.</span>
                {codeRadars.length > 0 ? (
                  <span> Gaps are between one radar's bursts on the same aircraft; dashed lines mark each radar's turn.</span>
                ) : (<>
                {' · '}<span style={{ color: '#58a6ff' }}>Primary</span>
                {' · '}<span style={{ color: '#3fb950' }}>Primary harmonic</span>
                {' · '}<span style={{ color: '#ff7b72' }}>Unmatched</span>
                {secondaryCandidate && (
                  <>
                    {' · '}<span style={{ color: '#d2a8ff' }}>Secondary candidate</span>
                  </>
                )}
                </>)}
              </div>
            </>
          )}
        </>
      )}
    </section>
  )
}

// Bearing from (lat1,lon1) to (lat2,lon2) in degrees (0=N, CW)
function bearing(lat1, lon1, lat2, lon2) {
  const φ1 = lat1 * Math.PI / 180, φ2 = lat2 * Math.PI / 180
  const Δλ = (lon2 - lon1) * Math.PI / 180
  const x = Math.cos(φ1) * Math.sin(φ2) - Math.sin(φ1) * Math.cos(φ2) * Math.cos(Δλ)
  const y = Math.sin(Δλ) * Math.cos(φ2)
  return (Math.atan2(y, x) * 180 / Math.PI + 360) % 360
}

function haversineNm(lat1, lon1, lat2, lon2) {
  const R_M = 6371000
  const φ1 = lat1 * Math.PI / 180
  const φ2 = lat2 * Math.PI / 180
  const Δφ = (lat2 - lat1) * Math.PI / 180
  const Δλ = (lon2 - lon1) * Math.PI / 180
  const a = Math.sin(Δφ / 2) ** 2 + Math.cos(φ1) * Math.cos(φ2) * Math.sin(Δλ / 2) ** 2
  const d = 2 * R_M * Math.asin(Math.sqrt(a))
  return d / 1852
}

// Every confirmed radar on the code, each at its place with its own beam, over the live DF11
// replies around the receiver. A reply takes the colour of the radar whose beam pointed at the
// aircraft when it arrived (within POSITION_VERIFICATION_ON_TIME_THRESHOLD_DEG); grey if none did.
function ReceiverCentredRadarField({
  iid,
  radars,
  receiverPos,
  timingView,
}) {
  const canvasRef = useRef(null)
  const rafRef = useRef(null)
  const rangeAxisMaxRef = useRef(null)
  const displayNowUsRef = useRef(0)
  const displayNowWallRef = useRef(performance.now())
  const lastDrawMsRef = useRef(0)
  const canvasSizeRef = useRef({ width: 0, height: 0 })

  useEffect(() => {
    const packetNowUs = Number(timingView?.nowUs ?? 0)
    const wallNowMs = performance.now()
    const projectedDisplayNowUs = displayNowUsRef.current > 0
      ? displayNowUsRef.current + Math.max(0, wallNowMs - displayNowWallRef.current) * 1000
      : packetNowUs
    displayNowUsRef.current = Math.max(projectedDisplayNowUs, packetNowUs)
    displayNowWallRef.current = wallNowMs
  }, [timingView?.nowUs])

  useEffect(() => {
    rangeAxisMaxRef.current = null
  }, [iid])

  const receiverLat = receiverPos?.lat
  const receiverLon = receiverPos?.lon
  const hasReceiver = [receiverLat, receiverLon].every(Number.isFinite)
  const codeRadarList = useMemo(() => radars ?? [], [radars])
  const beamCount = codeRadarList.filter(radar => radar.beam?.usable).length
  const radarFieldEvents = useMemo(() => {
    const events = selectMessageFieldEvents({
      events: timingView?.events ?? [],
      renderNowUs: Number(timingView?.nowUs ?? 0),
      persistenceUs: RADAR_FIELD_PERSISTENCE_US + MESSAGE_FIELD_RENDER_HOLDBACK_US,
      trafficFilter: 'df_surveillance',
      iidFilter: iid == null ? 'all' : iid,
    }).filter(ev => Number.isFinite(ev.bearing_deg) && Number.isFinite(ev.range_nm))
    if (!hasReceiver) return events.map(event => ({ ...event, radarIndex: null }))
    return events.map(event => {
      const aircraft = destinationPoint(receiverLat, receiverLon, event.bearing_deg, event.range_nm)
      const match = attributeReply(codeRadarList, aircraft, event.arrival_us, POSITION_VERIFICATION_ON_TIME_THRESHOLD_DEG)
      return { ...event, radarIndex: match?.index ?? null }
    })
  }, [codeRadarList, hasReceiver, iid, receiverLat, receiverLon, timingView?.events, timingView?.nowUs])
  const repliesByRadar = useMemo(() => {
    const counts = codeRadarList.map(() => 0)
    let unmatched = 0
    for (const ev of radarFieldEvents) {
      if (ev.radarIndex == null) unmatched += 1
      else counts[ev.radarIndex] += 1
    }
    return { counts, unmatched }
  }, [codeRadarList, radarFieldEvents])

  useEffect(() => {
    const draw = () => {
      rafRef.current = requestAnimationFrame(draw)
      const canvas = canvasRef.current
      if (!canvas || document.hidden) return
      const frameNowMs = performance.now()
      if ((frameNowMs - lastDrawMsRef.current) < 50) return
      lastDrawMsRef.current = frameNowMs

      const width = canvas.offsetWidth || 720
      const height = canvas.offsetHeight || 720
      if (canvasSizeRef.current.width !== width || canvasSizeRef.current.height !== height) {
        canvas.width = width
        canvas.height = height
        canvasSizeRef.current = { width, height }
      }
      const ctx = canvas.getContext('2d')
      const interpUs = Math.max(0, frameNowMs - displayNowWallRef.current) * 1000
      const liveClockUs = Math.max(0, displayNowUsRef.current + interpUs)
      const renderNowUs = Math.max(0, liveClockUs - MESSAGE_FIELD_RENDER_HOLDBACK_US)
      const rawCutoffUs = Math.max(0, renderNowUs - RADAR_FIELD_PERSISTENCE_US)
      const rawEvents = []
      for (let index = radarFieldEvents.length - 1; index >= 0; index -= 1) {
        const ev = radarFieldEvents[index]
        if (ev.arrival_us > renderNowUs) continue
        if (ev.arrival_us < rawCutoffUs) break
        rawEvents.push(ev)
      }

      ctx.fillStyle = '#0b0c10'
      ctx.fillRect(0, 0, width, height)

      const left = 18
      const top = 18
      const right = 18
      const bottom = 28
      const plotW = Math.max(80, width - left - right)
      const plotH = Math.max(80, height - top - bottom)
      const cx = left + plotW / 2
      const cy = top + plotH / 2
      const radius = Math.min(plotW / 2 - 8, plotH / 2 - 8)

      ctx.fillStyle = '#8b949e'
      ctx.font = '10px monospace'

      const rawMaxRange = rawEvents.reduce((max, ev) => Math.max(max, ev.range_nm ?? 0), 0)
      const targetRangeMax = Math.max(50, Math.max(rawMaxRange, 1) * RADAR_FIELD_AXIS_HEADROOM)
      const nextRangeState = smoothAxisMax(targetRangeMax, rangeAxisMaxRef.current, frameNowMs)
      rangeAxisMaxRef.current = nextRangeState
      const maxRangeNm = nextRangeState.value

      ctx.strokeStyle = '#21262d'
      ctx.lineWidth = 1
      for (let ring = 0.25; ring <= 1.0; ring += 0.25) {
        ctx.beginPath()
        ctx.arc(cx, cy, radius * ring, 0, Math.PI * 2)
        ctx.stroke()
        const ringRange = maxRangeNm * ring
        ctx.textAlign = 'left'
        ctx.textBaseline = 'middle'
        ctx.fillText(`${ringRange.toFixed(ringRange >= 10 ? 0 : 1)} nm`, cx + 8, cy - radius * ring)
      }
      for (const deg of [0, 45, 90, 135, 180, 225, 270, 315]) {
        const rad = (deg - 90) * Math.PI / 180
        ctx.beginPath()
        ctx.moveTo(cx, cy)
        ctx.lineTo(cx + Math.cos(rad) * radius, cy + Math.sin(rad) * radius)
        ctx.stroke()
      }

      // Each radar's beam starts at its true place, which can lie off the plot; the marker is
      // kept on the plot's edge then, hollow.
      const markers = []
      if (hasReceiver) {
        for (const radar of codeRadarList) {
          const theta = (bearing(receiverLat, receiverLon, radar.lat, radar.lon) - 90) * Math.PI / 180
          const r = (haversineNm(receiverLat, receiverLon, radar.lat, radar.lon) / Math.max(1e-6, maxRangeNm)) * radius
          const origin = { x: cx + Math.cos(theta) * r, y: cy + Math.sin(theta) * r }
          const shownR = Math.min(r, radius)
          markers.push({ radar, beyond: r > radius, x: cx + Math.cos(theta) * shownR, y: cy + Math.sin(theta) * shownR })
          const beamDeg = beamBearingDeg(radar.beam, renderNowUs)
          if (beamDeg == null) continue
          const sweepRad = (beamDeg - 90) * Math.PI / 180
          const beamLength = Math.max(width, height) * 1.8 + r
          const trailRad = 4 * Math.PI / 180
          ctx.globalAlpha = radar.beam.usable ? 0.12 : 0.05
          ctx.beginPath()
          ctx.moveTo(origin.x, origin.y)
          ctx.lineTo(origin.x + Math.cos(sweepRad - trailRad) * beamLength, origin.y + Math.sin(sweepRad - trailRad) * beamLength)
          ctx.lineTo(origin.x + Math.cos(sweepRad + trailRad) * beamLength, origin.y + Math.sin(sweepRad + trailRad) * beamLength)
          ctx.closePath()
          ctx.fillStyle = radar.colour
          ctx.fill()
          ctx.globalAlpha = radar.beam.usable ? 0.8 : 0.35
          ctx.setLineDash(radar.beam.usable ? [] : [6, 6])
          ctx.beginPath()
          ctx.moveTo(origin.x, origin.y)
          ctx.lineTo(origin.x + Math.cos(sweepRad) * beamLength, origin.y + Math.sin(sweepRad) * beamLength)
          ctx.strokeStyle = radar.colour
          ctx.lineWidth = 1.5
          ctx.stroke()
          ctx.setLineDash([])
          ctx.globalAlpha = 1
        }
      }

      for (const ev of rawEvents) {
        const r = (ev.range_nm / Math.max(1e-6, maxRangeNm)) * radius
        const theta = (ev.bearing_deg - 90) * Math.PI / 180
        const x = cx + Math.cos(theta) * r
        const y = cy + Math.sin(theta) * r
        const ageRatio = (renderNowUs - ev.arrival_us) / Math.max(1, RADAR_FIELD_PERSISTENCE_US)
        ctx.globalAlpha = 0.18 + (1 - Math.min(1, ageRatio)) * 0.8
        ctx.fillStyle = ev.radarIndex == null ? '#8b949e' : codeRadarList[ev.radarIndex].colour
        const size = ev.msg_len >= 14 ? 3.5 : 2.5
        ctx.fillRect(x - size / 2, y - size / 2, size, size)
        ctx.globalAlpha = 1
      }

      ctx.beginPath()
      ctx.arc(cx, cy, 4.5, 0, Math.PI * 2)
      ctx.fillStyle = '#58a6ff'
      ctx.fill()

      ctx.textAlign = 'left'
      ctx.textBaseline = 'middle'
      for (const { radar, beyond, x, y } of markers) {
        ctx.beginPath()
        ctx.arc(x, y, 5, 0, Math.PI * 2)
        ctx.strokeStyle = radar.colour
        ctx.fillStyle = radar.colour
        ctx.lineWidth = 2
        if (beyond) ctx.stroke()
        else ctx.fill()
        ctx.fillStyle = '#c9d1d9'
        ctx.fillText(radar.label, x + 8, y)
      }

      ctx.textAlign = 'left'
      ctx.textBaseline = 'alphabetic'
      ctx.fillStyle = '#8b949e'
      ctx.fillText('Receiver-centred DF11 field', left, height - 12)
      ctx.textAlign = 'right'
      ctx.fillText(`${rawEvents.length} raw DF11`, width - 12, height - 12)
    }

    rafRef.current = requestAnimationFrame(draw)
    return () => {
      if (rafRef.current) cancelAnimationFrame(rafRef.current)
    }
  }, [codeRadarList, hasReceiver, radarFieldEvents, receiverLat, receiverLon])

  const syncLabel = (
    <span style={{ color: beamCount > 0 ? '#3fb950' : '#d29922', marginLeft: '0.6rem', fontSize: '0.82rem' }}>
      {codeRadarList.length === 0 ? 'no confirmed radar' : `${beamCount} of ${codeRadarList.length} radars synced`}
    </span>
  )

  return (
    <section className={styles.card}>
      <div className={styles.cardHeader}>
        <div>
          <div className={styles.cardTitle}>
            Position Verification{syncLabel}
          </div>
          <div className={styles.sectionLead}>
            {`Every radar on code ${iid} with its own beam. Each DF11 reply takes the colour of the radar whose beam pointed at the aircraft within ${POSITION_VERIFICATION_ON_TIME_THRESHOLD_DEG}° when it arrived; grey if none did.`}
          </div>
        </div>
        <div className={styles.metricRow}>
          <span className={styles.metricPill}>
            Raw DF11 <span className={styles.metricValue}>{radarFieldEvents.length}</span>
          </span>
          <span className={styles.metricPill}>
            Radars <span className={styles.metricValue}>{codeRadarList.length}</span>
          </span>
          <span className={styles.metricPill}>
            Refresh <span className={styles.metricValue}>{timingView?.nowUs ? 'live stream' : 'connecting'}</span>
          </span>
        </div>
      </div>
      <div style={{ display: 'flex', justifyContent: 'center', padding: '0.5rem 0' }}>
        <canvas
          ref={canvasRef}
          width={720}
          height={720}
          style={{ borderRadius: '4px', background: '#0b0c10', width: '100%', maxWidth: '720px', aspectRatio: '1 / 1' }}
        />
      </div>
      <div style={{ display: 'flex', justifyContent: 'center', gap: '0.45rem', flexWrap: 'wrap', marginTop: '0.25rem' }}>
        {codeRadarList.map((radar, index) => (
          <span key={radar.id ?? radar.label} className={styles.legendChip} title={radar.beam ? (radar.beam.usable ? 'Synced' : 'Sync not usable: beam dashed, no replies given to it') : 'No sync from the worker lately: no beam'}>
            <span style={{ ...legendDotStyle, background: radar.colour }} />
            {`Radar ${radar.label} · ${radar.periodS?.toFixed(3) ?? '?'} s · ${radar.placeSource === 'pin' ? 'pin' : 'fitted place'}${radar.timing ? ' · timing' : ''}${radar.beam?.usable ? '' : radar.beam ? ' · not synced' : ' · no sync'} · ${repliesByRadar.counts[index]}`}
          </span>
        ))}
        <span className={styles.legendChip}>
          <span style={{ ...legendDotStyle, background: '#8b949e' }} />
          {`No radar's beam · ${repliesByRadar.unmatched}`}
        </span>
      </div>
      <div style={{ fontSize: '0.72rem', color: '#8b949e', textAlign: 'center', marginTop: '0.25rem' }}>
        Receiver shown in blue; each radar at its pin, or its fitted place where it has no pin or the fits override it.
        A radar beyond the plot is drawn hollow on its edge, and its beam still comes from its true place.
        Counts are replies in the last {RADAR_FIELD_PERSISTENCE_US / 1e6} s.
      </div>
    </section>
  )
}

const MemoCodesPanel = memo(CodesPanel)
const MemoRadarListPanel = memo(RadarListPanel)
const MemoRotationAlignmentPanel = memo(RotationAlignmentPanel)
const MemoReceiverCentredRadarField = memo(ReceiverCentredRadarField)
const MemoRadarEndpointDiagnostics = memo(RadarEndpointDiagnostics)

function RadarTimingPanels({
  iid,
  selectedIcao,
  onSelectIcao,
  syncSnapshot,
  chartHistory,
  syncFeedStatus,
  codeRadars,
  receiverPosition,
  debugMode = false,
}) {
  const timingPacket = useTimingEventStream({
    enabled: iid != null,
    iid,
    df11Only: true,
    debugLabel: 'radar_page_df11',
  })
  const timingView = useTimingEventBuffer(
    timingPacket,
    RADAR_FIELD_PERSISTENCE_US,
    RADAR_FIELD_BUFFER_MAX,
  )
  const radarFieldTimingView = useMemo(
    () => selectTimingEventWindow(
      timingView,
      RADAR_FIELD_PERSISTENCE_US + MESSAGE_FIELD_RENDER_HOLDBACK_US,
      0,
    ),
    [timingView],
  )

  return (
    <>
      <div data-slot="rotation-alignment">
        <MemoRotationAlignmentPanel
          iid={iid}
          selectedIcao={selectedIcao}
          onSelectIcao={onSelectIcao}
          syncSnapshot={syncSnapshot}
          chartHistory={chartHistory}
          syncFeedStatus={syncFeedStatus}
          timingNowUs={timingView.nowUs}
          codeRadars={codeRadars}
          debugMode={debugMode}
        />
      </div>

      <div data-slot="position-verification">
        <MemoReceiverCentredRadarField
          iid={iid}
          radars={codeRadars}
          receiverPos={receiverPosition}
          timingView={radarFieldTimingView}
        />
      </div>
    </>
  )
}

const MemoRadarTimingPanels = memo(RadarTimingPanels)

function SelectedIidWorkspace({
  iid,
  selectedRow,
  receiverPosition,
  debugMode = false,
  onResetAll,
  resettingAll,
}) {
  const [selectedIcao, setSelectedIcao] = useState(null)
  const [actionsOpen, setActionsOpen] = useState(false)
  const [resettingIid, setResettingIid] = useState(false)
  const sharedSweepFrames = useSweepFrames(iid)
  const { timedSite, radars: codeRadarList, loaded: radarsLoaded, failed: radarsFailed, loadedAt: radarsLoadedAt } = useCodeRadars(iid)
  const { data: syncSnapshot, status: syncFeedStatus } = useIidSyncSnapshot(
    iid,
    BURST_SYNC_ALIGNMENT_WINDOW_S,
  )
  const chartPointBudgets = useChartPointBudgets()
  const { data: chartHistory } = useChartHistory(
    iid,
    BURST_SYNC_ALIGNMENT_WINDOW_S,
    chartPointBudgets.burst,
    chartPointBudgets.df11,
    'recorded',
  )

  const handleCloseActions = useCallback(() => {
    setActionsOpen(false)
  }, [])

  const handleResetIid = useCallback(async () => {
    if (iid == null || resettingIid) return
    const confirmed = window.confirm(
      `Reset IID ${iid}?\n\nThis clears the backend's learned rotation model and stored frame positions for this code; they are relearned. The Go worker's timing and the radar list are not reset.\n\nPins and the unresolvable mark are kept.`,
    )
    if (!confirmed) return

    setResettingIid(true)
    try {
      await resetIid(iid)
      setSelectedIcao(null)
      setActionsOpen(false)
    } catch {
    } finally {
      setResettingIid(false)
    }
  }, [iid, resettingIid])

  return (
    <div className={styles.workspaceGrid}>
      {selectedRow == null && (
        <div className={styles.eventLossNotice} role="status">
          <strong>{`Code ${iid} has no live timing state now`}</strong>
          <span>It may have gone quiet. What follows is as it was last seen; choose another code in the Codes table to move on.</span>
        </div>
      )}
      <div data-slot="operator-summary">
        <OperatorRadarSummary
          selectedRow={selectedRow}
          timedSite={timedSite?.site ?? null}
          radarList={{ loaded: radarsLoaded, failed: radarsFailed, loadedAt: radarsLoadedAt }}
          syncSnapshot={syncSnapshot}
          syncFeedStatus={syncFeedStatus}
          onOpenActions={() => setActionsOpen(true)}
        />
      </div>

      <div data-slot="sweep-frames">
        <SweepResidualPanel
          key={iid}
          frameData={sharedSweepFrames?.iid === iid ? sharedSweepFrames : null}
          site={timedSite?.site ?? null}
          referenceSite={timedSite?.reference ?? null}
          sync={syncSnapshot?.iid === iid ? selectCurrentSyncState(syncSnapshot) : null}
        />
      </div>

      <MemoRadarTimingPanels
        iid={iid}
        selectedIcao={selectedIcao}
        onSelectIcao={setSelectedIcao}
        syncSnapshot={syncSnapshot}
        chartHistory={chartHistory}
        syncFeedStatus={syncFeedStatus}
        codeRadars={codeRadarList}
        receiverPosition={receiverPosition}
        debugMode={debugMode}
      />

      {debugMode && (
        <div data-slot="diagnostics">
          <MemoRadarEndpointDiagnostics iid={iid} />
        </div>
      )}

      <RadarActionsModal
        open={actionsOpen}
        onClose={handleCloseActions}
        iid={iid}
        unresolvableReason={selectedRow?.unresolvable_reason ?? null}
        onResetIid={handleResetIid}
        resettingIid={resettingIid}
        debugMode={debugMode}
        onResetAll={onResetAll}
        resettingAll={resettingAll}
      />
    </div>
  )
}

const MemoSelectedIidWorkspace = memo(SelectedIidWorkspace)

// Jumps between the page's sections without losing the selected code: the Codes table, the
// Radars map and list, and the selected code's timing overview. The page never moves on its
// own when something is selected; these do it on request.
const SECTIONS = [['codes', 'Codes'], ['radar-list', 'Radars'], ['operator-summary', 'Timing overview']]

function SelectionBar({ iid, live }) {
  const jump = slot => document.querySelector(`[data-slot="${slot}"]`)?.scrollIntoView({ behavior: 'smooth', block: 'start' })
  return (
    <nav className={styles.selectionBar} aria-label="Radar page sections">
      <span>
        <strong>{`Code ${iid}`}</strong>
        <span className={styles.selectionBarMuted}>{live ? ' selected' : ' selected · no live timing now'}</span>
      </span>
      <span className={styles.selectionBarLinks}>
        {SECTIONS.map(([slot, label]) => (
          <button key={slot} type="button" onClick={() => jump(slot)}>{label}</button>
        ))}
      </span>
    </nav>
  )
}

export default function RadarPage({ debugMode = false }) {
  const { rows } = useRadarLiveStream()
  const { receiverPosition, eventLosses, radarOff } = useRadarStatus()
  const [selectedIid, setSelectedIid] = useState(null)
  const [resettingAll, setResettingAll] = useState(false)
  const selectedRow = rows.find(row => row.iid === selectedIid) ?? null
  const activeIidKey = rows.map(row => row.iid).join()
  const activeIids = useMemo(() => new Set(activeIidKey.split(',').map(Number)), [activeIidKey])

  // The first live code is chosen only when nothing is. A chosen code that drops out of
  // the live rows, as quiet codes do at night, stays chosen and says so, rather than the
  // page silently showing another code.
  useEffect(() => {
    if (rows.length === 0) return
    if (selectedIid == null) setSelectedIid(rows[0].iid)
  }, [rows, selectedIid])

  const handleSelectIid = useCallback(iid => {
    setSelectedIid(iid)
  }, [])

  const handleResetAll = useCallback(async () => {
    if (resettingAll) return
    const confirmed = window.confirm(
      'Purge all radar learning?\n\nThis clears the backend\'s learned rotation models and stored frame positions for every code; they are relearned. The Go worker\'s timing and the radar list are not reset.\n\nPins and unresolvable marks are kept.',
    )
    if (!confirmed) return

    setResettingAll(true)
    try {
      await resetAllRadarLearning()
      setSelectedIid(null)
    } catch {}
    setResettingAll(false)
  }, [resettingAll])

  return (
    <main className={styles.main}>
      <div className={styles.stack}>
        {radarOff && (
          <div className={styles.eventLossNotice} role="status">
            <strong>{radarOff.title}</strong>
            <span>{radarOff.detail}</span>
          </div>
        )}
        <EventLossNotice losses={eventLosses} />
        {selectedIid != null && <SelectionBar iid={selectedIid} live={selectedRow != null} />}
        <div data-slot="codes">
          <MemoCodesPanel selectedIid={selectedIid} activeIids={activeIids} onSelectIid={handleSelectIid} />
        </div>
        <div data-slot="radar-list">
          <MemoRadarListPanel selectedIid={selectedIid} activeIids={activeIids} onSelectIid={handleSelectIid} />
        </div>

        {selectedIid != null && (
          <MemoSelectedIidWorkspace
            key={selectedIid}
            iid={selectedIid}
            selectedRow={selectedRow}
            receiverPosition={receiverPosition}
            debugMode={debugMode}
            onResetAll={handleResetAll}
            resettingAll={resettingAll}
          />
        )}
      </div>
    </main>
  )
}
