/**
 * RadarPage — Passive radar characterisation and positioning.
 *
 * Stage 1 is visual-first:
 *  - select an IID from the summary table
 *  - inspect all ICAOs on that IID against the detected cycle
 *  - use the later sections as secondary context
 */

import { memo, useCallback, useEffect, useMemo, useRef, useState } from 'react'
import styles from './RadarPage.module.css'
import CodesPanel from '../components/CodesPanel'
import RadarListPanel from '../components/RadarListPanel'
import { useRadarTracks } from '../hooks/useRadarTracks'
import RadarOverview from '../components/RadarOverview'
import PositionVerification from '../components/PositionVerification'
import { codeRadars } from '../utils/radarList'
import RadarTimingWorkspace from '../components/RadarTimingWorkspace'
import { chooseRadar } from '../utils/radarTiming'
import { useTimingEventStream } from '../hooks/useTimingEventStream'
import { useTimingEventBuffer } from '../hooks/useTimingEventBuffer'
import { describeEventLosses, describeRadarOff } from '../utils/radarEventLosses'
import { codeName, codeTitle } from '../utils/codeName'

const API_BASE = import.meta.env.PROD ? '' : 'http://localhost:8000'
const RADAR_SYNC_WS_BASE = import.meta.env.PROD
  ? `${window.location.protocol === 'https:' ? 'wss' : 'ws'}://${window.location.host}`
  : 'ws://localhost:8000'
const RADAR_LIVE_STALE_MS = 7500
const RADAR_LIVE_FALLBACK_CHECK_MS = 1000
const RADAR_LIVE_FALLBACK_POLL_MS = 5000
const RADAR_SYNC_SCHEMA_VERSION = 1
const RADAR_FIELD_BUFFER_MAX = 60_000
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

// The page's shared radar list (useRadarTracks), refreshed often enough that each radar's beam
// model stays current: every confirmed radar on the code. failed and loaded say whether the list
// could be read.
function useCodeRadars(iid) {
  const { radars, failed, loadedAt } = useRadarTracks()
  return useMemo(() => ({
    radars: codeRadars(radars, iid),
    confirmedCount: radars?.filter(row => row.iid === iid && row.confirmed).length ?? 0,
    loaded: radars != null, failed, loadedAt,
  }), [radars, iid, failed, loadedAt])
}

// Until 15 Dec 2026 the code-level timing panels lived here (the code's own sync, chart history,
// sweep frames, rotation alignment, phase anchor, population monitor, sync mode status and
// endpoint diagnostics). Each radar's own timing (RadarTimingWorkspace) replaced them; see git
// history before cdbf327's successor for them.

const MemoCodesPanel = memo(CodesPanel)
const MemoRadarListPanel = memo(RadarListPanel)

// Position verification: every radar on the code, each judged by its own sync. Until 15 Dec 2026
// this also held the code-level rotation alignment.
function RadarTimingPanels({
  iid,
  header,
  modelsAvailable,
  confirmedCount,
  codeRadars,
  receiverPosition,
}) {
  const timingPacket = useTimingEventStream({
    enabled: iid != null,
    iid,
    df11Only: true,
    messageField: true,
    debugLabel: 'radar_page_df11',
  })
  const timingView = useTimingEventBuffer(timingPacket, 121_000_000, RADAR_FIELD_BUFFER_MAX)

  return (
    <section className={styles.card} data-slot="position-verification">
      {header}
      <PositionVerification
        key={timingView.epoch ?? iid}
        iid={iid}
        radars={codeRadars}
        modelsAvailable={modelsAvailable}
        confirmedCount={confirmedCount}
        receiver={receiverPosition}
        view={timingView}
        capacity={RADAR_FIELD_BUFFER_MAX}
      />
    </section>
  )
}

const MemoRadarTimingPanels = memo(RadarTimingPanels)

function VerificationHeader({ iid, radars, loaded, failed }) {
  const usable = radars.filter(r => r.beam?.usable).length
  return (
    <header className={styles.verificationHeader} data-view="operator-workspace">
      <div className={styles.verificationLine}>
        <h3 className={styles.cardTitle}>Position Verification</h3>
        <span>
          {!loaded ? (failed ? 'The list of radars could not be read' : 'Reading the list of radars…')
            : radars.length === 0 ? `No confirmed radar on code ${codeName(iid)} yet`
              : `${radars.length} radar${radars.length === 1 ? '' : 's'} on code ${codeName(iid)}, ${usable} with a usable sync`}
        </span>
      </div>
    </header>
  )
}

function SelectedIidWorkspace({
  iid,
  selectedRow,
  receiverPosition,
  selectedRadarId = null,
  onSelectRadar,
  debugMode = false,
}) {
  const {
    radars: codeRadarList, confirmedCount,
    loaded: radarsLoaded, failed: radarsFailed, loadedAt: radarsLoadedAt,
  } = useCodeRadars(iid)
  const chosenRadarId = chooseRadar(codeRadarList, selectedRadarId)

  return (
    <div className={styles.workspaceGrid}>
      {selectedRow == null && (
        <div className={styles.eventLossNotice} role="status">
          <strong>{`Code ${codeName(iid)} has no live timing state now`}</strong>
          <span>It may have gone quiet. What follows is as it was last seen; choose another code in the Codes table to move on.</span>
        </div>
      )}
      <MemoRadarTimingPanels
        iid={iid}
        confirmedCount={confirmedCount}
        modelsAvailable={radarsLoaded && !radarsFailed && Date.now() - radarsLoadedAt < 30_000}
        header={<VerificationHeader iid={iid} radars={codeRadarList} loaded={radarsLoaded} failed={radarsFailed} />}
        codeRadars={codeRadarList}
        receiverPosition={receiverPosition}
      />

      <div data-slot="rotation-alignment">
        <RadarTimingWorkspace
          radars={codeRadarList}
          chosenId={chosenRadarId}
          onChoose={onSelectRadar}
          debugMode={debugMode}
        />
      </div>

    </div>
  )
}

const MemoSelectedIidWorkspace = memo(SelectedIidWorkspace)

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
      setOutcome({ ok: true, text: `${done} It shows here when code ${codeName(iid)}'s state next refreshes.` })
    } catch (error) {
      setOutcome({ ok: false, text: `Code ${codeName(iid)} could not be changed (${error.message || 'no answer'}). Nothing was changed; try again.` })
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
            <h2 id="radar-actions-title">Actions for code {codeName(iid)}</h2>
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
        </div>
      </div>
    </div>
  )
}

// Jumps between the page's sections without losing the selected code: the Codes table, the
// Radars map and list, and the selected code's verification panel. The page never moves on its
// own when something is selected; these do it on request.
const SECTIONS = [['overview', 'Overview'], ['codes', 'Codes'], ['radar-list', 'Radars'], ['position-verification', 'Verification']]

function SelectionBar({ iid, live, reason }) {
  const [open, setOpen] = useState(false)
  const trigger = useRef(null)
  const close = useCallback(() => {
    setOpen(false)
    trigger.current?.focus()
  }, [])
  const jump = slot => document.querySelector(`[data-slot="${slot}"]`)?.scrollIntoView({ behavior: 'smooth', block: 'start' })
  return (
    <>
      <nav className={styles.selectionBar} aria-label="Radar page sections">
        <span>
          <strong title={codeTitle(iid)}>{`Code ${codeName(iid)}`}</strong>
          <span className={styles.selectionBarMuted}>{live ? ' selected' : ' selected · no live timing now'}</span>
        </span>
        <button ref={trigger} type="button" className={styles.actionsButton} aria-haspopup="dialog" onClick={() => setOpen(true)}>Actions</button>
        <span className={styles.selectionBarLinks}>
          {SECTIONS.map(([slot, label]) => (
            <button key={slot} type="button" onClick={() => jump(slot)}>{label}</button>
          ))}
        </span>
      </nav>
      <RadarActionsModal open={open} onClose={close} iid={iid} unresolvableReason={reason} />
    </>
  )
}

export default function RadarPage({ debugMode = false }) {
  const { rows } = useRadarLiveStream()
  const { receiverPosition, eventLosses, radarOff } = useRadarStatus()
  const [selectedIid, setSelectedIid] = useState(null)
  const [selectedRadarId, setSelectedRadarId] = useState(null) // the radar whose timing the workspace shows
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

  // A code chosen in the Codes table shows its first usable radar; a radar chosen in the Radars
  // panel shows that radar.
  const handleSelectIid = useCallback((iid, radarId = null) => {
    setSelectedIid(iid)
    setSelectedRadarId(radarId)
  }, [])

  // A radar opened from the overview: the Radars panel shows it, as a click on its row would.
  const [openRequest, setOpenRequest] = useState(null)
  const handleOpenRadar = useCallback(item => setOpenRequest({ id: item.id }), [])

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
        {selectedIid != null && <SelectionBar key={`selection-${selectedIid}`} reason={selectedRow?.unresolvable_reason} iid={selectedIid} live={selectedRow != null} />}
        <div data-slot="overview">
          <RadarOverview onOpenRadar={handleOpenRadar} />
        </div>
        <div data-slot="codes">
          <MemoCodesPanel selectedIid={selectedIid} activeIids={activeIids} onSelectIid={handleSelectIid} />
        </div>
        <div data-slot="radar-list">
          <MemoRadarListPanel selectedIid={selectedIid} activeIids={activeIids} onSelectIid={handleSelectIid} openRequest={openRequest} receiverPosition={receiverPosition} />
        </div>

        {selectedIid != null && (
          <MemoSelectedIidWorkspace
            key={`workspace-${selectedIid}`}
            iid={selectedIid}
            selectedRow={selectedRow}
            receiverPosition={receiverPosition}
            selectedRadarId={selectedRadarId}
            onSelectRadar={setSelectedRadarId}
            debugMode={debugMode}
          />
        )}
      </div>
    </main>
  )
}
