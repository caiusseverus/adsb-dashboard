/** RadarPage — the radars around the receiver: where they are, how the system is doing, and the codes they use. */

import { memo, useCallback, useEffect, useMemo, useState } from 'react'
import styles from './RadarPage.module.css'
import CodesPanel from '../components/CodesPanel'
import RadarListPanel from '../components/RadarListPanel'
import { useRadarTracks } from '../hooks/useRadarTracks'
import { useRadarCodes } from '../hooks/useRadarCodes'
import RadarOverview from '../components/RadarOverview'
import RadarDiagnostics from '../components/RadarDiagnostics'
import PositionVerification from '../components/PositionVerification'
import { codeRadars } from '../utils/radarList'
import RadarTimingWorkspace from '../components/RadarTimingWorkspace'
import { chooseRadar } from '../utils/radarTiming'
import { useTimingEventStream } from '../hooks/useTimingEventStream'
import { useTimingEventBuffer } from '../hooks/useTimingEventBuffer'
import { describeEventLosses, describeRadarOff, stillLosing } from '../utils/radarEventLosses'
import { codeName } from '../utils/codeName'
import { glideTo } from '../utils/theme'
import { useUrlState } from '../hooks/useUrlState'
import { changeAddress, wholeNumber } from '../utils/address'

const API_BASE = import.meta.env.PROD ? '' : 'http://localhost:8000'
const RADAR_SYNC_SCHEMA_VERSION = 1
const RADAR_FIELD_BUFFER_MAX = 60_000
// A code counts as heard while it has replied within this long: the codes list's activity
// window, so a code it shows replies for is never called quiet.
const QUIET_AFTER_S = 300

function isHeard(code, nowS) {
  return code?.last_heard != null && nowS - code.last_heard <= QUIET_AFTER_S
}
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

function useRadarStatus() {
  const [receiverPosition, setReceiverPosition] = useState(null)
  const [eventLosses, setEventLosses] = useState(null)
  const [radarOff, setRadarOff] = useState(null)

  useEffect(() => {
    const controller = new AbortController()
    let before = null
    async function fetchStatus() {
      const d = await trackedRadarFetchJson(`${API_BASE}/api/status`, {
        endpoint: 'status',
        trigger: 'page_load_or_poll',
        signal: controller.signal,
      })
      const lat = d?.config?.receiver_lat
      const lon = d?.config?.receiver_lon
      if (controller.signal.aborted) return
      if (lat != null && lon != null) setReceiverPosition(was => was?.lat === lat && was.lon === lon ? was : { lat, lon })
      // Shown only while more is being lost, not for a loss long past.
      const losses = d?.radar_core?.event_losses
      if (losses) {
        setEventLosses(stillLosing(before, losses) ? losses : null)
        before = losses
      }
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

function EventLossNotice({ losses, debug }) {
  const summary = describeEventLosses(losses)
  if (!summary) return null
  return (
    <div className={styles.eventLossNotice} role="status">
      <strong>{summary.title}</strong>
      {debug && <span>{summary.detail}</span>}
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
  const locked = radars.filter(r => r.beam?.usable).length
  return (
    <header className={styles.verificationHeader} data-view="operator-workspace">
      <div className={styles.verificationLine}>
        <h3 className={styles.cardTitle}>Beam check</h3>
        <span>
          {!loaded ? (failed ? 'Could not load radars. Retrying.' : 'Loading…')
            : radars.length === 0 ? 'No radar located on this code yet'
              : `${radars.length} radar${radars.length === 1 ? '' : 's'} on code ${codeName(iid)}, ${locked} locked`}
        </span>
      </div>
    </header>
  )
}

// A section whose contents, and what they load, exist only while it is open.
function Fold({ title, slot, children }) {
  const [open, setOpen] = useState(false)
  return (
    <details className={styles.fold} data-slot={slot} onToggle={event => { if (event.target === event.currentTarget) setOpen(event.currentTarget.open) }}>
      <summary>{title}</summary>
      {open && children}
    </details>
  )
}

// Debug mode only: how the radars of one code were found and are followed.
function SelectedIidWorkspace({ iid, radarId, receiverPosition }) {
  const {
    radars: codeRadarList, confirmedCount,
    loaded: radarsLoaded, failed: radarsFailed, loadedAt: radarsLoadedAt,
  } = useCodeRadars(iid)
  const [timingId, setTimingId] = useUrlState('timing', null, wholeNumber) // the radar whose timing is shown, if not the open one
  const chosenRadarId = chooseRadar(codeRadarList, timingId ?? radarId)

  return (
    <section className={styles.stack} aria-label="Debug">
      {radarId != null && (
        <Fold title="Position diagnostics" slot="diagnostics">
          <RadarDiagnostics key={radarId} radarId={radarId} />
        </Fold>
      )}
      <Fold title={`Timing of the radars on code ${codeName(iid)}`} slot="radar-timing">
        <RadarTimingWorkspace radars={codeRadarList} chosenId={chosenRadarId} onChoose={setTimingId} debugMode />
      </Fold>
      <Fold title={`Beam check of code ${codeName(iid)}`} slot="beam-check">
        <MemoRadarTimingPanels
          iid={iid}
          confirmedCount={confirmedCount}
          modelsAvailable={radarsLoaded && !radarsFailed && Date.now() - radarsLoadedAt < 30_000}
          header={<VerificationHeader iid={iid} radars={codeRadarList} loaded={radarsLoaded} failed={radarsFailed} />}
          codeRadars={codeRadarList}
          receiverPosition={receiverPosition}
        />
      </Fold>
    </section>
  )
}

const MemoSelectedIidWorkspace = memo(SelectedIidWorkspace)

export default function RadarPage({ debugMode = false, localise = false }) {
  const { codes } = useRadarCodes()
  const { radars, copies } = useRadarTracks()
  const { receiverPosition, eventLosses, radarOff } = useRadarStatus()
  const [iid] = useUrlState('code', null, wholeNumber) // shows the radars of this code only
  const [radarId] = useUrlState('radar', null, wholeNumber) // the open radar
  const code = codes?.find(item => item.iid === iid)
  const open = radarId == null ? null : [...(radars ?? []), ...(copies ?? [])].find(radar => radar.id === radarId) ?? null
  const debugIid = open?.iid ?? iid ?? radars?.find(radar => radar.confirmed)?.iid

  // Closes the open radar, so that all of the code's are shown at work.
  const selectCode = useCallback(next => {
    changeAddress({ code: next, radar: null, timing: null })
    glideTo(document.querySelector('[data-slot="radar-list"]'))
  }, [])
  const allCodes = useCallback(() => changeAddress({ code: null }), [])

  return (
    <main className={styles.main}>
      <div className={styles.stack}>
        {radarOff && (
          <div className={styles.eventLossNotice} role="status">
            <strong>{radarOff.title}</strong>
            <span>{radarOff.detail}</span>
          </div>
        )}
        <EventLossNotice losses={eventLosses} debug={debugMode} />
        <div className={styles.columns}>
          <div data-slot="radar-list">
            <MemoRadarListPanel iid={iid} quiet={codes != null && !isHeard(code, Date.now() / 1000)} onAllCodes={allCodes}
              radarId={radarId} receiver={receiverPosition} debugMode={debugMode} />
          </div>
          <div className={styles.side}>
            <div data-slot="overview">
              <RadarOverview heard={isHeard} locating={localise && !radarOff} />
            </div>
            <div data-slot="codes">
              <MemoCodesPanel selectedIid={iid} onSelectIid={selectCode} debugMode={debugMode} />
            </div>
          </div>
        </div>
        {debugMode && debugIid != null && (
          <MemoSelectedIidWorkspace key={`workspace-${debugIid}`} iid={debugIid} radarId={radarId} receiverPosition={receiverPosition} />
        )}
      </div>
    </main>
  )
}
