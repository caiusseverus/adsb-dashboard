import { retainReplies } from '../utils/timingBursts'
import { codeName } from '../utils/codeName'
import { radarLabel } from '../utils/radarList'
import { createBeamStore } from '../utils/beamProfile'
import BeamProfile from '../components/BeamProfile'
import BurstPlot from '../components/BurstPlot'
import { foldArrivals, pointOpacity, radarChoices, repeatReference, rotationPeriods } from '../utils/timingRotation'
import { scatterHeight } from '../utils/timingScatter'
import { Fragment, useEffect, useMemo, useRef, useState } from 'react'
import { InterrogatorCodes, InterrogatorTimeline, MessageTimingPlot } from './ReceiverPage'
import {
  buildAirspaceMicroTimelineRows,
  getMicroTimelineRankingWindowUs,
  MICRO_TIMELINE_REFRESH_US,
  MICRO_TIMELINE_ROW_LIMIT,
} from '../utils/timingMicroTimeline'
import { signalBucketIndex, signalColour } from '../utils/signal'
import { buildDfWaterfallRows, WATERFALL_DF_BUCKETS } from '../utils/timingWaterfall'
import { advanceMonotonicNowUs, getMonotonicRenderNowUs } from '../utils/monotonicClock'
import styles from './ReceiverPage.module.css'

const API_BASE = import.meta.env.PROD ? '' : 'http://localhost:8000'
const TIMING_PAGE_WS_URL = import.meta.env.PROD
  ? `${window.location.protocol === 'https:' ? 'wss' : 'ws'}://${window.location.host}/ws/timing-page`
  : 'ws://localhost:8000/ws/timing-page'

const CADENCE_ORDER = ['ADS-B', 'TIS-B', 'All-Call', 'Comm-B', 'Surveillance', 'ACAS', 'Other']
const CADENCE_COLOURS = {
  'ADS-B': '#388bfd',
  'TIS-B': '#57a6ff',
  'All-Call': '#3fb950',
  'Comm-B': '#bc8cff',
  'Surveillance': '#d29922',
  'ACAS': '#f85149',
  'Other': '#6e7681',
}
const SOURCE_ORDER = [6, 5, 4, 3, 0]
const SOURCE_LABELS = {
  6: 'ADS-B',
  5: 'ADS-R/TIS-B',
  4: 'All-Call',
  3: 'Mode S',
  0: 'Other',
}
const SOURCE_COLOURS = {
  6: '#58a6ff',
  5: '#3fb950',
  4: '#d29922',
  3: '#f78166',
  0: '#6e7681',
}
const RAW_BEARING_COLOUR_MODES = {
  strength: 'Strength',
  df: 'Message Type',
  source: 'Source Class',
}
const DF_COLOURS = {
  17: '#388bfd',
  18: '#57a6ff',
  11: '#3fb950',
  4: '#d29922',
  5: '#e3b341',
  20: '#bc8cff',
  21: '#d2a8ff',
  0: '#f85149',
  16: '#ff6b6b',
  24: '#6e7681',
}

const RENDER_HOLDBACK_US = 650_000
const TIMING_BUFFER_MAX = 60_000
const EMPTY_TIMING_VIEW = { nowUs: 0, events: [] }
const SIGNAL_BUCKET_COUNT = 12
const SIGNAL_BIN_US = 100_000
const SOURCE_BIN_US = 100_000
const BEARING_BUCKET_COUNT = 36
const BEARING_BIN_US = 125_000
const RAW_BEARING_DEG_PER_PX = 0.5
const RAW_BEARING_PLOT_H = 720
const MICRO_TIMELINE_LANE_H = 22
const MICRO_TIMELINE_LABEL_W = 84
const MICRO_TIMELINE_COUNT_W = 34
const MESSAGE_WATERFALL_SLICE_OPTIONS_MS = [20, 50, 100]

function withAlpha(hex, alpha) {
  const safeAlpha = Math.max(0, Math.min(1, alpha))
  return `${hex}${Math.round(safeAlpha * 255).toString(16).padStart(2, '0')}`
}

function waterfallCellAlpha(count, sliceMs) {
  if (!count) return 0
  const perSecondRate = count * (1000 / Math.max(1, sliceMs))
  const normalized = Math.log1p(perSecondRate) / Math.log1p(180)
  return 0.12 + Math.max(0, Math.min(1, normalized)) * 0.88
}

function waterfallBucketColour(bucketKey) {
  if (bucketKey === 'other') return '#6e7681'
  return DF_COLOURS[Number(bucketKey)] ?? '#6e7681'
}

function rawBearingEventColour(ev, colourMode) {
  if (colourMode === 'source') {
    return SOURCE_COLOURS[SOURCE_LABELS[ev.source_class] ? ev.source_class : 0] ?? SOURCE_COLOURS[0]
  }
  if (colourMode === 'df') {
    return DF_COLOURS[ev.df] ?? '#6e7681'
  }
  return signalColour(ev.signal_dbfs)
}

function Panel({ title, controls, children }) {
  return (
    <div className={styles.card}>
      <div className={styles.cardHeader}>
        <span className={styles.cardTitle}>{title}</span>
        {controls && <div className={styles.cardControls}>{controls}</div>}
      </div>
      {children}
    </div>
  )
}

function MessageWaterfall({ timingView, timingWindowUs, sliceMs, onSliceMsChange }) {
  const canvasRef = useRef(null)
  const rafRef = useRef(null)
  const nowUsRef = useRef(0)
  const nowUsWallRef = useRef(performance.now())
  const timingViewRef = useRef(timingView)
  const cacheRef = useRef({
    eventsRef: null,
    newestVisibleSliceIndex: null,
    rowCount: null,
    sliceUs: null,
    rows: [],
  })
  timingViewRef.current = timingView

  useEffect(() => {
    advanceMonotonicNowUs(nowUsRef, nowUsWallRef, Number(timingView?.nowUs ?? nowUsRef.current))
  }, [timingView?.nowUs])

  useEffect(() => {
    cacheRef.current = {
      eventsRef: null,
      newestVisibleSliceIndex: null,
      rowCount: null,
      sliceUs: null,
      rows: [],
    }
  }, [timingWindowUs, sliceMs])

  useEffect(() => {
    const draw = () => {
      rafRef.current = requestAnimationFrame(draw)
      const canvas = canvasRef.current
      const tv = timingViewRef.current
      if (!canvas || !(tv?.events?.length)) return

      const w = canvas.offsetWidth || 600
      const h = 250
      canvas.width = w
      canvas.height = h
      const ctx = canvas.getContext('2d')
      ctx.fillStyle = '#0b0c10'
      ctx.fillRect(0, 0, w, h)

      const sliceUs = sliceMs * 1000
      const left = 60
      const top = 12
      const bottom = 28
      const plotW = w - left - 8
      const plotH = h - top - bottom
      const renderNowUs = getMonotonicRenderNowUs(nowUsRef, nowUsWallRef, RENDER_HOLDBACK_US)
      const rowCount = Math.max(1, Math.floor(timingWindowUs / sliceUs))
      const newestVisibleSliceIndex = Math.floor(renderNowUs / sliceUs) - 2

      if (
        cacheRef.current.eventsRef !== tv.events
        || cacheRef.current.newestVisibleSliceIndex !== newestVisibleSliceIndex
        || cacheRef.current.rowCount !== rowCount
        || cacheRef.current.sliceUs !== sliceUs
      ) {
        const next = buildDfWaterfallRows({
          events: tv.events,
          renderNowUs,
          visibleWindowUs: timingWindowUs,
          sliceUs,
        })
        cacheRef.current = {
          eventsRef: tv.events,
          newestVisibleSliceIndex,
          rowCount: next.rowCount,
          sliceUs,
          rows: next.rows,
        }
      }

      const { rows } = cacheRef.current
      if (!rows.length) return

      const cellW = plotW / WATERFALL_DF_BUCKETS.length
      const cellH = plotH / rows.length

      ctx.strokeStyle = '#21262d'
      ctx.lineWidth = 1
      for (let col = 0; col <= WATERFALL_DF_BUCKETS.length; col += 1) {
        const x = left + col * cellW
        ctx.beginPath()
        ctx.moveTo(x, top)
        ctx.lineTo(x, top + plotH)
        ctx.stroke()
      }

      ctx.fillStyle = '#8b949e'
      ctx.font = '10px monospace'
      ctx.textAlign = 'right'
      ctx.textBaseline = 'top'
      ctx.fillText('newest', left - 8, top)
      ctx.textBaseline = 'bottom'
      ctx.fillText('older', left - 8, top + plotH)

      for (let rowIndex = 0; rowIndex < rows.length; rowIndex += 1) {
        const row = rows[rowIndex]
        const y = top + rowIndex * cellH
        ctx.fillStyle = '#0d1117'
        ctx.fillRect(left, y, plotW, Math.max(1, cellH))

        row.counts.forEach((count, familyIndex) => {
          const x = left + familyIndex * cellW
          if (!count) return
          const bucket = WATERFALL_DF_BUCKETS[familyIndex]
          const baseColour = waterfallBucketColour(bucket.key)
          const alpha = waterfallCellAlpha(count, sliceMs)
          ctx.fillStyle = withAlpha(baseColour, alpha)
          ctx.fillRect(x + 1, y + 0.5, Math.max(1, cellW - 2), Math.max(1, cellH - 1))
        })
      }

      ctx.fillStyle = '#8b949e'
      ctx.font = '10px monospace'
      ctx.textAlign = 'center'
      ctx.textBaseline = 'alphabetic'
      WATERFALL_DF_BUCKETS.forEach((bucket, familyIndex) => {
        const x = left + familyIndex * cellW + cellW / 2
        ctx.fillText(bucket.label, x, h - 8)
      })

      ctx.textAlign = 'left'
      ctx.fillText(`${sliceMs} ms slices`, left, 10)
      ctx.textAlign = 'right'
      ctx.fillText(`${rows.length} completed rows`, w - 8, 10)
    }

    rafRef.current = requestAnimationFrame(draw)
    return () => { if (rafRef.current) cancelAnimationFrame(rafRef.current) }
  }, [sliceMs, timingWindowUs])

  return (
    <Panel
      title="Message Waterfall"
      controls={
        <select className={styles.select} value={sliceMs} onChange={e => onSliceMsChange(Number(e.target.value))}>
          {MESSAGE_WATERFALL_SLICE_OPTIONS_MS.map(value => (
            <option key={value} value={value}>{value} ms</option>
          ))}
        </select>
      }
    >
      <p style={{ fontSize: '0.72rem', color: '#484f58', margin: '0 0 0.4rem' }}>
        Compact raw-DF texture from the shared timing stream. Each row is one completed short slice, so bursts and regime changes show up as stable vertical pattern shifts instead of another scrolling lane plot.
      </p>
      {!timingView?.events?.length
        ? <p style={{ fontSize: '0.8rem', color: '#484f58' }}>Waiting for timing events…</p>
        : <canvas ref={canvasRef} style={{ width: '100%', height: 250, display: 'block', borderRadius: 4 }} />
      }
    </Panel>
  )
}

function useTimingPageStream({ interrogatorWindowS, timingWindowS }) {
  const [data, setData] = useState(null)
  const wsRef = useRef(null)
  const configuration = useMemo(() => ({
    timing_window_s: timingWindowS,
    interrogator_window_s: interrogatorWindowS,
  }), [interrogatorWindowS, timingWindowS])
  const configurationRef = useRef(configuration)
  configurationRef.current = configuration

  useEffect(() => {
    let closed = false
    let retryTimer
    let pollController
    let lastSocketPacket = performance.now()
    let sinceSeq = 0
    let epoch
    let retainedWindow = 0

    const ingest = packet => {
      const timing = packet?.timing
      if (!timing || !packet.interrogators) return false
      if (timing.epoch !== epoch) {
        epoch = timing.epoch
        sinceSeq = 0
      }
      const events = timing.events ?? []
      sinceSeq = Math.max(sinceSeq, timing.seq ?? events.at(-1)?.[0] ?? 0)
      const windowS = Number(timing.window_s ?? configurationRef.current.timing_window_s)
      retainedWindow = windowS
      setData(previous => ({
        timing: mergeTimingEvents(previous?.timing, timing, windowS * 1_000_000),
        interrogators: packet.interrogators,
      }))
      return true
    }

    const poll = async () => {
      if (closed || pollController || performance.now() - lastSocketPacket < 1500) return
      const config = configurationRef.current
      const params = new URLSearchParams(config)
      params.set('since_seq', config.timing_window_s > retainedWindow ? '0' : String(sinceSeq))
      if (epoch != null) params.set('epoch', String(epoch))
      const controller = new AbortController()
      pollController = controller
      const timeout = setTimeout(() => controller.abort(), 3000)
      try {
        const response = await fetch(`${API_BASE}/api/timing/page?${params}`, { signal: controller.signal })
        if (!response.ok || controller.signal.aborted) return
        const packet = await response.json()
        if (!controller.signal.aborted && config === configurationRef.current) ingest(packet)
      } catch {
        // Retry on the next poll while the socket is unavailable.
      } finally {
        clearTimeout(timeout)
        pollController = null
      }
    }

    const connect = () => {
      if (closed) return
      const ws = new WebSocket(TIMING_PAGE_WS_URL)
      wsRef.current = ws

      ws.onopen = () => ws.send(JSON.stringify(configurationRef.current))
      ws.onmessage = event => {
        if (closed || wsRef.current !== ws) return
        try {
          if (ingest(JSON.parse(event.data))) {
            lastSocketPacket = performance.now()
            pollController?.abort()
          }
        } catch {
          // Ignore malformed frames and let the fallback recover.
        }
      }
      ws.onclose = () => {
        if (closed) return
        if (wsRef.current === ws) wsRef.current = null
        retryTimer = setTimeout(connect, 1000)
      }
    }

    connect()
    const pollTimer = setInterval(poll, 300)
    return () => {
      closed = true
      clearTimeout(retryTimer)
      clearInterval(pollTimer)
      pollController?.abort()
      wsRef.current?.close()
      wsRef.current = null
    }
  }, [])

  useEffect(() => {
    const ws = wsRef.current
    if (ws?.readyState === WebSocket.OPEN) ws.send(JSON.stringify(configuration))
  }, [configuration])

  return data
}

function mergeTimingEvents(previousView, packet, windowUs) {
  const nowUs = Number(packet.now_us ?? 0)
  const cutoffUs = Math.max(0, nowUs - getMicroTimelineRankingWindowUs(windowUs) - RENDER_HOLDBACK_US - 500_000)
  const previous = previousView?.epoch === packet.epoch
    ? (previousView?.events ?? []).filter(event => event.arrival_us >= cutoffUs)
    : []
  const incoming = (packet.events ?? [])
    .filter(event => event[1] >= cutoffUs)
    .map(([seq, arrival_us, df, msg_len, signal_dbfs, source_class, icao, bearing_deg, range_nm, iid]) => ({
      range_nm,
      iid,
      seq,
      arrival_us,
      df,
      msg_len,
      signal_dbfs,
      source_class,
      icao: `${icao ?? ''}`.toUpperCase(),
      bearing_deg: bearing_deg == null || !Number.isFinite(Number(bearing_deg)) ? null : Number(bearing_deg),
    }))

  let events = previous.concat(incoming)
  if (previous.length && incoming.length && incoming[0].seq <= previous.at(-1).seq) {
    events = [...new Map(events.map(event => [event.seq, event])).values()].sort((a, b) => a.seq - b.seq)
  }

  if (events.length > TIMING_BUFFER_MAX) events = events.slice(-TIMING_BUFFER_MAX)
  const replies = retainReplies(previousView?.epoch === packet.epoch ? previousView.replies : null, incoming, nowUs)
  return { nowUs, epoch: packet.epoch, events, replies }
}

function BearingTimeSweepHeatmap({ timingView, timingWindowUs }) {
  const canvasRef = useRef(null)
  const rafRef = useRef(null)
  const nowUsRef = useRef(0)
  const nowUsWallRef = useRef(performance.now())
  const timingViewRef = useRef(timingView)
  timingViewRef.current = timingView

  useEffect(() => {
    advanceMonotonicNowUs(nowUsRef, nowUsWallRef, Number(timingView?.nowUs ?? nowUsRef.current))
  }, [timingView?.nowUs])

  useEffect(() => {
    const draw = () => {
      rafRef.current = requestAnimationFrame(draw)
      const canvas = canvasRef.current
      const tv = timingViewRef.current
      if (!canvas || !(tv?.events?.length)) return

      const w = canvas.offsetWidth || 600
      const h = 220
      canvas.width = w
      canvas.height = h
      const ctx = canvas.getContext('2d')
      ctx.fillStyle = '#0b0c10'
      ctx.fillRect(0, 0, w, h)

      const left = 42
      const top = 10
      const plotW = w - left - 8
      const plotH = h - top - 28
      const renderNowUs = getMonotonicRenderNowUs(nowUsRef, nowUsWallRef, RENDER_HOLDBACK_US)
      const cutoffUs = renderNowUs - timingWindowUs
      const firstBin = Math.floor(cutoffUs / BEARING_BIN_US)
      const lastBin = Math.floor(renderNowUs / BEARING_BIN_US)
      const cells = Array.from({ length: BEARING_BUCKET_COUNT }, () => new Map())
      let maxCount = 0
      let attributedCount = 0

      for (const ev of tv.events) {
        if (ev.arrival_us <= cutoffUs || ev.arrival_us > renderNowUs) continue
        if (!Number.isFinite(ev.bearing_deg)) continue
        const bearingNorm = ((ev.bearing_deg % 360) + 360) % 360
        const bucket = Math.max(0, Math.min(BEARING_BUCKET_COUNT - 1, Math.floor((bearingNorm / 360) * BEARING_BUCKET_COUNT)))
        const bin = Math.floor(ev.arrival_us / BEARING_BIN_US)
        const row = cells[bucket]
        const nextCount = (row.get(bin) ?? 0) + 1
        row.set(bin, nextCount)
        maxCount = Math.max(maxCount, nextCount)
        attributedCount += 1
      }

      ctx.strokeStyle = '#21262d'
      ctx.lineWidth = 1
      for (let i = 0; i <= 4; i++) {
        const y = top + (plotH * i) / 4
        ctx.beginPath()
        ctx.moveTo(left, y)
        ctx.lineTo(left + plotW, y)
        ctx.stroke()
      }

      const cellH = plotH / BEARING_BUCKET_COUNT
      maxCount = Math.max(1, maxCount)
      for (let bucket = 0; bucket < BEARING_BUCKET_COUNT; bucket++) {
        const row = cells[bucket]
        for (let bin = firstBin; bin <= lastBin; bin++) {
          const count = row.get(bin) ?? 0
          if (!count) continue
          const x = left + ((bin * BEARING_BIN_US - cutoffUs) / timingWindowUs) * plotW
          const nextX = left + (((bin + 1) * BEARING_BIN_US - cutoffUs) / timingWindowUs) * plotW
          const xClipped = Math.max(left, x)
          const wClipped = Math.max(0, Math.min(w, nextX) - xClipped)
          if (wClipped <= 0) continue
          const y = top + plotH - (bucket + 1) * cellH
          const intensity = count / maxCount
          const alpha = 0.14 + intensity * 0.86
          const lightness = 22 + intensity * 44
          ctx.fillStyle = `hsla(194, 100%, ${lightness}%, ${alpha})`
          ctx.fillRect(xClipped, y + 1, wClipped, Math.max(1, cellH - 2))
        }
      }

      ctx.fillStyle = '#8b949e'
      ctx.font = '10px monospace'
      ctx.textAlign = 'right'
      ctx.textBaseline = 'middle'
      for (const [label, fraction] of [['360', 0], ['270', 0.25], ['180', 0.5], ['90', 0.75], ['0', 1]]) {
        ctx.fillText(label, left - 6, top + plotH * fraction)
      }
      ctx.textBaseline = 'alphabetic'
      ctx.textAlign = 'left'
      ctx.fillText('bearing deg', left, h - 8)
      ctx.textAlign = 'right'
      ctx.fillText(`${attributedCount} attributed msgs`, w - 8, h - 8)
    }

    rafRef.current = requestAnimationFrame(draw)
    return () => { if (rafRef.current) cancelAnimationFrame(rafRef.current) }
  }, [timingWindowUs])

  const hasBearingEvents = (timingView?.events ?? []).some(ev => Number.isFinite(ev.bearing_deg))

  return (
    <Panel title="Bearing-Time Sweep Heatmap">
      <p style={{ fontSize: '0.72rem', color: '#484f58', margin: '0 0 0.4rem' }}>
        Recent activity by receiver-relative azimuth over the shared timing window. Only events with inline bearing attribution are plotted; unattributed traffic remains visible in the other timing panels.
      </p>
      {!hasBearingEvents
        ? <p style={{ fontSize: '0.8rem', color: '#484f58' }}>Waiting for bearing-attributed timing events…</p>
        : <canvas ref={canvasRef} style={{ width: '100%', height: 220, display: 'block', borderRadius: 4 }} />
      }
    </Panel>
  )
}

function RawBearingRaster({ timingView, timingWindowUs, colourMode, onColourModeChange, phosphor, onPhosphorChange }) {
  const canvasRef = useRef(null)
  const rafRef = useRef(null)
  const nowUsRef = useRef(0)
  const nowUsWallRef = useRef(performance.now())
  const timingViewRef = useRef(timingView)
  timingViewRef.current = timingView

  useEffect(() => {
    advanceMonotonicNowUs(nowUsRef, nowUsWallRef, Number(timingView?.nowUs ?? nowUsRef.current))
  }, [timingView?.nowUs])

  useEffect(() => {
    const draw = () => {
      rafRef.current = requestAnimationFrame(draw)
      const canvas = canvasRef.current
      const tv = timingViewRef.current
      if (!canvas || !(tv?.events?.length)) return

      const w = canvas.offsetWidth || 600
      const h = RAW_BEARING_PLOT_H + 30
      canvas.width = w
      canvas.height = h
      const ctx = canvas.getContext('2d')
      ctx.fillStyle = '#0b0c10'
      ctx.fillRect(0, 0, w, h)

      const left = 42
      const top = 10
      const plotW = w - left - 8
      const plotH = RAW_BEARING_PLOT_H
      const renderNowUs = getMonotonicRenderNowUs(nowUsRef, nowUsWallRef, RENDER_HOLDBACK_US)
      const cutoffUs = renderNowUs - timingWindowUs
      let plottedCount = 0

      ctx.strokeStyle = '#21262d'
      ctx.lineWidth = 1
      for (const deg of [360, 315, 270, 225, 180, 135, 90, 45, 0]) {
        const y = top + ((360 - deg) / 360) * plotH
        ctx.beginPath()
        ctx.moveTo(left, y)
        ctx.lineTo(left + plotW, y)
        ctx.stroke()
      }

      for (const ev of tv.events) {
        if (ev.arrival_us <= cutoffUs || ev.arrival_us > renderNowUs) continue
        if (!Number.isFinite(ev.bearing_deg)) continue
        const ageRatio = (renderNowUs - ev.arrival_us) / Math.max(1, timingWindowUs)
        const x = left + ((ev.arrival_us - cutoffUs) / timingWindowUs) * plotW
        const y = top + ((360 - ev.bearing_deg) / 360) * plotH
        if (x < left || x > left + plotW || y < top || y > top + plotH) continue
        const colour = rawBearingEventColour(ev, colourMode)
        const alpha = phosphor
          ? Math.max(0.05, 0.95 * (1 - ageRatio))
          : 0.85
        ctx.fillStyle = `${colour}${Math.round(alpha * 255).toString(16).padStart(2, '0')}`
        const markW = ev.msg_len >= 14 ? 2 : 1
        ctx.fillRect(Math.round(x), Math.round(y), markW, 1)
        if (phosphor) {
          ctx.fillStyle = `${colour}${Math.round(alpha * 90).toString(16).padStart(2, '0')}`
          ctx.fillRect(Math.round(x), Math.max(top, Math.round(y) - 1), 1, 3)
        }
        plottedCount += 1
      }

      ctx.fillStyle = '#8b949e'
      ctx.font = '10px monospace'
      ctx.textAlign = 'right'
      ctx.textBaseline = 'middle'
      for (const deg of [360, 315, 270, 225, 180, 135, 90, 45, 0]) {
        const y = top + ((360 - deg) / 360) * plotH
        ctx.fillText(`${deg}`, left - 6, y)
      }
      ctx.textBaseline = 'alphabetic'
      ctx.textAlign = 'left'
      ctx.fillText('0.5° / px exact-bearing raster', left, h - 8)
      ctx.textAlign = 'right'
      ctx.fillText(`${plottedCount} plotted msgs`, w - 8, h - 8)
    }

    rafRef.current = requestAnimationFrame(draw)
    return () => { if (rafRef.current) cancelAnimationFrame(rafRef.current) }
  }, [timingWindowUs, colourMode, phosphor])

  const hasBearingEvents = (timingView?.events ?? []).some(ev => Number.isFinite(ev.bearing_deg))

  return (
    <Panel
      title="Raw Bearing Raster"
      controls={
        <>
          <select className={styles.select} value={colourMode} onChange={e => onColourModeChange(e.target.value)}>
            {Object.entries(RAW_BEARING_COLOUR_MODES).map(([value, label]) => (
              <option key={value} value={value}>{label}</option>
            ))}
          </select>
          <label style={{ display: 'inline-flex', alignItems: 'center', gap: '0.35rem', fontSize: '0.75rem', color: '#8b949e' }}>
            <input type="checkbox" checked={phosphor} onChange={e => onPhosphorChange(e.target.checked)} />
            Phosphor
          </label>
        </>
      }
    >
      <p style={{ fontSize: '0.72rem', color: '#484f58', margin: '0 0 0.4rem' }}>
        Exact per-message bearing marks on a tall raster. With phosphor enabled, older points fade as they scroll left so repeated activity at the same azimuth builds brighter streaks instead of flat speckle.
      </p>
      {!hasBearingEvents
        ? <p style={{ fontSize: '0.8rem', color: '#484f58' }}>Waiting for bearing-attributed timing events…</p>
        : <canvas ref={canvasRef} style={{ width: '100%', height: RAW_BEARING_PLOT_H + 30, display: 'block', borderRadius: 4 }} />
      }
    </Panel>
  )
}

function EventScatter({ timingView, timingWindowUs, gaps = false, controls }) {
  const canvasRef = useRef(null)
  const nowUsRef = useRef(0)
  const wallRef = useRef(performance.now())
  const viewRef = useRef(timingView)
  viewRef.current = timingView
  const { paused, nowUs } = timingView

  useEffect(() => {
    advanceMonotonicNowUs(nowUsRef, wallRef, nowUs)
  }, [nowUs])

  useEffect(() => {
    let frame
    const draw = () => {
      if (!paused) frame = requestAnimationFrame(draw)
      const canvas = canvasRef.current
      if (!canvas) return
      const view = viewRef.current
      const end = paused ? view.nowUs : getMonotonicRenderNowUs(nowUsRef, wallRef, RENDER_HOLDBACK_US)
      const start = end - timingWindowUs
      const width = canvas.clientWidth
      if (canvas.width !== width) canvas.width = width
      const ctx = canvas.getContext('2d')
      const left = 58
      const plotW = width - left - 8
      const plotH = canvas.height - 40
      const bottom = plotH + 12
      ctx.fillStyle = '#0b0c10'
      ctx.fillRect(0, 0, width, canvas.height)
      ctx.font = '10px monospace'
      ctx.textAlign = 'right'
      const labels = gaps
        ? ['≤1 µs', '10 µs', '100 µs', '1 ms', '10 ms', '100 ms', '≥1 s']
        : ['≤−48', '−36', '−24', '−12', '0']
      labels.forEach((label, i) => {
        const y = bottom - i * plotH / (labels.length - 1)
        ctx.fillStyle = '#243041'
        ctx.fillRect(left, y, plotW, 1)
        ctx.fillStyle = '#9daaba'
        ctx.fillText(label, left - 6, y + 3)
      })
      const seconds = timingWindowUs / 1e6
      for (let i = 0; i <= seconds; i += seconds > 5 ? 2 : 1) {
        const x = left + plotW * (1 - i / seconds)
        ctx.fillStyle = '#21262d'
        ctx.fillRect(x, 12, 1, plotH)
        ctx.fillStyle = '#9daaba'
        ctx.fillText(i ? `−${i}s` : '0s', x, bottom + 18)
      }
      for (let i = 0; i < view.events.length; i++) {
        const event = view.events[i]
        if (event.arrival_us < start || event.arrival_us > end) continue
        const height = scatterHeight(view.events, i, gaps)
        if (height == null) continue
        ctx.fillStyle = SOURCE_COLOURS[event.source_class] ?? SOURCE_COLOURS[0]
        ctx.fillRect(left + (event.arrival_us - start) * plotW / timingWindowUs - 1, bottom - height * plotH - 1, 2, 2)
      }
    }
    const resize = new ResizeObserver(() => { if (paused) draw() })
    resize.observe(canvasRef.current)
    frame = requestAnimationFrame(draw)
    return () => {
      cancelAnimationFrame(frame)
      resize.disconnect()
    }
  }, [paused, timingWindowUs, gaps])

  return (
    <Panel title={gaps ? 'Message Intervals' : 'Received Signal Strength'} controls={controls}>
      <p className={styles.iidNote}>
        {gaps ? 'Time since the previous matching message, on a logarithmic scale. Higher points follow longer gaps.'
          : 'One point per message with a signal reading, in dBFS. Stronger signals appear higher.'}
      </p>
      <div className={styles.sourceKey}>
        {SOURCE_ORDER.map(id => <span key={id} style={{ color: SOURCE_COLOURS[id] }}>{SOURCE_LABELS[id]}</span>)}
      </div>
      <canvas ref={canvasRef} height={210} style={{ width: '100%', display: 'block', borderRadius: 4 }} />
      {timingView.events.length < (gaps ? 2 : 1) && <p className={styles.iidNote}>Waiting for matching messages…</p>}
    </Panel>
  )
}

function SignalFloorShimmer({ timingView, timingWindowUs, controls }) {
  const canvasRef = useRef(null)
  const rafRef = useRef(null)
  const nowUsRef = useRef(0)
  const nowUsWallRef = useRef(performance.now())
  const timingViewRef = useRef(timingView)
  timingViewRef.current = timingView

  useEffect(() => {
    advanceMonotonicNowUs(nowUsRef, nowUsWallRef, Number(timingView?.nowUs ?? nowUsRef.current))
  }, [timingView?.nowUs])

  useEffect(() => {
    const draw = () => {
      if (!timingView.paused) rafRef.current = requestAnimationFrame(draw)
      const canvas = canvasRef.current
      const tv = timingViewRef.current
      if (!canvas || !(tv?.events?.length)) return

      const w = canvas.offsetWidth || 600
      const h = 190
      canvas.width = w
      canvas.height = h
      const ctx = canvas.getContext('2d')
      ctx.fillStyle = '#0b0c10'
      ctx.fillRect(0, 0, w, h)

      const left = 44
      const top = 10
      const plotW = w - left - 8
      const plotH = h - top - 22
      const renderNowUs = tv.paused ? tv.nowUs : getMonotonicRenderNowUs(nowUsRef, nowUsWallRef, RENDER_HOLDBACK_US)
      const cutoffUs = renderNowUs - timingWindowUs
      const firstBin = Math.floor(cutoffUs / SIGNAL_BIN_US)
      const lastBin = Math.floor(renderNowUs / SIGNAL_BIN_US)
      const bucketRows = Array.from({ length: SIGNAL_BUCKET_COUNT }, () => new Map())

      for (const ev of tv.events) {
        if (ev.arrival_us <= cutoffUs || ev.arrival_us > renderNowUs) continue
        if (!Number.isFinite(ev.signal_dbfs)) continue
        const bin = Math.floor(ev.arrival_us / SIGNAL_BIN_US)
        const bucket = signalBucketIndex(ev.signal_dbfs, SIGNAL_BUCKET_COUNT)
        const row = bucketRows[bucket]
        row.set(bin, (row.get(bin) ?? 0) + 1)
      }

      let maxCount = 0
      for (const row of bucketRows) {
        for (const count of row.values()) maxCount = Math.max(maxCount, count)
      }
      maxCount = Math.max(1, maxCount)

      ctx.strokeStyle = '#21262d'
      ctx.lineWidth = 1
      for (let i = 0; i <= SIGNAL_BUCKET_COUNT; i++) {
        const y = top + (plotH * i) / SIGNAL_BUCKET_COUNT
        ctx.beginPath()
        ctx.moveTo(left, y)
        ctx.lineTo(left + plotW, y)
        ctx.stroke()
      }

      const cellH = plotH / SIGNAL_BUCKET_COUNT
      for (let bucket = 0; bucket < SIGNAL_BUCKET_COUNT; bucket++) {
        const row = bucketRows[bucket]
        for (let bin = firstBin; bin <= lastBin; bin++) {
          const count = row.get(bin) ?? 0
          if (!count) continue
          const x = left + ((bin * SIGNAL_BIN_US - cutoffUs) / timingWindowUs) * plotW
          const nextX = left + (((bin + 1) * SIGNAL_BIN_US - cutoffUs) / timingWindowUs) * plotW
          const xClipped = Math.max(left, x)
          const wClipped = Math.max(0, Math.min(w, nextX) - xClipped)
          if (wClipped <= 0) continue
          const alpha = 0.12 + (count / maxCount) * 0.88
          const hue = 210 - (bucket / Math.max(1, SIGNAL_BUCKET_COUNT - 1)) * 165
          const y = top + bucket * cellH
          ctx.fillStyle = `hsla(${hue}, 90%, 58%, ${alpha})`
          ctx.fillRect(xClipped, y + 1, wClipped, Math.max(1, cellH - 2))
        }
      }

      ctx.fillStyle = '#8b949e'
      ctx.font = '10px monospace'
      ctx.textAlign = 'right'
      ctx.fillText('0', left - 6, top + 8)
      ctx.fillText('-48', left - 6, top + plotH)
      ctx.textAlign = 'left'
      ctx.fillText('signal dBFS', left, h - 6)
      ctx.textAlign = 'right'
      ctx.fillText(`${Math.round(timingWindowUs / 1_000_000)} s window`, w - 8, h - 6)
    }

    rafRef.current = requestAnimationFrame(draw)
    return () => { if (rafRef.current) cancelAnimationFrame(rafRef.current) }
  }, [timingWindowUs, timingView.paused])

  return (
    <Panel title="Received Signal Strength" controls={controls}>
      <p style={{ fontSize: '0.72rem', color: '#8b949e', margin: '0 0 0.4rem' }}>
        Brighter cells show more decoded messages at that signal level in 100 ms. This does not measure the noise floor.
      </p>
      {!timingView?.events?.length
        ? <p style={{ fontSize: '0.8rem', color: '#8b949e' }}>Waiting for signal samples…</p>
        : <canvas ref={canvasRef} style={{ width: '100%', height: 190, display: 'block', borderRadius: 4 }} />
      }
    </Panel>
  )
}

function SourceMixPulseMonitor({ timingView, timingWindowUs }) {
  const canvasRef = useRef(null)
  const rafRef = useRef(null)
  const nowUsRef = useRef(0)
  const nowUsWallRef = useRef(performance.now())
  const timingViewRef = useRef(timingView)
  timingViewRef.current = timingView

  useEffect(() => {
    advanceMonotonicNowUs(nowUsRef, nowUsWallRef, Number(timingView?.nowUs ?? nowUsRef.current))
  }, [timingView?.nowUs])

  useEffect(() => {
    const draw = () => {
      if (!timingView.paused) rafRef.current = requestAnimationFrame(draw)
      const canvas = canvasRef.current
      const tv = timingViewRef.current
      if (!canvas || !(tv?.events?.length)) return

      const w = canvas.offsetWidth || 600
      const h = 190
      canvas.width = w
      canvas.height = h
      const ctx = canvas.getContext('2d')
      ctx.fillStyle = '#0b0c10'
      ctx.fillRect(0, 0, w, h)

      const left = 34
      const top = 10
      const plotW = w - left - 8
      const plotH = h - top - 34
      const renderNowUs = tv.paused ? tv.nowUs : getMonotonicRenderNowUs(nowUsRef, nowUsWallRef, RENDER_HOLDBACK_US)
      const cutoffUs = renderNowUs - timingWindowUs
      const firstBin = Math.floor(cutoffUs / SOURCE_BIN_US)
      const lastBin = Math.floor(renderNowUs / SOURCE_BIN_US)
      const byBin = new Map()
      let peakTotal = 0

      for (const ev of tv.events) {
        if (ev.arrival_us <= cutoffUs || ev.arrival_us > renderNowUs) continue
        const bin = Math.floor(ev.arrival_us / SOURCE_BIN_US)
        const sourceClass = SOURCE_LABELS[ev.source_class] ? ev.source_class : 0
        let counts = byBin.get(bin)
        if (!counts) {
          counts = new Map()
          byBin.set(bin, counts)
        }
        counts.set(sourceClass, (counts.get(sourceClass) ?? 0) + 1)
      }

      for (const counts of byBin.values()) {
        let total = 0
        for (const count of counts.values()) total += count
        peakTotal = Math.max(peakTotal, total)
      }
      peakTotal = Math.max(1, peakTotal)

      ctx.strokeStyle = '#21262d'
      ctx.lineWidth = 1
      for (let i = 0; i <= 4; i++) {
        const y = top + (plotH * i) / 4
        ctx.beginPath()
        ctx.moveTo(left, y)
        ctx.lineTo(left + plotW, y)
        ctx.stroke()
      }

      for (let bin = firstBin; bin <= lastBin; bin++) {
        const counts = byBin.get(bin)
        if (!counts) continue
        const total = SOURCE_ORDER.reduce((sum, sourceClass) => sum + (counts.get(sourceClass) ?? 0), 0)
        if (!total) continue
        const x = left + ((bin * SOURCE_BIN_US - cutoffUs) / timingWindowUs) * plotW
        const nextX = left + (((bin + 1) * SOURCE_BIN_US - cutoffUs) / timingWindowUs) * plotW
        const xClipped = Math.max(left, x)
        const wClipped = Math.max(0, Math.min(w, nextX) - xClipped)
        if (wClipped <= 0) continue
        let y = top + plotH
        const totalH = (total / peakTotal) * plotH
        for (const sourceClass of SOURCE_ORDER) {
          const count = counts.get(sourceClass) ?? 0
          if (!count) continue
          const segH = totalH * (count / total)
          y -= segH
          ctx.fillStyle = SOURCE_COLOURS[sourceClass]
          ctx.fillRect(xClipped, y, wClipped, Math.max(1, segH))
        }
      }

      ctx.fillStyle = '#8b949e'
      ctx.font = '10px monospace'
      ctx.textAlign = 'right'
      ctx.fillText(`${peakTotal}`, left - 4, top + 8)
      ctx.fillText('0', left - 4, top + plotH)
      ctx.textAlign = 'left'
      ctx.fillText('100 ms bins', left, h - 6)
      ctx.textAlign = 'right'
      ctx.fillText(`${Math.round(timingWindowUs / 1_000_000)} s window`, w - 8, h - 6)
    }

    rafRef.current = requestAnimationFrame(draw)
    return () => { if (rafRef.current) cancelAnimationFrame(rafRef.current) }
  }, [timingWindowUs, timingView.paused])

  return (
    <Panel title="Messages by Source">
      <p style={{ fontSize: '0.72rem', color: '#8b949e', margin: '0 0 0.35rem' }}>
        Each stack counts accepted messages in 100 ms, coloured by source.
      </p>
      <div style={{ display: 'flex', flexWrap: 'wrap', gap: '0.65rem', marginBottom: '0.45rem', fontSize: '0.68rem', color: '#6e7681' }}>
        {SOURCE_ORDER.map(sourceClass => (
          <span key={sourceClass} style={{ display: 'inline-flex', alignItems: 'center', gap: '0.3rem' }}>
            <span style={{ width: 8, height: 8, borderRadius: 999, background: SOURCE_COLOURS[sourceClass], display: 'inline-block' }} />
            {SOURCE_LABELS[sourceClass]}
          </span>
        ))}
      </div>
      {!timingView?.events?.length
        ? <p style={{ fontSize: '0.8rem', color: '#8b949e' }}>Waiting for source activity…</p>
        : <canvas ref={canvasRef} style={{ width: '100%', height: 190, display: 'block', borderRadius: 4 }} />
      }
    </Panel>
  )
}

function AirspaceMicroTimeline({ timingView, timingWindowUs, onSelectIcao, pinnedIcao, onPin }) {
  const rowIds = useRef([])
  const canvasRef = useRef(null)
  const rafRef = useRef(null)
  const nowUsRef = useRef(0)
  const nowUsWallRef = useRef(performance.now())
  const timingViewRef = useRef(timingView)
  const rankingStateRef = useRef({ rows: [], graceByIcao: {}, lastRefreshUs: 0 })
  const [canvasH, setCanvasH] = useState(MICRO_TIMELINE_LANE_H * 4 + 22)
  const canvasHRef = useRef(MICRO_TIMELINE_LANE_H * 4 + 22)
  timingViewRef.current = timingView

  useEffect(() => {
    advanceMonotonicNowUs(nowUsRef, nowUsWallRef, Number(timingView?.nowUs ?? nowUsRef.current))
  }, [timingView?.nowUs])

  useEffect(() => {
    rankingStateRef.current = { rows: [], graceByIcao: {}, lastRefreshUs: 0 }
  }, [timingWindowUs, timingView.paused])

  useEffect(() => {
    const draw = () => {
      if (!timingView.paused) rafRef.current = requestAnimationFrame(draw)
      const canvas = canvasRef.current
      const tv = timingViewRef.current
      if (!canvas) return

      const w = canvas.offsetWidth || 600
      const renderNowUs = tv.paused ? tv.nowUs : getMonotonicRenderNowUs(nowUsRef, nowUsWallRef, RENDER_HOLDBACK_US)
      const { rows, state, meta } = buildAirspaceMicroTimelineRows({
        events: tv?.events ?? [],
        renderNowUs,
        visibleWindowUs: timingWindowUs,
        previousState: rankingStateRef.current,
        pinnedIcao,
        rankingWindowUs: getMicroTimelineRankingWindowUs(timingWindowUs),
        rowLimit: MICRO_TIMELINE_ROW_LIMIT,
        refreshUs: MICRO_TIMELINE_REFRESH_US,
      })
      rankingStateRef.current = state
      rowIds.current = rows.map(row => row.icao)

      const rowCount = Math.max(1, rows.length)
      const h = rowCount * MICRO_TIMELINE_LANE_H + 22
      if (h !== canvasHRef.current) {
        canvasHRef.current = h
        setCanvasH(h)
      }
      canvas.width = w
      canvas.height = h
      const ctx = canvas.getContext('2d')
      ctx.fillStyle = '#0b0c10'
      ctx.fillRect(0, 0, w, h)

      if (!rows.length) return

      const cutoffUs = Math.max(0, renderNowUs - timingWindowUs)
      const plotX = MICRO_TIMELINE_LABEL_W
      const plotW = Math.max(60, w - plotX - MICRO_TIMELINE_COUNT_W)

      rows.forEach((row, index) => {
        const y0 = index * MICRO_TIMELINE_LANE_H
        const laneMidY = y0 + MICRO_TIMELINE_LANE_H / 2
        const rowColour = SOURCE_COLOURS[row.dominantSourceClass] ?? SOURCE_COLOURS[0]
        ctx.fillStyle = row.icao === pinnedIcao ? '#183650' : index % 2 === 0 ? '#0f1117' : '#0b0c10'
        ctx.fillRect(0, y0, w, MICRO_TIMELINE_LANE_H)
        ctx.fillStyle = '#11151b'
        ctx.fillRect(plotX, y0 + 2, plotW, MICRO_TIMELINE_LANE_H - 4)
        ctx.fillStyle = rowColour
        ctx.font = '11px monospace'
        ctx.textAlign = 'right'
        ctx.textBaseline = 'middle'
        ctx.fillText(row.icao, plotX - 8, laneMidY)
        ctx.fillStyle = '#6e7681'
        ctx.fillText(`${row.visibleCount}`, w - 6, laneMidY)

        for (const ev of row.events) {
          const x = plotX + ((ev.arrival_us - cutoffUs) / timingWindowUs) * plotW
          if (x < plotX || x > plotX + plotW) continue
          const tickW = ev.msg_len >= 14 ? 2.6 : 1.4
          const sourceClass = SOURCE_LABELS[ev.source_class] ? ev.source_class : row.dominantSourceClass
          ctx.fillStyle = SOURCE_COLOURS[sourceClass] ?? rowColour
          ctx.fillRect(x, y0 + 3, tickW, MICRO_TIMELINE_LANE_H - 6)
        }
      })

      ctx.strokeStyle = '#21262d'
      ctx.lineWidth = 1
      ctx.beginPath()
      ctx.moveTo(plotX, h - 20.5)
      ctx.lineTo(plotX + plotW, h - 20.5)
      ctx.stroke()

      ctx.fillStyle = '#8b949e'
      ctx.font = '10px monospace'
      ctx.textAlign = 'left'
      ctx.textBaseline = 'alphabetic'
      ctx.fillText(`${Math.round(timingWindowUs / 1_000_000)} s visible`, plotX, h - 6)
      ctx.textAlign = 'right'
      ctx.fillText(
        `${Math.round(meta.rankingWindowUs / 1_000_000)} s rank / ${MICRO_TIMELINE_ROW_LIMIT} rows / ${Math.round(MICRO_TIMELINE_REFRESH_US / 1_000_000)} s refresh`,
        w - 6,
        h - 6,
      )
    }

    rafRef.current = requestAnimationFrame(draw)
    return () => { if (rafRef.current) cancelAnimationFrame(rafRef.current) }
  }, [timingWindowUs, timingView.paused, pinnedIcao])

  const hasIdentityEvents = (timingView?.events ?? []).some(ev => ev.icao)

  return (
    <Panel title="Messages by Aircraft" controls={pinnedIcao && <>
      <button className={styles.btn} onClick={() => onSelectIcao(pinnedIcao)}>Open {pinnedIcao}</button>
      <button className={styles.btn} onClick={() => onPin(null)}>Unpin</button>
    </>}>
      <p style={{ fontSize: '0.72rem', color: '#8b949e', margin: '0 0 0.4rem' }}>
        Select a row to pin it at the top. Each tick marks a message. Counts cover the visible window.
      </p>
      <div style={{ display: 'flex', flexWrap: 'wrap', gap: '0.65rem', marginBottom: '0.45rem', fontSize: '0.68rem', color: '#6e7681' }}>
        {SOURCE_ORDER.map(sourceClass => (
          <span key={sourceClass} style={{ display: 'inline-flex', alignItems: 'center', gap: '0.3rem' }}>
            <span style={{ width: 8, height: 8, borderRadius: 999, background: SOURCE_COLOURS[sourceClass], display: 'inline-block' }} />
            {SOURCE_LABELS[sourceClass]}
          </span>
        ))}
      </div>
      {!hasIdentityEvents && !pinnedIcao
        ? <p style={{ fontSize: '0.8rem', color: '#8b949e' }}>Waiting for aircraft-identified timing events…</p>
        : <canvas ref={canvasRef} aria-label="Aircraft message lanes"
            style={{ width: '100%', height: canvasH, display: 'block', borderRadius: 4, cursor: 'pointer' }}
            onClick={e => {
              const rect = e.currentTarget.getBoundingClientRect()
              const y = (e.clientY - rect.top) * e.currentTarget.height / rect.height
              const id = rowIds.current[Math.floor(y / MICRO_TIMELINE_LANE_H)]
              if (id) onPin(id === pinnedIcao ? null : id)
            }} />
      }
    </Panel>
  )
}


function BurstRateStripChart({ timingView, burstBinMs, onBurstBinMsChange, timingWindowUs }) {
  const canvasRef = useRef(null)
  const rafRef = useRef(null)
  const nowUsRef = useRef(0)
  const nowUsWallRef = useRef(performance.now())
  const timingViewRef = useRef(timingView)
  timingViewRef.current = timingView

  useEffect(() => {
    advanceMonotonicNowUs(nowUsRef, nowUsWallRef, Number(timingView?.nowUs ?? nowUsRef.current))
  }, [timingView?.nowUs])

  useEffect(() => {
    const draw = () => {
      if (!timingView.paused) rafRef.current = requestAnimationFrame(draw)
      const canvas = canvasRef.current
      const tv = timingViewRef.current
      if (!canvas || !(tv?.events?.length)) return

      const w = canvas.offsetWidth || 600
      const h = 180
      canvas.width = w
      canvas.height = h
      const ctx = canvas.getContext('2d')
      ctx.fillStyle = '#0b0c10'
      ctx.fillRect(0, 0, w, h)

      const left = 34
      const top = 10
      const plotW = w - left - 8
      const plotH = h - top - 22
      const binUs = burstBinMs * 1000
      const renderNowUs = tv.paused ? tv.nowUs : getMonotonicRenderNowUs(nowUsRef, nowUsWallRef, RENDER_HOLDBACK_US)
      const cutoffUs = renderNowUs - timingWindowUs

      // Bin events on absolute time grid — bin boundaries never move, events never jump
      const counts = new Map()
      for (const ev of tv.events) {
        if (ev.arrival_us <= cutoffUs || ev.arrival_us > renderNowUs) continue
        const b = Math.floor(ev.arrival_us / binUs)
        counts.set(b, (counts.get(b) ?? 0) + 1)
      }
      const maxCount = Math.max(1, ...counts.values())

      ctx.strokeStyle = '#21262d'
      ctx.lineWidth = 1
      for (let i = 0; i <= 4; i++) {
        const y = top + (plotH * i) / 4
        ctx.beginPath()
        ctx.moveTo(left, y)
        ctx.lineTo(left + plotW, y)
        ctx.stroke()
      }

      // Each bin at its absolute time position — slides smoothly as cutoffUs advances
      const firstBin = Math.floor(cutoffUs / binUs)
      const lastBin = Math.floor(renderNowUs / binUs)
      ctx.strokeStyle = '#58a6ff'
      ctx.lineWidth = 1.5
      ctx.beginPath()
      let first = true
      for (let b = firstBin; b <= lastBin; b++) {
        const binMidUs = (b + 0.5) * binUs
        const x = left + ((binMidUs - cutoffUs) / timingWindowUs) * plotW
        const y = top + plotH - ((counts.get(b) ?? 0) / maxCount) * plotH
        if (first) { ctx.moveTo(x, y); first = false } else ctx.lineTo(x, y)
      }
      ctx.stroke()

      ctx.fillStyle = '#8b949e'
      ctx.font = '10px monospace'
      ctx.textAlign = 'right'
      ctx.fillText(`${maxCount}`, left - 4, top + 8)
      ctx.fillText('0', left - 4, top + plotH)

      const windowS = Math.round(timingWindowUs / 1_000_000)
      ctx.textAlign = 'left'
      ctx.fillText(`${windowS} s window`, left, h - 6)
      ctx.textAlign = 'right'
      ctx.fillText(`${burstBinMs} ms bins`, w - 8, h - 6)
    }

    rafRef.current = requestAnimationFrame(draw)
    return () => { if (rafRef.current) cancelAnimationFrame(rafRef.current) }
  }, [burstBinMs, timingWindowUs, timingView.paused])

  return (
    <Panel
      title="Message Bursts"
      controls={
          <select className={styles.select} value={burstBinMs} onChange={e => onBurstBinMsChange(Number(e.target.value))}>
            <option value={10}>10 ms</option>
            <option value={20}>20 ms</option>
            <option value={50}>50 ms</option>
          </select>
      }
    >
      <p style={{ fontSize: '0.72rem', color: '#8b949e', margin: '0 0 0.4rem' }}>
        Messages per bin. Short bins expose brief bursts and gaps.
      </p>
      {!timingView?.events?.length
        ? <p style={{ fontSize: '0.8rem', color: '#8b949e' }}>Waiting for messages…</p>
        : <canvas ref={canvasRef} style={{ width: '100%', height: 180, display: 'block', borderRadius: 4 }} />
      }
    </Panel>
  )
}

function DFCadenceLanes({ timingView, cadenceBinMs, onCadenceBinMsChange, timingWindowUs, controls }) {
  const canvasRef = useRef(null)
  const rafRef = useRef(null)
  const nowUsRef = useRef(0)
  const nowUsWallRef = useRef(performance.now())
  const timingViewRef = useRef(timingView)
  timingViewRef.current = timingView
  const peakMaxRef = useRef({})
  const [canvasH, setCanvasH] = useState(22 * CADENCE_ORDER.length)
  const canvasHRef = useRef(22 * CADENCE_ORDER.length)

  useEffect(() => {
    advanceMonotonicNowUs(nowUsRef, nowUsWallRef, Number(timingView?.nowUs ?? nowUsRef.current))
  }, [timingView?.nowUs])

  useEffect(() => {
    peakMaxRef.current = {}
  }, [cadenceBinMs, timingWindowUs, timingView.paused])

  useEffect(() => {
    const laneH = 22
    const labelW = 92

    const draw = () => {
      if (!timingView.paused) rafRef.current = requestAnimationFrame(draw)
      const canvas = canvasRef.current
      const tv = timingViewRef.current
      if (!canvas || !(tv?.events?.length)) return

      const w = canvas.offsetWidth || 600
      const binUs = cadenceBinMs * 1000
      const renderNowUs = tv.paused ? tv.nowUs : getMonotonicRenderNowUs(nowUsRef, nowUsWallRef, RENDER_HOLDBACK_US)
      const cutoffUs = renderNowUs - timingWindowUs

      // Bin events on absolute time grid — boundaries fixed, no shimmer
      const families = Object.fromEntries(CADENCE_ORDER.map(name => [name, new Map()]))
      for (const ev of tv.events) {
        if (ev.arrival_us <= cutoffUs || ev.arrival_us > renderNowUs) continue
        const b = Math.floor(ev.arrival_us / binUs)
        const name = ev.df === 17 ? 'ADS-B'
          : ev.df === 18 ? 'TIS-B'
          : ev.df === 11 ? 'All-Call'
          : ev.df === 20 || ev.df === 21 ? 'Comm-B'
          : ev.df === 4 || ev.df === 5 ? 'Surveillance'
          : ev.df === 0 || ev.df === 16 ? 'ACAS'
          : 'Other'
        const m = families[name]
        m.set(b, (m.get(b) ?? 0) + 1)
      }

      const firstBin = Math.floor(cutoffUs / binUs)
      const lastBin = Math.floor(renderNowUs / binUs)

      const activeFamilies = CADENCE_ORDER.filter(name => families[name].size > 0)
      if (activeFamilies.length === 0) return

      // Update rolling peak (rises instantly, decays slowly over ~60 s)
      const peaks = peakMaxRef.current
      for (const name of activeFamilies) {
        const m = families[name]
        let frameMax = 0
        for (const v of m.values()) if (v > frameMax) frameMax = v
        peaks[name] = Math.max(frameMax, (peaks[name] ?? 0) * 0.9997)
      }

      const h = laneH * activeFamilies.length
      if (h !== canvasHRef.current) {
        canvasHRef.current = h
        setCanvasH(h)
      }
      canvas.width = w
      canvas.height = h
      const ctx = canvas.getContext('2d')
      ctx.fillStyle = '#0b0c10'
      ctx.fillRect(0, 0, w, h)

      const plotW = w - labelW

      activeFamilies.forEach((name, row) => {
        const bins = families[name]
        const laneMax = Math.max(1, peaks[name] ?? 1)
        const y0 = row * laneH
        ctx.fillStyle = row % 2 === 0 ? '#0f1117' : '#0b0c10'
        ctx.fillRect(0, y0, w, laneH)
        ctx.fillStyle = CADENCE_COLOURS[name] ?? '#8b949e'
        ctx.font = '10px monospace'
        ctx.textAlign = 'right'
        ctx.textBaseline = 'middle'
        ctx.fillText(name, labelW - 6, y0 + laneH / 2)
        // Each bin at its absolute time position — slides smoothly as cutoffUs advances
        const m = families[name]
        for (let b = firstBin; b <= lastBin; b++) {
          const count = m.get(b) ?? 0
          const x = labelW + ((b * binUs - cutoffUs) / timingWindowUs) * plotW
          const nextX = labelW + (((b + 1) * binUs - cutoffUs) / timingWindowUs) * plotW
          const xClipped = Math.max(labelW, x)
          const wClipped = Math.max(0, Math.min(w, nextX) - xClipped)
          if (wClipped <= 0) continue
          const alpha = count <= 0 ? 0 : Math.min(1, count / laneMax)
          ctx.fillStyle = count <= 0 ? '#11151b' : `${CADENCE_COLOURS[name]}${Math.round((0.15 + alpha * 0.75) * 255).toString(16).padStart(2, '0')}`
          ctx.fillRect(xClipped, y0 + 2, wClipped, laneH - 4)
        }
      })
    }

    rafRef.current = requestAnimationFrame(draw)
    return () => { if (rafRef.current) cancelAnimationFrame(rafRef.current) }
  }, [cadenceBinMs, timingWindowUs, timingView.paused])

  return (
    <Panel
      title="Message Timing"
      controls={<>
        {controls}
        <select aria-label="Density bin" className={styles.select} value={cadenceBinMs} onChange={e => onCadenceBinMsChange(Number(e.target.value))}>
          <option value={20}>20 ms</option>
          <option value={50}>50 ms</option>
        </select>
      </>}
    >
      <p style={{ fontSize: '0.72rem', color: '#8b949e', margin: '0 0 0.4rem' }}>
        Brightness tracks activity against each family’s own recent peak. Compare timing across rows, not volume.
      </p>
      {!timingView?.events?.length
        ? <p style={{ fontSize: '0.8rem', color: '#8b949e' }}>Waiting for DF activity…</p>
        : <canvas ref={canvasRef} style={{ width: '100%', height: canvasH, display: 'block', borderRadius: 4 }} />
      }
    </Panel>
  )
}


function useRadarPeriods(epoch) {
  const [model, setModel] = useState(null)
  useEffect(() => {
    if (epoch == null) return
    let stopped = false
    let timer
    let controller
    const refresh = async () => {
      controller = new AbortController()
      const timeout = setTimeout(() => controller.abort(), 5000)
      try {
        const response = await fetch(`${API_BASE}/api/radar/iids?window_s=60`, { signal: controller.signal })
        if (!response.ok) throw new Error('Radar periods unavailable')
        const data = await response.json()
        if (!stopped) setModel({ epoch, periods: rotationPeriods(data.iids) })
      } catch {
        if (!stopped) setModel(null)
      } finally {
        clearTimeout(timeout)
        if (!stopped) timer = setTimeout(refresh, 10000)
      }
    }
    refresh()
    return () => {
      stopped = true
      clearTimeout(timer)
      controller.abort()
    }
  }, [epoch])
  return model?.epoch === epoch ? model?.periods : null
}

function useFoldTracks(enabled, paused) {
  const [tracks, setTracks] = useState([])
  useEffect(() => {
    if (!enabled || (paused && tracks.length)) return
    let stopped = false
    let timer
    let controller
    const load = async () => {
      controller = new AbortController()
      const timeout = setTimeout(() => controller.abort(), 5000)
      try {
        const response = await fetch(`${API_BASE}/api/radar/tracks`, { signal: controller.signal })
        if (!response.ok) throw new Error('Radar tracks unavailable')
        const data = await response.json()
        if (!stopped) setTracks(data.tracks ?? [])
      } catch {
        if (!stopped) setTracks([])
      } finally {
        clearTimeout(timeout)
        if (!stopped && !paused) timer = setTimeout(load, 30000)
      }
    }
    load()
    return () => {
      stopped = true
      clearTimeout(timer)
      controller.abort()
    }
  }, [enabled, paused])
  return tracks
}

function RotationPoints({ replies, packet, iid, periodUs, paused }) {
  const canvasRef = useRef(null)
  const history = useRef(null)
  const clock = useRef(0)
  const wall = useRef(performance.now())
  useEffect(() => {
    const arrivals = packet.lanes.find(lane => lane.iid === iid)?.arrivals_us ?? []
    // Keep the tail until the delayed display clock has finished fading it.
    const retainedS = packet.window_s + RENDER_HOLDBACK_US / 1e6
    history.current = foldArrivals(history.current, arrivals, packet.now_us, retainedS, periodUs,
      replies.events, iid)
    advanceMonotonicNowUs(clock, wall, packet.now_us)
  }, [packet, iid, periodUs, replies])

  useEffect(() => {
    const canvas = canvasRef.current
    const ctx = canvas.getContext('2d')
    let frame
    let last = -Infinity
    const draw = timestamp => {
      if (!paused) frame = requestAnimationFrame(draw)
      if (timestamp - last < 30) return
      last = timestamp
      const w = canvas.clientWidth
      const h = canvas.clientHeight
      const scale = window.devicePixelRatio || 1
      if (canvas.width !== Math.round(w * scale) || canvas.height !== Math.round(h * scale)) {
        canvas.width = Math.round(w * scale)
        canvas.height = Math.round(h * scale)
      }
      ctx.setTransform(scale, 0, 0, scale, 0, 0)
      ctx.globalAlpha = 1
      ctx.fillStyle = '#090e14'
      ctx.fillRect(0, 0, w, h)
      const width = w - 32
      ctx.font = '11px monospace'
      ctx.textAlign = 'center'
      for (let quarter = 0; quarter <= 4; quarter++) {
        const x = 16 + width * quarter / 4
        ctx.fillStyle = '#263444'
        ctx.fillRect(x, 6, 1, h - 30)
        ctx.fillStyle = '#9daaba'
        ctx.fillText(`${quarter * 25}%`, x, h - 7)
      }
      const now = paused ? history.current.nowUs : getMonotonicRenderNowUs(clock, wall, RENDER_HOLDBACK_US)
      for (const [time, point] of history.current.points) {
        const age = now - time
        const opacity = pointOpacity(age, packet.window_s * 1e6)
        if (!opacity) continue
        ctx.globalAlpha = opacity
        const flash = Math.max(0, 1 - age / 300000)
        ctx.fillStyle = flash ? `rgb(${86 + 89 * flash}, ${186 + 69 * flash}, 255)` : '#56baff'
        ctx.beginPath()
        ctx.arc(16 + point.x * width, 10 + point.y * (h - 38), 1.8, 0, Math.PI * 2)
        ctx.fill()
      }
    }
    const resize = new ResizeObserver(() => { if (paused) draw(performance.now() + 32) })
    resize.observe(canvas)
    frame = requestAnimationFrame(draw)
    return () => {
      cancelAnimationFrame(frame)
      resize.disconnect()
    }
  }, [packet.window_s, paused])
  return <canvas ref={canvasRef} aria-label="DF11 arrivals by rotation phase"
    style={{ width: '100%', height: 110, display: 'block', borderRadius: 4 }} />
}

function RotationFold({ replies, iid, packet, rotation, paused, onClose, tracks, trackId, onTrack, hasCodePeriod }) {
  const { periodUs, reference } = rotation
  const next = reference && reference.time + (Math.floor((packet.now_us - reference.time) / periodUs) + 1) * periodUs
  const panel = useRef(null)
  useEffect(() => {
    panel.current.scrollIntoView({ block: 'nearest' })
  }, [iid])
  return (
    <div ref={panel}>
      <Panel title={`${codeName(iid)} · Rotation fold`} controls={<button className={styles.btn} onClick={onClose}>Close</button>}>
        {tracks.length > 0 && <label className={styles.iidNote}>Fold period{' '}
          <select className={styles.select} value={trackId} onChange={event => onTrack(event.target.value)}>
            {hasCodePeriod && <option value="">Code timing</option>}
            {tracks.map(track => (
              <option key={track.id} value={track.id}>
                Radar {radarLabel({ iid, number: track.number })} · {track.period_s.toFixed(4)} s
                {track.fingerprint?.spacing_ms != null ? ` · ${track.fingerprint.spacing_ms.toFixed(2)} ms spacing` : ''}
                {track.timing ? ' · followed' : ''}
              </option>
            ))}
          </select>
        </label>}
        {!periodUs ? <p className={styles.iidNote}>
          {iid === 0 ? 'II-0 mixes spontaneous transmissions and replies.' : 'No radar period available for this code.'}
        </p> : <>
          <p className={styles.iidNote}>
            {(periodUs / 1e6).toFixed(4)} s per turn · {(60e6 / periodUs).toFixed(2)} rpm · {packet.window_s} s fade.
            {' '}All {codeName(iid)} replies appear here. Selecting a period aligns matching sweeps. Replies from one aircraft share a height until a gap exceeds 200 ms.
          </p>
          <RotationPoints replies={replies} key={trackId} iid={iid} packet={packet} periodUs={periodUs} paused={paused} />
          <p className={styles.iidNote} style={{ margin: '0.5rem 0 0' }}>
            {reference
              ? `Amber lane markers estimate repeats for ${reference.icao}. Next +${((next - packet.now_us) / 1e6).toFixed(2)} s from the ${paused ? 'paused' : 'latest'} sample.`
              : 'Waiting for a repeat from the same aircraft to estimate the next pass.'}
          </p>
        </>}
      </Panel>
    </div>
  )
}

export default function TimingPage({ onSelectIcao, receiver }) {
  const [persistence, setPersistence] = useState(30)
  const [burstBinMs, setBurstBinMs] = useState(20)
  const [cadenceBinMs, setCadenceBinMs] = useState(50)
  const [interrogatorWindowS, setInterrogatorWindowS] = useState(10)
  const [timingWindowS, setTimingWindowS] = useState(5)
  const timingWindowUs = timingWindowS * 1_000_000
  const live = useTimingPageStream({ interrogatorWindowS, timingWindowS })
  const livePeriods = useRadarPeriods(live?.timing.epoch)
  const [snapshot, setSnapshot] = useState(null)
  const [excludeZero, setExcludeZero] = useState(false)
  const [highlight, setHighlight] = useState(null)
  const [pinnedIcao, setPinnedIcao] = useState(null)
  const [dfMode, setDfMode] = useState('events')
  const [signalMode, setSignalMode] = useState('points')
  const dfControls = (
    <select aria-label="Message timing view" className={styles.select} value={dfMode} onChange={e => setDfMode(e.target.value)}>
      <option value="events">Events</option>
      <option value="density">Family density</option>
    </select>
  )
  const signalControls = (
    <select aria-label="Signal view" className={styles.select} value={signalMode} onChange={e => setSignalMode(e.target.value)}>
      <option value="points">Points</option>
      <option value="density">Density</option>
    </select>
  )
  const [source, setSource] = useState('')
  const paused = snapshot !== null
  const pageStream = snapshot ?? live
  const timing = pageStream?.timing ?? EMPTY_TIMING_VIEW
  const beamStore = useMemo(() => createBeamStore(), [timing.epoch])
  const timingView = useMemo(() => ({
    ...timing,
    paused,
    events: source === '' ? timing.events : timing.events.filter(event =>
      (SOURCE_LABELS[event.source_class] ? event.source_class : 0) === Number(source)),
  }), [timing, paused, source])
  const interrogators = pageStream?.interrogators ?? null
  const periods = paused ? snapshot.periods : livePeriods
  const [trackChoice, setTrackChoice] = useState('')
  const toggleIid = iid => {
    setTrackChoice('')
    setHighlight(current => current === iid ? null : iid)
  }
  const tracks = useFoldTracks(highlight != null && highlight > 0, paused)
  const choices = useMemo(() => radarChoices(tracks, highlight), [tracks, highlight])
  const chosen = choices.find(track => String(track.id) === trackChoice)
  const codePeriod = periods?.get(highlight)
  const selected = chosen ?? (!codePeriod ? choices[0] : null)
  const periodUs = Math.round((selected?.period_s ?? codePeriod ?? 0) * 1e6)
  const previousReference = useRef(null)
  const rotation = useMemo(() => {
    const prior = previousReference.current
    const preferred = prior && prior.epoch === timing.epoch && prior.iid === highlight ? prior.reference?.icao : null
    const reference = periodUs && interrogators
      ? repeatReference(timing.events, highlight, periodUs, interrogators.now_us, preferred)
      : null
    return { periodUs, reference, iid: highlight, epoch: timing.epoch }
  }, [timing, periodUs, highlight, interrogators])
  useEffect(() => { previousReference.current = rotation }, [rotation])

  return (
    <main className={styles.main}>
      <div className={styles.timingControls}>
        <button className={styles.btn} disabled={!live} onClick={() => setSnapshot(paused ? null : { ...live, periods: livePeriods })}>
          {paused ? 'Resume live' : 'Pause'}
        </button>
        <label>DF11 window{' '}
          <select className={styles.select} disabled={paused} value={interrogatorWindowS} onChange={e => setInterrogatorWindowS(Number(e.target.value))}>
            {[5, 10, 20, 30, 60].map(s => <option key={s} value={s}>{s} s</option>)}
          </select>
        </label>
        <label><input type="checkbox" checked={excludeZero} onChange={e => {
          setExcludeZero(e.target.checked)
          if (highlight === 0) setHighlight(null)
        }} /> Exclude II-0</label>
        <label>Message window{' '}
          <select className={styles.select} disabled={paused} value={timingWindowS} onChange={e => setTimingWindowS(Number(e.target.value))}>
            {[2, 5, 10].map(s => <option key={s} value={s}>{s} s</option>)}
          </select>
        </label>
        <label>Message source{' '}
          <select className={styles.select} value={source} onChange={e => setSource(e.target.value)}>
            <option value="">All sources</option>
            {SOURCE_ORDER.map(id => <option key={id} value={id}>{SOURCE_LABELS[id]}</option>)}
          </select>
        </label>
      </div>
      <Fragment key={timing.epoch}>
        {highlight != null && interrogators && <RotationFold replies={timing.replies} key={highlight} iid={highlight}
          packet={interrogators} rotation={rotation} tracks={choices}
          trackId={String(selected?.id ?? '')} onTrack={setTrackChoice} hasCodePeriod={!!codePeriod}
          paused={paused} onClose={() => setHighlight(null)} />}
        {highlight > 0 && highlight !== 16 && <BurstPlot key={`bursts-${highlight}`} iid={highlight} timing={timing}
          beamStore={beamStore} liveTiming={live.timing} persistence={persistence} onPersistence={setPersistence}
          tracks={choices} selected={selected} paused={paused} />}
        {highlight > 0 && highlight !== 16 && <BeamProfile key={`beam-${highlight}`} store={beamStore}
          iid={highlight} timing={timing} receiver={receiver} tracks={choices}
          selected={selected} codePeriod={codePeriod} paused={paused} />}
        <InterrogatorTimeline
          onHighlight={toggleIid}
          streamData={interrogators}
          managedStream
          windowS={interrogatorWindowS}
          paused={paused}
          excludeZero={excludeZero}
          highlight={highlight}
          rotation={rotation}
        />
        <InterrogatorCodes
          periods={periods}
          streamData={interrogators}
          managedStream
          windowS={interrogatorWindowS}
          excludeZero={excludeZero}
          highlight={highlight}
          onHighlight={toggleIid}
        />
        <Fragment key={source}>
          {dfMode === 'events'
            ? <MessageTimingPlot timingView={timingView} windowUs={timingWindowUs} controls={dfControls} />
            : <DFCadenceLanes
                timingView={timingView}
                cadenceBinMs={cadenceBinMs}
                onCadenceBinMsChange={setCadenceBinMs}
                timingWindowUs={timingWindowUs}
                controls={dfControls}
              />}
          <AirspaceMicroTimeline
            timingView={timingView}
            timingWindowUs={timingWindowUs}
            onSelectIcao={onSelectIcao}
            pinnedIcao={pinnedIcao}
            onPin={setPinnedIcao}
          />
          <div className={styles.row}>
            {signalMode === 'points'
              ? <EventScatter timingView={timingView} timingWindowUs={timingWindowUs} controls={signalControls} />
              : <SignalFloorShimmer timingView={timingView} timingWindowUs={timingWindowUs} controls={signalControls} />}
            <EventScatter timingView={timingView} timingWindowUs={timingWindowUs} gaps />
          </div>
          <div className={styles.row}>
            <BurstRateStripChart
              timingView={timingView}
              burstBinMs={burstBinMs}
              onBurstBinMsChange={setBurstBinMs}
              timingWindowUs={timingWindowUs}
            />
            <SourceMixPulseMonitor
              timingView={timingView}
              timingWindowUs={timingWindowUs}
            />
          </div>
        </Fragment>
      </Fragment>
    </main>
  )
}
