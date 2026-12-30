import { persistenceOptions, retainReplies } from '../utils/timingBursts'
import { codeName } from '../utils/codeName'
import { radarLabel, splitCopies } from '../utils/radarList'
import { createBeamStore } from '../utils/beamProfile'
import BeamProfile from '../components/BeamProfile'
import BurstPlot from '../components/BurstPlot'
import { codePeriods, defaultChoice, foldArrivals, pointOpacity, radarChoices, repeatReference } from '../utils/timingRotation'
import { scatterHeight } from '../utils/timingScatter'
import { Fragment, useEffect, useMemo, useRef, useState } from 'react'
import { InterrogatorCodes, InterrogatorTimeline, MessageTimingPlot } from './ReceiverPage'
import {
  buildAirspaceMicroTimelineRows,
  getMicroTimelineRankingWindowUs,
  MICRO_TIMELINE_REFRESH_US,
  MICRO_TIMELINE_ROW_LIMIT,
} from '../utils/timingMicroTimeline'
import { signalBucketIndex } from '../utils/signal'
import { advanceMonotonicNowUs, getMonotonicRenderNowUs } from '../utils/monotonicClock'
import { runChart } from '../utils/chartLoop'
import { useResource } from '../utils/useResource'
import { RequestState } from '../components/RequestState'
import PlotList from '../components/PlotList'
import styles from './ReceiverPage.module.css'
import { DF_COLOURS, SOURCE_COLOURS } from '../utils/messageField'
import { BG, INSET, LINE, NEUTRAL, SELECT, SELECT_ROW, TEXT_MUTED } from '../utils/theme'
import { useUrlState } from '../hooks/useUrlState'
import { wholeNumber } from '../utils/address'
import { prepareCanvas } from '../utils/canvas'

const API_BASE = import.meta.env.PROD ? '' : 'http://localhost:8000'
const TIMING_PAGE_WS_URL = import.meta.env.PROD
  ? `${window.location.protocol === 'https:' ? 'wss' : 'ws'}://${window.location.host}/ws/timing-page`
  : 'ws://localhost:8000/ws/timing-page'

const CADENCE_ORDER = ['ADS-B', 'TIS-B', 'All-Call', 'Comm-B', 'Surveillance', 'ACAS', 'Other']
const CADENCE_COLOURS = {
  'ADS-B': DF_COLOURS[17],
  'TIS-B': DF_COLOURS[18],
  'All-Call': DF_COLOURS[11],
  'Comm-B': DF_COLOURS[20],
  'Surveillance': DF_COLOURS[4],
  'ACAS': DF_COLOURS[0],
  'Other': NEUTRAL,
}
const SOURCE_ORDER = [6, 5, 4, 3, 0]
const SOURCE_LABELS = {
  6: 'ADS-B',
  5: 'ADS-R/TIS-B',
  4: 'All-Call',
  3: 'Mode S',
  0: 'Other',
}
const RENDER_HOLDBACK_US = 650_000
const TIMING_BUFFER_MAX = 60_000
const LOST_MS = 5000   // without a packet from the socket or its fallback
const EMPTY_TIMING_VIEW = { nowUs: 0, events: [] }
const SIGNAL_BUCKET_COUNT = 12
const SIGNAL_BIN_US = 100_000
const SCATTER_H = 210
const SOURCE_BIN_US = 100_000
const MICRO_TIMELINE_LANE_H = 22
const MICRO_TIMELINE_LABEL_W = 84
const MICRO_TIMELINE_COUNT_W = 34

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

function useTimingPageStream({ interrogatorWindowS, timingWindowS }) {
  const [data, setData] = useState(null)
  const [lost, setLost] = useState(false)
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
    let lastPacket = performance.now()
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
      lastPacket = performance.now()
      setLost(false)
      setData(previous => ({
        timing: mergeTimingEvents(previous?.timing, timing, windowS * 1_000_000),
        interrogators: packet.interrogators,
      }))
      return true
    }

    const poll = async () => {
      setLost(performance.now() - lastPacket > LOST_MS)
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

  return { data, lost }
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
    const draw = () => {
      const canvas = canvasRef.current
      if (!canvas) return
      const view = viewRef.current
      const end = paused ? view.nowUs : getMonotonicRenderNowUs(nowUsRef, wallRef, RENDER_HOLDBACK_US)
      const start = end - timingWindowUs
      const width = canvas.clientWidth
      const ctx = prepareCanvas(canvas, width, SCATTER_H)
      const left = 58
      const plotW = width - left - 8
      const plotH = SCATTER_H - 40
      const bottom = plotH + 12
      ctx.fillStyle = BG
      ctx.fillRect(0, 0, width, SCATTER_H)
      ctx.font = '10px monospace'
      ctx.textAlign = 'right'
      const labels = gaps
        ? ['≤1 µs', '10 µs', '100 µs', '1 ms', '10 ms', '100 ms', '≥1 s']
        : ['≤−48', '−36', '−24', '−12', '0']
      labels.forEach((label, i) => {
        const y = bottom - i * plotH / (labels.length - 1)
        ctx.fillStyle = LINE
        ctx.fillRect(left, y, plotW, 1)
        ctx.fillStyle = TEXT_MUTED
        ctx.fillText(label, left - 6, y + 3)
      })
      ctx.textAlign = 'left'
      ctx.fillText(gaps ? 'Gap before message' : 'dBFS', left + 4, 22)
      ctx.textAlign = 'right'
      const seconds = timingWindowUs / 1e6
      for (let i = 0; i <= seconds; i += seconds > 5 ? 2 : 1) {
        const x = left + plotW * (1 - i / seconds)
        ctx.fillStyle = LINE
        ctx.fillRect(x, 12, 1, plotH)
        ctx.fillStyle = TEXT_MUTED
        ctx.fillText(i ? `−${i} s` : '0 s', x, bottom + 18)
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
    return runChart(canvasRef, draw, paused)
  }, [paused, timingWindowUs, gaps])

  return (
    <Panel title={gaps ? 'Time between messages' : 'Signal strength'} controls={controls}>
      <div className={styles.sourceKey}>
        {SOURCE_ORDER.map(id => <span key={id} style={{ color: SOURCE_COLOURS[id] }}>{SOURCE_LABELS[id]}</span>)}
      </div>
      <canvas ref={canvasRef} style={{ width: '100%', height: SCATTER_H, display: 'block', borderRadius: 4 }} />
      {timingView.events.length < (gaps ? 2 : 1) && <p className={styles.iidNote}>No matching messages</p>}
    </Panel>
  )
}

function SignalFloorShimmer({ timingView, timingWindowUs, controls }) {
  const canvasRef = useRef(null)
  const nowUsRef = useRef(0)
  const nowUsWallRef = useRef(performance.now())
  const timingViewRef = useRef(timingView)
  timingViewRef.current = timingView

  useEffect(() => {
    advanceMonotonicNowUs(nowUsRef, nowUsWallRef, Number(timingView?.nowUs ?? nowUsRef.current))
  }, [timingView?.nowUs])

  useEffect(() => {
    const draw = () => {
      const canvas = canvasRef.current
      const tv = timingViewRef.current
      if (!canvas || !(tv?.events?.length)) return

      const w = canvas.offsetWidth || 600
      const h = 190
      const ctx = prepareCanvas(canvas, w, h)
      ctx.fillStyle = BG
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

      ctx.strokeStyle = LINE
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

      ctx.fillStyle = TEXT_MUTED
      ctx.font = '10px monospace'
      ctx.textAlign = 'right'
      ctx.fillText('0', left - 6, top + 8)
      ctx.fillText('-48', left - 6, top + plotH)
      ctx.textAlign = 'left'
      ctx.fillText('dBFS', left, h - 6)
      ctx.textAlign = 'right'
      ctx.fillText(`${Math.round(timingWindowUs / 1_000_000)} s window`, w - 8, h - 6)
    }

    return runChart(canvasRef, draw, timingView.paused)
  }, [timingWindowUs, timingView.paused])

  return (
    <Panel title="Signal strength" controls={controls}>
      <p style={{ fontSize: '0.75rem', color: 'var(--text-muted)', margin: '0 0 0.4rem' }}>
        Brighter means more messages.
      </p>
      {!timingView?.events?.length
        ? <p style={{ fontSize: '0.8rem', color: 'var(--text-muted)' }}>Waiting for messages…</p>
        : <canvas ref={canvasRef} style={{ width: '100%', height: 190, display: 'block', borderRadius: 4 }} />
      }
    </Panel>
  )
}

function SourceMixPulseMonitor({ timingView, timingWindowUs }) {
  const canvasRef = useRef(null)
  const nowUsRef = useRef(0)
  const nowUsWallRef = useRef(performance.now())
  const timingViewRef = useRef(timingView)
  timingViewRef.current = timingView

  useEffect(() => {
    advanceMonotonicNowUs(nowUsRef, nowUsWallRef, Number(timingView?.nowUs ?? nowUsRef.current))
  }, [timingView?.nowUs])

  useEffect(() => {
    const draw = () => {
      const canvas = canvasRef.current
      const tv = timingViewRef.current
      if (!canvas || !(tv?.events?.length)) return

      const w = canvas.offsetWidth || 600
      const h = 190
      const ctx = prepareCanvas(canvas, w, h)
      ctx.fillStyle = BG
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

      ctx.strokeStyle = LINE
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

      ctx.fillStyle = TEXT_MUTED
      ctx.font = '10px monospace'
      ctx.textAlign = 'right'
      ctx.fillText(`${peakTotal}`, left - 4, top + 8)
      ctx.fillText('0', left - 4, top + plotH)
      ctx.textAlign = 'left'
      ctx.fillText('Messages per 100 ms', left, h - 6)
      ctx.textAlign = 'right'
      ctx.fillText(`${Math.round(timingWindowUs / 1_000_000)} s window`, w - 8, h - 6)
    }

    return runChart(canvasRef, draw, timingView.paused)
  }, [timingWindowUs, timingView.paused])

  return (
    <Panel title="Messages by source">
      <div style={{ display: 'flex', flexWrap: 'wrap', gap: '0.65rem', marginBottom: '0.45rem', fontSize: '0.75rem', color: 'var(--text-muted)' }}>
        {SOURCE_ORDER.map(sourceClass => (
          <span key={sourceClass} style={{ display: 'inline-flex', alignItems: 'center', gap: '0.3rem' }}>
            <span style={{ width: 8, height: 8, borderRadius: 999, background: SOURCE_COLOURS[sourceClass], display: 'inline-block' }} />
            {SOURCE_LABELS[sourceClass]}
          </span>
        ))}
      </div>
      {!timingView?.events?.length
        ? <p style={{ fontSize: '0.8rem', color: 'var(--text-muted)' }}>Waiting for messages…</p>
        : <canvas ref={canvasRef} style={{ width: '100%', height: 190, display: 'block', borderRadius: 4 }} />
      }
    </Panel>
  )
}

function AirspaceMicroTimeline({ timingView, timingWindowUs, onSelectIcao, pinnedIcao, onPin }) {
  const rowIds = useRef([])
  const canvasRef = useRef(null)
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
      const canvas = canvasRef.current
      const tv = timingViewRef.current
      if (!canvas) return

      const w = canvas.offsetWidth || 600
      const renderNowUs = tv.paused ? tv.nowUs : getMonotonicRenderNowUs(nowUsRef, nowUsWallRef, RENDER_HOLDBACK_US)
      const { rows, state } = buildAirspaceMicroTimelineRows({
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
      const ctx = prepareCanvas(canvas, w, h)
      ctx.fillStyle = BG
      ctx.fillRect(0, 0, w, h)

      if (!rows.length) return

      const cutoffUs = Math.max(0, renderNowUs - timingWindowUs)
      const plotX = MICRO_TIMELINE_LABEL_W
      const plotW = Math.max(60, w - plotX - MICRO_TIMELINE_COUNT_W)

      rows.forEach((row, index) => {
        const y0 = index * MICRO_TIMELINE_LANE_H
        const laneMidY = y0 + MICRO_TIMELINE_LANE_H / 2
        const rowColour = SOURCE_COLOURS[row.dominantSourceClass] ?? SOURCE_COLOURS[0]
        ctx.fillStyle = row.icao === pinnedIcao ? SELECT_ROW : index % 2 === 0 ? INSET : BG
        ctx.fillRect(0, y0, w, MICRO_TIMELINE_LANE_H)
        if (row.icao === pinnedIcao) { ctx.fillStyle = SELECT; ctx.fillRect(0, y0, 3, MICRO_TIMELINE_LANE_H) }
        ctx.fillStyle = INSET
        ctx.fillRect(plotX, y0 + 2, plotW, MICRO_TIMELINE_LANE_H - 4)
        ctx.fillStyle = rowColour
        ctx.font = '11px monospace'
        ctx.textAlign = 'right'
        ctx.textBaseline = 'middle'
        ctx.fillText(row.icao, plotX - 8, laneMidY)
        ctx.fillStyle = TEXT_MUTED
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

      ctx.strokeStyle = LINE
      ctx.lineWidth = 1
      ctx.beginPath()
      ctx.moveTo(plotX, h - 20.5)
      ctx.lineTo(plotX + plotW, h - 20.5)
      ctx.stroke()

      ctx.fillStyle = TEXT_MUTED
      ctx.font = '10px monospace'
      ctx.textAlign = 'left'
      ctx.textBaseline = 'alphabetic'
      ctx.fillText(`${Math.round(timingWindowUs / 1_000_000)} s visible`, plotX, h - 6)
    }

    return runChart(canvasRef, draw, timingView.paused)
  }, [timingWindowUs, timingView.paused, pinnedIcao])

  const hasIdentityEvents = (timingView?.events ?? []).some(ev => ev.icao)
  const heard = [...new Set((timingView?.events ?? []).map(ev => ev.icao).filter(Boolean))].sort()

  return (
    <Panel title="Messages by aircraft" controls={pinnedIcao && <>
      <button onClick={() => onSelectIcao(pinnedIcao)}>Open {pinnedIcao}</button>
      <button onClick={() => onPin(null)}>Unpin</button>
    </>}>
      <p style={{ fontSize: '0.75rem', color: 'var(--text-muted)', margin: '0 0 0.4rem' }}>
        Select an aircraft to pin it.
      </p>
      <div style={{ display: 'flex', flexWrap: 'wrap', gap: '0.65rem', marginBottom: '0.45rem', fontSize: '0.75rem', color: 'var(--text-muted)' }}>
        {SOURCE_ORDER.map(sourceClass => (
          <span key={sourceClass} style={{ display: 'inline-flex', alignItems: 'center', gap: '0.3rem' }}>
            <span style={{ width: 8, height: 8, borderRadius: 999, background: SOURCE_COLOURS[sourceClass], display: 'inline-block' }} />
            {SOURCE_LABELS[sourceClass]}
          </span>
        ))}
      </div>
      {!hasIdentityEvents && !pinnedIcao
        ? <p style={{ fontSize: '0.8rem', color: 'var(--text-muted)' }}>Waiting for messages…</p>
        : <canvas ref={canvasRef} aria-label="Aircraft message lanes"
            style={{ width: '100%', height: canvasH, display: 'block', borderRadius: 4, cursor: 'pointer' }}
            onClick={e => {
              const rect = e.currentTarget.getBoundingClientRect()
              const y = (e.clientY - rect.top) * e.currentTarget.height / rect.height
              const id = rowIds.current[Math.floor(y / MICRO_TIMELINE_LANE_H)]
              if (id) onPin(id === pinnedIcao ? null : id)
            }} />
      }
      <PlotList label="Aircraft in the plot" onSelect={id => onPin(id === pinnedIcao ? null : id)}
        items={heard.map(icao => ({ id: icao, text: icao, pressed: icao === pinnedIcao }))} />
    </Panel>
  )
}


function BurstRateStripChart({ timingView, burstBinMs, onBurstBinMsChange, timingWindowUs }) {
  const canvasRef = useRef(null)
  const nowUsRef = useRef(0)
  const nowUsWallRef = useRef(performance.now())
  const timingViewRef = useRef(timingView)
  timingViewRef.current = timingView

  useEffect(() => {
    advanceMonotonicNowUs(nowUsRef, nowUsWallRef, Number(timingView?.nowUs ?? nowUsRef.current))
  }, [timingView?.nowUs])

  useEffect(() => {
    const draw = () => {
      const canvas = canvasRef.current
      const tv = timingViewRef.current
      if (!canvas || !(tv?.events?.length)) return

      const w = canvas.offsetWidth || 600
      const h = 180
      const ctx = prepareCanvas(canvas, w, h)
      ctx.fillStyle = BG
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

      ctx.strokeStyle = LINE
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

      ctx.fillStyle = TEXT_MUTED
      ctx.font = '10px monospace'
      ctx.textAlign = 'right'
      ctx.fillText(`${maxCount}`, left - 4, top + 8)
      ctx.fillText('0', left - 4, top + plotH)

      const windowS = Math.round(timingWindowUs / 1_000_000)
      ctx.textAlign = 'left'
      ctx.fillText(`Messages per ${burstBinMs} ms`, left, h - 6)
      ctx.textAlign = 'right'
      ctx.fillText(`${windowS} s window`, w - 8, h - 6)
    }

    return runChart(canvasRef, draw, timingView.paused)
  }, [burstBinMs, timingWindowUs, timingView.paused])

  return (
    <Panel
      title="Message rate"
      controls={
          <select aria-label="Bin width" value={burstBinMs} onChange={e => onBurstBinMsChange(Number(e.target.value))}>
            <option value={10}>10 ms</option>
            <option value={20}>20 ms</option>
            <option value={50}>50 ms</option>
          </select>
      }
    >
      {!timingView?.events?.length
        ? <p style={{ fontSize: '0.8rem', color: 'var(--text-muted)' }}>Waiting for messages…</p>
        : <canvas ref={canvasRef} style={{ width: '100%', height: 180, display: 'block', borderRadius: 4 }} />
      }
    </Panel>
  )
}

function DFCadenceLanes({ timingView, cadenceBinMs, onCadenceBinMsChange, timingWindowUs, controls }) {
  const canvasRef = useRef(null)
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
      const ctx = prepareCanvas(canvas, w, h)
      ctx.fillStyle = BG
      ctx.fillRect(0, 0, w, h)

      const plotW = w - labelW

      activeFamilies.forEach((name, row) => {
        const laneMax = Math.max(1, peaks[name] ?? 1)
        const y0 = row * laneH
        ctx.fillStyle = row % 2 === 0 ? INSET : BG
        ctx.fillRect(0, y0, w, laneH)
        ctx.fillStyle = CADENCE_COLOURS[name] ?? NEUTRAL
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
          ctx.fillStyle = count <= 0 ? INSET : `${CADENCE_COLOURS[name]}${Math.round((0.15 + alpha * 0.75) * 255).toString(16).padStart(2, '0')}`
          ctx.fillRect(xClipped, y0 + 2, wClipped, laneH - 4)
        }
      })
    }

    return runChart(canvasRef, draw, timingView.paused)
  }, [cadenceBinMs, timingWindowUs, timingView.paused])

  return (
    <Panel
      title="Messages by type"
      controls={<>
        {controls}
        <select aria-label="Bin width" value={cadenceBinMs} onChange={e => onCadenceBinMsChange(Number(e.target.value))}>
          <option value={20}>20 ms</option>
          <option value={50}>50 ms</option>
        </select>
      </>}
    >
      <p style={{ fontSize: '0.75rem', color: 'var(--text-muted)', margin: '0 0 0.4rem' }}>
        Brightness is relative to each row’s own peak.
      </p>
      {!timingView?.events?.length
        ? <p style={{ fontSize: '0.8rem', color: 'var(--text-muted)' }}>Waiting for messages…</p>
        : <canvas ref={canvasRef} style={{ width: '100%', height: canvasH, display: 'block', borderRadius: 4 }} />
      }
    </Panel>
  )
}


function useFoldTracks(paused) {
  const resource = useResource(`${API_BASE}/api/radar/tracks`, { pollMs: paused ? 0 : 30000, timeoutMs: 20000 })
  const tracks = useMemo(() => splitCopies(resource.data?.tracks ?? []).radars, [resource.data])
  return { tracks, resource }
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
    const draw = () => {
      const w = canvas.clientWidth
      const h = canvas.clientHeight
      const scale = window.devicePixelRatio || 1
      if (canvas.width !== Math.round(w * scale) || canvas.height !== Math.round(h * scale)) {
        canvas.width = Math.round(w * scale)
        canvas.height = Math.round(h * scale)
      }
      ctx.setTransform(scale, 0, 0, scale, 0, 0)
      ctx.globalAlpha = 1
      ctx.fillStyle = BG
      ctx.fillRect(0, 0, w, h)
      const width = w - 32
      ctx.font = '11px monospace'
      ctx.textAlign = 'center'
      for (let quarter = 0; quarter <= 4; quarter++) {
        const x = 16 + width * quarter / 4
        ctx.fillStyle = LINE
        ctx.fillRect(x, 6, 1, h - 30)
        ctx.fillStyle = TEXT_MUTED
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
    return runChart(canvasRef, draw, paused)
  }, [packet.window_s, paused])
  return <canvas ref={canvasRef} aria-label="Replies by position in the radar’s turn"
    style={{ width: '100%', height: 110, display: 'block', borderRadius: 4 }} />
}

function RotationFold({ replies, iid, packet, rotation, paused, onClose, tracks, trackList, trackId, onTrack }) {
  const { periodUs, reference } = rotation
  const panel = useRef(null)
  useEffect(() => {
    panel.current.scrollIntoView({ block: 'nearest' })
  }, [iid])
  return (
    <div ref={panel}>
      <Panel title={`${codeName(iid)} · Replies per turn`} controls={<button onClick={onClose}>Close</button>}>
        {tracks.length > 0 && <label className={styles.iidNote}>Radar{' '}
          <select value={trackId} onChange={event => onTrack(event.target.value)}>
            {tracks.map(track => (
              <option key={track.id} value={track.id}>
                Radar {radarLabel({ iid, number: track.number })} · {track.period_s.toFixed(3)} s
                {track.fingerprint?.spacing_ms != null ? ` · ${track.fingerprint.spacing_ms.toFixed(2)} ms spacing` : ''}
              </option>
            ))}
          </select>
        </label>}
        {iid !== 0 && <RequestState resource={trackList} name="the radar list" />}
        {!periodUs ? (iid === 0 || trackList.data) && <p className={styles.iidNote}>
          {iid === 0 ? 'II-0 is not a single radar.' : 'No radar located on this code yet.'}
        </p> : <>
          <p className={styles.iidNote}>
            {(periodUs / 1e6).toFixed(3)} s per turn · {(60e6 / periodUs).toFixed(2)} rpm.
            {' '}Replies to the selected radar line up. Others on this code drift.
          </p>
          <RotationPoints replies={replies} key={trackId} iid={iid} packet={packet} periodUs={periodUs} paused={paused} />
          {reference && <p className={styles.iidNote} style={{ margin: '0.5rem 0 0' }}>Amber marks: expected replies from {reference.icao}.</p>}
        </>}
      </Panel>
    </div>
  )
}

// 0 to 15 are II codes, 16 to 79 stand for the SI codes.
const codeNumber = text => wholeNumber(text) < 80 ? Number(text) : undefined

export default function TimingPage({ onSelectIcao, receiver }) {
  const [persistence, setPersistence] = useUrlState('persistence', 30, persistenceOptions)
  const [burstBinMs, setBurstBinMs] = useUrlState('burst-bin', 20, [10, 20, 50])
  const [cadenceBinMs, setCadenceBinMs] = useUrlState('cadence-bin', 50, [20, 50])
  const [interrogatorWindowS, setInterrogatorWindowS] = useUrlState('df11-window', 10, [5, 10, 20, 30, 60])
  const [timingWindowS, setTimingWindowS] = useUrlState('window', 5, [2, 5, 10])
  const timingWindowUs = timingWindowS * 1_000_000
  const { data: live, lost } = useTimingPageStream({ interrogatorWindowS, timingWindowS })
  const [snapshot, setSnapshot] = useState(null)
  const [excludeZero, setExcludeZero] = useUrlState('no-ii0', false)
  const [highlight, setHighlight] = useUrlState('code', null, codeNumber)
  const [pinnedIcao, setPinnedIcao] = useState(null)
  const [dfMode, setDfMode] = useUrlState('messages', 'events', ['events', 'density'])
  const [signalMode, setSignalMode] = useUrlState('signal', 'points', ['points', 'density'])
  const dfControls = (
    <select aria-label="Message timing view" value={dfMode} onChange={e => setDfMode(e.target.value)}>
      <option value="events">Messages</option>
      <option value="density">Density</option>
    </select>
  )
  const signalControls = (
    <select aria-label="Signal view" value={signalMode} onChange={e => setSignalMode(e.target.value)}>
      <option value="points">Points</option>
      <option value="density">Density</option>
    </select>
  )
  const [source, setSource] = useUrlState('source', '', ['', ...SOURCE_ORDER.map(String)])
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
  const [trackChoice, setTrackChoice] = useUrlState('radar', '')
  const toggleIid = iid => {
    setTrackChoice('')
    setHighlight(current => current === iid ? null : iid)
  }
  // Every code's found radars, for the codes table's periods and the highlighted code's fold;
  // held while paused.
  const { tracks, resource: trackList } = useFoldTracks(paused)
  const periods = useMemo(() => codePeriods(tracks), [tracks])
  const choices = useMemo(() => radarChoices(tracks, highlight), [tracks, highlight])
  const chosen = choices.find(track => String(track.id) === trackChoice)
  // A code with no radar found has no period to fold at. Until 15 Dec 2026 its own period, from
  // the code-level sync, was used then.
  const selected = chosen ?? defaultChoice(choices)
  const periodUs = Math.round((selected?.period_s ?? 0) * 1e6)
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
        <button disabled={!live} onClick={() => setSnapshot(paused ? null : live)}>
          {paused ? 'Resume' : 'Pause'}
        </button>
        <label>Radar code window{' '}
          <select disabled={paused} value={interrogatorWindowS} onChange={e => setInterrogatorWindowS(Number(e.target.value))}>
            {[5, 10, 20, 30, 60].map(s => <option key={s} value={s}>{s} s</option>)}
          </select>
        </label>
        <label><input type="checkbox" checked={excludeZero} onChange={e => {
          setExcludeZero(e.target.checked)
          if (highlight === 0) setHighlight(null)
        }} /> Hide II-0</label>
        <label>Message window{' '}
          <select disabled={paused} value={timingWindowS} onChange={e => setTimingWindowS(Number(e.target.value))}>
            {[2, 5, 10].map(s => <option key={s} value={s}>{s} s</option>)}
          </select>
        </label>
        <label>Message source{' '}
          <select value={source} onChange={e => setSource(e.target.value)}>
            <option value="">All sources</option>
            {SOURCE_ORDER.map(id => <option key={id} value={id}>{SOURCE_LABELS[id]}</option>)}
          </select>
        </label>
        {lost && <strong role="alert">No timing data from the dashboard server. Retrying.</strong>}
      </div>
      <Fragment key={timing.epoch}>
        {highlight != null && interrogators && <RotationFold replies={timing.replies} key={highlight} iid={highlight}
          packet={interrogators} rotation={rotation} tracks={choices}
          trackList={trackList} trackId={String(selected?.id ?? '')} onTrack={setTrackChoice}
          paused={paused} onClose={() => setHighlight(null)} />}
        {highlight > 0 && highlight !== 16 && interrogators && <BurstPlot key={`bursts-${highlight}`} iid={highlight} timing={timing}
          beamStore={beamStore} liveTiming={live?.timing ?? timing} persistence={persistence} onPersistence={setPersistence}
          tracks={choices} selected={selected} paused={paused} />}
        {highlight > 0 && highlight !== 16 && interrogators && <BeamProfile key={`beam-${highlight}`} store={beamStore}
          iid={highlight} timing={timing} receiver={receiver} tracks={choices}
          selected={selected} paused={paused} />}
        <InterrogatorTimeline
          onHighlight={toggleIid}
          streamData={interrogators}
          paused={paused}
          excludeZero={excludeZero}
          highlight={highlight}
          rotation={rotation}
        />
        <InterrogatorCodes
          periods={periods}
          streamData={interrogators}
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
