import { codeName, codeTitle } from '../utils/codeName'
import { activityPath } from '../utils/timingActivity'
import { useState, useMemo, useRef, useEffect, useCallback } from 'react'
import { advanceMonotonicNowUs, getMonotonicRenderNowUs } from '../utils/monotonicClock'
import ReceiverDashboard from '../components/receiver/ReceiverDashboard'
import styles from './ReceiverPage.module.css'

const API_BASE = import.meta.env.PROD ? '' : 'http://localhost:8000'
const TIMING_WS_URL = import.meta.env.PROD
  ? `${window.location.protocol === 'https:' ? 'wss' : 'ws'}://${window.location.host}/ws/timing`
  : 'ws://localhost:8000/ws/timing'
const INTERROGATOR_WS_URL = import.meta.env.PROD
  ? `${window.location.protocol === 'https:' ? 'wss' : 'ws'}://${window.location.host}/ws/interrogators`
  : 'ws://localhost:8000/ws/interrogators'

function formatAgeShort(seconds) {
  if (!Number.isFinite(seconds) || seconds < 0) return '—'
  if (seconds < 1) return 'just now'
  if (seconds < 60) return `${Math.round(seconds)}s ago`
  if (seconds < 3600) return `${Math.round(seconds / 60)}m ago`
  return `${Math.round(seconds / 3600)}h ago`
}

function Card({ title, children, controls }) {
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

function Empty({ loading }) {
  return (
    <div className={styles.empty}>
      {loading ? 'Loading…' : 'No data yet — stats accumulate after a few minutes of operation.'}
    </div>
  )
}

// Interrogator codes panel
// ---------------------------------------------------------------------------
const MAX_IID = 79

export function InterrogatorCodes({ streamData = null, windowS: windowSProp = undefined, onWindowSChange = undefined, managedStream = false, excludeZero = false, highlight, onHighlight, periods }) {
  const [windowSLocal, setWindowSLocal] = useState(600)
  const windowS = windowSProp ?? windowSLocal
  const handleWindowChange = (v) => { setWindowSLocal(v); onWindowSChange?.(v) }
  const [data, setData] = useState(null)
  const [loading, setLoading] = useState(true)

  const fetchData = useCallback((showLoading = false) => {
    if (showLoading) setLoading(true)
    fetch(`${API_BASE}/api/interrogators?window_s=${windowS}`)
      .then(r => r.ok ? r.json() : null)
      .then(d => {
        if (d) setData(d)
        setLoading(false)
      })
      .catch(() => setLoading(false))
  }, [windowS])

  useEffect(() => {
    if (managedStream || streamData !== null) return
    setData(null)
    fetchData(true)
    const id = setInterval(() => fetchData(false), 1000)
    return () => clearInterval(id)
  }, [fetchData, managedStream, streamData])

  const sortedCodes = useMemo(() => {
    const codes = streamData ? streamData.lanes
      .filter(lane => lane.arrivals_us.length > 0)
      .map(({ iid, arrivals_us, latest_icao }) => ({
        iid, latest_icao,
        count: arrivals_us.length,
        age: (streamData.now_us - arrivals_us.at(-1)) / 1e6,
        path: activityPath(arrivals_us, streamData.now_us, streamData.window_s),
      })) : data?.codes ?? []
    return codes.filter(c => c.iid >= (excludeZero ? 1 : 0) && c.iid <= MAX_IID)
      .sort((a, b) => a.iid - b.iid)
  }, [streamData, data, excludeZero])
  const waiting = !streamData && loading
  const total = sortedCodes.reduce((sum, code) => sum + code.count, 0)
  const now = Date.now() / 1000

  return (
    <Card
      title="DF11 Interrogator Codes (II/SI)"
      controls={!managedStream && (
        <select className={styles.select} value={windowS} onChange={e => handleWindowChange(Number(e.target.value))}>
          {managedStream || streamData !== null ? (
            <>
              <option value={5}>5 s</option>
              <option value={10}>10 s</option>
              <option value={20}>20 s</option>
              <option value={30}>30 s</option>
              <option value={60}>60 s</option>
            </>
          ) : (
            <>
              <option value={60}>1 min</option>
              <option value={300}>5 min</option>
              <option value={600}>10 min</option>
              <option value={1800}>30 min</option>
              <option value={3600}>1 hr</option>
            </>
          )}
        </select>
      )}
    >
      {!managedStream && waiting && <Empty loading />}
      {!managedStream && !waiting && sortedCodes.length === 0 && <Empty />}
      {(managedStream || (!waiting && sortedCodes.length > 0)) && (
        <>
          <p className={styles.iidNote}>
            {total.toLocaleString()} DF11 messages · {sortedCodes.length} active codes{excludeZero && ' · II-0 excluded'}
          </p>
          <p className={styles.iidNote}>
            II-0 includes spontaneous aircraft broadcasts and can include all-call replies.
            A code alone cannot identify a radar.
          </p>
          {(managedStream || streamData) && <p className={styles.iidNote}>
            Select a code to highlight its lane and fold arrivals by rotation. Periods are each found radar's on the code: its sync's when usable, else its fits'. Activity uses 250 ms bins scaled to each row’s peak.
          </p>}
          <div className={managedStream ? styles.liveTableWrap : styles.iidTableWrap}>
            <table className={styles.iidTable}>
              <thead>
                <tr>
                  <th>Code</th>
                  <th title="The code's value as received in DF11">Raw</th>
                  <th>Messages</th>
                  <th>Msg/s</th>
                  {managedStream && <th>Period</th>}
                  <th>Share</th>
                  {(managedStream || streamData) && <th>Activity · {streamData?.window_s ?? windowS} s</th>}
                  <th>Last seen</th>
                  <th>Latest ICAO</th>
                </tr>
              </thead>
              <tbody>
                {managedStream && !sortedCodes.length && (
                  <tr><td colSpan={9}>{waiting ? 'Loading…' : 'No matching DF11 messages in this window'}</td></tr>
                )}
                {sortedCodes.map(code => (
                  <tr key={code.iid} className={highlight === code.iid ? styles.highlight : undefined}>
                    <td>
                      <button type="button" disabled={!onHighlight} aria-pressed={highlight === code.iid} onClick={() => onHighlight?.(code.iid)}
                        className={styles.iidCode}
                        style={{ color: code.iid === 0 ? '#3fb950' : '#58a6ff' }}
                        title={codeTitle(code.iid)}
                      >
                        {codeName(code.iid)}
                      </button>
                    </td>
                    <td className={styles.iidNum}>{code.iid}</td>
                    <td className={styles.iidNum}>{code.count.toLocaleString()}</td>
                    <td className={styles.iidNum}>{(code.count / (streamData?.window_s ?? data?.window_s ?? windowS)).toFixed(1)}</td>
                    {managedStream && <td className={styles.iidNum}>
                      {periods?.has(code.iid)
                        ? <span title={periods.get(code.iid).map(radar => `${radar.number != null ? `Radar ${radar.number}` : `Radar ${radar.id}`}: ${radar.period_s.toFixed(4)} s, from its ${radar.period_source === 'sync' ? 'sync' : 'fits'}`).join('\n')}>
                            {`${periods.get(code.iid).map(radar => radar.period_s.toFixed(4)).join(' · ')} s`}
                          </span>
                        : '—'}
                    </td>}
                    <td className={styles.iidNum}>{(100 * code.count / total).toFixed(1)}%</td>
                    {streamData && <td>
                      <svg className={styles.activity} viewBox={`-0.5 0 ${streamData.window_s * 4 + 1} 22`} preserveAspectRatio="none" aria-hidden="true">
                        <path d={code.path} stroke={code.iid === 0 ? '#3fb950' : '#58a6ff'} strokeWidth="0.85" />
                      </svg>
                    </td>}
                    <td>{formatAgeShort(code.age ?? now - Number(code.last_seen ?? 0))}</td>
                    <td className={styles.iidCode}>{code.latest_icao || '—'}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </>
      )}
    </Card>
  )
}

// ---------------------------------------------------------------------------
// Interrogator timing lanes (canvas)
// ---------------------------------------------------------------------------

const LANE_H    = 22   // px per IID lane
const LANE_PAD  = 4    // top/bottom padding inside each lane
const LABEL_W   = 52   // px for IID label on the left
const TICK_W    = 2    // px tick width
const TICK_H    = LANE_H - LANE_PAD * 2  // tick height
const LIVE_RENDER_HOLDBACK_US = 650_000

export function InterrogatorTimeline({ onHighlight, streamData = null, windowS: windowSProp = undefined, onWindowSChange = undefined, managedStream = false, excludeZero = false, paused = false, highlight, rotation }) {
  const canvasRef  = useRef(null)
  const lanesRef   = useRef(Array.from({ length: MAX_IID + 1 }, (_, iid) => ({
    iid,
    arrivals_us: [],
    last_active_us: 0,
  })))
  const nowUsRef   = useRef(0)
  const nowUsWallRef = useRef(performance.now())
  const rafRef     = useRef(null)
  const [windowSLocal, setWindowSLocal] = useState(10)
  const windowS = windowSProp ?? windowSLocal
  const handleWindowChange = (v) => { setWindowSLocal(v); onWindowSChange?.(v) }
  const [data,    setData]    = useState(null)
  const retryRef  = useRef(null)

  const ingestInterrogatorPacket = useCallback((d) => {
    const nextNowUs = Number(d?.now_us ?? nowUsRef.current)
    advanceMonotonicNowUs(nowUsRef, nowUsWallRef, nextNowUs)
    const winUs = Number(d?.window_s ?? windowS) * 1_000_000
    const cutoffUs = nextNowUs - winUs - LIVE_RENDER_HOLDBACK_US - 500_000
    const nextByIid = new Map((d?.lanes ?? []).map(lane => [lane.iid, lane]))
    lanesRef.current = lanesRef.current.map(prev => {
      const incoming = nextByIid.get(prev.iid)
      if (!incoming) {
        const arrivals = prev.arrivals_us.filter(arrivalUs => arrivalUs >= cutoffUs)
        return {
          ...prev,
          arrivals_us: arrivals,
        }
      }
      const mergedArrivals = [...prev.arrivals_us, ...(incoming.arrivals_us ?? [])]
      const dedupedArrivals = [...new Set(mergedArrivals)]
        .filter(arrivalUs => arrivalUs >= cutoffUs)
        .sort((a, b) => a - b)
      return {
        iid: prev.iid,
        arrivals_us: dedupedArrivals,
        last_active_us: dedupedArrivals.length ? dedupedArrivals[dedupedArrivals.length - 1] : prev.last_active_us,
      }
    })
    setData(d)
  }, [windowS])

  useEffect(() => {
    if (managedStream || streamData) return
    let ws
    let closed = false

    const connect = () => {
      if (closed) return
      ws = new WebSocket(INTERROGATOR_WS_URL)

      ws.onopen = () => {
        ws.send(JSON.stringify({ window_s: windowS }))
      }

      ws.onmessage = (event) => {
        try {
          ingestInterrogatorPacket(JSON.parse(event.data))
        } catch {
          // ignore malformed frames
        }
      }

      ws.onclose = () => {
        if (closed) return
        retryRef.current = setTimeout(connect, 1000)
      }

      ws.onerror = () => {}
    }

    connect()
    return () => {
      closed = true
      clearTimeout(retryRef.current)
      ws?.close()
    }
  }, [ingestInterrogatorPacket, managedStream, streamData, windowS])

  useEffect(() => {
    if (!streamData) return
    ingestInterrogatorPacket(streamData)
  }, [ingestInterrogatorPacket, streamData])

  const [showAll, setShowAll] = useState(false)
  const visibleLanes = useMemo(() => lanesRef.current.filter(lane =>
    (!excludeZero || lane.iid !== 0) && (showAll || lane.arrivals_us.length)
  ), [data, excludeZero, showAll])

  // Draw canvas
  useEffect(() => {
    const draw = () => {
      if (!paused) rafRef.current = requestAnimationFrame(draw)
      const canvas = canvasRef.current
      if (!canvas || !data?.lanes) return

      const lanes = visibleLanes
      const renderNowUs = paused ? data.now_us : getMonotonicRenderNowUs(nowUsRef, nowUsWallRef, LIVE_RENDER_HOLDBACK_US)
      const winUs  = data.window_s * 1_000_000
      const h      = Math.max(LANE_H * lanes.length, LANE_H)
      const w      = canvas.offsetWidth || 600
      canvas.width  = w
      canvas.height = h

      const ctx = canvas.getContext('2d')
      ctx.clearRect(0, 0, w, h)
      ctx.fillStyle = '#0b0c10'
      ctx.fillRect(0, 0, w, h)

      const plotW = w - LABEL_W
      const tToX = arrivalUs => LABEL_W + ((arrivalUs - (renderNowUs - winUs)) / winUs) * plotW

      lanes.forEach((lane, row) => {
        const y0 = row * LANE_H
        const yC = y0 + LANE_H / 2

        ctx.fillStyle = lane.iid === highlight ? '#183650' : row % 2 === 0 ? '#0f1117' : '#0b0c10'
        ctx.fillRect(0, y0, w, LANE_H)

        ctx.fillStyle = '#293442'
        for (let sec = Math.ceil((renderNowUs - winUs) / 1e6); sec <= renderNowUs / 1e6; sec++) {
          ctx.fillRect(tToX(sec * 1e6), y0, 1, LANE_H)
        }
        const active = lane.arrivals_us.length > 0
        ctx.fillStyle = !active ? '#484f58' : lane.iid === 0 ? '#3fb950' : '#388bfd'
        ctx.font = '10px monospace'
        ctx.textAlign = 'right'
        ctx.textBaseline = 'middle'
        ctx.fillText(codeName(lane.iid), LABEL_W - 4, yC)

        ctx.fillStyle = lane.iid === 0 ? 'rgba(63,185,80,0.75)' : 'rgba(56,139,253,0.75)'
        for (const arrivalUs of lane.arrivals_us) {
          if (arrivalUs > renderNowUs) continue
          const x = tToX(arrivalUs)
          if (x < LABEL_W || x > w) continue
          ctx.fillRect(x - TICK_W / 2, yC - TICK_H / 2, TICK_W, TICK_H)
        }
        if (lane.iid === highlight && rotation?.reference) {
          const { periodUs, reference } = rotation
          const start = renderNowUs - winUs
          const first = reference.time + Math.ceil((start - reference.time) / periodUs) * periodUs
          ctx.fillStyle = '#f2b84b'
          for (let time = first; time <= renderNowUs; time += periodUs) {
            const x = tToX(time)
            ctx.fillRect(x - 2, y0, 4, 4)
            ctx.fillRect(x - 2, y0 + LANE_H - 4, 4, 4)
          }
        }
      })

      ctx.strokeStyle = '#21262d'
      ctx.lineWidth = 1
      ctx.beginPath()
      ctx.moveTo(LABEL_W, h - 0.5)
      ctx.lineTo(w, h - 0.5)
      ctx.stroke()
    }

    rafRef.current = requestAnimationFrame(draw)
    return () => { if (rafRef.current) cancelAnimationFrame(rafRef.current) }
  }, [data, visibleLanes, paused, highlight, rotation])

  const canvasH = Math.max(LANE_H * visibleLanes.length, LANE_H)

  return (
    <Card
      title="Interrogator Timing Lanes"
      controls={!managedStream && (
        <select className={styles.select} value={windowS} onChange={e => handleWindowChange(Number(e.target.value))}>
          <option value={5}>5 s</option>
          <option value={10}>10 s</option>
          <option value={20}>20 s</option>
          <option value={30}>30 s</option>
          <option value={60}>60 s</option>
        </select>
      )}
    >
      <p style={{ fontSize: '0.72rem', color: '#8b949e', margin: '0 0 0.4rem' }}>
        One tick per DF11 message · 1 s grid. Click a lane to select its code. Click again to clear it.
      </p>
      <label className={styles.iidNote}>
        <input type="checkbox" checked={showAll} onChange={e => setShowAll(e.target.checked)} /> Show all codes ({excludeZero ? 1 : 0}–79)
      </label>
      <div className={managedStream ? styles.liveLaneWrap : undefined}>
        {!data || !visibleLanes.length ? (
          <p className={styles.iidNote}>{data ? 'No matching DF11 messages in this window' : 'Loading…'}</p>
        ) : (
          <canvas
            ref={canvasRef}
            style={{ width: '100%', height: canvasH, display: 'block', borderRadius: 4, cursor: onHighlight ? 'pointer' : 'default' }}
            onClick={onHighlight ? e => {
              const y = e.clientY - e.currentTarget.getBoundingClientRect().top
              const lane = visibleLanes[Math.floor(y / LANE_H)]
              if (lane) onHighlight(lane.iid)
            } : undefined}
          />
        )}
      </div>
    </Card>
  )
}

// ---------------------------------------------------------------------------
// Message timing scroll plot (canvas)
// ---------------------------------------------------------------------------

// DF type colour map — consistent with DFHeatmap colours
const DF_COLOURS = {
  17: '#388bfd',   // ADS-B — blue
  18: '#57a6ff',   // TIS-B — lighter blue
  11: '#3fb950',   // All-Call — green
   4: '#d29922',   // Surv Alt — amber
   5: '#e3b341',   // Surv ID  — amber-yellow
  20: '#bc8cff',   // Comm-B Alt — purple
  21: '#d2a8ff',   // Comm-B ID  — lighter purple
   0: '#f85149',   // Short ACAS — red
  16: '#ff6b6b',   // Long ACAS  — lighter red
  24: '#6e7681',   // Comm-D     — gray
}
// Short labels for the timing canvas (compact)
const DF_SHORT = {
  17:'DF17 ADS-B', 18:'DF18 TIS-B', 11:'DF11 All-Call',
   4:'DF4 Alt',     5:'DF5 ID',     20:'DF20 Comm-B',
  21:'DF21 Comm-B', 0:'DF0 ACAS',  16:'DF16 ACAS', 24:'DF24 Comm-D',
}
const DEFAULT_DF_LANES = Object.keys(DF_SHORT).map(Number).sort((a, b) => a - b)
const PLOT_WIN_US  = 5_000_000
const TLANE_H      = 52    // px per DF lane — sized for 12-level stacking at 3px slot height
const TLABEL_W     = 88    // px label column
const MAX_BUF      = 60_000 // client-side event cap — matches TimingPage buffer
const TIMING_POLL_FALLBACK_MS = 250
const STACK_LEVELS = 12

export function MessageTimingPlot({ streamPacket = null, timingView, windowUs = PLOT_WIN_US, controls }) {
  const pausedNow = timingView?.paused ? timingView.nowUs : null
  const canvasRef  = useRef(null)
  const bufRef     = useRef([])     // [{seq, arrival_us, df, msg_len}] rolling buffer
  const rafRef     = useRef(null)
  const activeRef  = useRef(true)   // Page Visibility guard
  const retryRef   = useRef(null)
  const pollRef    = useRef(null)
  const lastEventWallRef = useRef(0)
  const sinceSeqRef = useRef(0)
  const nowUsRef   = useRef(0)
  const nowUsWallRef = useRef(performance.now())
  const [laneOrder, setLaneOrder] = useState(DEFAULT_DF_LANES)

  const hasTimingView = timingView != null

  // Polling — only when tab is visible
  useEffect(() => {
    const onVisibility = () => { activeRef.current = !document.hidden }
    document.addEventListener('visibilitychange', onVisibility)
    return () => document.removeEventListener('visibilitychange', onVisibility)
  }, [])

  const ingestTimingPacket = useCallback((d) => {
    const nextNowUs = Number(d?.now_us ?? nowUsRef.current)
    advanceMonotonicNowUs(nowUsRef, nowUsWallRef, nextNowUs)
    const cutoff = nowUsRef.current - PLOT_WIN_US - LIVE_RENDER_HOLDBACK_US - 500_000
    const newEvents = (d?.events ?? []).map(ev => {
      const [seq, arrival_us, df, msg_len] = ev
      return { seq, arrival_us, df, msg_len: msg_len ?? null }
    })
    if (newEvents.length) {
      sinceSeqRef.current = Math.max(sinceSeqRef.current, newEvents[newEvents.length - 1].seq)
      lastEventWallRef.current = performance.now()
    }
    const mergedMap = new Map()
    for (const ev of bufRef.current) {
      if (ev.arrival_us > cutoff) mergedMap.set(ev.seq, ev)
    }
    for (const ev of newEvents) {
      if (ev.arrival_us > cutoff) mergedMap.set(ev.seq, ev)
    }
    const merged = [...mergedMap.values()].sort((a, b) => a.seq - b.seq)
    if (merged.length > MAX_BUF) merged.splice(0, merged.length - MAX_BUF)
    bufRef.current = merged

    const observed = new Set(DEFAULT_DF_LANES)
    for (const e of merged) observed.add(e.df)
    setLaneOrder([...observed].sort((a, b) => a - b))
  }, [])

  useEffect(() => {
    if (hasTimingView || streamPacket) return
    let ws
    let closed = false

    const pollOnce = () => {
      if (closed || !activeRef.current) return
      fetch(`${API_BASE}/api/timing/events?since_seq=${sinceSeqRef.current}`)
        .then(r => r.ok ? r.json() : null)
        .then(d => { if (d) ingestTimingPacket(d) })
        .catch(() => {})
    }

    pollOnce()
    pollRef.current = setInterval(() => {
      if (closed) return
      if (performance.now() - lastEventWallRef.current > 1500) {
        pollOnce()
      }
    }, TIMING_POLL_FALLBACK_MS)

    const connect = () => {
      if (closed) return
      ws = new WebSocket(TIMING_WS_URL)

      ws.onmessage = (event) => {
        let d = null
        try {
          d = JSON.parse(event.data)
        } catch {
          return
        }
        ingestTimingPacket(d)
      }

      ws.onclose = () => {
        if (closed) return
        retryRef.current = setTimeout(connect, 1000)
      }

      ws.onerror = () => {}
    }

    connect()
    return () => {
      closed = true
      clearTimeout(retryRef.current)
      clearInterval(pollRef.current)
      ws?.close()
    }
  }, [hasTimingView, ingestTimingPacket, streamPacket])

  useEffect(() => {
    if (!streamPacket) return
    ingestTimingPacket(streamPacket)
  }, [ingestTimingPacket, streamPacket])

  useEffect(() => {
    if (timingView == null) return
    advanceMonotonicNowUs(nowUsRef, nowUsWallRef, timingView.nowUs)
    const cutoff = timingView.nowUs - windowUs - LIVE_RENDER_HOLDBACK_US - 500_000
    bufRef.current = timingView.events.filter(event => event.arrival_us >= cutoff)
    const observed = new Set(DEFAULT_DF_LANES)
    for (const event of bufRef.current) observed.add(event.df)
    const lanes = [...observed].sort((a, b) => a - b)
    setLaneOrder(previous => previous.length === lanes.length && previous.every((df, index) => df === lanes[index])
      ? previous : lanes)
  }, [timingView, windowUs])

  // rAF-driven canvas draw
  useEffect(() => {
    const draw = () => {
      if (pausedNow == null) rafRef.current = requestAnimationFrame(draw)
      const canvas = canvasRef.current
      if (!canvas || !activeRef.current || laneOrder.length === 0) return

      const renderNowUs = pausedNow ?? getMonotonicRenderNowUs(nowUsRef, nowUsWallRef, LIVE_RENDER_HOLDBACK_US)
      const cutoff = renderNowUs - windowUs
      const buf    = bufRef.current
      const w = canvas.offsetWidth
      const h = TLANE_H * laneOrder.length
      if (!w || !h) return
      canvas.width  = w
      canvas.height = h

      const ctx = canvas.getContext('2d')
      ctx.fillStyle = '#0b0c10'
      ctx.fillRect(0, 0, w, h)

      const plotW  = w - TLABEL_W
      const tToX   = arrivalUs => TLABEL_W + ((arrivalUs - cutoff) / windowUs) * plotW

      const laneEvents = {}
      for (const ev of buf) {
        if (!laneEvents[ev.df]) laneEvents[ev.df] = []
        laneEvents[ev.df].push(ev)
      }

      laneOrder.forEach((df, row) => {
        const colour = DF_COLOURS[df] ?? '#484f58'
        const y0 = row * TLANE_H

        // Row background
        ctx.fillStyle = row % 2 === 0 ? '#0f1117' : '#0b0c10'
        ctx.fillRect(0, y0, w, TLANE_H)

        // Label
        ctx.fillStyle = colour
        ctx.font = '10px monospace'
        ctx.textAlign = 'right'
        ctx.textBaseline = 'middle'
        ctx.fillText(DF_SHORT[df] ?? `DF${df}`, TLABEL_W - 4, y0 + TLANE_H / 2)

        // Message bars with width derived from message length and simple overlap stacking.
        const events = laneEvents[df] ?? []
        const levelLastEnd = new Array(STACK_LEVELS).fill(-Infinity)
        const slotGap = 1
        const innerTop = y0 + 2
        const innerHeight = TLANE_H - 4
        const slotHeight = Math.max(2, Math.floor((innerHeight - (STACK_LEVELS - 1) * slotGap) / STACK_LEVELS))
        const overflowY = innerTop + (STACK_LEVELS - 1) * (slotHeight + slotGap)
        const overflowH = Math.max(2, slotHeight - 1)

        for (const ev of events) {
          if (ev.arrival_us > renderNowUs) continue
          const x = tToX(ev.arrival_us)
          const barW = (ev.msg_len ?? 14) <= 7 ? 1 : 2
          if (x + barW < TLABEL_W || x > w) continue

          let level = levelLastEnd.findIndex(endX => x > endX + 1)
          if (level === -1) level = STACK_LEVELS - 1
          levelLastEnd[level] = x + barW

          const barY = level < STACK_LEVELS - 1
            ? innerTop + level * (slotHeight + slotGap)
            : overflowY
          const barH = level < STACK_LEVELS - 1 ? slotHeight : overflowH

          ctx.fillStyle = level < STACK_LEVELS - 1 ? colour : 'rgba(248,81,73,0.9)'
          ctx.fillRect(x, barY, barW, barH)
        }
      })

      // Time ruler ticks every 1s
      ctx.strokeStyle = '#21262d'
      ctx.lineWidth = 1
      const startSec = Math.ceil(cutoff / 1_000_000)
      const endSec = Math.floor(renderNowUs / 1_000_000)
      for (let sec = startSec; sec <= endSec; sec++) {
        const x = tToX(sec * 1_000_000)
        ctx.beginPath()
        ctx.moveTo(x, 0)
        ctx.lineTo(x, h)
        ctx.stroke()
      }
    }
    rafRef.current = requestAnimationFrame(draw)
    return () => { if (rafRef.current) cancelAnimationFrame(rafRef.current) }
  }, [laneOrder, windowUs, pausedNow])

  const canvasH = Math.max(TLANE_H * laneOrder.length, TLANE_H)

  return (
    <Card title="Message Timing" controls={controls}>
      <p style={{ fontSize: '0.72rem', color: '#484f58', margin: '0 0 0.4rem' }}>
        Last {windowUs / 1e6} s in Beast-relative time · one lane per DF type · ticks = individual messages
      </p>
      {laneOrder.length === 0
        ? <p style={{ fontSize: '0.8rem', color: '#484f58' }}>Waiting for messages…</p>
        : <canvas
            ref={canvasRef}
            style={{ width: '100%', height: canvasH, display: 'block', borderRadius: 4 }}
          />
      }
    </Card>
  )
}

// ---------------------------------------------------------------------------
// Page layout
// ---------------------------------------------------------------------------
export default function ReceiverPage(props) {
  return <ReceiverDashboard {...props} />
}
