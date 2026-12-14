import { useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react'
import { buildAlignmentTrend } from '../utils/alignmentTrend'
import { advanceFieldClock, MESSAGE_FIELD_RENDER_HOLDBACK_US } from '../utils/messageField'
import styles from './AlignmentEvidence.module.css'

const SECOND = 1e6
const BLUE = '#65b6ff'
const GOLD = '#e6af60'
const MUTED = '#96a7ba'

function changes(rows) {
  const events = []
  let last
  for (const row of rows) {
    if (row.recomputed) continue
    if (last) {
      const labels = []
      if (row.refinement_reset_rebase_active && !last.refinement_reset_rebase_active) labels.push('Model reset')
      if (row.handoff_state && row.handoff_state !== last.handoff_state) labels.push(row.handoff_state)
      if (row.phase_authority && row.phase_authority !== last.phase_authority) labels.push(row.phase_authority)
      if (row.reference_icao && row.reference_icao !== last.reference_icao) labels.push('Reference ' + row.reference_icao)
      if (row.effective_period_s > 0 && last.effective_period_s > 0 &&
        Math.abs(row.effective_period_s - last.effective_period_s) >= 0.0001) {
        labels.push('Period ' + row.effective_period_s.toFixed(5) + ' s')
      }
      if (labels.length) events.push({ time: row.beam_center_us, label: labels.join(' · ').replaceAll('_', ' ') })
    }
    last = row
  }
  return events
}

function translate(el, width, windowUs, end, time) {
  const shift = time == null ? 0 : (end - time) * width / windowUs
  el.style.transform = 'translateX(' + shift + 'px)'
}

// Draw once per batch. Only the time translation changes between batches.
function Timeline({ trend, end, windowUs, radars, attribution, markers, running, limit, timingNowUs, receivedAtMs }) {
  const host = useRef(null)
  const canvas = useRef(null)
  const [width, setWidth] = useState(0)
  const [visible, setVisible] = useState(false)
  const [cursor, setCursor] = useState(null)
  const packet = useRef(null)
  const scrollTime = useRef(null)
  const origin = useRef(end)
  useLayoutEffect(() => {
    packet.current = { nowUs: timingNowUs, receivedAtMs }
  }, [timingNowUs, receivedAtMs])
  useEffect(() => {
    const resize = new ResizeObserver(([entry]) => setWidth(Math.floor(entry.contentRect.width)))
    const observer = new IntersectionObserver(([entry]) => setVisible(entry.isIntersecting))
    resize.observe(host.current)
    observer.observe(host.current)
    return () => { resize.disconnect(); observer.disconnect() }
  }, [])
  useLayoutEffect(() => {
    if (!visible || !width) return
    const el = canvas.current
    const ratio = Math.min(devicePixelRatio, 3)
    const w = Math.round(width * ratio)
    if (el.width !== w || el.height !== Math.round(300 * ratio)) {
      el.width = w
      el.height = Math.round(300 * ratio)
    }
    const ctx = el.getContext('2d')
    ctx.setTransform(ratio, 0, 0, ratio, 0, 0)
    ctx.clearRect(0, 0, width, 300)
    const x = us => width * (1 + (us - end) / windowUs)
    const y = deg => 110 - deg * 100 / limit
    ctx.save()
    ctx.beginPath()
    ctx.rect(0, 8, width, 204)
    ctx.clip()
    for (const row of trend.acceptedRows) {
      ctx.fillStyle = radars[attribution.get(row)]?.colour ?? MUTED
      ctx.globalAlpha = 0.52
      if (Math.abs(row.residual_deg) > limit) {
        ctx.fillRect(x(row.beam_center_us) - 2, row.residual_deg > 0 ? 9 : 208, 4, 2)
      } else {
        ctx.fillRect(x(row.beam_center_us) - 1.5, y(row.residual_deg) - 1.5, 3, 3)
      }
    }
    ctx.globalAlpha = 1
    let previous
    for (const point of trend.points) {
      if (previous?.segment === point.segment) {
        const left = x(previous.timeUs)
        const right = x(point.timeUs)
        if (point.p05 != null && previous.p05 != null) {
          ctx.fillStyle = 'rgba(82,168,255,.24)'
          ctx.beginPath()
          ctx.moveTo(left, y(previous.p05))
          ctx.lineTo(right, y(point.p05))
          ctx.lineTo(right, y(point.p95))
          ctx.lineTo(left, y(previous.p95))
          ctx.fill()
        }
        ctx.strokeStyle = '#a3ddff'
        ctx.lineWidth = 2
        ctx.beginPath()
        ctx.moveTo(left, y(previous.median))
        ctx.lineTo(right, y(point.median))
        ctx.stroke()
      }
      previous = point
    }
    ctx.restore()
    const peak = Math.max(1, ...trend.support.map(b => b.accepted + b.excluded))
    for (const bin of trend.support) {
      const left = x(bin.startUs)
      const size = Math.max(1, x(bin.endUs) - left - 1)
      const accepted = bin.accepted / peak * 54
      ctx.fillStyle = BLUE
      ctx.fillRect(left, 294, size, -accepted)
      ctx.fillStyle = GOLD
      ctx.fillRect(left, 294 - accepted, size, -bin.excluded / peak * 54)
    }
    for (const marker of markers) {
      ctx.fillStyle = '#c89bff88'
      ctx.fillRect(x(marker.time), 0, 1, 214)
    }
    // Rebase the bitmap and its offset atomically so a new batch never
    // flashes at zero offset before the next animation frame.
    origin.current = end
    translate(el, width, windowUs, end, scrollTime.current)
  }, [trend, width, end, windowUs, limit, markers, radars, attribution, visible])
  useEffect(() => {
    if (!visible || !width || !running || matchMedia('(prefers-reduced-motion: reduce)').matches) {
      scrollTime.current = null
      canvas.current.style.transform = ''
      return
    }
    let id
    let clock = null
    function paint(time) {
      clock = advanceFieldClock(clock, packet.current, time)
      if (clock) {
        scrollTime.current = clock.renderNowUs + MESSAGE_FIELD_RENDER_HOLDBACK_US
        translate(canvas.current, width, windowUs, origin.current, scrollTime.current)
      }
      id = requestAnimationFrame(paint)
    }
    id = requestAnimationFrame(paint)
    return () => cancelAnimationFrame(id)
  }, [width, windowUs, visible, running])
  const at = (scrollTime.current ?? end) - (1 - cursor) * windowUs
  const bin = trend.support.find(b => at >= b.startUs && at < b.endUs)
  const point = trend.points.findLast(p => p.timeUs <= at && at - p.timeUs < 5 * SECOND)
  const event = markers.find(m => Math.abs(m.time - at) < 2 * SECOND)
  return (
    <div className={styles.plot}>
      <div className={styles.axes}>
        {[1, .5, 0, -.5, -1].map(f => <span key={f} style={{ top: 110 - f * 100 }}>{f * limit}°</span>)}
        <span style={{ top: 240 }}>{Math.max(0, ...trend.support.map(b => b.accepted + b.excluded))}</span>
        <span style={{ top: 294 }}>0</span>
      </div>
      <div ref={host} className={styles.timeline} onPointerMove={e => {
        const box = e.currentTarget.getBoundingClientRect()
        setCursor((e.clientX - box.left) / box.width)
      }} onPointerLeave={() => setCursor(null)}>
        <canvas ref={canvas} role="img" aria-label="Recorded burst errors, rolling median, central 90 percent and observation counts" />
        {cursor != null && <i style={{ left: cursor * 100 + '%' }} />}
      </div>
      <div className={styles.axis}>{[1,.75,.5,.25,0].map(v => <span key={v}>{v ? windowUs / SECOND * v + 's ago' : 'Now'}</span>)}</div>
      <div className={styles.caption}>{cursor == null
        ? '15 s median · 5th–95th percentiles from 10+ bursts · bars count bursts per 5 s'
        : [event?.label, point && 'Median ' + point.median.toFixed(2) + '° (' + point.count + ' bursts)',
          bin ? bin.accepted + ' used · ' + bin.excluded + ' excluded · ' + bin.aircraft + ' aircraft' : 'No bursts'].filter(Boolean).join(' · ')}</div>
    </div>
  )
}

export default function AlignmentEvidence({ rows, radars, attribution, timingNowUs, receivedAtMs, windowUs,
  connection, selectedIcao, onSelectIcao, sampled }) {
  const [stale, setStale] = useState(false)
  useEffect(() => {
    setStale(false)
    const timer = setTimeout(() => setStale(true), 2500)
    return () => clearTimeout(timer)
  }, [timingNowUs])
  const [duration, setDuration] = useState(60)
  const [limit, setLimit] = useState(15)
  const span = Math.min(duration * SECOND, windowUs)
  const latest = rows.at(-1)?.beam_center_us ?? 0
  const end = Math.max(latest, Math.floor((timingNowUs || 0) / SECOND) * SECOND)
  const trend = useMemo(() => buildAlignmentTrend(rows, {
    windowStartUs: end - span, windowEndUs: end, selectedIcao,
  }), [rows, end, span, selectedIcao])
  const markers = useMemo(() => changes(rows).filter(m => m.time >= end - span), [rows, end, span])
  const aircraft = useMemo(() => [...new Set(rows.map(r => r.icao).filter(Boolean))].sort(), [rows])
  const peak = Math.max(1, ...trend.histogram.map(b => b.count))
  const active = !stale && ['Streaming', 'HTTP fallback'].includes(connection)
  return (
    <div className={styles.panel}>
      <div className={styles.legend}>
        <select aria-label="Focus aircraft" value={selectedIcao ?? ''} onChange={e => onSelectIcao(e.target.value || null)}>
          <option value="">All aircraft</option>
          {aircraft.map(id => <option key={id}>{id}</option>)}
          {selectedIcao && !aircraft.includes(selectedIcao) && <option>{selectedIcao}</option>}
        </select>
        <select aria-label="Time window" value={duration} onChange={e => setDuration(Number(e.target.value))}>
          {[30, 60, 300].map(n => <option key={n} value={n}>{n === 300 ? '5 minutes' : n + ' seconds'}</option>)}
        </select>
        <select aria-label="Error scale" value={limit} onChange={e => setLimit(Number(e.target.value))}>
          {[6, 15, 45, 180].map(n => <option key={n} value={n}>±{n}°</option>)}
        </select>
        <b style={{ color: BLUE }}>■ {trend.accepted} used for sync</b>
        <b style={{ color: GOLD }}>■ {trend.excluded} excluded</b>
        <span>{trend.aircraft} aircraft</span>
        <span>{stale ? 'Receiver clock stalled' : connection}{sampled && rows.length > 0 ? ' · sampled history' : ''}</span>
      </div>
      <div className={styles.charts}>
        <Timeline {...{ trend, end, radars, attribution, markers, limit, timingNowUs, receivedAtMs }} windowUs={span} running={active} />
        <div className={styles.distribution}>
          <strong>Signed error · {trend.accepted} bursts</strong>
          <div className={styles.bins}>
            {trend.histogram.map(b => <span key={b.lo} title={b.lo + '° to ' + b.hi + '° · ' + b.count}
              style={{ height: 100 * b.count / peak + '%' }} />)}
          </div>
          <div className={styles.ticks}><span>≤−36°</span><span>0°</span><span>≥36°</span></div>
          <p>2° bins · tails grouped</p>
          <p>{trend.acceptedRows.filter(r => Math.abs(r.residual_deg) > limit).length} outside ±{limit}° · marked at edges</p>
          <p>{trend.points.length ? 'Latest median ' + trend.points.at(-1).median.toFixed(2) + '°' : 'Waiting for recorded sync bursts'}</p>
        </div>
      </div>
      <div className={styles.legend}>
        {radars.map(r => <span key={r.id} style={{ color: r.colour }}>● {r.label}{r.timing && ' · timing'}</span>)}
        <span>Grey dots have no unique radar match. All errors use the timing radar’s sweep.</span>
      </div>
      {trend.recomputedCount > 0 && <p>{trend.recomputedCount} reconstructed bursts omitted from recorded evidence.</p>}
      {!!markers.length && <details><summary>{markers.length} recorded model changes · violet markers</summary>
        {markers.map((m,i) => <div key={i}>{((end - m.time) / SECOND).toFixed(1)} s ago · {m.label}</div>)}
      </details>}
    </div>
  )
}
