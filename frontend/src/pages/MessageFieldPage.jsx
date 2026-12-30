import { codeName } from '../utils/codeName'
import { useLayoutEffect, useEffect, useMemo, useRef, useState } from 'react'
import receiverStyles from './ReceiverPage.module.css'
import PlotList from '../components/PlotList'
import styles from './MessageFieldPage.module.css'
import { useTimingEventStream } from '../hooks/useTimingEventStream'
import { useTimingEventBuffer } from '../hooks/useTimingEventBuffer'
import {
  advanceFieldClock, fieldFrame, rateBins,
} from '../utils/messageField'
import { metrics } from '../utils/messageMetrics'
import { inward, plotAxis, colourScale, presets, restorePlot } from '../utils/messagePlot'
import MessagePlotFilters, { FILTER_DEFAULTS, TRAFFIC_OPTIONS, validFilters } from './MessagePlotFilters'
import PlotSettings from './PlotSettings'
import { formatSignalDbfs } from '../utils/signal'
import { useUrlState } from '../hooks/useUrlState'
import { icaoAddress } from '../utils/address'
import { BG, LINE, TEXT_MUTED } from '../utils/theme'

const PERSISTENCE_OPTIONS_S = [1, 3, 5, 10, 30]
const MESSAGE_FIELD_BUFFER_MAX = 240_000
const metricOptions = Object.entries(metrics).map(([value, { label }]) => ({ value, label }))
const axes = metricOptions.filter(o => !metrics[o.value].colourOnly)
const shapes = ['Cartesian', 'Polar', 'Histogram'].map(label => ({ label, value: label.toLowerCase() }))
const MAX_PERSISTENCE_US = Math.max(...PERSISTENCE_OPTIONS_S) * 1_000_000
const IID_OPTION_STICKY_US = 60_000_000
const AXIS_HEADROOM = 1.08
const AXIS_SHRINK_HOLD_MS = 45_000
const AXIS_SHRINK_TIME_CONSTANT_MS = 12_000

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
  if (nowMs - belowSinceMs < AXIS_SHRINK_HOLD_MS) {
    return { value: previousValue, belowSinceMs, lastSampleMs: nowMs }
  }

  const deltaMs = Math.max(0, nowMs - lastSampleMs)
  const shrinkFraction = 1 - Math.exp(-deltaMs / AXIS_SHRINK_TIME_CONSTANT_MS)
  const nextValue = previousValue - (previousValue - safeTarget) * shrinkFraction
  return { value: nextValue, belowSinceMs, lastSampleMs: nowMs }
}

function Panel({ title, controls, children }) {
  return (
    <div className={receiverStyles.card}>
      <div className={`${receiverStyles.cardHeader} ${styles.header}`}>
        <span className={receiverStyles.cardTitle}>{title}</span>
        {controls && <div className={`${receiverStyles.cardControls} ${styles.buttons}`}>{controls}</div>}
      </div>
      {children}
    </div>
  )
}

function Legend({ settings, frame, scale }) {
  const { colour, rendering } = settings
  if (settings.projection === 'histogram') return null
  if (rendering === 'density') return <div className={styles.legend}>1 <span className={styles.heat} /> 64+ messages</div>
  const metric = metrics[colour]
  if (scale.palette) {
    const stops = scale.palette.filter((_, i) => i % 20 === 0)
    return <div className={styles.legend}>{metric.label} · {scale.min}
      <span className={styles.heat} style={{ background: `linear-gradient(to right, ${stops.join(',')})` }} />
      {scale.max} {metric.unit} · grey = unknown
    </div>
  }
  if (colour === 'fixed') return null
  const items = new Map()
  for (const ev of frame.events) {
    const v = metric.read(ev)
    if (!items.has(v)) items.set(v, scale.point(ev))
  }
  return <div className={styles.legend}>
    {[...items].sort(([a], [b]) => colour === 'icao' ? a.localeCompare(b) : a - b).map(([v, background]) => (
      <span key={String(v)} className={styles.legendItem}><span className={styles.legendSwatch} style={{ background }} />
        {v == null || v === '' ? 'Unknown' : metric.format ? metric.format(v) : v}</span>
    ))}
  </div>
}

function ticks(axis, pixels, spacing) {
  if (axis.labels) {
    const stride = Math.max(1, Math.ceil(axis.labels.length * spacing / pixels))
    return axis.labels.flatMap((label, i) => i % stride ? [] : [[(i + 0.5) / axis.labels.length, label]])
  }
  const divisions = metrics[axis.key]?.angle ? 4 : 5
  const steps = Math.max(1, Math.min(divisions, Math.floor(pixels / spacing)))
  return Array.from({ length: steps + 1 }, (_, i) => [i / steps, axis.tick(i / steps)])
}

function drawCartesianAxes(ctx, width, height, x, y) {
  const left = y.labels ? 104 : 72
  const bottom = height - 42
  const w = width - left - 36
  const h = bottom - 16
  ctx.strokeStyle = LINE
  ctx.textAlign = 'center'
  ctx.beginPath()
  for (const [f, label] of ticks(x, w, x.labels ? 88 : 54)) {
    const px = left + f * w
    ctx.moveTo(px, 16)
    ctx.lineTo(px, bottom)
    ctx.fillText(label, px, bottom + 15)
  }
  ctx.fillText(x.label, left + w / 2, height - 7)
  ctx.textAlign = 'right'
  for (const [f, label] of ticks(y, h, 16)) {
    const py = bottom - f * h
    ctx.moveTo(left, py)
    ctx.lineTo(left + w, py)
    ctx.fillText(label, left - 6, py + 4)
  }
  ctx.stroke()
  ctx.save()
  ctx.translate(14, bottom - h / 2)
  ctx.rotate(-Math.PI / 2)
  ctx.textAlign = 'center'
  ctx.fillText(y.label, 0, 0)
  ctx.restore()
  return { left, bottom, w, h }
}

function drawPolarField(ctx, width, height, axis) {
  const cx = width / 2
  const cy = height / 2
  const radius = Math.max(1, Math.min(cx, cy) - 32)
  ctx.strokeStyle = LINE
  ctx.textAlign = 'center'
  for (let i = 1; i <= 4; i++) {
    ctx.beginPath()
    ctx.arc(cx, cy, radius * i / 4, 0, Math.PI * 2)
    ctx.stroke()
    ctx.fillText(axis.tick(i / 4) + ' ' + axis.unit, cx + 32, cy - radius * i / 4 - 3)
  }
  const labels = ['N 0°', '45°', 'E 90°', '135°', 'S 180°', '225°', 'W 270°', '315°']
  labels.forEach((label, i) => {
    const dx = Math.sin(i * Math.PI / 4)
    const dy = -Math.cos(i * Math.PI / 4)
    ctx.beginPath()
    ctx.moveTo(cx, cy)
    ctx.lineTo(cx + radius * dx, cy + radius * dy)
    ctx.stroke()
    ctx.fillText(label, Math.max(22, Math.min(width - 22, cx + (radius + 13) * dx)), cy + (radius + 13) * dy + 4)
  })
  return { cx, cy, radius }
}

function draw(ctx, width, height, frame, settings, range, highlight, coords, scale) {
  const { projection, seconds, rendering, dotSize, opacity } = settings
  const { events, renderNowUs } = frame
  const duration = seconds * 1e6
  const x = plotAxis(settings.x, settings, frame, range)
  ctx.fillStyle = BG
  ctx.fillRect(0, 0, width, height)
  ctx.fillStyle = TEXT_MUTED
  ctx.font = '11px monospace'
  if (projection === 'histogram') {
    const bins = rateBins(events, x.key, x.min, x.max, seconds)
    const max = Math.max(1, Math.ceil(Math.max(...bins)))
    const y = { label: 'Messages/s', tick: f => String(Number((f * max).toFixed(2))), fraction: v => v / max }
    const { left, bottom, w, h } = drawCartesianAxes(ctx, width, height, x, y)
    ctx.fillStyle = '#58a6ff'
    const step = w / bins.length
    const gap = Math.min(1, step * 0.25)
    bins.forEach((v, i) => ctx.fillRect(left + i * step, bottom, step - gap, -h * y.fraction(v)))
    return
  }
  const y = plotAxis(settings.y, settings, frame, range)
  const angleDegrees = metrics[settings.x].read
  const polar = projection === 'polar' ? drawPolarField(ctx, width, height, y) : null
  const rect = polar ? null : drawCartesianAxes(ctx, width, height, x, y)
  const columns = Math.ceil(width / 5)
  const cells = rendering === 'density' ? new Map() : null
  for (let i = 0; i < events.length; i++) {
    const ev = events[i]
    const fraction = y.fraction(ev)
    const angle = polar ? angleDegrees(ev) * Math.PI / 180 : 0
    const px = polar ? polar.cx + polar.radius * fraction * Math.sin(angle) : rect.left + x.fraction(ev) * rect.w
    const py = polar ? polar.cy - polar.radius * fraction * Math.cos(angle) : rect.bottom - fraction * rect.h
    coords[2 * i] = px
    coords[2 * i + 1] = py
    if (cells) {
      const cell = Math.floor(py / 5) * columns + Math.floor(px / 5)
      cells.set(cell, (cells.get(cell) || 0) + 1)
      continue
    }
    const selected = highlight && ev.icao === highlight
    const size = selected ? Math.max(4, dotSize + 1) : dotSize
    const age = (renderNowUs - ev.arrival_us) / duration
    ctx.globalAlpha = selected ? 1 : highlight ? 0.09 : opacity * (rendering === 'fade' ? 1 - 0.86 * age : 1)
    ctx.fillStyle = selected ? '#fff' : scale.point(ev, renderNowUs)
    ctx.fillRect(px - size / 2, py - size / 2, size, size)
  }
  ctx.globalAlpha = 1
  if (cells) {
    for (const [cell, count] of cells) {
      ctx.fillStyle = `hsl(${210 - Math.min(6, Math.log2(count)) * 35}, 90%, 58%)`
      ctx.fillRect(cell % columns * 5, Math.floor(cell / columns) * 5, 5, 5)
    }
  }
}

function MessageFieldCanvas({ colour, frame, settings, highlight, onHighlight, empty }) {
  const canvasRef = useRef(null)
  const coords = useRef(new Float32Array(0))
  const scale = useRef(null)
  const [size, setSize] = useState(0)
  const [hover, setHover] = useState(null)
  const rate = settings.projection === 'histogram'
  useEffect(() => {
    const observer = new ResizeObserver(() => setSize(n => n + 1))
    observer.observe(canvasRef.current)
    return () => observer.disconnect()
  }, [])
  useLayoutEffect(() => {
    scale.current = null
    setHover(null)
  }, [settings])
  useLayoutEffect(() => {
    const canvas = canvasRef.current
    const w = canvas.offsetWidth
    const h = canvas.offsetHeight
    if (!w || !h) return
    const ratio = window.devicePixelRatio || 1
    if (canvas.width !== Math.round(w * ratio)) canvas.width = Math.round(w * ratio)
    if (canvas.height !== Math.round(h * ratio)) canvas.height = Math.round(h * ratio)
    const ctx = canvas.getContext('2d')
    ctx.setTransform(ratio, 0, 0, ratio, 0, 0)
    scale.current = smoothAxisMax(Math.max(50, frame.rangeMax * AXIS_HEADROOM), scale.current, performance.now())
    if (!rate && coords.current.length < frame.events.length * 2) {
      coords.current = new Float32Array(frame.events.length * 2 + 4096)
    }
    draw(ctx, w, h, frame, settings, settings.maxRange || scale.current.value, highlight, coords.current, colour)
  }, [frame, settings, highlight, size, rate, colour])

  function inspect(e) {
    if (rate) return
    const { offsetX: x, offsetY: y } = e.nativeEvent
    let distance = 100
    let match = null
    const xy = coords.current
    for (let i = 0; i < frame.events.length; i++) {
      const d = (xy[i * 2] - x) ** 2 + (xy[i * 2 + 1] - y) ** 2
      if (d <= distance) {
        distance = d
        match = frame.events[i]
      }
    }
    setHover(match)
    if (e.type === 'click') onHighlight(match?.icao === highlight ? '' : match?.icao || '')
  }
  const ev = hover && frame.renderNowUs >= hover.arrival_us &&
    frame.renderNowUs - hover.arrival_us <= settings.seconds * 1e6 ? hover : null
  return <>
    <div className={styles.canvasWrap}>
      <canvas ref={canvasRef} className={styles.canvas} aria-label={`${metrics[settings.x].label} and ${rate ? 'messages per second' : metrics[settings.y].label}`}
        onPointerMove={inspect} onPointerLeave={() => setHover(null)} onClick={inspect} />
      {!frame.events.length && <div role="status" className={styles.empty}>{empty}</div>}
    </div>
    {!rate && <div className={styles.inspect}>
      {ev ? <>
        <b>{ev.icao || 'Unknown'}</b> · DF{ev.df} · {ev.msg_len} B · {metrics.source.format(ev.source_class)} · {ev.iid == null ? 'code unknown' : codeName(ev.iid)}
        {ev.iid != null && [4, 5].includes(ev.df) && ' (estimated)'}
        {' · '}{ev.bearing_deg?.toFixed(1) ?? '—'}° · {ev.range_nm?.toFixed(1) ?? '—'} nm · {formatSignalDbfs(ev.signal_dbfs)}
        {' · '}{Math.round((frame.renderNowUs - ev.arrival_us) / 1000)} ms ago · position age {ev.position_age_s?.toFixed(1) ?? '—'} s
        <br />
        Altitude {ev.altitude_ft ?? '—'} ft · Ground speed {ev.ground_speed_kt?.toFixed(1) ?? '—'} kt
        {' · '}Ground track {ev.track_deg?.toFixed(1) ?? '—'}° · Vertical rate {ev.vertical_rate_fpm ?? '—'} ft/min
        {' · '}Elevation {ev.elevation_deg?.toFixed(2) ?? '—'}° · Slant range {ev.slant_range_nm?.toFixed(2) ?? '—'} nm
        {' · '}Since previous message from this aircraft {metrics.interval.read(ev)?.toFixed(6) ?? '—'} ms
      </> : 'Select a point to highlight its aircraft'}
    </div>}
  </>
}

const DEFAULTS = {
  ...FILTER_DEFAULTS, ...presets[0].settings, seconds: 3, rendering: 'fade',
  bounds: {}, colours: {}, dotSize: 2.5, opacity: 0.95, fixed: '#58a6ff',
}
const STORAGE_KEY = 'message-field.settings.v2'
function loadSettings() {
  try {
    const saved = JSON.parse(localStorage.getItem(STORAGE_KEY) ?? localStorage.getItem('message-field.settings.v1'))
    if (PERSISTENCE_OPTIONS_S.includes(saved?.seconds)) return restorePlot(saved, DEFAULTS)
  } catch { /* Storage may be unavailable. */ }
  return DEFAULTS
}

function FieldSelect({ label, options, value, onChange, disabled }) {
  return <label className={styles.controlGroup}>
    <span className={styles.controlLabel}>{label}</span>
    <select value={value} disabled={disabled}
      onChange={e => onChange(e.target.value)}>
      {options.map(option => <option key={option.value} value={option.value}>{option.label}</option>)}
    </select>
  </label>
}

function useFieldSnapshot(view) {
  const latest = useRef(view)
  latest.current = view
  const [snapshot, setSnapshot] = useState(() => ({ view, now: performance.now(), activeIids: [] }))
  useEffect(() => {
    const seen = new Map()
    let last
    let clock
    let animation
    function tick(now) {
      animation = requestAnimationFrame(tick)
      const current = latest.current
      clock = advanceFieldClock(clock, current, now)
      if (!clock) return
      if (last !== current) {
        const reset = last?.epoch !== current.epoch || (current.epoch == null && current.nowUs < last?.nowUs)
        if (reset) seen.clear()
        const lastSeq = last?.events.at(-1)?.seq
        for (let i = current.events.length - 1; i >= 0; i--) {
          const ev = current.events[i]
          if (ev.seq === lastSeq && !reset) break
          if (ev.iid != null && (!seen.has(ev.iid) || seen.get(ev.iid) < ev.arrival_us)) seen.set(ev.iid, ev.arrival_us)
        }
        last = current
      }
      const { renderNowUs } = clock
      for (const [iid, arrival] of seen) {
        if (arrival < renderNowUs - IID_OPTION_STICKY_US) seen.delete(iid)
      }
      setSnapshot({ view: current, now, renderNowUs, activeIids: [...seen.keys()].sort((a, b) => a - b) })
    }
    animation = requestAnimationFrame(tick)
    return () => cancelAnimationFrame(animation)
  }, [])
  return snapshot
}

export default function MessageFieldPage() {
  const [settings, setSettings] = useState(loadSettings)
  const [paused, setPaused] = useState(null)
  const [expanded, setExpanded] = useState(false)
  const [highlight, setHighlight] = useUrlState('aircraft', '', icaoAddress)
  const [limits, setLimits] = useState(false)
  const [options, setOptions] = useState(false)
  const scale = useMemo(() => colourScale(settings), [settings])
  const packet = useTimingEventStream({ messageField: true, motion: true })
  const buffer = useTimingEventBuffer(packet, MAX_PERSISTENCE_US, MESSAGE_FIELD_BUFFER_MAX)
  const live = useFieldSnapshot(buffer)
  const { view, renderNowUs = 0, activeIids } = paused ?? live
  const { x, y, projection, seconds, colour, trafficFilter, iidFilter, rendering } = settings
  const valid = validFilters(settings)
  const frame = useMemo(() => fieldFrame(valid ? view : { events: [] }, renderNowUs, {
    ...settings, persistenceUs: seconds * 1_000_000,
  }), [view, renderNowUs, settings, seconds, valid])
  useEffect(() => {
    if (valid) {
      try { localStorage.setItem(STORAGE_KEY, JSON.stringify(settings)) } catch { /* Private browsing */ }
    }
  }, [settings, valid])
  useEffect(() => {
    if (!expanded) return
    const escape = e => { if (e.key === 'Escape') setExpanded(false) }
    window.addEventListener('keydown', escape)
    return () => window.removeEventListener('keydown', escape)
  }, [expanded])
  function update(patch) {
    setSettings(old => ({ ...old, ...patch }))
    setHighlight('')
  }
  // Density has no single aircraft to mark, so choosing one shows the points.
  function mark(icao) {
    if (icao && rendering === 'density') update({ rendering: 'points' })
    setHighlight(icao)
  }
  const isRate = projection === 'histogram'
  const polar = projection === 'polar'
  const xOptions = axes.filter(o => polar ? metrics[o.value].angle : !isRate || ['range', 'bearing'].includes(o.value))
  const yOptions = axes.filter(o => polar ? metrics[o.value].radius : o.value !== x)
  function shape(next) {
    if (next === 'histogram') update({ projection: next, x: x === 'range' ? x : 'bearing', y: 'rate' })
    else if (next === 'polar') {
      const radius = [y, x].find(key => metrics[key]?.radius) ?? 'range'
      const angle = [x, y].find(key => metrics[key]?.angle) ?? 'bearing'
      update({ projection: next, x: angle, y: radius, reverse: inward(radius) })
    } else update({ projection: next, y: isRate ? (x === 'range' ? 'signal' : 'range') : y })
  }
  const iids = activeIids.map(iid => ({ value: iid, label: codeName(iid) }))
  if (Number.isInteger(iidFilter) && !activeIids.includes(iidFilter)) {
    iids.push({ value: iidFilter, label: `${codeName(iidFilter)} (not heard)` })
  }
  const age = live.view.receivedAtMs == null ? null : live.now - live.view.receivedAtMs
  const state = age == null ? 'Connecting…' : age > 2500 ? 'No new data' : 'Live'
  let received = 0
  for (let i = view.events.length - 1; i >= 0 && view.events[i].arrival_us > renderNowUs - 1e6; i--) {
    if (view.events[i].arrival_us <= renderNowUs) received++
  }
  const heard = [...new Set(frame.events.map(ev => ev.icao).filter(Boolean))].sort()
  const empty = !valid ? 'Correct the marked filter' :
    !paused && state !== 'Live' ? state : frame.missing ? 'Missing values for the selected axes or filters' :
    !received && !view.events.length ? 'Waiting for messages…' : 'No matching messages'
  return (
    <main className={expanded ? styles.expanded : `${receiverStyles.main} ${styles.main}`}>
      <Panel title="Message plot" controls={<>
        <button onClick={() => setPaused(paused ? null : live)}>{paused ? 'Resume' : 'Pause'}</button>
        <button aria-expanded={limits} onClick={() => setLimits(!limits)}>Filters</button>
        <button aria-expanded={options} onClick={() => setOptions(!options)}>Display</button>
        <button onClick={() => { update(DEFAULTS); setOptions(false) }}>Reset</button>
        <button onClick={() => setExpanded(!expanded)}>{expanded ? 'Close' : 'Expand'}</button>
      </>}>
        <div className={styles.controlBar}>
          <FieldSelect label="Shape" options={shapes} value={projection} onChange={shape} />
          <FieldSelect label={polar ? 'Angle (θ)' : isRate ? 'Group by' : 'X axis'} options={xOptions}
            value={x} onChange={key => update({ x: key, y: key === y ? x : y })} />
          {!isRate && <FieldSelect label={polar ? 'Radius' : 'Y axis'} options={yOptions}
            value={y} onChange={y => update(polar ? { y, reverse: inward(y) } : { y })} />}
          {!polar && !isRate && <button onClick={() => update({ x: y, y: x })}>⇄ Swap axes</button>}
          {polar && <label><input type="checkbox" checked={settings.reverse}
            onChange={e => update({ reverse: e.target.checked })} /> Reverse radius</label>}
          {!isRate && <FieldSelect label="Colour" options={metricOptions} value={colour} disabled={rendering === 'density'}
            onChange={colour => update({ colour })} />}
          {!isRate && colour === 'fixed' && rendering !== 'density' && <input type="color" aria-label="Fixed colour"
            value={settings.fixed} onChange={e => update({ fixed: e.target.value })} />}
        </div>
        <div className={styles.controlBar}>
          <FieldSelect label="Show last" options={PERSISTENCE_OPTIONS_S.map(value => ({ value, label: value + ' s' }))}
            value={seconds} onChange={s => update({ seconds: Number(s) })} />
          <FieldSelect label="Traffic" options={TRAFFIC_OPTIONS} value={trafficFilter} onChange={trafficFilter => update({ trafficFilter })} />
          <FieldSelect label="Radar code" options={[{ value: 'all', label: 'All codes' }, { value: 'exclude-zero', label: 'Hide II-0' }, ...iids]}
            value={iidFilter} onChange={v => update({ iidFilter: Number.isNaN(Number(v)) ? v : Number(v) })} />
          {!isRate && <FieldSelect label="Draw as" options={[{ value: 'fade', label: 'Fading' }, { value: 'points', label: 'Points' }, { value: 'density', label: 'Density' }]}
            value={rendering} onChange={rendering => update({ rendering })} />}
        </div>
        <PlotSettings settings={settings} update={update} open={options} valid={valid} defaults={DEFAULTS} />
        <MessagePlotFilters settings={settings} update={update} open={limits} />
        <div className={styles.meta}>
          <strong>{paused ? 'Paused' : state}</strong>
          <span>{frame.events.length.toLocaleString()} messages shown</span>
          <span>{heard.length} aircraft · {frame.recent.toLocaleString()} msg/s</span>
          {frame.missing > 0 && <span>{frame.missing.toLocaleString()} missing required values</span>}
          {frame.clipped > 0 && <span>{frame.clipped.toLocaleString()} outside axes</span>}
          {view.skipped > 0 && <span>{view.skipped.toLocaleString()} skipped since connection</span>}
          {view.sampledOut > 0 && <span>{view.sampledOut.toLocaleString()} sampled out since connection</span>}
          <span>Strongest: {formatSignalDbfs(frame.strongest)}</span>
          {highlight && <button onClick={() => setHighlight('')}>Clear {highlight} ×</button>}
        </div>
        <MessageFieldCanvas colour={scale} empty={empty} frame={frame} settings={settings} highlight={highlight} onHighlight={mark} />
        <Legend scale={scale} settings={settings} frame={frame} />
        {!isRate && <PlotList label="Aircraft in the plot" onSelect={icao => mark(icao === highlight ? '' : icao)}
          items={heard.map(icao => ({ id: icao, text: icao, pressed: icao === highlight }))} />}
      </Panel>
    </main>
  )
}
