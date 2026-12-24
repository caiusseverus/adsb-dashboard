import { codeName } from '../utils/codeName'
import { useLayoutEffect, useEffect, useMemo, useRef, useState } from 'react'
import receiverStyles from './ReceiverPage.module.css'
import PlotList from '../components/PlotList'
import styles from './MessageFieldPage.module.css'
import { useTimingEventStream } from '../hooks/useTimingEventStream'
import { useTimingEventBuffer } from '../hooks/useTimingEventBuffer'
import {
  MESSAGE_FIELD_RENDER_HOLDBACK_US,
  MESSAGE_RATE_BINS,
  MESSAGE_FIELD_SIGNAL_MIN_DBFS,
  messageFieldPointColour,
  advanceFieldClock, fieldFrame, DF_COLOURS, rateBins,
} from '../utils/messageField'
import { formatSignalDbfs } from '../utils/signal'
import { NEUTRAL } from '../utils/theme'
import { useUrlState } from '../hooks/useUrlState'
import { icaoAddress } from '../utils/address'

const PERSISTENCE_OPTIONS_S = [1, 3, 5, 10, 30]
const MESSAGE_FIELD_BUFFER_MAX = 240_000
const MODE_OPTIONS = [
  { value: 'bearing-time', label: 'Bearing × Time', geometries: ['cartesian'], defaultGeometry: 'cartesian' },
  { value: 'bearing-range', label: 'Bearing × Range', geometries: ['polar', 'cartesian'], defaultGeometry: 'polar' },
  { value: 'bearing-signal', label: 'Bearing × Signal', geometries: ['cartesian', 'polar'], defaultGeometry: 'cartesian' },
  { value: 'range-signal', label: 'Range × Signal', geometries: ['cartesian'], defaultGeometry: 'cartesian' },
  { value: 'signal-time', label: 'Signal × Time', geometries: ['cartesian'], defaultGeometry: 'cartesian' },
  { value: 'range-time', label: 'Range × Time', geometries: ['cartesian'], defaultGeometry: 'cartesian' },
  { value: 'iid-time', label: 'Code × Time', geometries: ['cartesian'], defaultGeometry: 'cartesian' },
  { value: 'bearing-rate', label: 'Bearing × Message Rate', geometries: ['cartesian'], defaultGeometry: 'cartesian' },
  { value: 'range-rate', label: 'Range × Message Rate', geometries: ['cartesian'], defaultGeometry: 'cartesian' },
]
const GEOMETRY_OPTIONS = [
  { value: 'polar', label: 'Polar' },
  { value: 'cartesian', label: 'Cartesian' },
]
const COLOUR_OPTIONS = [
  { value: 'df', label: 'DF' },
  { value: 'source', label: 'Source' },
  { value: 'iid', label: 'Code' },
  { value: 'signal', label: 'Signal' },
]
const TRAFFIC_OPTIONS = [
  { value: 'all', label: 'All traffic' },
  { value: 'df11', label: 'DF11' },
  { value: 'adsb', label: 'DF17 ADS-B' },
  { value: 'tisb', label: 'DF18 ADS-R/TIS-B' },
  { value: 'commb', label: 'DF20/21 Comm-B' },
  { value: 'surveillance', label: 'DF4/5 Surveillance' },
  { value: 'acas', label: 'DF0/16 ACAS' },
  { value: 'other', label: 'Other DF' },
]
const SOURCE_LABELS = {
  6: 'ADS-B',
  5: 'ADS-R/TIS-B',
  4: 'All-Call',
  3: 'Mode S',
  0: 'Other',
}
const MAX_PERSISTENCE_US = Math.max(...PERSISTENCE_OPTIONS_S) * 1_000_000
const IID_OPTION_STICKY_US = 60_000_000
const MODE_CONFIG = Object.fromEntries(MODE_OPTIONS.map(option => [option.value, option]))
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

function buildLegend(mode, iids) {
  if (mode === 'source') {
    return Object.entries(SOURCE_LABELS).map(([source_class, label]) =>
      [label, messageFieldPointColour({ source_class }, mode)])
  }
  if (mode === 'iid') {
    return [...iids.map(iid => [codeName(iid), messageFieldPointColour({ iid }, mode)]), ['Unknown code', NEUTRAL]]
  }
  return [...Object.entries(DF_COLOURS).map(([df, colour]) => [`DF${df}`, colour]), ['Other', NEUTRAL]]
}

function Legend({ settings, frame }) {
  const { mode, colour, rendering, seconds } = settings
  if (mode.endsWith('-rate')) {
    const step = (settings.maxBearing - settings.minBearing) / MESSAGE_RATE_BINS
    return <div className={styles.legend}>
      {MESSAGE_RATE_BINS} equal bins{mode === 'bearing-rate' && ` (${Number(step.toFixed(2))}° each)`} · messages per second averaged over {seconds} s
    </div>
  }
  if (rendering === 'density') return <div className={styles.legend}>1 message <span className={styles.heat} /> 64+ per cell · logarithmic scale</div>
  if (colour === 'signal') {
    const gradient = Array.from({ length: 10 }, (_, i) => messageFieldPointColour({ signal_dbfs: -45 + 5 * i }, 'signal'))
    return <div className={styles.legend}>−45 or weaker <span className={styles.heat} style={{ background: `linear-gradient(to right, ${gradient.join(',')})` }} /> 0 dBFS · grey = unknown</div>
  }
  return <div className={styles.legend}>
    {buildLegend(colour, frame.iids).map(([label, background]) => (
      <span key={label} className={styles.legendItem}><span className={styles.legendSwatch} style={{ background }} />{label}</span>
    ))}
  </div>
}

function drawCartesianAxes(ctx, width, height, x, y) {
  const left = 60
  const bottom = height - 42
  const w = width - left - 24
  const h = bottom - 16
  ctx.strokeStyle = '#26303c'
  ctx.textAlign = 'center'
  ctx.beginPath()
  for (let i = 0; i <= x.steps; i++) {
    const f = i / x.steps
    const px = left + f * w
    ctx.moveTo(px, 16)
    ctx.lineTo(px, bottom)
    ctx.fillText(x.tick(f), px, bottom + 15)
  }
  ctx.fillText(x.label, left + w / 2, height - 7)
  ctx.textAlign = 'right'
  for (let i = 0; i <= y.steps; i++) {
    const f = i / y.steps
    const py = bottom - f * h
    ctx.moveTo(left, py)
    ctx.lineTo(left + w, py)
    ctx.fillText(y.tick(f), left - 6, py + 4)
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
  ctx.strokeStyle = '#303b49'
  ctx.textAlign = 'center'
  for (let i = 1; i <= 4; i++) {
    ctx.beginPath()
    ctx.arc(cx, cy, radius * i / 4, 0, Math.PI * 2)
    ctx.stroke()
    ctx.fillText(axis.tick(i / 4) + (axis.key === 'signal' ? ' dBFS' : ' nm'), cx + 32, cy - radius * i / 4 - 3)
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

function axis(key, label, min, max, value, steps = 4) {
  const span = max - min
  return { key, label, min, max, steps,
    tick: f => String(Number((min + f * span).toFixed(2))),
    fraction: ev => (value(ev) - min) / span }
}

function draw(ctx, width, height, frame, settings, range, highlight, coords) {
  const { mode, projection, colour, seconds, rendering, minBearing, maxBearing, minSignal } = settings
  const { events, renderNowUs, iids } = frame
  const duration = seconds * 1e6
  const [first, second] = mode.split('-')
  const lanes = new Map(iids.map((iid, i) => [iid, i]))
  const floor = minSignal ?? MESSAGE_FIELD_SIGNAL_MIN_DBFS
  const polarSignal = projection === 'polar' && mode === 'bearing-signal'
  const axes = {
    bearing: axis('bearing', 'Bearing (°)', minBearing, maxBearing, ev => ev.bearing_deg),
    range: axis('range', 'Range (nm)', 0, range, ev => ev.range_nm),
    signal: axis('signal', 'Signal (dBFS)', polarSignal ? 0 : floor, polarSignal ? floor : 0, ev => ev.signal_dbfs),
    time: axis('time', 'Age (s)', seconds, 0, ev => (renderNowUs - ev.arrival_us) / 1e6, 5),
    iid: axis('iid', 'Code', -0.5, Math.max(0.5, iids.length - 0.5), ev => lanes.get(ev.iid)),
  }
  const x = axes[second === 'time' ? second : first]
  if (width < 380) x.steps = 2
  let y = axes[second === 'time' ? first : second]
  ctx.fillStyle = '#0b0c10'
  ctx.fillRect(0, 0, width, height)
  ctx.fillStyle = '#a6b3c3'
  ctx.font = '11px monospace'
  if (second === 'rate') {
    const bins = rateBins(events, first, x.min, x.max, seconds)
    y = axis('rate', 'Messages / s', 0, Math.max(1, Math.ceil(Math.max(...bins))), v => v)
    const { left, bottom, w, h } = drawCartesianAxes(ctx, width, height, x, y)
    ctx.fillStyle = '#58a6ff'
    const step = w / bins.length
    const gap = Math.min(1, step * 0.25)
    bins.forEach((v, i) => ctx.fillRect(left + i * step, bottom, step - gap, -h * y.fraction(v)))
    return
  }
  if (y.key === 'iid') {
    y.steps = Math.max(1, iids.length)
    y.tick = () => ''
  }
  const polar = projection === 'polar' ? drawPolarField(ctx, width, height, y) : null
  const rect = polar ? null : drawCartesianAxes(ctx, width, height, x, y)
  if (y.key === 'iid') {
    const stride = Math.max(1, Math.ceil(iids.length * 14 / rect.h))
    iids.forEach((iid, i) => {
      if (i % stride === 0) ctx.fillText(codeName(iid), rect.left - 6, rect.bottom - rect.h * y.fraction({ iid }) + 4)
    })
  }
  const columns = Math.ceil(width / 5)
  const cells = rendering === 'density' ? new Map() : null
  for (let i = 0; i < events.length; i++) {
    const ev = events[i]
    const fraction = y.fraction(ev)
    const angle = polar ? ev.bearing_deg * Math.PI / 180 : 0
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
    const size = selected ? 4 : ev.msg_len >= 14 ? 2.6 : 1.8
    const age = (renderNowUs - ev.arrival_us) / duration
    ctx.globalAlpha = selected ? 1 : highlight ? 0.09 : rendering === 'fade' ? 0.98 - 0.84 * age : 0.9
    ctx.fillStyle = selected ? '#fff' : messageFieldPointColour(ev, colour)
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

function MessageFieldCanvas({ frame, settings, highlight, onHighlight, empty }) {
  const canvasRef = useRef(null)
  const coords = useRef(new Float32Array(0))
  const scale = useRef(null)
  const [size, setSize] = useState(0)
  const [hover, setHover] = useState(null)
  const rate = settings.mode.endsWith('-rate')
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
    draw(ctx, w, h, frame, settings, settings.maxRange || scale.current.value, highlight, coords.current)
  }, [frame, settings, highlight, size, rate])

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
      <canvas ref={canvasRef} className={styles.canvas} aria-label={MODE_CONFIG[settings.mode].label}
        onPointerMove={inspect} onPointerLeave={() => setHover(null)} onClick={inspect} />
      {!frame.events.length && <div role="status" className={styles.empty}>{empty}</div>}
    </div>
    {!rate && <div className={styles.inspect}>
      {ev ? <>
        <b>{ev.icao || 'Unknown'}</b> · DF{ev.df} · {ev.iid == null ? 'code unknown' : codeName(ev.iid)}
        {ev.iid != null && [4, 5].includes(ev.df) && ' (inferred)'}
        {' · '}{ev.bearing_deg?.toFixed(1) ?? '—'}° · {ev.range_nm?.toFixed(1) ?? '—'} nm · {formatSignalDbfs(ev.signal_dbfs)}
        {' · '}{Math.round((frame.renderNowUs - ev.arrival_us) / 1000)} ms ago · Position age at receipt {ev.position_age_s?.toFixed(1) ?? '—'} s
      </> : 'Hover to inspect · Click to highlight an aircraft · Click empty space to clear'}
    </div>}
  </>
}

const DEFAULTS = {
  mode: 'bearing-time', projection: 'cartesian', seconds: 3, colour: 'df', rendering: 'fade',
  trafficFilter: 'all', iidFilter: 'all', minBearing: 0, maxBearing: 360, maxRange: 0,
  minSignal: null, maxAge: 0, observedOnly: false, icao: '',
}
const LIMIT_KEYS = ['minBearing', 'maxBearing', 'maxRange', 'minSignal', 'maxAge', 'observedOnly', 'icao']
const STORAGE_KEY = 'message-field.settings.v1'
function loadSettings() {
  try {
    const saved = JSON.parse(localStorage.getItem(STORAGE_KEY))
    if (MODE_CONFIG[saved?.mode]?.geometries.includes(saved.projection) &&
        PERSISTENCE_OPTIONS_S.includes(saved.seconds)) return { ...DEFAULTS, ...saved }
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

function Limits({ settings, update }) {
  return <div className={styles.limits}>
    <label>ICAO <input value={settings.icao} maxLength={6} placeholder="All"
      onChange={e => update({ icao: e.target.value.toUpperCase().replace(/[^0-9A-F]/g, '') })} /></label>
    {[
      ['minBearing', 'Bearing from (°)', 0, 359, '0'],
      ['maxBearing', 'To (°)', 1, 360, '360'],
      ['maxRange', 'Range max (nm)', 1, 2000, 'Auto'],
      ['minSignal', 'Signal min (dBFS)', -127.5, -0.1, 'Default'],
      ['maxAge', 'Position age max (s)', 0.1, 3600, 'Any'],
    ].map(([key, label, min, max, placeholder]) => (
      <label key={key}>{label} <input type="number" step="any" min={min} max={max}
        placeholder={placeholder} value={settings[key] === DEFAULTS[key] ? '' : settings[key]}
        onChange={e => update({ [key]: e.target.value === '' ? DEFAULTS[key] : e.target.valueAsNumber })} /></label>
    ))}
    <label><input type="checkbox" checked={settings.observedOnly}
      onChange={e => update({ observedOnly: e.target.checked })} /> Direct codes only (DF11)</label>
  </div>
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
  const custom = LIMIT_KEYS.some(key => settings[key] !== DEFAULTS[key])
  const [limits, setLimits] = useState(custom)
  const packet = useTimingEventStream({ messageField: true })
  const buffer = useTimingEventBuffer(packet, MAX_PERSISTENCE_US, MESSAGE_FIELD_BUFFER_MAX)
  const live = useFieldSnapshot(buffer)
  const { view, renderNowUs = 0, activeIids } = paused ?? live
  const { mode, projection, seconds, colour, trafficFilter, iidFilter, rendering } = settings
  const valid = settings.minBearing >= 0 && settings.maxBearing <= 360 && settings.minBearing < settings.maxBearing &&
    settings.maxRange >= 0 && settings.maxRange <= 2000 && settings.maxAge >= 0 && settings.maxAge <= 3600 &&
    (settings.minSignal == null || (settings.minSignal >= -127.5 && settings.minSignal < 0))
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
  const geometries = MODE_CONFIG[mode].geometries
  const isRate = mode.endsWith('-rate')
  const iids = activeIids.map(iid => ({ value: iid, label: codeName(iid) }))
  if (Number.isInteger(iidFilter) && !activeIids.includes(iidFilter)) {
    iids.push({ value: iidFilter, label: `${codeName(iidFilter)} (inactive)` })
  }
  const age = live.view.receivedAtMs == null ? null : live.now - live.view.receivedAtMs
  const state = age == null ? 'Connecting' : age > 2500 ? 'Stream stale' : 'Live'
  const history = Math.max(0, (view.nowUs - (view.events[0]?.arrival_us ?? view.nowUs)) / 1e6)
  let received = 0
  for (let i = view.events.length - 1; i >= 0 && view.events[i].arrival_us > renderNowUs - 1e6; i--) {
    if (view.events[i].arrival_us <= renderNowUs) received++
  }
  const heard = [...new Set(frame.events.map(ev => ev.icao).filter(Boolean))].sort()
  const empty = !valid ? 'Check bearing, range, age and signal limits' :
    !paused && state !== 'Live' ? state : frame.missing ? 'Missing data for the selected axes or filters' :
    !received && !view.events.length ? 'Waiting for traffic' : 'No matching messages in this window'
  return (
    <main className={expanded ? styles.expanded : `${receiverStyles.main} ${styles.main}`}>
      <Panel title="Message Field" controls={<>
        <button onClick={() => setPaused(paused ? null : live)}>{paused ? 'Resume' : 'Pause'}</button>
        <button aria-expanded={limits} onClick={() => setLimits(!limits)}>Filters{custom ? ' •' : ''}</button>
        <button onClick={() => update(DEFAULTS)}>Reset</button>
        <button onClick={() => setExpanded(!expanded)}>{expanded ? 'Exit fullscreen' : 'Fullscreen'}</button>
      </>}>
        <div className={styles.controlBar}>
          <FieldSelect label="Plot mode" options={MODE_OPTIONS} value={mode}
            onChange={mode => update({ mode, projection: MODE_CONFIG[mode].defaultGeometry })} />
          <FieldSelect label="Projection" options={GEOMETRY_OPTIONS.filter(o => geometries.includes(o.value))}
            value={projection} disabled={geometries.length === 1} onChange={projection => update({ projection })} />
          <FieldSelect label="Persistence" options={PERSISTENCE_OPTIONS_S.map(value => ({ value, label: value + ' s' }))}
            value={seconds} onChange={s => update({ seconds: Number(s) })} />
          <FieldSelect label="Colour" options={COLOUR_OPTIONS} value={colour} disabled={isRate || rendering === 'density'}
            onChange={colour => update({ colour })} />
          <FieldSelect label="Traffic" options={TRAFFIC_OPTIONS} value={trafficFilter} onChange={trafficFilter => update({ trafficFilter })} />
          <FieldSelect label="Code filter" options={[{ value: 'all', label: 'All codes' }, { value: 'exclude-zero', label: 'Exclude II-0' }, ...iids]}
            value={iidFilter} onChange={v => update({ iidFilter: Number.isNaN(Number(v)) ? v : Number(v) })} />
          <FieldSelect label="Rendering" options={[{ value: 'fade', label: 'Fading' }, { value: 'points', label: 'Points' }, { value: 'density', label: 'Density' }]}
            disabled={isRate} value={rendering} onChange={rendering => update({ rendering })} />
        </div>
        {limits && <Limits settings={settings} update={update} />}
        <div className={styles.meta}>
          <strong>{paused ? 'Paused' : state}</strong>
          <span>{frame.events.length.toLocaleString()} visible points</span>
          <span>Strongest visible signal: {formatSignalDbfs(frame.strongest)}</span>
          <span>{received}/s received · {frame.recent}/s visible</span>
          <span>{view.events.length.toLocaleString()} buffered · {history.toFixed(1)} s</span>
          {frame.inferred > 0 && <span>{frame.inferred} inferred codes (DF4/5)</span>}
          {frame.missing > 0 && <span>{frame.missing} missing data</span>}
          {frame.outside > 0 && <span>{frame.outside} outside limits</span>}
          {highlight && <button onClick={() => setHighlight('')}>Clear {highlight} ×</button>}
        </div>
        <div className={styles.status}>
          {paused && <span>{state} buffer · </span>}
          {age != null && <span>Last packet {Math.max(0, age / 1000).toFixed(1)} s ago · </span>}
          {MESSAGE_FIELD_RENDER_HOLDBACK_US / 1000} ms display delay · {view.sampledOut ?? 0} sampled out · {view.skipped ?? 0} skipped since stream start
          {settings.icao && <span> · ICAO {settings.icao}</span>}
        </div>
        <MessageFieldCanvas empty={empty} frame={frame} settings={settings} highlight={highlight}
          onHighlight={icao => {
            if (icao && rendering === 'density') update({ rendering: 'points' })
            setHighlight(icao)
          }} />
        {!isRate && <PlotList label="Aircraft in the plot" onSelect={icao => setHighlight(icao === highlight ? '' : icao)}
          items={heard.map(icao => ({ id: icao, text: icao, pressed: icao === highlight }))} />}
        <Legend settings={settings} frame={frame} />
      </Panel>
    </main>
  )
}
