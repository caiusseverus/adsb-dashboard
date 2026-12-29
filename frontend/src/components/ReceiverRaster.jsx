import { memo, useEffect, useMemo, useRef, useState } from 'react'
import { autoLimits, mergeRaster } from '../utils/receiverRasterData'
import { responseError } from '../utils/serverError'
import styles from './ReceiverRaster.module.css'
import { useUrlState } from '../hooks/useUrlState'
import { confirmAction } from '../utils/confirm'
import { INSET, LINE, LINE_STRONG, LOOK, TEXT_MUTED } from '../utils/theme'

const API = '/api/history/receiver'
const METRICS = {
  msgs: ['Messages', 'messages/s', 0, 3500],
  aircraft: ['Aircraft', 'aircraft', 0, 350],
  per_aircraft: ['Messages per aircraft', 'messages/s each', 0, 30],
  signal: ['Signal strength', 'dBFS', -50, 0],
  weak: ['Weakest 10% signal', 'dBFS', -50, 0],
  p90: ['Strongest 10% signal', 'dBFS', -50, 0],
  strong_pct: ['Too strong (≥ −3 dBFS)', '%', 0, 100],
  noise: ['Noise floor', 'dBFS', -80, 0],
  position: ['Aircraft with ADS-B position', '%', 0, 100],
  fresh_adsb: ['ADS-B positions', 'aircraft', 0, 350],
  fresh_mlat: ['MLAT positions', 'aircraft', 0, 20],
  range: ['Range (95%)', 'nm', 0, 250],
  mlat: ['MLAT messages', 'messages/s', 0, 100],
  rejected: ['Rejected messages', '%', 0, 100],
  drops: ['Dropped messages', 'dropped', 0, 100],
  ...Object.fromEntries([17, 11, 4, 5, 18, 20, 21, 0, 16, 24].map(df =>
    ['df' + df, ['DF' + df, 'messages/s', 0, [17, 11].includes(df) ? 1000 : 300]])),
}
// The measures that do not need single messages, which readsb does not pass on.
const FROM_READSB = ['aircraft', 'position', 'fresh_adsb', 'fresh_mlat', 'range']
const SCALES = { Auto: 'Auto scale', Absolute: 'Fixed scale', Deviation: 'Difference from usual' }
const INFERNO = ['#000004','#160b39','#420a68','#6a176e','#932667','#bc3754','#dd513a','#f37819','#fca50a','#f6d746','#fcffa4']
const DIFFERENCE = ['#3696ff','#305999','#101420','#aa4524','#ffb657']
const MISSING = LOOK === 'classic' ? LINE_STRONG : LINE
const FUTURE = INSET
const rgbOf = hex => [1, 3, 5].map(i => parseInt(hex.slice(i, i + 2), 16))
const utc = ts => new Date(ts * 1000).toISOString().slice(0, 16)
const dayFormatter = new Intl.DateTimeFormat('en-GB', { day: 'numeric', month: 'short', timeZone: 'UTC' })
const dayLabel = date => dayFormatter.format(new Date(date))
const pad = v => String(v).padStart(2, '0')
const clock = minute => pad(Math.floor(minute / 60)) + ':' + pad(minute % 60)
const fmt = value => Number.isFinite(value) ? String(+value.toFixed(3)) : '—'
const clamp = (n, min, max) => Math.min(max, Math.max(min, n))

// A fixed palette keeps the cost of a full year proportional to pixels, not DOM nodes.
function palette(stops) {
  const rgb = stops.map(rgbOf)
  return Array.from({ length: 256 }, (_, i) => {
    const x = i / 255 * (rgb.length - 1)
    const j = Math.min(Math.floor(x), rgb.length - 2)
    return rgb[j].map((v, c) => Math.round(v + (rgb[j + 1][c] - v) * (x - j)))
  })
}
const sequential = palette(INFERNO)
const diverging = palette(DIFFERENCE)

function limitsFor(data, mode, metric) {
  if (mode === 'Absolute') return METRICS[metric].slice(2)
  if (mode === 'Deviation') {
    const bound = Math.max(1, ...data.stats.map(row => row.deviation))
    return [-bound, bound]
  }
  return autoLimits(data.rows) ?? METRICS[metric].slice(2)
}

// Retain a small number of views across tab and metric switches.
const cache = new Map()
function useHistory(days, metric, bucket) {
  const url = API + '/raster?days=' + days + '&metric=' + metric + '&bucket=' + bucket
  const [state, setState] = useState(() => cache.get(url) || {})
  const [revision, retry] = useState(0)
  useEffect(() => {
    const controller = new AbortController()
    let timer
    async function load() {
      const previous = cache.get(url)?.data
      const delta = previous?.cursor != null
        ? '&since=' + previous.cursor + '&event_version=' + encodeURIComponent(previous.event_version) : ''
      try {
        const response = await fetch(url + delta, { signal: controller.signal })
        if (!response.ok) throw new Error(`HTTP ${response.status}`)
        const payload = await response.json()
        if (controller.signal.aborted) return
        let data
        try {
          data = mergeRaster(previous, payload, days, bucket)
        } catch (error) {
          cache.delete(url) // Retry incompatible updates with a fresh calendar.
          throw error
        }
        const entry = { data, updated: data.now * 1000 }
        cache.delete(url)
        if (cache.size >= 6) cache.delete(cache.keys().next().value)
        cache.set(url, entry)
        setState(entry)
      } catch (error) {
        if (!controller.signal.aborted) setState(prev => ({ ...prev, error: error.message }))
      }
      if (!controller.signal.aborted) timer = setTimeout(load, 60000)
    }
    load()
    return () => {
      controller.abort()
      clearTimeout(timer)
    }
  }, [url, days, bucket, revision])
  return { ...state, refresh: () => retry(n => n + 1) }
}

function drawRaster(canvas, data, updated, bucket, start, end, low, high, log, deviation, partial) {
  const left = partial ? Math.max(start, data.dirty.left) : start
  const right = partial ? Math.min(end, data.dirty.right) : end
  if (right <= left) return
  const ctx = canvas.getContext('2d')
  const image = ctx.createImageData(right - left, partial ? 1 : data.rows.length)
  const colours = deviation ? diverging : sequential
  const missing = rgbOf(MISSING), future = rgbOf(FUTURE)
  const scale = log ? v => Math.log1p(v) : v => v
  const span = scale(high - low)
  const pos = scale(Math.max(0, high))
  const neg = scale(Math.max(0, -low))
  let offset = 0
  for (let y = 0; y < image.height; y++) {
    const midnight = Date.parse(data.dates[y])
    for (let x = left; x < right; x++) {
      let v = data.rows[y][x]
      let rgb
      if (midnight + x * bucket * 60000 > updated) rgb = future
      else if (v == null || (deviation && data.references[y][x] == null)) rgb = missing
      else {
        if (deviation) v -= data.references[y][x]
        v = clamp(v, low, high)
        const t = deviation
          ? 0.5 + 0.5 * Math.sign(v) * scale(Math.abs(v)) / (v >= 0 ? pos : neg)
          : scale(v - low) / span
        rgb = colours[Math.round(255 * t)]
      }
      image.data[offset++] = rgb[0]
      image.data[offset++] = rgb[1]
      image.data[offset++] = rgb[2]
      image.data[offset++] = 255
    }
  }
  ctx.putImageData(image, left - start, 0)
}

const DailyTrace = memo(function DailyTrace({ row, baseline, start, end, unit }) {
  const values = row.slice(start, end).concat(baseline.slice(start, end)).filter(Number.isFinite)
  if (!values.length) return <div className={styles.empty}>No data for this period</div>
  const top = Math.max(...values)
  const bottom = Math.min(...values)
  function path(series) {
    let d = ''
    let penDown = false
    for (let x = start; x < end; x++) {
      const value = series[x]
      if (value != null) {
        const y = top === bottom ? 50 : 95 - (value - bottom) / (top - bottom) * 90
        d += `${penDown ? 'L' : 'M'}${x - start + 0.5},${y.toFixed(2)}`
        if (!penDown && (x === end - 1 || series[x + 1] == null)) d += 'h0.1'
      }
      penDown = value != null
    }
    return d
  }
  return (
    <div className={styles.trace}>
      <div className={styles.traceLabels}><span>{fmt(top)}</span><span>{unit}</span><span>{fmt(bottom)}</span></div>
      <svg viewBox={`0 0 ${end - start} 100`} preserveAspectRatio="none" role="img" aria-label="Daily values and historical median">
        <path d={path(baseline)} stroke={TEXT_MUTED} strokeDasharray="4 3" vectorEffect="non-scaling-stroke" />
        <path d={path(row)} stroke="#56beff" strokeWidth="1.4" strokeLinecap="round" vectorEffect="non-scaling-stroke" />
      </svg>
    </div>
  )
})

function Annotations({ events, instant, from, refresh }) {
  const [date, setDate] = useState('')
  const [label, setLabel] = useState('')
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState('')
  const [saved, setSaved] = useState('')
  async function save(id) {
    const at = date || instant
    setBusy(true)
    setError('')
    setSaved('')
    try {
      const response = await fetch(`${API}/annotations${id != null ? '/' + id : ''}`, id != null
        ? { method: 'DELETE' }
        : { method: 'POST', headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ label: label.trim(), ts: Date.parse(at + 'Z') / 1000 }) })
      if (!response.ok) throw new Error('Could not save. ' + await responseError(response))
      // The list and chart only have notes of the days shown.
      if (id == null && at.slice(0, 10) < from) setSaved(`Note added on ${at.slice(0, 10)}, before the days shown`)
      setDate('')
      setLabel('')
      refresh()
    } catch (e) {
      setError(e.message)
    } finally {
      setBusy(false)
    }
  }
  return (
    <details className={styles.events}>
      <summary>Your notes ({events.length})</summary>
      <form className={styles.group} onSubmit={e => { e.preventDefault(); save() }}>
        <label>UTC <input type="datetime-local" required max={utc(Date.now() / 1000)} value={date || instant} onChange={e => setDate(e.target.value)} /></label>
        <input type="text" aria-label="Note" placeholder="Antenna, gain or software change" required maxLength={120} value={label} onChange={e => setLabel(e.target.value)} />
        <button disabled={busy || !label.trim()}>Add note</button>
        {error && <span role="alert">{error}</span>}
        {saved && <span role="status">{saved}</span>}
      </form>
      {events.map(item => (
        <div key={item.id} className={styles.event}>
          <time>{utc(item.ts).replace('T', ' ')} UTC</time>
          <span>{item.label}</span>
          <button disabled={busy} data-kind="danger" onClick={async () => { if (await confirmAction({ title: 'Delete note “' + item.label + '”?', text: 'This cannot be undone.', action: 'Delete note' })) save(item.id) }}>Delete</button>
        </div>
      ))}
    </details>
  )
}

function RasterField({ days, metric, bucket, mode }) {
  const { data, updated, error, refresh } = useHistory(days, metric, bucket)
  const canvas = useRef(null)
  const [log, setLog] = useState(false)
  const [overrides, setOverrides] = useState({})
  const bounds = overrides[mode] ?? ['', '']
  const setBounds = limits => setOverrides({ ...overrides, [mode]: limits })
  const [zoom, setZoom] = useState(null)
  const [selected, setSelected] = useState(null)
  const [cursor, setCursor] = useState(null)
  const [drag, setDrag] = useState(null)
  const [trace, setTrace] = useState(false)
  const [start, end] = zoom ?? [0, 1440 / bucket]
  const width = end - start
  const unit = METRICS[metric][1]
  const deviation = mode === 'Deviation'
  const defaults = useMemo(() => data && limitsFor(data, mode, metric), [data, mode, metric])
  const [low, high] = bounds.map((v, i) => v === '' ? defaults?.[i] : Number(v))
  const valid = low < high && (!deviation || (low < 0 && high > 0))
  const represented = data?.stats.filter(row => Number.isFinite(row.low)).length
  const painted = useRef(null)
  useEffect(() => {
    if (!data || !valid) {
      painted.current = null
      return
    }
    // Auto and deviation scales may acquire a new extreme. Recolour all
    // pixels only when the viewport or their mapping actually changed.
    const mapping = [start, end, low, high, log, deviation].join('/')
    const partial = data.dirty && painted.current?.mapping === mapping &&
      painted.current.rows === data.dirty.previousRows
    drawRaster(canvas.current, data, updated, bucket, start, end, low, high, log, deviation, partial)
    painted.current = { rows: data.rows, mapping }
  }, [data, updated, bucket, start, end, low, high, valid, log, deviation])

  if (!data) return <div role="status" className={styles.empty}>{error
    ? <>Could not load. <button onClick={refresh}>Retry</button></>
    : 'Loading…'}</div>

  const { dates, rows, references, events = [] } = data
  const rowIndex = Math.max(0, dates.indexOf(selected?.date))
  const day = dates[rowIndex]
  const xPct = x => (x - start) / width * 100 + '%'
  const yPct = y => (y + 0.5) / days * 100 + '%'
  const height = clamp(days * 4, 190, 420)
  const labels = Math.min(days, Math.floor(height / 32))
  const ticks = Math.min(8, width)
  const instant = selected && dates.includes(selected.date) ? day + 'T' + clock(selected.x * bucket) : utc(updated / 1000)
  const hovered = cursor ?? (selected && dates.includes(selected.date) ? { x: selected.x, y: rowIndex } : null)
  const value = hovered && rows[hovered.y][hovered.x]
  const reference = hovered && references[hovered.y][hovered.x]
  const delta = value != null && reference != null ? value - reference : null
  const future = hovered && Date.parse(dates[hovered.y]) + hovered.x * bucket * 60000 > updated

  function locate(e) {
    const rect = canvas.current.getBoundingClientRect()
    return {
      x: start + clamp(Math.floor((e.clientX - rect.left) / rect.width * width), 0, width - 1),
      y: clamp(Math.floor((e.clientY - rect.top) / rect.height * days), 0, days - 1),
    }
  }
  function choose({ x, y }) {
    setSelected({ date: dates[y], x })
    setTrace(true)
  }
  function finish(e) {
    if (!drag) return
    const point = locate(e)
    if (Math.abs(e.clientX - drag.clientX) >= 5 && point.x !== drag.x) {
      setZoom([Math.min(drag.x, point.x), Math.max(drag.x, point.x) + 1])
    } else if (Date.parse(dates[point.y]) + point.x * bucket * 60000 <= updated) {
      choose(point)
    }
    setCursor(null)
    setDrag(null)
  }
  function keyDown(e) {
    const point = cursor ?? { x: start, y: rowIndex }
    if (e.key === 'Escape') { setCursor(null); setZoom(null); return }
    if (e.key === 'Enter') { choose(point); return }
    if (!e.key.startsWith('Arrow')) return
    e.preventDefault()
    const dx = Number(e.key === 'ArrowRight') - Number(e.key === 'ArrowLeft')
    const dy = Number(e.key === 'ArrowDown') - Number(e.key === 'ArrowUp')
    setCursor({ x: clamp(point.x + dx, start, end - 1), y: clamp(point.y + dy, 0, days - 1) })
  }

  return (
    <>
      <div className={styles.bar}>
        <div className={styles.group}>
          <span>{deviation ? 'Δ ' : ''}{deviation && unit === '%' ? 'pp' : unit}</span>
          <input type="number" aria-label="Colour scale minimum" step="any" placeholder={fmt(defaults[0])} value={bounds[0]} onChange={e => setBounds([e.target.value, bounds[1]])} />
          <span className={styles.gradient} style={{ background: 'linear-gradient(to right,' + (deviation ? DIFFERENCE : INFERNO).join(',') + ')' }} />
          <input type="number" aria-label="Colour scale maximum" step="any" placeholder={fmt(defaults[1])} value={bounds[1]} onChange={e => setBounds([bounds[0], e.target.value])} />
          <label><input type="checkbox" checked={log} onChange={e => setLog(e.target.checked)} /> Log</label>
          {bounds.some(Boolean) && <button onClick={() => setBounds(['', ''])}>Reset limits</button>}
          {!valid && <span role="alert">{deviation ? 'Minimum must be below 0 and maximum above 0' : 'Minimum must be below maximum'}</span>}
        </div>
        <div className={styles.group}>
          <span><i style={{ background: MISSING }} />No data</span>
          <span><i style={{ background: FUTURE }} />Future</span>
          <span>Updated {utc(updated / 1000).slice(11)} UTC</span>
          {error && <button role="alert" onClick={refresh}>Could not update. Retry</button>}
        </div>
      </div>
      <div className={styles.plot}>
        <div className={styles.dates}>
          {Array.from({ length: labels }, (_, i) => {
            const y = Math.round((days - 1) * i / (labels - 1))
            return <span key={y} style={{ top: yPct(y) }}>{dayLabel(dates[y])}</span>
          })}
        </div>
        <div className={styles.field} style={{ height }}>
          <canvas ref={canvas} width={width} height={days} tabIndex={0}
            aria-label="Receiver history in UTC. Use arrows to inspect, Enter for the day’s line and Escape to reset zoom."
            onPointerDown={e => {
              if (e.button !== 0) return
              e.currentTarget.setPointerCapture(e.pointerId)
              setDrag({ ...locate(e), clientX: e.clientX })
              setCursor(locate(e))
            }}
            onPointerMove={e => setCursor(locate(e))}
            onPointerUp={finish}
            onPointerLeave={() => { if (!drag) setCursor(null) }}
            onPointerCancel={() => { setCursor(null); setDrag(null) }}
            onKeyDown={keyDown} onBlur={() => setCursor(null)}
          />
          {events.map(event => {
            const date = utc(event.ts).slice(0, 10)
            const y = dates.indexOf(date)
            const x = Math.floor((event.ts % 86400) / 60 / bucket)
            if (y < 0 || x < start || x >= end) return null
            return <button key={event.id} className={styles.marker} title={utc(event.ts).replace('T', ' ') + ' UTC · ' + event.label}
              style={{ top: yPct(y), left: xPct(x + 0.5) }} onClick={() => choose({ x, y })} />
          })}
          {cursor && <>
            <span className={styles.vertical} style={{ left: xPct(cursor.x + 0.5) }} />
            <span className={styles.horizontal} style={{ top: yPct(cursor.y) }} />
            {drag && <span className={styles.brush} style={{ left: xPct(Math.min(drag.x, cursor.x)), width: (Math.abs(drag.x - cursor.x) + 1) / width * 100 + '%' }} />}
          </>}
        </div>
        <span>UTC</span>
        <div className={styles.times}>
          {Array.from({ length: ticks + 1 }, (_, i) => {
            const x = start + Math.round(width * i / ticks)
            return <span key={x} style={{ left: xPct(x) }}>{clock(x * bucket)}</span>
          })}
        </div>
      </div>
      <div className={styles.bar}>
        <div className={styles.group} role="status">
          {hovered ? <>
            <strong>{dates[hovered.y]} · {clock(hovered.x * bucket)}–{clock((hovered.x + 1) * bucket)} UTC</strong>
            <span>{future ? 'Future' : value == null ? 'No data' : fmt(value) + ' ' + unit}</span>
            {reference != null && <span>Usual {fmt(reference)} {unit}</span>}
            {delta != null && <span>Δ {delta > 0 ? '+' : ''}{fmt(delta)} {unit === '%' ? 'pp' : unit}</span>}
          </> : 'Select a day to see its line · drag sideways to zoom'}
        </div>
        <div className={styles.group}>
          {zoom && <button onClick={() => setZoom(null)}>Reset zoom</button>}
          <button aria-expanded={trace} onClick={() => setTrace(!trace)}>{trace ? 'Hide' : 'Show'} day</button>
        </div>
      </div>
      {trace && <>
        <div className={styles.group}>
          <strong className={styles.selected}>{day} · {METRICS[metric][0]}</strong>
          <span>Dashed: usual value at this time</span>
        </div>
        <DailyTrace row={rows[rowIndex]} baseline={references[rowIndex]} start={start} end={end} unit={unit} />
      </>}
      <div className={styles.note}>
        {!represented && 'No data for this period.'}
        {represented > 0 && (metric === 'msgs' || metric === 'per_aircraft' || metric === 'signal' || metric.startsWith('df')) &&
          (!data.local_from_ts ? 'Includes MLAT.' :
            Date.parse(dates.at(-1)) < data.local_from_ts * 1000 && 'Before ' + utc(data.local_from_ts).slice(0, 10) + ', includes MLAT.')}
      </div>
      <Annotations events={events} instant={instant} from={dates[0]} refresh={refresh} />
    </>
  )
}

export default memo(function ReceiverRaster({ readsb, noise }) {
  const names = readsb ? [...FROM_READSB, ...(noise ? ['noise'] : [])] : Object.keys(METRICS)
  const [metric, setMetric] = useUrlState('raster', readsb ? 'aircraft' : 'msgs', names)
  const [days, setDays] = useUrlState('raster-days', 90, [7, 30, 90, 180, 365])
  const [bucket, setBucket] = useUrlState('raster-step', 1, [1, 2, 5, 10, 15])
  const [mode, setMode] = useUrlState('raster-scale', 'Auto', Object.keys(SCALES))
  return (
    <section className={styles.card} aria-label="Activity by time of day">
      <div className={styles.bar}>
        <h2>Activity by time of day</h2>
        <div className={styles.group}>
          <select aria-label="Measure" value={metric} onChange={e => setMetric(e.target.value)}>
            {names.map(key => <option key={key} value={key}>{METRICS[key][0]}</option>)}
          </select>
          <select aria-label="Period" value={days} onChange={e => setDays(Number(e.target.value))}>
            {[7, 30, 90, 180, 365].map(n => <option key={n} value={n}>{n} days</option>)}
          </select>
          <select aria-label="Time step" value={bucket} onChange={e => setBucket(Number(e.target.value))}>
            {[1, 2, 5, 10, 15].map(n => <option key={n} value={n}>{n} min</option>)}
          </select>
          <select aria-label="Colour scale" value={mode} onChange={e => setMode(e.target.value)}>
            {Object.entries(SCALES).map(([key, name]) => <option key={key} value={key}>{name}</option>)}
          </select>
        </div>
      </div>
      <RasterField key={[metric, days, bucket].join('/')} days={days} metric={metric} bucket={bucket} mode={mode} />
    </section>
  )
})
