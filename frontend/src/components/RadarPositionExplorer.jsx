import { useId, useMemo, useState } from 'react'
import { fitEllipse, niceTicks } from '../utils/radarDetail'
import { SERIES } from '../utils/radarPosition'
import RadarFitQuality from './RadarFitQuality'
import styles from './RadarPositionExplorer.module.css'

const shapes = ['⬢', '●', '◆', '▲', '■', '★', '⬟']
const signed = n => (Math.round(n) > 0 ? '+' : '') + Math.round(n)
const coords = point => point.map(v => v.toFixed(6)).join(', ')
const timestamp = ts => new Date(ts * 1000).toISOString().slice(0, 19).replace('T', ' ') + ' UTC'
const ticks = (min, max) => niceTicks(min, max, 5).filter(n => n >= min && n <= max)

// Azimuthal equidistant projection about one fixed reference for the entire history.
// A moving origin would hide motion when there is no pin.
function project([lat, lon], [a, b]) {
  const rad = Math.PI / 180
  const x = (lon - b) * rad
  const y = lat * rad
  const u = a * rad
  const east = Math.cos(y) * Math.sin(x)
  const north = Math.cos(u) * Math.sin(y) - Math.sin(u) * Math.cos(y) * Math.cos(x)
  const length = Math.hypot(east, north)
  const distance = 6371000 * Math.atan2(length, Math.sin(u) * Math.sin(y) + Math.cos(u) * Math.cos(y) * Math.cos(x))
  const scale = length ? distance / length : 0
  return { east: east * scale, north: north * scale, distance }
}

function trail(rows, key, position, sampled) {
  return rows.map((row, i) => {
    if (!row[key]) return ''
    const gap = !i || !rows[i - 1][key] || row.new_segment || (!sampled && row.ts - rows[i - 1].ts > 7200)
    return (gap ? 'M' : 'L') + position(row, row[key])
  }).join(' ')
}

function PositionCloud({ rows, index, method, origin, sampled, onSelect }) {
  const clip = useId()
  const [mode, setMode] = useState('20')
  const [showSpread, setSpread] = useState(false)
  const [hover, setHover] = useState(null)
  const row = rows[index]
  const block = rows.slice(mode === 'all' ? 0 : Math.max(0, index - 19), index + 1)
  const centres = SERIES.map(([key]) => row[key]).filter(Boolean)
  const zoom = mode === 'zoom'
  const points = zoom ? [] : block
  const ellipse = showSpread && !zoom && fitEllipse(points.map(({ fit }) => ({
    east_km: fit.east / 1000, north_km: fit.north / 1000,
  })))
  const outline = ellipse ? ellipse.points().map(p => ({ east: p.east_km * 1000, north: p.north_km * 1000 })) : []
  const extent = [...centres, ...points.map(r => r.fit), ...outline]
  const limits = axis => {
    const values = extent.map(p => p[axis])
    const min = Math.min(...values)
    const max = Math.max(...values)
    return zoom ? [(min + max) / 2, (max - min) / 2] : [0, Math.max(-min, max)]
  }
  const [e, width] = limits('east')
  const [n, height] = limits('north')
  const half = Math.max(10, width, height) * 1.1
  const x = v => 260 + (v - e) * 207 / half
  const y = v => 240 - (v - n) * 207 / half
  const xy = p => [x(p.east), y(p.north)]
  const colour = SERIES.find(([key]) => key === method)?.[2]
  const selected = hover ?? row
  const quality = selected.evidence ?? selected.recent
  return (
    <article>
      <div className={styles.bar}>
        <h4>Position relative to {origin}</h4>
        <select aria-label="Fits in view" value={mode} onChange={event => setMode(event.target.value)}>
          <option value="20">Last 20 {sampled ? 'samples' : 'fits'}</option>
          <option value="all">Selected period</option>
          <option value="zoom">Zoom to methods</option>
        </select>
      </div>
      <svg className={styles.cloud} viewBox="0 0 500 500" role="img" aria-label="Fit positions and estimates in metres east and north" onPointerLeave={() => setHover(null)}>
        <defs><clipPath id={clip}><rect x="53" y="33" width="414" height="414" /></clipPath></defs>
        {ticks(e - half, e + half).map(v => <g key={v}>
          <line x1={x(v)} x2={x(v)} y1="33" y2="447" stroke={v ? '#354150' : '#697786'} />
          <text x={x(v)} y="467" textAnchor="middle">{v}</text>
        </g>)}
        {ticks(n - half, n + half).map(v => <g key={v}>
          <line x1="53" x2="467" y1={y(v)} y2={y(v)} stroke={v ? '#354150' : '#697786'} />
          <text x="45" y={y(v) + 4} textAnchor="end">{v}</text>
        </g>)}
        <text x="260" y="18">N</text><text x="480" y="245">E</text>
        <g clipPath={`url(#${clip})`}>
          {ellipse && <polygon points={outline.map(xy).join(' ')} fill="#bc8cff" fillOpacity=".09" stroke="#bc8cff">
            <title>Spread of individual fits, not uncertainty of the centre</title>
          </polygon>}
          {method && <path d={trail(block, method, (_, p) => xy(p), sampled)} fill="none" stroke={colour} strokeWidth="2" />}
          {points.map((r, j) => {
            const age = (j + 1) / points.length
            return <circle key={r.n} cx={x(r.fit.east)} cy={y(r.fit.north)} r={r === row ? 6 : 5}
              fill={`rgb(${89 + 48 * age},${105 + 118 * age},${132 + 105 * age})`} stroke={r === row ? 'white' : '#17232b'}
              onPointerEnter={() => setHover(r)} onPointerLeave={() => setHover(null)} onClick={() => { setHover(null); onSelect(r) }}>
              <title>Fit {r.n} · {timestamp(r.ts)} · {coords(r.raw)}</title>
            </circle>
          })}
          {SERIES.map(([key, name, color], k) => row[key] && (
            <g key={key} transform={`translate(${xy(row[key])})`} fill={color} stroke="#141a21" strokeWidth="1.5" opacity={!method || key === method ? 1 : 0.55}>
              <title>{name} · {coords(row.positions[key])}</title>
              {[<path key="hexagon" d="M-4 -7L4 -7L8 0L4 7L-4 7L-8 0Z" />, <circle key="c" r="7" />, <path key="d" d="M0 -8L8 0L0 8L-8 0Z" />, <path key="t" d="M0 -8L8 6L-8 6Z" />, <rect key="s" x="-6" y="-6" width="12" height="12" />,
                <path key="star" d="M0 -9L2.6 -3L9 -3L4 1L6 8L0 4L-6 8L-4 1L-9 -3L-2.6 -3Z" />,
                <path key="pentagon" d="M0 -8L8 -2L5 7L-5 7L-8 -2Z" />][k]}
            </g>
          ))}
          <path d={`M${x(0)-8} ${y(0)}h16M${x(0)} ${y(0)-8}v16`} stroke="white" strokeWidth="2" pointerEvents="none" />
        </g>
      </svg>
      <div className={styles.bar}>
        {!zoom && <small>Older <span className={styles.ramp} /> Newer</small>}
        <small>✛ {origin} · N ↑ · E → · metres</small>
        {!zoom && <label><input type="checkbox" checked={showSpread} onChange={event => setSpread(event.target.checked)} /> Fit spread</label>}
      </div>
      {!zoom && showSpread && <p>{ellipse ? 'Spread of individual fits shown, not centre uncertainty.' : 'Insufficient variation or fits for a spread ellipse.'}</p>}
      <p className={styles.summary}>Fit {selected.n} · {timestamp(selected.ts)}<br />
        <b>{signed(selected.fit.east)} m E · {signed(selected.fit.north)} m N</b> · {Math.round(selected.fit.distance)} m from {origin}<br />
        {coords(selected.raw)}
        {quality && <> · {quality.bursts} bursts · {quality.period_s.toFixed(6)} s
          {quality.loss_s != null && <> · {(quality.loss_s * 1000).toFixed(2)} ms loss</>}
          {quality.halves_km != null && <> · {Math.round(quality.halves_km * 1000)} m between halves</>}</>}
      </p>
      <RadarFitQuality point={selected} />
      {selected.evidence?.v === 1 && <FitEvidence data={selected.evidence} />}
    </article>
  )
}

function FitEvidence({ data: e }) {
  const windows = [['Search', e.search_s], ['Candidate', e.cohort_s], ['Used', e.support_s]]
  return (
    <details className={styles.summary}>
      <summary>Fit evidence · {e.aircraft} aircraft · {e.sweeps} sweeps</summary>
      <p>{e.stage.replace('_', ' ')} fit · {e.turns} {e.turns === 1 ? 'turn' : 'turns'} per sweep · {e.occurrences} observations<br />
        Bearing coverage {e.arc_deg.toFixed(1)}° · median sweep {e.median_arc_deg.toFixed(1)}°<br />
        Weak / strong sensitivity {e.weak_us_m.toFixed(2)} / {e.strong_us_m.toFixed(2)} µs/m · weak axis {Math.round(e.weak_bearing_deg)}° from north</p>
      <p>Timing residuals · median {(1000 * e.median_residual_s).toFixed(1)} ms · P90 {(1000 * e.p90_residual_s).toFixed(1)} ms<br />
        {(100 * e.capped_fraction).toFixed(1)}% capped · {(100 * e.timing_share).toFixed(1)}% within 60 ms of peers</p>
      <b>Receiver seconds · {e.clock ? `epoch ${e.clock.epoch}` : 'unknown clock'}</b>
      {windows.map(([label, pair]) => pair && <div key={label}>
        {label} {pair[0].toFixed(3)} – {pair[1].toFixed(3)} ({(pair[1] - pair[0]).toFixed(1)} s)
      </div>)}
    </details>
  )
}

function Centres({ row, method, setMethod, origin }) {
  const [copied, setCopied] = useState(null)
  async function copy(value) {
    try {
      await navigator.clipboard.writeText(value)
      setCopied(value)
    } catch {
      window.prompt('Copy latitude and longitude', value)
    }
  }
  let gap = 0
  let pair = ''
  SERIES.forEach(([key, name], i) => {
    for (const [other, label] of SERIES.slice(i + 1)) {
      if (!row[key] || !row[other]) continue
      const { distance } = project(row.positions[key], row.positions[other])
      if (distance > gap) {
        gap = distance
        pair = name + ' and ' + label
      }
    }
  })
  return (
    <article>
      <div className={styles.bar}><h4>Estimated centres</h4><small>Signed offsets in metres</small></div>
      <table>
        <thead><tr><th>Method</th><th>East</th><th>North</th><th>To {origin}</th></tr></thead>
        <tbody>{SERIES.map(([key, name, color], i) => {
          if (!row[key]) return null
          const value = coords(row.positions[key])
          return <tr key={key} className={key === method ? styles.active : undefined}>
            <td>
              <button type="button" style={{ color }} aria-pressed={method === key} onClick={() => setMethod(method === key ? null : key)}>
                {shapes[i]} {name}
              </button>
              <button type="button" className={styles.copy} title="Copy latitude and longitude" aria-label={`Copy ${name} coordinates`} onClick={() => copy(value)}>
                {value} {copied === value ? '✓' : '⧉'}
              </button>
            </td>
            <td>{signed(row[key].east)}</td><td>{signed(row[key].north)}</td><td><b>{Math.round(row[key].distance)} m</b></td>
          </tr>
        })}</tbody>
      </table>
      <p>Widest separation <b>{Math.round(gap)} m</b>{pair && ' · ' + pair}</p>
      <p>Select a method name to toggle its trail. Select coordinates to copy.</p>
    </article>
  )
}

function PositionHistory({ rows, index, method, onSelect, origin, sampled }) {
  const [axis, setAxis] = useState('distance')
  const start = rows[0].ts
  const duration = rows.at(-1).ts - start
  const x = row => duration ? 54 + 535 * (row.ts - start) / duration : 320
  const values = rows.flatMap(row => [row.fit[axis], ...SERIES.map(([key]) => row[key]?.[axis]).filter(Number.isFinite)])
  const marks = niceTicks(Math.min(0, ...values), Math.max(10, ...values))
  const y = v => 167 - 142 * (v - marks[0]) / (marks.at(-1) - marks[0])
  const select = event => {
    const box = event.currentTarget.getBoundingClientRect()
    const target = (event.clientX - box.left) / box.width * 610
    onSelect(rows.reduce((best, r) => Math.abs(x(best) - target) < Math.abs(x(r) - target) ? best : r))
  }
  const dates = duration >= 86400
  return (
    <article>
      <div className={styles.bar}>
        <h4>Position history</h4>
        <select aria-label="History measure" value={axis} onChange={event => setAxis(event.target.value)}>
          <option value="distance">Distance to {origin}</option><option value="east">East offset</option><option value="north">North offset</option>
        </select>
      </div>
      <svg className={styles.series} viewBox="0 0 610 207" role="img" aria-label="Fit and estimate history, metres versus UTC"
        onPointerDown={event => { event.currentTarget.setPointerCapture(event.pointerId); select(event) }}
        onPointerMove={event => { if (event.buttons) select(event) }}>
        {marks.map(v => <g key={v}>
          <line x1="54" x2="589" y1={y(v)} y2={y(v)} stroke={v ? '#34404e' : '#697786'} />
          <text x="46" y={y(v)+4} textAnchor="end">{v}</text>
        </g>)}
        {(duration ? [0, 0.25, 0.5, 0.75, 1] : [0.5]).map(f => {
          const ts = start + duration * f
          return <text key={f} x={x({ ts })} y="192" textAnchor={f === 1 ? 'end' : 'middle'}>
            {timestamp(ts).slice(dates ? 5 : 11, 16)}
          </text>
        })}
        {rows.map(row => <circle key={row.n} cx={x(row)} cy={y(row.fit[axis])} r="2.6" fill="#98bad4" opacity=".75" />)}
        {SERIES.map(([key,, color]) => <g key={key}>
          <path d={trail(rows, key, (r, p) => [x(r), y(p[axis])], sampled)} stroke={color} strokeWidth={key === method ? 3 : 1.8} fill="none" />
          {rows[index][key] && <circle cx={x(rows[index])} cy={y(rows[index][key][axis])} r="3" fill={color} />}
        </g>)}
        <line x1={x(rows[index])} x2={x(rows[index])} y1="13" y2="170" stroke="#c7e7fc" />
        <text x={x(rows[index])} y="11" textAnchor="middle">▼</text>
      </svg>
      <input type="range" min="0" max={rows.length-1} value={index} onChange={event => onSelect(rows[+event.target.value])} aria-label="Select fit" />
      <div className={styles.bar}>
        <small>UTC · ← → Step by fit or drag across history</small>
        <button type="button" onClick={() => onSelect(null)}>Latest fit ↗</button>
      </div>
    </article>
  )
}

export default function RadarPositionExplorer({ data, detail }) {
  const [method, setMethod] = useState(null)
  const [selected, setSelected] = useState(null)
  const rows = useMemo(() => {
    if (!data?.points?.length || !data.points[0].positions) return []
    const centre = data.reference ?? data.points.at(-1).positions.roll20
    const recent = new Map(detail.recent.map(fit => [fit.ts, fit]))
    return data.points.map(p => {
      const offsets = Object.fromEntries(SERIES.filter(([key]) => p.positions[key]).map(([key]) => [key, project(p.positions[key], centre)]))
      return { ...p, ...offsets, raw: p.fit, fit: project(p.fit, centre), recent: recent.get(p.ts) }
    })
  }, [data, detail.recent])
  if (!rows.length) return null
  const found = rows.findIndex(r => r.n === selected)
  const index = found < 0 ? rows.length - 1 : found
  const row = rows[index]
  const origin = data.pinned ? 'pin' : 'latest rolling 20'
  const onSelect = r => setSelected(r === rows.at(-1) ? null : r?.n)
  const shared = { rows, index, origin, method, sampled: data.sampled, onSelect }
  return (
    <section className={styles.panel} aria-label="Position explorer">
      <div className={styles.bar}>
        <b>{timestamp(row.ts)} · Update {row.n} of {data.total}</b>
        <small>{data.sampled && 'Sampled history · '}{data.pinned ? 'Current pin used for display and scoring' : 'No pin · fixed origin at the latest rolling 20 position'}</small>
      </div>
      <div className={styles.layout}>
        <PositionCloud {...shared} />
        <div className={styles.right}>
          <Centres row={row} method={method} setMethod={setMethod} origin={origin} />
          <PositionHistory {...shared} />
        </div>
      </div>
    </section>
  )
}
