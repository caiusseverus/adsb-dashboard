import { memo, useEffect, useRef, useState } from 'react'
import { SECTORS } from '../utils/sweepResiduals'
import styles from './SweepResidualPanel.module.css'

const ms = n => Number.isFinite(n) ? n.toFixed(1) + ' ms' : '—'
const sectorName = i => i * 15 + '°–' + (i + 1) * 15 + '°'
const clamp = n => Math.min(1, Math.max(-1, n))
const shade = n => {
  const [r, g, b] = n < 0 ? [64, 163, 255] : [255, 116, 79]
  const k = Math.abs(clamp(n))
  return 'rgb(' + [r, g, b].map((c, i) => Math.round([44, 63, 75][i] * (1 - k) + c * k)).join(',') + ')'
}

function describe(cell, raw) {
  if (!cell) return 'No observations'
  return [
    ms(raw ? cell.raw : cell.median),
    cell.count + ' bursts',
    cell.aircraft + ' aircraft',
    Math.round(cell.minNm) + '–' + Math.round(cell.maxNm) + ' nm',
    cell.aircraft < 2 ? 'Limited support' : null,
  ].filter(Boolean).join(' · ')
}

const LEFT = 58
const TOP = 24
const ROW = 13

export const SweepHeatmap = memo(function SweepHeatmap({ rows, limit }) {
  const ref = useRef(null)
  const [width, setWidth] = useState(0)
  const [raw, setRaw] = useState(false)
  const [cursor, setCursor] = useState(null)
  const height = TOP + ROW * rows.length
  const column = (width - LEFT - 8) / SECTORS
  const row = cursor && rows[cursor.y]
  const label = row ? 'Sweep ' + row.frameIndex + ' · ' + sectorName(cursor.x) + ' · ' +
    describe(row.cells[cursor.x], raw) : 'Point at a cell or focus the chart and use the arrow keys to inspect it.'
  useEffect(() => {
    const resize = new ResizeObserver(([entry]) => setWidth(entry.contentRect.width))
    resize.observe(ref.current)
    return () => resize.disconnect()
  }, [])
  useEffect(() => {
    if (column <= 0) return
    const canvas = ref.current
    const ratio = Math.min(3, devicePixelRatio)
    if (canvas.width !== Math.round(width * ratio)) canvas.width = Math.round(width * ratio)
    if (canvas.height !== Math.round(height * ratio)) canvas.height = Math.round(height * ratio)
    const ctx = canvas.getContext('2d')
    ctx.setTransform(ratio, 0, 0, ratio, 0, 0)
    ctx.clearRect(0, 0, width, height)
    ctx.font = '11px system-ui'
    ctx.fillStyle = '#aec0d3'
    for (let i = 0; i <= SECTORS; i += width > 640 ? 3 : 6) {
      ctx.textAlign = i === SECTORS ? 'right' : i === 0 ? 'left' : 'center'
      ctx.fillText(['N 0°', 'NE', 'E 90°', 'SE', 'S 180°', 'SW', 'W 270°', 'NW', '360°'][i / 3],
        LEFT + i * column, 15)
    }
    ctx.textAlign = 'right'
    rows.forEach((sweep, j) => {
      const y = TOP + j * ROW
      ctx.fillStyle = '#a4b4c4'
      if (j && sweep.frameIndex > rows[j - 1].frameIndex + 1) {
        ctx.fillStyle = '#e8bd71'
        ctx.fillRect(LEFT, y - 1, column * SECTORS, 1)
      }
      ctx.fillText('#' + sweep.frameIndex, LEFT - 6, y + 10, LEFT - 8)
      sweep.cells.forEach((cell, i) => {
        if (!cell) return
        const x = LEFT + column * i
        ctx.fillStyle = shade((raw ? cell.raw : cell.median) / limit)
        ctx.fillRect(x, y, column - 1, ROW - 1)
        if (cell.aircraft < 2) {
          ctx.fillStyle = '#ffffffa0'
          ctx.fillRect(x + column / 2 - 1, y + ROW / 2 - 1, 2, 2)
        }
      })
    })
  }, [width, height, column, rows, raw, limit])

  function move(e) {
    const box = ref.current.getBoundingClientRect()
    const x = Math.floor((e.clientX - box.left - LEFT) / column)
    const y = Math.floor((e.clientY - box.top - TOP) / ROW)
    if (x >= 0 && x < SECTORS && rows[y] && (x !== cursor?.x || y !== cursor?.y)) setCursor({ x, y })
  }
  function key(e) {
    const delta = { ArrowUp: [0, -1], ArrowDown: [0, 1], ArrowLeft: [-1, 0], ArrowRight: [1, 0] }[e.key]
    if (!delta) return
    e.preventDefault()
    setCursor({
      x: Math.min(SECTORS - 1, Math.max(0, (cursor?.x ?? 0) + delta[0])),
      y: Math.min(rows.length - 1, Math.max(0, (cursor?.y ?? 0) + delta[1])),
    })
  }
  return (
    <div className={styles.matrix}>
      <div className={styles.header}>
        <strong>Completed sweeps by bearing</strong>
        <select aria-label="Heatmap error" value={raw ? 'raw' : 'geometry'} onChange={e => setRaw(e.target.value === 'raw')}>
          <option value="geometry">Sweep median removed</option>
          <option value="raw">Raw arrival error</option>
        </select>
      </div>
      <p>Newest at bottom · Amber line marks skipped sweeps · Blank means no evidence · A dot marks fewer than two aircraft</p>
      <div style={{ position: 'relative' }}>
        <canvas ref={ref} style={{ width: '100%', height, display: 'block' }} tabIndex={0}
          aria-label="Sweep errors by bearing. Use arrow keys to inspect cells."
          onFocus={() => setCursor(c => c ?? { x: 0, y: rows.length - 1 })}
          onPointerMove={move} onPointerDown={move} onKeyDown={key} />
        {row && <span className={styles.cell} style={{ left: LEFT + cursor.x * column, top: TOP + cursor.y * ROW, width: column, height: ROW }} />}
      </div>
      <div className={styles.scale}>Early −{limit} ms <i /> +{limit} ms late</div>
      <p aria-live="polite">{label}</p>
    </div>
  )
})

function xy(angle, radius) {
  const r = angle * Math.PI / 180
  return [Math.sin(r) * radius, -Math.cos(r) * radius]
}

export function PolarResiduals({ sectors, limit }) {
  const [selected, setSelected] = useState(null)
  const radius = value => 81 + 53 * clamp(value / limit)
  return (
    <div className={styles.plot}>
      <h4>Geometry around the radar</h4>
      <p>Zero on the white ring · Early inward · Late outward · Bars show the middle 50%</p>
      <svg className={styles.polar} viewBox="-163 -163 326 326" aria-label="Sector median geometry errors">
        {[-1, 0, 1].map(n => <circle key={n} r={radius(n * limit)} fill="none" stroke={n ? '#384756' : '#cbd6e0'} />)}
        {['N', 'E', 'S', 'W'].map((name, i) => {
          const [x,y] = xy(i * 90, 150)
          return <text key={name} x={x} y={y + 4} fill="#aec0d3" textAnchor="middle">{name}</text>
        })}
        {sectors.map((bin, i) => {
          if (!bin) return null
          const description = sectorName(i) + ' · ' + describe(bin, false)
          return (
            <g key={i} transform={'rotate(' + (i * 15 + 7.5) + ')'} tabIndex={0}
              aria-label={description} onPointerEnter={() => setSelected(i)} onFocus={() => setSelected(i)}>
              <title>{description}</title>
              <line y1={-radius(bin.low)} y2={-radius(bin.high)} stroke="#85a7c5" strokeWidth="3" />
              <circle cy={-radius(bin.median)} r={i === selected ? 6 : 4}
                fill={bin.median < 0 ? '#58a6ff' : '#ff865e'} stroke="#172433" />
            </g>
          )
        })}
      </svg>
      <p>{selected == null ? 'Rings at ±' + limit + ' ms. Missing sectors are left open.' : sectorName(selected) + ' · ' + describe(sectors[selected], false)}</p>
    </div>
  )
}

export function ModelComparison({ comparison, elapsed }) {
  const { baseline, forecast, retrospective } = comparison
  return (
    <div className={styles.comparison}>
      <strong>Model check · {Math.floor(elapsed)} s since freeze</strong>
      {baseline.points.length === 0 ? <p>Waiting for complete later sweeps with a model captured before the first burst.</p> : <>
        <p>{baseline.sweeps.length} common {baseline.sweeps.length === 1 ? 'sweep' : 'sweeps'} · {baseline.points.length} identical burst centres. Only the first two rows test predictions.</p>
        <table>
          <thead><tr><th>Model</th><th>Median |error|</th><th>95th |error|</th><th>Drift (ms/sweep)</th></tr></thead>
          <tbody>{[['Frozen', baseline], ['Before each sweep', forecast], ['Current · retrospective', retrospective]].map(([name, result]) =>
            <tr key={name}><th>{name}</th><td>{ms(result?.medianAbsMs)}</td><td>{ms(result?.p95Ms)}</td>
              <td>{result?.periodErrorMs?.toFixed(2) ?? '—'}</td></tr>)}</tbody>
        </table>
      </>}
    </div>
  )
}
