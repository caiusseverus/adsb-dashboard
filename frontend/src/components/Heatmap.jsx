import { useEffect, useMemo, useRef, useState } from 'react'
import { HATCH, heatBoxes, heatRgb, NONE } from '../utils/heatScale'
import { HeatKey } from './HeatKey'
import styles from './Heatmap.module.css'

const HOUR = 3600
const clock = ts => new Date(ts * 1000).toISOString().slice(11, 16)
const day = ts => new Date(ts * 1000).toISOString().slice(0, 10)

/**
 * Aircraft by time and by one measure. `cells` are [minute, value, aircraft] as the server sends
 * them. `top` is the end of the vertical axis, `band` the height of a box, `tick` the distance
 * between its labels and `label` writes one. With `down`, zero is at the top.
 */
export default function Heatmap({ name, data, hours, top, band, tick, label, down = false }) {
  const canvas = useRef(null)
  const [at, setAt] = useState(null)
  const perColumn = Math.max(1, hours / 12)
  const minutes = hours * 60
  const { min_ts: start, cells } = data
  const { columns, rows, counts, max } = useMemo(
    () => heatBoxes(cells, { minutes, perColumn, band, top }), [cells, minutes, perColumn, band, top])
  const rowAt = y => down ? y : rows - 1 - y

  useEffect(() => {
    const ctx = canvas.current.getContext('2d')
    const image = ctx.createImageData(columns, rows)
    const none = [1, 3, 5].map(i => parseInt(NONE.slice(i, i + 2), 16) * 0.6)
    // Where nothing at all was recorded the hatching behind shows, as when the dashboard was off.
    const recorded = Array(columns).fill(false)
    counts.forEach((n, i) => { if (n) recorded[i % columns] = true })
    for (let y = 0; y < rows; y++) for (let x = 0; x < columns; x++) {
      const n = counts[(down ? y : rows - 1 - y) * columns + x]
      image.data.set([...(n ? heatRgb(Math.sqrt(n / max)) : none), recorded[x] ? 255 : 0], (y * columns + x) * 4)
    }
    ctx.putImageData(image, 0, 0)
  }, [columns, rows, counts, max, down])

  const everyHours = Math.ceil(hours / 8)
  const times = []
  for (let ts = Math.ceil(start / HOUR / everyHours) * HOUR * everyHours; ts < start + minutes * 60; ts += everyHours * HOUR) times.push(ts)
  const levels = Array.from({ length: Math.floor(top / tick) + 1 }, (_, i) => i * tick)

  const point = e => {
    const box = canvas.current.getBoundingClientRect()
    const clamp = (share, n) => Math.min(n - 1, Math.max(0, Math.floor(share * n)))
    setAt({ x: clamp((e.clientX - box.left) / box.width, columns), y: clamp((e.clientY - box.top) / box.height, rows) })
  }
  const move = e => {
    const step = { ArrowLeft: [-1, 0], ArrowRight: [1, 0], ArrowUp: [0, -1], ArrowDown: [0, 1] }[e.key]
    if (!step) return
    e.preventDefault()
    const from = at ?? { x: columns - 1, y: Math.floor(rows / 2) }
    setAt({ x: Math.min(columns - 1, Math.max(0, from.x + step[0])), y: Math.min(rows - 1, Math.max(0, from.y + step[1])) })
  }
  const shown = at && at.x < columns && at.y < rows ? at : null
  const row = shown && rowAt(shown.y)
  const n = shown && counts[row * columns + shown.x]
  const from = shown && start + shown.x * perColumn * 60
  return <div className={styles.wrap}>
    <div className={styles.plot}>
      <div className={styles.levels}>
        {levels.map(v => <span key={v} style={{ top: (down ? v : top - v) / top * 100 + '%' }}>{label(v)}</span>)}
      </div>
      <div className={styles.field}>
        <canvas ref={canvas} style={{ background: HATCH }} width={columns} height={rows} tabIndex={0} role="img"
          aria-label={name + ', UTC. Use the arrow keys to read values.'}
          onPointerMove={point} onPointerDown={point} onPointerLeave={e => { if (e.pointerType === 'mouse') setAt(null) }}
          onKeyDown={move} onBlur={() => setAt(null)} />
        {shown && <i className={styles.cursor} style={{ left: (shown.x + 0.5) / columns * 100 + '%', top: (shown.y + 0.5) / rows * 100 + '%' }} />}
      </div>
      <div className={styles.times}>
        {times.map(ts => <span key={ts} style={{ left: (ts - start) / minutes / 60 * 100 + '%' }}>{clock(ts)}</span>)}
      </div>
    </div>
    <div className={styles.foot}>
      <HeatKey max={max} unit="aircraft" gaps="Nothing recorded" />
      <span role="status">{shown
        ? day(from) + ' ' + clock(from) + ' · ' + label(row * band) + ' to ' + label((row + 1) * band) + ' · ' +
          (n ? (perColumn > 1 ? 'up to ' : '') + n : 'no') + ' aircraft'
        : 'Point at the chart to read it'}</span>
    </div>
  </div>
}
