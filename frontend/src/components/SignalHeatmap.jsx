import { useEffect, useRef, useState } from 'react'
import { Panel, useHistory } from './receiver/Panels'
import styles from './receiver/Receiver.module.css'

// dbfs_bucket is the positive magnitude of readsb dBFS:
// 0 = 0 dBFS (strongest), larger buckets are weaker. Y axis puts 0 dBFS at top.
const NORMAL_CEIL_DB = 50
const PX_PER_DB      = 4
const TIME_AXIS_H    = 22
const YAXIS_W        = 60

function heatColor(t) {
  if (t <= 0) return [11, 12, 16]
  const stops = [
    [0.00, [ 30,  10,  60]],
    [0.15, [ 20,  45, 140]],
    [0.35, [  0, 180, 220]],
    [0.55, [ 60, 220, 120]],
    [0.75, [240, 220,   0]],
    [1.00, [255, 255, 255]],
  ]
  for (let i = 1; i < stops.length; i++) {
    const [t0, c0] = stops[i - 1]
    const [t1, c1] = stops[i]
    if (t <= t1) {
      const f = (t - t0) / (t1 - t0)
      return [
        Math.round(c0[0] + f * (c1[0] - c0[0])),
        Math.round(c0[1] + f * (c1[1] - c0[1])),
        Math.round(c0[2] + f * (c1[2] - c0[2])),
      ]
    }
  }
  return [255, 255, 255]
}

function drawYAxis(canvas, ceilDb) {
  const H = ceilDb * PX_PER_DB
  canvas.height = H
  const ctx = canvas.getContext('2d')
  ctx.fillStyle = '#0b0c10'
  ctx.fillRect(0, 0, YAXIS_W, H)

  ctx.fillStyle = '#a1b1c4'
  ctx.font = '10px monospace'
  ctx.textAlign = 'right'
  ctx.textBaseline = 'middle'

  // Label every 10 dBFS; bucket index equals the magnitude (0=0 dBFS, 20=-20 dBFS, etc.)
  for (let db = 0; db <= ceilDb; db += 10) {
    const y = db * PX_PER_DB
    ctx.fillText(db === 0 ? '0' : `-${db}`, YAXIS_W - 12, y)
    ctx.fillStyle = '#30363d'
    ctx.fillRect(YAXIS_W - 10, y, 8, 1)
    ctx.fillStyle = '#a1b1c4'
  }
}

function drawHeatmap(canvas, data, ceilDb) {
  const { min_ts, minutes, cells } = data
  const W = Math.max(minutes, 1)
  const H = ceilDb * PX_PER_DB

  canvas.width  = W
  canvas.height = H + TIME_AXIS_H

  const ctx = canvas.getContext('2d')
  ctx.fillStyle = '#0b0c10'
  ctx.fillRect(0, 0, W, H + TIME_AXIS_H)

  if (!cells.length) return

  let maxCount = 0
  for (const [,, c] of cells) if (c > maxCount) maxCount = c
  if (maxCount === 0) return

  const imageData = ctx.createImageData(W, H)
  const px = imageData.data

  for (let i = 0; i < px.length; i += 4) {
    px[i] = 11; px[i + 1] = 12; px[i + 2] = 16; px[i + 3] = 255
  }

  for (const [minIdx, dbfsBucket, count] of cells) {
    if (minIdx < 0 || minIdx >= W)           continue
    if (dbfsBucket < 0 || dbfsBucket >= ceilDb) continue

    const t = Math.sqrt(count / maxCount)
    const [r, g, b] = heatColor(t)
    // bucket 0 (0 dBFS) → y=0 (top); bucket increases downward
    const yBase = dbfsBucket * PX_PER_DB
    for (let dy = 0; dy < PX_PER_DB; dy++) {
      const y = yBase + dy
      if (y < 0 || y >= H) continue
      const idx = (y * W + minIdx) * 4
      px[idx] = r; px[idx + 1] = g; px[idx + 2] = b; px[idx + 3] = 255
    }
  }

  ctx.putImageData(imageData, 0, 0)

  // Time axis
  ctx.fillStyle = '#30363d'
  ctx.fillRect(0, H, W, 1)
  ctx.fillStyle = '#a1b1c4'
  ctx.font = '9px monospace'
  ctx.textAlign = 'center'
  ctx.textBaseline = 'top'

  const firstHourTs = Math.ceil(min_ts / 3600) * 3600
  for (let ts = firstHourTs; ts <= min_ts + W * 60; ts += Math.max(1, Math.ceil(minutes / 900)) * 3600) {
    const m = (ts - min_ts) / 60
    if (m < 0 || m >= W) continue
    const label = new Date(ts * 1000).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', timeZone: 'UTC', hourCycle: 'h23' })
    ctx.fillStyle = '#30363d'
    ctx.fillRect(m, H, 1, 4)
    ctx.fillStyle = '#a1b1c4'
    ctx.fillText(label, m, H + 5)
  }
}

export default function SignalHeatmap() {
  const axis = useRef(null)
  const plot = useRef(null)
  const [hours, setHours] = useState(24)
  const resource = useHistory('/api/history/signal_heatmap?hours=' + hours, 300000)
  const data = resource.data
  useEffect(() => {
    if (!data?.cells?.length) return
    drawYAxis(axis.current, NORMAL_CEIL_DB)
    drawHeatmap(plot.current, { ...data, minutes: hours * 60 + 1 }, NORMAL_CEIL_DB)
  }, [data, hours])
  return <Panel title="Signal distribution" resource={resource}
    subtitle="Positioned aircraft samples per minute · 1 dBFS bands · brighter means more samples · UTC"
    controls={<select value={hours} aria-label="Signal history" onChange={e => setHours(+e.target.value)}>
      {[6,12,24,48].map(h => <option key={h} value={h}>{h}h</option>)}
    </select>}>
    {data?.cells?.length ? <div className={styles.signal}>
      <canvas ref={axis} width={YAXIS_W} />
      <canvas ref={plot} aria-label="Signal distribution from zero to minus fifty dBFS" />
    </div> : <p>No signal samples</p>}
  </Panel>
}
