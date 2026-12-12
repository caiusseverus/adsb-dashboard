import { elevDeg } from './skyGeometry.js'

export const SIGNAL_LIMITS = [-45, 0]
export const SKY_PALETTE = ['#4556b8', '#268ad1', '#23c3bc', '#b4dd63', '#ffbf47']
export const MISSING_COLOR = '#7d8590'

function percentile(sorted, fraction) {
  if (!sorted.length) return null
  const i = (sorted.length - 1) * fraction
  const lower = Math.floor(i)
  return sorted[lower] + (i - lower) * (sorted[Math.ceil(i)] - sorted[lower])
}

export function skyColor(fraction) {
  const index = Math.max(0, Math.min(1, fraction)) * (SKY_PALETTE.length - 1)
  const lo = Math.floor(index)
  const hi = Math.ceil(index)
  const channels = [1, 3, 5].map(offset => {
    const a = parseInt(SKY_PALETTE[lo].slice(offset, offset + 2), 16)
    const b = parseInt(SKY_PALETTE[hi].slice(offset, offset + 2), 16)
    return Math.round(a + (b - a) * (index - lo))
  })
  return 'rgb(' + channels.join(',') + ')'
}

const colors = Array.from({length: 256}, (_, i) => skyColor(i / 255))
export function signalColor(value, limits) {
  if (!Number.isFinite(value)) return MISSING_COLOR
  const t = (value - limits[0]) / (limits[1] - limits[0])
  return colors[Math.max(0, Math.min(255, Math.round(t * 255)))]
}

export function analyzeSky(points, receiverAltFt) {
  const cells = new Map()
  const dots = []
  const signals = []
  const sectors = ['N','NE','E','SE','S','SW','W','NW'].map(label =>
    ({ label, signals: [], count: 0 }))
  const edges = [0, 2, 5, 10, 15, 30, 45, 60, 75, 90]
  const bands = edges.slice(1).map((upper, i) => ({ label: edges[i] + '–' + upper + '°', count: 0 }))
  let peak = 0
  for (const [bearing, range, altitude, signal] of points) {
    const elevation = elevDeg(altitude, range, receiverAltFt)
    if (elevation == null || elevation < 0 || !Number.isFinite(bearing)) continue
    const az = ((bearing % 360) + 360) % 360
    const x = Math.floor(az / 2) * 2
    const y = Math.min(89, Math.floor(elevation))
    const key = x * 90 + y
    if (!cells.has(key)) cells.set(key, { x, y, count: 0, signals: [] })
    const cell = cells.get(key)
    peak = Math.max(peak, ++cell.count)
    const sector = sectors[Math.floor((az + 22.5) / 45) % 8]
    sector.count++
    const band = edges.findIndex(edge => edge > elevation)
    bands[band === -1 ? bands.length - 1 : band - 1].count++
    if (Number.isFinite(signal)) {
      cell.signals.push(signal)
      sector.signals.push(signal)
      signals.push(signal)
    }
    dots.push({ az, elevation, signal })
  }
  for (const bucket of [...cells.values(), ...sectors]) {
    bucket.signals.sort((a, b) => a - b)
    bucket.median = percentile(bucket.signals, .5)
  }
  signals.sort((a, b) => a - b)
  const low = percentile(signals, .05), high = percentile(signals, .95)
  return { dots, cells, peak, bands, sectors, relative: low < high ? [low, high] : null }
}

// Build once per history/scale change. The live draw loop only copies the bitmap.
export function historyBitmap(analysis, mode, limits, width, height, maxElev, scale) {
  if (!analysis) return null
  const canvas = document.createElement('canvas')
  canvas.width = width
  canvas.height = height
  const ctx = canvas.getContext('2d')
  const y = elev => height * (1 - scale(elev / maxElev))
  if (mode === 'dots') {
    ctx.globalAlpha = .65
    for (const dot of analysis.dots) {
      if (dot.elevation > maxElev) continue
      ctx.fillStyle = signalColor(dot.signal, limits)
      ctx.beginPath()
      ctx.arc(dot.az * width / 360, y(dot.elevation), 1.5, 0, Math.PI * 2)
      ctx.fill()
    }
  } else {
    ctx.globalAlpha = .8
    for (const cell of analysis.cells.values()) {
      if (cell.y >= maxElev) continue
      ctx.fillStyle = mode === 'density'
        ? skyColor(Math.log1p(cell.count) / Math.log1p(analysis.peak))
        : signalColor(cell.median, limits)
      const left = Math.round(cell.x * width / 360)
      const top = Math.round(y(cell.y + 1))
      ctx.fillRect(left, top, Math.round((cell.x + 2) * width / 360) - left, Math.round(y(cell.y)) - top)
    }
  }
  return canvas
}
