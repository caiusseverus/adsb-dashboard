// The one colour scale of the History charts: dark is few, light is many.
import { BG, LINE, RAISED } from './theme.js'
const STOPS = ['#33135c', '#6a176e', '#a52c60', '#dd513a', '#fca50a', '#fcffa4']
const RGB = STOPS.map(hex => [1, 3, 5].map(i => parseInt(hex.slice(i, i + 2), 16)))

export const NONE = RAISED
export const GRADIENT = 'linear-gradient(to right,' + STOPS.join(',') + ')'
/** The fill for a time that was not recorded, so that it cannot be taken for a zero. */
export const HATCH = `repeating-linear-gradient(135deg, ${LINE} 0 2px, ${BG} 2px 5px)`

export function heatRgb(share) {
  const x = Math.min(1, Math.max(0, share)) * (RGB.length - 1)
  const i = Math.min(Math.floor(x), RGB.length - 2)
  return RGB[i].map((v, c) => Math.round(v + (RGB[i + 1][c] - v) * (x - i)))
}

export function heatColour(value, max) {
  return value > 0 ? 'rgb(' + heatRgb(value / max).join(',') + ')' : NONE
}

/** The top of an axis: the highest value seen, rounded up to a whole step. */
export const ceiling = (highest, step, least) => Math.max(least, Math.ceil((highest + 1) / step) * step)

/**
 * Join one-minute cells [minute, value, aircraft] into the boxes that are drawn. A box holds the
 * busiest of its minutes, counting every aircraft within the box's band.
 */
export function heatBoxes(cells, { minutes, perColumn, band, top }) {
  const columns = Math.ceil(minutes / perColumn), rows = Math.ceil(top / band)
  const perMinute = new Map()
  for (const [minute, value, n] of cells) {
    if (minute < 0 || minute >= minutes || value < 0 || value >= top) continue
    const key = minute * rows + Math.floor(value / band)
    perMinute.set(key, (perMinute.get(key) ?? 0) + n)
  }
  const counts = new Uint16Array(columns * rows)
  let max = 0
  for (const [key, n] of perMinute) {
    const at = (key % rows) * columns + Math.floor(Math.floor(key / rows) / perColumn)
    if (n > counts[at]) counts[at] = n
    if (n > max) max = n
  }
  return { columns, rows, counts, max }
}
