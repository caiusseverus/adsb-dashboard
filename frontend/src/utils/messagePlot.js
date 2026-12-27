import { metrics } from './messageMetrics.js'
import { NEUTRAL } from './theme.js'
import { messageFieldPointColour, onSector, sectorEnd } from './messageField.js'

export const inward = key => key === 'signal' || key === 'elevation'

export const presets = [
  ['Bearing over time', 'time', 'bearing'],
  ['Reception map', 'bearing', 'range', 'polar', 'signal'],
  ['Bearing and range', 'bearing', 'range'],
  ['Bearing and signal', 'bearing', 'signal'],
  ['Range and signal', 'range', 'signal', 'cartesian', 'bearing'],
  ['Signal over time', 'time', 'signal'],
  ['Range over time', 'time', 'range'],
  ['Radar code over time', 'time', 'iid', 'cartesian', 'bearing'],
  ['Radar sweep', 'bearing', 'time', 'polar', 'iid'],
  ['Directional reception', 'bearing', 'signal', 'polar'],
  ['Signal by range and altitude', 'range', 'signal', 'cartesian', 'altitude'],
  ['Reception by elevation', 'bearing', 'elevation', 'polar', 'signal'],
  ['Altitude coverage', 'bearing', 'range', 'polar', 'altitude'],
  ['Ground speed by track', 'track', 'speed', 'polar', 'altitude'],
  ['Climb and descent', 'time', 'verticalRate', 'cartesian', 'altitude'],
  ['Message intervals', 'time', 'interval', 'cartesian', 'df'],
  ['Signal by slant range', 'slant', 'signal', 'cartesian', 'elevation'],
  ['Messages by bearing', 'bearing', 'rate', 'histogram'],
  ['Messages by range', 'range', 'rate', 'histogram'],
].map(([label, x, y, projection = 'cartesian', colour = 'df']) =>
  ({ label, settings: { x, y, projection, colour, reverse: projection === 'polar' && inward(y) } }))

export function restorePlot(saved, defaults) {
  if (!saved) return defaults
  const { mode, ...rest } = saved
  if (mode) {
    const [a, b] = mode.split('-')
    rest.x = b === 'time' ? b : a
    rest.y = b === 'time' ? a : b
    if (b === 'rate') rest.projection = 'histogram'
    rest.reverse = rest.projection === 'polar' && rest.y === 'signal'
  }
  const { x, y, projection, colour } = rest
  if (!Object.hasOwn(metrics, colour) || !Object.hasOwn(metrics, x) || metrics[x].colourOnly) return defaults
  if (projection === 'polar' ? !metrics[x].angle || !metrics[y]?.radius :
    projection === 'histogram' ? !['bearing', 'range'].includes(x) || y !== 'rate' :
    projection !== 'cartesian' || !metrics[y]?.read || metrics[y].colourOnly || x === y) return defaults
  return { ...defaults, ...rest }
}

// Round outwards in coarse steps so new messages seldom shift a live axis.
// Keep zero in view and centre the vertical rate scale on level flight.
function motionBounds(key, events) {
  const { read } = metrics[key]
  let low = 0
  let high = key === 'elevation' ? 90 : 0
  for (const event of events) {
    const value = read(event)
    if (value < low) low = value
    if (value > high) high = value
  }
  const step = { altitude: 5000, speed: 100, verticalRate: 1000, slant: 25, elevation: 5 }[key]
    ?? 10 ** Math.floor(Math.log10(high || 1))
  const min = Math.floor(low / step) * step
  const max = Math.max(step, Math.ceil(high / step) * step)
  if (key === 'verticalRate') return [Math.min(min, -max), Math.max(max, -min)]
  return [min, max]
}

export function plotAxis(key, settings, frame, range) {
  const { label, unit, format, read } = metrics[key]
  const value = e => read(e, frame.renderNowUs)
  if (format) {
    const values = [...new Set(frame.events.map(value))].sort((a, b) => a - b)
    const lanes = new Map(values.map((v, i) => [v, (i + 0.5) / values.length]))
    return { key, label, labels: values.map(format), fraction: e => lanes.get(value(e)) }
  }
  const { minBearing, maxBearing, seconds, minSignal, projection, reverse } = settings
  const auto = {
    bearing: [minBearing, sectorEnd(minBearing, maxBearing)],
    track: [settings.minTrack ?? 0, sectorEnd(settings.minTrack ?? 0, settings.maxTrack ?? 360)],
    signal: [minSignal || Math.floor(frame.weakest), 0], time: [0, seconds],
    range: [0, settings.maxRange || range], age: [0, settings.maxAge || Math.max(1, Math.ceil(frame.ageMax))],
  }
  const [min, max] = settings.bounds[key] ?? auto[key] ?? motionBounds(key, frame.events)
  const flipped = projection === 'polar' ? reverse : key === 'time'
  const wrap = metrics[key].angle && max > 360
  return {
    key, label: label + ' (' + unit + ')', unit, min, max,
    tick(f) {
      const v = min + (flipped ? 1 - f : f) * (max - min)
      return String(Number((wrap ? v % 360 : v).toFixed(key === 'interval' ? 6 : 3)))
    },
    fraction(e) {
      const v = value(e)
      const f = ((wrap ? onSector(v, min, max) : v) - min) / (max - min)
      return flipped ? 1 - f : f
    },
  }
}

// Sample a fixed viridis ramp once so colour does not drift with the visible traffic.
const stops = [0x440154, 0x482878, 0x3e4989, 0x31688e, 0x26828e, 0x1f9e89, 0x35b779, 0x6ece58, 0xb5de2b, 0xfde725]
const ramp = Array.from({ length: 361 }, (_, i) => {
  const a = Math.min(8, Math.floor(i / 40))
  const rgb = [16, 8, 0].map(shift => {
    const start = (stops[a] >> shift) & 255
    return Math.round(start + (((stops[a + 1] >> shift) & 255) - start) * (i / 40 - a))
  })
  return 'rgb(' + rgb.join(',') + ')'
})
const wheel = ramp.map((_, i) => 'hsl(' + (i % 360) + ', 80%, 62%)')

export function colourScale(settings) {
  const { colour, colours, fixed, seconds } = settings
  const metric = metrics[colour]
  if (colour === 'fixed') return { point: () => fixed }
  if (metric.unit) {
    const [min, max] = colours[colour] ?? metric.colour ?? [0, seconds]
    const palette = metric.angle ? wheel : ramp
    return { min, max, palette, point(e, now) {
      const v = metric.read(e, now)
      return Number.isFinite(v) ? palette[Math.max(0, Math.min(360, Math.round((v - min) * 360 / (max - min))))] : NEUTRAL
    } }
  }
  const cache = new Map()
  return { point(e) {
    const v = metric.read(e)
    if (v == null || v === '') return NEUTRAL
    if (!cache.has(v)) {
      const paint = colour === 'icao' ? wheel[Math.floor(parseInt(v, 16) * 137.508) % 360] :
        colour === 'length' ? (v === 14 ? '#38cbbc' : '#ffb44d') : messageFieldPointColour(e, colour)
      cache.set(v, paint ?? NEUTRAL)
    }
    return cache.get(v)
  } }
}
