import { intervals, metrics } from './messageMetrics.js'
import { NEUTRAL } from './theme.js'

export const MESSAGE_FIELD_RENDER_HOLDBACK_US = 650_000
export const MESSAGE_FIELD_SIGNAL_MIN_DBFS = -45

const TRAFFIC_FILTER_DF_MAP = {
  df11: [11],
  df_surveillance: [11, 4, 5],
  adsb: [17],
  tisb: [18],
  commb: [20, 21],
  surveillance: [4, 5],
  acas: [0, 16],
}
const KNOWN_FILTER_DFS = new Set(Object.values(TRAFFIC_FILTER_DF_MAP).flat())

function matchesTrafficFilter(df, trafficFilter) {
  if (trafficFilter === 'all') return true
  if (trafficFilter === 'other') {
    return !KNOWN_FILTER_DFS.has(df)
  }
  const allowed = TRAFFIC_FILTER_DF_MAP[trafficFilter]
  return Array.isArray(allowed) ? allowed.includes(df) : true
}

function lowerBoundArrival(events, targetArrivalUs) {
  let low = 0
  let high = events.length
  while (low < high) {
    const mid = (low + high) >> 1
    if ((events[mid]?.arrival_us ?? 0) < targetArrivalUs) low = mid + 1
    else high = mid
  }
  return low
}

export function selectMessageFieldEvents({
  events,
  renderNowUs,
  persistenceUs,
  trafficFilter = 'all',
  iidFilter = 'all',
}) {
  const source = events ?? []
  if (!source.length) return []

  const cutoffUs = Math.max(0, renderNowUs - persistenceUs)
  const startIndex = lowerBoundArrival(source, cutoffUs)
  const selected = []

  for (let index = startIndex; index < source.length; index += 1) {
    const ev = source[index]
    if (ev.arrival_us < cutoffUs || ev.arrival_us > renderNowUs) continue
    if (!matchesTrafficFilter(ev.df, trafficFilter)) continue
    if (iidFilter === 'exclude-zero' && ev.iid === 0) continue
    if (iidFilter !== 'all' && iidFilter !== 'exclude-zero' && ev.iid !== iidFilter) continue
    selected.push(ev)
  }

  return selected
}

export function buildActiveIids(events) {
  const values = new Set()
  for (const ev of events ?? []) {
    if (Number.isInteger(ev.iid)) values.add(ev.iid)
  }
  return [...values].sort((a, b) => a - b)
}

function clampMessageFieldSignal(value) {
  if (value == null) return null
  const numeric = Number(value)
  if (!Number.isFinite(numeric)) return null
  return Math.max(MESSAGE_FIELD_SIGNAL_MIN_DBFS, Math.min(0, numeric))
}

const IID_COLOURS = ['#58a6ff', '#3fb950', '#d29922', '#f78166', '#bc8cff', '#39c5bb', '#ff7b72', '#a5d6ff']
// By downlink format. The same on every page that shows single messages.
export const DF_COLOURS = {
  17: '#388bfd',
  18: '#39c5bb',
  11: '#3fb950',
  4: '#d29922',
  5: '#e3b341',
  20: '#bc8cff',
  21: '#d2a8ff',
  0: '#f85149',
  16: '#ff6b6b',
  24: NEUTRAL,
}
// By the server's source class: ADS-B, ADS-R or TIS-B, all-call, other Mode S, anything else.
export const SOURCE_COLOURS = {
  6: DF_COLOURS[17],
  5: DF_COLOURS[18],
  4: DF_COLOURS[11],
  3: DF_COLOURS[20],
  0: NEUTRAL,
}

export function messageFieldPointColour(ev, colourMode) {
  if (colourMode === 'df') {
    return DF_COLOURS[ev.df] ?? NEUTRAL
  }
  if (colourMode === 'source') {
    return SOURCE_COLOURS[ev.source_class] ?? SOURCE_COLOURS[0]
  }
  if (colourMode === 'iid') {
    if (!Number.isInteger(ev.iid)) return NEUTRAL
    return IID_COLOURS[ev.iid] ?? `hsl(${(ev.iid * 137.508) % 360}, 76%, 66%)`
  }
  const signalDbfs = clampMessageFieldSignal(ev.signal_dbfs)
  if (signalDbfs == null) return NEUTRAL
  const normalized = (signalDbfs - MESSAGE_FIELD_SIGNAL_MIN_DBFS) / Math.abs(MESSAGE_FIELD_SIGNAL_MIN_DBFS)
  const hue = 8 + normalized * 120
  const lightness = 48 + normalized * 16
  return `hsl(${hue}, 85%, ${lightness}%)`
}

/** A sector from 350° to 10° crosses north. Its plot runs on past 360°. */
const crossesNorth = (from, to) => from > to
export const sectorEnd = (from, to) => crossesNorth(from, to) ? to + 360 : to
const inSector = (bearing, from, to) =>
  crossesNorth(from, to) ? bearing >= from || bearing <= to : bearing >= from && bearing <= to
/** Where a bearing falls on an axis that starts at `from` and ends at sectorEnd. */
export const onSector = (bearing, from, end) => end > 360 && bearing < from ? bearing + 360 : bearing

export function fieldFrame(view, renderNowUs, settings) {
  const { x, y, projection, mode, bounds = {}, persistenceUs, trafficFilter,
    iidFilter = 'all', icao = '', minSignal, observedOnly = false } = settings
  const window = selectMessageFieldEvents({ events: view.events, renderNowUs, persistenceUs, trafficFilter })
  const events = []
  const iids = new Set()
  const axes = (mode ? mode.split('-') : [x, y]).filter(key => key !== 'rate')
  const required = new Set(axes)
  const filters = []
  for (const { key, read, from, to, lower, upper } of intervals) {
    const a = settings[from] ?? lower
    const b = settings[to] ?? upper
    if (a === lower && b === upper) continue
    required.add(key)
    const lo = a ?? -Infinity
    const hi = b === upper && !metrics[key].angle ? Infinity : b
    filters.push(ev => !inSector(read(ev, renderNowUs), lo, hi))
  }
  const readers = [...required].map(key => metrics[key].read)
  const limits = axes.filter(key => bounds[key] && !(projection === 'polar' && metrics[key].angle)).map(key => ({ read: metrics[key].read, limits: bounds[key] }))
  // The old fixed plots used a hard signal floor. Configurable axes can expand to weaker signals.
  const floor = minSignal ?? (mode && axes.includes('signal') ? MESSAGE_FIELD_SIGNAL_MIN_DBFS : -Infinity)
  let weakest = MESSAGE_FIELD_SIGNAL_MIN_DBFS
  let ageMax = 0
  let clipped = 0
  let strongest = null
  let rangeMax = 0
  let missing = 0
  let outside = 0
  let inferred = 0
  let recent = 0
  for (const ev of window) {
    if (iidFilter === 'exclude-zero' ? ev.iid === 0 : iidFilter !== 'all' && ev.iid !== iidFilter) continue
    if (icao && !ev.icao.startsWith(icao)) continue
    if (observedOnly && (ev.df !== 11 || ev.iid == null)) continue
    if (readers.some(read => !Number.isFinite(read(ev, renderNowUs)))) {
      missing++
      continue
    }
    if ((required.has('signal') && (ev.signal_dbfs < floor || ev.signal_dbfs > 0)) ||
        (filters.length && filters.some(reject => reject(ev)))) {
      outside++
      continue
    }
    if (limits.length && limits.some(({ read, limits: [lo, hi] }) => {
      const v = read(ev, renderNowUs)
      return v < lo || v > hi
    })) {
      clipped++
      continue
    }
    if (ev.signal_dbfs < weakest) weakest = ev.signal_dbfs
    if (ev.position_age_s > ageMax) ageMax = ev.position_age_s
    events.push(ev)
    if (ev.arrival_us > renderNowUs - 1_000_000) recent++
    if (ev.iid != null) {
      iids.add(ev.iid)
      if (ev.df === 4 || ev.df === 5) inferred++
    }
    if (Number.isFinite(ev.range_nm)) rangeMax = Math.max(rangeMax, ev.range_nm)
    if (Number.isFinite(ev.signal_dbfs) && (strongest == null || ev.signal_dbfs > strongest)) strongest = ev.signal_dbfs
  }
  return { events, renderNowUs, strongest, weakest, rangeMax, ageMax, clipped, missing, outside, recent, inferred,
    iids: [...iids].sort((a, b) => a - b) }
}

export const MESSAGE_RATE_BINS = 72

export function rateBins(events, axis, min, max, seconds, count = MESSAGE_RATE_BINS) {
  const bins = new Float64Array(count)
  for (const ev of events) {
    const value = axis === 'bearing' ? onSector(ev.bearing_deg, min, max) : ev.range_nm
    const index = Math.floor((value - min) / (max - min) * count)
    bins[Math.min(count - 1, index)]++
  }
  return bins.map(total => total / seconds)
}

// Receiver estimates can jump between batches. Advance on the browser's
// animation timeline, steering gradually toward the requested holdback.
export function advanceFieldClock(previous, view, now) {
  const { epoch, nowUs, receivedAtMs } = view
  if (receivedAtMs == null) return null
  const target = nowUs + (now - receivedAtMs) * 1000 - MESSAGE_FIELD_RENDER_HOLDBACK_US
  const elapsed = previous ? (now - previous.now) * 1000 : 0
  const reset = !previous || previous.epoch !== epoch ||
    (epoch == null && nowUs < previous.nowUs) || elapsed > 1_000_000
  let renderNowUs = target
  if (!reset) {
    const predicted = previous.renderNowUs + elapsed
    const error = target - predicted
    // Limit speed changes to 3%, even when a late packet arrives.
    const adjustment = Math.max(-0.03, Math.min(0.03, error / 2_000_000))
    renderNowUs = predicted + elapsed * adjustment
  }
  return { epoch, nowUs, now, renderNowUs }
}
