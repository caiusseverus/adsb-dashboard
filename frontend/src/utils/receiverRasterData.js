// Times in the raster protocol are UTC epoch seconds. The persisted cursor can
// trail the wall clock, so advancing the clock alone must never skip a sample.
const DAY = 86400
const midnight = ts => Math.floor(ts / DAY) * DAY

/**
 * A colour range that fits this station: all but the extreme half per cent at each end, so one
 * spike cannot darken everything else. Rounded outwards, so that new minutes rarely change it.
 * Null without any values.
 */
export function autoLimits(rows) {
  const total = rows.reduce((n, row) => n + row.length, 0)
  const every = Math.max(1, Math.floor(total / 20000))
  const read = step => {
    const values = []
    for (let i = 0; i < total; i += step) {
      const value = rows[Math.floor(i / rows[0].length)][i % rows[0].length]
      if (value != null) values.push(value)
    }
    return values.sort((a, b) => a - b)
  }
  // An odd step meets every time of day. With little recorded, read it all.
  let values = read(every + (every + 1) % 2)
  if (values.length < 1000) values = read(1)
  if (!values.length) return null
  const low = values[Math.floor((values.length - 1) * 0.005)]
  const high = values[Math.ceil((values.length - 1) * 0.995)]
  if (low === high) return [low - 1, high + 1]
  const size = 10 ** Math.floor(Math.log10((high - low) / 5))
  const tidy = n => +n.toPrecision(12)
  return [tidy(Math.floor(low / size) * size), tidy(Math.ceil(high / size) * size)]
}

function dayStats(row, reference) {
  let low = Infinity, high = -Infinity, deviation = 0
  for (let x = 0; x < row.length; x++) {
    const value = row[x]
    if (value == null) continue
    low = Math.min(low, value)
    high = Math.max(high, value)
    if (reference[x] != null) deviation = Math.max(deviation, Math.abs(value - reference[x]))
  }
  return { low, high, deviation }
}

// Prior days enter/leave the reference at midnight. Recompute from resident
// rows then, or when a late sample changes a prior day, without fetching it.
function historicalMedians(rows, splits, width) {
  const legacy = [], local = []
  const median = values => {
    if (!values.length) return null
    values.sort((a,b) => a-b)
    const m = Math.floor(values.length / 2)
    return values.length % 2 ? values[m] : (values[m-1] + values[m]) / 2
  }
  for (let x = 0; x < width; x++) {
    const older = [], newer = []
    for (let y = 1; y < rows.length; y++) {
      const v = rows[y][x]
      if (v != null) (x < splits[y] ? older : newer).push(v)
    }
    legacy.push(median(older))
    local.push(median(newer))
  }
  return { legacy, local }
}

function prepare(data, rebuild) {
  const width = 1440 / data.bucket
  const step = data.bucket * 60
  const boundary = data.local_from_ts == null ? Infinity : Math.floor(data.local_from_ts / step) * step
  const splits = data.dates.map(day => (boundary - Date.parse(day) / 1000) / step)
  const { legacy, local } = rebuild ? historicalMedians(data.rows, splits, width)
    : { legacy: data.legacy_baseline ?? data.baseline, local: data.local_baseline ?? data.baseline }
  const references = splits.map(x => x <= 0 ? local : x >= width ? legacy : legacy.slice(0,x).concat(local.slice(x)))
  const stats = data.rows.map((row, i) => dayStats(row, references[i]))
  return { ...data, references, stats, dirty: null }
}

export function mergeRaster(previous, payload, days, bucket) {
  const width = 1440 / bucket
  const step = bucket * 60
  const now = payload?.now ?? Math.floor(Date.now()/1000)
  if (!Array.isArray(payload?.changes)) {
    if (!Array.isArray(payload?.dates) || payload.dates.length !== days || payload.rows?.length !== days
      || !payload.rows.every(row => Array.isArray(row) && row.length === width)
      || !Array.isArray(payload.baseline) || payload.baseline.length !== width) {
      throw new Error('Unexpected raster dimensions')
    }
    return prepare({ ...payload, bucket, now }, false)
  }
  if (!previous || payload.bucket !== bucket || payload.metric !== previous.metric ||
      !Number.isFinite(payload.now) || !Number.isFinite(payload.cursor)) {
    throw new Error('Invalid raster update')
  }
  const today = midnight(now)
  const shift = (today - midnight(previous.now)) / DAY
  if (shift < 0 || shift >= days) throw new Error('Raster calendar changed')
  const dates = previous.dates.slice(0, days - shift)
  const rows = previous.rows.slice(0, days - shift)
  for (let i = shift - 1; i >= 0; i--) {
    dates.unshift(new Date((today - i * DAY) * 1000).toISOString().slice(0, 10))
    rows.unshift(Array(width).fill(null))
  }
  let rebuild = shift > 0 || previous.local_from_ts !== payload.local_from_ts
  let left = width, right = 0
  for (const [ts, value] of payload.changes) {
    const y = (today - midnight(ts)) / DAY
    const x = (ts % DAY) / step
    if (!rows[y] || !Number.isInteger(x) || (value != null && !Number.isFinite(value))) {
      throw new Error('Invalid raster cell')
    }
    if (rows[y][x] === value) continue
    if (rows[y] === previous.rows[y + shift]) rows[y] = rows[y].slice()
    rows[y][x] = value
    if (y > 0) rebuild = true
    left = Math.min(left, x)
    right = Math.max(right, x + 1)
  }
  const { changes, ...metadata } = payload
  const next = { ...previous, ...metadata, rows, dates }
  if (rebuild) return prepare(next, true)

  // Paint newly elapsed gaps even when the receiver hasn't supplied data.
  const was = Math.floor((previous.now - today) / step)
  const is = Math.floor((now - today) / step)
  if (was !== is) {
    left = Math.min(left, Math.min(was, is) + 1)
    right = Math.max(right, Math.max(was, is) + 1)
  }
  if (rows[0] !== previous.rows[0]) {
    next.stats = previous.stats.slice()
    next.stats[0] = dayStats(rows[0], next.references[0])
  }
  next.dirty = { left, right, previousRows: previous.rows }
  return next
}
