const SECOND = 1_000_000
const ROLLING_US = 15 * SECOND
const GAP_US = 10 * SECOND
const SUPPORT_US = 5 * SECOND
const MIN_BAND = 10
const signed = degrees => ((degrees % 360 + 540) % 360) - 180

function percentile(sorted, fraction) {
  const index = (sorted.length - 1) * fraction
  const lower = Math.floor(index)
  return sorted[lower] + (sorted[Math.ceil(index)] - sorted[lower]) * (index - lower)
}

function quantiles(rows, first, last) {
  let values = rows.slice(first, last + 1).map(row => signed(row.residual_deg)).sort((a, b) => a - b)
  // Cut the circle in the largest empty arc so a cluster straddling north
  // or ±180° stays together. Shift all three percentiles by the same turn.
  if (values.at(-1) - values[0] > 180) {
    let gap = 360 + values[0] - values.at(-1)
    let cut = 0
    for (let i = 1; i < values.length; i++) {
      if (values[i] - values[i - 1] > gap) {
        gap = values[i] - values[i - 1]
        cut = i
      }
    }
    if (cut) values = values.slice(cut).concat(values.slice(0, cut).map(v => v + 360))
  }
  const centre = percentile(values, 0.5)
  const shift = centre >= 180 ? 360 : 0
  return {
    count: values.length,
    median: centre - shift,
    p05: values.length >= MIN_BAND ? percentile(values, 0.05) - shift : null,
    p95: values.length >= MIN_BAND ? percentile(values, 0.95) - shift : null,
  }
}

function rollingTrend(rows, resets) {
  const points = []
  let first = 0
  let segment = 0
  let reset = 0
  for (let i = 0; i < rows.length; i++) {
    const timeUs = rows[i].beam_center_us
    const nextUs = rows[i + 1]?.beam_center_us
    while (resets[reset] <= timeUs) reset++
    const boundary = nextUs - timeUs >= GAP_US || resets[reset] <= nextUs
    // Draw at the final observation in each occupied second, never at
    // synthetic times after the feed stops. Preserve both sides of resets.
    if (boundary || Math.floor(nextUs / SECOND) !== Math.floor(timeUs / SECOND)) {
      while (rows[first].beam_center_us < timeUs - ROLLING_US) first++
      const stats = quantiles(rows, first, i)
      const previous = points.at(-1)
      if (previous?.segment === segment && Math.abs(previous.median - stats.median) > 180) segment++
      points.push({ timeUs, segment, ...stats })
    }
    if (boundary) {
      first = i + 1
      segment++
    }
  }
  return points
}

// Input is the retained burst history before any screen-width reduction.
// The nearest two-degree bins cover the fit gate, with tails for overflow.
export function buildAlignmentTrend(rows, { windowStartUs, windowEndUs, selectedIcao, resetTimesUs = [] }) {
  const acceptedRows = []
  const aircraft = new Set()
  const resets = resetTimesUs.filter(Number.isFinite)
  const histogram = Array.from({ length: 38 }, (_, index) => ({
    lo: index === 0 ? -180 : 2 * index - 38,
    hi: index === 37 ? 180 : 2 * index - 36,
    count: 0,
  }))
  const support = []
  let excluded = 0
  let recomputedCount = 0
  let resetting = false
  const ordered = rows.filter(row => Number.isFinite(row?.beam_center_us)
    && row.beam_center_us >= windowStartUs && row.beam_center_us <= windowEndUs
    && (!row.event_kind || row.event_kind === 'burst'))
    .sort((a, b) => a.beam_center_us - b.beam_center_us)
  for (const row of ordered) {
    const timeUs = row.beam_center_us
    if (row.refinement_reset_rebase_active && !resetting) resets.push(timeUs)
    resetting = Boolean(row.refinement_reset_rebase_active)
    if (selectedIcao && selectedIcao !== row.icao) continue
    if (row.recomputed) {
      recomputedCount++
      continue
    }
    const startUs = Math.floor(timeUs / SUPPORT_US) * SUPPORT_US
    let bucket = support.at(-1)
    if (bucket?.startUs !== startUs) {
      bucket = { startUs, endUs: startUs + SUPPORT_US, accepted: 0, excluded: 0, aircraft: new Set() }
      support.push(bucket)
    }
    if (row.icao) {
      aircraft.add(row.icao)
      bucket.aircraft.add(row.icao)
    }
    if (row.fit_eligible && row.sync_update_eligible && Number.isFinite(row.residual_deg)) {
      acceptedRows.push(row)
      bucket.accepted++
      const index = Math.floor((signed(row.residual_deg) + 36) / 2) + 1
      histogram[Math.max(0, Math.min(index, histogram.length - 1))].count++
    } else {
      bucket.excluded++
      excluded++
    }
  }
  return {
    points: rollingTrend(acceptedRows, resets.sort((a, b) => a - b)),
    histogram,
    support: support.map(bucket => ({ ...bucket, aircraft: bucket.aircraft.size })),
    acceptedRows,
    accepted: acceptedRows.length,
    excluded,
    aircraft: aircraft.size,
    recomputedCount,
  }
}
