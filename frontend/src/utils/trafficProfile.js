export const DAY = 86400
export const utcDay = start => new Date(start * 1000).toISOString().slice(0, 10)
export const utcTime = start => new Date(start * 1000).toISOString().slice(11, 16)

export function summarize(rows, start, duration) {
  let minutes = 0, aircraft = 0, peak = 0, military = 0, rates = 0
  for (const row of rows) {
    if (row.start < start || row.start >= start + duration) continue
    minutes += row.minutes
    aircraft += row.aircraft
    peak = Math.max(peak, row.peak)
    military += row.military
    rates += row.rate_sum
  }
  if (!minutes) return null
  return { minutes, mean: aircraft / minutes, peak, rate: rates / minutes,
    military: military / minutes, perAircraft: aircraft ? rates / aircraft : null,
    completeness: minutes * 6000 / duration }
}

export function median(values) {
  const sorted = values.filter(Number.isFinite).sort((a, b) => a - b)
  if (!sorted.length) return null
  const i = Math.floor(sorted.length / 2)
  return (sorted[i] + sorted[(sorted.length - 1) >> 1]) / 2
}

// Use only well-observed periods for comparisons. Keep actual partial data visible.
export function compareWindow(rows, start, duration, mode) {
  const offsets = mode === 'typical' ? [7, 14, 21, 28] : [Number(mode)]
  const samples = offsets.map(days => summarize(rows, start - days * DAY, duration))
    .filter(value => value?.completeness >= 90)
  const actual = summarize(rows, start, duration)
  const baseline = {}
  for (const key of Object.keys(samples[0] ?? {})) {
    baseline[key] = median(samples.map(sample => sample[key]))
  }
  return { actual, baseline, count: samples.length }
}

// Aggregate the preceding four complete weeks by weekday and UTC hour.
export function weekdayProfile(rows, midnight, metric) {
  const samples = Array.from({ length: 168 }, () => [])
  const byHour = new Map()
  for (const row of rows) {
    if (row.start >= midnight || row.start < midnight - 28 * DAY) continue
    const hour = Math.floor(row.start / 3600) * 3600
    if (!byHour.has(hour)) byHour.set(hour, [])
    byHour.get(hour).push(row)
  }
  for (const [hour, records] of byHour) {
    const period = summarize(records, hour, 3600)
    if (period.completeness < 90 || period[metric] == null) continue
    const date = new Date(hour * 1000)
    const index = ((date.getUTCDay() + 6) % 7) * 24 + date.getUTCHours()
    samples[index].push(period[metric])
  }
  return samples.map(values => ({ count: values.length, value: median(values) }))
}

export function unusualHours(hours) {
  return hours.flatMap(({actual, baseline, count}, hour) => {
    if (count < 3 || !actual || actual.completeness < 90) return []
    const change = actual.mean - baseline.mean
    if (Math.abs(change) < Math.max(10, baseline.mean * .3)) return []
    return [{hour, change}]
  }).sort((a, b) => Math.abs(b.change) - Math.abs(a.change))
}
