export function formatMinute(minute) {
  return new Date(minute * 60000).toISOString().slice(11, 16)
}

export function buildWindow(history, live, end, minutes) {
  const byMinute = new Map(history.map(row => [row.minute, row]))
  for (const row of live) byMinute.set(row.minute, row)
  return Array.from({ length: minutes }, (_, index) => {
    const minute = end - minutes + index
    const current = byMinute.get(minute)
    const prior = byMinute.get(minute - 1440)
    return {
      minute, mean: current?.mean ?? null, ac: current?.ac_total ?? null,
      military: current?.ac_military ?? null,
      band: current?.min != null && current.max != null ? [current.min, current.max] : null,
      yesterday: prior?.mean ?? null, previousAc: prior?.ac_total ?? null,
    }
  })
}

function average(rows, key) {
  if (!rows.length) return null
  return rows.reduce((sum, row) => sum + row[key], 0) / rows.length
}

export function summarize(rows) {
  const observed = rows.filter(row => row.mean != null)
  const matched = observed.filter(row => row.yesterday != null && row.ac != null && row.previousAc != null)
  const peaks = observed.filter(row => row.band).map(row => row.band[1])
  return {
    count: observed.length, last: observed.at(-1)?.minute,
    mean: average(observed, 'mean'), peak: peaks.length ? Math.max(...peaks) : null,
    paired: matched.length, rate: average(matched, 'mean'), priorRate: average(matched, 'yesterday'),
    aircraft: average(matched, 'ac'), priorAircraft: average(matched, 'previousAc'),
  }
}

export function fiveMinuteChanges(history) {
  // The last bucket is still accumulating. Require two complete, contiguous windows.
  const recent = history.slice(-11, -1)
  const end = history.at(-1)?.minute
  if (recent.length !== 10 || recent.some((r, i) => r.minute !== end - 10 + i)) return {}
  const change = key => recent.every(r => Number.isFinite(r[key]))
    ? average(recent.slice(5), key) - average(recent.slice(0, 5), key)
    : null
  return { aircraft: change('ac_total'), messages: change('mean') }
}

export function signed(value) {
  if (value == null) return '—'
  const rounded = Number(value.toFixed(1))
  return rounded > 0 ? '+' + rounded : String(rounded)
}
