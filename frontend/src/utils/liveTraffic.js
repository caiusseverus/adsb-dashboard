const points = ['N', 'NE', 'E', 'SE', 'S', 'SW', 'W', 'NW']

export function direction(degrees) {
  if (!Number.isFinite(degrees)) return '—'
  const angle = ((Math.round(degrees) % 360) + 360) % 360
  return `${angle}° ${points[Math.round(angle / 45) % 8]}`
}

export function rangeBearing(range, bearing) {
  const distance = range == null ? '—' : `${range} nm`
  return bearing == null ? distance : `${distance} · ${direction(bearing)}`
}

export function verticalSpeed(fpm) {
  if (!Number.isFinite(fpm)) return '—'
  if (fpm === 0) return '0 fpm'
  return `${fpm > 0 ? '↑' : '↓'} ${Math.abs(fpm).toLocaleString('en-GB')} fpm`
}

// Sample cumulative counts across roughly five seconds of uninterrupted snapshots.
// Keep only aircraft present in this frame, restarting on gaps and counter resets.
export function sampleRates(previous, aircraft, now) {
  const samples = new Map()
  const rates = new Map()
  for (const { icao, msg_count: count } of aircraft) {
    if (!Number.isFinite(count)) continue
    const history = previous.get(icao) ?? []
    const last = history.at(-1)
    const continuous = last && now - last.time < 3000 && count >= last.count
    const window = continuous ? history.filter(s => now - s.time <= 5000) : []
    window.push({ time: now, count })
    samples.set(icao, window)
    const seconds = (now - window[0].time) / 1000
    if (seconds >= 1) rates.set(icao, (count - window[0].count) / seconds)
  }
  return { samples, rates }
}
