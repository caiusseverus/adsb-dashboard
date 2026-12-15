// Convert fixes to Earth-centred coordinates in nautical miles, using reported
// altitude for the vertical component separately. Inputs are ordered by time.
const ftPerNm = 1852 / 0.3048
function position({ lat, lon, altitude, ts }) {
  if (![lat, lon, altitude, ts].every(Number.isFinite)) return null
  const phi = lat * Math.PI / 180
  const lambda = lon * Math.PI / 180
  const radius = 3440.065
  const r = radius * Math.cos(phi)
  return [r * Math.cos(lambda), r * Math.sin(lambda), radius * Math.sin(phi), altitude / ftPerNm]
}

function segments(points) {
  const result = []
  let previous
  for (const point of points) {
    const end = position(point)
    if (end) {
      const dt = point.ts - previous?.ts
      if (dt > 0 && dt <= 15) {
        const { ts: from, coords: start } = previous
        result.push({
          from, to: point.ts,
          at: t => start.map((v, i) => v + (end[i] - v) * (t - from) / dt),
        })
      }
    }
    previous = end && { ts: point.ts, coords: end }
  }
  return result
}

const dot = (a, b) => a.reduce((sum, v, i) => sum + v * b[i], 0)
const difference = (a, b) => a.map((v, i) => v - b[i])

export function closestApproach(own, other) {
  const left = segments(own)
  const right = segments(other)
  let best = null
  let i = 0
  let j = 0
  while (i < left.length && j < right.length) {
    const a = left[i]
    const b = right[j]
    const from = Math.max(a.from, b.from)
    const to = Math.min(a.to, b.to)
    if (from <= to) {
      // Minimise squared relative distance within the shared interval.
      const relative = t => difference(a.at(t), b.at(t))
      const start = relative(from)
      const delta = difference(relative(to), start)
      const length2 = dot(delta, delta)
      const fraction = length2 ? Math.max(0, Math.min(1, -dot(start, delta) / length2)) : 0
      const ts = from + fraction * (to - from)
      const offset = relative(ts)
      const distance = Math.hypot(...offset)
      if (!best || distance < best.distance) {
        best = { ts, distance, horizontal: Math.hypot(...offset.slice(0, 3)), vertical: Math.abs(offset[3]) * ftPerNm }
      }
    }
    if (a.to <= b.to) i++
    if (b.to <= a.to) j++
  }
  return best
}
