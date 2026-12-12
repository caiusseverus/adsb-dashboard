// Positions are [seconds, bearing in degrees, range in nm, feet, MLAT].
// Use the same horizontal speed limit as live trails. Allow for rounded
// bearings/ranges and small MLAT errors, especially on short intervals.
export const MAX_TRAIL_IMPLIED_SPEED_KT = 900
const DEG = Math.PI / 180

export function plausibleMotion(b0, r0, b1, r1, seconds) {
  if (!(seconds > 0 && seconds <= 180)) return false
  const distance = Math.hypot(r1 - r0, 2 * Math.sqrt(r0 * r1) * Math.sin((b1 - b0) * DEG / 2))
  return distance <= seconds * MAX_TRAIL_IMPLIED_SPEED_KT / 3600 + 1
}

// Break before resampling. Even a bad observation between two five-second
// trail vertices must prevent a line from crossing the discontinuity.
export function replaySegments(track, maxRange = Infinity) {
  const runs = []
  const points = track.points
  let start = 0
  for (let i = 0; i <= points.length; i++) {
    const p = points[i]
    const valid = p && Number.isFinite(p[0]) && Number.isFinite(p[1])
      && p[2] > 0 && p[2] <= maxRange && Number.isFinite(p[3])
    const prev = points[i - 1]
    if (valid && (start === i ||
        (plausibleMotion(prev[1], prev[2], p[1], p[2], p[0] - prev[0])
          && Math.abs(p[3] - prev[3]) <= 1000 + 100 * (p[0] - prev[0])))) continue
    if (i - start >= 2) {
      runs.push({ ...track, points: start === 0 && !p ? points : points.slice(start, i) })
    }
    start = valid ? i : i + 1
  }
  return runs
}

// Interpolate in the receiver's east/north plane. Linear bearing interpolation
// would draw a semicircle when an aircraft flies directly over the receiver.
export function replayPosition(a, b, time) {
  if (time <= a[0] || a === b) return a
  if (time >= b[0]) return b
  const f = (time - a[0]) / (b[0] - a[0])
  const left = (1 - f) * a[2], right = f * b[2]
  const east = left * Math.sin(a[1] * DEG) + right * Math.sin(b[1] * DEG)
  const north = left * Math.cos(a[1] * DEG) + right * Math.cos(b[1] * DEG)
  return [time, (Math.atan2(east, north) / DEG + 360) % 360, Math.hypot(east, north),
    a[3] + f * (b[3] - a[3]), a[4]]
}
