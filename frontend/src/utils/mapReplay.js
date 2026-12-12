import { replayPosition } from './coverageReplay.js'
import { destinationPoint } from './geo.js'

// Input is one continuous, validated segment from replaySegments.
export function replayFix(points, second, receiver) {
  if (second < points[0][0] || second > points.at(-1)[0]) return null
  let lo = 0, hi = points.length - 1
  while (hi - lo > 1) {
    const mid = (lo + hi) >> 1
    if (points[mid][0] <= second) lo = mid
    else hi = mid
  }
  const [, bearing, range, altitude, mlat] = replayPosition(points[lo], points[hi], second)
  return { ...destinationPoint(...receiver, bearing, range), altitude: Math.round(altitude), mlat }
}
