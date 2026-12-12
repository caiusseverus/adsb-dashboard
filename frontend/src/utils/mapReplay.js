import { replayPosition } from './coverageReplay.js'
import { destinationPoint } from './geo.js'

// Input is one continuous, validated segment from replaySegments.
function angularFix(points, second) {
  if (second < points[0][0] || second > points.at(-1)[0]) return null
  let lo = 0, hi = points.length - 1
  while (hi - lo > 1) {
    const mid = (lo + hi) >> 1
    if (points[mid][0] <= second) lo = mid
    else hi = mid
  }
  return replayPosition(points[lo], points[hi], second)
}

export function replayFix(points, second, receiver) {
  const fix = angularFix(points, second)
  if (!fix) return null
  const [, bearing, range, altitude, mlat] = fix
  return { ...destinationPoint(...receiver, bearing, range), altitude: Math.round(altitude), mlat }
}

// Replay trails are confined to the current validated run and playback window.
// Timestamps stay in the same relative seconds as the timelapse response.
export function skyReplayFrame(runs, second, windowStart) {
  const aircraft = []
  const tracks = {}
  for (const { points, ...meta } of runs) {
    const fix = angularFix(points, second)
    if (!fix) continue
    const [, bearing_deg, range_nm, altitude, mlat] = fix
    aircraft.push({ ...meta, bearing_deg, range_nm, altitude: Math.round(altitude), mlat })
    const trail = []
    for (const [ts, bearing, range, height] of points) {
      if (ts >= second) break
      if (ts >= windowStart && ts >= second - 1800) {
        trail.push({ ts, bearing_deg: bearing, range_nm: range, altitude_ft: height })
      }
    }
    trail.push({ ts: second, bearing_deg, range_nm, altitude_ft: altitude })
    tracks[meta.icao] = trail
  }
  return { aircraft, tracks, second }
}
