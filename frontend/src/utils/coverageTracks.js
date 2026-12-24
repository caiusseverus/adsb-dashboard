import { matchesAircraft, matchesPosition } from './coverageFilters.js'
import { replayPosition } from './coverageReplay.js'

const DEG = Math.PI / 180

const DAY_S = 86400
const SAMPLE_S = 60

// Requests of at most a day covering the last `hours`, oldest first. Each
// later one starts a sample early so that lines cross the joins unbroken.
export function pathWindows(end, hours) {
  const start = end - hours * 3600
  const windows = []
  for (let from = start; from < end; from += DAY_S) {
    windows.push([from === start ? from : from - SAMPLE_S, Math.min(from + DAY_S, end)])
  }
  return windows
}

// Most frequent names first, counting each aircraft once.
export function topNames(tracks, key, limit = 10) {
  const seen = new Map()
  for (const track of tracks) {
    const name = track[key]
    if (!name) continue
    if (!seen.has(name)) seen.set(name, new Set())
    seen.get(name).add(track.icao)
  }
  return [...seen].sort((a, b) => b[1].size - a[1].size).slice(0, limit).map(([name]) => name)
}

// Tracks with at least one position that matches the filters.
export function matchingTracks(tracks, filters) {
  return tracks.filter(track => matchesAircraft(track, filters) &&
    track.points.some(p => matchesPosition(filters, p[3], p[2], p[4] ?? track.mlat, p[1])))
}

// Consecutive positions that both match the filters. Tracks must already be
// split at gaps and implausible jumps by replayWindow().
export function pathSegments(tracks, filters) {
  const paths = []
  for (const track of tracks) {
    if (!matchesAircraft(track, filters)) continue
    const matches = p => matchesPosition(filters, p[3], p[2], p[4] ?? track.mlat, p[1])
    const segments = []
    let previous = matches(track.points[0])
    for (let i = 1; i < track.points.length; i++) {
      const current = matches(track.points[i])
      if (previous && current) segments.push([track.points[i - 1], track.points[i]])
      previous = current
    }
    if (segments.length) paths.push({ track, segments })
  }
  return paths
}

export function cellKey(bearing, range, cellNm) {
  return Math.floor(range * Math.sin(bearing * DEG) / cellNm) + ',' +
    Math.floor(range * Math.cos(bearing * DEG) / cellNm)
}

// Opacity of one line where `count` flights share the ground cell. The total
// grows with the logarithm of traffic, so lone flights stay visible and busy
// routes do not merge into a solid block.
export function lineAlpha(count) {
  return Math.max(0.012, 0.8 * Math.log1p(count) / count)
}

// Number of flight paths crossing each ground cell. A path counts once per
// cell, so an aircraft in a hold does not look like a busy route.
// Returns Map('column,row' -> count), with columns running east and rows north.
export function groundDensity(paths, cellNm) {
  const counts = new Map()
  for (const { segments } of paths) {
    const cells = new Set()
    for (const [a, b] of segments) {
      const east = b[2] * Math.sin(b[1] * DEG) - a[2] * Math.sin(a[1] * DEG)
      const north = b[2] * Math.cos(b[1] * DEG) - a[2] * Math.cos(a[1] * DEG)
      const steps = Math.max(1, Math.ceil(Math.hypot(east, north) / (cellNm / 2)))
      for (let i = 0; i <= steps; i++) {
        const [, bearing, range] = replayPosition(a, b, a[0] + (b[0] - a[0]) * i / steps)
        cells.add(cellKey(bearing, range, cellNm))
      }
    }
    for (const cell of cells) counts.set(cell, (counts.get(cell) ?? 0) + 1)
  }
  return counts
}

// Shadow strength from 0 to 1 at the four corners of every used cell. Corners
// average the cells around them, so neighbouring cells blend without steps.
// Returns [column, row, southwest, southeast, northeast, northwest].
export function shadowCells(density) {
  let peak = 1
  for (const count of density.values()) peak = Math.max(peak, count)
  const level = (col, row) => Math.log1p(density.get(col + ',' + row) ?? 0) / Math.log1p(peak)
  const corner = (col, row) =>
    (level(col, row) + level(col - 1, row) + level(col, row - 1) + level(col - 1, row - 1)) / 4
  return [...density.keys()].map(key => {
    const [col, row] = key.split(',').map(Number)
    return [col, row, corner(col, row), corner(col + 1, row), corner(col + 1, row + 1), corner(col, row + 1)]
  })
}

/** The callsign a recorded track used at `time`, in its own seconds. */
export function callsignAt(track, time) {
  return track.callsigns?.findLast(([from]) => from <= time)?.[1]
}

/** Which line of pathSegments() a drawn line is, counting through all of them: { track, segment }. */
export function pathLine(paths, index) {
  if (index < 0) return
  for (const { track, segments } of paths) {
    if (index < segments.length) return { track, segment: segments[index] }
    index -= segments.length
  }
}
