import { bearingDeg, haversineNm } from './geo.js'

const MAX_SWEEPS = 24
const US_PER_NM_LIGHT = 1852e6 / 299792458

function wrapSigned(value, period) {
  return value - period * Math.floor(value / period + 0.5)
}

function median(values) {
  const sorted = [...values].sort((a, b) => a - b)
  const middle = Math.floor(sorted.length / 2)
  return sorted.length % 2 === 0
    ? (sorted[middle - 1] + sorted[middle]) / 2
    : sorted[middle]
}

function circularMedian(values, periodMs) {
  let sine = 0
  let cosine = 0
  for (const value of values) {
    const angle = value / periodMs * 2 * Math.PI
    sine += Math.sin(angle)
    cosine += Math.cos(angle)
  }
  const anchor = Math.atan2(sine, cosine) / (2 * Math.PI) * periodMs
  return wrapSigned(anchor + median(values.map(value => wrapSigned(value - anchor, periodMs))), periodMs)
}

function validPosition(lat, lon) {
  return Number.isFinite(lat) && Math.abs(lat) <= 90
    && Number.isFinite(lon) && Math.abs(lon) <= 180
}

function fitSweepDrift(sweeps, periodS) {
  if (sweeps.length < 3 || sweeps.at(-1).elapsedS - sweeps[0].elapsedS < 1.5 * periodS) {
    return { periodErrorMs: null, phaseOffsetMs: null }
  }

  // Give each sweep one vote and use the median pairwise slope so that a
  // single atypical sweep cannot dominate the drift estimate.
  const slopes = []
  for (let i = 0; i < sweeps.length; i += 1) {
    for (let j = i + 1; j < sweeps.length; j += 1) {
      const elapsed = sweeps[j].elapsedS - sweeps[i].elapsedS
      if (elapsed >= periodS / 2) {
        slopes.push((sweeps[j].medianResidualMs - sweeps[i].medianResidualMs) / elapsed)
      }
    }
  }
  if (!slopes.length) return { periodErrorMs: null, phaseOffsetMs: null }
  const slopeMsPerS = median(slopes)
  const deviations = slopes.map(slope => Math.abs(slope - slopeMsPerS) * periodS)
  return {
    periodErrorMs: slopeMsPerS * periodS,
    slopeMadMs: median(deviations),
    phaseOffsetMs: median(sweeps.map(sweep => sweep.medianResidualMs - slopeMsPerS * sweep.elapsedS)),
  }
}

export function buildSweepResiduals(frames, model, { afterUs = null, forecasts = null } = {}) {
  const sweeps = []
  const points = []
  const empty = { sweeps, points, periodErrorMs: null, phaseOffsetMs: null, medianAbsGeometryMs: null }
  if (!model || !validPosition(model.lat, model.lon)
    || !Number.isFinite(model.periodS) || model.periodS <= 0
    || !Number.isFinite(model.epochUs) || !Number.isFinite(model.phaseDeg)) return empty

  const { periodS } = model
  const periodMs = periodS * 1000
  const selected = (frames ?? [])
    .filter(frame => frame.completed !== false && frame.quality === 'good' && Number.isFinite(frame.ref_arrival_us)
      && (afterUs === null || frame.ref_arrival_us > afterUs))
    .sort((a, b) => a.ref_arrival_us - b.ref_arrival_us)
    .slice(-MAX_SWEEPS)
  const startUs = selected[0]?.ref_arrival_us

  for (const frame of selected) {
    const basis = forecasts ? forecasts.get(frame) : model
    if (!basis) continue
    const { lat, lon, phaseDeg, epochUs, propDelayEnabled } = basis
    const turnMs = basis.periodS * 1000
    const bursts = []
    for (const observation of frame.observations ?? []) {
      if (observation.interpolated || !validPosition(observation.lat, observation.lon)
        || !Number.isFinite(observation.arrival_us)
        || (afterUs !== null && observation.arrival_us <= afterUs)) continue
      const bearing = bearingDeg(lat, lon, observation.lat, observation.lon)
      const rangeNm = haversineNm(lat, lon, observation.lat, observation.lon)
      const propDelayUs = propDelayEnabled ? rangeNm * US_PER_NM_LIGHT : 0
      const actualMs = (observation.arrival_us - epochUs - propDelayUs) / 1000
      const expectedMs = (bearing - phaseDeg) / 360 * turnMs
      bursts.push({
        elapsedS: (observation.arrival_us - startUs) / 1e6,
        bearingDeg: bearing,
        rangeNm,
        residualMs: wrapSigned(actualMs - expectedMs, turnMs),
        icao: observation.icao,
        frameIndex: frame.frame_index,
      })
    }
    if (bursts.length < 2) continue

    const center = circularMedian(bursts.map(burst => burst.residualMs), periodMs)
    sweeps.push({
      frameIndex: frame.frame_index,
      burstCount: bursts.length,
      elapsedS: (frame.ref_arrival_us - startUs) / 1e6,
      medianResidualMs: center,
    })
    for (const burst of bursts) {
      const geometryMs = wrapSigned(burst.residualMs - center, periodMs)
      points.push({ ...burst, residualMs: center + geometryMs, geometryMs })
    }
  }

  if (sweeps.length === 0) return empty
  // Pick the branch shared by most sweep centers. Unwrapping against the
  // preceding sweep could turn a brief anomalous sweep into a full-cycle jump
  // that would persist in every subsequent sweep.
  const branch = circularMedian(sweeps.map(sweep => sweep.medianResidualMs), periodMs)
  for (const sweep of sweeps) {
    sweep.medianResidualMs = branch + wrapSigned(sweep.medianResidualMs - branch, periodMs)
  }
  for (const point of points) {
    const center = point.residualMs - point.geometryMs
    point.residualMs = branch + wrapSigned(center - branch, periodMs) + point.geometryMs
  }
  const timing = fitSweepDrift(sweeps, periodS)
  if (timing.phaseOffsetMs !== null) {
    const shift = timing.phaseOffsetMs - wrapSigned(timing.phaseOffsetMs, periodMs)
    timing.phaseOffsetMs -= shift
    for (const sweep of sweeps) sweep.medianResidualMs -= shift
    for (const point of points) point.residualMs -= shift
  }
  const absolute = points.map(p => Math.abs(p.residualMs)).sort((a, b) => a - b)
  return {
    medianAbsMs: median(absolute),
    p95Ms: absolute[Math.ceil(absolute.length * 0.95) - 1],
    sweeps,
    points,
    ...timing,
    medianAbsGeometryMs: median(points.map(point => Math.abs(point.geometryMs))),
  }
}

// Each frame paired with the model that was current when it began: the latest revision stamped
// before its first arrival, else the earliest one known (frames from before the page was watching).
// A later model never re-scores an earlier sweep, so a refinement only changes sweeps that follow it.
export function modelsAtArrival(frames, revisions) {
  const models = new Map()
  if (!revisions?.length) return models
  for (const frame of frames ?? []) {
    const first = Math.min(frame.ref_arrival_us, ...(frame.observations ?? [])
      .map(row => row.arrival_us).filter(Number.isFinite))
    const prior = revisions.findLast(entry => entry.at < first) ?? revisions[0]
    if (prior.model) models.set(frame, prior.model)
  }
  return models
}

// Use the model captured before the first observation, including the reference.
// Both predictors are scored on exactly the same eligible frames and bursts.
export function compareSweepModels(frames, frozen, revisions, current) {
  const forecasts = new Map()
  for (const frame of frames) {
    const first = Math.min(frame.ref_arrival_us, ...(frame.observations ?? [])
      .map(row => row.arrival_us).filter(Number.isFinite))
    if (first <= frozen.afterUs) continue
    const prior = revisions.findLast(entry => entry.at < first)
    if (prior?.model && prior.model.epochUs < first) forecasts.set(frame, prior.model)
  }
  const common = frames.filter(frame => forecasts.has(frame))
  const options = { afterUs: frozen.afterUs }
  return {
    baseline: buildSweepResiduals(common, frozen.model, options),
    forecast: buildSweepResiduals(common, frozen.model, { ...options, forecasts }),
    retrospective: current ? buildSweepResiduals(common, current, options) : null,
  }
}

export const SECTORS = 24

function sectorStats(rows) {
  if (!rows.length) return null
  const values = rows.map(p => p.geometryMs).sort((a, b) => a - b)
  return {
    count: rows.length,
    aircraft: new Set(rows.map(p => p.icao).filter(Boolean)).size,
    median: median(values),
    raw: median(rows.map(p => p.residualMs)),
    low: values[Math.floor((values.length - 1) * .25)],
    high: values[Math.ceil((values.length - 1) * .75)],
    minNm: Math.min(...rows.map(p => p.rangeNm)),
    maxNm: Math.max(...rows.map(p => p.rangeNm)),
  }
}

export function sweepSectors({ points, sweeps }) {
  const bins = () => Array.from({ length: SECTORS }, () => [])
  const byFrame = new Map(sweeps.map(s => [s.frameIndex, bins()]))
  const all = bins()
  for (const point of points) {
    const index = Math.floor(point.bearingDeg * SECTORS / 360) % SECTORS
    byFrame.get(point.frameIndex)[index].push(point)
    all[index].push(point)
  }
  return {
    sectors: all.map(sectorStats),
    rows: sweeps.map(s => ({ ...s, cells: byFrame.get(s.frameIndex).map(sectorStats) })),
  }
}
