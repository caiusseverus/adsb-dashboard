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
  const slopeMsPerS = median(slopes)
  return {
    periodErrorMs: slopeMsPerS * periodS,
    phaseOffsetMs: median(sweeps.map(sweep => sweep.medianResidualMs - slopeMsPerS * sweep.elapsedS)),
  }
}

export function buildSweepResiduals(frames, model, { afterUs = null } = {}) {
  const sweeps = []
  const points = []
  const empty = { sweeps, points, periodErrorMs: null, phaseOffsetMs: null, medianAbsGeometryMs: null }
  if (!model || !validPosition(model.lat, model.lon)
    || !Number.isFinite(model.periodS) || model.periodS <= 0
    || !Number.isFinite(model.epochUs) || !Number.isFinite(model.phaseDeg)) return empty

  const { lat, lon, periodS, epochUs, phaseDeg, propDelayEnabled } = model
  const periodMs = periodS * 1000
  const selected = (frames ?? [])
    .filter(frame => frame.quality === 'good' && Number.isFinite(frame.ref_arrival_us)
      && (afterUs === null || frame.ref_arrival_us > afterUs))
    .sort((a, b) => a.ref_arrival_us - b.ref_arrival_us)
    .slice(-MAX_SWEEPS)
  const startUs = selected[0]?.ref_arrival_us

  for (const frame of selected) {
    const bursts = []
    for (const observation of frame.observations ?? []) {
      if (observation.interpolated || !validPosition(observation.lat, observation.lon)
        || !Number.isFinite(observation.arrival_us)
        || (afterUs !== null && observation.arrival_us <= afterUs)) continue
      const bearing = bearingDeg(lat, lon, observation.lat, observation.lon)
      const propDelayUs = propDelayEnabled
        ? haversineNm(lat, lon, observation.lat, observation.lon) * US_PER_NM_LIGHT
        : 0
      const actualMs = (observation.arrival_us - epochUs - propDelayUs) / 1000
      const expectedMs = (bearing - phaseDeg) / 360 * periodMs
      bursts.push({
        elapsedS: (observation.arrival_us - startUs) / 1e6,
        bearingDeg: bearing,
        residualMs: wrapSigned(actualMs - expectedMs, periodMs),
        icao: observation.icao,
        frameIndex: frame.frame_index,
      })
    }
    if (bursts.length < 2) continue

    const center = circularMedian(bursts.map(burst => burst.residualMs), periodMs)
    sweeps.push({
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
  return {
    sweeps,
    points,
    ...timing,
    medianAbsGeometryMs: median(points.map(point => Math.abs(point.geometryMs))),
  }
}
