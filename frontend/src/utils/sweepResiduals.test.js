import assert from 'node:assert/strict'
import test from 'node:test'
import { haversineNm } from './geo.js'
import { buildSweepResiduals, modelsAtArrival } from './sweepResiduals.js'

const model = { lat: 0, lon: 0, periodS: 4, epochUs: 10e6, phaseDeg: 0 }
const observation = (lat, lon, arrivalUs, icao = 'ABCD01') => ({ lat, lon, arrival_us: arrivalUs, icao })

function sweep(index, offsetMs, eastGeometryMs = 0) {
  const startUs = model.epochUs + index * 4e6
  return {
    quality: 'good',
    frame_index: index,
    ref_arrival_us: startUs,
    observations: [
      observation(1, 0, startUs + offsetMs * 1000),
      observation(0, 1, startUs + 1e6 + (offsetMs + eastGeometryMs) * 1000, 'ABCD02'),
      observation(-1, 0, startUs + 2e6 + offsetMs * 1000, 'ABCD03'),
    ],
  }
}

test('separates positive period drift, phase lag and bearing-dependent residual', () => {
  const data = buildSweepResiduals([sweep(2, 30, 15), sweep(0, 20, 15), sweep(1, 25, 15)], model)
  assert.deepEqual(data.sweeps.map(row => row.medianResidualMs), [20, 25, 30])
  assert.equal(data.phaseOffsetMs, 20)
  assert.equal(data.periodErrorMs, 5)
  assert.deepEqual(data.points.slice(0, 3).map(row => row.geometryMs), [0, 15, 0])
})

test('keeps the sweep center and geometry continuous across the half-period boundary', () => {
  const data = buildSweepResiduals([sweep(0, 1995, 15), sweep(1, 2005, 15), sweep(2, 2015, 15)], model)
  assert.deepEqual(data.sweeps.map(row => row.medianResidualMs), [1995, 2005, 2015])
  assert.equal(data.periodErrorMs, 10)
  assert.deepEqual(data.points.slice(0, 3).map(row => row.geometryMs), [0, 15, 0])
})

test('requires new good sweeps and excludes interpolated and invalid positions', () => {
  const data = buildSweepResiduals([
    sweep(0, 0),
    sweep(1, 0),
    { ...sweep(2, 0), quality: 'weak' },
    sweep(3, 0),
    {
      ...sweep(4, 0),
      observations: [
        observation(1, 0, 26e6),
        observation(null, 1, 27e6),
        { ...observation(0, 1, 27e6), interpolated: true },
      ],
    },
  ], model, { afterUs: 14e6 })
  assert.deepEqual(data.points.map(row => row.frameIndex), [3, 3, 3])
  assert.equal(data.periodErrorMs, null)
  assert.equal(data.phaseOffsetMs, null)
  assert.deepEqual(buildSweepResiduals([sweep(0, 0)], { ...model, phaseDeg: null }).points, [])
})

test('uses the model phase and radar-centred propagation correction', () => {
  const frame = sweep(0, 0)
  frame.observations = frame.observations.map(row => ({
    ...row,
    arrival_us: row.arrival_us - 500000 + haversineNm(0, 0, row.lat, row.lon) * 1852e6 / 299792458,
  }))
  const data = buildSweepResiduals([frame], { ...model, phaseDeg: 45, propDelayEnabled: true })
  assert.ok(data.points.every(row => Math.abs(row.residualMs) < 1e-8))
})

test('anomalous sweeps do not move subsequent observations by a full period', () => {
  const data = buildSweepResiduals([0, 0, 1350, -950, 0, 0, 0, 0, 0].map((offset, index) =>
    sweep(index, offset)), model)
  assert.equal(data.sweeps.at(-1).medianResidualMs, 0)
  assert.equal(data.points.at(-1).residualMs, 0)
  assert.equal(data.periodErrorMs, 0)
  assert.equal(data.phaseOffsetMs, 0)
})

import { compareSweepModels, sweepSectors } from './sweepResiduals.js'

test('sector statistics preserve signed bias, unsupported cells and elapsed gaps', () => {
  const data = buildSweepResiduals([sweep(0, 20, -15), sweep(2, 30, -15), sweep(3, 35, -15),
    { ...sweep(4, 500), completed: false }], model)
  assert.equal(data.slopeMadMs, 0)
  assert.equal(data.periodErrorMs, 5)
  const { rows, sectors } = sweepSectors(data)
  assert.deepEqual(rows.map(r => r.elapsedS), [0, 8, 12])
  assert.equal(rows[0].cells[6].raw, 5)
  assert.equal(rows[0].cells[6].median, -15)
  assert.equal(sectors[6].median, -15)
  assert.equal(sectors[6].aircraft, 1)
  assert.equal(sectors[6].count, 3)
  assert.equal(sectors[5], null)
})

test('score only common whole sweeps, excluding future revisions and lost sync', () => {
  const revised = { ...model, epochUs: model.epochUs + 20000 }
  const frozen = { model, afterUs: 11e6 }
  const frames = [sweep(0, 20), sweep(1, 20), sweep(2, 20), sweep(3, 20)]
  const scores = compareSweepModels(frames, frozen, [
    { at: 11e6, model }, { at: 14e6, model: revised }, { at: 21e6, model: null },
  ], revised)
  for (const result of Object.values(scores)) {
    assert.deepEqual(result.sweeps.map(s => s.frameIndex), [1, 2])
    assert.equal(result.points.length, 6)
  }
  assert.equal(scores.baseline.medianAbsMs, 20)
  assert.equal(scores.forecast.medianAbsMs, 10)
  assert.equal(scores.forecast.p95Ms, 20)
  assert.equal(scores.retrospective.medianAbsMs, 0)
})

test('a refined model scores only the sweeps that arrive after it', () => {
  // Owner, 14 Dec: the arrival error plot jumped whole as the period was refined by tiny amounts.
  const frames = [sweep(0, 20), sweep(1, 20), sweep(2, 20), sweep(3, 20)]
  const refined = { ...model, periodS: 4.0004 }
  const before = [{ at: 0, model }]
  const after = [...before, { at: frames[3].ref_arrival_us - 1, model: refined }]
  const residuals = revisions => buildSweepResiduals(frames, refined, { forecasts: modelsAtArrival(frames, revisions) })
    .points.map(point => [point.frameIndex, point.residualMs])
  const old = residuals(before)
  const now = residuals(after)
  assert.deepEqual(now.filter(([frame]) => frame < 3), old.filter(([frame]) => frame < 3), 'earlier sweeps do not move')
  assert.notDeepEqual(now.filter(([frame]) => frame === 3), old.filter(([frame]) => frame === 3), 'the new sweep uses the refined model')
})

test('sweeps from before the first revision use the earliest model known', () => {
  const frames = [sweep(0, 20), sweep(1, 20)]
  const models = modelsAtArrival(frames, [{ at: frames[1].ref_arrival_us + 5e6, model }])
  assert.equal(models.size, 2)
  assert.equal(modelsAtArrival(frames, []).size, 0)
})
