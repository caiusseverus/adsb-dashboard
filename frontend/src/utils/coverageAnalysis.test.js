import assert from 'node:assert/strict'
import test from 'node:test'
import { coverageSectors, sectorLabel, terrainProfile } from './coverageAnalysis.js'

test('coverage sectors start at north and preserve empty sectors and source counts', () => {
  const points = [[10, 70], [9.9, 30, 0, 0, 0, 0, 0, 0, 1], [360, 10, 0, 0, 0, 0, 0, 0, 0],
    [359.9, 40], [0, null], [NaN, 1]]
  const sectors = coverageSectors(points)
  assert.equal(sectors.length, 36)
  assert.equal(sectors[0].median, 20)
  assert.equal(sectors[0].p95, 29)
  assert.equal(sectors[0].p99, 29.8)
  assert.equal(sectors[0].max, 30)
  assert.equal(sectors[0].direct, 1)
  assert.equal(sectors[0].mlat, 1)
  assert.equal(sectors[1].median, 70)
  assert.equal(sectors[35].max, 40)
  assert.equal(sectors[2].count, 0)
  assert.equal(sectors[2].p95, null)
  assert.equal(points[1][1], 30)
})

test('a sector is named by what it covers', () => {
  const east = coverageSectors([[93, 100]])[9]
  assert.deepEqual([east.label, east.bearing, east.count], ['090–100°', 95, 1])
  assert.equal(sectorLabel(35), '350–360°')
  assert.equal(sectorLabel(1, 32), '011–023°')
})

test('counts and maximum come from every match, percentiles from the sample', () => {
  const [north] = coverageSectors([[5, 50, 9000, 0, 0, 0, 0, 0, 0]], [[0, 0, 1, 400, 90], [0, 1, 2, 100, 210]])
  assert.deepEqual([north.count, north.direct, north.mlat, north.max, north.p95], [500, 400, 100, 210, 50])
  const [empty] = coverageSectors([], [[0, 0, 0, 3, 12]])
  assert.deepEqual([empty.max, empty.median], [12, null])
  assert.equal(coverageSectors([], [])[0].max, null)
})

test('terrain interpolates receiver height and distinguishes north from east', () => {
  const grid = { grid_n: 4, step_nm: 1, elevations: [
    0, 500, 500, 0,
    0, 100, 0, 0,
    0, 0, -1, 0,
    0, 0, 0, 0,
  ] }
  const north = terrainProfile(grid, 0, 5, false)
  assert.equal(north[0].requiredFt, 30 / 0.3048)
  assert.equal(north.at(-1).groundFt, 500 / 0.3048)
  assert.equal(terrainProfile(grid, 90, 5, false).at(-1).groundFt, 0)
  assert.deepEqual(terrainProfile(null, 90, 5, false), [])
})

test('horizon grows with receiver height and refraction, shrinks behind a ridge', () => {
  const grid = { grid_n: 201, step_nm: 1, elevations: new Int16Array(201 ** 2) }
  const horizon = (height, refract) => terrainProfile(grid, 0, height, refract)
    .findLast(p => p.requiredFt <= 1000).range
  const base = horizon(10, false)
  assert.ok(base >= 39 && base <= 40)
  assert.ok(horizon(40, false) > base)
  assert.ok(horizon(10, true) > base)
  grid.elevations[98 * 201 + 100] = 250
  assert.ok(horizon(10, false) < 3)
})
