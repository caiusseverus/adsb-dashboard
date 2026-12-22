import test from 'node:test'
import assert from 'node:assert/strict'
import { DEFAULT_METHOD, SERIES, mapCentres, methodPoint } from './radarPosition.js'

const rows = new Map([[1, { positions: { roll20: [50, 1], hourly: [50.1, 1.1], infoWeighted: [50.2, 1.2] } }]])

test('the default method is listed first and only once marked', () => {
  assert.equal(SERIES[0][0], DEFAULT_METHOD)
  assert.deepEqual(SERIES.filter(([, label]) => label.includes('default')).map(([key]) => key), [DEFAULT_METHOD])
})

test('the shown place stands for the method it came from', () => {
  const all = { id: 1, lat: 50.3, lon: 1.3, fitted_by: 'all_fits' }
  assert.deepEqual(mapCentres(all, rows), { roll20: [50, 1], hourly: [50.1, 1.1], infoWeighted: [50.3, 1.3] })
  const recent = { id: 2, lat: 51, lon: 2, fitted_by: 'recent_fits' }
  assert.deepEqual(mapCentres(recent, rows), { roll20: [51, 2] })
  assert.deepEqual(mapCentres(recent, null), { roll20: [51, 2] })
})

test('a method without an estimate falls back to the shown place', () => {
  const recent = { id: 2, lat: 51, lon: 2, fitted_by: 'recent_fits' }
  assert.deepEqual(methodPoint(recent, DEFAULT_METHOD, mapCentres(recent, rows)), [51, 2])
  const all = { id: 1, lat: 50.3, lon: 1.3, fitted_by: 'all_fits' }
  assert.deepEqual(methodPoint(all, 'hourly', mapCentres(all, rows)), [50.1, 1.1])
})
