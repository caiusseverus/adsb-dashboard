import test from 'node:test'
import assert from 'node:assert/strict'
import { DEFAULT_METHOD, SERIES, mapCentres, methodPoint, qualitySlots } from './radarPosition.js'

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

const fit = (hour, score) => ({ ts: 1_000_000 + hour * 3600, quality: { score } })

test('quality is the median and middle half of each stretch, with a gap where nothing was fitted', () => {
  const rows = qualitySlots([fit(0, 10), fit(0.2, 20), fit(0.4, 30), fit(0.6, 40), fit(0.8, 90), fit(2.5, 70)], 'score')
  assert.deepEqual(rows.map(row => [row.fits, row.middle, row.band]), [[5, 30, [20, 40]], [0, null, null], [1, 70, [70, 70]]])
  assert.equal(rows[0].ts, 1_000_000 + 1800, 'drawn at the middle of its stretch')
})

test('a long period keeps the number of stretches, and the last fit is in the last', () => {
  const rows = qualitySlots(Array.from({ length: 721 }, (_, hour) => fit(hour, 50)), 'score')
  assert.equal(rows.length, 60)
  assert.equal(rows.reduce((sum, row) => sum + row.fits, 0), 721)
})

test('fits not rated yet are left out', () => {
  assert.deepEqual(qualitySlots([{ ts: 1, quality: null }, fit(0, undefined)], 'score'), [])
  assert.deepEqual(qualitySlots(null, 'score'), [])
})
