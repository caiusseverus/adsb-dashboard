import assert from 'node:assert/strict'
import { test } from 'node:test'
import { FLOOR_BANDS, floorAt, floorPixels, floorText, stepAltitude } from './radarFloor.js'

const floor = { north: 55, south: 47, west: -6, east: 6, step_ft: 500, rows: [[0, 91, 0], [4, 5, 6], [0, 1, 0]] }

test('a step is an altitude, no clear line, or outside the area', () => {
  assert.deepEqual([0, 1, 90, 91].map(step => stepAltitude(step, 500)), [null, 500, 45_000, Infinity])
})

test('a place reads the cell drawn there', () => {
  assert.deepEqual([-5.9, 0, 5.9, 360].map(lon => floorAt(floor, 51.2, lon)), [2000, 2500, 3000, 2500]) // the map goes round
  assert.equal(floorAt(floor, 54.9, 0), Infinity)
  for (const [lat, lon] of [[54.9, -5], [55.1, 0], [46.9, 0], [51, 6.1], [51, -6.1]]) assert.equal(floorAt(floor, lat, lon), null)
})

test('rows are as high as the map draws them, not equal in degrees', () => {
  // The middle row of three starts a third of the way down the map, at 52.46 N, not at 52.33 N.
  assert.equal(floorAt(floor, 52.4, 0), 2500)
  assert.equal(floorAt(floor, 52.5, 0), Infinity)
})

test('says the altitude at a place', () => {
  assert.equal(floorText(2500, 4), 'Here: 4 radars from 2,500 ft')
  assert.equal(floorText(Infinity, 4), 'Here: 4 radars at no altitude')
  assert.equal(floorText(null, 4), null)
})

test('higher floors are drawn stronger, and nothing outside the area', () => {
  const alpha = steps => [...floorPixels([steps, steps, steps], 500)].filter((_, i) => i % 4 === 3).slice(0, 3)
  assert.deepEqual(alpha([0, 4, 5]), [0, Math.round(FLOOR_BANDS[0].alpha * 255), Math.round(FLOOR_BANDS[1].alpha * 255)])
  assert.deepEqual(alpha([20, 40, 91]), [3, 4, 5].map(i => Math.round(FLOOR_BANDS[i].alpha * 255)))
  assert.ok(FLOOR_BANDS.every((band, i) => !i || band.alpha - FLOOR_BANDS[i - 1].alpha >= 0.1))
})
