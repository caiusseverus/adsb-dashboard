import assert from 'node:assert/strict'
import test from 'node:test'
import { describeActivity, radarOverview } from './radarOverview.js'

const NOW = 2_000_000_000
const radar = (id, extra = {}) => ({ id, iid: 1, number: id, confirmed: true, first_seen: NOW - 30 * 86400, last_seen: NOW - 600, pin: null, sync: null, ...extra })
const pin = (distance_km, extra = {}) => ({ note: null, distance_km, agrees: true, fits_elsewhere: false, overridden: false, ...extra })

test('counts the located radars, and only those', () => {
  const figures = radarOverview([
    radar(1, { sync: { usable: true, present: true }, first_seen: NOW - 86400 }),
    radar(2, { sync: { usable: false, present: true, holdover: true }, last_seen: NOW - 5 * 3600 }),
    radar(3, { sync: { usable: false, present: true }, last_seen: NOW - 40 * 3600 }),
    radar(4, { sync: { usable: false, present: false } }),
    radar(5), // no sync data: its beam is not known either
    radar(6, { confirmed: false, first_seen: NOW, sync: { usable: true, present: true }, pin: pin(50) }),
  ], NOW)
  assert.deepEqual([figures.located, figures.possible, figures.newThisWeek, figures.lastDay, figures.lastHour], [5, 1, 1, 4, 3])
  assert.deepEqual(figures.states, { locked: 1, holding: 1, acquiring: 1, searching: 2 })
  assert.equal(figures.pins.count, 0)
})

test('the pinned radars give the accuracy: middle, 90 % and how many at each distance', () => {
  const { pins } = radarOverview([0.05, 0.1, 0.2, 0.3, 0.4, 0.6, 0.7, 0.8, 1.5, 9].map((km, i) => radar(i + 1, { pin: pin(km) })), NOW)
  assert.deepEqual([pins.count, pins.median_km, pins.p90_km], [10, 0.4, 1.5])
  assert.deepEqual(pins.bins.map(bin => bin.count), [1, 2, 2, 4, 1])
  assert.deepEqual(pins.doubtful, [])
})

test('without pins there is no accuracy, and before the list is read nothing', () => {
  const { pins } = radarOverview([radar(1)], NOW)
  assert.deepEqual([pins.count, pins.median_km, pins.p90_km], [0, null, null])
  assert.equal(radarOverview(null, NOW), null)
})

test('pins the estimate disagrees with are named, furthest first', () => {
  const { pins } = radarOverview([
    radar(1, { pin: pin(4.7, { fits_elsewhere: true, note: 'Debden' }) }), radar(2, { pin: pin(9.1, { agrees: false }) }), radar(3, { pin: pin(0.2) }),
  ], NOW)
  assert.deepEqual(pins.doubtful, [{ id: 2, label: 'II-1/2', note: null, km: 9.1 }, { id: 1, label: 'II-1/1', note: 'Debden', km: 4.7 }])
})

test('says what it is doing', () => {
  const figures = radarOverview([radar(1, { sync: { usable: true } })], NOW)
  assert.equal(describeActivity(figures, 79, true), 'Listening to 79 codes, following 1 radar, locating aircraft.')
  assert.equal(describeActivity(figures, null, false), 'Following 1 radar.')
})
