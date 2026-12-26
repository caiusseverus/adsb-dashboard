import test from 'node:test'
import assert from 'node:assert/strict'
import { eventsDuring, gpsLoss, gpsOutcome, gpsPlace, watchedSince } from './gpsEvents.js'

test('GPS events in words', () => {
  assert.equal(gpsPlace({ lat: 52.04, lon: -1.26, range_nm: 62, bearing_deg: 5 }), '52.0° N, 1.3° W · 62 nm, 005° from here')
  assert.equal(gpsPlace({ lat: -38, lon: 144.4, range_nm: null, bearing_deg: null }), '38.0° S, 144.4° E')
  assert.equal(gpsLoss({ kind: 'lost' }), 'Stopped sending its position')
  assert.equal(gpsLoss({ kind: 'poor' }), 'Said its position was unsure')
  assert.equal(gpsOutcome({ active: true, recovered: false }), 'Still affected')
  assert.equal(gpsOutcome({ recovered: true }), 'Recovered')
  assert.equal(gpsOutcome({ recovered: false }), 'Not heard to recover')
})

test('when watching began is said only if it matters for the period', () => {
  assert.equal(watchedSince(1798311600, 1798300000), 'Watched since 2026-12-26 19:00 UTC.')
  assert.equal(watchedSince(1798300000, 1798311600), '')
  assert.equal(watchedSince(null, 0), 'Watching has just begun.')
})

test('a bar of the activity chart shows the events that were on then', () => {
  const events = [{ ts: 100, ts_last: 250 }, { ts: 300, ts_last: 400 }]
  assert.deepEqual(eventsDuring(events, { start: 200, end: 300 }), [events[0]])
  assert.equal(eventsDuring(events, undefined), events)
})
