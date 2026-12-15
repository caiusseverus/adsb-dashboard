import test from 'node:test'
import assert from 'node:assert/strict'
import { liveStatus, measurementAge, positionLabel } from './liveStatus.js'

test('snapshot age and receiver silence are independent', () => {
  assert.equal(liveStatus(false, false, 20, 0), 'Reconnecting…')
  assert.equal(liveStatus(true, true, 0, 0), 'Waiting for data')
  assert.equal(liveStatus(true, false, 2, 0), 'Live')
  assert.equal(liveStatus(true, false, 3, 0), 'Delayed')
  assert.equal(liveStatus(true, false, 10, 0), 'Stale')
  assert.equal(liveStatus(true, false, 1, 9), 'Feed silent')
  assert.equal(liveStatus(true, false, 0, null), 'Awaiting receiver')
})

test('age advances from the snapshot and preserves missing values', () => {
  assert.equal(measurementAge(0, 12), 12)
  assert.equal(measurementAge(28.2, 2), 30.2)
  assert.equal(measurementAge(null, 12), null)
})

test('published coordinates and explicit position source take precedence', () => {
  const point = { lat: 0, lon: 0, pos_confident: true }
  assert.equal(positionLabel({ mlat: true }), 'NO POS')
  assert.equal(positionLabel({ ...point, pos_source: 'mlat' }), 'MLAT')
  assert.equal(positionLabel({ ...point, pos_source: 'global_cpr', mlat: true }), 'ADS-B')
  assert.equal(positionLabel({ ...point, pos_confident: false }), 'EST')
})
