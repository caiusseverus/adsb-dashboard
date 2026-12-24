import test from 'node:test'
import assert from 'node:assert/strict'
import { liveReason, liveStatus, measurementAge, positionLabel } from './liveStatus.js'

test('snapshot age and receiver silence are independent', () => {
  const status = changes => liveStatus({ connected: true, lost: false, awaiting: false, elapsed: 0, receiverAge: 0, ...changes })
  assert.equal(status({ connected: false }), 'Connecting…')
  assert.equal(status({ connected: false, lost: true, elapsed: 20 }), 'Reconnecting…')
  assert.equal(status({ awaiting: true }), 'Waiting for data')
  assert.equal(status({ elapsed: 2 }), 'Live')
  assert.equal(status({ elapsed: 3 }), 'Delayed')
  assert.equal(status({ elapsed: 10 }), 'Not updating')
  assert.equal(status({ elapsed: 1, receiverAge: 9 }), 'Receiver silent')
  assert.equal(status({ receiverAge: null }), 'No receiver data')
})

test('the notice names what is missing and where from', () => {
  const facts = { elapsed: 2, receiverAge: 12.4, source: 'pi:30005' }
  assert.equal(liveReason('Reconnecting…', facts), 'Cannot reach the dashboard server. Retrying.')
  assert.equal(liveReason('No receiver data', facts), 'No messages received from pi:30005')
  assert.equal(liveReason('Receiver silent', facts), 'Last message from pi:30005 14 s ago')
  assert.equal(liveReason('No receiver data', { ...facts, source: null }), 'No messages received')
  assert.equal(liveReason('Not updating', facts), null)
})

test('age advances from the snapshot and preserves missing values', () => {
  assert.equal(measurementAge(0, 12), 12)
  assert.equal(measurementAge(28.2, 2), 30.2)
  assert.equal(measurementAge(null, 12), null)
})

test('published coordinates and explicit position source take precedence', () => {
  const point = { lat: 0, lon: 0, pos_confident: true }
  assert.equal(positionLabel({ mlat: true }), 'NO POSITION')
  assert.equal(positionLabel({ ...point, pos_source: 'mlat' }), 'MLAT')
  assert.equal(positionLabel({ ...point, pos_source: 'global_cpr', mlat: true }), 'ADS-B')
  assert.equal(positionLabel({ ...point, pos_confident: false }), 'EST')
})
