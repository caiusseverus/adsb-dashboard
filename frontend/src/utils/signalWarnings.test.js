import test from 'node:test'
import assert from 'node:assert/strict'
import { signalWarnings } from './signalWarnings.js'

test('each warning says what is wrong, with its figures', () => {
  const shown = signalWarnings({ warnings: [
    { kind: 'same', value: 66.7 }, { kind: 'missing', value: 100 }, { kind: 'strong', value: 18.2 },
    { kind: 'signal', value: -24, usual: -19.5 }, { kind: 'per_aircraft', value: 7, usual: 10.2 },
    { kind: 'range', value: 149.6, usual: 185 },
  ] })
  assert.deepEqual(shown.map(w => w.detail), [
    '67% of messages in the last 10 minutes have the same signal level.',
    '100% of messages in the last 10 minutes came without a signal level.',
    '18% of messages in the last hour were near the receiver’s maximum.',
    '−24.0 dBFS over the last 3 hours. Usual at this time: −19.5 dBFS.',
    '7.0 per second from each aircraft over the last 3 hours. Usual at this time: 10.2.',
    '150 nm over the last 3 hours. Usual at this time: 185 nm.',
  ])
  assert.deepEqual(shown.map(w => w.compared), [false, false, false, true, true, true])
})

test('nothing wrong, no answer yet and unknown kinds show nothing', () => {
  assert.deepEqual(signalWarnings({ warnings: [] }), [])
  assert.deepEqual(signalWarnings(undefined), [])
  assert.deepEqual(signalWarnings({ warnings: [{ kind: 'later', value: 1 }] }), [])
})
