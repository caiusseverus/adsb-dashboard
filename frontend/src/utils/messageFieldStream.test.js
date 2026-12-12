import assert from 'node:assert/strict'
import test from 'node:test'

import { TimingEventRing } from '../hooks/useTimingEventBuffer.js'
import { messageFieldCursor, messageFieldResume } from '../hooks/useTimingEventStream.js'

function event(seq, age = null) {
  return [seq, 5, 11, 7, -20, 4, 'AAA111', 90, 42, 0, age]
}

test('strided stream resumes from the server cursor and aggregates omissions through heartbeats', () => {
  const first = messageFieldCursor(null, {
    epoch: 'process:0', seq: 6, events: [event(1), event(4)], sampled_out: 4, skipped: 0,
  }, 100)
  assert.equal(messageFieldResume(first), '&since_seq=6&epoch=process%3A0')
  assert.equal(messageFieldResume(null), '')
  const second = messageFieldCursor(first, {
    epoch: 'process:0', seq: 10, events: [event(9)], sampled_out: 1, skipped: 2,
  }, 200)
  const heartbeat = messageFieldCursor(second, { epoch: 'process:0', seq: 10, events: [] }, 300)
  assert.deepEqual(heartbeat, {
    epoch: 'process:0', seq: 10, sampledOut: 5, skipped: 2, receivedAtMs: 300,
  })
})

test('fallback overlap cannot double count skipped or sampled events or rewind the cursor', () => {
  const fetched = messageFieldCursor(null, { epoch: 'a', seq: 6, events: [event(6)] })
  const batch = { epoch: 'a', seq: 10, events: [event(5), event(7), event(9)], skipped: 4, sampled_out: 3 }
  const resumed = messageFieldCursor(fetched, batch, 100)
  assert.equal(resumed.sampledOut, 2)
  assert.equal(resumed.skipped, 0)
  assert.deepEqual(messageFieldCursor(resumed, batch, 100), resumed)
  assert.equal(messageFieldCursor(resumed, { epoch: 'a', seq: 9 }), null)
})

test('new epoch resets history and counters even if the clock does not regress', () => {
  const store = new TimingEventRing(10)
  const first = { epoch: 'a', seq: 4, now_us: 100, events: [event(2)], sampled_out: 2, skipped: 1 }
  const cursor = messageFieldCursor(null, first, 300)
  store.ingest({ ...first, cursor }, 100)
  const second = { epoch: 'b', seq: 1, now_us: 150, events: [event(1, 0)] }
  const view = store.ingest({ ...second, cursor: messageFieldCursor(cursor, second, 400) }, 100)
  assert.equal(view.epoch, 'b')
  assert.equal(view.receivedAtMs, 400)
  assert.equal(view.sampledOut, 0)
  assert.equal(view.skipped, 0)
  assert.deepEqual(view.events.map(ev => ev.seq), [1])
  assert.equal(view.events[0].position_age_s, 0)
})

test('legacy packets keep the original view shape', () => {
  const store = new TimingEventRing(10)
  assert.deepEqual(store.ingest({ now_us: 100, events: [] }, 100), { nowUs: 100, events: [] })
})
