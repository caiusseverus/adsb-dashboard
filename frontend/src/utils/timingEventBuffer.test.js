import assert from 'node:assert/strict'
import test from 'node:test'

import {
  TimingEventRing,
  normalizeTimingEvent,
  selectTimingEventWindow,
} from '../hooks/useTimingEventBuffer.js'

function rawEvent(seq, arrivalUs, overrides = {}) {
  return [
    seq,
    arrivalUs,
    overrides.df ?? 11,
    overrides.msgLen ?? 7,
    overrides.signalDbfs ?? -18,
    overrides.sourceClass ?? 4,
    overrides.icao ?? 'abc123',
    overrides.bearingDeg ?? 45,
    overrides.rangeNm ?? 80,
    overrides.iid ?? 7,
  ]
}

test('normalizes timing tuples without changing their sequence identity', () => {
  const event = normalizeTimingEvent(rawEvent(12, 34, {
    icao: 'ab12cd',
    bearingDeg: 'bad',
    rangeNm: '120.5',
    iid: '7',
  }))
  assert.equal(event.seq, 12)
  assert.equal(event.icao, 'AB12CD')
  assert.equal(event.bearing_deg, null)
  assert.equal(event.range_nm, 120.5)
  assert.equal(event.iid, 7)
})

test('appends sequential packets and deduplicates reconnect overlap by sequence', () => {
  const store = new TimingEventRing(10)
  store.ingest({ now_us: 30, events: [rawEvent(1, 10), rawEvent(2, 20)] }, 100)
  const view = store.ingest({
    now_us: 40,
    events: [rawEvent(2, 21, { icao: 'updated' }), rawEvent(3, 30)],
  }, 100)
  assert.deepEqual(view.events.map(event => event.seq), [1, 2, 3])
  assert.equal(view.events[1].arrival_us, 21)
  assert.equal(view.events[1].icao, 'UPDATED')
})

test('keeps only the newest configured capacity', () => {
  const store = new TimingEventRing(2)
  const view = store.ingest({
    now_us: 40,
    events: [rawEvent(1, 10), rawEvent(2, 20), rawEvent(3, 30)],
  }, 100)
  assert.deepEqual(view.events.map(event => event.seq), [2, 3])
})

test('empty heartbeats advance the clock, prune by age, and reuse unchanged snapshots', () => {
  const store = new TimingEventRing(10)
  const initial = store.ingest({
    now_us: 10_000_000,
    events: [rawEvent(1, 8_000_000), rawEvent(2, 9_500_000)],
  }, 1_000_000)
  const unchanged = store.ingest({ now_us: 10_000_000, events: [] }, 1_000_000)
  assert.equal(unchanged.events, initial.events)
  const pruned = store.ingest({ now_us: 10_000_001, events: [] }, 1_000_000)
  assert.deepEqual(pruned.events.map(event => event.seq), [2])
})

test('selects an inclusive time window and excludes future events', () => {
  const timingView = {
    nowUs: 100,
    events: [
      normalizeTimingEvent(rawEvent(1, 50)),
      normalizeTimingEvent(rawEvent(2, 60)),
      normalizeTimingEvent(rawEvent(3, 70)),
      normalizeTimingEvent(rawEvent(4, 110)),
    ],
  }
  const selected = selectTimingEventWindow(timingView, 40, 0)
  assert.deepEqual(selected.events.map(event => event.seq), [2, 3])
})

test('clock regression starts a clean timing epoch', () => {
  const store = new TimingEventRing(10)
  store.ingest({ now_us: 1_000, events: [rawEvent(100, 990)] }, 100)
  const reset = store.ingest({ now_us: 10, events: [rawEvent(1, 5)] }, 100)
  assert.equal(reset.nowUs, 10)
  assert.deepEqual(reset.events.map(event => event.seq), [1])
})
