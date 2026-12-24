import test from 'node:test'
import assert from 'node:assert/strict'
import { normalizeTimingEvent } from '../hooks/useTimingEventBuffer.js'
import { advanceFieldClock, fieldFrame, messageFieldPointColour, onSector, rateBins, sectorEnd } from './messageField.js'

const event = normalizeTimingEvent([1, 100, 17, 14, null, 6, 'abc123', null, null, null])
const zero = normalizeTimingEvent([2, 101, 11, 7, 0, 4, 'abc123', 0, 0, 0, 0])
const options = { mode: 'bearing-signal', persistenceUs: 100, iidFilter: 'all' }

test('unknowns stay distinct from valid zero coordinates, IID and signal', () => {
  for (const key of ['bearing_deg', 'range_nm', 'iid', 'signal_dbfs', 'position_age_s']) {
    assert.equal(event[key], null)
    assert.equal(zero[key], 0)
  }
  assert.notEqual(messageFieldPointColour(event, 'signal'), messageFieldPointColour(zero, 'signal'))
})
test('statistics use only points inside the rendered time and signal bounds', () => {
  const events = [event, zero, { ...zero, signal_dbfs: -50 }]
  const frame = fieldFrame({ events }, 101, options)
  assert.deepEqual(frame.events, [zero])
  assert.equal(frame.strongest, 0)
  assert.equal(frame.missing, 1)
  assert.equal(frame.outside, 1)
  assert.equal(fieldFrame({ events }, 100, options).strongest, null)
})
test('dense windows avoid argument limits', () => {
  assert.equal(fieldFrame({ events: Array(240000).fill(zero) }, 101, options).events.length, 240000)
})

test('filters preserve unknown IIDs and separate inferred from observed', () => {
  const unknown = { ...zero, iid: null }
  const inferred = { ...zero, df: 4, iid: 7 }
  const view = { events: [unknown, zero, inferred] }
  const frame = fieldFrame(view, 101, { ...options, iidFilter: 'exclude-zero' })
  assert.deepEqual(frame.events, [unknown, inferred])
  assert.equal(frame.inferred, 1)
  assert.deepEqual(fieldFrame(view, 101, { ...options, observedOnly: true }).events, [zero])
})

test('signal-time accepts missing positions, age filter rejects stale and unknown positions', () => {
  const events = [{ ...event, signal_dbfs: -4 }, zero, { ...zero, position_age_s: 8 }]
  const settings = { ...options, mode: 'signal-time' }
  assert.equal(fieldFrame({ events }, 101, settings).events.length, 3)
  assert.deepEqual(fieldFrame({ events }, 101, { ...settings, maxAge: 4 }).events, [zero])
})

test('a sector may cross north, and its plot runs on past 360', () => {
  const at = bearing_deg => ({ ...zero, bearing_deg })
  const events = [355, 0, 5, 180, 349].map(at)
  const settings = { ...options, minBearing: 350, maxBearing: 10 }
  assert.deepEqual(fieldFrame({ events }, 101, settings).events.map(e => e.bearing_deg), [355, 0, 5])
  assert.deepEqual(fieldFrame({ events }, 101, { ...options, minBearing: 100, maxBearing: 200 }).events.map(e => e.bearing_deg), [180])
  const end = sectorEnd(350, 10)
  assert.deepEqual([355, 0, 5].map(b => onSector(b, 350, end)), [355, 360, 365])
  assert.equal(sectorEnd(0, 360), 360)
  assert.equal(onSector(5, 0, 360), 5)
  assert.deepEqual([...rateBins([355, 5, 5].map(at), 'bearing', 350, end, 1, 2)], [1, 2])
})

test('rates include the upper endpoint and use the selected duration', () => {
  const bins = rateBins([zero, { ...zero, range_nm: 50 }], 'range', 0, 50, 5, 2)
  assert.deepEqual([...bins], [0.2, 0.2])
})

test('motion follows animation frames despite delayed, early and regressing packet clocks', () => {
  const start = { nowUs: 10_000_000, receivedAtMs: 0, epoch: 'a' }
  let clock = advanceFieldClock(null, start, 0)
  assert.equal(clock.renderNowUs, 9_350_000)
  for (const [ms, error] of [[7, 0], [14, -200000], [31, 300000], [48, -1000000]]) {
    const next = advanceFieldClock(clock, { ...start, nowUs: start.nowUs + error }, ms)
    const speed = (next.renderNowUs - clock.renderNowUs) / (ms - clock.now) / 1000
    assert.ok(speed >= 0.969 && speed <= 1.031)
    clock = next
  }
  assert.equal(advanceFieldClock(clock, { ...start, epoch: 'b', nowUs: 700000 }, 50).renderNowUs, 100000)
  assert.equal(advanceFieldClock(clock, start, 2500).renderNowUs, 11850000)
})

test('rate histograms split full bearings at 5 degrees and divide range into 72 bins', () => {
  for (const [axis, key, max] of [['bearing', 'bearing_deg', 360], ['range', 'range_nm', 144]]) {
    const step = max / 72
    const events = [0, step - 0.01, step, max].map(value => ({ [key]: value }))
    const bins = rateBins(events, axis, 0, max, 1)
    assert.equal(bins.length, 72)
    assert.equal(bins[0], 2)
    assert.equal(bins[1], 1)
    assert.equal(bins[71], 1)
  }
})
