import test from 'node:test'
import assert from 'node:assert/strict'
import { retainReplies, buildBursts, burstSummary, spacingMatch, extendBurstHistory, visibleBursts, overlayStyle } from './timingBursts.js'

const event = (arrival_us, df = 11, iid = 1, icao = 'ABC123') => ({ arrival_us, df, iid, icao })
const start = event(0, 17, null)
const collect = (events, mixed = false) => buildBursts([start, ...events], 1, 2000000, 1500000, mixed, [])

test('group by aircraft and code, close after a strict 200 ms gap and skip expired bursts', () => {
  const bursts = collect([
    event(300000), event(310000), event(600000), event(610000, 11, 1, 'OTHER'),
    event(620000, 11, 2), event(800000), event(1000001), event(1005001), event(1800000), event(1805000),
  ])
  assert.deepEqual(bursts.map(b => b.gaps), [[5], [200]])
  assert.equal(bursts[0].start, 1000001)
  assert.equal(bursts[0].span, 5)
})

test('nearby association ignores cached IIDs and drops competing or unrelated replies', () => {
  const events = [
    event(680000, 4), event(691000, 20, null), event(700000), event(703000, 4, 3),
    event(704000, 17, null), event(705000, 5, 1, 'OTHER'), event(710000), event(712000, 21, null), event(721000, 11, 2),
  ]
  assert.deepEqual(collect(events)[0].replies.map(e => e.df), [11, 11])
  const mixed = collect(events, true)
  assert.equal(mixed[0].start, 691000)
  assert.deepEqual(mixed[0].replies.map(e => e.df), [20, 11, 4, 11])
  assert.deepEqual(burstSummary(mixed), { messages: 4, span: 19, gap: 10, deviation: 0, sequences: [['20 → 11 → 4 → 11', 1]] })
})

test('spacing estimates require support, respect multiples and preserve ambiguity', () => {
  const a = { id: 7, fingerprint: { spacing_ms: 6.45 } }
  const b = { id: 8, fingerprint: { spacing_ms: 6.40 } }
  assert.equal(spacingMatch([6.45], [a]), 'unknown')
  assert.equal(spacingMatch([6.45, 12.9, 5], [a]), '7')
  assert.equal(spacingMatch([6.45, 12.9], [a, b]), 'ambiguous')
  assert.equal(spacingMatch([6.45, 12.9, 5, 8], [a]), 'unknown')
})

test('single DF11 may anchor a candidate but provides no gap estimate', () => {
  const bursts = collect([event(600000), event(601000, 21, null)], true)
  assert.equal(burstSummary(bursts).gap, null)
  assert.equal(bursts[0].match, 'unknown')
  assert.equal(collect([event(600000)]).length, 0)
})

test('keep closed bursts through overlapping windows, expiry, and mode changes', () => {
  const first = { epoch: 1, nowUs: 2e6, events: [start, event(990000, 4), event(1e6), event(1006000)]
    .map((e, seq) => ({ ...e, seq })) }
  const initial = extendBurstHistory(null, first, 1)
  const replay = extendBurstHistory(initial, { ...first, nowUs: 3e6 }, 1)
  assert.equal(replay.bursts.length, 1)
  const later = { epoch: 1, nowUs: 65e6, events: [] }
  const history = extendBurstHistory(replay, later, 1)
  assert.equal(visibleBursts(history, 30e6, false, []).length, 0)
  assert.equal(visibleBursts(history, 300e6, false, [])[0].start, 1e6)
  assert.equal(visibleBursts(history, 300e6, true, [])[0].start, 990000)
  assert.equal(extendBurstHistory(history, { ...later, nowUs: 302e6 }, 1).bursts.length, 0)
  assert.equal(extendBurstHistory(history, { ...later, epoch: 2 }, 1).bursts.length, 0)
  assert.equal(extendBurstHistory(history, later, 2).bursts.length, 0)
  assert.equal(initial.nowUs, 2e6)
  assert.equal(initial.bursts.length, 1)
})

test('long persistence reduces dot radius and opacity', () => {
  for (const [short, long] of [[10, 30], [30, 60], [60, 120], [120, 300]]) {
    assert.ok(overlayStyle(short).radius > overlayStyle(long).radius)
    assert.ok(overlayStyle(short).opacity > overlayStyle(long).opacity)
  }
})

test('switching codes recovers bursts older than the message window without replay duplicates', () => {
  const events = [start, event(1e6), event(1005000), event(2e6, 11, 2), event(2005000, 11, 2)]
    .map((e, seq) => ({ ...e, seq }))
  const replies = retainReplies(retainReplies(null, events, 3e6), events.slice(2), 20e6)
  const timing = { epoch: 1, nowUs: 20e6, events: [], replies }
  const first = extendBurstHistory(null, timing, 1)
  const second = extendBurstHistory(first, timing, 2)
  assert.deepEqual(visibleBursts(first, 30e6, false, []).map(b => b.start), [1e6])
  assert.deepEqual(visibleBursts(second, 30e6, false, []).map(b => b.gaps), [[5]])
  assert.equal(retainReplies(replies, [], 310e6).events.length, 0)
})
