import assert from 'node:assert/strict'
import test from 'node:test'
import { collected, describeSearchNow, isStarting, radarProgress } from './radarProgress.js'

const NOW = 2_000_000_000
const search = { ts: NOW - 12, min_bursts: 1000, min_span_s: 600 }
const code = (iid, state, extra = {}) => ({ iid, search: { state, bursts: 1500, span_s: 700, last: null, ...extra } })
const radar = (confirmed, fits, extra = {}) => ({ confirmed, fits, sync: null, ...extra })
const steps = input => Object.fromEntries((radarProgress({ search, radars: [], codes: [], ...input }) ?? []).map(step => [step.key, step]))

test('a code has collected as much as the lesser of its bursts and its time', () => {
  assert.equal(collected({ bursts: 5000, span_s: 300 }, search), 0.5)
  assert.equal(collected({ bursts: 250, span_s: 6000 }, search), 0.25)
  assert.equal(collected(null, search), null)
  assert.equal(collected({ bursts: 1, span_s: 1 }, null), null)
})

test('it is shown until three radars are confirmed, and only once the lists are read', () => {
  const some = n => Array.from({ length: n }, () => radar(true, 3))
  assert.deepEqual([null, some(0), some(2), some(3)].map(isStarting), [false, true, true, false])
  assert.equal(radarProgress({ codes: null, search, radars: [] }), null)
  assert.equal(radarProgress({ codes: [], search, radars: some(3) }), null)
})

test('before anything is heard the first step says so and the others wait', () => {
  const s = steps({ search: null })
  assert.deepEqual([s.hear.state, s.collect.state, s.search.state, s.confirm.state], ['now', 'wait', 'wait', 'wait'])
  assert.equal(s.locate, undefined)
})

test('collecting shows the code that is furthest, in minutes or in replies', () => {
  const minutes = steps({ codes: [code(3, 'gathering', { span_s: 400 }), code(4, 'gathering', { bursts: 100 })] })
  assert.deepEqual([minutes.hear.state, minutes.collect.state, minutes.collect.text], ['done', 'now', '6 of 10 minutes on the busiest codes.'])
  const replies = steps({ codes: [code(3, 'gathering', { bursts: 400 })] })
  assert.equal(replies.collect.text, '400 of 1,000 groups of replies on the busiest code.')
  assert.equal(replies.search.state, 'wait')
})

test('searching counts the codes searched at least once among those with enough', () => {
  const last = { ts: NOW - 60, bursts: 1200, found: [] }
  const s = steps({ codes: [code(1, 'waiting', { last }), code(2, 'fitting', { last }), code(3, 'due'), code(4, 'due'), code(5, 'gathering')] })
  assert.equal(s.collect.text, '4 of 5 codes have enough. Quiet codes take longer.')
  assert.deepEqual([s.search.state, s.search.share, s.search.text], ['now', 0.5, '2 of 4 codes searched at least once.'])
})

test('confirming says how far the possible radars are', () => {
  assert.equal(steps({ radars: [radar(false, 1), radar(false, 2)] }).confirm.text, '2 possible radars. Each needs 3 separate fits. The furthest has 2.')
  assert.equal(steps({ radars: [radar(true, 3), radar(false, 1)] }).confirm.text, '1 radar confirmed, 1 possible radar. Each needs 3 separate fits.')
})

test('a missing receiver location is named, and locating aircraft only where it is on', () => {
  assert.equal(steps({ placed: false }).place.state, 'problem')
  const s = steps({ locating: true, radars: [radar(true, 3, { sync: { usable: true } })] })
  assert.deepEqual([s.place, s.locate.text], [undefined, '1 radar followed. More radars place more aircraft.'])
})

test('one line says what the search is doing now', () => {
  assert.equal(describeSearchNow([code(20, 'fitting'), code(3, 'due')], search, NOW), 'Working on code SI-4 · 1 code waiting · last report 12 s ago')
  assert.equal(describeSearchNow([code(3, 'due')], search, NOW), 'Pausing between codes · 1 code waiting · last report 12 s ago')
  assert.equal(describeSearchNow([code(3, 'gathering')], { ...search, ts: NOW + 5 }, NOW), 'Listening · last report 0 s ago')
  assert.equal(describeSearchNow([], null, NOW), null)
})
