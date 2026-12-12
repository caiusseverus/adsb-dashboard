import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { describePace, describePins, describeRadars, describeSearch, describeSpacings, formatRate, timingFollows } from './codesTable.js'

const code = (fields = {}) => ({ iid: 14, radars: 2, tentative: 0, pinned: 0, pin_checked: 0, timing_follows: null, ...fields })

test('counts radars found and tentative', () => {
  assert.equal(describeRadars(code({ radars: 0 })), 'None found')
  assert.equal(describeRadars(code()), '2 found')
  assert.equal(describeRadars(code({ radars: 0, tentative: 1 })), '0 found · 1 tentative')
})

test('says how many pins agree with their radars and flags those that do not', () => {
  assert.deepEqual(describePins(code({ radars: 0 })), { text: '—', tone: 'none' })
  assert.deepEqual(describePins(code()), { text: 'No pins', tone: 'none' })
  assert.deepEqual(describePins(code({ pinned: 2, pin_checked: 2 })), { text: '2 of 2 agree', tone: 'good' })
  assert.deepEqual(describePins(code({ pinned: 1, pin_checked: 1 })), { text: '1 of 2 agree', tone: 'none' })
  assert.deepEqual(describePins(code({ pinned: 2, pin_checked: 1 })), { text: '1 of 2 agree · 1 off', tone: 'warn' })
})

test('names the radar the timing follows and formats rates', () => {
  assert.equal(timingFollows(code()), null)
  assert.equal(timingFollows(code({ timing_follows: { id: 9, number: 2 } })), '14-2')
  assert.equal(formatRate(null), '—')
  assert.equal(formatRate(12.345), '12.3')
  assert.equal(formatRate(1234.5), '1235')
})

test('the codes table shows no place or period: those belong to radars', () => {
  const panel = readFileSync(new URL('../components/CodesPanel.jsx', import.meta.url), 'utf8')
  assert.match(panel, /\/api\/radar\/codes/)
  assert.doesNotMatch(panel, /period_s|\.lat\b|\.lon\b|manual_/)
})

test('lists the pulse spacing of each found radar', () => {
  assert.equal(describeSpacings({ spacings: [] }), '—')
  assert.equal(describeSpacings({}), '—')
  assert.equal(
    describeSpacings({ spacings: [{ number: 1, spacing_ms: 6.13 }, { number: 2, spacing_ms: 6.45 }] }),
    '1: 6.13 · 2: 6.45 ms',
  )
})

test('says where the radar search stands on a code', () => {
  const now = 1_800_000_000
  const search = (fields = {}) => code({ search: { state: 'waiting', bursts: 2200, span_s: 1800, due_in_s: 1500, place: 0, settled: false, pending_fits: 0, last: null, ...fields } })
  assert.equal(describeSearch(code(), 1000, now).text, '—')
  assert.equal(describeSearch(search({ state: 'gathering', bursts: 410 }), 1000, now).text, 'Gathering 410 / 1000')
  assert.equal(describeSearch(search({ state: 'due', place: 3 }), 1000, now).text, 'Queued #3')
  assert.equal(describeSearch(search({ state: 'searching' }), 1000, now).text, 'Searching')
  assert.equal(describeSearch(search({ state: 'fitting', pending_fits: 2 }), 1000, now).text, 'Fitting · 2 left')
  assert.equal(describeSearch(search(), 1000, now).text, 'Waiting · next in 25 min')
  const settled = describeSearch(search({ settled: true, due_in_s: 9000 }), 1000, now)
  assert.equal(settled.text, 'Settled · next in 2 h 30 min')
  assert.match(settled.title, /every 3 h/)
  const last = { ts: now - 300, bursts: 2190, found: [{ period_s: 3.9312, outcome: 'usable' }, { period_s: 5.008, outcome: 'not usable' }] }
  const title = describeSearch(search({ last }), 1000, now).title
  assert.match(title, /2200 bursts held, over the last 30 min/)
  assert.match(title, /Last search 5 min ago on 2190 bursts: 3.931 s \(usable\), 5.008 s \(not usable\)/)
})

test('says how hard the search works for the free CPU', () => {
  assert.equal(describePace(null), null)
  assert.equal(describePace({ free_cpu: 0.62, idle_factor: 3 }), 'Search: 62 % CPU free, working 25 % of the time')
  assert.equal(describePace({ free_cpu: null, idle_factor: 1 }), 'Search: free CPU unknown, working 50 % of the time')
})
