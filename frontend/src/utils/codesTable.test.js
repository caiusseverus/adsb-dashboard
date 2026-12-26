import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { describePace, describePins, describeRadarSyncs, describeRadars, describeSearch, describeSpacings, formatRate, searchWord, shortName, splitCodes } from './codesTable.js'

const code = (fields = {}) => ({ iid: 14, radars: 2, tentative: 0, pinned: 0, pin_checked: 0, ...fields })

test('counts radars located and possible', () => {
  assert.equal(describeRadars(code({ radars: 0 })), 'None')
  assert.equal(describeRadars(code()), '2')
  assert.equal(describeRadars(code({ radars: 0, tentative: 1 })), '0 · 1 possible')
})

test('says how many pins agree with their radars and flags those that do not', () => {
  assert.deepEqual(describePins(code({ radars: 0 })), { text: '—', tone: 'none' })
  assert.deepEqual(describePins(code()), { text: 'No pins', tone: 'none' })
  assert.deepEqual(describePins(code({ pinned: 2, pin_checked: 2 })), { text: '2 of 2 agree', tone: 'good' })
  assert.deepEqual(describePins(code({ pinned: 1, pin_checked: 1 })), { text: '1 of 2 agree', tone: 'none' })
  assert.deepEqual(describePins(code({ pinned: 2, pin_checked: 1 })), { text: '1 of 2 agree · 1 off', tone: 'warn' })
})

test('formats rates', () => {
  assert.equal(formatRate(null), '—')
  assert.equal(formatRate(12.345), '12.3')
  assert.equal(formatRate(1234.5), '1235')
})

test('the codes table shows no place or period: those belong to radars', () => {
  const panel = readFileSync(new URL('../components/CodesPanel.jsx', import.meta.url), 'utf8')
  // The panel reads the codes through the page's shared store (useRadarCodes).
  assert.match(panel, /useRadarCodes/)
  assert.match(readFileSync(new URL('../hooks/useRadarCodes.js', import.meta.url), 'utf8'), /\/api\/radar\/codes/)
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
  const overall = { min_bursts: 1000, min_span_s: 600 }
  const search = (fields = {}) => code({ search: { state: 'waiting', bursts: 2200, span_s: 1800, due_in_s: 1500, place: 0, settled: false, pending_fits: 0, last: null, ...fields } })
  assert.equal(describeSearch(code(), overall, now).text, '—')
  assert.equal(describeSearch(search({ state: 'gathering', bursts: 410 }), overall, now).text, 'Gathering 410 / 1000')
  assert.equal(describeSearch(search({ state: 'gathering', bursts: 2400, span_s: 250 }), overall, now).text, 'Gathering · 4 of 10 min')
  assert.equal(describeSearch(search({ state: 'gathering', bursts: 410 }), null, now).text, 'Gathering 410')
  // The tooltip names whichever need is still short: bursts, time, or both.
  const need = fields => describeSearch(search({ state: 'gathering', ...fields }), overall, now).title.split('\n').at(-1)
  assert.match(need({ bursts: 410, span_s: 900 }), /^The next search needs 1000 bursts spread over 10 min: still 590 more bursts\./)
  assert.match(need({ bursts: 2400, span_s: 250 }), /: still 6 more min of them\./)
  assert.match(need({ bursts: 410, span_s: 250 }), /: still 590 more bursts and 6 more min of them\./)
  assert.equal(describeSearch(search({ state: 'due', place: 3 }), overall, now).text, 'Queued #3')
  assert.equal(describeSearch(search({ state: 'searching' }), overall, now).text, 'Searching')
  assert.equal(describeSearch(search({ state: 'fitting', pending_fits: 2 }), overall, now).text, 'Fitting · 2 left')
  assert.equal(describeSearch(search(), overall, now).text, 'Waiting · next in 25 min')
  assert.equal(describeSearch(search({ due_in_s: 0 }), overall, now).text, 'Waiting · for new traffic')
  const settled = describeSearch(search({ settled: true, due_in_s: 9000 }), overall, now)
  assert.equal(settled.text, 'Settled · next in 2 h 30 min')
  assert.match(settled.title, /every 3 h/)
  const last = { ts: now - 300, bursts: 2190, found: [{ period_s: 3.9312, outcome: 'usable' }, { period_s: 5.008, outcome: 'not usable' }] }
  const title = describeSearch(search({ last }), overall, now).title
  assert.match(title, /2200 bursts held, over the last 30 min/)
  assert.match(title, /Last search 5 min ago on 2190 bursts: 3.931 s \(usable\), 5.008 s \(not usable\)/)
})

test('says in plain words where the search stands', () => {
  const word = state => searchWord(code({ search: { state } }))
  assert.deepEqual(['gathering', 'due', 'searching', 'fitting', 'waiting'].map(word), ['Waiting for traffic', 'Searching', 'Searching', 'Searching', 'Up to date'])
  assert.equal(searchWord(code()), '—')
})

test('says how hard the search works for the free CPU', () => {
  assert.equal(describePace(null), null)
  assert.equal(describePace({ free_cpu: 0.62, idle_factor: 3 }), 'Search: 62% CPU free, working 25% of the time')
  assert.equal(describePace({ free_cpu: null, idle_factor: 1 }), 'Search: free CPU unknown, working 50% of the time')
})

const synced = (number, sync, extra = {}) => ({ id: number, iid: 14, number, confirmed: true, pin: null, sync: { present: true, sync_frames: 50, rejected_frames: 2, ...sync }, ...extra })

test('shows the sync of each found radar on the code, from the radar list', () => {
  const labels = radars => describeRadarSyncs(code(), radars).map(b => [b.label, b.tone])
  assert.deepEqual(labels(null), [['—', 'none']])
  assert.deepEqual(labels([{ ...synced(1, { usable: true }), iid: 15 }, { ...synced(1, {}), confirmed: false }, synced(3, {}, { ghost_of: { id: 1 } })]), [['—', 'none']],
    'other codes, tentative radars and copies are not this code\'s')
  assert.deepEqual(labels([synced(1, { usable: true })]), [['Locked', 'good']])
  assert.deepEqual(labels([
    synced(2, { usable: false, holdover: true }, { pin: { note: 'Reims-Champagne Air Base (suspected position)' } }),
    synced(1, { usable: true }, { pin: { note: 'RAF Lakenheath' } }),
    synced(3, null, { sync: null }),
  ]), [['1 RAF Lakenheath · Locked', 'good'], ['2 Reims-Champagne… · Holding', 'warn'], ['3 · No data', 'none']])
})

test('a badge says why a radar is not locked, and what its state rests on', () => {
  const [badge] = describeRadarSyncs(code(), [synced(1, { usable: false, not_usable: 'model_loose', sync_model: 'disciplined', bursts: 40 }, { pin: { note: 'RAF Lakenheath' } })])
  assert.equal(badge.title, 'Radar II-14/1 (RAF Lakenheath): Model fits its bursts loosely. timing from the disciplined model · lane sync: 50 of 52 frames agreed · lane sync 40 bursts held')
})

test('pin notes cut to a short name', () => {
  assert.deepEqual(
    ['Aberporth airfield; satellite and street view', "St Anne's NATS (Blackpool)", 'Saint-Hubert, next to the airbase', 'Vélizy-Villacoublay Air Base', null].map(shortName),
    ['Aberporth…', "St Anne's NATS", 'Saint-Hubert', 'Vélizy-Villacou…', ''],
  )
})

test('codes with no radar fold away unless selected or being searched', () => {
  const codes = [
    { iid: 1, radars: 2, tentative: 0 },
    { iid: 2, radars: 0, tentative: 1 },
    { iid: 3, radars: 0, tentative: 0 },
    { iid: 5, radars: 0, tentative: 0, search: { state: 'searching' } },
    { iid: 6, radars: 0, tentative: 0, search: { state: 'gathering' } },
    { iid: 7, radars: 0, tentative: 0 },
  ]
  const { shown, folded } = splitCodes(codes, 7)
  assert.deepEqual(shown.map(c => c.iid), [1, 2, 5, 7])
  assert.deepEqual(folded.map(c => c.iid), [3, 6])
  assert.deepEqual(splitCodes(null, null), { shown: [], folded: [] })
})
