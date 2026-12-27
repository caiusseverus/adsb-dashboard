import assert from 'node:assert/strict'
import test from 'node:test'
import { liveRadar, understanding } from './radarUnderstanding.js'
import { aircraftByRadar, answersTo, liveCounts } from './verification.js'

const NOW = 1_800_000_000
const LOCKED = { present: true, usable: true, residual_deg: 0.52 }
const radar = extra => ({
  id: 1, iid: 3, confirmed: true, fits: 40, last_seen: NOW - 600, spread_km: 0.4,
  pin: { distance_km: 0.12, agrees: true }, sync: LOCKED, ...extra,
})

test('a radar with a known place and a followed beam is well understood', () => {
  const known = understanding(radar(), NOW)
  assert.deepEqual([known.level, known.title, known.tone], [3, 'Well understood', 'good'])
  assert.equal(known.place.text, 'Known: the estimate is 120 m from your pin')
  assert.equal(known.beam.text, 'Replies typically arrive within 0.5° of it')
  assert.equal(understanding(radar({ pin: null }), NOW).place.text, 'Estimated to about 400 m')
})

test('a radar placed by its pulses is known as well as they tell', () => {
  const pulse = { error_km: 0.14, distance_km: 0.6, used: [51, 0] }
  const place = extra => understanding(radar({ pin: null, spread_km: 12, ...extra }), NOW).place
  assert.deepEqual(place({ pulse }), { tone: 'good', text: 'Known to about 140 m, from pulse timing' })
  assert.equal(place({ pulse: { ...pulse, used: null } }).tone, 'warn')
})

test('a doubt about the place or the beam makes it partly understood, and says which', () => {
  const beam = understanding(radar({ sync: { present: true, usable: false } }), NOW)
  assert.deepEqual([beam.level, beam.beam.label, beam.place.tone], [2, 'Acquiring', 'good'])
  const pin = understanding(radar({ pin: { distance_km: 9, agrees: false } }), NOW)
  assert.equal(pin.level, 2)
  assert.match(pin.place.text, /^In doubt: the estimate is 4\.9 nm/)
  assert.equal(understanding(radar({ pin: null, spread_km: 12 }), NOW).level, 2, 'a wide spread')
  assert.match(understanding(radar({ pin: null, last_seen: NOW - 5 * 86400 }), NOW).place.text, /last located 5 days ago$/)
})

test('replies that arrive off a locked beam count against it', () => {
  const off = understanding(radar(), NOW, true)
  assert.deepEqual([off.level, off.beam.tone, off.beam.label], [2, 'warn', 'Locked'])
})

test('a possible radar, or one with neither, is still being learnt', () => {
  assert.equal(understanding(radar({ confirmed: false, fits: 2 }), NOW).title, 'Still learning')
  assert.equal(understanding(radar({ pin: null, spread_km: null, sync: null }), NOW).level, 1)
})

test('shows the nearest locked radar, and keeps to it while it stays locked', () => {
  const row = (id, km, extra) => ({ radar: radar({ id, ...extra }), from: { km } })
  const rows = [row(1, 90), row(2, 30), row(3, 10, { sync: { present: false } }), row(4, 5, { confirmed: false })]
  assert.equal(liveRadar(rows).radar.id, 2)
  assert.equal(liveRadar(rows, 1).radar.id, 1)
  assert.equal(liveRadar(rows, 3).radar.id, 2, 'the one kept is no longer locked')
  assert.equal(liveRadar([]), null)
  assert.equal(liveRadar(null), null)
})

test('counts the aircraft that answered this radar, not those nearer another beam', () => {
  const reply = (icao, ...ids) => ({ icao, status: ids.length ? 'unique' : 'miss', candidates: ids.map(id => ({ radar: { id } })) })
  const replies = [reply('A', 1), reply('A', 1), reply('B', 1, 2), reply('C', 2, 1), reply('D'), { ...reply('E'), status: 'unassessed' }]
  assert.deepEqual(liveCounts(replies, 1), { aircraft: 2, others: 3, compared: 5, share: 0.6 })
  assert.equal(answersTo(replies[3], 1), false)
  assert.equal(liveCounts([], 1).share, null)
  const by = aircraftByRadar([...replies, reply('A', 2), reply('A', 2)])
  assert.deepEqual([[...by.aircraft], by.several], [[[1, 1], [2, 1]], 1], 'A answered both radars; B and C once only, which can be chance')
})
