import assert from 'node:assert/strict'
import test from 'node:test'
import { STALE_FIT_S, attentionItems, summariseOverview, syncState } from './radarOverview.js'

const NOW = 2_000_000_000
const radar = (iid, number, extra = {}) => ({ id: iid * 10 + number, iid, number, confirmed: true, last_seen: NOW - 600, pin: null, sync: null, ...extra })
const pin = (extra = {}) => ({ note: null, distance_km: 0.2, agrees: true, fits_elsewhere: false, overridden: false, ...extra })

test('a radar sync reads as one state', () => {
  assert.equal(syncState(radar(1, 1)), 'notFollowed')
  assert.equal(syncState(radar(1, 1, { sync: { usable: true, present: true } })), 'locked')
  assert.equal(syncState(radar(1, 1, { sync: { usable: false, present: true, holdover: true } })), 'holding')
  assert.equal(syncState(radar(1, 1, { sync: { usable: false, present: true, holdover: false } })), 'acquiring')
  assert.equal(syncState(radar(1, 1, { sync: { usable: false, present: false } })), 'searching')
})

test('only pin disagreements and long-quiet radars need a look, pins first', () => {
  const codes = [{ iid: 8, aircraft: 11, last_heard: NOW - 2 }, { iid: 42, aircraft: 3, last_heard: NOW - 5 }, { iid: 14, aircraft: 0, last_heard: null }]
  const radars = [
    radar(1, 1, { pin: pin(), sync: { usable: false, present: true, holdover: true } }), // holding on a busy code: counted, not listed
    radar(8, 2, { pin: pin({ distance_km: 4.7, fits_elsewhere: true, note: 'Debden' }) }),
    radar(9, 1, { timing: true, pin: pin({ distance_km: 9.1, overridden: true, agrees: false }) }),
    radar(42, 2, { last_seen: NOW - 62 * 3600 }),
    radar(14, 1, { last_seen: NOW - 88 * 3600 }),
    radar(42, 3, { confirmed: false, last_seen: NOW - 99 * 3600 }), // tentative radars are not listed
  ]
  const items = attentionItems(codes, radars, NOW)
  assert.deepEqual(items.map(item => [item.label, item.kind]), [['9-1', 'pin'], ['8-2', 'pin'], ['14-1', 'stale'], ['42-2', 'stale']])
  assert.equal(items[0].text, "Its fits sit 9.1 km from its pin, far beyond their spread, so code 9's timing uses its fitted place. Check the pin.")
  assert.equal(items[1].text, 'Its fits sit 4.7 km from its pin, clear of their spread.', 'code 8 follows another radar, so timing is not mentioned')
  assert.equal(items[1].note, 'Debden')
  assert.equal(attentionItems(codes, [radar(8, 2, { timing: true, pin: pin({ distance_km: 4.7, fits_elsewhere: true }) })], NOW)[0].text, "Its fits sit 4.7 km from its pin, clear of their spread. Code 8's timing still uses the pin.")
  assert.match(items[2].text, /^No usable fit for 3 days; code 14 is not heard now\./)
  assert.match(items[3].text, /^No usable fit for 2 days; code 42 heard 3 aircraft in the last 5 min\./)
  assert.deepEqual(attentionItems(codes, [radar(5, 1, { last_seen: NOW - STALE_FIT_S + 60 })], NOW), [], 'just under a day is not stale')
})

test('the overview counts codes, radars and their sync, with the traffic on found codes', () => {
  const codes = [
    { iid: 1, radars: 2, tentative: 0, aircraft: 7 },
    { iid: 2, radars: 0, tentative: 1, aircraft: 2 },
    { iid: 3, radars: 0, tentative: 0, aircraft: 1 },
    { iid: 4, radars: 1, tentative: 0, aircraft: 11 },
  ]
  const radars = [
    radar(1, 1, { pin: pin(), sync: { usable: true, present: true } }),
    radar(1, 2, { pin: pin({ fits_elsewhere: true }), sync: { usable: false, present: true, holdover: true } }),
    radar(4, 1),
    radar(2, 1, { confirmed: false }),
  ]
  const summary = summariseOverview(codes, radars, NOW)
  assert.deepEqual(summary.codes, { heard: 4, withRadars: 2, tentativeOnly: 1, background: 1 })
  assert.deepEqual(summary.radars, { confirmed: 3, tentative: 1, pinned: 2, pinsAgree: 1 })
  assert.deepEqual(summary.sync, { locked: 1, holding: 1, acquiring: 0, searching: 0, notFollowed: 1 })
  assert.deepEqual(summary.traffic, { least: 7, median: 9, most: 11 })
  assert.equal(summary.attention.length, 1)
})

test('the overview shows what it can while a list is missing', () => {
  const summary = summariseOverview(null, [radar(1, 1)], NOW)
  assert.equal(summary.codes, null)
  assert.equal(summary.radars.confirmed, 1)
  assert.equal(summary.traffic, null)
  assert.deepEqual(summary.attention, [], 'no attention list without the codes, rather than a partial one')
})
