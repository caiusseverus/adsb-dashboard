import assert from 'node:assert/strict'
import test from 'node:test'
import { STALE_FIT_S, attentionItems } from './radarOverview.js'

const NOW = 2_000_000_000
const radar = (iid, number, extra = {}) => ({ id: iid * 10 + number, iid, number, confirmed: true, last_seen: NOW - 600, pin: null, sync: null, ...extra })
const pin = (extra = {}) => ({ note: null, distance_km: 0.2, agrees: true, fits_elsewhere: false, overridden: false, ...extra })

test('only pin disagreements and long-quiet radars need a look, pins first', () => {
  const radars = [
    radar(1, 1, { pin: pin(), sync: { usable: false, present: true, holdover: true } }), // holding on a busy code: counted, not listed
    radar(8, 2, { pin: pin({ distance_km: 4.7, fits_elsewhere: true, note: 'Debden' }) }),
    radar(9, 1, { pin: pin({ distance_km: 9.1, fits_elsewhere: true, agrees: false }) }),
    radar(42, 2, { last_seen: NOW - 62 * 3600 }),
    radar(14, 1, { last_seen: NOW - 88 * 3600 }),
    radar(42, 3, { confirmed: false, last_seen: NOW - 99 * 3600 }), // tentative radars are not listed
  ]
  const items = attentionItems(radars, NOW)
  assert.deepEqual(items.map(item => [item.label, item.kinds]), [['II-9/1', ['pin']], ['II-8/2', ['pin']], ['II-14/1', ['stale']], ['SI-26/2', ['stale']]])
  assert.deepEqual(items[0].texts, ["Estimated 9.1 km from its pin. Check the pin."])
  assert.deepEqual(items[1].texts, ['Estimated 4.7 km from its pin. Check the pin.'])
  assert.equal(items[1].note, 'Debden')
  assert.deepEqual(items[2].texts, ['Not located for 3 days. It may have stopped transmitting.'])
  assert.deepEqual(items[3].texts, ['Not located for 2 days. It may have stopped transmitting.'])
  // One radar with both findings is one entry with both reasons, pin first.
  const both = attentionItems([radar(8, 3, { last_seen: NOW - 30 * 3600, pin: pin({ distance_km: 6, agrees: false }) })], NOW)
  assert.equal(both.length, 1)
  assert.deepEqual(both[0].kinds, ['pin', 'stale'])
  assert.deepEqual(attentionItems([radar(5, 1, { last_seen: NOW - STALE_FIT_S + 60 })], NOW), [], 'just under a day is not stale')
})

test('nothing is listed until the radars are read', () => assert.deepEqual(attentionItems(null, NOW), []))
