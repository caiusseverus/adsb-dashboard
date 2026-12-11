import assert from 'node:assert/strict'
import test from 'node:test'
import { countRadars, describePin, formatAgo, formatKm, radarLabel } from './radarList.js'

test('labels a confirmed radar by code and number, a tentative one by code', () => {
  assert.equal(radarLabel({ iid: 14, number: 2 }), '14-2')
  assert.equal(radarLabel({ iid: 14, number: null }), '14')
})

test('formats distances and ages', () => {
  assert.deepEqual([null, 0.24, 7.4].map(formatKm), ['—', '240 m', '7.4 km'])
  const now = 1_000_000
  assert.deepEqual([-5, 59, 60, 3600, 47 * 3600, 48 * 3600].map(age => formatAgo(now - age, now)),
    ['just now', 'just now', '1 min ago', '1 h ago', '47 h ago', '2 days ago'])
})

test('says whether a pin agrees, disagrees or is missing', () => {
  assert.deepEqual(describePin({ pin: null }), { text: 'No pin', tone: 'none' })
  assert.deepEqual(describePin({ pin: { note: 'Rouen', distance_km: 0.2, agrees: true } }), { text: 'Rouen, 200 m from pin', tone: 'good' })
  assert.deepEqual(describePin({ pin: { note: null, distance_km: 7.4, agrees: false } }), { text: '7.4 km from pin', tone: 'warn' })
})

test('counts radars and the codes they share', () => {
  const radars = [{ iid: 14, confirmed: true }, { iid: 14, confirmed: true }, { iid: 9, confirmed: false }]
  assert.equal(countRadars(radars), '2 confirmed on 1 code · 1 tentative')
})
