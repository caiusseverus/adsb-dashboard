import assert from 'node:assert/strict'
import test from 'node:test'
import { SORTS, listedRadars, matches, radarRow, sortRows } from './radarTable.js'

const RECEIVER = { lat: 52, lon: 0 }
const make = (id, iid, number, north, extra = {}) => radarRow({
  id, iid, number, confirmed: true, lat: 52 + north, lon: 0, place: { lat: 52 + north, lon: 0 }, period_s: 4, last_seen: 1000, pin: null, sync: null, ...extra,
}, RECEIVER)
const pin = (note, km) => ({ note, distance_km: km, agrees: true })
const near = make(1, 14, 2, 0.1, { pin: pin('Debden NATS', 0.4), sync: { present: true, usable: true, sync_frames: 1 } })
const far = make(2, 3, 1, 3, { period_s: 8, last_seen: 2000 })
const mid = make(3, 14, 1, -1, { pin: pin('Paris Orly', 0.1) })
const maybe = make(4, 14, null, 0.05, { confirmed: false })
const ROWS = [far, maybe, mid, near]
const ids = rows => rows.map(row => row.radar.id)

test('every column sorts both ways, and radars without a value come last', () => {
  const order = sort => ids(sortRows(ROWS, sort))
  assert.deepEqual(order('distance'), [4, 1, 3, 2])
  assert.deepEqual(order('-distance'), [2, 3, 1, 4])
  assert.deepEqual(order('radar'), [2, 3, 1, 4])
  assert.deepEqual(order('-radar'), [4, 1, 3, 2])
  assert.deepEqual(order('rotation').at(-1), 2)
  assert.deepEqual(order('located')[0], 2, 'the latest first')
  assert.deepEqual(order('sync')[0], 1, 'locked first')
  assert.deepEqual(order('pin'), [3, 1, 2, 4])
  assert.deepEqual(order('-pin'), [1, 3, 2, 4])
  for (const sort of SORTS) assert.equal(order(sort).length, 4, sort)
})

test('the pin error sorts by the pulse timing where there is one, and the rotation by the period in use', () => {
  const byPulses = make(5, 9, 1, 1, { pin: pin('Gatwick', 0.9), pulse: { distance_km: 0.02 }, sync: { usable: true, period_s: 12 } })
  assert.deepEqual(ids(sortRows([...ROWS, byPulses], 'pin')), [5, 3, 1, 2, 4])
  const unpinned = make(6, 9, 2, 1, { pulse: { distance_km: 0.01 } })
  assert.equal(ids(sortRows([unpinned, ...ROWS], 'pin')).indexOf(6) > 1, true)
  assert.equal(ids(sortRows([byPulses, ...ROWS], 'rotation')).at(-1), 5)
})

test('without a receiver the list is in the order of the codes', () => {
  assert.deepEqual(ids(sortRows(ROWS.map(row => radarRow(row.radar, null)), 'distance')), [2, 3, 1, 4])
})

test('finds a radar by its label or name', () => {
  assert.ok(matches(near, 'debden') && matches(near, 'II-14/2') && matches(near, ' nats 14 ') && matches(near, ''))
  assert.ok(!matches(near, 'orly') && !matches(far, 'debden'))
})

test('lists located radars, those of one code, and always the open one', () => {
  const list = options => ids(listedRadars(ROWS, options))
  assert.deepEqual(list({}), [1, 3, 2])
  assert.deepEqual(list({ possible: true }), [4, 1, 3, 2])
  assert.deepEqual(list({ iid: 14 }), [4, 1, 3], 'a chosen code shows its possible radars too')
  assert.deepEqual(list({ iid: 3, openId: 1 }), [1, 2])
  assert.deepEqual(list({ openId: 4, text: 'orly' }), [4, 3])
})
