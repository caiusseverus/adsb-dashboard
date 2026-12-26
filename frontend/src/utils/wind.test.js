import test from 'node:test'
import assert from 'node:assert/strict'
import { bandLabel, besideReceiver, column, days, emptyReason, heights, heightToShow, speedColour, speedLabel, SPEEDS,
  temperatureText, windText } from './wind.js'

const cell = (height, lat = 51, lon = 0, weak = false) => ({ height, lat, lon, weak, from: 270, speed: 50 })

test('heights are listed from the top, and the best covered one is shown first', () => {
  const list = heights([cell(20000), cell(36000), cell(36000, 52), cell(38000, 51, 0, true), cell(38000, 52, 0, true), cell(38000, 53, 0, true)])
  assert.deepEqual(list.map(entry => [entry.height, entry.places, entry.sure]), [[38000, 3, 0], [36000, 2, 2], [20000, 1, 1]])
  assert.equal(heightToShow(list, null), 36000)
  assert.equal(heightToShow(list, 20000), 20000)
  assert.equal(heightToShow(list, 4000), 36000)
  assert.equal(heightToShow([], 4000), null)
})

test('one place at every height', () => {
  assert.deepEqual(column([cell(20000), cell(36000), cell(38000, 52)], 51, 0).map(c => c.height), [36000, 20000])
})

test('places across 180° are drawn beside the receiver', () => {
  assert.equal(besideReceiver(-179.25, 179.9), 180.75)
  assert.equal(besideReceiver(179.25, -179.9), -180.75)
  assert.equal(besideReceiver(-0.75, 0.2), -0.75)
  assert.equal(besideReceiver(-0.75), -0.75)
})

test('words and colours', () => {
  assert.equal(windText({ from: 5, speed: 12 }), '005° 12 kt')
  assert.equal(windText({ from: 0, speed: 12 }), '360° 12 kt')
  assert.equal(windText({ from: 0, speed: 0 }), 'calm')
  assert.equal(temperatureText(-54.6), '−55 °C')
  assert.equal(temperatureText(3.2), '3 °C')
  assert.equal(temperatureText(-0.2), '0 °C')
  assert.equal(bandLabel(36000, 2000), '36,000–38,000 ft')
  assert.equal(speedColour(0), SPEEDS[0][1])
  assert.equal(speedColour(79), SPEEDS[2][1])
  assert.equal(speedColour(200), SPEEDS[4][1])
  assert.deepEqual([speedLabel(0), speedLabel(4)], ['0–20', '120+'])
})

test('half hours are grouped into UTC days, latest first', () => {
  assert.deepEqual(days([0, 84600, 86400]), [{ day: '1970-01-02', times: [86400] }, { day: '1970-01-01', times: [0, 84600] }])
})

test('an empty map says why', () => {
  const clock = ts => `T${ts}`
  const base = { beast: true, decoder: true, receiver: [51, 0], cells: [], status: { last: null, ready_ts: 1800, aircraft_now: 4 } }
  assert.equal(emptyReason({ ...base, cells: [cell(1)] }, clock), null)
  assert.match(emptyReason(base, clock), /4 aircraft so far.*T1800/)
  assert.match(emptyReason({ ...base, beast: false }, clock), /Beast/)
  assert.match(emptyReason({ ...base, decoder: false }, clock), /fast decoder/)
  assert.match(emptyReason({ ...base, receiver: null }, clock), /location/)
  assert.match(emptyReason({ ...base, status: { last: { aircraft: 0 }, aircraft_now: 0 } }, clock), /only when a radar asks/)
  assert.match(emptyReason({ ...base, status: { last: { aircraft: 9, learned: false }, aircraft_now: 3 } }, clock), /learning/)
})
