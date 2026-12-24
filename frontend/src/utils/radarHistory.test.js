import assert from 'node:assert/strict'
import test from 'node:test'
import { describeEvent, eventSubject, formatEventTime, recentEvents } from './radarHistory.js'

const event = (kind, detail = {}, extra = {}) => ({ ts: 1000, radar_id: 11, iid: 8, number: 2, kind, detail, ...extra })

test('each kind of event in words', () => {
  const say = (kind, detail, extra) => describeEvent(event(kind, detail, extra))
  assert.equal(say('restarted', { radars: 70 }, { radar_id: null, iid: null, number: null }), 'Dashboard restarted.')
  assert.equal(say('found'), 'Located.')
  assert.equal(say('dropped', { confirmed: false }), 'No longer seen.')
  assert.equal(say('dropped', { confirmed: true }), 'Removed.')
  assert.equal(say('merged', { into_number: 2, how: 'beam', km: 5.5 }, { iid: 1 }), 'Same radar as II-1/2; merged.')
  assert.equal(say('code_changed', { from_iid: 9, from_number: 3, km: 1.2 }, { iid: 3, number: 4 }), 'Changed code from II-9/3.')
  assert.equal(say('fits_left_pin', { distance_km: 4.7, spread_km: 0.8 }), 'Estimate now 2.5 nm from the pin.')
  assert.equal(say('fits_back_on_pin', { distance_km: 0.3 }), 'Estimate agrees with the pin again.')
  assert.equal(say('place_moved', { from: { lat: 52, lon: 0.5 }, to: { lat: 52.02, lon: 0.5 }, moved_km: 2.2, spread_km: 0.2 }), 'Estimate moved 1.2 nm N.')
  assert.equal(say('gone_quiet', { last_fit: 0 }), 'Not located for a day.')
  assert.equal(say('fitting_again', { quiet_s: 3 * 86400 }), 'Located again after 3 days.')
  assert.equal(say('fitting_again', { quiet_s: 30 * 3600 }), 'Located again after 30 h.')
  assert.equal(say('something_new'), 'Changed.')
})

test('pin changes say what changed', () => {
  const at = (note = null, lat = 52.4079) => ({ lat, lon: 0.5695, note })
  assert.equal(describeEvent(event('pin', { old: null, new: at('RAF Lakenheath'), moved_km: null })), 'Pin set: RAF Lakenheath.')
  assert.equal(describeEvent(event('pin', { old: null, new: at(), moved_km: null })), 'Pin set: 52.4079, 0.5695.')
  assert.equal(describeEvent(event('pin', { old: at('Debden'), new: null, moved_km: null })), 'Pin cleared (was Debden).')
  assert.equal(describeEvent(event('pin', { old: at('A'), new: at('A', 52.41), moved_km: 0.23 })), 'Pin moved 230 m.')
  assert.equal(describeEvent(event('pin', { old: at('A'), new: at('B'), moved_km: 0 })), 'Pin renamed from A to B.')
  assert.equal(describeEvent(event('pin', { old: at(), new: at('B', 52.41), moved_km: 0.23 })), 'Pin moved 230 m, named B.')
  // Review 23.2: a pin change records how the fits sit against the new pin, not as the fits moving.
  assert.equal(describeEvent(event('pin', { old: at('A'), new: at('A', 52.47), moved_km: 6.67, fits: 'clear' })), 'Pin moved 3.6 nm. The estimate is elsewhere.')
  assert.equal(describeEvent(event('pin', { old: null, new: at('A'), moved_km: null, fits: 'on' })), 'Pin set: A.')
})

test('who an event is about', () => {
  assert.equal(eventSubject(event('found')), 'II-8/2')
  assert.equal(eventSubject(event('dropped', {}, { number: null, iid: 17 })), 'SI-1 (possible)')
  assert.equal(eventSubject(event('restarted', {}, { radar_id: null })), null)
})

test('recent events are those of the last week', () => {
  const now = 10 * 86400
  const events = [event('found', {}, { ts: now - 3600 }), event('found', {}, { ts: now - 8 * 86400 })]
  assert.equal(recentEvents(events, now).length, 1)
  assert.equal(recentEvents([event('timing_switch', {}, { ts: now })], now).length, 0, 'a kind no longer meant for anyone')
  assert.deepEqual(recentEvents(null, now), [])
})

test('an event has its time, with the date when it is over a day old', () => {
  const now = Date.UTC(2026, 11, 24, 12) / 1000
  assert.equal(formatEventTime(now - 3600, now), '11:00 UTC')
  assert.equal(formatEventTime(now - 2 * 86400, now), '22 Dec 2026, 12:00 UTC')
})
