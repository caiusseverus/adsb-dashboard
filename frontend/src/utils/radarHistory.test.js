import assert from 'node:assert/strict'
import test from 'node:test'
import { describeEvent, eventSubject, recentEvents } from './radarHistory.js'

const event = (kind, detail = {}, extra = {}) => ({ ts: 1000, radar_id: 11, iid: 8, number: 2, kind, detail, ...extra })

test('each kind of event in words', () => {
  assert.equal(describeEvent(event('restarted', { radars: 70 }, { radar_id: null, iid: null, number: null })), 'Backend started. Changes while it was down are not recorded.')
  assert.equal(describeEvent(event('found')), 'Confirmed: its third usable fit.')
  assert.equal(describeEvent(event('dropped', { confirmed: false })), 'Tentative radar dropped: no further fits.')
  assert.equal(describeEvent(event('dropped', { confirmed: true })), 'Left the list of radars.')
  assert.equal(describeEvent({ ...event('merged', { into_number: 2, how: 'beam', km: 5.5 }), iid: 1 }),
    'Joined into II-1/2: the same radar, listed twice (beams turned together, 5.5 km apart).')
  assert.equal(describeEvent({ ...event('code_changed', { from_iid: 9, from_number: 3, km: 1.2 }), iid: 3, number: 4 }),
    'Changed code: it was II-9/3. Same place, turn period and pulse spacing, and it fell silent on the old code (places 1.2 km apart).')
  assert.equal(describeEvent(event('fits_left_pin', { distance_km: 4.7, spread_km: 0.8 })), 'Fits moved clear of the pin: fitted place 4.7 km from it, spread 800 m.')
  assert.equal(describeEvent(event('fits_back_on_pin', { distance_km: 0.3 })), 'Fits back around the pin: fitted place 300 m from it.')
  assert.equal(
    describeEvent(event('place_moved', { from: { lat: 52, lon: 0.5 }, to: { lat: 52.02, lon: 0.5 }, moved_km: 2.2, spread_km: 0.2 })),
    'Fitted place moved 2.2 km N, spread 200 m.',
  )
  assert.equal(describeEvent(event('gone_quiet', { last_fit: 0 })), 'No usable fit for a day.')
  assert.equal(describeEvent(event('fitting_again', { quiet_s: 3 * 86400 })), 'Fitting again after 3 days without a usable fit.')
  assert.equal(describeEvent(event('fitting_again', { quiet_s: 30 * 3600 })), 'Fitting again after 30 h without a usable fit.')
  assert.equal(describeEvent(event('timing_switch', { from_id: 9, from_number: 1 })), "Its sync became the one its code's timing followed, instead of II-8/1's.")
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
  assert.equal(describeEvent(event('pin', { old: at('A'), new: at('A', 52.47), moved_km: 6.67, fits: 'clear' })), 'Pin moved 6.7 km. Its fits sit clear of it.')
  assert.equal(describeEvent(event('pin', { old: null, new: at('A'), moved_km: null, fits: 'on' })), 'Pin set: A. Its fits agree with it.')
})

test('who an event is about', () => {
  assert.equal(eventSubject(event('found')), 'II-8/2')
  assert.equal(eventSubject(event('dropped', {}, { number: null, iid: 17 })), 'SI-1 (tentative)')
  assert.equal(eventSubject(event('restarted', {}, { radar_id: null })), null)
})

test('recent events are those of the last week', () => {
  const now = 10 * 86400
  const events = [event('found', {}, { ts: now - 3600 }), event('found', {}, { ts: now - 8 * 86400 })]
  assert.equal(recentEvents(events, now).length, 1)
  assert.deepEqual(recentEvents(null, now), [])
})
