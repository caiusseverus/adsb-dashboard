import test from 'node:test'
import assert from 'node:assert/strict'
import { updateActivity } from './liveActivity.js'

const ac = { icao: 'ABC123', registration: 'G-TEST', range_nm: 20, sighting_count: 1 }
const watch = [{ icao: ac.icao, label: 'Favourite', max_range_nm: 25 }]
const ra = { ...ac, acas_ra_active: true, acas_ra_desc: 'Climb', acas_ra_corrective: true, acas_threat_icao: 'DEF456' }

test('initial traffic and reconnect are baselines, emergencies remain visible', () => {
  let state = updateActivity(null, [ac], watch, 0)
  assert.equal(state.recent.length, 0)
  state = updateActivity(state, [], watch, 1000)
  state = updateActivity(state, [{ ...ac, squawk: '7700' }], watch, 8000)
  assert.equal(state.recent.length, 0)
  assert.equal(state.active.get('Emergency-ABC123').description, '7700 · General emergency')
  state = updateActivity(state, [{ ...ac, squawk: '7600' }], watch, 9000)
  const event = state.active.get('Emergency-ABC123')
  assert.equal(event.time, 8000)
  assert.match(event.description, /Radio failure/)
  state = updateActivity(state, [], watch, 10000)
  assert.equal(state.recent[0].state, 'Track lost')
})

test('first visits and range-limited watchlist events are distinct and do not repeat', () => {
  let state = updateActivity(null, [], watch, 0)
  state = updateActivity(state, [{ ...ac, range_nm: 30 }], watch, 1000)
  assert.deepEqual(state.recent.map(e => e.kind), ['First visit'])
  state = updateActivity(state, [ac], watch, 2000)
  assert.equal(state.recent[0].label, 'Favourite')
  state = updateActivity(state, [], watch, 3000)
  state = updateActivity(state, [ac], watch, 4000)
  assert.equal(state.recent.length, 2)
  assert.equal(state.arrivals.length, 0)
  assert.equal(updateActivity(state, [ac], watch, 302000).recent.length, 0)
})

test('ACAS stages update in place and expiry differs from explicit termination', () => {
  const initial = updateActivity(null, [ra, { icao: 'DEF456', callsign: 'BAW22' }], [], 0)
  assert.match(initial.active.get('ACAS-ABC123').description, /Corrective · Climb · Related aircraft BAW22/)
  const changed = updateActivity(initial, [{ ...ra, acas_ra_desc: 'Descend' }], [], 1000)
  assert.equal(changed.active.size, 1)
  assert.equal(changed.recent.length, 0)
  const ended = { ...ra, acas_ra_active: false }
  assert.equal(updateActivity(changed, [ended], [], 2000).recent[0].state, 'Expired')
  assert.equal(updateActivity(changed, [{ ...ended, acas_ra_desc: null }], [], 2000).recent[0].state, 'Cleared')
  assert.equal(updateActivity(changed, [ac], [], 2000).recent[0].state, 'No longer reported')
  assert.equal(updateActivity(changed, [ac], [], 8000).recent[0].state, 'Not seen after gap')
})
