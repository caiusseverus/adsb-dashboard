import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { describeEventLosses, describeRadarOff } from './radarEventLosses.js'

const none = {
  radar_events_total: 0, decoder_queue_messages: 0, radar_queue_events: 0,
  client_queue_events: 0, client_write_events: 0, solver_queue_frames: 0,
}

test('shows nothing without losses, without a report, or with an unknown solver count', () => {
  assert.equal(describeEventLosses(undefined), null)
  assert.equal(describeEventLosses(none), null)
  assert.equal(describeEventLosses({ ...none, solver_queue_frames: null }), null)
})

test('totals radar events and lists only the stages that lost data', () => {
  assert.deepEqual(describeEventLosses({ ...none, radar_events_total: 14278, radar_queue_events: 14275, client_write_events: 3 }), {
    title: '14,278 radar events lost since the last restart',
    detail: '14,275 in the backend radar queue · 3 while being sent to the worker',
  })
})

test('reports solver frames without calling them events', () => {
  assert.deepEqual(describeEventLosses({ ...none, solver_queue_frames: 2 }), {
    title: 'Radar data lost since the last restart',
    detail: '2 frames in the position solver queue',
  })
})

test('the radar page polls status once, above the per-IID workspace', () => {
  const page = readFileSync(new URL('../pages/RadarPage.jsx', import.meta.url), 'utf8')
  assert.equal(page.match(/\/api\/status`/g).length, 1)
  const root = page.slice(page.indexOf('export default function RadarPage('))
  assert.match(root, /useRadarStatus\(\)/)
  assert.match(root, /<EventLossNotice losses=\{eventLosses\} \/>/)
  assert.match(root, /receiverPosition=\{receiverPosition\}/)
})

test('says why radar is off, and nothing while it is on', () => {
  assert.equal(describeRadarOff(null), null)
  assert.equal(describeRadarOff({ available: true }), null)
  assert.equal(describeRadarOff({}), null, 'an older backend reports no availability')
  const off = describeRadarOff({ available: false, unavailable_reason: 'radar-core binary not found; next restart in 80 s' })
  assert.equal(off.title, 'Radar is off')
  assert.match(off.detail, /^radar-core binary not found; next restart in 80 s\. The rest of the dashboard carries on/)
})
