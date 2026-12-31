import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { describeEventLosses, describeRadarOff, stillLosing } from './radarEventLosses.js'

const none = {
  radar_events_total: 0, decoder_queue_messages: 0, radar_queue_events: 0,
  client_queue_events: 0, client_write_events: 0, worker_output_messages: 0,
}

test('shows nothing without losses or without a report', () => {
  assert.equal(describeEventLosses(undefined), null)
  assert.equal(describeEventLosses(none), null)
  assert.equal(describeEventLosses({ ...none, radar_queue_events: null }), null)
})

test('lists only the stages that lost data', () => {
  assert.deepEqual(describeEventLosses({ ...none, radar_events_total: 14278, radar_queue_events: 14275, client_write_events: 3 }), {
    title: 'Radar data is being lost: the system is overloaded',
    detail: '14,275 in the radar queue · 3 while being sent to the radar service',
  })
})

test('results lost on the way back are shown, without blaming a busy system', () => {
  assert.deepEqual(describeEventLosses({ ...none, worker_output_messages: 1200 }), {
    title: 'Radar data is being lost: the link to the radar service is failing or too slow',
    detail: '1,200 results on the way back from the radar service',
  })
  assert.equal(stillLosing({ ...none, worker_output_messages: 4 }, { ...none, worker_output_messages: 5 }), true)
  assert.equal(stillLosing({ ...none, worker_output_messages: null }, { ...none, worker_output_messages: 5 }), false, 'not reported before')
})

test('a loss counts as going on only while its figures grow', () => {
  const lost = { ...none, radar_queue_events: 10 }
  assert.equal(stillLosing(null, lost), false, 'the first report may be of a loss long past')
  assert.equal(stillLosing(lost, lost), false)
  assert.equal(stillLosing(lost, { ...lost, radar_queue_events: 11 }), true)
  assert.equal(stillLosing(lost, none), false, 'the server restarted')
})

test('the radar page polls status once, above the per-IID workspace', () => {
  const page = readFileSync(new URL('../pages/RadarPage.jsx', import.meta.url), 'utf8')
  assert.equal(page.match(/\/api\/status`/g).length, 1)
  const root = page.slice(page.indexOf('export default function RadarPage('))
  assert.match(root, /useRadarStatus\(\)/)
  assert.match(root, /<EventLossNotice losses=\{eventLosses\} debug=\{debugMode\} \/>/)
  assert.match(root, /receiver=\{receiverPosition\}/)
})

test('says why radar is off, and nothing while it is on', () => {
  assert.equal(describeRadarOff(null), null)
  assert.equal(describeRadarOff({ available: true }), null)
  assert.equal(describeRadarOff({}), null, 'an older backend reports no availability')
  const off = describeRadarOff({ available: false, unavailable_reason: 'radar-core binary not found; next restart in 80 s' })
  assert.equal(off.title, 'Radar is off')
  assert.equal(off.detail, 'Radar-core binary not found; next restart in 80 s.')
  assert.match(describeRadarOff({ available: false }).detail, /not running\. It restarts by itself\.$/)
})
