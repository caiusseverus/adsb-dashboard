import test from 'node:test'
import assert from 'node:assert/strict'
import { scatterHeight } from './timingScatter.js'
import { buildAirspaceMicroTimelineRows } from './timingMicroTimeline.js'

test('signal points skip missing values and clip to the displayed range', () => {
  const samples = [null, -60, -24, 0].map(signal_dbfs => ({ signal_dbfs }))
  assert.deepEqual(samples.map((_, i) => scatterHeight(samples, i, false)), [null, 0, 0.5, 1])
})

test('intervals use adjacent filtered events and ignore backwards timestamps', () => {
  const events = [100, 100, 1100, 1000, 2000000].map(arrival_us => ({ arrival_us }))
  assert.deepEqual(events.map((_, i) => scatterHeight(events, i, true)), [null, 0, 0.5, null, 1])
})

test('pinning keeps a silent lane without changing the underlying ranking', () => {
  const options = { events: [{ arrival_us: 900000, icao: 'ABC123' }], visibleWindowUs: 1000000, renderNowUs: 1000000, rowLimit: 1 }
  const pinned = buildAirspaceMicroTimelineRows({ ...options, pinnedIcao: 'DEF456' })
  assert.equal(pinned.rows[0].visibleCount, 0)
  assert.equal(pinned.rows[0].icao, 'DEF456')
  const normal = buildAirspaceMicroTimelineRows({ ...options, previousState: pinned.state })
  assert.deepEqual(normal.rows.map(row => row.icao), ['ABC123'])
})
