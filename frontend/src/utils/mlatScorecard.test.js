import test from 'node:test'
import assert from 'node:assert/strict'
import { aggregateSources } from './mlatScorecard.js'

const src = (fixes, spikes, median_residual = null) => ({ fixes, spikes, median_residual })

test('quality comes from distance to the other networks, not spikes or pairs', () => {
  const rows = aggregateSources([
    { mlat_sources: { good: src(90, 10, 0), bad: src(100, 0, 1), alone: src(50, 0) } },
    { mlat_sources: { good: src(10, 0, 0), alone: src(1, 1) } },
    {},
  ])
  assert.deepEqual(rows.map(r => [r.source, r.quality, r.compared]),
    [['good', 1, 2], ['bad', 0.5, 1], ['alone', null, 0]])
  assert.equal(rows[0].fixes, 100)
  assert.equal(rows[0].spikeRate, 10 / 110)
})

test('an even number of aircraft uses the midpoint', () => {
  const rows = aggregateSources([0.1, 0.3].map(r => ({ mlat_sources: { a: src(5, 0, r) } })))
  assert.equal(rows[0].medianRes, 0.2)
})

test('delay is reported beside quality and does not lower it', () => {
  const late = { ...src(10, 0, 0), delay_s: 5 }
  const [row] = aggregateSources([{ mlat_sources: { late } }, { mlat_sources: { late: { ...late, delay_s: -1 } } }])
  assert.equal(row.delay, 2)
  assert.equal(row.quality, 1)
  assert.equal(aggregateSources([{ mlat_sources: { a: src(1, 0) } }])[0].delay, null)
})

test('a network is marked once its delay is taken off its fixes', () => {
  const late = { ...src(10, 0, 0), delay_s: 5.4 }
  const corrected = aircraft => aggregateSources(aircraft.map(late => ({ mlat_sources: { late } })))[0].corrected
  assert.equal(corrected([late, { ...late, delay_removed_s: 0 }]), false)
  assert.equal(corrected([{ ...late, delay_removed_s: 0 }, { ...late, delay_removed_s: 5.4 }]), true)
})
