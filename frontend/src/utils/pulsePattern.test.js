import assert from 'node:assert/strict'
import test from 'node:test'
import {
  colour, describePattern, describePulse, families, gridLayout, hops, pulseAfterKey, pulseAt, pulseRate, pulseSound, shares,
} from './pulsePattern.js'

const pattern = (kind, gaps) => ({ state: 'complete', kind, pulses: gaps.length, gaps_ms: gaps, cycle_ms: gaps.reduce((a, b) => a + b, 0) })

test('each kind of pattern in words', () => {
  assert.equal(describePattern(pattern('steady', Array(16).fill(6.43))), 'Steady, every 6.43 ms')
  assert.equal(describePattern(pattern('irregular', [6.15, 6.76, 6.5])), 'Irregular, 6.15 to 6.76 ms apart. 3 pulses, repeating every 0.02 s')
  assert.match(describePattern(pattern('alternating', [8.95, 3.15, 8.97, 3.17])), /^Alternating, about 3\.16 ms, then 8\.96 ms\. 4 pulses/)
  assert.match(describePattern(pattern('two_waits', [5.59, 5.59, 6, 5.59])), /^Two waits, about 5\.59 and 6\.00 ms, in a fixed order/)
  assert.equal(describePulse([6.151, 6.529], 1), 'Pulse 2 of 2: 6.53 ms to the next')
})

test('the rate counts every pulse, seen yet or not', () => {
  assert.equal(pulseRate(pattern('alternating', [3.12, 9, 3.12, 9])), 165)
  assert.equal(pulseRate({ state: 'learning', pulses: 128, gaps_ms: [], cycle_ms: 2783 }), 46)
  assert.equal(pulseRate({ state: 'learning', pulses: null, gaps_ms: [], cycle_ms: 2000 }), null)
  assert.equal(pulseRate(null), null)
})

test('hops cover the span and go round a short pattern again', () => {
  const found = hops([10, 20], 95)
  assert.deepEqual(found.map(({ i, from, to }) => [i, from, to]), [[0, 0, 10], [1, 10, 30], [0, 30, 40], [1, 40, 60], [0, 60, 70], [1, 70, 90]])
  assert.deepEqual(found.slice(0, 2).map(hop => hop.share), [0, 1])
  assert.deepEqual(shares([6.43, 6.44]), [0.5, 0.5]) // no wait of a steady radar stands out
})

test('a point of the grid finds its pulse, and past the last one finds none', () => {
  const grid = gridLayout(100, 320)
  assert.deepEqual([grid.columns, grid.cellWidth, grid.height], [32, 10, 40])
  assert.equal(pulseAt(grid, 100, 5, 5), 0)
  assert.equal(pulseAt(grid, 100, 35, 15), 35)
  assert.equal(pulseAt(grid, 100, 35, 35), 99)
  for (const [x, y] of [[45, 35], [-1, 5], [321, 5], [5, -1]]) assert.equal(pulseAt(grid, 100, x, y), null)
})

test('keys move through the pulses and stop at the ends', () => {
  const press = (key, i) => pulseAfterKey(key, i, 100, 32)
  assert.deepEqual([press('ArrowRight', null), press('ArrowRight', 0), press('ArrowDown', 1), press('ArrowUp', 1), press('ArrowRight', 99)], [0, 1, 33, 1, 99])
  assert.deepEqual([press('Home', 50), press('End', 50), press('Tab', 50), press('ArrowLeft', 0)], [0, 99, null, 0])
})

test('the taps of the sound come at the moments of the pulses', () => {
  const rate = 48000, gaps = [3, 9, 4.5], sound = pulseSound(gaps, rate, 1)
  assert.equal(sound.length, rate)
  const starts = []
  for (let i = 0, quiet = Infinity; i < sound.length; i++) {
    if (Math.abs(sound[i]) > 0.02) { if (quiet > 24) starts.push(i * 1000 / rate); quiet = 0 } else quiet++
  }
  const due = []
  for (let t = 0, k = 0; t < 1000; t += gaps[k++ % 3]) due.push(t)
  const inside = due.filter(t => t > 40 && t < 960) // away from the fades
  for (const t of inside) assert.ok(starts.some(start => Math.abs(start - t) < 0.1), `no tap at ${t} ms`)
  assert.equal(starts.filter(t => t > 39.9 && t < 960).length, inside.length)
  assert.ok(sound.every(value => Math.abs(value) <= 0.3001) && sound[0] === 0 && Math.abs(sound.at(-1)) < 1e-6)
})

test('families name the radars on the page, those with a name first', () => {
  const radars = [{ id: 1, pin: { note: 'Gatwick SSR' } }, { id: 2, pin: null }, { id: 3, pin: { note: 'Debden NATS' } }]
  const found = families({ same: [2, 1, 9], mixes: [[], [3]], mixed_into: [9] }, radars, radar => `x/${radar.id}`)
  assert.deepEqual(found, { same: [{ id: 1, name: 'Gatwick SSR' }, { id: 2, name: 'Radar x/2' }], mixes: [[{ id: 3, name: 'Debden NATS' }]], mixedInto: [] })
})

test('a longer wait is brighter', () => {
  assert.equal(colour(0), 'rgb(30,58,98)')
  assert.equal(colour(1), 'rgb(190,222,255)')
})
