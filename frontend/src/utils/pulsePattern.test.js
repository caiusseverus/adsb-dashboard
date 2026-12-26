import assert from 'node:assert/strict'
import test from 'node:test'
import {
  colour, describePattern, describePulse, describeWaits, families, gridLayout, laterLine, nth, pulseAfterKey, pulseAt, pulseRate, pulseSound, rhythms,
  shares, slowness, timeline,
} from './pulsePattern.js'

const pattern = (kind, gaps, turns = [], parts = [{ start: 0, shared: [] }]) => (
  { state: 'complete', kind, pulses: gaps.length, gaps_ms: gaps, turns_ms: turns, parts, cycle_ms: gaps.reduce((a, b) => a + b, 0) })
const mean = values => values.reduce((a, b) => a + b, 0) / values.length
const two = [{ start: 0, shared: [] }, { start: 3, shared: [] }]

test('each kind of pattern in words', () => {
  assert.equal(describePattern(pattern('steady', Array(16).fill(6.43))), 'Steady, every 6.43 ms')
  assert.equal(describePattern(pattern('irregular', [6.15, 6.76, 6.5])), 'Irregular, 6.15 to 6.76 ms apart. 3 pulses, repeating every 0.02 s')
  assert.match(describePattern(pattern('turns', [8.95, 3.15, 8.97, 3.17], [3.16, 8.96])), /^Alternating, about 3\.16 ms, then 8\.96 ms\. 4 pulses/)
  assert.equal(describePattern(pattern('turns', [9.6, 17.73, 12.4], [9.6, 17.73, 12.4])), 'Three waits in turn, about 9.60, 17.73 and 12.40 ms')
  assert.equal(describePattern(pattern('irregular', [6, 7, 6.5, 6.2, 6.1, 6.9], [], two)), 'Two rhythms, interleaved pulse by pulse. 6 pulses, repeating every 0.04 s')
  assert.match(describePattern(pattern('two_waits', [5.59, 5.59, 6, 5.59])), /^Two waits, about 5\.59 and 6\.00 ms, in a fixed order/)
  assert.equal(describePulse([6.151, 6.529], 1), 'Pulse 2 of 2: 6.53 ms to the next')
})

test('the rate counts every pulse, seen yet or not', () => {
  assert.equal(pulseRate(pattern('turns', [3.12, 9, 3.12, 9], [3.12, 9])), 165)
  assert.equal(pulseRate({ state: 'learning', pulses: 128, gaps_ms: [], cycle_ms: 2783 }), 46)
  assert.equal(pulseRate({ state: 'learning', pulses: null, gaps_ms: [], cycle_ms: 2000 }), null)
  assert.equal(pulseRate(null), null)
})

test('hops cover the span and go round a short pattern again', () => {
  const { larger, rows: [found] } = timeline(pattern('turns', [10, 20], [10, 20]), 95)
  assert.equal(larger, 1)
  assert.deepEqual(found.map(({ i, from, to }) => [i, from, to]), [[0, 0, 10], [1, 10, 30], [0, 30, 40], [1, 40, 60], [0, 60, 70], [1, 70, 90]])
  assert.deepEqual(found.slice(0, 2).map(hop => hop.share), [0, 1])
  assert.deepEqual(shares([6.43, 6.44]), [0.5, 0.5]) // no wait of a steady radar stands out
})

test('two rhythms are taken apart, each begun at its own pulse', () => {
  const gaps = [1, 2, 3, 4, 5, 6]
  assert.deepEqual(rhythms(pattern('irregular', gaps, [], two)), [{ pulses: [0, 2, 4], gaps: [3, 7, 11] }, { pulses: [3, 5, 1], gaps: [9, 7, 5] }])
  assert.deepEqual(rhythms(pattern('irregular', gaps)), [{ pulses: [0, 1, 2, 3, 4, 5], gaps }])
  // Pulses are sent at 0, 1, 3, 6, 10 and 15; the second rhythm has those at 1, 6 and 15.
  const [first, second] = timeline(pattern('two_waits', gaps, [], two), 30).rows.map(row => row.map(({ i, from, to }) => [i, +from.toFixed(6), +to.toFixed(6)]))
  assert.deepEqual(first, [[0, 0, 3], [1, 3, 10], [2, 10, 21], [0, 21, 24]])
  assert.deepEqual(second, [[2, 1, 6], [0, 6, 15], [1, 15, 22], [2, 22, 27]])
})

test('small differences are magnified against a regular beat', () => {
  const near = (value, due) => assert.ok(Math.abs(value - due) < 1e-6, `${value}, not ${due}`)
  const shift = [0.1, -0.1, 0.05, -0.05], gaps = shift.map((s, i) => 10 + shift[(i + 1) % 4] - s)
  const { larger, rows: [arcs] } = timeline(pattern('irregular', gaps), 75)
  assert.equal(larger, 10)
  assert.deepEqual(arcs.map(arc => arc.i), [0, 1, 2, 3, 0, 1, 2])
  arcs.forEach(({ i, from, to, beat }, k) => {
    near(from - beat, 10 * shift[i])
    near(beat - arcs[0].beat, 10 * k)
    if (k) near(from, arcs[k - 1].to)
  })
  // Not so far that one pulse passes the next.
  assert.equal(timeline(pattern('irregular', gaps.map(gap => 10 + 4 * (gap - 10))), 75).larger, 5)
  assert.equal(timeline(pattern('irregular', gaps.map(gap => 10 + 30 * (gap - 10))), 75).larger, 1)
  assert.equal(timeline(pattern('steady', gaps), 75).larger, 1)
  // Waits that take turns keep their real lengths: here 5 and 15 ms, a little uneven.
  const turned = shift.map((s, i) => (i % 2 ? 15 : 5) + shift[(i + 1) % 4] - s)
  const uneven = timeline(pattern('turns', turned, [5, 15]), 75)
  assert.equal(uneven.larger, 10)
  near(uneven.rows[0][1].beat - uneven.rows[0][0].beat, mean([turned[0], turned[2]]))
  near(uneven.rows[0][2].beat - uneven.rows[0][0].beat, 20)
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
  assert.ok(sound.every(value => Math.abs(value) <= 0.3501) && sound[0] === 0 && Math.abs(sound.at(-1)) < 1e-6)
})

test('slow means about eight pulses a second', () => {
  assert.equal(slowness({ pulses: 256, cycle_ms: 1652 }), 19)
  assert.equal(slowness({ pulses: 128, cycle_ms: 2783 }), 6)
  assert.equal(slowness({ pulses: 1, cycle_ms: 100 }), 2)
  const rate = 48000, sound = pulseSound([10], rate, 2, { slower: 20 })
  const loud = at => Math.max(...sound.slice(at * 48, at * 48 + 96).map(Math.abs)) // the first 2 ms after it
  assert.ok(loud(400) > 0.2 && loud(600) > 0.2 && loud(500) < 0.01)
})

test('the second rhythm sounds lower', () => {
  const rate = 48000
  for (const slower of [1, 2]) {
    const sound = pulseSound([50, 50], rate, 1, { low: [1], slower })
    const crossings = at => { // of zero, in the first 5 ms of a tap
      let count = 0
      for (let i = at * 48 + 1; i < at * 48 + 240; i++) if (sound[i] * sound[i - 1] < 0) count++
      return count
    }
    assert.ok(Math.abs(crossings(400) - 30) <= 2, `high ${crossings(400)}`)
    assert.ok(Math.abs(crossings(400 + 50 * slower) - 5) <= 1, `low ${crossings(400 + 50 * slower)}`)
  }
})

test('families name the radars on the page, those with a name first', () => {
  const radars = [{ id: 1, pin: { note: 'Gatwick SSR' } }, { id: 2, pin: null }, { id: 3, pin: { note: 'Debden NATS' } }]
  const found = families([{ id: 3, every: -3 }, { id: 2, every: 1 }, { id: 1, every: 1 }, { id: 9, every: 1 }], radars, radar => `x/${radar.id}`)
  assert.deepEqual(found, [
    { every: 1, radars: [{ id: 1, name: 'Gatwick SSR' }, { id: 2, name: 'Radar x/2' }] },
    { every: -3, radars: [{ id: 3, name: 'Debden NATS' }] },
  ])
  assert.deepEqual([nth(3), nth(9), nth(11)], ['third', 'ninth', '11th'])
})

test('a longer wait is brighter', () => {
  assert.equal(colour(0), 'rgb(30,58,98)')
  assert.equal(colour(1), 'rgb(190,222,255)')
  assert.equal(colour(1, 1), 'rgb(255,214,176)')
})

test('a radar without a repeating pattern in words', () => {
  const waits = (order, addsUp, upTo, state = 'none') => describeWaits({ state, order_ms: order, adds_up: addsUp, up_to_us: upTo }).join(' ')
  assert.equal(waits([2.728, 7.964, 7.964, 7.964], true, 34), 'Does not repeat exactly. Waits in a fixed order, over and over: one of 2.73 and three of 7.96 ms. '
    + 'Each wait is up to about 34 µs longer or shorter, at random. These differences add up, so it keeps no beat.')
  assert.match(waits([6.802], false, 150), /One pulse about every 6\.80 ms\. Each pulse comes up to about 150 µs early or late, at random, but the beat/)
  assert.match(waits([3.78, 9.12], null, null, 'looking'), /^Still looking for a repeating pattern\. Alternating, about 3\.78 ms, then 9\.12 ms\. How much the waits vary is not clear yet\.$/)
  assert.match(waits([], null, null), /in no clear order/)
  assert.deepEqual(describeWaits({ state: 'few' }), ['Too few pulses heard in the last ten minutes to describe its pattern.'])
  assert.deepEqual(describeWaits({ state: 'looking' }), ['Still looking for a repeating pattern.'])
  assert.deepEqual(describeWaits(null), ['No repeating pattern found yet.'])
})

test('the rate counts every wait of an order, not the commonest', () => {
  assert.equal(pulseRate({ pulses: null, waits: { order_ms: [2.728, 7.964, 7.964, 7.964] } }), 150)
  assert.equal(pulseRate({ pulses: null, waits: { state: 'few' } }), null)
  assert.equal(pulseRate({ pulses: null, waits: { order_ms: [] } }), null)
})

test('the line of later pulses fills the width', () => {
  assert.deepEqual(laterLine({ later: [0, 4, 2], bin_ms: 0.1 }, 30, 12), { end: 0.30000000000000004, path: 'M5,12 L15,2 L25,7' })
})
