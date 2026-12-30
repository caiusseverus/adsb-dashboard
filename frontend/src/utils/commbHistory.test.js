import test from 'node:test'
import assert from 'node:assert/strict'
import { candidates, combineBins, share, winningFormats } from './commbHistory.js'

const gap = { elapsed: 0, missing: 0, outcomes: [0, 0, 0, 0, 0, 0], wins: Array(8).fill(0), skips: [0, 0, 0], pairs: [] }

test('combined reply shares use the sum of all accepted counts, including skipped and missing', () => {
  const one = { ...gap, elapsed: 30, outcomes: [1, 2, 3, 4, 5, 6], skips: [0, 1, 0], missing: 1, wins: [0, 11, 0, 0, 0, 0, 0, 0] }
  const two = { ...gap, elapsed: 60, outcomes: [0, 0, 0, 1, 0, 77] }
  const result = combineBins([one, gap, two])
  assert.equal(result.elapsed, 90)
  assert.equal(result.total, 100)
  assert.equal(result.ties, 5)
  assert.equal(share(result.multiple, result.total), '10.00%')
  assert.equal(result.skips[1], 1)
  assert.equal(result.wins[1], 11)
  assert.equal(winningFormats[1][0], '1,7')
  assert.equal(candidates[2][0], '2,0')
})

test('three-way overlaps add three pairs, only one reply', () => {
  const one = { ...gap, elapsed: 60, outcomes: [0, 0, 0, 1, 0, 0], pairs: [[5, 6, 1, 0], [5, 7, 1, 0], [6, 7, 1, 1]] }
  const two = { ...gap, elapsed: 60, outcomes: [0, 0, 0, 0, 1, 0], pairs: [[6, 7, 1, 0]] }
  const { pairs, multiple } = combineBins([one, two])
  assert.equal(multiple, 2)
  assert.deepEqual(pairs[0], { id: '6-7', a: 6, b: 7, positive: 2, tied: 1 })
  assert.equal(pairs.length, 3)
})

test('a missing interval, no traffic and a measured zero are distinct', () => {
  assert.equal(combineBins([gap]).elapsed, 0)
  assert.equal(combineBins([{ ...gap, elapsed: 60 }]).elapsed, 60)
  assert.equal(share(0, 0), '—')
  assert.equal(share(0, 30), '0.00%')
  assert.equal(share(1, 12000), '<0.01%')
})
