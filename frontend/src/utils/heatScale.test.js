import assert from 'node:assert/strict'
import test from 'node:test'
import { ceiling, heatBoxes, heatColour, NONE } from './heatScale.js'

test('a box adds the aircraft of its band and keeps its busiest minute', () => {
  const { columns, rows, counts, max } = heatBoxes(
    [[0, 100, 1], [0, 400, 2], [1, 200, 1], [2, 600, 5], [-1, 0, 9], [3, 1000, 9]],
    { minutes: 4, perColumn: 2, band: 500, top: 1000 })
  assert.deepEqual([columns, rows, max], [2, 2, 5])
  assert.deepEqual([...counts], [3, 0, 0, 5])
})

test('the top of an axis always clears the highest value', () => {
  assert.equal(ceiling(243, 25, 100), 250)
  assert.equal(ceiling(250, 25, 100), 275)
  assert.equal(ceiling(3, 25, 100), 100)
})

test('none is not the colour of a few', () => {
  assert.equal(heatColour(0, 10), NONE)
  assert.notEqual(heatColour(0.1, 10), NONE)
})
