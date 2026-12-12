import { test } from 'node:test'
import assert from 'node:assert/strict'
import { navigateHeatmap } from '../components/heatmapNavigation.js'

function move(key, start, disabled, columnMajor = false) {
  let focused = start
  const cells = Array.from({ length: 21 }, (_, i) => ({
    disabled: disabled.includes(i),
    focus: () => { focused = i },
  }))
  navigateHeatmap({
    key,
    target: cells[start],
    currentTarget: { querySelectorAll: () => cells },
    preventDefault() {},
  }, 3, columnMajor)
  return focused
}

test('hourly navigation skips missing buckets and stays in the same row or column', () => {
  assert.equal(move('ArrowUp', 15, [12, 9]), 6)
  assert.equal(move('ArrowRight', 3, [4]), 5)
  assert.equal(move('ArrowLeft', 3, []), 3)
  assert.equal(move('Tab', 3, []), 3)
})

test('calendar navigation moves by day or week without wrapping into another week', () => {
  assert.equal(move('ArrowDown', 7, [8], true), 9)
  assert.equal(move('ArrowDown', 13, [], true), 13)
  assert.equal(move('ArrowRight', 0, [7], true), 14)
  assert.equal(move('ArrowLeft', 20, [], true), 13)
})
