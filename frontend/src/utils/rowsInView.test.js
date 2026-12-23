import test from 'node:test'
import assert from 'node:assert/strict'
import { rowsInView } from './rowsInView.js'

test('covers the visible rows with some to spare at every scroll position', () => {
  for (let top = 0; top < 9000; top += 37) {
    const rows = rowsInView(top, 600, 30)
    assert.ok(rows * 30 >= top + 600 + 15 * 30)
    assert.ok(rows * 30 <= top + 600 + 35 * 30)
    assert.equal(rows % 20, 0)
  }
})

test('draws a first screenful before the row height is known', () => {
  assert.equal(rowsInView(0, 0, undefined), 40)
  assert.equal(rowsInView(0, 600, 0), 40)
})
