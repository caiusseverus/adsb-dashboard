import test from 'node:test'
import assert from 'node:assert/strict'
import { sortRows } from './sortRows.js'

const rows = [{ n: 2 }, { n: null }, { n: 10 }, { n: 0 }]
const order = descending => sortRows(rows, row => row.n, descending).map(row => row.n)

test('rows without a value stay last in both directions', () => {
  assert.deepEqual(order(false), [0, 2, 10, null])
  assert.deepEqual(order(true), [10, 2, 0, null])
})

test('text sorts by the numbers in it, and the rows given are left as they were', () => {
  const names = [{ n: 'A10' }, { n: 'a2' }, { n: '' }]
  assert.deepEqual(sortRows(names, row => row.n).map(row => row.n), ['a2', 'A10', ''])
  assert.equal(names[0].n, 'A10')
})
