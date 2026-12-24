import assert from 'node:assert/strict'
import test from 'node:test'
import { readIcao, readLimit, readWhole } from './settingsInput.js'

test('A blank limit is any; zero, negative and unreadable ones are refused', () => {
  assert.deepEqual(readLimit(' '), { value: null })
  assert.deepEqual(readLimit('12.5'), { value: 12.5 })
  for (const bad of ['0', '-5', 'abc', '1e', '12nm']) assert.match(readLimit(bad).error, /above 0/)
})

test('Whole numbers keep to their limits and blank is not zero', () => {
  assert.deepEqual(readWhole('10', 1, 60), { value: 10 })
  assert.deepEqual(readWhole('0', 0), { value: 0 })
  for (const bad of ['', '0', '61', '2.5', '-3']) assert.match(readWhole(bad, 1, 60).error, /from 1 to 60/)
})

test('An ICAO address needs six hex characters', () => {
  assert.deepEqual(readIcao(' 4ca1fa '), { value: '4CA1FA' })
  for (const bad of ['ABC', 'GHIJKL', '']) assert.ok(readIcao(bad).error)
})
