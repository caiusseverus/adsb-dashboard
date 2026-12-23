import assert from 'node:assert/strict'
import test from 'node:test'
import { requestJson } from './serverError.js'
import { settle } from './useResource.js'

test('A failed refresh keeps the data and the time it was read', () => {
  const first = settle(null, '/a', { data: [1] }, 100)
  assert.deepEqual(first, { key: '/a', data: [1], at: 100, error: null })
  const failed = settle(first, '/a', { error: 'no' }, 200)
  assert.deepEqual(failed, { key: '/a', data: [1], at: 100, error: 'no' })
  assert.equal(settle(failed, '/a', { data: [2] }, 300).error, null)
})

test('Data of another period is never kept under the new one', () => {
  const old = settle(null, '/a?days=7', { data: [1] }, 100)
  assert.equal(settle(old, '/a?days=30', { error: 'no' }, 200).data, undefined)
})

test('An answer of null is an answer', () => {
  assert.equal(settle(null, '/a', { data: null }, 1).data, null)
})

test('Every way a read can fail gives a reason to show', async t => {
  const answer = reply => t.mock.method(globalThis, 'fetch', reply)
  answer(async () => { throw new TypeError('Failed to fetch') })
  await assert.rejects(requestJson('/a'), /Cannot reach the dashboard server/)
  answer(async () => new Response('Internal Server Error', { status: 500 }))
  await assert.rejects(requestJson('/a'), /Server error \(500\)/)
  answer(async () => new Response('<html>'))
  await assert.rejects(requestJson('/a'), /cannot be read/)
})
