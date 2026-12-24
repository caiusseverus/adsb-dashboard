import assert from 'node:assert/strict'
import test from 'node:test'
import { errorText, responseError } from './serverError.js'

test('text from the server is shown as it is', () => {
  assert.equal(errorText({ detail: 'max_range_nm must be positive' }, 422), 'max_range_nm must be positive')
})

test('a list of field errors becomes text naming each field', () => {
  const detail = [
    { type: 'int_from_float', loc: ['body', 'display_seconds'], msg: 'Input should be a valid integer', input: 30.5 },
    { type: 'missing', loc: ['body'], msg: 'Field required' },
  ]
  assert.equal(errorText({ detail }, 422), 'Display seconds: Input should be a valid integer. Field required')
})

test('any other shape still gives text', () => {
  for (const body of [null, undefined, {}, [], { detail: '' }, { detail: [] }, { detail: { a: 1 } }, { detail: [null, {}] }]) {
    assert.equal(errorText(body, 500), 'Server error (500)')
  }
})

test('a reply that is not JSON gives the status', async () => {
  assert.equal(await responseError(new Response('<html>', { status: 502 })), 'Server error (502)')
})
