import assert from 'node:assert/strict'
import test from 'node:test'
import { shouldReload } from './pageVersion.js'

test('A page loads again when the server has another version', () => {
  assert.equal(shouldReload({ built: '1.0.0', first: null, server: '1.1.0', tried: null }), true)
  assert.equal(shouldReload({ built: '', first: '1.0.0', server: '1.1.0', tried: null }), true)
})

test('It stays when the versions agree, are not known, or a reload did not help', () => {
  assert.equal(shouldReload({ built: '1.1.0', first: '1.1.0', server: '1.1.0', tried: null }), false)
  assert.equal(shouldReload({ built: '', first: null, server: '1.1.0', tried: null }), false)
  assert.equal(shouldReload({ built: '1.0.0', first: '1.0.0', server: undefined, tried: null }), false)
  assert.equal(shouldReload({ built: '1.0.0', first: null, server: '1.1.0', tried: '1.1.0' }), false)
})
