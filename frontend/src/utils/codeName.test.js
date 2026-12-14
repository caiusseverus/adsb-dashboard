import assert from 'node:assert/strict'
import test from 'node:test'
import { codeName, codeTitle } from './codeName.js'

test('raw DF11 values name II and SI codes', () => {
  assert.deepEqual([0, 1, 15, 16, 17, 38, 79, null].map(codeName), ['II-0', 'II-1', 'II-15', 'Unused', 'SI-1', 'SI-22', 'SI-63', '—'])
  assert.equal(codeTitle(38), 'Surveillance Identifier 22 (raw DF11 value 38)')
  assert.equal(codeTitle(16), 'Raw DF11 value 16, which would be SI-0: unused')
  assert.equal(codeTitle(0), 'II-0: no identifiable interrogator (raw DF11 value 0)')
})
