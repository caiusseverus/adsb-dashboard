import test from 'node:test'
import assert from 'node:assert/strict'
import { describeCategory, wakeName } from './typeCategory.js'

test('class codes are put in words', () => {
  assert.deepEqual(['L2J', 'L1P', 'H2T', 'R2T', 'A2P'].map(describeCategory), [
    '2-engine jet', '1-engine piston', 'Helicopter, 2-engine turbine', 'Tiltrotor, 2-engine turboprop', 'Amphibian, 2-engine piston'])
  assert.deepEqual(['-0-', 'L0-', 'B0-', 'V0-'].map(describeCategory), ['Unknown type', 'Glider or ultralight', 'Balloon or airship', 'Ground vehicle'])
})

test('an unknown or missing code stays as it is', () => {
  assert.equal(describeCategory('Q9Z'), 'Q9Z')
  assert.equal(describeCategory(null), null)
  assert.equal(wakeName('J'), 'Super')
  assert.equal(wakeName('X'), 'X')
})
