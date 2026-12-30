import assert from 'node:assert/strict'
import test from 'node:test'
import { fieldText, fieldValue, inLabels, unsavedAfter } from './serverSettings.js'

test('Hours are shown for seconds and sent back as seconds', () => {
  const hours = { type: 'number', per: 3600 }
  assert.equal(fieldText(hours, 43200), '12')
  assert.equal(fieldValue(hours, ' 1.5 '), '5400')
  assert.equal(fieldValue(hours, 'x'), 'x')   // the server says what is wrong
  assert.equal(fieldValue(hours, ''), '')
})

test('A secret is never shown and an unset value is empty', () => {
  assert.equal(fieldText({ type: 'secret' }, 'x'), '')
  assert.equal(fieldText({ type: 'number' }, null), '')
  assert.equal(fieldText({ type: 'switch' }, false), false)
})

test('A refusal uses the label the page shows', () => {
  const fields = [{ name: 'BEAST_PORT', label: 'Port' }]
  assert.equal(inLabels('BEAST_PORT must be from 1 to 65535', fields), 'Port must be from 1 to 65535')
  assert.equal(inLabels('Something else', fields), 'Something else')
})

test('What was typed during a save, or before a secret was removed, stays unsaved', () => {
  const fields = ['A', 'B', 'C'].map(name => ({ name, type: 'text' }))
  const values = { A: 'one', B: 'two', C: 'old' }
  assert.deepEqual(unsavedAfter({ A: ' one ', B: 'newer' }, { A: ' one ', B: 'two' }, fields, values), { B: 'newer' })
  assert.deepEqual(unsavedAfter({ A: 'x', C: 'old' }, {}, fields, values), { A: 'x' })
})
