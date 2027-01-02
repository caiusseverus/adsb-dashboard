import assert from 'node:assert/strict'
import test from 'node:test'
import { RECEIVER_FIELDS, draftAfter, fieldText, fieldValue, inLabels, unsavedAfter } from './serverSettings.js'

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

test('Commands to a Beast stop at another address or port, and are as saved once that edit is undone', () => {
  const field = name => RECEIVER_FIELDS.find(f => f.name === name)
  const values = { BEAST_HOST: 'pi', BEAST_PORT: 40005, BEAST_CONTROL: true, BEAST_CLASSIC: false }
  const edits = (draft, list, options) => list.reduce((d, [name, value]) => draftAfter(d, field(name), value, values, { receiver: true, ...options }), draft)
  assert.deepEqual(edits({}, [['BEAST_HOST', 'pix']]), { BEAST_HOST: 'pix', BEAST_CONTROL: false })
  assert.deepEqual(edits({}, [['BEAST_HOST', 'pix'], ['BEAST_HOST', 'pi']]), {})
  assert.deepEqual(edits({}, [['BEAST_HOST', 'pix'], ['BEAST_PORT', '1'], ['BEAST_HOST', 'pi']]), { BEAST_PORT: '1', BEAST_CONTROL: false })
  assert.deepEqual(edits({ BEAST_DF_FILTER: true }, [['BEAST_PORT', '1'], ['BEAST_PORT', '40005']]), { BEAST_DF_FILTER: true })
  // While another address is being saved, going back to the old one is a change of its own.
  assert.deepEqual(edits({}, [['BEAST_HOST', 'pi']], { saving: true }), { BEAST_HOST: 'pi', BEAST_CONTROL: false, BEAST_CLASSIC: false })
})

test('Mode A/C discovery requires a fresh opt-in after a splitter change', () => {
  const field = RECEIVER_FIELDS.find(f => f.name === 'BEAST_PORT')
  const values = { BEAST_PORT: 40005, MODE_AC_RADAR_ENABLED: true }
  const moved = draftAfter({}, field, '40006', values, { receiver: true })
  assert.equal(moved.MODE_AC_RADAR_ENABLED, false)
  assert.deepEqual(draftAfter(moved, field, '40005', values, { receiver: true }), {})
})
