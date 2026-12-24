import assert from 'node:assert/strict'
import test from 'node:test'
import { readNotes } from './releaseNotes.js'

test('Headings, lists, bold and code are recognised', () => {
  assert.deepEqual(readNotes('## New\n\n- A **bold** `x`\n  goes on\n\nText [here](https://a.b)'), [
    { kind: 'heading', parts: [{ text: 'New' }] },
    { kind: 'item', parts: [{ text: 'A ' }, { text: 'bold', bold: true }, { text: ' ' }, { text: 'x', code: true }, { text: ' goes on' }] },
    { kind: 'text', parts: [{ text: 'Text here' }] },
  ])
})

test('HTML stays text, and no notes give nothing', () => {
  assert.deepEqual(readNotes('<img src=x onerror=alert(1)>'), [{ kind: 'text', parts: [{ text: '<img src=x onerror=alert(1)>' }] }])
  assert.deepEqual(readNotes(null), [])
})
