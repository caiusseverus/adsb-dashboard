import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { describePins, describeRadars, describeSpacings, formatRate, timingFollows } from './codesTable.js'

const code = (fields = {}) => ({ iid: 14, radars: 2, tentative: 0, pinned: 0, pin_checked: 0, timing_follows: null, ...fields })

test('counts radars found and tentative', () => {
  assert.equal(describeRadars(code({ radars: 0 })), 'None found')
  assert.equal(describeRadars(code()), '2 found')
  assert.equal(describeRadars(code({ radars: 0, tentative: 1 })), '0 found · 1 tentative')
})

test('says how many pins agree with their radars and flags those that do not', () => {
  assert.deepEqual(describePins(code({ radars: 0 })), { text: '—', tone: 'none' })
  assert.deepEqual(describePins(code()), { text: 'No pins', tone: 'none' })
  assert.deepEqual(describePins(code({ pinned: 2, pin_checked: 2 })), { text: '2 of 2 agree', tone: 'good' })
  assert.deepEqual(describePins(code({ pinned: 1, pin_checked: 1 })), { text: '1 of 2 agree', tone: 'none' })
  assert.deepEqual(describePins(code({ pinned: 2, pin_checked: 1 })), { text: '1 of 2 agree · 1 off', tone: 'warn' })
})

test('names the radar the timing follows and formats rates', () => {
  assert.equal(timingFollows(code()), null)
  assert.equal(timingFollows(code({ timing_follows: { id: 9, number: 2 } })), '14-2')
  assert.equal(formatRate(null), '—')
  assert.equal(formatRate(12.345), '12.3')
  assert.equal(formatRate(1234.5), '1235')
})

test('the codes table shows no place or period: those belong to radars', () => {
  const panel = readFileSync(new URL('../components/CodesPanel.jsx', import.meta.url), 'utf8')
  assert.match(panel, /\/api\/radar\/codes/)
  assert.doesNotMatch(panel, /period_s|\.lat\b|\.lon\b|manual_/)
})

test('lists the pulse spacing of each found radar', () => {
  assert.equal(describeSpacings({ spacings: [] }), '—')
  assert.equal(describeSpacings({}), '—')
  assert.equal(
    describeSpacings({ spacings: [{ number: 1, spacing_ms: 6.13 }, { number: 2, spacing_ms: 6.45 }] }),
    '1: 6.13 · 2: 6.45 ms',
  )
})
