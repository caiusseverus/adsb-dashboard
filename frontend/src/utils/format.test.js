import test from 'node:test'
import assert from 'node:assert/strict'
import { fmtClock, fmtDateTime, fmtPeriod, fmtSpan, formatAgo, formatKm } from './format.js'

const T = Date.UTC(2026, 11, 23, 14, 5) / 1000

test('times are in UTC and say so', () => {
  assert.equal(fmtDateTime(T), '23 Dec 2026, 14:05 UTC')
  assert.equal(fmtClock(T), '14:05 UTC')
  assert.equal(fmtDateTime(null), '—')
})

test('a span repeats the date only when it changes', () => {
  assert.equal(fmtSpan(T, T + 2820), '23 Dec 2026, 14:05–14:52 UTC')
  assert.equal(fmtSpan(T, T + 36000), '23 Dec 2026, 14:05 – 24 Dec 2026, 00:05 UTC')
})

test('periods use their largest whole unit', () => {
  assert.deepEqual([45, 300, 3 * 3600, 86400, 12.5 * 86400].map(fmtPeriod), ['45 s', '5 min', '3 h', '24 h', '12 days'])
  assert.equal(formatAgo(T - 300, T), '5 min ago')
})

test('distances held in km are shown in nm, and in metres below 1 km', () => {
  assert.equal(formatKm(0.25), '250 m')
  assert.equal(formatKm(18.52), '10.0 nm')
  assert.equal(formatKm(185.2, 0), '100 nm')
  assert.equal(formatKm(null), '—')
})
