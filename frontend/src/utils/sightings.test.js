import assert from 'node:assert/strict'
import test from 'node:test'
import { DEFAULT_SIGHTINGS, sightingsQuery, sightingBadges, sightingsCsv } from './sightings.js'

test('Fleet civil handoff preserves zero and supports all time and empty type', () => {
  const params = new URLSearchParams(sightingsQuery({
    ...DEFAULT_SIGHTINGS, days: null, type_code: ' ', search: ' BA & Co ', military: 0,
    flag: 'all_aircraft', origin: 'EGLL', dest: 'EGLC', offset: 500,
  }))
  assert.equal(params.get('military'), '0')
  assert.equal(params.get('origin'), 'EGLL')
  assert.equal(params.get('dest'), 'EGLC')
  assert.equal(params.get('search'), 'BA & Co')
  for (const key of ['days', 'offset', 'type_code']) assert.equal(params.has(key), false)
})

test('Seen once follows lifetime sessions even when an older flag disagrees', () => {
  assert.deepEqual(sightingBadges({ first_seen_flag: 1, sighting_count: 2 }), [])
  const aircraft = { military: 1, military_origin: 'unknown', sighting_count: 1 }
  assert.deepEqual(sightingBadges(aircraft).map(([label]) => label), ['Unknown military', 'Seen once'])
})

test('CSV escapes spreadsheet syntax and covers the entire filtered result', () => {
  const rows = Array.from({ length: 55 }, (_, n) => ({
    icao: String(n), registration: ' =1+1', operator: 'Co, "A"', type_count: 1,
  }))
  const lines = sightingsCsv(rows, 1, 86400).split('\r\n')
  assert.equal(lines.length, 56)
  assert.match(lines[55], /^"54","' =1\+1","","Co, ""A"""/)
  assert.ok(lines[55].endsWith('"","","1970-01-01T00:00:00.000Z","1970-01-02T00:00:00.000Z"'))
})
