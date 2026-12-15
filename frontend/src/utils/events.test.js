import test from 'node:test'
import assert from 'node:assert/strict'
import { altitudeRuns, eventCsv, eventTimeline, fetchEvents, replayPoints, selectEvents } from './events.js'

const rows = [
  { id: 1, ts: 10, ts_last: 13, squawk: '7700', status: 'unconfirmed' },
  { id: 2, ts: 20, ts_last: 60, squawk: '7600', status: 'active', callsign: 'TEST1' },
  { id: 3, ts: 30, ts_last: 32, squawk: '7700', status: 'legacy', registration: 'G-123' },
]

test('candidates remain separate from totals, filters and timeline', () => {
  assert.deepEqual(selectEvents(rows, '7700', 'g-123', 'ts', true), [rows[2]])
  assert.deepEqual(selectEvents(rows, 'confirmed', '', 'duration', false), [rows[1], rows[2]])
  assert.deepEqual(selectEvents(rows, 'unconfirmed', '', 'ts', false), [rows[0]])
  const bins = eventTimeline(rows, [], 0, 86400)
  assert.equal(bins.length, 24)
  assert.equal(bins[0].squawks, 2)
  assert.equal(eventTimeline(rows, [], 0, 30)[0].squawks, 1)
})

test('missing altitude and long gaps break plotted lines', () => {
  const points = [0, 10, null, 50, 60].map((altitude, i) => ({ altitude, ts: i === 4 ? 200 : i }))
  assert.deepEqual(altitudeRuns(points).map(run => run.length), [2, 1, 1])
})

test('CSV protects text cells and includes all records with UTC times', () => {
  const csv = eventCsv([...rows, { ...rows[0], callsign: '=1+1' }])
  assert.equal(csv.split('\r\n').length, 5)
  assert.ok(csv.includes("'=1+1"))
  assert.ok(csv.includes('1970-01-01T00:00:10.000Z'))
})

test('pagination collapses overlapping IDs and reports failed requests', async t => {
  const page = Array.from({ length: 500 }, (_, id) => ({ id }))
  const fetch = t.mock.method(globalThis, 'fetch', async url =>
    Response.json(url.endsWith('offset=0') ? page : [{ id: 499 }, { id: 500 }]))
  assert.equal((await fetchEvents('/api/acas/events?days=7')).length, 501)
  fetch.mock.mockImplementation(async () => new Response(null, { status: 503 }))
  await assert.rejects(fetchEvents('/api/acas/events?days=7'), /503/)
})

test('replay keeps both aircraft together across the date line in either direction', () => {
  for (const sign of [-1, 1]) {
    const lon = sign * 179.999
    const tracks = [{ lat: null, lon: 0 }, { icao: 'A', lat: 0, lon }, { icao: 'B', lat: 0, lon: -lon }]
    const [, a, b] = replayPoints(tracks)
    assert.ok(Math.abs((b.lon - a.lon) * 60 - sign * 0.12) < 1e-8)
    assert.equal(tracks[2].lon, -lon)
  }
})
