import test from 'node:test'
import assert from 'node:assert/strict'
import { altitudeRuns, eventCsv, eventReader, eventTimeline, fetchEvents, replayPoints, selectEvents } from './events.js'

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
  assert.equal(eventTimeline(rows, [], 0, 86400, 12).length, 12)
  assert.equal(eventTimeline(rows, [], 0, 30 * 86400, 12).length, 10)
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

test('after the first read only changes are asked for', async t => {
  const calls = []
  let answer = [{ id: 1, status: 'active', updated_ts: 50.5 }, { id: 2, status: 'legacy', updated_ts: null }]
  t.mock.method(globalThis, 'fetch', async url => { calls.push(url); return Response.json(answer) })
  let clock = 0
  const read = eventReader(() => clock)
  const url = '/api/squawks/events?days=30'
  const first = await read(url)
  assert.ok(!calls[0].includes('since'))

  answer = [answer[0]]
  assert.equal(await read(url), first, 'nothing new: the same list, so nothing is drawn again')
  assert.match(calls[1], /&since=50\.5&/)

  answer = [{ id: 1, status: 'cleared', updated_ts: 60 }, { id: 3, status: 'active', updated_ts: 61 }]
  assert.deepEqual((await read(url)).map(row => [row.id, row.status]), [[1, 'cleared'], [2, 'legacy'], [3, 'active']])
  assert.equal(first[0].status, 'active', 'the list given before is left alone')

  answer = [{ id: 3, status: 'lost', updated_ts: 70 }]
  assert.equal((await read('/api/squawks/events?days=7')).length, 1, 'another period starts anew')
  assert.ok(!calls[3].includes('since'))
  clock += 3600_000
  await read('/api/squawks/events?days=7')
  assert.ok(!calls[4].includes('since'), 'all of it again each hour')
})

test('a failed read is asked again from the same point', async t => {
  let fail = false
  const calls = []
  t.mock.method(globalThis, 'fetch', async url => {
    calls.push(url)
    return fail ? new Response(null, { status: 503 }) : Response.json([{ id: 1, updated_ts: 5 }])
  })
  const read = eventReader()
  await read('/x?days=1')
  fail = true
  await assert.rejects(read('/x?days=1'))
  fail = false
  await read('/x?days=1')
  assert.equal(calls[1], calls[2])
})

test('records from before write times are not read again', async t => {
  const calls = []
  t.mock.method(globalThis, 'fetch', async url => {
    calls.push(url)
    return Response.json(url.includes('since=0&') ? [] : [{ id: 1, updated_ts: null }])
  })
  const read = eventReader()
  assert.equal(await read('/x?days=1'), await read('/x?days=1'))
  assert.match(calls[1], /since=0&/)
})

test('the first bar keeps its key as the period moves on', () => {
  const DAY = 86400
  const [before] = eventTimeline([], [], 10 * DAY + 100, 17 * DAY + 100)
  const [after, second] = eventTimeline([], [], 10 * DAY + 115, 17 * DAY + 115)
  assert.notEqual(before.start, after.start)
  assert.equal(before.key, after.key)
  assert.ok(after.key <= before.start && before.start < after.end)
  assert.equal(second.key, second.start)
})
