import assert from 'node:assert/strict'
import test from 'node:test'
import { countRadars, describePin, describeSync, formatAgo, formatKm, parsePosition, pinRequest, radarLabel, timedRadarSite } from './radarList.js'

test('labels a confirmed radar by code and number, a tentative one by code', () => {
  assert.equal(radarLabel({ iid: 14, number: 2 }), '14-2')
  assert.equal(radarLabel({ iid: 14, number: null }), '14')
})

test('formats distances and ages', () => {
  assert.deepEqual([null, 0.24, 7.4].map(formatKm), ['—', '240 m', '7.4 km'])
  const now = 1_000_000
  assert.deepEqual([-5, 59, 60, 3600, 47 * 3600, 48 * 3600].map(age => formatAgo(now - age, now)),
    ['just now', 'just now', '1 min ago', '1 h ago', '47 h ago', '2 days ago'])
})

test('says whether a pin agrees, disagrees or is missing', () => {
  assert.deepEqual(describePin({ pin: null }), { text: 'No pin', tone: 'none' })
  assert.deepEqual(describePin({ pin: { note: 'Rouen', distance_km: 0.2, agrees: true } }), { text: 'Rouen, 200 m from pin', tone: 'good' })
  assert.deepEqual(describePin({ pin: { note: null, distance_km: 7.4, agrees: false } }), { text: '7.4 km from pin', tone: 'warn' })
  assert.deepEqual(
    describePin({ pin: { note: null, distance_km: 1.9, agrees: true, fits_elsewhere: true } }),
    { text: '1.9 km from pin, fits sit elsewhere', tone: 'warn' },
  )
})

test('counts radars and the codes they share', () => {
  const radars = [{ iid: 14, confirmed: true }, { iid: 14, confirmed: true }, { iid: 9, confirmed: false }]
  assert.equal(countRadars(radars), '2 confirmed on 1 code · 1 tentative')
})

test('reads a position as copied from a map', () => {
  assert.deepEqual(parsePosition(' 52.3316, 4.7178 '), { lat: 52.3316, lon: 4.7178 })
  assert.deepEqual(parsePosition('50.432 -5.01'), { lat: 50.432, lon: -5.01 })
  for (const text of ['', '52.3', '91, 4', '52, 181', '52.3316, 4.7178, 3', '52,3316, 4,7178', 'Schiphol']) {
    assert.equal(parsePosition(text), null, text)
  }
})

test("sends every pin change to the radar itself", () => {
  const pin = { lat: 1, lon: 2, note: null }
  const paths = radar => [pinRequest(radar, pin), pinRequest(radar, null)].map(r => `${r.options.method} ${r.path}`)
  const own = ['PUT /api/radar/tracks/7/pin', 'DELETE /api/radar/tracks/7/pin']
  assert.deepEqual(paths({ id: 7, iid: 44, pin: null }), own)
  assert.deepEqual(paths({ id: 7, iid: 44, pin: { agrees: true } }), own)
  assert.deepEqual(paths({ id: 7, iid: 44, pin: { agrees: false } }), own)
})

test('a code times from the pin of the radar it follows, else from its fitted place', () => {
  const radars = [
    { iid: 14, number: 1, lat: 49.36, lon: 1.17, timing: false, pin: null },
    { iid: 14, number: 2, lat: 51.15, lon: 3.24, timing: true, pin: { lat: 51.16, lon: 3.25 } },
    { iid: 20, number: 1, lat: 50.0, lon: 2.0, timing: true, pin: null },
  ]
  assert.equal(timedRadarSite(radars, 9), null)
  assert.equal(timedRadarSite(null, 14), null)
  const pinned = timedRadarSite(radars, 14)
  assert.deepEqual([pinned.site.lat, pinned.site.source, pinned.site.label, pinned.reference.lat], [51.16, 'pin', '14-2', 51.15])
  const unpinned = timedRadarSite(radars, 20)
  assert.deepEqual([unpinned.site.lat, unpinned.site.source, unpinned.reference], [50.0, 'place', null])
})

test('says how each radar is synced', () => {
  assert.deepEqual(describeSync({ confirmed: true, sync: null }).text, 'Not followed')
  assert.deepEqual(describeSync({ confirmed: false, sync: null }).text, '—')
  const lane = {
    main: false, present: true, usable: true, holdover: false, period_s: 3.93092, jitter_deg: 1.5, residual_deg: 1.04,
    sync_frames: 57, ref_icao: '4070E9', gated: 1820, seeded: 280,
  }
  assert.deepEqual(describeSync({ confirmed: true, sync: lane }), {
    text: 'Locked ±1.5°', tone: 'good',
    title: 'followed separately · period 3.9309 s · residual 1.0° · 57 sync frames · reference 4070E9 · 1820 bursts by timing, 280 while starting',
  })
  const own = { ...lane, main: true, usable: false, jitter_deg: null, ref_icao: null }
  assert.deepEqual(describeSync({ confirmed: true, sync: own }), {
    text: 'Acquiring', tone: 'warn', title: "the code's own timing · period 3.9309 s · residual 1.0° · 57 sync frames",
  })
  assert.equal(describeSync({ confirmed: true, sync: { ...own, holdover: true } }).text, 'Holding')
  assert.equal(describeSync({ confirmed: true, sync: { ...own, present: false } }).text, 'Searching')
})
