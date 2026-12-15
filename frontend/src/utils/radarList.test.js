import assert from 'node:assert/strict'
import test from 'node:test'
import { fromReceiver, countRadars, describePin, describeSync, formatAgo, formatKm, formatPosition, parsePosition, pinEditorNote, pinRequest, radarLabel, timedRadarSite, timingReference, codeRadars, beamBearingDeg, attributeReply, RADAR_COLOURS, burstRadarIndexes } from './radarList.js'

test('labels a confirmed radar by code and number, a tentative one by code', () => {
  assert.equal(radarLabel({ iid: 14, number: 2 }), 'II-14/2')
  assert.equal(radarLabel({ iid: 14, number: null }), 'II-14')
})

test('formats distances and ages', () => {
  assert.deepEqual([null, 0.24, 7.4].map(formatKm), ['—', '240 m', '7.4 km'])
  const now = 1_000_000
  assert.deepEqual([-5, 59, 60, 3600, 47 * 3600, 48 * 3600].map(age => formatAgo(now - age, now)),
    ['just now', 'just now', '1 min ago', '1 h ago', '47 h ago', '2 days ago'])
})

test('says whether a pin agrees, disagrees or is missing', () => {
  assert.deepEqual(describePin({ pin: null }), { text: 'No pin', tone: 'none', note: null, measure: 'No pin' })
  assert.deepEqual(
    describePin({ pin: { note: 'Rouen', distance_km: 0.2, agrees: true } }),
    { text: 'Rouen, 200 m from pin', tone: 'good', note: 'Rouen', measure: '200 m from pin' },
  )
  assert.deepEqual(
    describePin({ pin: { note: null, distance_km: 7.4, agrees: false } }),
    { text: '7.4 km from pin', tone: 'warn', note: null, measure: '7.4 km from pin' },
  )
  assert.deepEqual(
    describePin({ pin: { note: null, distance_km: 1.9, agrees: true, fits_elsewhere: true } }),
    { text: '1.9 km from pin, fits sit elsewhere', tone: 'warn', note: null, measure: '1.9 km from pin, fits sit elsewhere' },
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
  assert.deepEqual([pinned.site.lat, pinned.site.source, pinned.site.label, pinned.reference.lat], [51.16, 'pin', 'II-14/2', 51.15])
  const unpinned = timedRadarSite(radars, 20)
  assert.deepEqual([unpinned.site.lat, unpinned.site.source, unpinned.reference], [50.0, 'place', null])
})

test('says how each radar is synced', () => {
  assert.deepEqual(describeSync({ confirmed: true, sync: null }).text, 'Not followed')
  assert.deepEqual(describeSync({ confirmed: false, sync: null }).text, '—')
  const lane = {
    present: true, usable: true, holdover: false, period_s: 3.93092, jitter_deg: 1.5, residual_deg: 1.04,
    sync_frames: 57, ref_icao: '4070E9', gated: 1820, seeded: 280,
  }
  assert.deepEqual(describeSync({ confirmed: true, sync: lane }), {
    text: 'Locked ±1.5°', tone: 'good',
    title: 'period 3.9309 s · residual 1.0° · 57 sync frames · reference 4070E9 · 1820 bursts placed, 280 while starting',
  })
  const own = { ...lane, usable: false, jitter_deg: null, ref_icao: null, gated: 0, seeded: 0 }
  assert.deepEqual(describeSync({ confirmed: true, sync: own }), {
    text: 'Acquiring', tone: 'warn', title: 'period 3.9309 s · residual 1.0° · 57 sync frames',
  })
  assert.equal(describeSync({ confirmed: true, sync: { ...own, holdover: true } }).text, 'Holding')
  const thin = { ...own, holdover: true, sync_frames: 4, rejected_frames: 96, bursts: 201 }
  assert.deepEqual(describeSync({ confirmed: true, sync: thin }), {
    text: 'Holding · 4/100 frames', tone: 'warn',
    title: 'period 3.9309 s · residual 1.0° · 4 of 100 frames agreed · 201 bursts held',
  })
  assert.equal(describeSync({ confirmed: true, sync: { ...own, present: false } }).text, 'Searching')
})

test('a pin overridden by the fits is not used as the timed site', () => {
  const radars = [{ iid: 58, number: 1, timing: true, lat: 52.33, lon: 4.72, pin: { lat: 52.40, lon: 4.72, overridden: true } }]
  assert.deepEqual([timedRadarSite(radars, 58).site.lat, timedRadarSite(radars, 58).reference], [52.33, null])
})

const SYNC = { period_s: 4.0, phase_epoch_us: 1_000_000, phase_offset_deg: 90, usable: true }

test('lists a code\'s confirmed radars in order, each at its place with its beam', () => {
  const rows = [
    { id: 7, iid: 14, number: 2, confirmed: true, period_s: 4.0, place: { lat: 51, lon: 3, source: 'fits' }, sync: { ...SYNC, usable: false } },
    { id: 5, iid: 14, number: 1, confirmed: true, timing: true, period_s: 4.02, place: { lat: 49, lon: 1, source: 'pin' }, sync: SYNC },
    { id: 9, iid: 14, number: null, confirmed: false, place: { lat: 0, lon: 0, source: 'fits' } },
    { id: 3, iid: 15, number: 1, confirmed: true, place: { lat: 0, lon: 0, source: 'fits' } },
    { id: 8, iid: 14, number: 3, confirmed: true, period_s: 5.0, place: { lat: 50, lon: 2, source: 'fits' }, sync: { ...SYNC, phase_epoch_us: null } },
  ]
  const radars = codeRadars(rows, 14)
  assert.deepEqual(radars.map(r => [r.label, r.colour, r.timing, r.lat, r.placeSource]), [
    ['II-14/1', RADAR_COLOURS[0], true, 49, 'pin'], ['II-14/2', RADAR_COLOURS[1], false, 51, 'fits'], ['II-14/3', RADAR_COLOURS[2], false, 50, 'fits'],
  ])
  assert.deepEqual(radars[0].beam, { periodUs: 4e6, epochUs: 1e6, offsetDeg: 90, usable: true })
  assert.equal(radars[1].beam.usable, false)
  assert.equal(radars[2].beam, null, 'no phase: no beam')
  assert.deepEqual(codeRadars(null, 14), [])
})

test('turns a radar\'s beam clockwise from its phase', () => {
  const beam = { periodUs: 4e6, epochUs: 1e6, offsetDeg: 90, usable: true }
  assert.deepEqual([0, 1e6, 3e6, 4e6, 5e6].map(t => beamBearingDeg(beam, 1e6 + t)), [90, 180, 0, 90, 180])
  assert.equal(beamBearingDeg(beam, 0), 0, 'before the epoch too')
  assert.equal(beamBearingDeg(null, 1e6), null)
})

test('gives a reply to the radar whose beam points at the aircraft', () => {
  // Two radars on the code; the aircraft is due east of the first and due north of the second.
  const east = { lat: 50, lon: 1, beam: { periodUs: 4e6, epochUs: 0, offsetDeg: 0, usable: true } }
  const south = { lat: 49, lon: 2, beam: { periodUs: 5e6, epochUs: 0, offsetDeg: 0, usable: true } }
  const aircraft = { lat: 50, lon: 2 }
  const radars = [east, south]
  assert.equal(attributeReply(radars, aircraft, 1e6, 6).index, 0, 'the first beam points east at 1 s')
  assert.equal(attributeReply(radars, aircraft, 5e6, 6).index, 1, 'the second beam points north at 5 s')
  assert.equal(attributeReply(radars, aircraft, 2.5e6, 6), null, 'neither points at it')
  assert.ok(Math.abs(attributeReply(radars, aircraft, 1.05e6, 6).residualDeg + 4.5) < 0.5, 'late by about 4.5 degrees')
  assert.equal(attributeReply([{ ...east, beam: { ...east.beam, usable: false } }], aircraft, 1e6, 6), null, 'only usable beams')
})

test('bursts are given to the radar whose turn separates them', () => {
  const radars = [{ periodS: 4.8, beam: null }, { periodS: 4.0, beam: { periodUs: 4_000_000, usable: true } }]
  // radar 0 at 0, 4.8, 9.6 s; radar 1 at 1, 5, 9 s; one stray burst at 20.3 s
  const arrivals = [0, 1e6, 4.8e6 + 2000, 5e6, 9e6, 9.6e6, 20.3e6]
  assert.deepEqual(burstRadarIndexes(radars, arrivals), [0, 1, 0, 1, 1, 0, null])
})

test('a burst two radars explain equally well goes to neither', () => {
  const radars = [{ periodS: 4.0, beam: null }, { periodS: 4.001, beam: null }]
  assert.deepEqual(burstRadarIndexes(radars, [0, 4.0005e6]), [null, null])
})

test('a missed sweep still matches at a whole number of turns', () => {
  const radars = [{ periodS: 5, beam: null }]
  assert.deepEqual(burstRadarIndexes(radars, [15e6, 0]), [0, 0])
  assert.deepEqual(burstRadarIndexes(radars, [0, 35e6]), [null, null])
})

test('writes a place picked on the map as text the pin editor reads back', () => {
  assert.equal(formatPosition(52.331612345, 4.717849), '52.33161, 4.71785')
  assert.deepEqual(parsePosition(formatPosition(50.4321, -5.0109)), { lat: 50.4321, lon: -5.0109 })
  assert.equal(formatPosition(51.5, 362.25), '51.50000, 2.25000')
  assert.equal(formatPosition(51.5, -181), '51.50000, 179.00000')
})

test('timing measures from the pin unless the fits overrode it, and the editor says which', () => {
  const pinned = { iid: 14, number: 1, timing: true, lat: 50, lon: 1, pin: { lat: 50.01, lon: 1, distance_km: 1.1, overridden: false } }
  assert.equal(timingReference(pinned).source, 'pin')
  const overridden = { ...pinned, pin: { ...pinned.pin, distance_km: 7.2, overridden: true } }
  assert.equal(timingReference(overridden).source, 'place')
  assert.match(timingReference(overridden).text, /7\.2 km from its pin.*check the pin/)
  assert.equal(timedRadarSite([overridden], 14).site.overrideKm, 7.2)
  assert.equal(timingReference({ ...pinned, pin: null }).source, 'place')
  // Every radar's sync measures from its place, whichever radar the code-level charts follow.
  for (const radar of [pinned, { ...pinned, timing: false }]) {
    assert.match(pinEditorNote(radar), /^This radar's sync measures from its pin\./)
  }
  assert.match(pinEditorNote(overridden), /measures from its fitted place/)
})

test('distance and bearing from the receiver', () => {
  const receiver = { lat: 52, lon: 0 }
  assert.equal(fromReceiver(receiver, 53, 0).text, '111 km at 0° (N) from the receiver')
  assert.equal(fromReceiver(receiver, 52, 0.1).text, '6.8 km at 90° (E) from the receiver')
  assert.equal(fromReceiver(receiver, 51.5, -0.8).text, '78 km at 225° (SW) from the receiver')
  assert.equal(fromReceiver(null, 53, 0), null)
  assert.equal(fromReceiver(receiver, null, 0), null)
})
