import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { splitCopies, countCopies, fromReceiver, countRadars, describePin, describePulsePlace, radarPeriod, describeSync, formatPosition, parsePosition, pinRequest, radarLabel, timingReference, codeRadars, beamBearingDeg, attributeReply, signedBearingResidual, RADAR_COLOURS } from './radarList.js'

test('labels a confirmed radar by code and number, a tentative one by code', () => {
  assert.equal(radarLabel({ iid: 14, number: 2 }), 'II-14/2')
  assert.equal(radarLabel({ iid: 14, number: null }), 'II-14')
})

test('says whether a pin agrees, disagrees or is missing', () => {
  assert.deepEqual(describePin({ pin: null }), { text: 'None', tone: 'none' })
  assert.deepEqual(describePin({ pin: { distance_km: 0.2, agrees: true } }), { text: '200 m', tone: 'good' })
  assert.deepEqual(describePin({ pin: { distance_km: 7.4, agrees: false } }), { text: '4.0 nm · check', tone: 'warn' })
  assert.deepEqual(describePin({ pin: { distance_km: 1.9, agrees: true, fits_elsewhere: true } }), { text: '1.0 nm · check', tone: 'warn' })
})

test('a pin is checked against the pulse timing too, where that gives a place', () => {
  const pin = { distance_km: 0.026, agrees: true }
  assert.deepEqual(describePin({ pin, pulse: { distance_km: 0.012, check_pin: false } }), { text: '26 m · pulses 12 m', tone: 'good' })
  assert.deepEqual(describePin({ pin, pulse: { distance_km: 1.2, check_pin: true } }), { text: '26 m · pulses 0.6 nm · check', tone: 'warn' })
  assert.equal(describePin({ pin: null, pulse: { distance_km: 2.6, check_pin: false } }).text, 'None', 'without a pin there is no pin error')
})

test('the period is the one the radar is followed at: its sync while usable, else its fits', () => {
  const at = sync => radarPeriod({ period_s: 4.0012, sync })
  assert.deepEqual(at({ usable: true, period_s: 4.0009 }), { seconds: 4.0009, source: 'sync' })
  assert.deepEqual(at({ usable: false, period_s: 4.3 }), { seconds: 4.0012, source: 'fit' })
  assert.deepEqual(at({ usable: true, period_s: null }), { seconds: 4.0012, source: 'fit' })
  assert.deepEqual(at(null), { seconds: 4.0012, source: 'fit' })
})

test('counts located and possible radars', () => {
  assert.equal(countRadars([{ confirmed: true }, { confirmed: true }, { confirmed: false }]), '2 radars, 1 possible')
  assert.equal(countRadars([{ confirmed: true }]), '1 radar')
})

test('copies of another radar are kept out of the list and counted', () => {
  const real = { id: 12, iid: 74, number: 1, ghost_of: null }
  const copy = { id: 69, iid: 75, number: 1, ghost_of: { id: 12, iid: 74, number: 1 } }
  const { radars, copies } = splitCopies([real, copy])
  assert.deepEqual([radars, copies], [[real], [copy]])
  assert.equal(countCopies(copies), '1 false radar hidden')
  assert.equal(countCopies([copy, copy]), '2 false radars hidden')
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

test('says how each radar is synced', () => {
  assert.deepEqual(describeSync({ confirmed: true, sync: null }).text, 'No data')
  assert.deepEqual(describeSync({ confirmed: false, sync: null }).text, '—')
  const lane = {
    present: true, usable: true, holdover: false, period_s: 3.93092, jitter_deg: 1.5, residual_deg: 1.04,
    sync_frames: 57, ref_icao: '4070E9', gated: 1820, seeded: 280,
  }
  assert.deepEqual(describeSync({ confirmed: true, sync: lane }), {
    text: 'Locked', tone: 'good',
    title: 'jitter ±1.5° · rotation 3.9309 s · residual 1.0° · 57 sync frames · reference 4070E9 · 1820 bursts placed, 280 while starting',
  })
  const own = { ...lane, usable: false, jitter_deg: null, ref_icao: null, gated: 0, seeded: 0 }
  assert.deepEqual(describeSync({ confirmed: true, sync: own }), {
    text: 'Acquiring', tone: 'warn', title: 'rotation 3.9309 s · residual 1.0° · 57 sync frames',
  })
  assert.equal(describeSync({ confirmed: true, sync: { ...own, holdover: true } }).text, 'Holding')
  const thin = { ...own, holdover: true, sync_frames: 4, rejected_frames: 96, bursts: 201 }
  assert.deepEqual(describeSync({ confirmed: true, sync: thin }), {
    text: 'Holding', tone: 'warn',
    title: 'rotation 3.9309 s · residual 1.0° · 4 of 100 frames agreed · 201 bursts held',
  })
  assert.equal(describeSync({ confirmed: true, sync: { ...own, present: false } }).text, 'Searching')
})

const ORIGIN = { lat: 49, lon: 1, generation: '4611686018427387905', adopted_at: 1700000000, source: 'pin' }
const SYNC = { origin: ORIGIN, period_s: 4.0, phase_epoch_us: 1_000_000, phase_offset_deg: 90, usable: true }

test('lists a code\'s confirmed radars in order, each at its place with its beam', () => {
  const rows = [
    { id: 7, iid: 14, number: 2, confirmed: true, period_s: 4.0, place: { lat: 51, lon: 3, source: 'fits' }, sync: { ...SYNC, origin: { ...ORIGIN, lat: 51, lon: 3, source: 'fits' }, usable: false } },
    { id: 5, iid: 14, number: 1, confirmed: true, period_s: 4.02, place: { lat: 49, lon: 1, source: 'pin' }, sync: SYNC },
    { id: 9, iid: 14, number: null, confirmed: false, place: { lat: 0, lon: 0, source: 'fits' } },
    { id: 3, iid: 15, number: 1, confirmed: true, place: { lat: 0, lon: 0, source: 'fits' } },
    { id: 8, iid: 14, number: 3, confirmed: true, period_s: 5.0, place: { lat: 50, lon: 2, source: 'fits' }, sync: { ...SYNC, origin: { ...ORIGIN, lat: 50, lon: 2, source: 'fits' }, phase_epoch_us: null } },
  ]
  const radars = codeRadars(rows, 14)
  assert.deepEqual(radars.map(r => [r.label, r.colour, r.lat, r.placeSource]), [
    ['II-14/1', RADAR_COLOURS[0], 49, 'pin'], ['II-14/2', RADAR_COLOURS[1], 51, 'fits'], ['II-14/3', RADAR_COLOURS[2], 50, 'fits'],
  ])
  assert.deepEqual(radars[0].beam, { periodUs: 4e6, epochUs: 1e6, offsetDeg: 90, usable: true })
  assert.equal(radars[1].beam.usable, false)
  assert.equal(radars[2].beam, null, 'no phase: no beam')
  const fromTheModel = codeRadars([{ ...rows[0], sync: { ...rows[0].sync, sync_model: 'disciplined' } }], rows[0].iid)[0]
  assert.equal(fromTheModel.beam.model, true, 'a beam from the disciplined model says so')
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

test('writes a place picked on the map as text the pin editor reads back', () => {
  assert.equal(formatPosition(52.331612345, 4.717849), '52.33161, 4.71785')
  assert.deepEqual(parsePosition(formatPosition(50.4321, -5.0109)), { lat: 50.4321, lon: -5.0109 })
  assert.equal(formatPosition(51.5, 362.25), '51.50000, 2.25000')
  assert.equal(formatPosition(51.5, -181), '51.50000, 179.00000')
})

test('reported origin is separate from a newly requested pin or place', () => {
  const pinned = { iid: 14, number: 1, lat: 50, lon: 1, pin: { lat: 50.01, lon: 1 }, sync: SYNC }
  assert.equal(timingReference(pinned).source, 'pin')
  assert.match(timingReference(pinned).text, /49.00000, 1.00000.*4611686018427387905.*14 Nov 2023.*differs from the current pin/)
  assert.equal(timingReference({ ...pinned, pin: { lat: 49, lon: 1 } }).mismatch, false)
  assert.equal(timingReference({ ...pinned, pin: null }).mismatch, true)
  assert.equal(timingReference({ ...pinned, sync: null }).source, null)
  const row = { ...pinned, id: 3, confirmed: true, place: { lat: 50, lon: 1, source: 'pin' } }
  const [first] = codeRadars([row], 14)
  const [next] = codeRadars([{ ...row, sync: { ...SYNC, origin: { ...ORIGIN, lat: 50, generation: '4611686018427387906' } } }], 14)
  assert.equal(first.lat, 49)
  assert.equal(next.lat, 50)
  assert.notEqual(first.originGeneration, next.originGeneration)
  assert.equal(codeRadars([{ ...row, sync: { ...SYNC, origin: undefined } }], 14)[0].beam, null)
  assert.equal(codeRadars([{ ...row, sync: { ...SYNC, origin: { ...ORIGIN, lat: 120 } } }], 14)[0].beam, null)
})

test('distance and bearing from the receiver', () => {
  const receiver = { lat: 52, lon: 0 }
  assert.equal(fromReceiver(receiver, 53, 0).short, '60 nm N')
  assert.equal(fromReceiver(receiver, 52, 0.1).short, '3.7 nm E')
  assert.equal(fromReceiver(receiver, 51.5, -0.8).short, '42 nm SW')
  assert.equal(fromReceiver(null, 53, 0), null)
  assert.equal(fromReceiver(receiver, null, 0), null)
})

test('reports an existing worker reason without changing the overview sync state', () => {
  const describe = overrides => describeSync({ confirmed: true, sync: {
    present: true, usable: false, sync_frames: 4, rejected_frames: 96, ...overrides,
  } })
  assert.equal(describe({ not_usable: 'rejects_most_frames' }).reason, 'Rejecting most frames')
  assert.equal(describe({ not_usable: 'rejects_most_frames' }).text, 'Acquiring')
  assert.equal(describe({ present: false, not_usable: 'no_sync' }).reason, 'No sync yet')
  assert.equal(describe({ usable: true }).reason, undefined)
  assert.equal(describe({}).reason, undefined)
})

test('a sync from the disciplined model says so and does not show the lane sync frames as its own', () => {
  const describe = overrides => describeSync({ confirmed: true, sync: {
    present: true, usable: false, sync_frames: 4, rejected_frames: 96, residual_deg: 0.6, jitter_deg: 3, sync_model: 'disciplined', ...overrides,
  } })
  const filling = describe({ not_usable: 'model_filling' })
  assert.equal(filling.text, 'Acquiring')
  assert.equal(filling.reason, 'Model still checking its fit')
  assert.match(filling.title, /^timing from the disciplined model · fit 0\.6° · lane sync: 4 of 100 frames agreed/)
  assert.match(describe({ bursts: 12, ref_icao: 'ABC123' }).title, /lane sync 12 bursts held · lane sync reference ABC123/)
  assert.equal(describe({ usable: true }).text, 'Locked')
  assert.equal(describe({ present: false, not_usable: 'model_waiting' }).text, 'Searching')
  assert.match(describe({ sync_model: 'reference', usable: true }).title, /^jitter ±3\.0°/)
})

test('bearing residual agrees with worker wrapping and the opposition convention', () => {
  for (const [observed, predicted, expected] of [
    [359, 1, -2], [1, 359, 2], [180, 0, 180], [0, 180, 180],
    [180.01, 0, -179.99], [0, 180.01, 179.99], [0, 360, 0],
  ]) assert.ok(Math.abs(signedBearingResidual(observed, predicted) - expected) < 1e-10)
  assert.ok(!Object.is(signedBearingResidual(0, 360), -0))
})

test('all confirmed placed radars keep stable numbered colours beyond the original six', () => {
  const rows = Array.from({ length: 16 }, (_, i) => ({
    id: 100 + i, iid: 14, number: i + 1, confirmed: true, place: { lat: 49, lon: 1, source: 'fits' },
  }))
  const radars = codeRadars(rows.slice().reverse(), 14)
  assert.equal(radars.length, 16)
  assert.deepEqual(radars.slice(0, 6).map(r => r.colour), RADAR_COLOURS)
  assert.equal(new Set(radars.map(r => r.colour)).size, 16)
  assert.deepEqual(codeRadars(rows.slice(3), 14).map(r => r.colour), radars.slice(3).map(r => r.colour))
})

test('a copy without a sync is called a copy, not a radar the worker has lost', () => {
  const copy = { confirmed: true, sync: null, ghost_of: { id: 12, iid: 58, number: 1 } }
  assert.deepEqual(describeSync(copy), {
    text: 'Copy', tone: 'none', title: `Copy of ${radarLabel(copy.ghost_of)}`,
  })
  assert.equal(describeSync({ ...copy, ghost_of: null }).text, 'No data')
})

// The map keeps the view from before the editor opened and goes back to it when picking ends, so
// picking must last until the editor closes: ending it for a save lost the view when the save failed.
test('a save does not end map picking, only holds the clicks', () => {
  const panel = readFileSync(new URL('../components/RadarListPanel.jsx', import.meta.url), 'utf8')
  assert.match(panel, /onPick=\{editing \? pick : null\}/)
  assert.match(panel, /const pick = useCallback\(\(lat, lon\) => \{\s*if \(!savingRef\.current\) setPinText/)
})

test('where its pulses put a radar is told against its pin, else its estimate', () => {
  const pulse = { lat: 51, lon: 0, error_km: 0.11, distance_km: 0.54, check_pin: false }
  assert.equal(describePulsePlace({ pulse: null }), null)
  assert.equal(describePulsePlace({}), null)
  assert.match(describePulsePlace({ pulse }).text, /^540 m from the estimate, good to 110 m$/)
  assert.match(describePulsePlace({ pulse, pin: {} }).text, /from your pin/)
  assert.equal(describePulsePlace({ pulse: { ...pulse, check_pin: true }, pin: {} }).checkPin, true)
  assert.match(describePulsePlace({ pulse }).title, /timing of its pulses/)
  const shared = describePulsePlace({ pulse: { ...pulse, by: 'shared', alike: 7 } })
  assert.match(shared.title, /answer the same pulse/)
  assert.equal(shared.alike, 7)
  assert.deepEqual([shared.source, describePulsePlace({ pulse }).source], ['shared pulses', 'pulse timing'])
})

test('timing worked out from where the pulses put a radar does not differ from its place', () => {
  const origin = { lat: 51.0049, lon: 0, source: 'fits', generation: '7', adopted_at: 1000 }
  const radar = { lat: 51, lon: 0, pin: null, place: { lat: 51.00489, lon: 0, source: 'pulses' }, sync: { origin } }
  assert.equal(timingReference(radar).mismatch, false)
  assert.equal(timingReference({ ...radar, place: { lat: 51, lon: 0, source: 'fits' } }).mismatch, true)
})
