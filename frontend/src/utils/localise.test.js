import test from 'node:test'
import assert from 'node:assert/strict'
import {
  countGrades, describeAltitude, describeMeasured, describeMiss, describeReason, describeSources, describeUnplaced, describeWait, describeWithin, describeFigures, describeState, errorEllipse, formatAge, formatError, formatKnown,
  formatShare, headingDeg, labelSides, lastCompared, measuredAge, legend, radarEvidence, shareOf, sortAircraft, speedKt, splitTrail, stepColor,
} from './localise.js'

const row = (icao, grade, error, bursts = 1) => ({ icao, grade, bursts, place: error == null ? null : { error_km: error } })

test('aircraft are listed by how they are located, then by name, whatever their error', () => {
  const rows = [row('C10', 'none', null, 2), row('D', 'direction', 9, 8), row('B', 'rough', 3), row('A', 'good', 0.4), row('E', 'good', 0.2), row('C9', 'none', null)]
  assert.deepEqual(sortAircraft(rows).map(r => r.icao), ['A', 'E', 'B', 'C9', 'C10', 'D'])
  assert.deepEqual(countGrades(rows), { located: 3, projected: 0, unplaced: 3 })
  rows[3].place.basis = 'carried'
  rows[5].reason = 'adsb_lost'
  rows[0].reason = 'not_answering'
  rows[4].callsign = 'ZZ1'
  assert.deepEqual(sortAircraft(rows).map(r => r.icao), ['E', 'B', 'A', 'D', 'C10', 'C9'])
  assert.deepEqual(countGrades(rows), { located: 2, projected: 1, unplaced: 3 })
})

test('the estimated error reads as a sentence', () => {
  assert.equal(describeWithin(0.04), 'within about 100 m')
  assert.equal(describeWithin(0.44), 'within about 400 m')
  assert.equal(describeWithin(3.26), 'within about 1.8 nm')
})

test('states say what to do', () => {
  assert.match(describeState({ state: 'unavailable', reason: 'off' }), /Turn it on in Settings/)
  assert.equal(describeState({ state: 'running' }), null)
  assert.equal(describeState(undefined), null)
  assert.equal(describeReason('one_radar'), 'Only one radar')
})

test('numbers keep to what they can support', () => {
  assert.equal(formatError(0.04), 'under 100 m')
  assert.equal(formatError(0.44), '400 m')
  assert.equal(formatError(0.97), '0.5 nm')
  assert.equal(formatError(3.26), '1.8 nm')
  assert.equal(formatError(null), '—')
  assert.deepEqual([0.004, 0.043, 0.99, 0.997, 2.34, null].map(formatKnown), ['under 10 m', '40 m', '990 m', '0.5 nm', '1.3 nm', '—'])
  assert.equal(formatAge(12.4), '12 s')
  assert.equal(formatAge(130), '2 min')
  assert.equal(describeSources({ range_radars: 2, bearing_radars: 3 }), 'range from 2, bearing from 3')
  assert.equal(describeSources({ range_radars: 0, bearing_radars: 0 }), '—')
})

test('a place says what it rests on', () => {
  const on = place => describeSources({ range_radars: 1, bearing_radars: 2, place })
  assert.equal(on({ basis: 'measured' }), 'range from 1, bearing from 2')
  assert.equal(on({ basis: 'followed' }), 'range from 1, bearing from 2, previous track')
  assert.equal(on({ basis: 'carried', carried_s: 41.2 }), 'from its last course')
  assert.equal(on({ basis: 'clusters' }), 'reply timing, 2 radars')
  const combined = { place: { basis: 'combined' }, range_radars: 1, bearing_radars: 7, reply_radars: 5 }
  assert.equal(describeSources({ ...combined, tracked: true }), 'range from 1, bearing from 2, reply timing from 5, previous track')
  assert.equal(describeSources({ ...combined, range_radars: 0, bearing_radars: 5 }), 'reply timing from 5')
})

test('the age is that of the last measurement', () => {
  const measured = { ts: 100, basis: 'measured', carried_s: null }, carried = { ts: 100, basis: 'carried', carried_s: 40 }
  assert.deepEqual([measuredAge(measured, 110), measuredAge(carried, 110), measuredAge(measured, 99)], [10, 50, 0])
  assert.equal(describeMeasured(measured, 110), '10 s ago')
  assert.equal(describeMeasured(carried, 110), 'Projected for 50 s')
})

test('an old altitude is shown with its age', () => {
  const reported_altitude = { ft: 16500, ts: 100 }
  assert.deepEqual(describeAltitude({ altitude_ft: 17000, reported_altitude }, 125), { text: '17,000 ft', age: null })
  assert.deepEqual(describeAltitude({ altitude_ft: null, reported_altitude }, 125), { text: '16,500 ft', age: '25 s ago' })
  assert.equal(describeAltitude({ altitude_ft: null, reported_altitude: null }, 125), null)
})

test('labels do not cover each other or a marker', () => {
  const at = (x, y) => ({ x, y, width: 100 })
  assert.deepEqual(labelSides([at(0, 0)]), ['right'])
  assert.deepEqual(labelSides([at(250, 50), at(250, 150)], { x: 300, y: 200 }), ['left', 'left'])
  assert.deepEqual(labelSides([at(20, 50)], { x: 60, y: 100 }), ['right'])
  assert.deepEqual(labelSides([at(0, 0), at(50, 0)]), ['left', 'right'])
  assert.deepEqual(labelSides([at(0, 0), at(0, 0), at(0, 0), at(0, 0), at(0, 0)]), ['right', 'left', 'top', 'bottom', null])
})

test('only none is 0% and only all is 100%', () => {
  assert.deepEqual([0, 0.002, 0.5, 0.998, 1, null].map(formatShare), ['0%', '<1%', '50%', '>99%', '100%', '—'])
})

test('a trail is split where it is carried on, without gaps', () => {
  const trail = ['measured', 'followed', 'carried', 'carried', 'measured'].map((basis, ts) => ({ basis, ts }))
  assert.deepEqual(splitTrail(trail).map(p => [p.carried, p.points.map(q => q.ts)]), [[false, [0, 1]], [true, [1, 2, 3]], [false, [3, 4]]])
  assert.deepEqual(splitTrail(trail.slice(0, 1)), [])
})

test('the error ellipse points along its bearing', () => {
  const points = errorEllipse({ lat: 0, lon: 0, error_km: 10, minor_km: 1, major_deg: 90 })
  assert.ok(Math.abs(points[0][0]) < 1e-9 && Math.abs(points[0][1] * 111.195 - 10) < 1e-6)
  assert.ok(Math.max(...points.map(p => p[0])) * 111.195 < 1.001)
})

test('the known error is of the newest place that could be compared, unless it is old', () => {
  const at = (ts, off) => ({ ts, known: off == null ? null : { source: 'mlat', off_km: off } })
  const trail = [at(100, 3), at(110, 0.2), at(115, null)]
  assert.equal(lastCompared({ place: { ts: 115 }, trail }).known.off_km, 0.2)
  assert.equal(lastCompared({ place: { ts: 200 }, trail }), null)
  assert.equal(lastCompared({ place: { ts: 115 }, trail: [at(115, null)] }), null)
  assert.equal(lastCompared({ place: null, trail: [] }), null)
})

test('squares are coloured only with enough checks, brighter for better', () => {
  const figures = (tried, placed, median_km, compared = placed) => ({ tried, placed, compared, median_km, p90_km: 2 })
  const [best, , , , worst] = legend('error')
  assert.equal(best.label, 'under 100 m')
  assert.equal(stepColor('error', figures(20, 20, 0.05)), best.color)
  assert.equal(stepColor('error', figures(20, 20, 4)), worst.color)
  assert.equal(stepColor('error', figures(20, 9, 0.05)), null)
  assert.equal(stepColor('placed', figures(20, 9, 0.05)), legend('placed')[3].color)
  assert.equal(stepColor('placed', figures(20, 0, null)), legend('placed')[4].color)
  assert.equal(stepColor('placed', figures(9, 9, 0.05)), null)
  assert.equal(formatShare(shareOf(figures(0, 0, null))), '—')
  assert.equal(describeFigures(figures(20, 15, 0.25)), '15 of 20 located, median error 250 m, 90% within 1.1 nm')
  assert.equal(describeFigures(figures(20, 15, 0.25, 12)), '15 of 20 located, 12 compared, median error 250 m, 90% within 1.1 nm')
  assert.match(describeFigures({ ...figures(20, 15, 0.25), within_expected: 12 }), /90% within 1.1 nm, 80% within their estimated error$/)
  assert.equal(describeFigures(figures(3, 0, null)), '0 of 3 located')
})

test('motion', () => {
  const place = { east_m_s: -100, north_m_s: 0 }
  assert.equal(headingDeg(place), 270)
  assert.equal(Math.round(speedKt(place)), 194)
})

test('evidence is one row per radar with its latest measurements', () => {
  const detail = {
    radars: [{ id: 1, code: 7 }, { id: 2, code: 4 }],
    evidence: [
      { kind: 'bearing', radar_id: 2, value: 10, miss: 1, agrees: true },
      { kind: 'bearing', radar_id: 1, value: 20, miss: 2, agrees: true },
      { kind: 'path', radar_id: 1, value: 200, miss: 0.04, agrees: true },
      { kind: 'bearing', radar_id: 2, value: 11, miss: -3, agrees: false },
    ],
  }
  const rows = radarEvidence(detail, radar => `II-${radar.code}`)
  assert.deepEqual(rows.map(r => [r.name, r.passes, r.bearing.value]), [['II-7', 1, 20], ['II-4', 2, 11]])
  assert.equal(describeMiss(rows[0].path, 'km'), '40 m off')
  assert.equal(describeMiss(rows[1].bearing, 'deg'), '3.0° off')
  assert.equal(describeMiss(rows[1].path, 'km'), '—')
  assert.equal(describeMiss({ value: -10 }, 'deg'), '350°')
})

test('an aircraft that no radar questions counts apart from those that could not be placed', () => {
  const rows = [{ grade: 'none', reason: 'not_answering' }, { grade: 'none', reason: 'waiting_turn' }, { grade: 'none', reason: 'one_radar' }]
  assert.deepEqual(countGrades(rows), { located: 0, projected: 0, unplaced: 3 })
  assert.equal(describeUnplaced({ reason: 'no_measurement', bursts: 3 }), 'Replies heard, none usable yet')
  assert.equal(describeUnplaced({ reason: 'no_measurement', bursts: 0 }), 'No radar replies')
})

test('an aircraft that sends ADS-B says that it is only located when chosen', () => {
  const lost = { grade: 'none', reason: 'adsb_lost', why: 'stale_adsb' }
  assert.equal(describeUnplaced(lost), 'Sends ADS-B, no position now')
  assert.equal(describeWait(lost), 'Located only while selected or watched')
  assert.equal(describeWait({ reason: 'one_radar', why: 'mlat' }), 'No ADS-B position; MLAT available')
})
