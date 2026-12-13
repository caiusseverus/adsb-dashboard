import assert from 'node:assert/strict'
import test from 'node:test'
import {
  beamIsUncertain, describeBeam, describeEvidence, describeOffset, describePeaks, describePinCheck, describeEllipse, describeSpacing, fitEllipse, median, niceTicks, periodPpm, scatterExtentKm, staggerPeaks,
} from './radarDetail.js'

test('says where the fitted place lies from the pin', () => {
  assert.equal(describeOffset({ east_km: 0.01, north_km: 0.02 }, 'pin'), 'on the pin')
  assert.equal(describeOffset({ east_km: 0.3, north_km: 0.3 }, 'pin'), '424 m NE of the pin')
  assert.equal(describeOffset({ east_km: -2, north_km: 0 }, 'place'), '2.0 km W of the fitted place')
})

test('the scatter holds every fit and, with a pin, its 5 km circle once fits come near it', () => {
  const detail = (east, pin = null) => ({ pin, recent: [{ east_km: east, north_km: 0 }], place_offset: { east_km: 0, north_km: 0 } })
  assert.equal(scatterExtentKm(detail(0.1)), 0.575)
  assert.equal(scatterExtentKm(detail(1, {})), 1.15, 'a tight cluster near the pin is not shrunk by the circle')
  assert.equal(scatterExtentKm(detail(4, {})), 5.5)
  assert.ok(Math.abs(scatterExtentKm(detail(-8, {})) - 9.2) < 1e-9)
})

test('periods are shown as ppm from their median', () => {
  const fits = [3.999, 4.0, 4.002].map((period_s, i) => ({ ts: i, period_s }))
  assert.deepEqual(periodPpm(fits).map(point => Math.round(point.value)), [-250, 0, 500])
  assert.equal(median([3, 1, 2, 4]), 2.5)
  assert.equal(median([]), null)
})

test('axis ticks are round and cover the range', () => {
  assert.deepEqual(niceTicks(0, 7.3, 3), [0, 5, 10])
  assert.deepEqual(niceTicks(-250, 500, 3), [-500, 0, 500])
  assert.deepEqual(niceTicks(0, 0.8, 4), [0, 0.2, 0.4, 0.6, 0.8])
})

test('describes a radar from its fingerprint and spots a stagger', () => {
  const regular = {
    spacing_ms: 6.45, burst_ms: 31.2, beam_deg: 2.79,
    peaks: [{ ms: 6.45, share: 0.6 }, { ms: 12.91, share: 0.2 }, { ms: 19.3, share: 0.04 }],
  }
  assert.equal(describeSpacing(regular), '6.45 ms between interrogations, about 155 a second')
  assert.equal(describePeaks(regular), '6.45 ms 60 % · 12.91 ms 20 % · 19.30 ms 4 %')
  assert.equal(describeBeam(regular), 'observed beam span 2.8° (p90 burst 31.2 ms)')
  assert.equal(describeBeam({ ...regular, long_bursts: 812 }), 'observed beam span 2.8° (p90 burst 31.2 ms from 812 bursts)')
  assert.equal(beamIsUncertain({ ...regular, long_bursts: 12 }), true)
  assert.equal(beamIsUncertain({ ...regular, long_bursts: 812 }), false)
  assert.equal(beamIsUncertain(regular), false)
  assert.deepEqual(staggerPeaks(regular), [])
  const staggered = { ...regular, spacing_ms: 3.0, peaks: [{ ms: 2.5, share: 0.4 }, { ms: 3.5, share: 0.4 }] }
  assert.equal(staggerPeaks(staggered).length, 2)
  assert.equal(describeSpacing(null), null)
  assert.equal(describeBeam({ ...regular, beam_deg: null }), null)
  assert.equal(describePeaks({ ...regular, peaks: [] }), null)
})

test('says when good fits sit away from the pin', () => {
  assert.deepEqual(describePinCheck({ agrees: true, fits_elsewhere: false }), { text: ', agrees', tone: 'good' })
  assert.deepEqual(describePinCheck({ agrees: false, fits_elsewhere: false }), { text: ', more than 5 km off', tone: 'warn' })
  const elsewhere = describePinCheck({ agrees: true, fits_elsewhere: true })
  assert.equal(elsewhere.tone, 'warn')
  assert.match(elsewhere.text, /neighbouring head/)
})

test("describes a fit's evidence when it has any", () => {
  assert.equal(describeEvidence({ loss_s: 0.0083, halves_km: 0.4 }), 'residual 8.3 ms · halves 400 m apart')
  assert.equal(describeEvidence({ loss_s: null, halves_km: 4.7 }), 'halves 4.7 km apart')
  assert.equal(describeEvidence({}), '')
})

// n fits spread evenly over an ellipse-shaped cloud: long along bearingDeg, round a centre.
function cloud(n, along, across, bearingDeg, centre = [0, 0]) {
  const t = (90 - bearingDeg) * Math.PI / 180
  return Array.from({ length: n }, (_, i) => {
    const r = Math.sqrt((i + 0.5) / n)
    const phi = i * 2.399963 // golden angle: an even spread
    const x = along * r * Math.cos(phi)
    const y = across * r * Math.sin(phi)
    return { east_km: centre[0] + x * Math.cos(t) - y * Math.sin(t), north_km: centre[1] + x * Math.sin(t) + y * Math.cos(t) }
  })
}

test('the fit ellipse lies along the spread and holds 9 in 10 of the fits', () => {
  const ellipse = fitEllipse(cloud(20, 2, 0.5, 45, [1, -1]))
  assert.ok(ellipse)
  assert.ok(Math.abs(ellipse.axisDeg - 45) < 3, `long axis ${ellipse.axisDeg}`)
  assert.ok(ellipse.a_km / ellipse.b_km > 3 && ellipse.a_km / ellipse.b_km < 5, `${ellipse.a_km} x ${ellipse.b_km}`)
  assert.ok(Math.abs(ellipse.centre.east_km - 1) < 0.2 && Math.abs(ellipse.centre.north_km + 1) < 0.2)
  assert.equal(ellipse.total, 20)
  assert.equal(ellipse.inside, 18)
  assert.ok(ellipse.contains(1, -1))
  assert.ok(!ellipse.contains(3, -3), 'far across the long axis is outside')
  const pts = ellipse.points(8)
  assert.equal(pts.length, 9)
  assert.ok(Math.abs(Math.hypot(pts[0].east_km - ellipse.centre.east_km, pts[0].north_km - ellipse.centre.north_km) - ellipse.a_km) < 1e-9, 'first point at the end of the long axis')
})

test('a stray fit does not stretch the fit ellipse', () => {
  const fits = cloud(19, 1, 0.6, 135)
  const tight = fitEllipse(fits)
  const stray = fitEllipse([...fits, { east_km: 9, north_km: 4 }])
  assert.ok(stray.a_km < tight.a_km * 1.3, `${stray.a_km} against ${tight.a_km}`)
  assert.ok(Math.abs(stray.axisDeg - 135) < 10, `long axis ${stray.axisDeg}`)
  assert.ok(!stray.contains(9, 4))
  assert.equal(stray.inside, 18)
})

test('describes the fit ellipse', () => {
  assert.equal(describeEllipse({ a_km: 2.55, b_km: 0.5, axisDeg: 135.2 }), '9 in 10 within 5.1 km × 1.0 km, long axis 135°–315°')
  assert.equal(describeEllipse({ a_km: 0.2565, b_km: 0.128, axisDeg: 44.8 }), '9 in 10 within 513 m × 256 m, long axis 45°–225°')
  assert.equal(describeEllipse({ a_km: 1, b_km: 1, axisDeg: 179.7 }), '9 in 10 within 2.0 km × 2.0 km, long axis 0°–180°')
})

test('no fit ellipse from too few fits or fits in a line', () => {
  assert.equal(fitEllipse(cloud(5, 1, 1, 0)), null)
  assert.equal(fitEllipse([0, 1, 2, 3, 4, 5, 6].map(k => ({ east_km: k, north_km: 2 * k }))), null)
  assert.equal(fitEllipse([]), null)
})

test('the scatter also holds the fit ellipse', () => {
  const fits = cloud(8, 0.2, 0.2, 0)
  const base = { recent: fits, place_offset: { east_km: 0, north_km: 0 }, pin: null }
  const wide = { centre: { east_km: 0, north_km: 0 }, a_km: 3, b_km: 1, axisDeg: 90 }
  assert.ok(Math.abs(scatterExtentKm(base, 5, wide) - 3 * 1.15) < 1e-9)
  assert.equal(scatterExtentKm(base, 5), scatterExtentKm(base, 5, null))
})
