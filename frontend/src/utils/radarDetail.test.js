import assert from 'node:assert/strict'
import test from 'node:test'
import { beamIsUncertain, describeBeam, describeEllipse, describeEvidence, describeFitEvidence, describeNoSpread, describeOffset, describePeaks, describePinAgainstEllipse, describePinCheck, describeSpacing, fitEllipse, fitSpread, historyBreaks, historyScale, median, niceTicks, periodPpm, scatterExtentKm, staggerPeaks } from './radarDetail.js'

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
  assert.ok(stray.distance(9, 4) > 1)
})

test('describes the fit ellipse with the fits it holds, full axis lengths', () => {
  const e = (a_km, b_km, axisDeg, inside = 18, total = 20) => ({ a_km, b_km, axisDeg, inside, total })
  assert.equal(describeEllipse(e(2.55, 0.5, 135.2)), '18 of 20 fits within 5.1 km × 1.0 km, long axis 135°–315°')
  assert.equal(describeEllipse(e(0.2565, 0.128, 44.8, 9, 10)), '9 of 10 fits within 513 m × 256 m, long axis 45°–225°')
  assert.equal(describeEllipse(e(1, 1, 179.7)), '18 of 20 fits within 2.0 km × 2.0 km, long axis 0°–180°')
})

test('no fit ellipse from too few fits, one place or a line, and says which', () => {
  assert.equal(fitEllipse(cloud(9, 1, 1, 0)), null)
  assert.deepEqual(fitSpread(cloud(9, 1, 1, 0)), { reason: 'few', fits: 9 })
  assert.match(describeNoSpread(fitSpread(cloud(9, 1, 1, 0))), /^9 recent fits; a spread ellipse needs 10$/)
  const same = Array.from({ length: 12 }, (_, i) => ({ east_km: 1 + i * 1e-4, north_km: 2 - i * 1e-4 }))
  assert.equal(fitSpread(same).reason, 'same_place')
  const line = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10].map(k => ({ east_km: k, north_km: 2 * k }))
  const result = fitSpread(line)
  assert.equal(result.reason, 'line')
  assert.match(describeNoSpread(result), /^The recent fits lie along a line about [\d.]+ km long/)
  assert.equal(fitEllipse([]), null)
})

test('a long thin spread keeps its short axis', () => {
  // 10 km by 120 m: the short axis survives the eigenvalue arithmetic.
  const thin = cloud(20, 5, 0.06, 60)
  const ellipse = fitEllipse(thin)
  assert.ok(ellipse, 'drawn')
  assert.ok(ellipse.b_km > 0.02 && ellipse.b_km < 0.1, `short semi-axis ${ellipse.b_km}`)
  assert.ok(Math.abs(ellipse.axisDeg - 60) < 1, `long axis ${ellipse.axisDeg}`)
  assert.equal(ellipse.inside, 18)
})

test("the pin is measured in the ellipse's own reach, along and across its long axis", () => {
  const ellipse = fitEllipse(cloud(20, 2, 0.5, 90)) // long axis about east-west
  const { east_km: e, north_km: n } = ellipse.centre
  const t = ellipse.axisDeg * Math.PI / 180
  const [ue, un] = [Math.sin(t), Math.cos(t)] // along the long axis
  const [ve, vn] = [-un, ue] // across it
  const onEdge = describePinAgainstEllipse(ellipse, e + ellipse.a_km * ue, n + ellipse.a_km * un)
  assert.ok(Math.abs(onEdge.distance - 1) < 1e-9 && onEdge.inside)
  // 1 km out along the long axis is well inside; 1 km across it is well outside.
  const along = describePinAgainstEllipse(ellipse, e + ue, n + un)
  const across = describePinAgainstEllipse(ellipse, e + ve, n + vn)
  assert.ok(along.inside && !across.inside && across.distance > 1.5, `${along.distance} ${across.distance}`)
  assert.match(across.text, /^pin outside: [\d.]+ × the ellipse's reach \(0 m along the long axis, 1\.0 km across\)$/)
  assert.match(along.text, /^pin inside \(0\.\d\d of the way to the edge; 1\.0 km along the long axis, 0 m across\)$/)
})

test('the scatter also holds the fit ellipse', () => {
  const fits = cloud(8, 0.2, 0.2, 0)
  const base = { recent: fits, place_offset: { east_km: 0, north_km: 0 }, pin: null }
  const wide = { centre: { east_km: 0, north_km: 0 }, a_km: 3, b_km: 1, axisDeg: 90 }
  assert.ok(Math.abs(scatterExtentKm(base, 5, wide) - 3 * 1.15) < 1e-9)
  assert.equal(scatterExtentKm(base, 5), scatterExtentKm(base, 5, null))
})

test('a flat or nearly flat fit history gets a range its labels can show', () => {
  assert.deepEqual(historyScale([5, 5, 5], { zero: true, minSpan: 3 }), { low: 0, high: 5, flat: true })
  assert.deepEqual(historyScale([0, 0], { zero: true, minSpan: 3 }), { low: 0, high: 3, flat: true })
  const near = historyScale([-0.4, 0.6], { zero: true, minSpan: 3 })
  assert.equal(near.high - near.low, 3)
  assert.equal(near.flat, false)
  assert.deepEqual(historyScale([2, 10], { minSpan: 3 }), { low: 2, high: 10, flat: false })
})

test('a fit history line breaks across a long gap', () => {
  const at = hours => ({ ts: hours * 3600, value: 1 })
  assert.deepEqual(historyBreaks([at(0), at(0.5), at(1), at(9), at(9.5)]), [true, false, false, true, false])
  assert.deepEqual(historyBreaks([at(0), at(1), at(2.5)]), [true, false, false], 'under 2 h is never a gap')
  // Too few gaps to learn a spacing from: the long gap would be most of the median.
  assert.deepEqual(historyBreaks([at(0), at(24)]), [true, true])
  assert.deepEqual(historyBreaks([at(0), at(0.5), at(24)]), [true, false, true])
  const sixHourly = [0, 6, 12, 18, 24, 30].map(at)
  assert.deepEqual(historyBreaks(sixHourly), [true, false, false, false, false, false], 'a steady 6-hour cadence is learnt')
  assert.deepEqual(historyBreaks([...sixHourly, at(60)]), [true, false, false, false, false, false, true])
})

test('the evidence line counts the fits, their spread, the pin and any shift', () => {
  const fit = (hours, east, north = 0) => ({ ts: hours * 3600, east_km: east, north_km: north })
  const steady = [0, 1, 2, 3, 4, 5, 6, 7].map(h => fit(h, h % 2 ? 0.05 : -0.05))
  assert.deepEqual(
    describeFitEvidence({ recent: steady, spread_km: 0.06, pin: { distance_km: 0.13 } }),
    ['8 recent fits over 7 h', 'half within 60 m of the fitted place', 'fitted place 130 m from the pin', 'the newer and older halves of the fits are less than 50 m apart'],
  )
  const moved = [0, 1, 2, 3, 4, 5, 6, 7].map(h => (h < 4 ? fit(h, 0) : fit(h, 0, 0.8)))
  assert.equal(describeFitEvidence({ recent: moved, spread_km: 0.4, pin: null })[2], 'the newer half of the fits sits 800 m N of the older half, beyond their spread')
  const drifted = [0, 1, 2, 3, 4, 5, 6, 7].map(h => (h < 4 ? fit(h, 0) : fit(h, 1)))
  assert.equal(describeFitEvidence({ recent: drifted, spread_km: 1.5, pin: null })[2], 'the newer half of the fits sits 1.0 km E of the older half, within their spread', 'a real move inside a wide spread is still given')
  assert.deepEqual(describeFitEvidence({ recent: [fit(0, 0)], spread_km: null, pin: null }), ['1 recent fit'])
  assert.equal(describeFitEvidence({ recent: steady.slice(0, 5), spread_km: 0.06, pin: null }).length, 2, 'too few fits to compare halves')
  assert.deepEqual(describeFitEvidence({ recent: [], spread_km: null, pin: null }), [])
})

test('the evidence line compares the halves with the measured spread alone', () => {
  // Six fits in time order: three at the origin, then three `east` km east, so the halves sit `east` apart.
  const halves = east => [0, 1, 2, 3, 4, 5].map(h => ({ ts: h * 3600, east_km: h < 3 ? 0 : east, north_km: 0 }))
  const shift = (east, spread) => describeFitEvidence({ recent: halves(east), spread_km: spread, pin: null }).at(-1)
  assert.equal(shift(0.04, 0.02), 'the newer and older halves of the fits are less than 50 m apart', 'under the floor, said as such')
  assert.equal(shift(0.08, 0.04), 'the newer half of the fits sits 80 m E of the older half, beyond their spread')
  assert.equal(shift(0.1, 0.1), 'the newer half of the fits sits 100 m E of the older half, within their spread', 'equal is within')
  assert.equal(shift(0.08, null), 'the newer half of the fits sits 80 m E of the older half', 'no spread, no comparison')
})
