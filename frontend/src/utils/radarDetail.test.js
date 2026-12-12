import assert from 'node:assert/strict'
import test from 'node:test'
import {
  beamIsUncertain, describeBeam, describeEvidence, describeOffset, describePeaks, describePinCheck, describeSpacing, median, niceTicks, periodPpm, scatterExtentKm, staggerPeaks,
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
