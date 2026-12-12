import test from 'node:test'
import assert from 'node:assert/strict'
import { buildBeamProfile, createBeamStore, radarGeometry, recordBeamBursts } from './beamProfile.js'
import { bearingDeg, haversineNm } from './geo.js'

const receiver = [51, -1]
const aircraft = [52, 0]
const sample = {
  iid: 1, end: 2e6, count: 4, duration: 20_000, gaps: [6.5, 6.5, 7],
  bearing: bearingDeg(...receiver, ...aircraft), range: haversineNm(...receiver, ...aircraft),
}
const track = { id: 2, lat: 51, lon: 0, fingerprint: { spacing_ms: 6.5 } }
const settings = { iid: 1, period: 4, tracks: [track], track, receiver, nowUs: 5e6,
  minutes: 360, minimum: 3, matched: true, view: 'azimuth', band: 'all' }

test('geography is relative to the radar site and respects the pin and range bands', () => {
  const geometry = radarGeometry(sample, receiver, track)
  assert.ok(Math.abs(geometry.range - 60.04) < 0.01)
  assert.ok(Math.abs(geometry.azimuth) < 1e-6)
  const pinned = { ...track, pin: { lat: 53, lon: 0 } }
  const result = buildBeamProfile([sample], { ...settings, track: pinned, band: '1' })
  assert.equal(result.points.length, 1)
  assert.ok(Math.abs(result.points[0].x - 180) < 1e-6)
  assert.equal(result.p90, 1.8)
  assert.equal(buildBeamProfile([sample], { ...settings, band: '0' }).points.length, 0)
})

test('missing fixes only contribute to unfiltered distribution, ambiguous spacings excluded', () => {
  const samples = [sample, { ...sample, range: null }, { ...sample, count: 2 }, { ...sample, iid: 2 }]
  assert.equal(buildBeamProfile(samples, settings).missing, 1)
  assert.equal(buildBeamProfile(samples, { ...settings, view: 'distribution' }).points.length, 2)
  assert.equal(buildBeamProfile(samples, { ...settings, tracks: [track, { ...track, id: 3 }] }).points.length, 0)
})

test('history ignores inferred replies, deduplicates replays, expires and resets', () => {
  const store = createBeamStore()
  const replies = [4, 11, 11, 11, 5].map((df, i) => ({ df, arrival_us: 1e6 + i * 10000 }))
  const history = { iid: 1, epoch: 'A', nowUs: 2e6, bursts: [{ id: 5, replies, end: 1030000, gaps: [10, 10] }] }
  recordBeamBursts(store, history)
  recordBeamBursts(store, history)
  assert.equal(store.samples.size, 1)
  assert.equal(store.samples.get(5).duration, 20000)
  assert.equal(store.samples.get(5).count, 3)
  const later = { ...settings, nowUs: 5 * 3600e6, view: 'distribution', matched: false }
  assert.equal(buildBeamProfile(store.samples.values(), later).median, 1.8)
  assert.equal(buildBeamProfile(store.samples.values(), { ...later, minutes: 120 }).points.length, 0)
  recordBeamBursts(store, { ...history, nowUs: 7 * 3600e6, bursts: [] })
  assert.equal(store.samples.size, 0)
  recordBeamBursts(store, { ...history, epoch: 'B', bursts: [] })
  assert.equal(store.lastEnd.size, 0)
})
