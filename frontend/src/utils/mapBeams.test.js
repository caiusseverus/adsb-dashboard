import assert from 'node:assert/strict'
import { test } from 'node:test'
import { addHits, answeredBy, beamOutline, beamSites, growReach, matchReply, reachNm, sitesByCode } from './mapBeams.js'
import { bearingDeg, haversineNm } from './geo.js'

const receiver = { lat: 51, lon: 0 }
// A radar whose beam points to offset degrees at time 0 and turns once in 4 s.
function radar(id, iid, offset, { lat = 51, lon = 0, usable = true, ...rest } = {}) {
  return {
    id, iid, number: 1, confirmed: true, period_s: 4, place: { lat, lon, source: 'fit' }, also_on: [],
    sync: { origin: { lat, lon, source: 'fits', generation: '1', adopted_at: 1 }, period_s: 4, phase_epoch_us: 0, phase_offset_deg: offset, usable, present: true },
    ...rest,
  }
}
const reply = (iid, us, bearing_deg = 90, icao = 'ABC123') => ({ iid, icao, arrival_us: us, bearing_deg, range_nm: 40 })
const codes = radars => sitesByCode(beamSites(radars))

test('lists only radars with a usable beam and a place', () => {
  const sites = beamSites([radar(1, 5, 0), radar(2, 5, 0, { usable: false }), { ...radar(3, 6, 0), place: null }, { ...radar(4, 6, 0), confirmed: false }])
  assert.deepEqual(sites.map(site => site.id), [1])
  assert.deepEqual(beamSites(null), [])
})

test('names a radar by its pin, else by its code', () => {
  const [a, b] = beamSites([radar(1, 5, 0, { pin: { note: 'Clee Hill' } }), radar(2, 6, 0)])
  assert.equal(a.name, 'Clee Hill')
  assert.match(b.name, /^Radar .*6\/1$/)
  assert.notEqual(a.colour, b.colour)
})

test('matches a reply to the beam on its own code only', () => {
  const both = codes([radar(1, 5, 0), radar(2, 6, 0)])
  // A quarter turn after time 0 the beam points east.
  assert.equal(matchReply(reply(5, 1e6), both, receiver).site.id, 1)
  assert.equal(matchReply(reply(6, 1e6), both, receiver).site.id, 2)
  assert.equal(matchReply(reply(7, 1e6), both, receiver), null)
  assert.equal(matchReply(reply(null, 1e6), both, receiver), null)
})

test('takes the nearest of two beams on one code, within 3 degrees', () => {
  const two = codes([radar(1, 5, 2), radar(2, 5, 359)])
  assert.equal(matchReply(reply(5, 1e6), two, receiver).site.id, 2)
  assert.ok(matchReply(reply(5, 1e6, 91.9), two, receiver).site.id === 1)
  assert.equal(matchReply(reply(5, 1e6, 96), two, receiver), null)
  assert.ok(Math.abs(matchReply(reply(5, 1e6), two, receiver).distanceNm - 40) < 0.01)
})

test('a reply without a position, or without a receiver position, matches nothing', () => {
  const one = codes([radar(1, 5, 0)])
  assert.equal(matchReply({ ...reply(5, 1e6), bearing_deg: null }, one, receiver), null)
  assert.equal(matchReply(reply(5, 1e6), one, null), null)
})

test('one radar on two codes is drawn once and matched on either', () => {
  const sites = beamSites([radar(1, 5, 0, { also_on: [6] }), radar(2, 6, 0, { also_on: [5] }), radar(3, 6, 0, { lat: 53 })])
  assert.deepEqual(sites.map(site => site.drawId), [1, 1, 3])
  const hits = addHits([], [reply(5, 1e6), reply(6, 1e6 + 2000)], sitesByCode(sites), receiver, 2e6)
  assert.deepEqual(hits.map(hit => [hit.drawId, hit.first]), [[1, true], [1, false]])
})

test('hits group a burst, start again each turn and expire after a minute', () => {
  const one = codes([radar(1, 5, 0)])
  let hits = addHits([], [reply(5, 1e6), reply(5, 1.006e6)], one, receiver, 1.1e6)
  hits = addHits(hits, [reply(5, 5e6)], one, receiver, 5.1e6)
  assert.deepEqual(hits.map(hit => hit.first), [true, false, true])
  assert.equal(addHits(hits, [], one, receiver, 63e6).length, 1)
})

test('an aircraft answered a radar only after two bursts', () => {
  const one = codes([radar(1, 5, 0)])
  const once = addHits([], [reply(5, 1e6), reply(5, 1.006e6)], one, receiver, 1.1e6)
  assert.deepEqual(answeredBy(once, 'abc123', 1.1e6), [])
  const twice = addHits(once, [reply(5, 5e6)], one, receiver, 5.1e6)
  assert.deepEqual(answeredBy(twice, 'abc123', 5.1e6), [{ drawId: 1, bursts: 2, us: 5e6 }])
  assert.deepEqual(answeredBy(twice, 'FFFFFF', 5.1e6), [])
  assert.deepEqual(answeredBy(twice, null, 5.1e6), [])
})

test('a beam grows to the farthest aircraft that answered twice, and no farther than the horizon', () => {
  const hit = (icao, distanceNm, first = true) => ({ icao, drawId: 1, first, distanceNm })
  assert.equal(reachNm(growReach(new Map(), [hit('A', 200), hit('B', 90), hit('B', 90, false)]), 1), 60)
  const grown = growReach(new Map(), [hit('A', 119), hit('A', 120), hit('B', 500), hit('B', 500), hit('C', 10), hit('C', 10)])
  assert.equal(reachNm(grown, 1), 120)
  assert.equal(reachNm(growReach(grown, []), 1), 120)
})

test('the outline runs out along the beam at every latitude and time', () => {
  for (const lat of [-38, 0, 51, 70]) for (const us of [0, 0.7e6, 3.9e6, 401e6]) {
    const [site] = beamSites([radar(1, 5, 30, { lat })])
    const points = beamOutline(site, us, 100)
    const pointing = (us / 4e6 * 360 + 30) % 360
    assert.deepEqual(points[0], [lat, 0])
    assert.equal(points.length, 11)
    for (const [index, side] of [[5, -2.5], [6, 2.5]]) {
      const off = (bearingDeg(lat, 0, ...points[index]) - pointing - side + 540) % 360 - 180
      assert.ok(Math.abs(off) < 1e-6, `${lat} ${us} ${off}`)
      assert.ok(Math.abs(haversineNm(lat, 0, ...points[index]) - 100) < 0.01)
    }
  }
})
