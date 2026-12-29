import assert from 'node:assert/strict'
import { test } from 'node:test'
import {
  addHits, aircraftContacts, answeredBy, beamLength, beamOutline, beamSites, contactsByAddress, floorKey, growReach, inSight, litHits, matchReply, redrawHits,
  radarContacts, reachNm, sightAltitude, sightOutline, sitesByCode,
} from './mapBeams.js'
import { bearingDeg, haversineNm } from './geo.js'

const receiver = { lat: 51, lon: 0 }
// A radar whose beam points to offset degrees at time 0 and turns once in 4 s.
function radar(id, iid, offset, { lat = 51, lon = 0, usable = true, ...rest } = {}) {
  return {
    id, iid, number: 1, confirmed: true, period_s: 4, place: { lat, lon, source: 'fit' }, also_ids: [],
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
  const sites = beamSites([radar(1, 5, 0, { also_ids: [2] }), radar(2, 6, 0, { also_ids: [1] }), radar(3, 6, 0, { lat: 53 })])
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
    const points = beamOutline(site, us, () => 100)
    const pointing = (us / 4e6 * 360 + 30) % 360
    assert.deepEqual(points[0], [lat, 0])
    assert.equal(points.length, 15)
    for (const [index, side] of [[5, -2.5], [10, 2.5]]) {
      const off = (bearingDeg(lat, 0, ...points[index]) - pointing - side + 540) % 360 - 180
      assert.ok(Math.abs(off) < 1e-6, `${lat} ${us} ${off}`)
      assert.ok(Math.abs(haversineNm(lat, 0, ...points[index]) - 100) < 0.01)
    }
  }
})

// In sight 20 nm to the north half, 80 nm to the south half.
const uneven = Array.from({ length: 360 }, (_, deg) => (deg < 90 || deg >= 270 ? 20 : 80))

test('a beam ends where each direction does', () => {
  const [site] = beamSites([radar(1, 5, 90)])
  const points = beamOutline(site, 0, beamLength(uneven, 60)).slice(5, 11)
  const far = points.map(point => Math.round(haversineNm(51, 0, ...point)))
  assert.deepEqual(far, [20, 20, 80, 80, 80, 80]) // 87.5, 88.5, 89.5 (counts as 90), ... 92.5
})

test('without known distances a beam is as long as heard, and never over 250 nm', () => {
  assert.equal(beamLength(undefined, 70)(10), 70)
  assert.equal(beamLength(Array(360).fill(300), 70)(10), 250)
  assert.equal(beamLength(uneven, 70)(-0.4), 20)
  assert.equal(beamLength(uneven, 70)(359.8), 20)
  assert.equal(beamLength(uneven, 70)(540), 80)
})

test('the altitude is the selected aircraft’s own, in steps, else the one chosen', () => {
  assert.equal(sightAltitude(null, 12000), null)
  assert.equal(sightAltitude(3000, undefined), 3000)
  assert.equal(sightAltitude(3000, 12499), 12000)
  assert.equal(sightAltitude(3000, -75), 500)
})

test('counts the radars with a clear line to an aircraft, each once', () => {
  const sites = beamSites([radar(1, 5, 0, { also_ids: [2] }), radar(2, 6, 0, { also_ids: [1] }), radar(3, 7, 0, { lat: 53 }), radar(4, 8, 0)])
  const ranges = { 1: uneven, 2: uneven, 3: uneven }
  assert.deepEqual(inSight(sites, ranges, { lat: 51.5, lon: 0 }), []) // 30 nm north of 1, 90 nm south of 3
  assert.deepEqual(inSight(sites, ranges, { lat: 50.5, lon: 0 }), [1])
  assert.deepEqual(inSight(sites, ranges, { lat: 52, lon: 0 }), [3])
  assert.deepEqual(inSight(sites, null, { lat: 52, lon: 0 }), [])
})

test('the outline goes all the way round', () => {
  const points = sightOutline({ lat: 51, lon: 0 }, uneven)
  assert.equal(points.length, 360)
  assert.ok(Math.abs(haversineNm(51, 0, ...points[180]) - 80) < 0.01)
  assert.ok(points[90][1] > 0 && points[270][1] < 0)
})

test('lights up only aircraft at or below the altitude, and only for the radar chosen', () => {
  const hits = [['LOW', 1], ['LEVEL', 2], ['HIGH', 1], ['UNKNOWN', 1], ['GONE', 1]].map(([icao, drawId]) => ({ icao, drawId }))
  const aircraft = new Map([['LOW', { altitude: 900 }], ['LEVEL', { altitude: 3000 }], ['HIGH', { altitude: 3025 }], ['UNKNOWN', { altitude: null }]])
  const names = choice => litHits(hits, aircraft, choice).map(hit => hit.icao)
  assert.deepEqual(names({}), ['LOW', 'LEVEL', 'HIGH', 'UNKNOWN', 'GONE'])
  assert.deepEqual(names({ limitFt: 3000 }), ['LOW', 'LEVEL'])
  assert.deepEqual(names({ radarId: 1 }), ['LOW', 'HIGH', 'UNKNOWN', 'GONE'])
  assert.deepEqual(names({ radarId: 1, limitFt: 3000 }), ['LOW'])
})

test('knows a radar of a contact by address by either of its numbers, and drops one it cannot draw', () => {
  const sites = [{ id: 1, drawId: 1 }, { id: 9, drawId: 1 }, { id: 2, drawId: 2 }]
  assert.deepEqual(contactsByAddress({ ABC123: [9, 2, 77], '4CA001': [] }, sites),
    new Map([['ABC123', new Set([1, 2])], ['4CA001', new Set()]]))
  assert.equal(contactsByAddress(null, sites).size, 0)
})

const hit = (icao, drawId, us) => ({ icao, drawId, us, first: true })

test('shows how one radar stands with each aircraft: general calls before address before none', () => {
  const aircraft = new Map([['A', { altitude: 3000 }], ['B', { altitude: 9000 }], ['C', { altitude: null }], ['D', { altitude: 1000 }]])
  const all = {
    drawId: 1, aircraft, nowUs: 60e6, inSight: ['A', 'C', 'GONE'],
    hits: [hit('A', 1, 50e6), hit('A', 1, 54e6), hit('B', 2, 50e6), hit('B', 2, 54e6), hit('D', 1, 50e6)],
    byAddress: new Map([['A', new Set([1])], ['B', new Set([1, 2])], ['D', new Set([2])], ['GONE', new Set([1])]]),
  }
  const kinds = found => Object.fromEntries(found.map(({ icao, kind }) => [icao, kind]))
  // D: one burst can come by chance, and its contact by address is with another radar.
  assert.deepEqual(kinds(radarContacts(all)), { A: 'calls', B: 'address', C: 'none' })
  assert.deepEqual(kinds(radarContacts({ ...all, limitFt: 5000 })), { A: 'calls' })
  assert.deepEqual(kinds(radarContacts({ ...all, inSight: null, hits: [], byAddress: new Map() })), {})
})

test('an earlier answer goes with its radar when another entry is drawn for it', () => {
  const alone = beamSites([radar(9, 6, 0, { also_ids: [1] })])
  const both = beamSites([radar(1, 5, 0, { also_ids: [9] }), radar(9, 6, 0, { also_ids: [1] })])
  const hits = addHits([], [reply(6, 1e6)], sitesByCode(alone), receiver, 1.1e6)
  assert.deepEqual(hits.map(({ id, drawId }) => [id, drawId]), [[9, 9]])
  assert.deepEqual(redrawHits(hits, both).map(({ id, drawId }) => [id, drawId]), [[9, 1]])
  assert.deepEqual(redrawHits(hits, []).map(({ drawId }) => drawId), [9])
})

test('lists each radar in contact with an aircraft once', () => {
  const byAddress = new Map([['ABC123', new Set([1, 2])]])
  assert.deepEqual(aircraftContacts('abc123', [{ drawId: 1, us: 5, bursts: 3 }], byAddress),
    [{ drawId: 1, us: 5, kind: 'calls' }, { drawId: 2, us: null, kind: 'address' }])
  assert.deepEqual(aircraftContacts(null, [], byAddress), [])
})

test('radars pinned apart stay two, though one without a pin could be either', () => {
  const pin = { note: '' }
  const sites = beamSites([radar(1, 58, 0, { also_ids: [2, 3] }), radar(2, 3, 0, { pin, also_ids: [1] }), radar(3, 44, 0, { pin, lat: 51.003, also_ids: [1] })])
  assert.deepEqual(sites.map(site => site.drawId), [2, 2, 3])
})

test('a near radar on the same code as the other entry is not taken for it', () => {
  const sites = beamSites([radar(1, 5, 0), radar(2, 6, 0, { lat: 51.02, also_ids: [3] }), radar(3, 5, 0, { lat: 51.02, also_ids: [2] })])
  assert.deepEqual(sites.map(site => site.drawId), [1, 2, 2])
})

test('the floor is asked for again when two entries turn out to be two radars, or the receiver moves', () => {
  const two = (also_ids, lat = 51.0497) => [radar(1, 5, 0, { also_ids: [2] }), radar(2, 6, 0, { lat, also_ids })]
  const keys = [floorKey(two([1]), [51, 0]), floorKey(two([]), [51, 0]), floorKey(two([]), [51, 1])]
  assert.equal(new Set(keys).size, 3)
  assert.notEqual(floorKey(two([1], 51.0497), null), floorKey(two([1], 51.0502), null)) // no longer near enough
  assert.equal(floorKey(null, null), floorKey([], null))
})
