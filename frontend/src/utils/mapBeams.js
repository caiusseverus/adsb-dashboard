import { beamBearingDeg, codeRadars } from './radarList.js'
import { assessReply } from './verification.js'
import { bearingDeg, destinationPoint, haversineNm } from './geo.js'

// The beams of every located radar, for the live map. Pure helpers.

const SECOND = 1e6
export const TOLERANCE_DEG = 3 // half a typical beam (4.7° measured) and the timing's own error
export const BEAM_HALF_DEG = 2.5
export const BURST_GAP_US = 0.3 * SECOND // a beam's replies come within 0.1 s; the next turn is seconds later
export const ANSWERED_US = 60 * SECOND
const SAME_PLACE_NM = 3
const SHORTEST_NM = 60
const LONGEST_NM = 250 // the horizon for an airliner at its highest; farther matches are chance

// Neighbouring radars have to be told apart, on whatever codes they are.
function siteColour(id) {
  return `hsl(${((id * 137.507764) % 360).toFixed(1)}, 85%, 65%)`
}

// The entry that stands for each radar, by id: one heard on two codes is listed on both. The pinned
// come first, so that one without a pin that could be either of two of them does not stand for both.
// rows: with pin and also_ids; place: where each is.
function oneEach(rows, place) {
  const kept = []
  const ids = new Map()
  for (const row of [...rows].sort((a, b) => !a.pin - !b.pin || a.id - b.id)) {
    const { lat, lon } = place(row)
    const twin = kept.find(other => row.also_ids?.includes(other.id) && haversineNm(place(other).lat, place(other).lon, lat, lon) < SAME_PLACE_NM)
    if (!twin) kept.push(row)
    ids.set(row.id, (twin ?? row).id)
  }
  return ids
}

// Radars with a beam to draw. One radar heard on two codes is listed on both, so that replies on
// either can be matched; drawId is the entry that is drawn for the two.
export function beamSites(radars) {
  const byId = new Map((radars ?? []).map(radar => [radar.id, radar]))
  const sites = [...new Set((radars ?? []).map(radar => radar.iid))]
    .flatMap(iid => codeRadars(radars, iid).filter(site => site.beam?.usable).map(site => ({
      ...site, iid, colour: siteColour(site.id), name: byId.get(site.id).pin?.note || `Radar ${site.label}`,
    })))
    .sort((a, b) => a.id - b.id)
  const places = new Map(sites.map(site => [site.id, site]))
  const drawIds = oneEach(sites.map(site => byId.get(site.id)), row => places.get(row.id))
  return sites.map(site => ({ ...site, drawId: drawIds.get(site.id) }))
}

export function sitesByCode(sites) {
  const codes = new Map()
  for (const site of sites) codes.set(site.iid, [...(codes.get(site.iid) ?? []), site])
  return codes
}

// The radar a reply answered: the nearest beam among those on the reply's own code, or null.
export function matchReply(event, codes, receiver) {
  const sites = codes.get(event.iid)
  if (!sites) return null
  const reply = assessReply(event, sites, receiver, TOLERANCE_DEG)
  const site = reply.candidates[0]?.radar
  return site ? { site, distanceNm: haversineNm(site.lat, site.lon, reply.latitude, reply.longitude) } : null
}

// The replies kept as hits, oldest first: which aircraft answered which radar, and when.
// id: the entry of the radar it matched; first: the start of a burst, which is what flashes.
export function addHits(hits, events, codes, receiver, nowUs) {
  const next = hits.filter(hit => nowUs - hit.us <= ANSWERED_US)
  const last = new Map(next.map(hit => [`${hit.icao} ${hit.drawId}`, hit.us]))
  for (const event of events) {
    if (!event.icao || nowUs - event.arrival_us > ANSWERED_US) continue
    const match = matchReply(event, codes, receiver)
    if (!match) continue
    const { id, drawId } = match.site
    const key = `${event.icao} ${drawId}`
    next.push({ icao: event.icao, id, drawId, us: event.arrival_us, distanceNm: match.distanceNm,
      first: !(event.arrival_us - last.get(key) < BURST_GAP_US) })
    last.set(key, event.arrival_us)
  }
  return next
}

// The hits with the entries drawn now: the one drawn for a radar on two codes changes as the beam of
// either is found or lost.
export function redrawHits(hits, sites) {
  const drawIds = new Map(sites.map(site => [site.id, site.drawId]))
  return hits.map(hit => ({ ...hit, drawId: drawIds.get(hit.id) ?? hit.drawId }))
}

// How far to draw each radar's beam: to the farthest aircraft that answered it on two turns, over
// all the time watched. reach: the distances so far, by drawId; returned with the new ones.
export function growReach(reach, hits) {
  const next = new Map(reach)
  const seen = new Set()
  for (const { icao, drawId, first, distanceNm } of hits) {
    const key = `${icao} ${drawId}`
    if (first && seen.has(key) && distanceNm <= LONGEST_NM) next.set(drawId, Math.max(next.get(drawId) ?? SHORTEST_NM, distanceNm))
    seen.add(key)
  }
  return next
}

export const reachNm = (reach, drawId) => reach.get(drawId) ?? SHORTEST_NM

// The radars an aircraft answered in the last minute, latest first. Two bursts at least: a single
// one can fall in a beam by chance.
export function answeredBy(hits, icao, nowUs) {
  const radars = new Map()
  for (const hit of hits) {
    if (hit.icao !== icao?.toUpperCase() || nowUs - hit.us > ANSWERED_US) continue
    const radar = radars.get(hit.drawId) ?? { drawId: hit.drawId, bursts: 0 }
    radar.us = hit.us
    if (hit.first) radar.bursts++
    radars.set(hit.drawId, radar)
  }
  return [...radars.values()].filter(radar => radar.bursts > 1).sort((a, b) => b.us - a.us)
}

// Changes when a radar is found or moves (0.001° is about 100 m), not each time the list is read.
export function placesKey(radars) {
  return (radars ?? []).filter(row => row.confirmed && row.place)
    .map(({ id, place }) => `${id} ${place.lat?.toFixed(3)} ${place.lon?.toFixed(3)}`).sort().join()
}

// Changes also when radars are found to be one or two, which counts for the floor, or the receiver moves.
export function floorKey(radars, receiver) {
  const located = (radars ?? []).filter(row => row.confirmed && row.place?.lat != null && !row.ghost_of)
  return [placesKey(radars), ...new Set(oneEach(located, row => row.place).values()), receiver].join()
}

// The altitudes to choose from for beams drawn as far as a radar has a clear line of sight.
export const SIGHT_ALTITUDES_FT = [1000, 3000, 5000, 10000, 20000, 35000]
const SIGHT_STEP_FT = 500 // as the server keeps them

// The altitude to ask the distances for: the selected aircraft's own, else the one chosen.
// Null draws the beams as heard.
export function sightAltitude(chosenFt, aircraftFt) {
  if (chosenFt == null) return null
  return Number.isFinite(aircraftFt) ? Math.max(SIGHT_STEP_FT, Math.floor(aircraftFt / SIGHT_STEP_FT) * SIGHT_STEP_FT) : chosenFt
}

// The hits to light up. radarId: only this radar's; limitFt: only aircraft known to be at or below
// this. Null leaves either out. aircraft: those on the map, by capital ICAO address.
export function litHits(hits, aircraft, { radarId = null, limitFt = null }) {
  return hits.filter(({ icao, drawId }) => (radarId == null || drawId === radarId)
    && (limitFt == null || (aircraft.get(icao)?.altitude ?? Infinity) <= limitFt))
}

const inDirection = (distances, deg) => distances[((Math.round(deg) % 360) + 360) % 360]

// How far to draw a beam towards a bearing: to the end of its clear line of sight where that is
// known (distances: nautical miles by whole degree), else to where the radar was heard to reach.
export function beamLength(distances, heardNm) {
  return distances ? deg => Math.min(LONGEST_NM, inDirection(distances, deg)) : () => heardNm
}

// The radars with a clear line to an aircraft, by drawId, at the altitude the ranges are for.
export function inSight(sites, ranges, { lat, lon }) {
  return sites.filter(site => site.drawId === site.id && ranges?.[site.id]
    && haversineNm(site.lat, site.lon, lat, lon) <= inDirection(ranges[site.id], bearingDeg(site.lat, site.lon, lat, lon)))
    .map(site => site.id)
}

// The edge of all a radar has in sight, as [lat, lon].
export function sightOutline(site, distances) {
  return distances.map((nm, deg) => {
    const { lat, lon } = destinationPoint(site.lat, site.lon, deg, nm)
    return [lat, lon]
  })
}

// A beam's outline from its radar out and back, as [lat, lon]. lengthNm: how far it goes towards a
// bearing. Its sides are great circles, which bend on the map.
export function beamOutline(site, timeUs, lengthNm, steps = 5) {
  const bearing = beamBearingDeg(site.beam, timeUs)
  if (bearing == null) return null
  const at = (deg, part = 1) => {
    const { lat, lon } = destinationPoint(site.lat, site.lon, deg, lengthNm(deg) * part)
    return [lat, lon]
  }
  const first = bearing - BEAM_HALF_DEG
  const last = bearing + BEAM_HALF_DEG
  const side = deg => Array.from({ length: steps }, (_, i) => at(deg, (i + 1) / steps))
  const end = Array.from({ length: 2 * BEAM_HALF_DEG - 1 }, (_, i) => at(first + i + 1))
  return [[site.lat, site.lon], ...side(first), ...end, ...side(last).reverse()]
}

// The contacts by address of the server ({icao: radar numbers}) as {icao: Set of drawIds}. It knows a
// radar on two codes by either number.
export function contactsByAddress(contacts, sites) {
  const drawIds = new Map(sites.map(site => [site.id, site.drawId]))
  return new Map(Object.entries(contacts ?? {})
    .map(([icao, radars]) => [icao, new Set(radars.map(id => drawIds.get(id)).filter(id => id != null))]))
}

// How one radar stands with each aircraft, for the marks on the map: 'calls', it answers the radar's
// general calls; 'address', the radar asks it by address; 'none', in clear sight without a sign of either.
export function radarContacts({ drawId, hits, byAddress, inSight, aircraft, limitFt = null, nowUs }) {
  const found = new Map((inSight ?? []).map(icao => [icao, 'none']))
  for (const [icao, radars] of byAddress) if (radars.has(drawId)) found.set(icao, 'address')
  const own = hits.filter(hit => hit.drawId === drawId)
  for (const icao of new Set(own.map(hit => hit.icao))) if (answeredBy(own, icao, nowUs).length) found.set(icao, 'calls')
  return [...found].map(([icao, kind]) => ({ icao, kind }))
    .filter(({ icao }) => aircraft.has(icao) && (limitFt == null || (aircraft.get(icao).altitude ?? Infinity) <= limitFt))
}

// The radars in contact with one aircraft. answers: as answeredBy gives them.
export function aircraftContacts(icao, answers, byAddress) {
  const calls = answers.map(({ drawId, us }) => ({ drawId, us, kind: 'calls' }))
  const answered = new Set(calls.map(({ drawId }) => drawId))
  const asked = [...(byAddress.get(icao?.toUpperCase()) ?? [])].filter(drawId => !answered.has(drawId))
  return [...calls, ...asked.map(drawId => ({ drawId, us: null, kind: 'address' }))]
}
