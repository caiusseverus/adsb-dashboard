import { beamBearingDeg, codeRadars } from './radarList.js'
import { assessReply } from './verification.js'
import { destinationPoint, haversineNm } from './geo.js'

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

// Radars with a beam to draw. One radar heard on two codes is listed on both, so that replies on
// either can be matched; drawId is the entry that is drawn for the two.
export function beamSites(radars) {
  const byId = new Map((radars ?? []).map(radar => [radar.id, radar]))
  const sites = [...new Set((radars ?? []).map(radar => radar.iid))]
    .flatMap(iid => codeRadars(radars, iid).filter(site => site.beam?.usable).map(site => ({
      ...site, iid, colour: siteColour(site.id), name: byId.get(site.id).pin?.note || `Radar ${site.label}`,
    })))
    .sort((a, b) => a.id - b.id)
  return sites.map(site => {
    const others = byId.get(site.id).also_on ?? []
    const twin = sites.find(other => other.id === site.id
      || (others.includes(other.iid) && haversineNm(other.lat, other.lon, site.lat, site.lon) < SAME_PLACE_NM))
    return { ...site, drawId: twin.id }
  })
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
// first: the start of a burst, which is what flashes.
export function addHits(hits, events, codes, receiver, nowUs) {
  const next = hits.filter(hit => nowUs - hit.us <= ANSWERED_US)
  const last = new Map(next.map(hit => [`${hit.icao} ${hit.drawId}`, hit.us]))
  for (const event of events) {
    if (!event.icao || nowUs - event.arrival_us > ANSWERED_US) continue
    const match = matchReply(event, codes, receiver)
    if (!match) continue
    const { drawId } = match.site
    const key = `${event.icao} ${drawId}`
    next.push({ icao: event.icao, drawId, us: event.arrival_us, distanceNm: match.distanceNm,
      first: !(event.arrival_us - last.get(key) < BURST_GAP_US) })
    last.set(key, event.arrival_us)
  }
  return next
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

// A beam's outline from its radar out to rangeNm and back, as [lat, lon]. Its sides are great
// circles, which bend on the map.
export function beamOutline(site, timeUs, rangeNm, steps = 5) {
  const bearing = beamBearingDeg(site.beam, timeUs)
  if (bearing == null) return null
  const side = deg => Array.from({ length: steps }, (_, i) => {
    const { lat, lon } = destinationPoint(site.lat, site.lon, deg, rangeNm * (i + 1) / steps)
    return [lat, lon]
  })
  return [[site.lat, site.lon], ...side(bearing - BEAM_HALF_DEG), ...side(bearing + BEAM_HALF_DEG).reverse()]
}
