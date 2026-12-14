// Radar-like features from OpenStreetMap, for the radar map's "Find towers"
// button. The map tiles are only pictures, so the features are asked of OSM's
// data through the public Overpass API, for the area in view.
//
// Radars are tagged several ways (taginfo, 2026-12-14): tower:type=radar (about
// 4,200), tower:construction=dome (2,200, the golf-ball symbol, also used for
// communication domes) and dish (4,900, mostly communication), military=radar
// (870), aeroway=radar (53), man_made=radar (39), building=radome (27),
// man_made=radome (5) and the radar=* key (about 180, e.g. NEXRAD). Many are
// only a plain man_made=tower, and some only say "radar" in their name, which
// in French or Spanish data is more often a speed camera.

export const OVERPASS_URL = 'https://overpass-api.de/api/interpreter'
export const MIN_ZOOM = 10 // a wider view asks for too much
export const MAX_FEATURES = 500

// Tower types that are never a radar.
const NOT_RADAR_TOWERS = new Set([
  'bell_tower', 'minaret', 'pagoda', 'cooling', 'diving', 'lighting', 'siren', 'lightning_protection',
  'transition', 'defensive', 'climbing', 'clock', 'water', 'campanile', 'church',
])

const NAMED = /radar|radome/i

export function overpassQuery({ south, west, north, east }) {
  const bbox = [south, west, north, east].map(value => value.toFixed(5)).join(',')
  const selectors = [
    '["tower:type"="radar"]',
    '["military"="radar"]',
    '["aeroway"="radar"]',
    '["man_made"~"^(radar|radome)$"]',
    '["building"="radome"]',
    '["radar"]',
    '["tower:construction"~"^(dome|dish)$"]',
    '["man_made"="tower"]',
    '["name"~"radar|radome",i]',
  ]
  return `[out:json][timeout:25][bbox:${bbox}];(${selectors.map(s => `nwr${s};`).join('')});out tags center ${MAX_FEATURES};`
}

// What a feature's tags say about it: 'radar' when a tag says radar or radome,
// 'tower' for a tower that could hold one, 'named' when only its name does.
// null for anything else, such as a speed camera named "Radar".
export function classifyTags(tags = {}) {
  const radarTag = (
    (tags['tower:type'] === 'radar' && 'tower:type=radar')
    || (tags.military === 'radar' && 'military=radar')
    || (tags.aeroway === 'radar' && 'aeroway=radar')
    || ((tags.man_made === 'radar' || tags.man_made === 'radome') && `man_made=${tags.man_made}`)
    || (tags.building === 'radome' && 'building=radome')
    || (tags.radar != null && `radar=${tags.radar}`)
    || (tags['tower:construction'] === 'dome' && 'tower:construction=dome')
  )
  if (radarTag) return { kind: 'radar', why: radarTag }
  const speedCamera = tags.highway === 'speed_camera' || tags.enforcement != null || tags.traffic_sign != null
    || tags.amenity === 'toilets' || tags.type === 'enforcement'
  if (speedCamera) return null
  const tower = tags.man_made === 'tower' || tags['tower:construction'] === 'dish'
  if (tower && !NOT_RADAR_TOWERS.has(tags['tower:type'])) {
    return { kind: 'tower', why: tags['tower:type'] ? `tower, ${tags['tower:type']}` : tags['tower:construction'] === 'dish' ? 'dish' : 'tower' }
  }
  if (NAMED.test(tags.name ?? '')) return { kind: 'named', why: 'name only' }
  return null
}

const SHOWN = ['operator', 'tower:type', 'tower:construction', 'military', 'aeroway', 'man_made', 'building', 'radar', 'height', 'description']

// Tooltip lines: name, what made it match, then the tags worth seeing.
export function describeTags(tags, why) {
  const lines = [tags.name ?? 'Unnamed', `Matched: ${why}`]
  for (const key of SHOWN) if (tags[key] != null) lines.push(`${key}=${tags[key]}`)
  return lines
}

// Features from an Overpass JSON answer, each once, radars first.
export function parseOverpass(answer) {
  const order = { radar: 0, tower: 1, named: 2 }
  const seen = new Set()
  const features = []
  for (const element of answer?.elements ?? []) {
    const key = `${element.type}/${element.id}`
    if (seen.has(key)) continue
    seen.add(key)
    const lat = element.lat ?? element.center?.lat
    const lon = element.lon ?? element.center?.lon
    const match = classifyTags(element.tags)
    if (lat == null || lon == null || !match) continue
    features.push({ id: key, lat, lon, kind: match.kind, why: match.why, lines: describeTags(element.tags ?? {}, match.why) })
  }
  return features.sort((a, b) => order[a.kind] - order[b.kind])
}

// How many of each kind were found.
export function countFeatures(features) {
  const counts = { radar: 0, tower: 0, named: 0 }
  for (const feature of features) counts[feature.kind] += 1
  return counts
}

// The line beside the button when there is nothing to list by kind, or a note
// that the answer was cut short; empty when the key says it all.
export function summariseFeatures(features, truncated) {
  if (features.length === 0) return 'No towers or radar tags in view'
  return truncated ? `First ${MAX_FEATURES} only; zoom in for all` : ''
}

// Each kind's mark, as SVG: outlined so it shows on imagery and on the dark map.
// The same shapes are drawn in the key beside the button.
const OUTLINE = '#0d131a'
export const OSM_MARKS = {
  radar: { label: 'radar-tagged', size: 14, svg: `<path d="M7 0.8 13.2 7 7 13.2 0.8 7Z" fill="#f0b429" stroke="${OUTLINE}" stroke-width="1.5"/>` },
  tower: { label: 'other towers', size: 14, svg: `<path d="M7 1 13.2 12.6H0.8Z" fill="#ffffff" stroke="${OUTLINE}" stroke-width="1.5"/>` },
  named: {
    label: 'named radar only', size: 16,
    svg: `<circle cx="8" cy="8" r="5.5" fill="none" stroke="${OUTLINE}" stroke-width="4.5"/><circle cx="8" cy="8" r="5.5" fill="none" stroke="#ff5fd2" stroke-width="2.5"/>`,
  },
}

export function markSvg(kind) {
  const { size, svg } = OSM_MARKS[kind]
  return `<svg xmlns="http://www.w3.org/2000/svg" width="${size}" height="${size}" viewBox="0 0 ${size} ${size}">${svg}</svg>`
}
