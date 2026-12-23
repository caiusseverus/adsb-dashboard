// Each radar's fit spread for the map, the detail panel and a KML file for
// Google Earth. All three take it from radarSpread, on the same fits: the
// backend's fit_offsets_km, each recent fit in km east and north of the fitted
// place (sent the same way in the radar list and in one radar's detail).
import { describeEllipse, describeNoSpread, describePinAgainstEllipse, fitSpread } from './radarDetail.js'
import { describePlace, radarLabel } from './radarList.js'

// The backend's flat km grid (tracks.py _offset_km); fine over the tens of km an ellipse spans.
const KM_PER_DEG_LAT = 111.2
const KM_PER_DEG_LON = 111.32

export function offsetToLatLon(lat0, lon0, east, north) {
  return {
    lat: lat0 + north / KM_PER_DEG_LAT,
    lon: lon0 + east / (KM_PER_DEG_LON * Math.cos(lat0 * Math.PI / 180)),
  }
}

export function latLonToOffset(lat0, lon0, lat, lon) {
  return {
    east_km: (lon - lon0) * KM_PER_DEG_LON * Math.cos(lat0 * Math.PI / 180),
    north_km: (lat - lat0) * KM_PER_DEG_LAT,
  }
}

// A radar's fit spread: its fits (lat/lon), the ellipse and its outline (lat/lon)
// when the fits give one, else the reason they don't, and the pin against it.
// Offsets stay relative to the fitted place (radar.lat, radar.lon).
export function radarSpread(radar, count = 72) {
  if (radar.lat == null || radar.lon == null) return null
  const offsets = (radar.fit_offsets_km ?? []).map(([east, north]) => ({ east_km: east, north_km: north }))
  const toLatLon = ({ east_km: east, north_km: north }) => offsetToLatLon(radar.lat, radar.lon, east, north)
  const result = fitSpread(offsets)
  const ellipse = result.ellipse ?? null
  const pinOffset = radar.pin ? latLonToOffset(radar.lat, radar.lon, radar.pin.lat, radar.pin.lon) : null
  return {
    ellipse,
    noSpread: ellipse ? null : describeNoSpread(result),
    outline: ellipse ? ellipse.points(count).map(toLatLon) : null,
    fits: offsets.map(toLatLon),
    pinOffset,
    pin: ellipse && pinOffset ? describePinAgainstEllipse(ellipse, pinOffset.east_km, pinOffset.north_km) : null,
  }
}

// The ellipse moved by (east, north) km, for drawing it in another frame (the
// detail panel plots around the pin).
export function shiftEllipse(ellipse, east, north) {
  return {
    ...ellipse,
    centre: { east_km: ellipse.centre.east_km + east, north_km: ellipse.centre.north_km + north },
    contains: (e, n) => ellipse.contains(e - east, n - north),
    distance: (e, n) => ellipse.distance(e - east, n - north),
    along: (e, n) => ellipse.along(e - east, n - north),
    points: count => ellipse.points(count).map(p => ({ east_km: p.east_km + east, north_km: p.north_km + north })),
  }
}

// The map tooltip's lines, as plain text.
export function spreadTooltipLines(radar, spread, from = null) {
  const name = radar.pin?.note ? ` · ${radar.pin.note}` : ''
  const lines = [`Radar ${radarLabel(radar)}${name}`]
  if (from) lines.push(from.text)
  if (spread.ellipse) lines.push(describeEllipse(spread.ellipse))
  if (spread.pin) lines.push(spread.pin.text)
  return lines
}

// A tooltip node holding lines as text, never markup: a pin note is free text.
// (Leaflet sets a string tooltip as HTML.)
export function textTooltip(lines, doc = globalThis.document) {
  const node = doc.createElement('div')
  lines.forEach((line, i) => {
    if (i > 0) node.appendChild(doc.createElement('br'))
    node.appendChild(doc.createTextNode(line))
  })
  return node
}

function xml(text) {
  return String(text).replace(/[<>&'"]/g, c => ({ '<': '&lt;', '>': '&gt;', '&': '&amp;', "'": '&apos;', '"': '&quot;' })[c])
}

const coord = ({ lat, lon }) => `${lon.toFixed(6)},${lat.toFixed(6)},0`

function point(name, style, place, description = '') {
  return `<Placemark><name>${xml(name)}</name>${description ? `<description>${xml(description)}</description>` : ''}`
    + `<styleUrl>#${style}</styleUrl><Point><coordinates>${coord(place)}</coordinates></Point></Placemark>`
}

function radarFolder(radar, spread, generated) {
  const label = radarLabel(radar)
  const title = radar.pin?.note ? `${label} · ${radar.pin.note}` : label
  const parts = []
  if (spread.ellipse) {
    const about = `${describeEllipse(spread.ellipse)}. Where about 9 in 10 of the recent fits land, not a confidence region.`
    parts.push(
      `<Placemark><name>${xml(`${label} fit spread`)}</name><description>${xml(spread.pin ? `${about} ${spread.pin.text}.` : about)}</description>`
      + `<styleUrl>#${spread.pin && !spread.pin.inside ? 'spreadOutside' : 'spread'}</styleUrl>`
      + `<Polygon><outerBoundaryIs><LinearRing><coordinates>${spread.outline.map(coord).join(' ')}</coordinates></LinearRing></outerBoundaryIs></Polygon></Placemark>`,
    )
  }
  parts.push(point(`${label} fitted place`, 'place', { lat: radar.lat, lon: radar.lon },
    `Fitted place: ${describePlace(radar)}. Period ${radar.period_s?.toFixed(4) ?? '?'} s${spread.noSpread ? `. ${spread.noSpread}.` : ''}`))
  if (radar.pin) parts.push(point(`${label} pin`, 'pin', radar.pin, radar.pin.note ?? ''))
  if (spread.fits.length) {
    parts.push(`<Folder><name>Fits</name><visibility>0</visibility>${spread.fits.map((fit, i) => point('', 'fit', fit, `${label} fit ${i + 1} of ${spread.fits.length}`)).join('')}</Folder>`)
  }
  return `<Folder><name>${xml(title)}</name><description>${xml(`Exported ${generated}`)}</description>${parts.join('')}</Folder>`
}

// One KML file with every confirmed radar: its fitted place, pin and recent
// fits, and its fit spread where the fits give one. Radars whose pin falls
// outside their spread come first, furthest out first.
export function radarsKml(radars, generated = new Date().toISOString()) {
  const rows = radars
    .filter(radar => radar.confirmed && radar.lat != null && radar.lon != null)
    .map(radar => ({ radar, spread: radarSpread(radar) }))
  const outside = rows.filter(row => row.spread.pin && !row.spread.pin.inside).sort((a, b) => b.spread.pin.distance - a.spread.pin.distance)
  const group = (name, members, open = false) => (members.length
    ? `<Folder><name>${xml(name)}</name><open>${open ? 1 : 0}</open>${members.map(({ radar, spread }) => radarFolder(radar, spread, generated)).join('')}</Folder>`
    : '')
  const style = (id, body) => `<Style id="${id}">${body}</Style>`
  return '<?xml version="1.0" encoding="UTF-8"?>\n'
    + '<kml xmlns="http://www.opengis.net/kml/2.2"><Document>'
    + `<name>${xml(`Radars, fit spreads ${generated.slice(0, 16).replace('T', ' ')}`)}</name>`
    + style('spread', '<LineStyle><color>ffff8cbc</color><width>2</width></LineStyle><PolyStyle><color>1aff8cbc</color></PolyStyle>')
    + style('spreadOutside', '<LineStyle><color>ff2299d2</color><width>3</width></LineStyle><PolyStyle><color>1a2299d2</color></PolyStyle>')
    + style('place', '<IconStyle><color>ff3e88f0</color><scale>0.8</scale><Icon><href>http://maps.google.com/mapfiles/kml/shapes/placemark_circle.png</href></Icon></IconStyle>')
    + style('pin', '<IconStyle><color>ffffffff</color><Icon><href>http://maps.google.com/mapfiles/kml/pushpin/wht-pushpin.png</href></Icon></IconStyle>')
    + style('fit', '<IconStyle><color>ffff8cbc</color><scale>0.4</scale><Icon><href>http://maps.google.com/mapfiles/kml/shapes/shaded_dot.png</href></Icon></IconStyle><LabelStyle><scale>0</scale></LabelStyle>')
    + group('Pin outside the fit spread', outside, true)
    + group('Radars', rows.filter(row => row.spread.ellipse && !outside.includes(row)))
    + group('No spread ellipse', rows.filter(row => !row.spread.ellipse))
    + '</Document></kml>\n'
}
