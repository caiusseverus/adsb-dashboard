// Each radar's fit ellipse on the map and in a KML file for Google Earth.
// The ellipse is the detail panel's (fitEllipse), from the radar list's
// fit_offsets_km: each recent fit in km east and north of the fitted place.
import { describeEllipse, fitEllipse } from './radarDetail.js'
import { radarLabel } from './radarList.js'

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

// A radar's ellipse in latitude and longitude, or null without enough fits.
// pinInside is null when it has no pin.
export function radarEllipse(radar, count = 72) {
  const fits = (radar.fit_offsets_km ?? []).map(([east, north]) => ({ east_km: east, north_km: north }))
  const ellipse = fitEllipse(fits)
  if (!ellipse || radar.lat == null || radar.lon == null) return null
  const toLatLon = ({ east_km: east, north_km: north }) => offsetToLatLon(radar.lat, radar.lon, east, north)
  const pin = radar.pin ? latLonToOffset(radar.lat, radar.lon, radar.pin.lat, radar.pin.lon) : null
  return {
    ellipse,
    outline: ellipse.points(count).map(toLatLon),
    fits: fits.map(toLatLon),
    pinInside: pin ? ellipse.contains(pin.east_km, pin.north_km) : null,
  }
}

export function describeRadarEllipse(radar, shape) {
  const name = radar.pin?.note ? ` · ${radar.pin.note}` : ''
  const pin = shape.pinInside === true ? ' · pin inside' : shape.pinInside === false ? ' · pin outside' : ''
  return `Radar ${radarLabel(radar)}${name}\n${describeEllipse(shape.ellipse)}${pin}`
}

function xml(text) {
  return String(text).replace(/[<>&'"]/g, c => ({ '<': '&lt;', '>': '&gt;', '&': '&amp;', "'": '&apos;', '"': '&quot;' })[c])
}

const coord = ({ lat, lon }) => `${lon.toFixed(6)},${lat.toFixed(6)},0`

function point(name, style, place, description = '') {
  return `<Placemark><name>${xml(name)}</name>${description ? `<description>${xml(description)}</description>` : ''}`
    + `<styleUrl>#${style}</styleUrl><Point><coordinates>${coord(place)}</coordinates></Point></Placemark>`
}

function radarFolder(radar, shape, generated) {
  const label = radarLabel(radar)
  const title = radar.pin?.note ? `${label} · ${radar.pin.note}` : label
  const parts = []
  if (shape) {
    parts.push(
      `<Placemark><name>${xml(`${label} fit spread`)}</name><description>${xml(`${describeEllipse(shape.ellipse)}. Where 9 in 10 of the recent fits land, not a confidence region.`)}</description>`
      + `<styleUrl>#${shape.pinInside === false ? 'spreadOutside' : 'spread'}</styleUrl>`
      + `<Polygon><outerBoundaryIs><LinearRing><coordinates>${shape.outline.map(coord).join(' ')}</coordinates></LinearRing></outerBoundaryIs></Polygon></Placemark>`,
    )
  }
  parts.push(point(`${label} fitted place`, 'place', { lat: radar.lat, lon: radar.lon }, `Median of the recent fits, ${radar.period_s?.toFixed(4) ?? '?'} s`))
  if (radar.pin) parts.push(point(`${label} pin`, 'pin', radar.pin, radar.pin.note ?? ''))
  if (shape) {
    parts.push(`<Folder><name>Fits</name><visibility>0</visibility>${shape.fits.map((fit, i) => point('', 'fit', fit, `${label} fit ${i + 1} of ${shape.fits.length}`)).join('')}</Folder>`)
  }
  return `<Folder><name>${xml(title)}</name><description>${xml(`Exported ${generated}`)}</description>${parts.join('')}</Folder>`
}

// One KML file with every confirmed radar: ellipse, fitted place, pin and fits.
// Radars whose pin falls outside their ellipse come first.
export function radarsKml(radars, generated = new Date().toISOString()) {
  const rows = radars
    .filter(radar => radar.confirmed && radar.lat != null && radar.lon != null)
    .map(radar => ({ radar, shape: radarEllipse(radar) }))
  const group = (name, members, open = false) => (members.length
    ? `<Folder><name>${xml(name)}</name><open>${open ? 1 : 0}</open>${members.map(({ radar, shape }) => radarFolder(radar, shape, generated)).join('')}</Folder>`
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
    + group('Pin outside the fit spread', rows.filter(row => row.shape?.pinInside === false), true)
    + group('Radars', rows.filter(row => row.shape && row.shape.pinInside !== false))
    + group('Too few fits for a spread', rows.filter(row => !row.shape))
    + '</Document></kml>\n'
}
