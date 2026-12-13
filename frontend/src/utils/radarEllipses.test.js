import assert from 'node:assert/strict'
import test from 'node:test'
import { describeRadarEllipse, latLonToOffset, offsetToLatLon, radarEllipse, radarsKml } from './radarEllipses.js'

// 20 fits spread over an ellipse 2 km by 0.6 km, long north-south, round the fitted place.
function offsets(along = 2, across = 0.6) {
  return Array.from({ length: 20 }, (_, i) => {
    const r = Math.sqrt((i + 0.5) / 20)
    const phi = i * 2.399963
    return [across * r * Math.sin(phi), along * r * Math.cos(phi)]
  })
}

const radar = (extra = {}) => ({
  iid: 60, number: 2, confirmed: true, lat: 55.37, lon: -3.74, period_s: 5.7631, fit_offsets_km: offsets(), pin: null, ...extra,
})

test('km offsets and latitude/longitude convert both ways', () => {
  const place = offsetToLatLon(55.37, -3.74, 3, -4)
  const back = latLonToOffset(55.37, -3.74, place.lat, place.lon)
  assert.ok(Math.abs(back.east_km - 3) < 1e-9 && Math.abs(back.north_km + 4) < 1e-9)
  assert.ok(Math.abs(offsetToLatLon(55.37, -3.74, 0, 111.2).lat - 56.37) < 1e-9)
})

test("a radar's ellipse sits round its fitted place, long north-south", () => {
  const shape = radarEllipse(radar())
  assert.ok(shape)
  const north = Math.max(...shape.outline.map(p => p.lat)) - 55.37
  const east = Math.max(...shape.outline.map(p => p.lon)) + 3.74
  assert.ok(north * 111.2 > 1.5 && north * 111.2 < 3, `reaches ${north * 111.2} km north`)
  assert.ok(east * 111.32 * Math.cos(55.37 * Math.PI / 180) < 1, 'and under 1 km east')
  assert.equal(shape.fits.length, 20)
  assert.equal(shape.pinInside, null)
  assert.equal(radarEllipse(radar({ fit_offsets_km: offsets().slice(0, 5) })), null)
  assert.equal(radarEllipse(radar({ fit_offsets_km: undefined })), null)
})

test('the pin is tested against the ellipse', () => {
  const near = offsetToLatLon(55.37, -3.74, 0, 0.5)
  const far = offsetToLatLon(55.37, -3.74, 3, 0)
  assert.equal(radarEllipse(radar({ pin: { ...near, note: 'Lowther Hill' } })).pinInside, true)
  const outside = radar({ pin: { ...far, note: 'Lowther Hill' } })
  const shape = radarEllipse(outside)
  assert.equal(shape.pinInside, false)
  assert.match(describeRadarEllipse(outside, shape), /^Radar 60-2 · Lowther Hill\n9 in 10 within .* · pin outside$/)
})

test('the KML holds every confirmed radar, pins outside their spread first', () => {
  const far = offsetToLatLon(55.37, -3.74, 3, 0)
  const kml = radarsKml([
    radar({ number: 1, pin: { lat: 55.37, lon: -3.74, note: 'Inside & fine' } }),
    radar({ number: 2, pin: { ...far, note: 'Off <to> the side' } }),
    radar({ number: 3, fit_offsets_km: offsets().slice(0, 3) }),
    radar({ number: 4, confirmed: false }),
  ], '2026-12-13T18:00:00Z')
  assert.match(kml, /^<\?xml version="1.0" encoding="UTF-8"\?>\n<kml xmlns="http:\/\/www.opengis.net\/kml\/2.2">/)
  const folders = [...kml.matchAll(/<Folder><name>([^<]*)<\/name><open>/g)].map(m => m[1])
  assert.deepEqual(folders, ['Pin outside the fit spread', 'Radars', 'Too few fits for a spread'])
  assert.ok(kml.indexOf('60-2 · Off &lt;to&gt; the side') < kml.indexOf('60-1 · Inside &amp; fine'))
  assert.ok(!kml.includes('60-4'), 'tentative radars are left out')
  assert.equal((kml.match(/<Polygon>/g) ?? []).length, 2)
  assert.equal((kml.match(/<styleUrl>#spreadOutside</g) ?? []).length, 1)
  const ring = kml.match(/<LinearRing><coordinates>([^<]*)</)[1].split(' ')
  assert.equal(ring[0], ring[ring.length - 1], 'the ring is closed')
  assert.match(ring[0], /^-3\.7\d+,55\.3\d+,0$/, 'longitude first')
  assert.ok(!kml.includes('confidence region') || kml.includes('not a confidence region'))
})
