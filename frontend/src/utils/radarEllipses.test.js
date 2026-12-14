import assert from 'node:assert/strict'
import test from 'node:test'
import { latLonToOffset, offsetToLatLon, radarSpread, radarsKml, shiftEllipse, spreadTooltipLines, textTooltip } from './radarEllipses.js'

// 20 fits spread over an ellipse 2 km by 0.6 km, long north-south, round the fitted place.
function offsets(count = 20, along = 2, across = 0.6) {
  return Array.from({ length: count }, (_, i) => {
    const r = Math.sqrt((i + 0.5) / count)
    const phi = i * 2.399963
    return [across * r * Math.sin(phi), along * r * Math.cos(phi)]
  })
}

const radar = (extra = {}) => ({
  iid: 60, number: 2, confirmed: true, lat: 55.37, lon: -3.74, period_s: 5.7631, fit_offsets_km: offsets(), pin: null, ...extra,
})

// Just enough of a DOM to see what a tooltip node holds.
const fakeDocument = {
  createElement: tag => ({ tag, children: [], appendChild(child) { this.children.push(child) } }),
  createTextNode: text => ({ text }),
}

test('km offsets and latitude/longitude convert both ways', () => {
  const place = offsetToLatLon(55.37, -3.74, 3, -4)
  const back = latLonToOffset(55.37, -3.74, place.lat, place.lon)
  assert.ok(Math.abs(back.east_km - 3) < 1e-9 && Math.abs(back.north_km + 4) < 1e-9)
  assert.ok(Math.abs(offsetToLatLon(55.37, -3.74, 0, 111.2).lat - 56.37) < 1e-9)
})

test("a radar's spread sits round its fitted place, long north-south", () => {
  const spread = radarSpread(radar())
  assert.ok(spread.ellipse)
  const north = Math.max(...spread.outline.map(p => p.lat)) - 55.37
  const east = Math.max(...spread.outline.map(p => p.lon)) + 3.74
  assert.ok(north * 111.2 > 1.5 && north * 111.2 < 3, `reaches ${north * 111.2} km north`)
  assert.ok(east * 111.32 * Math.cos(55.37 * Math.PI / 180) < 1, 'and under 1 km east')
  assert.equal(spread.fits.length, 20)
  assert.equal(spread.pin, null)
  assert.equal(radarSpread(radar({ fit_offsets_km: offsets(9) })).ellipse, null)
  assert.match(radarSpread(radar({ fit_offsets_km: offsets(9) })).noSpread, /needs 10/)
  assert.equal(radarSpread(radar({ fit_offsets_km: undefined })).fits.length, 0)
})

test('the pin is tested against the spread', () => {
  const near = offsetToLatLon(55.37, -3.74, 0, 0.5)
  const far = offsetToLatLon(55.37, -3.74, 3, 0)
  assert.equal(radarSpread(radar({ pin: { ...near, note: 'Lowther Hill' } })).pin.inside, true)
  const outside = radarSpread(radar({ pin: { ...far, note: 'Lowther Hill' } }))
  assert.equal(outside.pin.inside, false)
  assert.ok(outside.pin.distance > 1)
})

test('the detail panel draws the same ellipse as the map, moved to its own frame', () => {
  const pin = offsetToLatLon(55.37, -3.74, 0.4, -0.3)
  const spread = radarSpread(radar({ pin }))
  // The panel plots around the pin: the fitted place sits at minus the pin's offset.
  const shifted = shiftEllipse(spread.ellipse, -spread.pinOffset.east_km, -spread.pinOffset.north_km)
  assert.equal(shifted.contains(0, 0), spread.pin.inside)
  assert.ok(Math.abs(shifted.distance(0, 0) - spread.pin.distance) < 1e-12)
  assert.equal(shifted.a_km, spread.ellipse.a_km)
  const [p, q] = [spread.ellipse.points(8)[3], shifted.points(8)[3]]
  assert.ok(Math.abs(q.east_km - p.east_km + spread.pinOffset.east_km) < 1e-12)
})

test('a pin note in the map tooltip is text, never markup', () => {
  const note = '<img src=x onerror="alert(1)"> & <b>Lowther</b>'
  const r = radar({ pin: { ...offsetToLatLon(55.37, -3.74, 3, 0), note } })
  const lines = spreadTooltipLines(r, radarSpread(r))
  assert.equal(lines[0], `Radar SI-44/2 · ${note}`)
  assert.match(lines[1], /^\d+ of 20 fits within/)
  assert.match(lines[2], /^pin outside/)
  const node = textTooltip(lines, fakeDocument)
  assert.equal(node.tag, 'div')
  assert.deepEqual(node.children.map(child => child.tag ?? 'text'), ['text', 'br', 'text', 'br', 'text'])
  assert.equal(node.children[0].text, `Radar SI-44/2 · ${note}`, 'the note goes in as a text node, unchanged')
})

test('the KML holds every confirmed radar, pins furthest outside their spread first', () => {
  const kml = radarsKml([
    radar({ number: 1, pin: { lat: 55.37, lon: -3.74, note: 'Inside & fine' } }),
    radar({ number: 2, pin: { ...offsetToLatLon(55.37, -3.74, 3, 0), note: 'Off <to> the side' } }),
    radar({ number: 5, pin: { ...offsetToLatLon(55.37, -3.74, 8, 0), note: 'Far off' } }),
    radar({ number: 3, fit_offsets_km: offsets(7) }),
    radar({ number: 4, confirmed: false }),
  ], '2026-12-13T18:00:00Z')
  assert.match(kml, /^<\?xml version="1.0" encoding="UTF-8"\?>\n<kml xmlns="http:\/\/www.opengis.net\/kml\/2.2">/)
  const folders = [...kml.matchAll(/<Folder><name>([^<]*)<\/name><open>/g)].map(m => m[1])
  assert.deepEqual(folders, ['Pin outside the fit spread', 'Radars', 'No spread ellipse'])
  assert.ok(kml.indexOf('SI-44/5 · Far off') < kml.indexOf('SI-44/2 · Off &lt;to&gt; the side'), 'furthest out first')
  assert.ok(kml.indexOf('SI-44/2 · Off &lt;to&gt; the side') < kml.indexOf('SI-44/1 · Inside &amp; fine'))
  assert.ok(!kml.includes('SI-44/4'), 'tentative radars are left out')
  assert.equal((kml.match(/<Polygon>/g) ?? []).length, 3)
  assert.equal((kml.match(/<styleUrl>#spreadOutside</g) ?? []).length, 2)
  const ring = kml.match(/<LinearRing><coordinates>([^<]*)</)[1].split(' ')
  assert.equal(ring[0], ring[ring.length - 1], 'the ring is closed')
  assert.match(ring[0], /^-3\.7\d+,55\.3\d+,0$/, 'longitude first')
  assert.match(kml, /pin outside: [\d.]+ × the ellipse&apos;s reach/)
})

test('the KML keeps the fits of a radar with no spread ellipse', () => {
  const thin = Array.from({ length: 12 }, (_, i) => [i * 0.2, i * 0.4]) // a line: no width
  const kml = radarsKml([radar({ number: 3, fit_offsets_km: offsets(7) }), radar({ number: 6, fit_offsets_km: thin })], '2026-12-13T18:00:00Z')
  assert.equal((kml.match(/<Polygon>/g) ?? []).length, 0)
  assert.equal((kml.match(/fit \d+ of 7/g) ?? []).length, 7, 'all seven fits of the radar with too few')
  assert.equal((kml.match(/fit \d+ of 12/g) ?? []).length, 12, 'all twelve of the one in a line')
  assert.match(kml, /7 recent fits; a spread ellipse needs 10/)
  assert.match(kml, /lie along a line about/)
})
