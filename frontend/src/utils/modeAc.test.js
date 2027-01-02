import test from 'node:test'
import assert from 'node:assert/strict'
import { closestModeS, modeAcPinRequest, modeAcSite } from './modeAc.js'

test('A/C pin controls the marker and stays separate from the fitted position and Mode S pin routes', () => {
  const site = modeAcSite({ id: 'ac-1', lat: 50, lon: 1, pin_lat: 51, pin_lon: 0, pin_note: 'Tower' })
  assert.equal(site.lat, 50)
  assert.deepEqual(site.place, { lat: 51, lon: 0, note: 'Tower' })
  const request = modeAcPinRequest(site, site.pin)
  assert.equal(request.path, '/api/radar/mode-ac/ac-1/pin')
  assert.equal(request.options.method, 'PUT')
  assert.deepEqual(JSON.parse(request.options.body), site.pin)
  assert.equal(modeAcPinRequest(site, null).options.method, 'DELETE')
})

test('Co-located Mode S sites with different periods remain separate', () => {
  const site = modeAcSite({ id: 'ac-1', lat: 51, lon: 0, period_s: 4.62 })
  const radar = { confirmed: true, lat: 52, lon: 0, pin: { lat: 51.001, lon: 0 }, period_s: 6 }
  const match = closestModeS(site, [{ lat: 51, lon: 0 }, radar, { confirmed: true, lat: 51.01, lon: 0 }])
  assert.equal(match.radar, radar)
  assert.ok(match.km < 0.12)
  assert.equal(site.period_s, 4.62)
  assert.equal(radar.period_s, 6)
  assert.equal(closestModeS(site, []), null)
})
