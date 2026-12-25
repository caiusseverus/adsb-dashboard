import { describe, it } from 'node:test'
import assert from 'node:assert'
import { bearingDeg, destinationPoint, haversineNm } from './geo.js'

describe('RadarPage geometry', () => {
  it('uses radar-centred geometry for timing while plotting the receiver-centred track', async () => {
    const receiver = [51.566, 0.222]
    const radar = [50.528, -2.477]
    const aircraft = [50.595, 1.104]
    const rxBearing = bearingDeg(...receiver, ...aircraft)
    const rxRange = haversineNm(...receiver, ...aircraft)
    const position = destinationPoint(...receiver, rxBearing, rxRange)
    const radarBearing = bearingDeg(...radar, position.lat, position.lon)
    const radarRange = haversineNm(...radar, position.lat, position.lon)
    assert.ok(Math.abs(radarBearing - bearingDeg(...radar, ...aircraft)) < 1e-9)
    assert.ok(Math.abs(radarRange - haversineNm(...radar, ...aircraft)) < 1e-9)
    assert.ok(Math.abs(rxBearing - radarBearing) > 6)
    assert.ok(Math.abs(rxRange - radarRange) > 10)

    const { assessReply } = await import('./verification.js')
    const site = { lat: radar[0], lon: radar[1], beam: { usable: true, offsetDeg: radarBearing, periodUs: 4e6, epochUs: 0 } }
    const reply = assessReply({ arrival_us: 0, bearing_deg: rxBearing, range_nm: rxRange }, [site], { lat: receiver[0], lon: receiver[1] })
    assert.equal(reply.status, 'unique')
    assert.ok(Math.abs(reply.match.error) < 1e-9)
  })
})
