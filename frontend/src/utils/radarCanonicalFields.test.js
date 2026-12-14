import { describe, it } from 'node:test'
import assert from 'node:assert'
import fs from 'node:fs'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { bearingDeg, destinationPoint, haversineNm } from './geo.js'

const thisDirectory = path.dirname(fileURLToPath(import.meta.url))
const radarPagePath = path.resolve(thisDirectory, '../pages/RadarPage.jsx')
const radarPageSource = fs.readFileSync(radarPagePath, 'utf8')

function sourceBetween(startMarker, endMarker) {
  const start = radarPageSource.indexOf(startMarker)
  const end = radarPageSource.indexOf(endMarker, start + startMarker.length)
  assert.notStrictEqual(start, -1, `missing source marker: ${startMarker}`)
  assert.notStrictEqual(end, -1, `missing source marker: ${endMarker}`)
  return radarPageSource.slice(start, end)
}

describe('RadarPage canonical period field enforcement', () => {
  it('does not read unprefixed legacy period fields in operational UI sections', () => {
    const liveStreamSource = sourceBetween('function useRadarLiveStream()', 'function useRadarStatus')
    const alignmentSource = sourceBetween('function RotationAlignmentPanel(', 'const MemoCodesPanel')
    const alignmentCompatibilityStart = alignmentSource.indexOf('const legacyCompatibilityPeriodS')
    assert.notStrictEqual(alignmentCompatibilityStart, -1)
    const operationalAlignmentSource = alignmentSource.slice(0, alignmentCompatibilityStart)
    const receiverSource = fs.readFileSync(path.resolve(thisDirectory, '../components/PositionVerification.jsx'), 'utf8')
    const operationalSources = [
      liveStreamSource,
      operationalAlignmentSource,
      receiverSource,
    ]
    const forbiddenReads = [
      /\bentry\.period_s\b/,
      /\brow\.period_s\b/,
      /\b(?:syncState|latestFrame|selectedRow|rotation)\??\.period_s\b/,
      /\bperiod_base_s\b/,
      /\boperational_period_refinement_status\b/,
    ]
    for (const source of operationalSources) {
      for (const forbiddenRead of forbiddenReads) {
        assert.doesNotMatch(source, forbiddenRead)
      }
    }
  })

  it('keeps legacy period access isolated to the named compatibility view', () => {
    const alignmentSource = sourceBetween('function RotationAlignmentPanel(', 'const MemoCodesPanel')
    const compatibilityStart = alignmentSource.indexOf('const legacyCompatibilityPeriodS')
    const compatibilitySource = alignmentSource.slice(compatibilityStart)
    assert.match(compatibilitySource, /rotation\?\.period_s/)
    assert.match(compatibilitySource, /legacyCompatibilityPeriodS/)
  })

  it('uses the canonical operational period fields', () => {
    for (const field of [
      'base_period_s',
      'period_delta_s',
      'effective_period_s',
      'period_authority',
      'period_refinement_status',
      'sync_authority',
    ]) {
      assert.match(radarPageSource, new RegExp(`\\b${field}\\b`))
    }
  })

  it('fails closed when canonical live timing authority is unavailable', () => {
    const receiverSource = fs.readFileSync(path.resolve(thisDirectory, '../components/PositionVerification.jsx'), 'utf8')
    const timingPanelsSource = sourceBetween('function RadarTimingPanels(', 'const MemoRadarTimingPanels')
    const selectedWorkspaceSource = sourceBetween('function SelectedIidWorkspace(', 'const MemoSelectedIidWorkspace')

    assert.match(receiverSource, /assessReply\(event, revision\?\.radars, revision\?\.receiver, tolerance\)/)
    assert.match(receiverSource, /modelsAvailable \? radars : NO_MODELS/)
    assert.doesNotMatch(receiverSource, /beamAnchor/)
    assert.doesNotMatch(receiverSource, /latestFrame/)
    assert.doesNotMatch(receiverSource, /frame anchor/)
    assert.doesNotMatch(receiverSource, /Reset Sync/)
    assert.doesNotMatch(timingPanelsSource, /frameData/)
    assert.doesNotMatch(timingPanelsSource, /refInfo/)
    assert.doesNotMatch(selectedWorkspaceSource, /sharedReferenceAircraft/)
    assert.doesNotMatch(radarPageSource, /function beamResidualAtTimestampDeg/)
  })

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
