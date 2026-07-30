import { describe, it } from 'node:test'
import assert from 'node:assert'
import fs from 'node:fs'
import path from 'node:path'
import { fileURLToPath } from 'node:url'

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
    const liveStreamSource = sourceBetween('function useRadarLiveStream()', 'function smoothAxisMax')
    const iidTableSource = sourceBetween('function IIDTable(', 'function LocalisationControlPanel')
    const alignmentSource = sourceBetween('function RotationAlignmentPanel(', 'function bearing(')
    const alignmentCompatibilityStart = alignmentSource.indexOf('const legacyCompatibilityPeriodS')
    assert.notStrictEqual(alignmentCompatibilityStart, -1)
    const operationalAlignmentSource = alignmentSource.slice(0, alignmentCompatibilityStart)
    const receiverSource = sourceBetween('function ReceiverCentredRadarField(', 'function FMDataFunnel')
    const fmSource = sourceBetween('function FMStatusPanel(', 'function AirportHypothesisTable')
    const operationalSources = [
      liveStreamSource,
      iidTableSource,
      operationalAlignmentSource,
      receiverSource,
      fmSource,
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
    const alignmentSource = sourceBetween('function RotationAlignmentPanel(', 'function bearing(')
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
    const receiverSource = sourceBetween('function ReceiverCentredRadarField(', 'function FMDataFunnel')
    const timingPanelsSource = sourceBetween('function RadarTimingPanels(', 'const MemoRadarTimingPanels')
    const selectedWorkspaceSource = sourceBetween('function SelectedIidWorkspace(', 'const MemoSelectedIidWorkspace')

    assert.match(receiverSource, /live timing classification unavailable/)
    assert.match(receiverSource, /Canonical period\/phase unavailable/)
    assert.match(receiverSource, /hasAuthoritativeSync[\s\S]*\? \(\(\) => \{[\s\S]*: null/)
    assert.match(receiverSource, /isFiniteValue\(syncState\?\.phase_epoch_us\)/)
    assert.match(receiverSource, /isFiniteValue\(syncState\?\.phase_offset_deg\)/)
    assert.match(receiverSource, /predictBearingFromSyncModel\(syncState/)
    assert.doesNotMatch(receiverSource, /beamAnchor/)
    assert.doesNotMatch(receiverSource, /latestFrame/)
    assert.doesNotMatch(receiverSource, /frame anchor/)
    assert.doesNotMatch(receiverSource, /Reset Sync/)
    assert.doesNotMatch(timingPanelsSource, /frameData/)
    assert.doesNotMatch(timingPanelsSource, /refInfo/)
    assert.doesNotMatch(selectedWorkspaceSource, /sharedReferenceAircraft/)
    assert.doesNotMatch(radarPageSource, /function beamResidualAtTimestampDeg/)
  })
})
