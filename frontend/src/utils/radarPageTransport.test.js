import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'

const radarPage = readFileSync(new URL('../pages/RadarPage.jsx', import.meta.url), 'utf8')
const timingHook = readFileSync(new URL('../hooks/useTimingEventStream.js', import.meta.url), 'utf8')

function sourceSlice(source, startMarker, endMarker) {
  const start = source.indexOf(startMarker)
  const end = source.indexOf(endMarker, start + startMarker.length)
  assert.notEqual(start, -1, `missing start marker: ${startMarker}`)
  assert.notEqual(end, -1, `missing end marker: ${endMarker}`)
  return source.slice(start, end)
}

test('all-IID HTTP transport is a guarded stale-stream fallback', () => {
  const liveHook = sourceSlice(radarPage, 'function useRadarLiveStream()', 'function useRadarStatus(')
  assert.match(liveHook, /\/api\/radar\/live\/latest/)
  assert.doesNotMatch(liveHook, /\/api\/radar\/iids\?window_s=/)
  assert.match(liveHook, /msg\.type === 'radar_live_heartbeat'/)
  assert.match(liveHook, /now - lastStreamMessageAt < RADAR_LIVE_STALE_MS/)
  assert.match(liveHook, /fallbackInFlight/)
  assert.match(liveHook, /streamRevisionAtRequest = streamRevision/)
  assert.match(liveHook, /streamRevision !== streamRevisionAtRequest/)
  assert.match(liveHook, /signal: controller\.signal/)
  assert.match(liveHook, /setIidMap\(Object\.fromEntries\(iids\.map/)
  assert.doesNotMatch(liveHook, /sync: \(next\[entry\.iid\]/)
  assert.doesNotMatch(liveHook, /const next = \{ \.\.\.prev \}/)
  assert.doesNotMatch(liveHook, /ROLLING_HISTORY_MAX/)
  assert.doesNotMatch(liveHook, /rollingHistory/)
})

test('timing HTTP transport stays idle on empty websocket heartbeats', () => {
  assert.match(timingHook, /const nextPacket = JSON\.parse\(event\.data\)/)
  assert.match(timingHook, /lastStreamPacketWallRef\.current = performance\.now\(\)/)
  assert.match(timingHook, /performance\.now\(\) - lastStreamPacketWallRef\.current > 1500/)
  assert.match(timingHook, /fallbackInFlight/)
  assert.match(timingHook, /streamRevisionAtRequest = streamRevision/)
  assert.match(timingHook, /streamRevision === streamRevisionAtRequest/)
})

test('root page no longer owns selected-IID or timing subscriptions', () => {
  const root = radarPage.slice(radarPage.indexOf('export default function RadarPage('))
  assert.match(root, /const \{ rows \} = useRadarLiveStream\(\)/)
  assert.match(root, /<MemoCodesPanel/)
  assert.match(root, /<MemoSelectedIidWorkspace/)
  assert.doesNotMatch(root, /useTimingEventStream/)
  assert.doesNotMatch(root, /useIidSyncSnapshot/)
  assert.doesNotMatch(root, /useSweepFrames/)
  assert.doesNotMatch(root, /useChartHistory/)
})

test("the selected code's workspace has a narrow timing boundary and no code-level polling", () => {
  const timingPanels = sourceSlice(radarPage, 'function RadarTimingPanels(', 'const MemoRadarTimingPanels')
  assert.match(timingPanels, /useTimingEventStream/)
  assert.match(timingPanels, /useTimingEventBuffer\(timingPacket, 121_000_000, RADAR_FIELD_BUFFER_MAX\)/)
  assert.match(timingPanels, /view=\{timingView\}/)
  assert.match(timingPanels, /<PositionVerification/)
  assert.doesNotMatch(timingPanels, /<MemoSweepFrameStrips|<MemoEvidenceMapPanel|RotationAlignment/)

  // Since 15 Dec 2026 (stage 4b-4) the workspace reads no code-level sync: each radar's own timing
  // is read by RadarTimingWorkspace (useRadarTiming).
  const controller = sourceSlice(radarPage, 'function SelectedIidWorkspace(', 'const MemoSelectedIidWorkspace')
  assert.doesNotMatch(controller, /useSweepFrames\(|useIidSyncSnapshot\(|useChartHistory\(|CodeLevelTiming/)
  assert.match(controller, /<RadarTimingWorkspace/)
  assert.match(controller, /useCodeRadars\(iid\)/)
  assert.doesNotMatch(controller, /FMStatusPanel|useFmDiagnostics|useFmLocation|useIidControl|MemoEvidenceMapPanel|MemoSweepFrameStrips/)
  assert.match(controller, /<MemoRadarTimingPanels/)
  assert.doesNotMatch(controller, /useTimingEventStream/)

  const radarField = readFileSync(new URL('../components/PositionVerification.jsx', import.meta.url), 'utf8')
  assert.doesNotMatch(radarField, /useTimingEventBuffer\(/)
  assert.equal((radarPage.match(/useTimingEventBuffer\(/g) ?? []).length, 1)
})

test('dead radar panels and their private polling paths stay removed', () => {
  for (const symbol of [
    'useSelectedIidPageState',
    'TdoaDiagnosticsPanel',
    'rollingHistoryRef',
    'PipelineHealthBar',
    'usePipelineHealth',
    'useAllPipelineHealth',
    'ReferenceAircraftPanel',
    'useReferenceAircraft',
    'AirportHypothesisTable',
    'useAirportHypothesis',
    'FMDataFunnel',
    'ConvergencePlot',
    'useFmConvergence',
    'healthIcon',
    'stageIcon',
    'sourceColor',
    'useFmLocation',
    'useIidControl',
  ]) {
    assert.doesNotMatch(radarPage, new RegExp(`\\b${symbol}\\b`))
  }

  for (const path of [
    '/pipeline-health',
    '/reference-aircraft',
    '/airport-hypothesis',
    '/fm-convergence',
  ]) {
    assert.doesNotMatch(radarPage, new RegExp(path))
  }

  assert.doesNotMatch(radarPage, /\/fm-diagnostics/)
})

