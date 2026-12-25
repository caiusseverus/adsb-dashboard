import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'

// The radar page's structure. Until 15 Dec 2026 the selected code's workspace showed the code's own
// sync (operator summary, rotation alignment, sync mode status, phase anchor, population monitor,
// sweep residuals, with a diagnostics view); stage 4b-4 of retiring the code-level sync removed
// them. The workspace now shows Position Verification and the chosen radar's own timing.

const radarPage = readFileSync(new URL('../pages/RadarPage.jsx', import.meta.url), 'utf8')
const radarCss = readFileSync(new URL('../pages/RadarPage.module.css', import.meta.url), 'utf8')
const app = readFileSync(new URL('../App.jsx', import.meta.url), 'utf8')
const codesPanel = readFileSync(new URL('../components/CodesPanel.jsx', import.meta.url), 'utf8')
const listPanel = readFileSync(new URL('../components/RadarListPanel.jsx', import.meta.url), 'utf8')
const radarTiming = readFileSync(new URL('../components/RadarTimingWorkspace.jsx', import.meta.url), 'utf8')

const sourceOf = (start, end) => {
  const from = radarPage.indexOf(start)
  const to = radarPage.indexOf(end, from + start.length)
  assert.notEqual(from, -1, `missing ${start}`)
  assert.notEqual(to, -1, `missing ${end}`)
  return radarPage.slice(from, to)
}
const controller = sourceOf('function SelectedIidWorkspace(', 'const MemoSelectedIidWorkspace')

test('the code-level panels and their polling stay removed', () => {
  for (const name of [
    'CodeLevelTiming', 'OperatorRadarSummary', 'RotationAlignmentPanel', 'SyncModeStatusPanel', 'PhaseAnchorPanel',
    'PopulationResidualMonitorPanel', 'RadarEndpointDiagnostics', 'useIidSyncSnapshot', 'useChartHistory', 'useSweepFrames',
  ]) {
    assert.doesNotMatch(radarPage, new RegExp(`\\b${name}\\b`), name)
  }
  assert.doesNotMatch(radarPage, /\/sync-snapshot|\/chart-history|\/sweep-frames|\/timeline|\/pipeline-health/)
  assert.doesNotMatch(radarPage, /SweepResidualPanel|AlignmentEvidence|BurstIntervalHistogram/)
})

test("what the search and the sync work from is shown in debug mode only, and loaded when opened", () => {
  const root = radarPage.slice(radarPage.indexOf('export default function RadarPage('))
  assert.match(app, /<RadarPage debugMode=\{!!debugMode\}/)
  assert.match(root, /\{debugMode && debugIid != null && \(\s*<MemoSelectedIidWorkspace/)
  assert.match(radarPage, /\{open && children\}/)
  assert.equal(controller.match(/<Fold /g).length, 3)
  for (const name of ['RadarDiagnostics', 'RadarTimingWorkspace', 'MemoRadarTimingPanels']) {
    assert.match(controller, new RegExp(`<Fold [^\\n]*>\\s*<${name}\\b`), name)
    assert.doesNotMatch(root, new RegExp(`<${name}\\b`), name)
  }
  assert.match(listPanel, /\{debugMode && !editing && \(\s*<PositionControls/)
  assert.match(radarTiming, /\{debugMode && <Debug timing=\{current\} \/>\}/)
})

test('the map and the list come first, then the overview, then the codes', () => {
  const root = radarPage.slice(radarPage.indexOf('export default function RadarPage('))
  assert.deepEqual([...root.matchAll(/data-slot="([\w-]+)">/g)].map(m => m[1]), ['radar-list', 'overview', 'codes'])
})

test('controls that did nothing or are gone stay gone', () => {
  assert.doesNotMatch(radarPage + codesPanel, /unresolvable|aria-haspopup="dialog"/i)
  // Pins are set per radar in the Radars list; the code-level lock and geographic calibration are gone.
  assert.doesNotMatch(radarPage, /manual-position|lock-position|geographic_phase_calibration|GeographicCalibrationActions/)
  assert.doesNotMatch(radarPage, /set-reference-aircraft/)
  // Reset and Purge were removed (2026-12-14): nothing showed them outside debug mode.
  assert.doesNotMatch(radarPage + codesPanel, /Reset IID|Purge Radar Learning|\/api\/radar\/reset|\/reset`/)
})

test('cards adapt without nested scroll regions', () => {
  const cardCss = radarCss.slice(radarCss.indexOf('.card {'), radarCss.indexOf('.cardHeader {'))
  assert.doesNotMatch(cardCss, /overflow:\s*(auto|hidden)/)
  assert.doesNotMatch(radarCss, /max-height/)
  assert.match(radarCss, /--radar-control-text: 0\.875rem/)
  assert.match(radarCss, /\.cardTitle \{[\s\S]*font-size: 1rem;[\s\S]*font-weight: 650/)
})

test('the frame-solver panels and their position polling are gone', () => {
  for (const name of ['EvidenceMapPanel', 'LocalisationControlPanel', 'SolutionComparisonPanel', 'SweepFrameStrips', 'FrameGeometryDiagnostics']) {
    assert.doesNotMatch(radarPage, new RegExp(`function ${name}\\(`))
  }
  assert.doesNotMatch(radarPage, /\/(?:control|solution-comparison|position-accumulation|fm-location|fm-geometry)\b/)
})
