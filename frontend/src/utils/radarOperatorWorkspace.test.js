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
const radarTiming = readFileSync(new URL('../components/RadarTimingWorkspace.jsx', import.meta.url), 'utf8')

const sourceOf = (start, end) => {
  const from = radarPage.indexOf(start)
  const to = radarPage.indexOf(end, from + start.length)
  assert.notEqual(from, -1, `missing ${start}`)
  assert.notEqual(to, -1, `missing ${end}`)
  return radarPage.slice(from, to)
}
const unresolvableActions = sourceOf('function UnresolvableActions(', 'function RadarActionsModal(')
const actionsModal = sourceOf('function RadarActionsModal(', "// Jumps between the page's sections")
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

test('debug-only detail requires explicit debug mode', () => {
  assert.match(app, /<RadarPage debugMode=\{!!debugMode\}/)
  assert.match(controller, /<RadarTimingWorkspace[\s\S]*debugMode=\{debugMode\}/)
  assert.match(radarTiming, /\{debugMode && <Debug timing=\{current\} \/>\}/)
})

test('expert controls live in one accessible actions modal', () => {
  assert.match(radarPage, /function SelectionBar[\s\S]*className=\{styles\.actionsButton\}[\s\S]*Actions/)
  assert.match(actionsModal, /role="dialog"/)
  assert.match(actionsModal, /aria-modal="true"/)
  assert.match(actionsModal, /event\.key === 'Escape'/)
  assert.match(actionsModal, /event\.target === event\.currentTarget/)
  assert.match(actionsModal, /<UnresolvableActions iid=\{iid\} reason=\{unresolvableReason\} \/>/)
  // Pins are set per radar in the Radars list; the code-level lock and geographic calibration are gone.
  assert.doesNotMatch(radarPage, /manual-position|lock-position|geographic_phase_calibration|GeographicCalibrationActions/)
  assert.match(unresolvableActions, /\/mark-unresolvable/)
  assert.match(unresolvableActions, /\/clear-unresolvable/)
  assert.doesNotMatch(radarPage, /set-reference-aircraft/)
  assert.doesNotMatch(codesPanel, /Purge Radar Learning/)
  // Reset and Purge were removed (2026-12-14): nothing showed them outside debug mode.
  assert.doesNotMatch(radarPage, /Reset IID|Purge Radar Learning|\/api\/radar\/reset|\/reset`/)
})

test('the workspace shows Position Verification headed by its radars, then the chosen radar', () => {
  assert.match(controller, /className=\{styles\.workspaceGrid\}/)
  assert.match(controller, /header=\{<VerificationHeader /)
  assert.match(radarPage, /data-slot="position-verification"[\s\S]*\{header\}[\s\S]*<PositionVerification/)
  assert.match(controller, /data-slot="rotation-alignment"[\s\S]*<RadarTimingWorkspace/)
  assert.match(controller, /chooseRadar\(codeRadarList, selectedRadarId\)/)
  assert.match(radarCss, /"verification verification"/)
  assert.match(radarCss, /"alignment alignment"/)
  assert.match(radarCss, /@media \(max-width: 900px\)[\s\S]*grid-template-columns: minmax\(0, 1fr\)/)
})

test('cards adapt without nested scroll regions', () => {
  const cardCss = radarCss.slice(radarCss.indexOf('.card {'), radarCss.indexOf('.cardMap {'))
  assert.doesNotMatch(cardCss, /overflow:\s*auto/)
  assert.match(radarCss, /--radar-control-text: 0\.875rem/)
  assert.match(radarCss, /\.cardTitle \{[\s\S]*font-size: 1rem;[\s\S]*font-weight: 650/)
})

test('the frame-solver panels and their position polling are gone', () => {
  for (const name of ['EvidenceMapPanel', 'LocalisationControlPanel', 'SolutionComparisonPanel', 'SweepFrameStrips', 'FrameGeometryDiagnostics']) {
    assert.doesNotMatch(radarPage, new RegExp(`function ${name}\\(`))
  }
  assert.doesNotMatch(radarPage, /\/(?:control|solution-comparison|position-accumulation|fm-location|fm-geometry)\b/)
})

test('the selection bar and workspace have distinct stable keys on live updates', () => {
  assert.match(radarPage, /<SelectionBar key=\{`selection-\$\{selectedIid\}`\}/)
  assert.match(radarPage, /<MemoSelectedIidWorkspace\s+key=\{`workspace-\$\{selectedIid\}`\}/)
})
