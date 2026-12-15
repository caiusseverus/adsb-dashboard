import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'

const radarPage = readFileSync(new URL('../pages/RadarPage.jsx', import.meta.url), 'utf8')
const radarCss = readFileSync(new URL('../pages/RadarPage.module.css', import.meta.url), 'utf8')
const app = readFileSync(new URL('../App.jsx', import.meta.url), 'utf8')
const operatorSummary = radarPage.slice(
  radarPage.indexOf('function OperatorRadarSummary('),
  radarPage.indexOf('function RotationAlignmentPanel('),
)
const codesPanel = readFileSync(new URL('../components/CodesPanel.jsx', import.meta.url), 'utf8')
const unresolvableActions = radarPage.slice(
  radarPage.indexOf('function UnresolvableActions('),
  radarPage.indexOf('function RadarActionsModal('),
)
const actionsModal = radarPage.slice(
  radarPage.indexOf('function RadarActionsModal('),
  radarPage.indexOf('function PhaseAnchorPanel('),
)
const phaseAnchor = radarPage.slice(
  radarPage.indexOf('function PhaseAnchorPanel('),
  radarPage.indexOf('function OperatorRadarSummary('),
)

const sourceOf = (start, end) => radarPage.slice(radarPage.indexOf(start), radarPage.indexOf(end))

test('verification header provides prioritized operator answers', () => {
  assert.match(radarPage, /useState\(RADAR_WORKSPACE_OPERATOR\)/)
  assert.match(operatorSummary, /data-view="operator-workspace"/)
  assert.match(operatorSummary, /usabilityLabel/)
  assert.match(operatorSummary, />Timing measures from/)
  assert.match(operatorSummary, /Aircraft positions use /)
  assert.match(operatorSummary, /operationalBlocker.title/)
  assert.match(operatorSummary, /phaseLabel/)
  assert.match(operatorSummary, /go_operational_active === true/)
  assert.doesNotMatch(operatorSummary, /Raw diagnostics/)
  assert.doesNotMatch(operatorSummary, /candidate/i)
  assert.doesNotMatch(operatorSummary, /compatibility/i)
})

test('diagnostic-only controls and panels require explicit debug mode', () => {
  assert.match(app, /<RadarPage debugMode=\{debugMode\}/)
  assert.match(radarPage, /const diagnosticsVisible = debugMode && workspaceView === RADAR_WORKSPACE_DIAGNOSTICS/)
  assert.match(radarPage, />\s*Operator\s*</)
  assert.match(radarPage, /\{debugMode && \(\s*<div className=\{styles\.workspaceTabs\}/, 'the view tabs show only when there is a second view')
  assert.match(radarPage, />\s*Diagnostics\s*</)
  assert.match(radarPage, /data-view="diagnostics-workspace"/)
  assert.match(radarPage, /Raw diagnostics/)
  assert.match(radarPage, /<SyncModeStatusPanel/)
  assert.match(radarPage, /<PopulationResidualMonitorPanel/)
  assert.match(radarPage, /<PhaseAnchorPanel/)
  assert.match(
    radarPage,
    /diagnosticsVisible && \(\s*<>\s*<SyncModeStatusPanel/,
  )
  // Since 15 Dec 2026 the endpoint diagnostics sit in the folded code-level timing.
  assert.match(radarPage, /\{debugMode && <MemoRadarEndpointDiagnostics iid=\{iid\} \/>\}/)
})

test('expert controls live in one accessible actions modal', () => {
  const alignment = radarPage.slice(
    radarPage.indexOf('function RotationAlignmentPanel('),
    radarPage.indexOf('const MemoCodesPanel'),
  )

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
  assert.doesNotMatch(phaseAnchor, /geographic_phase_calibration|Save calibration/)
  assert.doesNotMatch(alignment, /set-reference-aircraft|Reset IID/)
  // Reset and Purge were removed (2026-12-14): nothing showed them outside debug mode.
  assert.doesNotMatch(radarPage, /Reset IID|Purge Radar Learning|\/api\/radar\/reset|\/reset`/)
})

test('workspace uses a responsive semantic layout without duplicate IID controls', () => {
  const alignment = radarPage.slice(
    radarPage.indexOf('function RotationAlignmentPanel('),
    radarPage.indexOf('const MemoCodesPanel'),
  )
  const controller = radarPage.slice(
    radarPage.indexOf('function SelectedIidWorkspace('),
    radarPage.indexOf('const MemoSelectedIidWorkspace'),
  )

  assert.match(controller, /className=\{styles\.workspaceGrid\}/)
  assert.doesNotMatch(radarPage, /data-slot="operator-summary"/)
  // Position verification is headed by its radars (each judged by its own sync); the code-level
  // summary went into the folded code-level timing on 15 Dec 2026.
  assert.match(controller, /header=\{<VerificationHeader /)
  assert.doesNotMatch(controller, /<OperatorRadarSummary/)
  assert.match(sourceOf('function CodeLevelTiming(', 'function VerificationHeader('), /<OperatorRadarSummary/)
  assert.match(radarPage, /data-slot="position-verification"[\s\S]*\{header\}[\s\S]*<PositionVerification/)
  assert.doesNotMatch(alignment, /<OperatorRadarSummary/)
  assert.doesNotMatch(alignment, /onSelectIid/)
  assert.doesNotMatch(alignment, /compactSelect/)

  for (const area of [
    '"verification verification"',
    '"alignment alignment"',
    '"sweeps sweeps"',
    '"diagnostics diagnostics"',
  ]) {
    assert.match(radarCss, new RegExp(area))
  }
  assert.match(radarCss, /@media \(max-width: 900px\)[\s\S]*grid-template-columns: minmax\(0, 1fr\)/)
  assert.match(radarCss, /"verification"[\s\S]*"alignment"[\s\S]*"sweeps"[\s\S]*"diagnostics"/)
})

test('charts and controls adapt without nested card scroll regions', () => {
  const cardCss = radarCss.slice(radarCss.indexOf('.card {'), radarCss.indexOf('.cardMap {'))
  const alignmentCss = radarCss.slice(radarCss.indexOf('.alignmentWrap {'), radarCss.indexOf('.alignmentSvg {'))

  assert.doesNotMatch(radarPage, /const chartW = 980/)
  assert.match(radarPage, /function useObservedWidth\(fallbackWidth = 980\)/)
  assert.match(radarPage, /const \[chartHostRef, chartW\] = useObservedWidth\(\)/)
  assert.match(radarPage, /<section ref=\{chartHostRef\}/)
  assert.doesNotMatch(cardCss, /overflow:\s*auto/)
  assert.doesNotMatch(alignmentCss, /overflow:\s*auto/)
  assert.match(radarCss, /--radar-control-text: 0\.875rem/)
  assert.match(radarCss, /\.card button,[\s\S]*font-size: var\(--radar-control-text\) !important/)
  assert.match(radarCss, /\.cardTitle \{[\s\S]*font-size: 1rem;[\s\S]*font-weight: 650/)
  assert.match(operatorSummary, /data-status=\{usabilityStatus\}>\{usabilityLabel\}/)
  assert.match(operatorSummary, /'Usable'[\s\S]*'Holdover'[\s\S]*'Not usable'[\s\S]*'Waiting'/)
})

test('returning to operator mode restores safe chart defaults and preserves range evidence', () => {
  const handler = radarPage.slice(
    radarPage.indexOf('function handleWorkspaceView('),
    radarPage.indexOf('const residualChartH = 340'),
  )
  assert.match(handler, /setAlignmentMode\(BURST_SYNC_VIEW_MODE_RESIDUALS\)/)
  assert.match(handler, /setResidualChartMode\(RESIDUAL_CHART_MODE_RECORDED\)/)
  assert.match(handler, /setResidualBasisMode\(RESIDUAL_BASIS_RECORDED_EVENT\)/)
  assert.match(handler, /setSyncDrivingOnlyMode\('sync'\)/)
  assert.match(handler, /setShowDf11Overlay\('hide'\)/)
  assert.match(radarPage, /diagnosticsVisible && \(\s*<div className=\{styles\.alignmentWrap\}>[\s\S]*Folded residual vs bearing/)
  assert.match(radarPage, /Residual vs range — \$\{displayedResidualBasis\}/)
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
