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

test('radar overview provides prioritized operator answers', () => {
  assert.match(radarPage, /useState\(RADAR_WORKSPACE_OPERATOR\)/)
  assert.match(operatorSummary, /data-view="operator-workspace"/)
  assert.match(operatorSummary, />Usability</)
  assert.match(operatorSummary, />Radar location</)
  assert.match(operatorSummary, />Primary reason</)
  assert.match(operatorSummary, />Timing &amp; phase</)
  assert.match(operatorSummary, /go_operational_active === true/)
  assert.doesNotMatch(operatorSummary, /Raw diagnostics/)
  assert.doesNotMatch(operatorSummary, /candidate/i)
  assert.doesNotMatch(operatorSummary, /compatibility/i)
})

test('diagnostic-only controls and panels require explicit debug mode', () => {
  assert.match(app, /<RadarPage debugMode=\{debugMode\}/)
  assert.match(radarPage, /const diagnosticsVisible = debugMode && workspaceView === RADAR_WORKSPACE_DIAGNOSTICS/)
  assert.match(radarPage, />\s*Operator\s*</)
  assert.match(radarPage, />\s*Diagnostics\s*</)
  assert.match(radarPage, /data-view="diagnostics-workspace"/)
  assert.match(radarPage, /Raw diagnostics/)
  assert.match(radarPage, /<SyncModeStatusPanel/)
  assert.match(radarPage, /<PopulationResidualMonitorPanel/)
  assert.match(radarPage, /<PhaseAnchorPanel/)
  assert.match(radarPage, /Reset IID/)
  assert.match(
    radarPage,
    /diagnosticsVisible && \(\s*<>\s*<SyncModeStatusPanel/,
  )
  assert.match(radarPage, /\{debugMode && \(\s*<div data-slot="diagnostics">\s*<MemoRadarEndpointDiagnostics iid=\{iid\} \/>/)
})

test('workspace uses a responsive semantic layout without duplicate IID controls', () => {
  const alignment = radarPage.slice(
    radarPage.indexOf('function RotationAlignmentPanel('),
    radarPage.indexOf('// Bearing from'),
  )
  const controller = radarPage.slice(
    radarPage.indexOf('function SelectedIidWorkspace('),
    radarPage.indexOf('const MemoSelectedIidWorkspace'),
  )

  assert.match(controller, /className=\{styles\.workspaceGrid\}/)
  assert.match(controller, /data-slot="operator-summary"[\s\S]*<OperatorRadarSummary/)
  assert.doesNotMatch(alignment, /<OperatorRadarSummary/)
  assert.doesNotMatch(alignment, /onSelectIid/)
  assert.doesNotMatch(alignment, /compactSelect/)

  for (const area of [
    '"summary summary"',
    '"verification control"',
    '"verification sources"',
    '"alignment alignment"',
    '"evidence fm"',
    '"sweeps sweeps"',
    '"diagnostics diagnostics"',
  ]) {
    assert.match(radarCss, new RegExp(area))
  }
  assert.match(radarCss, /@media \(max-width: 900px\)[\s\S]*grid-template-columns: minmax\(0, 1fr\)/)
  assert.match(radarCss, /"summary"[\s\S]*"verification"[\s\S]*"control"[\s\S]*"sources"[\s\S]*"alignment"[\s\S]*"evidence"[\s\S]*"fm"[\s\S]*"sweeps"[\s\S]*"diagnostics"/)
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
    radarPage.indexOf('async function handleReset('),
  )
  assert.match(handler, /setAlignmentMode\(BURST_SYNC_VIEW_MODE_RESIDUALS\)/)
  assert.match(handler, /setResidualChartMode\(RESIDUAL_CHART_MODE_RECORDED\)/)
  assert.match(handler, /setResidualBasisMode\(RESIDUAL_BASIS_RECORDED_EVENT\)/)
  assert.match(handler, /setSyncDrivingOnlyMode\('sync'\)/)
  assert.match(handler, /setShowDf11Overlay\('hide'\)/)
  assert.match(radarPage, /diagnosticsVisible && \(\s*<div className=\{styles\.alignmentWrap\}>[\s\S]*Folded residual vs bearing/)
  assert.match(radarPage, /Residual vs range — \$\{displayedResidualBasis\}/)
})

test('production avoids diagnostic timers and keeps evidence geometry memoized', () => {
  const evidenceMap = radarPage.slice(
    radarPage.indexOf('function EvidenceMapPanel('),
    radarPage.indexOf('function burstSyncClassColor('),
  )
  const localisationControl = radarPage.slice(
    radarPage.indexOf('function LocalisationControlPanel('),
    radarPage.indexOf('function SolutionComparisonPanel('),
  )

  assert.doesNotMatch(evidenceMap, /setInterval/)
  assert.doesNotMatch(evidenceMap, /diagTick/)
  assert.match(evidenceMap, /\} = useMemo\(\(\) => \{/)
  assert.match(evidenceMap, /\}, \[controlData, evidenceData\]\)/)
  assert.match(evidenceMap, /!loading && debugMode &&/)
  assert.match(localisationControl, /\{debugMode && \(\s*<span className=\{styles\.metricPill\}>\s*Feed/)
  assert.match(localisationControl, /\{debugMode && \(\s*<span className=\{styles\.metricPill\} title="Sections changed/)
})
