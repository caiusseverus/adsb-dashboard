import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'

const radarPage = readFileSync(new URL('../pages/RadarPage.jsx', import.meta.url), 'utf8')
const app = readFileSync(new URL('../App.jsx', import.meta.url), 'utf8')
const operatorSummary = radarPage.slice(
  radarPage.indexOf('function OperatorRadarSummary('),
  radarPage.indexOf('function RotationAlignmentPanel('),
)

test('radar alignment defaults to the operator workspace with prioritized answers', () => {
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
  assert.match(radarPage, /\{debugMode && <MemoRadarEndpointDiagnostics iid=\{iid\} \/>\}/)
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
