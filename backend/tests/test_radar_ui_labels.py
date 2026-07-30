from pathlib import Path


def test_radar_page_uses_anchor_relative_phase_wording():
    radar_page = Path(__file__).resolve().parents[2] / "frontend" / "src" / "pages" / "RadarPage.jsx"
    text = radar_page.read_text(encoding="utf-8")
    assert "Anchor-relative phase" in text
    assert "Geographic radar beam direction is not known" in text
    assert "Phase trust status:" not in text
    assert "Geographic phase" in text
    assert "Sweep-relative phase" in text
    assert "Phase unavailable" in text


def test_radar_page_operational_period_uses_canonical_fields():
    radar_page = Path(__file__).resolve().parents[2] / "frontend" / "src" / "pages" / "RadarPage.jsx"
    text = radar_page.read_text(encoding="utf-8")
    assert "syncState.base_period_s" in text
    assert "syncState.period_delta_s" in text
    assert "syncState.effective_period_s" in text
    assert "const base = Number(syncState.period_base_s)" not in text
    assert "go_runtime_operational" not in text


def test_radar_page_shows_authority_labels_and_separates_diagnostic_delta():
    radar_page = Path(__file__).resolve().parents[2] / "frontend" / "src" / "pages" / "RadarPage.jsx"
    text = radar_page.read_text(encoding="utf-8")
    assert "Refinement status" in text
    assert "Sync authority" in text
    assert "Period authority" in text
    assert "Phase authority" in text
    assert "Handoff state" in text
    assert "Handoff reason" in text
    assert "Blocking gates:" in text
    assert "Retained Go Δ" in text
    assert "Current operational state" in text
    assert "Go diagnostic refiner" in text
    assert "Recorded event chart semantics" in text
    assert "Chart points use event-time authority snapshots" in text


def test_radar_page_labels_recorded_mode_as_immutable_without_recomputed_fallback_wording():
    radar_page = Path(__file__).resolve().parents[2] / "frontend" / "src" / "pages" / "RadarPage.jsx"
    text = radar_page.read_text(encoding="utf-8")
    assert "Recorded immutable event history" in text
    assert "current authority is shown separately" in text
    assert "Recorded warming up (showing recomputed fallback)" not in text
    assert "Recorded residual data is unavailable or still insufficient for this IID." in text


def test_radar_page_labels_recomputed_mode_as_projection_and_uses_explicit_bases():
    radar_page = Path(__file__).resolve().parents[2] / "frontend" / "src" / "pages" / "RadarPage.jsx"
    text = radar_page.read_text(encoding="utf-8")
    assert "Recomputed current projection" in text
    assert "recorded event basis" in text
    assert "RESIDUAL_BASIS_COMPACT_BOOTSTRAP" in text
    assert "RESIDUAL_BASIS_RUNTIME_EFFECTIVE" in text
    assert "RESIDUAL_BASIS_GO_RUNTIME_DIAGNOSTIC" in text


def test_radar_page_uses_bounded_chart_history_and_explicit_empty_reasons():
    radar_page = Path(__file__).resolve().parents[2] / "frontend" / "src" / "pages" / "RadarPage.jsx"
    text = radar_page.read_text(encoding="utf-8")
    assert "setRecordedEventBuffer" not in text
    assert "buildResidualChartViewModel" in text
    assert "downsampleScatterByPixel" in text
    assert text.count("<CanvasScatterLayer") == 3
    assert "chartAxes" in text
    assert "Residual-vs-bearing empty:" in text
    assert "Residual-vs-range empty:" in text
    assert "recorded events missing bearing/range because radar position is unavailable" in text
    assert "frontend_recorded_buffer_size" in text


def test_radar_page_chart_history_uses_cursors_and_bounded_viewport_budgets():
    radar_page = Path(__file__).resolve().parents[2] / "frontend" / "src" / "pages" / "RadarPage.jsx"
    text = radar_page.read_text(encoding="utf-8")
    assert "params.set('incremental', 'true')" in text
    assert "params.set('since_burst_seq'" in text
    assert "params.set('since_df11_seq'" in text
    assert "mergeChartHistoryPayload" in text
    assert "cursors.reset_required" in text
    assert "useChartPointBudgets()" in text
    assert "chartPointBudgets.burst" in text
    assert "chartPointBudgets.df11" in text
    assert "max_burst_points: String(maxBurstPoints ?? -1)" not in text
    assert "max_df11_points: String(maxDf11Points ?? -1)" not in text


def test_radar_page_initialises_legacy_timeline_fetch_without_view_toggle_priming():
    radar_page = Path(__file__).resolve().parents[2] / "frontend" / "src" / "pages" / "RadarPage.jsx"
    text = radar_page.read_text(encoding="utf-8")
    assert "useIidTimeline(" in text
    assert "df_alignment_panel_poll" in text
    assert "alignmentMode === BURST_SYNC_VIEW_MODE_LEGACY" in text
    assert "if (iid == null) {" in text


def test_radar_page_uses_versioned_sync_stream_with_stale_only_http_fallback():
    radar_page = Path(__file__).resolve().parents[2] / "frontend" / "src" / "pages" / "RadarPage.jsx"
    text = radar_page.read_text(encoding="utf-8")
    assert "radar_live_fallback_poll" in text
    assert "/api/radar/live/latest" in text
    assert "/api/radar/iids?window_s=600" not in text
    assert "/ws/radar/iids/${iid}/sync" in text
    assert "RADAR_SYNC_SCHEMA_VERSION = 1" in text
    assert "now - lastStreamSnapshotAt < RADAR_SYNC_STALE_MS" in text
    assert "sync_snapshot_stream_fallback" in text
    assert "streamRevision !== streamRevisionAtRequest" in text
    assert "mode: 'stream'" in text
    assert "fallback: false" in text
    assert "useSelectedIidPageState" not in text
    assert "selected_state_stream_fallback" not in text
    assert "/ws/radar/iids/${iid}/state" not in text


def test_duplicate_selected_iid_state_transport_is_removed():
    root = Path(__file__).resolve().parents[2]
    radar_api = (root / "backend" / "radar" / "api.py").read_text(encoding="utf-8")
    backend_main = (root / "backend" / "main.py").read_text(encoding="utf-8")
    backend_status = (root / "backend" / "status.py").read_text(encoding="utf-8")

    assert '@router.get("/iids/{iid}/state")' not in radar_api
    assert "build_selected_iid_page_state_payload" not in radar_api
    assert '@app.websocket("/ws/radar/iids/{iid}/state")' not in backend_main
    assert "ws_selected_state_rebuilds" not in backend_main
    assert "selected_state_rebuilds" not in backend_status
    assert "sequence != last_sequence or now - last_emission >= 1.0" in backend_main


def test_direct_radar_tdoa_interfaces_and_solver_are_removed():
    root = Path(__file__).resolve().parents[2]
    radar_api = (root / "backend" / "radar" / "api.py").read_text(encoding="utf-8")
    localiser = (root / "backend" / "radar" / "localiser.py").read_text(encoding="utf-8")
    radar_page = (root / "frontend" / "src" / "pages" / "RadarPage.jsx").read_text(encoding="utf-8")

    assert "/tdoa-run" not in radar_api
    assert "/tdoa-diagnostics" not in radar_api
    assert "/hyperbolas" not in radar_api
    assert "_build_tdoa" not in radar_api
    assert "def solve(" not in localiser
    assert "def solve_sweep_group" not in localiser
    assert "def compute_hyperbola_points" not in localiser
    assert "def tdoa_residuals" not in localiser
    assert "useTdoaDiagnostics" not in radar_page
    assert "TdoaDiagnosticsPanel" not in radar_page
    assert "case 'tdoa'" not in radar_page


def test_radar_page_uses_dedicated_endpoints_not_state_bulk_sections():
    radar_page = Path(__file__).resolve().parents[2] / "frontend" / "src" / "pages" / "RadarPage.jsx"
    text = radar_page.read_text(encoding="utf-8")
    assert "/api/radar/iids/${iid}/sync-snapshot" in text
    assert "/api/radar/iids/${iid}/sweep-frames" in text
    assert "/api/radar/iids/${iid}/control" in text
    assert "/api/radar/iids/${iid}/solution-comparison" in text
    assert "/api/radar/iids/${iid}/position-accumulation" in text
    assert "function SelectedIidWorkspace(" in text
    assert "const sharedSweepFrames = useSweepFrames(iid)" in text
    assert "frameData={sharedSweepFrames}" in text
    assert "selectedIidState?.frames" not in text
    assert "selectedIidState?.sync" not in text
    assert "selectedIidState?.fm" not in text
    assert "selectedIidState?.evidence" not in text


def test_radar_page_position_accumulation_blank_state_shows_endpoint_diagnostics():
    radar_page = Path(__file__).resolve().parents[2] / "frontend" / "src" / "pages" / "RadarPage.jsx"
    text = radar_page.read_text(encoding="utf-8")
    assert "endpoint: {positionFetchMeta.url ?? endpointUrl}" in text
    assert "payload count: {positionFetchPayloadCount}" in text
    assert "schema mismatch: frame_positions missing usable lat/lon rows" in text


def test_radar_page_all_icaos_chip_uses_distinct_recorded_burst_icaos():
    radar_page = Path(__file__).resolve().parents[2] / "frontend" / "src" / "pages" / "RadarPage.jsx"
    text = radar_page.read_text(encoding="utf-8")
    assert "All ICAOs ({sortedIcaos.length})" in text
    assert "recorded_event_count_in_window" in text
