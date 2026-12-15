"""tools/readiness_parity_analysis.py. Moved here from test_radar_sweep.py on 15 Dec 2026, when the
code-level sync (radar/sweep.py) and its tests were removed (stage 4b-4d)."""


def test_readiness_parity_analyzer_separates_hysteresis_from_synthesized_fallback():
    import importlib.util
    from pathlib import Path

    tool_path = Path(__file__).resolve().parents[2] / "tools" / "readiness_parity_analysis.py"
    spec = importlib.util.spec_from_file_location("readiness_parity_analysis", tool_path)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)

    before_rows = [
        {
            "python_readiness_state": "pending_hysteresis",
            "python_readiness_reason": "go_ready_pending_hysteresis",
            "go_readiness_state": "not_go_owned_yet",
            "go_readiness_reason": "hysteresis_or_contamination_not_go_owned_yet",
            "readiness_source_mismatch": True,
        },
        {
            "python_readiness_state": "unknown",
            "python_readiness_reason": "go_state_unclassified",
            "go_readiness_state": "unavailable",
            "go_readiness_reason": "go_readiness_fields_absent",
            "readiness_source_mismatch": True,
        },
    ]
    after_rows = [
        {
            "python_readiness_state": "pending_hysteresis",
            "python_readiness_reason": "go_ready_pending_hysteresis",
            "go_readiness_state": "pending_hysteresis",
            "go_readiness_reason": "go_ready_pending_hysteresis",
            "readiness_source_mismatch": False,
        },
        before_rows[1],
    ]

    before = module.summarize_readiness_rows(before_rows)
    after = module.summarize_readiness_rows(after_rows)

    assert before["categories"]["go_missing_hysteresis_state"] == 1
    assert after["categories"].get("go_missing_hysteresis_state", 0) == 0
    assert before["categories"]["python_synthesized_sync_state_path"] == 1
    assert after["categories"]["python_synthesized_sync_state_path"] == 1
