from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[2]


def test_python_live_frame_fallback_is_absent():
    config_source = (REPO_ROOT / "backend" / "config.py").read_text(encoding="utf-8")
    main_source = (REPO_ROOT / "backend" / "main.py").read_text(encoding="utf-8")
    sweep_source = (REPO_ROOT / "backend" / "radar" / "sweep.py").read_text(encoding="utf-8")

    assert 'RADAR_CORE_ENABLED: bool = _bool("RADAR_CORE_ENABLED", True)' in config_source
    for retired_name in (
        "RADAR_CORE_FRAMES_ENABLED",
        "RADAR_CORE_FM_ENABLED",
        "_start_fm_worker",
        "_fm_loop",
        "_finalize_live_frame",
        "claim_pending_fm_frames",
        "wait_for_pending_fm_frames",
        "enable_radar_core_frames",
        "inject_frame_from_go",
        "_on_df11_frame_builder",
    ):
        assert retired_name not in config_source
        assert retired_name not in main_source
        assert retired_name not in sweep_source


def test_go_burst_diagnostic_and_refinement_bridge_remains():
    sweep_source = (REPO_ROOT / "backend" / "radar" / "sweep.py").read_text(encoding="utf-8")

    for required_name in (
        "update_go_burst_fired",
        "_record_go_burst_residual_snapshot",
        "_record_live_burst_detection",
        "_record_burst_sync_timeline_obs",
        "_record_aligned_burst_sync_obs",
        "_update_simple_live_sync_state",
        "update_go_frame_ready",
    ):
        assert f"def {required_name}" in sweep_source
