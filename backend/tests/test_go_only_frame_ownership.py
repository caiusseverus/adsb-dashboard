from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[2]


def test_python_live_frame_fallback_is_absent():
    config_source = (REPO_ROOT / "backend" / "config.py").read_text(encoding="utf-8")
    main_source = (REPO_ROOT / "backend" / "main.py").read_text(encoding="utf-8")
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


def test_the_code_level_bridge_is_gone():
    """Until 15 Dec 2026 radar/sweep.py took the worker's bursts and frames into each code's own
    sync (update_go_burst_fired, update_go_frame_ready, ...), and this test kept that bridge. Each
    radar now syncs on its own lane in the worker, and the backend keeps only each code's stored
    row (stage 4b-4d)."""
    main_source = (REPO_ROOT / "backend" / "main.py").read_text(encoding="utf-8")

    assert not (REPO_ROOT / "backend" / "radar" / "sweep.py").exists()
    assert "radar.sweep" not in main_source
    for retired_name in ("update_go_burst_fired", "update_go_frame_ready", "update_go_iid_state"):
        assert retired_name not in main_source
