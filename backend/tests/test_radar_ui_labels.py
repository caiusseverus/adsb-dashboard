from pathlib import Path






















def test_direct_radar_tdoa_interfaces_and_solver_are_removed():
    root = Path(__file__).resolve().parents[2]
    radar_api = (root / "backend" / "radar" / "api.py").read_text(encoding="utf-8")
    radar_page = (root / "frontend" / "src" / "pages" / "RadarPage.jsx").read_text(encoding="utf-8")

    assert "/tdoa-run" not in radar_api
    assert "/tdoa-diagnostics" not in radar_api
    assert "/hyperbolas" not in radar_api
    assert "_build_tdoa" not in radar_api
    assert not (root / "backend" / "radar" / "localiser.py").exists()  # the coincident (TDOA) locator went with it
    assert "/coincident-run" not in radar_api
    assert "/coincident-diagnostics" not in radar_api
    assert "useTdoaDiagnostics" not in radar_page
    assert "TdoaDiagnosticsPanel" not in radar_page
    assert "case 'tdoa'" not in radar_page




