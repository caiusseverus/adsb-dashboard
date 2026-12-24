import asyncio
import json

import pytest

import terrain


def test_sky_profiles_use_receiver_altitude_and_curvature(tmp_path, monkeypatch):
    monkeypatch.setattr(terrain, "_TERRAIN_DIR", tmp_path)
    monkeypatch.setattr(terrain.config, "RECEIVER_ALT_FT", 500)
    monkeypatch.setattr(terrain.config, "RECEIVER_ALT_SET", True)
    monkeypatch.setattr(terrain, "destination_point", lambda lat, lon, az, dist: (az, dist))
    # Same 1,000 ft hill used for the frontend geometry test, located 1 nm away.
    monkeypatch.setattr(terrain, "_get_elevation_m", lambda az, dist: 304.8 if dist == 1 else 100)
    data = terrain._compute_ranges_horizon(51, 0)
    assert data["receiver_elev_m"] == 100
    assert data["receiver_alt_ft"] == 500
    assert data["profiles"] == [[4.696] * 360 for _ in data["ranges"]]

    # Identical site with a different antenna altitude must not reuse the first cache.
    monkeypatch.setattr(terrain.config, "RECEIVER_ALT_FT", 1000)
    data = terrain._compute_ranges_horizon(51, 0)
    assert data["receiver_alt_ft"] == 1000
    assert data["profiles"][0][0] == 0

    monkeypatch.setattr(terrain.config, "RECEIVER_ALT_FT", 0)
    monkeypatch.setattr(terrain.config, "RECEIVER_ALT_SET", False)
    assert terrain._compute_ranges_horizon(51, 0)["receiver_alt_ft"] == pytest.approx(100 / 0.3048)
    monkeypatch.setattr(terrain.config, "RECEIVER_ALT_SET", True)
    assert terrain._compute_ranges_horizon(51, 0)["receiver_alt_ft"] == 0


def test_sky_geometry_available_when_terrain_disabled(monkeypatch):
    monkeypatch.setattr(terrain.config, "TERRAIN_ENABLED", False)
    monkeypatch.setattr(terrain.config, "RECEIVER_ALT_FT", 600)
    response = asyncio.run(terrain.terrain_ranges())
    assert response.status_code == 503
    assert json.loads(response.body)["receiver_alt_ft"] == 600
