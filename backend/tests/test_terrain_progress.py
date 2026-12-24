"""The Status page shows the terrain build only while it runs."""
import pytest

import terrain


@pytest.mark.skipif(not hasattr(terrain, "np") or terrain.np is None, reason="numpy builder only")
@pytest.mark.parametrize("fails", [False, True])
def test_progress_counts_tiles_and_ends(tmp_path, monkeypatch, fails):
    seen = []

    def tile(lat, lon):
        seen.append(dict(terrain.progress))
        if fails:
            raise OSError("disk full")
        return None, None

    monkeypatch.setattr(terrain, "_get_tile", tile)
    monkeypatch.setattr(terrain, "_TERRAIN_DIR", tmp_path)
    if fails:
        with pytest.raises(OSError):
            terrain._build(51.5, -0.1, 60, 32, 0)
    else:
        terrain._build(51.5, -0.1, 60, 32, 0)
        assert [p["tile"] for p in seen] == list(range(1, seen[0]["total"] + 1))
    assert seen and terrain.progress is None
