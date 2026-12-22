import json
from pathlib import Path
import runpy

import pytest

scorer = runpy.run_path(str(Path(__file__).resolve().parents[2] / "tools/localise_bearing_report.py"))


def test_brackets_and_wrap():
    interpolate = scorer["interpolate"]
    track = [(0, 0, 179.999), (2e6, 0, -179.999)]
    assert interpolate(track, 1e6) == pytest.approx((0, 180))
    assert interpolate(track, 3e6) is None
    assert interpolate([(0, 0, 0), (6e6, 0, 0)], 1e6) is None
    assert interpolate([(0, 0, 0), (2e6, 1, 0)], 1e6) is None
    event = dict(lat=0, lon=0, bearing_deg=359)
    assert scorer["residual"](event, (1, 0)) == -1
    assert scorer["residual"](event, (0, 0)) is None


def test_denominators_and_loss():
    event = dict(icao=1, radar_id=3, reason="used", usable=True, centroid_us=1e6,
                 lat=0, lon=0, bearing_deg=90, replies=3, gaps_us=[2, 2],
                 duration_us=4, effective_period_s=5, method="code_spacing")
    batch = dict(receiver="local", session="s", epoch=1, version=1, dropped=0,
                 events=[dict(event, seq=1), dict(event, seq=2, centroid_us=4e6),
                         dict(event, seq=3, reason="no_sync", usable=False),
                         dict(event, seq=4, icao=2)])
    tracks = {1: [(0, 1, 0), (2e6, 1, 0)]}
    result = scorer["report"]([json.dumps(batch)], tracks, {1})
    assert result["counts"] == dict(heard=3, assigned=3, usable=2, scored=1, unscorable=1)
    assert result["absolute_error_deg"]["all"]["over_30_deg"] == 1
    for change in (dict(dropped=1), dict(version=2), dict(events=batch["events"][1:])):
        with pytest.raises(ValueError):
            scorer["report"]([json.dumps(batch | change)], tracks, {1})
