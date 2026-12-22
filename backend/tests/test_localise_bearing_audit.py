from collections import deque
import importlib
from pathlib import Path

import pytest


@pytest.fixture
def audit_module(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2] / "tools"))
    return importlib.import_module("localise_bearing_audit")


def test_split_wrap_expiry_and_phase(audit_module):
    history = deque(maxlen=16)
    event = dict(centroid_us=0, bearing_deg=359, jitter_deg=1, period_s=4)
    check = audit_module.warnings
    assert check(event, history) == []
    assert check(dict(event, centroid_us=1e6, bearing_deg=1), history) == []
    assert check(dict(event, centroid_us=16e6, bearing_deg=100, jitter_deg=15), history) == [
        "uncertain_phase", "inconsistent_bearing"]
    assert check(dict(event, centroid_us=33e6), history) == []
    assert check(dict(event, centroid_us=34e6, jitter_deg=None), history) == ["uncertain_phase"]


def test_compare_pairs_exact_bursts_and_keeps_missing(audit_module):
    group = {(1, 24, 10): -179, (1, 25, 20): -160, (1, 25, 30): 0, (2, 25, 20): 0}
    single = {(1, 24, 10): 179, (1, 25, 20): 2, (1, 25, 31): 0}
    result = audit_module.compare(group, single, 1)
    assert result[24]["shift_over_30"] == 0
    assert result[25] == dict(group_only=1, single_only=1, matched=1, group_over_30=1,
                              single_over_30=0, shift_over_30=1)
