import importlib
import json
from pathlib import Path

import pytest


@pytest.fixture
def modules(monkeypatch):
    root = Path(__file__).resolve().parents[2]
    # The tools read .docs/... relative to the repo root, where they are run;
    # the pre-commit hook runs the tests from backend/.
    monkeypatch.chdir(root)
    monkeypatch.syspath_prepend(str(root / "tools"))
    return (importlib.import_module("localise_holdout_decode"),
            importlib.import_module("localise_holdout_score"))


def test_airborne_integrity_and_status_expiry(modules):
    decoder, _ = modules
    def message(tc, b=0):
        return bytes([0, 0, 0, 0, tc << 3 | b])

    status = 0, 2, 1, 9
    assert decoder.quality(message(11, 1), status, 1e6) == (9, 9)
    assert decoder.quality(message(11), status, 1e6) == (8, 9)
    assert decoder.quality(message(12), status, 1e6) == (7, 9)
    assert decoder.quality(message(13), status, 1e6)[0] < 7
    assert decoder.quality(message(9), status, 15e6 + 1) == (0, 0)
    assert decoder.quality(message(9), status, -1) == (0, 0)
    for invalid in (None, (0, 0, 1, 9), (0, 2, 0, 12)):
        assert decoder.quality(message(10), invalid, 1e6) == (0, 0)


def test_qualification_rejects_any_bad_neighbour_and_gaps(modules):
    _, scorer = modules
    track = [(i*1e6, 51., .001*i) for i in range(4)]
    policy = {"minimum_nic": 7, "minimum_nacp": 7}
    good = [(7, 7, None)] * 4
    assert scorer.qualified(track, good, 1.5e6, policy)[1] == "scored"
    for bad in ((6, 10, 0), (9, 0, 0)):
        for i in range(4):
            data = good.copy()
            data[i] = bad
            assert scorer.qualified(track, data, 1.5e6, policy) == (None, "quality")
    assert scorer.qualified(track[:3], good, 1.5e6, policy)[1] == "missing_context"


def test_prepare_changes_only_withheld_coordinates(modules, monkeypatch, tmp_path):
    decoder, _ = modules
    targets = [a for a in range(1, 100) if decoder.bucket(a) == 1]
    a, b = targets[:2]
    from collections import Counter
    monkeypatch.setattr(decoder, "decode", lambda _: (
        [(0, a, 1, -10), (1, b, 2, -10)],
        [(2, a, 51., 1., 8, 10, 5000), (3, b, 52., 2., 8, 9, 6000)], Counter()))
    (tmp_path / "index.ndjson").write_text('{"wall":1000}\n')
    decoder.prepare(tmp_path, 1, {b})
    original, changed = [(tmp_path / name / "blind.csv").read_text().splitlines()
                         for name in ("original", "changed")]
    assert len(original) == len(changed) == 4
    assert original[:2] == changed[:2]
    assert original[2] != changed[2]
    assert original[3] == changed[3]
    assert (tmp_path / "blind.csv").read_text().splitlines() == original[:2] + original[3:]


def test_stratum_support_tail_and_coverage(modules):
    _, scorer = modules
    if not (scorer.CALIBRATION / "evaluation-v1.json").exists():
        pytest.skip("needs a file that is not in the repository")
    limits = json.loads((scorer.CALIBRATION / "evaluation-v1.json").read_text())["gates"]["each_stratum"]
    rows = [(a % 3, a, 5000, i != 0, 20000) for a in range(30) for i in range(10)]
    report = scorer.stratum(rows, limits)
    assert report["failed"] == []
    assert report["coverage"] == pytest.approx(.9)
    assert report["intervals_95"]["median_m"] == [5000, 5000]
    failed = scorer.stratum([(1, 1, 55000, False, 50000)] * 10, limits)
    assert set(failed["failed"]) == {"sessions", "flights", "fixes", "median", "p95", "tail", "coverage", "size"}
    assert scorer.stratum([], limits)["failed"] == ["no_support"]
