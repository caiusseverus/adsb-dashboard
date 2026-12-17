"""Smoke the isolated Beast path as a user runs it, via the command line."""
import gzip
import hashlib
import json
from pathlib import Path
import subprocess
import sys

import pytest

CLI = Path(__file__).resolve().parents[1] / "run_beast_replay.py"


def replay(*args):
    run = subprocess.run([sys.executable, str(CLI), *map(str, args)], check=True,
                         capture_output=True, text=True, timeout=15)
    return json.loads(run.stdout)


@pytest.mark.parametrize("args", [("--batch-size", "128"), ("--python", "--batch-size", "1", "--chunk-size", "7")])
def test_replay_fixture(args):
    report = replay(*args)
    assert report["frames_offered"] == 5
    assert report["frame_queue_drops"] == 0
    assert report["mode_ac_skipped"] == 1
    assert report["malformed_bytes"] == 4
    assert report["decode"]["accepted_by_df"] == {"17": 4}
    assert report["decode"]["rejected"] == 1
    assert report["fixture_aircraft"] == {"40621D": 35000, "4840D6": None}
    if "--python" in args:
        assert (report["parser"], report["decoder"]) == ("python", "python")


def test_replay_gzip_capture(tmp_path):
    raw = b"\x1a\x33\x00\x00\x00\x00\x00\x01\x3c" + bytes.fromhex("8D4840D6202CC371C32CE0576098")
    path = tmp_path / "capture.beast.gz"
    path.write_bytes(gzip.compress(raw))
    report = replay(path, "--bytes-per-second", "100000", "--chunk-size", "7")
    assert report["capture_sha256"] == hashlib.sha256(raw).hexdigest()
    assert report["capture_bytes"] == len(raw)
    assert report["arrival_mode"] == "byte-paced"
    assert report["decode"]["accepted"] == 1
    assert report["aircraft_count"] == 1
    assert "fixture_aircraft" not in report
