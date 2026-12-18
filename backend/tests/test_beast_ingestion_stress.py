"""Run the documented synthetic ingestion-stress CLI against this checkout."""
import json
from pathlib import Path
import subprocess
import sys

import pytest


@pytest.mark.parametrize("mode", ["python", "native"])
def test_beast_ingestion_stress_profiles(mode):
    if mode == "native":
        import beast_client
        import aircraft_state

        if not (aircraft_state._NATIVE_DECODE and beast_client._decode_cffi is not None
                and beast_client._decode_cffi.has_beast_parser()):
            pytest.skip("native C parser/decoder not built; explicit CLI --mode native fails in this case")
    repo = Path(__file__).resolve().parents[2]
    result = subprocess.run(
        [sys.executable, str(repo / "tools" / "beast_ingestion_stress.py"),
         "--mode", mode, "--groups", "16"],
        capture_output=True, text=True, timeout=50, check=False,
    )
    assert result.returncode == 0, result.stderr
    run = json.loads(result.stdout)
    assert len({arm["capture_sha256"] for arm in run.values()}) == 1
    assert run["steady"]["sender_write_calls"] > run["burst"]["sender_write_calls"]
    assert run["steady"]["directed_order_sha256"] == run["burst"]["directed_order_sha256"]
    assert run["steady"]["directed_events"] == run["burst"]["directed_events"] == 34
    assert run["steady"]["decode_outcomes"]["accepted"] == 85
    assert run["steady"]["decode_outcomes"]["rejected"] == 17
    decode = run["decode_choke"]
    assert (decode["frames"]["offered"], decode["frames"]["admitted"], decode["frames"]["admission_drops"]) == (102, 13, 89)
    assert decode["frames"]["peak_depth"] == 7 and decode["df11"]["admission_drops"] == 0
    assert decode["directed_events"] == 4
    df11 = run["df11_choke"]
    assert df11["frames"]["admission_drops"] == 0
    assert (df11["df11"]["offered"], df11["df11"]["admitted"], df11["df11"]["admission_drops"]) == (34, 5, 29)
    assert df11["df11"]["peak_depth"] == 3 and df11["directed_events"] == 5
    assert df11["df11_drops_by_reason_iid"]["queue_full"] == {"7": 14, "8": 15}
    for arm in run.values():
        assert (arm["parser"], arm["decoder"]) == (mode, mode)
        for stage in ("frames", "df11"):
            queue = arm[stage]
            assert queue["remaining_depth"] == 0
            assert queue["shutdown_discards"] == 0
            assert queue["residence_ms"]["samples"] == queue["dequeued_for_service"]
