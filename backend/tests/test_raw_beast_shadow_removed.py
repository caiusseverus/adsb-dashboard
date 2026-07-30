from pathlib import Path

import config
from radar_core import protocol


REPO_ROOT = Path(__file__).resolve().parents[2]


def test_raw_beast_shadow_configuration_and_protocol_are_retired():
    assert not hasattr(config, "RADAR_CORE_RAW_BEAST_SHADOW_ENABLED")
    assert not hasattr(protocol, "MSG_RAW_BEAST_FRAME_BATCH")
    assert not hasattr(protocol, "raw_beast_frame_batch")


def test_raw_beast_shadow_runtime_is_absent_from_python_and_go_sources():
    source_paths = [
        REPO_ROOT / "backend" / "main.py",
        REPO_ROOT / "backend" / "benchmark.py",
        REPO_ROOT / "backend" / "radar_core" / "client.py",
        REPO_ROOT / "radar-core" / "ingest" / "conn.go",
        REPO_ROOT / "radar-core" / "ingest" / "metrics.go",
        REPO_ROOT / "radar-core" / "protocol" / "codec.go",
        REPO_ROOT / "radar-core" / "protocol" / "messages.go",
    ]
    forbidden = (
        "raw_shadow",
        "raw_beast_frame_batch",
        "RawBeastFrameBatch",
        "MsgRawBeastFrameBatch",
        "python_raw_beast_queue",
    )

    for source_path in source_paths:
        source = source_path.read_text(encoding="utf-8")
        for marker in forbidden:
            assert marker not in source, f"{marker} remains in {source_path}"


def test_independent_beast_ingest_and_primary_radar_event_transport_remain():
    beast_source = (REPO_ROOT / "backend" / "beast_client.py").read_text(encoding="utf-8")
    client_source = (REPO_ROOT / "backend" / "radar_core" / "client.py").read_text(encoding="utf-8")
    go_protocol = (REPO_ROOT / "radar-core" / "protocol" / "messages.go").read_text(encoding="utf-8")

    assert "class BeastClient" in beast_source
    assert "def send_radar_event(" in client_source
    assert "def radar_event_batch(" in (REPO_ROOT / "backend" / "radar_core" / "protocol.py").read_text(encoding="utf-8")
    assert "MsgRadarEventBatch" in go_protocol
