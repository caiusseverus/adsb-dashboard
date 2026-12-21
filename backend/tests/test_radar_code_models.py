"""What the backend keeps of a code since 15 Dec 2026 (stage 4b-4d): radar/code_models.py and the
column-by-column writes of its stored row."""
import os
import sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))

import config
from beast_clock import TICKS_PER_US
from radar.code_models import CodeModels


@pytest.fixture()
def db(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "DB_PATH", tmp_path / "test.db")
    import importlib
    import db as db_module
    importlib.reload(db_module)
    return db_module.StatsDB()


def test_df11_replies_go_on_to_the_worker_without_code_zero():
    models, sent = CodeModels(), []
    models.on_df11_batch([(1000 * TICKS_PER_US, 14, "4ca1b2", -20.5)])  # no worker yet: dropped quietly
    models.radar_core_event_sink = lambda *event: sent.append(event)
    models.on_df11_batch([(1000 * TICKS_PER_US, 14, "4ca1b2", -20.5), (1001 * TICKS_PER_US, 0, "4ca1b3", None)])
    assert sent == [(1000.0, 14, 0x4CA1B2, -20.5)]


def test_a_failing_worker_queue_is_counted_not_raised():
    models = CodeModels()

    def broken(*event):
        raise RuntimeError("queue gone")

    models.radar_core_event_sink = broken
    models.on_df11_batch([(TICKS_PER_US, 14, "4ca1b2", None)])
    assert models.memory_stats()["worker_sink_failures"] == 1


def test_the_mark_and_pin_copy_are_written_column_by_column(db):
    """Everything else the code-level model left in a row stays as stored."""
    with db._connect() as conn:
        conn.execute("""INSERT INTO radar_iids (iid, period_s, fm_lat, fm_lon, manual_lat, manual_lon, manual_note)
                        VALUES (44, 4.8, 51.2, -0.3, 50.0, 1.0, 'old')""")
    db.set_radar_iid_unresolvable(44, "two radars overlap", 1000.0)
    db.set_radar_iid_pin(44, 50.5, 1.5, "moved", 1001.0)
    db.set_radar_iid_pin(45, 49.0, 2.0, "new", 1002.0)  # a code with no stored row yet
    rows = {row["iid"]: row for row in db.load_radar_iids()}
    assert (rows[44]["period_s"], rows[44]["fm_lat"]) == (4.8, 51.2)
    assert (rows[44]["resolution_mode"], rows[44]["unresolvable_reason"]) == ("locked_unresolvable", "two radars overlap")
    assert (rows[44]["manual_lat"], rows[44]["manual_note"]) == (50.5, "moved")
    assert (rows[45]["manual_note"], rows[45]["resolution_mode"]) == ("new", "auto")

    db.set_radar_iid_unresolvable(44, None, None)
    db.set_radar_iid_pin(44, None, None, None, None)
    row = {row["iid"]: row for row in db.load_radar_iids()}[44]
    assert (row["resolution_mode"], row["unresolvable_reason"], row["manual_lat"]) == ("auto", None, None)
    assert row["period_s"] == 4.8

    models = CodeModels()
    models.load(db.load_radar_iids())
    assert models.get(45).manual_note == "new" and models.get(44).unresolvable_reason is None
