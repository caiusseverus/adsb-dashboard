import asyncio
from datetime import datetime, timezone

import pytest

import config
import main
from aircraft_state import AircraftState
from db import StatsDB


@pytest.mark.parametrize("military", [0, 1])
def test_a_restart_keeps_an_aircraft_seen_once_with_nothing_looked_up(tmp_path, monkeypatch, military):
    monkeypatch.setattr(config, "DB_PATH", tmp_path / "startup.sqlite")
    db = StatsDB()
    now = int(datetime.now(timezone.utc).timestamp())
    today = datetime.fromtimestamp(now, timezone.utc).date().isoformat()
    with db._connect() as conn:
        conn.execute(
            "INSERT INTO aircraft_registry (icao, first_seen, last_seen, sighting_count, military) "
            "VALUES ('43C6F1', ?, ?, 1, ?)", (now, now, military))
        conn.execute("INSERT INTO daily_aircraft_seen (date, icao, had_pos) VALUES (?, '43C6F1', 1)", (today,))
    monkeypatch.setattr(main, "stats_db", db)
    monkeypatch.setattr(main, "state", AircraftState())
    monkeypatch.setattr(main.enrichment.db, "load_or_download", lambda: None)

    asyncio.run(main._seed_startup_state())

    with db._connect() as conn:
        assert conn.execute("SELECT COUNT(*) FROM aircraft_registry").fetchone()[0] == 1
        assert conn.execute("SELECT COUNT(*) FROM daily_aircraft_seen").fetchone()[0] == 1
