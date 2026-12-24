import pytest

import config
from db import StatsDB
from utils import country_from_registration


@pytest.mark.parametrize("registration, country", [
    ("C-FABC", "Canada"), ("D-AIAB", "Germany"), ("G-CIMB", "United Kingdom"), ("PH-BXA", "Netherlands"),
    ("N12345", "United States"), ("JA8089", "Japan"), ("MM62293", "Italy"),
    # ICAO Annex 7 marks the table lacks: the address block decides.
    ("CN-ROH", None), ("CU-T1250", None), ("C6-BFW", None), ("D2-TEG", None), ("DQ-FJU", None), ("G-781", None),
])
def test_country_from_registration(registration, country):
    assert country_from_registration(registration) == country


def test_stored_wrong_countries_are_corrected(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "DB_PATH", tmp_path / "country.db")
    db = StatsDB()
    with db._connect() as conn:
        conn.executemany(
            "INSERT INTO aircraft_registry (icao, first_seen, last_seen, registration, country, military) "
            "VALUES (?, 1, 1, ?, ?, ?)",
            [("02006B", "CN-ROH", "Canada", 0), ("C00001", "C-FABC", "Canada", 0),
             ("484000", "PH-BXA", "Netherlands", 0), ("020001", "CN-AMA", "Canada", 1)])
    asked = []
    assert db.fix_registration_countries(lambda icao, reg: asked.append(reg) or "Morocco") == 1
    assert asked == ["CN-ROH"]
    with db._connect() as conn:
        assert dict(tuple(r) for r in conn.execute("SELECT icao, country FROM aircraft_registry")) == {
            "02006B": "Morocco", "C00001": "Canada", "484000": "Netherlands", "020001": "Canada"}
