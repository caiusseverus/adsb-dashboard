"""Settings that moved into the app or went away: an old .env still starts, and its values are kept."""
import json
import os
import re
import subprocess
import sys
from pathlib import Path

import pytest

import config
import settings_store
from db import StatsDB

BACKEND = Path(__file__).parents[1]
ROOT = BACKEND.parent

# A value other than the default for every setting that moved.
MOVED = {
    "MODE_AC_RADAR_ENABLED": "true",
    "BEAST_CONTROL": "true", "BEAST_CLASSIC": "true", "BEAST_DF_FILTER": "true", "BEAST_SUPPRESS_045": "true",
    "BEAST_MODE_AC": "true", "BEAST_CRC": "false", "BEAST_FEC": "false", "BEAST_VERBATIM": "true",
    "BEAST_HOST": "adsbpi", "BEAST_PORT": "30006", "RECEIVER_LAT": "51.5", "RECEIVER_LON": "-0.25",
    "HOME_COUNTRY": "United Kingdom", "RECEIVER_ALT_FT": "32m", "MLAT_SERVERS": "ADSBx@feeder:30158,FlightAware:30105",
    "AIRCRAFT_TIMEOUT": "90", "RARE_THRESHOLD": "3", "MAX_RANGE_NM": "250", "MINUTE_STATS_RETENTION_DAYS": "20",
    "EVENT_RETENTION_DAYS": "100", "DAILY_AIRCRAFT_SEEN_RETENTION_DAYS": "200", "TERRAIN_ENABLED": "false",
    "BACKUP_PATH": "/backups", "BACKUP_RETAIN": "3", "NTFY_URL": "https://ntfy.sh/secret-topic",
    "NOTIFY_EMAIL_TO": "a@example.com", "NOTIFY_EMAIL_FROM": "b@example.com", "NOTIFY_SMTP_HOST": "smtp.example.com",
    "NOTIFY_SMTP_PORT": "465", "NOTIFY_SMTP_USER": "user", "NOTIFY_SMTP_PASS": "hunter22", "NOTIFY_EMERGENCY": "0",
    "NOTIFY_ACAS": "yes", "NOTIFY_MILITARY": "true", "NOTIFY_INTERESTING": "1", "INGEST_MODE": "hybrid",
    "READSB_STATS_ENABLED": "false", "READSB_JSON_DIR": "/run/other", "AIRSPY_STATS_PATH": "/run/airspy.json",
    "MLAT_FUSION": "Kalman", "GHOST_FILTER_MSGS": "4", "HIRES_MAX_AGE_S": "21600", "HIRES_MAX_POINTS": "500000",
}
IN_USE = {
    "MODE_AC_RADAR_ENABLED": True,
    "BEAST_CONTROL": True, "BEAST_CLASSIC": True, "BEAST_DF_FILTER": True, "BEAST_SUPPRESS_045": True,
    "BEAST_MODE_AC": True, "BEAST_CRC": False, "BEAST_FEC": False, "BEAST_VERBATIM": True,
    "BEAST_HOST": "adsbpi", "BEAST_PORT": 30006, "HOME_COUNTRY": "United Kingdom",
    "RECEIVER_ALT_FT": pytest.approx(104.98688), "RECEIVER_ALT_SET": True,
    "MLAT_SERVERS": [("ADSBx", "feeder", 30158), ("FlightAware", "adsbpi", 30105)],
    "AIRCRAFT_TIMEOUT": 90, "RARE_THRESHOLD": 3, "MAX_RANGE_NM": 250.0, "MINUTE_STATS_RETENTION_DAYS": 20,
    "EVENT_RETENTION_DAYS": 100, "DAILY_AIRCRAFT_SEEN_RETENTION_DAYS": 200, "TERRAIN_ENABLED": False,
    "BACKUP_PATH": Path("/backups"), "BACKUP_RETAIN": 3, "NTFY_URL": "https://ntfy.sh/secret-topic",
    "NOTIFY_EMAIL_TO": "a@example.com", "NOTIFY_EMAIL_FROM": "b@example.com", "NOTIFY_SMTP_HOST": "smtp.example.com",
    "NOTIFY_SMTP_PORT": 465, "NOTIFY_SMTP_USER": "user", "NOTIFY_SMTP_PASS": "hunter22", "NOTIFY_EMERGENCY": False,
    "NOTIFY_ACAS": True, "NOTIFY_MILITARY": True, "NOTIFY_INTERESTING": True, "INGEST_MODE": "hybrid",
    "READSB_STATS_ENABLED": False, "READSB_JSON_DIR": "/run/other", "AIRSPY_STATS_PATH": "/run/airspy.json",
    "MLAT_FUSION": "kalman", "GHOST_FILTER_MSGS": 4, "HIRES_MAX_AGE_S": 21600, "HIRES_MAX_POINTS": 500000,
}


@pytest.fixture
def store(tmp_path, monkeypatch):
    """A new database, no environment of ours, and config as it was afterwards."""
    for name in settings_store.MOVED | settings_store.OBSOLETE:
        monkeypatch.delenv(name, raising=False)
    for name in [*IN_USE, "RECEIVER_LAT", "RECEIVER_LON"]:
        monkeypatch.setattr(config, name, getattr(config, name))
    monkeypatch.setattr(config, "DB_PATH", tmp_path / "s.db")
    monkeypatch.setattr(config, "ENV_FILE", tmp_path / "none.env")
    monkeypatch.setattr(settings_store, "_running", {})
    monkeypatch.setattr(settings_store, "_import_invalid", [])
    return StatsDB()


def _start(db, monkeypatch, env):
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    settings_store.load(db)


def test_every_moved_value_is_carried_over_and_used(store, monkeypatch):
    assert set(MOVED) == settings_store.MOVED
    _start(store, monkeypatch, MOVED)
    assert {name: getattr(config, name) for name in IN_USE} == IN_USE
    assert json.loads(store.get_saved_setting("receiver_location")) == {"lat": 51.5, "lon": -0.25}
    assert store.get_notify_prefs()["notify_emergency"] == "false"
    assert store.get_effective_backup_config() == (Path("/backups"), 3)
    assert not settings_store.setup_needed(store)


def test_after_the_first_start_the_environment_is_ignored(store, monkeypatch):
    _start(store, monkeypatch, {"BEAST_HOST": "first", "RARE_THRESHOLD": "3"})
    settings_store.save(store, {"RARE_THRESHOLD": "8"})
    _start(store, monkeypatch, {"BEAST_HOST": "second", "MAX_RANGE_NM": "100"})
    assert (config.BEAST_HOST, config.RARE_THRESHOLD, config.MAX_RANGE_NM) == ("first", 8, 300.0)
    assert settings_store.ignored_environment()["moved"] == ["BEAST_HOST", "MAX_RANGE_NM", "RARE_THRESHOLD"]


def test_what_settings_already_had_goes_before_the_environment(store, monkeypatch):
    store.set_notify_pref("notify_military", "false")
    store.set_notify_pref("receiver_location", '{"lat": 1.0, "lon": 2.0}')
    _start(store, monkeypatch, MOVED)
    assert store.get_notify_prefs()["notify_military"] == "false"
    assert json.loads(store.get_saved_setting("receiver_location")) == {"lat": 1.0, "lon": 2.0}


def test_the_old_mlat_pair_is_converted(store, monkeypatch):
    _start(store, monkeypatch, {"BEAST_HOST": "pi", "MLAT_HOST": "feeder", "MLAT_PORT": "30200"})
    assert config.MLAT_SERVERS == [("mlat", "feeder", 30200)]


def test_a_value_that_cannot_be_used_is_reported_and_the_rest_kept(store, monkeypatch):
    _start(store, monkeypatch, {"BEAST_HOST": "pi", "BEAST_PORT": "beast", "RECEIVER_LAT": "north", "RECEIVER_LON": "1"})
    assert (config.BEAST_HOST, config.BEAST_PORT) == ("pi", 30005)
    assert settings_store.ignored_environment()["invalid"] == ["BEAST_PORT", "RECEIVER_LAT", "RECEIVER_LON"]


def test_a_new_install_waits_for_the_first_run_screen(store, monkeypatch):
    _start(store, monkeypatch, {})
    assert settings_store.setup_needed(store)
    # The environment may still be filled in until the screen is answered.
    _start(store, monkeypatch, {"BEAST_HOST": "later"})
    assert config.BEAST_HOST == "later" and not settings_store.setup_needed(store)


def test_an_install_that_has_recorded_aircraft_is_not_new(store, monkeypatch):
    with store._connect() as conn:
        conn.execute("INSERT INTO aircraft_registry (icao, first_seen, last_seen) VALUES ('4CA123', 1, 2)")
    _start(store, monkeypatch, {})
    assert not settings_store.setup_needed(store)


def test_ignored_lines_are_named_by_reason_without_values(tmp_path):
    env = tmp_path / ".env"
    env.write_text("BEAST_HOST=pi\nMLAT_HOST=x\nNOTIFY_WATCHLIST=true\nHOST_PORT=8100\nMAX_RANGE_NM=\nODD=secret\n")
    found = settings_store.ignored_environment({"PATH": "/bin", "RADAR_NONSENSE": "1", "HOME": "/x"}, env)
    assert found == {"moved": ["BEAST_HOST"], "unused": ["MLAT_HOST"], "invalid": [],
                     "unknown": ["NOTIFY_WATCHLIST", "ODD", "RADAR_NONSENSE"]}


def test_changes_are_all_checked_before_any_is_saved(store):
    settings_store.load(store)
    with pytest.raises(ValueError, match="BEAST_PORT must be from 1 to 65535"):
        settings_store.save(store, {"BEAST_HOST": "new", "BEAST_PORT": 70000})
    with pytest.raises(ValueError, match="not a setting"):
        settings_store.save(store, {"DB_PATH": "/tmp/x"})
    assert config.BEAST_HOST == "localhost"
    assert settings_store.save(store, {"BEAST_HOST": "new"}) >= {"BEAST_HOST"}
    assert settings_store.save(store, {"BEAST_HOST": ""}) == {"BEAST_HOST"} and config.BEAST_HOST == "localhost"


def test_beast_control_upgrade_and_save(store):
    store.save_settings({"settings_imported": "true", "setting.BEAST_HOST": "pi"})
    settings_store.load(store)
    profile = {name: value for name, value in IN_USE.items() if name.startswith("BEAST_") and isinstance(value, bool)}
    assert {name: getattr(config, name) for name in profile} == {name: not value for name, value in profile.items()}
    with pytest.raises(ValueError, match="BEAST_CONTROL must be true or false"):
        settings_store.save(store, {"BEAST_CONTROL": "Cdfij"})
    assert settings_store.save(store, profile) == set(profile)
    settings_store.load(store)
    values = settings_store.current(store)["values"]
    assert {name: values[name] for name in profile} == profile


@pytest.mark.parametrize("endpoint", [{"BEAST_HOST": "other"}, {"BEAST_PORT": 40005}, {"BEAST_HOST": ""}])
def test_beast_control_is_specific_to_the_listener(store, monkeypatch, endpoint):
    _start(store, monkeypatch, {"BEAST_HOST": "pi", "BEAST_CONTROL": "true", "BEAST_CLASSIC": "true"})
    assert not settings_store.save(store, {"BEAST_HOST": " pi ", "BEAST_PORT": "030005"})
    assert settings_store.save(store, endpoint) >= {"BEAST_CONTROL", "BEAST_CLASSIC"}
    settings_store.load(store)
    assert not config.BEAST_CONTROL and not config.BEAST_CLASSIC
    settings_store.save(store, {"BEAST_HOST": "new", "BEAST_CONTROL": True, "BEAST_CLASSIC": True})
    assert config.BEAST_CONTROL and config.BEAST_CLASSIC


def test_secrets_are_never_sent_back(store, monkeypatch):
    _start(store, monkeypatch, MOVED)
    current = settings_store.current(store)
    assert "hunter22" not in json.dumps(current) and "secret-topic" not in json.dumps(current)
    assert current["set"] == {"NTFY_URL": True, "NOTIFY_SMTP_PASS": True}


def test_a_restart_setting_waits_for_the_restart(store):
    settings_store.load(store)
    settings_store.save(store, {"INGEST_MODE": "readsb"})
    assert config.INGEST_MODE == "beast"
    assert settings_store.current(store)["restart"] == ["INGEST_MODE", "READSB_STATS_ENABLED"]
    settings_store.load(store)
    assert config.INGEST_MODE == "readsb" and config.READSB_STATS_ENABLED is True
    assert settings_store.current(store)["restart"] == []


@pytest.mark.parametrize("name, value", [
    ("BEAST_HOST", "http://pi"), ("BEAST_HOST", "-oops"), ("MLAT_SERVERS", "nonsense"), ("BACKUP_PATH", "relative"),
    ("NTFY_URL", "file:///etc/passwd"), ("MAX_RANGE_NM", "nan"), ("MLAT_FUSION", "magic"), ("HOME_COUNTRY", "x\ny"),
    ("TERRAIN_ENABLED", "flase"), ("BEAST_HOST", "pi:30005"), ("BEAST_HOST", "10.0.0.1:30005"),
    ("MLAT_SERVERS", "A@pi:70000"), ("MLAT_SERVERS", "A:0"), ("MLAT_SERVERS", "A@pi:30105:30106"),
])
def test_values_that_could_never_work_are_refused(name, value):
    with pytest.raises(ValueError):
        settings_store.SETTINGS[name].read(value)


@pytest.mark.parametrize("name, value", [
    ("BEAST_HOST", "fe80::1%eth0"), ("BEAST_HOST", "my_pi.local"), ("MLAT_SERVERS", "A@pi:30105, B:30106,C@[::1]:30107"),
])
def test_values_that_work_are_taken(name, value):
    assert settings_store.SETTINGS[name].read(value) == value


# ── Every setting named in the code has exactly one place. ──

def _names(files, pattern):
    return {name for file in files for name in re.findall(pattern, file.read_text())}


def test_the_code_reads_only_advanced_settings_from_the_environment():
    python = [p for p in BACKEND.rglob("*.py") if not {"tests", ".venv"} & set(p.parts)]
    go = [p for p in (ROOT / "radar-core").rglob("*.go") if not p.name.endswith("_test.go")]
    read = _names(python, r'(?:getenv|environ\.get|_env|_bool)\(\s*"([A-Z][A-Z0-9_]+)"')
    read |= _names(go, r'(?:Getenv|envDebugEnabled|envInt)\("([A-Z][A-Z0-9_]+)"')
    # RADAR_CORE_DEBUG is how the backend passes RADAR_CORE_DEBUG_LOG on; a user's own value is overwritten.
    assert read - settings_store.ADVANCED - settings_store._INTERNAL - {"RADAR_CORE_DEBUG"} == set()
    assert settings_store.ADVANCED - read == set()


def test_moved_advanced_and_obsolete_do_not_overlap():
    kinds = [settings_store.MOVED, settings_store.ADVANCED, settings_store.OBSOLETE]
    assert sum(map(len, kinds)) == len(frozenset().union(*kinds))
    assert (len(settings_store.MOVED), len(settings_store.OBSOLETE)) == (44, 19)


def test_the_page_offers_every_setting():
    shown = set(re.findall(r"name: '([A-Z0-9_]+)'", (ROOT / "frontend/src/utils/serverSettings.js").read_text()))
    assert shown == set(settings_store.SETTINGS) - settings_store.ELSEWHERE


def test_the_advanced_settings_are_documented():
    page = (ROOT / "docs/advanced-settings.md").read_text()
    assert [n for n in sorted(settings_store.ADVANCED) if f"`{n}`" not in page] == []


# ── The whole program starts with an old settings file. ──

def _run_with(env_text, tmp_path, script):
    """Runs in tmp_path: a relative DB_PATH in the file, as in the published example, would otherwise be
    backend/data/adsb.db, the live database of a checkout that is in use."""
    (tmp_path / "old.env").write_text(env_text)
    names = settings_store.MOVED | settings_store.ADVANCED | settings_store.OBSOLETE
    env = {k: v for k, v in os.environ.items() if k not in names}
    env |= {"ADSB_ENV_FILE": str(tmp_path / "old.env"), "ADSB_DATA_DIR": str(tmp_path / "data"), "RADAR_CORE_ENABLED": "0"}
    env["PYTHONPATH"] = str(BACKEND)
    done = subprocess.run([sys.executable, "-c", script], cwd=tmp_path, env=env, capture_output=True, text=True, timeout=90)
    assert done.returncode == 0, done.stderr[-3000:]
    return json.loads(done.stdout.splitlines()[-1])


_START = """
import asyncio, json, config
assert config.DB_PATH.resolve().is_relative_to(config.DATA_DIR), config.DB_PATH  # before main opens it
import main, settings_store
main.BeastClient.run = lambda self: asyncio.sleep(3600)
main.mode_ac_api.supervise = lambda: asyncio.sleep(3600)
async def go():
    async with main.lifespan(main.app):
        return settings_store.ignored_environment()
ignored = asyncio.run(go())
print(json.dumps({"host": config.BEAST_HOST, "ignored": ignored}))
"""


@pytest.mark.parametrize("name", sorted(settings_store.OBSOLETE))
def test_an_obsolete_line_is_ignored_and_named(store, monkeypatch, name):
    _start(store, monkeypatch, {"BEAST_HOST": "pi", name: "whatever"})
    assert config.BEAST_HOST == "pi"
    assert settings_store.ignored_environment()["unused"] == [name]


def test_the_program_starts_with_every_old_line_in_the_file(tmp_path):
    lines = {**MOVED, "INGEST_MODE": "beast", "TERRAIN_ENABLED": "false", **{name: "nonsense" for name in settings_store.OBSOLETE}}
    lines["PUSH_INTERVAL_S"] = "fast"  # a valid name with a value that used to stop the program
    out = _run_with("".join(f"{k}={v}\n" for k, v in lines.items()), tmp_path, _START)
    assert out["host"] == "adsbpi"
    assert set(out["ignored"]["unused"]) == settings_store.OBSOLETE
    assert set(out["ignored"]["moved"]) == settings_store.MOVED
    assert out["ignored"]["invalid"] == ["PUSH_INTERVAL_S"]


def test_the_program_starts_with_the_published_example_file(tmp_path):
    """tests/fixtures/env-main.txt is .env.example of the published version, with every line switched on."""
    text = re.sub(r"(?m)^# ?([A-Z][A-Z0-9_]+=)", r"\1", (BACKEND / "tests/fixtures/env-main.txt").read_text())
    out = _run_with(text, tmp_path, _START)
    assert out["host"] == "localhost" and "BEAST_HOST" in out["ignored"]["moved"]
