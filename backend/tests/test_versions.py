"""Version names, the copy of the database before a new version, and the progress of a start."""
import importlib.util
import json
import sqlite3
import subprocess
import sys
from pathlib import Path

import pytest

import config
import pre_update
import startup_phase
import updates
import version

ROOT = Path(__file__).parents[2]
_spec = importlib.util.spec_from_file_location("manager", ROOT / "packaging/manager.py")
manager = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(manager)


def test_a_checkout_is_named_a_development_build():
    assert "-dev." in version._from_git()["version"]
    assert not version.IS_RELEASE and not version.PACKAGED


def test_nothing_reads_the_placeholder_in_the_project_files():
    for file in ("backend/pyproject.toml", "frontend/package.json"):
        assert "0.0.0" in (ROOT / file).read_text()
    code = [p for d in ("backend", "frontend/src") for p in (ROOT / d).rglob("*") if p.suffix in (".py", ".js", ".jsx")
            and not {"tests", ".venv", "data"} & set(p.parts)]
    assert [p for p in code if "pyproject.toml" in p.read_text() or "package.json" in p.read_text()] == []


@pytest.mark.parametrize("offered, installed, newer", [
    ("1.0.1", "1.0.0", True), ("1.10.0", "1.9.9", True), ("1.0.0", "1.0.0", False), ("1.0.0", "1.0.1", False),
    ("1.0.0", "1.0.0-rc.2", True), ("1.0.0", "1.0.0-dev.3+gabc", False), ("1.0.1", "1.0.0-dev.3+gabc", True),
    ("1.0.0", "0.0.0-dev.940+g5ec35f2", True), ("evil", "1.0.0", False), ("1.0.0", "unknown", True),
    ("1.0.0-rc.2", "1.0.0-rc.1", True), ("1.0.0-rc.10", "1.0.0-rc.9", True), ("1.0.0-rc.1", "1.0.0", False),
    ("0.9.9", "1.0.0", False), ("1.0.0-dev.4+gabc", "1.0.0-dev.3+gdef", True),
    # Made by hand from a release candidate: newer than that one, older than the next.
    ("1.0.0-rc.19.ac.1239ef4", "1.0.0-rc.19", True), ("1.0.0-rc.19", "1.0.0-rc.19.ac.1239ef4", False),
    ("1.0.0-rc.20", "1.0.0-rc.19.ac.1239ef4", True), ("1.0.0-rc.19", "1.0.0-rc.21.ac.1239ef4", False),
    ("1.0.0", "1.0.0-rc.21.ac.1239ef4", True), ("1.0.0-rc.19.ac.10", "1.0.0-rc.19.ac.9", True),
    ("1.0.0-rc.19.ac.2", "1.0.0-rc.19.ac.1239ef4", False), ("1.0.0-rc.19.ac.1", "1.0.0-rc.19.ac.1", False),
])
def test_newer_is_the_same_for_the_page_and_the_installer(offered, installed, newer):
    assert updates.is_newer(offered, installed) is newer
    assert manager.newer(offered, installed) is newer


@pytest.fixture
def packaged(tmp_path, monkeypatch):
    data = tmp_path / "data"
    data.mkdir()
    monkeypatch.setattr(config, "DATA_DIR", data)
    monkeypatch.setattr(config, "DB_PATH", data / "adsb.db")
    for module in (pre_update, startup_phase):
        monkeypatch.setattr(module, "PACKAGED", True)
        monkeypatch.setattr(module, "VERSION", "2.0.0")
    folder = data / "pre-update"
    for name, value in {"FOLDER": folder, "COPY": folder / "adsb.db", "ABOUT": folder / "about.json",
                        "LAST": data / "last-version.json"}.items():
        monkeypatch.setattr(pre_update, name, value)
    monkeypatch.setattr(startup_phase, "PATH", data / "startup.json")
    return data


def _write(path, value):
    conn = sqlite3.connect(path)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("CREATE TABLE IF NOT EXISTS t (v)")
    conn.execute("INSERT INTO t VALUES (?)", (value,))
    conn.commit()
    return conn


def _values(path):
    with sqlite3.connect(path) as conn:
        return [v for v, in conn.execute("SELECT v FROM t")]


def test_the_copy_has_what_was_still_in_the_log_file_and_restores(packaged):
    open_conn = _write(config.DB_PATH, "old")  # left open, so the row is in the -wal file
    (packaged / "last-version.json").write_text('{"version": "1.0.0"}')
    pre_update.before_open()
    open_conn.close()
    assert _values(pre_update.COPY) == ["old"]
    assert pre_update.about()["from"] == "1.0.0"
    _write(config.DB_PATH, "new").close()
    pre_update.before_open()  # a second start of the same version keeps the copy as it is
    assert _values(pre_update.COPY) == ["old"]
    assert pre_update.restore()["from"] == "1.0.0"
    assert _values(config.DB_PATH) == ["old"]
    assert json.loads(pre_update.LAST.read_text()) == {"version": "1.0.0"}
    assert pre_update.about() == {}


def test_a_database_without_a_version_is_copied_and_a_new_install_has_nothing_to_copy(packaged):
    pre_update.before_open()
    assert pre_update.about() == {}
    pre_update.LAST.unlink()
    _write(config.DB_PATH, "from before versions").close()
    pre_update.before_open()
    assert pre_update.about()["from"] is None


def test_too_little_space_changes_nothing(packaged, monkeypatch):
    _write(config.DB_PATH, "old").close()
    monkeypatch.setattr(pre_update.shutil, "disk_usage", lambda _: type("Usage", (), {"free": 1000}))
    with pytest.raises(pre_update.NoSpace, match="MB more is needed"):
        pre_update.before_open()
    assert _values(config.DB_PATH) == ["old"] and not pre_update.LAST.exists() and not pre_update.FOLDER.exists()


def test_an_interrupted_copy_is_made_again(packaged):
    _write(config.DB_PATH, "old").close()
    pre_update.FOLDER.mkdir()
    (pre_update.FOLDER / "adsb.db.tmp").write_bytes(b"half")
    pre_update.before_open()
    assert _values(pre_update.COPY) == ["old"]


def test_the_start_says_what_it_does(packaged, monkeypatch):
    startup_phase.report("Preparing the database")
    first = json.loads(startup_phase.PATH.read_text())
    monkeypatch.setattr(startup_phase, "_last", startup_phase._last - 60)
    startup_phase.still_working()
    assert json.loads(startup_phase.PATH.read_text())["at"] > first["at"] and first["version"] == "2.0.0"


def test_a_source_checkout_makes_no_copies():
    script = "import config, db, pre_update; print(pre_update.LAST.exists(), pre_update.FOLDER.exists())"
    out = subprocess.run([sys.executable, "-c", script], cwd=ROOT / "backend", capture_output=True, text=True, check=True)
    assert out.stdout.split() == ["False", "False"]
