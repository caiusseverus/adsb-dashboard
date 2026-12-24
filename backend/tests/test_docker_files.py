"""The compose files, install scripts and updater, without Docker: what must hold whatever runs them."""
import json
import os
import re
import subprocess
from pathlib import Path

import pytest

import command
import config
import settings_store

ROOT = Path(__file__).parents[2]
COMPOSE, DESKTOP, UPDATER = (ROOT / p for p in (
    "docker-compose.yml", "docker/docker-compose.desktop.yml", "docker/docker-compose.updater.yml"))


@pytest.mark.parametrize("file", [COMPOSE, DESKTOP])
def test_nothing_has_to_be_edited_and_old_volumes_are_kept(file):
    text = file.read_text()
    assert "image: caiusseverus/adsb-dashboard:${ADSB_VERSION:-latest}" in text
    assert "adsb-data:/app/backend/data" in text and "adsb-backups:/backups" in text
    assert re.findall(r"\$\{\w+\}|\$\{\w+:?\?", text) == [], "a value without a default"
    assert "docker.sock" not in text


def test_each_platform_has_its_network():
    assert "network_mode: host" in COMPOSE.read_text() and "ports:" not in COMPOSE.read_text()
    assert "network_mode" not in DESKTOP.read_text() and '"${HOST_PORT:-8000}:8000"' in DESKTOP.read_text()


def test_only_the_updater_gets_docker():
    dashboard, updater = UPDATER.read_text().split("\n  adsb-updater:\n")
    assert "docker.sock:" not in dashboard and "docker.sock:/var/run/docker.sock" in updater
    assert "/update/status:ro" in dashboard and "ports:" not in updater


def test_the_image_does_not_run_as_root():
    text = (ROOT / "Dockerfile").read_text()
    assert text.rindex("USER adsb") > text.rindex("RUN ") and "HEALTHCHECK" in text


def test_scripts_do_nothing_until_their_last_line():
    for name in ("install.sh", "install-docker.sh"):
        lines = [line for line in (ROOT / name).read_text().splitlines() if line and not line.startswith("#")]
        assert lines[0] == "main() {" and lines[-1] == 'main "$@"' and lines[-2] == "}"


def _sh(script: str, *args: str) -> subprocess.CompletedProcess:
    text = (ROOT / "docker/updater.sh").read_text()
    functions = text[text.index("now() {"):text.index("container() {")]
    return subprocess.run(["sh", "-c", f"REPO=https://github.com/caiusseverus/adsb-dashboard\n{functions}\n{script}", "sh", *args],
                          capture_output=True, text=True, timeout=20)


@pytest.mark.parametrize("offered, installed, newer", [
    ("1.0.1", "1.0.0", True), ("1.10.0", "1.9.9", True), ("1.0.0", "1.0.0", False), ("1.0.0", "1.0.1", False),
    ("1.0.0", "1.0.0-rc.2", True), ("1.0.0-rc.10", "1.0.0-rc.9", True), ("1.0.0-rc.1", "1.0.0-rc.1", False),
    ("1.0.0-rc.1", "1.0.0", False), ("1.1.0-rc.1", "1.0.0", True), ("1.0.0", "1.0.0-dev.3+gabc", False), ("1.0.0", "0.0.0-dev.940+g5ec35f2", True)])
def test_the_updater_compares_versions_as_the_page_does(offered, installed, newer):
    assert (_sh('newer "$1" "$2"', offered, installed).returncode == 0) is newer


@pytest.mark.parametrize("location, found", [
    ("https://github.com/caiusseverus/adsb-dashboard/releases/tag/v1.2.3", "1.2.3"),
    ("https://github.com/caiusseverus/adsb-dashboard/releases/tag/v1.2.3-rc.1", ""),
    ("https://evil.example/caiusseverus/adsb-dashboard/releases/tag/v9.9.9", ""),
    ("https://github.com/caiusseverus/adsb-dashboard/releases", "")])
def test_the_updater_takes_a_version_only_from_our_releases(location, found):
    fake = f"timeout() {{ printf '  HTTP/1.1 302 Found\\r\\n  Location: {location}\\r\\n' >&2; }}\nlatest"
    assert _sh(fake).stdout.strip() == found


def test_the_updater_finds_the_newest_test_version():
    releases = [{"tag_name": tag, "body": 'see "tag_name": "v7.7.7"'} for tag in
                ("v1.1.0-rc.9", "v1.1.0-rc.10", "v1.0.0", "v9.0.0-dev.1", "nightly", "v8.0.0;id")]
    for separators in ((",", ":"), (", ", ": ")):
        fake = "timeout() { printf %s \"$answer\"; }\nlatest_test"
        assert _sh(f'answer=$1\nRELEASES=x\n{fake}', json.dumps(releases, separators=separators)).stdout.strip() == "1.1.0-rc.10"
    assert _sh("RELEASES=x\ntimeout() { return 1; }\nlatest_test").stdout.strip() == ""


def test_what_the_updater_reports_is_always_readable():
    assert _sh('plain "$1"', 'a "quoted" \\ line\nand another\x1b[1m').stdout.strip() == "a quoted  line and another [1m"


def test_forgetting_the_password(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "DB_PATH", tmp_path / "x.db")
    assert command.reset_password() == "No password was set."
    from db import StatsDB
    db = StatsDB()
    db.set_notify_pref("admin_password", "x")
    assert "cleared" in command.reset_password()
    assert db.get_saved_setting("admin_password") is None


def test_the_port_setting_cannot_stop_the_program(monkeypatch):
    for raw, port in (("8100", 8100), ("", 8000), ("http", 8000), ("99999", 8000)):
        monkeypatch.setenv("HOST_PORT", raw)
        assert config.host_port() == port


def test_empty_lines_in_the_compose_file_count_as_not_set():
    names = re.findall(r"- (\w+)=\$\{\w+:-\}", COMPOSE.read_text())
    assert "BEAST_HOST" in names
    environ = {name: "" for name in names} | {"PATH": os.environ["PATH"]}
    assert not any(settings_store.ignored_environment(environ, Path("/none")).values())


def test_a_start_that_fails_in_docker_ends_with_how_to_go_back(tmp_path):
    """In a process of its own: uvicorn loads the program there, and it breaks."""
    (tmp_path / "main.py").write_text("raise RuntimeError('broken')")
    code = ("import sys, runpy; sys.path[:0] = [sys.argv[1], sys.argv[2]]\nimport config, pre_update\n"
            "config.INSTALLED_AS = 'docker'; pre_update.about = lambda: {'from': '1.0.0', 'to': __import__('version').VERSION}\n"
            "runpy.run_path(sys.argv[2] + '/serve.py', run_name='__main__')")
    done = subprocess.run([os.sys.executable, "-c", code, str(tmp_path), str(ROOT / "backend")], capture_output=True,
                          text=True, timeout=60, env={"PATH": os.environ["PATH"], "DB_PATH": str(tmp_path / "x.db")})
    lines = done.stderr.splitlines()
    assert done.returncode and lines[-4:] == ["  docker compose stop", "  docker compose run --rm adsb-dashboard restore-database",
                                              "  echo ADSB_VERSION=1.0.0 >> .env", "  docker compose up -d"]
    assert "RuntimeError: broken" in done.stderr
