"""The bare-metal manager, on a folder that stands in for the whole computer."""
import argparse
import hashlib
import importlib.util
import io
import json
import os
import tarfile
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).parents[2]
spec = importlib.util.spec_from_file_location("manager", ROOT / "packaging/manager.py")
manager = importlib.util.module_from_spec(spec)
spec.loader.exec_module(manager)


class Computer:
    """Releases that work or not, a database per release, and what systemctl was asked."""

    def __init__(self, root: Path):
        self.root, self.calls, self.broken, self.copies = root, [], {}, {}

    def package(self, version: str) -> Path:
        folder = self.root / "packages" / version
        (folder / "backend").mkdir(parents=True)
        (folder / "backend/_build.json").write_text(json.dumps({"version": version}))
        (folder / "systemd").mkdir()
        for unit in manager.UNITS:
            (folder / "systemd" / unit).write_text(f"{unit} of {version}")
        (folder / "adsb-dashboard").write_text(f"command of {version}")
        return folder

    def systemctl(self, *args, check=True):
        self.calls.append(args)
        if args[0] == "restart":
            version = manager.version_of(manager.P.current)
            if version is None:
                return ""  # the installation of the old kind
            db = manager.P.data / "adsb.db"
            if db.exists() and version not in self.copies:
                self.copies[version] = (db.read_text(), time.time())
                db.write_text(f"changed by {version}")
        return ""

    def wait_ready(self, version, progress=None):
        if version in self.broken:
            raise self.broken[version]

    def backend(self, release, *args, timeout=60):
        if args[1] in ("copy", "restore-database") and manager.read_json(manager.P.journal).get("from"):
            assert release.name not in self.broken, "undoing must not need the version that does not work"
        copy = next(((v, c) for v, c in reversed(self.copies.items())), None)
        if args[1] == "copy":
            return json.dumps({"to": copy[0], "at": copy[1][1]} if copy else {})
        if args[1] == "restore-database":
            (manager.P.data / "adsb.db").write_text(copy[1][0])
            del self.copies[copy[0]]
        return "0"


@pytest.fixture
def computer(tmp_path, monkeypatch):
    c = Computer(tmp_path)
    paths = manager.Paths(str(tmp_path / "root"))
    monkeypatch.setattr(manager, "P", paths)
    for folder in (paths.releases, paths.request, paths.status, paths.units, paths.command.parent, paths.settings.parent,
                   paths.data, paths.lock.parent):
        folder.mkdir(parents=True)
    (paths.data / "adsb.db").write_text("old data")
    me = type("Me", (), {"pw_uid": os.getuid(), "pw_gid": os.getgid()})
    monkeypatch.setattr(manager.pwd, "getpwnam", lambda _: me)
    monkeypatch.setattr(manager.os, "fchown", lambda *_: None)
    monkeypatch.setattr(manager.os, "chown", lambda *_, **__: None)
    monkeypatch.setattr(manager, "systemctl", c.systemctl)
    monkeypatch.setattr(manager, "wait_ready", c.wait_ready)
    monkeypatch.setattr(manager, "wait_old", lambda: None)
    monkeypatch.setattr(manager, "backend", c.backend)
    monkeypatch.setattr(manager, "test_loads", lambda _: None)
    monkeypatch.setattr(manager, "healthy", lambda version: version not in c.broken)
    return c


def _change(computer, version, **more):
    manager.change(computer.package(version), version, manager.Progress(manager.version_of(manager.P.current), version), **more)


def _status():
    return json.loads((manager.P.status / "update.json").read_text())


def _db():
    return (manager.P.data / "adsb.db").read_text()


def test_a_program_that_moves_itself_still_finds_its_own_parts(tmp_path, monkeypatch):
    package = tmp_path / "new"
    (package / "parts").mkdir(parents=True)
    (package / "parts/__init__.py").touch()
    (package / "parts/later.py").write_text("found = True")
    monkeypatch.setattr(manager.sys, "path", [str(package), *manager.sys.path])
    importlib.import_module("parts")
    manager.move_program(package, tmp_path / "1.0.0")
    assert importlib.import_module("parts.later").found


def test_an_update_keeps_one_version_to_go_back_to(computer):
    for version in ("1.0.0", "1.0.1", "1.1.0"):
        _change(computer, version)
    assert (manager.version_of(manager.P.current), manager.version_of(manager.P.previous)) == ("1.1.0", "1.0.1")
    assert sorted(p.name for p in manager.P.releases.iterdir()) == ["1.0.1", "1.1.0"]
    assert manager.P.command.read_text() == "command of 1.1.0"
    assert _status()["state"] == "done" and not manager.P.journal.exists()


@pytest.mark.parametrize("fault, says", [
    (manager.Problem("It stopped while starting"), "It stopped while starting"),
    (KeyboardInterrupt(), "it was interrupted"), (OSError("disk"), "OSError: disk"),
])
def test_a_version_that_does_not_work_is_undone_with_its_database(computer, fault, says):
    _change(computer, "1.0.0")
    before = _db()
    computer.broken["1.1.0"] = fault
    with pytest.raises(manager.Problem, match=says):
        _change(computer, "1.1.0")
    assert manager.version_of(manager.P.current) == "1.0.0" and _db() == before
    assert (manager.P.units / manager.SERVICE).read_text() == "adsb-dashboard.service of 1.0.0"
    assert (_status()["state"], _status()["message"]) == ("rolled_back", says) and not manager.P.journal.exists()


def _cut_off(computer):
    """The state on disk after a power cut while 1.1.0 was starting."""
    _change(computer, "1.0.0")
    before = _db()
    journal = {"from": "1.0.0", "to": "1.1.0", "previous": None, "started": time.time(), "migrate": False, "stage": "running"}
    os.rename(computer.package("1.1.0"), manager.P.releases / "1.1.0")
    manager.write(manager.P.journal, json.dumps(journal))
    manager.link(manager.P.current, manager.P.releases / "1.1.0")
    computer.systemctl("restart")
    computer.calls.clear()
    return before, journal


@pytest.mark.parametrize("boot", [True, False])
def test_an_unfinished_journal_is_undone(computer, boot):
    before, _ = _cut_off(computer)
    assert _db() != before
    assert manager.settle(boot=boot)
    assert manager.version_of(manager.P.current) == "1.0.0" and _db() == before
    assert _status()["state"] == "rolled_back"
    # At boot systemd starts the service itself; stopping it there would cancel that.
    assert any(call[0] in ("stop", "restart") for call in computer.calls) is not boot
    assert not manager.settle(boot=boot)


def test_a_power_cut_after_the_new_version_worked_keeps_it(computer):
    _, journal = _cut_off(computer)
    manager.write(manager.P.journal, json.dumps({**journal, "stage": "done"}))
    assert manager.settle(boot=True)
    assert manager.version_of(manager.P.current) == "1.1.0" and _status()["state"] == "done"


def test_an_update_killed_during_the_download_does_not_stay_running(computer):
    manager.Progress("1.0.0", "1.1.0").step(0)
    assert manager.settle()
    assert _status()["state"] == "failed"


def test_repair_puts_the_same_version_back(computer, monkeypatch):
    _change(computer, "1.0.0")
    (manager.P.releases / "1.0.0/adsb-dashboard").unlink()
    computer.calls.clear()
    package = computer.root / "packages/1.0.0"
    monkeypatch.setattr(manager, "HERE", computer.package("1.0.0"))
    monkeypatch.setattr(manager, "healthy", lambda _: False)
    manager.repair("1.0.0")
    assert not package.exists() and (manager.P.releases / "1.0.0/adsb-dashboard").exists()
    assert ("restart", manager.SERVICE) in computer.calls
    assert not any("--now" in call for call in computer.calls), "the recovery service waits for the lock held here"


def test_rollback_by_hand(computer):
    _change(computer, "1.0.0")
    before = _db()
    _change(computer, "1.1.0")
    manager.rollback(argparse.Namespace(yes=True))
    assert manager.version_of(manager.P.current) == "1.0.0" and _db() == before
    with pytest.raises(manager.Problem, match="no earlier version"):
        manager.rollback(argparse.Namespace(yes=True))


def _old_kind(computer):
    manager.P.data.joinpath("adsb.db").unlink()
    manager.P.data.rmdir()
    data = manager.P.old / "backend/data"
    data.mkdir(parents=True)
    (data / "adsb.db").write_text("years of data")
    (manager.P.units / manager.SERVICE).write_text("the old service")
    return data


def test_moving_an_old_installation(computer):
    data = _old_kind(computer)
    _change(computer, "1.0.0", migrate=True)
    assert not data.exists() and computer.copies["1.0.0"][0] == "years of data"


def test_a_move_that_fails_leaves_the_old_installation_as_it_was(computer):
    data = _old_kind(computer)
    manager.P.settings.write_text("X=1\n")
    computer.broken["1.0.0"] = manager.Problem("no")
    with pytest.raises(manager.Problem):
        _change(computer, "1.0.0", migrate=True)
    assert (data / "adsb.db").read_text() == "years of data" and not manager.P.data.exists()
    assert (manager.P.units / manager.SERVICE).read_text() == "the old service"
    assert not manager.P.current.is_symlink() and not manager.P.command.exists() and not manager.P.settings.exists()
    assert ("restart", manager.SERVICE) in computer.calls


def test_the_old_settings_file_is_made_fit_for_the_new_folders(computer, monkeypatch):
    env = manager.P.old / "backend/.env"
    env.parent.mkdir(parents=True)
    env.write_text("BEAST_HOST=pi\nDB_PATH=data/adsb.db # here\nBACKUP_PATH=/mnt/usb\nRADAR_CORE_BINARY=/usr/local/bin/radar-core\n"
                   "LIBDECODE_PATH=/home/me/libdecode.so\n# a note\n")
    monkeypatch.setattr(manager, "as_adsb", lambda args, **_: type("Done", (), {"stdout": Path(args[1]).read_text()}))
    assert manager._old_settings().splitlines() == [
        "BEAST_HOST=pi", f"DB_PATH={manager.P.data}/adsb.db", "BACKUP_PATH=/mnt/usb", "LIBDECODE_PATH=/home/me/libdecode.so", "# a note"]


def test_a_planted_link_is_replaced_not_followed(computer, tmp_path):
    target = tmp_path / "elsewhere"
    target.mkdir(mode=0o700)
    manager.P.request.rmdir()
    manager.P.request.symlink_to(target)
    manager.folder(manager.P.request, 0, 0, 0o750)
    assert not manager.P.request.is_symlink() and target.stat().st_mode & 0o777 == 0o700


# ── Downloads ──

class Answer(io.BytesIO):
    def __init__(self, content, url=""):
        super().__init__(content)
        self.url, self.headers = url, {"Content-Length": str(len(content))}


def _release(monkeypatch, version="1.1.0", inside="1.1.0", damage=False):
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as tar:
        content = json.dumps({"version": inside}).encode()
        info = tarfile.TarInfo(f"adsb-dashboard-{version}/backend/_build.json")
        info.size = len(content)
        tar.addfile(info, io.BytesIO(content))
    package = buffer.getvalue()
    arch = {"aarch64": "arm64", "x86_64": "amd64"}[os.uname().machine]
    sums = f"{hashlib.sha256(package).hexdigest()}  adsb-dashboard-{version}-linux-{arch}.tar.gz\n".encode()
    monkeypatch.setattr(manager, "_open", lambda url, method="GET": Answer(sums if url.endswith("SHA256SUMS") else package + b"x" * damage))


def test_a_download_is_verified_before_it_is_unpacked(computer, tmp_path, monkeypatch):
    progress = manager.Progress("1.0.0", "1.1.0")
    _release(monkeypatch, damage=True)
    with pytest.raises(manager.Problem, match="checksum is wrong"):
        manager.download("1.1.0", tmp_path, progress)
    assert not (tmp_path / "adsb-dashboard-1.1.0").exists()
    good = tmp_path / "good"
    good.mkdir()
    _release(monkeypatch)
    assert manager.download("1.1.0", good, progress).name == "adsb-dashboard-1.1.0"
    other = tmp_path / "other"
    other.mkdir()
    _release(monkeypatch, inside="6.6.6")
    with pytest.raises(manager.Problem, match="does not contain the version"):
        manager.download("1.1.0", other, progress)


@pytest.mark.parametrize("end, version", [("/releases/tag/v1.2.3", "1.2.3"), ("/releases", None), ("/releases/tag/v1.2.3-rc.1", None)])
def test_only_a_published_release_is_offered(monkeypatch, end, version):
    monkeypatch.setattr(manager, "_open", lambda *_: Answer(b"", manager.REPO + end))
    if version:
        assert manager.latest() == version
    else:
        with pytest.raises(manager.Problem, match="no published release"):
            manager.latest()


@pytest.mark.parametrize("tags, version", [
    (["v1.1.0-rc.2", "v1.1.0-rc.10", "v1.0.0"], "1.1.0-rc.10"), (["v1.1.0-rc.2", "v1.1.0"], "1.1.0"),
    (["v9.0.0-dev.1", "v9.0.0/../x", "nightly", "v1.0.0-rc.1"], "1.0.0-rc.1"), (["nightly"], None), ([], None)])
def test_the_newest_test_version(monkeypatch, tags, version):
    monkeypatch.setattr(manager, "_open", lambda *_: Answer(json.dumps([{"tag_name": t} for t in tags]).encode(), manager.RELEASES))
    if version:
        assert manager.latest_test() == version
    else:
        with pytest.raises(manager.Problem, match="no published release"):
            manager.latest_test()


def test_only_a_request_named_test_asks_for_a_test_version(computer, monkeypatch):
    monkeypatch.setattr(manager, "as_adsb", lambda *_, **__: None)
    monkeypatch.setattr(manager.time, "sleep", lambda _: None)
    monkeypatch.setattr(manager, "latest", lambda: "1.1.0")
    monkeypatch.setattr(manager, "latest_test", lambda: "1.2.0-rc.1")
    monkeypatch.setattr(manager, "fetch_and_change", lambda wanted, *_: got.append(wanted))
    _change(computer, "1.0.0")
    got = []
    (manager.P.request / "update").write_text("test")
    manager.helper(None)
    (manager.P.request / "test").symlink_to("/nowhere")
    manager.helper(None)
    assert got == ["1.1.0", "1.2.0-rc.1"]


def test_the_helper_empties_the_request_without_reading_it(computer, monkeypatch):
    ran = []
    monkeypatch.setattr(manager, "as_adsb", lambda args, **_: ran.append([str(a) for a in args]))
    monkeypatch.setattr(manager, "latest", lambda: "1.0.0")
    _change(computer, "1.0.0")
    with pytest.raises(manager.Problem, match="is the newest"):
        manager.helper(None)
    assert ran == [["find", str(manager.P.request), "-mindepth", "1", "-delete"]]
    slept = []
    monkeypatch.setattr(manager.time, "sleep", slept.append)
    with pytest.raises(manager.Problem):
        manager.helper(None)
    assert slept and slept[0] > 50, "asked again at once, it waits"


@pytest.mark.parametrize("words, says", [
    (["--receiver", "http://pi"], "--receiver must"), (["--location", "91,0"], "--location must"),
    (["--country", "Atlantis"], "No country"), (["--port", "0x1"], None), (["--port", "70000"], "--port must"),
])
def test_wrong_options_are_refused_before_anything_changes(monkeypatch, words, says):
    monkeypatch.setattr(manager, "HERE", ROOT)
    a = argparse.Namespace(receiver=None, location=None, country=None, port=None)
    if says is None:
        monkeypatch.setattr(manager.os, "geteuid", lambda: 0)
        with pytest.raises(SystemExit):
            manager.main(["install", *words])
        return
    setattr(a, words[0][2:], int(words[1]) if words[0] == "--port" else words[1])
    with pytest.raises(manager.Problem, match=says):
        manager._given(a)


def test_unattended_answers_become_settings(monkeypatch):
    monkeypatch.setattr(manager, "HERE", ROOT)
    a = argparse.Namespace(receiver="pi", location="52.5,-1", country="United Kingdom", port=8100)
    assert manager._given(a) == {"BEAST_HOST": "pi", "BEAST_PORT": "30005", "RECEIVER_LAT": "52.5", "RECEIVER_LON": "-1.0",
                                 "HOME_COUNTRY": "United Kingdom"}


@pytest.mark.parametrize("offered, installed, newer", [
    ("1.0.1", "1.0.0", True), ("1.0.0", "1.0.0", False), ("1.0.0", "1.0.0-rc.2", True), ("1.0.0-rc.2", "1.0.0-rc.1", True),
    ("1.0.0-rc.1", "1.0.0", False), ("1.0.0", "1.0.0-dev.3+gabc", False), ("0.9.9", "1.0.0", False)])
def test_newer(offered, installed, newer):
    assert manager.newer(offered, installed) is newer
