"""A checkout's worker is built again when its source is newer."""
import os
import subprocess

import pytest

from radar_core import build


@pytest.fixture
def checkout(tmp_path, monkeypatch):
    """A checkout whose worker was built at 100; go writes 'new' and is counted."""
    (tmp_path / ".git").write_text("")
    source = tmp_path / "radar-core"
    (source / "cmd").mkdir(parents=True)
    for name in ("go.mod", "cmd/main.go", "cmd/main_test.go", "radar-core"):
        (source / name).write_text("old")
        os.utime(source / name, (100, 100))
    builds = []

    def run(command, **kwargs):
        builds.append(kwargs["cwd"])
        with open(command[command.index("-o") + 1], "w") as out:
            out.write("new")

    monkeypatch.setattr(build.shutil, "which", lambda name: "/usr/bin/go")
    monkeypatch.setattr(build.subprocess, "run", run)
    return source, builds


def newer(path):
    os.utime(path, (200, 200))


def test_newer_source_is_built_once(checkout):
    source, builds = checkout
    newer(source / "cmd/main.go")
    build.rebuild_if_old(str(source / "radar-core"))
    build.rebuild_if_old(str(source / "radar-core"))
    assert builds == [source] and (source / "radar-core").read_text() == "new"
    assert not (source / "radar-core.new").exists()


@pytest.mark.parametrize("change", [lambda s: None, lambda s: newer(s / "cmd/main_test.go"),
                                    lambda s: (newer(s / "cmd/main.go"), (s.parent / ".git").unlink())],
                         ids=["not newer", "only a test", "a release"])
def test_otherwise_it_is_left_alone(checkout, change):
    source, builds = checkout
    change(source)
    build.rebuild_if_old(str(source / "radar-core"))
    assert not builds and (source / "radar-core").read_text() == "old"


@pytest.mark.parametrize("fault", ["no go", "fails"])
def test_what_there_is_stays_when_it_cannot_be_built(checkout, monkeypatch, caplog, fault):
    source, _ = checkout
    newer(source / "cmd/main.go")

    def fail(command, **kwargs):
        raise subprocess.CalledProcessError(1, command, stderr="main.go:1: syntax error")

    monkeypatch.setattr(build.subprocess, "run", fail)
    if fault == "no go":
        monkeypatch.setattr(build.shutil, "which", lambda name: None)
    build.rebuild_if_old(str(source / "radar-core"))
    assert (source / "radar-core").read_text() == "old"
    assert "older than its source" in caplog.text and ("syntax error" in caplog.text) == (fault == "fails")
