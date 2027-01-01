"""Installs, updates and removes ADS-B Dashboard on Debian and Raspberry Pi OS. Runs as root.

It uses only Python's own library and is started with -I, so nothing outside the package is loaded.
The dashboard's user, adsb, owns the data and the request folder. Whatever is done inside those is
done as adsb, so that a link planted there leads root nowhere.

A change of version is one transaction. A journal is written first and removed last; whoever finds
one (the next command, the update service as it ends, or the next boot) puts the old version back.
"""
import argparse
import fcntl
import hashlib
import json
import os
import pwd
import re
import shutil
import signal
import socket
import ssl
import subprocess
import sys
import tarfile
import time
import urllib.error
import urllib.request
from pathlib import Path

REPO = "https://github.com/caiusseverus/adsb-dashboard"
RELEASES = "https://api.github.com/repos/caiusseverus/adsb-dashboard/releases?per_page=30"
USER = "adsb"
SERVICE = "adsb-dashboard.service"
UNITS = ("adsb-dashboard.service", "adsb-dashboard-update.path", "adsb-dashboard-update.service",
         "adsb-dashboard-recover.service")
ENABLED = ("adsb-dashboard.service", "adsb-dashboard-update.path", "adsb-dashboard-recover.service")
RELEASE = re.compile(r"\d+\.\d+\.\d+")
TEST = re.compile(r"\d+\.\d+\.\d+(-rc\.\d+)?")
VERSION = re.compile(r"\d+\.\d+\.\d+(-[0-9A-Za-z.]+)?(\+[0-9A-Za-z.]+)?")

QUIET_S = 300       # a start that reports nothing new for this long has failed
LONGEST_S = 1800    # and so has one that takes longer than this
PACE_S = 60         # between two updates asked for in the browser
LARGEST = 1_000_000_000
SPARE = 50_000_000

HERE = Path(__file__).resolve().parent


class Paths:
    def __init__(self, root: str = "/"):
        r = Path(root)
        self.program = r / "usr/local/lib/adsb-dashboard"
        self.releases = self.program / "releases"
        self.current = self.program / "current"
        self.previous = self.program / "previous"
        self.command = r / "usr/local/bin/adsb-dashboard"
        self.settings = r / "etc/adsb-dashboard/dashboard.env"
        self.state = r / "var/lib/adsb-dashboard"
        self.data = self.state / "data"
        self.update = self.state / "update"
        self.request = self.update / "request"
        self.status = self.update / "status"
        self.journal = self.update / "journal.json"
        self.units = r / "etc/systemd/system"
        self.lock = r / "run/adsb-dashboard.lock"
        self.old = r / "opt/adsb-dashboard"


P = Paths()


class Problem(Exception):
    """Something the user is told in these words."""


def say(text: str = "") -> None:
    print(text, flush=True)


# ── Small tools ──

def systemctl(*args: str, check: bool = True) -> str:
    done = subprocess.run(["systemctl", *args], capture_output=True, text=True)
    if check and done.returncode:
        raise Problem(f"systemctl {' '.join(args)} failed: {done.stderr.strip()}")
    return done.stdout


def as_adsb(args: list, *, cwd: Path | str = "/", env: dict | None = None, timeout: float = 60) -> subprocess.CompletedProcess:
    who = pwd.getpwnam(USER)
    return subprocess.run([str(a) for a in args], cwd=cwd, user=who.pw_uid, group=who.pw_gid, extra_groups=[],
                          capture_output=True, text=True, timeout=timeout,
                          env={"PATH": "/usr/bin:/bin", "HOME": "/nonexistent", **(env or {})})


def backend(release: Path, *args: str, timeout: float = 60) -> str:
    """Runs one of the release's own commands on the data, as adsb."""
    done = as_adsb([release / "python/bin/python3", *args], cwd=release / "backend", timeout=timeout, env={
        "ADSB_INSTALLED_AS": "package", "ADSB_ENV_FILE": str(P.settings), "ADSB_DATA_DIR": str(P.data),
        "PYTHONDONTWRITEBYTECODE": "1"})
    if done.returncode:
        raise Problem((done.stderr.strip() or done.stdout.strip() or "no reason given").splitlines()[-1])
    return done.stdout.strip()


def write(path: Path, text: str, mode: int = 0o644, group: int | None = None) -> None:
    """For folders that belong to root: whole or not at all, also after a power cut."""
    temporary = path.with_name(f".{path.name}.new")
    temporary.unlink(missing_ok=True)
    descriptor = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with open(descriptor, "w") as file:
        file.write(text)
        if group is not None:
            os.fchown(descriptor, 0, group)
        os.fchmod(descriptor, mode)
        file.flush()
        os.fsync(descriptor)
    os.replace(temporary, path)
    sync_folder(path.parent)


def sync_folder(path: Path) -> None:
    descriptor = os.open(path, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def link(path: Path, target: Path | None) -> None:
    if target is None:
        path.unlink(missing_ok=True)
        return
    temporary = path.with_name(f".{path.name}.new")
    temporary.unlink(missing_ok=True)
    temporary.symlink_to(target)
    os.replace(temporary, path)
    sync_folder(path.parent)


def folder(path: Path, owner: int, group: int, mode: int = 0o755) -> None:
    """A real folder with this owner. A link in its place is not followed but removed."""
    if path.is_symlink():
        path.unlink()
    path.mkdir(parents=True, exist_ok=True)
    os.chown(path, owner, group, follow_symlinks=False)
    os.chmod(path, mode)


def own_tree(path: Path, uid: int, gid: int) -> None:
    for _, folders, files, descriptor in os.fwalk(path, follow_symlinks=False):
        for name in folders + files:
            os.chown(name, uid, gid, dir_fd=descriptor, follow_symlinks=False)


def read_json(path: Path) -> dict:
    try:
        content = json.loads(path.read_text())
        return content if isinstance(content, dict) else {}
    except (OSError, ValueError):
        return {}


def setting(name: str) -> str:
    """One value from the settings file."""
    value = ""
    try:
        for line in P.settings.read_text().splitlines():
            found = re.match(rf"\s*(?:export\s+)?{name}\s*=\s*(.*)", line)
            if found:
                value = re.sub(r"\s+#.*$", "", found[1]).strip().strip("'\"")
    except OSError:
        pass
    return value


def port() -> int:
    value = setting("HOST_PORT")
    return int(value) if value.isdecimal() and 0 < int(value) < 65536 else 8000


def address() -> str:
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
            probe.connect(("192.0.2.1", 9))  # sends nothing: only asks which address would be used
            host = probe.getsockname()[0]
    except OSError:
        host = "localhost"
    return f"http://{host}:{port()}"


def version_of(path: Path) -> str | None:
    """The version a link leads to, by its name: it must also work when the release is damaged."""
    try:
        name = Path(os.readlink(path)).name
    except OSError:
        return None
    return name if VERSION.fullmatch(name) else None


def _parts(text: str) -> tuple | None:
    """In order of age. backend/updates.py has the same rule, and one test for both."""
    match = re.fullmatch(r"v?(\d{1,6})\.(\d{1,6})\.(\d{1,6})(?:-(rc|dev)\.(\d{1,9})((?:\.[0-9A-Za-z]+)*))?(?:\+\S*)?", text)
    if not match:
        return None
    *numbers, kind, count, more = match.groups()
    # A development build is named after the release before it, so it is newer than that release. A build
    # made by hand adds words to the name of the one it was made from, and is newer than that one only.
    words = tuple((0, int(w), "") if w.isdigit() else (1, 0, w) for w in (more or "").split(".")[1:])
    return *map(int, numbers), {"rc": -1, None: 0, "dev": 1}[kind], int(count or 0), words


def newer(offered: str, installed: str) -> bool:
    new, old = _parts(offered), _parts(installed)
    return new is not None and (old is None or new > old)


class Lock:
    def __enter__(self):
        self.file = open(P.lock, "w")
        try:
            fcntl.flock(self.file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            raise Problem("Another installation or update is running. Wait until it is done.") from None
        return self

    def __exit__(self, *_):
        self.file.close()


# ── Progress, for the terminal and for the dashboard's page ──

STEPS = ("Downloading", "Checking the package", "Stopping", "Starting the new version", "Finishing")


class Progress:
    def __init__(self, from_version: str | None, to: str | None):
        self.about = {"from": from_version, "to": to, "started": time.time()}

    def _write(self, **content) -> None:
        if P.status.is_dir():
            write(P.status / "update.json", json.dumps({**self.about, **content}))

    def step(self, number: int, detail: str = "") -> None:
        text = STEPS[number] + (f": {detail}" if detail else "")
        self._write(state="running", step=text, number=number, steps=len(STEPS))
        say(f"  {text}")

    def finish(self, state: str, message: str = "") -> None:
        self._write(state=state, message=message, finished=time.time())


# ── Downloading ──

def _open(url: str, method: str = "GET"):
    request = urllib.request.Request(url, headers={"User-Agent": "adsb-dashboard"}, method=method)
    return urllib.request.urlopen(request, timeout=30, context=ssl.create_default_context())


def latest() -> str:
    """The newest published release: this address never leads to a draft or a pre-release."""
    try:
        with _open(f"{REPO}/releases/latest", "HEAD") as answer:
            end = answer.url
    except (OSError, ValueError) as exc:
        raise Problem(f"GitHub could not be reached: {getattr(exc, 'reason', exc)}") from exc
    found = re.fullmatch(re.escape(REPO) + r"/releases/tag/v(.+)", end)
    if not found or not RELEASE.fullmatch(found[1]):
        raise Problem("There is no published release yet")
    return found[1]


def latest_test() -> str:
    """The newest of releases and release candidates. Without signing in, GitHub lists no drafts."""
    try:
        with _open(RELEASES) as answer:
            tags = [str(r["tag_name"])[1:] for r in json.loads(answer.read(5_000_000))]
    except OSError as exc:
        raise Problem(f"GitHub could not be reached: {getattr(exc, 'reason', exc)}") from exc
    except (ValueError, KeyError, TypeError) as exc:
        raise Problem("GitHub's answer could not be read") from exc
    best = None
    for tag in tags:
        if TEST.fullmatch(tag) and (best is None or newer(tag, best)):
            best = tag
    if best is None:
        raise Problem("There is no published release yet")
    return best


def download(version: str, into: Path, progress: Progress) -> Path:
    """Fetches, verifies and unpacks a release. Returns its folder, inside `into`."""
    name = f"adsb-dashboard-{version}-linux-{ {'aarch64': 'arm64', 'x86_64': 'amd64'}[os.uname().machine] }.tar.gz"
    base = f"{REPO}/releases/download/v{version}"
    try:
        with _open(f"{base}/SHA256SUMS") as answer:
            sums = answer.read(100_000).decode()
        wanted = {line.split()[1].lstrip("*"): line.split()[0] for line in sums.splitlines() if len(line.split()) == 2}
        if name not in wanted:
            raise Problem(f"Release {version} has no package for this computer")
        digest, got, shown = hashlib.sha256(), 0, 0
        with _open(f"{base}/{name}") as answer, open(into / name, "xb") as file:
            size = int(answer.headers.get("Content-Length") or 0)
            if size > LARGEST:
                raise Problem("The package is larger than any release should be")
            need_space(P.program, size * 5 + SPARE, "the new version")
            while block := answer.read(1 << 20):
                got += len(block)
                if got > LARGEST:
                    raise Problem("The package is larger than any release should be")
                digest.update(block)
                file.write(block)
                if size and got * 10 // size > shown:
                    shown = got * 10 // size
                    progress.step(0, f"{shown * 10} %")
    except (urllib.error.URLError, TimeoutError, ConnectionError, ssl.SSLError) as exc:
        raise Problem(f"The download failed: {getattr(exc, 'reason', exc)}") from exc
    except OSError as exc:
        raise Problem(f"The download could not be saved: {exc.strerror or exc}") from exc
    if digest.hexdigest() != wanted[name]:
        raise Problem("The download is damaged: its checksum is wrong")
    progress.step(1)
    try:
        with tarfile.open(into / name) as tar:
            tar.extractall(into, filter="tar")
    except (OSError, tarfile.TarError) as exc:
        raise Problem(f"The package could not be unpacked: {exc}") from exc
    (into / name).unlink()
    unpacked = into / f"adsb-dashboard-{version}"
    if read_json(unpacked / "backend/_build.json").get("version") != version:
        raise Problem("The package does not contain the version it is named after")
    return unpacked


def move_program(package: Path, target: Path) -> None:
    """Moves a release into place, also when it is the one running this: Python still loads parts of itself later."""
    os.rename(package, target)

    def moved(places: list) -> list:
        return [str(target) + p[len(str(package)):] if str(p).startswith(f"{package}/") else p for p in places]
    sys.path[:] = moved(sys.path)
    sys.path_importer_cache.clear()
    for module in list(sys.modules.values()):
        if isinstance(getattr(module, "__path__", None), list):
            module.__path__ = moved(module.__path__)


def need_space(where: Path, size: int, what: str) -> None:
    while not where.exists():
        where = where.parent
    free = shutil.disk_usage(where).free
    if free < size:
        raise Problem(f"Not enough free space for {what}: {(size - free) // 1_000_000 + 1} MB more is needed in {where}")


def test_loads(release: Path) -> None:
    """Runs the program's own test as adsb, away from the data."""
    try:
        done = as_adsb([release / "python/bin/python3", "self_test.py"], cwd=release / "backend", timeout=600,
                       env={"PYTHONDONTWRITEBYTECODE": "1"})
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise Problem(f"The new version does not run on this computer: {exc}") from exc
    if done.returncode:
        raise Problem(f"The new version does not run on this computer: {(done.stderr.strip() or 'no reason given').splitlines()[-1]}")


# ── The service ──

def place_program(release: Path) -> None:
    """The units and the command are those of the release in use."""
    for name in UNITS:
        write(P.units / name, (release / "systemd" / name).read_text())
    write(P.command, (release / "adsb-dashboard").read_text(), 0o755)
    systemctl("daemon-reload")


def ask_ready() -> dict | None:
    """What /api/ready says; None while nothing answers."""
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port()}/api/ready", timeout=10) as answer:
            return json.load(answer)
    except urllib.error.HTTPError as exc:
        try:
            return json.load(exc)
        except (OSError, ValueError):
            return {}
    except (OSError, ValueError):
        return None


def _unit() -> dict:
    shown = systemctl("show", SERVICE, "-p", "ActiveState", "-p", "NRestarts", check=False)
    return dict(line.split("=", 1) for line in shown.splitlines() if "=" in line)


def _last_words() -> str:
    log = subprocess.run(["journalctl", "-u", SERVICE, "-o", "cat", "-n", "40", "--no-pager"], capture_output=True, text=True).stdout
    lines = [line.strip() for line in log.splitlines() if re.match(r"\S*(Error|NoSpace|Exception)\b.*:", line.strip())]
    return f": {lines[-1][:300]}" if lines else ""


def wait_ready(version: str, progress: Progress | None = None) -> None:
    """Returns when this version works. A long start is fine as long as it reports something new."""
    began = news = time.monotonic()
    seen: object = None
    problems: list = []
    while True:
        answer = ask_ready()
        if answer and answer.get("version") == version and answer.get("ready"):
            return
        if answer:
            problems = answer.get("problems") or []
        unit = _unit()
        if unit.get("ActiveState") == "failed" or int(unit.get("NRestarts") or 0) > 0:
            raise Problem(f"It stopped while starting{_last_words()}")
        # As adsb, and with a time limit: the file is in adsb's folder.
        try:
            report = json.loads(as_adsb(["head", "-c", "2000", P.data / "startup.json"], timeout=10).stdout)
            now = (report["phase"], report["percent"], report["at"]) if report["version"] == version else None
        except (ValueError, KeyError, TypeError, subprocess.TimeoutExpired):
            now = None
        if now and now != seen:
            seen, news = now, time.monotonic()
            if progress:
                progress.step(3, str(now[0])[:80] + (f", {now[1]} %" if isinstance(now[1], int) else ""))
        if time.monotonic() - news > QUIET_S or time.monotonic() - began > LONGEST_S:
            raise Problem("It did not become ready" + (": " + "; ".join(map(str, problems)) if problems else ""))
        time.sleep(2)


def wait_old() -> None:
    """For a version from before /api/ready: its page answers."""
    for _ in range(150):
        try:
            urllib.request.urlopen(f"http://127.0.0.1:{port()}/", timeout=5).close()
            return
        except urllib.error.HTTPError:
            return
        except OSError:
            time.sleep(2)
    raise Problem("It does not answer")


# ── The transaction ──

def change(package: Path, version: str, progress: Progress, *, migrate: bool = False) -> None:
    """Puts `version` in use. If it does not work, everything is as it was, and Problem says why."""
    had = version_of(P.current)
    target = P.releases / version
    if target.exists():
        shutil.rmtree(target)  # not in use: the callers see to that
    P.releases.mkdir(parents=True, exist_ok=True)
    move_program(package, target)
    os.sync()
    test_loads(target)
    if had:
        short = int(backend(target, "command.py", "missing-space"))
        if short:
            raise Problem(f"Not enough free space for a copy of the database: {short // 1_000_000 + 1} MB more is needed in {P.data}")
    journal = {"from": had, "to": version, "previous": version_of(P.previous), "started": time.time(),
               "migrate": migrate, "stage": "running"}
    write(P.journal, json.dumps(journal))
    try:
        progress.step(2)
        systemctl("stop", SERVICE, check=False)
        if migrate:
            move_old_data(journal)
        link(P.current, target)
        place_program(target)
        progress.step(3)
        systemctl("reset-failed", SERVICE, check=False)
        systemctl("enable", "--quiet", *ENABLED)
        systemctl("restart", SERVICE)
        wait_ready(version, progress)
        progress.step(4)
        link(P.previous, P.releases / had if had else None)
        write(P.journal, json.dumps({**journal, "stage": "done"}))
    except BaseException as exc:
        reason = str(exc) if isinstance(exc, Problem) else "it was interrupted" if isinstance(exc, KeyboardInterrupt) \
            else f"{type(exc).__name__}: {exc}"
        undo(journal, progress, reason)
        raise Problem(reason) from exc
    finish(progress)


def finish(progress: Progress) -> None:
    progress.finish("done")
    systemctl("start", "adsb-dashboard-update.path", check=False)
    P.journal.unlink(missing_ok=True)
    keep = {version_of(P.current), version_of(P.previous)}
    for path in P.releases.iterdir():
        if path.name not in keep:
            shutil.rmtree(path, ignore_errors=True)


def undo(journal: dict, progress: Progress, reason: str, *, boot: bool = False) -> None:
    """Puts back what was there before. Every step may already have been done by an earlier try."""
    say(f"  {reason[0].upper() + reason[1:]}. Putting everything back")
    target = P.releases / journal["to"]
    if not boot:  # at boot the service has not started yet, and stopping it would cancel its start
        systemctl("stop", SERVICE, check=False)
    lost = ""
    # Whatever is wrong with the new version must not stop this, so the old one's own command does it.
    # An installation of the old kind has no such command.
    code = P.releases / journal["from"] if journal["from"] else target
    try:
        copy = json.loads(backend(code, "command.py", "copy")) if P.data.exists() else {}
        if copy.get("to") == journal["to"] and copy.get("at", 0) >= journal["started"]:
            backend(code, "command.py", "restore-database", timeout=3600)
            say("  The database is as it was before")
    except (Problem, ValueError, OSError, subprocess.TimeoutExpired) as exc:
        lost = f". The copy of the database could not be put back: {exc}"
    if journal["from"]:
        before = P.releases / journal["from"]
        link(P.current, before)
        link(P.previous, P.releases / journal["previous"] if journal.get("previous") else None)
        place_program(before)
    else:
        remove_program(keep_releases=True)
        if journal["migrate"]:
            restore_old(journal)
    works = True
    if not boot and (journal["from"] or journal["migrate"]):
        systemctl("reset-failed", SERVICE, check=False)
        systemctl("restart", SERVICE, check=False)
        try:
            wait_ready(journal["from"]) if journal["from"] else wait_old()
        except Problem as exc:
            works = False
            say(f"  The old version does not work either: {exc}")
    if works:
        progress.finish("rolled_back" if journal["from"] else "failed", reason + lost)
    else:
        progress.finish("failed", f"{reason}{lost}. The old version does not start either: on the server, "
                                  "run sudo adsb-dashboard status")
    P.journal.unlink(missing_ok=True)


def settle(*, boot: bool = False) -> bool:
    """Ends a change that was cut short. Returns whether there was one."""
    journal = read_json(P.journal)
    status = read_json(P.status / "update.json")
    progress = Progress(journal.get("from") or status.get("from"), journal.get("to") or status.get("to"))
    if journal.get("stage") == "done":
        finish(progress)
    elif journal:
        undo(journal, progress, "the update was interrupted", boot=boot)
    elif status.get("state") == "running":
        progress.finish("failed", "the update was interrupted")
    else:
        return False
    return True


# ── Moving an installation of the old kind ──

def _old_settings() -> str:
    """The old settings file, with places made fit for the new layout."""
    try:
        lines = as_adsb(["cat", P.old / "backend/.env"]).stdout.splitlines()
    except (OSError, subprocess.TimeoutExpired):
        return ""
    kept = []
    for line in lines:
        found = re.match(r"\s*(?:export\s+)?(DB_PATH|BACKUP_PATH|RADAR_CORE_BINARY|LIBDECODE_PATH)\s*=\s*(.*)", line)
        value = re.sub(r"\s+#.*$", "", found[2]).strip().strip("'\"") if found else ""
        if not value:
            kept.append(line)
            continue
        path = Path(os.path.normpath(P.old / "backend" / value))
        if found[1] in ("RADAR_CORE_BINARY", "LIBDECODE_PATH"):
            if not path.is_relative_to(P.old) and str(path) != "/usr/local/bin/radar-core":
                kept.append(line)  # one of the user's own
        elif path.is_relative_to(P.old / "backend/data"):
            kept.append(f"{found[1]}={P.data / path.relative_to(P.old / 'backend/data')}")
        else:
            kept.append(f"{found[1]}={path}")
    return "\n".join(kept) + "\n"


def _changed_files() -> list[str]:
    try:
        done = as_adsb(["git", "-C", P.old, "status", "--porcelain", "--untracked-files=no"], timeout=120)
    except (OSError, subprocess.TimeoutExpired):
        return []
    return [line[3:] for line in done.stdout.splitlines()]


def prepare_old(accept_changes: bool) -> None:
    changed = _changed_files()
    if changed and not accept_changes:
        raise Problem("Program files in /opt/adsb-dashboard were changed by hand and will not be used any more:\n    "
                      + "\n    ".join(changed) + "\n  Nothing was done. Add --yes to go on")
    data = P.old / "backend/data"
    if not data.is_symlink() and data.is_dir():
        # The upgrade needs a copy of the database, and a second one of all data if it changes disks.
        size = sum(f.stat().st_size for f in data.glob("adsb.db*") if f.is_file())
        other_disk = data.stat().st_dev != P.state.stat().st_dev
        if other_disk:
            size += sum(f.lstat().st_size for f in data.rglob("*") if f.is_file())
        need_space(P.state, size + SPARE, "a copy of the database")


def move_old_data(journal: dict) -> None:
    who = pwd.getpwnam(USER)
    write(P.update / "old.service", (P.units / SERVICE).read_text() if (P.units / SERVICE).exists() else "")
    data = P.old / "backend/data"
    how = "none"
    if data.is_symlink():
        how = "link"
    elif data.is_dir():
        how = "move" if data.stat().st_dev == P.state.stat().st_dev else "copy"
    if how != "none" and P.data.exists() and not any(P.data.iterdir()):
        P.data.rmdir()
    if P.data.exists() and how != "none":
        raise Problem(f"There is data in both {data} and {P.data}. Move one of them away")
    journal["data"] = how
    write(P.journal, json.dumps(journal))  # before anything moves
    if how == "link":
        P.data.symlink_to(data.resolve())
    elif how == "move":
        os.rename(data, P.data)
    elif how == "copy":
        say("  Copying the data to the new folder")
        partial = P.state / "data.partial"
        shutil.rmtree(partial, ignore_errors=True)
        shutil.copytree(data, partial, symlinks=True)
        own_tree(partial, who.pw_uid, who.pw_gid)
        os.chown(partial, who.pw_uid, who.pw_gid)
        os.rename(partial, P.data)
        os.sync()
    else:
        folder(P.data, who.pw_uid, who.pw_gid, 0o750)


def restore_old(journal: dict) -> None:
    data = P.old / "backend/data"
    how = journal.get("data")
    if how == "move" and P.data.exists() and not data.exists():
        os.rename(P.data, data)
    elif how == "link" and P.data.is_symlink():
        P.data.unlink()
    elif how in ("copy", "none"):
        shutil.rmtree(P.data, ignore_errors=True)
        shutil.rmtree(P.state / "data.partial", ignore_errors=True)
    who = pwd.getpwnam(USER)
    os.chown(P.state, who.pw_uid, who.pw_gid)
    unit = (P.update / "old.service").read_text() if (P.update / "old.service").exists() else ""
    if unit:
        write(P.units / SERVICE, unit)
        systemctl("daemon-reload")
        systemctl("enable", "--quiet", SERVICE, check=False)
    P.settings.unlink(missing_ok=True)


# ── Commands ──

GIVEN = ("BEAST_HOST", "BEAST_PORT", "RECEIVER_LAT", "RECEIVER_LON", "HOME_COUNTRY")


def _given(a) -> dict:
    """The settings named on the command line, checked."""
    given = {}
    if a.receiver:
        found = re.fullmatch(r"([A-Za-z0-9._-]+|\[[0-9A-Fa-f:.]+\])(?::(\d{1,5}))?", a.receiver)
        if not found or not 0 < int(found[2] or 30005) < 65536:
            raise Problem("--receiver must look like 192.168.1.10:30005")
        given |= {"BEAST_HOST": found[1].strip("[]"), "BEAST_PORT": found[2] or "30005"}
    if a.location:
        try:
            lat, lon = (float(part) for part in a.location.split(","))
        except ValueError:
            lat = lon = 999.0
        if not (-90 <= lat <= 90 and -180 <= lon <= 180):
            raise Problem("--location must look like 52.33,4.71 (latitude,longitude)")
        given |= {"RECEIVER_LAT": str(lat), "RECEIVER_LON": str(lon)}
    if a.country:
        if not re.search(rf'"{re.escape(a.country)}"\)', (HERE / "backend/enrichment.py").read_text()):
            raise Problem(f"No country is listed as {a.country}. Use its English name, such as United Kingdom")
        given["HOME_COUNTRY"] = a.country
    if a.port and not 0 < a.port < 65536:
        raise Problem("--port must be from 1 to 65535")
    return given


def _port_is_free(number: int) -> bool:
    with socket.socket(socket.AF_INET6 if socket.has_ipv6 else socket.AF_INET) as probe:
        probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            probe.bind(("", number))
            return True
        except OSError as exc:
            return exc.errno != 98


def make_places() -> None:
    try:
        pwd.getpwnam(USER)
    except KeyError:
        subprocess.run(["useradd", "--system", "--user-group", "--home-dir", str(P.state), "--no-create-home",
                        "--shell", "/usr/sbin/nologin", USER], check=True)
    who = pwd.getpwnam(USER)
    folder(P.settings.parent, 0, 0)
    folder(P.state, 0, 0)
    folder(P.update, 0, 0)
    folder(P.status, 0, 0)
    folder(P.request, who.pw_uid, who.pw_gid, 0o750)


def install(a) -> None:
    version = read_json(HERE / "backend/_build.json")["version"]
    given = _given(a)
    had = version_of(P.current)
    with Lock():
        settle()
        had = version_of(P.current)
        if had:
            if given or a.port:
                say("  Your settings are kept. Change them in the dashboard.")
            if had == version:
                repair(version)
            elif not newer(version, had):
                raise Problem(f"Version {had} is installed and is newer than {version}. To go back, run: sudo adsb-dashboard rollback")
            else:
                say(f"Updating from {had} to {version}")
                update_from(HERE, version, had)
            done(version)
            return
        migrate = (P.old / "backend").is_dir() and (P.units / SERVICE).exists()
        if migrate:
            say(f"Moving the installation in {P.old} to version {version}")
        else:
            say(f"Installing version {version}")
        first_port = a.port or port()
        if not migrate and not _port_is_free(first_port):
            raise Problem(f"Port {first_port} is used by another program. Choose another one: --port 8080")
        make_places()
        group = pwd.getpwnam(USER).pw_gid
        if migrate:
            prepare_old(a.yes)
            text = _old_settings()
            if a.port:
                text += f"HOST_PORT={a.port}\n"
            write(P.settings, text, 0o640, group)
        else:
            if P.data.exists():
                say(f"  Using the data in {P.data}")
                own_tree(P.data, pwd.getpwnam(USER).pw_uid, group)
            if not P.data.is_symlink():
                folder(P.data, pwd.getpwnam(USER).pw_uid, group, 0o750)
            text = P.settings.read_text() if P.settings.exists() else \
                f"# Advanced settings: {REPO}/blob/main/docs/advanced-settings.md\n"
            if a.port or not setting("HOST_PORT"):
                text = re.sub(r"(?m)^HOST_PORT=.*\n", "", text) + f"HOST_PORT={first_port}\n"
            text = "".join(line + "\n" for line in text.splitlines() if line.split("=")[0] not in given)
            text += "".join(f"{name}={value}\n" for name, value in given.items())
            write(P.settings, text, 0o640, group)
        progress = Progress(None, version)
        try:
            change(HERE, version, progress, migrate=migrate)
        except Problem as exc:
            back = "The old version is back in use" if migrate else "Nothing was installed"
            raise Problem(f"Version {version} does not work here. {back}.\n  Reason: {exc}") from exc
        (P.status / "updater").touch()
        if not migrate and given:
            # They are in the database now, so here they would only be reported as having no effect.
            kept = [line for line in P.settings.read_text().splitlines() if line.split("=")[0] not in given]
            write(P.settings, "\n".join(kept) + "\n", 0o640, group)
        if migrate:
            report_moved()
    done(version, first=True)


def report_moved() -> None:
    try:
        lists = json.loads(backend(P.current.resolve(), "-c", "import json, settings_store, config\n"
                                   "print(json.dumps(settings_store.ignored_environment()))").splitlines()[-1])
    except (Problem, ValueError, IndexError):
        lists = {}
    say()
    for key, title in (("moved", "Now set in the dashboard"), ("unused", "No longer used"), ("unknown", "Not recognised"),
                       ("invalid", "Not valid, so the default is used")):
        if lists.get(key):
            say(f"  {title}: {', '.join(lists[key])}")
    say(f"  Your settings and data were moved. {P.old}, {P.state}/.venv and /usr/local/bin/radar-core")
    say("  are no longer used. You can delete them.")


def done(version: str, first: bool = False) -> None:
    say()
    say(f"ADS-B Dashboard {version} is running: {address()}")
    if first:
        say("To update, go back or uninstall: sudo adsb-dashboard help")


def healthy(version: str) -> bool:
    answer = ask_ready()
    return version_of(P.current) == version and bool(answer and answer.get("ready") and answer.get("version") == version)


def repair(version: str) -> None:
    if healthy(version):
        say("  This version is installed and works. Nothing was changed.")
        return
    say(f"Repairing version {version}")
    test_loads(HERE)
    make_places()
    systemctl("stop", SERVICE, check=False)
    target, broken = P.releases / version, P.releases / f".broken-{version}"
    shutil.rmtree(broken, ignore_errors=True)
    if target.exists():
        os.rename(target, broken)
    move_program(HERE, target)
    place_program(target)
    (P.status / "updater").touch()
    systemctl("reset-failed", SERVICE, check=False)
    # Not started here: the recovery service would wait for the lock that this command holds.
    systemctl("enable", "--quiet", *ENABLED)
    systemctl("restart", SERVICE)
    shutil.rmtree(broken, ignore_errors=True)
    wait_ready(version)
    systemctl("start", "adsb-dashboard-update.path")


def update_from(package: Path, version: str, had: str, progress: Progress | None = None) -> None:
    try:
        change(package, version, progress or Progress(had, version))
    except Problem as exc:
        raise Problem(f"The update to {version} did not work, so {version_of(P.current)} is still in use.\n  Reason: {exc}") from exc


def update(a) -> None:
    """The newest release, or the one named by root."""
    with Lock():
        settle()
        had = version_of(P.current)
        wanted = a.version or latest()
        if not VERSION.fullmatch(wanted):
            raise Problem("--version must look like 1.2.3")
        if wanted == had and healthy(had):
            say(f"Version {had} is the newest.")
            return
        if wanted != had and not newer(wanted, had):
            raise Problem(f"Version {had} is newer than {wanted}. To go back, run: sudo adsb-dashboard rollback")
        progress = Progress(had, wanted)
        fetch_and_change(wanted, had, progress)
    done(wanted)


def fetch_and_change(wanted: str, had: str, progress: Progress) -> None:
    into = P.program / ".download"
    shutil.rmtree(into, ignore_errors=True)
    into.mkdir(mode=0o755)
    try:
        progress.step(0)
        package = download(wanted, into, progress)
        if wanted == had:
            subprocess.run([package / "python/bin/python3", "-I", package / "manager.py", "repair"], check=True)
            progress.finish("done")
        else:
            change(package, wanted, progress)
    except BaseException as exc:
        # Before the change began there is nothing to put back, so its own report is missing.
        if read_json(P.status / "update.json").get("state") == "running":
            progress.finish("failed", str(exc) if isinstance(exc, Problem) else "the update was interrupted")
        raise
    finally:
        shutil.rmtree(into, ignore_errors=True)


def helper(_a) -> None:
    """Started when something is in the request folder. What is in there is removed, never read:
    only whether something is named "test" counts, which asks for the newest test version."""
    last = P.update / "last-request"
    tests = os.path.lexists(P.request / "test")
    wait = PACE_S - (time.time() - last.stat().st_mtime) if last.exists() else 0
    as_adsb(["find", P.request, "-mindepth", "1", "-delete"])
    if 0 < wait <= PACE_S:
        time.sleep(wait)
        as_adsb(["find", P.request, "-mindepth", "1", "-delete"])
    last.touch()
    with Lock():
        settle()
        had = version_of(P.current)
        progress = Progress(had, None)
        try:
            wanted = latest_test() if tests else latest()
            if not newer(wanted, had):
                raise Problem(f"Version {had} is the newest")
        except Problem as exc:
            progress.finish("failed", str(exc))
            raise
        progress.about["to"] = wanted
        fetch_and_change(wanted, had, progress)


def recover(a) -> None:
    with Lock():
        if settle(boot=a.boot):
            say("An update that was cut short has been ended.")


def rollback(a) -> None:
    with Lock():
        settle()
        had, before = version_of(P.current), version_of(P.previous)
        if not before or not (P.releases / before).is_dir():
            raise Problem("There is no earlier version to go back to")
        copy = json.loads(backend(P.releases / had, "command.py", "copy"))
        if copy.get("to") == had:
            at = time.strftime("%Y-%m-%d %H:%M UTC", time.gmtime(copy["at"]))
            say(f"This goes back from {had} to {before}, and to the database of {at}.")
            say(f"What was recorded since then, {(time.time() - copy['at']) / 3600:.1f} hours, is lost.")
        else:
            say(f"This goes back from {had} to {before}. There is no copy of the database, so it stays as it is.")
        confirm(a, "yes")
        # The same as undoing an update that has just failed.
        journal = {"from": before, "to": had, "previous": None, "started": 0, "migrate": False, "stage": "running"}
        write(P.journal, json.dumps(journal))
        undo(journal, Progress(before, had), "you went back by hand")
        if not healthy(before):
            raise Problem("The old version does not work either. See: sudo adsb-dashboard status")
    done(before)


def confirm(a, word: str) -> None:
    if a.yes:
        return
    try:
        with open("/dev/tty") as terminal:
            print(f'Type "{word}" to go on: ', end="", flush=True)
            if terminal.readline().strip() == word:
                return
    except OSError:
        raise Problem("Add --yes to go on without a question") from None
    raise Problem("Nothing was done")


def status(_a) -> None:
    had = version_of(P.current)
    if not had:
        raise Problem("Not installed")
    answer = ask_ready()
    works = answer is not None and answer.get("ready")
    say(f"Version    {had}" + (f" (before it: {version_of(P.previous)})" if version_of(P.previous) else ""))
    say(f"Address    {address()}")
    say(f"State      {'working' if works else 'not answering' if answer is None else 'not ready: ' + '; '.join(answer.get('problems', []))}")
    last = read_json(P.status / "update.json")
    if last:
        at = time.strftime("%Y-%m-%d %H:%M UTC", time.gmtime(last.get("finished") or last.get("started", 0)))
        what = {"done": f"to {last.get('to')}, worked", "running": f"to {last.get('to')}, running",
                "rolled_back": f"to {last.get('to')}, undone"}.get(last.get("state"), f"to {last.get('to')}, failed")
        say(f"Update     {at}: {what}" + (f". {last['message']}" if last.get("message") else ""))
    say(f"Settings   {P.settings}")
    say(f"Data       {P.data}")
    if not works:
        say("Log        journalctl -u adsb-dashboard")
        if version_of(P.previous):
            say("Go back    sudo adsb-dashboard rollback")
        raise SystemExit(1)


def reset_password(_a) -> None:
    say(backend(P.current.resolve(), "command.py", "reset-password"))


def remove_program(*, keep_releases: bool = False) -> None:
    systemctl("disable", "--now", "--quiet", *(u for u in ENABLED if keep_releases is False or u != "adsb-dashboard-recover.service"),
              check=False)
    for name in UNITS:
        (P.units / name).unlink(missing_ok=True)
        (P.units / "multi-user.target.wants" / name).unlink(missing_ok=True)
    P.command.unlink(missing_ok=True)
    P.current.unlink(missing_ok=True)
    P.previous.unlink(missing_ok=True)
    systemctl("daemon-reload", check=False)
    systemctl("reset-failed", check=False)
    if not keep_releases:
        shutil.rmtree(P.program, ignore_errors=True)


def uninstall(a) -> None:
    with Lock():
        if a.delete_data:
            custom = setting("DB_PATH")
            say(f"This removes ADS-B Dashboard, its settings and all recorded data in {P.data}.")
            if custom:
                say(f"The database in {custom} stays.")
            confirm(a, "delete")
        remove_program()
        # Not the whole state folder: an older installation may have left things there.
        if a.delete_data:
            linked = P.data.resolve() if P.data.is_symlink() else None
            P.data.unlink() if linked else shutil.rmtree(P.data, ignore_errors=True)
            if linked:
                say(f"The data is on another disk, in {linked}. Delete it there.")
            shutil.rmtree(P.settings.parent, ignore_errors=True)
        shutil.rmtree(P.update, ignore_errors=True)
        if P.state.is_dir() and not any(P.state.iterdir()):
            P.state.rmdir()
        subprocess.run(["userdel", USER], capture_output=True)
    say("ADS-B Dashboard is removed." if a.delete_data else
        f"ADS-B Dashboard is removed. Your settings and data are kept:\n  {P.settings}\n  {P.data}\n"
        "Installing it again uses them.")


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="adsb-dashboard", description="ADS-B Dashboard on this computer")
    commands = parser.add_subparsers(dest="command", metavar="command")

    def command(name, action, text=None):
        # Without a text it is for the installer and the services, and not listed.
        added = commands.add_parser(name, **({"help": text, "description": text} if text else {}))
        added.set_defaults(action=action)
        return added

    command("status", status, "version, address and state")
    command("update", update, "update to the newest release").add_argument("--version", help="this release instead of the newest")
    command("rollback", rollback, "go back to the version before").add_argument("--yes", action="store_true", help="do not ask")
    command("reset-password", reset_password, "clear the administrator password")
    remove = command("uninstall", uninstall, "remove the program and keep settings and data")
    remove.add_argument("--delete-data", action="store_true", help="also delete settings and data")
    remove.add_argument("--yes", action="store_true", help="do not ask")
    command("help", lambda _a: parser.print_help(), "show this")
    first = command("install", install)
    for name in ("--receiver", "--location", "--country"):
        first.add_argument(name)
    first.add_argument("--port", type=int)
    first.add_argument("--yes", action="store_true")
    command("helper", helper)
    command("recover", recover).add_argument("--boot", action="store_true")
    command("repair", lambda _a: repair(read_json(HERE / "backend/_build.json")["version"]))
    command("healthy", lambda a: sys.exit(not healthy(a.version))).add_argument("version")
    a = parser.parse_args(argv)
    if not a.command:
        parser.print_help()
        return
    if os.geteuid() and a.command != "help":
        raise SystemExit("Run this with sudo.")

    def stop(*_):
        raise KeyboardInterrupt
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGHUP, stop)
    os.umask(0o022)
    try:
        a.action(a)
    except Problem as exc:
        raise SystemExit(f"\n{exc}") from None
    except KeyboardInterrupt:
        raise SystemExit("\nInterrupted") from None


if __name__ == "__main__":
    main()
