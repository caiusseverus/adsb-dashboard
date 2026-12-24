"""Which version this is. A release build writes _build.json; a source checkout asks git."""
import json
import re
import subprocess
from pathlib import Path

_HERE = Path(__file__).resolve().parent
_RELEASE = re.compile(r"\d+\.\d+\.\d+(-rc\.\d+)?")


def _from_git() -> dict:
    def git(*args: str) -> str:
        try:
            return subprocess.run(["git", *args], cwd=_HERE, capture_output=True, text=True, timeout=10).stdout.strip()
        except (OSError, subprocess.SubprocessError):
            return ""
    commit = git("rev-parse", "--short", "HEAD") or None
    described = re.fullmatch(r"v?(.+)-(\d+)-g([0-9a-f]+)", git("describe", "--tags", "--long", "--match", "v[0-9]*"))
    if described:
        base, ahead, _ = described.groups()
    else:
        base, ahead = "0.0.0", git("rev-list", "--count", "HEAD") or "0"
    # Never a release's own name, even on its commit: these files may have been changed.
    return {"version": f"{base}-dev.{ahead}" + (f"+g{commit}" if commit else ""), "commit": commit, "built": None}


def read() -> dict:
    try:
        build = json.loads((_HERE / "_build.json").read_text())
        return {"version": str(build["version"]), "commit": build.get("commit"), "built": build.get("built")}
    except (OSError, ValueError, KeyError):
        return _from_git()


BUILD = read()
VERSION: str = BUILD["version"]
PACKAGED: bool = (_HERE / "_build.json").exists()
IS_RELEASE: bool = PACKAGED and _RELEASE.fullmatch(VERSION) is not None
