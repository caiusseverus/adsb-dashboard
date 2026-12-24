"""Writes the notices of everything a package contains. Fails on a licence nobody has looked at.

Usage: licences.py <site-packages> <radar-core source> <frontend folder> <output>
"""
import json
import re
import subprocess
import sys
from email.parser import HeaderParser
from pathlib import Path

# All of these may be passed on together with a GPL-3.0-or-later program.
ALLOWED = [r"MIT\b.*", r"(new |modified |simplified |3-clause |2-clause |the )?BSD.*", r"0BSD", r"Apache.*", r"ISC.*",
           r"MPL[- ]?2.*", r"Mozilla Public License 2\.0.*", r"LGPL.*", r".*Lesser General Public.*",
           r"GPL-?(v)?3.*", r"GNU GPL v3", r"GNU General Public License v3.*", r"PSF.*", r"Python.*", r"HPND", r"MIT-CMU",
           r"Zlib", r"CC0-1\.0", r"Unlicense", r"BlueOak-1\.0\.0"]
# A copy of zaach/jsonlint, whose README has the MIT licence; the copy names none.
READ_BY_HAND = {"@mapbox/jsonlint-lines-primitives": "MIT"}
_FILES = re.compile(r"(licen[cs]e|copying|notice|authors)", re.I)


def allowed(licence: str) -> bool:
    parts = [p.strip(" ()") for p in re.split(r"\s+(?:AND|OR|WITH)\s+|[;,]", licence) if p.strip(" ()")]
    return bool(parts) and all(any(re.fullmatch(a, p, re.I) for a in ALLOWED) for p in parts if "exception" not in p)


def texts(folder: Path, pattern="*") -> list[str]:
    return [p.read_text(errors="replace").strip() for p in sorted(folder.glob(pattern)) if p.is_file() and _FILES.search(p.name)]


def python_packages(site: Path):
    for info in sorted(site.glob("*.dist-info")):
        meta = HeaderParser().parsestr((info / "METADATA").read_text(errors="replace"))
        short = [meta.get("License-Expression"), meta.get("License") if len(meta.get("License") or "") < 60 else None]
        classed = [c.split(" :: ")[-1] for c in meta.get_all("Classifier", []) if c.startswith("License ::") and c.count("::") > 1]
        licence = next((s for s in short if s and s != "UNKNOWN"), None) or "; ".join(classed)
        yield meta["Name"], meta["Version"], licence, texts(info, "**/*")


def page_packages(frontend: Path):
    lock = json.loads((frontend / "package-lock.json").read_text())
    for path, entry in sorted(lock["packages"].items()):
        folder = frontend / path
        if not path or entry.get("dev") or not folder.exists():
            continue
        about = json.loads((folder / "package.json").read_text())
        yield about["name"], about["version"], str(about.get("license") or READ_BY_HAND.get(about["name"], "")), texts(folder)


def go_modules(source: Path):
    listed = subprocess.run(["go", "list", "-buildvcs=false", "-deps", "-f", "{{with .Module}}{{if not .Main}}{{.Path}} {{.Version}} {{.Dir}}{{end}}{{end}}",
                             "./cmd/radar-core"], cwd=source, capture_output=True, text=True, check=True).stdout
    for line in sorted(set(filter(None, listed.splitlines()))):
        name, version, folder = line.split(" ", 2)
        found = texts(Path(folder))
        first = " ".join(found)[:4000]
        licence = "Apache-2.0" if "Apache License" in first else "MIT" if "Permission is hereby granted" in first \
            else "BSD" if "Redistribution and use" in first else "ISC" if "Permission to use, copy" in first else ""
        yield name, version, licence, found
    root = Path(subprocess.run(["go", "env", "GOROOT"], capture_output=True, text=True, check=True).stdout.strip())
    licence = root / "LICENSE"
    yield "Go", "", "BSD-3-Clause", [licence.read_text()] if licence.exists() else []


def main(site: str, go: str, frontend: str, out: str) -> None:
    parts = [("Python packages", python_packages(Path(site))), ("Pages", page_packages(Path(frontend))),
             ("radar-core", go_modules(Path(go)))]
    unknown, lines = [], ["ADS-B Dashboard includes the software below. Its own licence is in LICENSE.",
                          "Python itself is under the PSF licence: https://docs.python.org/3.13/license.html",
                          "Airports: OurAirports, public domain. Coastlines: Natural Earth, public domain."]
    for title, entries in parts:
        lines += ["", "=" * 78, title, "=" * 78]
        for name, version, licence, found in entries:
            if not allowed(licence):
                unknown.append(f"{name} {version}: {licence or 'no licence named'}")
            lines += ["", "-" * 78, f"{name} {version} ({licence})", "-" * 78, *found]
    if unknown:
        raise SystemExit("Look at these licences, then add them to ALLOWED:\n  " + "\n  ".join(unknown))
    Path(out).write_text("\n".join(lines) + "\n")


if __name__ == "__main__":
    main(*sys.argv[1:])
