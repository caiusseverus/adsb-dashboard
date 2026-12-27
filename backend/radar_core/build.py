"""Keep the worker of a git checkout as new as its source."""
import logging
import os
import shutil
import subprocess
from pathlib import Path

log = logging.getLogger(__name__)


def rebuild_if_old(binary: str) -> None:
    """Build the worker again when the checkout it lies in has newer source, as after a pull or a merge.

    An old worker runs without complaint but lacks what was added since: the aircraft locator then waits for ever.
    Releases and packages are not checkouts, and are left alone."""
    built = Path(binary)
    source = built.parent
    if not (source.parent / ".git").exists() or not (source / "go.mod").exists() or not built.exists():
        return
    files = [source / "go.mod", source / "go.sum", *(f for f in source.rglob("*.go") if not f.name.endswith("_test.go"))]
    if max(f.stat().st_mtime for f in files if f.exists()) <= built.stat().st_mtime:
        return
    go = shutil.which("go")
    if go is None:
        log.warning("radar-core is older than its source and Go is not installed to build it: "
                    "radar and aircraft location may not work")
        return
    log.info("radar-core is older than its source: building it, which can take a minute")
    fresh = built.with_name(built.name + ".new")
    try:
        subprocess.run([go, "build", "-buildvcs=false", "-o", str(fresh), "./cmd/radar-core"],
                       cwd=source, check=True, capture_output=True, text=True, timeout=600)
        os.replace(fresh, built)
    except (OSError, subprocess.SubprocessError) as error:
        fresh.unlink(missing_ok=True)
        log.warning("radar-core is older than its source and could not be built: %s",
                    (getattr(error, "stderr", None) or str(error)).strip()[-500:])
