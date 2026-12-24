#!/bin/bash
# Builds one package from the committed files:  packaging/build.sh <version> <arm64|amd64> <output folder>
# Needs git, uv, go and node. Either processor type can be built on the other: nothing built here is run.
set -euo pipefail
[[ $# == 3 ]] || { sed -n 2,3p "$0"; exit 1; }
VERSION=$1 ARCH=$2; mkdir -p "$3"; OUT=$(cd "$3" && pwd)
PYTHON=3.13.12 ZIG=0.15.1 GLIBC=2.36   # GLIBC: that of Debian 12, the oldest system supported
case $ARCH in arm64) CPU=aarch64 ;; amd64) CPU=x86_64 ;; *) echo "arm64 or amd64" >&2; exit 1 ;; esac
[[ $VERSION =~ ^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.]+)?(\+[0-9A-Za-z.]+)?$ ]] || { echo "not a version: $VERSION" >&2; exit 1; }
REPO=$(cd "$(dirname "$0")/.." && pwd)
WORK=$(mktemp -d); trap 'chmod -R u+w "${WORK:?}"; rm -rf "${WORK:?}"' EXIT
APP=$WORK/adsb-dashboard-$VERSION; SRC=$WORK/src; mkdir "$APP" "$SRC"
git -C "$REPO" archive HEAD backend frontend radar-core packaging tools LICENSE | tar x -C "$SRC"

# Python and its packages
uv python install --install-dir "$WORK/uv-python" --no-bin "cpython-$PYTHON-linux-$CPU-gnu"
cp -a "$WORK"/uv-python/cpython-$PYTHON-linux-$CPU-gnu "$APP/python"
LIB=$APP/python/lib/python3.13; SITE=$LIB/site-packages
rm -rf "${SITE:?}" "${LIB:?}"/{test,idlelib,tkinter,turtledemo,ensurepip,lib2to3} "${APP:?}"/python/{include,share}
rm -rf "${APP:?}"/python/lib/{tcl,tk,itcl,thread,libtcl,libtk,pkgconfig}* "${APP:?}"/python/bin/{idle,pip,pydoc}* "${APP:?}"/python/bin/*-config
rm -f "${LIB:?}"/lib-dynload/_tkinter*
mkdir "$SITE"
uv export --quiet --directory "$SRC/backend" --frozen --no-dev --no-emit-project -o "$WORK/requirements.txt" > /dev/null
uv pip install --quiet --python 3.13 --target "$SITE" --python-platform "$CPU-manylinux_2_28" \
  --only-binary :all: --no-binary pymodes --require-hashes -r "$WORK/requirements.txt"
rm -rf "${SITE:?}/bin"
find "$SITE" -type d \( -name tests -o -name test \) -prune -exec rm -rf {} +
find "$SITE/pyModeS" -name '*.so' -delete   # only the plain Python version, whatever built it

# The dashboard
cp -a "$SRC/backend" "$APP/backend"
rm -rf "${APP:?}"/backend/{tests,data,native,.env.example,uv.lock,build_pymodes_cython.sh}
mkdir "$APP/backend/native" "$APP/radar-core" "$APP/frontend"
make -s -C "$SRC/backend/native" ARCH_FLAGS= \
  CC="uvx --quiet --from ziglang==$ZIG python-zig cc -target $CPU-linux-gnu.$GLIBC" 2> "$WORK/cc.log" || { cat "$WORK/cc.log" >&2; exit 1; }
cp "$SRC/backend/native/libdecode.so" "$APP/backend/native/"
(cd "$SRC/radar-core" && CGO_ENABLED=0 GOARCH=$ARCH GOOS=linux go build -buildvcs=false -trimpath \
  -ldflags "-s -w -X main.version=$VERSION" -o "$APP/radar-core/radar-core" ./cmd/radar-core)
if [[ -d ${NODE_MODULES:-} ]]; then ln -s "$NODE_MODULES" "$SRC/frontend/node_modules"; else (cd "$SRC/frontend" && npm ci --ignore-scripts --silent); fi
(cd "$SRC/frontend" && ADSB_VERSION=$VERSION npx vite build --logLevel warn)
cp -a "$SRC/frontend/dist" "$APP/frontend/dist"
if [[ -d ${STATIC_DATA:-} ]]; then cp -r "$STATIC_DATA" "$APP/static_data"; else
  mkdir -p "$SRC/backend/data" "$APP/static_data"
  uv run --no-project "$SRC/tools/fetch_airports.py"; uv run --no-project "$SRC/tools/fetch_coastline.py"
  cp "$SRC"/backend/data/{airports,coastline}.json "$APP/static_data/"
fi
cp -a "$SRC"/packaging/{manager.py,systemd,adsb-dashboard} "$APP/"; cp "$SRC/LICENSE" "$APP/"
printf '{"version": "%s", "commit": "%s", "built": "%s"}\n' "$VERSION" "$(git -C "$REPO" rev-parse --short HEAD)" \
  "$(date -u +%Y-%m-%dT%H:%M:%SZ)" > "$APP/backend/_build.json"

uv run --no-project --python 3.13 "$SRC/packaging/licences.py" "$SITE" "$SRC/radar-core" "$SRC/frontend" "$APP/THIRD_PARTY_NOTICES.txt"

# Everything compiled must be for this processor.
wrong=$(find "$APP" -type f \( -name '*.so' -o -name '*.so.*' -o -name radar-core -o -name python3.13 \) -exec file {} + \
  | grep ELF | grep -v "$([[ $ARCH == arm64 ]] && echo 'ARM aarch64' || echo 'x86-64')" || true)
[[ -z $wrong ]] || { echo "built for another processor:" >&2; echo "$wrong" >&2; exit 1; }

# The program folder is read-only, so Python's cache is made now and never checked against file times.
find "$APP" -name __pycache__ -prune -exec rm -rf {} +
uv run --no-project --python "$PYTHON" python -m compileall -q -j 0 --invalidation-mode unchecked-hash -s "$APP" \
  "$APP/python/lib" "$APP/backend" "$APP/manager.py" > /dev/null
chmod -R u+w,go-w,a+rX "$APP"
FILE=adsb-dashboard-$VERSION-linux-$ARCH.tar.gz
tar c --owner=0 --group=0 --numeric-owner --sort=name -C "$WORK" "adsb-dashboard-$VERSION" | gzip "-${GZIP_LEVEL:-9}" > "$OUT/$FILE"
echo "$OUT/$FILE $(du -h "$OUT/$FILE" | cut -f1), unpacked $(du -sh "$APP" | cut -f1)"
