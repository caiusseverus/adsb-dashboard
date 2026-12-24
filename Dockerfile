# The builders run on this computer's own processor and build for the image's.
FROM --platform=$BUILDPLATFORM node:20-slim AS pages
WORKDIR /build/frontend
COPY frontend/package.json frontend/package-lock.json ./
RUN npm ci --ignore-scripts
COPY frontend/ ./
ARG VERSION=
RUN ADSB_VERSION=$VERSION npm run build

FROM --platform=$BUILDPLATFORM golang:1.24.2-bookworm AS radar-core
WORKDIR /build/radar-core
COPY radar-core/go.mod radar-core/go.sum ./
RUN go mod download
COPY radar-core/ ./
ARG TARGETARCH VERSION=0.0.0-dev
RUN CGO_ENABLED=0 GOARCH=$TARGETARCH go build -trimpath -ldflags="-s -w -X main.version=${VERSION:-0.0.0-dev}" -o /out/radar-core ./cmd/radar-core

FROM python:3.13-slim AS python-packages
COPY --from=ghcr.io/astral-sh/uv:0.10 /uv /usr/local/bin/uv
RUN apt-get update -qq && apt-get install -y --no-install-recommends gcc libc6-dev make
WORKDIR /app/backend
COPY backend/pyproject.toml backend/uv.lock ./
ENV UV_PYTHON=/usr/local/bin/python3 UV_COMPILE_BYTECODE=1
RUN uv sync --no-dev --frozen --no-install-project && find .venv -path '*pyModeS*' -name '*.so' -delete
COPY backend/native ./native
# ARCH_FLAGS= leaves out this processor's own features, which another computer may not have.
RUN make -C native clean all ARCH_FLAGS=
COPY tools/fetch_airports.py tools/fetch_coastline.py /app/tools/
RUN mkdir -p data /app/static_data && python3 /app/tools/fetch_airports.py && python3 /app/tools/fetch_coastline.py \
    && mv data/airports.json data/coastline.json /app/static_data/

# What the image contains besides ours. It fails on a licence that nobody has looked at.
FROM --platform=$BUILDPLATFORM golang:1.24.2-bookworm AS notices
COPY --from=pages /build/frontend /build/frontend
COPY --from=radar-core /build/radar-core /build/radar-core
COPY --from=radar-core /go/pkg/mod /go/pkg/mod
COPY --from=python-packages /app/backend/.venv/lib/python3.13/site-packages /build/site-packages
COPY packaging/licences.py /build/
RUN python3 /build/licences.py /build/site-packages /build/radar-core /build/frontend /THIRD_PARTY_NOTICES.txt

FROM python:3.13-slim
WORKDIR /app
COPY --from=python-packages /app/backend/.venv ./backend/.venv
COPY backend/ ./backend/
COPY --from=python-packages /app/backend/native/libdecode.so ./backend/native/libdecode.so
COPY --from=python-packages /app/static_data ./static_data
COPY --from=pages /build/frontend/dist ./frontend/dist
COPY --from=radar-core /out/radar-core /usr/local/bin/radar-core
COPY --from=notices /THIRD_PARTY_NOTICES.txt ./
COPY LICENSE ./
COPY docker/entrypoint.sh /app/docker-entrypoint.sh
COPY docker/adsb-dashboard /usr/local/bin/adsb-dashboard

ARG VERSION= COMMIT= BUILT=
# Only the data, the backups and the update requests can be written by the dashboard.
RUN useradd --create-home --shell /bin/false adsb \
    && mkdir -p backend/data /run/adsb /backups /update/request /update/status \
    && chown adsb:adsb backend/data /run/adsb /backups /update/request \
    && printf '{"version": "%s", "commit": "%s", "built": "%s"}\n' "${VERSION:-0.0.0-dev}" "$COMMIT" "$BUILT" > backend/_build.json \
    && PATH=/app/backend/.venv/bin:$PATH python3 -m compileall -q backend/*.py backend/radar backend/radar_core \
    && (cd backend && .venv/bin/python3 self_test.py)
LABEL org.opencontainers.image.version=${VERSION:-0.0.0-dev} org.opencontainers.image.revision=$COMMIT \
      org.opencontainers.image.created=$BUILT org.opencontainers.image.licenses=GPL-3.0-or-later \
      org.opencontainers.image.source=https://github.com/caiusseverus/adsb-dashboard

ENV ADSB_INSTALLED_AS=docker PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
VOLUME ["/app/backend/data"]
EXPOSE 8000
USER adsb
WORKDIR /app/backend
# A new version may need a long first start to upgrade a large database.
HEALTHCHECK --interval=30s --timeout=15s --start-period=30m --start-interval=5s --retries=3 CMD ["adsb-dashboard", "ready"]
ENTRYPOINT ["/app/docker-entrypoint.sh"]
