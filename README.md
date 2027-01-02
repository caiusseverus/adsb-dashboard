# ADS-B Dashboard

A live web dashboard for your ADS-B receiver. It connects to readsb, dump1090-fa or any program with a Beast output, and shows what you receive now and what you received before.

- **Live**: aircraft heard now, with signal, altitude, speed, callsign and message rate
- **Map**: live map with [radar beams](docs/radar-beams.md), sky view, coverage, traffic flow, and wind and temperature aloft
- **Aircraft**: the fleet seen, notable sightings, emergencies and ACAS events
- **Receiver**: range, signal and reception, now and over time
- **Radar**: the radars heard, optional [Mode A/C site discovery](docs/mode-ac-radar.md), and aircraft without ADS-B located from Mode S replies
- **Settings**: receiver, alerts, watchlist, Chromecast, backups and updates

## Install

**Raspberry Pi OS or Debian, 64-bit, version 12 or 13**

```bash
curl -fsSL https://github.com/caiusseverus/adsb-dashboard/releases/latest/download/install.sh | sudo bash
```

**Docker**

```bash
curl -fsSL https://github.com/caiusseverus/adsb-dashboard/releases/latest/download/install-docker.sh | sh
```

**Dockge**: paste [docker-compose.yml](docker-compose.yml) into a new stack and deploy it.

There is nothing to edit. Open the address it prints and answer a few questions in the browser. Running the command again updates or repairs, and keeps your settings and data.

[INSTALL.md](INSTALL.md) has updating, going back, uninstalling, moving from an older installation, and help when something does not work.

> **Keep it on your home network.** Anyone who can open the dashboard can change its settings and delete its records. Only updating asks for a password. See [Security](INSTALL.md#security).

## Development

Needs [uv](https://docs.astral.sh/uv/), Node.js 20, Go 1.24 and a C compiler.

```bash
make -C backend/native                                                 # decoder
(cd radar-core && go build -o radar-core ./cmd/radar-core)             # radar worker
uv run --directory backend uvicorn main:app --reload                   # http://localhost:8000
(cd frontend && npm ci && npm run dev)                                 # http://localhost:5173
```

The backend builds the radar worker again at its start when the worker's source is newer. Run the decoder line again after pulling.

Tests: `uv run --directory backend pytest`, `go test ./...` in `radar-core`, and `node --test 'src/**/*.test.js'` in `frontend`.

- `backend/`: FastAPI and SQLite. `beast_client.py` reads the stream, `aircraft_state.py` keeps the aircraft, `main.py` sends them to the pages.
- `radar-core/`: a Go program that finds radars and locates aircraft from their replies.
- `frontend/`: React with CSS Modules.
- `packaging/`, `docker/`: packages, images, installers and updaters. A tag `v1.2.3` builds a draft release.

## Licence

[GPL-3.0-or-later](LICENSE). The decoder is based on [readsb](https://github.com/wiedehopf/readsb). Packages and images list the software they include in `THIRD_PARTY_NOTICES.txt`.
