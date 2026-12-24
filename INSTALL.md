# Installing and updating

| | Systems | Processors |
|---|---|---|
| [Raspberry Pi and Debian](#raspberry-pi-os-and-debian) | Raspberry Pi OS 64-bit or Debian, version 12 or 13 | arm64, amd64 |
| [Docker](#docker) | Linux with Docker Engine 24 or later and Compose 2 | arm64, amd64 |
| [Docker Desktop](#docker) | macOS, and Windows from inside WSL 2 | arm64, amd64 |

32-bit systems and Debian 11 are not supported. Use the 64-bit Raspberry Pi OS, or Docker on another computer.

You need a receiver program with a Beast output, such as readsb or dump1090-fa. The usual port is 30005.

## Raspberry Pi OS and Debian

```bash
curl -fsSL https://github.com/caiusseverus/adsb-dashboard/releases/latest/download/install.sh | sudo bash
```

It needs 1.2 GB of free space. When it is done it prints the address. The first screen asks for your receiver, and optionally your location, home country and an administrator password. Everything can be changed later under Settings.

| Command | What it does |
|---|---|
| `sudo adsb-dashboard status` | Version, address, state and last update |
| `sudo adsb-dashboard update` | Update to the newest release |
| `sudo adsb-dashboard rollback` | Go back to the version before |
| `sudo adsb-dashboard reset-password` | Clear the administrator password |
| `sudo adsb-dashboard uninstall` | Remove the program, keep settings and data |
| `sudo adsb-dashboard uninstall --delete-data` | Remove everything |
| `journalctl -u adsb-dashboard -f` | Follow the log |

Data is in `/var/lib/adsb-dashboard/data`. The port and [advanced settings](docs/advanced-settings.md) are in `/etc/adsb-dashboard/dashboard.env`.

**Without questions**, for example:

```bash
curl -fsSL https://github.com/caiusseverus/adsb-dashboard/releases/latest/download/install.sh | sudo bash -s -- --receiver localhost:30005 --location 52.33,4.71 --country Netherlands --port 8000 --yes
```

`--version 1.2.3` installs a certain version. Each option can also be an environment variable: `ADSB_RECEIVER`, `ADSB_LOCATION`, `ADSB_COUNTRY`, `ADSB_PORT`, `ADSB_VERSION`, `ADSB_YES=1`.

## Docker

```bash
curl -fsSL https://github.com/caiusseverus/adsb-dashboard/releases/latest/download/install-docker.sh | sh
```

It puts a `docker-compose.yml` in `~/adsb-dashboard`, starts it and prints the address. It takes the same options, with `--dir` for another folder: `| sh -s -- --port 8080`.

**Dockge**: paste [docker-compose.yml](docker-compose.yml) into a new stack and deploy it.

What to enter as the receiver's address:

| | Receiver on the same computer | Receiver elsewhere |
|---|---|---|
| Linux, Dockge | `localhost` | Its name or IP address |
| Docker Desktop | `host.docker.internal` | Its IP address |

Chromecast works on Linux. On Docker Desktop it may not find your devices.

| In the folder with `docker-compose.yml` | What it does |
|---|---|
| `docker compose pull && docker compose up -d` | Update |
| `docker compose logs -f` | Follow the log |
| `docker compose exec adsb-dashboard adsb-dashboard reset-password` | Clear the administrator password |
| `docker compose down` | Stop and remove it, keep the data |
| `docker compose down -v` | Remove everything |

## Updating

Settings, Updates shows the version, looks for a new one once a day, and shows what is new. The daily check can be turned off there.

- **Raspberry Pi OS and Debian**: sign in with the administrator password and press **Update**. The dashboard restarts and is back within a few minutes.
- **Test versions**: once signed in, choose **Offer: Test versions too** to also get versions that come out before a release. They may have faults. With Docker this needs the button below; if the choice is missing there, run the installer again with `--with-updater`.
- **Docker and Dockge**: the page shows the commands. In Dockge, open the stack and press **Update**.
- **Docker with a button**: add `--with-updater` when installing, or run the installer again with it. This starts a second container that can use Docker, which **amounts to root access to that computer**. The dashboard itself does not get that access.

Before a new version opens the database, it makes a copy, so an update needs as much free space as the database. If the new version does not work, the old one and the copy are put back, and the page says why. What was received in between is lost.

**Going back later with Docker**, to version 1.2.3 for example:

```bash
docker compose stop
```
```bash
docker compose run --rm adsb-dashboard restore-database
```
```bash
echo ADSB_VERSION=1.2.3 >> .env && docker compose up -d
```

Remove that line from `.env` to follow new versions again.

## Moving from an older installation

**Raspberry Pi**: run the install command above. It moves your settings and data, lists settings that are no longer used, and keeps the old version until the new one works. If it does not, the old one is put back. Afterwards it says what you can delete.

**Docker and Dockge**: update as usual. Your compose file keeps working. The settings in it are copied into the dashboard once; after that, change them under Settings. The Status page lists lines that no longer have an effect.

## Security

Anyone who can open the dashboard can change its settings and delete its records, so keep it on your home network. Do not forward its port on your router. To use it away from home, use a VPN such as WireGuard or Tailscale.

The administrator password protects updating only. The dashboard uses plain HTTP, so choose a password that you use nowhere else.

Behind a proxy that changes the host name, settings may not save. Set [`CORS_ORIGINS`](docs/advanced-settings.md) to the address you open.

## When something does not work

**No aircraft**: use **Test connection** under Settings, Receiver. It says whether the address, the port or the receiver program is the problem.

**No range, coverage or radars**: enter your location under Settings.

**It does not start**: look in the log. `sudo adsb-dashboard status` shows the state and the last update.

**The port is in use**: install with `--port 8080`. On an existing installation, change `HOST_PORT` in `dashboard.env`, or in `.env` next to `docker-compose.yml`.
