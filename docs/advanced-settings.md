# Advanced settings

Everything most people need is in the app, under Settings. The lines below are for special cases and
fault finding. Each has a safe default. A change takes effect after a restart.

- **Raspberry Pi OS and Debian**: put them in `/etc/adsb-dashboard/dashboard.env`, then run
  `sudo systemctl restart adsb-dashboard`.
- **Docker**: add them under `environment:` in `docker-compose.yml`, then run `docker compose up -d`.

The Status page lists lines that have no effect.

## Port, files and network

| Setting | Default | What it does |
|---|---|---|
| `HOST_PORT` | 8000 | Port of the dashboard. |
| `DB_PATH` | `adsb.db` in the data folder | Database file. |
| `ADSB_DATA_DIR` | set by the installation | Data folder. With Docker, change the volume instead. |
| `CORS_ORIGINS` | `http://localhost:5173` | Other addresses that may change settings, with commas between them. Needed behind some proxies. |
| `SQLITE_SYNCHRONOUS` | NORMAL | `FULL` protects the last minutes better if the power often fails, with more disk writes. |

## readsb

| Setting | Default | What it does |
|---|---|---|
| `READSB_POLL_INTERVAL_S` | 1.0 | Seconds between readings of readsb's files. |
| `READSB_AIRCRAFT_JSON_PATH` | /run/readsb/aircraft.json | File for the position check in the developer tools. |
| `READSB_AIRCRAFT_JSON_URL` | from the receiver address | The same over the network. |

## Speed and memory

| Setting | Default | What it does |
|---|---|---|
| `PUSH_INTERVAL_S` | 1.0 | Seconds between updates to open pages. 2.0 saves work on a slow computer. |
| `WS_SEND_TIMEOUT_S` | 2.0 | A page that takes no update for this long is disconnected. |
| `SNAPSHOT_MODE_OVERRIDE` | automatic | `full`, `reduced` or `thin` updates. |
| `MEMORY_POLICY_ENABLED` | true | Keep less in memory when it runs short. |
| `QUEUE_PRESSURE_ELEVATED` | 200 | Waiting messages at which updates are reduced. 0 turns the level off. |
| `QUEUE_PRESSURE_HIGH` | 1000 | As above, second level. |
| `QUEUE_PRESSURE_CRITICAL` | 3000 | As above, third level. |
| `COMMB_DIAGNOSTICS` | true | Collect local Comm-B ambiguity and register availability on the native Beast decoder. Set to false to stop collecting and keep saved summaries until expiry. |
| `REPLY_CONFLICT_MONITOR` | false | Show [conflicting surveillance replies](reply-conflicts.md) on Receiver Now with native Beast input. Monitoring only. |
| `DECODE_BATCH_SIZE` | 16 | Messages decoded together. |
| `DECODE_BATCH_SIZE_MAX` | 128 | The most when messages are waiting. |
| `DECODE_BATCH_BACKLOG_THRESHOLD` | 64 | Waiting messages at which batches grow. |
| `REGISTRY_FLUSH_SECONDS` | 300 | Seconds between writes of the aircraft list. |
| `RARITY_RECALC_SECONDS` | 21600 | Seconds between recounts of rare types. |
| `RADAR_IID_WS_REBUILD_INTERVAL_S` | 5.0 | Seconds between updates of the radar codes. |
| `TIMING_WS_MAX_SENT_EVENTS` | 1000 | Most events in one update of the timing page. |

## What counts as current

| Setting | Default | What it does |
|---|---|---|
| `POS_FRESH_S` | 15 | Oldest position used for coverage, in seconds. |
| `ALT_FRESH_S` | 20 | Oldest altitude used for coverage, in seconds. |

## Radar

| Setting | Default | What it does |
|---|---|---|
| `RADAR_CORE_ENABLED` | true | Radar pages and locating aircraft. |
| `MODE_AC_SPACING` | 0 | Set to 1 for the optional hourly [interrogation spacing search](mode-ac-radar.md#optional-search-by-interrogation-spacing). Requires Mode A/C discovery. |
| `MODE_AC_TIMING_SHADOW` | 0 | Set to 1 for [diagnostic beam timing](mode-ac-radar.md) with a separate timing site file. Requires Mode A/C discovery. |
| `RADAR_CORE_MANAGED` | true | `false` if you run `radar-core` yourself. |
| `RADAR_CORE_BINARY` | the one supplied | Path of `radar-core`. |
| `RADAR_CORE_SOCKET` | /run/adsb/radar-core.sock | Its socket. |
| `LOCALISE_OBSERVATION_SOCKET` | beside the one above | Socket for aircraft location. |
| `RECORD_RADAR_PLACES` | true | Work out where radars are from their pulses while aircraft location is on. They are shown on the Radar page, and used for radars without a pin unless that is switched off in Settings. |
| `RECORD_PAIR_PLACES` | true | Also work out where radars are from aircraft that answer the same pulse. This needs no repeating pulses, but at least three radars and a few hours of busy traffic. Shown and used as the places above, for radars that have none of those. |
| `RADAR_CORE_STARTUP_TIMEOUT_S` | 15.0 | Seconds to wait for it at the start. |
| `RADAR_CORE_CONNECT_TIMEOUT_S` | 5.0 | Seconds to wait for a connection. |
| `RADAR_CORE_RECONNECT_DELAY_S` | 2.0 | Seconds before it connects again. |
| `RADAR_CORE_SYNC_MODE` | disciplined | How radar timing is followed. `reference` is the older method. |
| `RADAR_CORE_PULSE_SORTING` | on | Tell radars with the same code apart by their pulses. |
| `RADAR_CORE_SITE_FIT_FAMILIES` | on | Search for radars. |
| `RADAR_CORE_SITE_FIT_PATH` | empty | Write the search results to this file. |
| `RADAR_CORE_SITE_FIT_FAR` | on | Also search for radars further away. |
| `RADAR_CORE_SITE_FIT_LONG` | on | Also search longer stretches of quiet codes. |

## Fault finding

| Setting | Default | What it does |
|---|---|---|
| `DEBUG_LOG` | false | Everything in the log, each page request included. |
| `DEBUG_TOOLS` | false | Developer pages, open to anyone who can open the dashboard, and detailed radar figures. |
| `DEBUG_ENRICHMENT` | 0 | Log lookups of aircraft details: 1 for all, 2 for ACAS only. |
| `LIBDECODE_PATH` | the one supplied | Path of the native decoder. |
| `RADAR_CORE_DEBUG_LOG` | false | Radar messages in the log. |
| `RADAR_DIAGNOSTICS` | false | Extra radar diagnostics. |
| `RADAR_CORE_PPROF_ADDR` | off | Go profiles at this address. It has no login, so use only `127.0.0.1:6060` or similar. |
| `RADAR_CORE_MUTEX_PROFILE_FRACTION` | 0 | With the above: record one in this many lock waits. |
| `RADAR_CORE_BLOCK_PROFILE_RATE` | 0 | With the above: record waits, one for each this many nanoseconds. |
