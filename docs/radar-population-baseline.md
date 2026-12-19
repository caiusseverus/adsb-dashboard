# Sampled radar sync health: testing handoff

An opt-in companion, outside the dashboard. It reads the **displayed state** of a preselected population at repeated instants; it does not change a worker, find sites, rank individual tracks, or estimate position/clock accuracy. Output is one anonymous population summary. No daemon, config migration or additional Python packages. Python 3.10+.

## Run a baseline on the dashboard machine

1. Freeze the cohort of existing stable track database IDs **before** the run, independently of how well they sync today. Use a local JSON array of positive integers from the same database (example: `[11,24,83]`); do not use IID/display numbers. Avoid changing the file between comparable runs. No cohort IDs are included in results.
2. Start the helper against an already running local dashboard with the proper HTTP port. Only `127.0.0.1` is supported. Use a separate run for each known backend/worker restart, data store replacement, receiver change or host clock reset. No live machine has been exercised by this PR.
   ```sh
   python3 tools/radar_population_baseline.py --cohort cohort.json \
     --loopback-port 8000 --samples 720 --interval 10 --traffic > baseline.json
   ```
   This example samples for about two hours. Two polls are enough for a smoke check. It only GETs `/api/radar/tracks` and optionally `/api/stats`; adjust the port to your installation. The latter is a full dashboard snapshot and may add load on a Pi; omit `--traffic` if necessary. Live `--interval` must be below `--max-gap` to leave headroom for poll timing variation; raise the gap explicitly if sampling more slowly. Recovery coverage also needs a cadence comfortably below `--max-sync-age`. Responses are discarded after projection. No HTTP responses, IDs, reference aircraft, positions or sync model parameters are written to the result.
3. Check `polls`, `missing_track_polls`, `all.observed_fraction` and the absolute track-seconds **before** comparing usable fractions. An all-unknown report means the probe lacks evidence. Check the port and stable IDs; do not call it an outage. Record build/cadence/freshness/gap/cohort provenance separately. Compare daytime, quiet and busy periods on the same cohort. A two-hour run is not necessarily representative.

## Offline replay and tests

With `--input polls.ndjson` **no network is used**. Each line is one poll of the entire fixed cohort (larger population allowed) in one clock segment:

```json
{"elapsed_s":0,"aircraft_count":67,"tracks_response":{"tracks":[{"id":11,"sync":{"present":true,"usable":true,"holdover":false,"ts":8000,"age_s":0.2,"origin":{"generation":"4"}}}]}}
{"elapsed_s":10,"aircraft_count":65,"tracks_response":null}
```

Use monotonic elapsed seconds, not wall time. A failed poll is explicit null, a missing `aircraft_count` is unknown. A track-detail log with repeated rows or only fit events is **not** this input. Do not synthesise session coverage from it. Feed one known continuous capture segment per command, not concatenated restarts.

```sh
python3 tools/radar_population_baseline.py --cohort cohort.json --input polls.ndjson
python3 -m unittest discover -s tools -p test_radar_population_baseline.py
```

## Interpretation

- Denominator = fixed cohort size × monotonic span from first to last poll; no extrapolation before/after. Track-seconds partition into usable, holdover, unusable and unknown. A fresh explicit no-model sync from the worker is unusable; missing/stale telemetry is unknown. Holdover and active usable are separate.
- State duration is an **estimate** using the left-hand sample when both endpoints have fresh telemetry. A poll gap above `--max-gap` (default 20 s), missing endpoint, backwards worker timestamp or changed origin generation gives unknown dwell. Coverage stops when the left sample reaches `--max-sync-age` (15 s default); the rest is unknown. Repeating a worker timestamp for the same origin can't extend its freshness, even if a cached or replayed payload keeps reporting a small `age_s`. A missing poll or missing origin does not reset a known origin's age bound. Older updates from that same origin are treated as unknown until timestamps catch up with the latest observed update. Brief state changes between polls can be missed. No independent receiver uptime, pre-gate eligibility or live worker identity is established from these endpoints.
- Recovery = first **sampled** nonusable state after observed usable, to the first sampled return to usable on continuous observations of the same known origin. A track already unusable at the start is not a newly observed loss. Unknown intervals or origin changes censor ongoing episodes; so does the end of a run. Missing origin metadata can supply displayed dwell but not recovery. Check `recovery.eligible_fraction` and its underlying `eligible_track_seconds` and `unknown_track_seconds` before interpreting loss and recovery counts. An interval is eligible only when both endpoint states share a known origin and state coverage lasts for the whole interval. Zero losses with zero eligible time doesn't tell you whether losses occurred. Report completed **and censored** counts alongside the median of completed episodes; the median alone can be optimistically biased. Origin generation isn't a process/session ID; an unreported restart between polls can't reliably be detected.
- Traffic bands use `/api/stats.aircraft_count`, the receiver dashboard's total tracked aircraft (possibly combined sources). This is a coarse site-wide covariate, **not** the number of fresh directly-positioned aircraft observable by each radar. Traffic GET errors, skew of more than `--max-skew` (2 s), transitions between bands or long gaps are assigned to unknown traffic. The helper does not establish that reduced traffic caused an outage.
