# Finding radars with Mode A/C

Radar Finder can use a second connection to a Beast splitter to find radar sites even when there is no usable Mode S interrogator code. Results are static locations. They do not drive a live beam, identify an aircraft or contribute to a Plane Finder fix.

## Enable discovery

1. Use a Linux installation with the native Beast decoder and a saved receiver location. The configured Beast listener must accept independent commands on each connection and provide normal 12 MHz Beast timestamps, Mode S squawks and ADS-B positions. Beast and hybrid ingestion work. A readsb JSON feed alone lacks this timing.
2. Under Settings, enable **Find radars with Mode A/C (Beast splitter only)**. Save the change. This is a separate permission to send the `J` command on a new socket. Leave the primary connection's Mode A/C option off. Changing the listener address or port clears the discovery permission by default.
3. Open **Radar Finder → Radars**. Expand **Mode A/C** to check the incoming rates, memory, drops and solve status. The rates shown here belong to the second connection. The page refreshes this information every 30 seconds. If the A/C rate stays zero, check the splitter settings and receiver capability.
4. Allow at least 30 minutes of uninterrupted receiver time plus processing time. Sparse traffic can require much longer. Use **Source** to display both sources or just one. Select an A/C site to inspect the estimate, supporting aircraft, period, opposite rotation check, fit history and nearest confirmed Mode S site.
5. Check the estimated position on imagery. **Set satellite pin** saves a verified position for display. Clearing the pin restores the latest fit. Pins survive restarts and never influence the search.

Turning discovery off closes the separate socket and stops analysis. Stored results remain visible with their last observation times. A nearby Mode S site within 5 km is flagged for comparison. Its period, pin, code, beam timing and solver inputs stay independent.

## What counts as evidence

The worker matches repeated replies to a single plausible aircraft using non-common squawks observed within 30 seconds either side of the burst and independently timed positions within three seconds. It drops ambiguous matches and resets the observation window after clock discontinuities or disconnection. A raw A/C code alone cannot establish aircraft identity.

Every half hour it searches up to the last hour of observations for rotations from 2 to 13 seconds. It checks recurring turns, fits geometry, refines using pulse spacing with a rotation rate per five-minute block, and compares a second fit that gives those pulses higher weight. The two fits share evidence. Split-window separation measures repeatability and can underestimate location error. Forward and reverse counts are supporting observation pairs, which can include many observations of one aircraft. Weak, directionally ambiguous and inconsistent candidates are rejected. Limits on period peaks, harmonics and concurrent heads can miss real sites.

## Raspberry Pi operation

- The default is off. Enabling adds a full second Beast stream, about 82 kB/s in one busy local recording. A splitter may combine client demand at the hardware. Independent socket settings alone cannot establish whether the hardware loses Mode S replies. Compare primary message rates, ingestion drops, solver locks and responsiveness under similar traffic. Use a separate receiver to check for a hardware-wide change.
- The collector uses low scheduling priority and bounded buffers. It stops above a cumulative 15% of one CPU after the first 30 seconds. The fitter runs one job at a time with idle scheduling, single-threaded numerical libraries and regular pauses. Rotation fits have a 90 CPU-second soft limit and a 16-minute wall limit to accommodate throttling. Each process has a 512 MiB virtual address limit.
- The collector starts with 96 MiB above the larger of 512 MiB and 25% of RAM available. A high or critical Mode S queue blocks startup. Once running, the collector keeps its bounded history through temporary backlogs. High or critical queue pressure lasting 60 consecutive seconds stops it. High or critical memory pressure, missing available-memory data or less than 512 MiB available stops it immediately. These stops discard the observation window. A connection error retries after a minute.
- When a fit is due, the collector asks the dashboard for permission before taking a snapshot. Both memory and queue pressure must be normal with 192 MiB above the same baseline available. A deferred fit uses the latest observations when capacity returns. The Mode A/C panel shows the reason for a deferral or pause. During an active fit, pressure extends the pause after each 20 ms of fitter CPU from 45 to 180 ms. The normal cadence resumes once pressure clears. A long native call can delay the response. A collector shutdown also stops its fit. Disable discovery if the primary dashboard slows or drops messages.
- Normal collection retains 24 bytes per mature observation in memory. Timestamps retain full precision. Coordinates use 0.0000001° units and pulse gaps use the same 10 µs bins as the fitter. The fitter samples pulse-supported pairs first for strong seeds and preserves broader sampling for weak seeds. It evaluates bearings only for observations used by each refinement. The dashboard stores up to 64 candidates and 12 estimates per candidate in `mode-ac-sites.json` under its data directory, preserving pinned sites when space runs out. **Record 5 min sample** replaces `mode-ac.beast` there with up to five minutes or 32 MiB of mixed raw traffic. Treat it as receiver data containing aircraft identifiers and positions. The recording is optional.

### Optional search by interrogation spacing

This experimental search is off by default. Set `MODE_AC_SPACING=1` in the backend process environment before startup to enable it alongside normal Mode A/C discovery. Remove the variable and restart to disable it. The normal splitter permission is still required. There is no additional connection. Leave the flag unset during a trial of another build.

The worker looks for repeated intervals of 1 to 100 ms between individual replies attributed to the same aircraft. It checks four returns of the turning beam, locates each signature separately, then fits compatible signatures together. Only sites with at least 130 contributing aircraft, eight repeatable half-aircraft fits within 5 km, time halves within 8 km, a clear rotation direction and adequate held-out agreement against distant alternatives can enter the catalogue. A short observation window can miss a real radar. These experimental thresholds come from archived traffic. Check candidate locations independently.

Expand **Mode A/C** to see the retained reply count, previous search cost and up to 16 unconfirmed leads with rejection reasons. Leads stay off the map. Accepted sites use `spacing-v1`. An existing rotation match keeps its location and history and gains call spacings in the evidence panel. Spacing results never set a pin, update a Mode S solution or change an aircraft fix.

- The collector retains up to one hour or 3.2 million individual replies, whichever comes first. The additional packed data uses at most 61.1 MiB. It begins with normal pressure and 384 MiB available above the usual memory baseline. It releases this history when memory pressure rises or the reserve falls below 260 MiB.
- After one hour, the worker can request a separate spacing search at most once per hour. Rotation takes priority. Spacing waits for normal pressure, 480 MiB above the baseline, no active recording or fit and more than five minutes until the next rotation slot. A collection-only hold prevents either search from starting.
- The disposable worker targets 24 CPU seconds, with a 30 CPU-second soft limit and a four-minute wall limit. Dashboard pressure cancels this job at the next CPU check. A cancelled search leaves the rotation history intact unless the collector itself must stop. Memory and scheduling limits can prevent a spacing fit from running on a small Pi. Test responsiveness and Mode S health before leaving this enabled.

### Catalogue recovery and backups

A successful merge retires unpinned, single-observation sites after 30 days of newer observations. Two pinned sites stay separate. Existing split entries can rejoin on the first merge following an upgrade, provided one is an unpinned single observation with one compatible neighbour and no simultaneous observation. The catalogue uses durable atomic replacement. An unreadable or malformed file is preserved as `mode-ac-sites.json.corrupt-*` when detected by the catalogue reader. Review the warning and recover any pins from a known good backup.

Nightly and manual database backups include the Mode A/C catalogue when present. Restoring that database to the configured live path restores the sites and pins at first startup. A conflicting catalogue is kept as `mode-ac-sites.before-restore-*.json`. Older backups without a catalogue leave existing pins alone. Keep backups private since they contain receiver locations and notes.

### Measuring collection separately

After enabling discovery, send `PUT /api/radar/mode-ac/collection-only` with `{"enabled":true}` to hold future fits. The overview returns a top-level `collection_only` flag. A hold is refused if a fit has already been granted or started. Send `{"enabled":false}` to allow the next due fit on the same observation window. This control is temporary. Disabling discovery or restarting the dashboard clears it. The primary receiver settings are independent.

The worker status reports current resident memory in `current_rss_mb`, peak resident memory in `rss_mb` and the fitter peak in `solve_rss_mb`. These use Linux process-specific counters. Compare each peak separately because they may occur at different times. `throttled` shows when the collector has requested a slower active fit.

## Shadow location refinement

After a successful Mode A/C solve the dashboard also saves experimental estimates in `mode-ac-shadow.json` in the data directory. The file is local to this installation. It has no effect on map positions, pins, candidate matching, Mode S or Plane Finder. Collection alone produces no estimates.

Each catalogue ID retains up to 12 non-overlapping windows. The first accepted fix starts the history. A rolling solve that overlaps the last accepted window still updates the regular catalogue but contributes nothing to the shadow estimate. History survives restarts. A changed receiver location or fitting method starts a fresh history for the next detection. Existing catalogue fixes lack exact window bounds and are excluded.

After two accepted windows, `estimate` contains the median latitude and longitude and the median and maximum distances of the retained fixes from that position in kilometres. These distances measure agreement. Even a tight cluster can have a systematic error. The file stores summary positions, periods, aircraft counts and approximate window times, with no aircraft identifiers or raw messages. A failed shadow write leaves the normal catalogue intact.

## Experimental beam timing in shadow mode

This separate diagnostic is off by default. It estimates beam azimuth for up to four explicitly configured sites. No estimates are sent to the map, aircraft locator, Mode S solvers or site catalogue. The diagnostic has no automatic polling, extra receiver connection or continuous file writes.

For a controlled test on a build containing this feature, create `mode-ac-timing.json` in the application's data directory with the exact configured receiver coordinates and a small list of established sites. Example for the local reference receiver and two verified heads

```json
{
  "receiver": [51.5, 0.0],
  "sites": {
    "Boscombe Down": {"lat": 51.147359741477565, "lon": -1.755305240386932, "period_s": 7.4768},
    "Doullens": {"lat": 50.19561449436113, "lon": 2.450141632014131, "period_s": 10.0797}
  }
}
```

Set `MODE_AC_TIMING_SHADOW=1` in the backend process environment before starting it. Normal Mode A/C discovery must also be enabled. The worker reads the file on its first timing grant. Restart the side worker after changing the file. Remove the environment variable and restart the backend to disable timing. These steps are for a separate experiment and should stay out of any comparison already in progress.

Read `GET /api/radar/mode-ac/timing-shadow` on demand. An empty `beams` object means no usable timing. Each azimuth is clockwise from north at the snapshot's `receiver_s`, relative to `origin_ticks` at 12 MHz. For another instant in the same receiver epoch, add elapsed receiver seconds times `rate_deg_s` and wrap at 360°. The nominal period supports comparison with fixed rotation. The estimated age includes time since calculation and observed receiver progress, but cannot measure upstream buffering. Avoid extrapolating on the display clock. The response also gives support, last observation time and median inlier residual. These describe consistency and do not prove transmitter identity.

The worker waits for prior squawks and positions, repeated rotations and a consistent phase across 30 seconds. Allow at least 80 seconds after starting. Timing stops during collection-only operation, recording, fitting and pressure deferrals. A missed ten-second interval or clock reset clears the timing history at the next update. The endpoint hides estimates after ten seconds without receiver progress or 30 seconds since the last contributing observation. Errors or a timing update using more than 75 ms of thread CPU disable further timing work for that worker lifetime. Discovery remains subject to its existing safeguards.
