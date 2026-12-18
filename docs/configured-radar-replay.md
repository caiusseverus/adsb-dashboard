# Configured paired radar-solver replay

This complements the parser/queue-only `paired_beast_replay.py`. Run it on
a POSIX host that supports Unix sockets with the project's Python dependencies
and matching Go toolchain installed. Use clean checkouts, the same
authorised capture, and the same private receiver and (optionally) radar
seed inputs for both arms. Nothing connects to a deployed receiver or
dashboard. Install the matching Go toolchain and populate its module
cache separately; this driver builds without toolchain/module downloads
or edits to module files. It builds each checkout's Go sources and creates a
new temporary socket and isolated backend process per arm. A one-shot
private scratch claim verifies that the socket/database paths are fresh
(including absence of stale symlinks) before importing the backend or
launching the worker, which would otherwise unlink its listen path.

This tooling does not add or alter production work counters. Some workers
(including the original public worker for this harness) do not publish the
versioned `replay_work` snapshot contract. Those runs can provide transport
and descriptive evidence, but strict semantic comparability must remain
unverified: do not derive substitutes from legacy counter names. A strict
run needs a compatible worker on both arms.

```sh
python tools/configured_radar_replay.py \
  --before /path/to/merged-dev --after /path/to/candidate \
  --capture /private/capture.beast.gz \
  --receiver-file /private/receiver.json \
  --pacing receiver-tick --group-ms 10 --settle 20 \
  --pair-period-fraction 0.01 --pair-site-km 12 \
  --native-library /path/to/shared/libdecode.so > configured-radar.json
```

The receiver file is a local JSON object with numeric `lat` and `lon`.
Do not share this file or the capture. Native mode requires matching
native source trees and uses the same provided library in both arms;
`--mode python` runs both parsers and decoders in Python. The optional seed
file is an array of complete `radar_tracks` rows in the schema understood
by both arms (including stable positive IDs and `recent_fits` encoded as
a JSON string); use the same independently established sites in both arms.
Do not start from a production database. Make separate seeded and
unseeded runs to distinguish the exercise of existing lanes from radar
discovery. A test of pin precedence needs deliberately differing fit and
pin coordinates and observed origin output, which this redacted report
does not certify.

## What it runs

- The shared Beast replay uses a real loopback Beast TCP connection and
  production parser/decoder, stage queue, and sender. The default uses
  complete escaped Beast records, grouped by receiver ticks (10 ms),
  preserving the exact bytes while following native timestamp pacing.
  This recreates a receiver-time cadence, not historic network arrival
  jitter. It supports ordinary Mode A/C/S and 48-bit wrap, does not
  advance the schedule for synthetic MLAT/no-clock timestamps, and needs
  a complete slice from one receiver clock generation. It rejects damaged
  framing; explicit `--pacing bytes --rate 50000` is available for such
  fixtures and is a different experiment. The ingest-only driver's
  defaults are unchanged.
- This driver adds the production configured Go worker and
  `RadarCoreClient` across its normal Unix socket, with live-style position
  publishing into the isolated worker. It retains the actual worker
  callbacks for site fits, radar sync, and clock lifecycle. Both arms
  set the same production diagnostic frame switch. Default `--diagnostics on`
  verifies it enabled; use `--diagnostics off` in a separate run to measure
  non-diagnostic workload. Repetitions and comparisons are within mode.
- Radar lists are refreshed on the production 60 s cadence using the
  production track/list objects. Track IDs are allocated in memory rather
  than writing fitted sites or pin history to a database. There is no
  persistence, UI, or deployment exercise.
- On completion the driver waits for sender event accounting and sends a
  fresh `all` snapshot request after the settle delay, using a small
  replay-only mailbox consumed by the normal sender thread. The observer
  matches the exact accepted response ID, refuses cached/stale results
  and requires the worker time to be at or after the request time on the
  same host. The final capture uses a separate `--final-snapshot-timeout`
  (45 seconds by default) because a startup request can prime the worker's
  30-second full-snapshot cache. Sender drain keeps its own timeout.
  Snapshot failures report the stage (startup, request, matching response,
  or fresh uncached response) without printing the private path.
  The real Go full snapshot primarily provides counters; it is **not** a radar track table.
  The complete current track table is assembled separately from the
  backend callbacks, held in a private subprocess pipe only, and matched
  without persisting or printing raw coordinates, aircraft IDs or pins.

Use a sufficiently long captured **and wall-clock** observation window to
exercise discovery and normal list refresh. The worker's discovery floor
includes a ten-minute observation span, burst counts and enough sweeps.
A 120-second unseeded clip can confirm transport but is not a meaningful
test of discovery. Settling time allows an analysis tick to run, but does
not signal that all discovery candidates finished; record what actually
arrived. Fresh processes use the same input bytes, evidenced by the
uncompressed hash, but scan, scheduling, queue latency, and snapshot
timestamps may differ. Run repeated pairs before attributing an output
difference to source changes.

## Read the report

- `selected_ingestion_parity` compares the existing redacted A01 semantic
  subset. The sender digest is taken after successful writes and uses
  ordered arrival μs (to .001 μs), IID and ICAO, not signal levels or full
  frame bytes. The final Go ingress count is checked against those sends.
  The worker counts ingress **before** epoch/clock rejection, and position
  writes have no per-fix Go acknowledgement.
- Reported pairs need a unique mutual candidate with the same IID,
  site separation within the supplied threshold, and period difference
  divided by the larger period within the supplied fraction. Tied and
  multiply plausible matches stay unresolved; database or list order
  never decides. These are comparison tolerances only, not fit acceptance
  cutoffs. The output shows distance between paired results, not their
  private sites, and real period, retained-fit metadata and sync status
  only when present. No external truth is inferred.
- `solver_exercise` distinguishes serialized `FRAME_READY`, `RADAR_SYNC`
  and `SITE_FIT` from dispatched frames and matched tracks.
  `semantic_comparability` is stricter: it checks the versioned Go full
  snapshot's actual accepted events, burst completions and completed lane
  frames; it separately counts the decoded wire payload events and their
  selected cardinalities (e.g. burst replies, positioned bursts, lane
  assignments, frame observations and fit evidence). Batch demarcation
  and periodic sync notification count do not define equal solver work.
- Strict comparability also requires matched settings, a compatible host
  runtime, no detected losses or clock rejection, more than empty/seed-only
  activity, and unique track matches with unchanged selected fit and terminal
  sync state. If lanes completed frames, at least one matched track must
  have observed usable lane quality; if fits were published, at least one
  matched track needs measured loss and retained fit evidence. An unseeded
  discovery run with no lane work need not have a sync observation.
  Site and period association uses the explicitly supplied
  matching tolerances. Diagnostic frames are not required with diagnostics
  off: the worker's independent completed-lane counter still applies. An
  actually observed zero is distinct from unsupported or absent telemetry.
  Older workers without the versioned counters are descriptive-only in this
  report; the historical `frames_emitted` field alone is not a measurement.
  In particular an archived arm without `replay_work` fails the strict
  gate even if its old counters and wire totals look similar. For a strict
  speed comparison use two revisions that support the same measurement
  contract, or apply equivalent, separately documented instrumentation to
  both arms before pinning their test commits. An older worker that never
  incremented lane completions needs a real counter, not just a schema
  marker. Such an experiment describes the instrumented revisions, not the
  untouched historical baseline.
- A default successful exit means the report was collected without the
  existing transport or requested-output failures. Intentional algorithm
  changes can generate a valid report with unequal work, and these results
  should not be labelled equal-work speed gains. For automation, add
  `--require-semantic-parity` to print the same JSON and exit 2 unless
  each repeat meets the stricter gate. This is selected observed-work
  parity, not independent accuracy, deterministic scheduler equivalence,
  per-fix Go acknowledgement, or a release/Pi performance certification.
- Test with independently labelled sites and held-out aircraft before
  interpreting error or availability as a model comparison. Do not use
  these host runs to estimate Pi performance.

The real entry point fails closed if Unix sockets are denied; it does not
substitute TCP, assume that worker reports exist, or treat a unit fixture
as end-to-end validation. For a deterministic test of the matching and
redaction gates, run
`python -m unittest discover -s tools -p test_configured_radar_replay.py`.

## Repeatable capture and Raspberry Pi run card

Use a **separate offline checkout and worker**. Disconnect the test from
production feeds or databases, keep capture/receiver/seed paths out of logs
and screen shares, and keep the redacted JSON private unless sharing it is
separately approved. Capture hashes detect unequal replay input; no receiver
configuration hash, receiver location, coordinates, identifiers of
aircraft, PID, hostname, raw wire records, or raw logs are reported by this
tool.

1. **Freeze the test.** Pin the exact baseline/candidate commits and record
   the tool commit. Use the same receiver file and separately freeze the
   optional independent seed table. An unseeded comparison exercises
   discovery; a seeded comparison measures configured lanes. Run them
   separately and avoid injecting a candidate fit as independent truth.
   Save one quiet and one busy complete captured window privately. Do not
   concatenate windows to cross receiver resets; sequence a reset/reconnect
   challenge separately with an explicit oracle if needed.
2. **Smoke-check transport.** On a Linux/Pi host that allows offline Unix
   sockets, run a short receiver-tick paced pair with `--runs 1`. Check
   both capture hashes, send/Go-ingress accounting, no loss/callback
   error, valid fresh worker snapshots and the same connection generation.
   It is valid for a short unseeded smoke run to show no solver output.
   The separate paired Beast tool can still exercise TCP, the decoder and
   staging when Unix sockets are blocked, but its sink is not Go output.
3. **Exercise the intended solver path.** Use `--runs 3` to obtain three
   fresh pairs; execution order alternates (baseline first, then candidate
   first). Choose a lasting window and settle time and record which wire
   kinds the scenario is designed to exercise. For configured lane tests
   use `--require-wire-output RADAR_SYNC` if sync is expected. For a
   discovery run that should produce a fit, use
   `--require-wire-output SITE_FIT`. For frame results, require
   `--require-wire-output FRAME_READY` (diagnostics must be on). For a
   configured seeded frame-and-sync scenario, use both the frame and sync
   requirements; for an unseeded discovery scenario use the fit requirement.
   Use diagnostics off as a different performance profile and do not require
   diagnostic frames there. The option is repeatable and tests
   nonzero **serialized Go messages** in both arms of every repeat. It
   does not assert that an output is correct. Missing required output
   produces the report and exits nonzero. For site accuracy use a
   separate independent civilian site check and held-out truth; this
   tool deliberately will not export locations.
4. **Keep Pi conditions equal.** Use the same device, OS image, Go/Python
   versions, compiler flags and native library, architecture, source
   feeds, diagnostic settings, duration, batch/chunk/capacities, pacing
   and settle. Do not run two arms together. Record whether thermals,
   cooling, power/undervoltage, CPU affinity/governor, supply and
   other tasks differ. The report snapshots available CPU affinity,
   reported frequency, governor and maximum thermal zone around each
   arm, but does not prove the machine stayed at that state. Check
   `effective_settings_comparison` too: it lists allow-listed runtime settings
   that match, differ or are unavailable. Unknown settings cannot certify
   equivalent workload, and equality does not imply identical code paths. On a Pi,
   verify throttling/undervoltage separately if the operating system
   exposes it. Run warm-up pairs separately and label them. Do not
   compare a Pi result to a cloud result as if they were paired.
5. **Read data before attributing a difference.** Compare actual sender
   rate, admitted/written input, acceptance/loss, per-channel wire
   observations and selected track results before interpreting
   performance. A different output mix changes the work done even if the
   input bytes agree. Empty output is explicitly `not_exercised`;
   one-arm output is a real difference, not a zero-versus-zero pass.
   Equal observed wire counts are reported independently.
   `same_selected_solver_output_work_all_pairs` requires matching selected
   semantics and available wire counts, at least one observed output kind,
   no loss, all allow-listed settings known and equal, and consistent
   reported architecture/kernel/Python/CPU availability. An observed CPU
   governor change also fails this check; unavailable governor is recorded
   as unknown. This is a minimum evidence check, not identity/accuracy
   equivalence or release certification. A deliberate overload/stall run is not a loss-free
   throughput comparison. Treat all numerical results as descriptive;
   tolerances/limits are for comparison and queue configuration, not
   newly approved acceptance thresholds.

The JSON contains `runs` and `pairs` with repeat indices, input/pacing
measurements and per-pair redacted track/wire results. `performance.summary`
has median/min/max and the number of observed samples by arm, including:

- Python parse-through-decoder-drain CPU, Python configured-arm CPU, and
  **separate** Go worker CPU. Configured timing includes startup, drain and
  settle through the requested snapshot; builds are outside it. Linux
  `/proc` high-water RSS and Go CPU read the owned process only. Missing
  process data is null, not zero.
- Input and staging queue peak/dequeue residence; sender queue p95 and
  enqueue-to-write age (not Go processing latency). Use the same
  instrumentation in both arms. These queue measurements are not
  network latency or an end-to-end accuracy oracle.
- Actual serialized `FRAME_READY`, `RADAR_SYNC` and `SITE_FIT` counts
  independently of worker counters or seeded track matches. A supported
  but unseen label is zero; an older client that cannot classify the
  label is unknown (null), not evidence of no output. Zero output can be
  an informative smoke result but cannot validate a solver job.

The following local checks do not stand in for configured IPC or Pi runs:

```sh
python -m unittest discover -s tools -p test_configured_radar_replay.py
python tools/paired_beast_replay.py --help
python tools/configured_radar_replay.py --help
```
