# Offline Beast ingestion stress controls

This complements the A01 paired replay. It runs a finite **synthetic**
capture through the production Beast TCP parser, frame FIFO, decoder
thread, DF11 FIFO and worker-dispatch thread. The last callback is a
local counting sink. It does **not** run the Go solver, capture live
traffic, or test the dashboard rate chart. The separate reconnect test
exercises the actual Python IPC sender/reader over private unnamed
sockets. No pathname socket, receiver, application server or deployment
is required.

From the repository root (use the backend's configured Python environment):

```bash
python tools/beast_ingestion_stress.py --mode python
# Optional: build the checkout's C library locally, then require native
make -C backend/native install
python tools/beast_ingestion_stress.py --mode native

PYTHONPATH=backend python -m pytest -q \
  backend/tests/test_beast_ingestion_stress.py \
  backend/tests/test_radar_core_reconnect.py \
  backend/tests/test_beast_parser_limits.py \
  backend/tests/test_ingestion_shutdown.py
```

The CLI starts a fresh process for each arm, with an isolated temporary
database, the radar-core worker disabled, and a private TCP server on
loopback. Both parser and decoder mode are checked. An explicit
`--mode native` cannot silently fall back. The pytest variant is skipped
if the C library isn't built. Existing parser reconnect tests additionally
cover a half-escaped stale frame, exact fresh order and the discarded-byte
counter in both parser modes using a scripted reader.

## Scenarios and checks

All four arms use exactly the same capture bytes and receiver ticks.
The default 16 primary groups and one recovery group give 102 offered
Mode S frames (including 17 intentional rejects), 17 skipped Mode A/C
frames, and four deliberately malformed bytes. IID 0 is an address
acquisition control; the validated directed DF11 denominator in the
lossless arms is 34. An independent frame/reply oracle is built from
the fixture, not from the decoder. `--groups` is limited to 3–48.

| Arm | Injection | Default expected accounting |
|---|---|---|
| Steady | Timer-paced writes, including split escapes | 102 admitted, 85 accepted / 17 rejected, 34 directed; no queue drops |
| Burst | Same timed frames delivered back-to-back in a large TCP write | Same accepted/rejected counters and exact frame, DF11 and mapped-order digests |
| Decoder choke | The real decoder is gated before its first FIFO get; seven frames fit, then the consumer is released and a recovery group follows | 102 offered, 13 admitted / 89 frame drops, four directed (no DF11 FIFO drops) |
| DF11 choke | Decoder runs normally; the DF11 consumer is gated before its first get until the three-item queue fills and the first phase is offered | No decoder drops; 34 DF11 offered, five admitted / 29 drops (14 IID 7, 15 IID 8) |
| Worker reconnect (pytest) | Hold reconnection while five stale events are offered to a three-event FIFO; admit fresh traffic on generation 2 before the sender resumes | Two capacity drops, three stale queued discards, one stale pending position discarded, two fresh radar replies in exact wire order with epoch 1, no worker write failure |

Gates use events or observed state predicates; elapsed deadlines bound
failure, they do not decide whether a drop is expected. On every arm,
offered = admitted + admission drops; admitted = service dequeues +
documented shutdown discards; decoder service dequeues = accepted +
rejected. A successful control drains with zero shutdown discards and zero
final depth. For the two lossy arms the oracle compares the specifically
admitted first-phase prefix plus recovery traffic, not the full lossless
sequence. The socketpair control compares before/after counters to
distinguish capacity from stale discards, checks no stale replies before
startup/reseed, and verifies the fresh epoch. Do not add dropped frames
to dropped DF11 events: the stages count different populations.

The report records depth, residence duration from admission to dequeue
with its sample denominator, and parser/decoder/DF11 batch service time
descriptively. This is **queue residence**, not the production metric named
`queue_wait_ms` that also includes a consumer waiting idle for the next
item. The clocks use monotonic elapsed time for queue/service timing; the
capture clock is identical between arms. OS TCP reads can coalesce writes,
so the report records sender write calls and the largest observed parse
batch rather than asserting transport packet boundaries. The bounded
test-side meters and scheduling gates perturb CPU/service timings.
The intended loss and recovery controls are correctness checks, not
capacity recommendations, sustained throughput or Pi profiling.

In one shared-host control run of each parser/decoder mode, lossless
steady/burst delivered matching 34-event ordered digests, while the
largest parse batch changed from 6 to 96 frames. The observed burst frame
queue p95 residence was about 6.9 ms (Python) or 3.5 ms (native C), versus
about 0.15 ms in the respective steady run. These single-run measurements
illustrate burst sensitivity, not relative implementation speed.
Remaining separate checks include long eligible replay, Go IPC/solver
acceptance, CPU and RSS at sustained/peak load, and real Pi deployment
conditions. No rate smoothing or queue size defaults changed.

## Current source ownership (ingestion report C08/C09)

| Inbound source | Accepted per-aircraft counts and signal | Position and radar evidence |
|---|---|---|
| Primary Beast, non-MLAT | Updates per-aircraft `msg_count` and local rolling RSSI; input/receiver and decode drops are separate populations | Owns primary native receiver timing and directed DF11. In Beast mode, a confident fresh direct ADS-B position can support radar. Non-direct broadcasts are labelled and not radar truth. |
| Genuine frames on an auxiliary feed | Separate `forwarded_msg_count`; never updates the primary rolling RSSI | Can update aircraft display state and supply forwarded CPR in Beast mode; uses separate CPR source domain and no primary receiver timing/radar-position authority. |
| Synthetic MLAT (timestamp marker) | Separate `mlat_msg_count` and per-network diagnostics; not a direct RF sample | MLAT display fallback/diagnostics subject to current fusion policy; not direct radar position authority. |
| readsb JSON | `readsb_msg_count` and `readsb_signal` stay separate in hybrid; per-aircraft `msg_count` and displayed RSSI use readsb only in readsb-only mode | JSON owns hybrid displayed positions. Radar eligibility requires identified direct provenance and freshness; any date from JSON remains an estimated wall-time sample, never a native tick sample. |

This base already avoids adding overlapping readsb deltas into Beast's
per-aircraft `msg_count` in hybrid, and prevents auxiliary RSSI from
polluting the direct signal window. C08's remaining decision concerns
which source owns liveness and other fields when a primary and auxiliary
feed overlap, and what evidence proves two observations are the same
reception. Identical payloads alone do not establish this: repeated
DF11 and other legitimate replies would be lost. Existing display
fallback and separate source counters stay intact; no dedup policy is
introduced by this test work.
