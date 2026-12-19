# Raspberry Pi capacity check (offline only)

**Question:** can this Pi sustain the observed busy and quiet workloads at 1×, with
headroom, without queue loss or memory pressure? Do not infer machine capacity
from an accelerated replay, a short fixture, the number of tracks fitted, or
equal input counts alone. This test neither changes dashboard settings nor
measures site accuracy. It does not revisit the packed C/Python experiment.

## What to run

Use a spare/test Pi or a maintenance slot; do not run against a live receiver,
socket or database. An offline replay can saturate a Pi even in another checkout.
Use the [configured replay harness and setup instructions](https://github.com/caiusseverus/adsb-dashboard/blob/3ec55757b556df03e39270d9c82b76202b846ec9/docs/configured-radar-replay.md)
from public commit `3ec55757b556df03e39270d9c82b76202b846ec9`. It tests the
checkouts passed in, not the source in the tools directory. The harness
provides the process, queue and delivery measurements already; this branch adds
host-wide sampling **throughout** the job. The production dashboard stays untouched. Prebuild the required matching dependencies and tools on
the test Pi according to the linked instructions. No fallback from native mode,
socket failure or unavailable worker metrics should be treated as a pass.

Use synthetic or separately verified civil replay inputs. Keep raw per-arm
reports private: they can contain per-track evidence. Share only aggregate
host, transport and queue results if authorised.

Start with two clean private `dev` checkouts at the same commit for a noise floor
(the intended initial baseline is `13a277d7f06d0f266b8da6338b2856ed318e674f`).
Use the same capture/seed, pacing and options in each sequential arm.
First smoke-test a short clip. Then run separate representative busy and quiet
windows, ideally at least 30 minutes of receiver time after warm-up, at original
speed. Report actual window length and diversity of loads. If no busy
representative window exists, label capacity there untested. Repeat pairs
(`--runs 3` alternates order). Do not run two arms in parallel.

Example (replace paths; `OUTPUT_ROOT` must already exist on local storage
outside both tested worktrees, not on a memory-backed filesystem):

```bash
HARNESS=/path/to/pinned-public-checkout PY=/path/to/backend-venv/bin/python \
  BEFORE=/path/to/first-clean-private-checkout AFTER=/path/to/second-clean-private-checkout \
  OUTPUT_ROOT=/path/to/private-results WATCH_SECONDS=28800 \
  bash /path/to/private-test-checkout/tools/run_pi_capacity_check.sh \
  --capture /path/to/capture --receiver-file /path/to/receiver.json \
  --native-library /path/to/native-library.so \
  --pacing receiver-tick --group-ms 10 --runs 3 --settle 30 --timeout 4200 \
  --pair-period-fraction 0.01 --pair-site-km 12
```

The run card creates a fresh private directory and prints its path. It waits
for a real host sample before starting the replay and exits nonzero if the
replay fails, the sampler stops early or fails, or the output is incomplete.
It leaves diagnostics on disk even on failure.

The existing paired harness requires the two matching tolerances even for a
capacity-only run; they are descriptive replay matching settings,
not pass thresholds. Use identical diagnostics settings and add the appropriate
`--seed-tracks` and `--require-wire-output` options for the workload chosen as
described in the harness guide. The example assumes a capture under an hour;
size the **per-arm timeout** and **whole-job observer duration** for the real
window × both arms × repeat count plus builds and settling. Inspect the sample
timestamps for gaps even after a clean exit. If the replay or sampler failed,
timed out or left substantial sample gaps, say which interval lacks coverage;
never fill gaps with zeros.

## Record and interpret

| Evidence | What to report |
|---|---|
| Reproducibility | Pi model/RAM, architecture/kernel, power supply, cooling, governor, background load, harness and both checkout SHAs, build options, native library identity, input hash/duration and pacing, seed status and run order. Keep raw captures/config private. |
| Configured replay JSON | Check offered → admitted/decoded and sender → Go ingress; verify fresh final snapshots, drops and native errors per stage, reconnects, desired solver outputs and measured sender pacing. Keep per-arm process CPU **seconds** and peak RSS for Python and Go separate. Their individual peaks may occur at different times. Replay-arm Python CPU includes the file reader, receiver-tick pacing and sender bookkeeping as well as the decode/ingestion work. Treat it as whole-arm CPU, not production decoder-only CPU or directly available decoder headroom. |
| FIFO pressure | Input/stage peak depth and dequeued residence p95; sender enqueue-to-write age/depth. Distinguish service queueing from idle consumer waits. Do not add counts across different stages. The paired harness FIFO age sample is bounded; inspect sample count/scope before interpreting a percentile. |
| Sidecar | Header UTC anchors monotonic elapsed times. Report minimum Linux MemAvailable, swap in/out page-count **deltas**, near-peak temperature, CPU and gaps. CPU is host non-idle percentage across logical CPUs, excludes idle/iowait, and includes unrelated work. First/invalid intervals are null; swap already allocated is not evidence of current paging. Record firmware `vcgencmd get_throttled` before and after when available; distinguish current from since-boot flags and preexisting flags from new ones. Temperature alone cannot prove throttling or undervoltage. |
| Limits | Sidecar spans builds, arms and settling. A host peak is not an individual arm's result unless separately aligned. It does not collect hostnames, process lists, coordinates or raw network data. Missing sensors/fields are unknown. Peak sampled memory pressure or temperature can miss shorter transients. |

Use actual send span/rate against receiver-tick duration: a slow sender can
hide backlog. Dropped frames, incomplete publication, queue saturation,
unexpected data loss, paging, throttling, or load changes are findings to report,
not evidence of spare capacity. If relevant work/strict parity is unmeasured,
report descriptively; do not claim speedup. This test omits full production UI,
other feeds and long-term services. Capacity of a deployed system needs
separate evidence on that system; an x86 smoke run cannot establish Pi capacity.

Tests (Linux, Bash and Git): `python3 -m unittest discover -s tools -p 'test_pi_capacity_*.py'`.
