# A13 / P03: radar status and DF11 admission

**Disposition:** shorten the status lock; keep the existing DF11 staging worker and both queue capacities. The direct callback exists only in the offline tests. This change does not alter clocks, the wire protocol, decoder admission, socket handling, or loss policy.

## What changed

`RadarCoreClient.stats()` captures counters and immutable copies of diagnostic samples under its existing statistics lock. It releases that lock before percentile sorts, outbound label sorting and recent-IID aggregation. Both queue-depth labels use the same reading. Status still samples the position queue independently under its own lock, and health/snapshot payload handling is unchanged. An update that arrives during reduction is reported on the next status call; it cannot change the captured counters or samples on the current response.

The copy still takes the admission lock. Each ordinary window and each outbound per-label window holds at most 4,096 samples, and recent IID drops at most 2,048. Known outbound labels are fixed by the running worker protocol; the existing diagnostic handling of unknown labels is preserved, so the copy does **not** impose a separate hard cap on arbitrary label cardinality. CPU/GIL contention and other lock owners also remain possible.

## Offline evidence

Run from the backend directory with normal dependencies (and the optional native decoder for its buffer ownership check):

```sh
uv run pytest -q tests/test_df11_handoff_probe.py tests/test_radar_status_snapshot.py
```

The tests send the same four CRC-valid Mode S frames through the real localhost Beast client and production decoder using seven-byte server writes. The staged variant runs the production radar worker. The experimental direct callback skips only the staging worker and FIFO; both use the same client admission and exact wire encoder. The probe checks MsgPack output in memory rather than claiming a full Python–Go socket test.

| Scenario | Observed result |
|---|---|
| Normal | Four accepted frames; IIDs 7 then 8 reach the wire with ICAO `40621D` at 1,000,000 and 2,000,000 receiver microseconds. Clock source, epoch, raw and bridged ticks are preserved; no duplicate or drop. |
| Sender capacity one | IID 7 retained and IID 8 counted as a sender loss. Both are still counted as observed. |
| Closed input | Both count as observed and lost to input closure; neither reaches the sender. |
| Offline reconnect | The reconnect purge drops both unsent replies and records the separate losses by IID. |
| Status reduction deliberately paused | Before this patch, both paths waited at sender admission. The staged decoder could still finish via its FIFO, while the experimental direct decoder stalled. After this patch both paths admit both DF11s and decode all four frames before status resumes. The returned status still reflects the earlier snapshot. |

The pause is a deterministic ordering probe, not a latency estimate. A separate frozen-clock comparison of the complete old and new status responses found equal values and scalar types for all 82 keys, ten outbound labels (including unknown), and empty defaults. In one alternating 32-run cloud microbenchmark, with 4,096 random samples per diagnostic window, median lock hold fell from 12.650 ms to 0.597 ms. Whole-call time was 12.657 ms vs 12.916 ms: the percentile work still happens, outside the admission lock. This is not a Raspberry Pi benchmark.

## What still blocks removing the worker

- The staging queue has 5,000 slots and the sender queue 2,000. Neither matching 2,000 nor summing to 7,000 proves loss-equivalent behaviour; scheduling, write stalls, reconnect purge and position/control priority change which frames survive. Set an explicit capacity policy and test conservation and FIFO wire order under paced, burst and write-stall scenarios before a production bypass.
- Verify bounded decoder/shutdown wait, pending controls and position priority, reconnect purge, and Go receipt across the actual socket. The test-only direct variant does not establish these.
- The native parser owns reused scratch buffers. The offline ownership test verifies a borrowed view changes on the next native parse, whereas the production bytes copy remains correct. Keep that copy until a separately tested ownership design replaces it.
- Use representative replay and Pi profiling before making a throughput or latency claim.
