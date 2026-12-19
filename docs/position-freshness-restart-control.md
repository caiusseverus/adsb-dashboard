# Position expiry and worker restart: separate controls

This test changes no dashboard settings or production code. It exercises an isolated Go worker engine with a generated, fixed-site fixture. It does not use a recording, locate a site or measure field performance.

```sh
cd radar-core
go test ./cmd/radar-core -run '^TestPositionFreshnessVersusColdRestart$' -count=10 -v
```

**Read the experiment in two directions.** On each `restart=` output line the only changed input field is the position expiry (15 vs 30 seconds); the configured worker cache ceiling remains 30 s in both arms. Between lines, keep the expiry column fixed to compare no restart (`-1`), a cold worker restart in dense position traffic (60 s), and a cold restart as position updates become sparse (100 s). All six arms reuse the same ordered synthetic reply slice, source clock, position schedule and seed. The example is intentionally small: one lane, 12 stationary test aircraft, one 400-second interval. Gaps are in the **position fixes**; directed replies continue.

The normal worker event/position handlers, burst builder, lane analysis and output codec run in process. The fixture advances the normal idle-expiry poll (10 ms) on synthetic time before handling events at the same instant, including restart. A restart creates a new engine and restores the same configured site without resetting the upstream clock or manufacturing a new source fix. A cold restart discards anything still pending, but in this fixture both restarts are placed after the previous burst was due to close. The test captures and decodes all closed burst messages before discarding each engine. It checks four replies per emitted burst, no lost or split bursts in each worker segment, age bounds, the gained older-position count and reacquisition. The Go test does **not** launch the Python bridge, exercise explicit withdrawals, use a socket, restart an OS process, validate site fitting, or test host load.

The companion source-side test runs the production Python position publisher and decodes its actual output frames for native, host-receipt and readsb sources at both expiry settings:

```sh
cd backend
uv run pytest -q tests/test_radar_position_scheduling.py -k source_expiry_refresh
```

It checks inclusive expiry, refreshes that retain the original fix timestamp, exactly one withdrawal on the first stale scan and immediate admission of a genuinely new measurement. These are two component-level controls, not an end-to-end replay.

**Metrics.** `positioned` counts serialized `BURST_FIRED` outputs with a position and age; `olderThan15` counts how many of those ages exceed 15 s. The `bursts` denominator counts all emitted bursts and is reconciled with the worker counter. `ingress` counts replies seen by the handler; `fixesOffered` counts position-update calls and does not prove individual fixes were accepted or applied. `usableS` and `holdoverS` sample the normal sync payload before writer coalescing, once per synthetic second at the left edge of [0,400); short transitions between samples can be missed. `firstUsableS` is first sampled acquisition; `recoveryS` is time from restart to first sampled usable state, or -1 when not applicable/not seen. Recovery is meaningful only with a usable pre-restart lane, loss of usability on reset and an observed reacquisition (all checked here). Usability and holdover are separate worker fields; neither is inferred from counts.

**Baseline observation on private dev 13a277d with the corrected idle cadence, 25 repeated sets (150 arms):** every arm saw 4,800 directed replies, was offered 1,296 position updates and emitted 1,200 bursts. With or without restart, 960 of those bursts carried positions at 15 s; all 1,200 did at 30 s. In every pair the extra 240 positions had ages greater than 15 s. Sampled reacquisition at the 60 s restart took 21–22 s under either expiry. At the 100 s restart, it took 30–54 s at 15 s expiry and 30–33 s at 30 s expiry. These are observed ranges, **not thresholds or a recommended default**; sync results can vary even for identical input. A stationary aircraft fixture does not measure the positional error of reusing an old fix from a moving aircraft.

For a separate full-stack check, keep receiver-tick pacing, input digest, fresh initial store, worker build/configuration, restart offsets and settling identical within a pair. Record withdrawals, applied position ages at burst time, eligible/positioned/total bursts, distinct receiver epochs, drops and gaps, and the duration of each sync state through the full interval per track. Replay both policies at each restart schedule, including same-policy repeat controls; distinguish a Go worker restart from a receiver clock change. Do not treat a changed final track count or one positive synthetic comparison as evidence to change the 15 s default.
