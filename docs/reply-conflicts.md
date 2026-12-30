# Conflicting Mode S replies

Use the shadow diagnostic to investigate a local Beast recording. It runs an isolated receiver with a temporary database. The tool never changes addresses, acceptance, tracked altitudes or receiver statistics.

From the checkout root, with the backend environment and native decoder built, run

```sh
backend/.venv/bin/python tools/replay_reply_conflicts.py capture.beast --limit 2000000 --events conflicts.jsonl
backend/.venv/bin/python tools/replay_reply_conflicts.py capture.beast --limit 2000000 --baseline
```

Use a single receiver clock per input. Omit `--limit` to read the entire recording. Each invocation prints a JSON summary. Compare the decoder and quality totals and radar digest between runs. The optional events file contains aircraft addresses and requires a new filename. Keep it private. Frame numbers are one-based local Mode S inputs, including rejections and excluding synthetic MLAT and UAT markers.

## Reading the evidence

Only accepted, uncorrected DF0, DF4, DF16 and DF20 replies with native barometric validity and receiver timing participate. The detector considers competing addresses within six 12 MHz ticks (0.5 microseconds) in the same clock epoch and downlink format. Data before parity must match, or the entire frames must differ by at most four bits. This includes copies with a different altitude Q bit. A repeated payload alone does not identify a sender.

For each side the diagnostic looks for the preceding and following surveillance replies at that address. It excludes competing copies. Both references must be within two seconds, outside the coincidence interval, and agree with each other within 100 ft. DF17 is deliberately held out for independent checks.

| Per-frame verdict | Meaning |
| --- | --- |
| `suspect` | The altitude differs by more than 300 ft from both references, and the only competing reply agrees with its own references within 100 ft. |
| `supported` | The other side of that resolved pair. |
| `unresolved` | The copies compete, but evidence is missing, ambiguous or involves more than two candidates. |
| `outlier` | An altitude contradicts both references without a matching copy. The sender is unknown. |

Each resolved pair contributes one suspect and one supported frame. Count suspects for the number of resolved pairs. Unresolved counts are frames, including multi-way conflicts. Follow `copies[].frame` to see the competing address and altitude. The signed tick difference is relative to the current frame. Context alone does not prove misattribution. A false reading may agree with nearby traffic, and the same aircraft may legitimately change altitude.

Scoring uses overlapping two-second blocks with look-ahead. A clock epoch change flushes pending frames. Check `late` (more than 50 ms out of order), `overflow` (100,000 buffered frames), and `crowded` (skipped block due to more than 32 reports within six ticks) for missing coverage. Absent counters are zero. Do not use the diagnostic as an automatic rejection rule.

## Live monitoring

Set `REPLY_CONFLICT_MONITOR=true` in the backend environment and restart. It defaults to off and requires native Beast input (including hybrid mode). Receiver → Now shows counts since startup. The counters reset at restart. There is no automatic rejection or reassignment.

The decoder copies eligible replies to a queue of at most 8,192 entries. A background thread uses the same scorer as the offline tool. Expect about two to four seconds of receiver time before verdicts appear. Scoring needs later replies to advance the clock, so the last few seconds can remain pending when traffic stops. A full queue drops diagnostic samples and breaks altitude context at the gap. The original messages still follow normal processing.

`GET /api/history/receiver/reply-conflicts` returns aggregate counters and worker health. The update time indicates when the worker processed input. Check dropped, late, crowded and overflow counts and errors before interpreting a quiet period. Worker errors can discard pending context. The monitor stores no history on disk and exposes no wire bytes or aircraft identifiers.
