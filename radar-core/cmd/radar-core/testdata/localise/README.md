# Aircraft localisation replay baseline

From radar-core run the portable regression with Go 1.24.

```sh
go test -count=1 -v -run '^TestLocalisationReplayBaseline$' ./cmd/radar-core
```

The synthetic inputs are invented. Each CSV is a separate receiver epoch in acquisition order. Fields are kind (r = DF11 reply, p = position), Unix seconds, receiver microseconds, raw numeric code, decimal aircraft address, optional dBFS, latitude and longitude. The saved catalogue is keyed by raw code.

| Epoch | Expected normal worker behaviour |
| --- | --- |
| 1 | II-7 has two 4 s radars with no distinguishing pattern. A positioned burst seeds both. II-9 has one lane at the same coordinates as radar 101. Its burst feeds that sole lane. An unlisted II-11 transmitter produces a closed burst with no lane. |
| 2 | Receiver time returns to 1,000 µs while wall time advances. A fresh engine sees the same address without the first epoch's position. One burst closes and no lane is fed. |

The final position in each file advances the clock to expire pending bursts. Combining both files without an epoch boundary must fail at row 10. This models a restart with two cold engines. It does not test automatic reset detection or independent attribution. No physical-site deduplication is expected from the baseline.

## Larger local inputs

Use absolute paths for LOCALISE_REPLAY_CSV and LOCALISE_REPLAY_RADARS. The test then runs the supplied single epoch instead of the synthetic pair. Use a private scratch directory for worker logs, which may contain aircraft identifiers. The example assumes Linux and GNU time. Run from radar-core.

```sh
set -eu
umask 077
scratch=$(mktemp -d)
inputs=$(realpath ../work/radar-site-fit)
go test -c -o "$scratch/baseline.test" ./cmd/radar-core
for run in 1 2; do
  env -i PATH="$PATH" GOMAXPROCS=2 \
    LOCALISE_REPLAY_CSV="$inputs/offline/cap1/replay.csv" \
    LOCALISE_REPLAY_RADARS="$inputs/replay/radars.json" \
    /usr/bin/time -f '%e %U %S %M' "$scratch/baseline.test" \
    -test.run '^TestLocalisationReplayBaseline$' -test.v > "$scratch/$run.log" 2>&1
  sed -n 's/.*baseline {/{/p' "$scratch/$run.log" > "$scratch/$run.json"
  test -s "$scratch/$run.json"
  tail -4 "$scratch/$run.log"
done
diff -u "$scratch/1.json" "$scratch/2.json"
```

Compare counts separately from wall seconds, user seconds, system seconds and peak KiB. Cycles are scheduled analysis passes. LaneSamples counts every configured lane at each pass, including cold start. UsableSamples applies the normal worker usability check. LaneFeeds counts placements, including multiple seeds for one burst. Frames are lane accumulator closures. Neither lane placements nor usable samples count independent sites or aircraft fixes.

The input clock is derived from receiver elapsed time plus the capture's initial wall anchor. The test checks relative alignment within 2 µs and advances the manual clock to absolute microseconds. This checks export consistency only. Fixed saved patterns, cold start, normal positions, no site search, no live IPC and no end-of-file flush. Use a continuous recording split at known clock discontinuities. No real receiver data is distributed with this fixture.
