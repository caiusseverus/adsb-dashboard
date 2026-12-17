# Local Beast TCP replay

Run from the backend directory in a disposable checkout with its dependencies installed:

```sh
uv run python run_beast_replay.py
uv run python run_beast_replay.py --python --chunk-size 7 --batch-size 1
uv run python run_beast_replay.py /path/to/capture.beast.gz --bytes-per-second 100000 > replay.json
```

Without a capture, the script generates a small fixture containing malformed framing bytes, escaped signal bytes, a Mode A/C frame, a late altitude, an invalid CRC and a valid frame after it. Correct baseline on the altitude-guarded build: 136 bytes, 4 malformed bytes, 1 filtered Mode A/C frame and 5 Mode S frames. Of those 5, 4 decode successfully, 1 is rejected and none are dropped; aircraft `40621D` keeps 35,000 ft. Check the reported parser and decoder to confirm native code was available. `--python` forces both fallbacks.

A raw or gzip-compressed Beast byte stream is sent via localhost TCP into the dashboard's actual Beast client, frame queue and decoder thread. The script isolates its DB, does not start dashboard services, and reports a hash of the uncompressed capture, revision, settings, decode counts and queue drops. At the end, offered Mode S frames must match decoded (accepted plus rejected) plus queue drops. Socket writes are not a guarantee of read fragmentation. Partial trailing bytes are not decoded as frames.

Use identical input hashes, build dependencies, host and arguments on both revisions. Enter receiver coordinates if position handling is under test. Default replay is accelerated; byte pacing controls host delivery speed and does not reconstruct the capture's original socket arrival timing. The elapsed time is a coarse end-to-end diagnostic, not a sustainable throughput benchmark. Go radar-core, other feeds, WebSocket/API load, operating-system/allocator profiling and long-run saturation measurements need separate tests.
