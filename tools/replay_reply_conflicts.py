#!/usr/bin/env python3
"""Replay one local Beast recording through an isolated receiver and shadow diagnostic.

Use backend/.venv/bin/python tools/replay_reply_conflicts.py FILE [--limit N]
[--events NEW.jsonl]. Run --baseline separately for the uninstrumented receiver.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import sys
import tempfile
import time
from types import SimpleNamespace
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'backend'))


def replay(stream, limit, output, baseline):
    import aircraft_state as app
    from beast_clock import MLAT_TS_MARKER, UAT_TS_MARKER, TICKS_PER_S
    import decode_cffi
    from reply_conflicts import Reply, ReplyConflicts

    if not app._NATIVE_DECODE:
        raise RuntimeError('Build the native decoder with make -C backend/native')
    batch_replies = []

    class ObservedReceiver(app.AircraftState):
        def _decode(self, raw, signal, now, timestamp, **kwargs):
            # Only local Mode S inputs reach this replay. A valid native result
            # alone does not imply the ordered address check passed.
            decoded = kwargs['native_decoded']
            df = decoded['df']
            before = self._beast_accepted[df]
            event = super()._decode(raw, signal, now, timestamp, **kwargs)
            if self._beast_accepted[df] != before:
                reply = Reply.accepted(self._total, kwargs['timing_ref'], raw, decoded)
                if reply is not None:
                    batch_replies.append(reply)
            return event

    parser = decode_cffi.BeastParser()
    shadow = ReplyConflicts()
    radar = hashlib.sha256()

    def emit(events):
        if output is not None:
            for event in events:
                print(json.dumps(event, separators=(',', ':')), file=output)

    # Derive a reproducible replay clock from receiver ticks. A backward step
    # never advances local time. BeastClock handles epoch changes in the app.
    elapsed = 0
    previous = None
    count = 0
    last_minute = -1
    totals = dict(signal_measured=0, signal_missing=0, alt25=0, alt100=0)
    clock = SimpleNamespace(**vars(time))
    clock.time = lambda: 1_798_588_800 + elapsed / TICKS_PER_S
    clock.monotonic = lambda: 1000 + elapsed / TICKS_PER_S
    with patch.object(app, 'time', clock), patch.object(app.config, 'INGEST_MODE', 'beast'):
        state = app.AircraftState() if baseline else ObservedReceiver()
        while (limit is None or count < limit) and (chunk := stream.read(8192)):
            frames, _, _ = parser.parse_mode_s_chunk(chunk)
            local = [m for m in frames if m['timestamp'] not in (MLAT_TS_MARKER, UAT_TS_MARKER)]
            if limit is not None:
                local = local[:limit - count]
            if not local:
                continue
            count += len(local)
            end = local[-1]['timestamp']
            if previous is None:
                previous = local[0]['timestamp']
            step = (end - previous) % (1 << 48)
            if step < 1 << 47:
                elapsed += step
            previous = end
            for m in local:
                m.update(received_mono=clock.monotonic(), received_wall=clock.time(),
                         connection_generation=1, read_end_ticks=end)
            events = state.process_messages_batch([(m, None) for m in local])
            radar.update(repr(events).encode())
            # The batch lock has been released. No diagnostic result is ever
            # returned to the decoder, tracker, census or persistence layer.
            # The receiver retains just the last hour of completed rows.
            for row in state.receiver_minutes(last_minute):
                last_minute = row['ts']
                for key in totals:
                    totals[key] += row.get(key, 0)
            for reply in batch_replies:
                emit(shadow.add(reply))
            batch_replies.clear()
        emit(shadow.finish())
        current = state.receiver.quality.summary(True)
        for key in totals:
            totals[key] += current[key]
        return dict(inputs=count, decoder=state.get_beast_decode_stats(), quality=totals,
                    radar_sha256=radar.hexdigest(), diagnostic=None if baseline else shadow.counts)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('capture', type=Path)
    parser.add_argument('--limit', type=int, help='maximum local Mode S inputs')
    group = parser.add_mutually_exclusive_group()
    group.add_argument('--events', type=Path, help='write per-frame diagnostics to a new private file')
    group.add_argument('--baseline', action='store_true')
    args = parser.parse_args()
    if args.limit is not None and args.limit < 1:
        parser.error('limit must be positive')
    with tempfile.TemporaryDirectory() as tmp, args.capture.open('rb') as stream:
        os.environ.update(ADSB_ENV_FILE=os.devnull, ADSB_DATA_DIR=tmp, DB_PATH=str(Path(tmp) / 'replay.db'))
        if args.events:
            with open(args.events, 'x', opener=lambda p, flags: os.open(p, flags, 0o600)) as output:
                result = replay(stream, args.limit, output, False)
        else:
            result = replay(stream, args.limit, None, args.baseline)
    print(json.dumps(result, indent=2))


if __name__ == '__main__':
    main()
