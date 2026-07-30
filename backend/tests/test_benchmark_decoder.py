import queue

from benchmark import make_pause_aware_decoder


class _FakeState:
    def process_messages_batch(self, batch):
        return [(123, 7, "ABCDEF", -20.5)] * len(batch)


def test_make_pause_aware_decoder_forwards_radar_events():
    msg_queue = queue.Queue()
    sentinel = object()
    radar_events = []

    msg_queue.put(({"raw": b"\x5d\xab\x12\x13\xb2\xb6\xc2", "signal": 0x15, "timestamp": 12}, None))
    msg_queue.put(({"raw": b"\x8d\x40\x0f\x06\x20\x22\x64\x69\xc5\xa3\xb1", "signal": 0x3A, "timestamp": 1}, None))
    msg_queue.put(sentinel)

    run = make_pause_aware_decoder(
        msg_queue,
        _FakeState(),
        sentinel,
        radar_event_sink=radar_events.append,
    )
    run()

    assert radar_events == [(123, 7, "ABCDEF", -20.5), (123, 7, "ABCDEF", -20.5)]
