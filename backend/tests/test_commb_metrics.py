import pytest

import commb_metrics as metrics
import config
from tests.test_flight_details import vertical_intent
from tests.test_live_values_expire import Receiver, ICAO, all_call, TICKS


def word(kind, candidates=0, top=0, skip=0, mask=0):
    return (1 << 48) | candidates | (top << 9) | (kind << 18) | (skip << 22) | (mask << 24)


@pytest.fixture
def collector(monkeypatch):
    monkeypatch.setattr(config, "COMMB_DIAGNOSTICS", True)
    monkeypatch.setattr(config, "INGEST_MODE", "beast")
    return metrics.CommBMetrics(True)


def test_exclusive_outcomes_and_all_pairs(collector):
    for w in [word(0, skip=1), word(0, skip=2), word(0, skip=3), word(2, 1), word(0),
              word(1, 224, 192), word(8, 192, 64), word(9, 128, 128), 0]:
        collector.add(20, ICAO, w)
    counts = collector.current.by_df[20]
    assert counts.outcomes == [3, 1, 1, 1, 1, 1]
    assert counts.missing == 1
    assert counts.skips == [1, 1, 1]
    assert counts.wins == [0, 0, 0, 0, 0, 1, 1, 0]
    assert counts.pairs == {(5, 6): [1, 0], (5, 7): [1, 0], (6, 7): [2, 1]}
    assert collector.current.by_df[21] == metrics.Counts()


def test_masks_in_wire_order_and_bit_changes(collector):
    assert metrics.COMPARABLE_BITS == {7, 9, 13, 16, 24}
    for kind, bit in [(5, 7), (7, 9), (8, 16), (9, 24), (10, 13)]:
        collector.add(21, kind, word(kind, 2))
        assert collector.current.addresses[kind][3] == 1 << (24 - bit)
    for mask in [0x800001, 0x800002, 0x800001]:
        collector.add(20, 7, word(4, 16, mask=mask))
    assert collector.current.addresses[7] == [3, 0x800003, 0x800000, 1 << 15]


def test_bounded_queue_and_distinct_address_overflow(collector, monkeypatch):
    monkeypatch.setattr(metrics, "_MAX_ADDRESSES", 1)
    collector.add(20, 1, word(2))
    collector.add(20, 2, word(2))
    collector.close(60, 15)
    first = collector.peek()
    for i in range(1, 7):
        collector.close(60 * i, 60)
    assert first.overflow and first.by_df[20].outcomes[1] == 2
    assert collector.lost_minutes == 1 and collector.peek() is first
    collector.ack(first)
    collector.ack(first)
    assert collector.peek().ts == 120


def test_summary_only_no_minute(collector, monkeypatch):
    monkeypatch.setattr(config, "INGEST_MODE", "readsb")
    collector.close(60, 60)
    assert not collector.available and collector.peek() is None


def test_local_acceptance_boundary(monkeypatch):
    r = Receiver(monkeypatch, "beast")
    c = r.state.receiver.commb
    if not c.available:
        pytest.skip("requires enabled native collector")
    r.hear(vertical_intent())  # no prior local confirmation
    r.hear(all_call())
    r.hear(vertical_intent())
    msg = dict(raw=vertical_intent(), signal=60, timestamp=int(r.mono * TICKS))
    r.state.process_messages_batch([(msg, "secondary"), (msg, None)])
    assert r.state.receiver.current.df[20] == 2
    r.wait(61)
    r.hear(vertical_intent())  # expired
    minute = c.peek()
    assert minute.by_df[20].wins[4] == 2
    assert minute.addresses == {ICAO: [0, 0, 0, 1 << 15]}
    assert not c.current.addresses
