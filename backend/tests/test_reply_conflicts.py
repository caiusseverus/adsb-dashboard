"""Shadow decisions must depend on receiver time and independent surrounding replies."""
import pytest

from beast_clock import TICKS_PER_S as S
from reply_conflicts import Reply, ReplyConflicts


def report(frame, tick, addr, feet, raw='20000420f9b020', epoch=0):
    return Reply(frame, epoch, tick, addr, feet, bytes.fromhex(raw))


def run(*rows):
    observer = ReplyConflicts()
    events = []
    for row in rows:
        events.extend(observer.add(row))
    events.extend(observer.finish())
    assert observer.finish() == []
    assert len(events) == len({e['frame'] for e in events})
    return events


def pair(t, delta=3, alt_a=1000, alt_b=2500):
    return [
        report(1, t-S, 1, alt_a),
        report(2, t-S+20, 2, alt_b),
        report(3, t, 1, 2500),
        report(4, t+delta, 2, 2500, '20000420f9b820'),
        report(5, t+S, 1, alt_a),
        report(6, t+S+20, 2, alt_b),
    ]


@pytest.mark.parametrize('delta', [-6, 0, 3, 6])
def test_parity_only_pair_in_either_arrival_order(delta):
    events = run(*pair(2*S, delta))
    assert {e['frame']: e['verdict'] for e in events} == {3: 'suspect', 4: 'supported'}
    assert all(e['pair'] and e['copies'][0]['payload_equal'] for e in events)


def test_q_flip_and_multiple_blocks():
    # Pair straddles a scoring boundary. Its second reference is exactly 2 s away.
    t = 2*S - S//20 - 1
    events = run(
        report(1, 0, 1, 18700),
        report(2, 1000, 2, 17850),
        report(3, t, 1, 19700, '02c18ba2e7e05a'),
        report(4, t+3, 2, 17850, '02c18bb2e7e45a'),
        report(5, t+S, 1, 18700),
        report(6, t+3+2*S, 2, 17850),
        report(7, 10*S, 3, 5000),
    )
    assert [(e['verdict'], e['increment']) for e in events] == [('suspect', 100), ('supported', 25)]
    assert all(e['copies'][0]['q_changed'] for e in events)


@pytest.mark.parametrize('rows', [
    pair(2*S, alt_a=2500),  # both consistent
    pair(2*S, alt_b=1000),  # both contradict
    pair(2*S)[1:],          # first anchor unavailable
    pair(2*S)[:-1],         # capture ends early
    pair(2*S, alt_a=2200),  # exactly 300 ft is inconclusive
    pair(2*S, alt_a=2300),  # inside uncertainty band
])
def test_abstain_without_clear_direction(rows):
    assert [e['verdict'] for e in run(*rows)] == ['unresolved', 'unresolved']


def test_outlier_alone_is_not_an_attribution():
    event, = run(*pair(2*S, delta=7))
    assert event['verdict'] == 'outlier' and not event['pair']
    assert event['before'] == event['after'] == 1000
    assert not run(report(1, 0, 1, 1000), report(2, S, 1, 2500), report(3, 2*S, 1, 1200))
    assert not run(report(1, 0, 1, 1000), report(2, 2*S+1, 1, 2500), report(3, 3*S, 1, 1000))


def test_three_addresses_or_epoch_change():
    rows = pair(2*S)
    events = run(*rows[:4], report(7, 2*S+2, 3, 2500), *rows[4:])
    assert len(events) == 3 and all(e['verdict'] == 'unresolved' for e in events)
    assert not run(report(1, S, 1, 1000), report(2, S, 2, 2500, epoch=1))


def test_late_and_unrelated_frames():
    observer = ReplyConflicts()
    assert not observer.add(report(1, S, 1, 1000))
    assert not observer.add(report(2, 0, 2, 1000))
    assert observer.counts['late'] == 1
    assert not run(report(1, S, 1, 1000), report(2, S, 1, 1000))
    assert not run(report(1, S, 1, 1000), report(2, S, 2, 1000, '00000420f9b020'))
    assert not run(report(1, S, 1, 1000), report(2, S, 2, 1000, '200014a21e58b4'))


def test_observe_only_clean_timed_surveillance_altitudes():
    timing = (1, 4, 48)
    raw = bytes.fromhex('20000420f9b020')
    decoded = dict(df=4, addr=1, correctedbits=0, baro_alt=0)
    assert Reply.accepted(1, timing, raw, decoded).altitude == 0
    assert Reply.accepted(1, None, raw, decoded) is None
    for field in ({'df': 17}, {'correctedbits': 1}):
        assert Reply.accepted(1, timing, raw, decoded | field) is None
    assert Reply.accepted(1, timing, bytes.fromhex('20000050f9b020'), decoded) is None
    assert Reply.accepted(1, timing, bytes.fromhex('20000000f9b020'), decoded) is None
    del decoded['baro_alt']
    assert Reply.accepted(1, timing, raw, decoded) is None


def test_crowded_ticks_and_bounded_storage(monkeypatch):
    import reply_conflicts
    monkeypatch.setattr(reply_conflicts, '_MAX_BUFFER', 40)
    observer = ReplyConflicts()
    for i in range(50):
        assert not observer.add(report(i, S, i, 2500))
    assert not observer.finish()
    assert observer.counts == {'crowded': 40, 'overflow': 10}


def test_exclude_a_paired_anchor_across_the_scoring_boundary():
    t = 2*S - S//20 - 1
    # Last possible after-reference of the later copy has a competitor.
    # Both scoring blocks must see it and abstain on the original pair.
    rows = pair(t, delta=6)
    rows[0] = report(1, 0, 1, 1000)
    rows[-1] = report(6, t+6+2*S, 2, 2500)
    events = run(*rows, report(7, t+12+2*S, 3, 2500), report(8, 10*S, 4, 2500))
    assert {e['frame']: e['verdict'] for e in events if e['frame'] in (3, 4)} == {
        3: 'unresolved', 4: 'unresolved',
    }


def test_replay_cli_observes_after_acceptance_without_changing_census(tmp_path):
    import json
    from pathlib import Path
    import subprocess
    import sys

    import decode_cffi
    import pyModeS as pms
    from beast_clock import MLAT_TS_MARKER, UAT_TS_MARKER

    if not decode_cffi.has_beast_parser():
        pytest.skip('native decoder not built')

    def frame(ticks, header, addr=0):
        parity = pms.crc((header + bytes(3)).hex().upper(), encode=True) ^ addr
        body = ticks.to_bytes(6, 'big') + b'\x20' + header + parity.to_bytes(3, 'big')
        return b'\x1a2' + body.replace(b'\x1a', b'\x1a\x1a')

    first, second = 0x4021CF, 0x4029CF
    low, high = bytes.fromhex('20000130'), bytes.fromhex('20000420')
    capture = tmp_path / 'input.beast'
    capture.write_bytes(b''.join([
        frame(12, high, first),  # not confirmed yet
        frame(24, b'\x5d' + first.to_bytes(3, 'big')),
        frame(36, b'\x5d' + second.to_bytes(3, 'big')),
        frame(S, low, first), frame(S+100, high, second),
        frame(MLAT_TS_MARKER, high, first), frame(UAT_TS_MARKER, high, first),
        frame(2*S, high, first), frame(2*S+3, high, second),
        frame(3*S, low, first), frame(3*S+100, high, second),
    ]))
    events = tmp_path / 'events.jsonl'
    command = [sys.executable, str(Path(__file__).resolve().parents[2] / 'tools' /
                                   'replay_reply_conflicts.py'), str(capture)]
    baseline = json.loads(subprocess.check_output([*command, '--baseline']))
    observed = json.loads(subprocess.check_output([*command, '--events', str(events)]))
    assert observed.pop('diagnostic')['scored'] == 6
    assert baseline.pop('diagnostic') is None
    assert observed == baseline
    assert observed['inputs'] == 9 and observed['decoder']['rejected'] == 1
    assert observed['quality']['alt25'] == 2 and observed['quality']['alt100'] == 4
    suspect, supported = map(json.loads, events.read_text().splitlines())
    assert (suspect['frame'], suspect['verdict']) == (6, 'suspect')
    assert (supported['frame'], supported['verdict']) == (7, 'supported')


def test_same_address_references_skip_all_competing_copies():
    """Compare the batched lookup with a direct search for every peer mask."""
    import numpy as np
    from reply_conflicts import _references

    addresses = np.array([7, 2, 7, 2, 9, 2, 7, 7], dtype=np.uint32)
    for mask in range(1 << len(addresses)):
        peers = {i for i in range(len(addresses)) if mask & (1 << i)}
        before, after = _references(addresses, peers)
        for i, addr in enumerate(addresses):
            anchors = [j for j, value in enumerate(addresses) if value == addr and j not in peers]
            assert before[i] == max((j for j in anchors if j < i), default=-1)
            assert after[i] == min((j for j in anchors if j > i), default=-1)


def test_aggregate_and_detail_counts_match_across_blocks_and_epochs():
    import json

    detailed = ReplyConflicts()
    live = ReplyConflicts(details=False)
    events = []
    for epoch in (1, 2):
        for t in (2*S, 6*S, 10*S):
            for r in pair(t, delta=-6):
                row = r._replace(epoch=epoch)
                events.extend(detailed.add(row))
                assert live.add(row) == []
                assert dict(live.counts) == dict(detailed.counts)
    events.extend(detailed.finish())
    assert live.finish() == []
    assert json.loads(json.dumps(live.counts)) == dict(detailed.counts)
    assert live.counts['scored'] == 36
    assert [e['verdict'] for e in events] == ['supported', 'suspect'] * 6
