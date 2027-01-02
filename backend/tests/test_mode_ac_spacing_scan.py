"""Spacing discovery uses receiver ticks and never requires geometry or pins."""
import time

import numpy as np

from mode_ac.spacing_scan import candidates


def _scan(ticks, a):
    order = np.argsort(ticks)
    return list(candidates(ticks[order], a[order], time.process_time() + 10))


def _train(gaps, turns=24, period=4.825):
    # Many large ICAOs, late in a long recording. A float key based on
    # address times a constant would lose an entire spacing bin here.
    addresses = np.arange(len(gaps) * 20, dtype=np.uint32) + 0xF00000
    base = (120000 * 12_000_000 + np.arange(turns)[:, None] * round(period * 12_000_000)
            + np.arange(len(addresses)) * 50_001)
    delta = np.repeat(np.rint(np.array(gaps) * 12000).astype(np.int64), 20)
    ticks = np.stack((base, base + delta), axis=-1)
    return ticks.ravel(), np.broadcast_to(addresses[:, None], ticks.shape).ravel()


def test_spacing_passes_recover_fundamental_and_original_order():
    ticks, a = _train([7.145])
    result = _scan(ticks, a)
    assert len(result) == 1
    p, ms, indices, strength = result[0]
    assert abs(p - 4.825) < .001
    assert abs(ms - 7.145) <= .012
    assert strength >= 12
    np.testing.assert_array_equal(np.sort(ticks)[indices], np.sort(ticks[::2]))


def test_crowded_period_keeps_distinct_spacings_and_whole_milliseconds():
    gaps = [4, 8, 16, 24, 32, 40, 48]
    result = _scan(*_train(gaps, period=4))
    assert all(any(abs(ms - gap) <= .012 and abs(p - 4) < .001
                   for p, ms, _, _ in result) for gap in gaps)


def test_separate_aircraft_do_not_form_pairs_and_four_returns_required():
    ticks, a = _train([8])
    a[1::2] += 512
    assert not _scan(ticks, a)
    # Plenty of observations, but only three distinct return lags.
    assert not _scan(*_train([8], turns=4))


def test_nonadjacent_pairs_and_merged_passes():
    ticks, a = _train([31.535])
    first = ticks[::2]
    # Put another reply between the endpoints. Repeat the target pair
    # inside the same 150 ms pass, so only the first index should survive.
    ticks = np.stack([first, first + 100000, ticks[1::2],
                      first + 600000, ticks[1::2] + 600000], axis=1).ravel()
    result = _scan(ticks, np.repeat(a[::2], 5))
    match = next(ix for p, ms, ix, _ in result if abs(ms - 31.535) <= .012)
    np.testing.assert_array_equal(np.sort(ticks)[match], np.sort(first))


def test_spacing_disrupted_returns_and_expired_budget():
    ticks, a = _train([7.145])
    assert not list(candidates(ticks, a, time.process_time() - 1))
    jitter = np.random.default_rng(42).integers(-18_000_000, 18_000_000, len(ticks) // 2)
    assert not _scan(ticks + jitter.repeat(2), a)
