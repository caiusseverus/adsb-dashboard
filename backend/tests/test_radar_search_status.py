"""The worker's radar search status: kept in memory and joined onto each code."""

import pytest

from radar.codes import summarise_codes
from radar.search_status import SearchStatus

NOW = 1_800_000_000.0


def _message(**over):
    message = {
        "t": 22, "ts": NOW, "mb": 1000, "ms": 600.0, "fc": 0.62, "if": 2.2,
        "c": [
            {"i": 74, "n": 2210, "sp": 1800.0, "st": "fitting", "du": 1700.0, "pe": 1,
             "la": NOW - 100, "lb": 2190, "lp": [3.931, 5.008], "lo": ["usable", "queued"]},
            {"i": 14, "n": 410, "sp": 7100.0, "st": "gathering"},
            {"i": 7, "n": 3000, "sp": 1790.0, "st": "due", "du": -60.0, "pl": 1, "se": True},
        ],
    }
    message.update(over)
    return message


def test_the_latest_search_status_is_kept_per_code_while_fresh():
    status = SearchStatus()
    assert status.current(NOW) is None
    status.on_search_status(_message())
    latest = status.current(NOW + 30)
    assert (latest["min_bursts"], latest["min_span_s"], latest["free_cpu"], latest["idle_factor"]) == (1000, 600.0, 0.62, 2.2)
    assert latest["codes"][74] == {
        "state": "fitting", "bursts": 2210, "span_s": 1800.0, "due_in_s": 1700.0, "place": 0,
        "settled": False, "pending_fits": 1,
        "last": {"ts": NOW - 100, "bursts": 2190, "found": [
            {"period_s": 3.931, "outcome": "usable"}, {"period_s": 5.008, "outcome": "queued"},
        ]},
    }
    assert latest["codes"][14]["last"] is None
    assert (latest["codes"][7]["place"], latest["codes"][7]["settled"]) == (1, True)
    assert status.current(NOW + 120) is None, "a worker that stopped reporting is not shown"


def test_unknown_free_cpu_is_none():
    status = SearchStatus()
    status.on_search_status(_message(fc=-1))
    assert status.current(NOW)["free_cpu"] is None


@pytest.mark.parametrize("bad", [
    {"st": "sleeping"},
    {"lp": [4.0], "lo": []},
    {"n": -1},
    {"sp": float("nan")},
])
def test_an_impossible_code_is_refused_and_the_last_status_kept(bad):
    status = SearchStatus()
    status.on_search_status(_message())
    code = {"i": 3, "n": 10, "sp": 5.0, "st": "gathering", **bad}
    with pytest.raises(ValueError):
        status.on_search_status(_message(c=[code]))
    assert 74 in status.current(NOW)["codes"]


def test_each_code_carries_its_search():
    search = {74: {"state": "fitting"}, 99: {"state": "gathering"}}
    rows = {row["iid"]: row for row in summarise_codes({74: {"replies_per_min": 5}}, [], {}, search)}
    assert rows[74]["search"] == {"state": "fitting"}
    assert rows[99]["search"] == {"state": "gathering"}, "a code only the search knows is still listed"
    assert summarise_codes({5: {}}, [], {})[0]["search"] is None


def test_fit_sched_status_distinguishes_legacy_from_explicit_false():
    status = SearchStatus()
    for value, expected in ((None, None), (False, False), (True, True), ("false", None)):
        message = {"ts": 100, "fc": .93, "if": 1.12}
        if value is not None:
            message["fe"] = value
        status.on_search_status(message)
        assert status.current(now=101)["fit_as_soon_as_eligible"] is expected
        assert status.current(now=191) is None
