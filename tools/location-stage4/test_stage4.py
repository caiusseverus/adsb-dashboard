import numpy as np

from predict import admit, quality, run, weighted, weights


def records():
    return [
        dict(
            track_id=3,
            model=2,
            seq=i,
            ts=t,
            lat=50 + v * 0.001,
            lon=1,
            ev=dict(
                v=1,
                clock={"src": "x", "epoch": 0},
                search_s=[t, t + 700],
                sweeps=10,
                occurrences=100,
                weak_us_m=1,
                halves_km=0.5,
            ),
        )
        for i, (t, v) in enumerate(
            [(100, 0), (100, 2), (500, 1), (3700, 8), (7400, 4), (10900, 6)]
        )
    ]


def test_time_and_causality():
    rows = records()
    for mode in ["recorded", "native"]:
        p = list(run(rows, mode))
        for i in range(1, len(p)):
            assert list(run(rows[:i], mode)) == p[:i]
        assert p[-1]["count3"] == 4
        assert np.allclose(
            p[-1]["est"]["three_hour"], [50.005, 1.0], rtol=0, atol=1e-12
        )
        assert (
            p[0]["new"]
            and not p[2]["new"]
            and p[0]["est"]["disjoint"] == p[2]["est"]["disjoint"]
        )
        assert p[-1]["hours"] == 4
        if mode == "native":
            assert all(r["est"]["hourly"] == r["est"]["quality_hourly"] for r in p)


def test_clock_and_missing():
    ends = {}
    for start, src, epoch, want in [
        (0, "a", 0, True),
        (3, "a", 0, False),
        (4, "a", 0, True),
        (0, "a", 1, True),
        (0, "b", 0, True),
    ]:
        assert (
            admit(
                dict(clock=dict(src=src, epoch=epoch), search_s=[start, start + 3]),
                ends,
            )
            == want
        )
    assert not admit({}, ends) and quality({}) is None
    r = records()
    r[0]["ev"] = {}
    first = list(run(r, "recorded"))[0]
    assert first["est"]["disjoint"] is None and first["est"]["quality_hourly"] is None


def test_spatial_and_weights():
    a = np.array([[0.0, 0.0], [1.0, 0.0], [0.0, 1.0]])
    assert np.allclose(weighted(a, np.ones(3)), [(3 - 3**0.5) / 6] * 2, atol=1e-5)
    assert np.allclose(weighted(a, np.array([3.0, 1.0, 1.0])), [0.0, 0.0], atol=0.0001)
    assert np.allclose(weighted(a[:2], np.array([1.0, 2.0])), a[1])
    assert np.allclose(
        weighted(
            np.array([[0.0, 0.0], [1.0, 1.0], [2.0, 2.0]]), np.array([2.0, 1.0, 1.0])
        ),
        [0.5, 0.5],
    )
    w = weights([None, [1, 1, 1], [1, 1, 1], [200, 200, 200]])
    assert np.allclose(w, [1, 1, 1, 4])


def test_disjoint_does_not_depend_on_earlier_unmeasured_fits():
    a = records()
    a[0].update(lat=50.1, ev={})
    a[4]["lon"] = 1.004
    saved = list(run(a, "recorded"))[1:]
    cold = list(run(a[1:], "native"))
    assert [p["est"]["disjoint"] for p in saved] == [p["est"]["disjoint"] for p in cold]
