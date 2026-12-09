import pytest

from radar.secondary_family import detect_secondary_family


def test_secondary_requires_predictions_on_later_bursts():
    period_us = 5_250_000
    tracks = {
        str(icao): [1_000_000 + icoshift + i * period_us for i in range(16)]
        for icao, icoshift in enumerate((0, 320_000, 800_000, 1_100_000))
    }
    result, assignments = detect_secondary_family(tracks, 4.0, 45_000_000)
    assert result["period_s"] == pytest.approx(5.25)
    assert result["supporting_aircraft"] == 4
    assert result["held_out_bursts"] == 28
    assert assignments == tracks

    shifted = {
        icao: [t if t < 45_000_000 else t + 900_000 for t in arrivals]
        for icao, arrivals in tracks.items()
    }
    assert detect_secondary_family(shifted, 4.0, 45_000_000) == (None, {})
    assert detect_secondary_family(tracks, 2.625, 45_000_000) == (None, {})
