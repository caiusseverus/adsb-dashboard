from collections import deque

import pytest

from radar import sweep
from radar.base_period import verified_base_reseed
from radar.models import BurstRecord, RadarIID, RotationModel, SweepFrame, SweepFrameObservation


def _frames(later_period=3.816):
    frames = []
    epoch = 1_000_000
    for index in range(80):
        frames.append(SweepFrame(
            frame_index=index, sweep_start_us=epoch, ref_icao="1", ref_lat=52.2,
            ref_lon=0.0, ref_arrival_us=epoch, quality="good",
            observations=[
                SweepFrameObservation(str(icao), 52.1 + icao / 1000, 0.1, epoch + icao * 200)
                for icao in range(12)
            ],
        ))
        epoch += 3_816_000 if index < 46 else round(later_period * 1e6)
    return frames


def test_base_reseed_requires_temporal_prediction_and_same_period_family():
    assert verified_base_reseed(3.7906, 3.819, _frames(), 52, 0) == pytest.approx(3.816)
    assert verified_base_reseed(3.7906, 3.819, _frames(later_period=3.7906), 52, 0) is None
    assert verified_base_reseed(1.908, 3.816, _frames(), 52, 0) is None


def test_rotation_update_publishes_verified_base(monkeypatch):
    frames = _frames()
    state = sweep.RadarState()
    state._models[35] = RadarIID(
        iid=35, period_s=3.7906, resolution_mode="locked_position", manual_lat=52, manual_lon=0,
        rotation_model=RotationModel(dominant_period_s=3.819),
    )
    state._dirty_iids.add(35)
    state._rotation_analysis_meta[35] = (1, 0.0)
    state._go_sweep_frames_by_iid[35] = deque(frames)
    state._burst_records[35] = deque([BurstRecord(
        iid=35, icao="1", centroid_us=frames[-1].ref_arrival_us, n_replies=4,
    )])
    monkeypatch.setattr(sweep, "_analyse_burst_records", lambda _: RotationModel(
        dominant_period_s=3.819, primary_direct_count=12, status="SINGLE_RADAR",
    ))
    sent = []
    state.radar_core_config_sink = lambda key, period: sent.append((key, period))

    state.update_rotation_models()

    assert sent == [("IID_BASE_PERIOD_S:35", pytest.approx(3.816))]
    assert state._models[35].period_s == pytest.approx(3.816)


def test_base_recovery_trial_logs_candidate_without_publishing_it(monkeypatch, caplog):
    frames = _frames()
    state = sweep.RadarState()
    base = 3.773
    coarse = 3.801
    state._models[20] = RadarIID(
        iid=20, period_s=base, resolution_mode="locked_position", manual_lat=52, manual_lon=0,
        rotation_model=RotationModel(dominant_period_s=coarse),
    )
    state._dirty_iids.add(20)
    state._rotation_analysis_meta[20] = (1, 0.0)
    state._go_sweep_frames_by_iid[20] = deque(frames)
    state._burst_records[20] = deque([BurstRecord(
        iid=20, icao="1", centroid_us=frames[-1].ref_arrival_us, n_replies=4,
    )])
    monkeypatch.setattr(sweep, "_analyse_burst_records", lambda _: RotationModel(
        dominant_period_s=coarse, primary_direct_count=12, status="SINGLE_RADAR",
    ))
    sent = []
    state.radar_core_config_sink = lambda key, period: sent.append((key, period))

    with caplog.at_level("INFO"):
        with caplog.at_level("WARNING", logger=sweep.__name__):
            caplog.handler.setLevel("INFO")
            state.update_rotation_models()

    assert "candidate=3.816 result=verified" in caplog.text
    # The existing rotation analyser still blends its coarse estimate into the base.
    assert state._models[20].period_s == pytest.approx((base + coarse) / 2)
    assert sent == [("IID_BASE_PERIOD_S:20", pytest.approx((base + coarse) / 2))]


def test_reference_trial_distinguishes_bad_reference_from_remaining_burst():
    from radar.sweep_diagnostics import evaluate_frame_reference_trial

    frame = SweepFrame(
        frame_index=1, sweep_start_us=1_300_000, ref_icao="reference",
        ref_lat=52.2, ref_lon=0, ref_arrival_us=1_300_000, quality="good",
        observations=[
            SweepFrameObservation(str(i), 52.2, 0, 1_000_000 + i * 1000)
            for i in range(4)
        ] + [SweepFrameObservation("late", 52.2, 0, 1_600_000)],
    )
    result = evaluate_frame_reference_trial([frame], 4, (52.0, 0), (52.0, 0))

    assert result == {
        "frames": 1, "switches": 1, "comparable_bursts": 4,
        "original_usable": 0, "consensus_usable": 1,
        "original_outliers": 4, "consensus_outliers": 1,
        "tail_tracks": [("late", 1)],
    }
