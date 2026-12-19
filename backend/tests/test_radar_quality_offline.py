"""Black-box tests of the dependency-free offline quality CLI."""
import json
from pathlib import Path
import subprocess
import sys

import pytest


HERE = Path(__file__).resolve().parent
TOOL = HERE.parents[1] / "tools/radar_quality_offline.py"
FIXTURE = HERE / "fixtures/radar_quality_offline_synthetic.jsonl"


def run_records(*rows, more=()):
    return subprocess.run(
        [sys.executable, str(TOOL), "-", *more],
        input="".join(json.dumps(row) + "\n" for row in rows),
        capture_output=True, text=True, check=False,
    )


def row(kind="window", **updates):
    values = dict(schema=1, kind=kind, radar_id="sample", receiver_session="scope")
    if kind == "window":
        values.update(start_s=0, duration_s=3, receiver="up", eligibility="eligible")
    if kind in ("bearing", "period", "transition", "lock_check"):
        values.update(clock_source="source-a", clock_epoch=0, series_revision="origin-1")
    return values | updates


@pytest.fixture(scope="module")
def synthetic():
    p = subprocess.run([sys.executable, str(TOOL), str(FIXTURE)], capture_output=True, text=True, check=True)
    return json.loads(p.stdout)


def test_cli_exact_exposure_and_stale_missing_unknown(synthetic):
    assert synthetic["mode"] == "offline_quality_only"
    a, b = synthetic["radars"]
    x = a["exposure"]
    assert x["planned_s"] == 79
    assert x["unspecified_internal_gap_s"] == 5
    assert x["receiver_up_s"] == 64
    assert x["eligibility_on_receiver_up_s"] == dict(eligible=45, ineligible=14, unknown=5)
    assert x["reported_lane_state_on_receiver_up_s"] == dict(locked=20, unlocked=25, holdover=5)
    assert x["states_s"] == dict(
        receiver_unknown=5, receiver_down=10, missing_sync=14, unknown_eligibility=5,
        ineligible=10, locked=10, unlocked=20, holdover=5,
    )
    assert sum(x["states_s"].values()) == x["planned_s"]
    assert x["eligible_missing_sync_s"] == 10
    assert x["eligible_observed_s"] == 35
    assert x["eligible_sync_coverage"] == pytest.approx(35 / 45)
    assert x["locked_fraction_observed_eligible"] == pytest.approx(10 / 35)
    assert x["locked_or_holdover_fraction_observed_eligible"] == pytest.approx(15 / 35)
    assert x["by_traffic"]["0"]["states_s"]["missing_sync"] == 4
    assert x["by_traffic"]["1-2"]["locked_fraction_observed_eligible"] == 0
    assert x["by_traffic"]["11+"]["locked_fraction_observed_eligible"] is None
    assert b["exposure"]["states_s"]["missing_sync"] == 10
    assert b["exposure"]["eligible_sync_coverage"] is None


def test_cli_age_override_and_no_receiver_session_merge():
    rows = [
        row(sync="locked", sync_max_age_s=6),
        row(receiver_session="unrelated", sync="unlocked", sync_max_age_s=1),
    ]
    p = run_records(*rows, more=("--max-sync-age-s", "5"))
    assert p.returncode == 0, p.stderr
    a, b = json.loads(p.stdout)["radars"]
    assert a["receiver_session"] == "scope" and a["exposure"]["eligible_sync_coverage"] == 0
    assert b["receiver_session"] == "unrelated" and b["exposure"]["eligible_sync_coverage"] == 1


def test_periods_separate_clock_epoch_origin_and_fitter(synthetic):
    rows = synthetic["radars"][0]["period_series"]
    assert len(rows) == 5
    x = next(r for r in rows if r["n"] == 3)
    assert (x["clock_source"], x["clock_epoch"], x["series_revision"], x["period_kind"]) == (
        "training-clock", 2, "origin-4", "lane"
    )
    assert x["mad_ms"] == pytest.approx(2)
    assert x["mad_ppm"] == pytest.approx(0.002 / 4.002 * 1e6)
    assert x["span_s"] == 10
    assert all(r["mad_ms"] is None for r in rows if r["n"] == 1)


def test_held_out_coverage_circular_error_and_no_in_loop_contamination(synthetic):
    a, restarted = synthetic["radars"][0]["bearing_series"]
    assert a["opportunities"] == 7
    assert a["holdout_unverified"] == 1
    assert a["verified_by_outcome"] == dict(compared=3, no_prediction=1, no_truth=1, ambiguous=1)
    assert a["compared_fraction_verified"] == 0.5
    assert a["truth_eligible_n"] == 4 and a["compared_fraction_truth_eligible"] == 0.75
    lock = a["error_by_lane_mode"]["locked"]
    assert lock["n"] == 2 and lock["p90_abs_deg"] == 179
    assert lock["signed_circular_mean_deg"] == 180
    assert lock["signed_resultant_length"] > 0.99
    assert a["error_by_lane_mode"]["holdover"]["signed_circular_mean_deg"] == pytest.approx(-5)
    assert a["by_traffic"]["3-5"]["opportunities"] == 4
    assert restarted["clock_epoch"] == 3 and restarted["opportunities"] == 1


def test_no_resolved_direction_for_cancelling_errors():
    rows = [
        row("bearing", opportunity_id=f"trial-{i}", outcome="compared", holdout_verified=True,
            lane_mode="locked", signed_error_deg=error)
        for i, error in enumerate([-90, 90])
    ]
    p = run_records(*rows)
    assert p.returncode == 0, p.stderr
    a = json.loads(p.stdout)["radars"][0]["bearing_series"][0]["error_by_lane_mode"]["locked"]
    assert a["signed_circular_mean_deg"] is None and a["signed_resultant_length"] < 1e-14


def test_fit_opportunity_support_repeatability_and_pin_mismatch(synthetic):
    a, new = synthetic["radars"][0]["fit_models"]
    assert a["opportunities"] == 6 and a["evaluated"] == 5
    assert a["accepted_fraction_evaluated"] == 0.8 and a["not_evaluated"] == 1
    assert a["refusal_reasons"] == {"half_split": 1}
    assert a["accepted_with_offsets"] == 2 and a["fit_repeatability_radial_m"]["median"] == 30
    assert a["verified_pin_mismatch_m"] == {"pin-example": dict(n=2, median=340, p90=370, p95=370)}
    assert a["pin_evidence_counts"] == dict(verified_independent=2, unverified=1, fit_derived=1)
    assert a["cohort_span_s"]["median"] == 400 and a["ready_to_published_s"] == dict(n=1, median=2, p90=2, p95=2)
    assert new["fit_repeatability_radial_m"]["median"] is None


@pytest.mark.parametrize("rows, reason", [
    ([row(), row(start_s=2)], "overlap"),
    ([row(positioned_aircraft=0.0)], "positioned_aircraft"),
    ([row(sync_max_age_s=1)], "sync"),
    ([row(receiver="down", eligibility="unknown", sync="locked", sync_max_age_s=1)], "receiver-down"),
    ([row(receiver="unknown")], "receiver-down"),
    ([row(latitude=50)], "unexpected or missing"),
    ([row(duration_s=0)], "duration_s"),
    ([row("period", at_s=0, period_s=float("nan"), period_kind="lane")], "non-finite"),
    ([row("period", at_s=0, period_s=4, period_kind="lane")] * 2, "duplicate period"),
    ([row("bearing", opportunity_id="trial", outcome="no_prediction", holdout_verified=True)] * 2, "duplicate opportunity"),
    ([row("bearing", opportunity_id="trial", outcome="compared", holdout_verified=True,
          lane_mode="locked", signed_error_deg=-180)], "signed_error_deg"),
    ([row("bearing", opportunity_id="trial", outcome="ambiguous", holdout_verified=True,
          lane_mode="locked", signed_error_deg=0)], "uncompared"),
    ([row("fit", attempt_id="one", model="one", outcome="refused", pin_id="A",
          pin_kind="verified_independent", pin_distance_m=3)], "unaccepted"),
    ([row("fit", attempt_id="one", model="one", outcome="accepted", ready_s=3, published_s=2)], "before ready"),
])
def test_invalid_input_fails_atomically(rows, reason):
    p = run_records(*rows)
    assert p.returncode == 2 and not p.stdout and reason in p.stderr


def test_input_rejects_duplicate_keys_before_interpretation():
    p = subprocess.run(
        [sys.executable, str(TOOL), "-"], input='{"schema":1,"schema":2}\n',
        capture_output=True, text=True, check=False,
    )
    assert p.returncode == 2 and "duplicate JSON field" in p.stderr and not p.stdout


@pytest.mark.parametrize(
    "rows, reason",
    [
        ([row(radar_id=f"radar-{idx}") for idx in range(257)], "radar/session limit"),
        (
            [row("period", at_s=0, period_s=4, period_kind="lane", series_revision=f"origin-{idx}")
             for idx in range(1025)],
            "series limit",
        ),
    ],
)
def test_sparse_input_cannot_amplify_output_unboundedly(rows, reason):
    p = run_records(*rows)
    assert p.returncode == 2 and not p.stdout and reason in p.stderr


def first_radar(*rows):
    p = run_records(*rows)
    assert p.returncode == 0, p.stderr
    return json.loads(p.stdout)["radars"][0]


def fit_row(n, **updates):
    return row("fit", attempt_id=f"fit-{n}", model="M1", outcome="accepted") | updates


def bearing_row(n, **updates):
    return row("bearing", opportunity_id=f"bear-{n}", outcome="compared", holdout_verified=True,
               signed_error_deg=n, lane_mode="locked") | updates


def transition_row(n, **updates):
    return row("transition", start_s=10*n, end_s=10*n+3, outcome="locked",
               attempt_id=f"transition-{n}", validation_block="check-a", transition="acquisition") | updates


def lock_row(n, **updates):
    return row("lock_check", episode_id=f"lock-{n}", validation_block="check-a", outcome="correct") | updates


def monitor_row(n, **updates):
    return row("restart_monitor", monitor_id="explicit-monitor", start_s=n*3600, duration_s=3600,
               resource="receiver", monitoring="complete", validation_block="check-a", confirmed_restarts=0) | updates


def omit(row, field):
    return {k: v for k, v in row.items() if k != field}


def test_p95_distinct_from_p90_and_keeps_a_support_count():
    rows = [bearing_row(n) for n in range(1, 21)]
    rows += [fit_row(n, loss_ms=n) for n in range(1, 21)]
    r = first_radar(*rows)
    b = r["bearing_series"][0]["error_by_lane_mode"]["locked"]
    assert b["n"] == 20 and b["p90_abs_deg"] == 18 and b["p95_abs_deg"] == 19
    fitting = r["fit_models"][0]["accepted_loss_ms"]
    assert fitting == dict(n=20, median=10.5, p90=18, p95=19)
    assert r["bearing_series"][0]["error_by_lane_mode"]["holdover"]["p95_abs_deg"] is None


def test_offsets_legacy_geometry_unknown_but_historic_accounting_preserved():
    rows = [fit_row(1, fit_east_m=0, fit_north_m=0, loss_ms=3),
            fit_row(2, fit_east_m=1000, fit_north_m=2000, loss_ms=6),
            fit_row(3, outcome="refused", reason="few_sweeps")]
    f = first_radar(*rows)["fit_models"][0]
    assert f["opportunities"] == 3 and f["accepted"] == 2 and f["refused"] == 1
    assert f["accepted_loss_ms"]["n"] == 2
    assert f["accepted_with_offsets"] == 2 and f["accepted_with_unframed_offsets"] == 2
    assert f["offset_frame_id"] is None and f["fit_repeatability_radial_m"] == dict(n=0, median=None, p90=None, p95=None)
    rows += [fit_row(4, fit_east_m=-5, fit_north_m=0, offset_frame_id="F", offset_revision="one"),
             fit_row(5, fit_east_m=5, fit_north_m=0, offset_frame_id="F", offset_revision="one")]
    f = first_radar(*rows)["fit_models"][0]
    assert f["accepted_with_framed_offsets"] == 2 and f["accepted_with_unframed_offsets"] == 2
    assert f["fit_repeatability_radial_m"] == dict(n=2, median=5, p90=5, p95=5)


def test_revision_validation_blocks_and_pin_versions_stay_separate():
    fits = [
        fit_row(1, fit_revision="fitter-r1", validation_block="v1", fit_east_m=0, fit_north_m=0,
                offset_frame_id="training-plane", offset_revision="A",
                pin_id="example-pin", pin_kind="verified_independent", pin_revision="p1", pin_distance_m=1),
        fit_row(2, fit_revision="fitter-r1", validation_block="v1",
                pin_id="example-pin", pin_kind="verified_independent", pin_revision="p2", pin_distance_m=200),
        fit_row(3, fit_revision="fitter-r1", validation_block="v1",
                pin_id="example-pin", pin_kind="verified_independent", pin_distance_m=500),
        fit_row(4, fit_revision="fitter-r1", validation_block="v2", fit_east_m=500, fit_north_m=0,
                offset_frame_id="different-plane", offset_revision="B"),
        fit_row(5, fit_revision="fitter-r2", validation_block="v1", fit_east_m=900, fit_north_m=0,
                offset_frame_id="different-plane", offset_revision="C"),
    ]
    periods = [row("period", at_s=1, period_s=4, period_kind="lane"),
               row("period", at_s=1, period_s=5, period_kind="lane", validation_block="v1")]
    r = first_radar(*fits, *periods, bearing_row(1), bearing_row(2, validation_block="v1"))
    assert [(x["validation_block"], x["n"]) for x in r["period_series"]] == [(None, 1), ("v1", 1)]
    assert [(x["validation_block"], x["opportunities"]) for x in r["bearing_series"]] == [(None, 1), ("v1", 1)]
    v1, v2, new = r["fit_models"]
    assert (v1["accepted"], v2["accepted"], new["accepted"]) == (3, 1, 1)
    assert v1["verified_pin_mismatch_m"] == {}
    assert [(x["pin_revision"], x["median"]) for x in v1["verified_pin_mismatch_by_revision"]] == [
        (None, 500), ("p1", 1), ("p2", 200),
    ]
    assert all(x["fit_repeatability_radial_m"]["n"] == 0 for x in r["fit_models"])


def test_holdover_strata_preserve_unknown_and_calculate_bounded_eligible_dwell():
    windows = [
        row(start_s=0, duration_s=12, sync="holdover", sync_max_age_s=5, holdover_start_age_s=3),
        row(start_s=12, duration_s=3, sync="holdover", sync_max_age_s=7),
        row(start_s=15, duration_s=2, sync="holdover", sync_max_age_s=90, holdover_start_age_s=30),
        row(start_s=17, duration_s=2, sync="holdover", sync_max_age_s=3,
            holdover_start_age_s=36, eligibility="ineligible"),
    ]
    values = [
        bearing_row(1, lane_mode="holdover", holdover_age_s=4.999),
        bearing_row(2, lane_mode="holdover", holdover_age_s=5),
        bearing_row(3, lane_mode="holdover"),
        bearing_row(4, lane_mode="holdover", holdover_age_s=45, holdout_verified=False),
    ]
    r = first_radar(*windows, *values)
    assert r["exposure"]["eligible_observed_holdover_age_s"] == {
        "0-<5s": 2, "5-<15s": 10, "15-<30s": 0, "30s+": 0, "unknown": 3,
    }
    assert {k: v["n"] for k, v in r["bearing_series"][0]["holdover_error_by_age"].items()} == {
        "0-<5s": 1, "5-<15s": 1, "15-<30s": 0, "30s+": 0, "unknown": 1,
    }


def test_transition_and_restart_rates_censor_unknown_with_separate_cohorts():
    rows = [
        transition_row(1),
        transition_row(2, transition="reacquisition", outcome="right_censored", end_s=30),
        omit(transition_row(3, transition="reacquisition", outcome="unknown"), "end_s"),
        transition_row(4, transition="reacquisition", end_s=44),
        lock_row(1, outcome="correct"),
        lock_row(2, outcome="false"),
        lock_row(3, outcome="unknown"),
        lock_row(4, outcome="unknown", validation_block="check-b"),
        monitor_row(0, confirmed_restarts=2, duration_s=1800),
        omit(monitor_row(1, start_s=1800, duration_s=900, monitoring="unknown"), "confirmed_restarts"),
        monitor_row(2, start_s=2700, resource="worker", confirmed_restarts=0),
        omit(monitor_row(3, monitoring="unknown", validation_block="check-b"), "confirmed_restarts"),
    ]
    r = first_radar(*rows)
    a = r["transition_series"][0]["by_transition"]
    assert a["acquisition"]["to_confirmed_lock_s"] == dict(n=1, median=3, p90=3, p95=3)
    b = a["reacquisition"]
    assert b["attempts"] == 3 and b["outcomes"] == dict(locked=1, right_censored=1, unknown=1)
    assert b["to_confirmed_lock_s"]["median"] == 4 and b["observed_until_right_censor_s"]["median"] == 10
    checks, missing = r["lock_check_series"]
    assert checks["truth_coverage"] == pytest.approx(2/3) and checks["false_lock_fraction_known"] == .5
    assert missing["false_lock_fraction_known"] is None and missing["known_episodes"] == 0
    receiver, unknown, worker = r["restart_monitor_series"]
    assert receiver["confirmed_restarts_per_monitored_hour"] == 4
    assert receiver["explicit_unknown_s"] == 900
    assert unknown["confirmed_restarts"] is None and unknown["confirmed_restarts_per_monitored_hour"] is None
    assert worker["confirmed_restarts"] == 0 and worker["confirmed_restarts_per_monitored_hour"] == 0


@pytest.mark.parametrize("rows,reason", [
    ([fit_row(1, fit_east_m=0, fit_north_m=0, offset_frame_id="F")], "offset_revision"),
    ([fit_row(1, fit_east_m=0, fit_north_m=0, offset_frame_id="F", offset_revision="A"),
      fit_row(2, fit_east_m=0, fit_north_m=0, offset_frame_id="F", offset_revision="B")], "mixed offset frame"),
    ([fit_row(1, fit_east_m=0, fit_north_m=0, offset_frame_id="A", offset_revision="R"),
      fit_row(2, fit_east_m=0, fit_north_m=0, offset_frame_id="B", offset_revision="R")], "mixed offset frame"),
    ([fit_row(1, pin_id="P", pin_kind="verified_independent", pin_revision="A", pin_distance_m=0),
      fit_row(2, pin_id="P", pin_kind="unverified", pin_revision="A", pin_distance_m=0)], "inconsistent pin"),
    ([bearing_row(2, holdover_age_s=1)], "holdover age"),
    ([row(sync="locked", sync_max_age_s=2, holdover_start_age_s=3)], "holdover age"),
    ([transition_row(1, end_s=9)], "end_s"),
    ([transition_row(1, outcome="unknown")], "cannot establish an end"),
    ([transition_row(1), transition_row(2, start_s=12)], "overlapping"),
    ([lock_row(1), lock_row(1, validation_block="check-b")], "duplicate episode"),
    ([monitor_row(1, monitoring="unknown")], "cannot establish a restart count"),
    ([monitor_row(1), monitor_row(2, start_s=3800, validation_block="check-b")], "overlapping"),
])
def test_extended_evidence_conflicts_fail_without_partial_report(rows, reason):
    p = run_records(*rows)
    assert p.returncode == 2 and not p.stdout and reason in p.stderr
