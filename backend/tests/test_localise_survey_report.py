import csv
import json
import subprocess
import sys
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[2] / "tools" / "localise_survey_report.py"


def report(tmp_path, replies, decisions, warmup=0, truth=""):
    capture = tmp_path / "replay.csv"
    # 1,800,000,000 is exactly on a UTC hour boundary.
    capture.write_text(truth + "".join(
        f"r,{1800000000+t},{t*1_000_000},7,{address},-25,,\n" for t, address in replies
    ))
    evidence = tmp_path / "decisions.csv"
    evidence.write_text(
        "t_us,icao,code,replies,reason,radar,site,bearing,usable_lanes,positioned\n"
        + "".join(f"{t*1_000_000},{address},7,1,{reason},{radar},{site},45,4,{n}\n"
                  for t, address, reason, radar, site, n in decisions)
    )
    targets = tmp_path / "targets.txt"
    targets.write_text("101\n102\n")
    out = tmp_path / "test"
    subprocess.run([sys.executable, SCRIPT, "--replay", capture, "--decisions", evidence,
                    "--targets", targets, "--out", out, "--warmup-s", str(warmup)], check=True)
    with out.with_suffix(".windows.csv").open() as stream:
        rows = list(csv.DictReader(stream))
    return json.loads(out.with_suffix(".json").read_text()), rows


def test_survey_counts_unclosed_replies_and_separates_attribution_from_phase(tmp_path):
    replies = [(0, 101), (61, 101), (62, 101), (63, 102), (121, 103), (241, 101)]
    decisions = [
        (0, 101, "used", 1, 1, 80),  # warm-up
        (61, 101, "ambiguous", 0, 0, 8),
        (62, 101, "no_phase", 2, 2, 10),
        (121, 103, "used", 1, 1, 90),  # outside cohort
        (241, 101, "used", 1, 1, 90),
    ]
    result, rows = report(tmp_path, replies, decisions, 60)
    assert result["session"]["replies"] == 4
    assert result["session"]["bursts"] == 3
    assert result["session"]["attributed_bursts"] == 2
    assert result["session"]["used_bursts"] == 1
    assert result["session"]["rejections"] == {"ambiguous": 1, "no_phase": 1}
    assert result["session"]["windows"]["heard"] == 3
    assert result["session"]["aircraft"]["heard"] == 2
    assert result["by_median_positioned"]["unknown"]["replies"] == 1
    assert result["minutes_with_replies_but_no_targets"] == result["no_reply_minutes"] == 1
    assert len(rows) == 3
    assert (result, rows) == report(
        tmp_path, replies, decisions, 60, "p,1800000000,0,,101,,51.123,-0.342\n"
    )


def test_survey_distinct_sites_and_spans_cross_hour_without_double_counting(tmp_path):
    replies = [(3598, 101), (3599, 101), (3600, 101), (3609, 101)]
    # Burst closure order differs from centroid order. Two radars share site 10.
    decisions = [
        (3599, 101, "used", 2, 10, 30),
        (3598, 101, "used", 1, 10, 30),
        (3600, 101, "used", 3, 11, 30),
        (3609, 101, "used", 4, 12, 30),
    ]
    result, rows = report(tmp_path, replies, decisions)
    assert len(result["by_utc_hour"]) == 2
    assert rows[0]["min_2_site_span_s"] == ""
    assert float(rows[1]["min_2_site_span_s"]) == 1
    assert float(rows[1]["min_3_site_span_s"]) == 10
    assert result["session"]["windows"]["2_sites_1s"] == 1
    assert result["session"]["windows"]["3_sites_10s"] == 1
    assert not result["session"]["windows"].get("3_sites_5s")


def test_survey_no_eligible_replies_is_not_a_failed_target(tmp_path):
    result, rows = report(tmp_path, [(0, 103), (10, 103)], [])
    assert result["session"]["replies"] == 0
    assert result["minutes_with_replies_but_no_targets"] == 1
    assert rows == []
