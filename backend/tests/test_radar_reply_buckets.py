"""Replies per code over a fixed window, counted as they arrive."""

from radar.activity import ReplyBuckets

S = 1_000_000  # microseconds


def test_a_steady_code_counts_the_whole_window_however_busy():
    buckets = ReplyBuckets()
    for i in range(20 * 60 * 50):  # 50 replies a second for 20 minutes
        buckets.add(i * S / 50, 7, "4076CD")
    row = buckets.activity(600.0)[7]
    assert abs(row["count"] - 600 * 50) <= 10 * 50, "within one bucket of 600 s"
    assert row["covered_s"] == 600.0
    assert row["latest_icao"] == "4076CD"
    assert buckets.activity(60.0)[7]["count"] < row["count"] / 5


def test_a_count_says_when_it_covers_less_than_the_window():
    buckets = ReplyBuckets()
    for i in range(120):
        buckets.add(1_000 * S + i * S, 3, "ABC123")
    row = buckets.activity(600.0)[3]
    assert (row["count"], round(row["covered_s"])) == (120, 119)


def test_quiet_and_reset_codes_drop_out():
    buckets = ReplyBuckets()
    buckets.add(0, 5, "AAAAAA")
    buckets.add(2_000 * S, 6, "BBBBBB")
    assert set(buckets.activity(600.0)) == {6}
    buckets.forget(6)
    assert buckets.activity(600.0) == {}


def test_old_buckets_are_dropped():
    buckets = ReplyBuckets()
    for minute in range(400):  # over 6 h, one reply a minute
        buckets.add(minute * 60 * S, 9, "CCCCCC")
    assert len(buckets._buckets[9]) <= ReplyBuckets.KEEP_US // ReplyBuckets.BUCKET_US + 3
    assert buckets.activity(7_200.0)[9]["count"] == 120
