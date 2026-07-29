from radar_core.raw_shadow import RawBeastShadowBatcher


def test_raw_shadow_batcher_flushes_at_max_frames_preserving_order():
    flushed = []
    batcher = RawBeastShadowBatcher(flushed.append, max_frames=4, max_wait_s=0.02)

    batcher.submit([(b"a", 1, 1), (b"b", 2, 2)])
    batcher.submit([(b"c", 3, 3), (b"d", 4, 4), (b"e", 5, 5)])

    assert flushed == [
        [(b"a", 1, 1), (b"b", 2, 2), (b"c", 3, 3), (b"d", 4, 4)],
    ]

    batcher.flush()
    assert flushed == [
        [(b"a", 1, 1), (b"b", 2, 2), (b"c", 3, 3), (b"d", 4, 4)],
        [(b"e", 5, 5)],
    ]


def test_raw_shadow_batcher_flushes_due_batch_before_appending_new_frames():
    flushed = []
    batcher = RawBeastShadowBatcher(flushed.append, max_frames=4, max_wait_s=0.02)

    assert batcher._append([(b"a", 1, 1), (b"b", 2, 2)], now_mono=10.0) == []
    flush_batches = batcher._append([(b"c", 3, 3)], now_mono=10.03)

    assert flush_batches == [[(b"a", 1, 1), (b"b", 2, 2)]]

    for batch in flush_batches:
        flushed.append(batch)
    batcher.flush()

    assert flushed == [
        [(b"a", 1, 1), (b"b", 2, 2)],
        [(b"c", 3, 3)],
    ]


def test_raw_shadow_batcher_zero_wait_flushes_every_submit():
    flushed = []
    batcher = RawBeastShadowBatcher(flushed.append, max_frames=8, max_wait_s=0.0)

    batcher.submit([(b"a", 1, 1), (b"b", 2, 2)])
    batcher.submit([(b"c", 3, 3)])

    assert flushed == [
        [(b"a", 1, 1), (b"b", 2, 2)],
        [(b"c", 3, 3)],
    ]
