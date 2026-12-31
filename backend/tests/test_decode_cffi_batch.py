import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))

import decode_cffi


def test_decode_batch_matches_single_message_decode():
    messages = [
        (bytes.fromhex("8D400F0620226469C5A3B1"), 0x3A, 0x000000000001),
        (bytes.fromhex("5DAB1213B2B6C2"), 0x15, 0x00000000000C),
        (b"\x00" * 7, 0x01, 0x0000000000FF),
    ]

    expected = [
        decode_cffi.decode_message(raw, signal=signal, timestamp=timestamp)
        for raw, signal, timestamp in messages
    ]

    batcher = decode_cffi.DecodeBatcher(max_messages=1)
    assert batcher.decode_batch(messages) == expected


def test_decode_batch_fallback_matches_single_message_decode():
    messages = [
        (bytes.fromhex("8D400F0620226469C5A3B1"), 0x3A, 0x000000000001),
        (b"\x00" * 14, 0x01, 0x0000000000FF),
    ]

    batcher = decode_cffi.DecodeBatcher()
    batcher._has_native_batch = False

    assert batcher.decode_batch(messages) == [
        decode_cffi.decode_message(raw, signal=signal, timestamp=timestamp)
        for raw, signal, timestamp in messages
    ]


def test_messages_and_results_are_laid_out_as_the_library_has_them():
    import decode_cffi
    for layout, name, last in ((decode_cffi._FRAME, "beast_frame_t", "payload"),
                               (decode_cffi._RESULT, "decode_result_t", "iid")):
        assert layout.size == decode_cffi._ffi.sizeof(name)
        cell = decode_cffi._ffi.new(name + " *")
        fields = dict(decode_cffi._ffi.typeof(name).fields)
        assert len(layout.unpack(decode_cffi._ffi.buffer(cell))) == len(fields)
        for i, (field, kind) in enumerate(fields.items()):
            cell = decode_cffi._ffi.new(name + " *")
            if kind.type.kind == "primitive":
                setattr(cell, field, 1)
                expected = 1
            else:
                getattr(cell, field)[0] = b"\1" if kind.type.item.cname == "char" else 1
                expected = b"\1" + bytes(kind.type.length - 1)
            values = layout.unpack(decode_cffi._ffi.buffer(cell))
            assert values[i] == expected and not any(v and v != bytes(len(v)) if isinstance(v, bytes) else v
                                                     for j, v in enumerate(values) if j != i), field
