"""Public regression tests for the flow-control window engine."""

import pytest

from engine.flow.window import (
    MAX_WINDOW,
    apply_update,
    check_increment,
    consume,
    flow_batch,
    parse_frame,
)


def test_parse_frame_ignores_reserved_bit():
    frame = b"\x00\x00\x04\x08\x00\x00\x00\x00\x01\xff\xff\xff\xff"
    parsed = parse_frame(frame)

    assert parsed == {
        "length": 4,
        "type": 8,
        "flags": 0,
        "stream_id": 1,
        "increment": MAX_WINDOW,
    }


def test_check_increment_requires_positive_value():
    assert check_increment(0) is False
    assert check_increment(-1) is False
    assert check_increment(MAX_WINDOW) is True


def test_apply_update_rejects_overflow_and_recovers_from_zero():
    assert apply_update(0, 1024, MAX_WINDOW) == 1024
    with pytest.raises(ValueError):
        apply_update(MAX_WINDOW - 1, 2, MAX_WINDOW)


def test_consume_rejects_invalid_sizes():
    assert consume(100, 30) == 70
    with pytest.raises(ValueError):
        consume(10, -5)
    with pytest.raises(ValueError):
        consume(5, 6)


def test_flow_batch_keeps_connections_independent():
    state = {
        "accounting": "separate",
        "connections": {
            "alpha": {"window": 100, "streams": {"1": 50}},
            "beta": {"window": 200, "streams": {"1": 50}},
        },
    }
    frames = [
        {"connection": "alpha", "increment": 10},
        {"connection": "alpha", "stream": "1", "increment": 5},
        {"connection": "beta", "increment": 20},
        {"connection": "beta", "stream": "1", "increment": 7},
    ]

    result = flow_batch(frames, state)

    assert result["alpha"]["window"] == 110
    assert result["beta"]["window"] == 220
    assert result["alpha"]["streams"]["1"] == 55
    assert result["beta"]["streams"]["1"] == 57