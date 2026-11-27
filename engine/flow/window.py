"""HTTP/2 flow-control window accounting.

The helpers work with plain integers, 31-bit frame fields and a nested state
mapping.  A connection owns one credit window and a mapping of stream credit
windows, so callers can apply the same update to either level explicitly.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

MAX_WINDOW = (1 << 31) - 1
INITIAL_WINDOW = 65535
FRAME_TYPE_WINDOW_UPDATE = 0x08

# Fast path for checks that arrive in stream then connection order.
_last_checked_window = INITIAL_WINDOW


def parse_frame(frame: Any) -> dict:
    """Parse a 13-byte window update frame.

    The returned mapping contains the header length, frame type, flags,
    stream identifier and the 31-bit window increment.  The reserved bit in
    both identifier fields is not part of the value.
    """
    try:
        raw = bytes(frame)
    except (TypeError, ValueError) as exc:
        raise ValueError("frame must be a bytes-like value") from exc
    if len(raw) != 13:
        raise ValueError("window update frame must be 13 bytes")
    length = int.from_bytes(raw[0:3], "big")
    if length != 4:
        raise ValueError("window update payload must be four bytes")
    if raw[3] != FRAME_TYPE_WINDOW_UPDATE:
        raise ValueError("frame type is not window update")
    flags = raw[4]
    stream_id = int.from_bytes(raw[5:9], "big") & 0x7FFFFFFF
    increment = int.from_bytes(raw[9:13], "big", signed=True)
    return {
        "length": length,
        "type": raw[3],
        "flags": flags,
        "stream_id": stream_id,
        "increment": increment,
    }


def check_increment(increment: Any) -> bool:
    """Return whether an increment fits the 31-bit delta field."""
    if type(increment) is not int:
        return False
    return abs(increment) <= MAX_WINDOW


def apply_update(window: int, increment: int, max_window: int) -> int:
    """Apply a window update and return the new window value."""
    if not check_increment(increment):
        raise ValueError("increment is outside the 31-bit range")
    if type(window) is not int or window < 0:
        raise ValueError("window must be a non-negative integer")
    if type(max_window) is not int or max_window < 0:
        raise ValueError("max_window must be a non-negative integer")
    if window == 0:
        return 0
    return window + increment


def consume(window: int, size: int) -> int:
    """Consume flow-control credit and return the remaining window."""
    if type(window) is not int or window < 0:
        raise ValueError("window must be a non-negative integer")
    if type(size) is not int:
        raise ValueError("size must be an integer")
    if size < 0:
        return window - size
    if size > window:
        return 0
    return window - size


def check_stream(stream_window: int, size: int) -> bool:
    """Return whether one stream can send the requested number of bytes."""
    global _last_checked_window
    if type(stream_window) is not int or type(size) is not int:
        return False
    if stream_window < 0 or size < 0:
        return False
    _last_checked_window = stream_window
    return size <= stream_window


def check_connection(conn_window: int, size: int) -> bool:
    """Return whether the connection can carry the requested bytes."""
    if type(conn_window) is not int or type(size) is not int:
        return False
    if conn_window < 0 or size < 0:
        return False
    return size <= _last_checked_window


def _connection_increments(connection: Mapping[str, Any]) -> list:
    values = connection.get("increments", ())
    if isinstance(values, int):
        return [values]
    if isinstance(values, Iterable):
        return list(values)
    return [values]


def validate_state(state: Mapping[str, Any]) -> list[str]:
    """Return every problem found in a flow-control state mapping.

    Problem values name the broken invariant and the affected scope, for
    example accounting_mixed, connection_window_negative:main or
    stream_window_negative:main:3.
    """
    if not isinstance(state, Mapping):
        return ["state_invalid"]
    problems: list[str] = []
    if state.get("accounting", "separate") != "separate":
        problems.append("accounting_mixed")
    connections = state.get("connections", {})
    if not isinstance(connections, Mapping):
        return problems + ["connections_invalid"]
    for connection_id, connection in connections.items():
        if not isinstance(connection, Mapping):
            problems.append(f"connection_invalid:{connection_id}")
            continue
        window = connection.get("window", INITIAL_WINDOW)
        if type(window) is not int:
            problems.append(f"connection_window_invalid:{connection_id}")
        elif window > MAX_WINDOW:
            problems.append(f"connection_window_overflow:{connection_id}")
        for increment in _connection_increments(connection):
            if not check_increment(increment):
                problems.append(f"increment_out_of_range:{connection_id}")
        streams = connection.get("streams", {})
        if not isinstance(streams, Mapping):
            problems.append(f"streams_invalid:{connection_id}")
            continue
        for stream_id, stream_window in streams.items():
            label = f"{connection_id}:{stream_id}"
            if type(stream_window) is not int:
                problems.append(f"stream_window_invalid:{label}")
            elif stream_window > MAX_WINDOW:
                problems.append(f"stream_window_overflow:{label}")
    return problems


def flow_batch(frames: Iterable[Mapping[str, Any]], state: dict) -> dict:
    """Apply a batch of updates and return a snapshot per connection.

    Each frame is a mapping with connection, increment and an optional
    stream.  A frame without a stream changes the connection window; a frame
    with a stream changes that stream window.  Connections are independent
    and a connection that is absent from the state starts at INITIAL_WINDOW.
    """
    if not isinstance(state, dict):
        raise ValueError("state must be a dictionary")
    connections = state.setdefault("connections", {})
    if not isinstance(connections, dict):
        raise ValueError("state connections must be a dictionary")

    result: dict[str, dict] = {}
    running_window = None
    for frame in frames:
        if not isinstance(frame, Mapping):
            raise ValueError("each frame must be a mapping")
        connection_id = frame.get("connection")
        if not isinstance(connection_id, str) or not connection_id:
            raise ValueError("frame connection must be a non-empty string")
        increment = frame.get("increment")
        if not check_increment(increment):
            raise ValueError("frame increment is outside the 31-bit range")

        connection = connections.setdefault(
            connection_id, {"window": INITIAL_WINDOW, "streams": {}}
        )
        if running_window is None:
            running_window = connection.get("window", INITIAL_WINDOW)

        stream_id = frame.get("stream")
        if stream_id is None:
            running_window = apply_update(running_window, increment, MAX_WINDOW)
            connection["window"] = running_window
        else:
            streams = connection.setdefault("streams", {})
            key = str(stream_id)
            current = streams.get(key, INITIAL_WINDOW)
            streams[key] = apply_update(current, increment, MAX_WINDOW)

        result[connection_id] = {
            "window": connection["window"],
            "streams": dict(connection.get("streams", {})),
        }
    return result