"""HTTP/2 flow-control window accounting.

The helpers work with plain integers, 31-bit frame fields and a nested state
mapping.  A connection owns one credit window and a mapping of stream credit
windows, so callers can apply the same update to either level explicitly.

Two invariants are non-negotiable:

* no window value ever becomes negative;
* one stream can never starve the other streams on the same connection,
  because the connection window and every stream window are accounted for
  independently.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

MAX_WINDOW = (1 << 31) - 1
INITIAL_WINDOW = 65535
FRAME_TYPE_WINDOW_UPDATE = 0x08
# Top bit of a four-byte field is the reserved bit and never part of a value.
_RESERVED_BIT_MASK = 0x7FFFFFFF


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
    stream_id = int.from_bytes(raw[5:9], "big") & _RESERVED_BIT_MASK
    # The increment is an unsigned 31-bit value; the top bit is reserved.
    increment = int.from_bytes(raw[9:13], "big") & _RESERVED_BIT_MASK
    return {
        "length": length,
        "type": raw[3],
        "flags": flags,
        "stream_id": stream_id,
        "increment": increment,
    }


def check_increment(increment: Any) -> bool:
    """Return whether an increment is a valid 31-bit positive delta."""
    if type(increment) is not int:
        return False
    return 1 <= increment <= MAX_WINDOW


def apply_update(window: int, increment: int, max_window: int) -> int:
    """Apply a window update and return the new window value.

    The update must grow the window (the increment is strictly positive) and
    the resulting window may not exceed ``max_window``.  A window sitting at
    zero is granted the full increment, so an exhausted window can recover.
    """
    if not check_increment(increment):
        raise ValueError("increment is outside the 31-bit range")
    if type(window) is not int or window < 0:
        raise ValueError("window must be a non-negative integer")
    if type(max_window) is not int or max_window < 0:
        raise ValueError("max_window must be a non-negative integer")
    new_window = window + increment
    if new_window > max_window:
        raise ValueError("window update would overflow the window")
    return new_window


def consume(window: int, size: int) -> int:
    """Consume flow-control credit and return the remaining window.

    A negative request or a request larger than the available credit is
    rejected with ``ValueError`` instead of being clamped, which keeps the
    window non-negative and prevents over-issuance.
    """
    if type(window) is not int or window < 0:
        raise ValueError("window must be a non-negative integer")
    if type(size) is not int:
        raise ValueError("size must be an integer")
    if size < 0:
        raise ValueError("size must be non-negative")
    if size > window:
        raise ValueError("requested size exceeds the available window")
    return window - size


def check_stream(stream_window: int, size: int) -> bool:
    """Return whether one stream can send the requested number of bytes."""
    if type(stream_window) is not int or type(size) is not int:
        return False
    if stream_window < 0 or size < 0:
        return False
    return size <= stream_window


def check_connection(conn_window: int, size: int) -> bool:
    """Return whether the connection can carry the requested bytes.

    Only the connection-level credit passed in is consulted; the result never
    depends on another stream's state, so a single stream cannot block the
    rest of the connection.
    """
    if type(conn_window) is not int or type(size) is not int:
        return False
    if conn_window < 0 or size < 0:
        return False
    return size <= conn_window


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
        elif window < 0:
            problems.append(f"connection_window_negative:{connection_id}")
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
            elif stream_window < 0:
                problems.append(f"stream_window_negative:{label}")
            elif stream_window > MAX_WINDOW:
                problems.append(f"stream_window_overflow:{label}")
    return problems


def flow_batch(frames: Iterable[Mapping[str, Any]], state: dict) -> dict:
    """Apply a batch of updates and return a snapshot per connection.

    Each frame is a mapping with connection, increment and an optional
    stream.  A frame without a stream changes the connection window; a frame
    with a stream changes that stream window.  Connections are independent
    and a connection that is absent from the state starts at INITIAL_WINDOW.
    Connection-level and stream-level credit are always booked separately.
    """
    if not isinstance(state, dict):
        raise ValueError("state must be a dictionary")
    connections = state.setdefault("connections", {})
    if not isinstance(connections, dict):
        raise ValueError("state connections must be a dictionary")

    result: dict[str, dict] = {}
    for frame in frames:
        if not isinstance(frame, Mapping):
            raise ValueError("each frame must be a mapping")
        connection_id = frame.get("connection")
        if not isinstance(connection_id, str) or not connection_id:
            raise ValueError("frame connection must be a non-empty string")
        increment = frame.get("increment")
        if not check_increment(increment):
            raise ValueError("frame increment is outside the 31-bit range")

        # Each connection keeps its own running window; nothing is shared
        # across connections while the batch is processed.
        connection = connections.setdefault(
            connection_id, {"window": INITIAL_WINDOW, "streams": {}}
        )
        current_window = connection.get("window", INITIAL_WINDOW)

        stream_id = frame.get("stream")
        if stream_id is None:
            connection["window"] = apply_update(
                current_window, increment, MAX_WINDOW
            )
        else:
            streams = connection.setdefault("streams", {})
            key = str(stream_id)
            stream_window = streams.get(key, INITIAL_WINDOW)
            streams[key] = apply_update(stream_window, increment, MAX_WINDOW)

        result[connection_id] = {
            "window": connection["window"],
            "streams": dict(connection.get("streams", {})),
        }
    return result
