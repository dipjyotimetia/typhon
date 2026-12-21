"""Durations as the typhon CLI takes them."""

from __future__ import annotations

import datetime
import re

from google.protobuf import duration_pb2

_UNIT_NANOS = {"ns": 1, "us": 1_000, "µs": 1_000, "ms": 1_000_000, "s": 10**9, "m": 60 * 10**9, "h": 3600 * 10**9}
_PART = re.compile(r"(\d+(?:\.\d+)?)(ns|us|µs|ms|s|m|h)")


def duration_nanos(value: datetime.timedelta | float | str) -> int:
    """Parses a duration into nanoseconds. Raises ValueError on bad or
    negative input."""
    if isinstance(value, datetime.timedelta):
        nanos = (value.days * 86_400 + value.seconds) * 10**9 + value.microseconds * 1_000
    elif isinstance(value, bool):
        raise ValueError(f"duration {value!r} is not a duration")
    elif isinstance(value, (int, float)):
        if value != value or value in (float("inf"), float("-inf")):
            raise ValueError(f"duration {value!r} must be finite")
        nanos = round(value * 10**9)
    else:
        text = value.strip()
        if text == "0":
            return 0
        if not text:
            raise ValueError("empty duration")
        nanos = 0
        at = 0
        while at < len(text):
            m = _PART.match(text, at)
            if m is None:
                raise ValueError(f'duration {value!r}: want a number and a unit (ns, us, ms, s, m, h), such as "90s"')
            whole, _, frac = m.group(1).partition(".")
            unit = _UNIT_NANOS[m.group(2)]
            nanos += int(whole) * unit
            if frac:
                nanos += int(frac) * unit // 10 ** len(frac)
            at = m.end()
    if nanos < 0:
        raise ValueError(f"duration {value!r} must not be negative")
    return nanos


def to_duration(value: datetime.timedelta | float | str) -> duration_pb2.Duration:
    """Converts a duration into a google.protobuf.Duration."""
    nanos = duration_nanos(value)
    return duration_pb2.Duration(seconds=nanos // 10**9, nanos=nanos % 10**9)
