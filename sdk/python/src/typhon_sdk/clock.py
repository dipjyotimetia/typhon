"""Clocks shared by the adapter runtime.

Outcome, pong and event stamps come from :func:`mono_nano`: nanoseconds on a
monotonic clock that starts when this module is imported. The host maps
stamps that fall outside its own send and receive times back into that
window, so an adapter's clock need not agree with the host's (see
contracts/TIMING.md). Operation deadlines, by contrast, are Unix nanoseconds
on the host's clock.
"""

from __future__ import annotations

import time

_ORIGIN = time.monotonic_ns()

#: Deadlines below this value are not wall-clock Unix times (some tests use
#: small monotonic offsets) and never pass. Matches the Go SDK.
UNIX_DEADLINE_FLOOR = 1_000_000_000_000_000_000

#: Seconds after an operation's deadline before the SDK cancels it on its
#: own. The host cancels on time and sends a Cancel frame, so this only
#: backs up a lost frame or a host that went away.
DEADLINE_GRACE = 1.0


def mono_nano() -> int:
    """The adapter's monotonic clock: nanoseconds since import, at least 1
    (a zero outcome stamp means "not set")."""
    return max(1, time.monotonic_ns() - _ORIGIN)


def past_deadline(deadline_unix_nano: int, now: int | None = None) -> bool:
    """Whether an operation's deadline (Unix nanoseconds, as the host sends
    it) has passed. Zero, and small values that are not wall-clock times,
    never pass."""
    if deadline_unix_nano < UNIX_DEADLINE_FLOOR:
        return False
    return (time.time_ns() if now is None else now) > deadline_unix_nano


def seconds_until(deadline_unix_nano: int, now: int | None = None) -> float | None:
    """Seconds from now until the deadline, or None when the operation has
    no wall-clock deadline."""
    if deadline_unix_nano < UNIX_DEADLINE_FLOOR:
        return None
    return (deadline_unix_nano - (time.time_ns() if now is None else now)) / 1e9
