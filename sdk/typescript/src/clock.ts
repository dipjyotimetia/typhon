/**
 * Clocks shared by the adapter runtime.
 *
 * Outcome, pong and event stamps come from {@link monoNano}: nanoseconds on
 * a monotonic clock that starts when this module loads. The host maps
 * stamps that fall outside its own send and receive times back into that
 * window, so an adapter's clock need not agree with the host's (see
 * contracts/TIMING.md). Operation deadlines, by contrast, are Unix
 * nanoseconds on the host's clock.
 */

const origin = process.hrtime.bigint();

/**
 * The adapter's monotonic clock: nanoseconds since this module loaded, at
 * least 1 (a zero outcome stamp means "not set").
 */
export function monoNano(): bigint {
  const n = process.hrtime.bigint() - origin;
  return n > 0n ? n : 1n;
}

/**
 * Deadlines below this value are not wall-clock Unix times (some tests use
 * small monotonic offsets) and never pass. Matches the Go SDK.
 */
export const UNIX_DEADLINE_FLOOR = 1_000_000_000_000_000_000n;

/**
 * How long after an operation's deadline the SDK aborts it on its own. The
 * host cancels on time and sends a Cancel frame, so this only backs up a
 * lost frame or a host that went away. Milliseconds.
 */
export const DEADLINE_GRACE_MS = 1000;

/** The current Unix time in nanoseconds (millisecond precision). */
export function unixNano(): bigint {
  return BigInt(Date.now()) * 1_000_000n;
}

/**
 * Reports whether an operation's deadline (Unix nanoseconds, as the host
 * sends it) has passed. Zero, and small values that are not wall-clock
 * times, never pass.
 */
export function pastDeadline(deadlineUnixNano: bigint, now: bigint = unixNano()): boolean {
  return deadlineUnixNano >= UNIX_DEADLINE_FLOOR && now > deadlineUnixNano;
}

/** The longest delay setTimeout takes (about 24.8 days). */
const MAX_TIMER_MS = 2 ** 31 - 1;

/**
 * Milliseconds from now until the deadline plus {@link DEADLINE_GRACE_MS},
 * or undefined when the operation has no wall-clock deadline or one too far
 * away for a timer (more than 24 days: no load test waits that long).
 */
export function abortDelayMs(deadlineUnixNano: bigint, now: bigint = unixNano()): number | undefined {
  if (deadlineUnixNano < UNIX_DEADLINE_FLOOR) {
    return undefined;
  }
  const ms = Number((deadlineUnixNano - now) / 1_000_000n) + DEADLINE_GRACE_MS;
  if (ms > MAX_TIMER_MS) {
    return undefined;
  }
  return Math.max(0, ms);
}
