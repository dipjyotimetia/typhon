import { create } from "@bufbuild/protobuf";
import { type Duration, DurationSchema } from "@bufbuild/protobuf/wkt";

/**
 * A duration: milliseconds as a number, or text in Go's duration syntax
 * as the typhon CLI takes it, such as "250ms", "90s", "5m" or "1h30m".
 */
export type DurationInput = number | string;

const UNIT_NANOS: Record<string, bigint> = {
  ns: 1n,
  us: 1_000n,
  µs: 1_000n,
  ms: 1_000_000n,
  s: 1_000_000_000n,
  m: 60_000_000_000n,
  h: 3_600_000_000_000n,
};

const PART = /(\d+(?:\.\d+)?)(ns|us|µs|ms|s|m|h)/y;

/** Parses a {@link DurationInput} into nanoseconds. Throws on bad or negative input. */
export function durationNanos(input: DurationInput): bigint {
  if (typeof input === "number") {
    if (!Number.isFinite(input) || input < 0) {
      throw new RangeError(`duration ${input} must be a finite, non-negative number of milliseconds`);
    }
    return BigInt(Math.round(input * 1_000_000));
  }
  const text = input.trim();
  if (text === "0") {
    return 0n;
  }
  let total = 0n;
  PART.lastIndex = 0;
  let at = 0;
  while (at < text.length) {
    PART.lastIndex = at;
    const m = PART.exec(text);
    if (m === null) {
      throw new RangeError(
        `duration ${JSON.stringify(input)}: want a number and a unit (ns, us, ms, s, m, h), such as "90s"`,
      );
    }
    const [whole, value, unit] = m as unknown as [string, string, string];
    const unitNanos = UNIT_NANOS[unit] as bigint;
    const [int, frac = ""] = value.split(".");
    total += BigInt(int as string) * unitNanos;
    if (frac !== "") {
      const scale = 10n ** BigInt(frac.length);
      total += (BigInt(frac) * unitNanos) / scale;
    }
    at += whole.length;
  }
  if (text.length === 0) {
    throw new RangeError("empty duration");
  }
  return total;
}

/** Converts a {@link DurationInput} into a google.protobuf.Duration. */
export function toDuration(input: DurationInput): Duration {
  const nanos = durationNanos(input);
  return create(DurationSchema, {
    seconds: nanos / 1_000_000_000n,
    nanos: Number(nanos % 1_000_000_000n),
  });
}
