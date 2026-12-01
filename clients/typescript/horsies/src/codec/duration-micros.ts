// The whole microseconds of a `Temporal.Duration` that the core stores as an `interval`: days and smaller units only
// (a year, a month or a week has no fixed length), and no part below the microsecond (the resolution of the stored
// `interval`). The sign stays: the caller checks the range.

import { err, ok, type Result } from "../wire/result.ts";

/** Why a duration has no count of whole microseconds. */
export type DurationMicrosRefused =
  /** The duration has years, months or weeks. */
  | "calendarUnits"
  /** The duration has a part below one microsecond. */
  | "notWholeMicroseconds";

const NANOSECONDS_PER_MICROSECOND = 1000n;
const NANOSECONDS_PER_MILLISECOND = 1_000_000n;
const NANOSECONDS_PER_SECOND = 1_000_000_000n;
const NANOSECONDS_PER_MINUTE = 60_000_000_000n;
const NANOSECONDS_PER_HOUR = 3_600_000_000_000n;
const NANOSECONDS_PER_DAY = 86_400_000_000_000n;

/** The microseconds of `duration`, with its sign, or why it has none. Pure. */
export function durationMicros(duration: Temporal.Duration): Result<bigint, DurationMicrosRefused> {
  if (duration.years !== 0 || duration.months !== 0 || duration.weeks !== 0) {
    return err("calendarUnits");
  }

  const nanoseconds =
    BigInt(duration.days) * NANOSECONDS_PER_DAY +
    BigInt(duration.hours) * NANOSECONDS_PER_HOUR +
    BigInt(duration.minutes) * NANOSECONDS_PER_MINUTE +
    BigInt(duration.seconds) * NANOSECONDS_PER_SECOND +
    BigInt(duration.milliseconds) * NANOSECONDS_PER_MILLISECOND +
    BigInt(duration.microseconds) * NANOSECONDS_PER_MICROSECOND +
    BigInt(duration.nanoseconds);

  if (nanoseconds % NANOSECONDS_PER_MICROSECOND !== 0n) {
    return err("notWholeMicroseconds");
  }

  return ok(nanoseconds / NANOSECONDS_PER_MICROSECOND);
}
