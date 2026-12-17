// Duration value object and unit conversions of API v10. A `Duration` holds microseconds.

import { brand } from "./types.ts";
import type { Duration as DurationType, DurationApi } from "./types.ts";

const MICROS_PER_MILLISECOND = 1_000;
const MICROS_PER_SECOND = 1_000_000;
const MICROS_PER_MINUTE = 60_000_000;
const MICROS_PER_HOUR = 3_600_000_000;
const MICROS_PER_DAY = 86_400_000_000;

/** The part below one microsecond that a floating-point product may carry: `0.1 * 1000` is `100.00000000000001`. */
const WHOLE_MICROS_TOLERANCE = 1e-6;

/** A length with a part below one microsecond, as a call refuses it: the code `DURATION_NOT_WHOLE_MICROSECONDS`. */
export class DurationNotWholeMicroseconds extends Error {
  readonly code = "DURATION_NOT_WHOLE_MICROSECONDS" as const;
  readonly micros: number;

  constructor(micros: number) {
    super(`a length of ${micros} microseconds has a part below one microsecond`);
    this.name = "DurationNotWholeMicroseconds";
    this.micros = micros;
  }
}

/** Builds the frozen value. A product within `WHOLE_MICROS_TOLERANCE` of a whole number is rounded; a value with a
 * larger part below one microsecond is kept as it is, and the call that takes the `Duration` refuses it
 * (`DURATION_NOT_WHOLE_MICROSECONDS`, see `durationToMicros`). */
function makeDuration(micros: number): DurationType {
  if (!Number.isFinite(micros)) {
    throw new RangeError(`Duration must be a finite number of microseconds, got ${micros}`);
  }

  const nearest = Math.round(micros);
  const whole = Math.abs(micros - nearest) <= WHOLE_MICROS_TOLERANCE;
  const kept = whole ? nearest : micros;

  if (Math.abs(kept) > Number.MAX_SAFE_INTEGER) {
    throw new RangeError(`Duration microseconds ${kept} outside safe integer range`);
  }

  const value: DurationType = { [brand]: "Duration", microseconds: kept };

  return Object.freeze(value);
}

export type Duration = DurationType;

/** Whole microseconds of a `Duration`. Defect when the value was not built by `Duration`.
 * @throws DurationNotWholeMicroseconds for a length with a part below one microsecond. */
export function durationToMicros(value: DurationType): number {
  const micros: unknown = value.microseconds;

  if (typeof micros !== "number" || !Number.isFinite(micros)) {
    throw new TypeError("expected a Duration built with Duration.microseconds / milliseconds / seconds / minutes / hours / days");
  }

  if (!Number.isInteger(micros)) {
    throw new DurationNotWholeMicroseconds(micros);
  }

  return micros;
}

/** A `Duration` of `micros` microseconds. */
export function durationFromMicros(micros: number): DurationType {
  return makeDuration(micros);
}

export const Duration: DurationApi = Object.freeze({
  microseconds(count: number): DurationType {
    return makeDuration(count);
  },
  milliseconds(count: number): DurationType {
    return makeDuration(count * MICROS_PER_MILLISECOND);
  },
  seconds(count: number): DurationType {
    return makeDuration(count * MICROS_PER_SECOND);
  },
  minutes(count: number): DurationType {
    return makeDuration(count * MICROS_PER_MINUTE);
  },
  hours(count: number): DurationType {
    return makeDuration(count * MICROS_PER_HOUR);
  },
  days(count: number): DurationType {
    return makeDuration(count * MICROS_PER_DAY);
  },
});
