// Duration value object and unit conversions of API v10. A `Duration` holds whole microseconds.

import { brand } from "./types.ts";
import type { Duration as DurationType, DurationApi } from "./types.ts";

const MICROS_PER_MILLISECOND = 1_000;
const MICROS_PER_SECOND = 1_000_000;
const MICROS_PER_MINUTE = 60_000_000;
const MICROS_PER_HOUR = 3_600_000_000;
const MICROS_PER_DAY = 86_400_000_000;

function makeDuration(micros: number): DurationType {
  if (!Number.isFinite(micros)) {
    throw new RangeError(`Duration must be a finite number of microseconds, got ${micros}`);
  }

  const wholeMicros = Math.round(micros);

  if (Math.abs(micros - wholeMicros) > 1e-6) {
    throw new RangeError(`Duration must be a whole number of microseconds, got ${micros}`);
  }

  if (!Number.isSafeInteger(wholeMicros)) {
    throw new RangeError(`Duration microseconds ${wholeMicros} outside safe integer range`);
  }

  const value: DurationType = { [brand]: "Duration", microseconds: wholeMicros };

  return Object.freeze(value);
}

export type Duration = DurationType;

/** Whole microseconds of a `Duration`. Defect when the value was not built by `Duration`. */
export function durationToMicros(value: DurationType): number {
  const micros: unknown = value.microseconds;

  if (typeof micros !== "number" || !Number.isSafeInteger(micros)) {
    throw new TypeError("expected a Duration built with Duration.microseconds / milliseconds / seconds / minutes / hours / days");
  }

  return micros;
}

/** Whole milliseconds of a `Duration`, truncating the sub-millisecond remainder. */
export function durationToMs(value: DurationType): number {
  return Math.trunc(durationToMicros(value) / MICROS_PER_MILLISECOND);
}

/** A `Duration` of `ms` whole milliseconds. */
export function durationFromMs(ms: number): DurationType {
  return makeDuration(ms * MICROS_PER_MILLISECOND);
}

/** A `Duration` of `micros` whole microseconds. */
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
