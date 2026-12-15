// Duration value object and unit conversions matching the frozen v9 API.

import { brand } from "./types.ts";
import type { Duration as DurationType, DurationNamespace } from "./types.ts";

const MS_PER_SECOND = 1_000;
const MS_PER_MINUTE = 60_000;
const MS_PER_HOUR = 3_600_000;
const MS_PER_DAY = 86_400_000;
const MICROS_PER_MS = 1_000;

interface DurationInternal extends DurationType {
  readonly _ms: number;
}

function makeDuration(ms: number): DurationType {
  if (!Number.isFinite(ms)) {
    throw new RangeError(`Duration must be a finite number of milliseconds, got ${ms}`);
  }

  const wholeMs = Math.round(ms);

  if (Math.abs(ms - wholeMs) > 1e-9) {
    throw new RangeError(`Duration must be a whole number of milliseconds, got ${ms}`);
  }

  if (!Number.isSafeInteger(wholeMs)) {
    throw new RangeError(`Duration milliseconds ${wholeMs} outside safe integer range`);
  }

  const obj: DurationInternal = {
    [brand]: "Duration",
    milliseconds: wholeMs,
    _ms: wholeMs,
  };

  return Object.freeze(obj);
}

export type Duration = DurationType;

/** Extract whole milliseconds from a branded `Duration`. */
export function durationToMs(value: DurationType): number {
  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  const internal = value as unknown as Partial<DurationInternal>;

  if (typeof internal._ms !== "number" || !Number.isSafeInteger(internal._ms)) {
    throw new TypeError("expected a Duration built with Duration.ms / seconds / minutes / hours / days");
  }

  return internal._ms;
}

/** Extract whole microseconds from a branded `Duration`. */
export function durationToMicros(value: DurationType): number {
  return durationToMs(value) * MICROS_PER_MS;
}

/** Build a branded `Duration` from whole milliseconds. */
export function durationFromMs(ms: number): DurationType {
  return makeDuration(ms);
}

/** Build a branded `Duration` from whole microseconds (truncating sub-ms remainder). */
export function durationFromMicros(micros: number): DurationType {
  return makeDuration(Math.trunc(micros / MICROS_PER_MS));
}

export const Duration: DurationNamespace = Object.freeze({
  milliseconds(n: number): DurationType {
    return makeDuration(n);
  },
  seconds(n: number): DurationType {
    return makeDuration(n * MS_PER_SECOND);
  },
  minutes(n: number): DurationType {
    return makeDuration(n * MS_PER_MINUTE);
  },
  hours(n: number): DurationType {
    return makeDuration(n * MS_PER_HOUR);
  },
  days(n: number): DurationType {
    return makeDuration(n * MS_PER_DAY);
  },
});
