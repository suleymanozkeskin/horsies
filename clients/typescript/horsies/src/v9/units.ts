// Duration value object and unit conversions matching the frozen v9 API. A Duration holds microseconds.

import { brand } from "./types.ts";
import type { Duration as DurationType, DurationNamespace } from "./types.ts";

const MICROS_PER_MS = 1_000;
const MICROS_PER_SECOND = 1_000_000;
const MICROS_PER_MINUTE = 60_000_000;
const MICROS_PER_HOUR = 3_600_000_000;
const MICROS_PER_DAY = 86_400_000_000;

/** The part below one microsecond that a floating-point product may carry: `0.1 * 1000` is `100.00000000000001`. */
const WHOLE_MICROS_TOLERANCE = 1e-6;

interface DurationInternal extends DurationType {
  /** The length in microseconds. A value with a part below one microsecond is kept as it is: the call that takes the
   * `Duration` refuses it (`DURATION_NOT_WHOLE_MICROSECONDS`). */
  readonly _micros: number;
}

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

function makeDuration(micros: number): DurationType {
  if (!Number.isFinite(micros)) {
    throw new RangeError(`Duration must be a finite length of time, got ${micros} microseconds`);
  }

  const nearest = Math.round(micros);
  const whole = Math.abs(micros - nearest) <= WHOLE_MICROS_TOLERANCE;
  const kept = whole ? nearest : micros;

  if (Math.abs(kept) > Number.MAX_SAFE_INTEGER) {
    throw new RangeError(`Duration microseconds ${kept} outside safe integer range`);
  }

  const obj: DurationInternal = {
    [brand]: "Duration",
    milliseconds: kept / MICROS_PER_MS,
    _micros: kept,
  };

  return Object.freeze(obj);
}

export type Duration = DurationType;

/** Extract whole microseconds from a branded `Duration`.
 * @throws DurationNotWholeMicroseconds for a length with a part below one microsecond. */
export function durationToMicros(value: DurationType): number {
  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  const internal = value as unknown as Partial<DurationInternal>;

  if (typeof internal._micros !== "number" || !Number.isFinite(internal._micros)) {
    throw new TypeError("expected a Duration built with Duration.milliseconds / seconds / minutes / hours / days");
  }

  if (!Number.isInteger(internal._micros)) {
    throw new DurationNotWholeMicroseconds(internal._micros);
  }

  return internal._micros;
}

/** Build a branded `Duration` from microseconds. */
export function durationFromMicros(micros: number): DurationType {
  return makeDuration(micros);
}

export const Duration: DurationNamespace = Object.freeze({
  milliseconds(n: number): DurationType {
    return makeDuration(n * MICROS_PER_MS);
  },
  seconds(n: number): DurationType {
    return makeDuration(n * MICROS_PER_SECOND);
  },
  minutes(n: number): DurationType {
    return makeDuration(n * MICROS_PER_MINUTE);
  },
  hours(n: number): DurationType {
    return makeDuration(n * MICROS_PER_HOUR);
  },
  days(n: number): DurationType {
    return makeDuration(n * MICROS_PER_DAY);
  },
});
