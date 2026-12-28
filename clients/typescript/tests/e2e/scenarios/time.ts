// Microsecond times of the end-to-end checks. The ledger holds whole microseconds from PostgreSQL, and a time of the
// public API is an `Instant`, which holds them too.

import { timeToMicros } from "../../../perennial/src/engine/value_kinds.ts";

/** An instant in whole microseconds since 1970-01-01T00:00:00Z. */
import type * as H from "../../../perennial/src/index.ts";

export type Micros = number;

/** The microseconds of a time of the public API, or of a `Date` that the test took itself. */
export function microsOf(value: Date | H.Instant): Micros {
  return timeToMicros(value);
}

export function microsToDate(micros: Micros): Date {
  return new Date(Math.floor(micros / 1_000));
}

export function microsText(micros: Micros): string {
  const millis = Math.floor(micros / 1_000);
  const below = Math.trunc(micros - millis * 1_000);
  const iso = new Date(millis).toISOString();
  const micro = String(Math.abs(below)).padStart(3, "0");

  return `${iso.slice(0, -1)}${below >= 0 ? "" : "-"}${micro}Z`;
}
