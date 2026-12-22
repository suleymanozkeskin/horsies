// Microsecond times of the end-to-end checks. The ledger holds whole microseconds from PostgreSQL; a TypeScript
// `Date` (from the public API) holds milliseconds. A time that the API gives as a `Date` is compared at millisecond
// precision: `microsOf` scales its milliseconds to microseconds with the sub-millisecond part as zero.

export type Micros = number;
/** An instant in whole microseconds since 1970-01-01T00:00:00Z. */

export function microsOf(value: Date): Micros {
  return value.getTime() * 1_000;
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
