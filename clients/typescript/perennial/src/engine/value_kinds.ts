// The text forms of the value kinds of `h` that JSON has no type for: the instant, the plain date, time and date-time,
// the uuid, the decimal and the bytes. Each form is the form of the core and of the Python client
// (`core/tests/fixtures/stored_forms/task_input.json`): a UTF-8 JSON string.
//
// A reader returns the value, or `null` when the text is not of the form of the kind. Pure functions; no I/O.

import { PerennialDefect } from "../defect.ts";
import { brand } from "./types.ts";
import { MICROS_PER_MILLISECOND } from "./units.ts";
import type { Instant as InstantType, InstantApi, PlainDate, PlainDateTime, PlainTime } from "./types.ts";

const MICROS_PER_SECOND = 1_000_000n;
const MICROS_PER_DAY = 86_400_000_000n;

/** The first and the last year of a date: the four-digit years of the text form (ISO 8601, RFC 3339), the years of
 * Python's `datetime`. */
const FIRST_YEAR = 1;
const LAST_YEAR = 9999;

// ----------------------------------------------------------------------------------------------------------------
// The calendar
// ----------------------------------------------------------------------------------------------------------------

function isLeapYear(year: number): boolean {
  return (year % 4 === 0 && year % 100 !== 0) || year % 400 === 0;
}

function daysInMonth(year: number, month: number): number {
  switch (month) {
    case 2:
      return isLeapYear(year) ? 29 : 28;
    case 4:
    case 6:
    case 9:
    case 11:
      return 30;
    default:
      return 31;
  }
}

/** The days from 1970-01-01 to the civil date (proleptic Gregorian calendar). */
function daysFromCivil(year: number, month: number, day: number): number {
  const shiftedYear = month <= 2 ? year - 1 : year;
  const era = Math.floor(shiftedYear / 400);
  const yearOfEra = shiftedYear - era * 400;
  const dayOfYear = Math.floor((153 * (month + (month > 2 ? -3 : 9)) + 2) / 5) + day - 1;
  const dayOfEra = yearOfEra * 365 + Math.floor(yearOfEra / 4) - Math.floor(yearOfEra / 100) + dayOfYear;

  return era * 146_097 + dayOfEra - 719_468;
}

/** The civil date of the days from 1970-01-01. */
function civilFromDays(days: number): PlainDate {
  const shifted = days + 719_468;
  const era = Math.floor(shifted / 146_097);
  const dayOfEra = shifted - era * 146_097;
  const yearOfEra = Math.floor((dayOfEra - Math.floor(dayOfEra / 1460) + Math.floor(dayOfEra / 36_524) - Math.floor(dayOfEra / 146_096)) / 365);
  const dayOfYear = dayOfEra - (365 * yearOfEra + Math.floor(yearOfEra / 4) - Math.floor(yearOfEra / 100));
  const monthIndex = Math.floor((5 * dayOfYear + 2) / 153);
  const day = dayOfYear - Math.floor((153 * monthIndex + 2) / 5) + 1;
  const month = monthIndex < 10 ? monthIndex + 3 : monthIndex - 9;
  const year = yearOfEra + era * 400 + (month <= 2 ? 1 : 0);

  return Object.freeze({ year, month, day });
}

function floorDivide(numerator: bigint, denominator: bigint): bigint {
  const quotient = numerator / denominator;

  return numerator % denominator !== 0n && numerator < 0n !== denominator < 0n ? quotient - 1n : quotient;
}

// ----------------------------------------------------------------------------------------------------------------
// The plain date, time and date-time
// ----------------------------------------------------------------------------------------------------------------

function isWholeNumberIn(value: unknown, low: number, high: number): value is number {
  return typeof value === "number" && Number.isInteger(value) && value >= low && value <= high;
}

/** Whether `value` is a plain date that exists (years 1 to 9999). */
export function isPlainDate(value: unknown): value is PlainDate {
  if (value === null || typeof value !== "object") {
    return false;
  }

  // SAFETY: the check above leaves a non-null object; each member is checked as a number below.
  const { year, month, day } = value as Record<string, unknown>;

  return (
    isWholeNumberIn(year, FIRST_YEAR, LAST_YEAR) &&
    isWholeNumberIn(month, 1, 12) &&
    isWholeNumberIn(day, 1, daysInMonth(year, month))
  );
}

/** Whether `value` is a plain time (hour 0 to 23, minute and second 0 to 59, microsecond 0 to 999,999). */
export function isPlainTime(value: unknown): value is PlainTime {
  if (value === null || typeof value !== "object") {
    return false;
  }

  // SAFETY: the check above leaves a non-null object; each member is checked as a number below.
  const { hour, minute, second, microsecond } = value as Record<string, unknown>;

  return (
    isWholeNumberIn(hour, 0, 23) &&
    isWholeNumberIn(minute, 0, 59) &&
    isWholeNumberIn(second, 0, 59) &&
    isWholeNumberIn(microsecond, 0, 999_999)
  );
}

/** Whether `value` is a plain date-time: a plain date and a plain time. */
export function isPlainDateTime(value: unknown): value is PlainDateTime {
  if (value === null || typeof value !== "object") {
    return false;
  }

  // SAFETY: the check above leaves a non-null object; each member is checked as a plain date and a plain time below.
  const { date, time } = value as Record<string, unknown>;

  return isPlainDate(date) && isPlainTime(time);
}

function padded(value: number, width: number): string {
  return String(value).padStart(width, "0");
}

export function plainDateText(date: PlainDate): string {
  return `${padded(date.year, 4)}-${padded(date.month, 2)}-${padded(date.day, 2)}`;
}

/** `HH:MM:SS`, and `.ffffff` (six digits) when the microsecond is not 0: the form of Python's `isoformat`. */
export function plainTimeText(time: PlainTime): string {
  const whole = `${padded(time.hour, 2)}:${padded(time.minute, 2)}:${padded(time.second, 2)}`;

  return time.microsecond === 0 ? whole : `${whole}.${padded(time.microsecond, 6)}`;
}

export function plainDateTimeText(value: PlainDateTime): string {
  return `${plainDateText(value.date)}T${plainTimeText(value.time)}`;
}

const DATE_PART = /^(\d{4})-(\d{2})-(\d{2})$/u;
const TIME_PART = /^(\d{2}):(\d{2})(?::(\d{2})(?:\.(\d{1,6}))?)?$/u;

/** The plain date of `YYYY-MM-DD`, or `null`. */
export function readPlainDate(text: string): PlainDate | null {
  const match = DATE_PART.exec(text);

  if (match === null) {
    return null;
  }

  const date = { year: Number(match[1]), month: Number(match[2]), day: Number(match[3]) };

  return isPlainDate(date) ? Object.freeze(date) : null;
}

/** The plain time of `HH:MM[:SS[.f]]` with one to six fraction digits, or `null`. A text with an offset is no plain time. */
export function readPlainTime(text: string): PlainTime | null {
  const match = TIME_PART.exec(text);

  if (match === null) {
    return null;
  }

  const time = {
    hour: Number(match[1]),
    minute: Number(match[2]),
    second: Number(match[3] ?? "0"),
    microsecond: Number((match[4] ?? "").padEnd(6, "0")),
  };

  return isPlainTime(time) ? Object.freeze(time) : null;
}

/** The plain date-time of `<date>T<time>`, or `null`. A text with an offset is no plain date-time. */
export function readPlainDateTime(text: string): PlainDateTime | null {
  const parts = text.split("T");

  if (parts.length !== 2) {
    return null;
  }

  const date = readPlainDate(parts[0] ?? "");
  const time = readPlainTime(parts[1] ?? "");

  return date === null || time === null ? null : Object.freeze({ date, time });
}

// ----------------------------------------------------------------------------------------------------------------
// The instant
// ----------------------------------------------------------------------------------------------------------------

const FIRST_INSTANT_MICROS = BigInt(daysFromCivil(FIRST_YEAR, 1, 1)) * MICROS_PER_DAY;
const LAST_INSTANT_MICROS = BigInt(daysFromCivil(LAST_YEAR, 12, 31)) * MICROS_PER_DAY + MICROS_PER_DAY - 1n;

function isInstantRange(micros: bigint): boolean {
  return micros >= FIRST_INSTANT_MICROS && micros <= LAST_INSTANT_MICROS;
}

/** The one class of instants: `Instant.fromEpochMicroseconds` and `Instant.fromDate` are the only way to make one. */
class InstantValue implements InstantType {
  readonly [brand] = "Instant" as const;
  readonly epochMicroseconds: bigint;

  constructor(micros: bigint) {
    this.epochMicroseconds = micros;
    Object.freeze(this);
  }

  toDate(): Date {
    return new Date(Number(floorDivide(this.epochMicroseconds, 1000n)));
  }

  equals(other: InstantType): boolean {
    return this.epochMicroseconds === other.epochMicroseconds;
  }

  valueOf(): bigint {
    return this.epochMicroseconds;
  }

  toString(): string {
    return instantText(this);
  }

  toJSON(): string {
    return instantText(this);
  }
}

function makeInstant(micros: bigint): InstantType {
  if (!isInstantRange(micros)) {
    throw new PerennialDefect("Instant", `${micros} microseconds since the epoch are outside the years 1 to 9999`);
  }

  return new InstantValue(micros);
}

export type Instant = InstantType;

export const Instant: InstantApi = Object.freeze({
  fromEpochMicroseconds(count: bigint): InstantType {
    if (typeof count !== "bigint") {
      throw new PerennialDefect("Instant", `expected a bigint of microseconds, got ${typeof count}`);
    }

    return makeInstant(count);
  },
  fromDate(date: Date): InstantType {
    if (!(date instanceof Date) || Number.isNaN(date.getTime())) {
      throw new PerennialDefect("Instant", "expected a valid Date");
    }

    return makeInstant(BigInt(date.getTime()) * 1000n);
  },
});

/** Whether `value` is an `Instant` that `Instant` made. */
export function isInstant(value: unknown): value is InstantType {
  return value instanceof InstantValue;
}

/** Whether an argument of a caller is a time, and not a length of time. */
export function isTime(value: unknown): value is Date | InstantType {
  return value instanceof Date || isInstant(value);
}

/** The microseconds since the epoch of a time that a caller gave. An invalid `Date` has none: `NaN`. */
export function timeToMicros(time: Date | InstantType): number {
  return isInstant(time) ? Number(time.epochMicroseconds) : time.getTime() * MICROS_PER_MILLISECOND;
}

/** The exact microseconds since the epoch of a valid time that a caller gave. */
export function exactMicros(time: Date | InstantType): bigint {
  return isInstant(time) ? time.epochMicroseconds : BigInt(time.getTime()) * 1_000n;
}

/** The UTC text of a valid time that a caller gave. */
export function timeText(time: Date | InstantType): string {
  return isInstant(time) ? instantText(time) : time.toISOString();
}

/** `YYYY-MM-DDTHH:MM:SS[.ffffff]Z`: UTC, and a six-digit fraction when the microsecond is not 0. */
export function instantText(instant: InstantType): string {
  const micros = instant.epochMicroseconds;
  const days = floorDivide(micros, MICROS_PER_DAY);
  const inDay = micros - days * MICROS_PER_DAY;
  const seconds = inDay / MICROS_PER_SECOND;
  const date = civilFromDays(Number(days));

  const time: PlainTime = {
    hour: Number(seconds / 3600n),
    minute: Number((seconds % 3600n) / 60n),
    second: Number(seconds % 60n),
    microsecond: Number(inDay % MICROS_PER_SECOND),
  };

  return `${plainDateText(date)}T${plainTimeText(time)}Z`;
}

const INSTANT_TEXT = /^(\d{4}-\d{2}-\d{2})T(\d{2}:\d{2}(?::\d{2}(?:\.\d{1,6})?)?)(Z|[+-]\d{2}:\d{2})$/u;

/** The instant of a text with a date, a time and an offset (`Z` or `+hh:mm`), or `null`. A text with no offset names no
 * instant; a fraction has one to six digits; the instant is in the years 1 to 9999. */
export function readInstant(text: string): InstantType | null {
  const match = INSTANT_TEXT.exec(text);

  if (match === null) {
    return null;
  }

  const date = readPlainDate(match[1] ?? "");
  const time = readPlainTime(match[2] ?? "");
  const offsetMicros = offsetMicrosOf(match[3] ?? "");

  if (date === null || time === null || offsetMicros === null) {
    return null;
  }

  const local =
    BigInt(daysFromCivil(date.year, date.month, date.day)) * MICROS_PER_DAY +
    BigInt(time.hour * 3600 + time.minute * 60 + time.second) * MICROS_PER_SECOND +
    BigInt(time.microsecond);

  const utc = local - offsetMicros;

  return isInstantRange(utc) ? makeInstant(utc) : null;
}

/** The offset of `Z` or `+hh:mm` in microseconds (hour 0 to 23, minute 0 to 59), or `null`. */
function offsetMicrosOf(offset: string): bigint | null {
  if (offset === "Z") {
    return 0n;
  }

  const hours = Number(offset.slice(1, 3));
  const minutes = Number(offset.slice(4, 6));

  if (hours > 23 || minutes > 59) {
    return null;
  }

  const magnitude = BigInt(hours * 3600 + minutes * 60) * MICROS_PER_SECOND;

  return offset.startsWith("-") ? -magnitude : magnitude;
}

// ----------------------------------------------------------------------------------------------------------------
// The uuid, the decimal and the bytes
// ----------------------------------------------------------------------------------------------------------------

const UUID_TEXT = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/iu;

/** The canonical uuid text (lower case, hyphens), or `null` when the text is no uuid in the hyphenated form. */
export function readUuid(text: string): string | null {
  return UUID_TEXT.test(text) ? text.toLowerCase() : null;
}

const DECIMAL_TEXT = /^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$/u;

/** Whether the text is a finite decimal number: sign, digits, an optional point, an optional exponent. The text is kept
 * as it is (`1.10` stays `1.10`). */
export function isDecimalText(text: string): boolean {
  return DECIMAL_TEXT.test(text);
}

/** The letters of base64 text and its padding at the end. The pattern repeats one letter, not a group: a repeated group
 * uses the stack for each turn, and a text of some megabytes is past it (`RangeError` in Node, no match in Bun). */
const BASE64_LETTERS = /^[A-Za-z0-9+/]*={0,2}$/u;

/** The letters of one base64 group: padded text is whole groups. */
const BASE64_GROUP_LETTERS = 4;

export function base64Text(bytes: Uint8Array): string {
  return Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength).toString("base64");
}

/** The bytes that `Buffer` read, in memory of their own: that of `read` when it is its alone, else a copy. Node reads a
 * short text into memory that other buffers use too. */
function ownBytes(read: Buffer): Uint8Array {
  return read.byteOffset === 0 && read.byteLength === read.buffer.byteLength
    ? new Uint8Array(read.buffer, 0, read.byteLength)
    : new Uint8Array(read);
}

/** The bytes of padded base64 text, or `null` when the text is no base64 (the rule of Python's `b64decode(validate=True)`). */
export function readBase64(text: string): Uint8Array | null {
  if (text.length % BASE64_GROUP_LETTERS !== 0 || !BASE64_LETTERS.test(text)) {
    return null;
  }

  return ownBytes(Buffer.from(text, "base64"));
}

// ----------------------------------------------------------------------------------------------------------------
// Fast zero-regex readers for text already validated by the core byte checker
// ----------------------------------------------------------------------------------------------------------------

function parseDigits2(text: string, offset: number): number {
  return (text.charCodeAt(offset) - 48) * 10 + (text.charCodeAt(offset + 1) - 48);
}

function parseDigits4(text: string, offset: number): number {
  return (
    (text.charCodeAt(offset) - 48) * 1000 +
    (text.charCodeAt(offset + 1) - 48) * 100 +
    (text.charCodeAt(offset + 2) - 48) * 10 +
    (text.charCodeAt(offset + 3) - 48)
  );
}

function parseFractionMicros(text: string, start: number, end: number): number {
  let micros = 0;
  let scale = 100_000;

  for (let i = start; i < end; i += 1) {
    micros += (text.charCodeAt(i) - 48) * scale;
    scale = (scale / 10) | 0;
  }

  return micros;
}

/** Fast plain date from `YYYY-MM-DD` already validated by the core byte checker. */
export function readPlainDateTrusted(text: string): PlainDate {
  return Object.freeze({
    year: parseDigits4(text, 0),
    month: parseDigits2(text, 5),
    day: parseDigits2(text, 8),
  });
}

function readPlainTimeRange(text: string, start: number, end: number): PlainTime {
  const len = end - start;
  const hour = parseDigits2(text, start);
  const minute = parseDigits2(text, start + 3);
  const second = len >= 8 ? parseDigits2(text, start + 6) : 0;
  const microsecond = len > 9 ? parseFractionMicros(text, start + 9, end) : 0;

  return Object.freeze({ hour, minute, second, microsecond });
}

/** Fast plain time from `HH:MM[:SS[.f]]` already validated by the core byte checker. */
export function readPlainTimeTrusted(text: string): PlainTime {
  return readPlainTimeRange(text, 0, text.length);
}

/** Fast plain date-time from `<date>T<time>` already validated by the core byte checker. */
export function readPlainDateTimeTrusted(text: string): PlainDateTime {
  return Object.freeze({
    date: readPlainDateTrusted(text),
    time: readPlainTimeRange(text, 11, text.length),
  });
}

/** Fast instant from ISO 8601 text already validated by the core byte checker (years 1 to 9999). */
export function readInstantTrusted(text: string): InstantType {
  const len = text.length;
  const year = parseDigits4(text, 0);
  const month = parseDigits2(text, 5);
  const day = parseDigits2(text, 8);
  let offsetSeconds = 0;
  let timeEnd = len - 1;

  // 'Z' is 90; otherwise offset is [+-]HH:MM at [len - 6, len).
  if (text.charCodeAt(len - 1) !== 90) {
    const sign = text.charCodeAt(len - 6) === 45 ? -1 : 1;

    offsetSeconds = sign * (parseDigits2(text, len - 5) * 3600 + parseDigits2(text, len - 2) * 60);
    timeEnd = len - 6;
  }

  const timeLen = timeEnd - 11;
  const hour = parseDigits2(text, 11);
  const minute = parseDigits2(text, 14);
  const second = timeLen >= 8 ? parseDigits2(text, 17) : 0;
  const micros = timeLen > 9 ? parseFractionMicros(text, 20, timeEnd) : 0;
  const inDayMicros = (hour * 3600 + minute * 60 + second - offsetSeconds) * 1_000_000 + micros;
  const utc = BigInt(daysFromCivil(year, month, day)) * MICROS_PER_DAY + BigInt(inDayMicros);

  return new InstantValue(utc);
}

/** Fast base64 bytes from text already validated by the core byte checker. */
export function readBase64Trusted(text: string): Uint8Array {
  return text.length === 0 ? new Uint8Array(0) : ownBytes(Buffer.from(text, "base64"));
}
