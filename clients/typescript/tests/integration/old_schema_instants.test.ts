// The text forms of `h.instant()`: which texts read, what a write gives, and the years that a write and a read must
// agree on. The file needs no addon and no database.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import { h } from "../../perennial/src/engine/schema.ts";
import { Instant } from "../../perennial/src/engine/value_kinds.ts";
import { decodeSchemaBytes, encodeSchemaBytes } from "../support/schema_throwing.ts";

const bytes = (text: string): Uint8Array => new TextEncoder().encode(text);

const readInstant = (text: string): Instant => decodeSchemaBytes(h.instant(), bytes(text));
const writeInstant = (value: Instant): string => new TextDecoder().decode(encodeSchemaBytes(h.instant(), value));
const microsOf = (text: string): bigint => readInstant(`"${text}"`).epochMicroseconds;

describe("the texts that h.instant() reads", () => {
  test("Z and an offset read as the same instant; an offset of 0 is Z", () => {
    assert.equal(readInstant('"2026-06-01T10:00:00Z"').toDate().toISOString(), "2026-06-01T10:00:00.000Z");
    assert.equal(readInstant('"2026-06-01T10:00:00+02:00"').toDate().toISOString(), "2026-06-01T08:00:00.000Z");
    assert.equal(readInstant('"2026-06-01T10:00:00-05:30"').toDate().toISOString(), "2026-06-01T15:30:00.000Z");
    assert.equal(microsOf("2026-06-01T10:00:00+00:00"), microsOf("2026-06-01T10:00:00Z"));
  });

  test("a fraction of 1 to 6 digits reads exactly; 7 digits are refused", () => {
    for (let digits = 1; digits <= 6; digits += 1) {
      const fraction = "123456".slice(0, digits);
      const read = microsOf(`2026-06-01T10:00:00.${fraction}Z`);
      const whole = microsOf("2026-06-01T10:00:00Z");

      assert.equal(read - whole, BigInt(fraction.padEnd(6, "0")), `${String(digits)} digits`);
    }

    assert.throws(() => readInstant('"2026-06-01T10:00:00.1234567Z"'), { name: "SchemaValidationError" });
  });

  test("a text with no offset names no instant and is refused", () => {
    assert.throws(() => readInstant('"2026-06-01T10:00:00"'), { name: "SchemaValidationError" });
  });

  test("the years 1 and 9999 read and write back unchanged", () => {
    assert.equal(writeInstant(readInstant('"0001-01-01T00:00:00Z"')), '"0001-01-01T00:00:00Z"');
    assert.equal(writeInstant(readInstant('"9999-12-31T23:59:59.999999Z"')), '"9999-12-31T23:59:59.999999Z"');
  });

  test("the year 0, the year 10000 and an offset that leaves the years 1 to 9999 are refused at read", () => {
    assert.throws(() => readInstant('"0000-01-01T00:00:00Z"'), { name: "SchemaValidationError" });
    assert.throws(() => readInstant('"10000-01-01T00:00:00Z"'), { name: "SchemaValidationError" });
    assert.throws(() => readInstant('"0001-01-01T00:00:00+02:00"'), { name: "SchemaValidationError" });
    assert.throws(() => readInstant('"9999-12-31T23:59:59-02:00"'), { name: "SchemaValidationError" });
  });

  test("a date that does not exist is refused", () => {
    assert.throws(() => readInstant('"2026-02-29T00:00:00Z"'), { name: "SchemaValidationError" });
    assert.throws(() => readInstant('"2026-13-01T00:00:00Z"'), { name: "SchemaValidationError" });
    assert.throws(() => readInstant('"2026-06-01T24:00:00Z"'), { name: "SchemaValidationError" });
    assert.throws(() => readInstant('"2026-06-01T10:00:60Z"'), { name: "SchemaValidationError" });
    assert.equal(writeInstant(readInstant('"2024-02-29T00:00:00Z"')), '"2024-02-29T00:00:00Z"');
  });

  test("a stored number is refused as an instant", () => {
    assert.throws(() => readInstant("5"), { name: "SchemaValidationError" });
  });
});

describe("what h.instant() writes", () => {
  test("an instant writes as an ISO text with a Z, and a six-digit fraction when the microsecond is not 0", () => {
    assert.equal(writeInstant(Instant.fromDate(new Date(Date.UTC(2026, 5, 1, 10, 0, 0, 123)))), '"2026-06-01T10:00:00.123000Z"');
    assert.equal(writeInstant(Instant.fromDate(new Date(Date.UTC(2026, 5, 1, 10, 0, 0, 0)))), '"2026-06-01T10:00:00Z"');
  });

  test("the microseconds of an instant survive a write and a read; a Date keeps the milliseconds", () => {
    const written = readInstant('"2026-08-12T09:10:12.654321Z"');

    assert.equal(writeInstant(written), '"2026-08-12T09:10:12.654321Z"');
    assert.equal(written.epochMicroseconds % 1000n, 321n);
    assert.equal(written.toDate().getUTCMilliseconds(), 654);
  });

  test("an instant before 1970 writes and reads back (the microsecond below zero rounds down for a Date)", () => {
    const before = Instant.fromEpochMicroseconds(-1n);

    assert.equal(writeInstant(before), '"1969-12-31T23:59:59.999999Z"');
    assert.equal(readInstant('"1969-12-31T23:59:59.999999Z"').epochMicroseconds, -1n);
    assert.equal(before.toDate().getTime(), -1);
  });

  test("a value that is no Instant is refused: a Date, a text, a number", () => {
    const encode = (value: unknown): Uint8Array => encodeSchemaBytes(h.instant(), value as Instant);

    assert.throws(() => encode(new Date(0)), { name: "SchemaValidationError" });
    assert.throws(() => encode("2026-06-01T10:00:00Z"), { name: "SchemaValidationError" });
    assert.throws(() => encode(5), { name: "SchemaValidationError" });
    assert.throws(() => encode({ epochMicroseconds: 0n }), { name: "SchemaValidationError" });
  });

  test("an instant outside the years 1 to 9999, and an invalid Date, are a defect of the code that makes them", () => {
    assert.throws(() => Instant.fromEpochMicroseconds(253_402_300_800_000_000n), { name: "PerennialDefect" });
    assert.throws(() => Instant.fromEpochMicroseconds(-62_135_596_800_000_001n), { name: "PerennialDefect" });
    assert.throws(() => Instant.fromDate(new Date(Number.NaN)), { name: "PerennialDefect" });

    const value = new Date(Date.UTC(2026, 0, 1));

    value.setUTCFullYear(10_000);
    assert.throws(() => Instant.fromDate(value), { name: "PerennialDefect" });
  });
});
