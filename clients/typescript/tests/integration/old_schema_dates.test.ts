// The text forms of `h.date()`: which texts read, what a write gives, and the years that a write and a read must agree
// on. `test.failing` marks a promise that the schema of 0.9.0 does not keep: bun fails it when it starts to pass.
// The file needs no addon and no database.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import { decodeSchemaBytes, encodeSchemaBytes, h, type SchemaResult } from "../../horsies/src/v9/schema.ts";

const bytes = (text: string): Uint8Array => new TextEncoder().encode(text);

/** The value of a result; a refusal becomes an error, so a test can assert it with `assert.throws`. */
function valueOrRefusal<T>(result: SchemaResult<T>): T {
  if (!result.ok) {
    const refusal = new Error(result.error.message);

    refusal.name = "SchemaValidationError";
    throw refusal;
  }

  return result.value;
}

const readDate = (text: string): Date => valueOrRefusal(decodeSchemaBytes(h.date(), bytes(text)));
const writeDate = (value: Date): string => new TextDecoder().decode(valueOrRefusal(encodeSchemaBytes(h.date(), value)));

describe("the texts that h.date() reads", () => {
  test("Z and an offset read as the same instant; an offset of 0 is Z", () => {
    assert.equal(readDate('"2026-06-01T10:00:00Z"').toISOString(), "2026-06-01T10:00:00.000Z");
    assert.equal(readDate('"2026-06-01T10:00:00+02:00"').toISOString(), "2026-06-01T08:00:00.000Z");
    assert.equal(readDate('"2026-06-01T10:00:00-05:30"').toISOString(), "2026-06-01T15:30:00.000Z");
    assert.equal(readDate('"2026-06-01T10:00:00+00:00"').getTime(), readDate('"2026-06-01T10:00:00Z"').getTime());
  });

  test("a fraction of 1 to 9 digits reads, to the millisecond", () => {
    for (let digits = 1; digits <= 9; digits += 1) {
      const text = `"2026-06-01T10:00:00.${"123456789".slice(0, digits)}Z"`;
      const read = readDate(text);

      assert.equal(read.toISOString().slice(0, 20), "2026-06-01T10:00:00.", `${String(digits)} digits`);
      assert.equal(read.getUTCMilliseconds(), Number("123456789".slice(0, Math.min(digits, 3)).padEnd(3, "0")), `${String(digits)} digits`);
    }
  });

  test("the years 0 and 9999 read and write back unchanged", () => {
    assert.equal(writeDate(readDate('"0000-01-01T00:00:00Z"')), '"0000-01-01T00:00:00.000Z"');
    assert.equal(writeDate(readDate('"9999-12-31T23:59:59Z"')), '"9999-12-31T23:59:59.000Z"');
  });

  test("the year 10000 is refused at read", () => {
    assert.throws(() => readDate('"10000-01-01T00:00:00Z"'), { name: "SchemaValidationError" });
  });

  test.failing("a stored number is refused as a date (it reads as that many milliseconds after 1970)", () => {
    assert.throws(() => readDate("5"), { name: "SchemaValidationError" });
  });
});

describe("what h.date() writes", () => {
  test("a date writes as an ISO text with milliseconds and a Z", () => {
    assert.equal(writeDate(new Date(Date.UTC(2026, 5, 1, 10, 0, 0, 123))), '"2026-06-01T10:00:00.123Z"');
  });

  test("a date in the year 10000 is refused at write, or reads back as the same instant", () => {
    const value = new Date(Date.UTC(2026, 0, 1));

    value.setUTCFullYear(10_000);

    let written: string;

    try {
      written = writeDate(value);
    } catch {
      return;
    }

    assert.equal(readDate(written).getTime(), value.getTime());
  });

  test("a date before the year 0 is refused at write, or reads back as the same instant", () => {
    const value = new Date(Date.UTC(2026, 0, 1));

    value.setUTCFullYear(-1);

    let written: string;

    try {
      written = writeDate(value);
    } catch {
      return;
    }

    assert.equal(readDate(written).getTime(), value.getTime());
  });
});
