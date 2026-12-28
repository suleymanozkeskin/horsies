// The refusal matrix of the value schemas: valid values and nearby invalid values of each kind of `h`, at the schema
// write (definition, send, graph binding, return) and at the stored-value read (read and deploy type checks). The
// Python matrix in `clients/python/tests/e2e/generated/refusal_matrix.py` is the oracle; the duration kind has no `h`
// schema (`Duration` is not a wire value kind in TypeScript), so it has no row here. The kinds `int64`, `plainDateTime`
// and `json` have no Python counterpart with a distinct type and are rows here.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { decodeSchemaBytes, encodeSchemaBytes, h } from "../../perennial/src/engine/schema.ts";
import type { SchemaResult } from "../../perennial/src/engine/schema.ts";
import { Instant } from "../../perennial/src/engine/value_kinds.ts";
import type { Schema } from "../../perennial/src/engine/types.ts";

const UTF8 = new TextEncoder();

interface Row {
  readonly name: string;
  readonly schema: Schema<unknown>;
  readonly valid: readonly unknown[];
  readonly invalidWrite: readonly unknown[];
  readonly invalidStored: readonly string[];
}

const DATE = { year: 2026, month: 8, day: 12 } as const;
const TIME = { hour: 9, minute: 10, second: 12, microsecond: 654_321 } as const;

const ROWS: readonly Row[] = [
  { name: "none", schema: h.none(), valid: [null], invalidWrite: [0, ""], invalidStored: ["0", '""'] },
  { name: "bool", schema: h.bool(), valid: [false, true], invalidWrite: [0, "true"], invalidStored: ["0", '"true"'] },
  {
    name: "int",
    schema: h.int(),
    valid: [0, 9_007_199_254_740_991],
    invalidWrite: [1.5, "7", 9_007_199_254_740_992],
    invalidStored: ["1.5", '"7"', "9007199254740992"],
  },
  {
    name: "float",
    schema: h.float(),
    valid: [1.5, -2.25],
    invalidWrite: [Number.NaN, Number.POSITIVE_INFINITY, "1.5"],
    invalidStored: ['"1.5"', "true"],
  },
  {
    name: "string",
    schema: h.string(),
    valid: ["", "héllo 😀"],
    invalidWrite: [7, false],
    invalidStored: ["7", "false"],
  },
  {
    name: "bytes",
    schema: h.bytes(),
    valid: [new Uint8Array(), Uint8Array.from([0, 1, 255])],
    invalidWrite: [[1, 2, 3], "AAEC"],
    invalidStored: ['"abc"', '"***"', "[1,2,3]"],
  },
  {
    name: "instant",
    schema: h.instant(),
    valid: [Instant.fromEpochMicroseconds(1_786_525_812_654_321n)],
    invalidWrite: [new Date(0), "2030-01-01T00:00:00Z"],
    invalidStored: ['"not-a-date"', '"2030-01-02"'],
  },
  {
    name: "plain-date",
    schema: h.plainDate(),
    valid: [DATE],
    invalidWrite: [{ year: 2026, month: 2, day: 30 }, "2026-08-12"],
    invalidStored: ['"2026-02-30"', "5"],
  },
  {
    name: "plain-time",
    schema: h.plainTime(),
    valid: [TIME],
    invalidWrite: [{ ...TIME, hour: 24 }, "09:10:12"],
    invalidStored: ['"24:00:00"', "5"],
  },
  {
    name: "decimal",
    schema: h.decimal(),
    valid: ["1.10", "-0.5"],
    invalidWrite: [1.5, 10n, "NaN"],
    invalidStored: ['"not-a-decimal"', "1.5"],
  },
  {
    name: "uuid",
    schema: h.uuid(),
    valid: ["0192f3b4-5c6d-7e8f-9a0b-1c2d3e4f5a6b"],
    invalidWrite: ["not-a-uuid", 5],
    invalidStored: ['"not-a-uuid"', "5"],
  },
  {
    name: "enum",
    schema: h.enumOf(["red", "green"] as const),
    valid: ["red"],
    invalidWrite: ["blue", 5],
    invalidStored: ['"blue"', "5"],
  },
  {
    name: "array",
    schema: h.array(h.int()),
    valid: [[], [1, 2, 3]],
    invalidWrite: ["x", [1, "x"]],
    invalidStored: ['"x"', '[1,"x"]'],
  },
  {
    name: "map",
    schema: h.map(h.int()),
    valid: [new Map<string, number>(), new Map([["a", 1]])],
    invalidWrite: [{ a: 1 }, new Map([["a", "x"]])],
    invalidStored: ["[1,2]", '{"a":"x"}'],
  },
  {
    name: "record",
    schema: h.object({ x: h.int(), name: h.string() }),
    valid: [{ x: 1, name: "a" }],
    invalidWrite: [null, { x: 1 }, { x: 1, name: "a", extra: 2 }],
    invalidStored: ['{"x":1}', '{"x":1,"name":"a","extra":2}', "5"],
  },
  {
    name: "optional",
    schema: h.optional(h.int()),
    valid: [undefined, 7],
    invalidWrite: [1.5, "7"],
    invalidStored: ["1.5", '"7"'],
  },
  {
    name: "int64",
    schema: h.int64(),
    valid: [0n, 9_223_372_036_854_775_807n],
    invalidWrite: [9_223_372_036_854_775_808n, 5],
    invalidStored: ["9223372036854775808", "5.0", '"5"'],
  },
  {
    name: "plain-date-time",
    schema: h.plainDateTime(),
    valid: [{ date: DATE, time: TIME }],
    invalidWrite: [{ date: DATE, time: { ...TIME, minute: 60 } }, "2026-08-12T09:10:12"],
    invalidStored: ['"2026-08-12T09:10:12Z"', '"2026-08-12"'],
  },
  {
    name: "json",
    schema: h.json(),
    valid: [null, { z: [1, true, null], a: "x" }],
    invalidWrite: [Number.NaN, new Set([1])],
    invalidStored: ['"\\ud800"', '{"a":1'],
  },
];

function mustOk<T>(result: SchemaResult<T>): T {
  if (!result.ok) {
    assert.fail(result.error.message);
  }

  return result.value;
}

describe("the TypeScript refusal matrix of the h schemas", () => {
  for (const row of ROWS) {
    it(`${row.name}: writes every valid value and reads it back`, () => {
      for (const value of row.valid) {
        const written = mustOk(encodeSchemaBytes(row.schema, value));
        const read = mustOk(decodeSchemaBytes(row.schema, written));
        const rewritten = mustOk(encodeSchemaBytes(row.schema, read));

        assert.deepEqual(rewritten, written, `${row.name} valid ${String(value)}`);
      }
    });

    it(`${row.name}: refuses every nearby invalid write`, () => {
      for (const value of row.invalidWrite) {
        const result = encodeSchemaBytes(row.schema, value);

        assert.equal(result.ok, false, `${row.name} accepted ${String(value)}`);
      }
    });

    it(`${row.name}: refuses every nearby invalid stored text`, () => {
      for (const text of row.invalidStored) {
        const result = decodeSchemaBytes(row.schema, UTF8.encode(text));

        assert.equal(result.ok, false, `${row.name} read ${text}`);
      }
    });
  }
});
