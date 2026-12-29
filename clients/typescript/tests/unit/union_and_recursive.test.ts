// `h.union` and `h.recursive`: each outcome of the builders, of the choice of a member, and of the depth bounds.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { collectRecordUnions } from "../../perennial/src/check/record_unions.ts";
import type { RecordUnionWire } from "../../perennial/src/check/record_unions.ts";
import { PerennialDefect } from "../../perennial/src/defect.ts";
import { defineTask } from "../../perennial/src/engine/definitions.ts";
import { WalkWork, atOnce } from "../../perennial/src/engine/pieces.ts";
import { ERROR_DATA_LEVELS_AROUND, decodeSchemaBytes, encodeInPieces, encodeSchemaBytes, h, schemaTypeText } from "../../perennial/src/engine/schema.ts";
import type { SchemaResult } from "../../perennial/src/engine/schema.ts";
import type { Schema } from "../../perennial/src/engine/types.ts";
import { Duration } from "../../perennial/src/engine/units.ts";

interface Section {
  readonly title: string;
  readonly children: readonly Section[];
}

const Section = h.recursive<Section>("Section", (section) => h.object({ title: h.string(), children: h.array(section) }));

const Card = h.object({ kind: h.enumOf(["card"]), last4: h.string() });
const Transfer = h.object({ kind: h.enumOf(["transfer"]), iban: h.string() });
const Payment = h.union([Card, Transfer]);

function writeSchemaText(schema: Schema<unknown>, value: unknown): SchemaResult<string> {
  const result = encodeSchemaBytes(schema, value);

  return result.ok ? { ok: true, value: new TextDecoder().decode(result.value) } : result;
}

/** The encode of the data of a declared error, as a body end does it. */
function encodeErrorDataBytes(schema: Schema<unknown>, data: unknown): SchemaResult<Uint8Array> {
  return atOnce(encodeInPieces(schema, data, new WalkWork(undefined), ERROR_DATA_LEVELS_AROUND));
}

function written(schema: Schema<unknown>, value: unknown): string {
  const result = writeSchemaText(schema, value);
  assert.ok(result.ok, result.ok ? "" : result.error.message);

  return result.value;
}

function refusedWrite(schema: Schema<unknown>, value: unknown): string {
  const result = writeSchemaText(schema, value);
  assert.ok(!result.ok, "the value is written");

  return result.error.message;
}

function read(schema: Schema<unknown>, text: string): unknown {
  const result = decodeSchemaBytes(schema, new TextEncoder().encode(text));
  assert.ok(result.ok, result.ok ? "" : result.error.message);

  return result.value;
}

function refusedRead(schema: Schema<unknown>, text: string): string {
  const result = decodeSchemaBytes(schema, new TextEncoder().encode(text));
  assert.ok(!result.ok, "the text is read");

  return result.error.message;
}

/** A section with `count` sections below it, one inside the other. */
function chain(count: number): Section {
  let section: Section = { title: "leaf", children: [] };

  for (let level = 0; level < count; level += 1) {
    section = { title: "node", children: [section] };
  }

  return section;
}

function chainText(count: number): string {
  return `${'{"title":"node","children":['.repeat(count)}{"title":"leaf","children":[]}${"]}".repeat(count)}`;
}

/** `count` arrays, one inside the other. */
function nested(count: number): unknown {
  let value: unknown = 1;

  for (let level = 0; level < count; level += 1) {
    value = [value];
  }

  return value;
}

describe("the 200 levels of a written value", () => {
  it("counts the input object as one level, as the core does", () => {
    const input = h.object({ items: h.json() });
    assert.ok(writeSchemaText(input, { items: nested(199) }).ok);
    assert.match(refusedWrite(input, { items: nested(200) }), /expected a value of at most 200 JSON levels$/u);
  });

  it("counts the outcome of a node as one level", () => {
    const task = defineTask({ name: "deep", input: h.none(), output: h.json(), execution: "SHARED_ASYNC", timeout: Duration.seconds(5) });
    const outcome = h.nodeOutcome(task);
    assert.ok(writeSchemaText(outcome, { kind: "COMPLETED", value: nested(199) }).ok);
    assert.match(refusedWrite(outcome, { kind: "COMPLETED", value: nested(200) }), /expected a value of at most 200 JSON levels$/u);
  });

  it("takes one level less for the data of a declared error", () => {
    const data = h.object({ items: h.json() });
    assert.ok(encodeErrorDataBytes(data, { items: nested(198) }).ok);
    const above = encodeErrorDataBytes(data, { items: nested(199) });
    assert.ok(!above.ok);
    assert.match(above.error.message, /expected a value of at most 200 JSON levels$/u);
  });

  it("does not count an enum value as a level", () => {
    let schema: Schema<unknown> = h.enumOf(["a"]);
    let value: unknown = "a";

    for (let level = 0; level < 200; level += 1) {
      schema = h.array(schema);
      value = [value];
    }

    assert.ok(writeSchemaText(schema, value).ok);
  });
});

describe("a value with two faults is refused for the first one in the order of its text", () => {
  const twice = (first: unknown, second: unknown): string => refusedWrite(h.json(), { a: first, b: second });
  const tooLong = 10n ** 4300n;

  it("in h.json", () => {
    assert.equal(twice(Number.NaN, "\ud800"), "$[entry 0]: expected finite number");
    assert.match(twice("\ud800", Number.NaN), /^\$\[entry 0\]: expected text/u);
    assert.equal(twice(tooLong, Number.NaN), "$[entry 0]: expected integer of at most 4300 digits");
    assert.match(refusedWrite(h.json(), { a: Number.NaN, __h_x: 1 }), /finite number$/u);
    assert.match(refusedWrite(h.json(), { __h_x: 1, a: Number.NaN }), /Perennial reserves/u);
    assert.match(refusedWrite(h.json(), { a: nested(200), b: Number.NaN }), /at most 200 JSON levels$/u);
    assert.match(refusedWrite(h.json(), { a: Number.NaN, b: nested(200) }), /finite number$/u);
  });

  it("in a map", () => {
    const map = h.map(h.float());
    assert.match(refusedWrite(map, new Map([["a", Number.NaN], ["__perennial_x", 1]])), /finite number$/u);
    assert.match(refusedWrite(map, new Map([["__perennial_x", 1], ["a", Number.NaN]])), /Perennial reserves/u);
  });

  it("refuses a member that a record does not name before its fields, in a write and in a read", () => {
    const record = h.object({ a: h.float() });
    assert.match(refusedWrite(record, { a: Number.NaN, z: 1 }), /^\$\[entry 1\]: expected no member/u);
    assert.match(refusedRead(record, '{"a":"x","z":1}'), /^\$\[entry 1\]: expected no member/u);
  });

  it("refuses a field with a reserved name", () => {
    assert.match(refusedWrite(h.object({ __h_field: h.int() }), { __h_field: 1 }), /Perennial reserves/u);
  });
});

describe("an h.object field of h.optional", () => {
  const Noted = h.object({ id: h.int(), note: h.optional(h.string()) });

  it("is written null when it has no value", () => {
    assert.equal(written(Noted, { id: 1, note: undefined }), '{"id":1,"note":null}');
    assert.equal(written(Noted, { id: 1 }), '{"id":1,"note":null}');
  });

  it("reads null and an absent key alike, as a member with no key", () => {
    assert.deepEqual(read(Noted, '{"id":1,"note":null}'), { id: 1 });
    assert.deepEqual(read(Noted, '{"id":1}'), { id: 1 });
  });
});

describe("h.union", () => {
  it("writes and reads the fields of the member, with no tag", () => {
    const value = { kind: "transfer", iban: "x" };
    assert.equal(written(Payment, value), '{"kind":"transfer","iban":"x"}');
    assert.deepEqual(read(Payment, '{"kind":"transfer","iban":"x"}'), value);
  });

  it("names a field of the member that the literal picks, in a write and in a read", () => {
    assert.equal(refusedWrite(Payment, { kind: "card", last4: 4 }), "$.last4: expected string");
    assert.equal(refusedRead(Payment, '{"kind":"card"}'), "$.last4: missing required field");
  });

  it("tells members apart by their required names", () => {
    const either = h.union([h.object({ path: h.string() }), h.object({ path: h.string(), entries: h.array(h.string()) })]);
    assert.equal(written(either, { path: "a" }), '{"path":"a"}');
    assert.equal(written(either, { path: "a", entries: [] }), '{"path":"a","entries":[]}');
  });

  it("refuses an object that fits no member, and a value that is no object", () => {
    assert.equal(refusedWrite(Payment, { kind: "cash" }), "$: expected one of the union members");
    assert.equal(refusedRead(Payment, '{"kind":"cash"}'), "$: expected one of the union members");
    assert.equal(refusedWrite(Payment, "card"), "$: expected object");
    assert.equal(refusedRead(Payment, '"card"'), "$: expected object");
  });

  it("takes no literal from a field of h.none(), so such a field tells no members apart", () => {
    const unions: RecordUnionWire[] = [];
    collectRecordUnions("task t", "input", h.union([h.object({ f: h.none() }), h.object({ f: h.optional(h.enumOf(["a"])) })]), unions);

    assert.deepEqual(unions[0]?.members.map((member) => member.literals), [[], [{ name: "f", values: ["n", "s:a"] }]]);
  });

  it("refuses an object that two members fit", () => {
    const overlap = h.union([h.object({ path: h.string() }), h.object({ path: h.string() })]);
    assert.equal(refusedWrite(overlap, { path: "a" }), "$: expected exactly one of the union members");
    assert.equal(refusedRead(overlap, '{"path":"a"}'), "$: expected exactly one of the union members");
  });

  it("refuses fewer than two members and a member that is no record, at the call", () => {
    // SAFETY: the test calls the builder as a program without a type check can.
    const union = h.union as (members: readonly unknown[]) => unknown;
    assert.throws(() => union([Card]), PerennialDefect);
    assert.throws(() => union([Card, h.string()]), PerennialDefect);
    assert.throws(() => union([Card, Payment]), PerennialDefect);
  });
});

describe("h.recursive", () => {
  it("writes and reads a value that holds values of its own schema", () => {
    assert.equal(written(Section, chain(2)), chainText(2));
    assert.deepEqual(read(Section, chainText(2)), chain(2));
    assert.equal(refusedWrite(Section, { title: "a", children: [{ title: 1, children: [] }] }), "$.children[0].title: expected string");
  });

  it("writes 200 levels, and refuses a value above them with its path", () => {
    // Each section is two levels: the object and its array of children.
    assert.equal(written(Section, chain(99)), chainText(99));
    assert.match(refusedWrite(Section, chain(100)), /^\$(\.children\[0\]){100}: expected a value of at most 200 JSON levels$/u);
  });

  it("refuses a value with a cycle by the depth bound", () => {
    const children: unknown[] = [];
    const section = { title: "a", children };
    children.push(section);
    assert.match(refusedWrite(Section, section), /expected a value of at most 200 JSON levels$/u);
  });

  it("reads 300 levels, and refuses a text above them", () => {
    assert.ok(read(Section, chainText(149)));
    assert.match(refusedRead(Section, chainText(150)), /nested deeper than 300 levels$/u);
  });

  it("can be a member of a union, and can be a union itself", () => {
    type Expression = { readonly literal: number } | { readonly sum: readonly Expression[] };

    const Expression = h.recursive<Expression>("Expression", (expression) =>
      h.union([h.object({ literal: h.int() }), h.object({ sum: h.array(expression) })]),
    );

    assert.equal(written(Expression, { sum: [{ literal: 1 }] }), '{"sum":[{"literal":1}]}');

    const either = h.union([Section, h.object({ other: h.string() })]);
    assert.equal(written(either, chain(1)), chainText(1));
  });

  it("refuses at the call a body that is the schema itself", () => {
    assert.throws(() => h.recursive<unknown>("Self", (self) => self), PerennialDefect);
    assert.throws(() => h.recursive<unknown>("Self", (self) => h.optional(self)), PerennialDefect);
    assert.throws(() => h.recursive<unknown>("A", (a) => h.recursive<unknown>("B", () => h.optional(a))), PerennialDefect);
  });

  it("refuses at the call a union member whose body is no record", () => {
    assert.throws(() => h.recursive<object>("List", (list) => h.array(h.union([list, Card]))), PerennialDefect);
  });

  it("refuses a value that is written inside the builder function", () => {
    assert.throws(() => h.recursive<unknown>("Early", (early) => h.object({ text: h.string(), seen: h.enumOf([written(early, {})]) })), PerennialDefect);
  });

  it("ends the walk of the type text", () => {
    assert.equal(schemaTypeText(Section), "Section = object {children: array<Section>, title: string}");
  });

  it("ends the walk of the record unions, with the name in the location", () => {
    const Tree = h.recursive<unknown>("Tree", (tree) => h.object({ pay: Payment, next: h.optional(tree) }));
    const unions: RecordUnionWire[] = [];
    collectRecordUnions("task t", "input", Tree, unions);

    assert.deepEqual(unions.map((union) => [union.location, union.members.map((member) => member.literals)]), [
      ["input<Tree>.pay", [[{ name: "kind", values: ["s:card"] }], [{ name: "kind", values: ["s:transfer"] }]]],
    ]);
  });
});
