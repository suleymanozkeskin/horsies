// Every vector of the core's golden fixtures that the TypeScript client decodes, decoded and compared.
//
// The fixtures are in `core/tests/fixtures/` (`stored_forms/`, `stored_forms_v57/`, `event_wire/`). The core's own
// tests write or check each vector; this file reads the same files and decodes each with the client's decoders:
//
// - a stored value text: the client reader (`parseJsonText`) and `fromWireJsonValue` of the schema of the vector's type
//   (what `decodeSchemaBytes` runs);
// - a stored error (code, message, data): `reviveDeclaredOrSystemError`;
// - the codec header of stored data: `unwrapStoredValueBytes`;
// - a feed event wire value: `decodeFeedEventRaw`;
// - the stored code names: the client's catalog.
//
// The other direction has the same vectors: the client writes the value of a stored value text with that text.
//
// A vector that the client decodes to another value is a client bug. Each one is listed in `KNOWN_DRIFT` with its
// reason. A listed vector must fail: when the client is fixed, the vector decodes, the entry is stale, and the test
// fails until the entry is removed.
//
// The forms that no client decodes have no test here: `task_options.json` and `trace_carrier.json` (the core reads
// and writes them), `feed_packed_v57.json` (the database function `perennial_feed_event` writes them; the core reads
// them), the bytes of an `HSTE` envelope (the core splits them into code, message and data before a client sees
// them), and the schedule pattern texts (the client hands a pattern to the core as a typed value, and reads none).

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { describe, it } from "node:test";

import { QuarantineReason } from "../../perennial/src/_catalog/catalog.ts";
import { defineError, PerennialDefect } from "../../perennial/src/index.ts";
import { makeTaskRunIdFromUuid, makeWorkflowRunIdFromUuid } from "../../perennial/src/engine/ids.ts";
import { keysInTextOrder, parseJsonText } from "../../perennial/src/engine/json_text.ts";
import {
  decodeSchemaBytes,
  encodeSchemaBytes,
  fromWireJsonValue,
  h,
  reviveDeclaredOrSystemError,
  unwrapStoredValueBytes,
} from "../../perennial/src/engine/schema.ts";
import { Instant, isInstant } from "../../perennial/src/engine/value_kinds.ts";
import type { Schema } from "../../perennial/src/api/types.ts";
import { decodeFeedEventRaw } from "../../perennial/src/engine/subsurfaces.ts";

const FIXTURES = new URL("../../../../core/tests/fixtures/", import.meta.url);

type Row = Record<string, unknown>;

function load(relative: string): Row {
  return JSON.parse(readFileSync(new URL(relative, FIXTURES), "utf8")) as Row;
}

function rows(document: Row, key: string): Row[] {
  const listed = document[key];
  assert.ok(Array.isArray(listed), `${key} is not a list`);

  return listed as Row[];
}

function text(row: Row, key: string): string {
  const value = row[key];
  assert.equal(typeof value, "string", `${key} is not a string`);

  return value as string;
}

interface KnownDrift {
  readonly reason: string;
  readonly matches: (error: unknown) => boolean;
}

/** Known drift: `<file>::<vector name>` to the reason that the client does not decode the vector to its value. */
const KNOWN_DRIFT: ReadonlyMap<string, KnownDrift> = new Map<string, KnownDrift>();

const INTEGER_KIND: KnownDrift = {
  reason: "h.int64() holds the signed 64-bit range; the value is outside it (Python's int, the u64 and i128 types have no bound)",
  matches: (error: unknown): boolean =>
    error instanceof assert.AssertionError && /the client refused the value: .*expected 64-bit integer/.test(error.message),
};

const BYTES_KIND: KnownDrift = {
  reason: "the client reads bytes as base64 text (the form of Python); the core vector stores them as UTF-8 text",
  matches: (error: unknown): boolean =>
    error instanceof assert.AssertionError && /the client refused the value: .*expected base64 text/.test(error.message),
};

const STEP_KIND_NAME: KnownDrift = {
  reason: "the client names this step kind differently",
  matches: (error: unknown): boolean =>
    error instanceof PerennialDefect && error.subject === "events.decode" && /StepKindNotice has no value/.test(error.message),
};

/** Reads the JSON text of a vector with the client's reader: the numbers keep their kind, the objects their order. */
function parsed(textValue: string): unknown {
  const result = parseJsonText(textValue);
  assert.ok(result.ok, `the client reader refused the text: ${result.ok ? "" : result.message}`);

  return result.value;
}

/** Runs a vector check expected to fail with `drift`: swallows only the expected failure and rethrows any other error. */
function runDriftedCheck(name: string, drift: KnownDrift, check: () => void): void {
  let decoded = true;

  try {
    check();
  } catch (error: unknown) {
    if (!drift.matches(error)) {
      throw error;
    }

    decoded = false;
  }

  assert.equal(decoded, false, `${name} decodes now (${drift.reason}): remove its entry of the known drift`);
}

/** One vector as a test: it passes when it decodes to the value, or, for a listed drift, when it does not. */
function vectorTest(fileKey: string, name: string, drift: Map<string, KnownDrift>, check: () => void): void {
  const entry = drift.get(`${fileKey}::${name}`) ?? KNOWN_DRIFT.get(`${fileKey}::${name}`);

  it(`${fileKey}: ${name}`, () => {
    if (entry === undefined) {
      check();

      return;
    }

    runDriftedCheck(name, entry, check);
  });
}

// ----------------------------------------------------------------------------------------------------------------
// The neutral notation of the vector files as schemas and expected values.
// ----------------------------------------------------------------------------------------------------------------

interface Section {
  readonly title: string;
  readonly children: readonly Section[];
}

function schemaOf(typeName: string): Schema<unknown> {
  switch (typeName) {
    case "none":
      return h.none();
    case "bool":
      return h.bool();
    case "i64":
    case "u64":
    case "i128":
    case "u128":
    case "big_int":
      return h.int64();
    case "f64":
      return h.float();
    case "str":
      return h.string();
    case "datetime_utc":
    case "datetime_offset":
      return h.instant();
    case "datetime_naive":
      return h.plainDateTime();
    case "date":
      return h.plainDate();
    case "time":
      return h.plainTime();
    case "uuid":
      return h.uuid();
    case "decimal":
      return h.decimal();
    case "bytes":
      return h.bytes();
    case "str_enum":
      return h.enumOf(["red", "green"] as const);
    case "int_enum":
      return h.intEnumOf([1, 3] as const);
    case "optional_i64":
      return h.optional(h.int64());
    case "list_i64":
      return h.array(h.int64());
    case "map_str_i64":
      return h.map(h.int64());
    case "json":
      return h.json();
    case "record_order":
      return h.object({ id: h.int64(), amount: h.float() });
    case "record_optional":
      return h.object({ id: h.int64(), note: h.optional(h.string()) });
    case "record_union":
      return h.union([
        h.object({ kind: h.enumOf(["card"]), last4: h.string() }),
        h.object({ kind: h.enumOf(["transfer"]), iban: h.string() }),
      ]);
    case "recursive_section":
      return h.recursive<Section>("Section", (section) => h.object({ title: h.string(), children: h.array(section) }));
    default:
      throw new Error(`unknown vector type ${typeName}`);
  }
}

const ISO_INSTANT = /^(\d{4})-(\d{2})-(\d{2})(?:T(\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,6}))?(Z|[+-]\d{2}:\d{2}|\+00:00)?)?$/;

/** The instant of ISO 8601 text as whole microseconds since the epoch. */
function microsOfIso(textValue: string): bigint {
  const match = ISO_INSTANT.exec(textValue);
  assert.ok(match, `${textValue} is not ISO 8601`);
  const [, year, month, day, hour = "0", minute = "0", second = "0", fraction = "", offset = "Z"] = match;
  const wholeMs = Date.UTC(Number(year), Number(month) - 1, Number(day), Number(hour), Number(minute), Number(second));
  const micros = BigInt(wholeMs) * 1000n + BigInt(fraction.padEnd(6, "0"));

  if (offset === "Z" || offset === "+00:00") {
    return micros;
  }

  const sign = offset.startsWith("-") ? -1n : 1n;
  const [offsetHours = "0", offsetMinutes = "0"] = offset.slice(1).split(":");
  const offsetMicros = sign * (BigInt(offsetHours) * 60n + BigInt(offsetMinutes)) * 60n * 1_000_000n;

  return micros - offsetMicros;
}

/** The plain date of `YYYY-MM-DD`, written out from the notation. */
function plainDateOf(notation: string): { year: number; month: number; day: number } {
  const [year = "", month = "", day = ""] = notation.split("-");

  return { year: Number(year), month: Number(month), day: Number(day) };
}

/** The plain time of `HH:MM:SS[.ffffff]`, written out from the notation. */
function plainTimeOf(notation: string): { hour: number; minute: number; second: number; microsecond: number } {
  const [clock = "", fraction = ""] = notation.split(".");
  const [hour = "", minute = "", second = ""] = clock.split(":");

  return { hour: Number(hour), minute: Number(minute), second: Number(second), microsecond: Number(fraction.padEnd(6, "0")) };
}

/** What the vector's value is, in the terms of `comparable`: an integer as `bigint`, an instant as microseconds. */
function expectedOf(typeName: string, notation: unknown, vectorText: string): unknown {
  switch (typeName) {
    case "none":
    case "bool":
    case "str":
    case "str_enum":
    case "uuid":
    case "decimal":
      return notation;
    case "i64":
    case "u64":
    case "i128":
    case "u128":
    case "big_int":
      return BigInt(notation as string);
    case "int_enum":
      return Number(notation as string);
    case "f64":
      return Number(notation as string);
    case "datetime_utc":
    case "datetime_offset":
      return microsOfIso(notation as string);
    case "datetime_naive": {
      const [date = "", time = ""] = (notation as string).split("T");

      return { date: plainDateOf(date), time: plainTimeOf(time) };
    }

    case "date":
      return plainDateOf(notation as string);
    case "time":
      return plainTimeOf(notation as string);
    case "bytes":
      return [...new TextEncoder().encode(notation as string)];
    case "optional_i64":
      return notation === null ? undefined : BigInt(notation as string);
    case "list_i64":
      return (notation as string[]).map((item) => BigInt(item));
    case "map_str_i64": {
      const members = notation as Record<string, string>;
      const stored = (parsed(vectorText) as Record<string, object>)["value"] as object;

      return keysInTextOrder(stored).map((key) => [key, BigInt(members[key] as string)]);
    }

    case "json":
    case "record_union":
    case "recursive_section":
      return notation;
    case "record_optional": {
      const fields = notation as { readonly id: string; readonly note: string | null };

      return { id: BigInt(fields.id), ...(fields.note === null ? {} : { note: fields.note }) };
    }

    case "record_order": {
      const fields = notation as Record<string, string>;

      return { id: BigInt(fields["id"] as string), amount: Number(fields["amount"]) };
    }

    default:
      throw new Error(`no expected value for the vector type ${typeName}`);
  }
}

/** The decoded value in the terms of `expectedOf`: an instant as microseconds, bytes as numbers, a map as entries. */
function comparable(value: unknown): unknown {
  if (isInstant(value)) {
    return value.epochMicroseconds;
  }

  if (value instanceof Uint8Array) {
    return [...value];
  }

  if (value instanceof Map) {
    return [...(value as Map<string, unknown>)].map(([key, member]) => [key, comparable(member)]);
  }

  if (Array.isArray(value)) {
    return value.map(comparable);
  }

  if (value !== null && typeof value === "object") {
    return Object.fromEntries(Object.entries(value).map(([key, member]) => [key, comparable(member)]));
  }

  return value;
}

function sameValue(typeName: string, got: unknown, expected: unknown, what: string): void {
  if (typeName === "f64") {
    assert.ok(Object.is(got, expected), `${what}: decoded ${String(got)}, expected ${String(expected)}`);

    return;
  }

  if (typeName === "record_order") {
    const record = got as Record<string, unknown>;
    const wanted = expected as { id: bigint; amount: number };
    assert.equal(record["id"], wanted.id, `${what}.id`);
    assert.ok(Object.is(record["amount"], wanted.amount), `${what}.amount: decoded ${String(record["amount"])}`);

    return;
  }

  assert.deepEqual(comparable(got), expected, what);
}

function decodeTyped(typed: Row, raw: unknown, what: string, vectorText: string): void {
  const typeName = text(typed, "type");
  const schema = schemaOf(typeName);
  const decoded = fromWireJsonValue(schema, raw);
  assert.ok(decoded.ok, `${what}: the client refused the value: ${decoded.ok ? "" : decoded.error.message}`);
  sameValue(typeName, decoded.value, expectedOf(typeName, typed["value"], vectorText), what);
}

// ----------------------------------------------------------------------------------------------------------------
// stored_forms/task_input.json: one object, one member per parameter.
// ----------------------------------------------------------------------------------------------------------------

const TASK_INPUT = load("stored_forms/task_input.json");

/** The reason that the client does not decode a typed value to its vector, or `null` when it does. */
function driftOfTyped(typed: Row): KnownDrift | null {
  const typeName = text(typed, "type");

  if (typeName === "bytes") {
    return BYTES_KIND;
  }

  if (["i64", "u64", "i128", "u128", "big_int", "optional_i64", "list_i64", "map_str_i64"].includes(typeName) && hasBeyondInt64(typed["value"])) {
    return INTEGER_KIND;
  }

  return null;
}

function driftOfTypedVector(fileKey: string, vectors: Row[], pick: (vector: Row) => Row[]): Map<string, KnownDrift> {
  const drift = new Map<string, KnownDrift>();

  for (const vector of vectors) {
    for (const typed of pick(vector)) {
      const reason = driftOfTyped(typed);

      if (reason !== null) {
        drift.set(`${fileKey}::${text(vector, "name")}`, reason);
      }
    }
  }

  return drift;
}

const INT64_RANGE = { minimum: -(2n ** 63n), maximum: 2n ** 63n - 1n };

function hasBeyondInt64(notation: unknown): boolean {
  const items = Array.isArray(notation)
    ? notation
    : notation !== null && typeof notation === "object"
      ? Object.values(notation)
      : [notation];

  return items.some((item) => {
    if (typeof item !== "string" || !/^-?\d+$/.test(item)) {
      return false;
    }

    const value = BigInt(item);

    return value > INT64_RANGE.maximum || value < INT64_RANGE.minimum;
  });
}

/** The vectors whose value the client writes with another text, and that text. Every client reads both texts as one value:
 * a JavaScript number has one text for `123.0` and `123`, an `Instant` has no offset. */
const WRITTEN_IN_ANOTHER_FORM: ReadonlyMap<string, string> = new Map([
  ["f64_integral", '{"value":123}'],
  ["f64_exponent_minus_5", '{"value":0.00001}'],
  ["f64_exponent_minus_7", '{"value":1.5e-7}'],
  ["f64_largest_fixed", '{"value":1000000000000000}'],
  ["f64_exponent_plus_16", '{"value":10000000000000000}'],
  ["f64_between_two_texts_down", '{"value":2.9802322387695312e-8}'],
  ["f64_between_two_texts_up", '{"value":5.960464477539063e-8}'],
  ["datetime_offset_east", '{"value":"2026-08-12T07:10:12.654321Z"}'],
  ["datetime_offset_west", '{"value":"2026-08-12T14:40:12.654321Z"}'],
  ["datetime_offset_whole_milliseconds", '{"value":"2026-08-12T07:10:12.500000Z"}'],
  ["json_float_exponent", '{"value":{"f":0.00001,"g":10000000000000000}}'],
]);

/** The text that the client writes for the values of `vector`: one object, one member for each parameter. */
function writtenAgain(vector: Row): string {
  const fields = rows(vector, "parameters").map((parameter) => [text(parameter, "name"), schemaOf(text(parameter, "type"))] as const);
  const schema = h.object(Object.fromEntries(fields));
  const read = decodeSchemaBytes(schema, new TextEncoder().encode(text(vector, "text")));

  assert.ok(read.ok, "the client reads the text");

  const written = encodeSchemaBytes(schema, read.value);

  assert.ok(written.ok, "the client writes the value");

  return new TextDecoder().decode(written.value);
}

describe("golden stored forms: task input", () => {
  const vectors = rows(TASK_INPUT, "vectors");
  const drift = driftOfTypedVector("task_input", vectors, (vector) => rows(vector, "parameters"));

  for (const vector of vectors) {
    const name = text(vector, "name");

    vectorTest("task_input", name, drift, () => {
      const members = parsed(text(vector, "text")) as Record<string, unknown>;
      const parameters = rows(vector, "parameters");
      assert.deepEqual(keysInTextOrder(members), parameters.map((parameter) => text(parameter, "name")));

      for (const parameter of parameters) {
        decodeTyped(parameter, members[text(parameter, "name")], `${name}.${text(parameter, "name")}`, text(vector, "text"));
      }
    });
  }

  for (const vector of vectors) {
    const name = text(vector, "name");

    if (!drift.has(`task_input::${name}`)) {
      it(`task_input: ${name} is written with the text of its vector`, () => {
        const expected = WRITTEN_IN_ANOTHER_FORM.get(name) ?? text(vector, "text");

        assert.equal(writtenAgain(vector), expected);
      });
    }
  }

  for (const refused of rows(TASK_INPUT, "typed_refused_texts")) {
    const name = text(refused, "name");

    if (name === "unknown_member") {
      continue; // the input is one value; a member that no parameter names is not a decode of a type
    }

    vectorTest("task_input_refused", name, new Map(), () => {
      const members = parsed(text(refused, "text")) as Record<string, unknown>;
      const parameters = rows(refused, "parameters");

      const refusedMember = parameters.some((parameter) => {
        const schema = schemaOf(text(parameter, "type"));

        return !fromWireJsonValue(schema, members[text(parameter, "name")]).ok;
      });

      assert.ok(refusedMember, `${name}: the client decoded a text that does not fit`);
    });
  }
});

// ----------------------------------------------------------------------------------------------------------------
// stored_forms/task_input.json: the texts that the strict read rule of the core refuses.
// ----------------------------------------------------------------------------------------------------------------

/** The text of the client reader for each refusal of the core that a vector names. */
const REFUSAL_TEXTS: ReadonlyMap<string, RegExp> = new Map([
  ["DuplicateKey", /^a repeated member name/u],
  ["NonStandardConstant", /^Non-standard JSON constant is not allowed: /u],
  ["IntegerTooLong", /^JSON integer has more than 4300 digits$/u],
  ["TooDeep", /^JSON text is nested deeper than 300 levels$/u],
  ["NonFiniteFloat", /^JSON number is outside the finite binary64 range$/u],
  ["LoneSurrogate", /^JSON string holds a lone surrogate$/u],
  ["Syntax", /./u],
  ["Empty", /^the text is empty$/u],
]);

describe("golden stored forms: refused texts", () => {
  const drift = new Map<string, KnownDrift>();

  for (const refused of rows(TASK_INPUT, "refused_texts")) {
    const name = text(refused, "name");

    vectorTest("task_input_refused_text", name, drift, () => {
      const read = parseJsonText(text(refused, "text"));
      const wanted = REFUSAL_TEXTS.get(text(refused, "core_refusal"));

      assert.ok(!read.ok, `${name}: the client reader read a text that the core refuses`);
      assert.ok(wanted, `${name}: the refusal of the core has no text of the client`);
      assert.match(read.message, wanted, name);
    });
  }
});

// ----------------------------------------------------------------------------------------------------------------
// stored_forms/result_envelope.json and error_data.json: the client reads the ok value, or code, message, data.
// ----------------------------------------------------------------------------------------------------------------

const ENDED_AT = Instant.fromDate(new Date("2026-12-18T00:00:00Z"));

const CARD_DECLINED = defineError(
  "CARD_DECLINED",
  h.object({ attempt: h.int(), amount: h.float(), ratio: h.float(), reasons: h.array(h.string()) }),
);

const REFUSED_DATA = defineError("CARD_DECLINED", h.object({ data_refused: h.string() }));
const NO_MESSAGE = defineError("NO_MESSAGE");

function checkDecodedError(error: Row, storedData: unknown, what: string): void {
  const notation = error["error_code"] as Record<string, string>;
  const message = (error["message"] as string | null) ?? "";
  const data = storedData ?? error["data"] ?? null;
  const declared = "user" in notation;
  const code = declared ? (notation["user"] as string) : (notation["built_in"] as string);
  const definitions = [CARD_DECLINED, REFUSED_DATA, NO_MESSAGE].filter((definition) => definition.code === code);
  const definition = storedData !== undefined && storedData !== null ? REFUSED_DATA : definitions[0];
  const revived = reviveDeclaredOrSystemError(code, message, data, declared && definition ? [definition] : [], ENDED_AT);
  assert.ok(revived.ok, `${what}: the client refused the error: ${revived.ok ? "" : revived.error.message}`);
  const outcome = revived.value as Record<string, unknown>;

  if (declared) {
    assert.equal(outcome["kind"], code, `${what}: the declared error`);
    const wanted = data as Record<string, unknown> | null;

    for (const [key, member] of Object.entries(wanted ?? {})) {
      assert.deepEqual(outcome[key], member, `${what}.${key}`);
    }

    return;
  }

  const reason = outcome["reason"] as { code: string; detail: string; kind: string };
  assert.equal(outcome["kind"], "NOT_COMPLETED", `${what}: the outcome kind`);
  assert.equal(reason.code, code, `${what}: the code`);
  assert.equal(reason.detail, message, `${what}: the message`);
}

const RESULT_ENVELOPE = load("stored_forms/result_envelope.json");

describe("golden stored forms: result envelope", () => {
  const vectors = rows(RESULT_ENVELOPE, "vectors");
  const drift = new Map<string, KnownDrift>();

  for (const vector of vectors) {
    if (vector["ok"] !== undefined) {
      const typed = vector["ok"] as Row;
      const name = text(vector, "name");
      const reason = driftOfTyped(typed);

      if (reason !== null) {
        drift.set(`result_envelope::${name}`, reason);
      }
    }
  }

  for (const vector of vectors) {
    const name = text(vector, "name");

    vectorTest("result_envelope", name, drift, () => {
      const envelope = parsed(text(vector, "text")) as Record<string, unknown>;

      if (vector["ok"] !== undefined) {
        decodeTyped(vector["ok"] as Row, envelope["ok"], name, text(vector, "text"));

        return;
      }

      checkDecodedError(vector["err"] as Row, vector["stored_data"], name);
    });
  }
});

describe("golden stored forms: error data", () => {
  for (const vector of rows(load("stored_forms/error_data.json"), "vectors")) {
    const name = text(vector, "name");

    vectorTest("error_data", name, new Map(), () => {
      checkDecodedError(vector["error"] as Row, undefined, name);
    });
  }
});

// ----------------------------------------------------------------------------------------------------------------
// stored_forms_v57/result_envelope_v57.json: code, message, data (codec framed) of a step or workflow end.
// ----------------------------------------------------------------------------------------------------------------

const DECLARED_CODES_OF_V57: ReadonlySet<string> = new Set(["PAYMENT_DECLINED", "STEP_FAILED"]);
// The codes that a workflow declares: the core's own test names them (`core/src/stored_form_vectors/workflow_ends.rs`).

const bodyCodec = {
  encode: (plain: Uint8Array): Uint8Array => plain,
  decode: (stored: Uint8Array): Uint8Array => stored,
};

function bytesOfHex(hex: string): Uint8Array {
  return Uint8Array.from(hex.match(/../g) ?? [], (pair) => Number.parseInt(pair, 16));
}

describe("golden stored forms: step and workflow end envelope", () => {
  for (const vector of rows(load("stored_forms_v57/result_envelope_v57.json"), "vectors")) {
    const name = text(vector, "name");

    vectorTest("result_envelope_v57", name, new Map(), () => {
      const code = text(vector, "code");
      const message = (vector["message"] as string | null) ?? "";
      const storedHex = vector["data_stored_hex"] as string | null;
      let data: unknown = null;

      if (storedHex !== null) {
        const raw = bytesOfHex(storedHex);
        const unwrapped = unwrapStoredValueBytes(raw, bodyCodec, "ERROR_DATA", { kind: "WORKFLOW_RUN" } as never);
        assert.ok(unwrapped.ok);
        assert.deepEqual([...unwrapped.bytes], [...raw.subarray(1)]);

        if (raw[0] === 0) {
          data = JSON.parse(new TextDecoder().decode(unwrapped.bytes));
        }
      }

      if (DECLARED_CODES_OF_V57.has(code)) {
        const revived = reviveDeclaredOrSystemError(code, message, data, [defineError(code)], ENDED_AT);
        assert.ok(revived.ok);
        assert.equal((revived.value as { kind: string }).kind, code);

        return;
      }

      const revived = reviveDeclaredOrSystemError(code, message, data, [], ENDED_AT);

      if (code === "END_JOIN_NOT_MET") {
        // An unmet end join reads the members from its stored detail (`EndJoinNotMetDetail`), as the core's own read
        // does (`decode_end_join_not_met`); data of another form, as in this vector, does not fit.
        assert.equal(revived.ok, false, JSON.stringify(revived));

        return;
      }

      assert.ok(revived.ok);
      const outcome = revived.value as { kind: string; reason: { code: string; detail: string } };
      assert.equal(outcome.kind, "NOT_COMPLETED");
      assert.equal(outcome.reason.code, code);
      assert.equal(outcome.reason.detail, message);
    });
  }

  it("a stored value with a codec frame and no codec is a defect", () => {
    assert.throws(
      () => unwrapStoredValueBytes(bytesOfHex("017f7e7d"), undefined, "ERROR_DATA", { kind: "WORKFLOW_RUN" } as never),
      (error: unknown) => error instanceof PerennialDefect && /no ValueCodec is registered/.test(error.message),
    );
  });
});

// ----------------------------------------------------------------------------------------------------------------
// stored_forms_v57/workflow_shape_v57.json: the names of the stored codes.
// ----------------------------------------------------------------------------------------------------------------

const WORKFLOW_CODES = load("stored_forms_v57/workflow_shape_v57.json");
const EVENT_WIRE = load("event_wire/vectors.json");

/** The wire value of a recorded step of `kind`: the vector `workflow_step_recorded` with its kind replaced. */
function stepRecordedWire(kind: string): unknown {
  const base = rows(EVENT_WIRE, "vectors").find((vector) => vector["name"] === "workflow_step_recorded");
  assert.ok(base);
  const wire = structuredClone(base["wire"]) as unknown[];
  const inner = ((wire[1] as unknown[])[1] as unknown[]);
  const position = inner.findIndex((field) => field === "SLEEP");
  assert.ok(position > 0, "the vector holds the kind SLEEP");
  inner[position] = kind;

  return wire;
}

describe("golden stored forms: the stored code names", () => {
  for (const row of rows(WORKFLOW_CODES, "step_kinds")) {
    const label = text(row, "label");
    const drift = new Map<string, KnownDrift>();

    if (["wait_first", "wait_all", "join_node"].includes(label)) {
      drift.set(`step_kind::${label}`, STEP_KIND_NAME);
    }

    vectorTest("step_kind", label, drift, () => {
      const event = decodeFeedEventRaw(stepRecordedWire(label.toUpperCase()) as never);
      assert.equal(typeof (event as unknown as { stepKind?: unknown }).stepKind, "string", `${label}: the event carries no step kind`);
    });
  }

  for (const row of rows(WORKFLOW_CODES, "quarantine_reasons")) {
    const name = text(row, "name");

    it(`quarantine reason: ${name}`, () => {
      assert.equal((QuarantineReason as Record<string, string>)[name], name);
    });
  }

  it("the quarantine reasons of the client are the stored ones", () => {
    const stored = rows(WORKFLOW_CODES, "quarantine_reasons").map((row) => text(row, "name")).sort();
    assert.deepEqual(Object.values(QuarantineReason).sort(), stored);
  });
});

// ----------------------------------------------------------------------------------------------------------------
// event_wire/vectors.json: each feed event the core writes decodes to the event of its tag.
// ----------------------------------------------------------------------------------------------------------------

describe("golden stored forms: feed events", () => {
  for (const vector of rows(EVENT_WIRE, "vectors")) {
    const name = text(vector, "name");

    vectorTest("event_wire", name, new Map(), () => {
      const wire = vector["wire"] as unknown[];
      const event = decodeFeedEventRaw(wire as never) as unknown as Record<string, unknown>;
      assert.ok(event !== null && typeof event === "object", `${name}: the client gave no event`);
      const feed = wire[1] as unknown[];

      if (feed[0] === "TaskRun" || feed[0] === "WorkflowRun") {
        const uuid = (feed[1] as unknown[])[1] as string;
        const subject = (feed[0] === "TaskRun" ? makeTaskRunIdFromUuid(uuid) : makeWorkflowRunIdFromUuid(uuid)).toText();
        assert.ok(JSON.stringify(event).includes(JSON.stringify(subject)), `${name}: the event does not name the run ${subject}`);
      }
    });
  }
});

describe("golden stored forms: drift check", () => {
  it("rethrows an unexpected error instead of counting it as known drift", () => {
    assert.throws(
      () =>
        runDriftedCheck("u64_max", INTEGER_KIND, () => {
          throw new TypeError("unexpected bug");
        }),
      (error: unknown) => error instanceof TypeError && error.message === "unexpected bug",
    );

    assert.throws(
      () =>
        runDriftedCheck("u64_max", INTEGER_KIND, () => {
          assert.fail("unrelated assertion");
        }),
      (error: unknown) => error instanceof assert.AssertionError && error.message === "unrelated assertion",
    );

    assert.throws(
      () =>
        runDriftedCheck("wait_first", STEP_KIND_NAME, () => {
          throw new PerennialDefect("events.decode", "unrelated defect");
        }),
      (error: unknown) => error instanceof PerennialDefect && error.cause === "unrelated defect",
    );
  });

  it("accepts the matching drift failure and fails when the check succeeds", () => {
    runDriftedCheck("u64_max", INTEGER_KIND, () => {
      assert.fail("u64_max.value: the client refused the value: $: expected 64-bit integer");
    });

    runDriftedCheck("wait_first", STEP_KIND_NAME, () => {
      throw new PerennialDefect("events.decode", 'malformed wire event: {"reason":"StepKindNotice has no value \\"WAIT_FIRST\\""}');
    });

    assert.throws(
      () => runDriftedCheck("u64_max", INTEGER_KIND, () => undefined),
      (error: unknown) => error instanceof assert.AssertionError && /u64_max decodes now/.test(error.message),
    );
  });
});
