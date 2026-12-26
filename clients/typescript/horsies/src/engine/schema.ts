// Runtime `h.*` schema system: validation, canonical JSON serialization/deserialization,
// stored-value codec header handling (0x00 plain / 0x01 encoded), and StoredValueTypeCheck.

import {
  BuiltInCode as BUILT_IN_CODES,
  CancelCause as CANCEL_CAUSES,
  DeadlineCause as DEADLINE_CAUSES,
  WorkflowFailureCause as WORKFLOW_FAILURE_CAUSES,
} from "../_catalog/catalog.ts";
import { makeDeclaredError, makeOutcome } from "../api/outcomes.ts";
import type { OutcomeLedger } from "../api/outcomes.ts";
import { returnedOutcomeEnvelope } from "./body_end.ts";
import { runEndKindOf } from "./end_kind.ts";
import {
  encodedValueDefect,
  makeEncodedError,
  makeEncodedValue,
  makeWorkflowRunIdFromWire,
  makeWorkflowRunRef,
  UTF8_DECODER,
  UTF8_ENCODER,
  workflowRunIdToUuid,
} from "./ids.ts";
import { IntegralFloat, KEY_ORDER, MAX_STORED_JSON_DEPTH, defineKeyOrder, defineMember, keysInTextOrder, parseJsonText, parseJsonTextInPieces, scalarTextWithin, utf8Length, writeJsonTextInPieces } from "./json_text.ts";
import { STORED_VALUE_MAXIMUM } from "../_catalog/defaults.ts";
import type { JsonParse, WireValue } from "./json_text.ts";
import { WalkWork, atOnce } from "./pieces.ts";
import type { Pieces } from "./pieces.ts";
import { isAnyReasonCode } from "./reason_codes.ts";
import { HorsiesDefect } from "./results.ts";
import { hasLoneSurrogate } from "./text_utf8.ts";
import { brand } from "./types.ts";
import { base64Text, instantText, isDecimalText, isInstant, isPlainDate, isPlainDateTime, isPlainTime, plainDateText, plainDateTimeText, plainTimeText, readBase64, readInstant, readPlainDate, readPlainDateTime, readPlainTime, readUuid } from "./value_kinds.ts";
import type {
  AnyErrorDefinition,
  CallName,
  BuiltInCode,
  Completed,
  FailedOutcomeReturned,
  NodeSkipped,
  NotCompleted,
  ReasonSubject,
  ReturnedOutcome,
  RunEndKind,
  RunEndReason,
  Cancelled,
  ChildStepEndReason,
  DurableFunctionDefinition,
  GraphDefinition,
  GraphNodeEndReason,
  CancelCause,
  CodecContext,
  CodecRole,
  CodecRoot,
  DatabaseStepTaskDefinition,
  DeadlineCause,
  ChildStepReleased,
  DeadlinePassed,
  EndJoinNotMet,
  EncodedError,
  EncodedValue,
  ErrorDefinition,
  ErrorOf,
  NodeOutcome,
  SignalDefinition,
  RunEndHookInput,
  Schema,
  Signature,
  StepEndHookInput,
  TaskDefinition,
  ValueCodec,
  WorkflowFailureCause,
  WorkflowRunId,
  hApi,
  Decimal,
  Instant,
  JsonValue,
  PlainDate,
  PlainDateTime,
  PlainTime,
  Uuid,
} from "./types.ts";

const CODEC_HEADER_PLAIN = 0x00;
const CODEC_HEADER_ENCODED = 0x01;

export interface ObjectFieldEntry {
  readonly key: string;
  readonly schema: SchemaInternal<unknown>;
  readonly keyColonJson: string;
  readonly keyColonBytes: number;
}

export type SchemaKind =
  | { readonly tag: "string" }
  | { readonly tag: "int" }
  | { readonly tag: "int64" }
  | { readonly tag: "float" }
  | { readonly tag: "bool" }
  | { readonly tag: "instant" }
  | { readonly tag: "plainDate" }
  | { readonly tag: "plainTime" }
  | { readonly tag: "plainDateTime" }
  | { readonly tag: "bytes" }
  | { readonly tag: "uuid" }
  | { readonly tag: "decimal" }
  | { readonly tag: "json" }
  | { readonly tag: "none" }
  | { readonly tag: "map"; readonly value: SchemaInternal<unknown> }
  | { readonly tag: "intEnum"; readonly values: readonly number[] }
  | { readonly tag: "array"; readonly item: SchemaInternal<unknown> }
  | { readonly tag: "optional"; readonly inner: SchemaInternal<unknown> }
  | { readonly tag: "enum"; readonly values: readonly string[] }
  | {
      readonly tag: "object";
      readonly fields: Readonly<Record<string, SchemaInternal<unknown>>>;
      readonly fieldEntries: readonly ObjectFieldEntry[];
    }
  | { readonly tag: "union"; readonly variants: readonly SchemaInternal<unknown>[] }
  | {
      readonly tag: "nodeOutcome";
      readonly outputSchema: SchemaInternal<unknown>;
      readonly errors: readonly AnyErrorDefinition[];
    }
  | {
      readonly tag: "runEndHookInput";
      readonly inputSchema: SchemaInternal<unknown>;
      readonly outputSchema: SchemaInternal<unknown>;
      readonly errors: readonly AnyErrorDefinition[];
    }
  | {
      readonly tag: "stepEndHookInput";
      readonly inputSchema: SchemaInternal<unknown>;
      readonly outputSchema: SchemaInternal<unknown>;
      readonly errors: readonly AnyErrorDefinition[];
    };

export interface SchemaInternal<T> extends Schema<T> {
  readonly _kind: SchemaKind;
}

function makeSchema<T>(kind: SchemaKind): Schema<T> {
  const schema: SchemaInternal<T> = {
    [brand]: "Schema",
    _kind: kind,
  };

  return Object.freeze(schema);
}

/** A closed union of schemas for record shapes that no other schema kind covers: the value must fit one member. */
export function unionSchema<T>(variants: readonly Schema<unknown>[]): Schema<T> {
  if (variants.length === 0) {
    throw new HorsiesDefect("unionSchema", "a union needs at least one member");
  }

  return makeSchema<T>({ tag: "union", variants: variants.map((variant) => asSchemaInternal(variant)) });
}

/** A text of the declared type of `schema` for a subject: the schema kinds and their fields. Pure. */
export function schemaTypeText(schema: Schema<unknown>): string {
  return schemaKindText(asSchemaInternal(schema)._kind, 0);
}

/** The text of a reply schema, or of an untyped reply (`EncodedValue`). Pure. */
export function replySchemaTypeText(schema: Schema<unknown> | undefined): string {
  if (schema === undefined) {
    return "EncodedValue";
  }

  return schemaTypeText(schema);
}

/** Engine tuning: how many levels of a nested schema a type text shows. A deeper level is written as `...`. Another value
 * changes only how long the text of a failure can get: no value is read or checked with it. */
const TYPE_TEXT_DEPTH_MAXIMUM = 12;

function schemaKindText(kind: SchemaKind, depth: number): string {
  if (depth >= TYPE_TEXT_DEPTH_MAXIMUM) {
    return "...";
  }

  switch (kind.tag) {
    case "string":
    case "int":
    case "int64":
    case "float":
    case "bool":
    case "instant":
    case "plainDate":
    case "plainTime":
    case "plainDateTime":
    case "bytes":
    case "uuid":
    case "decimal":
    case "json":
    case "none":
      return kind.tag;
    case "map":
      return `map<${schemaKindText(kind.value._kind, depth + 1)}>`;
    case "intEnum":
      return `intEnum(${kind.values.join("|")})`;
    case "enum":
      return `enum(${kind.values.join("|")})`;
    case "array":
      return `array<${schemaKindText(kind.item._kind, depth + 1)}>`;
    case "optional":
      return `${schemaKindText(kind.inner._kind, depth + 1)} | null`;
    case "union":
      return kind.variants.map((variant) => schemaKindText(variant._kind, depth + 1)).join(" | ");
    case "object":
      return `object {${Object.entries(kind.fields)
        .sort(([left], [right]) => left.localeCompare(right))
        .map(([name, field]) => `${name}: ${schemaKindText(field._kind, depth + 1)}`)
        .join(", ")}}`;
    case "nodeOutcome":
    case "runEndHookInput":
    case "stepEndHookInput":
      return kind.tag;
  }
}

export function asSchemaInternal<T>(schema: Schema<T>): SchemaInternal<T> {
  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  const internal = schema as unknown as Partial<SchemaInternal<T>>;

  if (internal._kind === undefined) {
    throw new HorsiesDefect("Schema", "expected a Schema constructed with h.*");
  }

  // SAFETY: public branded handle was constructed by this package with its internal metadata.
  return internal as SchemaInternal<T>;
}

/** A value or a stored text that does not fit a schema. One variant per state; `message` is the text for a refusal. */
export type SchemaFailure =
  /** The text of the value is longer than a stored value can be (`STORED_VALUE_MAXIMUM` bytes): `VALUE_TOO_LARGE`. */
  | { readonly kind: "VALUE_TOO_LARGE"; readonly message: string }
  | { readonly kind: "VALUE_DOES_NOT_FIT"; readonly path: string; readonly expected: string; readonly message: string }
  /** A value of the kind that the schema takes, which breaks a rule of a stored value: a number that is not finite, a text
   * with a lone surrogate. */
  | { readonly kind: "VALUE_NOT_STORABLE"; readonly path: string; readonly expected: string; readonly message: string }
  | { readonly kind: "MEMBER_MISSING"; readonly path: string; readonly member: string; readonly message: string }
  | { readonly kind: "BYTES_NOT_JSON"; readonly message: string }
  /** The text of the value is above the limit of its encode (`WalkWork`). Only an encode with a limit gives it. */
  | { readonly kind: "TEXT_ABOVE_LIMIT"; readonly limitBytes: number; readonly message: string }
  | { readonly kind: "HOOK_INPUT_MALFORMED"; readonly message: string }
  /** A run or a step failed with a code that neither horsies nor the definition of the reader declares: another version of
   * the definition wrote it. */
  | { readonly kind: "ERROR_CODE_NOT_DECLARED"; readonly code: string; readonly message: string }
  /** A run or a step failed with a declared error that has data, and the record holds none: the core keeps no error data over
   * the stored value limit, and a version of the definition that declares the error with no data writes none. */
  | { readonly kind: "ERROR_DATA_NOT_STORED"; readonly code: string; readonly message: string };

/** The answer of a schema function: a value, or the failure that names why the input does not fit. */
export type SchemaResult<T> =
  | { readonly ok: true; readonly value: T }
  | { readonly ok: false; readonly error: SchemaFailure };

export function schemaOk<T>(value: T): SchemaResult<T> {
  return { ok: true, value };
}

export function schemaFailed<T = never>(error: SchemaFailure): SchemaResult<T> {
  return { ok: false, error };
}

function doesNotFit<T = never>(path: string, expected: string): SchemaResult<T> {
  return schemaFailed({ kind: "VALUE_DOES_NOT_FIT", path, expected, message: `${path}: expected ${expected}` });
}

function notStorable<T = never>(path: string, expected: string): SchemaResult<T> {
  return schemaFailed({ kind: "VALUE_NOT_STORABLE", path, expected, message: `${path}: expected ${expected}` });
}

/** What each text and each key of a value must be. A stored value is UTF-8 text, and UTF-8 has no bytes for a surrogate with
 * no pair. JSON can write one as an escape, but no reader takes that escape. */
const WIRE_TEXT = "text that UTF-8 can encode (no lone surrogate)";

function textToWire(value: string, path: string): SchemaResult<string> {
  return hasLoneSurrogate(value) ? notStorable(path, WIRE_TEXT) : schemaOk(value);
}

/** The place of an entry of a mapping, or of a member that the schema does not name: its position, counted from 0 in the order
 * in which the mapping gives its entries. Its key is a part of the value, and the text of a refusal is stored: it holds no
 * part of the value, because the value codec of the app does not cover it. */
function entryPlace(path: string, position: number): string {
  return `${path}[entry ${String(position)}]`;
}

/** Refuses the member at `position` of an object, which `fields` do not name. */
function memberNotNamed<T = never>(path: string, position: number, fields: Readonly<Record<string, unknown>>): SchemaResult<T> {
  return doesNotFit(entryPlace(path, position), `no member: the schema names ${Object.keys(fields).join(", ") || "no members"}`);
}

function memberMissing<T = never>(path: string, member: string): SchemaResult<T> {
  return schemaFailed({
    kind: "MEMBER_MISSING",
    path,
    member,
    message: `${path}.${member}: missing required field`,
  });
}

function hookMalformed<T = never>(message: string): SchemaResult<T> {
  return schemaFailed({ kind: "HOOK_INPUT_MALFORMED", message });
}

/** Counts the wire value `part`, and the name `name` of a member. Gives the failure of the walk when the text is above the
 * limit now, else `undefined`. The parts of a container are counted before it. */
function countedPart(work: WalkWork, part: unknown, name: string | undefined): SchemaResult<never> | undefined {
  if (work.limitBytes === undefined) {
    return undefined;
  }

  // A text has two quotation marks and a separator, a name has a colon, and every other value has at least one byte.
  work.textAtLeast += (typeof part === "string" ? part.length + 3 : 2) + (name === undefined ? 0 : name.length + 3);

  return work.textAtLeast - 1 > work.limitBytes
    ? schemaFailed({
        kind: "TEXT_ABOVE_LIMIT",
        limitBytes: work.limitBytes,
        message: `the JSON text of the value is above the limit of ${String(work.limitBytes)} bytes`,
      })
    : undefined;
}

/** The kinds of a schema whose value can hold others: the walk over one can pause. */
type ContainerKind = Extract<SchemaKind, { readonly tag: "array" | "object" | "map" | "optional" | "union" | "json" }>;

function isContainer(kind: SchemaKind): kind is ContainerKind {
  return kind.tag === "array" || kind.tag === "object" || kind.tag === "map" || kind.tag === "optional" || kind.tag === "union" || kind.tag === "json";
}

/** The range of `h.int64()`: a signed 64-bit integer (the PostgreSQL `bigint`; the `i64` of the core). */
export const INT64_MINIMUM: bigint = -(2n ** 63n);
export const INT64_MAXIMUM: bigint = 2n ** 63n - 1n;

/** What `h.json()` writes: finite numbers, texts that UTF-8 can encode, booleans, `null`, arrays and plain objects, with no
 * cycle. The walk is iterative (a deep value cannot overflow the stack); the depth bound is the core's. */
function* checkJsonValue(root: unknown, rootPath: string, work: WalkWork): Pieces<SchemaResult<unknown>> {
  type Step = { readonly value: unknown; readonly path: string; readonly leaving: boolean; readonly part: "ROOT" | { readonly name: string | undefined } };

  const stack: Step[] = [{ value: root, path: rootPath, leaving: false, part: "ROOT" }];
  const ancestors = new Set<object>();

  for (let step = stack.pop(); step !== undefined; step = stack.pop()) {
    const { value, path } = step;

    if (step.leaving) {
      // SAFETY: a leaving step is pushed only for an object that was added to `ancestors`.
      ancestors.delete(value as object);
      continue;
    }

    if (work.onObject !== undefined && value !== null && typeof value === "object") {
      work.onObject(value);
    }

    // The caller counts the root, as it does for a value of every other kind.
    const above = step.part === "ROOT" ? undefined : countedPart(work, value, step.part.name);

    if (above !== undefined) {
      return above;
    }

    if (work.pausesAfterPart()) {
      yield;
      work.goesOn();
    }

    if (value === null || typeof value === "boolean" || typeof value === "bigint") {
      continue;
    }

    if (typeof value === "string") {
      if (hasLoneSurrogate(value)) {
        return notStorable(path, WIRE_TEXT);
      }

      continue;
    }

    if (typeof value === "number") {
      if (!Number.isFinite(value)) {
        return notStorable(path, "finite number");
      }

      continue;
    }

    if (typeof value !== "object") {
      return doesNotFit(path, "JSON value");
    }

    if (ancestors.has(value)) {
      return doesNotFit(path, "JSON value without a cycle");
    }

    const prototype: unknown = Object.getPrototypeOf(value);

    if (!Array.isArray(value) && prototype !== Object.prototype && prototype !== null) {
      return doesNotFit(path, "plain object");
    }

    ancestors.add(value);
    stack.push({ value, path, leaving: true, part: "ROOT" });

    if (Array.isArray(value)) {
      for (let idx = value.length - 1; idx >= 0; idx -= 1) {
        stack.push({ value: value[idx], path: `${path}[${idx}]`, leaving: false, part: { name: undefined } });
      }

      continue;
    }

    // SAFETY: the checks above leave a plain object.
    const members = value as Record<string, unknown>;

    for (const [position, key] of [...keysInTextOrder(members).entries()].reverse()) {
      if (hasLoneSurrogate(key)) {
        return notStorable(path, `object whose keys are ${WIRE_TEXT}`);
      }

      stack.push({ value: members[key], path: entryPlace(path, position), leaving: false, part: { name: key } });
    }
  }

  return schemaOk(root);
}

/** The value of a stored JSON value: a whole-valued float literal (`7.0`) becomes the number, and an integer above the
 * safe range stays a `bigint`. Iterative, like `checkJsonValue`. */
function* reviveJsonValue(raw: unknown, rootPath: string, work: WalkWork): Pieces<SchemaResult<unknown>> {
  type Step = { readonly source: unknown; readonly path: string; readonly assign: (value: unknown) => void };

  let root: unknown;

  const stack: Step[] = [{ source: raw, path: rootPath, assign: (value) => { root = value; } }];

  for (let step = stack.pop(); step !== undefined; step = stack.pop()) {
    const { source, path, assign } = step;

    if (work.pausesAfterPart()) {
      yield;
      work.goesOn();
    }

    if (source instanceof IntegralFloat) {
      assign(source.value);
    } else if (source === null || typeof source === "boolean" || typeof source === "string" || typeof source === "bigint") {
      assign(source);
    } else if (typeof source === "number") {
      if (!Number.isFinite(source)) {
        return doesNotFit(path, "finite number");
      }

      assign(source);
    } else if (Array.isArray(source)) {
      const items: unknown[] = Array.from<unknown>({ length: source.length });

      assign(items);

      for (let idx = 0; idx < source.length; idx += 1) {
        stack.push({ source: source[idx], path: `${path}[${idx}]`, assign: (value) => { items[idx] = value; } });
      }
    } else if (typeof source === "object") {
      // SAFETY: a non-null object that is no array, no number, no string and no `IntegralFloat` reads as a record.
      const members = source as Record<string, unknown>;
      const keys = keysInTextOrder(members);
      const target: Record<string, unknown> = {};

      for (const [position, key] of keys.entries()) {
        defineMember(target, key, undefined);
        stack.push({ source: members[key], path: entryPlace(path, position), assign: (value) => { defineMember(target, key, value); } });
      }

      defineKeyOrder(target, keys);
      assign(target);
    } else {
      return doesNotFit(path, "JSON value");
    }
  }

  return schemaOk(root);
}

function* mapToWire(valueSchema: SchemaInternal<unknown>, value: unknown, path: string, work: WalkWork): Pieces<SchemaResult<unknown>> {
  if (!(value instanceof Map)) {
    return doesNotFit(path, "Map");
  }

  const out: Record<string, unknown> = {};
  const keys: string[] = [];

  // SAFETY: `instanceof Map` gives a Map; the key of each entry is checked as a string below.
  for (const [key, member] of value as Map<unknown, unknown>) {
    if (typeof key !== "string") {
      return doesNotFit(path, "Map with string keys");
    }

    if (hasLoneSurrogate(key)) {
      return notStorable(path, `Map whose keys are ${WIRE_TEXT}`);
    }

    const place = entryPlace(path, keys.length);
    const { _kind: memberKind } = valueSchema;

    if (work.onObject !== undefined && member !== null && typeof member === "object") {
      work.onObject(member);
    }

    const normalized = isContainer(memberKind) ? yield* containerToWire(memberKind, member, place, work) : scalarToWire(memberKind, member, place);

    if (!normalized.ok) {
      return normalized;
    }

    const above = countedPart(work, normalized.value, key);

    if (above !== undefined) {
      return above;
    }

    if (work.pausesAfterPart()) {
      yield;
      work.goesOn();
    }

    defineMember(out, key, normalized.value);
    keys.push(key);
  }

  defineKeyOrder(out, keys);

  return schemaOk(out);
}

function* mapFromWire(valueSchema: SchemaInternal<unknown>, raw: unknown, path: string, work: WalkWork): Pieces<SchemaResult<unknown>> {
  if (raw === null || typeof raw !== "object" || Array.isArray(raw) || raw instanceof IntegralFloat) {
    return doesNotFit(path, "object");
  }

  // SAFETY: the check above leaves a non-null object that is no array and no `IntegralFloat`.
  const members = raw as Record<string, unknown>;
  const out = new Map<string, unknown>();

  for (const [position, key] of keysInTextOrder(members).entries()) {
    const revived = yield* readInPieces(valueSchema, members[key], work, entryPlace(path, position));

    if (!revived.ok) {
      return revived;
    }

    out.set(key, revived.value);

    if (work.pausesAfterPart()) {
      yield;
      work.goesOn();
    }
  }

  return schemaOk(out);
}

function int64FromWire(raw: unknown, path: string): SchemaResult<unknown> {
  if (typeof raw === "number" && Number.isSafeInteger(raw)) {
    return schemaOk(BigInt(raw));
  }

  return typeof raw === "bigint" && raw >= INT64_MINIMUM && raw <= INT64_MAXIMUM
    ? schemaOk(raw)
    : doesNotFit(path, "64-bit integer");
}

/** A float reads from a float literal, a whole-valued float literal (`7.0`) or an integer (as Python reads it). */
function floatFromWire(raw: unknown, path: string): SchemaResult<unknown> {
  const number = raw instanceof IntegralFloat ? raw.value : typeof raw === "bigint" ? Number(raw) : raw;

  return typeof number === "number" && Number.isFinite(number) ? schemaOk(number) : doesNotFit(path, "finite number");
}

/** A decimal reads from its text, or from an integer (as Python reads it). */
function decimalFromWire(raw: unknown, path: string): SchemaResult<unknown> {
  if (typeof raw === "string" && isDecimalText(raw)) {
    return schemaOk(raw);
  }

  return typeof raw === "bigint" || (typeof raw === "number" && Number.isSafeInteger(raw))
    ? schemaOk(String(raw))
    : doesNotFit(path, "decimal text");
}

/** The member `key` of a user object, or `undefined`. What each object inherits from `Object.prototype` (`constructor`,
 * `toString`, `valueOf`) is no member of the value; a getter of the class of the object is one. */
export function memberOf(record: Record<string, unknown>, key: string): unknown {
  return Object.hasOwn(record, key) || !(key in Object.prototype) ? record[key] : undefined;
}

/** Validate and normalize a JS value against a `Schema`, returning a JSON-serializable plain value. */
export function toWireJsonValue(
  schema: Schema<unknown>,
  value: unknown,
  path = "$",
  onObject?: (value: object) => void,
): SchemaResult<unknown> {
  return atOnce(wireInPieces(schema, value, new WalkWork(undefined, onObject), path));
}

/** `toWireJsonValue` in pieces. With a limit in `work` the walk stops as soon as the text is above it, and reads no more of the
 * value. */
export function* wireInPieces(schema: Schema<unknown>, value: unknown, work: WalkWork, path = "$"): Pieces<SchemaResult<unknown>> {
  if (work.onObject !== undefined && value !== null && typeof value === "object") {
    work.onObject(value);
  }

  const { _kind: kind } = asSchemaInternal(schema);
  const normalized = isContainer(kind) ? yield* containerToWire(kind, value, path, work) : scalarToWire(kind, value, path);

  return normalized.ok ? (countedPart(work, normalized.value, undefined) ?? normalized) : normalized;
}

function* containerToWire(kind: ContainerKind, value: unknown, path: string, work: WalkWork): Pieces<SchemaResult<unknown>> {
  switch (kind.tag) {
    case "json":
      return yield* checkJsonValue(value, path, work);
    case "map":
      return yield* mapToWire(kind.value, value, path, work);
    case "optional":
      if (value === undefined) {
        return schemaOk(null);
      }

      return isContainer(kind.inner._kind) ? yield* containerToWire(kind.inner._kind, value, path, work) : scalarToWire(kind.inner._kind, value, path);
    case "array": {
      if (!Array.isArray(value)) {
        return doesNotFit(path, "array");
      }

      const items: unknown[] = [];

      for (const [idx, item] of value.entries()) {
        if (work.onObject !== undefined && item !== null && typeof item === "object") {
          work.onObject(item);
        }

        const normalized = isContainer(kind.item._kind)
          ? yield* containerToWire(kind.item._kind, item, `${path}[${idx}]`, work)
          : scalarToWire(kind.item._kind, item, `${path}[${idx}]`);

        if (!normalized.ok) {
          return normalized;
        }

        const above = countedPart(work, normalized.value, undefined);

        if (above !== undefined) {
          return above;
        }

        items.push(normalized.value);

        if (work.pausesAfterPart()) {
          yield;
          work.goesOn();
        }
      }

      return schemaOk(items);
    }

    case "object": {
      if (value === null || typeof value !== "object" || Array.isArray(value)) {
        return doesNotFit(path, "object");
      }

      // SAFETY: runtime check or wire JSON boundary guarantees an object/JSON value here.
      const record = value as Record<string, unknown>;
      const out: Record<string, unknown> = {};

      for (let i = 0; i < kind.fieldEntries.length; i += 1) {
        // SAFETY: `i < kind.fieldEntries.length`.
        const entry = kind.fieldEntries[i] as ObjectFieldEntry;
        const key = entry.key;
        const fieldSchema = entry.schema;
        const fieldVal = memberOf(record, key);

        if (fieldVal === undefined && fieldSchema._kind.tag === "optional") {
          continue;
        }

        if (work.onObject !== undefined && fieldVal !== null && typeof fieldVal === "object") {
          work.onObject(fieldVal);
        }

        const normalized = isContainer(fieldSchema._kind)
          ? yield* containerToWire(fieldSchema._kind, fieldVal, `${path}.${key}`, work)
          : scalarToWire(fieldSchema._kind, fieldVal, `${path}.${key}`);

        if (!normalized.ok) {
          return normalized;
        }

        const above = countedPart(work, normalized.value, key);

        if (above !== undefined) {
          return above;
        }

        out[key] = normalized.value;

        if (work.pausesAfterPart()) {
          yield;
          work.goesOn();
        }
      }

      for (const [position, key] of keysInTextOrder(record).entries()) {
        if (!Object.hasOwn(kind.fields, key) && record[key] !== undefined) {
          return memberNotNamed(path, position, kind.fields);
        }
      }

      return schemaOk(out);
    }

    case "union": {
      const before = work.textAtLeast;

      for (const variant of kind.variants) {
        const normalized = isContainer(variant._kind) ? yield* containerToWire(variant._kind, value, path, work) : scalarToWire(variant._kind, value, path);

        if (normalized.ok) {
          return schemaOk(normalized.value);
        }

        // The variant took the value up to the limit, and what it went over fits it.
        if (normalized.error.kind === "TEXT_ABOVE_LIMIT") {
          return normalized;
        }

        work.textAtLeast = before;
      }

      return doesNotFit(path, "one of the union members");
    }
  }
}

/** The kinds of a schema whose value holds no value of another schema: the walk over one is one step. */
type ScalarKind = Exclude<SchemaKind, ContainerKind>;

function scalarToWire(kind: ScalarKind, value: unknown, path: string): SchemaResult<unknown> {
  switch (kind.tag) {
    case "string":
      return typeof value === "string" ? textToWire(value, path) : doesNotFit(path, "string");
    case "int":
      // An integer has no -0: adding 0 turns -0 into 0.
      return typeof value === "number" && Number.isSafeInteger(value) ? schemaOk(value + 0) : doesNotFit(path, "safe integer");
    case "float":
      if (typeof value !== "number") {
        return doesNotFit(path, "finite number");
      }

      return Number.isFinite(value) ? schemaOk(value) : notStorable(path, "finite number");
    case "bool":
      return typeof value === "boolean" ? schemaOk(value) : doesNotFit(path, "boolean");
    case "int64":
      return typeof value === "bigint" && value >= INT64_MINIMUM && value <= INT64_MAXIMUM
        ? schemaOk(value)
        : doesNotFit(path, "64-bit integer (bigint)");
    case "instant":
      return isInstant(value) ? schemaOk(instantText(value)) : doesNotFit(path, "Instant");
    case "plainDate":
      return isPlainDate(value) ? schemaOk(plainDateText(value)) : doesNotFit(path, "plain date");
    case "plainTime":
      return isPlainTime(value) ? schemaOk(plainTimeText(value)) : doesNotFit(path, "plain time");
    case "plainDateTime":
      return isPlainDateTime(value) ? schemaOk(plainDateTimeText(value)) : doesNotFit(path, "plain date-time");
    case "bytes":
      return value instanceof Uint8Array ? schemaOk(base64Text(value)) : doesNotFit(path, "Uint8Array");
    case "uuid": {
      const canonical = typeof value === "string" ? readUuid(value) : null;

      return canonical === null ? doesNotFit(path, "uuid text") : schemaOk(canonical);
    }

    case "decimal":
      return typeof value === "string" && isDecimalText(value) ? schemaOk(value) : doesNotFit(path, "decimal text");
    case "intEnum":
      return typeof value === "number" && kind.values.includes(value)
        ? schemaOk(value + 0)
        : doesNotFit(path, `one of ${kind.values.join(", ")}`);
    case "none":
      return value === null ? schemaOk(null) : doesNotFit(path, "null");
    case "enum":
      if (typeof value !== "string" || !kind.values.includes(value)) {
        return doesNotFit(path, `one of ${kind.values.join(", ")}`);
      }

      return schemaOk(value);
    case "nodeOutcome":
      return nodeOutcomeToWire(kind.outputSchema, kind.errors, value, path);
    case "runEndHookInput":
    case "stepEndHookInput":
      return doesNotFit(path, "no value from a caller: horsies writes the input of an end hook");
  }
}

// ----------------------------------------------------------------------------------------------------------------
// The outcome of a node as an input that a caller gives
// ----------------------------------------------------------------------------------------------------------------

/** The object `value`, or `undefined` for any other value. */
function objectOf(value: unknown): Readonly<Record<string, unknown>> | undefined {
  // SAFETY: the checks leave a non-null object that is no array; each member is checked before its use.
  return value !== null && typeof value === "object" && !Array.isArray(value) ? (value as Readonly<Record<string, unknown>>) : undefined;
}

function isWorkflowRunId(value: unknown): value is WorkflowRunId {
  return objectOf(value)?.["kind"] === "WORKFLOW_RUN_ID";
}

/** The outcome of a node in the form that the core writes (`write_plain_outcome_json`,
 * core/src/workflow_engine/args_merge.rs) and `reviveNodeOutcome` reads: a body can pass the outcome of a step on. */
function nodeOutcomeToWire(
  outputSchema: SchemaInternal<unknown>,
  errors: readonly AnyErrorDefinition[],
  value: unknown,
  path: string,
): SchemaResult<unknown> {
  const outcome = objectOf(value);

  switch (outcome?.["kind"]) {
    case "COMPLETED": {
      const output = toWireJsonValue(outputSchema, outcome["value"], `${path}.value`);

      return output.ok ? schemaOk({ kind: "ok", value: output.value }) : output;
    }

    case "NODE_NOT_ENDED":
      return schemaOk({ kind: "not_ended", node_id: outcome["node"] });
    case "NOT_COMPLETED":
      return endReasonToWire(objectOf(outcome["reason"]), `${path}.reason`);
    default:
      return declaredErrorToWire(errors, outcome, path);
  }
}

/** A declared error of the node: its code, and its data by the schema of the definition. */
function declaredErrorToWire(
  errors: readonly AnyErrorDefinition[],
  outcome: Readonly<Record<string, unknown>> | undefined,
  path: string,
): SchemaResult<unknown> {
  // SAFETY: `defineError` builds each error definition with the schema of its data, when it has data.
  const definition = errors.find((error) => error.code === outcome?.["kind"]) as
    | (AnyErrorDefinition & { readonly _dataSchema?: Schema<unknown> | undefined })
    | undefined;

  if (outcome === undefined || definition === undefined) {
    return doesNotFit(path, "an outcome of the node: COMPLETED, NOT_COMPLETED, NODE_NOT_ENDED or an error that its definition declares");
  }

  const { kind: code, ...fields } = outcome;

  if (definition._dataSchema === undefined) {
    return schemaOk({ kind: "err", code, message: null, data: null });
  }

  const data = toWireJsonValue(definition._dataSchema, fields, path);

  return data.ok ? schemaOk({ kind: "err", code, message: null, data: data.value }) : data;
}

/** The reason of a node that ended with no output and no declared error. */
function endReasonToWire(reason: Readonly<Record<string, unknown>> | undefined, path: string): SchemaResult<unknown> {
  const code = reason?.["code"];
  const message = reason?.["detail"] ?? null;
  const time = reason?.["endedAt"] ?? reason?.["releasedAt"];
  const endedAt = isInstant(time) ? instantText(time) : undefined;

  if (reason?.["kind"] === "NODE_SKIPPED") {
    return schemaOk({ kind: "skipped", code, node_id: reason["node"] });
  }

  if (reason === undefined || endedAt === undefined) {
    return doesNotFit(path, "the reason of a node that did not complete, with its end time");
  }

  switch (reason["kind"]) {
    case "CANCELLED":
      return schemaOk({ kind: "cancelled", ended_at: endedAt, cancel_cause: code });
    case "DEADLINE_PASSED":
      return schemaOk({ kind: "cancelled", ended_at: endedAt, deadline_cause: code });
    case "CHILD_STEP_RELEASED":
      return isWorkflowRunId(reason["child"])
        ? schemaOk({ kind: "released", code, child_run: workflowRunIdToUuid(reason["child"]), released_at: endedAt })
        : doesNotFit(`${path}.child`, "a workflow run id");
    case "BUILT_IN_FAILURE":
      return schemaOk({ kind: "err", code, message, data: null, ended_at: endedAt });
    case "END_JOIN_NOT_MET":
      return schemaOk({
        kind: "err",
        code,
        message,
        data: { not_completed_node_ids: reason["notCompleted"], total_not_completed: reason["total"] },
        ended_at: endedAt,
      });
    case "FAILED_OUTCOME_RETURNED":
      return schemaOk({ kind: "err", code, message, data: returnedOutcomeEnvelope(reason["cause"]), ended_at: endedAt });
    default:
      return doesNotFit(path, "a reason of a node that did not complete");
  }
}

/** Validate and revive a parsed JSON value into its typed JS representation (reviving `Instant`, `Uint8Array`, `NodeOutcome`, etc.). */
export function fromWireJsonValue<T>(schema: Schema<T>, raw: unknown, path = "$"): SchemaResult<T> {
  return atOnce(readInPieces(schema, raw, new WalkWork(undefined), path));
}

/** `fromWireJsonValue` in pieces. */
export function* readInPieces<T>(schema: Schema<T>, raw: unknown, work: WalkWork, path = "$"): Pieces<SchemaResult<T>> {
  const { _kind: kind } = asSchemaInternal(schema);

  return isContainer(kind) ? yield* containerFromWire<T>(kind, raw, path, work) : scalarFromWire<T>(kind, raw, path);
}

function* containerFromWire<T>(kind: ContainerKind, raw: unknown, path: string, work: WalkWork): Pieces<SchemaResult<T>> {
  switch (kind.tag) {
    case "json":
      // SAFETY: the schema of this kind revives the value type of the schema.
      return (yield* reviveJsonValue(raw, path, work)) as SchemaResult<T>;
    case "map":
      // SAFETY: the schema of this kind revives the value type of the schema.
      return (yield* mapFromWire(kind.value, raw, path, work)) as SchemaResult<T>;
    case "optional":
      if (raw === null || raw === undefined) {
        // SAFETY: the runtime check and the wire contract guarantee the narrowed type.
        return schemaOk(undefined as T);
      }

      // SAFETY: the inner schema of an optional schema gives the value type of the schema.
      return (yield* readInPieces(kind.inner, raw, work, path)) as SchemaResult<T>;
    case "array": {
      if (!Array.isArray(raw)) {
        return doesNotFit(path, "array");
      }

      const items: unknown[] = [];

      for (const [idx, item] of raw.entries()) {
        const revived = isContainer(kind.item._kind)
          ? yield* containerFromWire<unknown>(kind.item._kind, item, `${path}[${idx}]`, work)
          : scalarFromWire<unknown>(kind.item._kind, item, `${path}[${idx}]`);

        if (!revived.ok) {
          return revived;
        }

        items.push(revived.value);

        if (work.pausesAfterPart()) {
          yield;
          work.goesOn();
        }
      }

      // SAFETY: the runtime check and the wire contract guarantee the narrowed type.
      return schemaOk(items as T);
    }

    case "object": {
      if (raw === null || typeof raw !== "object" || Array.isArray(raw) || raw instanceof IntegralFloat) {
        return doesNotFit(path, "object");
      }

      // SAFETY: the check above guarantees a plain object.
      const record = raw as Record<string, unknown>;
      const out: Record<string, unknown> = {};

      for (let i = 0; i < kind.fieldEntries.length; i += 1) {
        // SAFETY: `i < kind.fieldEntries.length`.
        const entry = kind.fieldEntries[i] as ObjectFieldEntry;
        const key = entry.key;
        const fieldSchema = entry.schema;

        if (!Object.hasOwn(record, key) || record[key] === undefined) {
          if (fieldSchema._kind.tag === "optional") {
            continue;
          }

          return memberMissing(path, key);
        }

        const revived = isContainer(fieldSchema._kind)
          ? yield* containerFromWire<unknown>(fieldSchema._kind, record[key], `${path}.${key}`, work)
          : scalarFromWire<unknown>(fieldSchema._kind, record[key], `${path}.${key}`);

        if (!revived.ok) {
          return revived;
        }

        out[key] = revived.value;

        if (work.pausesAfterPart()) {
          yield;
          work.goesOn();
        }
      }

      for (const [position, key] of keysInTextOrder(record).entries()) {
        if (!Object.hasOwn(kind.fields, key)) {
          return memberNotNamed(path, position, kind.fields);
        }
      }

      // SAFETY: the runtime check and the wire contract guarantee the narrowed type.
      return schemaOk(out as T);
    }

    case "union": {
      for (const variant of kind.variants) {
        if (variant._kind.tag === "object") {
          if (raw === null || typeof raw !== "object" || Array.isArray(raw) || raw instanceof IntegralFloat) {
            continue;
          }

          const fields = variant._kind.fields;
          // SAFETY: the check above guarantees a plain object.
          const record = raw as Record<string, unknown>;

          if (Object.keys(record).some((key) => !Object.hasOwn(fields, key))) {
            continue;
          }
        }

        const revived = yield* readInPieces(variant, raw, work, path);

        if (revived.ok) {
          // SAFETY: a union is built from members of T, so a member's revived value is T.
          return schemaOk(revived.value as T);
        }
      }

      return doesNotFit(path, "one of the union members");
    }
  }
}

function scalarFromWire<T>(kind: ScalarKind, raw: unknown, path: string): SchemaResult<T> {
  switch (kind.tag) {
    case "string":
      // SAFETY: the runtime check and the wire contract guarantee the narrowed type.
      return typeof raw === "string" ? schemaOk(raw as T) : doesNotFit(path, "string");
    case "int":
      // SAFETY: the runtime check and the wire contract guarantee the narrowed type.
      // The text `-0` is the number 0: adding 0 turns -0 into 0. The text `7.0` is an `IntegralFloat`, which the core refuses for an integer.
      return typeof raw === "number" && Number.isSafeInteger(raw) ? schemaOk((raw + 0) as T) : doesNotFit(path, "safe integer");
    case "int64":
      // SAFETY: the schema of this kind revives the value type of the schema.
      return int64FromWire(raw, path) as SchemaResult<T>;
    case "float":
      // SAFETY: the schema of this kind revives the value type of the schema.
      return floatFromWire(raw, path) as SchemaResult<T>;
    case "bool":
      // SAFETY: the runtime check and the wire contract guarantee the narrowed type.
      return typeof raw === "boolean" ? schemaOk(raw as T) : doesNotFit(path, "boolean");
    case "instant": {
      const instant = typeof raw === "string" ? readInstant(raw) : null;

      // SAFETY: the runtime check and the wire contract guarantee the narrowed type.
      return instant === null ? doesNotFit(path, "ISO 8601 instant with an offset, years 1 to 9999") : schemaOk(instant as T);
    }

    case "plainDate": {
      const date = typeof raw === "string" ? readPlainDate(raw) : null;

      // SAFETY: the runtime check and the wire contract guarantee the narrowed type.
      return date === null ? doesNotFit(path, "ISO 8601 date (YYYY-MM-DD)") : schemaOk(date as T);
    }

    case "plainTime": {
      const time = typeof raw === "string" ? readPlainTime(raw) : null;

      // SAFETY: the runtime check and the wire contract guarantee the narrowed type.
      return time === null ? doesNotFit(path, "ISO 8601 time with no offset") : schemaOk(time as T);
    }

    case "plainDateTime": {
      const dateTime = typeof raw === "string" ? readPlainDateTime(raw) : null;

      // SAFETY: the runtime check and the wire contract guarantee the narrowed type.
      return dateTime === null ? doesNotFit(path, "ISO 8601 date and time with no offset") : schemaOk(dateTime as T);
    }

    case "bytes": {
      const bytes = typeof raw === "string" ? readBase64(raw) : null;

      // SAFETY: the runtime check and the wire contract guarantee the narrowed type.
      return bytes === null ? doesNotFit(path, "base64 text") : schemaOk(bytes as T);
    }

    case "uuid": {
      const canonical = typeof raw === "string" ? readUuid(raw) : null;

      // SAFETY: the runtime check and the wire contract guarantee the narrowed type.
      return canonical === null ? doesNotFit(path, "uuid text") : schemaOk(canonical as T);
    }

    case "decimal":
      // SAFETY: the schema of this kind revives the value type of the schema.
      return decimalFromWire(raw, path) as SchemaResult<T>;
    case "intEnum":
      // SAFETY: the runtime check and the wire contract guarantee the narrowed type.
      return typeof raw === "number" && kind.values.includes(raw)
        ? schemaOk(raw as T)
        : doesNotFit(path, `one of ${kind.values.join(", ")}`);

    case "none":
      // SAFETY: the runtime check and the wire contract guarantee the narrowed type.
      return raw === null || raw === undefined ? schemaOk(null as T) : doesNotFit(path, "null");
    case "enum":
      // SAFETY: the runtime check and the wire contract guarantee the narrowed type.
      return typeof raw === "string" && kind.values.includes(raw)
        ? schemaOk(raw as T)
        : doesNotFit(path, `one of ${kind.values.join(", ")}`);
    case "nodeOutcome":
      // SAFETY: the schema of this kind revives the value type of the schema.
      return reviveNodeOutcome(raw, kind.outputSchema, kind.errors) as SchemaResult<T>;
    case "runEndHookInput":
      // SAFETY: the schema of this kind revives the value type of the schema.
      return reviveRunEndHookInput(raw, kind.inputSchema, kind.outputSchema, kind.errors) as SchemaResult<T>;
    case "stepEndHookInput":
      // SAFETY: the schema of this kind revives the value type of the schema.
      return reviveStepEndHookInput(raw, kind.inputSchema, kind.outputSchema, kind.errors) as SchemaResult<T>;
  }
}

interface DirectEncodeState {
  out: string;
  bytes: number;
  readonly hardLimit: number;
  readonly limitKind: "TEXT_ABOVE_LIMIT" | "VALUE_TOO_LARGE";
  readonly limitValue: number;
  readonly work: WalkWork;
}

function encodeLimitFailure(state: DirectEncodeState): SchemaResult<never> {
  return state.limitKind === "TEXT_ABOVE_LIMIT"
    ? schemaFailed({
        kind: "TEXT_ABOVE_LIMIT",
        limitBytes: state.limitValue,
        message: `the JSON text of the value is above the limit of ${String(state.limitValue)} bytes`,
      })
    : schemaFailed({
        kind: "VALUE_TOO_LARGE",
        message: `the encoded value is over ${STORED_VALUE_MAXIMUM} bytes, the largest stored value`,
      });
}

function appendAscii(state: DirectEncodeState, chunk: string): SchemaResult<never> | undefined {
  state.bytes += chunk.length;

  if (state.bytes > state.hardLimit) {
    return encodeLimitFailure(state);
  }

  state.out += chunk;

  return undefined;
}

function appendPremeasured(state: DirectEncodeState, chunk: string, chunkBytes: number): SchemaResult<never> | undefined {
  state.bytes += chunkBytes;

  if (state.bytes > state.hardLimit) {
    return encodeLimitFailure(state);
  }

  state.out += chunk;

  return undefined;
}

function appendUtf8(state: DirectEncodeState, chunk: string): SchemaResult<never> | undefined {
  state.bytes += utf8Length(chunk);

  if (state.bytes > state.hardLimit) {
    return encodeLimitFailure(state);
  }

  state.out += chunk;

  return undefined;
}

function encodeScalarDirect(kind: ScalarKind, value: unknown, path: string, state: DirectEncodeState): SchemaResult<never> | undefined {
  switch (kind.tag) {
    case "string": {
      if (typeof value !== "string") {
        return doesNotFit(path, "string");
      }

      if (hasLoneSurrogate(value)) {
        return notStorable(path, WIRE_TEXT);
      }

      const text = scalarTextWithin(value, state.hardLimit);

      return text === undefined ? encodeLimitFailure(state) : appendUtf8(state, text);
    }

    case "int":
      return typeof value === "number" && Number.isSafeInteger(value)
        ? appendAscii(state, String(value + 0))
        : doesNotFit(path, "safe integer");
    case "float":
      if (typeof value !== "number") {
        return doesNotFit(path, "finite number");
      }

      if (!Number.isFinite(value)) {
        return notStorable(path, "finite number");
      }

      return appendAscii(state, Object.is(value, -0) ? "-0.0" : String(value));
    case "bool":
      return typeof value === "boolean"
        ? appendAscii(state, value ? "true" : "false")
        : doesNotFit(path, "boolean");
    case "int64":
      return typeof value === "bigint" && value >= INT64_MINIMUM && value <= INT64_MAXIMUM
        ? appendAscii(state, value.toString())
        : doesNotFit(path, "64-bit integer (bigint)");
    case "instant":
      return isInstant(value) ? appendAscii(state, `"${instantText(value)}"`) : doesNotFit(path, "Instant");
    case "plainDate":
      return isPlainDate(value) ? appendAscii(state, `"${plainDateText(value)}"`) : doesNotFit(path, "plain date");
    case "plainTime":
      return isPlainTime(value) ? appendAscii(state, `"${plainTimeText(value)}"`) : doesNotFit(path, "plain time");
    case "plainDateTime":
      return isPlainDateTime(value)
        ? appendAscii(state, `"${plainDateTimeText(value)}"`)
        : doesNotFit(path, "plain date-time");
    case "bytes":
      return value instanceof Uint8Array
        ? appendAscii(state, `"${base64Text(value)}"`)
        : doesNotFit(path, "Uint8Array");
    case "uuid": {
      const canonical = typeof value === "string" ? readUuid(value) : null;

      return canonical === null ? doesNotFit(path, "uuid text") : appendAscii(state, `"${canonical}"`);
    }

    case "decimal":
      return typeof value === "string" && isDecimalText(value)
        ? appendAscii(state, `"${value}"`)
        : doesNotFit(path, "decimal text");
    case "intEnum":
      return typeof value === "number" && kind.values.includes(value)
        ? appendAscii(state, String(value + 0))
        : doesNotFit(path, `one of ${kind.values.join(", ")}`);
    case "none":
      return value === null ? appendAscii(state, "null") : doesNotFit(path, "null");
    case "enum": {
      if (typeof value !== "string" || !kind.values.includes(value)) {
        return doesNotFit(path, `one of ${kind.values.join(", ")}`);
      }

      const text = scalarTextWithin(value, state.hardLimit);

      return text === undefined ? encodeLimitFailure(state) : appendUtf8(state, text);
    }

    case "nodeOutcome": {
      const wire = nodeOutcomeToWire(kind.outputSchema, kind.errors, value, path);

      if (!wire.ok) {
        return wire;
      }

      // SAFETY: `nodeOutcomeToWire` returns a JSON-serializable wire value.
      const text = atOnce(writeJsonTextInPieces(wire.value as WireValue, state.hardLimit - state.bytes, state.work));

      return text === undefined ? encodeLimitFailure(state) : appendUtf8(state, text);
    }

    case "runEndHookInput":
    case "stepEndHookInput":
      return doesNotFit(path, "no value from a caller: horsies writes the input of an end hook");
  }
}

type JsonEncodeFrame =
  | { readonly kind: "ARRAY"; readonly items: readonly unknown[]; readonly path: string; index: number }
  | {
      readonly kind: "OBJECT";
      readonly members: Record<string, unknown>;
      readonly keys: readonly string[];
      readonly path: string;
      index: number;
    };

function* encodeJsonDirectInPieces(
  root: unknown,
  rootPath: string,
  state: DirectEncodeState,
): Pieces<SchemaResult<never> | undefined> {
  const work = state.work;
  const ancestors = new Set<object>();
  const stack: JsonEncodeFrame[] = [];

  const emitJsonValue = (value: unknown, path: string): SchemaResult<never> | undefined => {
    if (value === null) {
      return appendAscii(state, "null");
    }

    if (typeof value === "boolean") {
      return appendAscii(state, value ? "true" : "false");
    }

    if (typeof value === "bigint") {
      return appendAscii(state, value.toString());
    }

    if (typeof value === "number") {
      if (!Number.isFinite(value)) {
        return notStorable(path, "finite number");
      }

      return appendAscii(state, Object.is(value, -0) ? "-0.0" : String(value));
    }

    if (typeof value === "string") {
      if (hasLoneSurrogate(value)) {
        return notStorable(path, WIRE_TEXT);
      }

      const text = scalarTextWithin(value, state.hardLimit);

      return text === undefined ? encodeLimitFailure(state) : appendUtf8(state, text);
    }

    if (typeof value !== "object") {
      return doesNotFit(path, "JSON value");
    }

    if (ancestors.has(value)) {
      return doesNotFit(path, "JSON value without a cycle");
    }

    const prototype: unknown = Object.getPrototypeOf(value);

    if (!Array.isArray(value) && prototype !== Object.prototype && prototype !== null) {
      return doesNotFit(path, "plain object");
    }

    ancestors.add(value);

    if (Array.isArray(value)) {
      const openErr = appendAscii(state, "[");

      if (openErr !== undefined) {
        return openErr;
      }

      stack.push({ kind: "ARRAY", items: value, path, index: 0 });

      return undefined;
    }

    const openErr = appendAscii(state, "{");

    if (openErr !== undefined) {
      return openErr;
    }

    // SAFETY: prototype check above leaves a plain object.
    const members = value as Record<string, unknown>;
    const keys = keysInTextOrder(members);

    stack.push({ kind: "OBJECT", members, keys, path, index: 0 });

    return undefined;
  };

  const rootErr = emitJsonValue(root, rootPath);

  if (rootErr !== undefined) {
    return rootErr;
  }

  while (stack.length > 0) {
    if (work.pausesAfterPart()) {
      yield;
      work.goesOn();
    }

    const frame = stack[stack.length - 1];

    if (frame === undefined) {
      break;
    }

    if (frame.kind === "ARRAY") {
      if (frame.index >= frame.items.length) {
        const closeErr = appendAscii(state, "]");

        if (closeErr !== undefined) {
          return closeErr;
        }

        ancestors.delete(frame.items);
        stack.pop();
        continue;
      }

      if (frame.index > 0) {
        const commaErr = appendAscii(state, ",");

        if (commaErr !== undefined) {
          return commaErr;
        }
      }

      const idx = frame.index;

      frame.index += 1;

      const err = emitJsonValue(frame.items[idx], `${frame.path}[${idx}]`);

      if (err !== undefined) {
        return err;
      }
    } else {
      if (frame.index >= frame.keys.length) {
        const closeErr = appendAscii(state, "}");

        if (closeErr !== undefined) {
          return closeErr;
        }

        ancestors.delete(frame.members);
        stack.pop();
        continue;
      }

      if (frame.index > 0) {
        const commaErr = appendAscii(state, ",");

        if (commaErr !== undefined) {
          return commaErr;
        }
      }

      const pos = frame.index;
      // SAFETY: `pos < frame.keys.length`.
      const key = frame.keys[pos] as string;

      frame.index += 1;

      if (hasLoneSurrogate(key)) {
        return notStorable(frame.path, `object whose keys are ${WIRE_TEXT}`);
      }

      const keyText = scalarTextWithin(key, state.hardLimit);

      if (keyText === undefined) {
        return encodeLimitFailure(state);
      }

      const keyErr = appendUtf8(state, keyText) ?? appendAscii(state, ":");

      if (keyErr !== undefined) {
        return keyErr;
      }

      const err = emitJsonValue(frame.members[key], entryPlace(frame.path, pos));

      if (err !== undefined) {
        return err;
      }
    }
  }

  return undefined;
}

function* encodeContainerDirectInPieces(
  kind: ContainerKind,
  value: unknown,
  path: string,
  state: DirectEncodeState,
): Pieces<SchemaResult<never> | undefined> {
  const work = state.work;

  switch (kind.tag) {
    case "json":
      return yield* encodeJsonDirectInPieces(value, path, state);
    case "optional":
      if (value === undefined) {
        return appendAscii(state, "null");
      }

      return isContainer(kind.inner._kind)
        ? yield* encodeContainerDirectInPieces(kind.inner._kind, value, path, state)
        : encodeScalarDirect(kind.inner._kind, value, path, state);
    case "array": {
      if (!Array.isArray(value)) {
        return doesNotFit(path, "array");
      }

      const openErr = appendAscii(state, "[");

      if (openErr !== undefined) {
        return openErr;
      }

      const itemKind = kind.item._kind;
      const itemIsContainer = isContainer(itemKind);

      for (let idx = 0; idx < value.length; idx += 1) {
        if (idx > 0) {
          const commaErr = appendAscii(state, ",");

          if (commaErr !== undefined) {
            return commaErr;
          }
        }

        const err = itemIsContainer
          ? yield* encodeContainerDirectInPieces(itemKind, value[idx], `${path}[${idx}]`, state)
          : encodeScalarDirect(itemKind, value[idx], `${path}[${idx}]`, state);

        if (err !== undefined) {
          return err;
        }

        if (work.pausesAfterPart()) {
          yield;
          work.goesOn();
        }
      }

      return appendAscii(state, "]");
    }

    case "map": {
      if (!(value instanceof Map)) {
        return doesNotFit(path, "Map");
      }

      const openErr = appendAscii(state, "{");

      if (openErr !== undefined) {
        return openErr;
      }

      const memberKind = kind.value._kind;
      const memberIsContainer = isContainer(memberKind);
      let index = 0;

      // SAFETY: `instanceof Map` gives a Map; each key is checked as a string below.
      for (const [key, member] of value as Map<unknown, unknown>) {
        if (typeof key !== "string") {
          return doesNotFit(path, "Map with string keys");
        }

        if (hasLoneSurrogate(key)) {
          return notStorable(path, `Map whose keys are ${WIRE_TEXT}`);
        }

        if (index > 0) {
          const commaErr = appendAscii(state, ",");

          if (commaErr !== undefined) {
            return commaErr;
          }
        }

        const keyText = scalarTextWithin(key, state.hardLimit);

        if (keyText === undefined) {
          return encodeLimitFailure(state);
        }

        const keyErr = appendUtf8(state, keyText) ?? appendAscii(state, ":");

        if (keyErr !== undefined) {
          return keyErr;
        }

        const place = entryPlace(path, index);

        const err = memberIsContainer
          ? yield* encodeContainerDirectInPieces(memberKind, member, place, state)
          : encodeScalarDirect(memberKind, member, place, state);

        if (err !== undefined) {
          return err;
        }

        index += 1;

        if (work.pausesAfterPart()) {
          yield;
          work.goesOn();
        }
      }

      return appendAscii(state, "}");
    }

    case "object": {
      if (value === null || typeof value !== "object" || Array.isArray(value)) {
        return doesNotFit(path, "object");
      }

      const openErr = appendAscii(state, "{");

      if (openErr !== undefined) {
        return openErr;
      }

      // SAFETY: runtime check above guarantees a non-null non-array object.
      const record = value as Record<string, unknown>;
      const entries = kind.fieldEntries;
      let wrote = 0;

      for (let i = 0; i < entries.length; i += 1) {
        // SAFETY: `i < entries.length`.
        const entry = entries[i] as ObjectFieldEntry;
        const fieldVal = memberOf(record, entry.key);

        if (fieldVal === undefined && entry.schema._kind.tag === "optional") {
          continue;
        }

        if (wrote > 0) {
          const commaErr = appendAscii(state, ",");

          if (commaErr !== undefined) {
            return commaErr;
          }
        }

        const keyErr = appendPremeasured(state, entry.keyColonJson, entry.keyColonBytes);

        if (keyErr !== undefined) {
          return keyErr;
        }

        const fieldKind = entry.schema._kind;

        const err = isContainer(fieldKind)
          ? yield* encodeContainerDirectInPieces(fieldKind, fieldVal, `${path}.${entry.key}`, state)
          : encodeScalarDirect(fieldKind, fieldVal, `${path}.${entry.key}`, state);

        if (err !== undefined) {
          return err;
        }

        wrote += 1;

        if (work.pausesAfterPart()) {
          yield;
          work.goesOn();
        }
      }

      if (KEY_ORDER in record) {
        const ordered = keysInTextOrder(record);

        for (let pos = 0; pos < ordered.length; pos += 1) {
          // SAFETY: `pos < ordered.length`.
          const key = ordered[pos] as string;

          if (!Object.hasOwn(kind.fields, key) && record[key] !== undefined) {
            return memberNotNamed(path, pos, kind.fields);
          }
        }
      } else {
        let pos = 0;

        for (const key in record) {
          if (!Object.hasOwn(record, key)) {
            continue;
          }

          if (!Object.hasOwn(kind.fields, key) && record[key] !== undefined) {
            return memberNotNamed(path, pos, kind.fields);
          }

          pos += 1;
        }
      }

      return appendAscii(state, "}");
    }

    case "union": {
      const savedOut = state.out;
      const savedBytes = state.bytes;

      for (let i = 0; i < kind.variants.length; i += 1) {
        // SAFETY: `i < kind.variants.length`.
        const variant = kind.variants[i] as SchemaInternal<unknown>;

        const err = isContainer(variant._kind)
          ? yield* encodeContainerDirectInPieces(variant._kind, value, path, state)
          : encodeScalarDirect(variant._kind, value, path, state);

        if (err === undefined) {
          return undefined;
        }

        if (!err.ok && (err.error.kind === "TEXT_ABOVE_LIMIT" || err.error.kind === "VALUE_TOO_LARGE")) {
          return err;
        }

        state.out = savedOut;
        state.bytes = savedBytes;
      }

      return doesNotFit(path, "one of the union members");
    }
  }
}

/** Encode a typed value to plain canonical UTF-8 JSON bytes, or name why the value does not fit the schema. */
export function encodeSchemaBytes<T>(schema: Schema<T>, value: T): SchemaResult<Uint8Array> {
  return atOnce(encodeInPieces(schema, value, new WalkWork(undefined)));
}

/** `encodeSchemaBytes` in pieces: validates and writes canonical JSON directly in one pass without an intermediate wire
 * tree or `parts.join`. Stops immediately when UTF-8 bytes exceed `work.limitBytes` (giving `TEXT_ABOVE_LIMIT`) or
 * `STORED_VALUE_MAXIMUM` (giving `VALUE_TOO_LARGE`). */
export function* encodeInPieces<T>(schema: Schema<T>, value: T, work: WalkWork): Pieces<SchemaResult<Uint8Array>> {
  const { _kind: kind } = asSchemaInternal(schema);
  const hasLimit = work.limitBytes !== undefined && work.limitBytes <= STORED_VALUE_MAXIMUM;

  const state: DirectEncodeState = {
    out: "",
    bytes: 0,
    hardLimit: hasLimit ? work.limitBytes : STORED_VALUE_MAXIMUM,
    limitKind: hasLimit ? "TEXT_ABOVE_LIMIT" : "VALUE_TOO_LARGE",
    limitValue: hasLimit ? work.limitBytes : STORED_VALUE_MAXIMUM,
    work,
  };

  const err = isContainer(kind)
    ? yield* encodeContainerDirectInPieces(kind, value, "$", state)
    : encodeScalarDirect(kind, value, "$", state);

  if (err !== undefined) {
    return err;
  }

  return schemaOk(UTF8_ENCODER.encode(state.out));
}

/** The code of the refusal of a value that did not encode: `VALUE_TOO_LARGE` for one over the stored value bound, else
 * `otherwise`. Pure. */
export function encodeRefusalCode<C extends string>(failure: SchemaFailure, otherwise: C): C | "VALUE_TOO_LARGE" {
  return failure.kind === "VALUE_TOO_LARGE" ? "VALUE_TOO_LARGE" : otherwise;
}

/** Reads the bytes of a stored JSON document. A value codec of the app gives the bytes of an encoded value, so they can
 * be anything: bytes that are no UTF-8 text are no JSON document. Pure. */
export function parseStoredJson(bytes: Uint8Array): JsonParse {
  return atOnce(parseStoredJsonInPieces(bytes, new WalkWork(undefined)));
}

/** `parseStoredJson` in pieces. The decode of the UTF-8 text is one piece. */
function* parseStoredJsonInPieces(bytes: Uint8Array, work: WalkWork): Pieces<JsonParse> {
  let text: string;

  try {
    text = UTF8_DECODER.decode(bytes);
  } catch (error) {
    const defect = encodedValueDefect(bytes);

    if (defect === undefined) {
      throw error;
    }

    return { ok: false, message: defect.cause };
  }

  return yield* parseJsonTextInPieces(text, work);
}

/** The bytes that each input of an end hook was read from. horsies writes that form itself, and a new segment of a run
 * carries it on. */
const bytesOfHookInputs = new WeakMap<object, Uint8Array>();

/** Whether `schema` is the schema of the input of an end hook. Pure. */
function isHookInputSchema<T>(schema: Schema<T>): boolean {
  // SAFETY: every schema is made by the builders of this file, which give it the internal kind.
  const { tag } = (schema as SchemaInternal<T>)._kind;

  return tag === "runEndHookInput" || tag === "stepEndHookInput";
}

/**
 * The plain bytes of the input `value` of the next segment of a run, or why it does not fit `schema`. A run that an end hook
 * started carries the input of the hook on as it was stored; a value that the program built itself is no such input. Pure.
 */
export function encodeSegmentInput<T>(schema: Schema<T>, value: T): SchemaResult<Uint8Array> {
  const stored = typeof value === "object" && value !== null ? bytesOfHookInputs.get(value) : undefined;

  if (stored === undefined) {
    return encodeSchemaBytes(schema, value);
  }

  const read = decodeSchemaBytes(schema, stored);

  return read.ok ? schemaOk(stored) : read;
}

/** Decode plain UTF-8 JSON bytes into a typed value validated against `schema`, or name why the bytes do not fit. */
export function decodeSchemaBytes<T>(schema: Schema<T>, bytes: Uint8Array): SchemaResult<T> {
  return atOnce(decodeInPieces(schema, bytes));
}

/** `decodeSchemaBytes` in pieces: the parse of the text, then the read of the values. */
export function* decodeInPieces<T>(schema: Schema<T>, bytes: Uint8Array): Pieces<SchemaResult<T>> {
  const work = new WalkWork(undefined);
  const parsed = yield* parseStoredJsonInPieces(bytes, work);

  if (!parsed.ok) {
    return schemaFailed({ kind: "BYTES_NOT_JSON", message: parsed.message });
  }

  const decoded = yield* readInPieces(schema, parsed.value, work);

  if (decoded.ok && isHookInputSchema(schema) && typeof decoded.value === "object" && decoded.value !== null) {
    bytesOfHookInputs.set(decoded.value, bytes.slice());
  }

  return decoded;
}

/** Decode the bytes of an untyped stored value (`EncodedValue`), or name why the bytes are not UTF-8 text. */
export function decodeEncodedValue(bytes: Uint8Array): SchemaResult<EncodedValue> {
  try {
    return schemaOk(
      Object.freeze({
        text: UTF8_DECODER.decode(bytes),
        sizeBytes: bytes.byteLength,
      }),
    );
  } catch {
    const defect = encodedValueDefect(bytes);

    return schemaFailed({
      kind: "BYTES_NOT_JSON",
      message: defect !== undefined ? defect.cause : `the stored value is not UTF-8; the value has ${String(bytes.byteLength)} bytes`,
    });
  }
}

/** The error `code` of the app with its stored data as text, for a reader that knows no declaration of it, or why the bytes
 * of the data are not UTF-8 text. `null`, `undefined` and no bytes: the error has no data. */
export function decodeEncodedError(code: string, data: Uint8Array | null | undefined): SchemaResult<EncodedError> {
  if (data === null || data === undefined || data.byteLength === 0) {
    return schemaOk(makeEncodedError(code));
  }

  const decoded = decodeEncodedValue(data);

  return decoded.ok ? schemaOk(makeEncodedError(code, decoded.value)) : decoded;
}

/** Validate plain UTF-8 JSON bytes against `schema`, returning `null` if valid or a mismatch description. */
export function checkSchemaBytes(schema: Schema<unknown>, bytes: Uint8Array): string | null {
  const decoded = decodeSchemaBytes(schema, stripPlainHeaderIfPresent(bytes));

  return decoded.ok ? null : decoded.error.message;
}

/**
 * Strip the 1-byte stored-value codec header (`0x00` plain / `0x01` encoded)
 * when present on stored values returned from durable context reads / waits.
 */
export function unwrapStoredValueBytes(
  stored: Uint8Array,
  codec: ValueCodec | undefined,
  role: CodecRole,
  root: CodecRoot,
): { readonly ok: true; readonly bytes: Uint8Array } | { readonly ok: false; readonly erased: true } {
  if (stored.byteLength === 0) {
    return { ok: true, bytes: stored };
  }

  const first = stored[0];

  if (first === CODEC_HEADER_PLAIN) {
    return { ok: true, bytes: stored.subarray(1) };
  }

  if (first === CODEC_HEADER_ENCODED) {
    if (codec === undefined) {
      throw new HorsiesDefect(
        "ValueCodec",
        "received codec-encoded stored value (0x01) but no ValueCodec is registered",
      );
    }

    const ctx: CodecContext = { role, root };
    const decoded = codec.decode(stored.subarray(1), ctx);

    if (decoded === undefined) {
      return { ok: false, erased: true };
    }

    return { ok: true, bytes: decoded };
  }

  // Raw plain JSON without a 1-byte header.
  return { ok: true, bytes: stored };
}

function stripPlainHeaderIfPresent(bytes: Uint8Array): Uint8Array {
  if (bytes.byteLength > 0 && bytes[0] === CODEC_HEADER_PLAIN) {
    return bytes.subarray(1);
  }

  return bytes;
}

function endReasonSubject(call: CallName): ReasonSubject {
  return { call };
}

/** A run-end reason of horsies (`BUILT_IN_FAILURE`, `CANCELLED`, `DEADLINE_PASSED`) with the fields that every reason has.
 * `call`: the call that read the end (`STEP` by default). */
export function endReason<K extends "CANCELLED" | "DEADLINE_PASSED", C extends string>(
  kind: K,
  code: C,
  detail: string,
  endedAt: Instant,
  call?: CallName,
): { readonly kind: K; readonly code: C; readonly retry: "NEVER"; readonly subject: ReasonSubject; readonly detail: string; readonly endedAt: Instant };
export function endReason<C extends string>(
  kind: "BUILT_IN_FAILURE",
  code: C,
  detail: string | undefined,
  endedAt: Instant,
  call?: CallName,
): { readonly kind: "BUILT_IN_FAILURE"; readonly code: C; readonly retry: "NEVER"; readonly subject: ReasonSubject; readonly detail?: string | undefined; readonly endedAt: Instant };
export function endReason(
  kind: "BUILT_IN_FAILURE" | "CANCELLED" | "DEADLINE_PASSED",
  code: string,
  detail: string | undefined,
  endedAt: Instant,
  call: CallName = "STEP",
): object {
  return { kind, code, retry: "NEVER", subject: endReasonSubject(call), ...(detail !== undefined ? { detail } : {}), endedAt };
}

/** `NOT_COMPLETED` with `reason`, for a step, node or run that ended with no output and no declared error. */
export function notCompleted<Why extends RunEndReason>(reason: Why, ledger?: OutcomeLedger): NotCompleted<Why> {
  return makeOutcome("NOT_COMPLETED", { reason }, ledger, "ctx.step");
}

/** `COMPLETED` with `value`. */
export function completed<T>(value: T): Completed<T> {
  return makeOutcome("COMPLETED", { value }, undefined, "completed");
}

const CANCEL_CAUSE_CODES: ReadonlySet<string> = new Set(Object.values(CANCEL_CAUSES));
const DEADLINE_CAUSE_CODES: ReadonlySet<string> = new Set(Object.values(DEADLINE_CAUSES));

/** The code of a failure of horsies that ends a run or a step. A returned failed outcome has a reason of its own. */
type SystemFailureCode = Exclude<BuiltInCode, "FAILED_OUTCOME_RETURNED"> | WorkflowFailureCause;

/** The end that the code of a failed step names, classified as the core classifies its causes (the Python client's
 * `decode_error_outcome`): a cancel cause, a deadline cause, an unmet end join, a system failure (a built-in code
 * or `FAILED_BY_OPERATOR` / `FAILED_BY_RUN`), or the code of an error that an app declares. */
type StepEndCause =
  | { readonly kind: "CANCELLED"; readonly cause: CancelCause }
  | { readonly kind: "DEADLINE_PASSED"; readonly cause: DeadlineCause }
  | { readonly kind: "END_JOIN_NOT_MET" }
  | { readonly kind: "BUILT_IN_FAILURE"; readonly code: SystemFailureCode }
  | { readonly kind: "ERROR_OF_AN_APP" };

const SYSTEM_FAILURE_CODES: ReadonlySet<string> = new Set([
  ...Object.values(BUILT_IN_CODES),
  ...Object.values(WORKFLOW_FAILURE_CAUSES),
]);

/** Whether `code` is the code of a failure of horsies. Every other code is an error that an app declares. Pure. */
export function isFailureCodeOfHorsies(code: string): boolean {
  return stepEndCauseOf(code).kind !== "ERROR_OF_AN_APP";
}

/** The cause that `code` names. Pure. */
function stepEndCauseOf(code: string): StepEndCause {
  if (CANCEL_CAUSE_CODES.has(code)) {
    // SAFETY: the set holds the values of `CancelCause` only.
    return { kind: "CANCELLED", cause: code as CancelCause };
  }

  if (DEADLINE_CAUSE_CODES.has(code)) {
    // SAFETY: the set holds the values of `DeadlineCause` only.
    return { kind: "DEADLINE_PASSED", cause: code as DeadlineCause };
  }

  if (code === "END_JOIN_NOT_MET") {
    return { kind: "END_JOIN_NOT_MET" };
  }

  // SAFETY: the set holds the codes of horsies only, and a reader takes FAILED_OUTCOME_RETURNED before it asks for a cause.
  return SYSTEM_FAILURE_CODES.has(code) ? { kind: "BUILT_IN_FAILURE", code: code as SystemFailureCode } : { kind: "ERROR_OF_AN_APP" };
}

function returnedOutcomeFailure(message: string): SchemaResult<ReturnedOutcome> {
  return schemaFailed({ kind: "VALUE_DOES_NOT_FIT", path: "error_data", expected: "a returned failed outcome envelope", message });
}

function declaredErrorDataFailure(): SchemaResult<ReturnedOutcome> {
  return returnedOutcomeFailure("the declared error cause has no data_text; absent data is not the JSON value null");
}

function decodeReturnedOutcomeEnvelope(raw: unknown, depth = 1): SchemaResult<ReturnedOutcome> {
  if (depth > MAX_STORED_JSON_DEPTH) {
    return returnedOutcomeFailure(`the returned failed outcome cause nests deeper than ${MAX_STORED_JSON_DEPTH} levels`);
  }

  if (raw === null || typeof raw !== "object" || Array.isArray(raw)) {
    return returnedOutcomeFailure("the returned failed outcome envelope is not an object");
  }

  // SAFETY: the non-null, non-array object check above narrows the value to an object with string keys.
  const envelope = raw as Record<string, unknown>;
  const kind = envelope["kind"];
  const code = envelope["code"];

  if (envelope["v"] !== 1 || typeof kind !== "string" || typeof code !== "string") {
    return returnedOutcomeFailure("the returned failed outcome envelope has no v=1, kind and code");
  }

  const rawMessage = envelope["message"];
  const message = typeof rawMessage === "string" ? rawMessage : undefined;
  const rawDataText = envelope["data_text"];

  if (rawDataText !== null && rawDataText !== undefined && typeof rawDataText !== "string") {
    return returnedOutcomeFailure("the returned outcome data_text is not text");
  }

  if (typeof rawDataText === "string") {
    const parsed = parseJsonText(rawDataText);

    if (!parsed.ok) {
      return schemaFailed({ kind: "BYTES_NOT_JSON", message: `the returned outcome data is not JSON: ${parsed.message}` });
    }
  }

  if (kind === "DECLARED_ERROR") {
    if (typeof rawDataText !== "string") {
      return declaredErrorDataFailure();
    }

    return schemaOk({
      kind: "DECLARED_ERROR",
      code,
      data: makeEncodedValue(UTF8_ENCODER.encode(rawDataText)),
    });
  }

  if (kind !== "FAILED_OUTCOME") {
    return returnedOutcomeFailure(`unknown returned failed outcome kind ${kind}`);
  }

  if (code === "FAILED_OUTCOME_RETURNED") {
    const rawCause = envelope["cause"];

    if (rawCause === null || typeof rawCause !== "object" || Array.isArray(rawCause)) {
      return returnedOutcomeFailure("the nested returned outcome cause is not an object");
    }

    const nested = decodeReturnedOutcomeEnvelope(rawCause, depth + 1);

    if (!nested.ok) {
      return nested;
    }

    return schemaOk({
      kind: "FAILED_OUTCOME_RETURNED",
      ...(message !== undefined ? { detail: message } : {}),
      cause: nested.value,
    });
  }

  if (!isAnyReasonCode(code)) {
    return returnedOutcomeFailure(`${code} is not a reason code of a returned outcome`);
  }

  return schemaOk({
    kind: "FAILED_OUTCOME",
    code,
    ...(message !== undefined ? { detail: message } : {}),
  });
}

function errorDataNotStoredText(code: string): string {
  return `the data of the error '${code}' is not stored: a version of the definition that declares no data wrote the error`;
}

/**
 * Revive a declared error, or a built-in failure, from its wire representation. A declared error is a flat object
 * (`kind` is its code). Any other code gives `NOT_COMPLETED` with a `BUILT_IN_FAILURE` of that code that ended at
 * `endedAt`.
 */
export function reviveDeclaredOrSystemError(
  code: string,
  message: string | undefined,
  rawData: unknown,
  declaredErrors: readonly AnyErrorDefinition[],
  endedAt: Instant | undefined,
  ledger?: OutcomeLedger,
  call: CallName = "STEP",
): SchemaResult<unknown> {
  if (code === "FAILED_OUTCOME_RETURNED") {
    if (endedAt === undefined) {
      throw new HorsiesDefect("reviveDeclaredOrSystemError", `core gave no ended_at for the failure ${code} (${message})`);
    }

    const cause = decodeReturnedOutcomeEnvelope(rawData);

    if (!cause.ok) {
      return cause;
    }

    const reason: FailedOutcomeReturned = {
      kind: "FAILED_OUTCOME_RETURNED",
      code: "FAILED_OUTCOME_RETURNED",
      retry: "NEVER",
      subject: endReasonSubject(call),
      ...(message !== undefined ? { detail: message } : {}),
      endedAt,
      cause: cause.value,
    };

    return schemaOk(notCompleted(reason, ledger));
  }

  for (const errDef of declaredErrors) {
    if (errDef.code === code) {
      const schema = (/* SAFETY: runtime check and wire contract guarantee this narrowed type. */ errDef as unknown as { readonly _dataSchema?: Schema<unknown> | undefined })._dataSchema;
      const subject = `${call} (declared error ${code})`;

      if (schema !== undefined) {
        // An error with data is always stored with an object. With none, the optional members of the data are not absent:
        // nobody knows them, so the error does not read as one with no member.
        if (rawData === undefined || rawData === null) {
          return schemaFailed({ kind: "ERROR_DATA_NOT_STORED", code, message: errorDataNotStoredText(code) });
        }

        const revived = fromWireJsonValue(schema, rawData);

        if (!revived.ok) {
          return revived;
        }

        if (revived.value !== null && typeof revived.value === "object" && !Array.isArray(revived.value)) {
          return schemaOk(makeDeclaredError(code, /* SAFETY: runtime check or wire JSON boundary guarantees an object/JSON value here. */ revived.value as Record<string, unknown>, ledger, subject));
        }
      }

      return schemaOk(makeDeclaredError(code, {}, ledger, subject));
    }
  }

  return reviveCoreEnd(
    { site: "reviveDeclaredOrSystemError", name: `the failure ${code} (${message})`, code, message, rawData, endedAt, call },
    ledger,
  );
}

/** An end whose code is no error that the definition of the reader declares. */
interface CoreEnd {
  /** The place and the name of the end in the defect of an end with no time. */
  readonly site: string;
  readonly name: string;
  readonly code: string;
  readonly message: string | undefined;
  readonly rawData: unknown;
  readonly endedAt: Instant | undefined;
  /** The call that read the end. */
  readonly call: CallName;
}

/** `NOT_COMPLETED` of an end that the core wrote, by the cause lists of the core (`stepEndCauseOf`): a cancel cause, a
 * deadline cause, an unmet end join (read from its stored detail `rawData`), or a system failure. The detail is the
 * message that the core stored with the end; an end that the core stored with no message reads the text of its kind. The
 * code of an app error that this definition does not declare does not read: another version of the definition wrote it. */
function reviveCoreEnd(end: CoreEnd, ledger: OutcomeLedger | undefined): SchemaResult<unknown> {
  const { code, message, rawData, call } = end;
  const cause = stepEndCauseOf(code);

  if (cause.kind === "ERROR_OF_AN_APP") {
    return schemaFailed({
      kind: "ERROR_CODE_NOT_DECLARED",
      code,
      message: `the stored error code '${code}' is not declared by the definition of this reader`,
    });
  }

  const endedAt = requireEndedAt(end.site, end.name, end.endedAt);

  switch (cause.kind) {
    case "CANCELLED":
      return schemaOk(notCompleted(endReason("CANCELLED", cause.cause, message ?? "the step was cancelled", endedAt, call), ledger));
    case "DEADLINE_PASSED":
      return schemaOk(notCompleted(endReason("DEADLINE_PASSED", cause.cause, message ?? "the deadline passed", endedAt, call), ledger));
    case "END_JOIN_NOT_MET": {
      // The core always stores the detail of an unmet end join (`EndJoinNotMetDetail`): data that does not hold it does
      // not fit, and the caller names the defect.
      const unmet = endJoinNotMetOfDetail(rawData, endedAt, call, message);

      return unmet === undefined
        ? doesNotFit("EndJoinNotMet", "the stored detail of an unmet end join")
        : schemaOk(notCompleted(unmet, ledger));
    }

    case "BUILT_IN_FAILURE":
      return schemaOk(notCompleted(endReason("BUILT_IN_FAILURE", cause.code, message, endedAt, call), ledger));
  }
}

/** Ended facts of a failed or cancelled step, as the core gives them (each can be absent). */
export interface EndedFacts {
  readonly endedAt: Instant | undefined;
  readonly cancelCause: CancelCause | undefined;
  readonly deadlineCause: DeadlineCause | undefined;
}

function requireEndedAt(site: string, what: string, endedAt: Instant | undefined): Instant {
  if (endedAt === undefined) {
    throw new HorsiesDefect(site, `core gave no ended_at for ${what}`);
  }

  return endedAt;
}

/**
 * Revive a cancelled step from its ended facts: a deadline cause makes it
 * `DEADLINE_PASSED`, a cancel cause makes it `CANCELLED`; both as `NOT_COMPLETED`. A cancelled step
 * with neither cause, or without `endedAt`, is a named defect.
 */
export function reviveCancelledStep(
  site: string,
  facts: EndedFacts,
  ledger?: OutcomeLedger,
  call: CallName = "STEP",
): NotCompleted<Cancelled | DeadlinePassed> {
  const endedAt = requireEndedAt(site, "a cancelled step", facts.endedAt);

  if (facts.deadlineCause !== undefined) {
    return notCompleted(endReason("DEADLINE_PASSED", facts.deadlineCause, "the deadline passed", endedAt, call), ledger);
  }

  if (facts.cancelCause !== undefined) {
    return notCompleted(endReason("CANCELLED", facts.cancelCause, "the step was cancelled", endedAt, call), ledger);
  }

  throw new HorsiesDefect(site, "core gave neither cancel_cause nor deadline_cause for a cancelled step");
}

/**
 * Revive a failed step from its error and ended facts. A declared error is
 * returned as declared. A cancel or deadline cause, in the ended facts or as the code, makes it `CANCELLED` or
 * `DEADLINE_PASSED`. A child graph whose end join did not hold (`END_JOIN_NOT_MET`) is `NOT_COMPLETED` with the
 * `EndJoinNotMet` reason, read from the detail that the core stores with it (the Python client reads the same
 * detail). A code of horsies is a `BUILT_IN_FAILURE`; it needs `endedAt`. Any other code does not read
 * (`ERROR_CODE_NOT_DECLARED`).
 */
export function reviveFailedStep(
  site: string,
  code: string,
  message: string | undefined,
  rawData: unknown,
  declaredErrors: readonly AnyErrorDefinition[],
  facts: EndedFacts,
  ledger?: OutcomeLedger,
  call: CallName = "STEP",
): SchemaResult<unknown> {
  if (code === "FAILED_OUTCOME_RETURNED" || declaredErrors.some((errDef) => errDef.code === code)) {
    return reviveDeclaredOrSystemError(code, message, rawData, declaredErrors, facts.endedAt, ledger, call);
  }

  if (facts.cancelCause !== undefined || facts.deadlineCause !== undefined) {
    return schemaOk(reviveCancelledStep(site, facts, ledger, call));
  }

  return reviveCoreEnd({ site, name: `a failed step (${code})`, code, message, rawData, endedAt: facts.endedAt, call }, ledger);
}

function requireInstant(raw: unknown, subject: string, field: string): Instant {
  const instant = typeof raw === "string" ? readInstant(raw) : null;

  if (instant === null) {
    throw new HorsiesDefect(
      subject,
      `core fact broken: the ${field} instant ${raw === undefined ? "is absent" : JSON.stringify(raw)} does not parse`,
    );
  }

  return instant;
}

function nodeEndedFacts(obj: Record<string, unknown>): EndedFacts {
  const rawEndedAt = obj["ended_at"] ?? obj["endedAt"];
  const rawCancel = obj["cancel_cause"];
  const rawDeadline = obj["deadline_cause"];

  return {
    endedAt: typeof rawEndedAt === "string" ? (readInstant(rawEndedAt) ?? undefined) : undefined,
    // SAFETY: the core writes catalog cause texts or null.
    cancelCause: typeof rawCancel === "string" ? (rawCancel as CancelCause) : undefined,
    // SAFETY: the core writes catalog cause texts or null.
    deadlineCause: typeof rawDeadline === "string" ? (rawDeadline as DeadlineCause) : undefined,
  };
}

/**
 * The unmet end join of a failed child graph, read from the error object that the core writes for a node outcome:
 * code `END_JOIN_NOT_MET`, and in `data` the members that did not complete (`not_completed_node_ids`) and how many
 * (`total_not_completed`, past the cap too). `undefined` for any other code, or an error object with no such data.
 */
function endJoinNotMetOfErrorObject(code: string, obj: Record<string, unknown>): EndJoinNotMet | undefined {
  const data = obj["data"];
  const facts = nodeEndedFacts(obj);

  if (code !== "END_JOIN_NOT_MET" || facts.endedAt === undefined) {
    return undefined;
  }

  return endJoinNotMetOfDetail(data, facts.endedAt, "WAIT");
}

/**
 * The unmet end join of a failed child graph from the detail that the core stores with it (`EndJoinNotMetDetail`):
 * the members that did not complete (`not_completed_node_ids`) and how many (`total_not_completed`, past the cap
 * too). `undefined` for a value that is not such a detail.
 */
function endJoinNotMetOfDetail(data: unknown, endedAt: Instant, call: CallName, message?: string): EndJoinNotMet | undefined {
  if (data === null || typeof data !== "object" || Array.isArray(data)) {
    return undefined;
  }

  // SAFETY: the checks above guarantee a plain object.
  const detail = data as Record<string, unknown>;
  const ids = detail["not_completed_node_ids"];
  const total = detail["total_not_completed"];

  if (!Array.isArray(ids) || typeof total !== "number") {
    return undefined;
  }

  return {
    kind: "END_JOIN_NOT_MET",
    code: "END_JOIN_NOT_MET",
    retry: "NEVER",
    subject: endReasonSubject(call),
    detail: message ?? "every node ended and the completion join did not hold",
    notCompleted: ids.map(String),
    total,
    endedAt,
  };
}

/** The message of a failed outcome: `undefined` when the core gave none; a non-text member is a defect. */
function errorMessageOf(obj: Record<string, unknown>): string | undefined {
  const raw = obj["error_message"] ?? obj["errorMessage"] ?? obj["message"];

  if (raw === undefined || raw === null) {
    return undefined;
  }

  if (typeof raw !== "string") {
    throw new HorsiesDefect("h.nodeOutcome", `core fact broken: the message of a failed outcome is not text (${String(raw)})`);
  }

  return raw;
}

function reviveNodeOutcome(
  raw: unknown,
  outputSchema: SchemaInternal<unknown>,
  errors: readonly AnyErrorDefinition[],
): SchemaResult<RevivedOutcome> {
  if (raw === null || typeof raw !== "object" || Array.isArray(raw)) {
    return doesNotFit("NodeOutcome", "object");
  }

  // SAFETY: runtime check or wire JSON boundary guarantees an object/JSON value here.
  const obj = raw as Record<string, unknown>;
  const rawKind = String(obj["kind"] ?? obj["status"] ?? "");
  const kind = rawKind.toUpperCase();

  if (kind === "OK" || kind === "COMPLETED") {
    // The value `null` is a value: only a missing member `value` gives the turn to `output`.
    const value = fromWireJsonValue(outputSchema, Object.hasOwn(obj, "value") ? obj["value"] : obj["output"]);

    return value.ok ? schemaOk(completed(value.value)) : value;
  }

  if (kind === "NODE_SKIPPED" || kind === "SKIPPED") {
    const skipped: NodeSkipped = {
      kind: "NODE_SKIPPED",
      code: "NODE_SKIPPED",
      retry: "NEVER",
      subject: endReasonSubject("WAIT"),
      detail: "the node never ran: its join can no longer hold",
      node: String(obj["node"] ?? obj["node_id"] ?? ""),
    };

    return schemaOk(notCompleted(skipped));
  }

  if (kind === "NOT_ENDED") {
    const node = obj["node_id"] ?? obj["node"];

    if (typeof node !== "string") {
      return memberMissing("NodeOutcome", "node_id");
    }

    return schemaOk(makeOutcome("NODE_NOT_ENDED", { node }, undefined, "h.nodeOutcome"));
  }

  if (kind === "CANCELLED") {
    // SAFETY: the cancelled or deadline outcome belongs to the node outcome union.
    return schemaOk(reviveCancelledStep("h.nodeOutcome", nodeEndedFacts(obj)));
  }

  if (kind === "DEADLINE_PASSED") {
    const rawCause = obj["cause"] ?? obj["deadline_cause"];
    const rawEndedAt = obj["ended_at"] ?? obj["endedAt"];

    if (typeof rawCause !== "string" || (rawEndedAt === undefined || rawEndedAt === null)) {
      throw new HorsiesDefect(
        "h.nodeOutcome",
        "core NodeOutcome JSON omits deadline_cause / ended_at on DEADLINE_PASSED",
      );
    }

    // SAFETY: runtime check and wire contract guarantee this narrowed type.
    return schemaOk(notCompleted(endReason("DEADLINE_PASSED", rawCause as DeadlineCause, "the deadline passed", requireInstant(rawEndedAt, "h.nodeOutcome", "ended_at"))));
  }

  if (kind === "END_JOIN_NOT_MET") {
    const rawEndedAt = obj["ended_at"] ?? obj["endedAt"];

    if (rawEndedAt === undefined || rawEndedAt === null) {
      throw new HorsiesDefect(
        "h.nodeOutcome",
        "core NodeOutcome JSON omits ended_at on END_JOIN_NOT_MET",
      );
    }

    const rawNotCompleted = obj["not_completed"] ?? obj["notCompleted"] ?? obj["failed_members"] ?? obj["failedMembers"];

    if (!Array.isArray(rawNotCompleted) || typeof obj["total"] !== "number") {
      throw new HorsiesDefect(
        "h.nodeOutcome",
        "core NodeOutcome JSON omits not_completed or total on END_JOIN_NOT_MET",
      );
    }

    const joinNotMet: EndJoinNotMet = {
      kind: "END_JOIN_NOT_MET",
      code: "END_JOIN_NOT_MET",
      retry: "NEVER",
      subject: endReasonSubject("WAIT"),
      detail: "every node ended and the completion join did not hold",
      notCompleted: rawNotCompleted.map(String),
      total: obj["total"],
      endedAt: requireInstant(rawEndedAt, "h.nodeOutcome", "ended_at"),
    };

    // SAFETY: an unmet end join is a reason of the outcome of a graph run.
    return schemaOk(notCompleted(joinNotMet));
  }

  if (kind === "RELEASED") {
    const childText = obj["child_run"];
    const releasedAt = obj["released_at"];

    if (typeof childText !== "string" || typeof releasedAt !== "string") {
      throw new HorsiesDefect(
        "h.nodeOutcome",
        "core NodeOutcome JSON omits child_run / released_at on RELEASED",
      );
    }

    const released: ChildStepReleased = {
      kind: "CHILD_STEP_RELEASED",
      code: "CHILD_STEP_RELEASED",
      retry: "NEVER",
      subject: endReasonSubject("WAIT"),
      detail: "the parent run ended and released the child run of the step",
      child: makeWorkflowRunIdFromWire(childText),
      releasedAt: requireInstant(releasedAt, "h.nodeOutcome", "released_at"),
    };

    // SAFETY: a released child step is a reason of the outcome of a child workflow node.
    return schemaOk(notCompleted(released));
  }

  if (kind === "ERR" || kind === "FAILED" || kind === "BUILT_IN_FAILURE" || kind === "DECLARED_ERROR") {
    const rawCode = obj["error_code"] ?? obj["errorCode"] ?? obj["code"];

    if (typeof rawCode !== "string") {
      throw new HorsiesDefect("h.nodeOutcome", "core NodeOutcome JSON omits error_code on a failed outcome");
    }

    const message = errorMessageOf(obj);
    const unmet = endJoinNotMetOfErrorObject(rawCode, obj);

    if (unmet !== undefined) {
      return schemaOk(notCompleted(unmet));
    }

    // SAFETY: declared/system error union matches the validated error payload.
    return reviveFailedStep(
      "h.nodeOutcome",
      rawCode,
      message,
      obj["error_data"] ?? obj["errorData"] ?? obj["data"],
      errors,
      nodeEndedFacts(obj),
    ) as SchemaResult<RevivedOutcome>;
  }

  // Already a declared error object `{ kind: "DECLINED", ... }`
  // SAFETY: declared/system error union matches the validated error payload.
  // SAFETY: a declared error or a built-in failure is an outcome that has a `kind`.
  return reviveDeclaredOrSystemError(rawKind, errorMessageOf(obj), obj, errors, nodeEndedFacts(obj).endedAt) as SchemaResult<RevivedOutcome>;
}

/** A revived outcome of a run, step or node: `COMPLETED`, a declared error, or `NOT_COMPLETED`, which has a reason. */
interface RevivedOutcome {
  readonly kind: string;
  readonly reason?: { readonly kind: RunEndReason["kind"] };
}

/** The end kind of a step, from its outcome: the input of a step end hook holds no end kind. Defect: a reason that no
 * step with this input has. A skipped node calls no hook, and a released child step has an input of its own. Pure. */
function endKindOfStep(end: RevivedOutcome): RunEndKind {
  if (end.kind === "COMPLETED") {
    return "COMPLETED";
  }

  if (end.kind !== "NOT_COMPLETED") {
    // A declared error: the kind is its code.
    return "FAILED";
  }

  const reason = end.reason?.kind;

  switch (reason) {
    case "CANCELLED":
      return "CANCELLED";
    case "DEADLINE_PASSED":
      return "DEADLINE_PASSED";
    case "BUILT_IN_FAILURE":
    case "FAILED_OUTCOME_RETURNED":
    case "END_JOIN_NOT_MET":
      return "FAILED";
    case "NODE_SKIPPED":
    case "CHILD_STEP_RELEASED":
    case undefined:
      throw new HorsiesDefect("StepEndHookInput", `the core gave the end hook of a step the reason ${String(reason)}, which no ended step has`);
  }
}

/** The version of the end hook input text that the core writes (`end_hook_input`). */
const END_HOOK_INPUT_TEXT_VERSION = 2;

function hookTextObject(raw: unknown, subject: "RUN_END" | "STEP_END"): SchemaResult<Record<string, unknown>> {
  if (raw === null || typeof raw !== "object" || Array.isArray(raw)) {
    return hookMalformed(`${subject} hook input: expected object`);
  }

  // SAFETY: runtime check or wire JSON boundary guarantees an object/JSON value here.
  const obj = raw as Record<string, unknown>;

  if (obj["end_hook_input"] !== END_HOOK_INPUT_TEXT_VERSION || obj["subject"] !== subject) {
    return hookMalformed(
      `${subject} hook input: expected end_hook_input ${END_HOOK_INPUT_TEXT_VERSION} with subject ${subject}`,
    );
  }

  return schemaOk(obj);
}

function hookMemberText(obj: Record<string, unknown>, member: string): SchemaResult<string> {
  const value = obj[member];

  if (typeof value !== "string") {
    return hookMalformed(`end hook input: member ${member} is not text`);
  }

  return schemaOk(value);
}

/**
 * The node-outcome form of the `outcome` and `end_cause` members of an end hook input: a stored value is
 * `COMPLETED`; a stored error is a failure with its code; no stored outcome is a cancel, a deadline or a failure by
 * command, named by `end_cause`.
 */
function hookOutcomeAsNodeOutcome(obj: Record<string, unknown>): SchemaResult<Record<string, unknown>> {
  const outcome = obj["outcome"];
  const cause = obj["end_cause"];

  if (outcome === null || typeof outcome !== "object" || Array.isArray(outcome)) {
    return hookMalformed("end hook input: member outcome is not an object");
  }

  if (cause === null || typeof cause !== "object" || Array.isArray(cause)) {
    return hookMalformed("end hook input: member end_cause is not an object");
  }

  // SAFETY: runtime checks above.
  const storedOutcome = outcome as Record<string, unknown>;
  // SAFETY: runtime checks above.
  const endCause = cause as Record<string, unknown>;
  const endedAt = obj["ended_at"];

  switch (storedOutcome["kind"]) {
    case "VALUE":
      return schemaOk({ kind: "COMPLETED", value: storedOutcome["value"] });
    case "ERROR":
      return schemaOk({
        kind: "FAILED",
        error_code: storedOutcome["code"],
        ...(typeof storedOutcome["message"] === "string" ? { error_message: storedOutcome["message"] } : {}),
        error_data: storedOutcome["data"],
        ended_at: endedAt,
        cancel_cause: endCause["kind"] === "CANCEL" ? endCause["code"] : undefined,
        deadline_cause: endCause["kind"] === "DEADLINE" ? endCause["code"] : undefined,
      });
    case "NONE":
      switch (endCause["kind"]) {
        case "CANCEL":
          return schemaOk({ kind: "CANCELLED", cancel_cause: endCause["code"], ended_at: endedAt });
        case "DEADLINE":
          return schemaOk({ kind: "CANCELLED", deadline_cause: endCause["code"], ended_at: endedAt });
        case "WORKFLOW_FAILURE":
          return schemaOk({
            kind: "FAILED",
            error_code: endCause["code"],
            ...(typeof endCause["reason"] === "string" ? { error_message: endCause["reason"] } : {}),
            ended_at: endedAt,
          });
        default:
          return hookMalformed(
            `end hook input: outcome NONE with end_cause ${String(endCause["kind"])} gives no ended outcome`,
          );
      }

    default:
      return hookMalformed(`end hook input: unknown outcome kind ${String(storedOutcome["kind"])}`);
  }
}

/** The node outcome that an end hook input holds, revived. */
function reviveHookOutcome(
  obj: Record<string, unknown>,
  outputSchema: SchemaInternal<unknown>,
  errors: readonly AnyErrorDefinition[],
): SchemaResult<RevivedOutcome> {
  const asNode = hookOutcomeAsNodeOutcome(obj);

  if (!asNode.ok) {
    return asNode;
  }

  return reviveNodeOutcome(asNode.value, outputSchema, errors);
}

function reviveRunEndHookInput(
  raw: unknown,
  inputSchema: SchemaInternal<unknown>,
  outputSchema: SchemaInternal<unknown>,
  errors: readonly AnyErrorDefinition[],
): SchemaResult<RunEndHookInput<unknown, unknown, unknown>> {
  const text = hookTextObject(raw, "RUN_END");

  if (!text.ok) {
    return text;
  }

  const obj = text.value;
  const workflowVersion = obj["workflow_version"];

  if (typeof workflowVersion !== "number") {
    return hookMalformed("end hook input: member workflow_version is not a number");
  }

  const runId = hookMemberText(obj, "run_id");
  const workflowName = hookMemberText(obj, "workflow_name");
  const form = obj["form"];

  if (form !== "DURABLE_FUNCTION" && form !== "GRAPH") {
    return hookMalformed("end hook input: member form is neither DURABLE_FUNCTION nor GRAPH");
  }

  if (!runId.ok) {
    return runId;
  }

  if (!workflowName.ok) {
    return workflowName;
  }

  const input = fromWireJsonValue(inputSchema, obj["input"]);

  if (!input.ok) {
    return input;
  }

  const outcome = reviveHookOutcome(obj, outputSchema, errors);

  if (!outcome.ok) {
    return outcome;
  }

  const rawEndKind = obj["end_kind"];

  if (typeof rawEndKind !== "string") {
    return hookMalformed("end hook input: member end_kind is not text");
  }

  const endKind = runEndKindOf(rawEndKind, "RunEndHookInput");

  return schemaOk({
    // SAFETY: the wire text names the form of the workflow run and a hook of either form takes the same input.
    run: makeWorkflowRunRef(
      makeWorkflowRunIdFromWire(runId.value),
      { name: workflowName.value, version: workflowVersion },
      true,
      form,
    ) as RunEndHookInput<unknown, unknown, unknown>["run"],
    input: input.value,
    end: /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ outcome.value as RunEndHookInput<unknown, unknown, unknown>["end"],
    endKind,
  });
}

function reviveStepEndHookInput(
  raw: unknown,
  inputSchema: SchemaInternal<unknown>,
  outputSchema: SchemaInternal<unknown>,
  errors: readonly AnyErrorDefinition[],
): SchemaResult<StepEndHookInput<unknown, unknown, unknown>> {
  const text = hookTextObject(raw, "STEP_END");

  if (!text.ok) {
    return text;
  }

  const obj = text.value;
  const step = obj["step_seq"];

  if (typeof step !== "number") {
    return hookMalformed("end hook input: member step_seq is not a number");
  }

  const runText = hookMemberText(obj, "run_id");

  if (!runText.ok) {
    return runText;
  }

  const run = makeWorkflowRunIdFromWire(runText.value);

  if (!("input" in obj)) {
    return hookMalformed("end hook input: no member input: the start of the step was refused, and no row could hold its input");
  }

  const input = fromWireJsonValue(inputSchema, obj["input"]);

  if (!input.ok) {
    return input;
  }

  if (obj["step_state"] === "RELEASED") {
    const work = obj["work"];

    const childId =
      work !== null && typeof work === "object" && !Array.isArray(work)
        ? String((/* SAFETY: runtime check above. */ work as Record<string, unknown>)["id"] ?? "")
        : "";

    return schemaOk({
      run,
      step,
      input: input.value,
      end: notCompleted({
        kind: "CHILD_STEP_RELEASED",
        code: "CHILD_STEP_RELEASED",
        retry: "NEVER",
        subject: endReasonSubject("STEP"),
        detail: "the parent run ended and released the child run of the step",
        child: makeWorkflowRunIdFromWire(childId),
        releasedAt: requireInstant(obj["ended_at"], "h.stepEndHookInput", "ended_at"),
      }),
      endKind: "CHILD_RELEASED",
    });
  }

  const outcome = reviveHookOutcome(obj, outputSchema, errors);

  if (!outcome.ok) {
    return outcome;
  }

  return schemaOk({
    run,
    step,
    input: input.value,
    end: /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ outcome.value as StepEndHookInput<unknown, unknown, unknown>["end"],
    endKind: endKindOfStep(outcome.value),
  });
}

function extractSignatureFromTarget(target: unknown): {
  readonly input: SchemaInternal<unknown>;
  readonly output: SchemaInternal<unknown>;
  readonly errors: readonly AnyErrorDefinition[];
} {
  // SAFETY: declared/system error union matches the validated error payload.
  const obj = target as {
    readonly input?: Schema<unknown>;
    readonly output?: Schema<unknown>;
    readonly errors?: readonly AnyErrorDefinition[];
    readonly _signature?: Signature<unknown, unknown, AnyErrorDefinition>;
  };

  if (obj._signature !== undefined) {
    return {
      input: asSchemaInternal(obj._signature.input),
      output: asSchemaInternal(obj._signature.output),
      errors: obj._signature.errors ?? [],
    };
  }

  if (obj.input !== undefined && obj.output !== undefined) {
    return {
      input: asSchemaInternal(obj.input),
      output: asSchemaInternal(obj.output),
      errors: obj.errors ?? [],
    };
  }

  throw new HorsiesDefect("h", "expected a Signature, TaskDefinition, DatabaseStepTaskDefinition, or WorkflowDefinition");
}

function nodeOutcomeSchema<I, O, E>(task: TaskDefinition<I, O, E>): Schema<NodeOutcome<O, E>>;
function nodeOutcomeSchema<I, O, E>(workflow: DurableFunctionDefinition<I, O, E>): Schema<NodeOutcome<O, E>>;
function nodeOutcomeSchema<I, O>(workflow: GraphDefinition<I, O>): Schema<NodeOutcome<O, never, GraphNodeEndReason>>;
function nodeOutcomeSchema<N extends string, P>(signal: SignalDefinition<N, P, never>): Schema<NodeOutcome<P, never>>;
function nodeOutcomeSchema(): Schema<NodeOutcome<null, never>>;
function nodeOutcomeSchema(target?: unknown): Schema<unknown> {
  const { output, errors } = nodeValueOf(target);

  return makeSchema({ tag: "nodeOutcome", outputSchema: output, errors });
}

/** The schema of the value of a node and its declared errors: of a sleep or a join (`undefined`), of a signal wait, or of
 * a task or a child workflow. */
function nodeValueOf(target: unknown): {
  readonly output: SchemaInternal<unknown>;
  readonly errors: readonly AnyErrorDefinition[];
} {
  if (target === undefined) {
    return { output: asSchemaInternal(h.none()), errors: [] };
  }

  // SAFETY: only a signal definition has `_payloadSchema`; the check below reads it.
  const payload = (target as { readonly _payloadSchema?: Schema<unknown> })._payloadSchema;

  return payload !== undefined ? { output: asSchemaInternal(payload), errors: [] } : extractSignatureFromTarget(target);
}

function runEndHookInputSchema<I, O, E>(workflow: DurableFunctionDefinition<I, O, E>): Schema<RunEndHookInput<I, O, E>>;
function runEndHookInputSchema<I, O>(workflow: GraphDefinition<I, O>): Schema<RunEndHookInput<I, O, never>>;
function runEndHookInputSchema<I, O, X extends AnyErrorDefinition = never>(
  signature: Signature<I, O, X>,
): Schema<RunEndHookInput<I, O, ErrorOf<X>>>;
function runEndHookInputSchema(target: unknown): Schema<unknown> {
  const sig = extractSignatureFromTarget(target);

  return makeSchema({
    tag: "runEndHookInput",
    inputSchema: sig.input,
    outputSchema: sig.output,
    errors: sig.errors,
  });
}

function stepEndHookInputSchema<I, O, E>(
  task: TaskDefinition<I, O, E> | DatabaseStepTaskDefinition<I, O, E>,
): Schema<StepEndHookInput<I, O, E>>;
function stepEndHookInputSchema<I, O, E>(
  workflow: DurableFunctionDefinition<I, O, E>,
): Schema<StepEndHookInput<I, O, E, ChildStepEndReason>>;
function stepEndHookInputSchema<I, O>(
  workflow: GraphDefinition<I, O>,
): Schema<StepEndHookInput<I, O, never, ChildStepEndReason | EndJoinNotMet>>;
function stepEndHookInputSchema<I, O, X extends AnyErrorDefinition = never>(
  signature: Signature<I, O, X>,
): Schema<StepEndHookInput<I, O, ErrorOf<X>>>;
function stepEndHookInputSchema(target: unknown): Schema<unknown> {
  const sig = extractSignatureFromTarget(target);

  return makeSchema({
    tag: "stepEndHookInput",
    inputSchema: sig.input,
    outputSchema: sig.output,
    errors: sig.errors,
  });
}

export const h: hApi = Object.freeze({
  string(): Schema<string> {
    return makeSchema<string>({ tag: "string" });
  },
  int(): Schema<number> {
    return makeSchema<number>({ tag: "int" });
  },
  float(): Schema<number> {
    return makeSchema<number>({ tag: "float" });
  },
  bool(): Schema<boolean> {
    return makeSchema<boolean>({ tag: "bool" });
  },
  int64(): Schema<bigint> {
    return makeSchema<bigint>({ tag: "int64" });
  },
  instant(): Schema<Instant> {
    return makeSchema<Instant>({ tag: "instant" });
  },
  plainDate(): Schema<PlainDate> {
    return makeSchema<PlainDate>({ tag: "plainDate" });
  },
  plainTime(): Schema<PlainTime> {
    return makeSchema<PlainTime>({ tag: "plainTime" });
  },
  plainDateTime(): Schema<PlainDateTime> {
    return makeSchema<PlainDateTime>({ tag: "plainDateTime" });
  },
  bytes(): Schema<Uint8Array> {
    return makeSchema<Uint8Array>({ tag: "bytes" });
  },
  uuid(): Schema<Uuid> {
    return makeSchema<Uuid>({ tag: "uuid" });
  },
  decimal(): Schema<Decimal> {
    return makeSchema<Decimal>({ tag: "decimal" });
  },
  json(): Schema<JsonValue> {
    return makeSchema<JsonValue>({ tag: "json" });
  },
  map<T>(value: Schema<T>): Schema<ReadonlyMap<string, T>> {
    return makeSchema<ReadonlyMap<string, T>>({ tag: "map", value: asSchemaInternal(value) });
  },
  intEnumOf<const V extends readonly [number, ...number[]]>(values: V): Schema<V[number]> {
    const refused = values.find((member) => !Number.isSafeInteger(member));

    if (refused !== undefined) {
      throw new HorsiesDefect("h.intEnumOf", `a member must be a safe integer, got ${String(refused)}`);
    }

    return makeSchema<V[number]>({ tag: "intEnum", values: [...values] });
  },
  none(): Schema<null> {
    return makeSchema<null>({ tag: "none" });
  },
  array<T>(item: Schema<T>): Schema<readonly T[]> {
    return makeSchema<readonly T[]>({ tag: "array", item: asSchemaInternal(item) });
  },
  optional<T>(value: Schema<T>): Schema<T | undefined> {
    return makeSchema<T | undefined>({ tag: "optional", inner: asSchemaInternal(value) });
  },
  enumOf<const V extends readonly [string, ...string[]]>(values: V): Schema<V[number]> {
    return makeSchema<V[number]>({ tag: "enum", values: [...values] });
  },
  object<S extends { readonly [field: string]: Schema<unknown> }>(
    fields: S,
  ): Schema<{ readonly [K in keyof S]: S[K] extends Schema<infer T> ? T : never }> {
    const internalFields: Record<string, SchemaInternal<unknown>> = {};
    const fieldEntries: ObjectFieldEntry[] = [];

    for (const [k, v] of Object.entries(fields)) {
      const schema = asSchemaInternal(v);
      const keyColonJson = `${JSON.stringify(k)}:`;

      internalFields[k] = schema;
      fieldEntries.push(
        Object.freeze({
          key: k,
          schema,
          keyColonJson,
          keyColonBytes: utf8Length(keyColonJson),
        }),
      );
    }

    return makeSchema({
      tag: "object",
      fields: Object.freeze(internalFields),
      fieldEntries: Object.freeze(fieldEntries),
    });
  },
  nodeOutcome: nodeOutcomeSchema,
  runEndHookInput: runEndHookInputSchema,
  stepEndHookInput: stepEndHookInputSchema,
});

// Keep ErrorDefinition imported cleanly for type checking.
export type _ErrorDefRef<C extends string, D> = ErrorDefinition<C, D>;
