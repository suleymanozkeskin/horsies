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
import {
  IntegralFloat,
  MAX_STORED_INTEGER_DIGITS,
  MAX_STORED_JSON_DEPTH,
  defineKeyOrder,
  defineMember,
  isEngineKey,
  keysInTextOrder,
  parseJsonText,
  scalarTextWithin,
  utf8Length,
  writeJsonTextInPieces,
} from "./json_text.ts";
import { MAX_VALUE_JSON_DEPTH, STORED_VALUE_MAXIMUM } from "../_catalog/defaults.ts";
import type { JsonParse, WireValue } from "./json_text.ts";
import { WalkWork, atOnce } from "./pieces.ts";
import type { Pieces } from "./pieces.ts";
import { isAnyReasonCode } from "./reason_codes.ts";
import { PerennialDefect } from "./results.ts";
import { RecordUnion, Recursion, isOptionalSchema, requireRecordMember } from "./schema_nodes.ts";
import {
  decodeInPiecesNative,
  decodeSchemaBytesNative,
  parseStoredJsonNative,
} from "./schema_plan.ts";
import type { EnvelopeKind } from "./schema_plan_compile.ts";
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
  ChildStepKeptRunning,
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
  SchemaValue,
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
      /** `fields` as the walk of an encode writes them, in their order. */
      readonly members: readonly ObjectMember[];
    }
  /** A union of records: each member is an object, or a recursive schema of one. */
  | { readonly tag: "union"; readonly union: RecordUnion }
  | { readonly tag: "recursive"; readonly recursion: Recursion }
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

/** A text of the declared type of `schema` for a subject: the schema kinds and their fields. Pure. */
export function schemaTypeText(schema: Schema<unknown>): string {
  return schemaKindText(asSchemaInternal(schema)._kind, 0, new Set());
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

/** `named`: the recursive schemas whose body the text already shows; such a schema is then written as its name. */
function schemaKindText(kind: SchemaKind, depth: number, named: Set<Recursion>): string {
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
      return `map<${schemaKindText(kind.value._kind, depth + 1, named)}>`;
    case "intEnum":
      return `intEnum(${kind.values.join("|")})`;
    case "enum":
      return `enum(${kind.values.join("|")})`;
    case "array":
      return `array<${schemaKindText(kind.item._kind, depth + 1, named)}>`;
    case "optional":
      return `${schemaKindText(kind.inner._kind, depth + 1, named)} | null`;
    case "union":
      return kind.union.members.map((member) => schemaKindText(member._kind, depth + 1, named)).join(" | ");
    case "recursive": {
      const { recursion } = kind;

      if (named.has(recursion)) {
        return recursion.name;
      }

      named.add(recursion);

      return `${recursion.name} = ${schemaKindText(recursion.body._kind, depth + 1, named)}`;
    }

    case "object":
      return `object {${Object.entries(kind.fields)
        .sort(([left], [right]) => left.localeCompare(right))
        .map(([name, field]) => `${name}: ${schemaKindText(field._kind, depth + 1, named)}`)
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
    throw new PerennialDefect("Schema", "expected a Schema constructed with h.*");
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
  /** A run or a step failed with a code that neither Perennial nor the definition of the reader declares: another version of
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

/** The place of an entry of a mapping, or of a member that the schema does not name: its position, counted from 0 in the order
 * in which the mapping gives its entries. Its key is a part of the value, and the text of a refusal is stored: it holds no
 * part of the value, because the value codec of the app does not cover it. */
function entryPlace(path: string, position: number): string {
  return `${path}[entry ${String(position)}]`;
}

/** What the member of an object is expected to be, when `fields` do not name it. */
function noMemberText(fields: Readonly<Record<string, unknown>>): string {
  return `no member: the schema names ${Object.keys(fields).join(", ") || "no members"}`;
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
type ContainerKind = Extract<SchemaKind, { readonly tag: "array" | "object" | "map" | "optional" | "union" | "recursive" | "json" }>;

function isContainer(kind: SchemaKind): kind is ContainerKind {
  return kind.tag === "array" || kind.tag === "object" || kind.tag === "map" || kind.tag === "optional" || kind.tag === "union" || kind.tag === "recursive" || kind.tag === "json";
}

/** A written value above the depth bound of the core, which counts each object, array and map of the whole stored value as
 * one level. The bound also ends the walk of a value with a cycle. */
const TOO_DEEP = `a value of at most ${String(MAX_VALUE_JSON_DEPTH)} JSON levels`;

/** The most levels of the data of a declared error: `ERROR_DATA_DEPTH_LIMIT` of the core (core/model/src/core/task/error.rs). The
 * stored error object is one of the `MAX_VALUE_JSON_DEPTH` levels, and the core stores no deeper data. */
const ERROR_DATA_DEPTH_LIMIT = MAX_VALUE_JSON_DEPTH - 1;

/** The levels that the stored error object puts around the data of a declared error. */
export const ERROR_DATA_LEVELS_AROUND: number =MAX_VALUE_JSON_DEPTH - ERROR_DATA_DEPTH_LIMIT;

/** What an object key of a user value must not be: the engine writes these keys. */
const NOT_AN_ENGINE_KEY = "object with no key that Perennial reserves (__h_, __perennial_, __builtin_task_code__)";

/** The first integer with more than `MAX_STORED_INTEGER_DIGITS` digits. */
function firstIntegerTooLong(): bigint {
  return 10n ** BigInt(MAX_STORED_INTEGER_DIGITS);
}

const FIRST_INTEGER_TOO_LONG: bigint = firstIntegerTooLong();

/** The range of `h.int64()`: a signed 64-bit integer (the PostgreSQL `bigint`; the `i64` of the core). */
export const INT64_MINIMUM: bigint = -(2n ** 63n);
export const INT64_MAXIMUM: bigint = 2n ** 63n - 1n;

/** The value of a stored JSON value: a whole-valued float literal (`7.0`) becomes the number, and an integer above the
 * safe range stays a `bigint`. Iterative: a deep value cannot overflow the stack. */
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

// ----------------------------------------------------------------------------------------------------------------
// The stored text of a value: one walk checks it and writes it
// ----------------------------------------------------------------------------------------------------------------
//
// The walk keeps the open containers in a list of its own, so it can pause between two members and a deep value cannot
// overflow the stack. It makes no copy of the value, and it builds a path only for a value that it refuses. A value
// with several faults is refused for the first one in the order of its text; a member of an object that its schema does
// not name is refused before the fields of the object.

/** Why the walk refuses a value, before the value has a path. `below`: the place under the value. */
class Unfit {
  readonly kind: "VALUE_DOES_NOT_FIT" | "VALUE_NOT_STORABLE";
  readonly expected: string;
  readonly below: string;

  constructor(kind: Unfit["kind"], expected: string, below: string) {
    this.kind = kind;
    this.expected = expected;
    this.below = below;
  }
}

function unfit(expected: string, below = ""): Unfit {
  return new Unfit("VALUE_DOES_NOT_FIT", expected, below);
}

function unstorable(expected: string, below = ""): Unfit {
  return new Unfit("VALUE_NOT_STORABLE", expected, below);
}

/** What ends a walk before its value: a refusal of the current member, or a failure that is complete. `undefined`: the
 * walk goes on. */
type Stop = Unfit | SchemaResult<never> | undefined;

/** What `h.object` computes one time for a field, for the walk that writes it. */
export interface ObjectMember {
  readonly name: string;
  readonly schema: SchemaInternal<unknown>;
  /** The name of the member in the text, with its colon. */
  readonly label: string;
  /** Whether only the engine writes this name as a key. */
  readonly reserved: boolean;
}

/** An object that Perennial puts around a value of the program: the outcome of a node. */
interface Envelope {
  /** Whether the object counts to the limit of the text, and its member name in the container around it. */
  readonly counted: boolean;
  readonly name: string | undefined;
  /** The path from the object to the value, and the text after the value. */
  readonly under: string;
  readonly after: string;
}

/** Where the walk writes a value. */
interface Holder {
  /** The objects, arrays and maps around the value. */
  readonly depth: number;
  /** Whether the value counts to the limit of the text when it is written whole. The members of an envelope do not; a
   * member of a `h.json()` value is counted before it is written. */
  readonly counted: boolean;
  readonly envelope: Envelope | undefined;
}

/** A container that the walk is in. It holds its members. */
class OpenContainer implements Holder {
  readonly depth: number;
  readonly counted: boolean;
  readonly envelope: undefined = undefined;
  /** The position of the current member, from 0. */
  at = -1;
  /** The path from the current member of the container around this one to this one. */
  readonly under: string;
  readonly closing: string;
  readonly closeCounted: boolean;
  readonly closeName: string | undefined;

  constructor(holder: Holder, name: string | undefined, closing: "]" | "}", countsMembers: boolean) {
    const { envelope } = holder;

    this.depth = holder.depth + 1;
    this.counted = countsMembers;
    this.under = envelope?.under ?? "";
    this.closing = envelope === undefined ? closing : closing + envelope.after;
    this.closeCounted = envelope?.counted ?? holder.counted;
    this.closeName = envelope === undefined ? name : envelope.name;
  }
}

class OpenArray extends OpenContainer {
  readonly kind = "ARRAY";
  readonly items: readonly unknown[];
  readonly item: SchemaInternal<unknown>;

  constructor(holder: Holder, name: string | undefined, items: readonly unknown[], item: SchemaInternal<unknown>) {
    super(holder, name, "]", holder.counted);
    this.items = items;
    this.item = item;
  }
}

class OpenObject extends OpenContainer {
  readonly kind = "OBJECT";
  readonly record: Record<string, unknown>;
  readonly members: readonly ObjectMember[];

  constructor(holder: Holder, name: string | undefined, record: Record<string, unknown>, members: readonly ObjectMember[]) {
    super(holder, name, "}", holder.counted);
    this.record = record;
    this.members = members;
  }
}

class OpenMap extends OpenContainer {
  readonly kind = "MAP";
  readonly entries: Iterator<[unknown, unknown]>;
  readonly value: SchemaInternal<unknown>;

  constructor(holder: Holder, name: string | undefined, map: Map<unknown, unknown>, value: SchemaInternal<unknown>) {
    super(holder, name, "}", holder.counted);
    this.entries = map[Symbol.iterator]();
    this.value = value;
  }
}

/** A container of a `h.json()` value. `tallies`: its members count to the limit of the text, each before it is written. */
class OpenJsonArray extends OpenContainer {
  readonly kind = "JSON_ARRAY";
  readonly items: readonly unknown[];
  readonly tallies: boolean;

  constructor(holder: Holder, name: string | undefined, items: readonly unknown[], tallies: boolean) {
    super(holder, name, "]", false);
    this.items = items;
    this.tallies = tallies;
  }
}

class OpenJsonObject extends OpenContainer {
  readonly kind = "JSON_OBJECT";
  readonly record: Record<string, unknown>;
  readonly keys: readonly string[];
  readonly tallies: boolean;

  constructor(holder: Holder, name: string | undefined, record: Record<string, unknown>, tallies: boolean) {
    super(holder, name, "}", false);
    this.record = record;
    this.keys = keysInTextOrder(record);
    this.tallies = tallies;
  }
}

type Open = OpenArray | OpenObject | OpenMap | OpenJsonArray | OpenJsonObject;

/** One walk: the text that it has, and the containers that it is in. */
interface TextWalk {
  readonly work: WalkWork;
  /** The most UTF-8 bytes of the text. */
  readonly maximumBytes: number;
  readonly rootPath: string;
  readonly open: Open[];
  /** The values of the open `h.json()` containers: a value in it again is a cycle. */
  readonly ancestors: Set<object>;
  text: string;
  /** The text is above `maximumBytes`: the walk checks the rest of the value and keeps no text. */
  tooLarge: boolean;
}

/** The text is above the maximum: the walk keeps none of it. */
function dropText(walk: TextWalk): void {
  walk.tooLarge = true;
  walk.text = "";
}

/** Adds `piece` to the text. A UTF-16 unit is at least one byte, so the text of the walk never grows past the maximum. */
function emit(walk: TextWalk, piece: string): void {
  if (walk.tooLarge) {
    return;
  }

  if (walk.text.length + piece.length > walk.maximumBytes) {
    dropText(walk);

    return;
  }

  walk.text += piece;
}

/** Adds the text of a scalar or of a key. */
function emitScalar(walk: TextWalk, scalar: WireScalar): void {
  if (walk.tooLarge) {
    return;
  }

  const text = scalarTextWithin(scalar, walk.maximumBytes);

  if (text === undefined) {
    dropText(walk);

    return;
  }

  emit(walk, text);
}

/** Ends a value that is written in one step: the text of its envelope, and its count. */
function endValue(walk: TextWalk, part: WireScalar, name: string | undefined, holder: Holder): Stop {
  const { envelope } = holder;

  if (envelope === undefined) {
    return holder.counted ? countedPart(walk.work, part, name) : undefined;
  }

  emit(walk, envelope.after);

  return envelope.counted ? countedPart(walk.work, null, envelope.name) : undefined;
}

function writeScalar(walk: TextWalk, scalar: WireScalar, name: string | undefined, holder: Holder): Stop {
  emitScalar(walk, scalar);

  return endValue(walk, scalar, name, holder);
}

/** Writes an object that Perennial built from a value of the program, in one step. */
function writeOwnObject(walk: TextWalk, own: Readonly<Record<string, unknown>>, name: string | undefined, holder: Holder): Stop {
  if (!walk.tooLarge) {
    // SAFETY: each member is a text, a number, `null` or an object of them, which the writer takes.
    const text = atOnce(writeJsonTextInPieces(own as WireValue, walk.maximumBytes, new WalkWork(undefined)));

    if (text === undefined) {
      dropText(walk);
    } else {
      emit(walk, text);
    }
  }

  return endValue(walk, null, name, holder);
}

/** `unfitting` of a value that `holder` holds: its path goes through the envelope. */
function within(holder: Holder, unfitting: Unfit): Unfit {
  const under = holder.envelope?.under;

  return under === undefined ? unfitting : new Unfit(unfitting.kind, unfitting.expected, under + unfitting.below);
}

function openContainer(walk: TextWalk, container: Open, opening: "[" | "{"): undefined {
  walk.open.push(container);
  emit(walk, opening);
}

/** Shows an object of the value to the check of the walk (`WalkWork.onObject`) before the walk reads it. Effects: those
 * of the check. */
function showObject(walk: TextWalk, value: unknown): void {
  if (walk.work.onObject !== undefined && value !== null && typeof value === "object") {
    walk.work.onObject(value);
  }
}

/** Writes `value` under `schema`, or opens its container. `name`: its member name in the container that holds it. */
function beginValue(walk: TextWalk, schema: SchemaInternal<unknown>, value: unknown, name: string | undefined, holder: Holder): Stop {
  showObject(walk, value);

  let kind = schema._kind;

  // `Recursion.complete` refuses a schema that reaches itself with no container between, so the loop ends.
  for (;;) {
    switch (kind.tag) {
      case "recursive":
        kind = kind.recursion.body._kind;
        continue;
      case "optional":
        if (value === undefined) {
          return writeScalar(walk, null, name, holder);
        }

        kind = kind.inner._kind;
        continue;
      case "union": {
        const record = objectOf(value);

        if (record === undefined) {
          return within(holder, unfit("object"));
        }

        const choice = kind.union.choose(record);

        if (choice.kind !== "ONE") {
          return within(holder, unfit(oneMemberText(choice.kind)));
        }

        kind = choice.member._kind;
        continue;
      }

      case "array":
        return beginArray(walk, kind.item, value, name, holder);
      case "object":
        return beginObject(walk, kind, value, name, holder);
      case "map":
        return beginMap(walk, kind.value, value, name, holder);
      case "json":
        return beginJson(walk, value, name, holder);
      case "nodeOutcome":
        return beginOutcome(walk, kind.outputSchema, kind.errors, value, name, holder);
      case "bool":
      case "bytes":
      case "decimal":
      case "enum":
      case "float":
      case "instant":
      case "int":
      case "int64":
      case "intEnum":
      case "none":
      case "plainDate":
      case "plainDateTime":
      case "plainTime":
      case "runEndHookInput":
      case "stepEndHookInput":
      case "string":
      case "uuid": {
        const scalar = scalarToWire(kind, value);

        return scalar instanceof Unfit ? within(holder, scalar) : writeScalar(walk, scalar, name, holder);
      }
    }
  }
}

function beginArray(walk: TextWalk, item: SchemaInternal<unknown>, value: unknown, name: string | undefined, holder: Holder): Stop {
  if (!Array.isArray(value)) {
    return within(holder, unfit("array"));
  }

  return holder.depth >= MAX_VALUE_JSON_DEPTH
    ? within(holder, unstorable(TOO_DEEP))
    : openContainer(walk, new OpenArray(holder, name, value, item), "[");
}

function beginObject(
  walk: TextWalk,
  kind: Extract<SchemaKind, { readonly tag: "object" }>,
  value: unknown,
  name: string | undefined,
  holder: Holder,
): Stop {
  const record = objectOf(value);

  if (record === undefined) {
    return within(holder, unfit("object"));
  }

  if (holder.depth >= MAX_VALUE_JSON_DEPTH) {
    return within(holder, unstorable(TOO_DEEP));
  }

  // A member that the schema does not name has no place in the stored text: it is refused before the fields are read.
  // Only the value of such a member is read here; a named field is read once, when it is written.
  const keys = keysInTextOrder(record);

  for (let position = 0; position < keys.length; position += 1) {
    // SAFETY: `position` is below the number of keys.
    const key = keys[position] as string;

    if (!Object.hasOwn(kind.fields, key) && record[key] !== undefined) {
      return within(holder, unfit(noMemberText(kind.fields), entryPlace("", position)));
    }
  }

  return openContainer(walk, new OpenObject(holder, name, record, kind.members), "{");
}

function beginMap(walk: TextWalk, valueSchema: SchemaInternal<unknown>, value: unknown, name: string | undefined, holder: Holder): Stop {
  if (!(value instanceof Map)) {
    return within(holder, unfit("Map"));
  }

  // SAFETY: `instanceof Map` gives a Map; the key of each entry is checked as a string when it is read.
  const map = value as Map<unknown, unknown>;

  return holder.depth >= MAX_VALUE_JSON_DEPTH
    ? within(holder, unstorable(TOO_DEEP))
    : openContainer(walk, new OpenMap(holder, name, map, valueSchema), "{");
}

/** Writes a value of `h.json()`: finite numbers, integers of at most `MAX_STORED_INTEGER_DIGITS` digits, texts that UTF-8
 * can encode, booleans, `null`, arrays and plain objects, with no reserved key and no cycle. */
function beginJson(walk: TextWalk, value: unknown, name: string | undefined, holder: Holder): Stop {
  switch (typeof value) {
    case "boolean":
      return writeScalar(walk, value, name, holder);
    case "bigint":
      return value >= FIRST_INTEGER_TOO_LONG || value <= -FIRST_INTEGER_TOO_LONG
        ? within(holder, unstorable(`integer of at most ${String(MAX_STORED_INTEGER_DIGITS)} digits`))
        : writeScalar(walk, value, name, holder);
    case "string":
      return hasLoneSurrogate(value) ? within(holder, unstorable(WIRE_TEXT)) : writeScalar(walk, value, name, holder);
    case "number":
      return Number.isFinite(value) ? writeScalar(walk, value, name, holder) : within(holder, unstorable("finite number"));
    case "object":
      return value === null ? writeScalar(walk, value, name, holder) : beginJsonContainer(walk, value, name, holder);
    case "undefined":
    case "symbol":
    case "function":
      return within(holder, unfit("JSON value"));
  }
}

function beginJsonContainer(walk: TextWalk, value: object, name: string | undefined, holder: Holder): Stop {
  if (walk.ancestors.has(value)) {
    return within(holder, unfit("JSON value without a cycle"));
  }

  const isArray = Array.isArray(value);
  const prototype: unknown = isArray ? null : Object.getPrototypeOf(value);

  if (prototype !== Object.prototype && prototype !== null) {
    return within(holder, unfit("plain object"));
  }

  if (holder.depth >= MAX_VALUE_JSON_DEPTH) {
    return within(holder, unstorable(TOO_DEEP));
  }

  walk.ancestors.add(value);

  // The members of a `h.json()` value inside another one count as that one does.
  const tallies = holder instanceof OpenJsonArray || holder instanceof OpenJsonObject ? holder.tallies : holder.counted;

  // SAFETY: the checks above leave an array or a plain object.
  return isArray
    ? openContainer(walk, new OpenJsonArray(holder, name, value as readonly unknown[], tallies), "[")
    : openContainer(walk, new OpenJsonObject(holder, name, value as Record<string, unknown>, tallies), "{");
}

/** Ends `container`, the last open one. */
function closeContainer(walk: TextWalk, container: Open): Stop {
  walk.open.pop();

  if (container.kind === "JSON_ARRAY") {
    walk.ancestors.delete(container.items);
  } else if (container.kind === "JSON_OBJECT") {
    walk.ancestors.delete(container.record);
  }

  emit(walk, container.closing);

  return container.closeCounted ? countedPart(walk.work, null, container.closeName) : undefined;
}

/** A refusal of the last open container itself: its path ends at it, not at a member of it. */
function refuseContainer(walk: TextWalk, unfitting: Unfit): SchemaResult<never> {
  return refusalAt(containerPath(walk, walk.open.length - 1), unfitting);
}

/** Writes the next member of the last open container, or ends the container. */
function writeNext(walk: TextWalk, container: Open): Stop {
  switch (container.kind) {
    case "ARRAY":
      return writeNextItem(walk, container);
    case "OBJECT":
      return writeNextField(walk, container);
    case "MAP":
      return writeNextEntry(walk, container);
    case "JSON_ARRAY":
      return writeNextJsonItem(walk, container);
    case "JSON_OBJECT":
      return writeNextJsonMember(walk, container);
  }
}

/** Moves to the next member, and writes the comma before it. */
function nextMember(walk: TextWalk, container: Open): void {
  container.at += 1;

  if (container.at > 0) {
    emit(walk, ",");
  }
}

function writeNextItem(walk: TextWalk, container: OpenArray): Stop {
  if (container.at + 1 >= container.items.length) {
    return closeContainer(walk, container);
  }

  nextMember(walk, container);

  return beginValue(walk, container.item, container.items[container.at], undefined, container);
}

function writeNextField(walk: TextWalk, container: OpenObject): Stop {
  const member = container.members[container.at + 1];

  if (member === undefined) {
    return closeContainer(walk, container);
  }

  if (member.reserved) {
    return refuseContainer(walk, unstorable(NOT_AN_ENGINE_KEY));
  }

  nextMember(walk, container);
  emit(walk, member.label);

  // A field of `h.optional` with no value is written `null`, as Python writes `None`.
  return beginValue(walk, member.schema, memberOf(container.record, member.name), member.name, container);
}

/** A map is written in the order in which it gives its entries. */
function writeNextEntry(walk: TextWalk, container: OpenMap): Stop {
  const entry = container.entries.next();

  if (entry.done === true) {
    return closeContainer(walk, container);
  }

  const [key, member] = entry.value;

  if (typeof key !== "string") {
    return refuseContainer(walk, unfit("Map with string keys"));
  }

  if (hasLoneSurrogate(key)) {
    return refuseContainer(walk, unstorable(`Map whose keys are ${WIRE_TEXT}`));
  }

  if (isEngineKey(key)) {
    return refuseContainer(walk, unstorable(NOT_AN_ENGINE_KEY));
  }

  nextMember(walk, container);
  emitScalar(walk, key);
  emit(walk, ":");

  return beginValue(walk, container.value, member, key, container);
}

function writeNextJsonItem(walk: TextWalk, container: OpenJsonArray): Stop {
  if (container.at + 1 >= container.items.length) {
    return closeContainer(walk, container);
  }

  nextMember(walk, container);
  const item = container.items[container.at];
  const above = container.tallies ? countedPart(walk.work, item, undefined) : undefined;

  if (above !== undefined) {
    return above;
  }

  showObject(walk, item);

  return beginJson(walk, item, undefined, container);
}

function writeNextJsonMember(walk: TextWalk, container: OpenJsonObject): Stop {
  const key = container.keys[container.at + 1];

  if (key === undefined) {
    return closeContainer(walk, container);
  }

  nextMember(walk, container);
  const member = container.record[key];
  const above = container.tallies ? countedPart(walk.work, member, key) : undefined;

  if (above !== undefined) {
    return above;
  }

  if (hasLoneSurrogate(key)) {
    return refuseContainer(walk, unstorable(`object whose keys are ${WIRE_TEXT}`));
  }

  if (isEngineKey(key)) {
    return refuseContainer(walk, unstorable(NOT_AN_ENGINE_KEY));
  }

  emitScalar(walk, key);
  emit(walk, ":");
  showObject(walk, member);

  return beginJson(walk, member, key, container);
}

/** The path from a container to its current member. */
function memberSegment(container: Open): string {
  switch (container.kind) {
    case "ARRAY":
    case "JSON_ARRAY":
      return `[${String(container.at)}]`;
    case "OBJECT":
      // SAFETY: the current member of an open object is one of its fields.
      return `.${(container.members[container.at] as ObjectMember).name}`;
    case "MAP":
    case "JSON_OBJECT":
      return entryPlace("", container.at);
  }
}

/** The path of the open container at `index`; past the last one, the path of the current member of the last one. */
function containerPath(walk: TextWalk, index: number): string {
  let path = walk.rootPath;

  for (let at = 0; at < index; at += 1) {
    // SAFETY: `index` is at most the number of open containers.
    const container = walk.open[at] as Open;
    path += container.under + memberSegment(container);
  }

  return path + (walk.open[index]?.under ?? "");
}

function refusalAt(path: string, unfitting: Unfit): SchemaResult<never> {
  const place = path + unfitting.below;

  return unfitting.kind === "VALUE_DOES_NOT_FIT" ? doesNotFit(place, unfitting.expected) : notStorable(place, unfitting.expected);
}

/**
 * The stored JSON text of `value` under `schema`, or why it does not fit, in pieces. With a limit in `work` the walk
 * stops as soon as the text is above it, and reads no more of the value. `maximumBytes`: the most UTF-8 bytes of a text
 * that is given. `depth`: the objects and arrays that the stored form puts around the value. It does not change `value`.
 */
export function* schemaTextInPieces(
  schema: Schema<unknown>,
  value: unknown,
  work: WalkWork,
  maximumBytes: number,
  rootPath = "$",
  depth = 0,
): Pieces<SchemaResult<string>> {
  const walk: TextWalk = { work, maximumBytes, rootPath, open: [], ancestors: new Set(), text: "", tooLarge: false };
  let stop = beginValue(walk, asSchemaInternal(schema), value, undefined, { depth, counted: true, envelope: undefined });

  for (let container = walk.open.at(-1); stop === undefined && container !== undefined; container = walk.open.at(-1)) {
    if (work.pausesAfterPart()) {
      yield;
      work.goesOn();
    }

    stop = writeNext(walk, container);
  }

  if (stop !== undefined) {
    return stop instanceof Unfit ? refusalAt(containerPath(walk, walk.open.length), stop) : stop;
  }

  // A unit is at most three bytes, so most texts need no count of their bytes.
  return walk.tooLarge || (walk.text.length * 3 > maximumBytes && utf8Length(walk.text) > maximumBytes)
    ? schemaFailed({ kind: "VALUE_TOO_LARGE", message: `the encoded value is over ${maximumBytes} bytes, the largest stored value` })
    : schemaOk(walk.text);
}

/** The member `key` of a user object, or `undefined`. What each object inherits from `Object.prototype` (`constructor`,
 * `toString`, `valueOf`) is no member of the value; a getter of the class of the object is one. */
export function memberOf(record: Record<string, unknown>, key: string): unknown {
  return Object.hasOwn(record, key) || !(key in Object.prototype) ? record[key] : undefined;
}

/** The text of what an object that is not exactly one member of a union is expected to be. */
function oneMemberText(choice: "NONE" | "SEVERAL"): string {
  return choice === "NONE" ? "one of the union members" : "exactly one of the union members";
}

/** The kinds of a schema whose value holds no value of another schema: the read of one is one step. */
type ScalarKind = Exclude<SchemaKind, ContainerKind>;

/** The kinds of a schema whose stored value is one JSON scalar. */
type PlainKind = Exclude<ScalarKind, { readonly tag: "nodeOutcome" }>;

type WireScalar = null | boolean | number | bigint | string;

/** The stored scalar of `value` under `kind`, or why the value does not fit. Pure. */
function scalarToWire(kind: PlainKind, value: unknown): WireScalar | Unfit {
  switch (kind.tag) {
    case "string":
      if (typeof value !== "string") {
        return unfit("string");
      }

      return hasLoneSurrogate(value) ? unstorable(WIRE_TEXT) : value;
    case "int":
      // An integer has no -0: adding 0 turns -0 into 0.
      return typeof value === "number" && Number.isSafeInteger(value) ? value + 0 : unfit("safe integer");
    case "float":
      if (typeof value !== "number") {
        return unfit("finite number");
      }

      return Number.isFinite(value) ? value : unstorable("finite number");
    case "bool":
      return typeof value === "boolean" ? value : unfit("boolean");
    case "int64":
      return typeof value === "bigint" && value >= INT64_MINIMUM && value <= INT64_MAXIMUM ? value : unfit("64-bit integer (bigint)");
    case "instant":
      return isInstant(value) ? instantText(value) : unfit("Instant");
    case "plainDate":
      return isPlainDate(value) ? plainDateText(value) : unfit("plain date");
    case "plainTime":
      return isPlainTime(value) ? plainTimeText(value) : unfit("plain time");
    case "plainDateTime":
      return isPlainDateTime(value) ? plainDateTimeText(value) : unfit("plain date-time");
    case "bytes":
      return value instanceof Uint8Array ? base64Text(value) : unfit("Uint8Array");
    case "uuid":
      return (typeof value === "string" ? readUuid(value) : null) ?? unfit("uuid text");
    case "decimal":
      return typeof value === "string" && isDecimalText(value) ? value : unfit("decimal text");
    case "intEnum":
      return typeof value === "number" && kind.values.includes(value) ? value + 0 : unfit(`one of ${kind.values.join(", ")}`);
    case "none":
      return value === null ? null : unfit("null");
    case "enum":
      return typeof value === "string" && kind.values.includes(value) ? value : unfit(`one of ${kind.values.join(", ")}`);
    case "runEndHookInput":
    case "stepEndHookInput":
      return unfit("no value from a caller: Perennial writes the input of an end hook");
  }
}

// ----------------------------------------------------------------------------------------------------------------
// The outcome of a node as an input that a caller gives
// ----------------------------------------------------------------------------------------------------------------

/** The object `value`, or `undefined` for any other value. */
function objectOf(value: unknown): Record<string, unknown> | undefined {
  // SAFETY: the checks leave a non-null object that is no array; each member is checked before its use.
  return value !== null && typeof value === "object" && !Array.isArray(value) ? (value as Record<string, unknown>) : undefined;
}

function isWorkflowRunId(value: unknown): value is WorkflowRunId {
  return objectOf(value)?.["kind"] === "WORKFLOW_RUN_ID";
}

/** Writes a value of the program inside an object of perennial: `head`, the value under `schema`, then `}`. */
function beginEnveloped(
  walk: TextWalk,
  head: string,
  under: string,
  schema: SchemaInternal<unknown>,
  value: unknown,
  name: string | undefined,
  holder: Holder,
): Stop {
  const around = holder.envelope;

  const envelope: Envelope = {
    counted: around?.counted ?? holder.counted,
    name: around === undefined ? name : around.name,
    under: (around?.under ?? "") + under,
    after: `}${around?.after ?? ""}`,
  };

  emit(walk, head);

  // The object is one level around the value.
  return beginValue(walk, schema, value, undefined, { depth: holder.depth + 1, counted: false, envelope });
}

/** The outcome of a node in the form that the core writes (`write_plain_outcome_json`,
 * core/store/src/workflow_engine/args_merge.rs) and `reviveNodeOutcome` reads: a body can pass the outcome of a step on. */
function beginOutcome(
  walk: TextWalk,
  outputSchema: SchemaInternal<unknown>,
  errors: readonly AnyErrorDefinition[],
  value: unknown,
  name: string | undefined,
  holder: Holder,
): Stop {
  const outcome = objectOf(value);

  // The stored outcome is one object, so its members are one level below it.
  if (outcome !== undefined && holder.depth >= MAX_VALUE_JSON_DEPTH) {
    return within(holder, unstorable(TOO_DEEP));
  }

  switch (outcome?.["kind"]) {
    case "COMPLETED":
      return beginEnveloped(walk, `{"kind":"ok","value":`, ".value", outputSchema, outcome["value"], name, holder);
    case "NODE_NOT_ENDED":
      return writeOwnObject(walk, { kind: "not_ended", node_id: outcome["node"] }, name, holder);
    case "NOT_COMPLETED": {
      const reason = endReasonToWire(objectOf(outcome["reason"]), holder.depth);

      return reason instanceof Unfit
        ? within(holder, new Unfit(reason.kind, reason.expected, `.reason${reason.below}`))
        : writeOwnObject(walk, reason, name, holder);
    }

    default:
      return beginDeclaredError(walk, errors, outcome, name, holder);
  }
}

/** A declared error of the node: its code, and its data by the schema of the definition. */
function beginDeclaredError(
  walk: TextWalk,
  errors: readonly AnyErrorDefinition[],
  outcome: Readonly<Record<string, unknown>> | undefined,
  name: string | undefined,
  holder: Holder,
): Stop {
  // SAFETY: `defineError` builds each error definition with the schema of its data, when it has data.
  const definition = errors.find((error) => error.code === outcome?.["kind"]) as
    | (AnyErrorDefinition & { readonly _dataSchema?: Schema<unknown> | undefined })
    | undefined;

  if (outcome === undefined || definition === undefined) {
    return within(holder, unfit("an outcome of the node: COMPLETED, NOT_COMPLETED, NODE_NOT_ENDED or an error that its definition declares"));
  }

  const { kind: code, ...fields } = outcome;

  if (definition._dataSchema === undefined) {
    return writeOwnObject(walk, { kind: "err", code, message: null, data: null }, name, holder);
  }

  const head = `{"kind":"err","code":${JSON.stringify(code)},"message":null,"data":`;

  return beginEnveloped(walk, head, "", asSchemaInternal(definition._dataSchema), fields, name, holder);
}

/** The stored object of the reason of a node that ended with no output and no declared error. */
function endReasonToWire(reason: Readonly<Record<string, unknown>> | undefined, depth: number): Readonly<Record<string, unknown>> | Unfit {
  const code = reason?.["code"];
  const message = reason?.["detail"] ?? null;
  const time = reason?.["endedAt"] ?? reason?.["parentEndedAt"];
  const endedAt = isInstant(time) ? instantText(time) : undefined;

  if (reason?.["kind"] === "NODE_SKIPPED") {
    return { kind: "skipped", code, node_id: reason["node"] };
  }

  if (reason === undefined || endedAt === undefined) {
    return unfit("the reason of a node that did not complete, with its end time");
  }

  switch (reason["kind"]) {
    case "CANCELLED":
      return { kind: "cancelled", ended_at: endedAt, cancel_cause: code };
    case "DEADLINE_PASSED":
      return { kind: "cancelled", ended_at: endedAt, deadline_cause: code };
    case "CHILD_STEP_KEPT_RUNNING":
      return isWorkflowRunId(reason["child"])
        ? { kind: "kept_running", code, child_run: workflowRunIdToUuid(reason["child"]), parent_ended_at: endedAt }
        : unfit("a workflow run id", ".child");
    case "BUILT_IN_FAILURE":
      return { kind: "err", code, message, data: null, ended_at: endedAt };
    case "END_JOIN_NOT_MET":
      // Three levels: the outcome, its data, and the list of node ids.
      return depth + 3 > MAX_VALUE_JSON_DEPTH
        ? unstorable(TOO_DEEP)
        : {
            kind: "err",
            code,
            message,
            data: { not_completed_node_ids: reason["notCompleted"], total_not_completed: reason["total"] },
            ended_at: endedAt,
          };
    case "FAILED_OUTCOME_RETURNED": {
      const envelope = returnedOutcomeEnvelope(reason["cause"]);

      // The outcome is one level, and each envelope of the chain of causes is one level.
      let levels = 1;

      for (let at = objectOf(envelope); at !== undefined; at = objectOf(at["cause"])) {
        levels += 1;
      }

      return depth + levels > MAX_VALUE_JSON_DEPTH ? unstorable(TOO_DEEP) : { kind: "err", code, message, data: envelope, ended_at: endedAt };
    }

    default:
      return unfit("a reason of a node that did not complete");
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

/** `raw` comes from stored text, which the reader bounds at `MAX_STORED_JSON_DEPTH` levels. Each recursion of a schema passes
 * an object, an array or a map of `raw`, so that bound ends the walk. */
function* containerFromWire<T>(kind: ContainerKind, raw: unknown, path: string, work: WalkWork): Pieces<SchemaResult<T>> {
  switch (kind.tag) {
    case "recursive":
      // SAFETY: the body of a recursive schema gives the value type of the schema.
      return (yield* readInPieces(kind.recursion.body, raw, work, path)) as SchemaResult<T>;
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

      for (const [position, key] of keysInTextOrder(record).entries()) {
        if (!Object.hasOwn(kind.fields, key)) {
          return doesNotFit(entryPlace(path, position), noMemberText(kind.fields));
        }
      }

      for (const [key, fieldSchema] of Object.entries(kind.fields)) {
        if (!Object.hasOwn(record, key) || record[key] === undefined) {
          if (isOptionalSchema(fieldSchema)) {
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

        // An optional member with no value has no key, whether its text is `null` or has no such member.
        if (revived.value !== undefined) {
          out[key] = revived.value;
        }

        if (work.pausesAfterPart()) {
          yield;
          work.goesOn();
        }
      }

      // SAFETY: the runtime check and the wire contract guarantee the narrowed type.
      return schemaOk(out as T);
    }

    case "union": {
      const record = raw instanceof IntegralFloat ? undefined : objectOf(raw);

      if (record === undefined) {
        return doesNotFit(path, "object");
      }

      const choice = kind.union.choose(record);

      // SAFETY: a union is built from members of T, so a member's revived value is T.
      return choice.kind === "ONE" ? ((yield* readInPieces(choice.member, raw, work, path)) as SchemaResult<T>) : doesNotFit(path, oneMemberText(choice.kind));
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

/** Encode a typed value to plain canonical UTF-8 JSON bytes, or name why the value does not fit the schema. */
export function encodeSchemaBytes<T>(schema: Schema<T>, value: T): SchemaResult<Uint8Array> {
  return atOnce(encodeInPieces(schema, value, new WalkWork(undefined)));
}

/** `encodeSchemaBytes` in pieces: one walk checks the value and writes its text. A value whose text is above the limit of
 * `work` gives `TEXT_ABOVE_LIMIT` as soon as the walk knows it. The walk counts a lower bound: a text that is only a little
 * longer is encoded, and the core refuses it by its real size. `depth`: the objects and arrays that the stored form puts
 * around the value (`ERROR_DATA_LEVELS_AROUND`). */
export function* encodeInPieces<T>(schema: Schema<T>, value: T, work: WalkWork, depth = 0): Pieces<SchemaResult<Uint8Array>> {
  return storedBytes(yield* schemaTextInPieces(schema, value, work, STORED_VALUE_MAXIMUM, "$", depth));
}

/** The stored bytes of a written text. */
function storedBytes(text: SchemaResult<string>): SchemaResult<Uint8Array> {
  return text.ok ? schemaOk(UTF8_ENCODER.encode(text.value)) : text;
}

/** The code of the refusal of a value that did not encode: `VALUE_TOO_LARGE` for one over the stored value bound, else
 * `otherwise`. Pure. */
export function encodeRefusalCode<C extends string>(failure: SchemaFailure, otherwise: C): C | "VALUE_TOO_LARGE" {
  return failure.kind === "VALUE_TOO_LARGE" ? "VALUE_TOO_LARGE" : otherwise;
}

/** Reads an envelope that perennial wrote: the core checked it as JSON only. */
function reviveEnvelope(raw: unknown, kind: EnvelopeKind): SchemaResult<unknown> {
  switch (kind.tag) {
    case "nodeOutcome":
      return reviveNodeOutcome(raw, kind.outputSchema, kind.errors);
    case "runEndHookInput":
      return reviveRunEndHookInput(raw, kind.inputSchema, kind.outputSchema, kind.errors);
    case "stepEndHookInput":
      return reviveStepEndHookInput(raw, kind.inputSchema, kind.outputSchema, kind.errors);
  }
}

/** Reads the bytes of a stored JSON document. A value codec of the app gives the bytes of an encoded value, so they can
 * be anything: bytes that are no UTF-8 text are no JSON document. Pure. */
export function parseStoredJson(bytes: Uint8Array): JsonParse {
  return parseStoredJsonNative(bytes);
}

/** Pure-JS reference decoder used as the differential test oracle against the core-checked reader. */
export function decodeSchemaBytesOracle<T>(schema: Schema<T>, bytes: Uint8Array): SchemaResult<T> {
  const defect = encodedValueDefect(bytes);

  if (defect !== undefined) {
    return schemaFailed({ kind: "BYTES_NOT_JSON", message: defect.cause });
  }

  const parsed = parseJsonText(UTF8_DECODER.decode(bytes));

  if (!parsed.ok) {
    return schemaFailed({ kind: "BYTES_NOT_JSON", message: parsed.message });
  }

  return fromWireJsonValue(schema, parsed.value);
}

/** The bytes that each input of an end hook was read from. Perennial writes that form itself, and a new segment of a run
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
  const decoded = decodeSchemaBytesNative(asSchemaInternal(schema), bytes, reviveEnvelope);

  if (decoded.ok && isHookInputSchema(schema) && typeof decoded.value === "object" && decoded.value !== null) {
    bytesOfHookInputs.set(decoded.value, bytes.slice());
  }

  return decoded;
}

/** `decodeSchemaBytes` in pieces: core byte check in timed slices, then `JSON.parse`, hazard patch, and chunked revival. */
export function* decodeInPieces<T>(schema: Schema<T>, bytes: Uint8Array): Pieces<SchemaResult<T>> {
  const decoded = yield* decodeInPiecesNative(asSchemaInternal(schema), bytes, reviveEnvelope);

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
      throw new PerennialDefect(
        "ValueCodec",
        "received codec-encoded stored value (0x01) but no ValueCodec is registered",
      );
    }

    const ctx: CodecContext = { role, root };
    // A copy: `stored` can be a view into the buffer of a whole reply, and the codec of the app holds no view of it.
    const decoded = codec.decode(stored.slice(1), ctx);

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

/** A run-end reason of Perennial (`BUILT_IN_FAILURE`, `CANCELLED`, `DEADLINE_PASSED`) with the fields that every reason has.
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

/** The code of a failure of Perennial that ends a run or a step. A returned failed outcome has a reason of its own. */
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

/** Whether `code` is the code of a failure of Perennial. Every other code is an error that an app declares. Pure. */
export function isFailureCodeOfPerennial(code: string): boolean {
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

  // SAFETY: the set holds the codes of Perennial only, and a reader takes FAILED_OUTCOME_RETURNED before it asks for a cause.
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
      throw new PerennialDefect("reviveDeclaredOrSystemError", `core gave no ended_at for the failure ${code} (${message})`);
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
    throw new PerennialDefect(site, `core gave no ended_at for ${what}`);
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

  throw new PerennialDefect(site, "core gave neither cancel_cause nor deadline_cause for a cancelled step");
}

/**
 * Revive a failed step from its error and ended facts. A declared error is
 * returned as declared. A cancel or deadline cause, in the ended facts or as the code, makes it `CANCELLED` or
 * `DEADLINE_PASSED`. A child graph whose end join did not hold (`END_JOIN_NOT_MET`) is `NOT_COMPLETED` with the
 * `EndJoinNotMet` reason, read from the detail that the core stores with it (the Python client reads the same
 * detail). A code of Perennial is a `BUILT_IN_FAILURE`; it needs `endedAt`. Any other code does not read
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
  if (facts.cancelCause !== undefined || facts.deadlineCause !== undefined) {
    return schemaOk(reviveCancelledStep(site, facts, ledger, call));
  }

  if (code === "FAILED_OUTCOME_RETURNED" || declaredErrors.some((errDef) => errDef.code === code)) {
    return reviveDeclaredOrSystemError(code, message, rawData, declaredErrors, facts.endedAt, ledger, call);
  }

  return reviveCoreEnd({ site, name: `a failed step (${code})`, code, message, rawData, endedAt: facts.endedAt, call }, ledger);
}

function requireInstant(raw: unknown, subject: string, field: string): Instant {
  const instant = typeof raw === "string" ? readInstant(raw) : null;

  if (instant === null) {
    throw new PerennialDefect(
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
    throw new PerennialDefect("h.nodeOutcome", `core fact broken: the message of a failed outcome is not text (${String(raw)})`);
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
      throw new PerennialDefect(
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
      throw new PerennialDefect(
        "h.nodeOutcome",
        "core NodeOutcome JSON omits ended_at on END_JOIN_NOT_MET",
      );
    }

    const rawNotCompleted = obj["not_completed"] ?? obj["notCompleted"] ?? obj["failed_members"] ?? obj["failedMembers"];

    if (!Array.isArray(rawNotCompleted) || typeof obj["total"] !== "number") {
      throw new PerennialDefect(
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

  if (kind === "KEPT_RUNNING") {
    const childText = obj["child_run"];
    const parentEndedAt = obj["parent_ended_at"];

    if (typeof childText !== "string" || typeof parentEndedAt !== "string") {
      throw new PerennialDefect(
        "h.nodeOutcome",
        "core NodeOutcome JSON omits child_run / parent_ended_at on KEPT_RUNNING",
      );
    }

    const keptRunning: ChildStepKeptRunning = {
      kind: "CHILD_STEP_KEPT_RUNNING",
      code: "CHILD_STEP_KEPT_RUNNING",
      retry: "NEVER",
      subject: endReasonSubject("WAIT"),
      detail: "the parent run ended and the child run of this step kept running",
      child: makeWorkflowRunIdFromWire(childText),
      parentEndedAt: requireInstant(parentEndedAt, "h.nodeOutcome", "parent_ended_at"),
    };

    // SAFETY: a kept child step is a reason of the outcome of a child workflow node.
    return schemaOk(notCompleted(keptRunning));
  }

  if (kind === "ERR" || kind === "FAILED" || kind === "BUILT_IN_FAILURE" || kind === "DECLARED_ERROR") {
    const rawCode = obj["error_code"] ?? obj["errorCode"] ?? obj["code"];

    if (typeof rawCode !== "string") {
      throw new PerennialDefect("h.nodeOutcome", "core NodeOutcome JSON omits error_code on a failed outcome");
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
 * step with this input has. A skipped node calls no hook, and a kept child step has an input of its own. Pure. */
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
    case "CHILD_STEP_KEPT_RUNNING":
    case undefined:
      throw new PerennialDefect("StepEndHookInput", `the core gave the end hook of a step the reason ${String(reason)}, which no ended step has`);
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

  const runId = makeWorkflowRunIdFromWire(runText.value);

  if (!("input" in obj)) {
    return hookMalformed("end hook input: no member input: the start of the step was refused, and no row could hold its input");
  }

  const input = fromWireJsonValue(inputSchema, obj["input"]);

  if (!input.ok) {
    return input;
  }

  if (obj["step_state"] === "KEPT_RUNNING") {
    const work = obj["work"];

    const childId =
      work !== null && typeof work === "object" && !Array.isArray(work)
        ? String((/* SAFETY: runtime check above. */ work as Record<string, unknown>)["id"] ?? "")
        : "";

    return schemaOk({
      runId,
      step,
      input: input.value,
      end: notCompleted({
        kind: "CHILD_STEP_KEPT_RUNNING",
        code: "CHILD_STEP_KEPT_RUNNING",
        retry: "NEVER",
        subject: endReasonSubject("STEP"),
        detail: "the parent run ended and the child run of this step kept running",
        child: makeWorkflowRunIdFromWire(childId),
        parentEndedAt: requireInstant(obj["ended_at"], "h.stepEndHookInput", "ended_at"),
      }),
      endKind: "CHILD_KEPT_RUNNING",
    });
  }

  const outcome = reviveHookOutcome(obj, outputSchema, errors);

  if (!outcome.ok) {
    return outcome;
  }

  return schemaOk({
    runId,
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

  throw new PerennialDefect("h", "expected a Signature, TaskDefinition, DatabaseStepTaskDefinition, or WorkflowDefinition");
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
      throw new PerennialDefect("h.intEnumOf", `a member must be a safe integer, got ${String(refused)}`);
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

    for (const [k, v] of Object.entries(fields)) {
      internalFields[k] = asSchemaInternal(v);
    }

    const members = Object.entries(internalFields).map(
      ([name, schema]): ObjectMember => ({ name, schema, label: `${JSON.stringify(name)}:`, reserved: isEngineKey(name) }),
    );

    return makeSchema({ tag: "object", fields: Object.freeze(internalFields), members: Object.freeze(members) });
  },
  union<M extends readonly [Schema<object>, Schema<object>, ...Schema<object>[]]>(members: M): Schema<SchemaValue<M[number]>> {
    if (members.length < 2) {
      throw new PerennialDefect("h.union", `a union has two members or more, got ${String(members.length)}`);
    }

    const records = members.map((member) => asSchemaInternal<unknown>(member));
    records.forEach(requireRecordMember);

    return makeSchema<SchemaValue<M[number]>>({ tag: "union", union: new RecordUnion(records) });
  },
  recursive<T>(name: string, body: (self: Schema<T>) => Schema<T>): Schema<T> {
    const recursion = new Recursion(name);
    const self = makeSchema<T>({ tag: "recursive", recursion });
    recursion.complete(asSchemaInternal<unknown>(body(self)));

    return self;
  },
  nodeOutcome: nodeOutcomeSchema,
  runEndHookInput: runEndHookInputSchema,
  stepEndHookInput: stepEndHookInputSchema,
});

// Keep ErrorDefinition imported cleanly for type checking.
export type _ErrorDefRef<C extends string, D> = ErrorDefinition<C, D>;
