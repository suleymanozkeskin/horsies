// The writer: Python's stored text of a value under its declared kind. It builds the text from the kind tree into a
// `TextSink`, in pieces, and calls `JSON.stringify` for one string (or one chunk of a long string) at a time only.
//
// Rules:
// - Object members are written in the order of the kind's member list, never in the value's key order; records in
//   the value's own key order (`Object.keys`).
// - A key that the value leaves out is left out of the text; `null` is written only for a nullable kind; a key whose
//   value is `undefined` is refused. A default is never written by the sender.
// - An undeclared key, a key that only the engine writes, and a value deeper than the core's bound are refused.
// - A user-side check runs after its kind is written, on the value with its defaults filled; a union member whose kind
//   does not take the value runs no check.

import { Decimal } from "../wire/decimal.ts";
import type {
  CheckedKind,
  ConversionKind,
  Kind,
  LiteralMember,
  Member,
  ObjectKind,
  TaggedUnionKind,
  TupleKind,
} from "../wire/kinds.ts";
import { lazyTarget } from "../wire/lazy.ts";
import { err, ok, type Result } from "../wire/result.ts";
import { unreachable } from "../wire/unreachable.ts";
import { MAX_VALUE_JSON_DEPTH } from "../_catalog/codec_bounds.ts";
import { checkView } from "./check-view.ts";
import { issuesText } from "./conversion.ts";
import { isEngineKey } from "./engine-keys.ts";
import { measuredUserCode } from "./user-code.ts";
import { type JsonPieces, type JsonText, writtenJsonPieces, writtenJsonText } from "./json-text.ts";
import { writeJsonValue } from "./json-value.ts";
import { bigintText, floatText, type ScalarRefused } from "./scalar-text.ts";
import { appendStringText, TextSink } from "./text-sink.ts";
import { isLiteralType, literalText, unionRefusal } from "./union.ts";
import { tupleItem, tupleLength } from "./tuple-items.ts";
import {
  encodeRefused,
  type EncodeRefusalKind,
  type EncodeRefused,
  entryPath,
  itemPath,
  memberPath,
  ROOT_PATH,
} from "./refusal.ts";
import {
  instantText,
  isInstant,
  isPlainDate,
  isPlainDateTime,
  isPlainTime,
  isZonedDateTime,
  offsetDateTimeText,
  plainDateText,
  plainDateTimeText,
  plainTimeText,
  type TemporalWriteRefused,
} from "./temporal-text.ts";
import {
  isArray,
  isBigint,
  isBoolean,
  isNumber,
  isObjectLike,
  isPlainObject,
  isString,
  isUuidText,
} from "./values.ts";

/** The outcome of one write: the text is in the sink, or the first refusal. */
export type Written = Result<true, EncodeRefused>;

const WRITTEN: Written = Object.freeze(ok<true>(true));

/** The depth of a value at the top: it is inside no array or object. */
const TOP_DEPTH = 0;

/** The depth of the parameters object of a task input: the engine's level, so each parameter starts at the top. */
const PARAMETERS_DEPTH = -1;

/**
 * The stored text of `value` under `kind`. Pure.
 *
 * Fails with the first refusal of the walk (`EncodeRefused`); no text is returned then. Does no I/O.
 */
export function encodeValue(kind: Kind, value: unknown): Result<JsonText, EncodeRefused> {
  const sink = new TextSink();
  const written = writeValue(kind, value, ROOT_PATH, TOP_DEPTH, sink);

  return written.ok ? ok(writtenJsonText(sink.takePieces().join(""))) : written;
}

/** The stored text of a task input: one member per given parameter, in declaration order. Pure. */
export function encodeParameters(parameters: ObjectKind, value: unknown): Result<JsonText, EncodeRefused> {
  const sink = new TextSink();
  const written = writeObject(parameters, value, ROOT_PATH, PARAMETERS_DEPTH, sink);

  return written.ok ? ok(writtenJsonText(sink.takePieces().join(""))) : written;
}

/**
 * The pieces of a text that the writer built: the pieces of a unit that `writeValue` wrote into a sink, or the pieces of
 * a result that the sliced walker wrote. The text stays in pieces. Pure.
 */
export function writtenPiecesOf(pieces: readonly string[]): JsonPieces {
  return writtenJsonPieces(pieces);
}

function refuse(kind: EncodeRefusalKind, path: string, detail: string): Written {
  return err(encodeRefused(kind, path, detail));
}

function append(sink: TextSink, text: string): Written {
  sink.append(text);

  return WRITTEN;
}

/** The kinds of one JSON scalar: a value of one JavaScript type, stored as one JSON literal. */
type ScalarKind = Extract<
  Kind,
  { readonly node: "null" | "boolean" | "int" | "bigint" | "float" | "string" | "uuid" | "decimal" }
>;

/** The date-time kinds: a Temporal value, stored as one JSON string. */
type TimeKind = Extract<
  Kind,
  { readonly node: "instant" | "offsetDateTime" | "plainDateTime" | "plainDate" | "plainTime" }
>;

/**
 * Write `value` under `kind` at `path` and `depth` into `sink`, whole: one call. The sliced walker gives it the
 * values that it does not walk (its units and its scalars). Effects: the sink.
 */
export function writeValue(kind: Kind, value: unknown, path: string, depth: number, sink: TextSink): Written {
  if (value === undefined) {
    return refuse("ExplicitUndefined", path, "undefined is not a stored value; leave the key out");
  }

  switch (kind.node) {
    case "null":
    case "boolean":
    case "int":
    case "bigint":
    case "float":
    case "string":
    case "uuid":
    case "decimal":
      return writeScalarKind(kind, value, path, sink);
    case "instant":
    case "offsetDateTime":
    case "plainDateTime":
    case "plainDate":
    case "plainTime":
      return writeTimeKind(kind, value, path, sink);
    case "literal":
      return writeLiteral(kind.members, value, path, sink);
    case "union":
      return writeUnion(kind.members, value, path, depth, sink);
    case "taggedUnion":
      return writeTagged(kind, value, path, depth, sink);
    case "nullable":
      return value === null ? append(sink, "null") : writeValue(kind.inner, value, path, depth, sink);
    case "array":
      return writeArray(kind.item, value, path, depth, sink);
    case "tuple":
      return writeTuple(kind, value, path, depth, sink);
    case "record":
      return writeRecord(kind.value, value, path, depth, sink);
    case "object":
      return writeObject(kind, value, path, depth, sink);
    case "json":
      return writeJsonValue(value, path, depth, MAX_VALUE_JSON_DEPTH, sink);
    case "taskOutcome":
      return refuse("WrongType", path, "an upstream outcome: only a workflow node gives it, a sender never does");
    case "conversion":
      return writeConverted(kind, value, path, depth, sink);
    case "checked":
      return writeChecked(kind, value, path, depth, sink);
    case "lazy":
      return writeValue(lazyTarget(kind, `writeValue at ${path}`), value, path, depth, sink);
    default:
      return unreachable(kind, "writeValue");
  }
}

function writeScalarKind(kind: ScalarKind, value: unknown, path: string, sink: TextSink): Written {
  switch (kind.node) {
    case "null":
      return value === null ? append(sink, "null") : refuse("WrongType", path, "expected null");
    case "boolean":
      return isBoolean(value) ? append(sink, String(value)) : refuse("WrongType", path, "expected a boolean");
    case "int":
      return writeInt(value, path, sink);
    case "bigint":
      return isBigint(value)
        ? writeScalar(bigintText(value), path, sink)
        : refuse("WrongType", path, "expected a bigint");
    case "float":
      return isNumber(value)
        ? writeScalar(floatText(value), path, sink)
        : refuse("WrongType", path, "expected a number");
    case "string":
      return isString(value) ? writeString(value, path, sink) : refuse("WrongType", path, "expected a string");
    case "uuid":
      return writeUuid(value, path, sink);
    case "decimal":
      return isObjectLike(value) && Decimal.isDecimal(value)
        ? append(sink, JSON.stringify(value.toString()))
        : refuse("WrongType", path, "expected a Decimal");
    default:
      return unreachable(kind, "writeScalarKind");
  }
}

function writeTimeKind(kind: TimeKind, value: unknown, path: string, sink: TextSink): Written {
  switch (kind.node) {
    case "instant":
      return isInstant(value)
        ? writeTemporal(instantText(value), path, sink)
        : refuse("WrongType", path, "expected a Temporal.Instant");
    case "offsetDateTime":
      return isZonedDateTime(value)
        ? writeTemporal(offsetDateTimeText(value), path, sink)
        : refuse("WrongType", path, "expected a Temporal.ZonedDateTime");
    case "plainDateTime":
      return isPlainDateTime(value)
        ? writeTemporal(plainDateTimeText(value), path, sink)
        : refuse("WrongType", path, "expected a Temporal.PlainDateTime");
    case "plainDate":
      return isPlainDate(value)
        ? writeTemporal(plainDateText(value), path, sink)
        : refuse("WrongType", path, "expected a Temporal.PlainDate");
    case "plainTime":
      return isPlainTime(value)
        ? append(sink, `"${plainTimeText(value)}"`)
        : refuse("WrongType", path, "expected a Temporal.PlainTime");
    default:
      return unreachable(kind, "writeTimeKind");
  }
}

/** The detail of a number under the integer kind that is not a whole number (a fraction, `NaN` or an infinity). */
const NOT_WHOLE_NUMBER_DETAIL = "the integer kind takes a whole number";

/** The detail of a whole number under the integer kind that is outside the safe range. */
const OUTSIDE_SAFE_RANGE_DETAIL = "the integer kind takes a whole number from -(2^53 - 1) to 2^53 - 1; the bigint kind takes a larger one";

/** The refusal text of a number that is not a safe integer, one text for each case. Pure. */
function notSafeIntegerDetail(value: number): string {
  return Number.isInteger(value) ? OUTSIDE_SAFE_RANGE_DETAIL : NOT_WHOLE_NUMBER_DETAIL;
}

function writeInt(value: unknown, path: string, sink: TextSink): Written {
  if (!isNumber(value)) {
    return refuse("WrongType", path, "expected a number");
  }

  if (!Number.isSafeInteger(value)) {
    return refuse("NotSafeInteger", path, notSafeIntegerDetail(value));
  }

  return append(sink, String(value));
}

/** The text of a scalar, or its refusal at `path`. */
function writeScalar(text: Result<string, ScalarRefused>, path: string, sink: TextSink): Written {
  return text.ok ? append(sink, text.value) : refuse(text.error.kind, path, text.error.detail);
}

/** The text of a string, in chunks when it is long, or its refusal at `path`. */
function writeString(value: string, path: string, sink: TextSink): Written {
  const written = appendStringText(sink, value);

  return written.ok ? WRITTEN : refuse(written.error.kind, path, written.error.detail);
}

/** A UUID text in the lower-case 8-4-4-4-12 form, as it is. */
function writeUuid(value: unknown, path: string, sink: TextSink): Written {
  if (!isString(value)) {
    return refuse("WrongType", path, "expected a UUID string");
  }

  return isUuidText(value)
    ? append(sink, `"${value}"`)
    : refuse("NotCanonicalUuid", path, "not the lower-case 8-4-4-4-12 form");
}

/** A date-time text as a JSON string; the text holds no character that JSON escapes. */
function writeTemporal(text: Result<string, TemporalWriteRefused>, path: string, sink: TextSink): Written {
  return text.ok ? append(sink, `"${text.value}"`) : refuse(text.error.kind, path, text.error.detail);
}

function writeLiteral(members: readonly LiteralMember[], value: unknown, path: string, sink: TextSink): Written {
  if (!isLiteralType(value)) {
    return refuse("WrongType", path, "expected a string, a number, a boolean or null");
  }

  return members.includes(value)
    ? append(sink, literalText(value))
    : refuse("NotAMember", path, "not one of the literal members");
}

/** The text of the first member that takes the value. */
function writeUnion(members: readonly Kind[], value: unknown, path: string, depth: number, sink: TextSink): Written {
  const refusals: EncodeRefused[] = [];

  for (const member of members) {
    const trial = new TextSink(sink.pieceCharacters);
    const written = writeValue(member, value, path, depth, trial);

    if (written.ok) {
      sink.appendPieces(trial.takePieces());

      return WRITTEN;
    }

    refusals.push(written.error);
  }

  return err(unionRefusal(refusals, encodeRefused("NotAMember", path, "no member of the union takes the value")));
}

/** The member object that the tag names. */
function writeTagged(kind: TaggedUnionKind, value: unknown, path: string, depth: number, sink: TextSink): Written {
  if (!isPlainObject(value)) {
    return notContainer(value, path, "an object");
  }

  const tagValue = value[kind.tag];
  const variant = isString(tagValue) ? kind.byTag.get(tagValue) : undefined;

  return variant === undefined
    ? refuse("NotAMember", memberPath(path, kind.tag), "the tag names no member of the union")
    : writeObject(variant, value, path, depth, sink);
}

/** The stored value of a user-side conversion, written under its stored kind. */
function writeConverted(kind: ConversionKind, value: unknown, path: string, depth: number, sink: TextSink): Written {
  const stored = measuredUserCode(() => kind.encode(value));

  return stored.ok
    ? writeValue(kind.stored, stored.value, path, depth, sink)
    : refuse("CheckFailed", path, `the conversion refused the value: ${issuesText(stored.error)}`);
}

/** A value that the user-side check accepts, written under its kind. */
/**
 * A value that the user-side check accepts, written under its kind. The inner kind is written first, so the check
 * sees only a value of that kind's structure (as zod runs a check only after its parse). The check then sees the value
 * with its defaults filled (`checkView`), and the text keeps only the keys that the value gives.
 */
function writeChecked(kind: CheckedKind, value: unknown, path: string, depth: number, sink: TextSink): Written {
  const trial = new TextSink(sink.pieceCharacters);
  const written = writeValue(kind.inner, value, path, depth, trial);

  if (!written.ok) {
    return written;
  }

  const view = checkView(kind.inner, value, path, depth);

  if (!view.ok) {
    return view;
  }

  const checked = measuredUserCode(() => kind.check(view.value));

  if (!checked.ok) {
    return refuse("CheckFailed", path, `the check refused the value: ${issuesText(checked.error)}`);
  }

  sink.appendPieces(trial.takePieces());

  return WRITTEN;
}

/** The refusal of a value that is not the container that `expected` names. */
export function notContainer(value: unknown, path: string, expected: string): Written {
  return isObjectLike(value) && !isArray(value) && !isPlainObject(value)
    ? refuse("NotJsonNative", path, "not data: a Date, Map, Set, function, class instance or symbol key")
    : refuse("WrongType", path, `expected ${expected}`);
}

/** The depth of the arrays and objects inside a container at `depth`, or `TooDeep`. */
export function enter(depth: number, path: string): Result<number, EncodeRefused> {
  const level = depth + 1;

  return level > MAX_VALUE_JSON_DEPTH
    ? err(encodeRefused("TooDeep", path, `more than ${MAX_VALUE_JSON_DEPTH} levels`))
    : ok(level);
}

/** The items of an array or a tuple; `kinds` gives the kind of each index. */
function writeItems(
  kinds: (index: number) => Kind,
  items: readonly unknown[],
  path: string,
  level: number,
  sink: TextSink,
): Written {
  sink.append("[");

  for (let index = 0; index < items.length; index += 1) {
    sink.append(index > 0 ? "," : "");
    const written = writeValue(kinds(index), items[index], itemPath(path, index), level, sink);

    if (!written.ok) {
      return written;
    }
  }

  return append(sink, "]");
}

function writeArray(item: Kind, value: unknown, path: string, depth: number, sink: TextSink): Written {
  if (!isArray(value)) {
    return notContainer(value, path, "an array");
  }

  const level = enter(depth, path);

  return level.ok ? writeItems(() => item, value, path, level.value, sink) : level;
}

function writeTuple(kind: TupleKind, value: unknown, path: string, depth: number, sink: TextSink): Written {
  if (!isArray(value)) {
    return notContainer(value, path, "an array");
  }

  const length = tupleLength(kind, value.length);

  if (length.state === "wrongLength") {
    return refuse("WrongType", path, length.detail);
  }

  const level = enter(depth, path);

  return level.ok ? writeItems((index) => tupleItem(kind, index), value, path, level.value, sink) : level;
}

/** A record key: a well-formed string that no engine writes. */
export function writeKey(key: string, path: string, sink: TextSink): Written {
  if (isEngineKey(key)) {
    return refuse("EngineKey", path, "a key that only the engine writes");
  }

  return writeString(key, path, sink);
}

function writeRecord(entryKind: Kind, value: unknown, path: string, depth: number, sink: TextSink): Written {
  if (!isPlainObject(value)) {
    return notContainer(value, path, "an object");
  }

  const level = enter(depth, path);

  if (!level.ok) {
    return level;
  }

  sink.append("{");
  let first = true;

  for (const key of Object.keys(value)) {
    sink.append(first ? "" : ",");
    first = false;
    const at = entryPath(path);
    const keyWritten = writeKey(key, at, sink);
    const written = keyWritten.ok ? writeEntry(entryKind, value[key], at, level.value, sink) : keyWritten;

    if (!written.ok) {
      return written;
    }
  }

  return append(sink, "}");
}

function writeEntry(kind: Kind, value: unknown, path: string, level: number, sink: TextSink): Written {
  sink.append(":");

  return writeValue(kind, value, path, level, sink);
}

function writeObject(kind: ObjectKind, value: unknown, path: string, depth: number, sink: TextSink): Written {
  if (!isPlainObject(value)) {
    return notContainer(value, path, "an object");
  }

  for (const key of Object.keys(value)) {
    if (!kind.byName.has(key)) {
      return refuse("UnknownMember", entryPath(path), "a key that the type does not declare");
    }
  }

  const level = enter(depth, path);

  return level.ok ? writeMembers(kind.members, value, path, level.value, sink) : level;
}

function writeMembers(
  members: readonly Member[],
  value: Readonly<Record<string, unknown>>,
  path: string,
  level: number,
  sink: TextSink,
): Written {
  sink.append("{");
  let first = true;

  for (const member of members) {
    const at = memberPath(path, member.name);

    if (!Object.hasOwn(value, member.name)) {
      switch (member.presence.mode) {
        case "required":
          return refuse("MissingMember", at, "a required member is missing");
        case "optional":
        case "defaulted":
          continue;
        default:
          return unreachable(member.presence, "writeMembers");
      }
    }

    sink.append(`${first ? "" : ","}${JSON.stringify(member.name)}:`);
    first = false;
    const written = writeValue(member.kind, value[member.name], at, level, sink);

    if (!written.ok) {
      return written;
    }
  }

  return append(sink, "}");
}
