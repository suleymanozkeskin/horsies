// The key value of a run limit keyed by an input field, in the one form of every path that makes a keyed run: a send,
// a recorded send or start, a durable step or child, and a graph node. The key is the plain canonical JSON of the value
// that the key field of the limit has in the run's input; the core digests it with the limit name and the key
// field that the limit stores, so every path of one key value takes one key, and `limits.listRuns` finds its runs.

import type { RunLimitInternal } from "./definitions.ts";
import { PerennialDefect } from "./results.ts";
import { INT64_MAXIMUM, INT64_MINIMUM } from "./schema.ts";
import type { SchemaResult } from "./schema.ts";

const UTF8_ENCODER = new TextEncoder();

/** The run limit of a definition as a send and a recorded send or start name it: the core makes its key. */
export type RunLimitWireForm =
  | { readonly kind: "whole"; readonly limit: string }
  | { readonly kind: "input_field"; readonly limit: string; readonly field: string; readonly value: Uint8Array }
  | { readonly kind: "creating_run"; readonly limit: string };

/** Whether `text` holds no unpaired UTF-16 surrogate: only such a text has a canonical UTF-8 JSON form. */
function isWellFormedText(text: string): boolean {
  for (let index = 0; index < text.length; index += 1) {
    const unit = text.charCodeAt(index);

    if (unit >= 0xd800 && unit <= 0xdbff) {
      if (index + 1 >= text.length) {
        return false;
      }

      const next = text.charCodeAt(index + 1);

      if (next < 0xdc00 || next > 0xdfff) {
        return false;
      }

      index += 1;
    } else if (unit >= 0xdc00 && unit <= 0xdfff) {
      return false;
    }
  }

  return true;
}

/** The top-level field that keys the INPUT_FIELD limit `limit`. `perKey` sets it: a limit without one is a defect named by
 * `subject`. Pure. */
function keyFieldOf(limit: RunLimitInternal, subject: string): string {
  if (limit._keyField === undefined) {
    throw new PerennialDefect(subject, `the run limit ${limit.name} has scope INPUT_FIELD and no key field`);
  }

  return limit._keyField;
}

/** The value of the own field `field` of `input`; `undefined` for an input that has no such field. Pure. */
function fieldValue(input: unknown, field: string): unknown {
  if (typeof input !== "object" || input === null || !Object.hasOwn(input, field)) {
    return undefined;
  }

  // SAFETY: the check above proves that the object has the field.
  return (input as Readonly<Record<string, unknown>>)[field];
}

/** What a value with no canonical key text is, for the text of the defect. Pure. */
function kindOfNoKey(value: unknown): string {
  switch (typeof value) {
    case "undefined":
      return "no value";
    case "number":
      return "a non-integer number";
    case "bigint":
      return "an integer outside the signed 64-bit range";
    case "object":
      return value === null ? "null" : "object";
    case "string":
    case "boolean":
    case "symbol":
    case "function":
      return typeof value;
  }
}

/** The key text of an input, or why the value of its key field has none. */
type KeyTextRead =
  | { readonly kind: "KEY_TEXT"; readonly text: string }
  | { readonly kind: "NO_KEY_TEXT"; readonly message: string };

/**
 * The plain canonical JSON text of the key value of the INPUT_FIELD limit `limit` for `input` (the input of the run, as
 * the definition types it): the value of the key field, a text or an integer. A value of another kind (an absent field, a
 * float, `NaN`, an infinity, a boolean, `null`, an object, an array or a text with an unpaired surrogate) has no
 * canonical key text: the answer names it. A limit with no key field is a defect named by `subject`. Pure.
 */
function readKeyText(limit: RunLimitInternal, input: unknown, subject: string): KeyTextRead {
  const field = keyFieldOf(limit, subject);
  const key = fieldValue(input, field);

  if (typeof key === "string") {
    return isWellFormedText(key)
      ? { kind: "KEY_TEXT", text: JSON.stringify(key) }
      : {
          kind: "NO_KEY_TEXT",
          message: `the input field ${field} keys the run limit ${limit.name}, and its text has an unpaired surrogate, which has no canonical key text`,
        };
  }

  const isInteger =
    (typeof key === "number" && Number.isSafeInteger(key)) ||
    (typeof key === "bigint" && key >= INT64_MINIMUM && key <= INT64_MAXIMUM);

  return isInteger
    ? { kind: "KEY_TEXT", text: String(key) }
    : {
        kind: "NO_KEY_TEXT",
        message: `the input field ${field} keys the run limit ${limit.name}, and it has ${kindOfNoKey(key)}; a run limit key is a text or an integer in the signed 64-bit range`,
      };
}

/** The key text of `readKeyText`; an input with no key text is a defect named by `subject`. */
export function limitKeyJsonText(limit: RunLimitInternal, input: unknown, subject: string): string {
  const read = readKeyText(limit, input, subject);

  if (read.kind === "NO_KEY_TEXT") {
    throw new PerennialDefect(subject, read.message);
  }

  return read.text;
}

/** The UTF-8 bytes of `limitKeyJsonText`, as a request slot carries them. */
export function limitKeyJson<I>(limit: RunLimitInternal, input: I, subject: string): Uint8Array {
  return UTF8_ENCODER.encode(limitKeyJsonText(limit, input, subject));
}

/** The run limit of a definition for `input` (`null`: the definition names none), or why the input is refused: its
 * key field has no text and no integer. Pure. */
export function runLimitOrRefusal<I>(limit: RunLimitInternal | undefined, input: I, subject: string): SchemaResult<RunLimitWireForm | null> {
  if (limit === undefined) {
    return { ok: true, value: null };
  }

  switch (limit._scope) {
    case "WHOLE_LIMIT":
      return { ok: true, value: { kind: "whole", limit: limit.name } };
    case "CREATING_RUN":
      return { ok: true, value: { kind: "creating_run", limit: limit.name } };
    case "INPUT_FIELD": {
      const read = readKeyText(limit, input, subject);

      return read.kind === "KEY_TEXT"
        ? {
            ok: true,
            value: {
              kind: "input_field",
              limit: limit.name,
              field: keyFieldOf(limit, subject),
              value: UTF8_ENCODER.encode(read.text),
            },
          }
        : {
            ok: false,
            error: { kind: "VALUE_DOES_NOT_FIT", path: "$", expected: "an input with a run limit key", message: read.message },
          };
    }
  }
}

/**
 * The plain canonical JSON of the key value of a step's target limit keyed by an input field, as a send of the same
 * input carries it; `null` for a target whose limit has another scope or that names no limit.
 */
export function stepLimitKey<I>(limit: RunLimitInternal | undefined, input: I, subject: string): Uint8Array | null {
  if (limit === undefined) {
    return null;
  }

  switch (limit._scope) {
    case "WHOLE_LIMIT":
    case "CREATING_RUN":
      return null;
    case "INPUT_FIELD":
      return limitKeyJson(limit, input, subject);
  }
}
