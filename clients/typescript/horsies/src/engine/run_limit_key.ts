// The key value of a run limit keyed by an input field, in the one form of every path that makes a keyed run: a send,
// a recorded send or start, a durable step or child, and a graph node. The key is the plain canonical JSON of the value
// that the key function of the limit gives for the run's input; the core digests it with the limit name and the key
// field that the limit stores, so every path of one key value takes one key, and `limits.listRuns` finds its runs.

import type { RunLimitInternal } from "./definitions.ts";
import { HorsiesDefect } from "./results.ts";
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

/**
 * The plain canonical JSON text of the key value of the INPUT_FIELD limit `limit` for `input` (the input of the run, as
 * the definition types it): a text or a safe integer. `perKey` sets the key function: a limit without one is a defect
 * named by `subject`, and so is a key of another kind (a float, `NaN`, an infinity, a boolean, `null`, an object, an
 * array or an unpaired surrogate text), because that kind has no canonical key text. Effects: runs the key function,
 * which may throw.
 */
export function limitKeyJsonText<I>(limit: RunLimitInternal, input: I, subject: string): string {
  if (limit._keyFn === undefined) {
    throw new HorsiesDefect(subject, `the run limit ${limit.name} has scope INPUT_FIELD and no key function`);
  }

  const key: unknown = limit._keyFn(input);

  if (typeof key === "string") {
    if (!isWellFormedText(key)) {
      throw new HorsiesDefect(subject, `the key function of the run limit ${limit.name} gave text with an unpaired surrogate, which has no canonical key text`);
    }

    return JSON.stringify(key);
  }

  if (typeof key === "number" && Number.isSafeInteger(key)) {
    return String(key);
  }

  const kind = typeof key === "number" ? "a non-integer number" : String(key === null ? "null" : typeof key);

  throw new HorsiesDefect(subject, `the key function of the run limit ${limit.name} gave ${kind}, which has no canonical key text; a run limit key is a text or an integer in the signed 64-bit range`);
}

/** The UTF-8 bytes of `limitKeyJsonText`, as a request slot carries them. */
export function limitKeyJson<I>(limit: RunLimitInternal, input: I, subject: string): Uint8Array {
  return UTF8_ENCODER.encode(limitKeyJsonText(limit, input, subject));
}

/** The run limit `limit` of a definition in the form of a send for `input`; the defects of `limitKeyJson`. */
export function runLimitWireOf<I>(limit: RunLimitInternal, input: I, subject: string): RunLimitWireForm {
  switch (limit._scope) {
    case "WHOLE_LIMIT":
      return { kind: "whole", limit: limit.name };
    case "CREATING_RUN":
      return { kind: "creating_run", limit: limit.name };
    case "INPUT_FIELD": {
      if (limit._keyField === undefined) {
        throw new HorsiesDefect(subject, `the run limit ${limit.name} has scope INPUT_FIELD and no key field`);
      }

      return { kind: "input_field", limit: limit.name, field: limit._keyField, value: limitKeyJson(limit, input, subject) };
    }
  }
}

/** The run limit of a definition for `input` (`null`: the definition names none), or why the input is refused: the key
 * function threw, or it gave no text and no whole number. Effects: runs the key function. */
export function runLimitOrRefusal<I>(limit: RunLimitInternal | undefined, input: I, subject: string): SchemaResult<RunLimitWireForm | null> {
  if (limit === undefined) {
    return { ok: true, value: null };
  }

  try {
    return { ok: true, value: runLimitWireOf(limit, input, subject) };
  } catch (cause) {
    return {
      ok: false,
      error: {
        kind: "VALUE_DOES_NOT_FIT",
        path: "$",
        expected: "an input with a run limit key",
        message: cause instanceof Error ? cause.message : String(cause),
      },
    };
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
