// The key value of a run limit keyed by an input field, in the one form of every path that makes a keyed run: a send,
// a recorded send or start, a durable step or child, and a graph node. The key is the plain canonical JSON of the value
// that the key function of the limit gives for the run's input; the core digests it with the limit name and the key
// field that the limit stores, so every path of one key value takes one key, and `limits.listRuns` finds its runs.

import type { RunLimitInternal } from "./definitions.ts";
import { HorsiesDefect } from "./results.ts";

const UTF8_ENCODER = new TextEncoder();

/** The run limit of a definition as a send and a recorded send or start name it: the core makes its key. */
export type RunLimitWireForm =
  | { readonly kind: "whole"; readonly limit: string }
  | { readonly kind: "input_field"; readonly limit: string; readonly field: string; readonly value: Uint8Array }
  | { readonly kind: "creating_run"; readonly limit: string };

/**
 * The plain canonical JSON text of the key value of the INPUT_FIELD limit `limit` for `input` (the input of the run, as
 * the definition types it). `perKey` sets the key function: a limit without one is a defect named by `subject`, and so
 * is a key whose JSON form is `null` (a text is quoted, so only a number with no JSON form, `NaN` or an infinity, gives
 * it). Effects: runs the key function, which may throw.
 */
export function limitKeyJsonText<I>(limit: RunLimitInternal, input: I, subject: string): string {
  if (limit._keyFn === undefined) {
    throw new HorsiesDefect(subject, `the run limit ${limit.name} has scope INPUT_FIELD and no key function`);
  }

  const key = limit._keyFn(input);
  const text = JSON.stringify(key);

  if (text === "null") {
    throw new HorsiesDefect(subject, `the key function of the run limit ${limit.name} gave ${String(key)}, which has no JSON form`);
  }

  return text;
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
