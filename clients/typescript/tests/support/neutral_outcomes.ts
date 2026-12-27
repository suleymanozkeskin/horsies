// The neutral form of an outcome: the same JSON for the same answer in every client. The Python twin is
// `clients/python/tests/neutral_outcomes.py`; both name the members in snake case.
//
// - An object keeps its `kind`; a run ref gets the kind of its form (`TASK_RUN_REF`, `DURABLE_RUN_REF`, `GRAPH_RUN_REF`).
// - An id, a token or a position becomes its text. A held call becomes its kind (`HELD_KEYED_SEND`) and its text. A
//   set becomes the list of its members in the order of their JSON texts. A member with no value is left out.
// - A duration becomes whole microseconds. A time becomes whole milliseconds since the epoch. Bytes become base64 text.

import type { HeldCall } from "../../perennial/src/index.ts";
import { isInstant } from "../../perennial/src/engine/value_kinds.ts";

export type Json = null | boolean | number | string | readonly Json[] | { readonly [member: string]: Json };

/** The kind that the record has for the held call `kind`, in the word order of its type: `HELD_KEYED_BATCH_SEND` for
 * `SEND_BATCH_KEYED`. Pure. */
function heldKindOfRecord(kind: string): string {
  const keyed = kind.endsWith("_KEYED") ? "KEYED_" : "";
  const unkeyed = kind.replace(/_KEYED$/, "");
  const batch = unkeyed.endsWith("_BATCH") ? "BATCH_" : "";

  return `HELD_${keyed}${batch}${unkeyed.replace(/_BATCH$/, "")}`;
}

/** The kinds of a held call (`HeldCall`). An id has a kind of its own beside its text. */
const HELD_CALLS: ReadonlySet<string> = new Set<HeldCall["kind"]>([
  "SEND",
  "SEND_KEYED",
  "SEND_BATCH",
  "SEND_BATCH_KEYED",
  "START",
  "START_KEYED",
  "START_BATCH",
  "START_BATCH_KEYED",
  "SIGNAL",
  "SIGNAL_OR_START",
  "RERUN",
  "RERUN_KEYED",
]);

/** `taskName` is `task_name`. */
export function snakeCase(name: string): string {
  return name.replace(/[A-Z]/g, (letter) => `_${letter.toLowerCase()}`);
}

function refKindOf(members: Readonly<Record<string, unknown>>): string | undefined {
  if (typeof members["kind"] === "string" || !("id" in members)) {
    return undefined;
  }

  switch (members["form"]) {
    case "GRAPH":
      return "GRAPH_RUN_REF";
    case "DURABLE_FUNCTION":
      return "DURABLE_RUN_REF";
    default:
      return "taskName" in members ? "TASK_RUN_REF" : undefined;
  }
}

/** The neutral form of `value`, an outcome or a member of one. */
export function neutral(value: unknown): Json {
  if (value === null || value === undefined) {
    return null;
  }

  if (typeof value === "boolean" || typeof value === "number" || typeof value === "string") {
    return value;
  }

  if (typeof value === "bigint") {
    return Number(value);
  }

  if (isInstant(value)) {
    return value.toDate().getTime();
  }

  if (value instanceof Uint8Array) {
    return Buffer.from(value).toString("base64");
  }

  if (Array.isArray(value)) {
    return value.map((item) => neutral(item));
  }

  if (value instanceof Map) {
    return Object.fromEntries([...value].map(([key, item]) => [String(key), neutral(item)]));
  }

  if (value instanceof Set) {
    return [...value].map((item) => neutral(item)).sort((left, right) => (JSON.stringify(left) < JSON.stringify(right) ? -1 : 1));
  }

  return neutralObject(value);
}

function neutralObject(value: object): Json {
  // SAFETY: an outcome or a member of one is a plain object; only its own public members are read.
  const members = value as Readonly<Record<string, unknown>>;

  if (typeof members["epochMicroseconds"] === "bigint") {
    return Number(members["epochMicroseconds"] / 1000n);
  }

  if (typeof members["microseconds"] === "number") {
    return members["microseconds"];
  }

  if (typeof members["toText"] === "function" && !("reason" in members)) {
    const text = (members["toText"] as () => string)();

    return HELD_CALLS.has(String(members["kind"])) ? { kind: heldKindOfRecord(String(members["kind"])), text } : text;
  }

  const refKind = refKindOf(members);
  const found: Record<string, Json> = refKind === undefined ? {} : { kind: refKind };

  for (const name of Object.keys(members)) {
    const member = members[name];

    if (name.startsWith("_") || typeof member === "function" || (refKind !== undefined && name === "form")) {
      continue;
    }

    if (member !== undefined && member !== null) {
      found[snakeCase(name)] = neutral(member);
    }
  }

  return found;
}
