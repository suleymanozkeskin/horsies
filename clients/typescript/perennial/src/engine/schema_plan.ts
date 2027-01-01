// The read of a stored value through the type plan of the core.
//
// 1. The core checks the bytes against the schema in one pass (`NativeTypePlan`). It names each place that `JSON.parse` does
//    not keep: an integer outside the safe range, `-0`, a float such as `7.0`, and the order of keys such as `"10"`.
// 2. `JSON.parse` of the runtime reads the text, a long one in ranges (`parse_ranges.ts`).
// 3. The read sets each named place to what the text states (`parse_hazards.ts`). Then it gives each value that JSON has no type for its own
//    form, such as an instant (`schema_plan_revive.ts`). A schema with no such value needs no walk.
//
// The members of a read object stand in the order of its schema. The client writes them in that order, so `JSON.parse`
// gives it. The core names a text with another order, and only the read of such a text builds each object again.
//
// - The plan of a schema is made at its first read. So an import of the package and a declared schema load no addon.
// - A refusal of the core names the node of the plan, and the text of the failure comes from the schema of that node.

import { getAddon } from "./bridge.ts";
import type {
  NativeCheckPassed,
  NativePackedCheckResult,
  NativeStrictJsonRefusal,
  NativeTypePlanHandle,
  NativeTypeRefusal,
} from "./bridge.ts";
import { PerennialDefect } from "../defect.ts";
import { encodedValueDefect, UTF8_DECODER } from "./ids.ts";
import { MAX_STORED_INTEGER_DIGITS, MAX_STORED_JSON_DEPTH, parseJsonTextInPieces } from "./json_text.ts";
import type { JsonParse } from "./json_text.ts";
import { repairedInPieces } from "./parse_hazards.ts";
import { parseInRanges } from "./parse_ranges.ts";
import { WalkWork, atOnce } from "./pieces.ts";
import type { Pieces } from "./pieces.ts";
import { compileSchemaPlan } from "./schema_plan_compile.ts";
import type { CompiledSchemaPlan, RevivalPlan } from "./schema_plan_compile.ts";
import { Revival } from "./schema_plan_revive.ts";
import type { ReviveEnvelope } from "./schema_plan_revive.ts";
import type { SchemaFailure, SchemaInternal, SchemaResult } from "./schema.ts";

/** A read of fewer bytes than this runs in one piece (below about 0.5 ms). A longer one pauses, and no piece of it gives
 * `JSON.parse` more text than this. */
export const STEPPER_MIN_BYTES = 65_536;

/** The splits of a text that has none. */
const NO_SPLITS = new Uint32Array();

/** The most time that one step of the core check takes before a pause (5 ms), as `WALK_PAUSES_AFTER_MS` for a walk. */
const STEPPER_BUDGET_US = 5_000;

const planCache = new WeakMap<SchemaInternal<unknown>, CompiledSchemaPlan>();
let anyStoredJsonPlan: NativeTypePlanHandle | null = null;

/** The plan of `schema`, compiled at its first read. */
function planOf(schema: SchemaInternal<unknown>): CompiledSchemaPlan {
  const cached = planCache.get(schema);

  if (cached !== undefined) {
    return cached;
  }

  const compiled = compileSchemaPlan(schema);

  planCache.set(schema, compiled);

  return compiled;
}

function getAnyStoredJsonPlan(): NativeTypePlanHandle {
  if (anyStoredJsonPlan === null) {
    anyStoredJsonPlan = getAddon().NativeTypePlan.compile('{"root":0,"nodes":[{"kind":"any"}]}');
  }

  return anyStoredJsonPlan;
}

// ----------------------------------------------------------------------------------------------------------------
// The failure that a refusal of the core is for the caller
// ----------------------------------------------------------------------------------------------------------------

function charOffsetAt(bytes: Uint8Array, byteOffset: number): number {
  const clamped = Math.max(0, Math.min(byteOffset, bytes.byteLength));

  return UTF8_DECODER.decode(bytes.subarray(0, clamped)).length;
}

function tsPathOf(rawPath: string): string {
  if (rawPath.length === 0) {
    return "$";
  }

  return rawPath.startsWith("[") ? `$${rawPath}` : `$.${rawPath}`;
}

function noMemberTextOf(fields: Readonly<Record<string, unknown>>): string {
  return `no member: the schema names ${Object.keys(fields).join(", ") || "no members"}`;
}

function expectedTextOf(schema: SchemaInternal<unknown>): string {
  const kind = schema._kind;

  switch (kind.tag) {
    case "string":
      return "string";
    case "int":
      return "safe integer";
    case "int64":
      return "64-bit integer";
    case "float":
      return "finite number";
    case "bool":
      return "boolean";
    case "none":
      return "null";
    case "instant":
      return "ISO 8601 instant with an offset, years 1 to 9999";
    case "plainDate":
      return "ISO 8601 date (YYYY-MM-DD)";
    case "plainTime":
      return "ISO 8601 time with no offset";
    case "plainDateTime":
      return "ISO 8601 date and time with no offset";
    case "bytes":
      return "base64 text";
    case "uuid":
      return "uuid text";
    case "decimal":
      return "decimal text";
    case "enum":
      return `one of ${kind.values.join(", ")}`;
    case "intEnum":
      return `one of ${kind.values.join(", ")}`;
    case "array":
      return "array";
    case "map":
    case "object":
    case "nodeOutcome":
    case "runEndHookInput":
    case "stepEndHookInput":
      return "object";
    case "union":
      return "one of the union members";
    case "optional":
      return expectedTextOf(kind.inner);
    case "recursive":
      return expectedTextOf(kind.recursion.body);
    case "json":
      return "JSON value";
  }
}

function* strictJsonMessage(bytes: Uint8Array, refusal: NativeStrictJsonRefusal, work: WalkWork): Pieces<string> {
  switch (refusal.code) {
    case "NOT_UTF8":
      return encodedValueDefect(bytes)?.cause ?? refusal.reason;
    case "TOO_DEEP":
      return `JSON text is nested deeper than ${String(MAX_STORED_JSON_DEPTH)} levels`;
    case "INTEGER_TOO_LONG":
      return `JSON integer has more than ${String(MAX_STORED_INTEGER_DIGITS)} digits`;
    case "NON_FINITE_FLOAT":
      return "JSON number is outside the finite binary64 range";
    case "LONE_SURROGATE":
      return "JSON string holds a lone surrogate";
    case "NON_STANDARD_CONSTANT":
    case "ENGINE_KEY":
      return refusal.reason;
    case "DUPLICATE_KEY":
      return `a repeated member name at character ${String(charOffsetAt(bytes, refusal.byteOffset))}`;
    case "BYTES_NOT_JSON": {
      if (bytes.byteLength === 0) {
        return "the text is empty";
      }

      // The strict reader of the client names the fault by its character.
      const detail = yield* parseJsonTextInPieces(UTF8_DECODER.decode(bytes), work);

      return detail.ok ? refusal.reason : detail.message;
    }
  }
}

/** Whether the text is strict JSON and only its type was refused. */
function isTypeRefusal(refusal: NativeStrictJsonRefusal | NativeTypeRefusal): refusal is NativeTypeRefusal {
  return "nodeId" in refusal;
}

/** The schema that the node `nodeId` of the plan was made from. */
function schemaOfNode(plan: CompiledSchemaPlan, nodeId: number): SchemaInternal<unknown> {
  const schema = plan.nodeSchemas[nodeId];

  if (schema === undefined) {
    throw new PerennialDefect("the core check of a stored value", `it refused at node ${String(nodeId)}, which the plan does not have`);
  }

  return schema;
}

function doesNotFit(path: string, expected: string): SchemaFailure {
  return { kind: "VALUE_DOES_NOT_FIT", path, expected, message: `${path}: expected ${expected}` };
}

function typeFailure(plan: CompiledSchemaPlan, refusal: NativeTypeRefusal): SchemaFailure {
  const path = tsPathOf(refusal.path);
  const schema = schemaOfNode(plan, refusal.nodeId);

  switch (refusal.code) {
    case "MEMBER_MISSING":
      return {
        kind: "MEMBER_MISSING",
        path,
        member: refusal.member,
        message: `${path}.${refusal.member}: missing required field`,
      };
    case "MEMBER_NOT_IN_TYPE":
      if (schema._kind.tag !== "object") {
        throw new PerennialDefect("the core check of a stored value", `it refused a member of a ${schema._kind.tag}, which has none`);
      }

      return doesNotFit(path, noMemberTextOf(schema._kind.fields));
    case "NO_UNION_BRANCH":
      return doesNotFit(path, refusal.ambiguous ? "exactly one of the union members" : "one of the union members");
    case "WRONG_KIND":
      return doesNotFit(path, schema._kind.tag === "union" ? "object" : expectedTextOf(schema));
    case "VALUE_REFUSED":
      return doesNotFit(path, expectedTextOf(schema));
  }
}

function* checkFailure(
  plan: CompiledSchemaPlan,
  bytes: Uint8Array,
  refusal: NativeStrictJsonRefusal | NativeTypeRefusal,
  work: WalkWork,
): Pieces<SchemaFailure> {
  return isTypeRefusal(refusal)
    ? typeFailure(plan, refusal)
    : { kind: "BYTES_NOT_JSON", message: yield* strictJsonMessage(bytes, refusal, work) };
}

/** The answer of the addon for `call`. The addon refuses bytes in the memory of a `SharedArrayBuffer`: only a value codec of
 * the app can give them. */
function checkedBy<T>(call: () => T): T {
  try {
    return call();
  } catch (error) {
    throw new PerennialDefect("the core check of a stored value", error instanceof Error ? error.message : String(error));
  }
}

/** `parsed` with each value that `JSON.parse` does not keep set to what the text states. */
function* patchedInPieces(parsed: unknown, bytes: Uint8Array, check: NativeCheckPassed, work: WalkWork): Pieces<unknown> {
  return check.hazardsBuf === undefined
    ? parsed
    : yield* repairedInPieces(parsed, bytes, check.hazardsBuf, check.pathKeys ?? [], work);
}

/** The plan of the read for the member order that `check` found in the text. */
function revivalOf(plan: CompiledSchemaPlan, check: NativeCheckPassed): RevivalPlan {
  return plan.revivalFor(check.otherMemberOrder === undefined ? "OF_SCHEMA" : "ANY");
}

// ----------------------------------------------------------------------------------------------------------------
// The reads that `schema.ts` offers
// ----------------------------------------------------------------------------------------------------------------

/** The value of `bytes` under `schema`, or why they do not fit. In one piece. */
export function decodeSchemaBytesNative<T>(
  schema: SchemaInternal<T>,
  bytes: Uint8Array,
  reviveEnvelope: ReviveEnvelope,
): SchemaResult<T> {
  const plan = planOf(schema);
  const check = checkedBy(() => plan.nativePlan.checkBytesPacked(bytes, "stored", false));

  if (!check.ok) {
    return { ok: false, error: atOnce(checkFailure(plan, bytes, check, new WalkWork(undefined))) };
  }

  const parsed: unknown = JSON.parse(UTF8_DECODER.decode(bytes));

  const patched =
    check.hazardsBuf === undefined
      ? parsed
      : atOnce(patchedInPieces(parsed, bytes, check, new WalkWork(undefined)));

  const revivalPlan = revivalOf(plan, check);

  if (!revivalPlan.changesValue) {
    // SAFETY: the core checked the value against `schema`, and `JSON.parse` gave each part its own form.
    return { ok: true, value: patched as T };
  }

  const revival = new Revival(revivalPlan, patched, reviveEnvelope);

  revival.run(null);

  // SAFETY: the core checked the value against `schema`, and the read gave each part its own form.
  return revival.result as SchemaResult<T>;
}

/** `decodeSchemaBytesNative` in pieces. A text of `STEPPER_MIN_BYTES` or more pauses, so that the event loop turns. Nothing
 * writes `bytes` until the read ends: a caller gives bytes that the core made, and never the buffer of a value codec. */
export function* decodeInPiecesNative<T>(
  schema: SchemaInternal<T>,
  bytes: Uint8Array,
  reviveEnvelope: ReviveEnvelope,
): Pieces<SchemaResult<T>> {
  if (bytes.byteLength < STEPPER_MIN_BYTES) {
    return decodeSchemaBytesNative(schema, bytes, reviveEnvelope);
  }

  const plan = planOf(schema);
  const stepper = plan.nativePlan.startCheckPacked(bytes.byteLength, STEPPER_MIN_BYTES, "stored", false);
  const step = (): NativePackedCheckResult | null => stepper.step(bytes, STEPPER_BUDGET_US);
  let check = checkedBy(step);

  while (check === null) {
    yield;
    check = checkedBy(step);
  }

  yield;

  const work = new WalkWork(undefined);

  if (!check.ok) {
    return { ok: false, error: yield* checkFailure(plan, bytes, check, work) };
  }

  const parsed = yield* parseInRanges(bytes, check.splits ?? NO_SPLITS, check.pathKeys ?? [], STEPPER_MIN_BYTES);

  yield;
  work.goesOn();

  const patched = yield* patchedInPieces(parsed, bytes, check, work);

  const revivalPlan = revivalOf(plan, check);

  if (!revivalPlan.changesValue) {
    // SAFETY: the core checked the value against `schema`, and `JSON.parse` gave each part its own form.
    return { ok: true, value: patched as T };
  }

  const revival = new Revival(revivalPlan, patched, reviveEnvelope);

  while (revival.run(work) === "PAUSED") {
    yield;
    work.goesOn();
  }

  // SAFETY: the core checked the value against `schema`, and the read gave each part its own form.
  return revival.result as SchemaResult<T>;
}

/** The parsed JSON of `bytes`, with each large integer, each float such as `7.0` and the key order that the text states. */
export function parseStoredJsonNative(bytes: Uint8Array): JsonParse {
  const plan = getAnyStoredJsonPlan();
  const check = checkedBy(() => plan.checkBytesPacked(bytes, "stored", true));

  if (!check.ok) {
    if (isTypeRefusal(check)) {
      throw new PerennialDefect("the core check of any stored JSON", `it refused the text for its type: ${check.code}`);
    }

    return { ok: false, message: atOnce(strictJsonMessage(bytes, check, new WalkWork(undefined))) };
  }

  const parsed: unknown = JSON.parse(UTF8_DECODER.decode(bytes));

  const value =
    check.hazardsBuf === undefined
      ? parsed
      : atOnce(patchedInPieces(parsed, bytes, check, new WalkWork(undefined)));

  return { ok: true, value };
}
