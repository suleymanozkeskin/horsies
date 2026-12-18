// Runtime `h.*` schema system: validation, canonical JSON serialization/deserialization,
// stored-value codec header handling (0x00 plain / 0x01 encoded), and StoredValueTypeCheck.

import { makeDeclaredError, makeOutcome } from "../api/outcomes.ts";
import type { OutcomeLedger } from "../api/outcomes.ts";
import { makeWorkflowRunIdFromWire, makeWorkflowRunRef, UTF8_DECODER, UTF8_ENCODER } from "./ids.ts";
import { HorsiesDefect } from "./results.ts";
import { brand } from "./types.ts";
import type {
  AnyErrorDefinition,
  CallName,
  BuiltInCode,
  Completed,
  NodeSkipped,
  NotCompleted,
  ReasonSubject,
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
  ErrorDefinition,
  ErrorOf,
  NodeOutcome,
  RunEndHookInput,
  Schema,
  Signature,
  StepEndHookInput,
  TaskDefinition,
  ValueCodec,
  WorkflowFailureCause,
  hApi,
} from "./types.ts";

const CODEC_HEADER_PLAIN = 0x00;
const CODEC_HEADER_ENCODED = 0x01;

export type SchemaKind =
  | { readonly tag: "string" }
  | { readonly tag: "int" }
  | { readonly tag: "float" }
  | { readonly tag: "bool" }
  | { readonly tag: "date" }
  | { readonly tag: "none" }
  | { readonly tag: "array"; readonly item: SchemaInternal<unknown> }
  | { readonly tag: "optional"; readonly inner: SchemaInternal<unknown> }
  | { readonly tag: "enum"; readonly values: readonly string[] }
  | { readonly tag: "object"; readonly fields: Readonly<Record<string, SchemaInternal<unknown>>> }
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
  | { readonly kind: "VALUE_DOES_NOT_FIT"; readonly path: string; readonly expected: string; readonly message: string }
  | { readonly kind: "MEMBER_MISSING"; readonly path: string; readonly member: string; readonly message: string }
  | { readonly kind: "BYTES_NOT_JSON"; readonly message: string }
  | { readonly kind: "HOOK_INPUT_MALFORMED"; readonly message: string };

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

/** Validate and normalize a JS value against a `Schema`, returning a JSON-serializable plain value. */
export function toWireJsonValue(schema: Schema<unknown>, value: unknown, path = "$"): SchemaResult<unknown> {
  const kind = asSchemaInternal(schema)._kind;

  switch (kind.tag) {
    case "string":
      return typeof value === "string" ? schemaOk(value) : doesNotFit(path, "string");
    case "int":
      return typeof value === "number" && Number.isSafeInteger(value) ? schemaOk(value) : doesNotFit(path, "safe integer");
    case "float":
      return typeof value === "number" && Number.isFinite(value) ? schemaOk(value) : doesNotFit(path, "finite number");
    case "bool":
      return typeof value === "boolean" ? schemaOk(value) : doesNotFit(path, "boolean");
    case "date":
      if (value instanceof Date) {
        return Number.isNaN(value.getTime()) ? doesNotFit(path, "valid Date") : schemaOk(value.toISOString());
      }

      if (typeof value === "string" && INSTANT_TEXT.test(value) && !Number.isNaN(Date.parse(value))) {
        return schemaOk(new Date(value).toISOString());
      }

      return doesNotFit(path, "Date");
    case "none":
      return value === null ? schemaOk(null) : doesNotFit(path, "null");
    case "optional":
      return value === undefined ? schemaOk(null) : toWireJsonValue(kind.inner, value, path);
    case "enum":
      if (typeof value !== "string" || !kind.values.includes(value)) {
        return doesNotFit(path, `one of ${kind.values.join(", ")}, got ${JSON.stringify(value)}`);
      }

      return schemaOk(value);
    case "array": {
      if (!Array.isArray(value)) {
        return doesNotFit(path, "array");
      }

      const items: unknown[] = [];

      for (const [idx, item] of value.entries()) {
        const normalized = toWireJsonValue(kind.item, item, `${path}[${idx}]`);

        if (!normalized.ok) {
          return normalized;
        }

        items.push(normalized.value);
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

      for (const [key, fieldSchema] of Object.entries(kind.fields)) {
        const fieldVal = record[key];

        if (fieldVal === undefined && fieldSchema._kind.tag === "optional") {
          continue;
        }

        const normalized = toWireJsonValue(fieldSchema, fieldVal, `${path}.${key}`);

        if (!normalized.ok) {
          return normalized;
        }

        out[key] = normalized.value;
      }

      for (const [key, member] of Object.entries(record)) {
        if (member !== undefined && !Object.hasOwn(kind.fields, key)) {
          return doesNotFit(`${path}.${key}`, `no member: the schema names ${Object.keys(kind.fields).join(", ") || "no members"}`);
        }
      }

      return schemaOk(out);
    }

    case "nodeOutcome":
    case "runEndHookInput":
    case "stepEndHookInput":
      return schemaOk(value);
  }
}

/** Validate and revive a parsed JSON value into its typed JS representation (reviving `Date`, `NodeOutcome`, etc.). */
export function fromWireJsonValue<T>(schema: Schema<T>, raw: unknown, path = "$"): SchemaResult<T> {
  const kind = asSchemaInternal(schema)._kind;

  switch (kind.tag) {
    case "string":
      // SAFETY: the runtime check and the wire contract guarantee the narrowed type.
      return typeof raw === "string" ? schemaOk(raw as T) : doesNotFit(path, "string");
    case "int":
      // SAFETY: the runtime check and the wire contract guarantee the narrowed type.
      // The text `-0` is the number 0: adding 0 turns -0 into 0.
      return typeof raw === "number" && Number.isSafeInteger(raw) ? schemaOk((raw + 0) as T) : doesNotFit(path, "safe integer");
    case "float":
      // SAFETY: the runtime check and the wire contract guarantee the narrowed type.
      return typeof raw === "number" && Number.isFinite(raw) ? schemaOk(raw as T) : doesNotFit(path, "finite number");
    case "bool":
      // SAFETY: the runtime check and the wire contract guarantee the narrowed type.
      return typeof raw === "boolean" ? schemaOk(raw as T) : doesNotFit(path, "boolean");
    case "date": {
      if (raw instanceof Date) {
        // SAFETY: the runtime check and the wire contract guarantee the narrowed type.
        return schemaOk(raw as T);
      }

      if (typeof raw === "string") {
        const ms = Date.parse(raw);

        if (!Number.isNaN(ms)) {
          // SAFETY: the runtime check and the wire contract guarantee the narrowed type.
          return schemaOk(new Date(ms) as T);
        }
      }

      return doesNotFit(path, "ISO date string");
    }

    case "none":
      // SAFETY: the runtime check and the wire contract guarantee the narrowed type.
      return raw === null || raw === undefined ? schemaOk(null as T) : doesNotFit(path, "null");
    case "optional":
      if (raw === null || raw === undefined) {
        // SAFETY: the runtime check and the wire contract guarantee the narrowed type.
        return schemaOk(undefined as T);
      }

      // SAFETY: the inner schema of an optional schema gives the value type of the schema.
      return fromWireJsonValue(kind.inner, raw, path) as SchemaResult<T>;
    case "enum":
      // SAFETY: the runtime check and the wire contract guarantee the narrowed type.
      return typeof raw === "string" && kind.values.includes(raw)
        ? schemaOk(raw as T)
        : doesNotFit(path, `one of ${kind.values.join(", ")}`);
    case "array": {
      if (!Array.isArray(raw)) {
        return doesNotFit(path, "array");
      }

      const items: unknown[] = [];

      for (const [idx, item] of raw.entries()) {
        const revived = fromWireJsonValue(kind.item, item, `${path}[${idx}]`);

        if (!revived.ok) {
          return revived;
        }

        items.push(revived.value);
      }

      // SAFETY: the runtime check and the wire contract guarantee the narrowed type.
      return schemaOk(items as T);
    }

    case "object": {
      if (raw === null || typeof raw !== "object" || Array.isArray(raw)) {
        return doesNotFit(path, "object");
      }

      // SAFETY: the check above guarantees a plain object.
      const record = raw as Record<string, unknown>;
      const out: Record<string, unknown> = {};

      for (const [key, fieldSchema] of Object.entries(kind.fields)) {
        if (!Object.hasOwn(record, key) || record[key] === undefined) {
          if (fieldSchema._kind.tag === "optional") {
            continue;
          }

          return memberMissing(path, key);
        }

        const revived = fromWireJsonValue(fieldSchema, record[key], `${path}.${key}`);

        if (!revived.ok) {
          return revived;
        }

        out[key] = revived.value;
      }

      // SAFETY: the runtime check and the wire contract guarantee the narrowed type.
      return schemaOk(out as T);
    }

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

/** A text that names an instant: a date, a time and an offset (`Z` or `+hh:mm`); a text with no offset has no instant. */
const INSTANT_TEXT = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:Z|[+-]\d{2}:\d{2})$/u;

/** Encode a typed value to plain canonical UTF-8 JSON bytes, or name why the value does not fit the schema. */
export function encodeSchemaBytes<T>(schema: Schema<T>, value: T): SchemaResult<Uint8Array> {
  const normalized = toWireJsonValue(schema, value);

  if (!normalized.ok) {
    return normalized;
  }

  return schemaOk(UTF8_ENCODER.encode(JSON.stringify(normalized.value)));
}

/** Decode plain UTF-8 JSON bytes into a typed value validated against `schema`, or name why the bytes do not fit. */
export function decodeSchemaBytes<T>(schema: Schema<T>, bytes: Uint8Array): SchemaResult<T> {
  const text = UTF8_DECODER.decode(bytes);
  let parsed: unknown;

  try {
    parsed = JSON.parse(text);
  } catch (error) {
    return schemaFailed({ kind: "BYTES_NOT_JSON", message: error instanceof Error ? error.message : String(error) });
  }

  return fromWireJsonValue(schema, parsed);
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

/** A run-end reason of horsies (`SYSTEM_FAILURE`, `CANCELLED`, `DEADLINE_PASSED`) with the fields that every reason has.
 * `call`: the call that read the end (`STEP` by default). */
export function endReason<K extends "SYSTEM_FAILURE" | "CANCELLED" | "DEADLINE_PASSED", C extends string>(
  kind: K,
  code: C,
  detail: string,
  endedAt: Date,
  call: CallName = "STEP",
): { readonly kind: K; readonly code: C; readonly retry: "NEVER"; readonly subject: ReasonSubject; readonly detail: string; readonly endedAt: Date } {
  return { kind, code, retry: "NEVER", subject: endReasonSubject(call), detail, endedAt };
}

/** `NOT_COMPLETED` with `reason`, for a step, node or run that ended with no output and no declared error. */
export function notCompleted<Why extends RunEndReason>(reason: Why, ledger?: OutcomeLedger): NotCompleted<Why> {
  return makeOutcome("NOT_COMPLETED", { reason }, ledger, "ctx.step");
}

/** `COMPLETED` with `value`. */
export function completed<T>(value: T): Completed<T> {
  return makeOutcome("COMPLETED", { value }, undefined, "completed");
}

/**
 * Revive a declared error, or a built-in failure, from its wire representation. A declared error is a flat object
 * (`kind` is its code). Any other code gives `NOT_COMPLETED` with a `SYSTEM_FAILURE` of that code that ended at
 * `endedAt`.
 */
export function reviveDeclaredOrSystemError(
  code: string,
  message: string,
  rawData: unknown,
  declaredErrors: readonly AnyErrorDefinition[],
  endedAt: Date | undefined,
  ledger?: OutcomeLedger,
  call: CallName = "STEP",
): SchemaResult<unknown> {
  for (const errDef of declaredErrors) {
    if (errDef.code === code) {
      const schema = (/* SAFETY: runtime check and wire contract guarantee this narrowed type. */ errDef as unknown as { readonly _dataSchema?: Schema<unknown> | undefined })._dataSchema;
      const subject = `${call} (declared error ${code})`;

      if (schema !== undefined && rawData !== undefined && rawData !== null) {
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

  if (endedAt === undefined) {
    throw new HorsiesDefect("reviveDeclaredOrSystemError", `core gave no ended_at for the failure ${code} (${message})`);
  }

  // SAFETY: the core writes only catalog codes for a failure that is not declared.
  return schemaOk(notCompleted(endReason("SYSTEM_FAILURE", code as BuiltInCode | WorkflowFailureCause, message, endedAt, call), ledger));
}

/** Ended facts of a failed or cancelled step, as the core gives them (each can be absent). */
export interface EndedFacts {
  readonly endedAt: Date | undefined;
  readonly cancelCause: CancelCause | undefined;
  readonly deadlineCause: DeadlineCause | undefined;
}

function requireEndedAt(site: string, what: string, facts: EndedFacts): Date {
  if (facts.endedAt === undefined) {
    throw new HorsiesDefect(site, `core gave no ended_at for ${what}`);
  }

  return facts.endedAt;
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
): NotCompleted<Cancelled | DeadlinePassed> {
  const endedAt = requireEndedAt(site, "a cancelled step", facts);

  if (facts.deadlineCause !== undefined) {
    return notCompleted(endReason("DEADLINE_PASSED", facts.deadlineCause, "the deadline passed", endedAt), ledger);
  }

  if (facts.cancelCause !== undefined) {
    return notCompleted(endReason("CANCELLED", facts.cancelCause, "the step was cancelled", endedAt), ledger);
  }

  throw new HorsiesDefect(site, "core gave neither cancel_cause nor deadline_cause for a cancelled step");
}

/**
 * Revive a failed step from its error and ended facts. A declared error is
 * returned as declared. A cancel or deadline cause makes it `CANCELLED` or
 * `DEADLINE_PASSED`. Any other code is a `SYSTEM_FAILURE`; it needs `endedAt`.
 */
export function reviveFailedStep(
  site: string,
  code: string,
  message: string,
  rawData: unknown,
  declaredErrors: readonly AnyErrorDefinition[],
  facts: EndedFacts,
  ledger?: OutcomeLedger,
): SchemaResult<unknown> {
  if (declaredErrors.some((errDef) => errDef.code === code)) {
    return reviveDeclaredOrSystemError(code, message, rawData, declaredErrors, facts.endedAt, ledger);
  }

  if (facts.cancelCause !== undefined || facts.deadlineCause !== undefined) {
    return schemaOk(reviveCancelledStep(site, facts, ledger));
  }

  // SAFETY: the core writes only catalog codes for a failure that is not declared.
  const failure = endReason("SYSTEM_FAILURE", code as BuiltInCode | WorkflowFailureCause, message, requireEndedAt(site, `a failed step (${code})`, facts));

  return schemaOk(notCompleted(failure, ledger));
}

function parseDateOpt(raw: unknown): Date {
  if (raw instanceof Date) {
    return raw;
  }

  if (typeof raw === "string") {
    const ms = Date.parse(raw);

    if (!Number.isNaN(ms)) {
      return new Date(ms);
    }
  }

  if (typeof raw === "number") {
    return new Date(raw > MICROSECOND_TIMESTAMP_THRESHOLD ? Math.trunc(raw / 1_000) : raw);
  }

  return new Date(0);
}

function nodeEndedFacts(obj: Record<string, unknown>): EndedFacts {
  const rawEndedAt = obj["ended_at"] ?? obj["endedAt"];
  const parsedMs = typeof rawEndedAt === "string" ? Date.parse(rawEndedAt) : Number.NaN;
  const rawCancel = obj["cancel_cause"];
  const rawDeadline = obj["deadline_cause"];

  return {
    endedAt: Number.isNaN(parsedMs) ? undefined : new Date(parsedMs),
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

  if (code !== "END_JOIN_NOT_MET" || data === null || typeof data !== "object" || Array.isArray(data) || facts.endedAt === undefined) {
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
    subject: endReasonSubject("WAIT"),
    detail: "every node ended and the completion join did not hold",
    notCompleted: ids.map(String),
    total,
    endedAt: facts.endedAt,
  };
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
    const value = fromWireJsonValue(outputSchema, obj["value"] ?? obj["output"]);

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
    return schemaOk(notCompleted(endReason("DEADLINE_PASSED", rawCause as DeadlineCause, "the deadline passed", parseDateOpt(rawEndedAt))));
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
    const unmetNodes = Array.isArray(rawNotCompleted) ? rawNotCompleted.map(String) : [];
    const total = typeof obj["total"] === "number" ? obj["total"] : unmetNodes.length;

    const joinNotMet: EndJoinNotMet = {
      kind: "END_JOIN_NOT_MET",
      code: "END_JOIN_NOT_MET",
      retry: "NEVER",
      subject: endReasonSubject("WAIT"),
      detail: "every node ended and the completion join did not hold",
      notCompleted: unmetNodes,
      total,
      endedAt: parseDateOpt(rawEndedAt),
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
      releasedAt: parseDateOpt(releasedAt),
    };

    // SAFETY: a released child step is a reason of the outcome of a child workflow node.
    return schemaOk(notCompleted(released));
  }

  if (kind === "ERR" || kind === "FAILED" || kind === "SYSTEM_FAILURE" || kind === "DECLARED_ERROR") {
    const code = String(obj["error_code"] ?? obj["errorCode"] ?? obj["code"] ?? "UNHANDLED_EXCEPTION");
    const message = String(obj["error_message"] ?? obj["errorMessage"] ?? obj["message"] ?? "");
    const unmet = endJoinNotMetOfErrorObject(code, obj);

    if (unmet !== undefined) {
      return schemaOk(notCompleted(unmet));
    }

    // SAFETY: declared/system error union matches the validated error payload.
    return reviveFailedStep(
      "h.nodeOutcome",
      code,
      message,
      obj["error_data"] ?? obj["errorData"] ?? obj["data"],
      errors,
      nodeEndedFacts(obj),
    ) as SchemaResult<RevivedOutcome>;
  }

  // Already a declared error object `{ kind: "DECLINED", ... }`
  // SAFETY: declared/system error union matches the validated error payload.
  // SAFETY: a declared error or a built-in failure is an outcome that has a `kind`.
  return reviveDeclaredOrSystemError(rawKind, String(obj["message"] ?? ""), obj, errors, nodeEndedFacts(obj).endedAt) as SchemaResult<RevivedOutcome>;
}

/** A revived outcome of a run, step or node: `COMPLETED`, a declared error, or `NOT_COMPLETED`. */
interface RevivedOutcome {
  readonly kind: string;
  readonly reason?: { readonly kind: string };
}

function deriveRunEndKind(end: RevivedOutcome, rawKind: unknown): "COMPLETED" | "FAILED" | "CANCELLED" | "DEADLINE_PASSED" {
  if (rawKind === "COMPLETED" || rawKind === "FAILED" || rawKind === "CANCELLED" || rawKind === "DEADLINE_PASSED") {
    return rawKind;
  }

  if (end.kind === "COMPLETED") {
    return "COMPLETED";
  }

  if (end.kind !== "NOT_COMPLETED") {
    return "FAILED";
  }

  switch (end.reason?.kind) {
    case "CANCELLED":
      return "CANCELLED";
    case "DEADLINE_PASSED":
      return "DEADLINE_PASSED";
    default:
      return "FAILED";
  }
}

/**
 * A wire timestamp above this number is read as epoch microseconds, one at or below it as epoch milliseconds. The
 * core states the unit of every timestamp, so this is a guess that stands in for a fact.
 */
const MICROSECOND_TIMESTAMP_THRESHOLD = 1e13;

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
        error_message: storedOutcome["message"] ?? "",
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
            error_message: endCause["reason"] ?? "",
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

  const endKind = deriveRunEndKind(outcome.value, obj["end_kind"]);

  return schemaOk({
    // SAFETY: a hook of a durable function and a hook of a graph take the same input; the form is not stored in it.
    run: makeWorkflowRunRef(
      makeWorkflowRunIdFromWire(runId.value),
      { name: workflowName.value, version: workflowVersion },
      true,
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
        releasedAt: parseDateOpt(obj["ended_at"]),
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
    endKind: deriveRunEndKind(outcome.value, undefined),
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
function nodeOutcomeSchema(target: unknown): Schema<unknown> {
  const sig = extractSignatureFromTarget(target);

  return makeSchema({
    tag: "nodeOutcome",
    outputSchema: sig.output,
    errors: sig.errors,
  });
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
  date(): Schema<Date> {
    return makeSchema<Date>({ tag: "date" });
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

    return makeSchema({ tag: "object", fields: Object.freeze(internalFields) });
  },
  nodeOutcome: nodeOutcomeSchema,
  runEndHookInput: runEndHookInputSchema,
  stepEndHookInput: stepEndHookInputSchema,
});

// Keep ErrorDefinition imported cleanly for type checking.
export type _ErrorDefRef<C extends string, D> = ErrorDefinition<C, D>;
