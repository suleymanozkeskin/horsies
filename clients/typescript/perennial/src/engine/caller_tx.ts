// Caller transactions (`CallerTransaction`, `OutboxTransaction`) and
// database-step caller transaction adapter (`inDatabaseStep`).

import { randomUUID } from "node:crypto";

import type { WireCall } from "../_catalog/wire_common.ts";
import {
  decodeRerunTaskRunInCallerAnswer,
  decodeRerunWorkflowRunInCallerAnswer,
  decodeSendTaskBatchInCallerAnswer,
  decodeSendTaskInCallerAnswer,
  decodeSignalOrStartWorkflowInCallerAnswer,
  decodeSignalWorkflowInCallerAnswer,
  decodeStartWorkflowBatchInCallerAnswer,
  decodeStartWorkflowInCallerAnswer,
  encodeRerunTaskRunInCaller,
  encodeRerunWorkflowRunInCaller,
  encodeSendTaskBatchInCaller,
  encodeSendTaskInCaller,
  encodeSignalOrStartWorkflowInCaller,
  encodeSignalWorkflowInCaller,
  encodeStartWorkflowBatchInCaller,
  encodeStartWorkflowInCaller,
} from "../_catalog/wire_ops.ts";
import type {
  SendTaskInCallerReqCallItem,
  SendTaskInCallerReqCallItemDeadline,
  SendTaskInCallerReqCallItemDue,
  SendTaskInCallerReqCallItemKey,
  SendTaskInCallerReqCallItemRetention,
  StartWorkflowInCallerReqCallItem,
  StartWorkflowInCallerReqCallItemDeadline,
} from "../_catalog/wire_ops.ts";
import { unwrapAsyncAtOnce, wrapNativeCallback } from "./bridge.ts";
import { sendTrace } from "./trace_context.ts";
import type {
  NativeCallerAnswer,
  NativeCallerCell,
  NativeCallerColumn,
  NativeCallerParam,
  NativeCallerStatement,
  NativeCommandCount,
  NativeCoreClient,
  NativeCoreStepTx,
  NativeStepCell,
  NativeStepOutcome,
  NativeStepParam,
  NativeWireReply,
} from "./bridge.ts";
import type {
  DefinitionsInternal,
  DurableFunctionDefinitionInternal,
  GraphDefinitionInternal,
  SignalDefinitionInternal,
  TaskDefinitionInternal,
} from "./definitions.ts";
import {
  factsDefinitionOf,
  knownTaskName,
  knownWorkflowName,
  knownWorkflowVersion,
  makeTaskRunIdFromUuid,
  makeTaskRunRef,
  makeWorkflowRunIdFromUuid,
  makeWorkflowRunRef,
  runRefFactsOf,
  taskRunIdToUuid,
  UTF8_ENCODER,
  workflowRunIdToUuid,
} from "./ids.ts";
import { heldRunsOfWire, heldCallOfAnswer } from "./ids.ts";
import type {
  HeldRunsOf,
  WireHeldCall,
  WireHeldDefinition,
} from "./ids.ts";
import { makeOutcome } from "../api/outcomes.ts";
import type { LedgerSlot } from "../api/outcomes.ts";
import { DatabaseStatementFailed } from "../statement_failure.ts";
import { PerennialDefect, makeBatchItemRefused, makeInvalidCall, refusalFromWireMeta } from "./results.ts";
import { encodeRefusalCode, encodeSchemaBytes, schemaOk } from "./schema.ts";
import type { SchemaResult } from "./schema.ts";
import type {
  AnyRunRef,
  AnyTaskDefinition,
  AnyWorkflowDefinition,
  AnyWorkflowRunRef,
  BatchItemRefused,
  CallName,
  CallerConnection,
  StatementAnswer,
  StatementRefusalCode,
  StepConnection,
  CallerTransaction,
  CallsAfterCommit,
  CallsNow,
  CommandOptions,
  StartBy,
  Definitions,
  DurableRunRef,
  Duration,
  GraphRunRef,
  InvalidCall,
  MaybeCommitted,
  NotCommitted,
  Once,
  OutboxCallsAfterCommit,
  OutboxTransaction,
  OutcomeUnknowable,
  Reason,
  Retention,
  SendOptions,
  SignalDefinition,
  SignalOptions,
  SignalOrStartOptions,
  StartOptions,
  TaskDefinition,
  TaskRunId,
  TaskRunRef,
  TransactionOutcome,
  TransientError,
  TxBeginCommitTransient,
  ValueCodec,
  WorkflowDefinition,
  WorkflowRunId,
  WorkflowRunRef,
} from "./types.ts";
import { callRefusedHere } from "./call_arguments.ts";
import { firstItemRefusal, firstSendOptionRefusal } from "./send_option_checks.ts";
import { KEYED_SEND_KEYS, KEYED_START_KEYS, RERUN_KEYED_KEYS, RERUN_KEYS, SEND_KEYS, SIGNAL_KEYS, SIGNAL_OR_START_KEYS, START_KEYS, unknownOption, OUTBOX_TRANSACTION_KEYS, requireKnownOptions } from "./option_keys.ts";
import type { OutboxTransactionOptions } from "./option_keys.ts";
import { runLimitOrRefusal } from "./run_limit_key.ts";
import { firstTextNotUtf8, onceKeyText } from "./text_utf8.ts";
import { startByFact, matchKeyOnWire, onceFact, retentionFact } from "./definitions.ts";
import { DurationNotWholeMicroseconds, durationToMicros } from "./units.ts";
import { Instant, instantText, isTime, timeToMicros } from "./value_kinds.ts";
import { workflowFormOnWire } from "./wire_convert.ts";

type AnyWorkflowDefInternal =
  | DurableFunctionDefinitionInternal<unknown, unknown, unknown>
  | GraphDefinitionInternal<unknown, unknown>;

type CallerDatabaseTarget =
  | { readonly kind: "engine" }
  | { readonly kind: "app"; readonly name: string };

type CallerWireDispatcher = (call: WireCall) => Promise<NativeWireReply>;

/** How many levels of a driver error the search for its SQLSTATE follows; a code deeper than this is not found. */
const PG_ERROR_SEARCH_DEPTH_MAXIMUM = 4;

const MIN_SAFE_BIGINT = BigInt(Number.MIN_SAFE_INTEGER);
const MAX_SAFE_BIGINT = BigInt(Number.MAX_SAFE_INTEGER);
const SQLSTATE_PATTERN = /^[0-9A-Z]{5}$/;

/** The SQLSTATE class of a connection exception. */
const CONNECTION_EXCEPTION_CLASS = "08";

/** The error codes of a statement whose answer did not come: of the socket and the name lookup of Node, then of
 * postgres.js. */
const CONNECTION_ERROR_CODES: ReadonlySet<string> = new Set([
  "ECONNRESET",
  "ECONNREFUSED",
  "ECONNABORTED",
  "EPIPE",
  "ETIMEDOUT",
  "ENOTCONN",
  "ENOTFOUND",
  "EAI_AGAIN",
  "EHOSTUNREACH",
  "EHOSTDOWN",
  "ENETUNREACH",
  "ENETDOWN",
  "ENETRESET",
  "CONNECTION_ENDED",
  "CONNECTION_CLOSED",
  "CONNECTION_DESTROYED",
  "CONNECT_TIMEOUT",
]);

/** The texts of a statement whose answer did not come, in lower case. An error of node-postgres for its own connection
 * has a text and no code: `not queryable` is a client that is closed or lost its connection, `query read timeout` is
 * the end of `query_timeout`. */
const CONNECTION_ERROR_TEXTS: readonly string[] = [
  "connection terminated",
  "connection closed",
  "connection ended",
  "not queryable",
  "query read timeout",
  "broken pipe",
  "socket hang up",
  "econnreset",
];

// ---- Ref & definition encoding helpers ----

function isWorkflowRunRef(run: AnyRunRef): run is AnyWorkflowRunRef {
  return "form" in run;
}

type AnySignalDefinition = SignalDefinition<string, unknown, unknown>;

function expectedWorkflowNameOfRef(run: WorkflowRunRef<unknown, unknown, unknown>): string | null {
  const known = knownWorkflowName(run);

  if (known !== undefined) {
    return known;
  }

  // SAFETY: the definition of a workflow run ref is the workflow definition that made it, or the name facts of the run.
  const def = runRefFactsOf(run).definition as
    | { readonly name?: string }
    | undefined;

  return def?.name ?? null;
}

/** The ref of the task run `id`, a run of the task of `ref`: typed by the definition of `ref`, or with the name that it
 * has. */
export function taskRefOfSameDefinition<I, O, E>(ref: TaskRunRef<I, O, E>, id: TaskRunId): TaskRunRef<I, O, E> {
  const { definition, isUntyped } = runRefFactsOf(ref);
  // SAFETY: the definition of a run ref is the definition that made it.
  const def = definition as TaskDefinition<I, O, E> | undefined;

  if (def !== undefined && typeof def.ref === "function") {
    return def.ref(id);
  }

  return makeTaskRunRef<I, O, E>(id, definition ?? factsDefinitionOf(ref), isUntyped);
}

/** The ref of the workflow run `id`, a run of the workflow version of `ref`: typed by the definition of `ref`, or with the
 * name, version and form that it has. */
export function workflowRefOfSameDefinition<I, O, E>(
  ref: WorkflowRunRef<I, O, E>,
  id: WorkflowRunId,
): WorkflowRunRef<I, O, E> {
  const { definition, isUntyped } = runRefFactsOf(ref);
  // SAFETY: the definition of a run ref is the definition that made it.
  const def = definition as WorkflowDefinition<I, O, E> | undefined;

  if (def !== undefined && typeof def.ref === "function") {
    return def.ref(id);
  }

  return makeWorkflowRunRef<I, O, E>(id, definition ?? factsDefinitionOf(ref), isUntyped, ref.form);
}

/** The ref of the run `id` that a rerun of `source` makes: typed by the definition of `source`, and of the workflow and the
 * version that the core recorded in the call. The core reruns the version of the source run, and the ref `source` can name
 * another one. A call that records no workflow (a source from an id, in an outbox) gives the names of `source`. */
function workflowRefOfRerun<I, O, E>(source: WorkflowRunRef<I, O, E>, id: WorkflowRunId, recorded: WireHeldDefinition): WorkflowRunRef<I, O, E> {
  const { definition, isUntyped } = runRefFactsOf(source);
  const runsOf = heldRunsOfWire(recorded);

  return makeWorkflowRunRef<I, O, E>(
    id,
    definition ?? factsDefinitionOf(source),
    isUntyped,
    source.form,
    runsOf.kind === "WORKFLOW" ? runsOf : undefined,
  );
}

function encodeRetention(ret: Retention | undefined): SendTaskInCallerReqCallItemRetention | null {
  if (ret === undefined) {
    return null;
  }

  const fact = retentionFact(ret);

  return fact.kind === "FOREVER" ? { kind: "forever" } : { kind: "days", days: fact.days };
}

function encodeDue(delay: Date | Instant | Duration | undefined): SendTaskInCallerReqCallItemDue {
  if (delay === undefined) {
    return { kind: "now" };
  }

  if (isTime(delay)) {
    return { kind: "at", at: timeToMicros(delay) };
  }

  return { kind: "after", delay: durationToMicros(delay, "delay") };
}

function encodeTaskDeadline(startBy: StartBy | undefined): SendTaskInCallerReqCallItemDeadline | null {
  if (startBy === undefined) {
    return null;
  }

  const fact = startByFact(startBy);
  const scope = fact.scope === "BEFORE_EVERY_ATTEMPT" ? "every_attempt" : "first_attempt";

  if (fact.kind === "AT") {
    return { kind: "at", at: timeToMicros(fact.instant), scope };
  }

  return { kind: "after_due", after: durationToMicros(fact.duration, "startBy"), scope };
}

function encodeWorkflowDeadline(deadline: Duration | Date | Instant | undefined): StartWorkflowInCallerReqCallItemDeadline {
  if (deadline === undefined) {
    return { kind: "of_version" };
  }

  if (isTime(deadline)) {
    return { kind: "at", at: timeToMicros(deadline) };
  }

  return { kind: "after_due", after: durationToMicros(deadline, "deadline") };
}

function encodeOnce(key: Once | undefined): SendTaskInCallerReqCallItemKey | null {
  if (key === undefined) {
    return null;
  }

  const fact = onceFact(key);

  return fact.keep.kind === "FOREVER"
    ? { key: fact.key, keep: { kind: "forever" } }
    : { key: fact.key, keep: { kind: "window", keep: durationToMicros(fact.keep.duration, "key.keep") } };
}

// ---- NativeCallerStatement <-> JS PG driver adapter ----

function safeBigIntParam(v: bigint): number | bigint {
  if (v >= MIN_SAFE_BIGINT && v <= MAX_SAFE_BIGINT) {
    return Number(v);
  }

  return v;
}

function toNodeBuffer(bytes: Uint8Array): Uint8Array {
  return Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
}

/** The text form of a PostgreSQL array. Each driver passes a text as it is; a driver that guesses the type of an array
 * from its first item (postgres.js) declares a `bytea[]` parameter as `bytea`. */
function arrayText(items: readonly string[]): string {
  return `{${items.map((item) => `"${item.replace(/[\\"]/gu, "\\$&")}"`).join(",")}}`;
}

/** The text form of a PostgreSQL `bytea[]` parameter in hex form, avoiding per-item regex escaping. */
function byteaArrayText(items: readonly Uint8Array[]): string {
  const parts: string[] = [];

  for (const bytes of items) {
    parts.push(`"\\\\x${Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength).toString("hex")}"`);
  }

  return `{${parts.join(",")}}`;
}

/** The text form of a PostgreSQL integer array parameter. */
function intArrayText(items: readonly bigint[]): string {
  const parts: string[] = [];

  for (const item of items) {
    parts.push(`"${String(item)}"`);
  }

  return `{${parts.join(",")}}`;
}

/** The text form of a PostgreSQL `timestamptz[]` parameter. */
function timestamptzArrayText(items: readonly bigint[]): string {
  const parts: string[] = [];

  for (const item of items) {
    parts.push(`"${timestamptzText(item)}"`);
  }

  return `{${parts.join(",")}}`;
}

/** The `timestamptz` text of a time of the core, with its microseconds (a `Date` has whole milliseconds). */
function timestamptzText(micros: bigint): string {
  return instantText(Instant.fromEpochMicroseconds(micros));
}

export function convertNativeCallerParam(param: NativeCallerParam): unknown {
  if (param.kind.startsWith("NULL:")) {
    return null;
  }

  switch (param.kind) {
    case "BOOL":
      return bridgeSlot(param.boolValue, "boolValue", param.kind);
    case "INT2":
    case "INT4":
      return Number(bridgeSlot(param.intValue, "intValue", param.kind));
    case "INT8":
      return safeBigIntParam(bridgeSlot(param.intValue, "intValue", param.kind));
    case "TEXT":
    case "UUID":
      return bridgeSlot(param.textValue, "textValue", param.kind);
    case "BYTEA":
      return toNodeBuffer(bridgeSlot(param.bytesValue, "bytesValue", param.kind));
    case "TIMESTAMPTZ":
      return timestamptzText(bridgeSlot(param.intValue, "intValue", param.kind));
    case "INT2_ARRAY":
    case "INT4_ARRAY":
    case "INT8_ARRAY":
      return intArrayText(bridgeSlot(param.intArray, "intArray", param.kind));
    case "TEXT_ARRAY":
    case "UUID_ARRAY":
      return arrayText(bridgeSlot(param.textArray, "textArray", param.kind));
    case "BYTEA_ARRAY":
      return byteaArrayText(bridgeSlot(param.bytesArray, "bytesArray", param.kind));
    case "TIMESTAMPTZ_ARRAY":
      return timestamptzArrayText(bridgeSlot(param.intArray, "intArray", param.kind));
    default:
      throw new PerennialDefect("caller_tx", `unsupported NativeCallerParam kind ${param.kind}`);
  }
}

/** A boolean of the driver, or one of the texts of PostgreSQL for it: a driver with a text parser gives `"f"`. */
function parseBoolCell(val: unknown): boolean {
  switch (val) {
    case true:
    case "t":
    case "true":
      return true;
    case false:
    case "f":
    case "false":
      return false;
    default:
      throw new PerennialDefect(
        "caller column",
        `expected a boolean value, got ${typeof val === "string" ? `the text ${JSON.stringify(val)}` : typeof val}`,
      );
  }
}

function parseBigIntCell(val: unknown): bigint {
  if (typeof val === "bigint") {
    return val;
  }

  if (typeof val === "number") {
    if (!Number.isSafeInteger(val)) {
      throw new PerennialDefect("caller column", `expected an integer value, got the non-integer or unsafe number ${String(val)}`);
    }

    return BigInt(val);
  }

  if (typeof val === "string") {
    try {
      return BigInt(val.trim());
    } catch {
      throw new PerennialDefect("caller column", `expected an integer value, got the text ${JSON.stringify(val)}`);
    }
  }

  throw new PerennialDefect("caller column", `expected integer value, got ${typeof val}`);
}

function parseBytesCell(val: unknown): Uint8Array {
  if (val instanceof Uint8Array) {
    return new Uint8Array(val.buffer, val.byteOffset, val.byteLength);
  }

  if (typeof val === "string") {
    if (val.startsWith("\\x") || val.startsWith("\\X")) {
      return Buffer.from(val.slice(2), "hex");
    }

    return UTF8_ENCODER.encode(val);
  }

  throw new PerennialDefect("caller column", `expected bytea Uint8Array/Buffer, got ${typeof val}`);
}

function parseTimestampMicros(val: unknown): bigint {
  if (val instanceof Date) {
    return BigInt(val.getTime()) * 1_000n;
  }

  if (typeof val === "bigint") {
    return val;
  }

  if (typeof val === "number") {
    return BigInt(Math.trunc(val)) * 1_000n;
  }

  if (typeof val === "string") {
    const trimmed = val.trim();
    const fracMatch = /\.(\d{1,6})/.exec(trimmed);
    const parsedMs = Date.parse(trimmed);

    if (!Number.isNaN(parsedMs)) {
      if (fracMatch !== null && fracMatch[1] !== undefined && fracMatch[1].length > 3) {
        const padded = fracMatch[1].padEnd(6, "0");
        const subMsMicros = BigInt(Number.parseInt(padded.slice(3, 6), 10));

        return BigInt(parsedMs) * 1_000n + subMsMicros;
      }

      return BigInt(parsedMs) * 1_000n;
    }
  }

  throw new PerennialDefect("caller column", `expected timestamptz value, got ${typeof val}`);
}

function parsePgArray(val: unknown): unknown[] {
  if (Array.isArray(val)) {
    return val;
  }

  if (typeof val === "string" && val.startsWith("{") && val.endsWith("}")) {
    const inner = val.slice(1, -1);

    if (inner.length === 0) {
      return [];
    }

    const items: string[] = [];
    let i = 0;

    while (i <= inner.length) {
      if (inner[i] === '"') {
        i += 1;
        let segmentStart = i;
        let parts: string[] | undefined;

        while (i < inner.length) {
          const character = inner[i];

          if (character === "\\") {
            if (parts === undefined) {
              parts = [];
            }

            if (i > segmentStart) {
              parts.push(inner.slice(segmentStart, i));
            }

            i += 1;
            segmentStart = i;

            if (i < inner.length) {
              i += 1;
            }

            continue;
          }

          if (character === '"') {
            break;
          }

          i += 1;
        }

        const item =
          parts === undefined
            ? inner.slice(segmentStart, i)
            : `${parts.join("")}${i > segmentStart ? inner.slice(segmentStart, i) : ""}`;

        items.push(item);

        if (i < inner.length && inner[i] === '"') {
          i += 1;
        }

        if (i < inner.length && inner[i] === ",") {
          i += 1;
        } else {
          break;
        }
      } else {
        const comma = inner.indexOf(",", i);

        if (comma === -1) {
          items.push(inner.slice(i));
          break;
        }

        items.push(inner.slice(i, comma));
        i = comma + 1;
      }
    }

    return items;
  }

  throw new PerennialDefect("caller column", `expected array value, got ${typeof val}`);
}

function convertJsCellToNative(val: unknown, valueType: string): NativeCallerCell {
  if (val === null || val === undefined) {
    return { isNull: true };
  }

  switch (valueType) {
    case "BOOL":
      return { isNull: false, boolValue: parseBoolCell(val) };
    case "INT2":
    case "INT4":
    case "INT8":
      return { isNull: false, intValue: parseBigIntCell(val) };
    case "TEXT":
    case "UUID":
      return { isNull: false, textValue: String(val) };
    case "BYTEA":
      return { isNull: false, bytesValue: parseBytesCell(val) };
    case "TIMESTAMPTZ":
      return { isNull: false, intValue: parseTimestampMicros(val) };
    case "INT2_ARRAY":
    case "INT4_ARRAY":
    case "INT8_ARRAY":
      return { isNull: false, intArray: parsePgArray(val).map(parseBigIntCell) };
    case "TEXT_ARRAY":
    case "UUID_ARRAY":
      return { isNull: false, textArray: parsePgArray(val).map(String) };
    case "BYTEA_ARRAY":
      return { isNull: false, bytesArray: parsePgArray(val).map(parseBytesCell) };
    case "TIMESTAMPTZ_ARRAY":
      return { isNull: false, intArray: parsePgArray(val).map(parseTimestampMicros) };
    default:
      throw new PerennialDefect("caller column", `unsupported caller column type ${valueType}`);
  }
}

function rowCountOf(raw: unknown): number {
  if (Array.isArray(raw)) {
    // SAFETY: an array driver result may carry the affected count as its own member.
    const record = raw as unknown as { readonly count?: unknown };
    const count = record.count;

    if (typeof count !== "number" || !Number.isSafeInteger(count)) {
      throw new PerennialDefect("caller_tx", `driver fact missing: a NO_ROWS result is an array with no whole row count`);
    }

    return Math.max(0, count);
  }

  if (raw === null || typeof raw !== "object") {
    throw new PerennialDefect("caller_tx", `driver fact missing: a NO_ROWS result has no row count (got ${String(raw)})`);
  }

  // SAFETY: the check above narrowed the driver result to a non-null object.
  const record = raw as Record<string, unknown>;

  if (Object.hasOwn(record, "rowCount")) {
    const rowCount = record["rowCount"];

    // SAFETY: node-postgres reports no row count for a transaction control or DDL command as null; the command affected no rows.
    if (rowCount === null) {
      return 0;
    }

    if (typeof rowCount !== "number" || !Number.isSafeInteger(rowCount)) {
      throw new PerennialDefect("caller_tx", `driver fact broken: a NO_ROWS result has a rowCount that is not a whole number (${String(rowCount)})`);
    }

    return Math.max(0, rowCount);
  }

  if (Object.hasOwn(record, "count")) {
    const count = record["count"];

    if (typeof count !== "number" || !Number.isSafeInteger(count)) {
      throw new PerennialDefect("caller_tx", `driver fact broken: a NO_ROWS result has a count that is not a whole number (${String(count)})`);
    }

    return Math.max(0, count);
  }

  throw new PerennialDefect("caller_tx", "driver fact missing: a NO_ROWS result has neither rowCount nor count");
}

export function convertDriverResultToNative(
  raw: unknown,
  resultKind: string,
  columns: ReadonlyArray<NativeCallerColumn>,
): NativeCallerAnswer {
  if (resultKind === "NO_ROWS") {
    return {
      ok: true,
      rowsAffected: BigInt(rowCountOf(raw)),
    };
  }

  let rawRows: readonly unknown[];

  if (Array.isArray(raw)) {
    rawRows = raw;
  } else if (raw !== null && typeof raw === "object") {
    // SAFETY: the check above narrowed the driver result to a non-null object.
    const rows = (raw as Record<string, unknown>)["rows"];

    if (!Array.isArray(rows)) {
      throw new PerennialDefect("caller_tx", `driver fact missing: a result of shape ${resultKind} has no rows array`);
    }

    rawRows = rows;
  } else {
    throw new PerennialDefect("caller_tx", `driver fact missing: a result of shape ${resultKind} is no rows array and no result object`);
  }

  const convertedRows: NativeCallerCell[][] = [];

  for (const row of rawRows) {
    const cells: NativeCallerCell[] = [];

    if (Array.isArray(row)) {
      for (let i = 0; i < columns.length; i += 1) {
        const col = columns[i];

        if (col === undefined) {
          continue;
        }

        cells.push(convertJsCellToNative(row[i], col.valueType));
      }
    } else if (row !== null && typeof row === "object") {
      // SAFETY: runtime check or wire JSON boundary guarantees an object/JSON value here.
      const record = row as Record<string, unknown>;

      for (let i = 0; i < columns.length; i += 1) {
        const col = columns[i];

        if (col === undefined) {
          continue;
        }

        if (!Object.hasOwn(record, col.name)) {
          throw new PerennialDefect("caller column", `driver fact missing: a row object has no column ${JSON.stringify(col.name)}`);
        }

        cells.push(convertJsCellToNative(record[col.name], col.valueType));
      }
    } else {
      throw new PerennialDefect("caller_tx", `driver fact broken: a row of shape ${resultKind} is neither an array nor an object`);
    }

    convertedRows.push(cells);
  }

  return {
    ok: true,
    rows: convertedRows,
  };
}

/** What an error of the server ends: the statement (`ERROR`), or the session (`FATAL`, `PANIC`). `NOT_KNOWN`: the driver
 * gives no severity, or it gives a word of the language of the server. */
type ServerErrorSeverity = "ERROR" | "FATAL" | "PANIC" | "NOT_KNOWN";

/** What the driver told about a failed statement. `sqlstate`: the SQLSTATE that the server answered, `null` when no
 * answer has one. `severity`: the severity of that answer. `lostConnection`: the answer of the server did not come, or it
 * says that the connection is lost. */
interface DriverFailure {
  readonly sqlstate: string | null;
  readonly severity: ServerErrorSeverity;
  readonly lostConnection: boolean;
  readonly message: string;
}

/** The error of a driver and its causes, outermost first. */
function levelsOfDriverError(err: unknown): readonly Record<string, unknown>[] {
  const levels: Record<string, unknown>[] = [];
  let current: unknown = err;

  while (levels.length <= PG_ERROR_SEARCH_DEPTH_MAXIMUM && current !== null && typeof current === "object") {
    // SAFETY: the check above leaves a non-null object; each member is checked before its use.
    const level = current as Record<string, unknown>;

    levels.push(level);
    current = level["cause"];
  }

  return levels;
}

/** The code of one level of a driver error: a SQLSTATE of the server, or a code of the socket. */
function codeOfLevel(level: Record<string, unknown>): string | undefined {
  const code = level["code"] ?? level["sqlstate"];

  return typeof code === "string" ? code : undefined;
}

/** Whether `code` is a SQLSTATE. `EPIPE` has the form of one, so a code of the socket is told apart by the list, not by its
 * form. */
function isSqlstate(code: string | undefined): code is string {
  return code !== undefined && SQLSTATE_PATTERN.test(code) && !CONNECTION_ERROR_CODES.has(code);
}

function severityOf(word: unknown): ServerErrorSeverity {
  switch (word) {
    case "ERROR":
    case "FATAL":
    case "PANIC":
      return word;
    default:
      return "NOT_KNOWN";
  }
}

function extractPgDriverError(err: unknown): DriverFailure {
  const levels = levelsOfDriverError(err);
  const codes = levels.map(codeOfLevel).filter((code): code is string => code !== undefined);
  const answer = levels.find((level) => isSqlstate(codeOfLevel(level)));
  const sqlstate = codes.find(isSqlstate) ?? null;

  return {
    sqlstate,
    severity: severityOf(answer?.["severity"]),
    lostConnection:
      codes.some((code) => CONNECTION_ERROR_CODES.has(code)) ||
      (sqlstate === null ? levels.some(tellsNoAnswer) : sqlstate.startsWith(CONNECTION_EXCEPTION_CLASS)),
    message: err instanceof Error ? `${err.name}: ${err.message}` : String(err),
  };
}

/** Whether the text of a driver error says that the answer of the server did not come. */
function tellsNoAnswer(level: Record<string, unknown>): boolean {
  const message = level["message"];

  return typeof message === "string" && CONNECTION_ERROR_TEXTS.some((known) => message.toLowerCase().includes(known));
}

function makeCallerStatementCallback(
  connection: CallerConnection,
): (callId: bigint, arg: NativeCallerStatement) => void {
  return wrapNativeCallback<NativeCallerStatement, NativeCallerAnswer>(
    async (stmt: NativeCallerStatement): Promise<NativeCallerAnswer> => {
      try {
        const jsParams = stmt.parameters.map(convertNativeCallerParam);
        const result = await connection.query(stmt.sql, jsParams);

        return convertDriverResultToNative(result, stmt.shape, stmt.columns);
      } catch (err) {
        const info = extractPgDriverError(err);

        return {
          ok: false,
          ...(info.sqlstate !== null ? { sqlstate: info.sqlstate } : {}),
          lostConnection: info.lostConnection,
          message: info.message,
        };
      }
    },
  );
}

// ---- Database-step CallerConnection over NativeCoreStepTx ----

/** The JSON text of an object parameter. */
function jsonTextOfParam(val: object): string {
  let text: string | undefined;

  try {
    text = JSON.stringify(val);
  } catch (error) {
    throw refusedStatement("PARAMETER_REFUSED", `the JSON parameter cannot be encoded: ${String(error)}`);
  }

  if (text === undefined) {
    throw refusedStatement("PARAMETER_REFUSED", "the JSON parameter has no JSON form");
  }

  return text;
}

function encodeStepParam(val: unknown): NativeStepParam {
  if (val === null || val === undefined) {
    return { kind: "NULL" };
  }

  if (typeof val === "boolean") {
    return { kind: "BOOL", boolValue: val };
  }

  if (typeof val === "bigint") {
    return { kind: "INT64", intValue: val };
  }

  if (typeof val === "number") {
    if (Number.isSafeInteger(val)) {
      return { kind: "INT64", intValue: BigInt(val) };
    }

    if (Number.isFinite(val)) {
      return { kind: "FLOAT64", floatValue: val };
    }

    throw refusedStatement("PARAMETER_REFUSED", `the number ${val} is not finite`);
  }

  if (typeof val === "string") {
    return { kind: "TEXT", textValue: val };
  }

  if (val instanceof Uint8Array) {
    return { kind: "BYTES", bytesValue: val };
  }

  if (val instanceof Date) {
    if (Number.isNaN(val.getTime())) {
      throw refusedStatement("PARAMETER_REFUSED", "a Date has no valid time");
    }

    return { kind: "TIMESTAMP", intValue: BigInt(val.getTime()) * 1_000n };
  }

  if (typeof val === "object") {
    return { kind: "JSON", textValue: jsonTextOfParam(val) };
  }

  throw refusedStatement("PARAMETER_REFUSED", `a parameter has the type ${typeof val}`);
}

/** The member `slot` of a record of the native bridge that the bridge always sets for `kind` (`bridge/src/durable_context.rs`
 * and `bridge/src/caller_tx.rs` fill the member of each kind). A member that is not there is a defect. */
function bridgeSlot<T>(value: T | null | undefined, slot: string, kind: string): T {
  if (value === null || value === undefined) {
    throw new PerennialDefect("caller_tx", `core fact missing: the record of the bridge for kind ${kind} has no ${slot}`);
  }

  return value;
}

function decodeStepCell(cell: NativeStepCell): unknown {
  switch (cell.kind) {
    case "NULL":
      return null;
    case "TEXT":
    case "UUID":
      return bridgeSlot(cell.textValue, "textValue", cell.kind);
    case "BYTES":
      return bridgeSlot(cell.bytesValue, "bytesValue", cell.kind);
    case "INT64": {
      const v = bridgeSlot(cell.intValue, "intValue", cell.kind);

      return v >= MIN_SAFE_BIGINT && v <= MAX_SAFE_BIGINT ? Number(v) : v;
    }

    case "FLOAT64":
      return bridgeSlot(cell.floatValue, "floatValue", cell.kind);
    case "BOOL":
      return bridgeSlot(cell.boolValue, "boolValue", cell.kind);
    case "JSON":
      return cell.textValue !== null && cell.textValue !== undefined ? JSON.parse(cell.textValue) : null;
    case "TIMESTAMP": {
      const micros = bridgeSlot(cell.intValue, "intValue", cell.kind);

      return new Date(Number(micros / 1_000n));
    }

    default:
      throw new PerennialDefect("CoreStepTx.executeStatement", `unknown step cell kind ${cell.kind}`);
  }
}

/** The count of the command of a statement, as `rowCount` of node-postgres: `null` for a command that has none. */
function rowCountOfCommand(count: NativeCommandCount): number | null {
  switch (count.kind) {
    case "ROWS":
      return Number(bridgeSlot(count.rows, "rows", count.kind));
    case "NO_COUNT":
      return null;
    default:
      throw new PerennialDefect("CoreStepTx.executeStatement", `unknown command count kind ${count.kind}`);
  }
}

function refusedStatement(code: StatementRefusalCode, message: string): DatabaseStatementFailed {
  return new DatabaseStatementFailed(`${code}: ${message}`, Object.freeze({ kind: "REFUSED_BY_ENGINE", code }));
}

/** The refusal code that the core sent. A name that this client does not know is a defect: both are one release. */
function refusalCodeOf(name: string): StatementRefusalCode {
  switch (name) {
    case "NO_OPEN_STEP":
    case "TRANSACTION_CONTROL":
    case "TRANSACTION_ABORTED":
    case "STEP_TIMEOUT_PASSED":
    case "WAKE_UP_STOPPED":
    case "WORKFLOW_RUN_ENDING":
    case "ANSWER_TOO_LARGE":
    case "COLUMN_TYPE_NOT_SUPPORTED":
      return name;
    default:
      throw new PerennialDefect("database step statement", `the core sent the unknown refusal ${name}`);
  }
}

/** The error of a statement that failed on the database or on its connection. */
function failedStatement(outcome: NativeStepOutcome): DatabaseStatementFailed {
  const message = bridgeSlot(outcome.message, "message", outcome.kind);
  const failure = bridgeSlot(outcome.failure, "failure", outcome.kind);

  switch (failure) {
    case "SERVER_REFUSED": {
      const sqlstate = bridgeSlot(outcome.sqlstate, "sqlstate", outcome.kind);

      return new DatabaseStatementFailed(
        `${sqlstate}: ${message}`,
        Object.freeze({ kind: "REFUSED_BY_DATABASE", sqlstate }),
      );
    }

    case "NOT_SENT":
    case "OUTCOME_UNKNOWN":
      return new DatabaseStatementFailed(message, Object.freeze({ kind: "CONNECTION_LOST" }));
    default:
      throw new PerennialDefect("database step statement", `the core sent the unknown failure ${failure}`);
  }
}

function createStepConnection(stepTx: NativeCoreStepTx): StepConnection {
  return Object.freeze({
    async query(text: string, params?: readonly unknown[]): Promise<StatementAnswer> {
      const encodedParams: NativeStepParam[] = (params ?? []).map(encodeStepParam);

      const outcome = await unwrapAsyncAtOnce("CoreStepTx.executeStatement", () =>
        stepTx.executeStatement(text, encodedParams),
      );

      if (outcome.kind === "ROWS") {
        const rows = bridgeSlot(outcome.rows, "rows", outcome.kind).map((row) => row.map(decodeStepCell));

        return { rows, rowCount: rowCountOfCommand(bridgeSlot(outcome.count, "count", outcome.kind)) };
      }

      if (outcome.kind === "FAILED") {
        throw failedStatement(outcome);
      }

      throw refusedStatement(
        refusalCodeOf(bridgeSlot(outcome.refusal, "refusal", outcome.kind)),
        bridgeSlot(outcome.message, "message", outcome.kind),
      );
    },
  });
}

// ---- Shared CallerTransaction / OutboxTransaction runtime ----

/** What every transaction call shares: the outcome ledger of the body (absent outside a body), the default retention
 * of the app, and the value codec. */
interface TransactionEnvironment {
  readonly ledger: LedgerSlot;
  readonly defaultRetention: Retention | undefined;
  readonly valueCodec: ValueCodec | undefined;
}

/** The state of one open transaction. `failed`: a call of the transaction gave a failed outcome, so the transaction
 * can only roll back. `runIds`: the runs that the calls wrote or held, for `OUTCOME_UNKNOWABLE` of a lost `COMMIT`. */
interface TransactionState {
  failed: boolean;
  /** False once the body of the transaction has ended: a call after that writes nothing and answers `CALLER_TRANSACTION_NOT_OPEN`. */
  open: boolean;
  /** The ends of the calls that still run. An end never rejects. */
  readonly running: Set<Promise<void>>;
  readonly runIds: (TaskRunId | WorkflowRunId)[];
}

function newTransactionState(): TransactionState {
  return { failed: false, open: true, running: new Set(), runIds: [] };
}

/** Records `call` as a call that runs until it ends, and gives its outcome. */
function runningCall<T>(state: TransactionState, call: Promise<T>): Promise<T> {
  const forget = (): void => {
    state.running.delete(ended);
  };

  const ended: Promise<void> = call.then(forget, forget);

  state.running.add(ended);

  // A promise of its own for the caller: a defect that no code looks at stays an unhandled rejection.
  return call.then((outcome) => outcome);
}

/** Ends the calls of the transaction: a new call is refused, and a call that the body left running ends first, so that
 * each of its statements runs inside the transaction. */
async function endCalls(state: TransactionState): Promise<void> {
  state.open = false;
  await Promise.all(state.running);
}

/**
 * The answer that a call on a transaction that is not open gets instead of a core answer. `NOT_OPEN_META` is the only
 * value of its `meta`: `#reasonOf` tells this answer by that identity and builds `CALLER_TRANSACTION_NOT_OPEN` from it.
 */
const NOT_OPEN_META = new Uint8Array(0);
const NOT_OPEN_REPLY: NativeWireReply = { answered: false, meta: NOT_OPEN_META, values: new Uint8Array(0) };

/** The part of a wire call record that every answer holds: its text and the runs that it pre-assigned. */
interface WireCallFacts extends WireHeldCall {
  readonly runs: ReadonlyArray<
    { readonly kind: string; readonly run?: string | undefined; readonly call?: string | undefined }
  >;
}

/** What the runs of a call of the task `name` are runs of. */
function runsOfTask(name: string): HeldRunsOf {
  return { kind: "TASK", taskName: name };
}

/** What the runs of a call of the workflow `definition` (or of a run of it) are runs of. */
function runsOfWorkflow(name: string, version: number, form: "GRAPH" | "DURABLE_FUNCTION"): HeldRunsOf {
  return { kind: "WORKFLOW", workflowName: name, workflowVersion: version, form };
}

function runsOfWorkflowDefinition(def: AnyWorkflowDefInternal): HeldRunsOf {
  return runsOfWorkflow(def.name, def.version, def.kind === "GRAPH" ? "GRAPH" : "DURABLE_FUNCTION");
}

const RUNS_OF_SIGNAL_TARGET: HeldRunsOf = { kind: "SIGNAL_TARGET" };

/** The pre-assigned run ids of a held call, in call order. A run that the core did not pre-assign is a defect. */
function preAssignedRuns(call: WireCallFacts, subject: string): readonly string[] {
  return call.runs.map((item) => {
    if (item.kind === "in_class" && item.run !== undefined) {
      return item.run;
    }

    if (item.kind === "not_yet_found" && item.call !== undefined) {
      return item.call;
    }

    throw new PerennialDefect(subject, "the core pre-assigned no run to this call");
  });
}

function onlyRun(runs: readonly string[], subject: string): string {
  const first = runs[0];

  if (first === undefined || runs.length !== 1) {
    throw new PerennialDefect(subject, `expected one pre-assigned run, got ${runs.length}`);
  }

  return first;
}

type SendOptionsOf = Omit<SendOptions, "key"> & { readonly key?: Once | undefined };

type StartOptionsOf = Omit<StartOptions, "key"> & { readonly key?: Once | undefined };

/** The call name of the subject text of a transaction call (`tx.afterCommit.sendBatchKeyed` is `SEND_BATCH`). */
function callNameOfSubject(subject: string): CallName {
  const verb = subject.replace(/^tx\.(?:now|afterCommit)\./u, "").replace(/Keyed$/u, "");

  switch (verb) {
    case "send":
      return "SEND";
    case "sendBatch":
      return "SEND_BATCH";
    case "start":
      return "START";
    case "startBatch":
      return "START_BATCH";
    case "signal":
      return "SIGNAL";
    case "signalOrStart":
      return "SIGNAL_OR_START";
    case "rerun":
      return "RERUN";
    default:
      throw new PerennialDefect(subject, "the subject of a transaction call names no call");
  }
}

/** The refusal of a batch array that has no item at the index `item`: a hole, or `undefined`. A skipped item would move
 * the index of every later run and refusal. */
function missingBatchItem(call: "SEND_BATCH" | "START_BATCH", item: number): InvalidCall {
  return makeInvalidCall("INPUT_REFUSED", call, `the batch has no item at index ${String(item)}`, "input");
}

/** Builds, dispatches and answers the calls of one transaction. The public objects `tx.now` and `tx.afterCommit` give each
 * public name its form (a keyed name sets `keyed`). */
class TransactionCalls {
  /** Runs a call on the core while the transaction is open, else answers `NOT_OPEN_REPLY`. */
  readonly #dispatch: CallerWireDispatcher;
  /** Runs a call on the core with no look at the state of the transaction. */
  readonly #runOnCore: CallerWireDispatcher;
  readonly #database: CallerDatabaseTarget;
  readonly #env: TransactionEnvironment;
  readonly #state: TransactionState;

  constructor(
    dispatch: CallerWireDispatcher,
    database: CallerDatabaseTarget,
    env: TransactionEnvironment,
    state: TransactionState,
  ) {
    this.#runOnCore = dispatch;

    this.#dispatch = async (call: WireCall): Promise<NativeWireReply> => {
      if (!state.open) {
        return NOT_OPEN_REPLY;
      }

      try {
        return await dispatch(call);
      } catch (defect) {
        // The core raised in the middle of the call, so a part of it can be written: the transaction can only roll back.
        state.failed = true;

        throw defect;
      }
    };

    this.#database = database;
    this.#env = env;
    this.#state = state;
  }

  /** True for the transaction of an app database: every call is written to the outbox and held. */
  get #isOutbox(): boolean {
    return this.#database.kind === "app";
  }

  /** The subject text of an unkeyed send, send batch or rerun: a call of `tx.now` on the Perennial database, and of
   * `tx.afterCommit` on an app database. */
  #unkeyedSubject(verb: "send" | "sendBatch" | "start" | "startBatch" | "rerun"): string {
    return this.#isOutbox ? `tx.afterCommit.${verb}` : `tx.now.${verb}`;
  }

  #buildSendItem<I, O, E>(
    def: TaskDefinitionInternal<I, O, E>,
    input: I,
    options: SendOptionsOf | undefined,
  ): SchemaResult<SendTaskInCallerReqCallItem> {
    const encodedInput = encodeSchemaBytes(def._signature.input, input);

    if (!encodedInput.ok) {
      return encodedInput;
    }

    const runLimit = runLimitOrRefusal(def._runLimit, input, "caller_tx");

    if (!runLimit.ok) {
      return runLimit;
    }

    return schemaOk({
      input: encodedInput.value,
      priority: options?.priority ?? null,
      queue: options?.queue?.name ?? null,
      retention: encodeRetention(options?.retention),
      due: encodeDue(options?.delay),
      deadline: encodeTaskDeadline(options?.startBy),
      key: encodeOnce(options?.key),
      runLimit: runLimit.value,
      sentAt: null,
      run: null,
    });
  }

  #buildStartItem(
    def: AnyWorkflowDefInternal,
    input: unknown,
    options: StartOptionsOf | undefined,
  ): SchemaResult<StartWorkflowInCallerReqCallItem> {
    const encodedInput = encodeSchemaBytes(def._signature.input, input);

    if (!encodedInput.ok) {
      return encodedInput;
    }

    const runLimit = runLimitOrRefusal(def._runLimit, input, "caller_tx");

    if (!runLimit.ok) {
      return runLimit;
    }

    return schemaOk({
      input: encodedInput.value,
      priority: options?.priority ?? null,
      retention: encodeRetention(options?.retention),
      due: encodeDue(options?.delay),
      deadline: encodeWorkflowDeadline(options?.deadline),
      key: encodeOnce(options?.key),
      runLimit: runLimit.value,
      startedAt: null,
      run: null,
    });
  }

  /** The refusal of a call that holds a key or a name text that UTF-8 cannot encode, or `undefined` when every text
   * can be encoded. The call is not written and the transaction can only roll back.
   *
   * A call has no `await` before its dispatch: a call that the body made and did not await is a part of the
   * transaction, so it must reach the core before the body returns. So this function is not `async`. */
  #textNotUtf8<K extends string>(
    kind: K,
    call: CallName,
    subject: string,
    texts: Readonly<Record<string, string | null | undefined>>,
  ): Promise<{ readonly kind: K; readonly reason: Reason }> | undefined {
    const refused = firstTextNotUtf8(texts);

    return refused === undefined
      ? undefined
      : this.#refusedHere(kind, subject, makeInvalidCall("TEXT_NOT_UTF8", call, refused.message, refused.field));
  }

  /** The refusal of a call whose priority, retention or delay the wire cannot carry, or `undefined`. The call is not
   * written and the transaction can only roll back. It is not `async`, as `#textNotUtf8`. */
  #optionRefusal<K extends string>(
    kind: K,
    call: CallName,
    subject: string,
    options: Parameters<typeof firstSendOptionRefusal>[0],
    known: Readonly<Record<string, true>>,
  ): Promise<{ readonly kind: K; readonly reason: Reason }> | undefined {
    const refused = firstSendOptionRefusal(options, known);

    return refused === undefined
      ? undefined
      : this.#refusedHere(kind, subject, makeInvalidCall(refused.code, call, refused.message, refused.field));
  }

  /** A batch that wrote nothing because the client refuses the item `item` (from 0). */
  #itemRefusedHere<K extends string>(
    kind: K,
    subject: string,
    item: number,
    cause: InvalidCall,
  ): Promise<{ readonly kind: K; readonly reason: Reason }> {
    return this.#refusedHere(kind, subject, makeBatchItemRefused(item, cause));
  }

  /** A call that the client refuses itself. The core never sees the call, so it hears of the refusal here: the
   * transaction can only roll back from now on, as after a refusal of the core, also when the body forgets the outcome.
   * The transaction of a database step is one that the core commits. */
  async #refusedHere<K extends string>(
    kind: K,
    subject: string,
    reason: InvalidCall | BatchItemRefused,
  ): Promise<{ readonly kind: K; readonly reason: Reason }> {
    const outcome = this.#notDone(kind, subject, reason);

    // The reply is empty: the reason of the call is the refusal of the client.
    await this.#dispatch(callRefusedHere(reason.subject.call));

    return outcome;
  }

  /** A failed call: the transaction can only roll back from now on. */
  #notDone<K extends string>(kind: K, subject: string, reason: Reason): { readonly kind: K; readonly reason: Reason } {
    this.#state.failed = true;

    return makeOutcome(kind, { reason }, this.#env.ledger, subject);
  }

  /** The reason of a refused call. A wire fact that no caller-transaction call can give is a defect. */
  #reasonOf(meta: Uint8Array, subject: string): Reason {
    if (meta === NOT_OPEN_META) {
      return makeInvalidCall(
        "CALLER_TRANSACTION_NOT_OPEN",
        callNameOfSubject(subject),
        "the transaction has ended (commit or rollback); the call wrote nothing",
      );
    }

    const refusal = refusalFromWireMeta(meta);

    if (!("retry" in refusal)) {
      throw new PerennialDefect(subject, `the core sent ${refusal.kind} to a caller transaction call`);
    }

    return refusal;
  }

  /** Gives what `read` makes of the answer of `call`. The core ran the call before, so a part of it can be written: when
   * `read` throws, the transaction can only roll back from now on, also when the body catches the defect. The core hears
   * of it, because the core commits the transaction of a database step. */
  async #answerRead<T>(call: CallName, read: () => T): Promise<T> {
    try {
      return read();
    } catch (defect) {
      this.#state.failed = true;

      try {
        // Not `#dispatch`: the body can have ended, and the transaction stays open until this call ends.
        await this.#runOnCore(callRefusedHere(call));
      } catch {
        // The connection is lost or aborted, so the transaction cannot commit. The defect of the answer is the cause.
      }

      throw defect;
    }
  }

  #remember(...runs: readonly (TaskRunId | WorkflowRunId)[]): void {
    this.#state.runIds.push(...runs);
  }

  #taskRun<I, O, E>(task: TaskDefinition<I, O, E>, uuid: string): TaskRunRef<I, O, E> {
    const id = makeTaskRunIdFromUuid(uuid);

    this.#remember(id);

    return task.ref(id);
  }

  #workflowRun<I, O, E>(
    workflow: WorkflowDefinition<I, O, E>,
    uuid: string,
  ): DurableRunRef<I, O, E> | GraphRunRef<I, O> {
    const id = makeWorkflowRunIdFromUuid(uuid);

    this.#remember(id);

    return workflow.ref(id);
  }

  async send<I, O, E>(
    task: TaskDefinition<I, O, E>,
    input: I,
    options: SendOptionsOf | undefined,
    keyed: boolean,
  ): Promise<unknown> {
    const subject = keyed ? "tx.afterCommit.sendKeyed" : this.#unkeyedSubject("send");
    const notUtf8 = this.#textNotUtf8("NOT_SENT", "SEND", subject, { key: onceKeyText(options?.key) });

    if (notUtf8 !== undefined) {
      return notUtf8;
    }

    const optionRefusal = this.#optionRefusal("NOT_SENT", "SEND", subject, options, keyed ? KEYED_SEND_KEYS : SEND_KEYS);

    if (optionRefusal !== undefined) {
      return optionRefusal;
    }

    // SAFETY: public branded handle was constructed by this package with its internal metadata.
    const def = task as TaskDefinitionInternal<I, O, E>;
    let built: SchemaResult<SendTaskInCallerReqCallItem>;

    try {
      built = this.#buildSendItem(def, input, options);
    } catch (err) {
      if (err instanceof DurationNotWholeMicroseconds) {
        return this.#refusedHere("NOT_SENT", subject, makeInvalidCall("DURATION_NOT_WHOLE_MICROSECONDS", "SEND", err.message, err.field));
      }

      throw err;
    }

    if (!built.ok) {
      return this.#refusedHere("NOT_SENT", subject, makeInvalidCall(encodeRefusalCode(built.error, "INPUT_REFUSED"), "SEND", built.error.message, "input"));
    }

    const item = built.value;

    const reply = await this.#dispatch(
      encodeSendTaskInCaller({
        database: this.#database,
        call: { task: { name: def.name }, trace: sendTrace(), item },
      }),
    );

    return this.#answerRead("SEND", () => {
      if (!reply.answered) {
        return this.#notDone("NOT_SENT", subject, this.#reasonOf(reply.meta, subject));
      }

      const ans = decodeSendTaskInCallerAnswer(reply.meta, reply.values);
      const outcome = ans.kind === "queued" ? undefined : ans.outcome;
      const call = ans.kind === "queued" ? ans.call : outcome?.call;

      if (call === undefined) {
        throw new PerennialDefect(subject, "the core answered with no call");
      }

      if (!keyed && !this.#isOutbox && outcome?.kind === "written") {
        return makeOutcome("SENT_ON_COMMIT", { run: this.#taskRun(task, outcome.outcome.run) }, this.#env.ledger, subject);
      }

      const run = this.#taskRun(task, onlyRun(preAssignedRuns(call, subject), subject));

      const held = heldCallOfAnswer(call, { verb: keyed ? "SEND_KEYED" : "SEND", runsOf: runsOfTask(def.name) }, subject, task);

      return makeOutcome("SEND_HELD", { run, call: held }, this.#env.ledger, subject);
    });
  }

  async start<I, O, E>(
    workflow: WorkflowDefinition<I, O, E>,
    input: I,
    options: StartOptionsOf | undefined,
    keyed: boolean,
  ): Promise<unknown> {
    const subject = keyed ? "tx.afterCommit.startKeyed" : this.#unkeyedSubject("start");
    const notUtf8 = this.#textNotUtf8("NOT_STARTED", "START", subject, { key: onceKeyText(options?.key) });

    if (notUtf8 !== undefined) {
      return notUtf8;
    }

    const optionRefusal = this.#optionRefusal("NOT_STARTED", "START", subject, options, keyed ? KEYED_START_KEYS : START_KEYS);

    if (optionRefusal !== undefined) {
      return optionRefusal;
    }

    // SAFETY: runtime check and wire contract guarantee this narrowed type.
    const def = workflow as unknown as AnyWorkflowDefInternal;
    let built: SchemaResult<StartWorkflowInCallerReqCallItem>;

    try {
      built = this.#buildStartItem(def, input, options);
    } catch (err) {
      if (err instanceof DurationNotWholeMicroseconds) {
        return this.#refusedHere("NOT_STARTED", subject, makeInvalidCall("DURATION_NOT_WHOLE_MICROSECONDS", "START", err.message, err.field));
      }

      throw err;
    }

    if (!built.ok) {
      return this.#refusedHere("NOT_STARTED", subject, makeInvalidCall(encodeRefusalCode(built.error, "INPUT_REFUSED"), "START", built.error.message, "input"));
    }

    const item = built.value;

    const reply = await this.#dispatch(
      encodeStartWorkflowInCaller({
        database: this.#database,
        call: { workflow: { name: def.name, version: def.version, form: workflowFormOnWire(def) }, trace: sendTrace(), item },
      }),
    );

    return this.#answerRead("START", () => {
      if (!reply.answered) {
        return this.#notDone("NOT_STARTED", subject, this.#reasonOf(reply.meta, subject));
      }

      const ans = decodeStartWorkflowInCallerAnswer(reply.meta, reply.values);

      if (ans.kind === "written") {
        if (keyed) {
          throw new PerennialDefect(subject, "expected a held keyed start, got written");
        }

        return makeOutcome("STARTED_ON_COMMIT", { run: this.#workflowRun(workflow, ans.start.run) }, this.#env.ledger, subject);
      }

      const run = this.#workflowRun(workflow, onlyRun(preAssignedRuns(ans.call, subject), subject));

      const held = heldCallOfAnswer(
        ans.call,
        { verb: keyed ? "START_KEYED" : "START", runsOf: runsOfWorkflowDefinition(def) },
        subject,
        workflow,
      );

      return makeOutcome("START_HELD", { run, call: held }, this.#env.ledger, subject);
    });
  }

  async signal<N extends string, P, R>(
    run: AnyWorkflowRunRef,
    signal: SignalDefinition<N, P, R>,
    payload: P,
    options: SignalOptions | undefined,
  ): Promise<unknown> {
    const subject = "tx.afterCommit.signal";

    const unknown = unknownOption(options, SIGNAL_KEYS);

    if (unknown !== undefined) {
      return this.#refusedHere("NOT_SIGNALED", subject, makeInvalidCall(unknown.code, "SIGNAL", unknown.message, unknown.field));
    }

    const notUtf8 = this.#textNotUtf8("NOT_SIGNALED", "SIGNAL", subject, {
      matchKey: options?.matchKey,
      dedupKey: options?.dedupKey,
    });

    if (notUtf8 !== undefined) {
      return notUtf8;
    }

    // SAFETY: public branded handle was constructed by this package with its internal metadata.
    const sigDef = signal as SignalDefinitionInternal<N, P, R>;
    const encodedPayload = encodeSchemaBytes(sigDef._payloadSchema, payload);

    if (!encodedPayload.ok) {
      return this.#refusedHere("NOT_SIGNALED", subject, makeInvalidCall(encodeRefusalCode(encodedPayload.error, "PAYLOAD_REFUSED"), "SIGNAL", encodedPayload.error.message, "payload"));
    }

    const payloadBytes = encodedPayload.value;

    const reply = await this.#dispatch(
      encodeSignalWorkflowInCaller({
        database: this.#database,
        call: {
          run: workflowRunIdToUuid(run.id),
          workflow: expectedWorkflowNameOfRef(run),
          form: run.form,
          signal: {
            name: sigDef.name,
            payload: payloadBytes,
            matchKey: matchKeyOnWire(sigDef, options?.matchKey),
            dedupKey: options?.dedupKey ?? null,
          },
          request: null,
        },
      }),
    );

    return this.#answerRead("SIGNAL", () => {
      if (!reply.answered) {
        return this.#notDone("NOT_SIGNALED", subject, this.#reasonOf(reply.meta, subject));
      }

      const ans = decodeSignalWorkflowInCallerAnswer(reply.meta, reply.values);

      const held = heldCallOfAnswer(ans.call, { verb: "SIGNAL", runsOf: RUNS_OF_SIGNAL_TARGET }, subject, undefined, signal);

      return makeOutcome("SIGNAL_HELD", { call: held }, this.#env.ledger, subject);
    });
  }

  async signalOrStart<I, O, E, N extends string, P, R>(
    workflow: WorkflowDefinition<I, O, E>,
    input: I,
    signal: SignalDefinition<N, P, R>,
    payload: P,
    options: SignalOrStartOptions,
  ): Promise<unknown> {
    const subject = "tx.afterCommit.signalOrStart";

    const notUtf8 = this.#textNotUtf8("NOT_SIGNALED_OR_STARTED", "SIGNAL_OR_START", subject, {
      key: onceKeyText(options.key),
      matchKey: options.matchKey,
      dedupKey: options.dedupKey,
    });

    if (notUtf8 !== undefined) {
      return notUtf8;
    }

    const optionRefusal = this.#optionRefusal("NOT_SIGNALED_OR_STARTED", "SIGNAL_OR_START", subject, options, SIGNAL_OR_START_KEYS);

    if (optionRefusal !== undefined) {
      return optionRefusal;
    }

    // SAFETY: runtime check and wire contract guarantee this narrowed type.
    const def = workflow as unknown as AnyWorkflowDefInternal;
    // SAFETY: public branded handle was constructed by this package with its internal metadata.
    const sigDef = signal as SignalDefinitionInternal<N, P, R>;
    let built: SchemaResult<StartWorkflowInCallerReqCallItem>;

    try {
      built = this.#buildStartItem(def, input, options);
    } catch (err) {
      if (err instanceof DurationNotWholeMicroseconds) {
        return this.#refusedHere("NOT_SIGNALED_OR_STARTED", subject, makeInvalidCall("DURATION_NOT_WHOLE_MICROSECONDS", "SIGNAL_OR_START", err.message, err.field));
      }

      throw err;
    }

    if (!built.ok) {
      return this.#refusedHere(
        "NOT_SIGNALED_OR_STARTED",
        subject,
        makeInvalidCall(encodeRefusalCode(built.error, "INPUT_REFUSED"), "SIGNAL_OR_START", built.error.message, "input"),
      );
    }

    const encodedPayload = encodeSchemaBytes(sigDef._payloadSchema, payload);

    if (!encodedPayload.ok) {
      return this.#refusedHere(
        "NOT_SIGNALED_OR_STARTED",
        subject,
        makeInvalidCall(encodeRefusalCode(encodedPayload.error, "PAYLOAD_REFUSED"), "SIGNAL_OR_START", encodedPayload.error.message, "payload"),
      );
    }

    const item = built.value;
    const payloadBytes = encodedPayload.value;

    const reply = await this.#dispatch(
      encodeSignalOrStartWorkflowInCaller({
        database: this.#database,
        call: {
          workflow: { name: def.name, version: def.version, form: workflowFormOnWire(def) },
          trace: sendTrace(),
          item,
          signal: {
            name: sigDef.name,
            payload: payloadBytes,
            matchKey: matchKeyOnWire(sigDef, options.matchKey),
            dedupKey: options.dedupKey ?? null,
          },
        },
      }),
    );

    return this.#answerRead("SIGNAL_OR_START", () => {
      if (!reply.answered) {
        return this.#notDone("NOT_SIGNALED_OR_STARTED", subject, this.#reasonOf(reply.meta, subject));
      }

      const ans = decodeSignalOrStartWorkflowInCallerAnswer(reply.meta, reply.values);
      const run = this.#workflowRun(workflow, onlyRun(preAssignedRuns(ans.call, subject), subject));

      return makeOutcome(
        "SIGNAL_OR_START_HELD",
        {
          run,
          call: heldCallOfAnswer(
            ans.call,
            { verb: "SIGNAL_OR_START", runsOf: runsOfWorkflowDefinition(def) },
            subject,
            workflow,
            signal,
          ),
        },
        this.#env.ledger,
        subject,
      );
    });
  }

  async rerun(
    source: AnyRunRef,
    options: CommandOptions,
    key: Once | undefined,
  ): Promise<unknown> {
    const keyed = key !== undefined;
    const subject = keyed ? "tx.afterCommit.rerunKeyed" : this.#unkeyedSubject("rerun");
    const unknown = unknownOption(options, keyed ? RERUN_KEYED_KEYS : RERUN_KEYS);

    if (unknown !== undefined) {
      return this.#refusedHere("NOT_RERUN", subject, makeInvalidCall(unknown.code, "RERUN", unknown.message, unknown.field));
    }

    const notUtf8 = this.#textNotUtf8("NOT_RERUN", "RERUN", subject, { reason: options.reason, key: onceKeyText(key) });

    if (notUtf8 !== undefined) {
      return notUtf8;
    }

    let encodedKey: SendTaskInCallerReqCallItemKey | null;

    try {
      encodedKey = encodeOnce(key);
    } catch (err) {
      if (err instanceof DurationNotWholeMicroseconds) {
        return this.#refusedHere("NOT_RERUN", subject, makeInvalidCall("DURATION_NOT_WHOLE_MICROSECONDS", "RERUN", err.message, err.field));
      }

      throw err;
    }

    const inline = !keyed && !this.#isOutbox;

    if (isWorkflowRunRef(source)) {
      const wfName = knownWorkflowName(source);
      const wfVersion = knownWorkflowVersion(source);

      const workflowForm =
        source.form === "GRAPH" ? ({ kind: "graph" } as const) : ({ kind: "durable_function" } as const);

      const workflow =
        wfName !== undefined && wfVersion !== undefined
          ? {
              name: wfName,
              version: wfVersion,
              form: workflowForm,
            }
          : null;

      const reply = await this.#dispatch(
        encodeRerunWorkflowRunInCaller({
          database: this.#database,
          call: {
            source: workflowRunIdToUuid(source.id),
            reason: options.reason,
            key: encodedKey,
            trace: sendTrace(),
            run: null,
            workflow,
            form: workflowForm,
          },
        }),
      );

      return this.#answerRead("RERUN", () => {
        if (!reply.answered) {
          return this.#notDone("NOT_RERUN", subject, this.#reasonOf(reply.meta, subject));
        }

        const ans = decodeRerunWorkflowRunInCallerAnswer(reply.meta, reply.values);

        if (inline) {
          if (ans.kind !== "written") {
            throw new PerennialDefect(subject, `expected an inline written workflow rerun, got ${ans.kind}`);
          }

          const run = workflowRefOfRerun(source, makeWorkflowRunIdFromUuid(ans.run), ans.call.definition);

          this.#remember(run.id);

          return makeOutcome("RERUN_ON_COMMIT", { run }, this.#env.ledger, subject);
        }

        const run = workflowRefOfRerun(source, makeWorkflowRunIdFromUuid(onlyRun(preAssignedRuns(ans.call, subject), subject)), ans.call.definition);

        this.#remember(run.id);

        const expectedRunsOf = wfName !== undefined ? ({ kind: "WORKFLOW_OF_ANY_VERSION", workflowName: wfName, form: source.form } as const) : undefined;

        return makeOutcome(
          "RERUN_HELD",
          {
            run,
            call: heldCallOfAnswer(
              ans.call,
              {
                verb: keyed ? "RERUN_KEYED" : "RERUN",
                runsOf: expectedRunsOf,
              },
              subject,
              runRefFactsOf(source).definition,
            ),
          },
          this.#env.ledger,
          subject,
        );
      });
    }

    const taskName = knownTaskName(source);

    const reply = await this.#dispatch(
      encodeRerunTaskRunInCaller({
        database: this.#database,
        call: {
          source: taskRunIdToUuid(source.id),
          reason: options.reason,
          key: encodedKey,
          trace: sendTrace(),
          run: null,
          task: taskName ?? null,
        },
      }),
    );

    return this.#answerRead("RERUN", () => {
      if (!reply.answered) {
        return this.#notDone("NOT_RERUN", subject, this.#reasonOf(reply.meta, subject));
      }

      const ans = decodeRerunTaskRunInCallerAnswer(reply.meta, reply.values);
      const outcome = ans.kind === "queued" ? undefined : ans.outcome;

      if (inline) {
        if (outcome?.kind !== "written") {
          throw new PerennialDefect(subject, "expected an inline written task rerun");
        }

        const run = taskRefOfSameDefinition(source, makeTaskRunIdFromUuid(outcome.outcome.run));

        this.#remember(run.id);

        return makeOutcome("RERUN_ON_COMMIT", { run }, this.#env.ledger, subject);
      }

      const call = ans.kind === "queued" ? ans.call : outcome?.call;

      if (call === undefined) {
        throw new PerennialDefect(subject, "the core answered with no call");
      }

      const run = taskRefOfSameDefinition(source, makeTaskRunIdFromUuid(onlyRun(preAssignedRuns(call, subject), subject)));

      this.#remember(run.id);

      return makeOutcome(
        "RERUN_HELD",
        {
          run,
          call: heldCallOfAnswer(
            call,
            { verb: keyed ? "RERUN_KEYED" : "RERUN", runsOf: taskName !== undefined ? runsOfTask(taskName) : undefined },
            subject,
            runRefFactsOf(source).definition,
          ),
        },
        this.#env.ledger,
        subject,
      );
    });
  }

  async sendBatch<I, O, E>(
    task: TaskDefinition<I, O, E>,
    items: readonly (SendOptionsOf & { readonly input: I })[],
    keyed: boolean,
  ): Promise<unknown> {
    const subject = keyed ? "tx.afterCommit.sendBatchKeyed" : this.#unkeyedSubject("sendBatch");
    // SAFETY: public branded handle was constructed by this package with its internal metadata.
    const def = task as TaskDefinitionInternal<I, O, E>;
    const encodedItems: SendTaskInCallerReqCallItem[] = [];

    for (let i = 0; i < items.length; i += 1) {
      const it = items[i];

      if (it === undefined) {
        return this.#itemRefusedHere("NOT_SENT", subject, i, missingBatchItem("SEND_BATCH", i));
      }

      if (keyed && it.key === undefined) {
        throw new PerennialDefect(subject, `item ${i} has no key: a keyed batch needs a key on every item`);
      }

      const refused = firstItemRefusal(it, keyed ? KEYED_SEND_KEYS : SEND_KEYS);

      if (refused !== undefined) {
        return this.#itemRefusedHere("NOT_SENT", subject, i, makeInvalidCall(refused.code, "SEND_BATCH", refused.message, refused.field));
      }

      let built: SchemaResult<SendTaskInCallerReqCallItem>;

      try {
        built = this.#buildSendItem(def, it.input, it);
      } catch (err) {
        if (err instanceof DurationNotWholeMicroseconds) {
          return this.#itemRefusedHere("NOT_SENT", subject, i, makeInvalidCall(err.code, "SEND_BATCH", err.message, err.field));
        }

        throw err;
      }

      if (!built.ok) {
        return this.#itemRefusedHere("NOT_SENT", subject, i, makeInvalidCall(encodeRefusalCode(built.error, "INPUT_REFUSED"), "SEND_BATCH", built.error.message, "input"));
      }

      encodedItems.push(built.value);
    }

    const reply = await this.#dispatch(
      encodeSendTaskBatchInCaller({
        database: this.#database,
        call: { task: { name: def.name }, trace: sendTrace(), items: encodedItems },
      }),
    );

    return this.#answerRead("SEND_BATCH", () => {
      if (!reply.answered) {
        return this.#notDone("NOT_SENT", subject, this.#reasonOf(reply.meta, subject));
      }

      const ans = decodeSendTaskBatchInCallerAnswer(reply.meta, reply.values);

      if (!keyed && !this.#isOutbox && ans.kind === "engine" && ans.outcome.kind === "written") {
        const runs = ans.outcome.answer.items.map((item) => this.#taskRun(task, item.run));

        return makeOutcome("BATCH_SENT_ON_COMMIT", { runs }, this.#env.ledger, subject);
      }

      const call = ans.kind === "queued" ? ans.call : ans.outcome.call;
      const runs = preAssignedRuns(call, subject).map((uuid) => this.#taskRun(task, uuid));

      const held = heldCallOfAnswer(
        call,
        { verb: keyed ? "SEND_BATCH_KEYED" : "SEND_BATCH", runsOf: runsOfTask(def.name) },
        subject,
        task,
      );

      return makeOutcome("SEND_BATCH_HELD", { runs, call: held }, this.#env.ledger, subject);
    });
  }

  async startBatch<I, O, E>(
    workflow: WorkflowDefinition<I, O, E>,
    items: readonly (StartOptionsOf & { readonly input: I })[],
    keyed: boolean,
  ): Promise<unknown> {
    const subject = keyed ? "tx.afterCommit.startBatchKeyed" : this.#unkeyedSubject("startBatch");
    // SAFETY: runtime check and wire contract guarantee this narrowed type.
    const def = workflow as unknown as AnyWorkflowDefInternal;
    const encodedItems: StartWorkflowInCallerReqCallItem[] = [];

    for (let i = 0; i < items.length; i += 1) {
      const it = items[i];

      if (it === undefined) {
        return this.#itemRefusedHere("NOT_STARTED", subject, i, missingBatchItem("START_BATCH", i));
      }

      if (keyed && it.key === undefined) {
        throw new PerennialDefect(subject, `item ${i} has no key: a keyed batch needs a key on every item`);
      }

      const refused = firstItemRefusal(it, keyed ? KEYED_START_KEYS : START_KEYS);

      if (refused !== undefined) {
        return this.#itemRefusedHere("NOT_STARTED", subject, i, makeInvalidCall(refused.code, "START_BATCH", refused.message, refused.field));
      }

      let built: SchemaResult<StartWorkflowInCallerReqCallItem>;

      try {
        built = this.#buildStartItem(def, it.input, it);
      } catch (err) {
        if (err instanceof DurationNotWholeMicroseconds) {
          return this.#itemRefusedHere("NOT_STARTED", subject, i, makeInvalidCall(err.code, "START_BATCH", err.message, err.field));
        }

        throw err;
      }

      if (!built.ok) {
        return this.#itemRefusedHere("NOT_STARTED", subject, i, makeInvalidCall(encodeRefusalCode(built.error, "INPUT_REFUSED"), "START_BATCH", built.error.message, "input"));
      }

      encodedItems.push(built.value);
    }

    const reply = await this.#dispatch(
      encodeStartWorkflowBatchInCaller({
        database: this.#database,
        call: { workflow: { name: def.name, version: def.version, form: workflowFormOnWire(def) }, trace: sendTrace(), items: encodedItems },
      }),
    );

    return this.#answerRead("START_BATCH", () => {
      if (!reply.answered) {
        return this.#notDone("NOT_STARTED", subject, this.#reasonOf(reply.meta, subject));
      }

      const ans = decodeStartWorkflowBatchInCallerAnswer(reply.meta, reply.values);

      if (ans.kind === "written") {
        if (keyed) {
          throw new PerennialDefect(subject, "expected a held keyed start batch, got written");
        }

        const started = ans.starts.map((start) => this.#workflowRun(workflow, start.run));

        return makeOutcome("BATCH_STARTED_ON_COMMIT", { runs: started }, this.#env.ledger, subject);
      }

      const runs = preAssignedRuns(ans.call, subject).map((uuid) => this.#workflowRun(workflow, uuid));

      return makeOutcome(
        "START_BATCH_HELD",
        {
          runs,
          call: heldCallOfAnswer(
            ans.call,
            { verb: keyed ? "START_BATCH_KEYED" : "START_BATCH", runsOf: runsOfWorkflowDefinition(def) },
            subject,
            workflow,
          ),
        },
        this.#env.ledger,
        subject,
      );
    });
  }
}

type Running = (call: Promise<unknown>) => Promise<unknown>;

/** The calls that make a new run with no key: the calls of `tx.now`, and calls of `tx.afterCommit` on an app database. */
function unkeyedCalls(inner: TransactionCalls, running: Running) {
  return {
    send: (task: AnyTaskDefinition, input: unknown, options?: SendOptionsOf) => running(inner.send(task, input, options, false)),
    sendBatch: (task: AnyTaskDefinition, items: readonly (SendOptionsOf & { readonly input: unknown })[]) =>
      running(inner.sendBatch(task, items, false)),
    start: (workflow: AnyWorkflowDefinition, input: unknown, options?: StartOptionsOf) =>
      running(inner.start(workflow, input, options, false)),
    startBatch: (workflow: AnyWorkflowDefinition, items: readonly (StartOptionsOf & { readonly input: unknown })[]) =>
      running(inner.startBatch(workflow, items, false)),
    rerun: (source: AnyRunRef, options: CommandOptions) => running(inner.rerun(source, options, undefined)),
  };
}

/** The calls that are held on each database: every keyed call and every signal. */
function heldCalls(inner: TransactionCalls, running: Running) {
  return {
    sendKeyed: (task: AnyTaskDefinition, input: unknown, options: SendOptionsOf) => running(inner.send(task, input, options, true)),
    sendBatchKeyed: (task: AnyTaskDefinition, items: readonly (SendOptionsOf & { readonly input: unknown })[]) =>
      running(inner.sendBatch(task, items, true)),
    startKeyed: (workflow: AnyWorkflowDefinition, input: unknown, options: StartOptionsOf) =>
      running(inner.start(workflow, input, options, true)),
    startBatchKeyed: (workflow: AnyWorkflowDefinition, items: readonly (StartOptionsOf & { readonly input: unknown })[]) =>
      running(inner.startBatch(workflow, items, true)),
    signal: (run: AnyWorkflowRunRef, signal: AnySignalDefinition, payload: unknown, options?: SignalOptions) =>
      running(inner.signal(run, signal, payload, options)),
    signalOrStart: (
      workflow: AnyWorkflowDefinition,
      input: unknown,
      signal: AnySignalDefinition,
      payload: unknown,
      options: SignalOrStartOptions,
    ) => running(inner.signalOrStart(workflow, input, signal, payload, options)),
    rerunKeyed: (source: AnyRunRef, options: CommandOptions & { readonly key: Once }) =>
      running(inner.rerun(source, options, options.key)),
  };
}

// ---- Public factories ----

function wireDispatcher(client: NativeCoreClient, connection: CallerConnection): CallerWireDispatcher {
  // One callback serves every call of the transaction: the statements of a call name their call.
  let onStatement: ((callId: bigint, arg: NativeCallerStatement) => void) | undefined;

  return (call: WireCall): Promise<NativeWireReply> => {
    const callback = onStatement ?? (onStatement = makeCallerStatementCallback(connection));

    return unwrapAsyncAtOnce("CoreClient.runCallerWire", () =>
      client.runCallerWire(call.meta, call.values, callback),
    );
  };
}

/** The transaction object of the Perennial database. The calls record themselves as running in `state`. */
function makeCallerTransaction<Conn extends CallerConnection>(
  connection: Conn,
  dispatch: CallerWireDispatcher,
  env: TransactionEnvironment,
  state: TransactionState,
): CallerTransaction<Conn> {
  const inner = new TransactionCalls(dispatch, { kind: "engine" }, env, state);
  const running: Running = (call) => runningCall(state, call);

  return {
    connection,
    // SAFETY: each member is the call of the interface with its overloads erased to one implementation signature; the
    // outcome of each call is built by `TransactionCalls` as the interface lists.
    now: unkeyedCalls(inner, running) as unknown as CallsNow,
    // SAFETY: as `now`.
    afterCommit: heldCalls(inner, running) as unknown as CallsAfterCommit,
  };
}

/** The transaction object of the app database `name`: every call is held. */
function makeOutboxTransaction<Conn extends CallerConnection>(
  connection: Conn,
  dispatch: CallerWireDispatcher,
  name: string,
  env: TransactionEnvironment,
  state: TransactionState,
): OutboxTransaction<Conn> {
  const inner = new TransactionCalls(dispatch, { kind: "app", name }, env, state);
  const running: Running = (call) => runningCall(state, call);

  return {
    connection,
    // SAFETY: each member is the call of the interface with its overloads erased to one implementation signature; the
    // outcome of each call is built by `TransactionCalls` as the interface lists.
    afterCommit: { ...unkeyedCalls(inner, running), ...heldCalls(inner, running) } as unknown as OutboxCallsAfterCommit,
  };
}

/** Runs the body of a database step with the transaction of the step. A statement or a call that the body left running
 * ends first, so that each one is a part of the step, and a refusal of it reaches the core before the step ends. A
 * statement or a call that starts after the body ended is refused. */
export async function inDatabaseStep<T>(
  stepTx: NativeCoreStepTx,
  options: {
    readonly valueCodec?: ValueCodec | undefined;
    readonly defaultRetention?: Retention | undefined;
    readonly ledger?: LedgerSlot;
  },
  body: (tx: CallerTransaction) => Promise<T>,
): Promise<T> {
  const state = newTransactionState();
  const stepConnection = createStepConnection(stepTx);

  const connection: StepConnection = Object.freeze({
    query: (text: string, params?: readonly unknown[]) =>
      state.open
        ? runningCall(state, stepConnection.query(text, params))
        : Promise.reject(refusedStatement("NO_OPEN_STEP", "the body of the database step has ended")),
  });

  const dispatch: CallerWireDispatcher = (call: WireCall): Promise<NativeWireReply> =>
    unwrapAsyncAtOnce("CoreStepTx.runCallerWire", () => stepTx.runCallerWire(call.meta, call.values));

  const tx = makeCallerTransaction<StepConnection>(
    connection,
    dispatch,
    { ledger: options.ledger, defaultRetention: options.defaultRetention, valueCodec: options.valueCodec },
    state,
  );

  try {
    return await body(tx);
  } finally {
    await endCalls(state);
  }
}

// ---- app.inTransaction ----

/** The transient cause that each SQLSTATE names for `BEGIN` and `COMMIT`: the rows of the table of the core
 * (`classify_transient_or_deploy`, core/db/src/db/failure.rs) whose code is a `TxBeginCommitTransient`. */
export const TRANSIENT_CODE_OF_SQLSTATE: ReadonlyMap<string, TxBeginCommitTransient> = new Map([
  ["08000", "DATABASE_CONNECTION_EXCEPTION"],
  ["08001", "DATABASE_UNREACHABLE"],
  ["08003", "DATABASE_CONNECTION_CLOSED"],
  ["08004", "DATABASE_CONNECTION_REJECTED"],
  ["08006", "DATABASE_CONNECTION_LOST"],
  ["08007", "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN"],
  ["08P01", "DATABASE_PROTOCOL_VIOLATION"],
  ["25P03", "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"],
  ["40000", "DATABASE_TRANSACTION_ROLLED_BACK"],
  ["40001", "DATABASE_TRANSACTION_CONFLICT"],
  ["40002", "DATABASE_TRANSACTION_INTEGRITY_VIOLATION"],
  ["40P01", "DATABASE_DEADLOCK_DETECTED"],
  ["53000", "DATABASE_SERVER_RESOURCES_EXHAUSTED"],
  ["53200", "DATABASE_SERVER_OUT_OF_MEMORY"],
  ["53300", "DATABASE_CONNECTION_LIMIT_REACHED"],
  ["55000", "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE"],
  ["55006", "DATABASE_OBJECT_IN_USE"],
  ["55P03", "DATABASE_LOCK_WAIT_TIMED_OUT"],
  ["57014", "DATABASE_STATEMENT_TIMED_OUT"],
  ["57P01", "DATABASE_SERVER_ADMIN_SHUTDOWN"],
  ["57P02", "DATABASE_SERVER_CRASH_SHUTDOWN"],
  ["57P03", "DATABASE_SERVER_UNAVAILABLE"],
  ["58030", "DATABASE_STORAGE_FAILED"],
  ["XX000", "DATABASE_SERVER_INTERNAL_ERROR"],
]);

/** What the driver told about a failed `BEGIN` or `COMMIT`, as a transient cause, or `undefined` when the failure is not
 * a passing fault of the database. */
function transientCodeOf(failure: DriverFailure): TxBeginCommitTransient | undefined {
  const named = failure.sqlstate === null ? undefined : TRANSIENT_CODE_OF_SQLSTATE.get(failure.sqlstate);

  return named ?? (failure.lostConnection ? "DATABASE_CONNECTION_LOST" : undefined);
}

/** SQLSTATE `statement_completion_unknown`: the server says that it does not know if the statement completed. */
const STATEMENT_COMPLETION_UNKNOWN = "40003";

/** SQLSTATE `idle_in_transaction_session_timeout`: the server ended the session while it waited for the next statement, so
 * it did not run the `COMMIT`. */
const IDLE_IN_TRANSACTION_SESSION_TIMEOUT = "25P03";

/** The SQLSTATEs that the server also gives when it ends the session or stops: no resources (53), a stop by an operator or
 * after a crash (57P), a failure of a file (58), an internal error (XX). */
const SQLSTATE_OF_A_SESSION_END = /^(?:53|57P|58|XX)/;

/**
 * Whether a failed `COMMIT` can have committed: the server gave no answer, an answer that leaves it open, or an answer
 * that ends the session. A server that ends a session, or stops, can do so after it wrote the commit: when the flush of the
 * write-ahead log fails, the recovery can find the commit. Only an `ERROR` says that the transaction ended with nothing
 * stored. When the severity is not known, a SQLSTATE that can end a session leaves it open.
 */
function commitMayHaveWorked(failure: DriverFailure): boolean {
  if (failure.lostConnection || failure.sqlstate === null || failure.sqlstate === STATEMENT_COMPLETION_UNKNOWN) {
    return true;
  }

  switch (failure.severity) {
    case "ERROR":
      return false;
    case "FATAL":
    case "PANIC":
      return failure.sqlstate !== IDLE_IN_TRANSACTION_SESSION_TIMEOUT;
    case "NOT_KNOWN":
      return SQLSTATE_OF_A_SESSION_END.test(failure.sqlstate);
  }
}

const TRANSACTION_CALL: CallName = "SEND";

function notCommitted(code: TxBeginCommitTransient, detail: string, ledger: LedgerSlot): NotCommitted {
  const reason: TransientError<TxBeginCommitTransient> = {
    kind: "TRANSIENT_ERROR",
    code,
    retry: "LATER",
    subject: { call: TRANSACTION_CALL },
    detail,
  };

  return makeOutcome("NOT_COMMITTED", { reason }, ledger, "app.inTransaction");
}

function maybeCommitted<T>(value: T, runIds: readonly (TaskRunId | WorkflowRunId)[], detail: string, ledger: LedgerSlot): MaybeCommitted<T> {
  const reason: OutcomeUnknowable = {
    kind: "OUTCOME_UNKNOWABLE",
    code: "OUTCOME_UNKNOWABLE",
    retry: "RECONCILE_BY_IDS",
    subject: { call: TRANSACTION_CALL },
    detail,
    runIds: [...runIds],
  };

  return makeOutcome("MAYBE_COMMITTED", { reason, value }, ledger, "app.inTransaction");
}

/** The command tag of the driver result of a transaction command: `"ROLLBACK"` for a `COMMIT` that PostgreSQL turned into
 * a rollback; `undefined` when the driver gives no tag. */
function commandTagOf(result: unknown): string | undefined {
  if (result !== null && typeof result === "object" && "command" in result && typeof result.command === "string") {
    return result.command;
  }

  return undefined;
}

/** Whether the open transaction is aborted: a statement that has no failure of its own fails. */
async function isAborted(connection: CallerConnection): Promise<boolean> {
  try {
    await connection.query("SELECT 1");

    return false;
  } catch {
    return true;
  }
}

/** Sends `COMMIT` and gives the outcome of the transaction. A failure that is no passing fault of the database (a
 * deferred constraint of the application) rolls back and is thrown as it is. */
async function commitTransaction<T>(
  connection: CallerConnection,
  state: TransactionState,
  value: T,
): Promise<TransactionOutcome<T>> {
  try {
    const result: unknown = await connection.query("COMMIT");

    return commandTagOf(result) === "ROLLBACK"
      ? makeOutcome("ROLLED_BACK", { value }, undefined, "app.inTransaction")
      : makeOutcome("COMMITTED", { value }, undefined, "app.inTransaction");
  } catch (err) {
    const failure = extractPgDriverError(err);

    if (commitMayHaveWorked(failure)) {
      return maybeCommitted(value, state.runIds, `no answer says whether the COMMIT worked: ${failure.message}`, undefined);
    }

    const code = transientCodeOf(failure);

    if (code !== undefined) {
      return notCommitted(code, `COMMIT failed: ${failure.message}`, undefined);
    }

    await rollbackQuietly(connection);

    throw err;
  }
}

/** SQLSTATE `in_failed_sql_transaction`: the open transaction is aborted. */
const IN_FAILED_SQL_TRANSACTION = "25P02";

/** Whether a transaction is open on a connection, before Perennial begins its own. */
type OpenTransaction =
  | { readonly kind: "NONE" }
  | { readonly kind: "OPEN" }
  | { readonly kind: "NOT_READ"; readonly thrown: unknown };

/** The transaction status that the driver keeps from the last answer of the server: node-postgres has it. `undefined` for
 * a driver, or a wrapper of one, that reports none. */
function openTransactionOfDriver(connection: CallerConnection): OpenTransaction | undefined {
  if (!("getTransactionStatus" in connection) || typeof connection.getTransactionStatus !== "function") {
    return undefined;
  }

  const status: unknown = connection.getTransactionStatus();

  switch (status) {
    case "I":
      return { kind: "NONE" };
    case "T":
    case "E":
      return { kind: "OPEN" };
    default:
      return undefined;
  }
}

/** The rows of a driver result: the result itself, or its `rows`. */
function driverRowsOf(raw: unknown): readonly unknown[] {
  if (Array.isArray(raw)) {
    return raw;
  }

  if (raw !== null && typeof raw === "object" && "rows" in raw && Array.isArray(raw.rows)) {
    return raw.rows;
  }

  throw new PerennialDefect("app.inTransaction", "driver fact missing: a query result is no rows array and has no rows array");
}

/** Asks the server with a setting that is local to the transaction: the second statement sees the token of the first one
 * only when both run in one open transaction. Two round trips. It raises no error, so the server logs nothing, and it
 * leaves nothing behind. The times of the statement and of the transaction are no such test: with the extended query
 * protocol they differ on an idle connection too. */
async function probeOpenTransaction(connection: CallerConnection): Promise<OpenTransaction> {
  // A token of hexadecimal digits and hyphens needs no quoting, and a pooler can give the two statements to two sessions.
  const token = randomUUID();

  let answer: unknown;

  try {
    await connection.query(`SELECT set_config('perennial.open_transaction', '${token}', true)`);
    answer = await connection.query(`SELECT 1 AS open WHERE current_setting('perennial.open_transaction', true) = '${token}'`);
  } catch (err) {
    // The open transaction of the caller is aborted: it takes no statement.
    return extractPgDriverError(err).sqlstate === IN_FAILED_SQL_TRANSACTION ? { kind: "OPEN" } : { kind: "NOT_READ", thrown: err };
  }

  return driverRowsOf(answer).length === 0 ? { kind: "NONE" } : { kind: "OPEN" };
}

/** The outcome of a transaction that did not begin, because `statement` failed with `err`. A failure that is no passing fault of the
 * database is thrown as it is. */
function notBegun(statement: "the check for an open transaction" | "BEGIN", err: unknown): NotCommitted {
  const failure = extractPgDriverError(err);
  const code = transientCodeOf(failure);

  if (code === undefined) {
    throw err;
  }

  return notCommitted(code, `${statement} failed: ${failure.message}`, undefined);
}

/**
 * Runs `body` in a transaction on `connection`: sends `BEGIN`, runs the body, then `COMMIT`, or `ROLLBACK` when a call
 * of the body failed. A call that the body left running ends first.
 *
 * Outcomes:
 * - `COMMITTED`: the commit worked; everything the body wrote or held is stored.
 * - `ROLLED_BACK`: a call or a statement of the body failed, so nothing is stored. `value` is what the body returned.
 * - `NOT_COMMITTED`: `BEGIN` or `COMMIT` failed with a passing fault of the database; nothing is stored.
 * - `MAYBE_COMMITTED`: the reply of `COMMIT` was lost, or the server ended the session at the `COMMIT`; `reason.runIds`
 *   are the runs that the body wrote or held.
 *
 * An exception of the body rolls the transaction back and is thrown again. A driver failure that is no passing fault
 * of the database (a permission or syntax failure of `BEGIN`) is thrown as it is: it is not a Perennial failure.
 * It does not close the connection.
 *
 * A connection that already has an open transaction is a defect, before `BEGIN`: PostgreSQL has no transaction in a
 * transaction, so the `COMMIT` would also commit what the caller wrote before the call.
 */
async function runInTransaction<Tx, T>(
  connection: CallerConnection,
  transactionOf: (state: TransactionState) => Tx,
  body: (tx: Tx) => Promise<T>,
): Promise<TransactionOutcome<T>> {
  const open = openTransactionOfDriver(connection) ?? (await probeOpenTransaction(connection));

  switch (open.kind) {
    case "NONE":
      break;
    case "OPEN":
      throw new PerennialDefect(
        "app.inTransaction",
        "the connection already has an open transaction, and the COMMIT of this call would end it; remove your BEGIN and put its statements in the body, or give another connection",
      );
    case "NOT_READ":
      return notBegun("the check for an open transaction", open.thrown);
  }

  let begun: unknown;

  try {
    begun = await connection.query("BEGIN");
  } catch (err) {
    return notBegun("BEGIN", err);
  }

  const state = newTransactionState();
  const tx = transactionOf(state);
  let value: T;

  try {
    value = await body(tx);
  } catch (err) {
    await endCalls(state);
    await rollbackQuietly(connection);

    throw err;
  }

  await endCalls(state);

  // The tag of `COMMIT` tells that PostgreSQL rolled back. A driver with no tag (`BEGIN` had none) is asked before it.
  if (state.failed || (commandTagOf(begun) === undefined && (await isAborted(connection)))) {
    await rollbackQuietly(connection);

    return makeOutcome("ROLLED_BACK", { value }, undefined, "app.inTransaction");
  }

  return commitTransaction(connection, state, value);
}

/** `ROLLBACK` after a failure. A failed rollback leaves the connection to the caller: nothing is stored either way. */
async function rollbackQuietly(connection: CallerConnection): Promise<void> {
  try {
    await connection.query("ROLLBACK");
  } catch {
    // The connection is lost or aborted; PostgreSQL drops the open transaction with it.
  }
}

/** The type of `app.inTransaction`: with no `database` the body gets a `CallerTransaction`; with `{ database }` it gets an
 * `OutboxTransaction` of that app database. */
export type InTransaction = <Conn extends CallerConnection, T>(
  connection: Conn,
  bodyOrOptions: ((tx: CallerTransaction<Conn>) => Promise<T>) | { readonly database: string },
  body?: (tx: OutboxTransaction<Conn>) => Promise<T>,
) => Promise<TransactionOutcome<T>>;

/** Whether `connection` is a pool of node-postgres (or of a driver with its API). It fits the type of a connection, but
 * its `BEGIN`, the statements of the body and its `COMMIT` would run on several connections. A pool counts its clients
 * in `totalCount`; one client has no such member. */
function isConnectionPool(connection: CallerConnection): boolean {
  return "totalCount" in connection && typeof connection.totalCount === "number" && "connect" in connection && typeof connection.connect === "function";
}

/**
 * Makes `app.inTransaction` for an app: `inTransaction(connection, body)` runs `body` in a transaction on the perennial
 * database, `inTransaction(connection, { database }, body)` in a transaction on the app database `database`.
 * A call with arguments of another shape is a defect (the types refuse it).
 */
export function createInTransaction(
  client: NativeCoreClient,
  definitions: Definitions,
  options: { readonly valueCodec?: ValueCodec | undefined; readonly ledger?: LedgerSlot },
): InTransaction {
  // SAFETY: public branded handle was constructed by this package with its internal metadata.
  const defaultRetention = (definitions as DefinitionsInternal)._defaultRetention;
  const env: TransactionEnvironment = { ledger: options.ledger, defaultRetention, valueCodec: options.valueCodec };

  return async <Conn extends CallerConnection, T>(
    connection: Conn,
    bodyOrOptions: ((tx: CallerTransaction<Conn>) => Promise<T>) | OutboxTransactionOptions,
    body?: (tx: OutboxTransaction<Conn>) => Promise<T>,
  ): Promise<TransactionOutcome<T>> => {
    if (isConnectionPool(connection)) {
      throw new PerennialDefect(
        "app.inTransaction",
        "the connection is a pool, which runs each statement on a connection of its choice; give one client of it (`await pool.connect()`)",
      );
    }

    const dispatch = wireDispatcher(client, connection);

    if (typeof bodyOrOptions === "function") {
      return runInTransaction(connection, (state) => makeCallerTransaction(connection, dispatch, env, state), bodyOrOptions);
    }

    if (body === undefined) {
      throw new PerennialDefect("app.inTransaction", "a call with { database } needs a body as its third argument");
    }

    // The outcome of a transaction has no refusal of an argument: an unknown key is a defect, before `BEGIN`.
    requireKnownOptions("app.inTransaction", bodyOrOptions, OUTBOX_TRANSACTION_KEYS);

    const { database } = bodyOrOptions;

    return runInTransaction(connection, (state) => makeOutboxTransaction(connection, dispatch, database, env, state), body);
  };
}
