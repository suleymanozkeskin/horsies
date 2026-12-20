// Caller transactions (`CallerTransaction`, `OutboxTransaction`) and
// database-step caller transaction adapter (`createDatabaseStepCallerTransaction`).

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
  SendTaskInCallerReqCallItemRunLimit,
  StartWorkflowInCallerReqCallItem,
  StartWorkflowInCallerReqCallItemDeadline,
} from "../_catalog/wire_ops.ts";
import { unwrapAsync, wrapNativeCallback } from "./bridge.ts";
import { sendTrace } from "./trace_context.ts";
import type {
  NativeCallerAnswer,
  NativeCallerCell,
  NativeCallerColumn,
  NativeCallerParam,
  NativeCallerStatement,
  NativeCoreClient,
  NativeCoreStepTx,
  NativeStepCell,
  NativeStepParam,
  NativeWireReply,
} from "./bridge.ts";
import type {
  DefinitionsInternal,
  DurableFunctionDefinitionInternal,
  GraphDefinitionInternal,
  RetentionInternal,
  RunLimitInternal,
  SignalDefinitionInternal,
  TaskDefinitionInternal,
} from "./definitions.ts";
import { DEFAULT_RETENTION_DAYS } from "./definitions.ts";
import {
  factsDefinitionOf,
  knownTaskName,
  knownWorkflowName,
  knownWorkflowVersion,
  makeTaskRunIdFromUuid,
  makeTaskRunRef,
  makeWorkflowRunIdFromUuid,
  makeWorkflowRunRef,
  taskRunIdToUuid,
  UTF8_ENCODER,
  workflowRunIdToUuid,
} from "./ids.ts";
import { makeHeldDeferredCall } from "./ids.ts";
import type {
  HeldRunsOf,
  TaskRunRefInternal,
  WireHeldCall,
  WorkflowRunRefInternal,
} from "./ids.ts";
import { makeOutcome } from "../api/outcomes.ts";
import type { LedgerSlot } from "../api/outcomes.ts";
import { HorsiesDefect, makeInvalidCall, refusalFromWireMeta } from "./results.ts";
import { encodeSchemaBytes, schemaOk } from "./schema.ts";
import type { SchemaResult } from "./schema.ts";
import type {
  AnyRunRef,
  AnyTaskDefinition,
  AnyWorkflowDefinition,
  AnyWorkflowRunRef,
  CallName,
  CallerConnection,
  CallerTransaction,
  CommandOptions,
  Deadline,
  Definitions,
  DurableRunRef,
  Duration,
  GraphRunRef,
  MaybeCommitted,
  NotCommitted,
  Once,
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
import { firstSendOptionRefusal } from "./send_option_checks.ts";
import { runLimitWireOf } from "./run_limit_key.ts";
import { firstTextNotUtf8, onceKeyText } from "./text_utf8.ts";
import { deadlineFact, onceFact, retentionFact } from "./definitions.ts";
import { DurationNotWholeMicroseconds, durationToMicros } from "./units.ts";
import { dateToMicros, workflowFormOnWire } from "./wire_convert.ts";

type AnyWorkflowDefInternal =
  | DurableFunctionDefinitionInternal<unknown, unknown, unknown>
  | GraphDefinitionInternal<unknown, unknown>;

type CallerDatabaseTarget =
  | { readonly kind: "horsies" }
  | { readonly kind: "app"; readonly name: string };

type CallerWireDispatcher = (call: WireCall) => Promise<NativeWireReply>;

/** How many levels of a driver error the search for its SQLSTATE follows; a code deeper than this is not found. */
const PG_ERROR_SEARCH_DEPTH_MAXIMUM = 4;

const MIN_SAFE_BIGINT = BigInt(Number.MIN_SAFE_INTEGER);
const MAX_SAFE_BIGINT = BigInt(Number.MAX_SAFE_INTEGER);
const SQLSTATE_PATTERN = /^[0-9A-Z]{5}$/;

const CONNECTION_ERROR_CODES: ReadonlySet<string> = new Set([
  "ECONNRESET",
  "ECONNREFUSED",
  "EPIPE",
  "ETIMEDOUT",
  "ENOTFOUND",
  "EHOSTUNREACH",
  "CONNECTION_ENDED",
  "CONNECTION_CLOSED",
  "CONNECTION_DESTROYED",
  "CONNECTION_CONNECT_TIMEOUT",
]);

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

  // SAFETY: runtime discriminant and codec validation match the narrowed result type.
  const def = (/* SAFETY: public branded handle was constructed by this package with its internal metadata. */ run as WorkflowRunRefInternal<unknown, unknown, unknown>)._definition as
    | { readonly name?: string }
    | undefined;

  return def?.name ?? null;
}

function makeRerunTaskRef<I, O, E>(source: TaskRunRef<I, O, E>, newRunUuid: string): TaskRunRef<I, O, E> {
  const newId = makeTaskRunIdFromUuid(newRunUuid);
  // SAFETY: public branded handle was constructed by this package with its internal metadata.
  const internal = source as TaskRunRefInternal<I, O, E>;
  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  const def = internal._definition as TaskDefinition<I, O, E> | undefined;

  if (def !== undefined && typeof def.ref === "function") {
    return def.ref(newId);
  }

  return makeTaskRunRef<I, O, E>(newId, internal._definition ?? factsDefinitionOf(source), internal._isUntyped);
}

function makeRerunWorkflowRef<I, O, E>(
  source: WorkflowRunRef<I, O, E>,
  newRunUuid: string,
): WorkflowRunRef<I, O, E> {
  const newId = makeWorkflowRunIdFromUuid(newRunUuid);
  // SAFETY: public branded handle was constructed by this package with its internal metadata.
  const internal = source as WorkflowRunRefInternal<I, O, E>;
  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  const def = internal._definition as WorkflowDefinition<I, O, E> | undefined;

  if (def !== undefined && typeof def.ref === "function") {
    return def.ref(newId);
  }

  return makeWorkflowRunRef<I, O, E>(newId, internal._definition ?? factsDefinitionOf(source), internal._isUntyped, source.form);
}

function encodeRetention(ret: Retention | RetentionInternal | undefined): SendTaskInCallerReqCallItemRetention {
  if (ret === undefined) {
    return { kind: "days", days: DEFAULT_RETENTION_DAYS };
  }

  const fact = retentionFact(ret);

  return fact.kind === "FOREVER" ? { kind: "forever" } : { kind: "days", days: fact.days };
}

function encodeDue(delay: Date | Duration | undefined): SendTaskInCallerReqCallItemDue {
  if (delay === undefined) {
    return { kind: "now" };
  }

  if (delay instanceof Date) {
    return { kind: "at", at: dateToMicros(delay) };
  }

  return { kind: "after", delay: durationToMicros(delay, "delay") };
}

function encodeTaskDeadline(deadline: Deadline | undefined): SendTaskInCallerReqCallItemDeadline | null {
  if (deadline === undefined) {
    return null;
  }

  const fact = deadlineFact(deadline);
  const scope = fact.scope === "BEFORE_EVERY_ATTEMPT" ? "every_attempt" : "first_attempt";

  if (fact.kind === "AT") {
    return { kind: "at", at: dateToMicros(fact.instant), scope };
  }

  return { kind: "after_due", after: durationToMicros(fact.duration, "deadline"), scope };
}

function encodeWorkflowDeadline(deadline: Duration | Date | undefined): StartWorkflowInCallerReqCallItemDeadline {
  if (deadline === undefined) {
    return { kind: "of_version" };
  }

  if (deadline instanceof Date) {
    return { kind: "at", at: dateToMicros(deadline) };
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
    : { key: fact.key, keep: { kind: "window", keep: durationToMicros(fact.keep.duration, "key.window") } };
}

function encodeRunLimit(
  limit: RunLimitInternal | undefined,
  input: unknown,
): SendTaskInCallerReqCallItemRunLimit | null {
  return limit === undefined ? null : runLimitWireOf(limit, input, "caller_tx");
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
      return new Date(Number(bridgeSlot(param.intValue, "intValue", param.kind) / 1_000n));
    case "INT2_ARRAY":
    case "INT4_ARRAY":
      return bridgeSlot(param.intArray, "intArray", param.kind).map((v) => Number(v));
    case "INT8_ARRAY":
      return bridgeSlot(param.intArray, "intArray", param.kind).map(safeBigIntParam);
    case "TEXT_ARRAY":
    case "UUID_ARRAY":
      return [...bridgeSlot(param.textArray, "textArray", param.kind)];
    case "BYTEA_ARRAY":
      return bridgeSlot(param.bytesArray, "bytesArray", param.kind).map(toNodeBuffer);
    case "TIMESTAMPTZ_ARRAY":
      return bridgeSlot(param.intArray, "intArray", param.kind).map((v) => new Date(Number(v / 1_000n)));
    default:
      throw new HorsiesDefect("caller_tx", `unsupported NativeCallerParam kind ${param.kind}`);
  }
}

function parseBigIntCell(val: unknown): bigint {
  if (typeof val === "bigint") {
    return val;
  }

  if (typeof val === "number") {
    if (!Number.isSafeInteger(val)) {
      throw new HorsiesDefect("caller column", `expected an integer value, got the non-integer or unsafe number ${String(val)}`);
    }

    return BigInt(val);
  }

  if (typeof val === "string") {
    try {
      return BigInt(val.trim());
    } catch {
      throw new HorsiesDefect("caller column", `expected an integer value, got the text ${JSON.stringify(val)}`);
    }
  }

  throw new HorsiesDefect("caller column", `expected integer value, got ${typeof val}`);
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

  throw new HorsiesDefect("caller column", `expected bytea Uint8Array/Buffer, got ${typeof val}`);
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

  throw new HorsiesDefect("caller column", `expected timestamptz value, got ${typeof val}`);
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
    let current = "";
    let inQuotes = false;
    let escaped = false;

    for (let i = 0; i < inner.length; i += 1) {
      const ch = inner[i];

      if (escaped) {
        current += ch;
        escaped = false;
        continue;
      }

      if (ch === "\\" && inQuotes) {
        escaped = true;
        continue;
      }

      if (ch === '"') {
        inQuotes = !inQuotes;
        continue;
      }

      if (ch === "," && !inQuotes) {
        items.push(current);
        current = "";
        continue;
      }

      current += ch;
    }

    items.push(current);

    return items;
  }

  throw new HorsiesDefect("caller column", `expected array value, got ${typeof val}`);
}

function convertJsCellToNative(val: unknown, valueType: string): NativeCallerCell {
  if (val === null || val === undefined) {
    return { isNull: true };
  }

  switch (valueType) {
    case "BOOL":
      return { isNull: false, boolValue: Boolean(val) };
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
      throw new HorsiesDefect("caller column", `unsupported caller column type ${valueType}`);
  }
}

function rowCountOf(raw: unknown): number {
  if (Array.isArray(raw)) {
    // SAFETY: an array driver result may carry the affected count as its own member.
    const record = raw as unknown as { readonly count?: unknown };
    const count = record.count;

    if (typeof count !== "number" || !Number.isSafeInteger(count)) {
      throw new HorsiesDefect("caller_tx", `driver fact missing: a NO_ROWS result is an array with no whole row count`);
    }

    return Math.max(0, count);
  }

  if (raw === null || typeof raw !== "object") {
    throw new HorsiesDefect("caller_tx", `driver fact missing: a NO_ROWS result has no row count (got ${String(raw)})`);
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
      throw new HorsiesDefect("caller_tx", `driver fact broken: a NO_ROWS result has a rowCount that is not a whole number (${String(rowCount)})`);
    }

    return Math.max(0, rowCount);
  }

  if (Object.hasOwn(record, "count")) {
    const count = record["count"];

    if (typeof count !== "number" || !Number.isSafeInteger(count)) {
      throw new HorsiesDefect("caller_tx", `driver fact broken: a NO_ROWS result has a count that is not a whole number (${String(count)})`);
    }

    return Math.max(0, count);
  }

  throw new HorsiesDefect("caller_tx", "driver fact missing: a NO_ROWS result has neither rowCount nor count");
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
      throw new HorsiesDefect("caller_tx", `driver fact missing: a result of shape ${resultKind} has no rows array`);
    }

    rawRows = rows;
  } else {
    throw new HorsiesDefect("caller_tx", `driver fact missing: a result of shape ${resultKind} is no rows array and no result object`);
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
          throw new HorsiesDefect("caller column", `driver fact missing: a row object has no column ${JSON.stringify(col.name)}`);
        }

        cells.push(convertJsCellToNative(record[col.name], col.valueType));
      }
    } else {
      throw new HorsiesDefect("caller_tx", `driver fact broken: a row of shape ${resultKind} is neither an array nor an object`);
    }

    convertedRows.push(cells);
  }

  return {
    ok: true,
    rows: convertedRows,
  };
}

function extractPgDriverError(err: unknown): {
  readonly sqlstate: string | null;
  readonly lostConnection: boolean;
  readonly message: string;
} {
  let sqlstate: string | null = null;
  let lostConnection = false;
  let codeText: string | undefined = undefined;

  const inspect = (obj: unknown, depth: number): void => {
    if (depth > PG_ERROR_SEARCH_DEPTH_MAXIMUM || obj === null || obj === undefined || typeof obj !== "object") {
      return;
    }

    // SAFETY: runtime check or wire JSON boundary guarantees an object/JSON value here.
    const rec = obj as Record<string, unknown>;
    const rawCode = rec["code"] ?? rec["sqlstate"];

    if (typeof rawCode === "string") {
      if (SQLSTATE_PATTERN.test(rawCode) && sqlstate === null) {
        sqlstate = rawCode;

        if (rawCode.startsWith("08")) {
          lostConnection = true;
        }
      } else {
        codeText = rawCode;

        if (CONNECTION_ERROR_CODES.has(rawCode)) {
          lostConnection = true;
        }
      }
    }

    if (rec["cause"] !== undefined) {
      inspect(rec["cause"], depth + 1);
    }
  };

  inspect(err, 0);

  const message =
    err instanceof Error ? `${err.name}: ${err.message}` : String(err);

  if (!lostConnection) {
    const lower = message.toLowerCase();

    if (
      lower.includes("connection terminated") ||
      lower.includes("connection closed") ||
      lower.includes("connection ended") ||
      lower.includes("client has encountered a connection error") ||
      lower.includes("broken pipe") ||
      lower.includes("socket hang up") ||
      lower.includes("econnreset") ||
      (codeText !== undefined && CONNECTION_ERROR_CODES.has(codeText))
    ) {
      lostConnection = true;
    }
  }

  return { sqlstate, lostConnection, message };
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

    throw new TypeError(`unsupported non-finite database step parameter: ${val}`);
  }

  if (typeof val === "string") {
    return { kind: "TEXT", textValue: val };
  }

  if (val instanceof Uint8Array) {
    return { kind: "BYTES", bytesValue: val };
  }

  if (val instanceof Date) {
    if (Number.isNaN(val.getTime())) {
      throw new TypeError("database step Date parameter is invalid");
    }

    return { kind: "TIMESTAMP", intValue: BigInt(val.getTime()) * 1_000n };
  }

  if (typeof val === "object") {
    return { kind: "JSON", textValue: JSON.stringify(val) };
  }

  throw new TypeError(`unsupported database step parameter type ${typeof val}`);
}

/** The member `slot` of a record of the native bridge that the bridge always sets for `kind` (`bridge/src/durable_context.rs`
 * and `bridge/src/caller_tx.rs` fill the member of each kind). A member that is not there is a defect. */
function bridgeSlot<T>(value: T | null | undefined, slot: string, kind: string): T {
  if (value === null || value === undefined) {
    throw new HorsiesDefect("caller_tx", `core fact missing: the record of the bridge for kind ${kind} has no ${slot}`);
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
      throw new HorsiesDefect("CoreStepTx.executeStatement", `unknown step cell kind ${cell.kind}`);
  }
}

function createStepConnection(stepTx: NativeCoreStepTx): CallerConnection {
  return Object.freeze({
    async query(
      text: string,
      params?: readonly unknown[],
    ): Promise<{ readonly rows: ReadonlyArray<ReadonlyArray<unknown>>; readonly rowCount: number }> {
      const encodedParams: NativeStepParam[] = (params ?? []).map(encodeStepParam);

      const outcome = await unwrapAsync("CoreStepTx.executeStatement", () =>
        stepTx.executeStatement(text, encodedParams),
      );

      if (outcome.kind === "ROWS") {
        const rows = bridgeSlot(outcome.rows, "rows", outcome.kind).map((row) => row.map(decodeStepCell));

        return { rows, rowCount: rows.length };
      }

      if (outcome.kind === "FAILED") {
        const sqlstate = outcome.sqlstate ?? undefined;
        const msg = bridgeSlot(outcome.message, "message", outcome.kind);

        // SAFETY: declared/system error union matches the validated error payload.
        const err = new Error(sqlstate !== undefined ? `${sqlstate}: ${msg}` : msg) as Error & {
          code?: string;
        };

        if (sqlstate !== undefined) {
          err.code = sqlstate;
        }

        throw err;
      }

      const refusal = bridgeSlot(outcome.refusal, "refusal", outcome.kind);
      const msg = bridgeSlot(outcome.message, "message", outcome.kind);
      // SAFETY: declared/system error union matches the validated error payload.
      const err = new Error(`${refusal}: ${msg}`) as Error & { code?: string };
      err.code = refusal;
      throw err;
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
  readonly runIds: (TaskRunId | WorkflowRunId)[];
}

function newTransactionState(): TransactionState {
  return { failed: false, open: true, runIds: [] };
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

    throw new HorsiesDefect(subject, "the core pre-assigned no run to this call");
  });
}

function onlyRun(runs: readonly string[], subject: string): string {
  const first = runs[0];

  if (first === undefined || runs.length !== 1) {
    throw new HorsiesDefect(subject, `expected one pre-assigned run, got ${runs.length}`);
  }

  return first;
}

type SendOptionsOf = Omit<SendOptions, "key"> & { readonly key?: Once | undefined };

type StartOptionsOf = Omit<StartOptions, "key"> & { readonly key?: Once | undefined };

/** The call name of the subject text of a transaction call (`tx.sendBatchKeyed` is `SEND_BATCH`). */
function callNameOfSubject(subject: string): CallName {
  const verb = subject.replace(/^tx\./u, "").replace(/Keyed$/u, "");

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
      throw new HorsiesDefect(subject, "the subject of a transaction call names no call");
  }
}

class HorsiesCallerTransaction<Conn extends CallerConnection> {
  readonly connection: Conn;
  readonly #dispatch: CallerWireDispatcher;
  readonly #database: CallerDatabaseTarget;
  readonly #env: TransactionEnvironment;
  readonly #state: TransactionState;

  constructor(
    connection: Conn,
    dispatch: CallerWireDispatcher,
    database: CallerDatabaseTarget,
    env: TransactionEnvironment,
    state: TransactionState,
  ) {
    this.connection = connection;
    this.#dispatch = (call: WireCall): Promise<NativeWireReply> =>
      state.open ? dispatch(call) : Promise.resolve(NOT_OPEN_REPLY);
    this.#database = database;
    this.#env = env;
    this.#state = state;
  }

  /** True for the transaction of an app database: every call is written to the outbox and held. */
  get #isOutbox(): boolean {
    return this.#database.kind === "app";
  }

  #retentionOf(own: Retention | undefined, definition: RetentionInternal | undefined): Retention | undefined {
    return own ?? definition ?? this.#env.defaultRetention;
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

    // SAFETY: a caller bypassing the public signature may pass a database step task, whose `kind` is "DATABASE_STEP_TASK".
    const isDatabaseStep = (def as { readonly kind?: string }).kind === "DATABASE_STEP_TASK";

    return schemaOk({
      input: encodedInput.value,
      priority: options?.priority ?? null,
      queue: options?.queue?.name ?? null,
      retention: isDatabaseStep && options?.retention === undefined
        ? null
        : encodeRetention(this.#retentionOf(options?.retention, def._retention)),
      due: encodeDue(options?.delay),
      deadline: encodeTaskDeadline(options?.deadline),
      key: encodeOnce(options?.key),
      runLimit: encodeRunLimit(def._runLimit, input),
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

    return schemaOk({
      input: encodedInput.value,
      priority: options?.priority ?? null,
      retention: encodeRetention(this.#retentionOf(options?.retention, def._retention)),
      due: encodeDue(options?.delay),
      deadline: encodeWorkflowDeadline(options?.deadline),
      key: encodeOnce(options?.key),
      runLimit: encodeRunLimit(def._runLimit, input),
      startedAt: null,
      run: null,
    });
  }

  /** The refusal of a call that holds a key or a name text that UTF-8 cannot encode, or `undefined` when every text
   * can be encoded. The call is not written and the transaction can only roll back. */
  #textNotUtf8<K extends string>(
    kind: K,
    call: CallName,
    subject: string,
    texts: Readonly<Record<string, string | null | undefined>>,
  ): { readonly kind: K; readonly reason: Reason } | undefined {
    const refused = firstTextNotUtf8(texts);

    return refused === undefined
      ? undefined
      : this.#notDone(kind, subject, makeInvalidCall("TEXT_NOT_UTF8", call, refused.message, refused.field));
  }

  /** The refusal of a call whose priority, retention or delay the wire cannot carry, or `undefined`. The call is not
   * written and the transaction can only roll back. */
  #optionRefusal<K extends string>(
    kind: K,
    call: CallName,
    subject: string,
    options: Parameters<typeof firstSendOptionRefusal>[0],
    fieldOverride: string | undefined,
  ): { readonly kind: K; readonly reason: Reason } | undefined {
    const refused = firstSendOptionRefusal(options);

    return refused === undefined
      ? undefined
      : this.#notDone(kind, subject, makeInvalidCall(refused.code, call, refused.message, fieldOverride ?? refused.field));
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
      throw new HorsiesDefect(subject, `the core sent ${refusal.kind} to a caller transaction call`);
    }

    return refusal;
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
    const subject = keyed ? "tx.sendKeyed" : "tx.send";
    const notUtf8 = this.#textNotUtf8("NOT_SENT", "SEND", subject, { key: onceKeyText(options?.key) });

    if (notUtf8 !== undefined) {
      return notUtf8;
    }

    const optionRefusal = this.#optionRefusal("NOT_SENT", "SEND", subject, options, undefined);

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
        return this.#notDone("NOT_SENT", subject, makeInvalidCall("DURATION_NOT_WHOLE_MICROSECONDS", "SEND", err.message, err.field));
      }

      throw err;
    }

    if (!built.ok) {
      return this.#notDone("NOT_SENT", subject, makeInvalidCall("INPUT_REFUSED", "SEND", built.error.message, "input"));
    }

    const item = built.value;

    const reply = await this.#dispatch(
      encodeSendTaskInCaller({
        database: this.#database,
        call: { task: { name: def.name }, trace: sendTrace(), item },
      }),
    );

    if (!reply.answered) {
      return this.#notDone("NOT_SENT", subject, this.#reasonOf(reply.meta, subject));
    }

    const ans = decodeSendTaskInCallerAnswer(reply.meta, reply.values);
    const outcome = ans.kind === "queued" ? undefined : ans.outcome;
    const call = ans.kind === "queued" ? ans.call : outcome?.call;

    if (call === undefined) {
      throw new HorsiesDefect(subject, "the core answered with no call");
    }

    if (!keyed && !this.#isOutbox && outcome?.kind === "written") {
      return makeOutcome("SENT_ON_COMMIT", { run: this.#taskRun(task, outcome.outcome.run) }, this.#env.ledger, subject);
    }

    const run = this.#taskRun(task, onlyRun(preAssignedRuns(call, subject), subject));

    const held = makeHeldDeferredCall(call, { verb: keyed ? "SEND_KEYED" : "SEND", runsOf: runsOfTask(def.name) }, subject, task);

    return makeOutcome("SEND_HELD", { run, call: held }, this.#env.ledger, subject);
  }

  async start<I, O, E>(
    workflow: WorkflowDefinition<I, O, E>,
    input: I,
    options: StartOptionsOf | undefined,
    keyed: boolean,
  ): Promise<unknown> {
    const subject = keyed ? "tx.startKeyed" : "tx.start";
    const notUtf8 = this.#textNotUtf8("NOT_STARTED", "START", subject, { key: onceKeyText(options?.key) });

    if (notUtf8 !== undefined) {
      return notUtf8;
    }

    const optionRefusal = this.#optionRefusal("NOT_STARTED", "START", subject, options, undefined);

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
        return this.#notDone("NOT_STARTED", subject, makeInvalidCall("DURATION_NOT_WHOLE_MICROSECONDS", "START", err.message, err.field));
      }

      throw err;
    }

    if (!built.ok) {
      return this.#notDone("NOT_STARTED", subject, makeInvalidCall("INPUT_REFUSED", "START", built.error.message, "input"));
    }

    const item = built.value;

    const reply = await this.#dispatch(
      encodeStartWorkflowInCaller({
        database: this.#database,
        call: { workflow: { name: def.name, version: def.version, form: workflowFormOnWire(def) }, trace: sendTrace(), item },
      }),
    );

    if (!reply.answered) {
      return this.#notDone("NOT_STARTED", subject, this.#reasonOf(reply.meta, subject));
    }

    const ans = decodeStartWorkflowInCallerAnswer(reply.meta, reply.values);
    const run = this.#workflowRun(workflow, onlyRun(preAssignedRuns(ans.call, subject), subject));

    const held = makeHeldDeferredCall(
      ans.call,
      { verb: keyed ? "START_KEYED" : "START", runsOf: runsOfWorkflowDefinition(def) },
      subject,
      workflow,
    );

    return makeOutcome("START_HELD", { run, call: held }, this.#env.ledger, subject);
  }

  async signal<N extends string, P, R>(
    run: AnyWorkflowRunRef,
    signal: SignalDefinition<N, P, R>,
    payload: P,
    options: SignalOptions | undefined,
  ): Promise<unknown> {
    const subject = "tx.signal";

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
      return this.#notDone("NOT_SIGNALED", subject, makeInvalidCall("PAYLOAD_REFUSED", "SIGNAL", encodedPayload.error.message, "payload"));
    }

    const payloadBytes = encodedPayload.value;

    const reply = await this.#dispatch(
      encodeSignalWorkflowInCaller({
        database: this.#database,
        call: {
          run: workflowRunIdToUuid(run.id),
          workflow: expectedWorkflowNameOfRef(run),
          signal: {
            name: sigDef.name,
            payload: payloadBytes,
            matchKey: options?.matchKey ?? null,
            dedupKey: options?.dedupKey ?? null,
          },
          request: null,
        },
      }),
    );

    if (!reply.answered) {
      return this.#notDone("NOT_SIGNALED", subject, this.#reasonOf(reply.meta, subject));
    }

    const ans = decodeSignalWorkflowInCallerAnswer(reply.meta, reply.values);

    const held = makeHeldDeferredCall(ans.call, { verb: "SIGNAL", runsOf: RUNS_OF_SIGNAL_TARGET }, subject, undefined, signal);

    return makeOutcome("SIGNAL_HELD", { call: held }, this.#env.ledger, subject);
  }

  async signalOrStart<I, O, E, N extends string, P, R>(
    workflow: WorkflowDefinition<I, O, E>,
    input: I,
    signal: SignalDefinition<N, P, R>,
    payload: P,
    options: SignalOrStartOptions,
  ): Promise<unknown> {
    const subject = "tx.signalOrStart";

    const notUtf8 = this.#textNotUtf8("NOT_SIGNALED_OR_STARTED", "SIGNAL_OR_START", subject, {
      key: onceKeyText(options.key),
      matchKey: options.matchKey,
      dedupKey: options.dedupKey,
    });

    if (notUtf8 !== undefined) {
      return notUtf8;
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
        return this.#notDone("NOT_SIGNALED_OR_STARTED", subject, makeInvalidCall("DURATION_NOT_WHOLE_MICROSECONDS", "SIGNAL_OR_START", err.message, err.field));
      }

      throw err;
    }

    if (!built.ok) {
      return this.#notDone(
        "NOT_SIGNALED_OR_STARTED",
        subject,
        makeInvalidCall("INPUT_REFUSED", "SIGNAL_OR_START", built.error.message, "input"),
      );
    }

    const encodedPayload = encodeSchemaBytes(sigDef._payloadSchema, payload);

    if (!encodedPayload.ok) {
      return this.#notDone(
        "NOT_SIGNALED_OR_STARTED",
        subject,
        makeInvalidCall("PAYLOAD_REFUSED", "SIGNAL_OR_START", encodedPayload.error.message, "payload"),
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
            matchKey: options.matchKey ?? null,
            dedupKey: options.dedupKey ?? null,
          },
        },
      }),
    );

    if (!reply.answered) {
      return this.#notDone("NOT_SIGNALED_OR_STARTED", subject, this.#reasonOf(reply.meta, subject));
    }

    const ans = decodeSignalOrStartWorkflowInCallerAnswer(reply.meta, reply.values);
    const run = this.#workflowRun(workflow, onlyRun(preAssignedRuns(ans.call, subject), subject));

    return makeOutcome(
      "SIGNAL_OR_START_HELD",
      {
        run,
        call: makeHeldDeferredCall(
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
  }

  async rerun(
    source: AnyRunRef,
    options: CommandOptions,
    key: Once | undefined,
  ): Promise<unknown> {
    const keyed = key !== undefined;
    const subject = keyed ? "tx.rerunKeyed" : "tx.rerun";
    const notUtf8 = this.#textNotUtf8("NOT_RERUN", "RERUN", subject, { reason: options.reason, key: onceKeyText(key) });

    if (notUtf8 !== undefined) {
      return notUtf8;
    }

    let encodedKey: SendTaskInCallerReqCallItemKey | null;

    try {
      encodedKey = encodeOnce(key);
    } catch (err) {
      if (err instanceof DurationNotWholeMicroseconds) {
        return this.#notDone("NOT_RERUN", subject, makeInvalidCall("DURATION_NOT_WHOLE_MICROSECONDS", "RERUN", err.message, err.field));
      }

      throw err;
    }

    const inline = !keyed && !this.#isOutbox;

    if (isWorkflowRunRef(source)) {
      const wfName = knownWorkflowName(source);
      const wfVersion = knownWorkflowVersion(source);

      const workflow =
        wfName !== undefined && wfVersion !== undefined
          ? {
              name: wfName,
              version: wfVersion,
              form: source.form === "GRAPH" ? ({ kind: "graph" } as const) : ({ kind: "durable_function" } as const),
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
          },
        }),
      );

      if (!reply.answered) {
        return this.#notDone("NOT_RERUN", subject, this.#reasonOf(reply.meta, subject));
      }

      const ans = decodeRerunWorkflowRunInCallerAnswer(reply.meta, reply.values);

      if (inline) {
        if (ans.kind !== "written") {
          throw new HorsiesDefect(subject, `expected an inline written workflow rerun, got ${ans.kind}`);
        }

        const run = makeRerunWorkflowRef(source, ans.run);

        this.#remember(run.id);

        return makeOutcome("RERUN_ON_COMMIT", { run }, this.#env.ledger, subject);
      }

      const run = makeRerunWorkflowRef(source, onlyRun(preAssignedRuns(ans.call, subject), subject));

      this.#remember(run.id);

      const expectedRunsOf =
        wfName !== undefined && wfVersion !== undefined
          ? runsOfWorkflow(wfName, wfVersion, source.form)
          : undefined;

      return makeOutcome(
        "RERUN_HELD",
        {
          run,
          call: makeHeldDeferredCall(
            ans.call,
            {
              verb: keyed ? "RERUN_KEYED" : "RERUN",
              runsOf: expectedRunsOf,
            },
            subject,
            (/* SAFETY: public branded handle was constructed by this package with its internal metadata. */ source as WorkflowRunRefInternal<unknown, unknown, unknown>)._definition,
          ),
        },
        this.#env.ledger,
        subject,
      );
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

    if (!reply.answered) {
      return this.#notDone("NOT_RERUN", subject, this.#reasonOf(reply.meta, subject));
    }

    const ans = decodeRerunTaskRunInCallerAnswer(reply.meta, reply.values);
    const outcome = ans.kind === "queued" ? undefined : ans.outcome;

    if (inline) {
      if (outcome?.kind !== "written") {
        throw new HorsiesDefect(subject, "expected an inline written task rerun");
      }

      const run = makeRerunTaskRef(source, outcome.outcome.run);

      this.#remember(run.id);

      return makeOutcome("RERUN_ON_COMMIT", { run }, this.#env.ledger, subject);
    }

    const call = ans.kind === "queued" ? ans.call : outcome?.call;

    if (call === undefined) {
      throw new HorsiesDefect(subject, "the core answered with no call");
    }

    const run = makeRerunTaskRef(source, onlyRun(preAssignedRuns(call, subject), subject));

    this.#remember(run.id);

    return makeOutcome(
      "RERUN_HELD",
      {
        run,
        call: makeHeldDeferredCall(
          call,
          { verb: keyed ? "RERUN_KEYED" : "RERUN", runsOf: taskName !== undefined ? runsOfTask(taskName) : undefined },
          subject,
          (/* SAFETY: public branded handle was constructed by this package with its internal metadata. */ source as TaskRunRefInternal<unknown, unknown, unknown>)._definition,
        ),
      },
      this.#env.ledger,
      subject,
    );
  }

  async sendBatch<I, O, E>(
    task: TaskDefinition<I, O, E>,
    items: readonly (SendOptionsOf & { readonly input: I })[],
    keyed: boolean,
  ): Promise<unknown> {
    const subject = keyed ? "tx.sendBatchKeyed" : "tx.sendBatch";
    // SAFETY: public branded handle was constructed by this package with its internal metadata.
    const def = task as TaskDefinitionInternal<I, O, E>;
    const encodedItems: SendTaskInCallerReqCallItem[] = [];

    for (let i = 0; i < items.length; i += 1) {
      const it = items[i];

      if (it === undefined) {
        continue;
      }

      if (keyed && it.key === undefined) {
        throw new HorsiesDefect(subject, `item ${i} has no key: a keyed batch needs a key on every item`);
      }

      const notUtf8 = this.#textNotUtf8("NOT_SENT", "SEND_BATCH", subject, { items: onceKeyText(it.key) });

      if (notUtf8 !== undefined) {
        return notUtf8;
      }

      const optionRefusal = this.#optionRefusal("NOT_SENT", "SEND_BATCH", subject, it, "items");

      if (optionRefusal !== undefined) {
        return optionRefusal;
      }

      let built: SchemaResult<SendTaskInCallerReqCallItem>;

      try {
        built = this.#buildSendItem(def, it.input, it);
      } catch (err) {
        if (err instanceof DurationNotWholeMicroseconds) {
          return this.#notDone(
            "NOT_SENT",
            subject,
            makeInvalidCall("DURATION_NOT_WHOLE_MICROSECONDS", "SEND_BATCH", `item ${i}: ${err.message}`, "items"),
          );
        }

        throw err;
      }

      if (!built.ok) {
        return this.#notDone(
          "NOT_SENT",
          subject,
          makeInvalidCall("INPUT_REFUSED", "SEND_BATCH", `item ${i}: ${built.error.message}`, "items"),
        );
      }

      encodedItems.push(built.value);
    }

    const reply = await this.#dispatch(
      encodeSendTaskBatchInCaller({
        database: this.#database,
        call: { task: { name: def.name }, trace: sendTrace(), items: encodedItems },
      }),
    );

    if (!reply.answered) {
      return this.#notDone("NOT_SENT", subject, this.#reasonOf(reply.meta, subject));
    }

    const ans = decodeSendTaskBatchInCallerAnswer(reply.meta, reply.values);

    if (!keyed && !this.#isOutbox && ans.kind === "horsies" && ans.outcome.kind === "written") {
      const runs = ans.outcome.answer.items.map((item) => this.#taskRun(task, item.run));

      return makeOutcome("BATCH_SENT_ON_COMMIT", { runs }, this.#env.ledger, subject);
    }

    const call = ans.kind === "queued" ? ans.call : ans.outcome.call;
    const runs = preAssignedRuns(call, subject).map((uuid) => this.#taskRun(task, uuid));

    const held = makeHeldDeferredCall(
      call,
      { verb: keyed ? "SEND_BATCH_KEYED" : "SEND_BATCH", runsOf: runsOfTask(def.name) },
      subject,
      task,
    );

    return makeOutcome("SEND_BATCH_HELD", { runs, call: held }, this.#env.ledger, subject);
  }

  async startBatch<I, O, E>(
    workflow: WorkflowDefinition<I, O, E>,
    items: readonly (StartOptionsOf & { readonly input: I })[],
    keyed: boolean,
  ): Promise<unknown> {
    const subject = keyed ? "tx.startBatchKeyed" : "tx.startBatch";
    // SAFETY: runtime check and wire contract guarantee this narrowed type.
    const def = workflow as unknown as AnyWorkflowDefInternal;
    const encodedItems: StartWorkflowInCallerReqCallItem[] = [];

    for (let i = 0; i < items.length; i += 1) {
      const it = items[i];

      if (it === undefined) {
        continue;
      }

      if (keyed && it.key === undefined) {
        throw new HorsiesDefect(subject, `item ${i} has no key: a keyed batch needs a key on every item`);
      }

      const notUtf8 = this.#textNotUtf8("NOT_STARTED", "START_BATCH", subject, { items: onceKeyText(it.key) });

      if (notUtf8 !== undefined) {
        return notUtf8;
      }

      const optionRefusal = this.#optionRefusal("NOT_STARTED", "START_BATCH", subject, it, "items");

      if (optionRefusal !== undefined) {
        return optionRefusal;
      }

      let built: SchemaResult<StartWorkflowInCallerReqCallItem>;

      try {
        built = this.#buildStartItem(def, it.input, it);
      } catch (err) {
        if (err instanceof DurationNotWholeMicroseconds) {
          return this.#notDone(
            "NOT_STARTED",
            subject,
            makeInvalidCall("DURATION_NOT_WHOLE_MICROSECONDS", "START_BATCH", `item ${i}: ${err.message}`, "items"),
          );
        }

        throw err;
      }

      if (!built.ok) {
        return this.#notDone(
          "NOT_STARTED",
          subject,
          makeInvalidCall("INPUT_REFUSED", "START_BATCH", `item ${i}: ${built.error.message}`, "items"),
        );
      }

      encodedItems.push(built.value);
    }

    const reply = await this.#dispatch(
      encodeStartWorkflowBatchInCaller({
        database: this.#database,
        call: { workflow: { name: def.name, version: def.version, form: workflowFormOnWire(def) }, trace: sendTrace(), items: encodedItems },
      }),
    );

    if (!reply.answered) {
      return this.#notDone("NOT_STARTED", subject, this.#reasonOf(reply.meta, subject));
    }

    const ans = decodeStartWorkflowBatchInCallerAnswer(reply.meta, reply.values);
    const runs = preAssignedRuns(ans.call, subject).map((uuid) => this.#workflowRun(workflow, uuid));

    return makeOutcome(
      "START_BATCH_HELD",
      {
        runs,
        call: makeHeldDeferredCall(
          ans.call,
          { verb: keyed ? "START_BATCH_KEYED" : "START_BATCH", runsOf: runsOfWorkflowDefinition(def) },
          subject,
          workflow,
        ),
      },
      this.#env.ledger,
      subject,
    );
  }
}

/**
 * The public tx object of v10. The class above holds the calls; this adapter gives each public name its form (a
 * keyed name sets `keyed`). It has no state of its own.
 */
function publicTransaction<Conn extends CallerConnection>(
  connection: Conn,
  inner: HorsiesCallerTransaction<Conn>,
): CallerTransaction<Conn> & OutboxTransaction<Conn> {
  const surface = {
    connection,
    send: (task: AnyTaskDefinition, input: unknown, options?: SendOptionsOf) => inner.send(task, input, options, false),
    sendKeyed: (task: AnyTaskDefinition, input: unknown, options: SendOptionsOf) => inner.send(task, input, options, true),
    sendBatch: (task: AnyTaskDefinition, items: readonly (SendOptionsOf & { readonly input: unknown })[]) =>
      inner.sendBatch(task, items, false),
    sendBatchKeyed: (task: AnyTaskDefinition, items: readonly (SendOptionsOf & { readonly input: unknown })[]) =>
      inner.sendBatch(task, items, true),
    start: (workflow: AnyWorkflowDefinition, input: unknown, options?: StartOptionsOf) =>
      inner.start(workflow, input, options, false),
    startKeyed: (workflow: AnyWorkflowDefinition, input: unknown, options: StartOptionsOf) =>
      inner.start(workflow, input, options, true),
    startBatch: (workflow: AnyWorkflowDefinition, items: readonly (StartOptionsOf & { readonly input: unknown })[]) =>
      inner.startBatch(workflow, items, false),
    startBatchKeyed: (workflow: AnyWorkflowDefinition, items: readonly (StartOptionsOf & { readonly input: unknown })[]) =>
      inner.startBatch(workflow, items, true),
    signal: (run: AnyWorkflowRunRef, signal: AnySignalDefinition, payload: unknown, options?: SignalOptions) =>
      inner.signal(run, signal, payload, options),
    signalOrStart: (
      workflow: AnyWorkflowDefinition,
      input: unknown,
      signal: AnySignalDefinition,
      payload: unknown,
      options: SignalOrStartOptions,
    ) => inner.signalOrStart(workflow, input, signal, payload, options),
    rerun: (source: AnyRunRef, options: CommandOptions) => inner.rerun(source, options, undefined),
    rerunKeyed: (source: AnyRunRef, options: CommandOptions & { readonly key: Once }) =>
      inner.rerun(source, options, options.key),
  };

  // SAFETY: each member is the call of the interface with its overloads erased to one implementation signature; the
  // outcome of each call is built by `HorsiesCallerTransaction` as the interface lists.
  return surface as unknown as CallerTransaction<Conn> & OutboxTransaction<Conn>;
}

// ---- Public factories ----

function wireDispatcher(client: NativeCoreClient, connection: CallerConnection): CallerWireDispatcher {
  return (call: WireCall): Promise<NativeWireReply> =>
    unwrapAsync("CoreClient.runCallerWire", () =>
      client.runCallerWire(call.meta, call.values, makeCallerStatementCallback(connection)),
    );
}

/** The one place that makes a transaction object. */
function makeTransaction<Conn extends CallerConnection>(
  connection: Conn,
  dispatch: CallerWireDispatcher,
  database: CallerDatabaseTarget,
  env: TransactionEnvironment,
  state: TransactionState,
): CallerTransaction<Conn> & OutboxTransaction<Conn> {
  return publicTransaction(connection, new HorsiesCallerTransaction<Conn>(connection, dispatch, database, env, state));
}

/** Build a `CallerTransaction` backed by a database step's active `NativeCoreStepTx`. */
export function createDatabaseStepCallerTransaction(
  stepTx: NativeCoreStepTx,
  options: {
    readonly valueCodec?: ValueCodec | undefined;
    readonly defaultRetention?: Retention | undefined;
    readonly ledger?: LedgerSlot;
  },
): CallerTransaction {
  const connection = createStepConnection(stepTx);

  const dispatch: CallerWireDispatcher = (call: WireCall): Promise<NativeWireReply> =>
    unwrapAsync("CoreStepTx.runCallerWire", () => stepTx.runCallerWire(call.meta, call.values));

  return makeTransaction<CallerConnection>(
    connection,
    dispatch,
    { kind: "horsies" },
    { ledger: options.ledger, defaultRetention: options.defaultRetention, valueCodec: options.valueCodec },
    newTransactionState(),
  );
}

// ---- app.inTransaction ----

/** What the driver told about a failed statement, as a transient cause of v10, or `undefined` when the failure is not
 * a passing fault of the database. */
function transientCodeOfDriverError(err: unknown): TxBeginCommitTransient | undefined {
  const info = extractPgDriverError(err);

  if (info.lostConnection) {
    return "DATABASE_CONNECTION_LOST";
  }

  switch (info.sqlstate) {
    case null:
      return undefined;
    case "40001":
      return "DATABASE_TRANSACTION_CONFLICT";
    case "40P01":
      return "DATABASE_DEADLOCK_DETECTED";
    case "40002":
      return "DATABASE_TRANSACTION_INTEGRITY_VIOLATION";
    case "57014":
      return "DATABASE_STATEMENT_TIMED_OUT";
    case "55P03":
      return "DATABASE_LOCK_WAIT_TIMED_OUT";
    case "53300":
      return "DATABASE_CONNECTION_LIMIT_REACHED";
    case "53200":
      return "DATABASE_SERVER_OUT_OF_MEMORY";
    case "53000":
      return "DATABASE_SERVER_RESOURCES_EXHAUSTED";
    case "57P01":
      return "DATABASE_SERVER_ADMIN_SHUTDOWN";
    case "57P02":
      return "DATABASE_SERVER_CRASH_SHUTDOWN";
    case "57P03":
      return "DATABASE_SERVER_UNAVAILABLE";
    case "XX000":
      return "DATABASE_SERVER_INTERNAL_ERROR";
    default:
      return undefined;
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

/** The command tag of a driver result of `COMMIT`: `"ROLLBACK"` when PostgreSQL turned the commit into a rollback. */
function commandTagOf(result: unknown): string | undefined {
  if (result !== null && typeof result === "object" && "command" in result && typeof result.command === "string") {
    return result.command;
  }

  return undefined;
}

/**
 * Runs `body` in a transaction on `connection`: sends `BEGIN`, runs the body, then `COMMIT`, or `ROLLBACK` when a call
 * of the body failed.
 *
 * Outcomes:
 * - `COMMITTED`: the commit worked; everything the body wrote or held is stored.
 * - `ROLLED_BACK`: a call or a statement of the body failed, so nothing is stored. `value` is what the body returned.
 * - `NOT_COMMITTED`: `BEGIN` or `COMMIT` failed with a passing fault of the database; nothing is stored.
 * - `MAYBE_COMMITTED`: the connection was lost during `COMMIT`; `reason.runIds` are the runs that the body wrote or held.
 *
 * An exception of the body rolls the transaction back and is thrown again. A driver failure that is no passing fault
 * of the database (a permission or syntax failure of `BEGIN`) is thrown as it is: it is not a horsies failure.
 * It does not close the connection.
 */
export async function runInTransaction<Conn extends CallerConnection, T>(
  client: NativeCoreClient,
  connection: Conn,
  target: CallerDatabaseTarget,
  env: TransactionEnvironment,
  body: (tx: CallerTransaction<Conn> & OutboxTransaction<Conn>) => Promise<T>,
): Promise<TransactionOutcome<T>> {
  try {
    await connection.query("BEGIN");
  } catch (err) {
    const code = transientCodeOfDriverError(err);

    if (code === undefined) {
      throw err;
    }

    return notCommitted(code, `BEGIN failed: ${extractPgDriverError(err).message}`, undefined);
  }

  const state = newTransactionState();
  const tx = makeTransaction<Conn>(connection, wireDispatcher(client, connection), target, env, state);
  let value: T;

  try {
    value = await body(tx);
  } catch (err) {
    state.open = false;
    await rollbackQuietly(connection);

    throw err;
  }

  state.open = false;

  if (state.failed) {
    await rollbackQuietly(connection);

    return makeOutcome("ROLLED_BACK", { value }, undefined, "app.inTransaction");
  }

  try {
    const result: unknown = await connection.query("COMMIT");

    if (commandTagOf(result) === "ROLLBACK") {
      return makeOutcome("ROLLED_BACK", { value }, undefined, "app.inTransaction");
    }
  } catch (err) {
    const info = extractPgDriverError(err);

    if (info.lostConnection) {
      return maybeCommitted(value, state.runIds, `the reply of COMMIT was lost: ${info.message}`, undefined);
    }

    const code = transientCodeOfDriverError(err);

    if (code === undefined) {
      await rollbackQuietly(connection);

      throw err;
    }

    return notCommitted(code, `COMMIT failed: ${info.message}`, undefined);
  }

  return makeOutcome("COMMITTED", { value }, undefined, "app.inTransaction");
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

/**
 * Makes `app.inTransaction` for an app: `inTransaction(connection, body)` runs `body` in a transaction on the horsies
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
    bodyOrOptions: ((tx: CallerTransaction<Conn>) => Promise<T>) | { readonly database: string },
    body?: (tx: OutboxTransaction<Conn>) => Promise<T>,
  ): Promise<TransactionOutcome<T>> => {
    if (typeof bodyOrOptions === "function") {
      return runInTransaction(client, connection, { kind: "horsies" }, env, bodyOrOptions);
    }

    if (body === undefined) {
      throw new HorsiesDefect("app.inTransaction", "a call with { database } needs a body as its third argument");
    }

    return runInTransaction(client, connection, { kind: "app", name: bodyOrOptions.database }, env, body);
  };
}
