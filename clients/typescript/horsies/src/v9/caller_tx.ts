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
  DeadlineInternal,
  DurableFunctionDefinitionInternal,
  GraphDefinitionInternal,
  OnceInternal,
  RetentionInternal,
  RunLimitInternal,
  SignalDefinitionInternal,
  TaskDefinitionInternal,
} from "./definitions.ts";
import {
  makeTaskRunIdFromUuid,
  makeWorkflowRunIdFromUuid,
  taskRunIdToUuid,
  UTF8_ENCODER,
  workflowRunIdToUuid,
} from "./ids.ts";
import type { TaskRunRefInternal, WorkflowRunRefInternal } from "./ids.ts";
import { HorsiesDefect, makeInvalidCall, ok, refusalFromWireMeta } from "./results.ts";
import { encodeSchemaBytes, SchemaValidationError } from "./schema.ts";
import type {
  BatchItem,
  BatchItemRefused,
  BatchItemRunLimitFull,
  BatchSent,
  CallerConnection,
  CallerTransaction,
  CallerTransactionFailed,
  Deadline,
  DeferredCall,
  DeployError,
  Duration,
  IdRangeClosed,
  InvalidCall,
  KeyConflict,
  KeyRunEndedInsideWindow,
  KeyRunEndedKeyKeptForever,
  KeyRunEnding,
  Ok,
  Once,
  OutboxTransaction,
  Queue,
  Refusal,
  RerunRefusedSourceCompleted,
  RerunRefusedSourceNotEnded,
  RerunSourceIsChild,
  Retention,
  RunDroppedByRetention,
  RunLimitFull,
  RunNotFound,
  RunNotFoundMayStillCommit,
  RunOfAnotherDefinition,
  Sent,
  SignalAwaitingReply,
  SignalBufferFull,
  SignalDedupKeyConflict,
  SignalDefinition,
  SignalRefusedWorkflowRunEnded,
  SignalRefusedWorkflowRunEnding,
  SignalSent,
  SignaledOrStarted,
  Started,
  TaskDefinition,
  TaskRunRef,
  TransientError,
  ValueCodec,
  ValueErased,
  WorkflowDefinition,
  WorkflowRunRef,
} from "./types.ts";
import { durationToMicros } from "./units.ts";
import { dateToMicros } from "./wire_convert.ts";

type AnyWorkflowDefInternal =
  | DurableFunctionDefinitionInternal<unknown, unknown, unknown>
  | GraphDefinitionInternal<unknown, unknown>;

type CallerDatabaseTarget =
  | { readonly kind: "horsies" }
  | { readonly kind: "app"; readonly name: string };

type CallerWireDispatcher = (call: WireCall) => Promise<NativeWireReply>;

type CallerTransactionRefusal = CallerTransactionFailed | InvalidCall | DeployError | TransientError;

type TxBatchRefusal = BatchItemRefused | CallerTransactionRefusal;

type RecordedRefusal =
  | RunNotFound
  | RunDroppedByRetention
  | RunNotFoundMayStillCommit
  | RunOfAnotherDefinition
  | InvalidCall;

type UnkeyedSendApplyRefusal = RunLimitFull | IdRangeClosed;

type KeyedSendApplyRefusal = KeyConflict | RunLimitFull | IdRangeClosed;

type UnkeyedStartApplyRefusal = RunLimitFull | IdRangeClosed;

type KeyedStartApplyRefusal = KeyConflict | RunLimitFull | IdRangeClosed;

type SignalApplyRefusal =
  | RunNotFound
  | RunDroppedByRetention
  | RunNotFoundMayStillCommit
  | RunOfAnotherDefinition
  | SignalRefusedWorkflowRunEnding
  | SignalRefusedWorkflowRunEnded
  | SignalBufferFull
  | SignalDedupKeyConflict
  | ValueErased;

type SignalOrStartApplyRefusal =
  | KeyConflict
  | KeyRunEnding
  | KeyRunEndedInsideWindow
  | KeyRunEndedKeyKeptForever
  | RunLimitFull
  | SignalBufferFull
  | SignalDedupKeyConflict
  | IdRangeClosed
  | ValueErased;

type TaskRerunApplyRefusal =
  | RunNotFound
  | RunDroppedByRetention
  | RunOfAnotherDefinition
  | RerunRefusedSourceCompleted
  | RerunRefusedSourceNotEnded
  | RunLimitFull
  | IdRangeClosed;

type KeyedTaskRerunApplyRefusal = TaskRerunApplyRefusal | KeyConflict;

type WorkflowRerunApplyRefusal = TaskRerunApplyRefusal | RerunSourceIsChild;

type KeyedWorkflowRerunApplyRefusal = WorkflowRerunApplyRefusal | KeyConflict;

type BatchApplyRefusal = BatchItemRefused | BatchItemRunLimitFull | IdRangeClosed;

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

// ---- DeferredCall helper ----

function createDeferredCall<S, R extends Refusal>(
  text: string,
  targetDef?: unknown,
  signalDef?: unknown,
): DeferredCall<S, R> {
  const deferred = {
    kind: "DEFERRED_CALL" as const,
    _text: text,
    _targetDef: targetDef,
    _signalDef: signalDef,
    toText(): string {
      return text;
    },
  };

  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  return Object.freeze(deferred) as DeferredCall<S, R>;
}

// ---- Ref & definition encoding helpers ----

function isWorkflowRunRef(
  run: TaskRunRef<unknown, unknown, unknown> | WorkflowRunRef<unknown, unknown, unknown>,
): run is WorkflowRunRef<unknown, unknown, unknown> {
  if ("workflowName" in run && typeof run.workflowName === "string") {
    return true;
  }

  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  const raw = run as unknown as { readonly kind?: string | undefined; readonly id: { readonly kind?: string; toText(): string } };

  return (
    raw.kind === "WORKFLOW_RUN" ||
    raw.id.kind === "WORKFLOW_RUN_ID" ||
    raw.id.toText().startsWith("wf_")
  );
}

function expectedWorkflowNameOfRef(run: WorkflowRunRef<unknown, unknown, unknown>): string {
  if (typeof run.workflowName === "string" && run.workflowName.length > 0) {
    return run.workflowName;
  }

  // SAFETY: runtime discriminant and codec validation match the narrowed result type.
  const def = (/* SAFETY: public branded handle was constructed by this package with its internal metadata. */ run as WorkflowRunRefInternal<unknown, unknown, unknown>)._definition as
    | { readonly name?: string }
    | undefined;

  return def?.name ?? "";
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

  const refObj = {
    id: newId,
    taskName: source.taskName,
    _definition: internal._definition,
    _isUntyped: internal._isUntyped,
  };

  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  return Object.freeze(refObj) as unknown as TaskRunRef<I, O, E>;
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

  const refObj = {
    id: newId,
    workflowName: source.workflowName,
    workflowVersion: source.workflowVersion,
    _definition: internal._definition,
    _isUntyped: internal._isUntyped,
  };

  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  return Object.freeze(refObj) as unknown as WorkflowRunRef<I, O, E>;
}

function encodeRetention(ret: Retention | RetentionInternal | undefined): SendTaskInCallerReqCallItemRetention {
  if (ret === undefined) {
    return { kind: "days", days: 30 };
  }

  // SAFETY: public branded handle was constructed by this package with its internal metadata.
  const internal = ret as RetentionInternal;

  if (internal._kind === "FOREVER" || internal._days === undefined) {
    return { kind: "forever" };
  }

  return { kind: "days", days: internal._days };
}

function encodeDue(delay: Date | Duration | undefined): SendTaskInCallerReqCallItemDue {
  if (delay === undefined) {
    return { kind: "now" };
  }

  if (delay instanceof Date) {
    return { kind: "at", at: dateToMicros(delay) };
  }

  return { kind: "after", delay: durationToMicros(delay) };
}

function encodeTaskDeadline(deadline: Deadline | undefined): SendTaskInCallerReqCallItemDeadline | null {
  if (deadline === undefined) {
    return null;
  }

  // SAFETY: public branded handle was constructed by this package with its internal metadata.
  const d = deadline as DeadlineInternal & { readonly _startBy?: Date | Duration | undefined };

  const scope: "first_attempt" | "every_attempt" =
    d._scope === "BEFORE_EVERY_ATTEMPT" ? "every_attempt" : "first_attempt";

  if (d._kind === "AT" && d._instant !== undefined) {
    return { kind: "at", at: dateToMicros(d._instant), scope };
  }

  if (d._kind === "AFTER" && d._duration !== undefined) {
    return { kind: "after_due", after: durationToMicros(d._duration), scope };
  }

  if (d._startBy instanceof Date) {
    return { kind: "at", at: dateToMicros(d._startBy), scope };
  }

  if (d._startBy !== undefined) {
    return { kind: "after_due", after: durationToMicros(d._startBy), scope };
  }

  return null;
}

function encodeWorkflowDeadline(deadline: Duration | Date | undefined): StartWorkflowInCallerReqCallItemDeadline {
  if (deadline === undefined) {
    return { kind: "of_version" };
  }

  if (deadline instanceof Date) {
    return { kind: "at", at: dateToMicros(deadline) };
  }

  return { kind: "after_due", after: durationToMicros(deadline) };
}

function encodeOnce(key: Once | undefined): SendTaskInCallerReqCallItemKey | null {
  if (key === undefined) {
    return null;
  }

  // SAFETY: public branded handle was constructed by this package with its internal metadata.
  const k = key as OnceInternal & { readonly _keep?: Duration | null | undefined };

  if (k._windowKind === "FOREVER" || (k._window === undefined && (k._keep === undefined || k._keep === null))) {
    return { key: k._key, keep: { kind: "forever" } };
  }

  const dur = k._window ?? k._keep;

  return {
    key: k._key,
    keep: {
      kind: "window",
      keep: dur !== undefined && dur !== null ? durationToMicros(dur) : 0,
    },
  };
}

function encodeRunLimit(
  limit: RunLimitInternal | undefined,
  input: unknown,
): SendTaskInCallerReqCallItemRunLimit | null {
  if (limit === undefined) {
    return null;
  }

  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  const withLimit = limit as unknown as { readonly limit?: { readonly name?: string } | undefined };
  const limitName = limit.name ?? withLimit.limit?.name ?? "";

  if (limit._scope === "WHOLE_LIMIT") {
    return { kind: "whole", limit: limitName };
  }

  if (limit._scope === "CREATING_RUN") {
    return { kind: "creating_run", limit: limitName };
  }

  const field = limit._keyField ?? "key";
  const keyVal = limit._keyFn !== undefined ? limit._keyFn(input) : "";

  return {
    kind: "input_field",
    limit: limitName,
    field,
    value: UTF8_ENCODER.encode(JSON.stringify(keyVal)),
  };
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

function convertNativeCallerParam(param: NativeCallerParam): unknown {
  if (param.kind.startsWith("NULL:")) {
    return null;
  }

  switch (param.kind) {
    case "BOOL":
      return param.boolValue ?? null;
    case "INT2":
    case "INT4":
      return param.intValue !== null && param.intValue !== undefined ? Number(param.intValue) : null;
    case "INT8":
      return param.intValue !== null && param.intValue !== undefined ? safeBigIntParam(param.intValue) : null;
    case "TEXT":
    case "UUID":
      return param.textValue ?? null;
    case "BYTEA":
      return param.bytesValue !== null && param.bytesValue !== undefined
        ? toNodeBuffer(param.bytesValue)
        : null;
    case "TIMESTAMPTZ":
      return param.intValue !== null && param.intValue !== undefined
        ? new Date(Number(param.intValue / 1_000n))
        : null;
    case "INT2_ARRAY":
    case "INT4_ARRAY":
      return (param.intArray ?? []).map((v) => Number(v));
    case "INT8_ARRAY":
      return (param.intArray ?? []).map(safeBigIntParam);
    case "TEXT_ARRAY":
    case "UUID_ARRAY":
      return [...(param.textArray ?? [])];
    case "BYTEA_ARRAY":
      return (param.bytesArray ?? []).map(toNodeBuffer);
    case "TIMESTAMPTZ_ARRAY":
      return (param.intArray ?? []).map((v) => new Date(Number(v / 1_000n)));
    default:
      throw new HorsiesDefect("caller_tx", `unsupported NativeCallerParam kind ${param.kind}`);
  }
}

function parseBigIntCell(val: unknown): bigint {
  if (typeof val === "bigint") {
    return val;
  }

  if (typeof val === "number") {
    return BigInt(Math.trunc(val));
  }

  if (typeof val === "string") {
    return BigInt(val.trim());
  }

  throw new TypeError(`expected integer value, got ${typeof val}`);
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

  throw new TypeError(`expected bytea Uint8Array/Buffer, got ${typeof val}`);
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

  throw new TypeError(`expected timestamptz value, got ${typeof val}`);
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

  throw new TypeError(`expected array value, got ${typeof val}`);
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
      throw new TypeError(`unsupported caller column type ${valueType}`);
  }
}

function convertDriverResultToNative(
  raw: unknown,
  resultKind: string,
  columns: ReadonlyArray<NativeCallerColumn>,
): NativeCallerAnswer {
  if (resultKind === "NO_ROWS") {
    let affected = 0;

    if (Array.isArray(raw)) {
      const count = (/* SAFETY: runtime check and wire contract guarantee this narrowed type. */ raw as unknown as { readonly count?: unknown }).count;

      if (typeof count === "number" && Number.isFinite(count)) {
        affected = Math.max(0, Math.trunc(count));
      }
    } else if (raw !== null && typeof raw === "object") {
      // SAFETY: runtime check or wire JSON boundary guarantees an object/JSON value here.
      const obj = raw as Record<string, unknown>;
      const rc = obj["rowCount"] ?? obj["count"];

      if (typeof rc === "number" && Number.isFinite(rc)) {
        affected = Math.max(0, Math.trunc(rc));
      }
    }

    return {
      ok: true,
      rowsAffected: BigInt(affected),
    };
  }

  let rawRows: readonly unknown[];

  if (Array.isArray(raw)) {
    rawRows = raw;
  } else if (raw !== null && typeof raw === "object" && Array.isArray((/* SAFETY: runtime check or wire JSON boundary guarantees an object/JSON value here. */ raw as Record<string, unknown>)["rows"])) {
    rawRows = /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ (/* SAFETY: runtime check or wire JSON boundary guarantees an object/JSON value here. */ raw as Record<string, unknown>)["rows"] as readonly unknown[];
  } else {
    rawRows = [];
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
      const fallbackValues = Object.values(record);

      for (let i = 0; i < columns.length; i += 1) {
        const col = columns[i];

        if (col === undefined) {
          continue;
        }

        const cellVal = Object.hasOwn(record, col.name) ? record[col.name] : fallbackValues[i];
        cells.push(convertJsCellToNative(cellVal, col.valueType));
      }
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
    if (depth > 4 || obj === null || obj === undefined || typeof obj !== "object") {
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

function decodeStepCell(cell: NativeStepCell): unknown {
  switch (cell.kind) {
    case "NULL":
      return null;
    case "TEXT":
    case "UUID":
      return cell.textValue ?? "";
    case "BYTES":
      return cell.bytesValue ?? new Uint8Array(0);
    case "INT64": {
      const v = cell.intValue ?? 0n;

      return v >= MIN_SAFE_BIGINT && v <= MAX_SAFE_BIGINT ? Number(v) : v;
    }

    case "FLOAT64":
      return cell.floatValue ?? 0;
    case "BOOL":
      return cell.boolValue ?? false;
    case "JSON":
      return cell.textValue !== null && cell.textValue !== undefined ? JSON.parse(cell.textValue) : null;
    case "TIMESTAMP": {
      const micros = cell.intValue ?? 0n;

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
        const rows = (outcome.rows ?? []).map((row) => row.map(decodeStepCell));

        return { rows, rowCount: rows.length };
      }

      if (outcome.kind === "FAILED") {
        const sqlstate = outcome.sqlstate ?? undefined;
        const msg = outcome.message ?? "database step statement failed";

        // SAFETY: declared/system error union matches the validated error payload.
        const err = new Error(sqlstate !== undefined ? `${sqlstate}: ${msg}` : msg) as Error & {
          code?: string;
        };

        if (sqlstate !== undefined) {
          err.code = sqlstate;
        }

        throw err;
      }

      const refusal = outcome.refusal ?? "REFUSED";
      const msg = outcome.message ?? "database step statement refused";
      // SAFETY: declared/system error union matches the validated error payload.
      const err = new Error(`${refusal}: ${msg}`) as Error & { code?: string };
      err.code = refusal;
      throw err;
    },
  });
}

// ---- Shared CallerTransaction / OutboxTransaction runtime ----

class HorsiesCallerTransaction<Conn extends CallerConnection> implements CallerTransaction<Conn> {
  readonly connection: Conn;
  readonly #dispatch: CallerWireDispatcher;
  readonly #database: CallerDatabaseTarget;
  readonly #valueCodec: ValueCodec | undefined;

  constructor(
    connection: Conn,
    dispatch: CallerWireDispatcher,
    database: CallerDatabaseTarget,
    valueCodec: ValueCodec | undefined,
  ) {
    this.connection = connection;
    this.#dispatch = dispatch;
    this.#database = database;
    this.#valueCodec = valueCodec;
  }

  #buildSendItem<I, O, E>(
    def: TaskDefinitionInternal<I, O, E>,
    input: I,
    options?: {
      readonly key?: Once | undefined;
      readonly deadline?: Deadline | undefined;
      readonly delay?: Duration | Date | undefined;
      readonly priority?: number | undefined;
      readonly retention?: Retention | undefined;
      readonly queue?: Queue | undefined;
    },
  ): SendTaskInCallerReqCallItem {
    return {
      input: encodeSchemaBytes(def._signature.input, input),
      priority: options?.priority ?? null,
      queue: options?.queue?.name ?? null,
      retention: encodeRetention(options?.retention ?? def._retention),
      due: encodeDue(options?.delay),
      deadline: encodeTaskDeadline(options?.deadline),
      key: encodeOnce(options?.key),
      runLimit: encodeRunLimit(def._runLimit, input),
      sentAt: null,
      run: null,
    };
  }

  #buildStartItem(
    def: AnyWorkflowDefInternal,
    input: unknown,
    options?: {
      readonly key?: Once | undefined;
      readonly deadline?: Duration | undefined;
      readonly delay?: Duration | Date | undefined;
      readonly priority?: number | undefined;
      readonly retention?: Retention | undefined;
    },
  ): StartWorkflowInCallerReqCallItem {
    return {
      input: encodeSchemaBytes(def._signature.input, input),
      priority: options?.priority ?? null,
      retention: encodeRetention(options?.retention ?? def._retention),
      due: encodeDue(options?.delay),
      deadline: encodeWorkflowDeadline(options?.deadline),
      key: encodeOnce(options?.key),
      runLimit: encodeRunLimit(def._runLimit, input),
      startedAt: null,
      run: null,
    };
  }

  send<I, O, E>(
    task: TaskDefinition<I, O, E>,
    input: NoInfer<I>,
    options?: {
      readonly deadline?: Deadline | undefined;
      readonly delay?: Duration | Date | undefined;
      readonly priority?: number | undefined;
      readonly retention?: Retention | undefined;
      readonly queue?: Queue | undefined;
    },
  ): Promise<Ok<Sent<TaskRunRef<I, O, E>>> | CallerTransactionRefusal>;
  send<I, O, E>(
    task: TaskDefinition<I, O, E>,
    input: NoInfer<I>,
    options: {
      readonly key: Once;
      readonly deadline?: Deadline | undefined;
      readonly delay?: Duration | Date | undefined;
      readonly priority?: number | undefined;
      readonly retention?: Retention | undefined;
      readonly queue?: Queue | undefined;
    },
  ): Promise<Ok<DeferredCall<Sent<TaskRunRef<I, O, E>>, KeyedSendApplyRefusal>> | CallerTransactionRefusal>;
  async send<I, O, E>(
    task: TaskDefinition<I, O, E>,
    input: NoInfer<I>,
    options?: {
      readonly key?: Once | undefined;
      readonly deadline?: Deadline | undefined;
      readonly delay?: Duration | Date | undefined;
      readonly priority?: number | undefined;
      readonly retention?: Retention | undefined;
      readonly queue?: Queue | undefined;
    },
  ): Promise<
    | Ok<Sent<TaskRunRef<I, O, E>>>
    | Ok<DeferredCall<Sent<TaskRunRef<I, O, E>>, KeyedSendApplyRefusal>>
    | CallerTransactionRefusal
  > {
    // SAFETY: public branded handle was constructed by this package with its internal metadata.
    const def = task as TaskDefinitionInternal<I, O, E>;
    let item: SendTaskInCallerReqCallItem;

    try {
      item = this.#buildSendItem(def, input, options);
    } catch (err) {
      if (err instanceof SchemaValidationError) {
        return makeInvalidCall("INPUT_REFUSED", "SEND", err.message, "input");
      }

      throw err;
    }

    const call = encodeSendTaskInCaller({
      database: this.#database,
      call: {
        task: { name: def.name },
        trace: null,
        item,
      },
    });

    const reply = await this.#dispatch(call);

    if (!reply.answered) {
      // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
      return refusalFromWireMeta(reply.meta) as CallerTransactionRefusal;
    }

    const ans = decodeSendTaskInCallerAnswer(reply.meta, reply.values);

    if (ans.kind === "queued") {
      return ok(createDeferredCall<Sent<TaskRunRef<I, O, E>>, KeyedSendApplyRefusal>(ans.call.text, task));
    }

    if (ans.outcome.kind === "deferred") {
      return ok(createDeferredCall<Sent<TaskRunRef<I, O, E>>, KeyedSendApplyRefusal>(ans.outcome.call.text, task));
    }

    // Written inline on horsies database.
    if (options?.key !== undefined || this.#database.kind === "app") {
      return ok(createDeferredCall<Sent<TaskRunRef<I, O, E>>, KeyedSendApplyRefusal>(ans.outcome.call.text, task));
    }

    const written = ans.outcome.outcome;

    return ok({
      run: task.ref(makeTaskRunIdFromUuid(written.run)),
      replayed: written.kind === "replayed",
    });
  }

  start<I, O, E>(
    workflow: WorkflowDefinition<I, O, E>,
    input: NoInfer<I>,
    options?: {
      readonly deadline?: Duration | undefined;
      readonly delay?: Duration | Date | undefined;
      readonly priority?: number | undefined;
      readonly retention?: Retention | undefined;
    },
  ): Promise<Ok<DeferredCall<Started<WorkflowRunRef<I, O, E>>, UnkeyedStartApplyRefusal>> | CallerTransactionRefusal>;
  start<I, O, E>(
    workflow: WorkflowDefinition<I, O, E>,
    input: NoInfer<I>,
    options: {
      readonly key: Once;
      readonly deadline?: Duration | undefined;
      readonly delay?: Duration | Date | undefined;
      readonly priority?: number | undefined;
      readonly retention?: Retention | undefined;
    },
  ): Promise<Ok<DeferredCall<Started<WorkflowRunRef<I, O, E>>, KeyedStartApplyRefusal>> | CallerTransactionRefusal>;
  async start<I, O, E>(
    workflow: WorkflowDefinition<I, O, E>,
    input: NoInfer<I>,
    options?: {
      readonly key?: Once | undefined;
      readonly deadline?: Duration | undefined;
      readonly delay?: Duration | Date | undefined;
      readonly priority?: number | undefined;
      readonly retention?: Retention | undefined;
    },
  ): Promise<
    | Ok<DeferredCall<Started<WorkflowRunRef<I, O, E>>, UnkeyedStartApplyRefusal>>
    | Ok<DeferredCall<Started<WorkflowRunRef<I, O, E>>, KeyedStartApplyRefusal>>
    | CallerTransactionRefusal
  > {
    // SAFETY: runtime check and wire contract guarantee this narrowed type.
    const def = workflow as unknown as AnyWorkflowDefInternal;
    let item: StartWorkflowInCallerReqCallItem;

    try {
      item = this.#buildStartItem(def, input, options);
    } catch (err) {
      if (err instanceof SchemaValidationError) {
        return makeInvalidCall("INPUT_REFUSED", "START", err.message, "input");
      }

      throw err;
    }

    const call = encodeStartWorkflowInCaller({
      database: this.#database,
      call: {
        workflow: { name: def.name, version: def.version },
        trace: null,
        item,
      },
    });

    const reply = await this.#dispatch(call);

    if (!reply.answered) {
      // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
      return refusalFromWireMeta(reply.meta) as CallerTransactionRefusal;
    }

    const ans = decodeStartWorkflowInCallerAnswer(reply.meta, reply.values);

    return ok(createDeferredCall<Started<WorkflowRunRef<I, O, E>>, KeyedStartApplyRefusal>(ans.call.text, workflow));
  }

  async signal<N extends string, P, R>(
    run: WorkflowRunRef<unknown, unknown, unknown>,
    signal: SignalDefinition<N, P, R>,
    payload: NoInfer<P>,
    options?: { readonly matchKey?: string | undefined; readonly dedupKey?: string | undefined },
  ): Promise<
    Ok<DeferredCall<[R] extends [never] ? SignalSent : SignalAwaitingReply<R>, SignalApplyRefusal>> | CallerTransactionRefusal
  > {
    // SAFETY: public branded handle was constructed by this package with its internal metadata.
    const sigDef = signal as SignalDefinitionInternal<N, P, R>;
    let payloadBytes: Uint8Array;

    try {
      payloadBytes = encodeSchemaBytes(sigDef._payloadSchema, payload);
    } catch (err) {
      if (err instanceof SchemaValidationError) {
        return makeInvalidCall("PAYLOAD_REFUSED", "SIGNAL", err.message, "payload");
      }

      throw err;
    }

    const call = encodeSignalWorkflowInCaller({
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
    });

    const reply = await this.#dispatch(call);

    if (!reply.answered) {
      // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
      return refusalFromWireMeta(reply.meta) as CallerTransactionRefusal;
    }

    const ans = decodeSignalWorkflowInCallerAnswer(reply.meta, reply.values);

    return ok(
      createDeferredCall<[R] extends [never] ? SignalSent : SignalAwaitingReply<R>, SignalApplyRefusal>(
        ans.call.text,
        undefined,
        signal,
      ),
    );
  }

  async signalOrStart<I, O, E, N extends string, P, R>(
    workflow: WorkflowDefinition<I, O, E>,
    input: NoInfer<I>,
    signal: SignalDefinition<N, P, R>,
    payload: NoInfer<P>,
    options: {
      readonly key: Once;
      readonly deadline?: Duration | undefined;
      readonly delay?: Duration | Date | undefined;
      readonly priority?: number | undefined;
      readonly retention?: Retention | undefined;
      readonly matchKey?: string | undefined;
      readonly dedupKey?: string | undefined;
    },
  ): Promise<
    | Ok<
        DeferredCall<
          SignaledOrStarted<WorkflowRunRef<I, O, E>, [R] extends [never] ? SignalSent : SignalAwaitingReply<R>>,
          SignalOrStartApplyRefusal
        >
      >
    | CallerTransactionRefusal
  > {
    // SAFETY: runtime check and wire contract guarantee this narrowed type.
    const def = workflow as unknown as AnyWorkflowDefInternal;
    // SAFETY: public branded handle was constructed by this package with its internal metadata.
    const sigDef = signal as SignalDefinitionInternal<N, P, R>;
    let item: StartWorkflowInCallerReqCallItem;
    let payloadBytes: Uint8Array;

    try {
      item = this.#buildStartItem(def, input, options);
    } catch (err) {
      if (err instanceof SchemaValidationError) {
        return makeInvalidCall("INPUT_REFUSED", "SIGNAL_OR_START", err.message, "input");
      }

      throw err;
    }

    try {
      payloadBytes = encodeSchemaBytes(sigDef._payloadSchema, payload);
    } catch (err) {
      if (err instanceof SchemaValidationError) {
        return makeInvalidCall("PAYLOAD_REFUSED", "SIGNAL_OR_START", err.message, "payload");
      }

      throw err;
    }

    const call = encodeSignalOrStartWorkflowInCaller({
      database: this.#database,
      call: {
        workflow: { name: def.name, version: def.version },
        trace: null,
        item,
        signal: {
          name: sigDef.name,
          payload: payloadBytes,
          matchKey: options.matchKey ?? null,
          dedupKey: options.dedupKey ?? null,
        },
      },
    });

    const reply = await this.#dispatch(call);

    if (!reply.answered) {
      // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
      return refusalFromWireMeta(reply.meta) as CallerTransactionRefusal;
    }

    const ans = decodeSignalOrStartWorkflowInCallerAnswer(reply.meta, reply.values);

    return ok(
      createDeferredCall<
        SignaledOrStarted<WorkflowRunRef<I, O, E>, [R] extends [never] ? SignalSent : SignalAwaitingReply<R>>,
        SignalOrStartApplyRefusal
      >(ans.call.text, workflow, signal),
    );
  }

  rerun<I, O, E>(
    source: TaskRunRef<I, O, E>,
    options: { readonly reason: string },
  ): Promise<
    | Ok<Sent<TaskRunRef<I, O, E>>>
    | RerunRefusedSourceCompleted
    | RerunRefusedSourceNotEnded
    | RecordedRefusal
    | CallerTransactionRefusal
  >;
  rerun<I, O, E>(
    source: WorkflowRunRef<I, O, E>,
    options: { readonly reason: string },
  ): Promise<
    | Ok<Started<WorkflowRunRef<I, O, E>>>
    | RerunRefusedSourceCompleted
    | RerunRefusedSourceNotEnded
    | RerunSourceIsChild
    | RecordedRefusal
    | CallerTransactionRefusal
  >;
  async rerun<I, O, E>(
    source: TaskRunRef<I, O, E> | WorkflowRunRef<I, O, E>,
    options: { readonly reason: string },
  ): Promise<
    | Ok<Sent<TaskRunRef<I, O, E>>>
    | Ok<Started<WorkflowRunRef<I, O, E>>>
    | RerunRefusedSourceCompleted
    | RerunRefusedSourceNotEnded
    | RerunSourceIsChild
    | RecordedRefusal
    | CallerTransactionRefusal
  > {
    if (isWorkflowRunRef(source)) {
      const call = encodeRerunWorkflowRunInCaller({
        database: this.#database,
        call: {
          source: workflowRunIdToUuid(source.id),
          reason: options.reason,
          key: null,
          trace: null,
          run: null,
        },
      });

      const reply = await this.#dispatch(call);

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return refusalFromWireMeta(reply.meta) as
          | RerunRefusedSourceCompleted
          | RerunRefusedSourceNotEnded
          | RerunSourceIsChild
          | RecordedRefusal
          | CallerTransactionRefusal;
      }

      const ans = decodeRerunWorkflowRunInCallerAnswer(reply.meta, reply.values);

      if (ans.kind === "written") {
        return ok({ run: makeRerunWorkflowRef(source, ans.run), replayed: false });
      }

      throw new HorsiesDefect("tx.rerun", `expected inline written workflow rerun, got ${ans.kind}`);
    }

    const call = encodeRerunTaskRunInCaller({
      database: this.#database,
      call: {
        source: taskRunIdToUuid(source.id),
        reason: options.reason,
        key: null,
        trace: null,
        run: null,
      },
    });

    const reply = await this.#dispatch(call);

    if (!reply.answered) {
      // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
      return refusalFromWireMeta(reply.meta) as
        | RerunRefusedSourceCompleted
        | RerunRefusedSourceNotEnded
        | RecordedRefusal
        | CallerTransactionRefusal;
    }

    const ans = decodeRerunTaskRunInCallerAnswer(reply.meta, reply.values);

    if (ans.kind === "horsies" && ans.outcome.kind === "written") {
      const out = ans.outcome.outcome;

      return ok({
        run: makeRerunTaskRef(source, out.run),
        replayed: out.kind === "replayed",
      });
    }

    throw new HorsiesDefect("tx.rerun", `expected inline written task rerun, got ${ans.kind}`);
  }

  rerunKeyed<I, O, E>(
    source: TaskRunRef<I, O, E>,
    options: { readonly reason: string; readonly key: Once },
  ): Promise<Ok<DeferredCall<Sent<TaskRunRef<I, O, E>>, KeyedTaskRerunApplyRefusal>> | CallerTransactionRefusal>;
  rerunKeyed<I, O, E>(
    source: WorkflowRunRef<I, O, E>,
    options: { readonly reason: string; readonly key: Once },
  ): Promise<Ok<DeferredCall<Started<WorkflowRunRef<I, O, E>>, KeyedWorkflowRerunApplyRefusal>> | CallerTransactionRefusal>;
  async rerunKeyed<I, O, E>(
    source: TaskRunRef<I, O, E> | WorkflowRunRef<I, O, E>,
    options: { readonly reason: string; readonly key: Once },
  ): Promise<
    | Ok<DeferredCall<Sent<TaskRunRef<I, O, E>>, KeyedTaskRerunApplyRefusal>>
    | Ok<DeferredCall<Started<WorkflowRunRef<I, O, E>>, KeyedWorkflowRerunApplyRefusal>>
    | CallerTransactionRefusal
  > {
    if (isWorkflowRunRef(source)) {
      const call = encodeRerunWorkflowRunInCaller({
        database: this.#database,
        call: {
          source: workflowRunIdToUuid(source.id),
          reason: options.reason,
          key: encodeOnce(options.key),
          trace: null,
          run: null,
        },
      });

      const reply = await this.#dispatch(call);

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return refusalFromWireMeta(reply.meta) as CallerTransactionRefusal;
      }

      const ans = decodeRerunWorkflowRunInCallerAnswer(reply.meta, reply.values);

      return ok(
        createDeferredCall<Started<WorkflowRunRef<I, O, E>>, KeyedWorkflowRerunApplyRefusal>(
          ans.call.text,
          (/* SAFETY: public branded handle was constructed by this package with its internal metadata. */ source as WorkflowRunRefInternal<I, O, E>)._definition,
        ),
      );
    }

    const call = encodeRerunTaskRunInCaller({
      database: this.#database,
      call: {
        source: taskRunIdToUuid(source.id),
        reason: options.reason,
        key: encodeOnce(options.key),
        trace: null,
        run: null,
      },
    });

    const reply = await this.#dispatch(call);

    if (!reply.answered) {
      // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
      return refusalFromWireMeta(reply.meta) as CallerTransactionRefusal;
    }

    const ans = decodeRerunTaskRunInCallerAnswer(reply.meta, reply.values);
    const callText = ans.kind === "queued" ? ans.call.text : ans.outcome.call.text;

    return ok(
      createDeferredCall<Sent<TaskRunRef<I, O, E>>, KeyedTaskRerunApplyRefusal>(
        callText,
        (/* SAFETY: public branded handle was constructed by this package with its internal metadata. */ source as TaskRunRefInternal<I, O, E>)._definition,
      ),
    );
  }

  async sendBatch<I, O, E>(
    task: TaskDefinition<I, O, E>,
    items: readonly (Omit<BatchItem<NoInfer<I>, Deadline>, "key"> & { readonly key?: never })[],
  ): Promise<Ok<BatchSent<Sent<TaskRunRef<I, O, E>>>> | TxBatchRefusal> {
    // SAFETY: public branded handle was constructed by this package with its internal metadata.
    const def = task as TaskDefinitionInternal<I, O, E>;
    const encodedItems: SendTaskInCallerReqCallItem[] = [];

    for (let i = 0; i < items.length; i += 1) {
      const it = items[i];

      if (it === undefined) {
        continue;
      }

      try {
        encodedItems.push(this.#buildSendItem(def, it.input, it));
      } catch (err) {
        if (err instanceof SchemaValidationError) {
          return makeInvalidCall("INPUT_REFUSED", "SEND_BATCH", `item ${i}: ${err.message}`, "items");
        }

        throw err;
      }
    }

    const call = encodeSendTaskBatchInCaller({
      database: this.#database,
      call: {
        task: { name: def.name },
        trace: null,
        items: encodedItems,
      },
    });

    const reply = await this.#dispatch(call);

    if (!reply.answered) {
      // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
      return refusalFromWireMeta(reply.meta) as TxBatchRefusal;
    }

    const ans = decodeSendTaskBatchInCallerAnswer(reply.meta, reply.values);

    if (ans.kind === "horsies" && ans.outcome.kind === "written") {
      const answers: Sent<TaskRunRef<I, O, E>>[] = ans.outcome.answer.items.map((item) => ({
        run: task.ref(makeTaskRunIdFromUuid(item.run)),
        replayed: item.kind === "replayed",
      }));

      return ok({ kind: "BATCH_SENT", answers });
    }

    throw new HorsiesDefect("tx.sendBatch", `expected inline written task batch, got ${ans.kind}`);
  }

  async sendBatchKeyed<I, O, E>(
    task: TaskDefinition<I, O, E>,
    items: readonly BatchItem<NoInfer<I>, Deadline>[],
  ): Promise<Ok<DeferredCall<BatchSent<Sent<TaskRunRef<I, O, E>>>, BatchApplyRefusal>> | TxBatchRefusal> {
    // SAFETY: public branded handle was constructed by this package with its internal metadata.
    const def = task as TaskDefinitionInternal<I, O, E>;
    const encodedItems: SendTaskInCallerReqCallItem[] = [];

    if (this.#database.kind === "horsies") {
      const unkeyedAt = items.findIndex((item) => item.key === undefined);

      // The core writes a batch without a keyed item inline and answers no deferred call. Refuse before any write.
      if (unkeyedAt !== -1) {
        throw new HorsiesDefect(
          "tx.sendBatchKeyed",
          `item ${unkeyedAt} has no key; every item of a keyed batch on the horsies database needs a key (use sendBatch for unkeyed items)`,
        );
      }
    }

    for (let i = 0; i < items.length; i += 1) {
      const it = items[i];

      if (it === undefined) {
        continue;
      }

      try {
        encodedItems.push(this.#buildSendItem(def, it.input, it));
      } catch (err) {
        if (err instanceof SchemaValidationError) {
          return makeInvalidCall("INPUT_REFUSED", "SEND_BATCH", `item ${i}: ${err.message}`, "items");
        }

        throw err;
      }
    }

    const call = encodeSendTaskBatchInCaller({
      database: this.#database,
      call: {
        task: { name: def.name },
        trace: null,
        items: encodedItems,
      },
    });

    const reply = await this.#dispatch(call);

    if (!reply.answered) {
      // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
      return refusalFromWireMeta(reply.meta) as TxBatchRefusal;
    }

    const ans = decodeSendTaskBatchInCallerAnswer(reply.meta, reply.values);
    const callText = ans.kind === "queued" ? ans.call.text : ans.outcome.call.text;

    return ok(
      createDeferredCall<BatchSent<Sent<TaskRunRef<I, O, E>>>, BatchApplyRefusal>(callText, task),
    );
  }

  async startBatch<I, O, E>(
    workflow: WorkflowDefinition<I, O, E>,
    items: readonly BatchItem<NoInfer<I>, Duration>[],
  ): Promise<Ok<DeferredCall<BatchSent<Started<WorkflowRunRef<I, O, E>>>, BatchApplyRefusal>> | TxBatchRefusal> {
    // SAFETY: runtime check and wire contract guarantee this narrowed type.
    const def = workflow as unknown as AnyWorkflowDefInternal;
    const encodedItems: StartWorkflowInCallerReqCallItem[] = [];

    for (let i = 0; i < items.length; i += 1) {
      const it = items[i];

      if (it === undefined) {
        continue;
      }

      try {
        encodedItems.push(this.#buildStartItem(def, it.input, it));
      } catch (err) {
        if (err instanceof SchemaValidationError) {
          return makeInvalidCall("INPUT_REFUSED", "START_BATCH", `item ${i}: ${err.message}`, "items");
        }

        throw err;
      }
    }

    const call = encodeStartWorkflowBatchInCaller({
      database: this.#database,
      call: {
        workflow: { name: def.name, version: def.version },
        trace: null,
        items: encodedItems,
      },
    });

    const reply = await this.#dispatch(call);

    if (!reply.answered) {
      // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
      return refusalFromWireMeta(reply.meta) as TxBatchRefusal;
    }

    const ans = decodeStartWorkflowBatchInCallerAnswer(reply.meta, reply.values);

    return ok(
      createDeferredCall<BatchSent<Started<WorkflowRunRef<I, O, E>>>, BatchApplyRefusal>(ans.call.text, workflow),
    );
  }

  // Expose codec field read for future outbox decode extensions without unused private warning.
  get _codec(): ValueCodec | undefined {
    return this.#valueCodec;
  }
}

class HorsiesOutboxTransaction<Conn extends CallerConnection> implements OutboxTransaction<Conn> {
  readonly connection: Conn;
  readonly #inner: HorsiesCallerTransaction<Conn>;
  readonly #dispatch: CallerWireDispatcher;
  readonly #database: { readonly kind: "app"; readonly name: string };

  constructor(
    connection: Conn,
    dispatch: CallerWireDispatcher,
    databaseName: string,
    valueCodec: ValueCodec | undefined,
  ) {
    this.connection = connection;
    this.#database = { kind: "app", name: databaseName };
    this.#dispatch = dispatch;
    this.#inner = new HorsiesCallerTransaction<Conn>(connection, dispatch, this.#database, valueCodec);
  }

  send<I, O, E>(
    task: TaskDefinition<I, O, E>,
    input: NoInfer<I>,
    options?: {
      readonly deadline?: Deadline | undefined;
      readonly delay?: Duration | Date | undefined;
      readonly priority?: number | undefined;
      readonly retention?: Retention | undefined;
      readonly queue?: Queue | undefined;
    },
  ): Promise<Ok<DeferredCall<Sent<TaskRunRef<I, O, E>>, UnkeyedSendApplyRefusal>> | CallerTransactionRefusal>;
  send<I, O, E>(
    task: TaskDefinition<I, O, E>,
    input: NoInfer<I>,
    options: {
      readonly key: Once;
      readonly deadline?: Deadline | undefined;
      readonly delay?: Duration | Date | undefined;
      readonly priority?: number | undefined;
      readonly retention?: Retention | undefined;
      readonly queue?: Queue | undefined;
    },
  ): Promise<Ok<DeferredCall<Sent<TaskRunRef<I, O, E>>, KeyedSendApplyRefusal>> | CallerTransactionRefusal>;
  async send<I, O, E>(
    task: TaskDefinition<I, O, E>,
    input: NoInfer<I>,
    options?: {
      readonly key?: Once | undefined;
      readonly deadline?: Deadline | undefined;
      readonly delay?: Duration | Date | undefined;
      readonly priority?: number | undefined;
      readonly retention?: Retention | undefined;
      readonly queue?: Queue | undefined;
    },
  ): Promise<
    | Ok<DeferredCall<Sent<TaskRunRef<I, O, E>>, UnkeyedSendApplyRefusal>>
    | Ok<DeferredCall<Sent<TaskRunRef<I, O, E>>, KeyedSendApplyRefusal>>
    | CallerTransactionRefusal
  > {
    // SAFETY: public branded handle was constructed by this package with its internal metadata.
    const def = task as TaskDefinitionInternal<I, O, E>;
    let encodedInput: Uint8Array;

    try {
      encodedInput = encodeSchemaBytes(def._signature.input, input);
    } catch (err) {
      if (err instanceof SchemaValidationError) {
        return makeInvalidCall("INPUT_REFUSED", "SEND", err.message, "input");
      }

      throw err;
    }

    const call = encodeSendTaskInCaller({
      database: this.#database,
      call: {
        task: { name: def.name },
        trace: null,
        item: {
          input: encodedInput,
          priority: options?.priority ?? null,
          queue: options?.queue?.name ?? null,
          retention: encodeRetention(options?.retention ?? def._retention),
          due: encodeDue(options?.delay),
          deadline: encodeTaskDeadline(options?.deadline),
          key: encodeOnce(options?.key),
          runLimit: encodeRunLimit(def._runLimit, input),
          sentAt: null,
          run: null,
        },
      },
    });

    const reply = await this.#dispatch(call);

    if (!reply.answered) {
      // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
      return refusalFromWireMeta(reply.meta) as CallerTransactionRefusal;
    }

    const ans = decodeSendTaskInCallerAnswer(reply.meta, reply.values);
    const callText = ans.kind === "queued" ? ans.call.text : ans.outcome.call.text;

    return ok(createDeferredCall<Sent<TaskRunRef<I, O, E>>, KeyedSendApplyRefusal>(callText, task));
  }

  start<I, O, E>(
    workflow: WorkflowDefinition<I, O, E>,
    input: NoInfer<I>,
    options?: {
      readonly deadline?: Duration | undefined;
      readonly delay?: Duration | Date | undefined;
      readonly priority?: number | undefined;
      readonly retention?: Retention | undefined;
    },
  ): Promise<Ok<DeferredCall<Started<WorkflowRunRef<I, O, E>>, UnkeyedStartApplyRefusal>> | CallerTransactionRefusal>;
  start<I, O, E>(
    workflow: WorkflowDefinition<I, O, E>,
    input: NoInfer<I>,
    options: {
      readonly key: Once;
      readonly deadline?: Duration | undefined;
      readonly delay?: Duration | Date | undefined;
      readonly priority?: number | undefined;
      readonly retention?: Retention | undefined;
    },
  ): Promise<Ok<DeferredCall<Started<WorkflowRunRef<I, O, E>>, KeyedStartApplyRefusal>> | CallerTransactionRefusal>;
  start<I, O, E>(
    workflow: WorkflowDefinition<I, O, E>,
    input: NoInfer<I>,
    options?: {
      readonly key?: Once | undefined;
      readonly deadline?: Duration | undefined;
      readonly delay?: Duration | Date | undefined;
      readonly priority?: number | undefined;
      readonly retention?: Retention | undefined;
    },
  ): Promise<
    | Ok<DeferredCall<Started<WorkflowRunRef<I, O, E>>, UnkeyedStartApplyRefusal>>
    | Ok<DeferredCall<Started<WorkflowRunRef<I, O, E>>, KeyedStartApplyRefusal>>
    | CallerTransactionRefusal
  > {
    if (options?.key !== undefined) {
      return this.#inner.start(workflow, input, { ...options, key: options.key });
    }

    return this.#inner.start(workflow, input, options);
  }

  signal<N extends string, P, R>(
    run: WorkflowRunRef<unknown, unknown, unknown>,
    signal: SignalDefinition<N, P, R>,
    payload: NoInfer<P>,
    options?: { readonly matchKey?: string | undefined; readonly dedupKey?: string | undefined },
  ): Promise<
    Ok<DeferredCall<[R] extends [never] ? SignalSent : SignalAwaitingReply<R>, SignalApplyRefusal>> | CallerTransactionRefusal
  > {
    return this.#inner.signal(run, signal, payload, options);
  }

  signalOrStart<I, O, E, N extends string, P, R>(
    workflow: WorkflowDefinition<I, O, E>,
    input: NoInfer<I>,
    signal: SignalDefinition<N, P, R>,
    payload: NoInfer<P>,
    options: {
      readonly key: Once;
      readonly deadline?: Duration | undefined;
      readonly delay?: Duration | Date | undefined;
      readonly priority?: number | undefined;
      readonly retention?: Retention | undefined;
      readonly matchKey?: string | undefined;
      readonly dedupKey?: string | undefined;
    },
  ): Promise<
    | Ok<
        DeferredCall<
          SignaledOrStarted<WorkflowRunRef<I, O, E>, [R] extends [never] ? SignalSent : SignalAwaitingReply<R>>,
          SignalOrStartApplyRefusal
        >
      >
    | CallerTransactionRefusal
  > {
    return this.#inner.signalOrStart(workflow, input, signal, payload, options);
  }

  rerun<I, O, E>(
    source: TaskRunRef<I, O, E>,
    options: { readonly reason: string },
  ): Promise<Ok<DeferredCall<Sent<TaskRunRef<I, O, E>>, TaskRerunApplyRefusal>> | CallerTransactionRefusal>;
  rerun<I, O, E>(
    source: WorkflowRunRef<I, O, E>,
    options: { readonly reason: string },
  ): Promise<Ok<DeferredCall<Started<WorkflowRunRef<I, O, E>>, WorkflowRerunApplyRefusal>> | CallerTransactionRefusal>;
  async rerun<I, O, E>(
    source: TaskRunRef<I, O, E> | WorkflowRunRef<I, O, E>,
    options: { readonly reason: string },
  ): Promise<
    | Ok<DeferredCall<Sent<TaskRunRef<I, O, E>>, TaskRerunApplyRefusal>>
    | Ok<DeferredCall<Started<WorkflowRunRef<I, O, E>>, WorkflowRerunApplyRefusal>>
    | CallerTransactionRefusal
  > {
    if (isWorkflowRunRef(source)) {
      const call = encodeRerunWorkflowRunInCaller({
        database: this.#database,
        call: {
          source: workflowRunIdToUuid(source.id),
          reason: options.reason,
          key: null,
          trace: null,
          run: null,
        },
      });

      const reply = await this.#dispatch(call);

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return refusalFromWireMeta(reply.meta) as CallerTransactionRefusal;
      }

      const ans = decodeRerunWorkflowRunInCallerAnswer(reply.meta, reply.values);

      return ok(
        createDeferredCall<Started<WorkflowRunRef<I, O, E>>, WorkflowRerunApplyRefusal>(
          ans.call.text,
          (/* SAFETY: public branded handle was constructed by this package with its internal metadata. */ source as WorkflowRunRefInternal<I, O, E>)._definition,
        ),
      );
    }

    const call = encodeRerunTaskRunInCaller({
      database: this.#database,
      call: {
        source: taskRunIdToUuid(source.id),
        reason: options.reason,
        key: null,
        trace: null,
        run: null,
      },
    });

    const reply = await this.#dispatch(call);

    if (!reply.answered) {
      // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
      return refusalFromWireMeta(reply.meta) as CallerTransactionRefusal;
    }

    const ans = decodeRerunTaskRunInCallerAnswer(reply.meta, reply.values);
    const callText = ans.kind === "queued" ? ans.call.text : ans.outcome.call.text;

    return ok(
      createDeferredCall<Sent<TaskRunRef<I, O, E>>, TaskRerunApplyRefusal>(
        callText,
        (/* SAFETY: public branded handle was constructed by this package with its internal metadata. */ source as TaskRunRefInternal<I, O, E>)._definition,
      ),
    );
  }

  rerunKeyed<I, O, E>(
    source: TaskRunRef<I, O, E>,
    options: { readonly reason: string; readonly key: Once },
  ): Promise<Ok<DeferredCall<Sent<TaskRunRef<I, O, E>>, KeyedTaskRerunApplyRefusal>> | CallerTransactionRefusal>;
  rerunKeyed<I, O, E>(
    source: WorkflowRunRef<I, O, E>,
    options: { readonly reason: string; readonly key: Once },
  ): Promise<Ok<DeferredCall<Started<WorkflowRunRef<I, O, E>>, KeyedWorkflowRerunApplyRefusal>> | CallerTransactionRefusal>;
  rerunKeyed<I, O, E>(
    source: TaskRunRef<I, O, E> | WorkflowRunRef<I, O, E>,
    options: { readonly reason: string; readonly key: Once },
  ): Promise<
    | Ok<DeferredCall<Sent<TaskRunRef<I, O, E>>, KeyedTaskRerunApplyRefusal>>
    | Ok<DeferredCall<Started<WorkflowRunRef<I, O, E>>, KeyedWorkflowRerunApplyRefusal>>
    | CallerTransactionRefusal
  > {
    if (isWorkflowRunRef(source)) {
      return this.#inner.rerunKeyed(source, options);
    }

    return this.#inner.rerunKeyed(source, options);
  }

  sendBatch<I, O, E>(
    task: TaskDefinition<I, O, E>,
    items: readonly BatchItem<NoInfer<I>, Deadline>[],
  ): Promise<Ok<DeferredCall<BatchSent<Sent<TaskRunRef<I, O, E>>>, BatchApplyRefusal>> | TxBatchRefusal> {
    return this.#inner.sendBatchKeyed(task, items);
  }

  startBatch<I, O, E>(
    workflow: WorkflowDefinition<I, O, E>,
    items: readonly BatchItem<NoInfer<I>, Duration>[],
  ): Promise<Ok<DeferredCall<BatchSent<Started<WorkflowRunRef<I, O, E>>>, BatchApplyRefusal>> | TxBatchRefusal> {
    return this.#inner.startBatch(workflow, items);
  }
}

// ---- Public factories ----

/** Wrap an open horsies-database caller connection as a `CallerTransaction<Conn>`. */
export function createCallerTransaction<Conn extends CallerConnection>(
  client: NativeCoreClient,
  connection: Conn,
  options: { readonly valueCodec?: ValueCodec | undefined },
): CallerTransaction<Conn> {
  const dispatch: CallerWireDispatcher = (call: WireCall): Promise<NativeWireReply> =>
    unwrapAsync("CoreClient.runCallerWire", () =>
      client.runCallerWire(call.meta, call.values, makeCallerStatementCallback(connection)),
    );

  return new HorsiesCallerTransaction<Conn>(
    connection,
    dispatch,
    { kind: "horsies" },
    options.valueCodec,
  );
}

/** Wrap an open app-database caller connection as an `OutboxTransaction<Conn>`. */
export function createOutboxTransaction<Conn extends CallerConnection>(
  client: NativeCoreClient,
  connection: Conn,
  databaseName: string,
  options: { readonly valueCodec?: ValueCodec | undefined },
): OutboxTransaction<Conn> {
  const dispatch: CallerWireDispatcher = (call: WireCall): Promise<NativeWireReply> =>
    unwrapAsync("CoreClient.runCallerWire", () =>
      client.runCallerWire(call.meta, call.values, makeCallerStatementCallback(connection)),
    );

  return new HorsiesOutboxTransaction<Conn>(connection, dispatch, databaseName, options.valueCodec);
}

/** Build a `CallerTransaction` backed by a database step's active `NativeCoreStepTx`. */
export function createDatabaseStepCallerTransaction(
  stepTx: NativeCoreStepTx,
  options: { readonly valueCodec?: ValueCodec | undefined },
): CallerTransaction {
  const connection = createStepConnection(stepTx);

  const dispatch: CallerWireDispatcher = (call: WireCall): Promise<NativeWireReply> =>
    unwrapAsync("CoreStepTx.runCallerWire", () => stepTx.runCallerWire(call.meta, call.values));

  return new HorsiesCallerTransaction<CallerConnection>(
    connection,
    dispatch,
    { kind: "horsies" },
    options.valueCodec,
  );
}
