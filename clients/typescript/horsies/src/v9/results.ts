// Results (`ok`, `err`), `HorsiesDefect`, `PROCESS_LOSS_CODES`, `OutcomeUnknown`,
// and wire refusal-record decoding into the closed 60-member v9 `Refusal` union.

import { PROCESS_LOSS_CODES as CORE_PROCESS_LOSS_CODES } from "../_catalog/catalog.ts";
import { decodeRefusalRecord } from "../_catalog/wire_common.ts";
import type { RefusalRecord, WireJson, WireJsonObject } from "../_catalog/wire_common.ts";
import { brand } from "./types.ts";
import type {
  BuiltInCode,
  CallName,
  DeployCode,
  DeployError,
  EncodedValue,
  Err,
  FeedPosition,
  InvalidCall,
  InvalidCallCode,
  KeyConflict,
  NameKind,
  NamedTarget,
  Ok,
  OutcomeUnknown as OutcomeUnknownType,
  OutcomeUnknownNamespace,
  QuarantineId,
  Refusal,
  RefusalSubject,
  RunEndKind,
  SchemaVersions,
  TaskRunId,
  TaskRunStateCode,
  TransientCode,
  ValueErased,
  WorkflowRunId,
  WorkflowRunStateCode,
} from "./types.ts";

/** Programmers' defect or catastrophic failure raised immediately. */
export class HorsiesDefect extends Error {
  readonly subject: string;
  override readonly cause: string;

  constructor(subject: string, cause: string) {
    super(`${subject}: ${cause}`);
    this.name = "HorsiesDefect";
    this.subject = subject;
    this.cause = cause;
  }
}

export function ok<T>(value: T): Ok<T> {
  return { ok: true, kind: "OK", value };
}

export function err<E>(error: E): Err<E> {
  return { ok: false, error };
}

export const PROCESS_LOSS_CODES: readonly BuiltInCode[] = CORE_PROCESS_LOSS_CODES;

/** Internal tag attached to `OutcomeUnknown` values that can be formatted via `toText()`. */
export interface OutcomeUnknownInternal<S = unknown, R = unknown> extends OutcomeUnknownType<S, R> {
  readonly _lostCallText?: string | undefined;
}

/** Factory for building an `InvalidCall` refusal directly from TypeScript pure checks. */
export function makeInvalidCall(
  code: InvalidCallCode,
  call: CallName,
  detail: string,
  field?: string,
  target?: NamedTarget,
): InvalidCall {
  const subject: RefusalSubject = target !== undefined ? { call, target } : { call };

  return {
    ok: false,
    kind: "INVALID_CALL",
    code,
    retry: "AFTER_CALL_CHANGE",
    subject,
    detail,
    field: field ?? "",
  };
}

export function makeOutcomeUnknown<S = unknown, R = unknown>(
  subject: RefusalSubject,
  detail: string,
  lostCallText?: string,
  newRuns: readonly (TaskRunId | WorkflowRunId)[] = [],
): OutcomeUnknownType<S, R> {
  const base: OutcomeUnknownInternal<S, R> = {
    ok: false,
    kind: "OUTCOME_UNKNOWN",
    code: "OUTCOME_UNKNOWN",
    retry: "ONLY_AS_REPEAT",
    subject,
    detail,
    newRuns,
    _lostCallText: lostCallText,
    toText(): string {
      if (lostCallText === undefined) {
        throw new HorsiesDefect(
          "OutcomeUnknown.toText",
          "this OutcomeUnknown has no serialized call text (use OutcomeUnknown.parse on a serialized lost call)",
        );
      }

      return lostCallText;
    },
  };

  return base;
}

// Wired lazily to `bridge.lostCallSubtag` via `registerOutcomeUnknownParser` to avoid
// circular import between results.ts and ids.ts.
let parseLostCallFn:
  | ((text: string) => Ok<OutcomeUnknownType<EncodedValue, Refusal>> | InvalidCall)
  | null = null;

export function registerOutcomeUnknownParser(
  fn: (text: string) => Ok<OutcomeUnknownType<EncodedValue, Refusal>> | InvalidCall,
): void {
  parseLostCallFn = fn;
}

export const OutcomeUnknown: OutcomeUnknownNamespace = Object.freeze({
  parse(text: string): Ok<OutcomeUnknownType<EncodedValue, Refusal>> | InvalidCall {
    if (parseLostCallFn === null) {
      throw new HorsiesDefect("OutcomeUnknown.parse", "parser not initialized");
    }

    return parseLostCallFn(text);
  },
});

// Lazily registered ID constructors so `refusalFromWireMeta` returns branded IDs.
export interface RefusalIdMakers {
  taskRunId(text: string): TaskRunId;
  workflowRunId(text: string): WorkflowRunId;
  quarantineId(text: string): QuarantineId;
}

let idMakers: RefusalIdMakers | null = null;

export function registerRefusalIdMakers(makers: RefusalIdMakers): void {
  idMakers = makers;
}

function reqIdMakers(): RefusalIdMakers {
  if (idMakers === null) {
    throw new HorsiesDefect("refusalFromWireMeta", "ID constructors not initialized");
  }

  return idMakers;
}

function makeFeedPositionInline(text: string): FeedPosition {
  return Object.freeze({
    [brand]: "FeedPosition" as const,
    toText(): string {
      return text;
    },
  });
}

function isWireObj(val: WireJson | undefined): val is WireJsonObject {
  return val !== null && val !== undefined && typeof val === "object" && !Array.isArray(val);
}

function strField(obj: WireJsonObject, key: string): string {
  const val = obj[key];

  return typeof val === "string" ? val : "";
}

function optStrField(obj: WireJsonObject, key: string): string | undefined {
  const val = obj[key];

  return typeof val === "string" ? val : undefined;
}

function numField(obj: WireJsonObject, key: string): number {
  const val = obj[key];

  return typeof val === "number" ? val : 0;
}

function dateFromMicrosValue(val: WireJson | undefined): Date {
  if (typeof val === "number") {
    return new Date(Math.trunc(val / 1_000));
  }

  if (typeof val === "string") {
    const parsed = Date.parse(val);

    if (!Number.isNaN(parsed)) {
      return new Date(parsed);
    }
  }

  return new Date(0);
}

function dateFromMicrosField(obj: WireJsonObject, ...keys: string[]): Date {
  for (const key of keys) {
    if (obj[key] !== undefined && obj[key] !== null) {
      return dateFromMicrosValue(obj[key]);
    }
  }

  return new Date(0);
}

function parseNamedTarget(raw: WireJson | null | undefined): NamedTarget | undefined {
  if (!isWireObj(raw ?? undefined)) {
    return undefined;
  }

  // SAFETY: runtime check or wire JSON boundary guarantees an object/JSON value here.
  const obj = raw as WireJsonObject;
  const kind = obj["name_kind"] ?? obj["kind"];
  const name = obj["name"];

  if (typeof kind === "string" && typeof name === "string") {
    return { kind: /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ kind as NameKind, name };
  }

  return undefined;
}

function parseRunId(raw: WireJson | undefined, kindHint?: string): TaskRunId | WorkflowRunId {
  const makers = reqIdMakers();

  if (typeof raw === "string") {
    if (raw.startsWith("wf_") || kindHint === "WORKFLOW") {
      return makers.workflowRunId(raw);
    }

    return makers.taskRunId(raw);
  }

  if (isWireObj(raw)) {
    const id = strField(raw, "id");
    const kind = strField(raw, "kind").toLowerCase();

    return kind === "workflow" || id.startsWith("wf_")
      ? makers.workflowRunId(id)
      : makers.taskRunId(id);
  }

  return makers.taskRunId("");
}

function parseRunIdList(raw: WireJson | undefined): readonly (TaskRunId | WorkflowRunId)[] {
  if (!Array.isArray(raw)) {
    return [];
  }

  return raw.map((item) => parseRunId(item));
}

function parseSchemaVersions(raw: WireJsonObject): SchemaVersions {
  const oldestServed = raw["oldest_served"];

  return {
    kind: "SCHEMA_VERSIONS",
    found: numField(raw, "found"),
    build: numField(raw, "build"),
    ...(typeof oldestServed === "number" ? { oldestServed } : {}),
  };
}

function parseSubjectTarget(
  raw: WireJsonObject | null,
): TaskRunId | WorkflowRunId | NamedTarget | SchemaVersions | undefined {
  if (raw === null) {
    return undefined;
  }

  const kind = raw["kind"];

  if (kind === "run" && raw["run"] !== undefined) {
    return parseRunId(raw["run"]);
  }

  if (kind === "schema_versions") {
    return parseSchemaVersions(raw);
  }

  if (kind === "named" && isWireObj(raw["named"])) {
    return parseNamedTarget(raw["named"]);
  }

  return parseNamedTarget(raw);
}

function decodeSubject(record: RefusalRecord): RefusalSubject {
  const target = parseSubjectTarget(record.target);
  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  const call = record.call as CallName;

  return target !== undefined ? { call, target } : { call };
}

function parseRunEndKind(raw: string): RunEndKind {
  switch (raw) {
    case "COMPLETED":
    case "FAILED":
    case "CANCELLED":
    case "DEADLINE_PASSED":
      return raw;
    default:
      return "FAILED";
  }
}

/** Decode wire refusal JSON metadata bytes into a typed v9 `Refusal`. */
export function refusalFromWireMeta(meta: Uint8Array): Refusal {
  const record = decodeRefusalRecord(meta);

  return refusalFromRecord(record);
}

/** Convert a decoded `RefusalRecord` into the exact v9 `Refusal` union member. */
export function refusalFromRecord(record: RefusalRecord): Refusal {
  const subject = decodeSubject(record);
  const detail = record.detail;
  const p = record.payload;
  const makers = reqIdMakers();

  switch (record.refusalClass) {
    case "Transient":
    case "TRANSIENT_ERROR":
      return {
        ok: false,
        kind: "TRANSIENT_ERROR",
        code: /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ record.code as TransientCode,
        retry: "LATER",
        subject,
        detail,
      };
    case "Deploy":
    case "DEPLOY_ERROR":
      return {
        ok: false,
        kind: "DEPLOY_ERROR",
        code: /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ record.code as DeployCode,
        retry: "AFTER_DEPLOYMENT_CHANGE",
        subject,
        detail,
      };
    case "InvalidCall":
    case "INVALID_CALL":
      return {
        ok: false,
        kind: "INVALID_CALL",
        code: /* SAFETY: core refusal envelope narrows to the declared refusal union for this operation. */ record.code as InvalidCallCode,
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail,
        field: record.field ?? "",
      };
    default:
      break;
  }

  switch (record.code) {
    case "KEY_CONFLICT":
      return {
        ok: false,
        kind: "KEY_CONFLICT",
        code: "KEY_CONFLICT",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail,
        existing: parseRunId(p["existing"] ?? p["existing_run"] ?? p["existingRun"]),
      };
    case "RUN_OF_ANOTHER_DEFINITION": {
      const found = parseNamedTarget(p["found"]) ?? {
        kind: /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ "TASK" as NameKind,
        name: strField(p, "actual_name") || strField(p, "actualName"),
      };

      return {
        ok: false,
        kind: "RUN_OF_ANOTHER_DEFINITION",
        code: "RUN_OF_ANOTHER_DEFINITION",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail,
        found,
      };
    }

    case "TASK_RUN_IS_STEP_OF_WORKFLOW_RUN":
      return {
        ok: false,
        kind: "TASK_RUN_IS_STEP_OF_WORKFLOW_RUN",
        code: "TASK_RUN_IS_STEP_OF_WORKFLOW_RUN",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail,
        workflowRun: makers.workflowRunId(
          strField(p, "workflow_run") || strField(p, "workflowRun"),
        ),
      };
    case "GRAPH_RUN_REFUSES_END_REQUEST":
      return {
        ok: false,
        kind: "GRAPH_RUN_REFUSES_END_REQUEST",
        code: "GRAPH_RUN_REFUSES_END_REQUEST",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail,
      };
    case "SIGNAL_DEDUP_KEY_CONFLICT":
      return {
        ok: false,
        kind: "SIGNAL_DEDUP_KEY_CONFLICT",
        code: "SIGNAL_DEDUP_KEY_CONFLICT",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail,
        firstSentAt: dateFromMicrosField(p, "first_sent_at", "first_sent_at_us", "firstSentAt"),
      };
    case "SCHEDULE_NAME_TAKEN":
      return {
        ok: false,
        kind: "SCHEDULE_NAME_TAKEN",
        code: "SCHEDULE_NAME_TAKEN",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail,
      };
    case "STEP_LIMIT_REACHED":
      return {
        ok: false,
        kind: "STEP_LIMIT_REACHED",
        code: "STEP_LIMIT_REACHED",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail,
        steps: numField(p, "steps") || numField(p, "limit"),
      };
    case "RERUN_SOURCE_IS_CHILD":
      return {
        ok: false,
        kind: "RERUN_SOURCE_IS_CHILD",
        code: "RERUN_SOURCE_IS_CHILD",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail,
        root: makers.workflowRunId(strField(p, "root") || strField(p, "parent")),
      };
    case "TOKEN_OF_ANOTHER_RUN":
      return {
        ok: false,
        kind: "TOKEN_OF_ANOTHER_RUN",
        code: "TOKEN_OF_ANOTHER_RUN",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail,
      };
    case "WAIT_TARGET_RUNS_INSIDE_WAKE_UP":
      return {
        ok: false,
        kind: "WAIT_TARGET_RUNS_INSIDE_WAKE_UP",
        code: "WAIT_TARGET_RUNS_INSIDE_WAKE_UP",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail,
      };
    case "COMMAND_ON_OWN_RUN":
      return {
        ok: false,
        kind: "COMMAND_ON_OWN_RUN",
        code: "COMMAND_ON_OWN_RUN",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail,
      };
    case "NEW_SEGMENT_WITH_OPEN_STEPS":
      return {
        ok: false,
        kind: "NEW_SEGMENT_WITH_OPEN_STEPS",
        code: "NEW_SEGMENT_WITH_OPEN_STEPS",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail,
        openSteps: numField(p, "open_steps") || numField(p, "openSteps"),
      };
    case "VERSION_MOVE_OF_GRAPH_RUN":
      return {
        ok: false,
        kind: "VERSION_MOVE_OF_GRAPH_RUN",
        code: "VERSION_MOVE_OF_GRAPH_RUN",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail,
      };
    case "VERSION_MOVE_CHANGES_RUN_LIMIT":
      return {
        ok: false,
        kind: "VERSION_MOVE_CHANGES_RUN_LIMIT",
        code: "VERSION_MOVE_CHANGES_RUN_LIMIT",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail,
      };
    case "VERSION_MOVE_DROPS_BUFFERED_SIGNAL":
      return {
        ok: false,
        kind: "VERSION_MOVE_DROPS_BUFFERED_SIGNAL",
        code: "VERSION_MOVE_DROPS_BUFFERED_SIGNAL",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail,
        signal: strField(p, "signal"),
      };
    case "FIRE_TIME_TAKEN_BY_ANOTHER_RUN":
      return {
        ok: false,
        kind: "FIRE_TIME_TAKEN_BY_ANOTHER_RUN",
        code: "FIRE_TIME_TAKEN_BY_ANOTHER_RUN",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail,
        run: parseRunId(p["run"] ?? p["existing_run"] ?? p["existingRun"]),
      };
    case "FEED_POSITION_AHEAD_OF_READER":
      return {
        ok: false,
        kind: "FEED_POSITION_AHEAD_OF_READER",
        code: "FEED_POSITION_AHEAD_OF_READER",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail,
      };
    case "SCHEDULE_OWNED_BY_CODE":
      return {
        ok: false,
        kind: "SCHEDULE_OWNED_BY_CODE",
        code: "SCHEDULE_OWNED_BY_CODE",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail,
      };
    case "BATCH_ITEM_REFUSED": {
      const item =
        typeof p["item"] === "number" ? p["item"] : numField(p, "index");

      const rawCause = p["cause"];
      let cause: KeyConflict | InvalidCall;

      if (isWireObj(rawCause) && strField(rawCause, "class") === "KeyConflict") {
        cause = {
          ok: false,
          kind: "KEY_CONFLICT",
          code: "KEY_CONFLICT",
          retry: "AFTER_CALL_CHANGE",
          subject,
          detail,
          existing: parseRunId(rawCause["existing"]),
        };
      } else if (isWireObj(rawCause)) {
        cause = {
          ok: false,
          kind: "INVALID_CALL",
          code: /* SAFETY: core refusal envelope narrows to the declared refusal union for this operation. */ (optStrField(rawCause, "code") ?? "INPUT_REFUSED") as InvalidCallCode,
          retry: "AFTER_CALL_CHANGE",
          subject,
          detail,
          field: strField(rawCause, "field"),
        };
      } else {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        const innerCode = (optStrField(p, "inner_code") ??
          optStrField(p, "innerCode") ??
          "INPUT_REFUSED") as InvalidCallCode;

        const innerField =
          optStrField(p, "inner_field") ?? optStrField(p, "innerField") ?? "";

        cause = {
          ok: false,
          kind: "INVALID_CALL",
          code: innerCode,
          retry: "AFTER_CALL_CHANGE",
          subject,
          detail,
          field: innerField,
        };
      }

      return {
        ok: false,
        kind: "BATCH_ITEM_REFUSED",
        code: "BATCH_ITEM_REFUSED",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail,
        item,
        cause,
      };
    }

    case "RUN_NOT_FOUND":
      return {
        ok: false,
        kind: "RUN_NOT_FOUND",
        code: "RUN_NOT_FOUND",
        retry: "NEVER",
        subject,
        detail,
      };
    case "RUN_DROPPED_BY_RETENTION":
      return {
        ok: false,
        kind: "RUN_DROPPED_BY_RETENTION",
        code: "RUN_DROPPED_BY_RETENTION",
        retry: "NEVER",
        subject,
        detail,
      };
    case "RUN_ALREADY_ENDED": {
      const endedAt = dateFromMicrosField(p, "ended_at", "ended_at_us", "endedAt");
      const end = parseRunEndKind(strField(p, "end") || "COMPLETED");

      return {
        ok: false,
        kind: "RUN_ALREADY_ENDED",
        code: "RUN_ALREADY_ENDED",
        retry: "NEVER",
        subject,
        detail,
        end,
        endedAt,
      };
    }

    case "SIGNAL_REFUSED_WORKFLOW_RUN_ENDING":
      return {
        ok: false,
        kind: "SIGNAL_REFUSED_WORKFLOW_RUN_ENDING",
        code: "SIGNAL_REFUSED_WORKFLOW_RUN_ENDING",
        retry: "NEVER",
        subject,
        detail,
      };
    case "SIGNAL_REFUSED_WORKFLOW_RUN_ENDED": {
      const rawRunKey = p["run_key"] ?? p["runKey"];
      let runKey: string | ValueErased | undefined;

      if (typeof rawRunKey === "string") {
        runKey = rawRunKey;
      } else if (isWireObj(rawRunKey)) {
        const rkKind = strField(rawRunKey, "kind");

        if (rkKind === "keyed") {
          runKey = strField(rawRunKey, "key");
        } else if (rkKind === "erased") {
          runKey = {
            ok: false,
            kind: "VALUE_ERASED",
            code: "VALUE_ERASED",
            retry: "NEVER",
            subject,
            detail,
          };
        }
      }

      return {
        ok: false,
        kind: "SIGNAL_REFUSED_WORKFLOW_RUN_ENDED",
        code: "SIGNAL_REFUSED_WORKFLOW_RUN_ENDED",
        retry: "NEVER",
        subject,
        detail,
        ...(runKey !== undefined ? { runKey } : {}),
      };
    }

    case "ATTEMPT_LOST_CLAIM":
      return {
        ok: false,
        kind: "ATTEMPT_LOST_CLAIM",
        code: "ATTEMPT_LOST_CLAIM",
        retry: "NEVER",
        subject,
        detail,
      };
    case "OUTPUT_AFTER_LIMIT":
      return {
        ok: false,
        kind: "OUTPUT_AFTER_LIMIT",
        code: "OUTPUT_AFTER_LIMIT",
        retry: "NEVER",
        subject,
        detail,
      };
    case "INLINE_STEP_HAS_NO_OUTPUT":
      return {
        ok: false,
        kind: "INLINE_STEP_HAS_NO_OUTPUT",
        code: "INLINE_STEP_HAS_NO_OUTPUT",
        retry: "NEVER",
        subject,
        detail,
      };
    case "SIGNAL_ALREADY_REPLIED":
      return {
        ok: false,
        kind: "SIGNAL_ALREADY_REPLIED",
        code: "SIGNAL_ALREADY_REPLIED",
        retry: "NEVER",
        subject,
        detail,
        repliedAt: dateFromMicrosField(p, "replied_at", "replied_at_us", "repliedAt"),
      };
    case "SCHEDULE_WAS_REMOVED":
      return {
        ok: false,
        kind: "SCHEDULE_WAS_REMOVED",
        code: "SCHEDULE_WAS_REMOVED",
        retry: "NEVER",
        subject,
        detail,
      };
    case "REPEAT_REFUSED_FIRST_CALL_NOT_COMMITTED":
      return {
        ok: false,
        kind: "REPEAT_REFUSED_FIRST_CALL_NOT_COMMITTED",
        code: "REPEAT_REFUSED_FIRST_CALL_NOT_COMMITTED",
        retry: "NEVER",
        subject,
        detail,
      };
    case "NOT_QUARANTINED":
      return {
        ok: false,
        kind: "NOT_QUARANTINED",
        code: "NOT_QUARANTINED",
        retry: "NEVER",
        subject,
        detail,
      };
    case "QUARANTINE_NOT_CURRENT": {
      const rawCurrent = p["current"];
      let current: QuarantineId | undefined;

      if (typeof rawCurrent === "string" && rawCurrent.length > 0) {
        current = makers.quarantineId(rawCurrent);
      } else if (isWireObj(rawCurrent) && strField(rawCurrent, "kind") === "quarantine") {
        const qid = strField(rawCurrent, "quarantine_id") || strField(rawCurrent, "id");

        if (qid.length > 0) {
          current = makers.quarantineId(qid);
        }
      }

      return {
        ok: false,
        kind: "QUARANTINE_NOT_CURRENT",
        code: "QUARANTINE_NOT_CURRENT",
        retry: "NEVER",
        subject,
        detail,
        ...(current !== undefined ? { current } : {}),
      };
    }

    case "RERUN_REFUSED_SOURCE_COMPLETED":
      return {
        ok: false,
        kind: "RERUN_REFUSED_SOURCE_COMPLETED",
        code: "RERUN_REFUSED_SOURCE_COMPLETED",
        retry: "NEVER",
        subject,
        detail,
      };
    case "STEP_NOT_IN_GRAPH":
      return {
        ok: false,
        kind: "STEP_NOT_IN_GRAPH",
        code: "STEP_NOT_IN_GRAPH",
        retry: "NEVER",
        subject,
        detail,
      };
    case "FEED_GAP": {
      const rawPos = p["lowest_position"] ?? p["lowestPosition"];
      let posText: string;

      if (isWireObj(rawPos)) {
        posText = strField(rawPos, "text");
      } else if (typeof rawPos === "string") {
        posText = rawPos;
      } else {
        posText =
          strField(p, "earliest_available_position") ||
          strField(p, "earliestAvailablePosition");
      }

      return {
        ok: false,
        kind: "FEED_GAP",
        code: "FEED_GAP",
        retry: "NEVER",
        subject,
        detail,
        lowestPosition: makeFeedPositionInline(posText),
      };
    }

    case "ID_RANGE_CLOSED":
      return {
        ok: false,
        kind: "ID_RANGE_CLOSED",
        code: "ID_RANGE_CLOSED",
        retry: "NEVER",
        subject,
        detail,
      };
    case "WORKER_NOT_FOUND":
      return {
        ok: false,
        kind: "WORKER_NOT_FOUND",
        code: "WORKER_NOT_FOUND",
        retry: "NEVER",
        subject,
        detail,
      };
    case "WORKER_ALREADY_DECLARED_DEAD":
      return {
        ok: false,
        kind: "WORKER_ALREADY_DECLARED_DEAD",
        code: "WORKER_ALREADY_DECLARED_DEAD",
        retry: "NEVER",
        subject,
        detail,
        deadAt: dateFromMicrosField(p, "dead_at", "dead_at_us", "deadAt"),
      };
    case "VALUE_ERASED":
      return {
        ok: false,
        kind: "VALUE_ERASED",
        code: "VALUE_ERASED",
        retry: "NEVER",
        subject,
        detail,
      };
    case "RUN_LIMIT_FULL":
      return {
        ok: false,
        kind: "RUN_LIMIT_FULL",
        code: "RUN_LIMIT_FULL",
        retry: "AFTER_TARGET_STATE_CHANGE",
        subject,
        detail,
        limit: strField(p, "limit"),
        maxOpen: numField(p, "max_open") || numField(p, "maxOpen"),
      };
    case "BATCH_ITEM_RUN_LIMIT_FULL":
      return {
        ok: false,
        kind: "BATCH_ITEM_RUN_LIMIT_FULL",
        code: "BATCH_ITEM_RUN_LIMIT_FULL",
        retry: "AFTER_TARGET_STATE_CHANGE",
        subject,
        detail,
        item: typeof p["item"] === "number" ? p["item"] : numField(p, "index"),
        limit: strField(p, "limit"),
      };
    case "RUN_NOT_FOUND_MAY_STILL_COMMIT":
      return {
        ok: false,
        kind: "RUN_NOT_FOUND_MAY_STILL_COMMIT",
        code: "RUN_NOT_FOUND_MAY_STILL_COMMIT",
        retry: "AFTER_TARGET_STATE_CHANGE",
        subject,
        detail,
      };
    case "COMMAND_NOT_ALLOWED_IN_STATE": {
      const rawState = p["state"];

      const stateStr = isWireObj(rawState)
        ? strField(rawState, "state")
        : typeof rawState === "string"
          ? rawState
          : "ENDED";

      return {
        ok: false,
        kind: "COMMAND_NOT_ALLOWED_IN_STATE",
        code: "COMMAND_NOT_ALLOWED_IN_STATE",
        retry: "AFTER_TARGET_STATE_CHANGE",
        subject,
        detail,
        state: /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ stateStr as TaskRunStateCode | WorkflowRunStateCode,
      };
    }

    case "CANCEL_REFUSED_TASK_RUNNING":
      return {
        ok: false,
        kind: "CANCEL_REFUSED_TASK_RUNNING",
        code: "CANCEL_REFUSED_TASK_RUNNING",
        retry: "AFTER_TARGET_STATE_CHANGE",
        subject,
        detail,
      };
    case "SIGNAL_BUFFER_FULL":
      return {
        ok: false,
        kind: "SIGNAL_BUFFER_FULL",
        code: "SIGNAL_BUFFER_FULL",
        retry: "AFTER_TARGET_STATE_CHANGE",
        subject,
        detail,
        bufferLimit: numField(p, "buffer_limit") || numField(p, "bufferLimit"),
      };
    case "RERUN_REFUSED_SOURCE_NOT_ENDED":
      return {
        ok: false,
        kind: "RERUN_REFUSED_SOURCE_NOT_ENDED",
        code: "RERUN_REFUSED_SOURCE_NOT_ENDED",
        retry: "AFTER_TARGET_STATE_CHANGE",
        subject,
        detail,
      };
    case "KEY_RUN_ENDING":
      return {
        ok: false,
        kind: "KEY_RUN_ENDING",
        code: "KEY_RUN_ENDING",
        retry: "AFTER_TARGET_STATE_CHANGE",
        subject,
        detail,
        run: makers.workflowRunId(strField(p, "run")),
      };
    case "KEY_RUN_ENDED_INSIDE_WINDOW":
      return {
        ok: false,
        kind: "KEY_RUN_ENDED_INSIDE_WINDOW",
        code: "KEY_RUN_ENDED_INSIDE_WINDOW",
        retry: "AFTER_TARGET_STATE_CHANGE",
        subject,
        detail,
        endedRun: makers.workflowRunId(strField(p, "ended_run") || strField(p, "run")),
        windowEndsAt: dateFromMicrosField(
          p,
          "window_ends_at",
          "window_ends_at_us",
          "windowEndsAt",
        ),
      };
    case "KEY_RUN_ENDED_KEY_KEPT_FOREVER":
      return {
        ok: false,
        kind: "KEY_RUN_ENDED_KEY_KEPT_FOREVER",
        code: "KEY_RUN_ENDED_KEY_KEPT_FOREVER",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail,
        endedRun: makers.workflowRunId(strField(p, "ended_run") || strField(p, "run")),
      };
    case "STEP_NOT_RECORDED_YET":
      return {
        ok: false,
        kind: "STEP_NOT_RECORDED_YET",
        code: "STEP_NOT_RECORDED_YET",
        retry: "AFTER_TARGET_STATE_CHANGE",
        subject,
        detail,
      };
    case "GRAPH_NOT_BUILT_YET":
      return {
        ok: false,
        kind: "GRAPH_NOT_BUILT_YET",
        code: "GRAPH_NOT_BUILT_YET",
        retry: "AFTER_TARGET_STATE_CHANGE",
        subject,
        detail,
      };
    case "FEED_READER_NOT_REGISTERED":
      return {
        ok: false,
        kind: "FEED_READER_NOT_REGISTERED",
        code: "FEED_READER_NOT_REGISTERED",
        retry: "AFTER_TARGET_STATE_CHANGE",
        subject,
        detail,
      };
    case "APPLY_REFUSED": {
      const rawCause = p["cause"] ?? p["refusal"];
      let cause: DeployError | InvalidCall;

      if (isWireObj(rawCause) && strField(rawCause, "class") === "Deploy") {
        cause = {
          ok: false,
          kind: "DEPLOY_ERROR",
          code: /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ (optStrField(rawCause, "code") ?? "TASK_NOT_REGISTERED") as DeployCode,
          retry: "AFTER_DEPLOYMENT_CHANGE",
          subject,
          detail,
        };
      } else if (isWireObj(rawCause)) {
        cause = {
          ok: false,
          kind: "INVALID_CALL",
          code: /* SAFETY: core refusal envelope narrows to the declared refusal union for this operation. */ (optStrField(rawCause, "code") ?? "INPUT_REFUSED") as InvalidCallCode,
          retry: "AFTER_CALL_CHANGE",
          subject,
          detail,
          field: strField(rawCause, "field"),
        };
      } else {
        cause = makeInvalidCall("INPUT_REFUSED", subject.call, detail);
      }

      return {
        ok: false,
        kind: "APPLY_REFUSED",
        code: "APPLY_REFUSED",
        retry: "AFTER_DEPLOYMENT_CHANGE",
        subject,
        detail,
        cause,
      };
    }

    case "OUTCOME_UNKNOWN": {
      const rawLostCall = p["lost_call"];
      let lostCallText: string | undefined;
      let newRuns: readonly (TaskRunId | WorkflowRunId)[] = [];

      if (isWireObj(rawLostCall)) {
        lostCallText = optStrField(rawLostCall, "text");
        newRuns = parseRunIdList(rawLostCall["new_runs"]);
      } else {
        lostCallText = optStrField(p, "lost_call_text") ?? optStrField(p, "lostCallText");
        newRuns = parseRunIdList(p["new_runs"] ?? p["newRuns"]);
      }

      return makeOutcomeUnknown(subject, detail, lostCallText, newRuns);
    }

    case "OUTCOME_UNKNOWN_CALL_AGAIN":
      return {
        ok: false,
        kind: "OUTCOME_UNKNOWN_CALL_AGAIN",
        code: "OUTCOME_UNKNOWN_CALL_AGAIN",
        retry: "SAME_CALL_AGAIN",
        subject,
        detail,
      };
    case "OUTCOME_UNKNOWABLE": {
      const rawRunIds = p["run_ids"] ?? p["runIds"];
      let runIds: readonly (TaskRunId | WorkflowRunId)[] = [];

      if (isWireObj(rawRunIds) && strField(rawRunIds, "kind") === "runs") {
        runIds = parseRunIdList(rawRunIds["runs"]);
      } else if (Array.isArray(rawRunIds)) {
        runIds = parseRunIdList(rawRunIds);
      }

      return {
        ok: false,
        kind: "OUTCOME_UNKNOWABLE",
        code: "OUTCOME_UNKNOWABLE",
        retry: "RECONCILE_BY_IDS",
        subject,
        detail,
        runIds,
      };
    }

    case "CALLER_TRANSACTION_FAILED": {
      const rawCause = p["cause"];
      let cause: TransientCode | DeployCode;

      if (isWireObj(rawCause)) {
        cause = /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ (optStrField(rawCause, "code") ?? "DATABASE_TRANSACTION_ROLLED_BACK") as
          | TransientCode
          | DeployCode;
      } else if (typeof rawCause === "string" && rawCause.length > 0) {
        cause = /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ rawCause as TransientCode | DeployCode;
      } else {
        cause = "DATABASE_TRANSACTION_ROLLED_BACK";
      }

      return {
        ok: false,
        kind: "CALLER_TRANSACTION_FAILED",
        code: "CALLER_TRANSACTION_FAILED",
        retry: "AFTER_CALLER_TRANSACTION_RESTART",
        subject,
        detail,
        cause,
      };
    }

    default:
      throw new HorsiesDefect(
        "refusalFromRecord",
        `unrecognized wire refusal class=${record.refusalClass} code=${record.code}`,
      );
  }
}

export type OutcomeUnknown<S, R> = OutcomeUnknownType<S, R>;
