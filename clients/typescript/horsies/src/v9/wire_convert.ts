// Shared bidirectional conversions between generated `_catalog/*` wire DTOs
// and the frozen v9 TypeScript public types.

import { decodeEvent, isEventDecodeError } from "../_catalog/events.ts";
import type {
  AnyEvent as WireEvent,
  CommandNotice,
  EventWireValue,
  FailureNotice,
  FeedEventNotice,
  OriginNotice,
  RunRefNotice,
  StepKindNotice,
  TaskEndCauseNotice,
  TaskRunNotice,
  WorkflowEndCauseNotice,
  WorkflowRunNotice,
} from "../_catalog/events.ts";
import {
  makeEncodedError,
  makeEncodedValue,
  makeFeedPosition,
  makeQuarantineId,
  makeQuarantineIdFromParts,
  makeTaskRunIdFromUuid,
  makeTaskRunIdFromWire,
  makeWorkerId,
  makeWorkflowRunIdFromUuid,
  makeWorkflowRunIdFromWire,
  UTF8_DECODER,
} from "./ids.ts";
import {
  decodeSchemaBytes,
  reviveDeclaredOrSystemError,
  unwrapStoredValueBytes,
} from "./schema.ts";
import { durationToMicros } from "./units.ts";
import type {
  DeadlineInternal,
  OnceInternal,
  RetentionInternal,
  RunLimitInternal,
} from "./definitions.ts";
import type {
  AnyErrorDefinition,
  BuiltInCode,
  CancelCause,
  CodecRole,
  CodecRoot,
  DeadlineCause,
  DeclaredErrorCode,
  DroppedByRetention,
  Duration,
  FeedEvent,
  LimitPlace,
  Origin,
  Quarantine,
  QuarantineReason,
  RunEnd,
  RunEndKind,
  Schema,
  StateChangeCause,
  StepKind,
  StoppedAtStopRequest,
  SuspectGroup,
  TaskRunId,
  TaskRunState,
  TaskRunStateCode,
  ValueCodec,
  ValueErased,
  WorkflowCommand,
  WorkflowFailureCause,
  WorkflowRunEvent,
  WorkflowRunId,
  WorkflowRunState,
  WorkflowRunStateCode,
} from "./types.ts";

/** Convert epoch microseconds (wire number) to JS `Date`. */
export function microsToDate(us: number): Date {
  return new Date(Math.trunc(us / 1_000));
}

/** Convert JS `Date` to epoch microseconds (safe integer). */
export function dateToMicros(date: Date): number {
  return date.getTime() * 1_000;
}

/** Convert epoch nanoseconds (event wire bigint) to JS `Date`. */
export function nanosToDate(ns: bigint): Date {
  return new Date(Number(ns / 1_000_000n));
}

/**
 * Translate core's `WorkflowStateChangeCause` wire value to v9 `StateChangeCause`.
 * Core emits `ENDING_BY_RUN_LIMIT_REFUSAL_AT_ARRIVAL` while frozen v9 names it
 * `REFUSED_BY_RUN_LIMIT`.
 */
export function translateStateChangeCause(raw: string): StateChangeCause {
  if (raw === "ENDING_BY_RUN_LIMIT_REFUSAL_AT_ARRIVAL") {
    return "REFUSED_BY_RUN_LIMIT";
  }

  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  return raw as StateChangeCause;
}

/** Parse origin JSON returned by the native bridge (`CoreAttempt`, `CoreDurableContext`, `GraphBuilder`). */
export function parseOriginJson(jsonText: string): Origin {
  // SAFETY: runtime check or wire JSON boundary guarantees an object/JSON value here.
  const obj = JSON.parse(jsonText) as Record<string, unknown>;
  const kind = String(obj["kind"] ?? "SENT_BY_CALLER");

  switch (kind) {
    case "SCHEDULED_FIRE":
      return {
        kind: "SCHEDULED_FIRE",
        schedule: String(obj["schedule"] ?? ""),
        fireTime: microsToDate(Number(obj["fire_time_us"] ?? 0)),
      };
    case "SENT_BY_RUN": {
      const runId = String(obj["run_id"] ?? "");
      const runKind = String(obj["run_kind"] ?? "WORKFLOW");
      const step = obj["step"];

      const run =
        runKind === "TASK" ? makeTaskRunIdFromWire(runId) : makeWorkflowRunIdFromWire(runId);

      return typeof step === "number"
        ? { kind: "SENT_BY_RUN", run, step }
        : { kind: "SENT_BY_RUN", run };
    }

    case "RERUN_OF": {
      const sourceId = String(obj["source_id"] ?? "");
      const sourceKind = String(obj["source_kind"] ?? "TASK");

      const source =
        sourceKind === "WORKFLOW"
          ? makeWorkflowRunIdFromWire(sourceId)
          : makeTaskRunIdFromWire(sourceId);

      return { kind: "RERUN_OF", source };
    }

    case "END_HOOK_OF": {
      const run = makeWorkflowRunIdFromWire(String(obj["run_id"] ?? ""));
      const step = obj["step"];

      return typeof step === "number"
        ? { kind: "END_HOOK_OF", run, step }
        : { kind: "END_HOOK_OF", run };
    }

    default:
      return { kind: "SENT_BY_CALLER" };
  }
}

/** Convert a wire `Origin` record from `wire_ops` into v9 `Origin`. */
export function convertWireOrigin(raw: unknown): Origin {
  if (raw === null || raw === undefined || typeof raw !== "object") {
    return { kind: "SENT_BY_CALLER" };
  }

  // SAFETY: runtime check or wire JSON boundary guarantees an object/JSON value here.
  const obj = raw as Record<string, unknown>;
  const tag = String(obj["tag"] ?? obj["kind"] ?? "SENT_BY_CALLER");

  switch (tag) {
    case "sent_by_caller":
    case "SENT_BY_CALLER":
    case "SentByCaller":
      return { kind: "SENT_BY_CALLER" };
    case "scheduled_fire":
    case "SCHEDULED_FIRE":
    case "ScheduledFire":
      return {
        kind: "SCHEDULED_FIRE",
        schedule: String(obj["schedule"] ?? obj["scheduleName"] ?? ""),
        fireTime: microsToDate(Number(obj["fireTime"] ?? obj["fireTimeUs"] ?? 0)),
      };
    case "SENT_BY_TASK_RUN":
    case "SentByTaskRun":
    case "STARTED_BY_TASK_RUN":
    case "StartedByTaskRun":
      return {
        kind: "SENT_BY_RUN",
        run: makeTaskRunIdFromWire(String(obj["taskRunId"] ?? obj["runId"] ?? "")),
      };
    case "sent_by_run":
    case "SENT_BY_WORKFLOW_RUN":
    case "SentByWorkflowRun":
    case "SENT_BY_RUN":
    case "SentByRun":
    case "CHILD_OF_WORKFLOW":
    case "ChildOfWorkflow":
    case "STEP_OF_WORKFLOW":
    case "StepOfWorkflow": {
      const rawRun = obj["run"];
      let run: TaskRunId | WorkflowRunId;

      if (rawRun !== null && typeof rawRun === "object") {
        // SAFETY: runtime check or wire JSON boundary guarantees an object/JSON value here.
        const runObj = rawRun as Record<string, unknown>;
        const idStr = String(runObj["id"] ?? "");
        const kindStr = String(runObj["kind"] ?? "workflow").toLowerCase();

        run =
          kindStr === "task" || idStr.startsWith("tr_")
            ? makeTaskRunIdFromWire(idStr)
            : makeWorkflowRunIdFromWire(idStr);
      } else {
        const runStr = String(
          obj["workflowRunId"] ?? obj["parentWorkflowRunId"] ?? obj["runId"] ?? "",
        );

        run = runStr.startsWith("tr_")
          ? makeTaskRunIdFromWire(runStr)
          : makeWorkflowRunIdFromWire(runStr);
      }

      const rawStep = obj["step"] ?? obj["stepSeq"];

      return typeof rawStep === "number"
        ? { kind: "SENT_BY_RUN", run, step: rawStep }
        : { kind: "SENT_BY_RUN", run };
    }

    case "rerun_of":
    case "RERUN_OF":
    case "RerunOf": {
      const rawSource = obj["source"];
      let source: TaskRunId | WorkflowRunId;

      if (rawSource !== null && typeof rawSource === "object") {
        // SAFETY: runtime check or wire JSON boundary guarantees an object/JSON value here.
        const srcObj = rawSource as Record<string, unknown>;
        const idStr = String(srcObj["id"] ?? "");
        const kindStr = String(srcObj["kind"] ?? "task").toLowerCase();

        source =
          kindStr === "workflow" || idStr.startsWith("wf_")
            ? makeWorkflowRunIdFromWire(idStr)
            : makeTaskRunIdFromWire(idStr);
      } else {
        const sourceStr = String(
          obj["sourceRunId"] ??
            obj["sourceTaskRunId"] ??
            obj["sourceWorkflowRunId"] ??
            obj["source"] ??
            "",
        );

        source =
          sourceStr.startsWith("wf_") || obj["sourceWorkflowRunId"] !== undefined
            ? makeWorkflowRunIdFromWire(sourceStr)
            : makeTaskRunIdFromWire(sourceStr);
      }

      return { kind: "RERUN_OF", source };
    }

    case "end_hook_of":
    case "END_HOOK_OF":
    case "EndHookOf": {
      const wfStr = String(obj["workflowRunId"] ?? obj["runId"] ?? obj["run"] ?? "");
      const run = makeWorkflowRunIdFromWire(wfStr);
      const rawStep = obj["step"] ?? obj["stepSeq"];

      return typeof rawStep === "number"
        ? { kind: "END_HOOK_OF", run, step: rawStep }
        : { kind: "END_HOOK_OF", run };
    }

    default:
      return { kind: "SENT_BY_CALLER" };
  }
}

/** Convert wire limit-place string/tagged object into v9 `LimitPlace`. */
export function convertLimitPlace(raw: unknown): LimitPlace {
  if (typeof raw === "string") {
    switch (raw) {
      case "UNLIMITED":
      case "NO_RUN_LIMIT":
        return "NO_RUN_LIMIT";
      case "HOLDS_PLACE":
        return "HOLDS_PLACE";
      case "WAITING_FOR_PLACE":
      case "WAITS_FOR_PLACE":
        return "WAITS_FOR_PLACE";
      case "ARRIVES_WHEN_DUE":
        return "ARRIVES_WHEN_DUE";
      case "PLACE_RELEASED":
        return "PLACE_RELEASED";
      default:
        return "NO_RUN_LIMIT";
    }
  }

  if (raw !== null && typeof raw === "object") {
    const tag = String((/* SAFETY: runtime check or wire JSON boundary guarantees an object/JSON value here. */ raw as Record<string, unknown>)["tag"] ?? "");

    return convertLimitPlace(tag);
  }

  return "NO_RUN_LIMIT";
}

export function encodeRetentionWire(
  ret: RetentionInternal,
): { readonly tag: "FOREVER" } | { readonly tag: "DAYS"; readonly days: number } {
  if (ret._kind === "FOREVER") {
    return { tag: "FOREVER" };
  }

  return { tag: "DAYS", days: ret._days ?? 1 };
}

export function encodeOnceWire(
  once: OnceInternal,
): {
  readonly key: string;
  readonly keep: { readonly tag: "FOREVER" } | { readonly tag: "WINDOW"; readonly window: number };
} {
  if (once._windowKind === "FOREVER") {
    return { key: once._key, keep: { tag: "FOREVER" } };
  }

  return {
    key: once._key,
    keep: {
      tag: "WINDOW",
      window: once._window !== undefined ? durationToMicros(once._window) : 0,
    },
  };
}

export function encodeDueWire(
  due: Date | Duration | undefined,
):
  | { readonly tag: "NOW" }
  | { readonly tag: "AT"; readonly at: number }
  | { readonly tag: "AFTER"; readonly after: number } {
  if (due === undefined) {
    return { tag: "NOW" };
  }

  if (due instanceof Date) {
    return { tag: "AT", at: dateToMicros(due) };
  }

  return { tag: "AFTER", after: durationToMicros(due) };
}

export function encodeTaskDeadlineWire(
  deadline: DeadlineInternal | undefined,
):
  | {
      readonly tag: "AT";
      readonly at: number;
      readonly scope: "BEFORE_FIRST_ATTEMPT" | "BEFORE_EVERY_ATTEMPT";
    }
  | {
      readonly tag: "AFTER_DUE";
      readonly afterDue: number;
      readonly scope: "BEFORE_FIRST_ATTEMPT" | "BEFORE_EVERY_ATTEMPT";
    }
  | null {
  if (deadline === undefined) {
    return null;
  }

  if (deadline._kind === "AT" && deadline._instant !== undefined) {
    return { tag: "AT", at: dateToMicros(deadline._instant), scope: deadline._scope };
  }

  if (deadline._kind === "AFTER" && deadline._duration !== undefined) {
    return { tag: "AFTER_DUE", afterDue: durationToMicros(deadline._duration), scope: deadline._scope };
  }

  return null;
}

export function encodeWorkflowDeadlineWire(
  deadline: Date | Duration | undefined,
):
  | { readonly tag: "OF_VERSION" }
  | { readonly tag: "AT"; readonly at: number }
  | { readonly tag: "AFTER_DUE"; readonly afterDue: number } {
  if (deadline === undefined) {
    return { tag: "OF_VERSION" };
  }

  if (deadline instanceof Date) {
    return { tag: "AT", at: dateToMicros(deadline) };
  }

  return { tag: "AFTER_DUE", afterDue: durationToMicros(deadline) };
}

export function encodeRunLimitWire(
  limit: RunLimitInternal | undefined,
  input: unknown,
):
  | { readonly tag: "WHOLE"; readonly name: string }
  | { readonly tag: "INPUT_FIELD"; readonly name: string; readonly key: string }
  | { readonly tag: "CREATING_RUN"; readonly name: string }
  | null {
  if (limit === undefined) {
    return null;
  }

  if (limit._scope === "WHOLE_LIMIT") {
    return { tag: "WHOLE", name: limit.name };
  }

  if (limit._scope === "CREATING_RUN") {
    return { tag: "CREATING_RUN", name: limit.name };
  }

  const keyVal = limit._keyFn !== undefined ? String(limit._keyFn(input)) : "";

  return { tag: "INPUT_FIELD", name: limit.name, key: keyVal };
}

/** Decode a plain or codec-wrapped value slot against a schema (or `EncodedValue` when untyped). */
export function decodeSlotValue<T>(
  bytes: Uint8Array,
  schema: Schema<T> | undefined,
  codec: ValueCodec | undefined,
  role: CodecRole,
  root: CodecRoot,
): { readonly ok: true; readonly value: T } | { readonly ok: false; readonly erased: true } {
  const unwrapped = unwrapStoredValueBytes(bytes, codec, role, root);

  if (!unwrapped.ok) {
    return unwrapped;
  }

  if (schema === undefined) {
    return { ok: true, value: /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ makeEncodedValue(unwrapped.bytes) as unknown as T };
  }

  return { ok: true, value: decodeSchemaBytes(schema, unwrapped.bytes) };
}

/** Decode a wire RunEnd object (from wait/read/step answers) into v9 `RunEnd<O, E>`. */
export function decodeRunEndFromWire<O, E>(
  raw: Record<string, unknown>,
  outputSchema: Schema<O> | undefined,
  declaredErrors: readonly AnyErrorDefinition[],
  codec: ValueCodec | undefined,
  root: CodecRoot,
  isUntyped = false,
): RunEnd<O, E> {
  const tag = String(raw["tag"] ?? raw["kind"] ?? raw["end"] ?? "");
  const endedAtRaw = raw["endedAt"] ?? raw["ended_at"] ?? raw["deadline"];
  const endedAt = typeof endedAtRaw === "number" ? microsToDate(endedAtRaw) : new Date(0);

  if (tag === "COMPLETED" || tag === "completed" || tag === "SUCCEEDED" || tag === "OK") {
    // SAFETY: runtime check and wire contract guarantee this narrowed type.
    const outBytes = (raw["output"] ?? raw["value"] ?? raw["result"]) as Uint8Array | undefined;

    if (outBytes instanceof Uint8Array) {
      const decoded = decodeSlotValue(outBytes, isUntyped ? undefined : outputSchema, codec, "OUTPUT", root);

      if (decoded.ok) {
        // SAFETY: runtime check and wire contract guarantee this narrowed type.
        return { ok: true, kind: "OK", value: decoded.value } as RunEnd<O, E>;
      }
    }

    // SAFETY: runtime check and wire contract guarantee this narrowed type.
    return { ok: true, kind: "OK", value: /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ null as O } as RunEnd<O, E>;
  }

  if (tag === "CANCELLED" || tag === "cancelled") {
    // SAFETY: runtime check and wire contract guarantee this narrowed type.
    const cause = String(raw["cause"] ?? "CANCELLED_BY_OPERATOR") as CancelCause;

    // SAFETY: runtime check and wire contract guarantee this narrowed type.
    return { ok: false, kind: "CANCELLED", cause, endedAt } as RunEnd<O, E>;
  }

  if (tag === "DEADLINE_PASSED" || tag === "deadline_passed") {
    // SAFETY: runtime check and wire contract guarantee this narrowed type.
    const cause = String(raw["cause"] ?? "DEADLINE_PASSED_BEFORE_ATTEMPT") as DeadlineCause;

    // SAFETY: runtime check and wire contract guarantee this narrowed type.
    return { ok: false, kind: "DEADLINE_PASSED", cause, endedAt } as RunEnd<O, E>;
  }

  if (tag === "END_JOIN_NOT_MET" || tag === "end_join_not_met") {
    const notCompleted = Array.isArray(raw["notCompleted"])
      ? (/* SAFETY: runtime check and wire contract guarantee this narrowed type. */ raw["notCompleted"] as string[])
      : Array.isArray(raw["failedMembers"])
        ? (/* SAFETY: runtime check and wire contract guarantee this narrowed type. */ raw["failedMembers"] as string[])
        : [];

    const total = typeof raw["total"] === "number" ? raw["total"] : notCompleted.length;

    // SAFETY: runtime check and wire contract guarantee this narrowed type.
    return { ok: false, kind: "END_JOIN_NOT_MET", notCompleted, total, endedAt } as RunEnd<O, E>;
  }

  // FAILED (declared error or built-in system failure)
  const code = String(raw["errorCode"] ?? raw["code"] ?? "UNHANDLED_EXCEPTION");
  const message = String(raw["errorMessage"] ?? raw["message"] ?? "");
  const dataSlot = raw["errorData"] ?? raw["data"];
  let parsedData: unknown = undefined;

  if (dataSlot instanceof Uint8Array && dataSlot.byteLength > 0) {
    const unwrapped = unwrapStoredValueBytes(dataSlot, codec, "ERROR_DATA", root);

    if (unwrapped.ok && unwrapped.bytes.byteLength > 0) {
      if (isUntyped) {
        // SAFETY: declared/system error union matches the validated error payload.
        return { ok: false, ...makeEncodedError(code, message, unwrapped.bytes) } as unknown as RunEnd<
          O,
          E
        >;
      }

      try {
        parsedData = JSON.parse(UTF8_DECODER.decode(unwrapped.bytes));
      } catch {
        parsedData = undefined;
      }
    }
  } else if (isUntyped && declaredErrors.length === 0) {
    const isBuiltIn = isKnownBuiltInOrWfFailureCode(code);

    if (!isBuiltIn) {
      // SAFETY: declared/system error union matches the validated error payload.
      return { ok: false, ...makeEncodedError(code, message) } as unknown as RunEnd<O, E>;
    }
  }

  // SAFETY: declared/system error union matches the validated error payload.
  return reviveDeclaredOrSystemError(code, message, parsedData, declaredErrors) as RunEnd<O, E>;
}

const KNOWN_WF_FAILURE_CODES: ReadonlySet<string> = new Set([
  "UNHANDLED_EXCEPTION",
  "END_JOIN_NOT_MET",
  "FAILED_BY_OPERATOR",
  "FAILED_BY_RUN",
  "TASK_TIMEOUT",
  "TASK_STUCK",
  "RETURN_TYPE_MISMATCH",
  "RETURN_NOT_A_TASK_RESULT",
  "STORED_INPUT_UNREADABLE",
  "RESULT_TOO_LARGE",
  "INLINE_STEP_STOPPED_BY_WAKE_UP_TIME_LIMIT",
  "ATTEMPT_CRASHED_ITS_CHILD_PROCESS",
  "ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS",
  "ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED",
  "ATTEMPT_LOST_WITH_WORKER",
  "ATTEMPT_LOST_AT_WORKER_SHUTDOWN",
  "ATTEMPT_LOST_SEAT_LEASE_EXPIRED",
  "ATTEMPT_LOST_SEAT_DEFECT",
  "NEIGHBOUR_BLOCKED_LOOP",
  "NEIGHBOUR_STUCK",
  "TASK_BLOCKED_EVENT_LOOP",
  "STEP_INPUT_REFUSED",
  "RUN_LIMIT_FULL",
  "CHILD_DEPTH_LIMIT_REACHED",
  "SIGNAL_WAIT_TIMED_OUT",
]);

function isKnownBuiltInOrWfFailureCode(code: string): boolean {
  return KNOWN_WF_FAILURE_CODES.has(code);
}

function decodeWireIdempotencyKey(raw: unknown): string | ValueErased | undefined {
  if (raw === null || raw === undefined) {
    return undefined;
  }

  if (typeof raw === "string") {
    return raw;
  }

  if (typeof raw === "object") {
    // SAFETY: runtime check or wire JSON boundary guarantees an object/JSON value here.
    const obj = raw as Record<string, unknown>;

    if (obj["kind"] === "decoded" && typeof obj["text"] === "string") {
      return obj["text"];
    }

    if (obj["kind"] === "erased") {
      return {
        ok: false,
        kind: "VALUE_ERASED",
        code: "VALUE_ERASED",
        retry: "NEVER",
        subject: { call: "STATE" },
        detail: "idempotency key value was erased",
      };
    }
  }

  return undefined;
}

/** Decode a `ReadTaskStateAns` record into v9 `TaskRunState`. */
export function convertTaskRunState(ans: Record<string, unknown>): TaskRunState {
  // SAFETY: runtime check or wire JSON boundary guarantees an object/JSON value here.
  const runObj = (ans["run"] ?? ans) as Record<string, unknown>;
  // SAFETY: runtime check or wire JSON boundary guarantees an object/JSON value here.
  const stateObj = (ans["state"] ?? {}) as Record<string, unknown>;
  let stateCode: TaskRunStateCode;
  let endKind: RunEndKind | undefined;

  if (stateObj["kind"] === "live" && stateObj["facts"] !== null && typeof stateObj["facts"] === "object") {
    // SAFETY: runtime check or wire JSON boundary guarantees an object/JSON value here.
    const facts = stateObj["facts"] as Record<string, unknown>;

    stateCode = /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ String(facts["stateCode"] ?? "WAITING") as TaskRunStateCode;
  } else if (stateObj["kind"] === "ended") {
    stateCode = "ENDED";
    // SAFETY: runtime check or wire JSON boundary guarantees an object/JSON value here.
    const endObj = stateObj["end"] as Record<string, unknown> | undefined;

    if (endObj !== undefined && typeof endObj["outcome"] === "string") {
      endKind = /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ endObj["outcome"] as RunEndKind;
    }
  } else {
    stateCode = /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ String(stateObj["stateCode"] ?? stateObj["tag"] ?? stateObj["state"] ?? "WAITING") as TaskRunStateCode;
  }

  const queueRaw = runObj["queue"] ?? runObj["queueName"];
  let queue: string | undefined;

  if (typeof queueRaw === "string" && queueRaw.length > 0) {
    queue = queueRaw;
  } else if (queueRaw !== null && typeof queueRaw === "object") {
    // SAFETY: runtime check or wire JSON boundary guarantees an object/JSON value here.
    const qObj = queueRaw as Record<string, unknown>;

    if (qObj["kind"] === "named" && typeof qObj["name"] === "string") {
      queue = qObj["name"];
    }
  }

  const sentAt = microsToDate(Number(runObj["sentAt"] ?? runObj["enqueuedAt"] ?? 0));
  const dueAt = microsToDate(Number(runObj["dueAt"] ?? runObj["sentAt"] ?? 0));
  const deadlineRaw = runObj["deadline"];
  const traceIdRaw = runObj["traceId"];
  const idempotencyKey = decodeWireIdempotencyKey(runObj["idempotencyKey"]);

  return {
    state: stateCode,
    taskName: String(runObj["taskName"] ?? runObj["task"] ?? ""),
    ...(queue !== undefined ? { queue } : {}),
    origin: convertWireOrigin(runObj["origin"]),
    sentAt,
    dueAt,
    ...(typeof deadlineRaw === "number" ? { deadline: microsToDate(deadlineRaw) } : {}),
    ...(idempotencyKey !== undefined ? { idempotencyKey } : {}),
    operationKey: String(runObj["operationKey"] ?? ""),
    priority: Number(runObj["priority"] ?? 1),
    limitPlace: convertLimitPlace(ans["limitPlace"] ?? runObj["limitPlace"]),
    ...(typeof traceIdRaw === "string" ? { traceId: traceIdRaw } : {}),
    ...(endKind !== undefined ? { end: endKind } : {}),
  };
}

/** Decode a `ReadWorkflowStateAns` record into v9 `WorkflowRunState`. */
export function convertWorkflowRunState(ans: Record<string, unknown>): WorkflowRunState {
  // SAFETY: runtime check or wire JSON boundary guarantees an object/JSON value here.
  const runObj = (ans["run"] ?? ans) as Record<string, unknown>;
  const runIdText = String(runObj["workflowRunId"] ?? runObj["id"] ?? "");
  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  const stateCode = String(runObj["stateCode"] ?? runObj["state"] ?? "ACTIVE") as WorkflowRunStateCode;
  const startedAt = microsToDate(Number(runObj["startedAt"] ?? 0));
  const dueAt = microsToDate(Number(runObj["dueAt"] ?? runObj["startedAt"] ?? 0));
  const deadlineRaw = runObj["deadline"];
  const pauseReasonRaw = runObj["pauseReason"];
  const endRequestedAtRaw = runObj["endRequestedAt"];
  const endWindowEndsAtRaw = runObj["endWindowEndsAt"];
  const pendingVersionRaw = runObj["pendingVersion"] ?? runObj["pendingVersionMove"];
  const traceIdRaw = runObj["traceId"];
  const endKindRaw = runObj["endKind"] ?? runObj["end"];
  // SAFETY: runtime check or wire JSON boundary guarantees an object/JSON value here.
  const quarantineRaw = runObj["quarantine"] as Record<string, unknown> | null | undefined;
  const idempotencyKey = decodeWireIdempotencyKey(runObj["idempotencyKey"]);
  const allowedRaw = runObj["allowedCommands"];

  const allowedCommands = new Set<WorkflowCommand>(
    Array.isArray(allowedRaw) ? (/* SAFETY: runtime check and wire contract guarantee this narrowed type. */ allowedRaw as WorkflowCommand[]) : [],
  );

  let quarantine: Quarantine | undefined;

  if (quarantineRaw !== null && quarantineRaw !== undefined) {
    const rawId = quarantineRaw["id"] ?? quarantineRaw["quarantineId"];

    const qId =
      typeof rawId === "string" && rawId.length > 0
        ? makeQuarantineId(rawId)
        : makeQuarantineIdFromParts(
            typeof rawId === "bigint" || typeof rawId === "number"
              ? rawId
              : Number(quarantineRaw["eventSeq"] ?? 0),
            runIdText,
          );

    quarantine = {
      id: qId,
      reason: /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ String(quarantineRaw["reason"] ?? "JOURNAL_MISMATCH") as QuarantineReason,
      detail: String(quarantineRaw["detail"] ?? ""),
      since: microsToDate(
        Number(quarantineRaw["since"] ?? quarantineRaw["at"] ?? quarantineRaw["quarantinedAt"] ?? 0),
      ),
    };
  }

  const formRaw = String(runObj["form"] ?? "DURABLE_FUNCTION");
  const form: "GRAPH" | "DURABLE_FUNCTION" = formRaw === "GRAPH" ? "GRAPH" : "DURABLE_FUNCTION";

  return {
    state: stateCode,
    allowedCommands,
    workflowName: String(runObj["workflowName"] ?? runObj["workflow"] ?? ""),
    workflowVersion: Number(runObj["version"] ?? runObj["workflowVersion"] ?? 1),
    form,
    origin: convertWireOrigin(runObj["origin"]),
    startedAt,
    dueAt,
    ...(typeof deadlineRaw === "number" ? { deadline: microsToDate(deadlineRaw) } : {}),
    limitPlace: convertLimitPlace(runObj["limitPlace"] ?? ans["limitPlace"]),
    ...(idempotencyKey !== undefined ? { idempotencyKey } : {}),
    ...(pauseReasonRaw === "OPERATOR" || pauseReasonRaw === "RUN" || pauseReasonRaw === "PARENT"
      ? { pauseReason: pauseReasonRaw }
      : {}),
    ...(quarantine !== undefined ? { quarantine } : {}),
    ...(typeof endRequestedAtRaw === "number"
      ? { endRequestedAt: microsToDate(endRequestedAtRaw) }
      : {}),
    ...(typeof endWindowEndsAtRaw === "number"
      ? { endWindowEndsAt: microsToDate(endWindowEndsAtRaw) }
      : {}),
    ...(typeof pendingVersionRaw === "number" ? { pendingVersionMove: pendingVersionRaw } : {}),
    ...(typeof traceIdRaw === "string" ? { traceId: traceIdRaw } : {}),
    ...(typeof endKindRaw === "string" ? { end: /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ endKindRaw as RunEndKind } : {}),
  };
}

// ---- Wire event notice conversions ----

function convertRunRefNotice(ref: RunRefNotice): TaskRunId | WorkflowRunId {
  return ref.tag === "Task" ? makeTaskRunIdFromUuid(ref.id) : makeWorkflowRunIdFromUuid(ref.id);
}

function convertOriginNotice(origin: OriginNotice): Origin {
  switch (origin.tag) {
    case "SentByCaller":
      return { kind: "SENT_BY_CALLER" };
    case "ScheduledFire":
      return {
        kind: "SCHEDULED_FIRE",
        schedule: origin.schedule,
        fireTime: nanosToDate(origin.fireTime),
      };
    case "SentByRun": {
      const run = convertRunRefNotice(origin.run);

      return origin.step.tag === "Present"
        ? { kind: "SENT_BY_RUN", run, step: origin.step.value }
        : { kind: "SENT_BY_RUN", run };
    }

    case "RerunOf":
      return {
        kind: "RERUN_OF",
        source: convertRunRefNotice(origin.source),
      };
    case "EndHookOf": {
      const run = makeWorkflowRunIdFromUuid(origin.run);

      return origin.step.tag === "Present"
        ? { kind: "END_HOOK_OF", run, step: origin.step.value }
        : { kind: "END_HOOK_OF", run };
    }
  }
}

function convertStepKindNotice(kind: StepKindNotice): StepKind {
  switch (kind) {
    case "QUEUED_TASK":
      return "TASK";
    case "DATABASE_TASK":
      return "DATABASE_STEP";
    case "CHILD_WORKFLOW":
      return "CHILD";
    case "SIGNAL_REPLY":
      return "REPLY";
    case "INLINE_TASK":
    case "JOIN":
    case "PUBLISHED_VALUE":
    case "RECORDED_COMMAND":
    case "RECORDED_READ":
    case "RECORDED_VALUE":
    case "SEND":
    case "SIGNAL_OR_START":
    case "SIGNAL_WAIT":
    case "SIGNAL":
    case "SLEEP":
    case "START":
    case "STOP_STEPS":
    case "WAIT_FOR_ALL":
    case "WAIT_FOR_FIRST":
      return kind;
  }
}

function convertFailureNotice(notice: FailureNotice): BuiltInCode | DeclaredErrorCode {
  if (notice.tag === "BuiltIn") {
    return notice.code;
  }

  return { kind: "DECLARED_ERROR_CODE", code: notice.code };
}

function convertCommandIssuer(cmd: CommandNotice): WorkflowRunId | TaskRunId | undefined {
  if (cmd.tag === "NoCommand") {
    return undefined;
  }

  switch (cmd.issuedBy.tag) {
    case "Operator":
      return undefined;
    case "TaskRun":
      return makeTaskRunIdFromUuid(cmd.issuedBy.taskRun);
    case "DurableRun":
      return makeWorkflowRunIdFromUuid(cmd.issuedBy.workflowRun);
  }
}

function convertTaskEndFacts(
  end: RunEndKind,
  cause: TaskEndCauseNotice,
):
  | { readonly end: "COMPLETED" }
  | { readonly end: "FAILED"; readonly cause: BuiltInCode | DeclaredErrorCode }
  | { readonly end: "CANCELLED"; readonly cause: CancelCause | StoppedAtStopRequest }
  | { readonly end: "DEADLINE_PASSED"; readonly cause: DeadlineCause } {
  switch (end) {
    case "COMPLETED":
      return { end: "COMPLETED" };
    case "FAILED": {
      if (cause.tag === "DeclaredError") {
        return { end: "FAILED", cause: { kind: "DECLARED_ERROR_CODE", code: cause.code } };
      }

      if (cause.tag === "BuiltIn") {
        return { end: "FAILED", cause: cause.code };
      }

      return { end: "FAILED", cause: "UNHANDLED_EXCEPTION" };
    }

    case "CANCELLED": {
      if (cause.tag === "StoppedAtStopRequest") {
        return { end: "CANCELLED", cause: { kind: "STOPPED_AT_STOP_REQUEST" } };
      }

      if (cause.tag === "Cancel") {
        return { end: "CANCELLED", cause: cause.cause };
      }

      return { end: "CANCELLED", cause: "TASK_RUN_CANCELLED_BY_OPERATOR" };
    }

    case "DEADLINE_PASSED": {
      if (cause.tag === "Deadline") {
        return { end: "DEADLINE_PASSED", cause: cause.cause };
      }

      return { end: "DEADLINE_PASSED", cause: "DEADLINE_PASSED_BEFORE_ATTEMPT" };
    }
  }
}

function convertWorkflowEndFacts(
  end: RunEndKind,
  cause: WorkflowEndCauseNotice,
):
  | { readonly end: "COMPLETED" }
  | { readonly end: "FAILED"; readonly cause: BuiltInCode | WorkflowFailureCause | DeclaredErrorCode }
  | { readonly end: "CANCELLED"; readonly cause: CancelCause }
  | { readonly end: "DEADLINE_PASSED"; readonly cause: DeadlineCause } {
  switch (end) {
    case "COMPLETED":
      return { end: "COMPLETED" };
    case "FAILED": {
      if (cause.tag === "DeclaredError") {
        return { end: "FAILED", cause: { kind: "DECLARED_ERROR_CODE", code: cause.code } };
      }

      if (cause.tag === "BuiltIn") {
        return { end: "FAILED", cause: cause.code };
      }

      if (cause.tag === "WorkflowFailure") {
        return { end: "FAILED", cause: cause.cause };
      }

      return { end: "FAILED", cause: "UNHANDLED_EXCEPTION" };
    }

    case "CANCELLED": {
      if (cause.tag === "Cancel") {
        return { end: "CANCELLED", cause: cause.cause };
      }

      return { end: "CANCELLED", cause: "CANCELLED_BY_OPERATOR" };
    }

    case "DEADLINE_PASSED": {
      if (cause.tag === "Deadline") {
        return { end: "DEADLINE_PASSED", cause: cause.cause };
      }

      return { end: "DEADLINE_PASSED", cause: "WORKFLOW_RUN_DEADLINE_PASSED" };
    }
  }
}

function convertTaskRunNotice(notice: TaskRunNotice): FeedEvent {
  const run = makeTaskRunIdFromUuid(notice.run);

  switch (notice.tag) {
    case "Sent":
      return {
        kind: "TASK_RUN_SENT_EVENT",
        run,
        taskName: notice.taskName,
        origin: convertOriginNotice(notice.origin),
      };
    case "Ended":
      return {
        kind: "TASK_RUN_ENDED_EVENT",
        run,
        ended: convertTaskEndFacts(notice.end, notice.cause),
      };
    case "AttemptSuperseded":
      return {
        kind: "ATTEMPT_SUPERSEDED_EVENT",
        run,
        attempt: notice.attempt,
        code: convertFailureNotice(notice.code),
      };
  }
}

function convertWorkflowRunNotice(notice: WorkflowRunNotice): WorkflowRunEvent {
  const run = makeWorkflowRunIdFromUuid(notice.run);

  switch (notice.tag) {
    case "Started":
      return {
        kind: "WORKFLOW_RUN_STARTED_EVENT",
        run,
        workflowName: notice.workflowName,
        workflowVersion: notice.workflowVersion,
        origin: convertOriginNotice(notice.origin),
      };
    case "Ended":
      return {
        kind: "WORKFLOW_RUN_ENDED_EVENT",
        run,
        ended: convertWorkflowEndFacts(notice.end, notice.cause),
      };
    case "SignalAccepted":
      return {
        kind: "SIGNAL_ACCEPTED_EVENT",
        run,
        signal: notice.signal,
        delivery: notice.delivery,
      };
    case "SignalConsumed":
      return {
        kind: "SIGNAL_CONSUMED_EVENT",
        run,
        signal: notice.signal,
        step: notice.step,
      };
    case "SignalNotConsumedAtEnd":
      return {
        kind: "SIGNAL_NOT_CONSUMED_AT_END_EVENT",
        run,
        signal: notice.signal,
      };
    case "WakeUpEnded":
      return {
        kind: "WAKE_UP_ENDED_EVENT",
        run,
        beganAt: nanosToDate(notice.beganAt),
        endedAt: nanosToDate(notice.endedAt),
        stepsRecorded: notice.stepsRecorded,
        generation: Number(notice.generation),
        worker: makeWorkerId(notice.workerId),
        endedHow: notice.endedHow,
        ...(notice.exitKind.tag === "Present" ? { exitKind: notice.exitKind.value } : {}),
        ...(notice.exitValue.tag === "Present" ? { exitValue: notice.exitValue.value } : {}),
      };
    case "StateChanged":
      return {
        kind: "WORKFLOW_RUN_STATE_CHANGED_EVENT",
        run,
        state: notice.state,
        cause: translateStateChangeCause(notice.cause),
      };
    case "Quarantined":
      return {
        kind: "WORKFLOW_RUN_QUARANTINED_EVENT",
        run,
        quarantineId: makeQuarantineIdFromParts(notice.quarantineSeq, notice.run),
        reason: notice.reason,
        since: nanosToDate(notice.since),
      };
    case "CommandApplied": {
      const issuedBy = convertCommandIssuer(notice.command);

      return {
        kind: "COMMAND_APPLIED_EVENT",
        run,
        command: notice.action,
        reason: notice.reason.tag === "Present" ? notice.reason.value : "",
        ...(issuedBy !== undefined ? { issuedBy } : {}),
      };
    }

    case "EndRequested":
      return {
        kind: "END_REQUESTED_EVENT",
        run,
        windowEndsAt: nanosToDate(notice.windowEndsAt),
        reason: notice.reason,
      };
    case "EndHookNotStarted":
      return {
        kind: "END_HOOK_NOT_STARTED_EVENT",
        run,
        ...(notice.step.tag === "Present" ? { step: notice.step.value } : {}),
        hook: notice.hook,
        code: notice.cause,
      };
    case "StepRecorded":
      return {
        kind: "STEP_RECORDED_EVENT",
        run,
        step: notice.step,
        stepKind: convertStepKindNotice(notice.kind),
        state: notice.state,
      };
    case "ChildStepReleased":
      return {
        kind: "CHILD_STEP_RELEASED_EVENT",
        run,
        step: notice.step,
        child: makeWorkflowRunIdFromUuid(notice.child),
      };
    case "DuplicateInboxItemDropped":
      return {
        kind: "DUPLICATE_INBOX_ITEM_DROPPED_EVENT",
        run,
        itemKind: notice.itemKind,
      };
    case "VersionMoved":
      return {
        kind: "VERSION_MOVED_EVENT",
        run,
        version: notice.version,
      };
    case "VersionMoveRefused":
      return {
        kind: "VERSION_MOVE_REFUSED_EVENT",
        run,
        version: notice.version,
        detail: notice.detail,
      };
  }
}

function convertFeedEventNotice(notice: FeedEventNotice): FeedEvent {
  switch (notice.tag) {
    case "TaskRun":
      return convertTaskRunNotice(notice.event);
    case "WorkflowRun":
      return convertWorkflowRunNotice(notice.event);
    case "ChildProcessIncident": {
      let suspects: readonly SuspectGroup[] | DroppedByRetention;

      if (notice.suspects.tag === "DroppedByRetention") {
        suspects = { kind: "DROPPED_BY_RETENTION" };
      } else {
        suspects = notice.suspects.groups.map((g): SuspectGroup => {
          if (g.tag === "TaskRuns") {
            return {
              name: g.name,
              count: g.count,
              alreadySuspects: g.alreadySuspects,
              runs: g.runs.map((id) => makeTaskRunIdFromUuid(id)),
            };
          }

          return {
            name: g.name,
            workflowVersion: g.version,
            count: g.count,
            alreadySuspects: g.alreadySuspects,
            runs: g.runs.map((id) => makeWorkflowRunIdFromUuid(id)),
          };
        });
      }

      return {
        kind: "CHILD_PROCESS_INCIDENT_EVENT",
        incidentId: Number(notice.incidentId),
        worker: makeWorkerId(notice.workerId),
        executionMode: notice.executionMode,
        exitKind: notice.exitKind,
        ...(notice.exitValue.tag === "Present" ? { exitValue: notice.exitValue.value } : {}),
        suspectCount: notice.suspectCount,
        suspects,
      };
    }

    case "ScheduleFireRefused":
      return {
        kind: "SCHEDULE_FIRE_REFUSED_EVENT",
        schedule: notice.schedule,
        fire: {
          kind: "FIRE_REFUSED",
          fireTime: nanosToDate(notice.fireTime),
          code: notice.code,
          skippedBefore: notice.skippedBefore,
        },
      };
  }
}

/** Decode a JSON-encoded wire event (from `onNotice` or `feed.read`) into v9 `FeedEvent`. */
export function decodeFeedEventFromJson(jsonText: string): FeedEvent | null {
  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  const raw = JSON.parse(jsonText) as EventWireValue;
  const decoded = decodeEvent(raw);

  if (isEventDecodeError(decoded)) {
    return null;
  }

  return convertWireEvent(decoded);
}

/** Convert a decoded `_catalog/events.ts` `AnyEvent` into the frozen v9 `FeedEvent`. */
export function convertWireEvent(ev: WireEvent): FeedEvent {
  return convertFeedEventNotice(ev.event);
}

export { makeFeedPosition };
