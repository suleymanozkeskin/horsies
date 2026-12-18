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
import type {
  ReadTaskStateAns,
  ReadTaskStateAnsRunOrigin,
  ReadWorkflowStateAns,
  ReadWorkflowStateAnsRunOrigin,
} from "../_catalog/wire_ops.ts";
import {
  makeEncodedError,
  makeEncodedValue,
  makeFeedPosition,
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
import { parseJsonText } from "./json_text.ts";
import { notCompleted, completed } from "./schema.ts";
import type { SchemaFailure } from "./schema.ts";
import type { OutcomeLedger } from "../api/outcomes.ts";
import { durationToMicros } from "./units.ts";
import { HorsiesDefect } from "./results.ts";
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
  Completed,
  Duration,
  FeedEvent,
  NotCompleted,
  ReasonSubject,
  RunEndReason,
  LimitPlace,
  Origin,
  RunEndKind,
  Schema,
  StepKind,
  StoppedAtStopRequest,
  SuspectGroup,
  PauseReason,
  Quarantine,
  TaskRunId,
  TaskRunQueue,
  TaskRunState,
  TaskRunStateCode,
  TaskRunStatus,
  WorkflowRunStateCode,
  WorkflowRunStatus,
  ValueCodec,
  ValueErased,
  WorkflowFailureCause,
  WorkflowRunEvent,
  WorkflowRunId,
  WorkflowRunState,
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

function originField(obj: Readonly<Record<string, unknown>>, field: string, kind: string): unknown {
  if (!(field in obj) || obj[field] === null || obj[field] === undefined) {
    throw new HorsiesDefect("wire.origin", `core fact missing: the origin ${kind} names no ${field}`);
  }

  return obj[field];
}

function originText(obj: Readonly<Record<string, unknown>>, field: string, kind: string): string {
  const value = originField(obj, field, kind);

  if (typeof value !== "string") {
    throw new HorsiesDefect("wire.origin", `core fact broken: the field ${field} of the origin ${kind} is not text`);
  }

  return value;
}

function originStep(obj: Readonly<Record<string, unknown>>, kind: string): number | undefined {
  if (!("step" in obj)) {
    throw new HorsiesDefect("wire.origin", `core fact missing: the origin ${kind} names no step field (a number or null)`);
  }

  const step = obj["step"];

  if (step === null) {
    return undefined;
  }

  if (typeof step !== "number") {
    throw new HorsiesDefect("wire.origin", `core fact broken: the step of the origin ${kind} is not a number or null`);
  }

  return step;
}

/** Parse origin JSON returned by the native bridge (`CoreAttempt`, `CoreDurableContext`, `GraphBuilder`). An unknown kind or a missing field is a defect. */
export function parseOriginJson(jsonText: string): Origin {
  // SAFETY: runtime check or wire JSON boundary guarantees an object/JSON value here.
  const obj = JSON.parse(jsonText) as Record<string, unknown>;
  const kind = originText(obj, "kind", "of a run");

  switch (kind) {
    case "SENT_BY_CALLER":
      return { kind: "SENT_BY_CALLER" };
    case "SCHEDULED_FIRE": {
      const fireTimeUs = originField(obj, "fire_time_us", kind);

      if (typeof fireTimeUs !== "number") {
        throw new HorsiesDefect("wire.origin", `core fact broken: the field fire_time_us of the origin ${kind} is not a number`);
      }

      return { kind: "SCHEDULED_FIRE", schedule: originText(obj, "schedule", kind), fireTime: microsToDate(fireTimeUs) };
    }

    case "SENT_BY_RUN": {
      const runId = originText(obj, "run_id", kind);
      const runKind = originText(obj, "run_kind", kind);
      const step = originStep(obj, kind);
      const run = runKind === "TASK" ? makeTaskRunIdFromWire(runId) : makeWorkflowRunIdFromWire(runId);

      return step === undefined ? { kind: "SENT_BY_RUN", run } : { kind: "SENT_BY_RUN", run, step };
    }

    case "RERUN_OF": {
      const sourceId = originText(obj, "source_id", kind);
      const sourceKind = originText(obj, "source_kind", kind);
      const source = sourceKind === "WORKFLOW" ? makeWorkflowRunIdFromWire(sourceId) : makeTaskRunIdFromWire(sourceId);

      return { kind: "RERUN_OF", source };
    }

    case "END_HOOK_OF": {
      const run = makeWorkflowRunIdFromWire(originText(obj, "run_id", kind));
      const step = originStep(obj, kind);

      return step === undefined ? { kind: "END_HOOK_OF", run } : { kind: "END_HOOK_OF", run, step };
    }

    default:
      throw new HorsiesDefect("wire.origin", `core fact broken: the origin kind ${kind} is none of the five origins`);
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
      window: once._window !== undefined ? durationToMicros(once._window, "key.window") : 0,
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

  return { tag: "AFTER", after: durationToMicros(due, "delay") };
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
    return { tag: "AFTER_DUE", afterDue: durationToMicros(deadline._duration, "deadline"), scope: deadline._scope };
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

  return { tag: "AFTER_DUE", afterDue: durationToMicros(deadline, "deadline") };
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
):
  | { readonly ok: true; readonly value: T }
  | { readonly ok: false; readonly erased: true }
  | { readonly ok: false; readonly unreadable: SchemaFailure } {
  const unwrapped = unwrapStoredValueBytes(bytes, codec, role, root);

  if (!unwrapped.ok) {
    return unwrapped;
  }

  if (schema === undefined) {
    return { ok: true, value: /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ makeEncodedValue(unwrapped.bytes) as unknown as T };
  }

  const decoded = decodeSchemaBytes(schema, unwrapped.bytes);

  return decoded.ok ? decoded : { ok: false, unreadable: decoded.error };
}

/** How a run ended: its value, a declared error, or an end with no output. */
export type RunEnd<O, E> = Completed<O> | E | NotCompleted<RunEndReason>;

function endSubject(): ReasonSubject {
  return { call: "WAIT" };
}

/** Decode a wire RunEnd object (from wait/read/step answers) into `RunEnd<O, E>`. `ledger`: the ledger of the body
 * that made the call, so that a run end with no output is tracked. */
export function decodeRunEndFromWire<O, E>(
  raw: Record<string, unknown>,
  outputSchema: Schema<O> | undefined,
  declaredErrors: readonly AnyErrorDefinition[],
  codec: ValueCodec | undefined,
  root: CodecRoot,
  isUntyped = false,
  ledger?: OutcomeLedger,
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
        return completed(decoded.value);
      }

      if ("unreadable" in decoded) {
        throw new HorsiesDefect("wire_convert.runEnd", `the stored output does not decode: ${decoded.unreadable.message}`);
      }
    }

    // SAFETY: a run with no output slot completed with `null`.
    return completed(null as O);
  }

  if (tag === "CANCELLED" || tag === "cancelled") {
    // SAFETY: runtime check and wire contract guarantee this narrowed type.
    const cause = String(raw["cause"] ?? "CANCELLED_BY_OPERATOR") as CancelCause;

    return notCompleted({ kind: "CANCELLED", code: cause, retry: "NEVER", subject: endSubject(), detail: "the run was cancelled", endedAt }, ledger);
  }

  if (tag === "DEADLINE_PASSED" || tag === "deadline_passed") {
    // SAFETY: runtime check and wire contract guarantee this narrowed type.
    const cause = String(raw["cause"] ?? "DEADLINE_PASSED_BEFORE_ATTEMPT") as DeadlineCause;

    return notCompleted({ kind: "DEADLINE_PASSED", code: cause, retry: "NEVER", subject: endSubject(), detail: "the deadline of the run passed", endedAt }, ledger);
  }

  if (tag === "END_JOIN_NOT_MET" || tag === "end_join_not_met") {
    const unmetNodes = Array.isArray(raw["notCompleted"])
      ? (/* SAFETY: runtime check and wire contract guarantee this narrowed type. */ raw["notCompleted"] as string[])
      : Array.isArray(raw["failedMembers"])
        ? (/* SAFETY: runtime check and wire contract guarantee this narrowed type. */ raw["failedMembers"] as string[])
        : [];

    const total = typeof raw["total"] === "number" ? raw["total"] : unmetNodes.length;

    return notCompleted(
      {
        kind: "END_JOIN_NOT_MET",
        code: "END_JOIN_NOT_MET",
        retry: "NEVER",
        subject: endSubject(),
        detail: "every node ended and the completion join did not hold",
        notCompleted: unmetNodes,
        total,
        endedAt,
      },
      ledger,
    );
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
        return { ...makeEncodedError(code, message, unwrapped.bytes) } as unknown as RunEnd<
          O,
          E
        >;
      }

      const parsed = parseJsonText(UTF8_DECODER.decode(unwrapped.bytes));

      parsedData = parsed.ok ? parsed.value : undefined;
    }
  } else if (isUntyped && declaredErrors.length === 0) {
    const isBuiltIn = isKnownBuiltInOrWfFailureCode(code);

    if (!isBuiltIn) {
      // SAFETY: declared/system error union matches the validated error payload.
      return { ...makeEncodedError(code, message) } as unknown as RunEnd<O, E>;
    }
  }

  const revived = reviveDeclaredOrSystemError(code, message, parsedData, declaredErrors, endedAt, ledger);

  if (!revived.ok) {
    throw new HorsiesDefect("wire_convert.runEnd", `the stored error data does not decode: ${revived.error.message}`);
  }

  // SAFETY: declared/system error union matches the validated error payload.
  return revived.value as RunEnd<O, E>;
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
  "UNHANDLED_FAILED_OUTCOME",
  "FAILED_OUTCOME_RETURNED",
  "UNHANDLED_MAYBE_OUTCOME",
]);

function isKnownBuiltInOrWfFailureCode(code: string): boolean {
  return KNOWN_WF_FAILURE_CODES.has(code);
}

// ---- Run state wire answers ----

function erasedIdempotencyKey(): ValueErased {
  return {
    kind: "VALUE_ERASED",
    code: "VALUE_ERASED",
    retry: "NEVER",
    subject: { call: "STATE" },
    detail: "idempotency key erased by value codec",
  };
}

export function convertOpsOrigin(origin: ReadTaskStateAnsRunOrigin | ReadWorkflowStateAnsRunOrigin): Origin {
  switch (origin.kind) {
    case "sent_by_caller":
      return { kind: "SENT_BY_CALLER" };
    case "scheduled_fire":
      return {
        kind: "SCHEDULED_FIRE",
        schedule: origin.schedule,
        fireTime: microsToDate(origin.fireTime),
      };
    case "sent_by_run": {
      const run =
        origin.run.kind === "task"
          ? makeTaskRunIdFromUuid(origin.run.id)
          : makeWorkflowRunIdFromUuid(origin.run.id);

      return origin.step !== null
        ? { kind: "SENT_BY_RUN", run, step: origin.step }
        : { kind: "SENT_BY_RUN", run };
    }

    case "rerun_of": {
      const source =
        origin.source.kind === "task"
          ? makeTaskRunIdFromUuid(origin.source.id)
          : makeWorkflowRunIdFromUuid(origin.source.id);

      return { kind: "RERUN_OF", source };
    }

    case "end_hook_of": {
      const run = makeWorkflowRunIdFromUuid(origin.run);

      return origin.step !== null
        ? { kind: "END_HOOK_OF", run, step: origin.step }
        : { kind: "END_HOOK_OF", run };
    }
  }
}

/** The state of a task run as a status: open with its state code, or ended with its end. */
export function taskRunStatus(code: TaskRunStateCode, end: RunEndKind | undefined, subject: string): TaskRunStatus {
  if (code !== "ENDED") {
    return { kind: "OPEN", code, text: `OPEN ${code}` };
  }

  if (end === undefined) {
    throw new HorsiesDefect(subject, "the core read an ended task run and named no end");
  }

  return { kind: "ENDED", end, text: `ENDED ${end}` };
}

/** Where a task run waits. A run that is not queued is an inline step run: the core's answer does not tell it from a
 * database step run (the core does not name which yet). */
export function taskRunQueue(queue: { readonly kind: "named"; readonly name: string } | { readonly kind: "not_queued" }): TaskRunQueue {
  return queue.kind === "named" ? { kind: "ON_QUEUE", name: queue.name } : { kind: "INLINE_STEP_RUN" };
}

/** The state of a workflow run as a status. `pauseReason` and `quarantine` are the facts that the states
 * `PAUSED`, `QUARANTINED` and `QUARANTINED_WHILE_PAUSED` carry; a missing fact is a defect of the core answer. */
export function workflowRunStatus(
  code: WorkflowRunStateCode,
  facts: {
    readonly end: RunEndKind | undefined;
    readonly pauseReason: PauseReason | undefined;
    readonly quarantine: Quarantine | undefined;
  },
  subject: string,
): WorkflowRunStatus {
  const missing = (what: string): HorsiesDefect =>
    new HorsiesDefect(subject, `the core read a workflow run in ${code} and named no ${what}`);

  switch (code) {
    case "ACTIVE":
    case "ENDING":
      return { kind: "OPEN", code, text: `OPEN ${code}` };
    case "PAUSED":
      if (facts.pauseReason === undefined) {
        throw missing("pause reason");
      }

      return { kind: "PAUSED", pauseReason: facts.pauseReason, text: `PAUSED ${facts.pauseReason}` };
    case "QUARANTINED":
    case "QUARANTINED_WHILE_ENDING":
      if (facts.quarantine === undefined) {
        throw missing("quarantine");
      }

      return { kind: "QUARANTINED", code, quarantine: facts.quarantine, text: `${code} ${facts.quarantine.reason}` };
    case "QUARANTINED_WHILE_PAUSED":
      if (facts.quarantine === undefined || facts.pauseReason === undefined) {
        throw missing("quarantine and pause reason");
      }

      return {
        kind: "QUARANTINED_WHILE_PAUSED",
        quarantine: facts.quarantine,
        pauseReason: facts.pauseReason,
        text: `QUARANTINED_WHILE_PAUSED ${facts.quarantine.reason} ${facts.pauseReason}`,
      };
    case "ENDED":
      if (facts.end === undefined) {
        throw missing("end");
      }

      return { kind: "ENDED", end: facts.end, text: `ENDED ${facts.end}` };
  }
}

/** Decode a task run state wire answer (plain read or durable read) into the public state. */
export function decodeTaskRunState(ans: ReadTaskStateAns): TaskRunState {
  const run = ans.run;
  const state = ans.state.kind === "live" ? ans.state.facts.stateCode : "ENDED";
  const end = ans.state.kind === "ended" ? ans.state.end.outcome : undefined;

  const idempotencyKey =
    run.idempotencyKey === null
      ? undefined
      : run.idempotencyKey.kind === "decoded"
        ? run.idempotencyKey.text
        : erasedIdempotencyKey();

  return {
    state: taskRunStatus(state, end, "state"),
    taskName: run.taskName,
    queue: taskRunQueue(run.queue),
    origin: convertOpsOrigin(run.origin),
    sentAt: microsToDate(run.sentAt),
    dueAt: microsToDate(run.dueAt),
    ...(run.deadline !== null ? { deadline: microsToDate(run.deadline) } : {}),
    ...(idempotencyKey !== undefined ? { idempotencyKey } : {}),
    operationKey: run.operationKey,
    priority: run.priority,
    limitPlace: ans.limitPlace,
    ...(run.traceId !== null ? { traceId: run.traceId } : {}),
  };
}

/** Decode a workflow run state wire answer (plain read or durable read) into the public state. */
export function decodeWorkflowRunState(ans: ReadWorkflowStateAns): WorkflowRunState {
  const run = ans.run;

  const idempotencyKey =
    run.idempotencyKey === null
      ? undefined
      : run.idempotencyKey.kind === "decoded"
        ? run.idempotencyKey.text
        : erasedIdempotencyKey();

  const quarantine =
    run.quarantine !== null
      ? {
          id: makeQuarantineIdFromParts(run.quarantine.id, run.workflowRunId),
          reason: run.quarantine.reason,
          detail: run.quarantine.detail,
          since: microsToDate(run.quarantine.since),
        }
      : undefined;

  return {
    state: workflowRunStatus(
      run.stateCode,
      { end: run.endKind ?? undefined, pauseReason: run.pauseReason ?? undefined, quarantine },
      "state",
    ),
    allowedCommands: new Set(run.allowedCommands),
    workflowName: run.workflowName,
    workflowVersion: run.version,
    form: run.form,
    origin: convertOpsOrigin(run.origin),
    startedAt: microsToDate(run.startedAt),
    dueAt: microsToDate(run.dueAt),
    ...(run.deadline !== null ? { deadline: microsToDate(run.deadline) } : {}),
    limitPlace: run.limitPlace,
    ...(idempotencyKey !== undefined ? { idempotencyKey } : {}),
    ...(run.endRequestedAt !== null ? { endRequestedAt: microsToDate(run.endRequestedAt) } : {}),
    ...(run.endWindowEndsAt !== null ? { endWindowEndsAt: microsToDate(run.endWindowEndsAt) } : {}),
    ...(run.pendingVersion !== null ? { pendingVersionMove: run.pendingVersion } : {}),
    ...(run.traceId !== null ? { traceId: run.traceId } : {}),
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
        cause: notice.cause,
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

/** The form of a workflow on a request: the core records it with the runs of a held call. */
export function workflowFormOnWire(definition: { readonly kind: "DURABLE_FUNCTION" | "GRAPH" }):
  | { readonly kind: "graph" }
  | { readonly kind: "durable_function" } {
  return definition.kind === "GRAPH" ? { kind: "graph" } : { kind: "durable_function" };
}
