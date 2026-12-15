// Task attempt runtime (`Attempt`, `OutputWriter`, `NoWaitApp`) wired through
// `NativeCoreAttempt.runWire` and `_catalog/wire_ops.ts`.

import { decodeRefusalRecord } from "../_catalog/wire_common.ts";
import type { WireCall, WireJson, WireJsonObject } from "../_catalog/wire_common.ts";
import {
  decodeCancelTaskRunAnswer,
  decodeCancelWorkflowRunAnswer,
  decodeFailWorkflowRunAnswer,
  decodeMoveWorkflowToVersionAnswer,
  decodePauseWorkflowRunAnswer,
  decodePublishFromAttemptAnswer,
  decodeReadPublishedFromAttemptAnswer,
  decodeReadTaskPublishedAnswer,
  decodeReadTaskStateAnswer,
  decodeReadWorkflowPublishedAnswer,
  decodeReadWorkflowStateAnswer,
  decodeRepeatAnswer,
  decodeRequestWorkflowEndAnswer,
  decodeResumeWorkflowRunAnswer,
  decodeSendTaskAnswer,
  decodeSignalOrStartWorkflowAnswer,
  decodeSignalWorkflowAnswer,
  decodeStartWorkflowAnswer,
  decodeUnblockWorkflowRunAnswer,
  decodeWriteOutputAnswer,
  encodeCancelTaskRun,
  encodeCancelWorkflowRun,
  encodeFailWorkflowRun,
  encodeMoveWorkflowToVersion,
  encodePauseWorkflowRun,
  encodePublishFromAttempt,
  encodeReadPublishedFromAttempt,
  encodeReadTaskPublished,
  encodeReadTaskState,
  encodeReadWorkflowPublished,
  encodeReadWorkflowState,
  encodeRepeat,
  encodeRequestWorkflowEnd,
  encodeResumeWorkflowRun,
  encodeSendTask,
  encodeSignalOrStartWorkflow,
  encodeSignalWorkflow,
  encodeStartWorkflow,
  encodeUnblockWorkflowRun,
  encodeWriteOutput,
} from "../_catalog/wire_ops.ts";
import type {
  ReadTaskStateAns,
  ReadTaskStateAnsRunOrigin,
  ReadWorkflowStateAns,
  ReadWorkflowStateAnsRunOrigin,
  RepeatAnsRepaired,
  SendTaskReqItemDeadline,
  SendTaskReqItemDue,
  SendTaskReqItemKey,
  SendTaskReqItemRetention,
  SendTaskReqItemRunLimit,
  SignalOrStartWorkflowAns,
  SignalWorkflowAns,
} from "../_catalog/wire_ops.ts";
import { getAddon, unwrapAsync, unwrapSync } from "./bridge.ts";
import type { NativeCoreAttempt, NativeWireReply } from "./bridge.ts";
import type {
  DeadlineInternal,
  DurableFunctionDefinitionInternal,
  GraphDefinitionInternal,
  OnceInternal,
  PublishedValueInternal,
  RetentionInternal,
  RunLimitInternal,
  SignalDefinitionInternal,
  TaskDefinitionInternal,
} from "./definitions.ts";
import {
  makeEncodedValue,
  makeQuarantineIdFromParts,
  makeTaskRunIdFromUuid,
  makeTaskRunIdFromWire,
  makeWorkerId,
  makeWorkflowRunIdFromUuid,
  taskRunIdToUuid,
  UTF8_ENCODER,
  workflowRunIdToUuid,
} from "./ids.ts";
import type { TaskRunRefInternal, WorkflowRunRefInternal } from "./ids.ts";
import { HorsiesDefect, makeInvalidCall, ok, refusalFromRecord } from "./results.ts";
import {
  decodeSchemaBytes,
  encodeSchemaBytes,
  SchemaValidationError,
  unwrapStoredValueBytes,
} from "./schema.ts";
import { brand } from "./types.ts";
import type {
  Attempt,
  AttemptLostClaim,
  CallName,
  CancelRefusedTaskRunning,
  CancelScope,
  CommandApplied,
  CommandNotAllowedInState,
  CommandOnOwnRun,
  CommandResult,
  Deadline,
  DeployError,
  Duration,
  EndRequestRecorded,
  GraphRunRefusesEndRequest,
  InlineStepHasNoOutput,
  InvalidCall,
  InvalidCallCode,
  KeyConflict,
  KeyRunEndedInsideWindow,
  KeyRunEndedKeyKeptForever,
  KeyRunEnding,
  NamedTarget,
  NotPublishedYet,
  NotQuarantined,
  NoWaitApp,
  Ok,
  Once,
  Origin,
  OutcomeUnknowable,
  OutcomeUnknown,
  OutcomeUnknownCallAgain,
  OutputAfterLimit,
  OutputWriter,
  PublishedValue,
  QuarantineId,
  QuarantineNotCurrent,
  Queue,
  ReadRefusal,
  Refusal,
  RefusalSubject,
  Repaired,
  RepeatRefusedFirstCallNotCommitted,
  Retention,
  RunLimitFull,
  RunningSteps,
  RunNotFound,
  RunDroppedByRetention,
  RunNotFoundMayStillCommit,
  RunOfAnotherDefinition,
  Schema,
  SendResult,
  Sent,
  SignalAwaitingReply,
  SignalBufferFull,
  SignalDedupKeyConflict,
  SignalDefinition,
  SignalDelivery,
  SignalRefusedWorkflowRunEnded,
  SignalRefusedWorkflowRunEnding,
  SignalSent,
  SignaledOrStarted,
  Started,
  StartResult,
  StopCause,
  StopRequested,
  TaskDefinition,
  TaskRunId,
  TaskRunIsStepOfWorkflowRun,
  TaskRunRef,
  TaskRunState,
  TransientError,
  ValueCodec,
  ValueErased,
  VersionMoveChangesRunLimit,
  VersionMoveDropsBufferedSignal,
  VersionMoveOfGraphRun,
  VersionMoveRecorded,
  WorkerId,
  WorkflowDefinition,
  WorkflowRunId,
  WorkflowRunRef,
  WorkflowRunState,
} from "./types.ts";
import { durationToMicros } from "./units.ts";
import { dateToMicros, microsToDate, parseOriginJson } from "./wire_convert.ts";

type AnyWorkflowDefInternal =
  | DurableFunctionDefinitionInternal<unknown, unknown, unknown>
  | GraphDefinitionInternal<unknown, unknown>;

type RepeatDecoder<S> = (repaired: RepeatAnsRepaired) => S;

interface OutcomeUnknownWithDecoder<S, R> extends OutcomeUnknown<S, R> {
  readonly _repeatDecoder?: RepeatDecoder<S> | undefined;
}

interface SignalAwaitingReplyMeta<R> extends SignalAwaitingReply<R> {
  readonly _signalSeq: bigint;
  readonly _dedupDigest: string;
  readonly _retentionClassId: number;
  readonly _replySchema?: Schema<R> | undefined;
}

interface SignalSentMeta extends SignalSent {
  readonly _signalSeq: bigint;
  readonly _dedupDigest: string;
  readonly _retentionClassId: number;
}

// ---- Wire encoding helpers for wire_ops ----

function encodeOpsRetention(ret: Retention | RetentionInternal | undefined): SendTaskReqItemRetention {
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

function encodeOpsDue(delay: Date | Duration | undefined): SendTaskReqItemDue {
  if (delay === undefined) {
    return { kind: "now" };
  }

  if (delay instanceof Date) {
    return { kind: "at", at: dateToMicros(delay) };
  }

  return { kind: "after", delay: durationToMicros(delay) };
}

function encodeOpsTaskDeadline(deadline: Deadline | undefined): SendTaskReqItemDeadline | null {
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

function encodeOpsWorkflowDeadline(
  deadline: Duration | Date | undefined,
):
  | { readonly kind: "of_version" }
  | { readonly kind: "at"; readonly at: number }
  | { readonly kind: "after_due"; readonly after: number } {
  if (deadline === undefined) {
    return { kind: "of_version" };
  }

  if (deadline instanceof Date) {
    return { kind: "at", at: dateToMicros(deadline) };
  }

  return { kind: "after_due", after: durationToMicros(deadline) };
}

function encodeOpsOnce(key: Once | undefined): SendTaskReqItemKey | null {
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

function encodeOpsRunLimit(
  limit: RunLimitInternal | undefined,
  input: unknown,
): SendTaskReqItemRunLimit | null {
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

function expectedTaskNameOfRef(run: TaskRunRef<unknown, unknown, unknown>): string | null {
  // SAFETY: public branded handle was constructed by this package with its internal metadata.
  const internal = run as TaskRunRefInternal<unknown, unknown, unknown>;

  if (internal._isUntyped === true) {
    return null;
  }

  if (typeof run.taskName === "string" && run.taskName.length > 0) {
    return run.taskName;
  }

  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  const def = internal._definition as { readonly name?: string } | undefined;

  return def?.name ?? null;
}

function expectedWorkflowNameOfRef(run: WorkflowRunRef<unknown, unknown, unknown>): string | null {
  // SAFETY: public branded handle was constructed by this package with its internal metadata.
  const internal = run as WorkflowRunRefInternal<unknown, unknown, unknown>;

  if (internal._isUntyped === true) {
    return null;
  }

  if (typeof run.workflowName === "string" && run.workflowName.length > 0) {
    return run.workflowName;
  }

  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  const def = internal._definition as { readonly name?: string } | undefined;

  return def?.name ?? null;
}

// ---- Refusal decoding with OutcomeUnknown repeat decoder support ----

function parseWireRunIdObj(raw: WireJson): TaskRunId | WorkflowRunId {
  if (typeof raw === "string") {
    return raw.startsWith("wf_") ? makeWorkflowRunIdFromUuid(raw) : makeTaskRunIdFromWire(raw);
  }

  if (raw !== null && typeof raw === "object" && !Array.isArray(raw)) {
    // SAFETY: runtime check or wire JSON boundary guarantees an object/JSON value here.
    const obj = raw as WireJsonObject;
    const id = typeof obj["id"] === "string" ? obj["id"] : "";
    const kind = typeof obj["kind"] === "string" ? obj["kind"] : "";

    return kind === "workflow" || kind === "WORKFLOW"
      ? makeWorkflowRunIdFromUuid(id)
      : makeTaskRunIdFromUuid(id);
  }

  return makeTaskRunIdFromWire("");
}

function parseSubjectFromRecord(
  call: string,
  rawTarget: WireJsonObject | null,
): RefusalSubject {
  if (rawTarget === null) {
    return { call: /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ call as CallName };
  }

  const kind = rawTarget["kind"];

  if (kind === "task" && typeof rawTarget["id"] === "string") {
    return { call: /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ call as CallName, target: makeTaskRunIdFromUuid(rawTarget["id"]) };
  }

  if (kind === "workflow" && typeof rawTarget["id"] === "string") {
    return { call: /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ call as CallName, target: makeWorkflowRunIdFromUuid(rawTarget["id"]) };
  }

  const nameKind = rawTarget["name_kind"] ?? rawTarget["kind"];
  const name = rawTarget["name"];

  if (typeof nameKind === "string" && typeof name === "string") {
    return { call: /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ call as CallName, target: { kind: /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ nameKind as NamedTarget["kind"], name } };
  }

  return { call: /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ call as CallName };
}

function decodeWireRefusal<S, R>(
  meta: Uint8Array,
  repeatDecoder?: RepeatDecoder<S>,
): Refusal {
  const record = decodeRefusalRecord(meta);

  if (record.code === "OUTCOME_UNKNOWN") {
    const subject = parseSubjectFromRecord(record.call, record.target);
    const lostRaw = record.payload["lost_call"];
    let newRuns: (TaskRunId | WorkflowRunId)[] = [];
    let text = "";

    if (lostRaw !== null && typeof lostRaw === "object" && !Array.isArray(lostRaw)) {
      // SAFETY: runtime check or wire JSON boundary guarantees an object/JSON value here.
      const obj = lostRaw as WireJsonObject;
      const runsRaw = obj["new_runs"];

      if (Array.isArray(runsRaw)) {
        newRuns = runsRaw.map(parseWireRunIdObj);
      }

      if (typeof obj["text"] === "string") {
        text = obj["text"];
      }
    } else if (typeof record.payload["lost_call_text"] === "string") {
      text = record.payload["lost_call_text"];
    }

    const unknownRefusal: OutcomeUnknownWithDecoder<S, R> = {
      ok: false,
      kind: "OUTCOME_UNKNOWN",
      code: "OUTCOME_UNKNOWN",
      retry: "ONLY_AS_REPEAT",
      subject,
      detail: record.detail,
      newRuns: Object.freeze(newRuns),
      toText(): string {
        return text;
      },
      _repeatDecoder: repeatDecoder,
    };

    // SAFETY: runtime discriminant and codec validation match the narrowed result type.
    return Object.freeze(unknownRefusal) as unknown as Refusal;
  }

  return refusalFromRecord(record);
}

// ---- Strongly-typed wire_ops state/origin/signal decoders ----

function convertOpsOrigin(origin: ReadTaskStateAnsRunOrigin | ReadWorkflowStateAnsRunOrigin): Origin {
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

function makeValueErased(call: CallName, detail: string): ValueErased {
  return {
    ok: false,
    kind: "VALUE_ERASED",
    code: "VALUE_ERASED",
    retry: "NEVER",
    subject: { call },
    detail,
  };
}

function decodeTaskRunState(ans: ReadTaskStateAns): TaskRunState {
  const run = ans.run;
  const state = ans.state.kind === "live" ? ans.state.facts.stateCode : "ENDED";
  const end = ans.state.kind === "ended" ? ans.state.end.outcome : undefined;
  const queue = run.queue.kind === "named" ? run.queue.name : undefined;

  const idempotencyKey =
    run.idempotencyKey === null
      ? undefined
      : run.idempotencyKey.kind === "decoded"
        ? run.idempotencyKey.text
        : makeValueErased("STATE", "idempotency key erased by value codec");

  return {
    state,
    taskName: run.taskName,
    ...(queue !== undefined ? { queue } : {}),
    origin: convertOpsOrigin(run.origin),
    sentAt: microsToDate(run.sentAt),
    dueAt: microsToDate(run.dueAt),
    ...(run.deadline !== null ? { deadline: microsToDate(run.deadline) } : {}),
    ...(idempotencyKey !== undefined ? { idempotencyKey } : {}),
    operationKey: run.operationKey,
    priority: run.priority,
    limitPlace: ans.limitPlace,
    ...(run.traceId !== null ? { traceId: run.traceId } : {}),
    ...(end !== undefined ? { end } : {}),
  };
}

function decodeWorkflowRunState(ans: ReadWorkflowStateAns): WorkflowRunState {
  const run = ans.run;

  const idempotencyKey =
    run.idempotencyKey === null
      ? undefined
      : run.idempotencyKey.kind === "decoded"
        ? run.idempotencyKey.text
        : makeValueErased("STATE", "idempotency key erased by value codec");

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
    state: run.stateCode,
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
    ...(run.pauseReason !== null ? { pauseReason: run.pauseReason } : {}),
    ...(quarantine !== undefined ? { quarantine } : {}),
    ...(run.endRequestedAt !== null ? { endRequestedAt: microsToDate(run.endRequestedAt) } : {}),
    ...(run.endWindowEndsAt !== null ? { endWindowEndsAt: microsToDate(run.endWindowEndsAt) } : {}),
    ...(run.pendingVersion !== null ? { pendingVersionMove: run.pendingVersion } : {}),
    ...(run.traceId !== null ? { traceId: run.traceId } : {}),
    ...(run.endKind !== null ? { end: run.endKind } : {}),
  };
}

function buildSignalAnswer<R>(
  runId: WorkflowRunId,
  delivery: SignalDelivery,
  buffered: number | null,
  signalSeq: bigint,
  dedupDigest: string,
  retentionClassId: number,
  replySchema: Schema<R> | undefined,
): SignalSent | SignalAwaitingReply<R> {
  const bufferedPart = delivery === "BUFFERED" && buffered !== null ? { buffered } : {};

  if (replySchema !== undefined) {
    const awaiting: SignalAwaitingReplyMeta<R> = {
      [brand]: "SignalAwaitingReply",
      run: runId,
      delivery,
      ...bufferedPart,
      _signalSeq: signalSeq,
      _dedupDigest: dedupDigest,
      _retentionClassId: retentionClassId,
      _replySchema: replySchema,
    };

    return Object.freeze(awaiting);
  }

  const sent: SignalSentMeta = {
    run: runId,
    delivery,
    ...bufferedPart,
    _signalSeq: signalSeq,
    _dedupDigest: dedupDigest,
    _retentionClassId: retentionClassId,
  };

  return Object.freeze(sent);
}

function decodeSignalAns<R>(
  ans: SignalWorkflowAns,
  runId: WorkflowRunId,
  replySchema: Schema<R> | undefined,
): [R] extends [never] ? SignalSent : SignalAwaitingReply<R> {
  let delivery: SignalDelivery;
  let buffered: number | null;

  if (ans.kind === "duplicate") {
    delivery = "DUPLICATE";
    buffered = null;
  } else {
    delivery = ans.delivery.kind === "delivered" ? "DELIVERED" : "BUFFERED";
    buffered = ans.buffered;
  }

  // SAFETY: unanswered/refusal branch returned earlier; remaining value matches the wire answer.
  return buildSignalAnswer(
    runId,
    delivery,
    buffered,
    ans.signalSeq,
    ans.sent.dedupDigest,
    ans.sent.receiver.retentionClassId,
    replySchema,
  ) as [R] extends [never] ? SignalSent : SignalAwaitingReply<R>;
}

function decodeSignalOrStartAns<I, O, E, R>(
  ans: SignalOrStartWorkflowAns,
  workflow: WorkflowDefinition<I, O, E>,
  replySchema: Schema<R> | undefined,
): SignaledOrStarted<WorkflowRunRef<I, O, E>, [R] extends [never] ? SignalSent : SignalAwaitingReply<R>> {
  const wfId = makeWorkflowRunIdFromUuid(ans.run);

  if (ans.kind === "started_with_signal") {
    const delivery: SignalDelivery = ans.delivery.kind === "delivered" ? "DELIVERED" : "BUFFERED";

    const sigObj = buildSignalAnswer(
      wfId,
      delivery,
      ans.buffered,
      ans.signalSeq,
      ans.sent.dedupDigest,
      ans.sent.receiver.retentionClassId,
      replySchema,
    );

    return {
      run: workflow.ref(wfId),
      started: true,
      signal: /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ sigObj as [R] extends [never] ? SignalSent : SignalAwaitingReply<R>,
    };
  }

  const sig = ans.signal;

  const delivery: SignalDelivery =
    sig.kind === "duplicate"
      ? "DUPLICATE"
      : sig.delivery.kind === "delivered"
        ? "DELIVERED"
        : "BUFFERED";

  const buffered: number | null = sig.kind === "duplicate" ? null : sig.buffered;

  const sigObj = buildSignalAnswer(
    wfId,
    delivery,
    buffered,
    sig.signalSeq,
    sig.sent.dedupDigest,
    sig.sent.receiver.retentionClassId,
    replySchema,
  );

  return {
    run: workflow.ref(wfId),
    started: false,
    signal: /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ sigObj as [R] extends [never] ? SignalSent : SignalAwaitingReply<R>,
  };
}

function decodeCommandAppliedFromWire(
  ans: { readonly kind: "applied"; readonly appliedAt: number } | { readonly kind: "already_in_target_state" },
): CommandApplied {
  if (ans.kind === "applied") {
    return { kind: "COMMAND_COMMITTED", appliedAt: microsToDate(ans.appliedAt) };
  }

  return { kind: "COMMAND_ALREADY_IN_TARGET_STATE" };
}

function mapStopCause(raw: string): StopCause {
  switch (raw) {
    case "TIMEOUT":
      return "TIMEOUT_PASSED";
    case "CANCELLED":
      return "TASK_RUN_CANCEL";
    case "WORKER_SHUTDOWN":
      return "WORKER_DRAINING";
    case "TASK_RUN_CANCEL":
    case "TASK_RUN_CANCEL_BY_RUN":
    case "WORKFLOW_RUN_ENDING":
    case "STOPPED_BY_WORKFLOW_CODE":
    case "TIMEOUT_PASSED":
    case "WAKE_UP_TIME_LIMIT":
    case "WORKER_DRAINING":
    case "CLAIM_LOST":
      return raw;
    default:
      return "TASK_RUN_CANCEL";
  }
}

function isMissingRetentionSlot(refusal: Refusal): boolean {
  if (refusal.kind !== "ATTEMPT_LOST_CLAIM") {
    return false;
  }

  const detail = refusal.detail.toLowerCase();

  return detail.includes("does not exist") || detail.includes("not found");
}

// ---- OutputWriter implementation ----

class AttemptOutputWriter implements OutputWriter {
  readonly #native: NativeCoreAttempt;
  readonly #taskRunUuid: string;
  #resolvedRetention: number;
  #nextSeq = 1;

  constructor(nativeAttempt: NativeCoreAttempt, taskRunUuid: string, retentionClassId: number) {
    this.#native = nativeAttempt;
    this.#taskRunUuid = taskRunUuid;
    this.#resolvedRetention = retentionClassId >= 1 ? retentionClassId : 0;
  }

  async write(
    chunk: Uint8Array,
  ): Promise<
    | Ok<null>
    | AttemptLostClaim
    | OutputAfterLimit
    | InlineStepHasNoOutput
    | InvalidCall
    | DeployError
    | TransientError
    | OutcomeUnknownCallAgain
  > {
    const seq = this.#nextSeq;

    const candidates: readonly number[] =
      this.#resolvedRetention >= 1 ? [this.#resolvedRetention] : [1, 2, 3, 4, 5, 6, 7, 8];

    let lastRefusal: Refusal | undefined = undefined;

    for (const retentionClass of candidates) {
      const call = encodeWriteOutput({
        run: { id: this.#taskRunUuid, retentionClass },
        seq,
        chunk,
      });

      const reply = await unwrapAsync("CoreAttempt.runWire", () =>
        this.#native.runWire(call.meta, call.values),
      );

      if (reply.answered) {
        decodeWriteOutputAnswer(reply.meta, reply.values);
        this.#resolvedRetention = retentionClass;
        this.#nextSeq += 1;

        return ok(null);
      }

      const refusal = decodeWireRefusal(reply.meta);
      lastRefusal = refusal;

      if (!isMissingRetentionSlot(refusal)) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return refusal as
          | AttemptLostClaim
          | OutputAfterLimit
          | InlineStepHasNoOutput
          | InvalidCall
          | DeployError
          | TransientError
          | OutcomeUnknownCallAgain;
      }
    }

    // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
    return lastRefusal as
      | AttemptLostClaim
      | OutputAfterLimit
      | InlineStepHasNoOutput
      | InvalidCall
      | DeployError
      | TransientError
      | OutcomeUnknownCallAgain;
  }
}

// ---- NoWaitApp implementation ----

class AttemptNoWaitApp implements NoWaitApp {
  readonly #native: NativeCoreAttempt;
  readonly #valueCodec: ValueCodec | undefined;

  constructor(nativeAttempt: NativeCoreAttempt, valueCodec: ValueCodec | undefined) {
    this.#native = nativeAttempt;
    this.#valueCodec = valueCodec;
  }

  async #runWire(call: WireCall): Promise<NativeWireReply> {
    return unwrapAsync("CoreAttempt.runWire", () => this.#native.runWire(call.meta, call.values));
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
  ): Promise<SendResult<TaskRunRef<I, O, E>>>;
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
  ): Promise<
    | Ok<Sent<TaskRunRef<I, O, E>>>
    | KeyConflict
    | RunLimitFull
    | OutcomeUnknown<Sent<TaskRunRef<I, O, E>>, KeyConflict | RunLimitFull>
    | InvalidCall
    | DeployError
    | TransientError
  >;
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
    | KeyConflict
    | RunLimitFull
    | OutcomeUnknown<Sent<TaskRunRef<I, O, E>>, KeyConflict | RunLimitFull>
    | InvalidCall
    | DeployError
    | TransientError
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

    const call = encodeSendTask({
      task: { name: def.name },
      trace: null,
      item: {
        input: encodedInput,
        priority: options?.priority ?? null,
        queue: options?.queue?.name ?? null,
        retention: encodeOpsRetention(options?.retention ?? def._retention),
        due: encodeOpsDue(options?.delay),
        deadline: encodeOpsTaskDeadline(options?.deadline),
        key: encodeOpsOnce(options?.key),
        runLimit: encodeOpsRunLimit(def._runLimit, input),
        sentAt: null,
        run: null,
      },
    });

    const reply = await this.#runWire(call);

    if (!reply.answered) {
      // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
      return decodeWireRefusal<Sent<TaskRunRef<I, O, E>>, KeyConflict | RunLimitFull>(
        reply.meta,
        (rep) => {
          if (rep.call !== "send_task") {
            throw new HorsiesDefect("attempt.app.repeat", `expected send_task repair, got ${rep.call}`);
          }

          const item = rep.answer.item;

          return {
            run: task.ref(makeTaskRunIdFromUuid(item.run)),
            replayed: item.kind === "replayed",
          };
        },
      ) as
        | KeyConflict
        | RunLimitFull
        | OutcomeUnknown<Sent<TaskRunRef<I, O, E>>, KeyConflict | RunLimitFull>
        | InvalidCall
        | DeployError
        | TransientError;
    }

    const ans = decodeSendTaskAnswer(reply.meta, reply.values);

    return ok({
      run: task.ref(makeTaskRunIdFromUuid(ans.item.run)),
      replayed: ans.item.kind === "replayed",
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
  ): Promise<StartResult<WorkflowRunRef<I, O, E>>>;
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
  ): Promise<
    | Ok<Started<WorkflowRunRef<I, O, E>>>
    | KeyConflict
    | RunLimitFull
    | OutcomeUnknown<Started<WorkflowRunRef<I, O, E>>, KeyConflict | RunLimitFull>
    | InvalidCall
    | DeployError
    | TransientError
  >;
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
    | Ok<Started<WorkflowRunRef<I, O, E>>>
    | KeyConflict
    | RunLimitFull
    | OutcomeUnknown<Started<WorkflowRunRef<I, O, E>>, KeyConflict | RunLimitFull>
    | InvalidCall
    | DeployError
    | TransientError
  > {
    // SAFETY: runtime check and wire contract guarantee this narrowed type.
    const def = workflow as unknown as AnyWorkflowDefInternal;
    let encodedInput: Uint8Array;

    try {
      encodedInput = encodeSchemaBytes(def._signature.input, input);
    } catch (err) {
      if (err instanceof SchemaValidationError) {
        return makeInvalidCall("INPUT_REFUSED", "START", err.message, "input");
      }

      throw err;
    }

    const call = encodeStartWorkflow({
      workflow: { name: def.name, version: def.version },
      trace: null,
      item: {
        input: encodedInput,
        priority: options?.priority ?? null,
        retention: encodeOpsRetention(options?.retention ?? def._retention),
        due: encodeOpsDue(options?.delay),
        deadline: encodeOpsWorkflowDeadline(options?.deadline),
        key: encodeOpsOnce(options?.key),
        runLimit: encodeOpsRunLimit(def._runLimit, input),
        startedAt: null,
        run: null,
      },
    });

    const reply = await this.#runWire(call);

    if (!reply.answered) {
      // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
      return decodeWireRefusal<Started<WorkflowRunRef<I, O, E>>, KeyConflict | RunLimitFull>(
        reply.meta,
        (rep) => {
          if (rep.call !== "start_workflow") {
            throw new HorsiesDefect("attempt.app.repeat", `expected start_workflow repair, got ${rep.call}`);
          }

          const item = rep.answer.answer.item;

          return {
            run: workflow.ref(makeWorkflowRunIdFromUuid(item.run)),
            replayed: item.kind === "replayed",
          };
        },
      ) as
        | KeyConflict
        | RunLimitFull
        | OutcomeUnknown<Started<WorkflowRunRef<I, O, E>>, KeyConflict | RunLimitFull>
        | InvalidCall
        | DeployError
        | TransientError;
    }

    const ans = decodeStartWorkflowAnswer(reply.meta, reply.values);

    return ok({
      run: workflow.ref(makeWorkflowRunIdFromUuid(ans.answer.item.run)),
      replayed: ans.answer.item.kind === "replayed",
    });
  }

  async signal<N extends string, P, R>(
    run: WorkflowRunRef<unknown, unknown, unknown>,
    signal: SignalDefinition<N, P, R>,
    payload: NoInfer<P>,
    options?: { readonly matchKey?: string | undefined; readonly dedupKey?: string | undefined },
  ): Promise<
    | Ok<[R] extends [never] ? SignalSent : SignalAwaitingReply<R>>
    | RunNotFound
    | RunDroppedByRetention
    | RunNotFoundMayStillCommit
    | RunOfAnotherDefinition
    | SignalRefusedWorkflowRunEnding
    | SignalRefusedWorkflowRunEnded
    | SignalBufferFull
    | SignalDedupKeyConflict
    | InvalidCall
    | DeployError
    | TransientError
    | OutcomeUnknown<
        [R] extends [never] ? SignalSent : SignalAwaitingReply<R>,
        | RunNotFound
        | RunDroppedByRetention
        | RunNotFoundMayStillCommit
        | RunOfAnotherDefinition
        | SignalRefusedWorkflowRunEnding
        | SignalRefusedWorkflowRunEnded
        | SignalBufferFull
        | SignalDedupKeyConflict
      >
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

    const call = encodeSignalWorkflow({
      run: workflowRunIdToUuid(run.id),
      workflow: expectedWorkflowNameOfRef(run) ?? "",
      signal: {
        name: sigDef.name,
        payload: payloadBytes,
        matchKey: options?.matchKey ?? null,
        dedupKey: options?.dedupKey ?? null,
      },
      request: null,
    });

    const reply = await this.#runWire(call);

    if (!reply.answered) {
      // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
      return decodeWireRefusal(reply.meta, (rep) => {
        if (rep.call !== "signal_workflow") {
          throw new HorsiesDefect("attempt.app.repeat", `expected signal_workflow repair, got ${rep.call}`);
        }

        return decodeSignalAns(rep.answer, run.id, sigDef._replySchema);
      }) as never;
    }

    const ans = decodeSignalWorkflowAnswer(reply.meta, reply.values);

    return ok(decodeSignalAns(ans, run.id, sigDef._replySchema));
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
    | Ok<SignaledOrStarted<WorkflowRunRef<I, O, E>, [R] extends [never] ? SignalSent : SignalAwaitingReply<R>>>
    | KeyConflict
    | KeyRunEnding
    | KeyRunEndedInsideWindow
    | KeyRunEndedKeyKeptForever
    | RunLimitFull
    | SignalBufferFull
    | SignalDedupKeyConflict
    | InvalidCall
    | DeployError
    | TransientError
    | OutcomeUnknown<
        SignaledOrStarted<WorkflowRunRef<I, O, E>, [R] extends [never] ? SignalSent : SignalAwaitingReply<R>>,
        | KeyConflict
        | KeyRunEnding
        | KeyRunEndedInsideWindow
        | KeyRunEndedKeyKeptForever
        | RunLimitFull
        | SignalBufferFull
        | SignalDedupKeyConflict
      >
  > {
    // SAFETY: runtime check and wire contract guarantee this narrowed type.
    const def = workflow as unknown as AnyWorkflowDefInternal;
    // SAFETY: public branded handle was constructed by this package with its internal metadata.
    const sigDef = signal as SignalDefinitionInternal<N, P, R>;
    let encodedInput: Uint8Array;
    let payloadBytes: Uint8Array;

    try {
      encodedInput = encodeSchemaBytes(def._signature.input, input);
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

    const call = encodeSignalOrStartWorkflow({
      workflow: { name: def.name, version: def.version },
      trace: null,
      item: {
        input: encodedInput,
        priority: options.priority ?? null,
        retention: encodeOpsRetention(options.retention ?? def._retention),
        due: encodeOpsDue(options.delay),
        deadline: encodeOpsWorkflowDeadline(options.deadline),
        key: encodeOpsOnce(options.key),
        runLimit: encodeOpsRunLimit(def._runLimit, input),
        startedAt: null,
        run: null,
      },
      signal: {
        name: sigDef.name,
        payload: payloadBytes,
        matchKey: options.matchKey ?? null,
        dedupKey: options.dedupKey ?? null,
      },
    });

    const reply = await this.#runWire(call);

    if (!reply.answered) {
      // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
      return decodeWireRefusal(reply.meta, (rep) => {
        if (rep.call !== "signal_or_start_workflow") {
          throw new HorsiesDefect(
            "attempt.app.repeat",
            `expected signal_or_start_workflow repair, got ${rep.call}`,
          );
        }

        return decodeSignalOrStartAns(rep.answer, workflow, sigDef._replySchema);
      }) as never;
    }

    const ans = decodeSignalOrStartWorkflowAnswer(reply.meta, reply.values);

    return ok(decodeSignalOrStartAns(ans, workflow, sigDef._replySchema));
  }

  state(run: TaskRunRef<unknown, unknown, unknown>): Promise<Ok<TaskRunState> | ReadRefusal>;
  state(run: WorkflowRunRef<unknown, unknown, unknown>): Promise<Ok<WorkflowRunState> | ReadRefusal>;
  async state(
    run: TaskRunRef<unknown, unknown, unknown> | WorkflowRunRef<unknown, unknown, unknown>,
  ): Promise<Ok<TaskRunState> | Ok<WorkflowRunState> | ReadRefusal> {
    if (isWorkflowRunRef(run)) {
      const call = encodeReadWorkflowState({
        run: workflowRunIdToUuid(run.id),
        expected: expectedWorkflowNameOfRef(run),
      });

      const reply = await this.#runWire(call);

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return decodeWireRefusal(reply.meta) as ReadRefusal;
      }

      return ok(decodeWorkflowRunState(decodeReadWorkflowStateAnswer(reply.meta, reply.values)));
    }

    const call = encodeReadTaskState({
      run: taskRunIdToUuid(run.id),
      expected: expectedTaskNameOfRef(run),
    });

    const reply = await this.#runWire(call);

    if (!reply.answered) {
      // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
      return decodeWireRefusal(reply.meta) as ReadRefusal;
    }

    return ok(decodeTaskRunState(decodeReadTaskStateAnswer(reply.meta, reply.values)));
  }

  async published<V>(
    run: TaskRunRef<unknown, unknown, unknown> | WorkflowRunRef<unknown, unknown, unknown>,
    published: PublishedValue<V>,
  ): Promise<Ok<V> | NotPublishedYet | ValueErased | ReadRefusal> {
    // SAFETY: public branded handle was constructed by this package with its internal metadata.
    const pub = published as PublishedValueInternal<V>;

    if (isWorkflowRunRef(run)) {
      const call = encodeReadWorkflowPublished({
        run: workflowRunIdToUuid(run.id),
        expected: expectedWorkflowNameOfRef(run),
        value: pub.name,
      });

      const reply = await this.#runWire(call);

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return decodeWireRefusal(reply.meta) as ValueErased | ReadRefusal;
      }

      const ans = decodeReadWorkflowPublishedAnswer(reply.meta, reply.values);

      if (ans.kind === "not_published_yet") {
        return { ok: false, kind: "NOT_PUBLISHED_YET" };
      }

      const unwrapped = unwrapStoredValueBytes(ans.value, this.#valueCodec, "PUBLISHED_VALUE", run.id);

      if (!unwrapped.ok) {
        return makeValueErased("PUBLISHED", "published value erased by value codec");
      }

      return ok(decodeSchemaBytes(pub._schema, unwrapped.bytes));
    }

    const call = encodeReadTaskPublished({
      run: taskRunIdToUuid(run.id),
      expected: expectedTaskNameOfRef(run),
      value: pub.name,
    });

    const reply = await this.#runWire(call);

    if (!reply.answered) {
      // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
      return decodeWireRefusal(reply.meta) as ValueErased | ReadRefusal;
    }

    const ans = decodeReadTaskPublishedAnswer(reply.meta, reply.values);

    if (ans.kind === "not_published_yet") {
      return { ok: false, kind: "NOT_PUBLISHED_YET" };
    }

    const unwrapped = unwrapStoredValueBytes(ans.value, this.#valueCodec, "PUBLISHED_VALUE", run.id);

    if (!unwrapped.ok) {
      return makeValueErased("PUBLISHED", "published value erased by value codec");
    }

    return ok(decodeSchemaBytes(pub._schema, unwrapped.bytes));
  }

  async repeat<S, R>(
    lost: OutcomeUnknown<S, R>,
  ): Promise<
    | Ok<Repaired<S>>
    | R
    | RepeatRefusedFirstCallNotCommitted
    | OutcomeUnknowable
    | OutcomeUnknown<S, R>
    | DeployError
    | TransientError
  > {
    // SAFETY: runtime discriminant and codec validation match the narrowed result type.
    const internal = lost as OutcomeUnknownWithDecoder<S, R>;
    const lostBytes = UTF8_ENCODER.encode(lost.toText());
    const call = encodeRepeat({ lost: lostBytes });
    const reply = await this.#runWire(call);

    if (!reply.answered) {
      // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
      return decodeWireRefusal<S, R>(reply.meta, internal._repeatDecoder) as
        | R
        | RepeatRefusedFirstCallNotCommitted
        | OutcomeUnknowable
        | OutcomeUnknown<S, R>
        | DeployError
        | TransientError;
    }

    const ans = decodeRepeatAnswer(reply.meta, reply.values);

    if (internal._repeatDecoder !== undefined) {
      return ok({
        answer: internal._repeatDecoder(ans.repaired),
        firstCallCommitted: ans.firstCallCommitted,
      });
    }

    const encoded = makeEncodedValue(UTF8_ENCODER.encode(JSON.stringify(ans.repaired)));

    return ok({
      answer: /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ encoded as unknown as S,
      firstCallCommitted: ans.firstCallCommitted,
    });
  }

  // ---- RunCommands<"NO_WAIT"> ----

  cancel(
    run: TaskRunRef<unknown, unknown, unknown>,
    options: { readonly reason: string; readonly scope: CancelScope },
  ): Promise<CommandResult<CommandApplied, CancelRefusedTaskRunning | TaskRunIsStepOfWorkflowRun | CommandOnOwnRun>>;
  cancel(
    run: WorkflowRunRef<unknown, unknown, unknown>,
    options: { readonly reason: string; readonly runningSteps: RunningSteps },
  ): Promise<CommandResult<CommandApplied, CommandNotAllowedInState | CommandOnOwnRun>>;
  async cancel(
    run: TaskRunRef<unknown, unknown, unknown> | WorkflowRunRef<unknown, unknown, unknown>,
    options: {
      readonly reason: string;
      readonly scope?: CancelScope | undefined;
      readonly runningSteps?: RunningSteps | undefined;
    },
  ): Promise<
    CommandResult<
      CommandApplied,
      CancelRefusedTaskRunning | TaskRunIsStepOfWorkflowRun | CommandNotAllowedInState | CommandOnOwnRun
    >
  > {
    if (isWorkflowRunRef(run)) {
      const call = encodeCancelWorkflowRun({
        run: workflowRunIdToUuid(run.id),
        expected: expectedWorkflowNameOfRef(run),
        runningSteps: options.runningSteps ?? "STOP_RUNNING_STEPS",
        reason: options.reason,
      });

      const reply = await this.#runWire(call);

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return decodeWireRefusal(reply.meta, (rep) => {
          if (rep.call !== "cancel_workflow_run") {
            throw new HorsiesDefect("attempt.app.repeat", `expected cancel_workflow_run repair, got ${rep.call}`);
          }

          return decodeCommandAppliedFromWire(rep.answer);
        }) as never;
      }

      return ok(decodeCommandAppliedFromWire(decodeCancelWorkflowRunAnswer(reply.meta, reply.values)));
    }

    const call = encodeCancelTaskRun({
      run: taskRunIdToUuid(run.id),
      expected: expectedTaskNameOfRef(run),
      scope: options.scope ?? "STOP_IF_RUNNING",
      reason: options.reason,
    });

    const reply = await this.#runWire(call);

    if (!reply.answered) {
      // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
      return decodeWireRefusal(reply.meta, (rep) => {
        if (rep.call !== "cancel_task_run") {
          throw new HorsiesDefect("attempt.app.repeat", `expected cancel_task_run repair, got ${rep.call}`);
        }

        return decodeCommandAppliedFromWire(rep.answer);
      }) as never;
    }

    return ok(decodeCommandAppliedFromWire(decodeCancelTaskRunAnswer(reply.meta, reply.values)));
  }

  async pause(
    run: WorkflowRunRef<unknown, unknown, unknown>,
    options: { readonly reason: string },
  ): Promise<CommandResult<CommandApplied, CommandNotAllowedInState | CommandOnOwnRun>> {
    const call = encodePauseWorkflowRun({
      run: workflowRunIdToUuid(run.id),
      expected: expectedWorkflowNameOfRef(run),
      reason: options.reason,
    });

    const reply = await this.#runWire(call);

    if (!reply.answered) {
      // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
      return decodeWireRefusal(reply.meta, (rep) => {
        if (rep.call !== "pause_workflow_run") {
          throw new HorsiesDefect("attempt.app.repeat", `expected pause_workflow_run repair, got ${rep.call}`);
        }

        return decodeCommandAppliedFromWire(rep.answer);
      }) as never;
    }

    return ok(decodeCommandAppliedFromWire(decodePauseWorkflowRunAnswer(reply.meta, reply.values)));
  }

  async resume(
    run: WorkflowRunRef<unknown, unknown, unknown>,
    options: { readonly reason: string },
  ): Promise<CommandResult<CommandApplied, CommandNotAllowedInState | CommandOnOwnRun>> {
    const call = encodeResumeWorkflowRun({
      run: workflowRunIdToUuid(run.id),
      expected: expectedWorkflowNameOfRef(run),
      reason: options.reason,
    });

    const reply = await this.#runWire(call);

    if (!reply.answered) {
      // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
      return decodeWireRefusal(reply.meta, (rep) => {
        if (rep.call !== "resume_workflow_run") {
          throw new HorsiesDefect("attempt.app.repeat", `expected resume_workflow_run repair, got ${rep.call}`);
        }

        return decodeCommandAppliedFromWire(rep.answer);
      }) as never;
    }

    return ok(decodeCommandAppliedFromWire(decodeResumeWorkflowRunAnswer(reply.meta, reply.values)));
  }

  async unblock(
    run: WorkflowRunRef<unknown, unknown, unknown>,
    options: { readonly reason: string; readonly quarantine: QuarantineId },
  ): Promise<
    CommandResult<
      CommandApplied,
      CommandNotAllowedInState | NotQuarantined | QuarantineNotCurrent | CommandOnOwnRun
    >
  > {
    const parsed = unwrapSync("parseQuarantineId", () =>
      getAddon().parseQuarantineId(options.quarantine.toText()),
    );

    if (!parsed.ok || parsed.eventSeq === null || parsed.eventSeq === undefined) {
      return makeInvalidCall(
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        (parsed.code ?? "TEXT_FORM_MALFORMED") as InvalidCallCode,
        "UNBLOCK_WORKFLOW_RUN",
        parsed.detail ?? "invalid quarantine id",
        "quarantine",
      );
    }

    const call = encodeUnblockWorkflowRun({
      run: workflowRunIdToUuid(run.id),
      expected: expectedWorkflowNameOfRef(run),
      quarantine: parsed.eventSeq,
      reason: options.reason,
    });

    const reply = await this.#runWire(call);

    if (!reply.answered) {
      // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
      return decodeWireRefusal(reply.meta, (rep) => {
        if (rep.call !== "unblock_workflow_run") {
          throw new HorsiesDefect("attempt.app.repeat", `expected unblock_workflow_run repair, got ${rep.call}`);
        }

        return decodeCommandAppliedFromWire(rep.answer);
      }) as never;
    }

    return ok(decodeCommandAppliedFromWire(decodeUnblockWorkflowRunAnswer(reply.meta, reply.values)));
  }

  async fail(
    run: WorkflowRunRef<unknown, unknown, unknown>,
    options: { readonly reason: string; readonly runningSteps: RunningSteps },
  ): Promise<CommandResult<CommandApplied, CommandNotAllowedInState | CommandOnOwnRun>> {
    const call = encodeFailWorkflowRun({
      run: workflowRunIdToUuid(run.id),
      expected: expectedWorkflowNameOfRef(run),
      runningSteps: options.runningSteps,
      reason: options.reason,
    });

    const reply = await this.#runWire(call);

    if (!reply.answered) {
      // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
      return decodeWireRefusal(reply.meta, (rep) => {
        if (rep.call !== "fail_workflow_run") {
          throw new HorsiesDefect("attempt.app.repeat", `expected fail_workflow_run repair, got ${rep.call}`);
        }

        return decodeCommandAppliedFromWire(rep.answer);
      }) as never;
    }

    return ok(decodeCommandAppliedFromWire(decodeFailWorkflowRunAnswer(reply.meta, reply.values)));
  }

  async requestEnd(
    run: WorkflowRunRef<unknown, unknown, unknown>,
    options: { readonly reason: string; readonly window: Duration },
  ): Promise<
    CommandResult<EndRequestRecorded, CommandNotAllowedInState | GraphRunRefusesEndRequest | CommandOnOwnRun>
  > {
    const call = encodeRequestWorkflowEnd({
      run: workflowRunIdToUuid(run.id),
      expected: expectedWorkflowNameOfRef(run),
      window: durationToMicros(options.window),
      reason: options.reason,
    });

    const reply = await this.#runWire(call);

    if (!reply.answered) {
      // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
      return decodeWireRefusal(reply.meta, (rep) => {
        if (rep.call !== "request_workflow_end") {
          throw new HorsiesDefect("attempt.app.repeat", `expected request_workflow_end repair, got ${rep.call}`);
        }

        return {
          windowEndsAt: microsToDate(rep.answer.windowEndsAt),
          earlierRequestKept: rep.answer.earlierRequestKept,
        };
      }) as never;
    }

    const ans = decodeRequestWorkflowEndAnswer(reply.meta, reply.values);

    return ok({
      windowEndsAt: microsToDate(ans.windowEndsAt),
      earlierRequestKept: ans.earlierRequestKept,
    });
  }

  async moveToVersion(
    run: WorkflowRunRef<unknown, unknown, unknown>,
    options: { readonly reason: string; readonly version: number },
  ): Promise<
    CommandResult<
      VersionMoveRecorded,
      | CommandNotAllowedInState
      | VersionMoveOfGraphRun
      | VersionMoveChangesRunLimit
      | VersionMoveDropsBufferedSignal
      | CommandOnOwnRun
    >
  > {
    const call = encodeMoveWorkflowToVersion({
      run: workflowRunIdToUuid(run.id),
      expected: expectedWorkflowNameOfRef(run),
      version: options.version,
      reason: options.reason,
    });

    const reply = await this.#runWire(call);

    if (!reply.answered) {
      // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
      return decodeWireRefusal(reply.meta, (rep) => {
        if (rep.call !== "move_workflow_to_version") {
          throw new HorsiesDefect(
            "attempt.app.repeat",
            `expected move_workflow_to_version repair, got ${rep.call}`,
          );
        }

        return { version: rep.answer.version };
      }) as never;
    }

    const ans = decodeMoveWorkflowToVersionAnswer(reply.meta, reply.values);

    return ok({ version: ans.version });
  }
}

// ---- Attempt implementation ----

class TaskAttemptRuntime implements Attempt {
  readonly output: OutputWriter;
  readonly operationKey: string;
  readonly fencingToken: number;
  readonly app: NoWaitApp;
  readonly run: TaskRunId;
  readonly number: number;
  readonly worker: WorkerId;
  readonly origin: Origin;
  readonly rootOrigin: Origin;

  readonly #native: NativeCoreAttempt;
  readonly #taskRunUuid: string;
  readonly #valueCodec: ValueCodec | undefined;
  #resolvedRetention: number;

  constructor(nativeAttempt: NativeCoreAttempt, valueCodec: ValueCodec | undefined) {
    this.#native = nativeAttempt;
    this.#valueCodec = valueCodec;
    const meta = unwrapSync("CoreAttempt.metadata", () => nativeAttempt.metadata());
    this.run = makeTaskRunIdFromWire(meta.taskRunId);
    this.#taskRunUuid = taskRunIdToUuid(this.run);
    this.operationKey = meta.operationKey;
    this.fencingToken =
      meta.fencingToken !== null && meta.fencingToken !== undefined ? Number(meta.fencingToken) : 0;
    this.number = meta.attempt;
    this.worker = makeWorkerId(meta.workerId ?? 0);
    this.origin = parseOriginJson(meta.originJson);
    this.rootOrigin = parseOriginJson(meta.rootOriginJson);
    this.#resolvedRetention = meta.retentionClassId >= 1 ? meta.retentionClassId : 0;
    this.output = new AttemptOutputWriter(nativeAttempt, this.#taskRunUuid, meta.retentionClassId);
    this.app = new AttemptNoWaitApp(nativeAttempt, valueCodec);
  }

  stopRequest(): StopRequested | undefined {
    const raw = unwrapSync("CoreAttempt.stopRequest", () => this.#native.stopRequest());

    if (raw === null || raw === undefined) {
      return undefined;
    }

    return {
      cause: mapStopCause(raw.cause),
      requestedAt: microsToDate(Number(raw.requestedAtUs)),
    };
  }

  async publish<V>(
    published: PublishedValue<V>,
    value: NoInfer<V>,
  ): Promise<
    Ok<null> | AttemptLostClaim | InvalidCall | DeployError | TransientError | OutcomeUnknownCallAgain
  > {
    // SAFETY: public branded handle was constructed by this package with its internal metadata.
    const pub = published as PublishedValueInternal<V>;
    let encodedVal: Uint8Array;

    try {
      encodedVal = encodeSchemaBytes(pub._schema, value);
    } catch (err) {
      if (err instanceof SchemaValidationError) {
        return makeInvalidCall("INPUT_REFUSED", "PUBLISH", err.message, "value");
      }

      throw err;
    }

    const candidates: readonly number[] =
      this.#resolvedRetention >= 1 ? [this.#resolvedRetention] : [1, 2, 3, 4, 5, 6, 7, 8];

    let lastRefusal: Refusal | undefined = undefined;

    for (const retentionClass of candidates) {
      const call = encodePublishFromAttempt({
        run: { id: this.#taskRunUuid, retentionClass },
        name: pub.name,
        value: encodedVal,
      });

      const reply = await unwrapAsync("CoreAttempt.runWire", () =>
        this.#native.runWire(call.meta, call.values),
      );

      if (reply.answered) {
        decodePublishFromAttemptAnswer(reply.meta, reply.values);
        this.#resolvedRetention = retentionClass;

        return ok(null);
      }

      const refusal = decodeWireRefusal(reply.meta);
      lastRefusal = refusal;

      if (!isMissingRetentionSlot(refusal)) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return refusal as
          | AttemptLostClaim
          | InvalidCall
          | DeployError
          | TransientError
          | OutcomeUnknownCallAgain;
      }
    }

    // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
    return lastRefusal as
      | AttemptLostClaim
      | InvalidCall
      | DeployError
      | TransientError
      | OutcomeUnknownCallAgain;
  }

  async readPublished<V>(
    published: PublishedValue<V>,
  ): Promise<Ok<V> | NotPublishedYet | ValueErased | InvalidCall | DeployError | TransientError> {
    // SAFETY: public branded handle was constructed by this package with its internal metadata.
    const pub = published as PublishedValueInternal<V>;
    const retentionClass = this.#resolvedRetention >= 1 ? this.#resolvedRetention : 1;

    const call = encodeReadPublishedFromAttempt({
      run: { id: this.#taskRunUuid, retentionClass },
      name: pub.name,
    });

    const reply = await unwrapAsync("CoreAttempt.runWire", () =>
      this.#native.runWire(call.meta, call.values),
    );

    if (!reply.answered) {
      // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
      return decodeWireRefusal(reply.meta) as
        | ValueErased
        | InvalidCall
        | DeployError
        | TransientError;
    }

    const ans = decodeReadPublishedFromAttemptAnswer(reply.meta, reply.values);

    if (ans.kind === "not_published_yet") {
      return { ok: false, kind: "NOT_PUBLISHED_YET" };
    }

    const unwrapped = unwrapStoredValueBytes(ans.value, this.#valueCodec, "PUBLISHED_VALUE", this.run);

    if (!unwrapped.ok) {
      return makeValueErased("READ_PUBLISHED", "published value erased by value codec");
    }

    return ok(decodeSchemaBytes(pub._schema, unwrapped.bytes));
  }
}

/** Build a v9 `Attempt` backed by a native `CoreAttempt`. */
export function createAttempt(
  nativeAttempt: NativeCoreAttempt,
  options: { readonly valueCodec?: ValueCodec | undefined },
): Attempt {
  return new TaskAttemptRuntime(nativeAttempt, options.valueCodec);
}
