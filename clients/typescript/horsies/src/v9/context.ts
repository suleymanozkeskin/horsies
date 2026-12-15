// Durable workflow runtime context (`WorkflowContext`), `ChangeOf` wait-member
// builders, and `HorsiesSuspendSignal` internal control-flow exception.

import { createHash, randomBytes } from "node:crypto";

function generateUuidV7(): string {
  const bytes = randomBytes(16);
  const nowMs = BigInt(Date.now());

  bytes[0] = Number((nowMs >> 40n) & 0xffn);
  bytes[1] = Number((nowMs >> 32n) & 0xffn);
  bytes[2] = Number((nowMs >> 24n) & 0xffn);
  bytes[3] = Number((nowMs >> 16n) & 0xffn);
  bytes[4] = Number((nowMs >> 8n) & 0xffn);
  bytes[5] = Number(nowMs & 0xffn);
  bytes[6] = ((bytes[6] ?? 0) & 0x0f) | 0x70;
  bytes[8] = ((bytes[8] ?? 0) & 0x3f) | 0x80;

  const hex = bytes.toString("hex");

  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20, 32)}`;
}

import { CLUSTER_STORED_VALUE_LIMIT_BYTES } from "../_catalog/defaults.ts";
import {
  decodeCtxAwaitStepAnswer,
  decodeCtxCancelTaskRunAnswer,
  decodeCtxCommandWorkflowRunAnswer,
  decodeCtxNewIdAnswer,
  decodeCtxNewSegmentAnswer,
  decodeCtxNowAnswer,
  decodeCtxPatchAppliesAnswer,
  decodeCtxPublishAnswer,
  decodeCtxReadOtherRunAnswer,
  decodeCtxRecordBeginAnswer,
  decodeCtxRecordFinishAnswer,
  decodeCtxReplyAnswer,
  decodeCtxRequestEndAnswer,
  decodeCtxRunChildAnswer,
  decodeCtxRunDatabaseStepAnswer,
  decodeCtxRunInlineStepAnswer,
  decodeCtxRunStepAnswer,
  decodeCtxSegmentStepsLeftAnswer,
  decodeCtxSendAnswer,
  decodeCtxSignalAnswer,
  decodeCtxSignalOrStartAnswer,
  decodeCtxSleepAnswer,
  decodeCtxStartAnswer,
  decodeCtxStartChildAnswer,
  decodeCtxStartStepAnswer,
  decodeCtxStopStepsAnswer,
  decodeCtxUnanswered,
  decodeCtxWaitAllAnswer,
  decodeCtxWaitFirstAnswer,
  encodeCtxAwaitStep,
  encodeCtxCancelTaskRun,
  encodeCtxCommandWorkflowRun,
  encodeCtxNewId,
  encodeCtxNewSegment,
  encodeCtxNow,
  encodeCtxPatchApplies,
  encodeCtxPublish,
  encodeCtxReadOtherRun,
  encodeCtxRecordBegin,
  encodeCtxRecordFinish,
  encodeCtxReply,
  encodeCtxRequestEnd,
  encodeCtxRunChild,
  encodeCtxRunDatabaseStep,
  encodeCtxRunInlineStep,
  encodeCtxRunStep,
  encodeCtxSend,
  encodeCtxSignal,
  encodeCtxSignalOrStart,
  encodeCtxSleep,
  encodeCtxStart,
  encodeCtxStartChild,
  encodeCtxStartStep,
  encodeCtxStopSteps,
  encodeCtxWaitAll,
  encodeCtxWaitFirst,
} from "../_catalog/wire_context.ts";
import type {
  CtxAwaitStepAns,
  CtxCancelTaskRunAns,
  CtxCommandWorkflowRunAns,
  CtxCommandWorkflowRunAnsRefusedRefusal,
  CtxCommandWorkflowRunReqAction,
  CtxReadOtherRunAns,
  CtxRequestEndAns,
  CtxRunChildAns,
  CtxRunDatabaseStepAns,
  CtxRunInlineStepAns,
  CtxRunStepAns,
  CtxSendAns,
  CtxSendReqDeadline,
  CtxSendReqDeclaredRunLimit,
  CtxSendReqDue,
  CtxSendReqOnce,
  CtxSignalAns,
  CtxSignalAnsRefusedRefusal,
  CtxSignalOrStartAns,
  CtxSignalOrStartAnsRefusedRefusal,
  CtxStartAns,
  CtxStartChildAns,
  CtxStartStepAns,
  CtxStepStatementAns,
  CtxWaitAllAns,
  CtxWaitAllAnsAllEndedMembersItemChangeAnswer,
  CtxWaitAllAnsAllEndedMembersItemStepOutcome,
  CtxWaitAllReqEarlyItem,
  CtxWaitAllReqMembersItem,
  CtxWaitAllReqMembersItemChangeMember,
  CtxWaitFirstAns,
  CtxWaitFirstAnsChangedAnswer,
  CtxWaitFirstAnsChangedAnswerObservedFactTaskEndedFailure,
  CtxWaitFirstAnsChangedAnswerObservedFactWorkflowEndedFailure,
  CtxWaitFirstReqMembersItem,
  CtxWaitFirstReqMembersItemChangeMember,
} from "../_catalog/wire_context.ts";
import type { WireCall } from "../_catalog/wire_common.ts";
import { getAddon, unwrapAsync, unwrapSync } from "./bridge.ts";
import type { NativeCoreDurableContext, NativeWireReply } from "./bridge.ts";
import type {
  DatabaseStepTaskDefinitionInternal,
  DeadlineInternal,
  DurableFunctionDefinitionInternal,
  EndHookInternal,
  GraphDefinitionInternal,
  OnceInternal,
  PublishedValueInternal,
  RetentionInternal,
  RunLimitInternal,
  SignalDefinitionInternal,
  TaskDefinitionInternal,
} from "./definitions.ts";
import {
  makeChangeToken,
  makeEncodedError,
  makeEncodedValue,
  makeQuarantineIdFromParts,
  makeTaskRunIdFromUuid,
  makeWorkflowRunIdFromUuid,
  taskRunIdToUuid,
  UTF8_DECODER,
  UTF8_ENCODER,
  workflowRunIdToUuid,
} from "./ids.ts";
import type { TaskRunRefInternal, WorkflowRunRefInternal } from "./ids.ts";
import { HorsiesDefect, makeInvalidCall, ok } from "./results.ts";
import {
  decodeSchemaBytes,
  encodeSchemaBytes,
  reviveCancelledStep,
  reviveDeclaredOrSystemError,
  reviveFailedStep,
  SchemaValidationError,
  unwrapStoredValueBytes,
} from "./schema.ts";
import type { EndedFacts } from "./schema.ts";
import { brand } from "./types.ts";
import type {
  AnyErrorDefinition,
  CallName,
  CancelCause,
  CancelRefusedTaskRunning,
  ChildStepReleased,
  CancelScope,
  ChangeOfNamespace,
  ChangeToken,
  ChildAtParentEnd,
  CommandApplied,
  CommandNotAllowedInState,
  CommandOnOwnRun,
  DatabaseStepTaskDefinition,
  Deadline,
  DeadlineCause,
  DurableFunctionDefinition,
  Duration,
  EndHook,
  EndJoinNotMet,
  EndRequested,
  EndRequestRecorded,
  EndRunCancelled,
  GraphRunRefusesEndRequest,
  InvalidCall,
  InvalidCallCode,
  KeyConflict,
  KeyRunEndedInsideWindow,
  KeyRunEndedKeyKeptForever,
  KeyRunEnding,
  NewSegment,
  NewSegmentWithOpenSteps,
  NotPublishedYet,
  NotQuarantined,
  Ok,
  Once,
  Origin,
  Patch,
  Pending,
  PublishedValue,
  QuarantineId,
  QuarantineNotCurrent,
  Queue,
  RefusalSubject,
  ReplyNotComing,
  Retention,
  RunAlreadyEnded,
  RunDroppedByRetention,
  RunEnd,
  RunEndKind,
  RunLimitFull,
  RunningSteps,
  RunNotFound,
  RunNotFoundMayStillCommit,
  RunOfAnotherDefinition,
  Schema,
  Seen,
  Sent,
  SignalAlreadyReplied,
  SignalAwaitingReply,
  SignalBufferFull,
  SignalDedupKeyConflict,
  SignalDefinition,
  SignalDelivery,
  SignalReceived,
  SignalRefusedWorkflowRunEnded,
  SignalRefusedWorkflowRunEnding,
  SignalSent,
  SignaledOrStarted,
  Started,
  StepEndHookInput,
  StepOutcome,
  TaskDefinition,
  TaskRunId,
  TaskRunIsStepOfWorkflowRun,
  TaskRunRef,
  TaskRunState,
  TimeReached,
  TokenOfAnotherRun,
  ValueCodec,
  ValueErased,
  VersionMoveChangesRunLimit,
  VersionMoveDropsBufferedSignal,
  VersionMoveOfGraphRun,
  VersionMoveRecorded,
  WaitMember,
  WaitTargetRunsInsideWakeUp,
  WorkflowContext,
  WorkflowDefinition,
  WorkflowRunId,
  WorkflowRunRef,
  WorkflowRunState,
  WorkflowRunStateCode,
} from "./types.ts";
import { durationToMicros } from "./units.ts";
import {
  dateToMicros,
  decodeTaskRunState,
  decodeWorkflowRunState,
  microsToDate,
  parseOriginJson,
} from "./wire_convert.ts";

// Keep unused wire type reference clean if needed only for type alignment.
type _UnusedStepAns = CtxStepStatementAns;

const ZERO_UUID = "00000000-0000-0000-0000-000000000000";

/**
 * Thrown internally whenever `CoreDurableContext` returns an unanswered reply
 * indicating suspension or wake-up stop. The durable host wrapper catches this
 * and settles `{ kind: "SUSPENDED" }` cleanly without surfacing it to user code.
 */
export class HorsiesSuspendSignal extends Error {
  constructor(message = "horsies durable wake-up suspended") {
    super(message);
    this.name = "HorsiesSuspendSignal";
  }
}

/** Internal metadata carried by a branded `NewSegment` return value. */
export interface NewSegmentInternal extends NewSegment {
  readonly _carry: Uint8Array;
  readonly _targetVersion: number;
}

/** Internal metadata carried by a branded `EndRunCancelled` return value. */
export interface EndRunCancelledInternal extends EndRunCancelled {
  readonly _commandId: string;
}

/** Internal metadata carried by a `Pending` step/child handle. */
export interface PendingInternal<A> extends Pending<A> {
  readonly step: number;
  await(): Promise<A>;
  readonly _waitKind: "PENDING";
  readonly _stepSeq: number;
  readonly _handleKind: CtxStartStepAns["kind"];
  readonly _taskRunId: string | null;
  readonly _childWorkflowRunId: string | null;
  readonly _outputSchema: Schema<unknown>;
  readonly _declaredErrors: readonly AnyErrorDefinition[];
}

interface SignalArrivalInternal {
  readonly _waitKind: "SIGNAL" | "END_REQUEST";
  readonly _signal?: SignalDefinitionInternal<string, unknown, unknown> | undefined;
  readonly _matchKey?: string | undefined;
}

interface SignalReceivedInternal<N extends string, P, R> extends SignalReceived<N, P, R> {
  readonly _signalSeq: bigint;
  readonly _rawPayload: Uint8Array;
  readonly _dedupDigest: string;
  readonly _replySchema?: Schema<R> | undefined;
}

interface SignalSentInternal extends SignalSent {
  readonly _signalSeq: bigint;
  readonly _dedupDigest: string;
  readonly _retention?: RetentionInternal | undefined;
}

interface SignalAwaitingReplyInternal<R> extends SignalAwaitingReply<R> {
  readonly _signalSeq: bigint;
  readonly _dedupDigest: string;
  readonly _retention?: RetentionInternal | undefined;
  readonly _replySchema?: Schema<R> | undefined;
}

interface ChangeMemberInternal<A> extends WaitMember<A, "ChangeOf"> {
  readonly _waitKind: "CHANGE";
  readonly _changeKind: "END" | "STATE" | "PUBLISHED" | "REPLY";
  readonly _isWorkflow: boolean;
  readonly _runUuid: string;
  readonly _defName: string;
  readonly _defVersion: number;
  readonly _retention?: RetentionInternal | undefined;
  readonly _publishedName?: string | undefined;
  readonly _schema?: Schema<unknown> | undefined;
  readonly _declaredErrors: readonly AnyErrorDefinition[];
  readonly _isUntyped: boolean;
  readonly _after?: ChangeToken | undefined;
  readonly _sent?: SignalAwaitingReplyInternal<unknown> | undefined;
}

type AnyWorkflowDefInternal =
  | DurableFunctionDefinitionInternal<unknown, unknown, unknown>
  | GraphDefinitionInternal<unknown, unknown>;

type CtxRetentionWire =
  | { readonly kind: "days"; readonly days: number }
  | { readonly kind: "forever" };

type CtxEndHookWire =
  | {
      readonly kind: "task";
      readonly taskName: string;
      readonly deadline:
        | { readonly kind: "after_end"; readonly length: number }
        | { readonly kind: "no_deadline" };
    }
  | {
      readonly kind: "workflow_version";
      readonly workflowName: string;
      readonly version: number;
    };

type CtxStepOutcomeAns =
  | CtxRunStepAns
  | CtxAwaitStepAns
  | CtxRunInlineStepAns
  | CtxRunDatabaseStepAns
  | CtxRunChildAns;

type CtxWaitStepOutcome = CtxWaitAllAnsAllEndedMembersItemStepOutcome;

// ---- Pure encoding helpers ----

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

function getRefDefinition(
  run: TaskRunRef<unknown, unknown, unknown> | WorkflowRunRef<unknown, unknown, unknown>,
): unknown {
  return (/* SAFETY: public branded handle was constructed by this package with its internal metadata. */ run as TaskRunRefInternal<unknown, unknown, unknown> | WorkflowRunRefInternal<unknown, unknown, unknown>)
    ._definition;
}

function getRefIsUntyped(
  run: TaskRunRef<unknown, unknown, unknown> | WorkflowRunRef<unknown, unknown, unknown>,
): boolean {
  // SAFETY: public branded handle was constructed by this package with its internal metadata.
  const internal = run as TaskRunRefInternal<unknown, unknown, unknown> | WorkflowRunRefInternal<unknown, unknown, unknown>;

  return internal._isUntyped === true || internal._definition === undefined;
}

function getRefRetention(
  run: TaskRunRef<unknown, unknown, unknown> | WorkflowRunRef<unknown, unknown, unknown>,
): RetentionInternal | undefined {
  // SAFETY: public branded handle was constructed by this package with its internal metadata.
  const def = getRefDefinition(run) as { readonly _retention?: RetentionInternal | undefined } | undefined;

  return def?._retention;
}

function getWorkflowRefName(run: WorkflowRunRef<unknown, unknown, unknown>): string {
  if (typeof run.workflowName === "string" && run.workflowName.length > 0) {
    return run.workflowName;
  }

  // SAFETY: runtime discriminant and codec validation match the narrowed result type.
  const def = getRefDefinition(run) as { readonly name?: string | undefined } | undefined;

  return def?.name ?? "";
}

function getWorkflowRefVersion(run: WorkflowRunRef<unknown, unknown, unknown>): number {
  if (typeof run.workflowVersion === "number") {
    return run.workflowVersion;
  }

  // SAFETY: runtime discriminant and codec validation match the narrowed result type.
  const def = getRefDefinition(run) as { readonly version?: number | undefined } | undefined;

  return def?.version ?? 1;
}

function getTaskRefName(run: TaskRunRef<unknown, unknown, unknown>): string {
  if (typeof run.taskName === "string" && run.taskName.length > 0) {
    return run.taskName;
  }

  // SAFETY: runtime discriminant and codec validation match the narrowed result type.
  const def = getRefDefinition(run) as { readonly name?: string | undefined } | undefined;

  return def?.name ?? "";
}

function encodeCtxRetention(ret: Retention | RetentionInternal | undefined): CtxRetentionWire {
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

function decodeCtxRetention(wire: CtxRetentionWire): RetentionInternal {
  if (wire.kind === "forever") {
    return Object.freeze({ [brand]: "Retention" as const, _kind: "FOREVER" as const });
  }

  return Object.freeze({ [brand]: "Retention" as const, _kind: "PERIOD" as const, _days: wire.days });
}

function encodeEndHooks(hooks: readonly EndHook<never>[] | undefined): CtxEndHookWire[] {
  if (hooks === undefined || hooks.length === 0) {
    return [];
  }

  const out: CtxEndHookWire[] = [];

  for (const h of hooks) {
    // SAFETY: public branded handle was constructed by this package with its internal metadata.
    const internal = h as EndHookInternal<unknown>;

    if (internal._kind === "TASK") {
      out.push({
        kind: "task",
        taskName: internal._taskName ?? "",
        deadline:
          internal._deadline !== undefined
            ? { kind: "after_end", length: durationToMicros(internal._deadline) }
            : { kind: "no_deadline" },
      });
    } else {
      out.push({
        kind: "workflow_version",
        workflowName: internal._workflowName ?? "",
        version: internal._workflowVersion ?? 1,
      });
    }
  }

  return out;
}

function encodeStepDeadline(deadline: Deadline | undefined): CtxSendReqDeadline | null {
  if (deadline === undefined) {
    return null;
  }

  // SAFETY: public branded handle was constructed by this package with its internal metadata.
  const d = deadline as DeadlineInternal & { readonly _startBy?: Date | Duration | undefined };

  const scope: "BEFORE_FIRST_ATTEMPT" | "BEFORE_EVERY_ATTEMPT" =
    d._scope === "BEFORE_EVERY_ATTEMPT" ? "BEFORE_EVERY_ATTEMPT" : "BEFORE_FIRST_ATTEMPT";

  if (d._kind === "AT" && d._instant !== undefined) {
    return { kind: "at", instant: dateToMicros(d._instant), scope };
  }

  if (d._kind === "AFTER" && d._duration !== undefined) {
    return { kind: "after_due", duration: durationToMicros(d._duration), scope };
  }

  if (d._startBy instanceof Date) {
    return { kind: "at", instant: dateToMicros(d._startBy), scope };
  }

  if (d._startBy !== undefined) {
    return { kind: "after_due", duration: durationToMicros(d._startBy), scope };
  }

  return null;
}

function encodeCtxDue(delay: Date | Duration | undefined): CtxSendReqDue {
  if (delay === undefined) {
    return { kind: "immediate" };
  }

  if (delay instanceof Date) {
    return { kind: "at", instant: dateToMicros(delay) };
  }

  return { kind: "after_delay", delay: durationToMicros(delay) };
}

function encodeCtxOnce(key: Once | undefined): CtxSendReqOnce | null {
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
      kind: "after_end",
      micros: BigInt(dur !== undefined && dur !== null ? durationToMicros(dur) : 0),
    },
  };
}

function extractRunLimitName(rl: RunLimitInternal): string {
  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  const withLimit = rl as unknown as { readonly limit?: { readonly name?: string } | undefined };

  return rl.name ?? withLimit.limit?.name ?? "";
}

function limitKeyBytes(runLimit: RunLimitInternal | undefined, input: unknown): Uint8Array | null {
  if (runLimit === undefined || runLimit._scope !== "INPUT_FIELD" || runLimit._keyFn === undefined) {
    return null;
  }

  return UTF8_ENCODER.encode(String(runLimit._keyFn(input)));
}

function sha256UuidDigest(bytes: Uint8Array): string {
  const hash = createHash("sha256").update(bytes).digest();
  const hex = hash.subarray(0, 16).toString("hex");

  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20, 32)}`;
}

function encodeCtxDeclaredLimit(
  runLimit: RunLimitInternal | undefined,
  input: unknown,
): CtxSendReqDeclaredRunLimit | null {
  if (runLimit === undefined) {
    return null;
  }

  const keyBytes = limitKeyBytes(runLimit, input);

  return {
    limitName: extractRunLimitName(runLimit),
    scope: runLimit._scope,
    limitKeyDigest: keyBytes !== null ? sha256UuidDigest(keyBytes) : ZERO_UUID,
  };
}

function mapRunningStepsToWire(steps: RunningSteps): "WAITING_OR_CLAIMED_ONLY" | "INCLUDE_RUNNING" {
  return steps === "STOP_RUNNING_STEPS" ? "INCLUDE_RUNNING" : "WAITING_OR_CLAIMED_ONLY";
}

function mapWfWireStateCode(raw: string): WorkflowRunStateCode {
  if (raw === "COMPLETED" || raw === "FAILED" || raw === "CANCELLED" || raw === "EXPIRED" || raw === "DEADLINE_PASSED") {
    return "ENDED";
  }

  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  return raw as WorkflowRunStateCode;
}

function mapWfWireStateToEndKind(raw: string): RunEndKind {
  if (raw === "EXPIRED") {
    return "DEADLINE_PASSED";
  }

  if (raw === "COMPLETED" || raw === "FAILED" || raw === "CANCELLED" || raw === "DEADLINE_PASSED") {
    return raw;
  }

  return "FAILED";
}

function makeSubject(call: CallName): RefusalSubject {
  return { call };
}

function makeAbsentRefusal(
  reason: "RUN_NOT_FOUND" | "RUN_DROPPED_BY_RETENTION" | "RUN_NOT_FOUND_MAY_STILL_COMMIT",
  call: CallName,
): RunNotFound | RunDroppedByRetention | RunNotFoundMayStillCommit {
  const subject = makeSubject(call);

  if (reason === "RUN_DROPPED_BY_RETENTION") {
    return {
      ok: false,
      kind: "RUN_DROPPED_BY_RETENTION",
      code: "RUN_DROPPED_BY_RETENTION",
      retry: "NEVER",
      subject,
      detail: reason,
    };
  }

  if (reason === "RUN_NOT_FOUND_MAY_STILL_COMMIT") {
    return {
      ok: false,
      kind: "RUN_NOT_FOUND_MAY_STILL_COMMIT",
      code: "RUN_NOT_FOUND_MAY_STILL_COMMIT",
      retry: "AFTER_TARGET_STATE_CHANGE",
      subject,
      detail: reason,
    };
  }

  return {
    ok: false,
    kind: "RUN_NOT_FOUND",
    code: "RUN_NOT_FOUND",
    retry: "NEVER",
    subject,
    detail: reason,
  };
}

function makeValueErased(call: CallName, detail: string): ValueErased {
  return {
    ok: false,
    kind: "VALUE_ERASED",
    code: "VALUE_ERASED",
    retry: "NEVER",
    subject: makeSubject(call),
    detail,
  };
}

function makeNewSegment(carry: Uint8Array, targetVersion: number): NewSegmentInternal {
  return Object.freeze({
    [brand]: "NewSegment" as const,
    ok: false as const,
    kind: "NEW_SEGMENT" as const,
    _carry: carry,
    _targetVersion: targetVersion,
  });
}

function makeEndRunCancelled(commandId: string): EndRunCancelledInternal {
  return Object.freeze({
    [brand]: "EndRunCancelled" as const,
    ok: false as const,
    kind: "END_RUN_CANCELLED" as const,
    _commandId: commandId,
  });
}

function makeEndRequested(
  requestedAt: number,
  windowEndsAt: number,
  reason: string,
  commandId: string,
): EndRequested {
  return Object.freeze({
    kind: "END_REQUESTED" as const,
    requestedAt: microsToDate(requestedAt),
    windowEndsAt: microsToDate(windowEndsAt),
    reason,
    endRunCancelled(): EndRunCancelled {
      return makeEndRunCancelled(commandId);
    },
  });
}

function makeSignalSentOrAwaiting<R>(
  run: WorkflowRunId,
  delivery: SignalDelivery,
  buffered: number | null,
  signalSeq: bigint,
  dedupDigest: string,
  retention: RetentionInternal,
  replySchema: Schema<R> | undefined,
): SignalSent | SignalAwaitingReply<R> {
  const bufferedPart = delivery === "BUFFERED" && buffered !== null ? { buffered } : {};

  if (replySchema !== undefined) {
    const awaiting: SignalAwaitingReplyInternal<R> = {
      [brand]: "SignalAwaitingReply",
      run,
      delivery,
      ...bufferedPart,
      _signalSeq: signalSeq,
      _dedupDigest: dedupDigest,
      _retention: retention,
      _replySchema: replySchema,
    };

    return Object.freeze(awaiting);
  }

  const sent: SignalSentInternal = {
    run,
    delivery,
    ...bufferedPart,
    _signalSeq: signalSeq,
    _dedupDigest: dedupDigest,
    _retention: retention,
  };

  return Object.freeze(sent);
}

// ---- Unanswered reply handling ----

function handleUnanswered(
  meta: Uint8Array,
  call: CallName,
  allowInvalidCall: boolean,
  allowNewSegmentRefusal = false,
): InvalidCall | NewSegmentWithOpenSteps {
  const unans = decodeCtxUnanswered(meta);

  switch (unans.reply) {
    case "suspended":
    case "stopped":
      throw new HorsiesSuspendSignal();
    case "defect":
      throw new HorsiesDefect(unans.subject, unans.cause);
    case "failed": {
      const err = unans.error;

      if (err.class === "invalid_call") {
        if (allowInvalidCall) {
          return makeInvalidCall(/* SAFETY: core refusal envelope narrows to the declared refusal union for this operation. */ err.code as InvalidCallCode, call, err.detail, err.field);
        }

        throw new HorsiesDefect(`ctx.${call}`, `${err.code} (${err.field}): ${err.detail}`);
      }

      if (err.class === "new_segment") {
        if (allowNewSegmentRefusal && err.refusal.kind === "new_segment_with_open_steps") {
          return {
            ok: false,
            kind: "NEW_SEGMENT_WITH_OPEN_STEPS",
            code: "NEW_SEGMENT_WITH_OPEN_STEPS",
            retry: "AFTER_CALL_CHANGE",
            subject: makeSubject(call),
            detail: err.detail,
            openSteps: err.refusal.openSteps,
          };
        }

        throw new HorsiesSuspendSignal();
      }

      // Suspend, quarantine, workflow_failed, wake_up_time_limit, lost_claim,
      // run_absent, call_deferred, version_move_refused, version_move_superseded, broker:
      // control returns to core cleanly via suspension.
      throw new HorsiesSuspendSignal();
    }
  }
}

// ---- Step & Change decoding (strictly enforcing lead ruling [20695]) ----

function stripPlainHeader(bytes: Uint8Array): Uint8Array {
  if (bytes.byteLength > 0 && bytes[0] === 0x00) {
    return bytes.subarray(1);
  }

  return bytes;
}

export function decodeStepOutcome<O, E>(
  ans: CtxStepOutcomeAns | CtxWaitStepOutcome,
  outputSchema: Schema<O>,
  declaredErrors: readonly AnyErrorDefinition[],
  valueCodec: ValueCodec | undefined,
  codecRoot: TaskRunId | WorkflowRunId | undefined,
): StepOutcome<O, E> {
  switch (ans.kind) {
    case "succeeded": {
      const raw =
        codecRoot !== undefined
          ? unwrapStoredValueBytes(ans.output, valueCodec, "OUTPUT", codecRoot)
          : { ok: true as const, bytes: stripPlainHeader(ans.output) };

      if (!raw.ok) {
        throw new HorsiesDefect("ctx.step", "step output was erased by value codec");
      }

      return ok(decodeSchemaBytes(outputSchema, raw.bytes));
    }

    case "failed": {
      let parsedData: unknown = undefined;

      if (ans.errorData !== null && ans.errorData.byteLength > 0) {
        const plainData =
          codecRoot !== undefined
            ? unwrapStoredValueBytes(ans.errorData, valueCodec, "ERROR_DATA", codecRoot)
            : { ok: true as const, bytes: stripPlainHeader(ans.errorData) };

        if (plainData.ok && plainData.bytes.byteLength > 0) {
          parsedData = JSON.parse(UTF8_DECODER.decode(plainData.bytes));
        }
      }

      // SAFETY: declared/system error union matches the validated error payload.
      return reviveFailedStep(
        "ctx.step",
        ans.errorCode,
        ans.errorMessage ?? "",
        parsedData,
        declaredErrors,
        endedFactsOf(ans),
      ) as StepOutcome<O, E>;
    }

    case "cancelled":
      // SAFETY: the cancelled or deadline outcome belongs to the step outcome union.
      return reviveCancelledStep("ctx.step", endedFactsOf(ans)) as StepOutcome<O, E>;

    case "released": {
      const released: ChildStepReleased = {
        ok: false,
        kind: "CHILD_STEP_RELEASED",
        child: makeWorkflowRunIdFromUuid(ans.childRun),
        releasedAt: microsToDate(ans.releasedAt),
      };

      // SAFETY: a released child step belongs to the step outcome union of a child workflow step.
      return released as unknown as StepOutcome<O, E>;
    }
  }
}

/** Read the ended facts that a failed or cancelled durable step outcome carries. */
function endedFactsOf(ans: {
  readonly endedAt: number | null;
  readonly cancelCause?: CancelCause | null;
  readonly deadlineCause: DeadlineCause | null;
}): EndedFacts {
  return {
    endedAt: ans.endedAt === null ? undefined : microsToDate(ans.endedAt),
    cancelCause: ans.cancelCause ?? undefined,
    deadlineCause: ans.deadlineCause ?? undefined,
  };
}

type EndedFailure =
  | CtxWaitFirstAnsChangedAnswerObservedFactWorkflowEndedFailure
  | CtxWaitFirstAnsChangedAnswerObservedFactTaskEndedFailure;

/** The failure of a failed run's ended fact; a failed run whose fact holds none is a broken core contract. */
export function requireEndedFailure(fact: string, failure: EndedFailure | null): EndedFailure {
  if (failure === null) {
    throw new HorsiesDefect("ChangeOf.end", `core contract broken: a failed ${fact} carries no failure`);
  }

  return failure;
}

/** The public `detail` of a system failure is text: a message that the run did not give is the empty text there. */
export function failureMessageText(message: EndedFailure["message"]): string {
  return message.kind === "given" ? message.text : "";
}

function decodeChangeAnswer(
  answer: CtxWaitFirstAnsChangedAnswer | CtxWaitAllAnsAllEndedMembersItemChangeAnswer,
  cm: ChangeMemberInternal<unknown>,
  valueCodec: ValueCodec | undefined,
): unknown {
  switch (answer.kind) {
    case "refused": {
      if (answer.refusal === "WAIT_TARGET_RUNS_INSIDE_WAKE_UP") {
        const refusal: WaitTargetRunsInsideWakeUp = {
          ok: false,
          kind: "WAIT_TARGET_RUNS_INSIDE_WAKE_UP",
          code: "WAIT_TARGET_RUNS_INSIDE_WAKE_UP",
          retry: "AFTER_CALL_CHANGE",
          subject: makeSubject("WAIT"),
          detail: answer.refusal,
        };

        return refusal;
      }

      return makeAbsentRefusal(answer.refusal, "WAIT");
    }

    case "reply_signal_not_found": {
      const refusal: RunDroppedByRetention = {
        ok: false,
        kind: "RUN_DROPPED_BY_RETENTION",
        code: "RUN_DROPPED_BY_RETENTION",
        retry: "NEVER",
        subject: makeSubject("WAIT_REPLY"),
        detail: "signal not found",
      };

      return refusal;
    }

    case "reply_not_coming": {
      const replyNotComing: ReplyNotComing = {
        ok: false,
        kind: "REPLY_NOT_COMING",
        cause: answer.cause,
        receiverEnd: mapWfWireStateToEndKind(answer.receiverEnd),
      };

      return replyNotComing;
    }

    case "replied": {
      const unwrapped = unwrapStoredValueBytes(
        answer.storedValue,
        valueCodec,
        "REPLY",
        makeWorkflowRunIdFromUuid(answer.codecRoot),
      );

      if (!unwrapped.ok) {
        return makeValueErased("WAIT_REPLY", "signal reply erased by value codec");
      }

      if (cm._schema === undefined) {
        return ok(makeEncodedValue(unwrapped.bytes));
      }

      return ok(decodeSchemaBytes(cm._schema, unwrapped.bytes));
    }

    case "observed": {
      const fact = answer.fact;

      switch (fact.kind) {
        case "workflow_state": {
          const seen: Seen<WorkflowRunState> = {
            value: decodeWorkflowRunState(fact.state),
            token: makeChangeToken(String(fact.stateChangeSeq)),
            skipped: 0,
          };

          return ok(seen);
        }

        case "workflow_published": {
          const unwrapped = unwrapStoredValueBytes(
            fact.storedValue,
            valueCodec,
            "PUBLISHED_VALUE",
            makeWorkflowRunIdFromUuid(fact.codecRoot),
          );

          if (!unwrapped.ok) {
            return makeValueErased("WAIT_PUBLISHED", "published value erased by value codec");
          }

          const val =
            cm._schema !== undefined
              ? decodeSchemaBytes(cm._schema, unwrapped.bytes)
              : makeEncodedValue(unwrapped.bytes);

          const seen: Seen<unknown> = {
            value: val,
            token: makeChangeToken(String(fact.publishCount)),
            skipped: 0,
          };

          return ok(seen);
        }

        case "task_published": {
          const unwrapped = unwrapStoredValueBytes(
            fact.storedValue,
            valueCodec,
            "PUBLISHED_VALUE",
            makeTaskRunIdFromUuid(cm._runUuid),
          );

          if (!unwrapped.ok) {
            return makeValueErased("WAIT_PUBLISHED", "published value erased by value codec");
          }

          const val =
            cm._schema !== undefined
              ? decodeSchemaBytes(cm._schema, unwrapped.bytes)
              : makeEncodedValue(unwrapped.bytes);

          const seen: Seen<unknown> = {
            value: val,
            token: makeChangeToken(String(fact.publishCount)),
            skipped: 0,
          };

          return ok(seen);
        }

        case "workflow_ended": {
          if (fact.state === "COMPLETED") {
            const root = makeWorkflowRunIdFromUuid(fact.codecRoot);

            if (fact.storedResult === null) {
              return ok(
                cm._isUntyped || cm._schema === undefined
                  ? makeEncodedValue(UTF8_ENCODER.encode("null"))
                  : decodeSchemaBytes(cm._schema, UTF8_ENCODER.encode("null")),
              );
            }

            const unwrapped = unwrapStoredValueBytes(fact.storedResult, valueCodec, "OUTPUT", root);

            if (!unwrapped.ok) {
              return makeValueErased("WAIT", "workflow output erased by value codec");
            }

            return ok(
              cm._isUntyped || cm._schema === undefined
                ? makeEncodedValue(unwrapped.bytes)
                : decodeSchemaBytes(cm._schema, unwrapped.bytes),
            );
          }

          switch (fact.state) {
            case "CANCELLED":
            case "EXPIRED":
              return reviveCancelledStep("ChangeOf.end", endedFactsOf(fact));
            case "FAILED": {
              const failure = requireEndedFailure("workflow_ended", fact.failure);
              const root = makeWorkflowRunIdFromUuid(fact.codecRoot);
              let parsedData: unknown = undefined;

              if (fact.storedResult !== null && fact.storedResult.byteLength > 0) {
                const unwrapped = unwrapStoredValueBytes(fact.storedResult, valueCodec, "ERROR_DATA", root);

                if (!unwrapped.ok) {
                  return makeValueErased("WAIT", "workflow error data erased by value codec");
                }

                if (unwrapped.bytes.byteLength > 0) {
                  parsedData = JSON.parse(UTF8_DECODER.decode(unwrapped.bytes));
                }
              }

              return reviveFailedStep(
                "ChangeOf.end",
                failure.errorCode,
                failureMessageText(failure.message),
                parsedData,
                cm._declaredErrors,
                endedFactsOf(fact),
              );
            }

            case "ACTIVE":
            case "PAUSED":
            case "QUARANTINED":
            case "ENDING":
            case "QUARANTINED_WHILE_ENDING":
            case "QUARANTINED_WHILE_PAUSED":
              throw new HorsiesDefect(
                "ChangeOf.end",
                `core ObservedFact::WorkflowEnded holds the state ${fact.state}, which is not an end`,
              );
          }
        }

        case "task_ended": {
          if (fact.outcome === "COMPLETED") {
            const root = makeTaskRunIdFromUuid(cm._runUuid);

            if (fact.storedResult === null) {
              return ok(
                cm._isUntyped || cm._schema === undefined
                  ? makeEncodedValue(UTF8_ENCODER.encode("null"))
                  : decodeSchemaBytes(cm._schema, UTF8_ENCODER.encode("null")),
              );
            }

            const unwrapped = unwrapStoredValueBytes(fact.storedResult, valueCodec, "OUTPUT", root);

            if (!unwrapped.ok) {
              return makeValueErased("WAIT", "task output erased by value codec");
            }

            return ok(
              cm._isUntyped || cm._schema === undefined
                ? makeEncodedValue(unwrapped.bytes)
                : decodeSchemaBytes(cm._schema, unwrapped.bytes),
            );
          }

          const taskFailure = fact.outcome === "FAILED" ? requireEndedFailure("task_ended", fact.failure) : null;

          if (taskFailure !== null) {
            const root = makeTaskRunIdFromUuid(cm._runUuid);
            const matchedDeclared = cm._declaredErrors.some((e) => e.code === taskFailure.errorCode);

            if (matchedDeclared) {
              let parsedData: unknown = undefined;

              if (fact.storedResult !== null && fact.storedResult.byteLength > 0) {
                const unwrapped = unwrapStoredValueBytes(fact.storedResult, valueCodec, "ERROR_DATA", root);

                if (!unwrapped.ok) {
                  return makeValueErased("WAIT", "task error data erased by value codec");
                }

                if (unwrapped.bytes.byteLength > 0) {
                  parsedData = JSON.parse(UTF8_DECODER.decode(unwrapped.bytes));
                }
              }

              return reviveDeclaredOrSystemError(
                taskFailure.errorCode,
                failureMessageText(taskFailure.message),
                parsedData,
                cm._declaredErrors,
              );
            }

            if (cm._isUntyped && cm._declaredErrors.length === 0) {
              let errBytes: Uint8Array | undefined = undefined;

              if (fact.storedResult !== null && fact.storedResult.byteLength > 0) {
                const unwrapped = unwrapStoredValueBytes(fact.storedResult, valueCodec, "ERROR_DATA", root);

                if (!unwrapped.ok) {
                  return makeValueErased("WAIT", "task error data erased by value codec");
                }

                errBytes = unwrapped.bytes;
              }

              return { ok: false as const, ...makeEncodedError(taskFailure.errorCode, "", errBytes) };
            }

            return reviveFailedStep(
              "ChangeOf.end",
              taskFailure.errorCode,
              failureMessageText(taskFailure.message),
              undefined,
              cm._declaredErrors,
              endedFactsOf(fact),
            );
          }

          return reviveCancelledStep("ChangeOf.end", endedFactsOf(fact));
        }
      }
    }
  }
}

// ---- Wait member encoding ----

function parseChangeTokenSeq(token: ChangeToken | undefined): number {
  if (token === undefined) {
    return 0;
  }

  const text = token.toText();
  const parsed = Number.parseInt(text, 10);

  return Number.isSafeInteger(parsed) ? parsed : 0;
}

function encodeChangeMember(
  cm: ChangeMemberInternal<unknown>,
): CtxWaitFirstReqMembersItemChangeMember & CtxWaitAllReqMembersItemChangeMember {
  if (cm._changeKind === "REPLY") {
    const sent = cm._sent;

    if (sent === undefined) {
      throw new HorsiesDefect("ChangeOf.reply", "missing SignalAwaitingReply metadata");
    }

    return {
      kind: "reply",
      sent: {
        receiver: {
          workflowRunId: workflowRunIdToUuid(sent.run),
          retention: encodeCtxRetention(sent._retention),
        },
        dedupDigest: sent._dedupDigest,
      },
    };
  }

  const after:
    | { readonly kind: "not_seen_yet" }
    | { readonly kind: "state_change_seq"; readonly seq: number }
    | { readonly kind: "publish_count"; readonly count: number } =
    cm._after === undefined
      ? { kind: "not_seen_yet" }
      : cm._changeKind === "STATE"
        ? { kind: "state_change_seq", seq: parseChangeTokenSeq(cm._after) }
        : { kind: "publish_count", count: parseChangeTokenSeq(cm._after) };

  if (cm._isWorkflow) {
    const fact =
      cm._changeKind === "END"
        ? ({ kind: "end" } as const)
        : cm._changeKind === "STATE"
          ? ({ kind: "state" } as const)
          : ({
              kind: "published_value",
              workflowName: cm._defName,
              valueName: cm._publishedName ?? "",
            } as const);

    return {
      kind: "observe",
      watched: {
        kind: "workflow_run",
        run: {
          workflowRunId: cm._runUuid,
          retention: encodeCtxRetention(cm._retention),
        },
        fact,
      },
      after,
    };
  }

  const taskFact =
    cm._changeKind === "END"
      ? ({ kind: "end" } as const)
      : ({
          kind: "published_value",
          taskName: cm._defName,
          valueName: cm._publishedName ?? "",
        } as const);

  return {
    kind: "observe",
    watched: {
      kind: "task_run",
      run: {
        taskRunId: cm._runUuid,
        retention: encodeCtxRetention(cm._retention),
      },
      fact: taskFact,
    },
    after,
  };
}

function encodeWaitFirstMember(member: WaitMember<unknown>): CtxWaitFirstReqMembersItem {
  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  const raw = member as unknown as
    | PendingInternal<unknown>
    | SignalArrivalInternal
    | ChangeMemberInternal<unknown>;

  if (raw._waitKind === "PENDING") {
    return {
      kind: "step",
      handle: {
        stepSeq: raw._stepSeq,
        kind: raw._handleKind,
        taskRunId: raw._taskRunId,
        childWorkflowRunId: raw._childWorkflowRunId,
      },
    };
  }

  if (raw._waitKind === "END_REQUEST") {
    return { kind: "signal", arrival: { kind: "end_request" } };
  }

  if (raw._waitKind === "SIGNAL") {
    const sig = raw._signal;

    if (sig === undefined) {
      throw new HorsiesDefect("ctx.waitFirst", "signal arrival member missing signal definition");
    }

    return {
      kind: "signal",
      arrival: {
        kind: "declared",
        name: sig.name,
        matchKey:
          raw._matchKey !== undefined ? { kind: "key", key: raw._matchKey } : { kind: "no_key" },
      },
    };
  }

  if (raw._waitKind === "CHANGE") {
    return { kind: "change", member: encodeChangeMember(raw) };
  }

  throw new HorsiesDefect("ctx.waitFirst", "unsupported WaitMember");
}

function encodeWaitAllMember(member: WaitMember<unknown>): CtxWaitAllReqMembersItem {
  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  const raw = member as unknown as PendingInternal<unknown> | ChangeMemberInternal<unknown>;

  if (raw._waitKind === "PENDING") {
    return {
      kind: "step",
      handle: {
        stepSeq: raw._stepSeq,
        kind: raw._handleKind,
        taskRunId: raw._taskRunId,
        childWorkflowRunId: raw._childWorkflowRunId,
      },
    };
  }

  if (raw._waitKind === "CHANGE") {
    return { kind: "change", member: encodeChangeMember(raw) };
  }

  throw new HorsiesDefect("ctx.waitAll", "unsupported WaitMember (signal arrivals belong in options.onSignal)");
}

function encodeWaitAllEarly(member: WaitMember<unknown, "SignalArrival">): CtxWaitAllReqEarlyItem {
  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  const raw = member as unknown as SignalArrivalInternal;

  if (raw._waitKind === "END_REQUEST") {
    return { kind: "end_request" };
  }

  if (raw._waitKind === "SIGNAL" && raw._signal !== undefined) {
    return {
      kind: "declared",
      name: raw._signal.name,
      matchKey:
        raw._matchKey !== undefined ? { kind: "key", key: raw._matchKey } : { kind: "no_key" },
    };
  }

  throw new HorsiesDefect("ctx.waitAll", "unsupported onSignal member");
}

function encodeWaitUntil(until: Duration | Date):
  | { readonly kind: "after_duration"; readonly durationMicros: number }
  | { readonly kind: "until"; readonly instant: number } {
  if (until instanceof Date) {
    return { kind: "until", instant: dateToMicros(until) };
  }

  return { kind: "after_duration", durationMicros: durationToMicros(until) };
}

function decodeSignalReceived(
  arr: SignalArrivalInternal,
  sig: {
    readonly signalSeq: bigint;
    readonly payload: Uint8Array;
    readonly matchKey: string | null;
    readonly sentAt: number;
    readonly dedupDigest: string;
  },
): SignalReceivedInternal<string, unknown, unknown> {
  const sigDef = arr._signal;

  if (sigDef === undefined) {
    throw new HorsiesDefect("ctx.wait", "signal arrival member missing signal definition");
  }

  const plainPayload = stripPlainHeader(sig.payload);
  const decodedPayload = decodeSchemaBytes(sigDef._payloadSchema, plainPayload);

  return Object.freeze({
    kind: "SIGNAL_RECEIVED" as const,
    signal: sigDef.name,
    payload: decodedPayload,
    ...(sig.matchKey !== null ? { matchKey: sig.matchKey } : {}),
    sentAt: microsToDate(sig.sentAt),
    _signalSeq: sig.signalSeq,
    _rawPayload: sig.payload,
    _dedupDigest: sig.dedupDigest,
    _replySchema: sigDef._replySchema,
  });
}

// ---- Refusal decoders for durable context wire answers ----

function decodeCtxSignalRefusal(
  ref: CtxSignalAnsRefusedRefusal,
  call: CallName,
):
  | RunNotFound
  | RunDroppedByRetention
  | RunNotFoundMayStillCommit
  | RunOfAnotherDefinition
  | SignalRefusedWorkflowRunEnding
  | SignalRefusedWorkflowRunEnded
  | SignalBufferFull
  | SignalDedupKeyConflict
  | InvalidCall {
  const subject = makeSubject(call);

  if (ref.kind === "absent") {
    return makeAbsentRefusal(ref.reason, call);
  }

  const sig = ref.refusal;

  switch (sig.kind) {
    case "run_ending":
      return {
        ok: false,
        kind: "SIGNAL_REFUSED_WORKFLOW_RUN_ENDING",
        code: "SIGNAL_REFUSED_WORKFLOW_RUN_ENDING",
        retry: "NEVER",
        subject,
        detail: "workflow run ending",
      };
    case "run_ended":
      return {
        ok: false,
        kind: "SIGNAL_REFUSED_WORKFLOW_RUN_ENDED",
        code: "SIGNAL_REFUSED_WORKFLOW_RUN_ENDED",
        retry: "NEVER",
        subject,
        detail: "workflow run ended",
      };
    case "run_of_another_definition":
      return {
        ok: false,
        kind: "RUN_OF_ANOTHER_DEFINITION",
        code: "RUN_OF_ANOTHER_DEFINITION",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail: "run belongs to another workflow definition",
        found: { kind: "WORKFLOW", name: "" },
      };
    case "not_declared":
      return makeInvalidCall("SIGNAL_NOT_DECLARED", call, "signal not declared on target workflow", "payload");
    case "buffer_full":
      return {
        ok: false,
        kind: "SIGNAL_BUFFER_FULL",
        code: "SIGNAL_BUFFER_FULL",
        retry: "AFTER_TARGET_STATE_CHANGE",
        subject,
        detail: "signal buffer full",
        bufferLimit: sig.bufferLimit,
      };
    case "dedup_key_conflict":
      return {
        ok: false,
        kind: "SIGNAL_DEDUP_KEY_CONFLICT",
        code: "SIGNAL_DEDUP_KEY_CONFLICT",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail: "signal dedup key conflict",
        firstSentAt: microsToDate(sig.firstSentAt),
      };
    case "payload_over_limit":
      return makeInvalidCall(
        "VALUE_TOO_LARGE",
        call,
        `signal payload ${sig.storedBytes} bytes exceeds limit ${sig.limitBytes}`,
        "payload",
      );
  }
}

function decodeCtxSignalOrStartRefusal(
  ref: CtxSignalOrStartAnsRefusedRefusal,
  runLimit: RunLimitInternal | undefined,
):
  | KeyConflict
  | KeyRunEnding
  | KeyRunEndedInsideWindow
  | KeyRunEndedKeyKeptForever
  | RunLimitFull
  | SignalBufferFull
  | SignalDedupKeyConflict
  | InvalidCall {
  const subject = makeSubject("SIGNAL_OR_START");

  switch (ref.kind) {
    case "key_run_ending":
      return {
        ok: false,
        kind: "KEY_RUN_ENDING",
        code: "KEY_RUN_ENDING",
        retry: "AFTER_TARGET_STATE_CHANGE",
        subject,
        detail: "key run ending",
        run: makeWorkflowRunIdFromUuid(ref.workflowRunId),
      };
    case "key_run_ended_inside_window": {
      const endedRun = makeWorkflowRunIdFromUuid(ref.workflowRunId);

      if (ref.windowEndsAt === null) {
        return {
          ok: false,
          kind: "KEY_RUN_ENDED_KEY_KEPT_FOREVER",
          code: "KEY_RUN_ENDED_KEY_KEPT_FOREVER",
          retry: "AFTER_CALL_CHANGE",
          subject,
          detail: "key kept forever",
          endedRun,
        };
      }

      return {
        ok: false,
        kind: "KEY_RUN_ENDED_INSIDE_WINDOW",
        code: "KEY_RUN_ENDED_INSIDE_WINDOW",
        retry: "AFTER_TARGET_STATE_CHANGE",
        subject,
        detail: "key ended inside window",
        endedRun,
        windowEndsAt: microsToDate(ref.windowEndsAt),
      };
    }

    case "signal": {
      const sig = ref.refusal;

      switch (sig.kind) {
        case "buffer_full":
          return {
            ok: false,
            kind: "SIGNAL_BUFFER_FULL",
            code: "SIGNAL_BUFFER_FULL",
            retry: "AFTER_TARGET_STATE_CHANGE",
            subject,
            detail: "signal buffer full",
            bufferLimit: sig.bufferLimit,
          };
        case "dedup_key_conflict":
          return {
            ok: false,
            kind: "SIGNAL_DEDUP_KEY_CONFLICT",
            code: "SIGNAL_DEDUP_KEY_CONFLICT",
            retry: "AFTER_CALL_CHANGE",
            subject,
            detail: "signal dedup key conflict",
            firstSentAt: microsToDate(sig.firstSentAt),
          };
        case "not_declared":
          return makeInvalidCall("SIGNAL_NOT_DECLARED", "SIGNAL_OR_START", "signal not declared", "payload");
        case "payload_over_limit":
          return makeInvalidCall(
            "VALUE_TOO_LARGE",
            "SIGNAL_OR_START",
            `signal payload ${sig.storedBytes} bytes exceeds limit ${sig.limitBytes}`,
            "payload",
          );
        case "run_ended":
        case "run_ending":
        case "run_of_another_definition":
          return makeInvalidCall("PAYLOAD_REFUSED", "SIGNAL_OR_START", `signal refused: ${sig.kind}`, "payload");
      }
    }

    case "start": {
      const st = ref.refusal;

      switch (st.kind) {
        case "key_conflict":
          return {
            ok: false,
            kind: "KEY_CONFLICT",
            code: "KEY_CONFLICT",
            retry: "AFTER_CALL_CHANGE",
            subject,
            detail: "key conflict",
            existing: makeWorkflowRunIdFromUuid(st.existingRunId),
          };
        case "run_limit_full":
          return {
            ok: false,
            kind: "RUN_LIMIT_FULL",
            code: "RUN_LIMIT_FULL",
            retry: "AFTER_TARGET_STATE_CHANGE",
            subject,
            detail: "run limit full",
            limit: runLimit !== undefined ? extractRunLimitName(runLimit) : "",
            maxOpen: runLimit?._initialMaxOpen ?? 0,
          };
        case "input_refused":
          return makeInvalidCall("INPUT_REFUSED", "SIGNAL_OR_START", st.cause, "input");
      }
    }
  }
}

function decodeCtxWorkflowCommandRefusal(
  ref: CtxCommandWorkflowRunAnsRefusedRefusal,
  call: CallName,
):
  | CommandNotAllowedInState
  | RunAlreadyEnded
  | NotQuarantined
  | QuarantineNotCurrent
  | CommandOnOwnRun
  | RunDroppedByRetention
  | VersionMoveOfGraphRun
  | VersionMoveChangesRunLimit
  | VersionMoveDropsBufferedSignal
  | InvalidCall {
  const subject = makeSubject(call);

  switch (ref.kind) {
    case "not_allowed_in_state":
      return {
        ok: false,
        kind: "COMMAND_NOT_ALLOWED_IN_STATE",
        code: "COMMAND_NOT_ALLOWED_IN_STATE",
        retry: "AFTER_TARGET_STATE_CHANGE",
        subject,
        detail: `not allowed in ${ref.state}`,
        state: mapWfWireStateCode(ref.state),
      };
    case "run_already_ended":
      return {
        ok: false,
        kind: "RUN_ALREADY_ENDED",
        code: "RUN_ALREADY_ENDED",
        retry: "NEVER",
        subject,
        detail: "workflow run already ended",
        end: mapWfWireStateToEndKind(ref.state),
        endedAt: microsToDate(ref.endedAt),
      };
    case "not_quarantined":
      return {
        ok: false,
        kind: "NOT_QUARANTINED",
        code: "NOT_QUARANTINED",
        retry: "NEVER",
        subject,
        detail: "workflow run is not quarantined",
      };
    case "quarantine_not_current":
      return {
        ok: false,
        kind: "QUARANTINE_NOT_CURRENT",
        code: "QUARANTINE_NOT_CURRENT",
        retry: "NEVER",
        subject,
        detail: "quarantine id is not current",
        current: makeQuarantineIdFromParts(ref.current),
      };
    case "command_on_own_run":
      return {
        ok: false,
        kind: "COMMAND_ON_OWN_RUN",
        code: "COMMAND_ON_OWN_RUN",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail: "command on own run",
      };
    case "request_record_lost_to_retention":
      return {
        ok: false,
        kind: "RUN_DROPPED_BY_RETENTION",
        code: "RUN_DROPPED_BY_RETENTION",
        retry: "NEVER",
        subject,
        detail: "request record lost to retention",
      };
    case "version_move_of_graph_run":
      return {
        ok: false,
        kind: "VERSION_MOVE_OF_GRAPH_RUN",
        code: "VERSION_MOVE_OF_GRAPH_RUN",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail: "graph run cannot move version",
      };
    case "version_not_registered":
      return makeInvalidCall("COUNT_OUT_OF_RANGE", call, `version ${ref.version} is not registered`, "version");
    case "version_move_changes_run_limit":
      return {
        ok: false,
        kind: "VERSION_MOVE_CHANGES_RUN_LIMIT",
        code: "VERSION_MOVE_CHANGES_RUN_LIMIT",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail: "version move changes run limit",
      };
    case "version_move_drops_buffered_signal":
      return {
        ok: false,
        kind: "VERSION_MOVE_DROPS_BUFFERED_SIGNAL",
        code: "VERSION_MOVE_DROPS_BUFFERED_SIGNAL",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail: `version move drops buffered signal ${ref.signal}`,
        signal: ref.signal,
      };
  }
}

// ---- ChangeOf public namespace ----

function makeChangeOfEnd<I, O, E>(
  run: TaskRunRef<I, O, E>,
): WaitMember<
  StepOutcome<O, E> | { readonly ok: false; readonly kind: "RUN_ENDED_VALUE_TOO_LARGE"; readonly end: RunEndKind } | WaitTargetRunsInsideWakeUp | ValueErased | RunNotFound | RunDroppedByRetention | RunNotFoundMayStillCommit | RunOfAnotherDefinition | InvalidCall,
  "ChangeOf"
>;
function makeChangeOfEnd<I, O, E>(
  run: WorkflowRunRef<I, O, E>,
): WaitMember<
  RunEnd<O, E> | { readonly ok: false; readonly kind: "RUN_ENDED_VALUE_TOO_LARGE"; readonly end: RunEndKind } | ValueErased | RunNotFound | RunDroppedByRetention | RunNotFoundMayStillCommit | RunOfAnotherDefinition | InvalidCall,
  "ChangeOf"
>;
function makeChangeOfEnd(
  run: TaskRunRef<unknown, unknown, unknown> | WorkflowRunRef<unknown, unknown, unknown>,
): WaitMember<unknown, "ChangeOf"> {
  const isWf = isWorkflowRunRef(run);

  // SAFETY: declared/system error union matches the validated error payload.
  const def = getRefDefinition(run) as
    | {
        readonly _signature?: {
          readonly output: Schema<unknown>;
          readonly errors?: readonly AnyErrorDefinition[] | undefined;
        };
      }
    | undefined;

  const member: ChangeMemberInternal<unknown> = {
    [brand]: "ChangeOf",
    _waitKind: "CHANGE",
    _changeKind: "END",
    _isWorkflow: isWf,
    _runUuid: isWf ? workflowRunIdToUuid(run.id) : taskRunIdToUuid(run.id),
    _defName: isWf ? getWorkflowRefName(run) : getTaskRefName(run),
    _defVersion: isWf ? getWorkflowRefVersion(run) : 1,
    _retention: getRefRetention(run),
    _schema: def?._signature?.output,
    _declaredErrors: def?._signature?.errors ?? [],
    _isUntyped: getRefIsUntyped(run),
  };

  return Object.freeze(member);
}

/** Wait members on another run; each answers as the matching app wait. */
export const ChangeOf: ChangeOfNamespace = Object.freeze({
  end: makeChangeOfEnd,
  state(
    run: WorkflowRunRef<unknown, unknown, unknown>,
    after?: ChangeToken | undefined,
  ): WaitMember<
    Ok<Seen<WorkflowRunState>> | TokenOfAnotherRun | RunNotFound | RunDroppedByRetention | RunNotFoundMayStillCommit | RunOfAnotherDefinition | InvalidCall,
    "ChangeOf"
  > {
    const member: ChangeMemberInternal<
      Ok<Seen<WorkflowRunState>> | TokenOfAnotherRun | RunNotFound | RunDroppedByRetention | RunNotFoundMayStillCommit | RunOfAnotherDefinition | InvalidCall
    > = {
      [brand]: "ChangeOf",
      _waitKind: "CHANGE",
      _changeKind: "STATE",
      _isWorkflow: true,
      _runUuid: workflowRunIdToUuid(run.id),
      _defName: getWorkflowRefName(run),
      _defVersion: getWorkflowRefVersion(run),
      _retention: getRefRetention(run),
      _declaredErrors: [],
      _isUntyped: getRefIsUntyped(run),
      _after: after,
    };

    return Object.freeze(member);
  },
  published<V>(
    run: TaskRunRef<unknown, unknown, unknown> | WorkflowRunRef<unknown, unknown, unknown>,
    published: PublishedValue<V>,
    after?: ChangeToken | undefined,
  ): WaitMember<
    Ok<Seen<V>> | TokenOfAnotherRun | WaitTargetRunsInsideWakeUp | ValueErased | RunNotFound | RunDroppedByRetention | RunNotFoundMayStillCommit | RunOfAnotherDefinition | InvalidCall,
    "ChangeOf"
  > {
    const isWf = isWorkflowRunRef(run);
    // SAFETY: public branded handle was constructed by this package with its internal metadata.
    const pub = published as PublishedValueInternal<V>;

    const member: ChangeMemberInternal<
      Ok<Seen<V>> | TokenOfAnotherRun | WaitTargetRunsInsideWakeUp | ValueErased | RunNotFound | RunDroppedByRetention | RunNotFoundMayStillCommit | RunOfAnotherDefinition | InvalidCall
    > = {
      [brand]: "ChangeOf",
      _waitKind: "CHANGE",
      _changeKind: "PUBLISHED",
      _isWorkflow: isWf,
      _runUuid: isWf ? workflowRunIdToUuid(run.id) : taskRunIdToUuid(run.id),
      _defName: isWf ? getWorkflowRefName(run) : getTaskRefName(run),
      _defVersion: isWf ? getWorkflowRefVersion(run) : 1,
      _retention: getRefRetention(run),
      _publishedName: pub.name,
      _schema: /* SAFETY: schema runtime validator guarantees the value conforms to the declared type. */ pub._schema as Schema<unknown>,
      _declaredErrors: [],
      _isUntyped: false,
      _after: after,
    };

    return Object.freeze(member);
  },
  reply<R>(
    sent: SignalAwaitingReply<R>,
  ): WaitMember<Ok<R> | ReplyNotComing | RunDroppedByRetention | ValueErased, "ChangeOf"> {
    // SAFETY: public branded handle was constructed by this package with its internal metadata.
    const internal = sent as SignalAwaitingReplyInternal<R>;

    const member: ChangeMemberInternal<Ok<R> | ReplyNotComing | RunDroppedByRetention | ValueErased> = {
      [brand]: "ChangeOf",
      _waitKind: "CHANGE",
      _changeKind: "REPLY",
      _isWorkflow: true,
      _runUuid: workflowRunIdToUuid(internal.run),
      _defName: "",
      _defVersion: 1,
      _retention: internal._retention,
      _schema: /* SAFETY: schema runtime validator guarantees the value conforms to the declared type. */ internal._replySchema as Schema<unknown> | undefined,
      _declaredErrors: [],
      _isUntyped: internal._replySchema === undefined,
      _sent: /* SAFETY: public branded handle was constructed by this package with its internal metadata. */ internal as SignalAwaitingReplyInternal<unknown>,
    };

    return Object.freeze(member);
  },
});

// ---- WorkflowContext implementation ----

class DurableWorkflowContext implements WorkflowContext {
  readonly #native: NativeCoreDurableContext;
  readonly #valueCodec: ValueCodec | undefined;
  readonly #origin: Origin;
  readonly #rootOrigin: Origin;
  readonly #workflowName: string;

  constructor(nativeCtx: NativeCoreDurableContext, valueCodec: ValueCodec | undefined, workflowName: string) {
    this.#native = nativeCtx;
    this.#valueCodec = valueCodec;
    this.#workflowName = workflowName;
    const meta = unwrapSync("CoreDurableContext.metadata", () => nativeCtx.metadata());
    this.#origin = parseOriginJson(meta.originJson);
    this.#rootOrigin = parseOriginJson(meta.rootOriginJson);
  }

  async #dispatch<T>(
    call: WireCall,
    decode: (meta: Uint8Array, values: Uint8Array) => T,
    callName: CallName,
    allowInvalidCall: true,
  ): Promise<T | InvalidCall>;
  async #dispatch<T>(
    call: WireCall,
    decode: (meta: Uint8Array, values: Uint8Array) => T,
    callName: CallName,
    allowInvalidCall?: false,
  ): Promise<T>;
  async #dispatch<T>(
    call: WireCall,
    decode: (meta: Uint8Array, values: Uint8Array) => T,
    callName: CallName,
    allowInvalidCall = false,
  ): Promise<T | InvalidCall> {
    const reply: NativeWireReply = await unwrapAsync("CoreDurableContext.dispatchWire", () =>
      this.#native.dispatchWire(call.meta, call.values),
    );

    if (!reply.answered) {
      // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
      return handleUnanswered(reply.meta, callName, allowInvalidCall) as InvalidCall;
    }

    return decode(reply.meta, reply.values);
  }

  #makePending<A>(
    ans: CtxStartStepAns | CtxStartChildAns,
    outputSchema: Schema<unknown>,
    declaredErrors: readonly AnyErrorDefinition[],
  ): PendingInternal<A> {
    const pending: PendingInternal<A> = {
      [brand]: "Pending",
      step: ans.stepSeq,
      _waitKind: "PENDING",
      _stepSeq: ans.stepSeq,
      _handleKind: ans.kind,
      _taskRunId: ans.taskRunId,
      _childWorkflowRunId: ans.childWorkflowRunId,
      _outputSchema: outputSchema,
      _declaredErrors: declaredErrors,
      await: async (): Promise<A> => {
        const call = encodeCtxAwaitStep({
          handle: {
            stepSeq: ans.stepSeq,
            kind: ans.kind,
            taskRunId: ans.taskRunId,
            childWorkflowRunId: ans.childWorkflowRunId,
          },
        });

        const decoded = await this.#dispatch(call, decodeCtxAwaitStepAnswer, "WAIT");

        const codecRoot =
          ans.taskRunId !== null
            ? makeTaskRunIdFromUuid(ans.taskRunId)
            : ans.childWorkflowRunId !== null
              ? makeWorkflowRunIdFromUuid(ans.childWorkflowRunId)
              : undefined;

        // SAFETY: declared/system error union matches the validated error payload.
        return decodeStepOutcome(decoded, outputSchema, declaredErrors, this.#valueCodec, codecRoot) as A;
      },
    };

    return Object.freeze(pending);
  }

  async runStep<I, O, E>(
    task: TaskDefinition<I, O, E>,
    input: NoInfer<I>,
    options?: {
      readonly deadline?: Deadline | undefined;
      readonly priority?: number | undefined;
      readonly endHooks?: readonly EndHook<StepEndHookInput<NoInfer<I>, NoInfer<O>, NoInfer<E>>>[] | undefined;
    },
  ): Promise<StepOutcome<O, E>> {
    // SAFETY: public branded handle was constructed by this package with its internal metadata.
    const def = task as TaskDefinitionInternal<I, O, E>;
    const plainInput = encodeSchemaBytes(def._signature.input, input);

    const call = encodeCtxRunStep({
      taskName: def.name,
      plainInput,
      queueOverride: null,
      priorityOverride: options?.priority ?? null,
      maxAttempts: def._maxAttempts,
      limitKeyText: limitKeyBytes(def._runLimit, input),
      endHooks: encodeEndHooks(options?.endHooks),
      deadline: encodeStepDeadline(options?.deadline),
    });

    const ans = await this.#dispatch(call, decodeCtxRunStepAnswer, "SEND");

    return decodeStepOutcome<O, E>(
      ans,
      def._signature.output,
      def._signature.errors ?? [],
      this.#valueCodec,
      undefined,
    );
  }

  async startStep<I, O, E>(
    task: TaskDefinition<I, O, E>,
    input: NoInfer<I>,
    options?: {
      readonly deadline?: Deadline | undefined;
      readonly priority?: number | undefined;
      readonly endHooks?: readonly EndHook<StepEndHookInput<NoInfer<I>, NoInfer<O>, NoInfer<E>>>[] | undefined;
    },
  ): Promise<Pending<StepOutcome<O, E>>> {
    // SAFETY: public branded handle was constructed by this package with its internal metadata.
    const def = task as TaskDefinitionInternal<I, O, E>;
    const plainInput = encodeSchemaBytes(def._signature.input, input);

    const call = encodeCtxStartStep({
      taskName: def.name,
      plainInput,
      queueOverride: null,
      priorityOverride: options?.priority ?? null,
      maxAttempts: def._maxAttempts,
      limitKeyText: limitKeyBytes(def._runLimit, input),
      endHooks: encodeEndHooks(options?.endHooks),
      deadline: encodeStepDeadline(options?.deadline),
    });

    const ans = await this.#dispatch(call, decodeCtxStartStepAnswer, "SEND");

    return this.#makePending<StepOutcome<O, E>>(
      ans,
      // SAFETY: schema runtime validator guarantees the value conforms to the declared type.
      def._signature.output as Schema<unknown>,
      def._signature.errors ?? [],
    );
  }

  async runInlineStep<I, O, E>(
    task: TaskDefinition<I, O, E>,
    input: NoInfer<I>,
    options?: {
      readonly endHooks?: readonly EndHook<StepEndHookInput<NoInfer<I>, NoInfer<O>, NoInfer<E>>>[] | undefined;
    },
  ): Promise<StepOutcome<O, E>> {
    // SAFETY: public branded handle was constructed by this package with its internal metadata.
    const def = task as TaskDefinitionInternal<I, O, E>;
    const plainInput = encodeSchemaBytes(def._signature.input, input);

    const call = encodeCtxRunInlineStep({
      taskName: def.name,
      plainInput,
      config: {
        retry: { kind: "no_retry" },
        attemptTimeout: durationToMicros(def._timeout),
        storedValueLimit: CLUSTER_STORED_VALUE_LIMIT_BYTES,
      },
      endHooks: encodeEndHooks(options?.endHooks),
    });

    const ans = await this.#dispatch(call, decodeCtxRunInlineStepAnswer, "SEND");

    return decodeStepOutcome<O, E>(
      ans,
      def._signature.output,
      def._signature.errors ?? [],
      this.#valueCodec,
      undefined,
    );
  }

  async runDatabaseStep<I, O, E>(
    task: DatabaseStepTaskDefinition<I, O, E>,
    input: NoInfer<I>,
    options?: {
      readonly endHooks?: readonly EndHook<StepEndHookInput<NoInfer<I>, NoInfer<O>, NoInfer<E>>>[] | undefined;
    },
  ): Promise<StepOutcome<O, E>> {
    // SAFETY: public branded handle was constructed by this package with its internal metadata.
    const def = task as DatabaseStepTaskDefinitionInternal<I, O, E>;
    const plainInput = encodeSchemaBytes(def._signature.input, input);

    const call = encodeCtxRunDatabaseStep({
      taskName: def.name,
      plainInput,
      config: {
        retry: { kind: "no_retry" },
        stepTimeout: durationToMicros(def._timeout),
        storedValueLimit: CLUSTER_STORED_VALUE_LIMIT_BYTES,
      },
      endHooks: encodeEndHooks(options?.endHooks),
    });

    const ans = await this.#dispatch(call, decodeCtxRunDatabaseStepAnswer, "SEND");

    return decodeStepOutcome<O, E>(
      ans,
      def._signature.output,
      def._signature.errors ?? [],
      this.#valueCodec,
      undefined,
    );
  }

  async runChild<I, O, E>(
    workflow: WorkflowDefinition<I, O, E>,
    input: NoInfer<I>,
    options?: {
      readonly deadline?: Duration | undefined;
      readonly priority?: number | undefined;
      readonly endHooks?:
        | readonly EndHook<StepEndHookInput<NoInfer<I>, NoInfer<O>, NoInfer<E> | EndJoinNotMet>>[]
        | undefined;
    },
  ): Promise<RunEnd<O, E>> {
    // SAFETY: runtime check and wire contract guarantee this narrowed type.
    const def = workflow as unknown as AnyWorkflowDefInternal;
    const plainInput = encodeSchemaBytes(def._signature.input, input);

    const call = encodeCtxRunChild({
      workflowName: def.name,
      version: def.version,
      plainInput,
      priorityOverride: options?.priority ?? null,
      whenParentEnds: "CANCEL",
      limitKeyText: limitKeyBytes(def._runLimit, input),
      endHooks: encodeEndHooks(options?.endHooks),
      deadline:
        options?.deadline !== undefined
          ? { kind: "after_due", duration: durationToMicros(options.deadline) }
          : { kind: "of_version" },
    });

    const ans = await this.#dispatch(call, decodeCtxRunChildAnswer, "START");

    return decodeStepOutcome<O, E>(
      ans,
      // SAFETY: schema runtime validator guarantees the value conforms to the declared type.
      def._signature.output as Schema<O>,
      def._signature.errors ?? [],
      this.#valueCodec,
      undefined,
    );
  }

  async startChild<I, O, E>(
    workflow: WorkflowDefinition<I, O, E>,
    input: NoInfer<I>,
    options: {
      readonly whenParentEnds: ChildAtParentEnd;
      readonly deadline?: Duration | undefined;
      readonly priority?: number | undefined;
      readonly endHooks?:
        | readonly EndHook<StepEndHookInput<NoInfer<I>, NoInfer<O>, NoInfer<E> | EndJoinNotMet>>[]
        | undefined;
    },
  ): Promise<Pending<RunEnd<O, E>>> {
    // SAFETY: runtime check and wire contract guarantee this narrowed type.
    const def = workflow as unknown as AnyWorkflowDefInternal;
    const plainInput = encodeSchemaBytes(def._signature.input, input);

    const call = encodeCtxStartChild({
      workflowName: def.name,
      version: def.version,
      plainInput,
      priorityOverride: options.priority ?? null,
      whenParentEnds: options.whenParentEnds,
      limitKeyText: limitKeyBytes(def._runLimit, input),
      endHooks: encodeEndHooks(options.endHooks),
      deadline:
        options.deadline !== undefined
          ? { kind: "after_due", duration: durationToMicros(options.deadline) }
          : { kind: "of_version" },
    });

    const ans = await this.#dispatch(call, decodeCtxStartChildAnswer, "START");

    return this.#makePending<RunEnd<O, E>>(
      ans,
      // SAFETY: schema runtime validator guarantees the value conforms to the declared type.
      def._signature.output as Schema<unknown>,
      def._signature.errors ?? [],
    );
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
  ): Promise<Ok<Sent<TaskRunRef<I, O, E>>> | RunLimitFull | InvalidCall>;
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
  ): Promise<Ok<Sent<TaskRunRef<I, O, E>>> | KeyConflict | RunLimitFull | InvalidCall>;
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
  ): Promise<Ok<Sent<TaskRunRef<I, O, E>>> | KeyConflict | RunLimitFull | InvalidCall> {
    // SAFETY: public branded handle was constructed by this package with its internal metadata.
    const def = task as TaskDefinitionInternal<I, O, E>;
    let plainInput: Uint8Array;

    try {
      plainInput = encodeSchemaBytes(def._signature.input, input);
    } catch (err) {
      if (err instanceof SchemaValidationError) {
        return makeInvalidCall("INPUT_REFUSED", "SEND", err.message, "input");
      }

      throw err;
    }

    const call = encodeCtxSend({
      taskRunId: null,
      taskName: def.name,
      queueOverride: options?.queue?.name ?? null,
      priority: options?.priority ?? def._execution._queue._priority,
      maxAttempts: def._maxAttempts,
      retention: encodeCtxRetention(options?.retention ?? def._retention),
      plainInput,
      due: encodeCtxDue(options?.delay),
      deadline: encodeStepDeadline(options?.deadline),
      once: encodeCtxOnce(options?.key),
      declaredRunLimit: encodeCtxDeclaredLimit(def._runLimit, input),
      trace: null,
      sentAt: null,
    });

    const ans = await this.#dispatch(call, decodeCtxSendAnswer, "SEND", true);

    if ("ok" in ans && ans.ok === false) {
      return ans;
    }

    return this.#decodeSendAns(/* SAFETY: unanswered/refusal branch returned earlier; remaining value matches the wire answer. */ ans as CtxSendAns, task, def._runLimit);
  }

  #decodeSendAns<I, O, E>(
    ans: CtxSendAns,
    task: TaskDefinition<I, O, E>,
    runLimit: RunLimitInternal | undefined,
  ): Ok<Sent<TaskRunRef<I, O, E>>> | KeyConflict | RunLimitFull | InvalidCall {
    switch (ans.kind) {
      case "sent":
        return ok({ run: task.ref(makeTaskRunIdFromUuid(ans.taskRunId)), replayed: false });
      case "key_replayed":
        return ok({ run: task.ref(makeTaskRunIdFromUuid(ans.taskRunId)), replayed: true });
      case "refused": {
        const ref = ans.refusal;

        switch (ref.kind) {
          case "key_conflict":
            return {
              ok: false,
              kind: "KEY_CONFLICT",
              code: "KEY_CONFLICT",
              retry: "AFTER_CALL_CHANGE",
              subject: makeSubject("SEND"),
              detail: "key conflict",
              existing: makeTaskRunIdFromUuid(ref.existingRunId),
            };
          case "run_limit_full":
            return {
              ok: false,
              kind: "RUN_LIMIT_FULL",
              code: "RUN_LIMIT_FULL",
              retry: "AFTER_TARGET_STATE_CHANGE",
              subject: makeSubject("SEND"),
              detail: "run limit full",
              limit: runLimit !== undefined ? extractRunLimitName(runLimit) : "",
              maxOpen: runLimit?._initialMaxOpen ?? 0,
            };
          case "input_refused":
            return makeInvalidCall("INPUT_REFUSED", "SEND", ref.cause, "input");
        }
      }
    }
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
  ): Promise<Ok<Started<WorkflowRunRef<I, O, E>>> | RunLimitFull | InvalidCall>;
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
  ): Promise<Ok<Started<WorkflowRunRef<I, O, E>>> | KeyConflict | RunLimitFull | InvalidCall>;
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
  ): Promise<Ok<Started<WorkflowRunRef<I, O, E>>> | KeyConflict | RunLimitFull | InvalidCall> {
    // SAFETY: runtime check and wire contract guarantee this narrowed type.
    const def = workflow as unknown as AnyWorkflowDefInternal;
    let plainInput: Uint8Array;

    try {
      plainInput = encodeSchemaBytes(def._signature.input, input);
    } catch (err) {
      if (err instanceof SchemaValidationError) {
        return makeInvalidCall("INPUT_REFUSED", "START", err.message, "input");
      }

      throw err;
    }

    const call = encodeCtxStart({
      workflowRunId: null,
      workflowName: def.name,
      version: def.version,
      priorityOverride: options?.priority ?? null,
      retention: encodeCtxRetention(options?.retention ?? def._retention),
      plainInput,
      due: encodeCtxDue(options?.delay),
      deadline:
        options?.deadline !== undefined
          ? { kind: "after_due", duration: durationToMicros(options.deadline) }
          : { kind: "of_version" },
      once: encodeCtxOnce(options?.key),
      declaredRunLimit: encodeCtxDeclaredLimit(def._runLimit, input),
      trace: null,
      startedAt: null,
    });

    const ans = await this.#dispatch(call, decodeCtxStartAnswer, "START", true);

    if ("ok" in ans && ans.ok === false) {
      return ans;
    }

    return this.#decodeStartAns(/* SAFETY: unanswered/refusal branch returned earlier; remaining value matches the wire answer. */ ans as CtxStartAns, workflow, def._runLimit);
  }

  #decodeStartAns<I, O, E>(
    ans: CtxStartAns,
    workflow: WorkflowDefinition<I, O, E>,
    runLimit: RunLimitInternal | undefined,
  ): Ok<Started<WorkflowRunRef<I, O, E>>> | KeyConflict | RunLimitFull | InvalidCall {
    switch (ans.kind) {
      case "started":
        return ok({ run: workflow.ref(makeWorkflowRunIdFromUuid(ans.workflowRunId)), replayed: false });
      case "key_replayed":
        return ok({ run: workflow.ref(makeWorkflowRunIdFromUuid(ans.workflowRunId)), replayed: true });
      case "refused": {
        const ref = ans.refusal;

        switch (ref.kind) {
          case "key_conflict":
            return {
              ok: false,
              kind: "KEY_CONFLICT",
              code: "KEY_CONFLICT",
              retry: "AFTER_CALL_CHANGE",
              subject: makeSubject("START"),
              detail: "key conflict",
              existing: makeWorkflowRunIdFromUuid(ref.existingRunId),
            };
          case "run_limit_full":
            return {
              ok: false,
              kind: "RUN_LIMIT_FULL",
              code: "RUN_LIMIT_FULL",
              retry: "AFTER_TARGET_STATE_CHANGE",
              subject: makeSubject("START"),
              detail: "run limit full",
              limit: runLimit !== undefined ? extractRunLimitName(runLimit) : "",
              maxOpen: runLimit?._initialMaxOpen ?? 0,
            };
          case "input_refused":
            return makeInvalidCall("INPUT_REFUSED", "START", ref.cause, "input");
        }
      }
    }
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

    const call = encodeCtxSignal({
      target: {
        workflowRunId: workflowRunIdToUuid(run.id),
        retention: encodeCtxRetention(getRefRetention(run)),
      },
      expectedWorkflowName: getWorkflowRefName(run),
      signalName: sigDef.name,
      payload: payloadBytes,
      matchKey:
        options?.matchKey !== undefined ? { kind: "key", key: options.matchKey } : { kind: "no_key" },
      dedup:
        options?.dedupKey !== undefined ? { kind: "by_key", key: options.dedupKey } : { kind: "by_request_id" },
      requestId: generateUuidV7(),
    });

    const ans = await this.#dispatch(call, decodeCtxSignalAnswer, "SIGNAL", true);

    if ("ok" in ans && ans.ok === false) {
      return ans;
    }

    // SAFETY: unanswered/refusal branch returned earlier; remaining value matches the wire answer.
    const typedAns = ans as CtxSignalAns;

    if (typedAns.kind === "refused") {
      return decodeCtxSignalRefusal(typedAns.refusal, "SIGNAL");
    }

    const inner = typedAns.answer;

    const delivery: SignalDelivery =
      inner.kind === "duplicate" ? "DUPLICATE" : inner.delivery;

    const buffered: number | null =
      inner.kind === "accepted"
        ? inner.buffered
        : inner.kind === "already_applied"
          ? inner.buffered
          : null;

    const ret = decodeCtxRetention(typedAns.sent.receiver.retention);

    const sigObj = makeSignalSentOrAwaiting(
      run.id,
      delivery,
      buffered,
      inner.signalSeq,
      typedAns.sent.dedupDigest,
      ret,
      sigDef._replySchema,
    );

    return ok(/* SAFETY: runtime check and wire contract guarantee this narrowed type. */ sigObj as [R] extends [never] ? SignalSent : SignalAwaitingReply<R>);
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
  > {
    // SAFETY: runtime check and wire contract guarantee this narrowed type.
    const def = workflow as unknown as AnyWorkflowDefInternal;
    // SAFETY: public branded handle was constructed by this package with its internal metadata.
    const sigDef = signal as SignalDefinitionInternal<N, P, R>;
    let plainInput: Uint8Array;
    let payloadBytes: Uint8Array;

    try {
      plainInput = encodeSchemaBytes(def._signature.input, input);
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

    const call = encodeCtxSignalOrStart({
      start: {
        workflowRunId: null,
        workflowName: def.name,
        version: def.version,
        priorityOverride: options.priority ?? null,
        retention: encodeCtxRetention(options.retention ?? def._retention),
        plainInput,
        due: encodeCtxDue(options.delay),
        deadline:
          options.deadline !== undefined
            ? { kind: "after_due", duration: durationToMicros(options.deadline) }
            : { kind: "of_version" },
        once: encodeCtxOnce(options.key),
        declaredRunLimit: encodeCtxDeclaredLimit(def._runLimit, input),
        trace: null,
        startedAt: null,
      },
      signalName: sigDef.name,
      payload: payloadBytes,
      matchKey:
        options.matchKey !== undefined ? { kind: "key", key: options.matchKey } : { kind: "no_key" },
      dedup:
        options.dedupKey !== undefined ? { kind: "by_key", key: options.dedupKey } : { kind: "by_request_id" },
    });

    const ans = await this.#dispatch(call, decodeCtxSignalOrStartAnswer, "SIGNAL_OR_START", true);

    if ("ok" in ans && ans.ok === false) {
      return ans;
    }

    // SAFETY: unanswered/refusal branch returned earlier; remaining value matches the wire answer.
    const typedAns = ans as CtxSignalOrStartAns;

    if (typedAns.kind === "refused") {
      return decodeCtxSignalOrStartRefusal(typedAns.refusal, def._runLimit);
    }

    if (typedAns.kind === "started_with_signal") {
      const wfId = makeWorkflowRunIdFromUuid(typedAns.workflowRunId);
      const ret = decodeCtxRetention(typedAns.sent.receiver.retention);

      const sigObj = makeSignalSentOrAwaiting(
        wfId,
        typedAns.delivery,
        typedAns.buffered,
        typedAns.signalSeq,
        typedAns.sent.dedupDigest,
        ret,
        sigDef._replySchema,
      );

      return ok({
        run: workflow.ref(wfId),
        started: true,
        signal: /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ sigObj as [R] extends [never] ? SignalSent : SignalAwaitingReply<R>,
      });
    }

    const wfId = makeWorkflowRunIdFromUuid(typedAns.workflowRunId);
    const inner = typedAns.answer;
    const delivery: SignalDelivery = inner.kind === "duplicate" ? "DUPLICATE" : inner.delivery;

    const buffered: number | null =
      inner.kind === "accepted"
        ? inner.buffered
        : inner.kind === "already_applied"
          ? inner.buffered
          : null;

    const ret = decodeCtxRetention(typedAns.sent.receiver.retention);

    const sigObj = makeSignalSentOrAwaiting(
      wfId,
      delivery,
      buffered,
      inner.signalSeq,
      typedAns.sent.dedupDigest,
      ret,
      sigDef._replySchema,
    );

    return ok({
      run: workflow.ref(wfId),
      started: false,
      signal: /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ sigObj as [R] extends [never] ? SignalSent : SignalAwaitingReply<R>,
    });
  }

  state(
    run: TaskRunRef<unknown, unknown, unknown>,
  ): Promise<Ok<TaskRunState> | RunNotFound | RunDroppedByRetention | RunNotFoundMayStillCommit | RunOfAnotherDefinition | InvalidCall>;
  state(
    run: WorkflowRunRef<unknown, unknown, unknown>,
  ): Promise<Ok<WorkflowRunState> | RunNotFound | RunDroppedByRetention | RunNotFoundMayStillCommit | RunOfAnotherDefinition | InvalidCall>;
  async state(
    run: TaskRunRef<unknown, unknown, unknown> | WorkflowRunRef<unknown, unknown, unknown>,
  ): Promise<
    | Ok<TaskRunState>
    | Ok<WorkflowRunState>
    | RunNotFound
    | RunDroppedByRetention
    | RunNotFoundMayStillCommit
    | RunOfAnotherDefinition
    | InvalidCall
  > {
    const isWf = isWorkflowRunRef(run);

    const call = encodeCtxReadOtherRun({
      target: isWf
        ? {
            kind: "workflow_run",
            run: {
              workflowRunId: workflowRunIdToUuid(run.id),
              retention: encodeCtxRetention(getRefRetention(run)),
            },
            workflowName: getWorkflowRefName(run),
          }
        : {
            kind: "task_run",
            run: {
              taskRunId: taskRunIdToUuid(run.id),
              retention: encodeCtxRetention(getRefRetention(run)),
            },
            taskName: getTaskRefName(run),
          },
      what: { kind: "state" },
    });

    const ans = await this.#dispatch(call, decodeCtxReadOtherRunAnswer, "STATE", true);

    if ("ok" in ans && ans.ok === false) {
      return ans;
    }

    // SAFETY: unanswered/refusal branch returned earlier; remaining value matches the wire answer.
    const typedAns = ans as CtxReadOtherRunAns;

    if (typedAns.kind === "refused") {
      if (typedAns.refusal === "RUN_OF_ANOTHER_DEFINITION") {
        return {
          ok: false,
          kind: "RUN_OF_ANOTHER_DEFINITION",
          code: "RUN_OF_ANOTHER_DEFINITION",
          retry: "AFTER_CALL_CHANGE",
          subject: makeSubject("STATE"),
          detail: typedAns.refusal,
          found: { kind: isWf ? "WORKFLOW" : "TASK", name: "" },
        };
      }

      return makeAbsentRefusal(typedAns.refusal, "STATE");
    }

    if (typedAns.kind === "workflow_state") {
      return ok(decodeWorkflowRunState(typedAns.state));
    }

    if (typedAns.kind === "task_state") {
      return ok(decodeTaskRunState(typedAns.state));
    }

    throw new HorsiesDefect("ctx.state", `unexpected state read answer kind ${typedAns.kind}`);
  }

  async published<V>(
    run: TaskRunRef<unknown, unknown, unknown> | WorkflowRunRef<unknown, unknown, unknown>,
    published: PublishedValue<V>,
  ): Promise<
    | Ok<V>
    | NotPublishedYet
    | ValueErased
    | RunNotFound
    | RunDroppedByRetention
    | RunNotFoundMayStillCommit
    | RunOfAnotherDefinition
    | InvalidCall
  > {
    const isWf = isWorkflowRunRef(run);
    // SAFETY: public branded handle was constructed by this package with its internal metadata.
    const pub = published as PublishedValueInternal<V>;

    const call = encodeCtxReadOtherRun({
      target: isWf
        ? {
            kind: "workflow_run",
            run: {
              workflowRunId: workflowRunIdToUuid(run.id),
              retention: encodeCtxRetention(getRefRetention(run)),
            },
            workflowName: getWorkflowRefName(run),
          }
        : {
            kind: "task_run",
            run: {
              taskRunId: taskRunIdToUuid(run.id),
              retention: encodeCtxRetention(getRefRetention(run)),
            },
            taskName: getTaskRefName(run),
          },
      what: { kind: "published_value", valueName: pub.name },
    });

    const ans = await this.#dispatch(call, decodeCtxReadOtherRunAnswer, "PUBLISHED", true);

    if ("ok" in ans && ans.ok === false) {
      return ans;
    }

    // SAFETY: unanswered/refusal branch returned earlier; remaining value matches the wire answer.
    const typedAns = ans as CtxReadOtherRunAns;

    switch (typedAns.kind) {
      case "workflow_published": {
        const unwrapped = unwrapStoredValueBytes(
          typedAns.storedValue,
          this.#valueCodec,
          "PUBLISHED_VALUE",
          makeWorkflowRunIdFromUuid(typedAns.codecRoot),
        );

        if (!unwrapped.ok) {
          return makeValueErased("PUBLISHED", "published value erased by value codec");
        }

        return ok(decodeSchemaBytes(pub._schema, unwrapped.bytes));
      }

      case "task_published": {
        const unwrapped = unwrapStoredValueBytes(
          typedAns.storedValue,
          this.#valueCodec,
          "PUBLISHED_VALUE",
          run.id,
        );

        if (!unwrapped.ok) {
          return makeValueErased("PUBLISHED", "published value erased by value codec");
        }

        return ok(decodeSchemaBytes(pub._schema, unwrapped.bytes));
      }

      case "not_published":
        return { ok: false, kind: "NOT_PUBLISHED_YET" };
      case "refused": {
        if (typedAns.refusal === "RUN_OF_ANOTHER_DEFINITION") {
          return {
            ok: false,
            kind: "RUN_OF_ANOTHER_DEFINITION",
            code: "RUN_OF_ANOTHER_DEFINITION",
            retry: "AFTER_CALL_CHANGE",
            subject: makeSubject("PUBLISHED"),
            detail: typedAns.refusal,
            found: { kind: isWf ? "WORKFLOW" : "TASK", name: "" },
          };
        }

        return makeAbsentRefusal(typedAns.refusal, "PUBLISHED");
      }

      case "task_state":
      case "workflow_state":
        throw new HorsiesDefect("ctx.published", `unexpected published read answer kind ${typedAns.kind}`);
    }
  }

  async publish<V>(published: PublishedValue<V>, value: NoInfer<V>): Promise<Ok<null> | InvalidCall> {
    // SAFETY: public branded handle was constructed by this package with its internal metadata.
    const pub = published as PublishedValueInternal<V>;
    let plainValue: Uint8Array;

    try {
      plainValue = encodeSchemaBytes(pub._schema, value);
    } catch (err) {
      if (err instanceof SchemaValidationError) {
        return makeInvalidCall("INPUT_REFUSED", "PUBLISH", err.message, "value");
      }

      throw err;
    }

    const call = encodeCtxPublish({ name: pub.name, plainValue });
    const ans = await this.#dispatch(call, decodeCtxPublishAnswer, "PUBLISH", true);

    if ("ok" in ans && ans.ok === false) {
      return ans;
    }

    if (ans.kind === "value_too_large") {
      return makeInvalidCall(
        "VALUE_TOO_LARGE",
        "PUBLISH",
        `published value ${ans.storedBytes} bytes exceeds limit ${ans.limitBytes}`,
        "value",
      );
    }

    return ok(null);
  }

  async reply<R>(
    received: SignalReceived<string, unknown, R> &
      ([R] extends [never] ? { readonly "a signal with no reply type has no reply": never } : unknown),
    value: NoInfer<R>,
  ): Promise<Ok<null> | SignalAlreadyReplied> {
    // SAFETY: runtime check and wire contract guarantee this narrowed type.
    const rec = received as unknown as SignalReceivedInternal<string, unknown, R>;

    if (rec._replySchema === undefined) {
      throw new HorsiesDefect("ctx.reply", "signal does not declare a reply schema");
    }

    const plainValue = encodeSchemaBytes(rec._replySchema, value);

    const call = encodeCtxReply({
      received: {
        signalSeq: rec._signalSeq,
        payload: rec._rawPayload,
        matchKey: rec.matchKey ?? null,
        sentAt: dateToMicros(rec.sentAt),
        dedupDigest: rec._dedupDigest,
      },
      plainValue,
    });

    const ans = await this.#dispatch(call, decodeCtxReplyAnswer, "REPLY");

    if (ans.kind === "already_replied") {
      return {
        ok: false,
        kind: "SIGNAL_ALREADY_REPLIED",
        code: "SIGNAL_ALREADY_REPLIED",
        retry: "NEVER",
        subject: makeSubject("REPLY"),
        detail: "signal already replied",
        repliedAt: microsToDate(ans.repliedAtMicros),
      };
    }

    return ok(null);
  }

  async waitFirst<const M extends readonly WaitMember<unknown>[]>(
    members: M & { readonly length: 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 },
    options: { readonly until: Duration | Date },
  ): Promise<(M[number] extends WaitMember<infer A> ? A : never) | TimeReached> {
    const call = encodeCtxWaitFirst({
      members: members.map(encodeWaitFirstMember),
      until: { kind: "bound", target: encodeWaitUntil(options.until) },
    });

    const ans: CtxWaitFirstAns = await this.#dispatch(call, decodeCtxWaitFirstAnswer, "WAIT");

    switch (ans.kind) {
      case "time_reached":
        return { kind: "TIME_REACHED", reachedAt: microsToDate(ans.reachedAt) };
      case "step_ended": {
        // SAFETY: runtime check and wire contract guarantee this narrowed type.
        const pending = members[ans.member] as unknown as PendingInternal<unknown> | undefined;

        if (pending === undefined) {
          throw new HorsiesDefect("ctx.waitFirst", `member index ${ans.member} out of bounds`);
        }

        const codecRoot =
          pending._taskRunId !== null
            ? makeTaskRunIdFromUuid(pending._taskRunId)
            : pending._childWorkflowRunId !== null
              ? makeWorkflowRunIdFromUuid(pending._childWorkflowRunId)
              : undefined;

        // SAFETY: declared/system error union matches the validated error payload.
        return decodeStepOutcome(
          ans.outcome,
          pending._outputSchema,
          pending._declaredErrors,
          this.#valueCodec,
          codecRoot,
        ) as (M[number] extends WaitMember<infer A> ? A : never) | TimeReached;
      }

      case "signal_received": {
        // SAFETY: runtime check and wire contract guarantee this narrowed type.
        const arr = members[ans.member] as unknown as SignalArrivalInternal | undefined;

        if (arr === undefined) {
          throw new HorsiesDefect("ctx.waitFirst", `signal member index ${ans.member} out of bounds`);
        }

        // SAFETY: runtime check and wire contract guarantee this narrowed type.
        return decodeSignalReceived(arr, ans.signal) as unknown as
          | (M[number] extends WaitMember<infer A> ? A : never)
          | TimeReached;
      }

      case "end_requested":
        // SAFETY: runtime check and wire contract guarantee this narrowed type.
        return makeEndRequested(
          ans.requested.requestedAt,
          ans.requested.windowEndsAt,
          ans.requested.reason,
          ans.requested.commandId,
        ) as unknown as (M[number] extends WaitMember<infer A> ? A : never) | TimeReached;
      case "changed": {
        // SAFETY: runtime check and wire contract guarantee this narrowed type.
        const cm = members[ans.member] as unknown as ChangeMemberInternal<unknown> | undefined;

        if (cm === undefined) {
          throw new HorsiesDefect("ctx.waitFirst", `change member index ${ans.member} out of bounds`);
        }

        // SAFETY: unanswered/refusal branch returned earlier; remaining value matches the wire answer.
        return decodeChangeAnswer(ans.answer, cm, this.#valueCodec) as (M[number] extends WaitMember<infer A>
          ? A
          : never) | TimeReached;
      }
    }
  }

  async #runWaitAll(
    members: readonly WaitMember<unknown>[],
    options?: {
      readonly until?: Duration | Date | undefined;
      readonly onSignal?: readonly WaitMember<unknown, "SignalArrival">[] | undefined;
    },
  ): Promise<unknown> {
    const early = options?.onSignal ?? [];

    const call = encodeCtxWaitAll({
      members: members.map(encodeWaitAllMember),
      early: early.map(encodeWaitAllEarly),
      until:
        options?.until !== undefined
          ? { kind: "bound", target: encodeWaitUntil(options.until) }
          : { kind: "no_time_bound" },
    });

    const ans: CtxWaitAllAns = await this.#dispatch(call, decodeCtxWaitAllAnswer, "WAIT");

    switch (ans.kind) {
      case "time_reached": {
        const tr: TimeReached = { kind: "TIME_REACHED", reachedAt: microsToDate(ans.reachedAt) };

        return tr;
      }

      case "early_signal": {
        // SAFETY: runtime check and wire contract guarantee this narrowed type.
        const arr = early[ans.member] as unknown as SignalArrivalInternal | undefined;

        if (arr === undefined) {
          throw new HorsiesDefect("ctx.waitAll", `early signal index ${ans.member} out of bounds`);
        }

        return decodeSignalReceived(arr, ans.signal);
      }

      case "early_end_request":
        return makeEndRequested(
          ans.requested.requestedAt,
          ans.requested.windowEndsAt,
          ans.requested.reason,
          ans.requested.commandId,
        );
      case "all_ended": {
        const results: unknown[] = [];

        for (let i = 0; i < members.length; i += 1) {
          const item = ans.members[i];
          const member = members[i];

          if (item === undefined || member === undefined) {
            throw new HorsiesDefect("ctx.waitAll", `waitAll member count mismatch at index ${i}`);
          }

          if (item.kind === "step") {
            // SAFETY: runtime check and wire contract guarantee this narrowed type.
            const pending = member as unknown as PendingInternal<unknown>;

            const codecRoot =
              pending._taskRunId !== null
                ? makeTaskRunIdFromUuid(pending._taskRunId)
                : pending._childWorkflowRunId !== null
                  ? makeWorkflowRunIdFromUuid(pending._childWorkflowRunId)
                  : undefined;

            results.push(
              decodeStepOutcome(
                item.outcome,
                pending._outputSchema,
                pending._declaredErrors,
                this.#valueCodec,
                codecRoot,
              ),
            );
          } else {
            // SAFETY: runtime check and wire contract guarantee this narrowed type.
            const cm = member as unknown as ChangeMemberInternal<unknown>;

            results.push(decodeChangeAnswer(item.answer, cm, this.#valueCodec));
          }
        }

        return results;
      }
    }
  }

  waitAll<const M extends readonly Pending<unknown>[]>(
    members: M & { readonly length: 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 },
  ): Promise<{ readonly [K in keyof M]: M[K] extends WaitMember<infer A> ? A : never }>;
  waitAll<
    const M extends readonly WaitMember<unknown, "Pending" | "ChangeOf">[],
    const S extends readonly WaitMember<unknown, "SignalArrival">[] = readonly [],
  >(
    members: M & { readonly length: 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 },
    options: {
      readonly until: Duration | Date;
      readonly onSignal?: S | undefined;
    },
  ): Promise<
    | { readonly [K in keyof M]: M[K] extends WaitMember<infer A> ? A : never }
    | (S[number] extends WaitMember<infer A> ? A : never)
    | TimeReached
  >;
  async waitAll(
    members: readonly WaitMember<unknown>[],
    options?: {
      readonly until?: Duration | Date | undefined;
      readonly onSignal?: readonly WaitMember<unknown, "SignalArrival">[] | undefined;
    },
  ): Promise<never> {
    // SAFETY: runtime check and wire contract guarantee this narrowed type.
    return (await this.#runWaitAll(members, options)) as never;
  }

  waitAllList<A>(pending: readonly Pending<A>[]): Promise<readonly A[]>;
  waitAllList<A, const S extends readonly WaitMember<unknown, "SignalArrival">[] = readonly []>(
    members: readonly WaitMember<A, "Pending" | "ChangeOf">[],
    options: {
      readonly until: Duration | Date;
      readonly onSignal?: S | undefined;
    },
  ): Promise<readonly A[] | (S[number] extends WaitMember<infer B> ? B : never) | TimeReached>;
  async waitAllList(
    members: readonly WaitMember<unknown>[],
    options?: {
      readonly until?: Duration | Date | undefined;
      readonly onSignal?: readonly WaitMember<unknown, "SignalArrival">[] | undefined;
    },
  ): Promise<never> {
    // SAFETY: runtime check and wire contract guarantee this narrowed type.
    return (await this.#runWaitAll(members, options)) as never;
  }

  async stopSteps(pending: readonly Pending<unknown>[]): Promise<void> {
    const handles = pending.map((p) => {
      // SAFETY: runtime check and wire contract guarantee this narrowed type.
      const internal = p as unknown as PendingInternal<unknown>;

      return {
        stepSeq: internal._stepSeq,
        kind: internal._handleKind,
        taskRunId: internal._taskRunId,
        childWorkflowRunId: internal._childWorkflowRunId,
      };
    });

    const call = encodeCtxStopSteps({ handles });
    await this.#dispatch(call, decodeCtxStopStepsAnswer, "CANCEL_RUN");
  }

  async sleep(until: Duration | Date): Promise<void> {
    const call = encodeCtxSleep({ target: encodeWaitUntil(until) });
    await this.#dispatch(call, decodeCtxSleepAnswer, "WAIT");
  }

  async record<V>(value: Schema<V>, compute: () => V): Promise<Ok<V> | InvalidCall> {
    const beginCall = encodeCtxRecordBegin({});
    const beginAns = await this.#dispatch(beginCall, decodeCtxRecordBeginAnswer, "WAIT", true);

    if ("ok" in beginAns && beginAns.ok === false) {
      return beginAns;
    }

    // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
    const typedBegin = beginAns as Exclude<typeof beginAns, InvalidCall>;

    if (typedBegin.kind === "recorded") {
      const out = typedBegin.outcome;

      if (out.kind === "succeeded") {
        return ok(decodeSchemaBytes(value, stripPlainHeader(out.output)));
      }

      if (out.kind === "failed" && out.errorCode === "VALUE_TOO_LARGE") {
        return makeInvalidCall("VALUE_TOO_LARGE", "WAIT", out.errorMessage ?? "recorded value too large", "value");
      }

      throw new HorsiesDefect("ctx.record", `recorded step ended unexpectedly: ${out.kind}`);
    }

    let computedVal: V;

    try {
      computedVal = compute();
    } catch (err) {
      const errorType = err instanceof Error ? err.name : typeof err;
      const message = err instanceof Error ? err.message : String(err);

      const finishCall = encodeCtxRecordFinish({
        slot: typedBegin.slot,
        computed: { kind: "raised", errorType, message },
      });

      void (await this.#dispatch(finishCall, decodeCtxRecordFinishAnswer, "WAIT", true));
      throw err;
    }

    let encodedBytes: Uint8Array;

    try {
      encodedBytes = encodeSchemaBytes(value, computedVal);
    } catch (err) {
      if (err instanceof SchemaValidationError) {
        const finishCall = encodeCtxRecordFinish({
          slot: typedBegin.slot,
          computed: { kind: "raised", errorType: err.name, message: err.message },
        });

        void (await this.#dispatch(finishCall, decodeCtxRecordFinishAnswer, "WAIT", true));

        return makeInvalidCall("INPUT_REFUSED", "WAIT", err.message, "value");
      }

      throw err;
    }

    const finishCall = encodeCtxRecordFinish({
      slot: typedBegin.slot,
      computed: { kind: "value", value: encodedBytes },
    });

    const finAns = await this.#dispatch(finishCall, decodeCtxRecordFinishAnswer, "WAIT", true);

    if ("ok" in finAns && finAns.ok === false) {
      return finAns;
    }

    // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
    const typedFin = finAns as Exclude<typeof finAns, InvalidCall>;

    if (typedFin.kind === "succeeded") {
      return ok(decodeSchemaBytes(value, stripPlainHeader(typedFin.output)));
    }

    if (typedFin.kind === "failed" && typedFin.errorCode === "VALUE_TOO_LARGE") {
      return makeInvalidCall("VALUE_TOO_LARGE", "WAIT", typedFin.errorMessage ?? "recorded value too large", "value");
    }

    throw new HorsiesDefect("ctx.record", `record finish ended unexpectedly: ${typedFin.kind}`);
  }

  async now(): Promise<Date> {
    const call = encodeCtxNow({});
    const micros = await this.#dispatch(call, decodeCtxNowAnswer, "DATABASE_TIME");

    return microsToDate(micros);
  }

  async newId(): Promise<string> {
    const call = encodeCtxNewId({});

    return this.#dispatch(call, decodeCtxNewIdAnswer, "START");
  }

  async patchApplies(patch: Patch): Promise<boolean> {
    const call = encodeCtxPatchApplies({ patchId: patch.name });

    return this.#dispatch(call, decodeCtxPatchAppliesAnswer, "START");
  }

  segmentStepsLeft(): number {
    const reply = unwrapSync("CoreDurableContext.segmentStepsLeft", () => this.#native.segmentStepsLeft());

    if (!reply.answered) {
      void handleUnanswered(reply.meta, "START", false);
    }

    return decodeCtxSegmentStepsLeftAnswer(reply.meta, reply.values);
  }

  newSegment<I>(
    workflow: DurableFunctionDefinition<I, unknown, unknown>,
    input: NoInfer<I>,
  ): Ok<NewSegment> | NewSegmentWithOpenSteps {
    // SAFETY: public branded handle was constructed by this package with its internal metadata.
    const def = workflow as DurableFunctionDefinitionInternal<I, unknown, unknown>;

    if (def.name !== this.#workflowName) {
      throw new HorsiesDefect(
        "ctx.newSegment",
        `newSegment names the workflow \`${def.name}\`; a segment continues the workflow \`${this.#workflowName}\` only`,
      );
    }

    const carry = encodeSchemaBytes(def._signature.input, input);
    const call = encodeCtxNewSegment({ carry, targetWorkflow: def.name, targetVersion: def.version });

    const reply = unwrapSync("CoreDurableContext.newSegment", () =>
      this.#native.newSegment(call.meta, call.values),
    );

    if (!reply.answered) {
      // SAFETY: runtime check and wire contract guarantee this narrowed type.
      return handleUnanswered(reply.meta, "START", false, true) as NewSegmentWithOpenSteps;
    }

    const ans = decodeCtxNewSegmentAnswer(reply.meta, reply.values);

    if (ans.kind === "new_segment") {
      return ok(makeNewSegment(ans.carry, ans.targetVersion ?? def.version));
    }

    return ok(makeNewSegment(carry, def.version));
  }

  origin(): Origin {
    return this.#origin;
  }

  rootOrigin(): Origin {
    return this.#rootOrigin;
  }

  // ---- Recorded RunCommands ----

  async #commandWorkflow(
    run: WorkflowRunRef<unknown, unknown, unknown>,
    action: CtxCommandWorkflowRunReqAction,
    reason: string,
    callName: CallName,
  ): Promise<
    | Ok<CommandApplied>
    | Ok<VersionMoveRecorded>
    | RunAlreadyEnded
    | CommandNotAllowedInState
    | NotQuarantined
    | QuarantineNotCurrent
    | VersionMoveOfGraphRun
    | VersionMoveChangesRunLimit
    | VersionMoveDropsBufferedSignal
    | CommandOnOwnRun
    | RunNotFound
    | RunDroppedByRetention
    | RunNotFoundMayStillCommit
    | RunOfAnotherDefinition
    | InvalidCall
  > {
    const call = encodeCtxCommandWorkflowRun({
      target: {
        workflowRunId: workflowRunIdToUuid(run.id),
        retention: encodeCtxRetention(getRefRetention(run)),
      },
      action,
      reason,
    });

    const ans = await this.#dispatch(call, decodeCtxCommandWorkflowRunAnswer, callName, true);

    if ("ok" in ans && ans.ok === false) {
      return ans;
    }

    // SAFETY: unanswered/refusal branch returned earlier; remaining value matches the wire answer.
    const typedAns = ans as CtxCommandWorkflowRunAns;

    switch (typedAns.kind) {
      case "answered": {
        const inner = typedAns.answer;

        switch (inner.kind) {
          case "applied":
          case "already_applied":
            return ok<CommandApplied>({
              kind: "COMMAND_COMMITTED",
              appliedAt: microsToDate(inner.appliedAt),
            });
          case "already_in_target_state":
            return ok<CommandApplied>({ kind: "COMMAND_ALREADY_IN_TARGET_STATE" });
          case "version_move_recorded":
            return ok<VersionMoveRecorded>({ version: inner.version });
        }
      }

      case "absent":
        return makeAbsentRefusal(typedAns.reason, callName);
      case "refused":
        return decodeCtxWorkflowCommandRefusal(typedAns.refusal, callName);
    }
  }

  cancel(
    run: TaskRunRef<unknown, unknown, unknown>,
    options: { readonly reason: string; readonly scope: CancelScope },
  ): Promise<
    | Ok<CommandApplied>
    | RunAlreadyEnded
    | CancelRefusedTaskRunning
    | TaskRunIsStepOfWorkflowRun
    | CommandOnOwnRun
    | RunNotFound
    | RunDroppedByRetention
    | RunNotFoundMayStillCommit
    | RunOfAnotherDefinition
    | InvalidCall
  >;
  cancel(
    run: WorkflowRunRef<unknown, unknown, unknown>,
    options: { readonly reason: string; readonly runningSteps: RunningSteps },
  ): Promise<
    | Ok<CommandApplied>
    | RunAlreadyEnded
    | CommandNotAllowedInState
    | CommandOnOwnRun
    | RunNotFound
    | RunDroppedByRetention
    | RunNotFoundMayStillCommit
    | RunOfAnotherDefinition
    | InvalidCall
  >;
  async cancel(
    run: TaskRunRef<unknown, unknown, unknown> | WorkflowRunRef<unknown, unknown, unknown>,
    options: {
      readonly reason: string;
      readonly scope?: CancelScope | undefined;
      readonly runningSteps?: RunningSteps | undefined;
    },
  ): Promise<
    | Ok<CommandApplied>
    | RunAlreadyEnded
    | CancelRefusedTaskRunning
    | TaskRunIsStepOfWorkflowRun
    | CommandNotAllowedInState
    | CommandOnOwnRun
    | RunNotFound
    | RunDroppedByRetention
    | RunNotFoundMayStillCommit
    | RunOfAnotherDefinition
    | InvalidCall
  > {
    if (isWorkflowRunRef(run)) {
      const res = await this.#commandWorkflow(
        run,
        {
          kind: "cancel",
          runningSteps: mapRunningStepsToWire(options.runningSteps ?? "STOP_RUNNING_STEPS"),
        },
        options.reason,
        "CANCEL_RUN",
      );

      // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
      return res as
        | Ok<CommandApplied>
        | RunAlreadyEnded
        | CommandNotAllowedInState
        | CommandOnOwnRun
        | RunNotFound
        | RunDroppedByRetention
        | RunNotFoundMayStillCommit
        | RunOfAnotherDefinition
        | InvalidCall;
    }

    const call = encodeCtxCancelTaskRun({
      target: {
        taskRunId: taskRunIdToUuid(run.id),
        retention: encodeCtxRetention(getRefRetention(run)),
      },
      scope: options.scope ?? "STOP_IF_RUNNING",
      reason: options.reason,
    });

    const ans = await this.#dispatch(call, decodeCtxCancelTaskRunAnswer, "CANCEL_RUN", true);

    if ("ok" in ans && ans.ok === false) {
      return ans;
    }

    // SAFETY: unanswered/refusal branch returned earlier; remaining value matches the wire answer.
    const typedAns = ans as CtxCancelTaskRunAns;
    const subject = makeSubject("CANCEL_RUN");

    switch (typedAns.kind) {
      case "applied":
        return ok({ kind: "COMMAND_COMMITTED", appliedAt: microsToDate(typedAns.appliedAt) });
      case "already_cancelling":
        return ok({ kind: "COMMAND_ALREADY_IN_TARGET_STATE" });
      case "already_ended":
        return {
          ok: false,
          kind: "RUN_ALREADY_ENDED",
          code: "RUN_ALREADY_ENDED",
          retry: "NEVER",
          subject,
          detail: "task run already ended",
          end: typedAns.outcome,
          endedAt: microsToDate(typedAns.endedAt),
        };
      case "refused_task_running":
        return {
          ok: false,
          kind: "CANCEL_REFUSED_TASK_RUNNING",
          code: "CANCEL_REFUSED_TASK_RUNNING",
          retry: "AFTER_TARGET_STATE_CHANGE",
          subject,
          detail: "task is running",
        };
      case "task_run_is_step_of_workflow_run":
        return {
          ok: false,
          kind: "TASK_RUN_IS_STEP_OF_WORKFLOW_RUN",
          code: "TASK_RUN_IS_STEP_OF_WORKFLOW_RUN",
          retry: "AFTER_CALL_CHANGE",
          subject,
          detail: "task run is a step of a workflow run",
          workflowRun: makeWorkflowRunIdFromUuid(typedAns.workflowRunId),
        };
      case "absent":
        return {
          ok: false,
          kind: "RUN_NOT_FOUND",
          code: "RUN_NOT_FOUND",
          retry: "NEVER",
          subject,
          detail: "task run not found",
        };
    }
  }

  async pause(
    run: WorkflowRunRef<unknown, unknown, unknown>,
    options: { readonly reason: string },
  ): Promise<
    | Ok<CommandApplied>
    | RunAlreadyEnded
    | CommandNotAllowedInState
    | CommandOnOwnRun
    | RunNotFound
    | RunDroppedByRetention
    | RunNotFoundMayStillCommit
    | RunOfAnotherDefinition
    | InvalidCall
  > {
    // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
    return (await this.#commandWorkflow(
      run,
      { kind: "pause" },
      options.reason,
      "PAUSE_WORKFLOW_RUN",
    )) as
      | Ok<CommandApplied>
      | RunAlreadyEnded
      | CommandNotAllowedInState
      | CommandOnOwnRun
      | RunNotFound
      | RunDroppedByRetention
      | RunNotFoundMayStillCommit
      | RunOfAnotherDefinition
      | InvalidCall;
  }

  async resume(
    run: WorkflowRunRef<unknown, unknown, unknown>,
    options: { readonly reason: string },
  ): Promise<
    | Ok<CommandApplied>
    | RunAlreadyEnded
    | CommandNotAllowedInState
    | CommandOnOwnRun
    | RunNotFound
    | RunDroppedByRetention
    | RunNotFoundMayStillCommit
    | RunOfAnotherDefinition
    | InvalidCall
  > {
    // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
    return (await this.#commandWorkflow(
      run,
      { kind: "resume" },
      options.reason,
      "RESUME_WORKFLOW_RUN",
    )) as
      | Ok<CommandApplied>
      | RunAlreadyEnded
      | CommandNotAllowedInState
      | CommandOnOwnRun
      | RunNotFound
      | RunDroppedByRetention
      | RunNotFoundMayStillCommit
      | RunOfAnotherDefinition
      | InvalidCall;
  }

  async unblock(
    run: WorkflowRunRef<unknown, unknown, unknown>,
    options: { readonly reason: string; readonly quarantine: QuarantineId },
  ): Promise<
    | Ok<CommandApplied>
    | RunAlreadyEnded
    | CommandNotAllowedInState
    | NotQuarantined
    | QuarantineNotCurrent
    | CommandOnOwnRun
    | RunNotFound
    | RunDroppedByRetention
    | RunNotFoundMayStillCommit
    | RunOfAnotherDefinition
    | InvalidCall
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

    // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
    return (await this.#commandWorkflow(
      run,
      { kind: "unblock", quarantine: parsed.eventSeq },
      options.reason,
      "UNBLOCK_WORKFLOW_RUN",
    )) as
      | Ok<CommandApplied>
      | RunAlreadyEnded
      | CommandNotAllowedInState
      | NotQuarantined
      | QuarantineNotCurrent
      | CommandOnOwnRun
      | RunNotFound
      | RunDroppedByRetention
      | RunNotFoundMayStillCommit
      | RunOfAnotherDefinition
      | InvalidCall;
  }

  async fail(
    run: WorkflowRunRef<unknown, unknown, unknown>,
    options: { readonly reason: string; readonly runningSteps: RunningSteps },
  ): Promise<
    | Ok<CommandApplied>
    | RunAlreadyEnded
    | CommandNotAllowedInState
    | CommandOnOwnRun
    | RunNotFound
    | RunDroppedByRetention
    | RunNotFoundMayStillCommit
    | RunOfAnotherDefinition
    | InvalidCall
  > {
    // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
    return (await this.#commandWorkflow(
      run,
      { kind: "fail", runningSteps: mapRunningStepsToWire(options.runningSteps) },
      options.reason,
      "FAIL_WORKFLOW_RUN",
    )) as
      | Ok<CommandApplied>
      | RunAlreadyEnded
      | CommandNotAllowedInState
      | CommandOnOwnRun
      | RunNotFound
      | RunDroppedByRetention
      | RunNotFoundMayStillCommit
      | RunOfAnotherDefinition
      | InvalidCall;
  }

  async requestEnd(
    run: WorkflowRunRef<unknown, unknown, unknown>,
    options: { readonly reason: string; readonly window: Duration },
  ): Promise<
    | Ok<EndRequestRecorded>
    | RunAlreadyEnded
    | CommandNotAllowedInState
    | GraphRunRefusesEndRequest
    | CommandOnOwnRun
    | RunNotFound
    | RunDroppedByRetention
    | RunNotFoundMayStillCommit
    | RunOfAnotherDefinition
    | InvalidCall
  > {
    const call = encodeCtxRequestEnd({
      target: {
        workflowRunId: workflowRunIdToUuid(run.id),
        retention: encodeCtxRetention(getRefRetention(run)),
      },
      window: durationToMicros(options.window),
      reason: options.reason,
    });

    const ans = await this.#dispatch(call, decodeCtxRequestEndAnswer, "REQUEST_WORKFLOW_END", true);

    if ("ok" in ans && ans.ok === false) {
      return ans;
    }

    // SAFETY: unanswered/refusal branch returned earlier; remaining value matches the wire answer.
    const typedAns = ans as CtxRequestEndAns;
    const subject = makeSubject("REQUEST_WORKFLOW_END");

    switch (typedAns.kind) {
      case "answered":
        return ok({
          windowEndsAt: microsToDate(typedAns.answer.windowEndsAt),
          earlierRequestKept: typedAns.answer.kind !== "recorded",
        });
      case "absent":
        return makeAbsentRefusal(typedAns.reason, "REQUEST_WORKFLOW_END");
      case "refused": {
        const ref = typedAns.refusal;

        switch (ref.kind) {
          case "graph_run_refuses_end_request":
            return {
              ok: false,
              kind: "GRAPH_RUN_REFUSES_END_REQUEST",
              code: "GRAPH_RUN_REFUSES_END_REQUEST",
              retry: "AFTER_CALL_CHANGE",
              subject,
              detail: "graph run refuses end request",
            };
          case "not_allowed_in_state":
            return {
              ok: false,
              kind: "COMMAND_NOT_ALLOWED_IN_STATE",
              code: "COMMAND_NOT_ALLOWED_IN_STATE",
              retry: "AFTER_TARGET_STATE_CHANGE",
              subject,
              detail: `not allowed in ${ref.state}`,
              state: mapWfWireStateCode(ref.state),
            };
          case "run_already_ended":
            return {
              ok: false,
              kind: "RUN_ALREADY_ENDED",
              code: "RUN_ALREADY_ENDED",
              retry: "NEVER",
              subject,
              detail: "workflow run already ended",
              end: mapWfWireStateToEndKind(ref.state),
              endedAt: microsToDate(ref.endedAt),
            };
          case "command_on_own_run":
            return {
              ok: false,
              kind: "COMMAND_ON_OWN_RUN",
              code: "COMMAND_ON_OWN_RUN",
              retry: "AFTER_CALL_CHANGE",
              subject,
              detail: "command on own run",
            };
          case "request_record_lost_to_retention":
            return {
              ok: false,
              kind: "RUN_DROPPED_BY_RETENTION",
              code: "RUN_DROPPED_BY_RETENTION",
              retry: "NEVER",
              subject,
              detail: "request record lost to retention",
            };
        }
      }
    }
  }

  async moveToVersion(
    run: WorkflowRunRef<unknown, unknown, unknown>,
    options: { readonly reason: string; readonly version: number },
  ): Promise<
    | Ok<VersionMoveRecorded>
    | RunAlreadyEnded
    | CommandNotAllowedInState
    | VersionMoveOfGraphRun
    | VersionMoveChangesRunLimit
    | VersionMoveDropsBufferedSignal
    | CommandOnOwnRun
    | RunNotFound
    | RunDroppedByRetention
    | RunNotFoundMayStillCommit
    | RunOfAnotherDefinition
    | InvalidCall
  > {
    // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
    return (await this.#commandWorkflow(
      run,
      { kind: "move_to_version", version: options.version },
      options.reason,
      "MOVE_WORKFLOW_TO_VERSION",
    )) as
      | Ok<VersionMoveRecorded>
      | RunAlreadyEnded
      | CommandNotAllowedInState
      | VersionMoveOfGraphRun
      | VersionMoveChangesRunLimit
      | VersionMoveDropsBufferedSignal
      | CommandOnOwnRun
      | RunNotFound
      | RunDroppedByRetention
      | RunNotFoundMayStillCommit
      | RunOfAnotherDefinition
      | InvalidCall;
  }
}

/** Build a v9 `WorkflowContext` backed by a native `CoreDurableContext`. */
export function createWorkflowContext(
  nativeCtx: NativeCoreDurableContext,
  options: { readonly valueCodec?: ValueCodec | undefined; readonly workflowName: string },
): WorkflowContext {
  return new DurableWorkflowContext(nativeCtx, options.valueCodec, options.workflowName);
}

// Keep unused type alias referenced cleanly.
export type _ContextWireAlign = _UnusedStepAns;
