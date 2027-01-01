// Durable workflow runtime context (`WorkflowContext`), `ChangeOf` wait-member
// builders, and `PerennialSuspendSignal` internal control-flow exception.

import { isMemberName, NAMED_MEMBER_MAXIMUM, NAMED_MEMBER_MINIMUM } from "../check/member_names.ts";
import { BuiltInCode } from "../_catalog/catalog.ts";
import { BATCH_ITEM_MAXIMUM } from "../_catalog/defaults.ts";
import { callFieldOfWire } from "./call_field.ts";
import { contextTrace } from "./trace_context.ts";
import { runLimitOrRefusal, stepLimitKey } from "./run_limit_key.ts";
import {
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
  decodeCtxStartStepsAnswer,
  decodeCtxStopStepsAnswer,
  decodeCtxUnanswered,
  decodeCtxWaitAllAnswer,
  decodeCtxWaitFirstAnswer,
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
  encodeCtxStartSteps,
  encodeCtxStopSteps,
  encodeCtxWaitAll,
  encodeCtxWaitFirst,
} from "../_catalog/wire_context.ts";
import type {
  CtxAwaitStepAns,
  CtxCommandWorkflowRunAnsAnsweredAnswer,
  CtxCommandWorkflowRunAnsRefusedRefusal,
  CtxCommandWorkflowRunReqAction,
  CtxReadOtherRunAnsRefusedRefusal,
  CtxReadOtherRunAnsTaskPublishedCodecRoot,
  CtxRunChildAns,
  CtxRunDatabaseStepAns,
  CtxRunInlineStepAns,
  CtxRunStepAns,
  CtxSendAnsRefusedRefusalInvalidCall,
  CtxSendReqDeadline,
  CtxSendReqDue,
  CtxSendReqOnce,
  CtxSignalAns,
  CtxSignalAnsRefusedRefusal,
  CtxSignalOrStartAnsRefusedRefusal,
  CtxSignalOrStartAnsRefusedRefusalStartRefusalInvalidCall,
  CtxStartAnsRefusedRefusalInvalidCall,
  CtxStartChildAns,
  CtxStartStepAns,
  CtxStepStatementAns,
  CtxUnansweredReplyFailedError,
  CtxWaitAllAns,
  CtxWaitAllAnsAllEndedMembersItemChangeAnswer,
  CtxWaitAllAnsAllEndedMembersItemChangeAnswerRefusedRefusal,
  CtxWaitAllAnsAllEndedMembersItemStepOutcome,
  CtxWaitAllReqEarlyItem,
  CtxWaitAllReqMembersItem,
  CtxWaitAllReqMembersItemChangeMember,
  CtxWaitFirstAns,
  CtxWaitFirstAnsChangedAnswer,
  CtxWaitFirstAnsChangedAnswerRefusedRefusal,
  CtxWaitFirstAnsChangedAnswerObservedFactTaskEndedFailure,
  CtxWaitFirstAnsChangedAnswerObservedFactWorkflowEndedFailure,
  CtxWaitFirstReqMembersItem,
  CtxWaitFirstReqMembersItemChangeMember,
} from "../_catalog/wire_context.ts";
import type { WireCall } from "../_catalog/wire_common.ts";
import { isThrown, readThrown, thrownText } from "../thrown-facts.ts";
import { getAddon, unwrapAsync, unwrapSync } from "./bridge.ts";
import type { NativeCoreDurableContext, NativeDurableContextMeta, NativeWireReply } from "./bridge.ts";
import type {
  DatabaseStepTaskDefinitionInternal,
  DurableFunctionDefinitionInternal,
  EndHookInternal,
  GraphDefinitionInternal,
  PublishedValueInternal,
  QueueInternal,
  RetentionInternal,
  RunLimitInternal,
  SignalDefinitionInternal,
  TaskDefinitionInternal,
} from "./definitions.ts";
import { DEFAULT_RETENTION_DAYS } from "./definitions.ts";
import {
  changeTokenFacts,
  makePublishedChangeToken,
  makeQuarantineIdFromParts,
  makeStateChangeToken,
  makeTaskRunIdFromUuid,
  makeWorkflowRunIdFromUuid,
  knownTaskName,
  knownWorkflowName,
  runRefFactsOf,
  taskRunIdToUuid,
  UTF8_ENCODER,
  workflowRunIdToUuid,
} from "./ids.ts";
import { startByFact, matchKeyOnWire, onceFact, retentionFact } from "./definitions.ts";
import { PerennialDefect, makeInvalidCall, makeRunAlreadyEnded, requireKeyOfReplay } from "./results.ts";
import { AMONG_KEYS, CANCEL_TASK_KEYS, CANCEL_WORKFLOW_KEYS, CHILD_KEYS, COMMAND_KEYS, FAIL_KEYS, INLINE_STEP_KEYS, KEYED_SEND_KEYS, KEYED_START_KEYS, MOVE_VERSION_KEYS, REQUEST_END_KEYS, SEND_KEYS, SIGNAL_KEYS, SIGNAL_OR_START_KEYS, START_CHILD_KEYS, START_KEYS, STEP_ITEM_KEYS, STEP_KEYS, UNBLOCK_KEYS, WAIT_ALL_KEYS, WAIT_MEMBER_KEYS, requireKnownOptions, unknownOption } from "./option_keys.ts";
import {
  decodeEncodedError,
  decodeEncodedValue,
  decodeSchemaBytes,
  isFailureCodeOfPerennial,
  replySchemaTypeText,
  schemaTypeText,
  encodeSchemaBytes,
  encodeSegmentInput,
  reviveCancelledStep,
  completed,
  notCompleted,
  parseStoredJson,
  reviveFailedStep,
  unwrapStoredValueBytes,
} from "./schema.ts";
import { encodeRefusalCode, schemaFailed, schemaOk } from "./schema.ts";
import { storedStepOptionsText } from "./serialize.ts";
import type { EndedFacts, SchemaResult } from "./schema.ts";
import { brand } from "./types.ts";
import type {
  AlreadyInTargetState,
  AnySignal,
  AnyWorkflowDefinition,
  AnswerOf,
  AnyDurableRunRef,
  AnyTaskRunRef,
  Applied,
  CandidateOptions,
  ChildOptions,
  ChildStepEndReason,
  CommandFaults,
  CommandOptions,
  CommandOutcomeOf,
  CommandReasonOf,
  DeployError,
  DurableChildOutcome,
  DurableRunRef,
  Err,
  FirstOf,
  FirstOfList,
  NamedWaitMembers,
  TwoOrMoreMembers,
  Found,
  GraphChildOutcome,
  GraphDefinition,
  GraphRunRef,
  KeyedSendOptions,
  KeyedStartOptions,
  NotApplied,
  NotSent,
  NotSignaled,
  NotSignaledOrStarted,
  NotStarted,
  RecordedCommandFaults,
  RecordedKeyedSendOutcome,
  RecordedKeyedStartOutcome,
  RecordedPublishedReadOutcome,
  RecordedSendOutcome,
  RecordedSignalOrStartOutcome,
  RecordedSignalOutcome,
  RecordedStartOutcome,
  RecordedStateReadReason,
  RecordedValueInvalid,
  RunCommands,
  RunCommandTargetReason,
  RunEndKind,
  SendOptions,
  SentAnswer,
  MatchKey,
  Unfinished,
  SignalArguments,
  SignalOptions,
  SignalOrStartOptions,
  StartOptions,
  StepItem,
  StepOptions,
  TakesReply,
  WaitMemberCount,
  AnyErrorDefinition,
  AnyRunRef,
  AnyWorkflowRunRef,
  CallName,
  CancelCause,
  CancelRefusedTaskRunning,
  CancelScope,
  ChangeOfApi,
  ChangeToken,
  ChildAtParentEnd,
  ChildPending,
  ChildStepKeptRunning,
  CodecRole,
  CommandNotAllowedInState,
  CommandOnOwnRun,
  DatabaseStepTaskDefinition,
  StartBy,
  DeadlineCause,
  DurableFunctionDefinition,
  Duration,
  EndHook,
  EndJoinNotMet,
  EndRequested,
  EndRunCancelled,
  InvalidCall,
  InvalidCallCode,
  KeyRunEndedInsideWindow,
  KeyRunEndedKeyKeptForever,
  KeyRunEnding,
  NewSegment,
  NewSegmentWithOpenSteps,
  NotRead,
  NotQuarantined,
  Ok,
  Once,
  Origin,
  Patch,
  Pending,
  PublishedValue,
  QuarantineId,
  QuarantineNotCurrent,
  Reason,
  ReasonSubject,
  Retention,
  RunAlreadyEnded,
  RunDroppedByRetention,
  RunDroppedOutsideRetention,
  RunLimitFull,
  RunNotFound,
  RunNotFoundMayStillCommit,
  RunOfAnotherDefinition,
  RunningSteps,
  Schema,
  Seen,
  SignalAwaitingReply,
  SignalBufferFull,
  SignalDedupKeyConflict,
  SignalDefinition,
  SignalDelivery,
  SignalReceived,
  SignalRefusedWorkflowRunEnding,
  SignalSent,
  StepOutcome,
  TaskDefinition,
  TaskRunId,
  TaskRunIsStepOfWorkflowRun,
  TaskRunRef,
  TaskRunFacts,
  TimeReached,
  TokenOfAnotherRun,
  ValueCodec,
  ValueErased,
  VersionMoveChangesRunLimit,
  VersionMoveDropsBufferedSignal,
  WaitMember,
  WaitTargetRunsInsideWakeUp,
  WorkflowContext,
  WorkflowDefinition,
  WorkflowRunId,
  WorkflowRunRef,
  WorkflowRunFacts,
  WorkflowRunStateCode,
} from "./types.ts";
import { makeErr, makeOk, makeOutcome, OutcomeLedger } from "../api/outcomes.ts";
import { firstRefusedArgument } from "./call_arguments.ts";
import { runEndKindOf } from "./end_kind.ts";
import { firstSendOptionRefusal } from "./send_option_checks.ts";
import { firstTextNotUtf8, onceKeyText } from "./text_utf8.ts";
import { DurationNotWholeMicroseconds, durationToMicros, encodingDurations, wholeMicrosOrRefusal } from "./units.ts";
import { Instant, isTime, timeToMicros } from "./value_kinds.ts";
import type { Instant as InstantType } from "./value_kinds.ts";
import {
  decodeTaskRunFacts,
  decodeWorkflowRunFacts,
  microsToInstant,
  parseOriginJson,
} from "./wire_convert.ts";

// Keep unused wire type reference clean if needed only for type alignment.
type _UnusedStepAns = CtxStepStatementAns;

/**
 * Thrown internally whenever `CoreDurableContext` returns an unanswered reply
 * indicating suspension or wake-up stop. The durable host wrapper catches this
 * and settles `{ kind: "SUSPENDED" }` cleanly without surfacing it to user code.
 */
export class PerennialSuspendSignal extends Error {
  constructor(message = "Perennial durable wake-up suspended") {
    super(message);
    this.name = "PerennialSuspendSignal";
  }
}

/** The stored records of a run that its code reads, by their names in the core (`UnreadableRecord`). */
type RecordName = "RUN_INPUT" | "STEP_OUTCOME" | "RECORDED_VALUE" | "RECORDED_CALL" | "WAIT_ANSWER";

/** A recorded value that does not decode into its declared type: the wake-up ends as `RECORD_UNREADABLE`. */
export class UnreadableRecordSignal extends Error {
  readonly record: RecordName;
  readonly declaredType: string;
  override readonly cause: string;

  constructor(record: RecordName, declaredType: string, cause: string) {
    super(`${record} (${declaredType}): ${cause}`);
    this.name = "UnreadableRecordSignal";
    this.record = record;
    this.declaredType = declaredType;
    this.cause = cause;
  }
}

/** The ledger of one wake-up of a durable body: the failed outcomes of its calls, and what ended the wake-up before the body
 * did: a record of the run that did not read, or a call that this library refused before the core got it (an unknown
 * option, a step input that does not fit its schema). Both are an `Error`, so a `catch` of the body takes them; the first
 * one here is the end of the wake-up, whatever the body does then. */
export class DurableLedger extends OutcomeLedger {
  #endedBy: UnreadableRecordSignal | PerennialDefect | undefined;

  /** The first unreadable record or refused call, or `undefined` while neither came. */
  get endedBy(): UnreadableRecordSignal | PerennialDefect | undefined {
    return this.#endedBy;
  }

  /** Keeps `end` when nothing ended the wake-up before it. */
  keepEnd(end: UnreadableRecordSignal | PerennialDefect): void {
    this.#endedBy ??= end;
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
  readonly _waitKind: "PENDING";
  readonly _stepSeq: number;
  readonly _handleKind: CtxStartStepAns["kind"];
  readonly _taskRunId: string | null;
  readonly _childWorkflowRunId: string | null;
  readonly _outputSchema: Schema<unknown>;
  readonly _declaredErrors: readonly AnyErrorDefinition[];
  /** The failure of a child that was refused at its start, as the ledger holds it until the body gets it from a wait. */
  readonly _refusedStart?: object | undefined;
}

/** Internal metadata carried by a `ChildPending` child handle: the pending of the child, with its run ref. */
export interface ChildPendingInternal<A, R> extends ChildPending<A, R>, PendingInternal<A> {}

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
  /** The class id of the receiver: `app.waitReply` names the receiver with it. */
  readonly _retentionClassId: number;
  readonly _dedupDigest: string;
  readonly _retention?: RetentionInternal | undefined;
  readonly _replySchema?: Schema<R> | undefined;
}

/** What a member saw before its wait. The core checks that a token belongs to the run and the fact of the member. */
type ChangeAfter =
  | { readonly kind: "NO_TOKEN" }
  /** The text of the token, and the state change number or the publish count that it saw. */
  | { readonly kind: "SEEN"; readonly token: string; readonly position: number }
  | { readonly kind: "NOT_READABLE" };

interface ChangeMemberInternal<A> extends WaitMember<A, "ChangeOf"> {
  readonly _waitKind: "CHANGE";
  readonly _changeKind: "END" | "STATE" | "PUBLISHED" | "REPLY";
  readonly _isWorkflow: boolean;
  readonly _runUuid: string;
  /** What the ref of the member names. A `REPLY` member has none: its signal names the run. */
  readonly _ref?: AnyRunRef | undefined;
  readonly _publishedName?: string | undefined;
  readonly _schema?: Schema<unknown> | undefined;
  readonly _declaredErrors: readonly AnyErrorDefinition[];
  readonly _isUntyped: boolean;
  /** The position that a `STATE` or a `PUBLISHED` member waits after; the other members have none. */
  readonly _after?: ChangeAfter | undefined;
  readonly _sent?: SignalAwaitingReplyInternal<unknown> | undefined;
}

type AnyWorkflowDefInternal =
  | DurableFunctionDefinitionInternal<unknown, unknown, unknown>
  | GraphDefinitionInternal<unknown, unknown>;

export type CtxRetentionWire =
  | { readonly kind: "days"; readonly days: number }
  | { readonly kind: "forever" };

export type CtxLocationRetentionWire =
  | CtxRetentionWire
  | { readonly kind: "not_known" };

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

function isWorkflowRunRef(run: AnyRunRef): run is AnyWorkflowRunRef {
  return "form" in run;
}

function getRefDefinition(
  run: TaskRunRef<unknown, unknown, unknown> | WorkflowRunRef<unknown, unknown, unknown>,
): unknown {
  return runRefFactsOf(run).definition;
}

function getRefIsUntyped(
  run: TaskRunRef<unknown, unknown, unknown> | WorkflowRunRef<unknown, unknown, unknown>,
): boolean {
  const { definition, isUntyped } = runRefFactsOf(run);

  return isUntyped === true || definition === undefined;
}

/** A fact of a reference, a hook or a change member that its constructor always sets. A missing fact is a defect. */
function requiredRefFact<T>(value: T | undefined, owner: string, fact: string): T {
  if (value === undefined) {
    throw new PerennialDefect("ctx", `core fact missing: ${owner} has no ${fact}`);
  }

  return value;
}

/** The definition that a ref names, on the wire. A ref made from an id alone names none. */
type RefDefinitionWire = { readonly kind: "named"; readonly name: string } | { readonly kind: "not_known" };

function refDefinitionOf(name: string | undefined): RefDefinitionWire {
  return name === undefined ? { kind: "not_known" } : { kind: "named", name };
}

/** What a workflow run ref names, for the core to compare it with the run: the workflow and its form. */
function expectedWorkflowOf(run: AnyWorkflowRunRef): { readonly definition: RefDefinitionWire; readonly form: "GRAPH" | "DURABLE_FUNCTION" } {
  return { definition: refDefinitionOf(knownWorkflowName(run)), form: run.form };
}

/** The retention of a run on the wire. */
export function encodeCtxRetention(ret: Retention | RetentionInternal | undefined): CtxRetentionWire {
  if (ret === undefined) {
    return { kind: "days", days: DEFAULT_RETENTION_DAYS };
  }

  const fact = retentionFact(ret);

  return fact.kind === "FOREVER" ? { kind: "forever" } : { kind: "days", days: fact.days };
}

/** The place of a run that a ref names. A ref never holds it: a run lives in the retention that its start or its send named,
 * and a child run in the one of its root run. So the core finds the run by its id. */
const PLACE_NOT_KNOWN: CtxLocationRetentionWire = { kind: "not_known" };

/** The place of a run on the wire, from the retention that an answer of the core gave; `not_known` when none did. */
export function encodeCtxLocationRetention(ret: Retention | RetentionInternal | undefined): CtxLocationRetentionWire {
  if (ret === undefined) {
    return PLACE_NOT_KNOWN;
  }

  const fact = retentionFact(ret);

  return fact.kind === "FOREVER" ? { kind: "forever" } : { kind: "days", days: fact.days };
}

function encodeOptCtxRetention(ret: Retention | RetentionInternal | undefined): CtxRetentionWire | null {
  if (ret === undefined) {
    return null;
  }

  return encodeCtxRetention(ret);
}

function decodeCtxRetention(wire: CtxRetentionWire): RetentionInternal {
  if (wire.kind === "forever") {
    return Object.freeze({ [brand]: "Retention" as const, _kind: "FOREVER" as const });
  }

  return Object.freeze({ [brand]: "Retention" as const, _kind: "PERIOD" as const, _days: wire.days });
}

/** The names of the definitions that a call can start, as it declares them; `null` for a call that declares none. */
function namesOf(among: readonly { readonly name: string }[] | undefined): readonly string[] | null {
  return among === undefined ? null : among.map((definition) => definition.name);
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
        taskName: requiredRefFact(internal._taskName, "a task end hook", "task name"),
        deadline:
          internal._startWithin !== undefined
            ? { kind: "after_end", length: durationToMicros(internal._startWithin, "endHooks.startWithin") }
            : { kind: "no_deadline" },
      });
    } else {
      out.push({
        kind: "workflow_version",
        workflowName: requiredRefFact(internal._workflowName, "a workflow end hook", "workflow name"),
        version: requiredRefFact(internal._workflowVersion, "a workflow end hook", "workflow version"),
      });
    }
  }

  return out;
}

export function encodeStepDeadline(startBy: StartBy | undefined): CtxSendReqDeadline | null {
  if (startBy === undefined) {
    return null;
  }

  const fact = startByFact(startBy);

  if (fact.kind === "AT") {
    return { kind: "at", instant: timeToMicros(fact.instant), scope: fact.scope };
  }

  return { kind: "after_due", duration: durationToMicros(fact.duration, "startBy"), scope: fact.scope };
}

function encodeCtxDue(delay: Date | Instant | Duration | undefined): CtxSendReqDue {
  if (delay === undefined) {
    return { kind: "immediate" };
  }

  if (isTime(delay)) {
    return { kind: "at", instant: timeToMicros(delay) };
  }

  return { kind: "after_delay", delay: durationToMicros(delay, "delay") };
}

export function encodeCtxOnce(key: Once | undefined): CtxSendReqOnce | null {
  if (key === undefined) {
    return null;
  }

  const fact = onceFact(key);

  return fact.keep.kind === "FOREVER"
    ? { key: fact.key, keep: { kind: "forever" } }
    : {
        key: fact.key,
        keep: {
          kind: "after_end",
          micros: BigInt(durationToMicros(fact.keep.duration, "key.keep")),
        },
      };
}

function extractRunLimitName(rl: RunLimitInternal): string {
  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  const withLimit = rl as unknown as { readonly limit?: { readonly name?: string } | undefined };

  const name = rl.name ?? withLimit.limit?.name;

  if (name === undefined) {
    throw new PerennialDefect("ctx.runLimit", "a run limit of a definition has no name");
  }

  return name;
}

function mapRunningStepsToWire(steps: RunningSteps): "WAITING_OR_CLAIMED_ONLY" | "INCLUDE_RUNNING" {
  return steps === "STOP_RUNNING_STEPS" ? "INCLUDE_RUNNING" : "WAITING_OR_CLAIMED_ONLY";
}

export function mapWfWireStateCode(raw: string, subject: string): WorkflowRunStateCode {
  switch (raw) {
    case "COMPLETED":
    case "FAILED":
    case "CANCELLED":
    case "EXPIRED":
    case "DEADLINE_PASSED":
      return "ENDED";
    case "ACTIVE":
    case "PAUSED":
    case "QUARANTINED":
    case "QUARANTINED_WHILE_PAUSED":
    case "ENDING":
    case "QUARANTINED_WHILE_ENDING":
      return raw;
    default:
      throw new PerennialDefect(subject, `core fact unknown: the workflow run state ${raw} is not in the catalog`);
  }
}

/** The end kind of an ended workflow run state of the core: `EXPIRED` is a passed deadline; the other kinds are read by
 * `runEndKindOf`, which refuses a kind this client does not know as a defect. */
export function mapWfWireStateToEndKind(raw: string, subject: string): RunEndKind {
  return raw === "EXPIRED" ? "DEADLINE_PASSED" : runEndKindOf(raw, subject);
}

function makeSubject(call: CallName): ReasonSubject {
  return { call };
}

/** The reason of a target that a recorded call or wait cannot read: the run is absent, in one of four ways. */
function makeAbsentRefusal(
  reason: "RUN_NOT_FOUND" | "RUN_DROPPED_BY_RETENTION" | "RUN_DROPPED_OUTSIDE_RETENTION" | "RUN_NOT_FOUND_MAY_STILL_COMMIT",
  call: CallName,
): RunNotFound | RunDroppedByRetention | RunDroppedOutsideRetention | RunNotFoundMayStillCommit {
  const subject = makeSubject(call);

  switch (reason) {
    case "RUN_DROPPED_BY_RETENTION":
      return { kind: "RUN_DROPPED_BY_RETENTION", code: "RUN_DROPPED_BY_RETENTION", retry: "NEVER", subject, detail: reason };
    case "RUN_DROPPED_OUTSIDE_RETENTION":
      return {
        kind: "RUN_DROPPED_OUTSIDE_RETENTION",
        code: "RUN_DROPPED_OUTSIDE_RETENTION",
        retry: "NEVER",
        subject,
        detail: reason,
      };
    case "RUN_NOT_FOUND_MAY_STILL_COMMIT":
      return {
        kind: "RUN_NOT_FOUND_MAY_STILL_COMMIT",
        code: "RUN_NOT_FOUND_MAY_STILL_COMMIT",
        retry: "AFTER_TARGET_STATE_CHANGE",
        subject,
        detail: reason,
      };
    case "RUN_NOT_FOUND":
      return { kind: "RUN_NOT_FOUND", code: "RUN_NOT_FOUND", retry: "NEVER", subject, detail: reason };
  }
}

/** The run of the ref has another definition than the ref names; `foundName` is the definition that the run has. */
function makeRunOfAnotherDefinition(
  call: CallName,
  detail: string,
  isWorkflow: boolean,
  foundName: string,
): RunOfAnotherDefinition {
  return {
    kind: "RUN_OF_ANOTHER_DEFINITION",
    code: "RUN_OF_ANOTHER_DEFINITION",
    retry: "AFTER_CALL_CHANGE",
    subject: makeSubject(call),
    detail,
    found: { kind: isWorkflow ? "WORKFLOW" : "TASK", name: foundName },
  };
}

/** What was read from the stored form of a value, or why it does not read. */
type Decoded<T> =
  | { readonly ok: true; readonly value: T }
  | { readonly ok: false; readonly error: { readonly message: string } };

/** The decoded recorded value. A value that does not decode into its declared type ends the wake-up as an
 * unreadable record; it is never the code raise of the body. `what` names the value in the cause. `ledger` keeps the
 * record; there is none outside a body. */
function decodedOrUnreadable<T>(
  decoded: Decoded<T>,
  record: RecordName,
  declaredType: string,
  what: string,
  ledger: DurableLedger | undefined,
): T {
  if (!decoded.ok) {
    const signal = new UnreadableRecordSignal(record, declaredType, `${what} does not decode into its declared type: ${decoded.error.message}`);

    ledger?.keepEnd(signal);

    throw signal;
  }

  return decoded.value;
}

function errorDataTypeText(code: string, declaredErrors: readonly AnyErrorDefinition[]): string {
  // SAFETY: an error definition is made by `defineError`, which keeps the schema of its data as `_dataSchema`.
  const matched = declaredErrors.find((errDef) => errDef.code === code) as
    | (AnyErrorDefinition & { readonly _dataSchema?: Schema<unknown> | undefined })
    | undefined;

  return matched?._dataSchema !== undefined ? schemaTypeText(matched._dataSchema) : `declared error ${code}`;
}

/** The retry of an inline or a database step as its call carries it. */
type StepRetryWire =
  | { readonly kind: "no_retry" }
  | { readonly kind: "by_task_options"; readonly options: Uint8Array };

const NO_STEP_RETRY: StepRetryWire = Object.freeze({ kind: "no_retry" as const });

/** The retry of each task definition, made at its first step. A definition is frozen, so its retry never changes. An
 * option that does not encode throws before the cache keeps anything: each step of each wake-up gets that refusal. The
 * bytes are only read: no call changes or transfers them. */
const STEP_RETRY_CACHE = new WeakMap<object, StepRetryWire>();

/** The wire bytes of a value. A value that cannot cross the wire where the call has no refusal is a defect. */
/** The retry of an inline or a database step: by the stored options of its task, none when the task has no policy. */
function stepRetryOfTask(task: {
  readonly _retry?: Parameters<typeof storedStepOptionsText>[0];
  readonly _timeout: Duration;
}): StepRetryWire {
  const cached = STEP_RETRY_CACHE.get(task);

  if (cached !== undefined) {
    return cached;
  }

  const text = storedStepOptionsText(task._retry, task._timeout);
  const value: StepRetryWire = text === null ? NO_STEP_RETRY : { kind: "by_task_options", options: UTF8_ENCODER.encode(text) };

  STEP_RETRY_CACHE.set(task, value);

  return value;
}

/** A value as the request of a call carries it. `above_stored_maximum` says only that its JSON is above the largest stored
 * value: the core then gives the refusal of the call. */
type CarriedValue = { readonly kind: "json"; readonly value: Uint8Array } | { readonly kind: "above_stored_maximum" };

function makeValueErased(call: CallName, detail: string): ValueErased {
  return { kind: "VALUE_ERASED", code: "VALUE_ERASED", retry: "NEVER", subject: makeSubject(call), detail };
}

function makeNewSegment(carry: Uint8Array, targetVersion: number): NewSegmentInternal {
  return Object.freeze({
    [brand]: "NewSegment" as const,
    kind: "NEW_SEGMENT" as const,
    _carry: carry,
    _targetVersion: targetVersion,
  });
}

function makeEndRunCancelled(commandId: string): EndRunCancelledInternal {
  return Object.freeze({
    [brand]: "EndRunCancelled" as const,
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
  return makeOutcome(
    "END_REQUESTED",
    {
      requestedAt: microsToInstant(requestedAt),
      windowEndsAt: microsToInstant(windowEndsAt),
      reason,
      endRunCancelled(): EndRunCancelled {
        return makeEndRunCancelled(commandId);
      },
    },
    undefined,
    "ctx.wait",
  );
}

/** The receiver and the identity of a signal in the answer of a context call. */
type SentSignalOfAnswer = Extract<CtxSignalAns, { readonly kind: "accepted" }>["sent"];

function makeSignalSentOrAwaiting<R>(
  run: WorkflowRunId,
  delivery: SignalDelivery,
  buffered: number | null,
  signalSeq: bigint,
  { receiver, dedupDigest }: SentSignalOfAnswer,
  replySchema: Schema<R> | undefined,
): SignalSent | SignalAwaitingReply<R> {
  const retention = decodeCtxRetention(receiver.retention);

  if (replySchema !== undefined) {
    const awaiting: SignalAwaitingReplyInternal<R> = {
      [brand]: "SignalAwaitingReply",
      runId: run,
      delivery,
      ...(delivery === "BUFFERED" && buffered !== null ? { buffered } : {}),
      _signalSeq: signalSeq,
      _retentionClassId: receiver.retentionClassId,
      _dedupDigest: dedupDigest,
      _retention: retention,
      _replySchema: replySchema,
    };

    return Object.freeze(awaiting);
  }

  const sent: SignalSentInternal = {
    runId: run,
    delivery,
    ...(delivery === "BUFFERED" && buffered !== null ? { buffered } : {}),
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
      throw new PerennialSuspendSignal();
    case "defect":
      throw new PerennialDefect(unans.subject, unans.cause);
    case "failed": {
      const verdict = judgeFailedCall(unans.error, call, allowInvalidCall, allowNewSegmentRefusal);

      switch (verdict.kind) {
        case "REFUSED":
          return verdict.refusal;
        case "SUSPENDED":
          throw new PerennialSuspendSignal();
        case "DEFECT":
          throw new PerennialDefect(`ctx.${call}`, verdict.cause);
      }
    }
  }
}

/** What a failed call is for the body: a refusal that the call answers, a suspend, or a defect. */
type FailedCallVerdict =
  | { readonly kind: "REFUSED"; readonly refusal: InvalidCall | NewSegmentWithOpenSteps }
  | { readonly kind: "SUSPENDED" }
  | { readonly kind: "DEFECT"; readonly cause: string };

/**
 * Judges the failure of a call. A run that waits, or that is paused or ending, suspends the body. Every other failure
 * that the call does not answer is a defect that names its cause. Pure.
 *
 * The core keeps the failure of a call that it ran, and ends the wake-up with it whatever the body does next. It keeps
 * none for a call that the context answers itself (`segmentStepsLeft`, `newSegment`): there the defect is the only
 * record of the failure, and a suspend would hide it.
 */
function judgeFailedCall(
  err: CtxUnansweredReplyFailedError,
  call: CallName,
  allowInvalidCall: boolean,
  allowNewSegmentRefusal: boolean,
): FailedCallVerdict {
  switch (err.class) {
    case "suspend":
    case "run_not_active":
      return { kind: "SUSPENDED" };
    case "invalid_call":
      return allowInvalidCall
        ? {
            kind: "REFUSED",
            refusal: makeInvalidCall(/* SAFETY: core refusal envelope narrows to the declared refusal union for this operation. */ err.code as InvalidCallCode, call, err.detail, callFieldOfWire(err.field)),
          }
        : { kind: "DEFECT", cause: `${err.code} (${callFieldOfWire(err.field)}): ${err.detail}` };
    case "new_segment":
      if (
        allowNewSegmentRefusal &&
        (err.refusal.kind === "carry_value_too_large" || err.refusal.kind === "carry_value_above_stored_maximum")
      ) {
        return { kind: "REFUSED", refusal: makeInvalidCall("VALUE_TOO_LARGE", call, err.detail, "input") };
      }

      return allowNewSegmentRefusal && err.refusal.kind === "new_segment_with_open_steps"
        ? {
            kind: "REFUSED",
            refusal: {
              kind: "NEW_SEGMENT_WITH_OPEN_STEPS",
              code: "NEW_SEGMENT_WITH_OPEN_STEPS",
              retry: "AFTER_CALL_CHANGE",
              subject: makeSubject(call),
              detail: err.detail,
              openSteps: err.refusal.openSteps,
            },
          }
        : { kind: "DEFECT", cause: `the new segment was refused (${err.refusal.kind}): ${err.detail}` };
    case "quarantine":
      return { kind: "DEFECT", cause: `the run is quarantined (${err.reason}): ${err.detail}` };
    case "workflow_failed":
      return { kind: "DEFECT", cause: `the workflow failed (${err.errorCode}): ${err.detail}` };
    case "wake_up_time_limit":
      return { kind: "DEFECT", cause: `the wake-up time limit fired at step ${err.stepSeq}: ${err.detail}` };
    case "lost_claim":
      return { kind: "DEFECT", cause: `the wake-up claim was lost: ${err.detail}` };
    case "run_absent":
      return { kind: "DEFECT", cause: `the run is absent: ${err.detail}` };
    case "call_deferred":
      return { kind: "DEFECT", cause: `the call of step ${err.stepSeq} was deferred: ${err.detail}` };
    case "version_move_refused":
      return { kind: "DEFECT", cause: `the version move was refused: ${err.detail}` };
    case "version_move_superseded":
      return { kind: "DEFECT", cause: `another version move committed: ${err.detail}` };
    case "broker":
      return { kind: "DEFECT", cause: `the core failed: ${err.detail}` };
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
  ledger?: DurableLedger | undefined,
): StepOutcome<O, E> {
  switch (ans.kind) {
    case "succeeded": {
      const raw =
        codecRoot !== undefined
          ? unwrapStoredValueBytes(ans.output, valueCodec, "OUTPUT", codecRoot)
          : { ok: true as const, bytes: stripPlainHeader(ans.output) };

      if (!raw.ok) {
        throw new PerennialDefect("ctx.step", "step output was erased by value codec");
      }

      return completed(
        decodedOrUnreadable(
          decodeSchemaBytes(outputSchema, raw.bytes),
          "STEP_OUTCOME",
          schemaTypeText(outputSchema),
          "the stored output of a step",
          ledger,
        ),
      );
    }

    case "failed": {
      let data: Uint8Array | undefined = undefined;

      if (ans.errorData !== null && ans.errorData.byteLength > 0) {
        const plainData =
          codecRoot !== undefined
            ? unwrapStoredValueBytes(ans.errorData, valueCodec, "ERROR_DATA", codecRoot)
            : { ok: true as const, bytes: stripPlainHeader(ans.errorData) };

        data = plainData.ok ? plainData.bytes : undefined;
      }

      // SAFETY: the declared errors and the failures of Perennial are the failed ends of the step outcome union.
      return recordedFailure(
        STEP_FAILURE,
        { code: ans.errorCode, message: ans.errorMessage ?? undefined, data, ended: endedFactsOf(ans) },
        declaredErrors,
        ledger,
      ) as StepOutcome<O, E>;
    }

    case "cancelled":
      // SAFETY: the cancelled or deadline outcome belongs to the step outcome union.
      return reviveCancelledStep("ctx.step", endedFactsOf(ans), ledger) as StepOutcome<O, E>;

    case "kept_running": {
      const keptRunning: ChildStepKeptRunning = {
        kind: "CHILD_STEP_KEPT_RUNNING",
        code: "CHILD_STEP_KEPT_RUNNING",
        retry: "NEVER",
        subject: makeSubject("STEP"),
        detail: "the parent run ended and the child run of this step kept running",
        child: makeWorkflowRunIdFromUuid(ans.childRun),
        parentEndedAt: microsToInstant(ans.parentEndedAt),
      };

      // SAFETY: a kept child step belongs to the step outcome union of a child workflow step.
      return notCompleted(keptRunning, ledger) as unknown as StepOutcome<O, E>;
    }
  }
}

/** The failure of an ended step or run, as the core stores it. */
interface StoredFailure {
  readonly code: string;
  readonly message: string | undefined;
  /** The plain JSON of its error data; `undefined` when it stored none. */
  readonly data: Uint8Array | undefined;
  readonly ended: EndedFacts;
}

/** Where a body reads a failure: `site` names the call in a defect, `record` and `owner` name it in an unreadable record. */
interface FailureSite {
  readonly site: string;
  readonly record: RecordName;
  readonly owner: string;
  /** The call of the app that reads the same fact: its name stands in the reason. */
  readonly call: CallName;
}

const STEP_FAILURE: FailureSite = { site: "ctx.step", record: "STEP_OUTCOME", owner: "a step", call: "STEP" };
const RUN_FAILURE: FailureSite = { site: "ChangeOf.end", record: "WAIT_ANSWER", owner: "a run", call: "WAIT" };

/** The wait of the app that watches the same fact as a change member: its name stands in the reasons of the member. */
const WAIT_OF_CHANGE: Readonly<Record<ChangeMemberInternal<unknown>["_changeKind"], CallName>> = {
  END: "WAIT",
  STATE: "WAIT_CHANGE",
  PUBLISHED: "WAIT_PUBLISHED",
  REPLY: "WAIT_REPLY",
};

/**
 * The outcome of a recorded failure: a declared error, or the `NOT_COMPLETED` of a failure of Perennial. A code that no
 * declared error has, and error data that does not fit its declaration, end the wake-up as an unreadable record: a build
 * that declared another error recorded it.
 */
function recordedFailure(
  where: FailureSite,
  failure: StoredFailure,
  declaredErrors: readonly AnyErrorDefinition[],
  ledger: DurableLedger | undefined,
): unknown {
  const { code, ended } = failure;
  const what = `the stored error of ${where.owner} (${code})`;
  const declaredType = errorDataTypeText(code, declaredErrors);
  const data = decodedOrUnreadable(parseErrorData(failure.data), where.record, declaredType, what, ledger);

  return decodedOrUnreadable(
    reviveFailedStep(where.site, code, failure.message, data, declaredErrors, ended, ledger, where.call),
    where.record,
    declaredType,
    what,
    ledger,
  );
}

/** Read the ended facts that a failed or cancelled durable step outcome carries. */
function endedFactsOf(ans: {
  readonly endedAt: number | null;
  readonly cancelCause?: CancelCause | null;
  readonly deadlineCause: DeadlineCause | null;
}): EndedFacts {
  return {
    endedAt: ans.endedAt === null ? undefined : microsToInstant(ans.endedAt),
    cancelCause: ans.cancelCause ?? undefined,
    deadlineCause: ans.deadlineCause ?? undefined,
  };
}

type EndedFailure =
  | CtxWaitFirstAnsChangedAnswerObservedFactWorkflowEndedFailure
  | CtxWaitFirstAnsChangedAnswerObservedFactTaskEndedFailure;

/** The failure of a failed run's ended fact; a failed run whose fact holds none is a broken core contract. */
export function requireEndedFailure<Failure extends EndedFailure>(fact: string, failure: Failure | null): Failure {
  if (failure === null) {
    throw new PerennialDefect("ChangeOf.end", `core contract broken: a failed ${fact} carries no failure`);
  }

  return failure;
}

/** The public `detail` of a system failure: the message that the run gave, or absent when the run gave none. */
export function failureMessageText(message: EndedFailure["message"]): string | undefined {
  return message.kind === "given" ? message.text : undefined;
}

/** `NOT_READ` of a wait member: the wait could not read, for `reason`. */
function notReadOf<Why extends Reason>(reason: Why, ledger: OutcomeLedger | undefined, call: string): NotRead<Why> {
  return makeOutcome("NOT_READ", { reason }, ledger, call);
}

/** The plain bytes of a value that another run stored, or the mark that the value codec erased it. A codec that throws
 * gives the text of what it threw. */
function plainBytesOf(
  stored: Uint8Array,
  valueCodec: ValueCodec | undefined,
  role: CodecRole,
  root: TaskRunId | WorkflowRunId,
): Decoded<ReturnType<typeof unwrapStoredValueBytes>> {
  if (valueCodec === undefined) {
    return { ok: true, value: unwrapStoredValueBytes(stored, undefined, role, root) };
  }

  try {
    return { ok: true, value: unwrapStoredValueBytes(stored, valueCodec, role, root) };
  } catch (cause) {
    return { ok: false, error: { message: `the value codec threw ${thrownText(cause)}` } };
  }
}

/** The value of a stored slot of the run `root`, or the `NOT_READ` outcome when the value codec erased it. A value that
 * the codec refuses ends the wake-up as an unreadable record. */
function unwrapOrErased(
  stored: Uint8Array,
  valueCodec: ValueCodec | undefined,
  role: CodecRole,
  root: TaskRunId | WorkflowRunId,
  call: CallName,
  what: string,
  ledger: DurableLedger | undefined,
): { readonly erased: false; readonly bytes: Uint8Array } | { readonly erased: true; readonly outcome: NotRead<ValueErased> } {
  const unwrapped = decodedOrUnreadable(plainBytesOf(stored, valueCodec, role, root), "WAIT_ANSWER", role, `the ${what} of a run`, ledger);

  if (!unwrapped.ok) {
    return { erased: true, outcome: notReadOf(makeValueErased(call, `${what} erased by value codec`), ledger, "ChangeOf") };
  }

  return { erased: false, bytes: unwrapped.bytes };
}

/** Why the core refused the token of a change member. */
const TOKEN_MISMATCH = {
  ANOTHER_RUN: "the change token belongs to another run",
  OF_PUBLISHED_VALUE: "the change token is a published-value token, not a state token",
  OF_STATE: "the change token is a state token, not a published-value token",
  ANOTHER_VALUE: "the change token belongs to another published value",
  NOT_READABLE: "the change token does not read",
} as const;

/** The reason of a change member that the core refused. */
function changeRefusalOf(
  refusal: CtxWaitFirstAnsChangedAnswerRefusedRefusal | CtxWaitAllAnsAllEndedMembersItemChangeAnswerRefusedRefusal,
  call: CallName,
  isWorkflow: boolean,
):
  | RunNotFound
  | RunDroppedByRetention
  | RunDroppedOutsideRetention
  | RunNotFoundMayStillCommit
  | WaitTargetRunsInsideWakeUp
  | RunOfAnotherDefinition
  | InvalidCall
  | TokenOfAnotherRun {
  switch (refusal.kind) {
    case "run_not_found":
      return makeAbsentRefusal("RUN_NOT_FOUND", call);
    case "run_not_found_may_still_commit":
      return makeAbsentRefusal("RUN_NOT_FOUND_MAY_STILL_COMMIT", call);
    case "run_dropped_by_retention":
      return makeAbsentRefusal("RUN_DROPPED_BY_RETENTION", call);
    case "run_dropped_outside_retention":
      return makeAbsentRefusal("RUN_DROPPED_OUTSIDE_RETENTION", call);
    case "wait_target_runs_inside_wake_up":
      return {
        kind: "WAIT_TARGET_RUNS_INSIDE_WAKE_UP",
        code: "WAIT_TARGET_RUNS_INSIDE_WAKE_UP",
        retry: "AFTER_CALL_CHANGE",
        subject: makeSubject(call),
        detail: "the task run runs inside a wake-up",
      };
    case "run_of_another_definition":
      return makeRunOfAnotherDefinition(call, "RUN_OF_ANOTHER_DEFINITION", isWorkflow, refusal.found);
    case "published_value_not_declared":
      return makeInvalidCall(
        "PUBLISHED_VALUE_NOT_DECLARED",
        call,
        `"${refusal.definition}" registers no published value "${refusal.valueName}"`,
        "published",
      );
    case "token_of_another_run":
      return tokenOfAnotherRun(call, TOKEN_MISMATCH[refusal.cause]);
  }
}

function decodeChangeAnswer(
  answer: CtxWaitFirstAnsChangedAnswer | CtxWaitAllAnsAllEndedMembersItemChangeAnswer,
  cm: ChangeMemberInternal<unknown>,
  valueCodec: ValueCodec | undefined,
  ledger: DurableLedger | undefined,
): unknown {
  const call = WAIT_OF_CHANGE[cm._changeKind];

  switch (answer.kind) {
    case "refused": {
      return notReadOf(changeRefusalOf(answer.refusal, call, cm._isWorkflow), ledger, "ChangeOf");
    }

    case "reply_signal_not_found":
      return notReadOf(
        {
          kind: "RUN_DROPPED_BY_RETENTION",
          code: "RUN_DROPPED_BY_RETENTION",
          retry: "NEVER",
          subject: makeSubject(call),
          detail: "signal not found",
        } satisfies RunDroppedByRetention,
        ledger,
        "ChangeOf.reply",
      );

    case "ended_value_too_large":
      return makeOutcome("RUN_ENDED_VALUE_TOO_LARGE", { end: answer.end }, undefined, "ChangeOf.end");

    case "reply_not_coming":
      return makeOutcome(
        "REPLY_NOT_COMING",
        { cause: answer.cause, receiverEnd: mapWfWireStateToEndKind(answer.receiverEnd, "ctx.WAIT_REPLY") },
        undefined,
        "ChangeOf.reply",
      );

    case "replied": {
      const unwrapped = unwrapOrErased(
        answer.storedValue,
        valueCodec,
        "REPLY",
        makeWorkflowRunIdFromUuid(answer.codecRoot),
        call,
        "signal reply",
        ledger,
      );

      if (unwrapped.erased) {
        return unwrapped.outcome;
      }

      const declaredType = replySchemaTypeText(cm._schema);
      const reply = cm._schema === undefined ? decodeEncodedValue(unwrapped.bytes) : decodeSchemaBytes(cm._schema, unwrapped.bytes);
      const value = decodedOrUnreadable(reply, "WAIT_ANSWER", declaredType, "the stored reply", ledger);

      return makeOutcome("REPLIED", { value }, undefined, "ChangeOf.reply");
    }

    case "observed":
      return decodeObservedFact(answer.fact, cm, valueCodec, ledger);
  }
}

/** `SEEN` with `value` at the position of `token`. `skipped`: the changes between the token of the member and `token`. */
function seenOf<V>(value: V, token: ChangeToken, skipped: number): Seen<V> {
  return makeOutcome("SEEN", { value, token, skipped }, undefined, "ChangeOf");
}

/** How many changes came between the position that a member waited after and `position`; none when it gave no token. */
function skippedAfter(after: ChangeAfter | undefined, position: number): number {
  return after?.kind === "SEEN" ? Math.max(0, position - after.position - 1) : 0;
}

/** The reason of a member whose token belongs to another run, or to the other kind of wait. */
function tokenOfAnotherRun(call: CallName, detail: string): TokenOfAnotherRun {
  return { kind: "TOKEN_OF_ANOTHER_RUN", code: "TOKEN_OF_ANOTHER_RUN", retry: "AFTER_CALL_CHANGE", subject: makeSubject(call), detail };
}

/** The error data of a failed step or run, parsed; `undefined` when it stored none. */
function parseErrorData(bytes: Uint8Array | undefined): SchemaResult<unknown> {
  if (bytes === undefined || bytes.byteLength === 0) {
    return schemaOk(undefined);
  }

  const parsed = parseStoredJson(bytes);

  if (!parsed.ok) {
    return schemaFailed({ kind: "BYTES_NOT_JSON", message: `the error data is not strict JSON: ${parsed.message}` });
  }

  return schemaOk(parsed.value);
}

/** The codec root of the values of a task run as the core names it. */
type RootOfTaskValues = CtxReadOtherRunAnsTaskPublishedCodecRoot;

/** The codec root of the values of a task run: the root of its tree. It is another run for a rerun, for a step and for an
 * end hook. */
function codecRootOfTask(root: RootOfTaskValues, site: string): TaskRunId | WorkflowRunId {
  switch (root.kind) {
    case "task_run":
      return makeTaskRunIdFromUuid(root.id);
    case "workflow_run":
      return makeWorkflowRunIdFromUuid(root.id);
    case "schedule":
    case "held_call":
      throw new PerennialDefect(site, `core contract broken: the values of a task run have the root ${root.kind} ${root.id}`);
  }
}

function decodeObservedFact(
  fact: Extract<CtxWaitFirstAnsChangedAnswer, { readonly kind: "observed" }>["fact"],
  cm: ChangeMemberInternal<unknown>,
  valueCodec: ValueCodec | undefined,
  ledger: DurableLedger | undefined,
): unknown {
  const after = cm._after;

  switch (fact.kind) {
    case "workflow_state":
      return seenOf(
        decodeWorkflowRunFacts(fact.state, WAIT_OF_CHANGE.STATE),
        makeStateChangeToken(cm._runUuid, fact.stateChangeSeq),
        skippedAfter(after, fact.stateChangeSeq),
      );

    case "workflow_published":
    case "task_published": {
      const role = fact.kind === "workflow_published" ? fact.codecRole : "PUBLISHED_VALUE";

      const root =
        fact.kind === "workflow_published" ? makeWorkflowRunIdFromUuid(fact.codecRoot) : codecRootOfTask(fact.codecRoot, "ctx.WAIT_PUBLISHED");

      const unwrapped = unwrapOrErased(fact.storedValue, valueCodec, role, root, "WAIT_PUBLISHED", "published value", ledger);

      if (unwrapped.erased) {
        return unwrapped.outcome;
      }

      return seenOf(
        waitedValue(unwrapped.bytes, cm._schema, "the published value of a run", ledger),
        makePublishedChangeToken(cm._runUuid, fact.valueNameId, fact.publishCount),
        skippedAfter(after, fact.publishCount),
      );
    }

    case "workflow_ended": {
      const root = makeWorkflowRunIdFromUuid(fact.codecRoot);

      switch (fact.state) {
        case "COMPLETED":
          return completedValue(fact.storedResult, cm, valueCodec, root, ledger, "workflow output");
        case "CANCELLED":
        case "EXPIRED":
          return reviveCancelledStep(RUN_FAILURE.site, endedFactsOf(fact), ledger, RUN_FAILURE.call);
        case "FAILED":
          // The error data of a failed workflow run is held where a completed run holds its result.
          return failedRunAnswer(
            {
              failure: requireEndedFailure("workflow_ended", fact.failure),
              storedErrorData: fact.storedResult,
              root,
              dataName: "workflow error data",
              ended: endedFactsOf(fact),
            },
            cm,
            valueCodec,
            ledger,
          );
        case "ACTIVE":
        case "PAUSED":
        case "QUARANTINED":
        case "ENDING":
        case "QUARANTINED_WHILE_ENDING":
        case "QUARANTINED_WHILE_PAUSED":
          throw new PerennialDefect(
            "ChangeOf.end",
            `core ObservedFact::WorkflowEnded holds the state ${fact.state}, which is not an end`,
          );
      }
    }

    case "task_ended": {
      const root = codecRootOfTask(fact.codecRoot, "ctx.WAIT");

      switch (fact.outcome) {
        case "COMPLETED":
          return completedValue(fact.storedResult, cm, valueCodec, root, ledger, "task output");
        case "CANCELLED":
        case "EXPIRED":
          return reviveCancelledStep(RUN_FAILURE.site, endedFactsOf(fact), ledger, RUN_FAILURE.call);
        case "FAILED": {
          const failure = requireEndedFailure("task_ended", fact.failure);

          return failedRunAnswer(
            { failure, storedErrorData: failure.storedErrorData, root, dataName: "task error data", ended: endedFactsOf(fact) },
            cm,
            valueCodec,
            ledger,
          );
        }
      }
    }
  }
}

/** A run that ended failed, with the same facts for a task run and for a workflow run. */
interface FailedRun {
  readonly failure: EndedFailure;
  /** The data of its error, as it is stored; `null` when it stored none. */
  readonly storedErrorData: Uint8Array | null;
  readonly root: TaskRunId | WorkflowRunId;
  readonly dataName: "task error data" | "workflow error data";
  readonly ended: EndedFacts;
}

/** The value that a wait read from another run, decoded with `schema`; with no schema it stays encoded. A value that does
 * not decode ends the wake-up as an unreadable record. */
function waitedValue(
  bytes: Uint8Array,
  schema: Schema<unknown> | undefined,
  what: string,
  ledger: DurableLedger | undefined,
): unknown {
  return schema === undefined
    ? decodedOrUnreadable(decodeEncodedValue(bytes), "WAIT_ANSWER", "encoded value", what, ledger)
    : decodedOrUnreadable(decodeSchemaBytes(schema, bytes), "WAIT_ANSWER", schemaTypeText(schema), what, ledger);
}

/**
 * The answer of a wait on the end of a run that failed. A failure of Perennial gives `NOT_COMPLETED` with its reason, and
 * an error that the task or the durable function declares gives that error. A ref made from an id alone knows no
 * declaration, so an error of the app stays encoded (`ENCODED_ERROR`).
 */
function failedRunAnswer(
  run: FailedRun,
  cm: ChangeMemberInternal<unknown>,
  valueCodec: ValueCodec | undefined,
  ledger: DurableLedger | undefined,
): unknown {
  const code = run.failure.errorCode;
  let data: Uint8Array | undefined = undefined;

  if (run.storedErrorData !== null && run.storedErrorData.byteLength > 0) {
    const unwrapped = unwrapOrErased(run.storedErrorData, valueCodec, "ERROR_DATA", run.root, "WAIT", run.dataName, ledger);

    if (unwrapped.erased) {
      return unwrapped.outcome;
    }

    data = unwrapped.bytes;
  }

  if (cm._isUntyped && !isFailureCodeOfPerennial(code)) {
    return decodedOrUnreadable(decodeEncodedError(code, data), "WAIT_ANSWER", "encoded error", `the stored error of a run (${code})`, ledger);
  }

  return recordedFailure(
    RUN_FAILURE,
    { code, message: failureMessageText(run.failure.message), data, ended: run.ended },
    cm._declaredErrors,
    ledger,
  );
}

/** `COMPLETED` of a run end: the stored value decoded with the schema of the member, or left encoded. A completed run holds a
 * stored value, also when that value is `null`: none is a broken contract of the core. */
function completedValue(
  storedResult: Uint8Array | null,
  cm: ChangeMemberInternal<unknown>,
  valueCodec: ValueCodec | undefined,
  root: TaskRunId | WorkflowRunId,
  ledger: DurableLedger | undefined,
  what: string,
): unknown {
  const schema = cm._isUntyped ? undefined : cm._schema;

  if (storedResult === null) {
    throw new PerennialDefect("ctx.wait", `core contract broken: a completed end holds no stored value (${what})`);
  }

  const unwrapped = unwrapOrErased(storedResult, valueCodec, "OUTPUT", root, "WAIT", what, ledger);

  return unwrapped.erased ? unwrapped.outcome : completed(waitedValue(unwrapped.bytes, schema, "the stored output of a run", ledger));
}

// ---- Wait member encoding ----

/** What the token that the caller of a member gave says. */
function changeAfterOf(token: ChangeToken | undefined): ChangeAfter {
  if (token === undefined) {
    return { kind: "NO_TOKEN" };
  }

  const facts = changeTokenFacts(token);

  return facts.kind === "NOT_READABLE"
    ? { kind: "NOT_READABLE" }
    : { kind: "SEEN", token: token.toText(), position: facts.position };
}

/** The wire form of `cm._after`; a member that takes no token has none. */
function encodeChangeAfter(cm: ChangeMemberInternal<unknown>):
  | { readonly kind: "not_seen_yet" }
  | { readonly kind: "token"; readonly token: string }
  | { readonly kind: "not_readable" } {
  const after = cm._after;

  switch (after?.kind) {
    case undefined:
    case "NO_TOKEN":
      return { kind: "not_seen_yet" };
    case "SEEN":
      return { kind: "token", token: after.token };
    case "NOT_READABLE":
      return { kind: "not_readable" };
  }
}

function encodeChangeMember(
  cm: ChangeMemberInternal<unknown>,
): CtxWaitFirstReqMembersItemChangeMember & CtxWaitAllReqMembersItemChangeMember {
  if (cm._changeKind === "REPLY") {
    const sent = cm._sent;

    if (sent === undefined) {
      throw new PerennialDefect("ChangeOf.reply", "missing SignalAwaitingReply metadata");
    }

    return {
      kind: "reply",
      sent: {
        receiver: {
          workflowRunId: workflowRunIdToUuid(sent.runId),
          retention: encodeCtxLocationRetention(sent._retention),
        },
        dedupDigest: sent._dedupDigest,
      },
    };
  }

  const after = encodeChangeAfter(cm);
  const ref = requiredRefFact(cm._ref, `a ${cm._changeKind} change member`, "run reference");

  if (isWorkflowRunRef(ref)) {
    const fact =
      cm._changeKind === "END"
        ? ({ kind: "end" } as const)
        : cm._changeKind === "STATE"
          ? ({ kind: "state" } as const)
          : ({
              kind: "published_value",
              valueName: requiredRefFact(cm._publishedName, "a PUBLISHED change member", "published value name"),
            } as const);

    return {
      kind: "observe",
      watched: {
        kind: "workflow_run",
        run: {
          workflowRunId: cm._runUuid,
          retention: PLACE_NOT_KNOWN,
        },
        expected: expectedWorkflowOf(ref),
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
          valueName: requiredRefFact(cm._publishedName, "a PUBLISHED change member", "published value name"),
        } as const);

  return {
    kind: "observe",
    watched: {
      kind: "task_run",
      run: {
        taskRunId: cm._runUuid,
        retention: PLACE_NOT_KNOWN,
      },
      expected: refDefinitionOf(knownTaskName(ref)),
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
      throw new PerennialDefect("ctx.waitFirst", "signal arrival member missing signal definition");
    }

    return {
      kind: "signal",
      arrival: {
        kind: "declared",
        name: sig.name,
        matchKey: matchKeyOnWire(sig, raw._matchKey),
      },
    };
  }

  if (raw._waitKind === "CHANGE") {
    return { kind: "change", member: encodeChangeMember(raw) };
  }

  throw new PerennialDefect("ctx.waitFirst", "unsupported WaitMember");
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

  throw new PerennialDefect("ctx.waitAll", "unsupported WaitMember (signal arrivals belong in options.onSignal)");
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
      matchKey: matchKeyOnWire(raw._signal, raw._matchKey),
    };
  }

  throw new PerennialDefect("ctx.waitAll", "unsupported onSignal member");
}

/** The time of a wait or a sleep on the wire. It has no maximum, and the wire carries whole microseconds up to
 * `Number.MAX_SAFE_INTEGER` (the year 2255), so a later time crosses as that one. */
function encodeWaitUntil(until: Duration | Date | Instant):
  | { readonly kind: "after_duration"; readonly durationMicros: number }
  | { readonly kind: "until"; readonly instant: number } {
  if (!(isTime(until))) {
    return { kind: "after_duration", durationMicros: durationToMicros(until, "until") };
  }

  const instant = timeToMicros(until);

  if (Number.isNaN(instant)) {
    throw new PerennialDefect("ctx.wait", "`until` is an invalid Date");
  }

  return { kind: "until", instant: Math.min(instant, Number.MAX_SAFE_INTEGER) };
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
  ledger: DurableLedger,
): SignalReceivedInternal<string, unknown, unknown> {
  const sigDef = arr._signal;

  if (sigDef === undefined) {
    throw new PerennialDefect("ctx.wait", "signal arrival member missing signal definition");
  }

  const plainPayload = stripPlainHeader(sig.payload);

  const decodedPayload = decodedOrUnreadable(
    decodeSchemaBytes(sigDef._payloadSchema, plainPayload),
    "WAIT_ANSWER",
    schemaTypeText(sigDef._payloadSchema),
    "the stored payload of a signal",
    ledger,
  );

  return Object.freeze({
    kind: "SIGNAL_RECEIVED" as const,
    signal: sigDef.name,
    payload: decodedPayload,
    ...(sig.matchKey !== null ? { matchKey: sig.matchKey } : {}),
    sentAt: microsToInstant(sig.sentAt),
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
  | RunDroppedOutsideRetention
  | RunNotFoundMayStillCommit
  | RunOfAnotherDefinition
  | SignalRefusedWorkflowRunEnding
  | RunAlreadyEnded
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
        kind: "SIGNAL_REFUSED_WORKFLOW_RUN_ENDING",
        code: "SIGNAL_REFUSED_WORKFLOW_RUN_ENDING",
        retry: "NEVER",
        subject,
        detail: "workflow run ending",
      };
    case "run_ended":
      return makeRunAlreadyEnded({
        subject,
        detail: "workflow run ended",
        end: sig.end,
        endedAt: microsToInstant(sig.endedAt),
      });
    case "run_of_another_definition":
      return {
        kind: "RUN_OF_ANOTHER_DEFINITION",
        code: "RUN_OF_ANOTHER_DEFINITION",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail: "run belongs to another workflow definition",
        found: { kind: "WORKFLOW", name: sig.found },
      };
    case "not_declared":
      return makeInvalidCall("SIGNAL_NOT_DECLARED", call, "signal not declared on target workflow", "payload");
    case "buffer_full":
      return {
        kind: "SIGNAL_BUFFER_FULL",
        code: "SIGNAL_BUFFER_FULL",
        retry: "AFTER_TARGET_STATE_CHANGE",
        subject,
        detail: "signal buffer full",
        bufferLimit: sig.bufferLimit,
      };
    case "dedup_key_conflict":
      return {
        kind: "SIGNAL_DEDUP_KEY_CONFLICT",
        code: "SIGNAL_DEDUP_KEY_CONFLICT",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail: "signal dedup key conflict",
        firstSentAt: microsToInstant(sig.firstSentAt),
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
        kind: "KEY_RUN_ENDING",
        code: "KEY_RUN_ENDING",
        retry: "AFTER_TARGET_STATE_CHANGE",
        subject,
        detail: "key run ending",
        runId: makeWorkflowRunIdFromUuid(ref.workflowRunId),
      };
    case "key_run_ended_inside_window": {
      const endedRun = makeWorkflowRunIdFromUuid(ref.workflowRunId);

      if (ref.windowEndsAt === null) {
        return {
          kind: "KEY_RUN_ENDED_KEY_KEPT_FOREVER",
          code: "KEY_RUN_ENDED_KEY_KEPT_FOREVER",
          retry: "AFTER_CALL_CHANGE",
          subject,
          detail: "key kept forever",
          endedRun,
        };
      }

      return {
        kind: "KEY_RUN_ENDED_INSIDE_WINDOW",
        code: "KEY_RUN_ENDED_INSIDE_WINDOW",
        retry: "AFTER_TARGET_STATE_CHANGE",
        subject,
        detail: "key ended inside window",
        endedRun,
        windowEndsAt: microsToInstant(ref.windowEndsAt),
      };
    }

    case "signal": {
      const sig = ref.refusal;

      switch (sig.kind) {
        case "buffer_full":
          return {
            kind: "SIGNAL_BUFFER_FULL",
            code: "SIGNAL_BUFFER_FULL",
            retry: "AFTER_TARGET_STATE_CHANGE",
            subject,
            detail: "signal buffer full",
            bufferLimit: sig.bufferLimit,
          };
        case "dedup_key_conflict":
          return {
            kind: "SIGNAL_DEDUP_KEY_CONFLICT",
            code: "SIGNAL_DEDUP_KEY_CONFLICT",
            retry: "AFTER_CALL_CHANGE",
            subject,
            detail: "signal dedup key conflict",
            firstSentAt: microsToInstant(sig.firstSentAt),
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
        case "run_limit_full":
          return {
            kind: "RUN_LIMIT_FULL",
            code: "RUN_LIMIT_FULL",
            retry: "AFTER_TARGET_STATE_CHANGE",
            subject,
            detail: "run limit full",
            limit: declaredRunLimitName("SIGNAL_OR_START", runLimit),
            maxOpen: st.maxOpen,
          };
        case "invalid_call":
          return recordedInvalidCall("SIGNAL_OR_START", st);
      }
    }
  }
}

/**
 * The `InvalidCall` of an argument that the core refused and recorded for `ctx.send`, `ctx.start` or
 * `ctx.signalOrStart`: the code and the field of the record, so the call and its replay give the same refusal. Pure.
 */
function recordedInvalidCall(
  call: CallName,
  refused:
    | CtxSendAnsRefusedRefusalInvalidCall
    | CtxStartAnsRefusedRefusalInvalidCall
    | CtxSignalOrStartAnsRefusedRefusalStartRefusalInvalidCall,
): InvalidCall {
  return makeInvalidCall(
    /* SAFETY: the core records only a code of the code set of the call (`RecordedSendInvalid`, `RecordedKeyedSendInvalid`, `RecordedSignalOrStartInvalid`). */ refused.code as InvalidCallCode,
    call,
    refused.cause,
    callFieldOfWire(refused.field),
  );
}

function decodeCtxWorkflowCommandRefusal(
  ref: CtxCommandWorkflowRunAnsRefusedRefusal,
  call: CallName,
  workflowRunUuid?: string,
):
  | CommandNotAllowedInState
  | RunAlreadyEnded
  | NotQuarantined
  | QuarantineNotCurrent
  | CommandOnOwnRun
  | RunDroppedByRetention
  | RunOfAnotherDefinition
  | VersionMoveChangesRunLimit
  | VersionMoveDropsBufferedSignal
  | DeployError<"WORKFLOW_VERSION_NOT_REGISTERED"> {
  const subject = makeSubject(call);

  switch (ref.kind) {
    case "not_allowed_in_state":
      return {
        kind: "COMMAND_NOT_ALLOWED_IN_STATE",
        code: "COMMAND_NOT_ALLOWED_IN_STATE",
        retry: "AFTER_TARGET_STATE_CHANGE",
        subject,
        detail: `not allowed in ${ref.state}`,
        state: mapWfWireStateCode(ref.state, `ctx.${call}`),
      };
    case "run_already_ended":
      return {
        kind: "RUN_ALREADY_ENDED",
        code: "RUN_ALREADY_ENDED",
        retry: "NEVER",
        subject,
        detail: "workflow run already ended",
        end: mapWfWireStateToEndKind(ref.state, `ctx.${call}`),
        endedAt: microsToInstant(ref.endedAt),
      };
    case "not_quarantined":
      return {
        kind: "NOT_QUARANTINED",
        code: "NOT_QUARANTINED",
        retry: "NEVER",
        subject,
        detail: "workflow run is not quarantined",
      };
    case "quarantine_not_current":
      return {
        kind: "QUARANTINE_NOT_CURRENT",
        code: "QUARANTINE_NOT_CURRENT",
        retry: "NEVER",
        subject,
        detail: "quarantine id is not current",
        current: makeQuarantineIdFromParts(ref.current, workflowRunUuid),
      };
    case "command_on_own_run":
      return {
        kind: "COMMAND_ON_OWN_RUN",
        code: "COMMAND_ON_OWN_RUN",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail: "command on own run",
      };
    case "request_record_lost_to_retention":
      return {
        kind: "RUN_DROPPED_BY_RETENTION",
        code: "RUN_DROPPED_BY_RETENTION",
        retry: "NEVER",
        subject,
        detail: "request record lost to retention",
      };
    case "run_of_another_definition":
      return makeRunOfAnotherDefinition(call, "RUN_OF_ANOTHER_DEFINITION", true, ref.found);
    case "version_not_registered":
      return {
        kind: "DEPLOY_ERROR",
        code: "WORKFLOW_VERSION_NOT_REGISTERED",
        retry: "AFTER_DEPLOYMENT_CHANGE",
        subject,
        detail: `version ${ref.version} is not registered: start a worker that has it, then make the same call`,
      };
    case "version_move_changes_run_limit":
      return {
        kind: "VERSION_MOVE_CHANGES_RUN_LIMIT",
        code: "VERSION_MOVE_CHANGES_RUN_LIMIT",
        retry: "AFTER_CALL_CHANGE",
        subject,
        detail: "version move changes run limit",
      };
    case "version_move_drops_buffered_signal":
      return {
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

function makeChangeOfEnd(run: AnyRunRef): WaitMember<unknown, "ChangeOf"> {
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
    _ref: run,
    _schema: def?._signature?.output,
    _declaredErrors: def?._signature?.errors ?? [],
    _isUntyped: getRefIsUntyped(run),
  };

  return Object.freeze(member);
}

/** Wait members on another run; each answers as the matching app wait. */
const changeOfMembers = {
  end: makeChangeOfEnd,
  state(run: AnyWorkflowRunRef, after?: ChangeToken | undefined): WaitMember<unknown, "ChangeOf"> {
    const member: ChangeMemberInternal<unknown> = {
      [brand]: "ChangeOf",
      _waitKind: "CHANGE",
      _changeKind: "STATE",
      _isWorkflow: true,
      _runUuid: workflowRunIdToUuid(run.id),
      _ref: run,
      _declaredErrors: [],
      _isUntyped: getRefIsUntyped(run),
      _after: changeAfterOf(after),
    };

    return Object.freeze(member);
  },
  published<V>(run: AnyRunRef, published: PublishedValue<V>, after?: ChangeToken | undefined): WaitMember<unknown, "ChangeOf"> {
    const isWf = isWorkflowRunRef(run);
    // SAFETY: public branded handle was constructed by this package with its internal metadata.
    const pub = published as PublishedValueInternal<V>;

    const member: ChangeMemberInternal<unknown> = {
      [brand]: "ChangeOf",
      _waitKind: "CHANGE",
      _changeKind: "PUBLISHED",
      _isWorkflow: isWf,
      _runUuid: isWf ? workflowRunIdToUuid(run.id) : taskRunIdToUuid(run.id),
      _ref: run,
      _publishedName: pub.name,
      _schema: /* SAFETY: schema runtime validator guarantees the value conforms to the declared type. */ pub._schema as Schema<unknown>,
      _declaredErrors: [],
      _isUntyped: false,
      _after: changeAfterOf(after),
    };

    return Object.freeze(member);
  },
  reply<R>(sent: SignalAwaitingReply<R>): WaitMember<unknown, "ChangeOf"> {
    // SAFETY: public branded handle was constructed by this package with its internal metadata.
    const internal = sent as SignalAwaitingReplyInternal<R>;

    const member: ChangeMemberInternal<unknown> = {
      [brand]: "ChangeOf",
      _waitKind: "CHANGE",
      _changeKind: "REPLY",
      _isWorkflow: true,
      _runUuid: workflowRunIdToUuid(internal.runId),
      _schema: /* SAFETY: schema runtime validator guarantees the value conforms to the declared type. */ internal._replySchema as Schema<unknown> | undefined,
      _declaredErrors: [],
      _isUntyped: internal._replySchema === undefined,
      _sent: /* SAFETY: public branded handle was constructed by this package with its internal metadata. */ internal as SignalAwaitingReplyInternal<unknown>,
    };

    return Object.freeze(member);
  },
};

// SAFETY: each member is built with the internal metadata that the wait reads; its answer type is decided by the
// declaration of `ChangeOfApi`, which the wait decoder (`decodeChangeAnswer`) follows.
export const ChangeOf: ChangeOfApi = Object.freeze(changeOfMembers) as unknown as ChangeOfApi;

// ---- WorkflowContext implementation ----

/** The result of a dispatched call that may be refused at the boundary: the wire answer, or the refusal. */
type Dispatched<T> = { readonly answered: true; readonly answer: T } | { readonly answered: false; readonly invalid: InvalidCall };

/** What `wait` and `waitFirst` do with a member that has not finished when the call names nothing: it goes on. */
const DEFAULT_UNFINISHED: Unfinished = "LET_RUN";

/**
 * A `WorkflowContext` with the ledger of its body. Every failed outcome that a call of this context makes is
 * registered in `ledger`; reading its `kind` marks it as looked at. The host that runs the body reads
 * `ledger.unlooked()` when the body ends and ends the run with `UNHANDLED_MAYBE_OUTCOME` for the first Maybe outcome
 * that nobody looked at, else with `UNHANDLED_FAILED_OUTCOME` for the first other failed outcome that nobody looked
 * at; a body that returns a failed outcome ends with `FAILED_OUTCOME_RETURNED`.
 */
export interface WorkflowContextWithLedger extends WorkflowContext {
  readonly ledger: DurableLedger;
}

/** The wire bytes of a value of a call that has no refusal outcome. A value that does not fit its schema is a defect. */
function encodedOrDefect(encoded: SchemaResult<Uint8Array>, subject: string, what: string): Uint8Array {
  if (encoded.ok) {
    return encoded.value;
  }

  throw new PerennialDefect(subject, `${what} cannot be encoded: ${encoded.error.message}`);
}

/** The value of a step input or a carried input for its request. For a value above the largest stored value the core
 * gives the refusal of the call. Every other value that does not encode is a defect. */
function carriedOrDefect(encoded: SchemaResult<Uint8Array>, subject: string, what: string): CarriedValue {
  if (!encoded.ok && encoded.error.kind === "VALUE_TOO_LARGE") {
    return { kind: "above_stored_maximum" };
  }

  return { kind: "json", value: encodedOrDefect(encoded, subject, what) };
}

/** Why `thrown` refused a call. A defect whose subject is a call too gives only its cause, because the caller names the call. */
function refusalText(thrown: unknown): string {
  if (isThrown(thrown, DurationNotWholeMicroseconds)) {
    return `${thrown.code}: ${thrown.message}`;
  }

  return isThrown(thrown, PerennialDefect) && thrown.subject.startsWith("ctx") ? thrown.cause : readThrown(thrown).message;
}

/** The defect of `call` that `thrown` ended. A shared part of a call names itself or another call, and an argument of another
 * type throws an error of JavaScript: the defect names the call in each case. It never throws: a value that only looks like
 * a defect, with no readable subject or cause, gives the text that can be read of it. */
function refusalOfCall(call: `ctx.${string}`, thrown: unknown): PerennialDefect {
  try {
    // The subject of an item of a list goes on after the call: `ctx.startSteps, item 3`.
    return isThrown(thrown, PerennialDefect) && (thrown.subject === call || thrown.subject.startsWith(`${call},`))
      ? thrown
      : new PerennialDefect(call, refusalText(thrown));
  } catch {
    return new PerennialDefect(call, readThrown(thrown).message);
  }
}

class DurableWorkflowContext implements WorkflowContextWithLedger {
  readonly ledger: DurableLedger = new DurableLedger();
  readonly #native: NativeCoreDurableContext;
  readonly #valueCodec: ValueCodec | undefined;
  readonly #origin: Origin;
  readonly #rootOrigin: Origin;
  readonly #workflowName: string;

  constructor(
    nativeCtx: NativeCoreDurableContext,
    valueCodec: ValueCodec | undefined,
    workflowName: string,
    preloadedMeta?: NativeDurableContextMeta,
  ) {
    this.#native = nativeCtx;
    this.#valueCodec = valueCodec;
    this.#workflowName = workflowName;
    const meta = preloadedMeta ?? unwrapSync("CoreDurableContext.metadata", () => nativeCtx.metadata());
    this.#origin = parseOriginJson(meta.originJson);
    this.#rootOrigin = parseOriginJson(meta.rootOriginJson);
  }

  /** An outcome of a call of this context, registered in the ledger when it is a failure. */
  #outcome<K extends string, F extends object>(kind: K, fields: F, subject: string): { readonly kind: K } & F {
    return makeOutcome(kind, fields, this.ledger, subject);
  }

  /** The first step of each call. A record that did not read and a refused call end the wake-up, also when the body caught
   * them: each later call throws the first one again, and the core gets no call. */
  #requireOpenWakeUp(): void {
    const { endedBy } = this.ledger;

    if (endedBy !== undefined) {
      throw endedBy;
    }
  }

  /** Ends the call `ctx.<method>` that `thrown` broke off. A refusal of any part of the call is the end of the wake-up, also
   * when the body catches it, and the defect names the call. A suspend, a record that did not read, and the end that an
   * earlier call kept are thrown on as they are. Each method of this class has its body in a `try` whose `catch` is this. */
  #endCall(call: `ctx.${string}`, thrown: unknown): never {
    const { endedBy } = this.ledger;

    // `thrown` can be any value of the program, also `undefined`, which is no kept end.
    if ((endedBy !== undefined && thrown === endedBy) || isThrown(thrown, PerennialSuspendSignal) || isThrown(thrown, UnreadableRecordSignal)) {
      throw thrown;
    }

    const refused = refusalOfCall(call, thrown);

    this.ledger.keepEnd(refused);

    throw refused;
  }

  /** Sends `call` to the core and gives its reply. */
  async #reply(call: WireCall): Promise<NativeWireReply> {
    this.#requireOpenWakeUp();

    return unwrapAsync("CoreDurableContext.dispatchWire", () => this.#native.dispatchWire(call.meta, call.values));
  }

  /** Dispatches a call. A wire refusal of the boundary check is not an answer: it is a defect of this call. */
  async #dispatch<T>(
    call: WireCall,
    decode: (meta: Uint8Array, values: Uint8Array) => T,
    callName: CallName,
  ): Promise<T> {
    const reply = await this.#reply(call);

    if (!reply.answered) {
      handleUnanswered(reply.meta, callName, false);

      throw new PerennialDefect(`ctx.${callName}`, "the core gave no answer");
    }

    return decode(reply.meta, reply.values);
  }

  /** Dispatches a call whose boundary check may refuse it (`INVALID_CALL`): the refusal is returned, not thrown. */
  async #dispatchChecked<T>(
    call: WireCall,
    decode: (meta: Uint8Array, values: Uint8Array) => T,
    callName: CallName,
  ): Promise<Dispatched<T>> {
    const reply = await this.#reply(call);

    if (!reply.answered) {
      // SAFETY: with `allowInvalidCall` the unanswered reply that returns is an `InvalidCall`.
      return { answered: false, invalid: handleUnanswered(reply.meta, callName, true) as InvalidCall };
    }

    return { answered: true, answer: decode(reply.meta, reply.values) };
  }

  #makePending<A>(
    ans: CtxStartStepAns | CtxStartChildAns,
    outputSchema: Schema<unknown>,
    declaredErrors: readonly AnyErrorDefinition[],
  ): PendingInternal<A> {
    const pending: PendingInternal<A> = {
      [brand]: "Pending",
      _waitKind: "PENDING",
      _stepSeq: ans.stepSeq,
      _handleKind: ans.kind,
      _taskRunId: ans.taskRunId,
      _childWorkflowRunId: ans.childWorkflowRunId,
      _outputSchema: outputSchema,
      _declaredErrors: declaredErrors,
    };

    return Object.freeze(pending);
  }

  /**
   * The failure of a child that was refused at its start, registered as not looked at: a body that never waits for the
   * child ends with `UNHANDLED_FAILED_OUTCOME`. `undefined`: the run of the child began.
   */
  #refusedStart(refused: CtxStartChildAns["refused"], declaredErrors: readonly AnyErrorDefinition[]): object | undefined {
    if (refused === null) {
      return undefined;
    }

    const failure = recordedFailure(
      { ...STEP_FAILURE, site: "ctx.startChild" },
      {
        code: refused.errorCode,
        message: refused.errorMessage ?? undefined,
        data: undefined,
        ended: endedFactsOf({ endedAt: refused.endedAt, cancelCause: null, deadlineCause: null }),
      },
      declaredErrors,
      this.ledger,
    );

    if (typeof failure !== "object" || failure === null) {
      throw new PerennialDefect("ctx.startChild", `the refusal ${refused.errorCode} of a child start gives no outcome`);
    }

    return failure;
  }

  /** The body gets the outcome of the child of `pending` from a wait, or stops the child: its refusal is not hidden. */
  #forgetRefusedStart(pending: PendingInternal<unknown>): void {
    if (pending._refusedStart !== undefined) {
      this.ledger?.looked(pending._refusedStart);
    }
  }

  async runStep<I, O, E>(
    task: TaskDefinition<I, O, E>,
    input: NoInfer<I>,
    options?: StepOptions<I, O, E> & CandidateOptions<TaskDefinition<I, O, E>>,
  ): Promise<StepOutcome<O, E>> {
    try {
      this.#requireOpenWakeUp();

      requireKnownOptions("ctx.runStep", options, STEP_KEYS);

      // SAFETY: public branded handle was constructed by this package with its internal metadata.
      const def = task as TaskDefinitionInternal<I, O, E>;
      const plainInput = carriedOrDefect(encodeSchemaBytes(def._signature.input, input), "ctx.step", "the step input");

      const call = encodeCtxRunStep({
        taskName: def.name,
        plainInput,
        queueOverride: null,
        priorityOverride: options?.priority ?? null,
        limitKey: stepLimitKey(def._runLimit, input, "ctx.runStep"),
        endHooks: encodeEndHooks(options?.endHooks),
        deadline: encodeStepDeadline(options?.startBy),
        among: namesOf(options?.among),
      });

      const ans = await this.#dispatch(call, decodeCtxRunStepAnswer, "SEND");

      return decodeStepOutcome<O, E>(
        ans,
        def._signature.output,
        def._signature.errors ?? [],
        this.#valueCodec,
        undefined,
        this.ledger,
      );
    } catch (thrown) {
      return this.#endCall("ctx.runStep", thrown);
    }
  }

  async startStep<I, O, E>(
    task: TaskDefinition<I, O, E>,
    input: NoInfer<I>,
    options?: StepOptions<I, O, E> & CandidateOptions<TaskDefinition<I, O, E>>,
  ): Promise<Pending<StepOutcome<O, E>>> {
    try {
      this.#requireOpenWakeUp();

      requireKnownOptions("ctx.startStep", options, STEP_KEYS);

      // SAFETY: public branded handle was constructed by this package with its internal metadata.
      const def = task as TaskDefinitionInternal<I, O, E>;
      const plainInput = carriedOrDefect(encodeSchemaBytes(def._signature.input, input), "ctx.step", "the step input");

      const call = encodeCtxStartStep({
        taskName: def.name,
        plainInput,
        queueOverride: null,
        priorityOverride: options?.priority ?? null,
        limitKey: stepLimitKey(def._runLimit, input, "ctx.startStep"),
        endHooks: encodeEndHooks(options?.endHooks),
        deadline: encodeStepDeadline(options?.startBy),
        among: namesOf(options?.among),
      });

      const ans = await this.#dispatch(call, decodeCtxStartStepAnswer, "SEND");

      return this.#makePending<StepOutcome<O, E>>(
        ans,
        // SAFETY: schema runtime validator guarantees the value conforms to the declared type.
        def._signature.output as Schema<unknown>,
        def._signature.errors ?? [],
      );
    } catch (thrown) {
      return this.#endCall("ctx.startStep", thrown);
    }
  }

  async startSteps<I, O, E>(
    task: TaskDefinition<I, O, E>,
    items: readonly StepItem<I, O, E>[],
    options?: CandidateOptions<TaskDefinition<I, O, E>>,
  ): Promise<readonly Pending<StepOutcome<O, E>>[]> {
    try {
      this.#requireOpenWakeUp();

      requireKnownOptions("ctx.startSteps", options, AMONG_KEYS);

      // Validate option keys before encoding so an unknown key on a later item still wins over encode errors.
      for (let index = 0; index < items.length; index += 1) {
        requireKnownOptions("ctx.startSteps", items[index], STEP_ITEM_KEYS);
      }

      // SAFETY: public branded handle was constructed by this package with its internal metadata.
      const def = task as TaskDefinitionInternal<I, O, E>;
      const inputSchema = def._signature.input;
      const runLimit = def._runLimit;

      // Every item is encoded before the first call: one that does not encode is a defect that starts no step.
      // A label of an item is built only when its item is refused.
      const encoded: Array<{
        readonly plainInput: CarriedValue;
        readonly priorityOverride: number | null;
        readonly limitKey: Uint8Array | null;
        readonly endHooks: ReturnType<typeof encodeEndHooks>;
        readonly deadline: ReturnType<typeof encodeStepDeadline>;
      }> = [];

      for (let index = 0; index < items.length; index += 1) {
        const item = items[index];

        if (item === undefined) {
          throw new PerennialDefect("ctx.startSteps", `item ${index} is undefined; each item is a step item`);
        }

        const encodedInput = encodeSchemaBytes(inputSchema, item.input);

        encoded.push({
          plainInput: encodedInput.ok
            ? { kind: "json", value: encodedInput.value }
            : carriedOrDefect(encodedInput, "ctx.startSteps", `the input of item ${index}`),
          priorityOverride: item.priority ?? null,
          limitKey: runLimit === undefined ? null : stepLimitKey(runLimit, item.input, `ctx.startSteps, item ${index}`),
          endHooks: encodeEndHooks(item.endHooks),
          deadline: encodeStepDeadline(item.startBy),
        });
      }

      const pending: Pending<StepOutcome<O, E>>[] = [];
      const among = namesOf(options?.among);
      // SAFETY: schema runtime validator guarantees the value conforms to the declared type.
      const outputSchema = def._signature.output as Schema<unknown>;
      const errors = def._signature.errors ?? [];
      let start = 0;

      // A list that the core refuses (empty, or too long) goes to it as it is.
      do {
        const end = start + BATCH_ITEM_MAXIMUM;
        const chunk = start === 0 && encoded.length <= BATCH_ITEM_MAXIMUM ? encoded : encoded.slice(start, end);

        const call = encodeCtxStartSteps({
          taskName: def.name,
          items: chunk,
          itemsAfter: Math.max(0, encoded.length - end),
          among,
        });

        for (const ans of await this.#dispatch(call, decodeCtxStartStepsAnswer, "SEND")) {
          pending.push(this.#makePending<StepOutcome<O, E>>(ans, outputSchema, errors));
        }

        start = end;
      } while (start < encoded.length);

      return pending;
    } catch (thrown) {
      return this.#endCall("ctx.startSteps", thrown);
    }
  }

  async runInlineStep<I, O, E>(
    task: TaskDefinition<I, O, E>,
    input: NoInfer<I>,
    options?: { readonly endHooks?: StepOptions<I, O, E>["endHooks"] } & CandidateOptions<TaskDefinition<I, O, E>>,
  ): Promise<StepOutcome<O, E>> {
    try {
      this.#requireOpenWakeUp();

      requireKnownOptions("ctx.runInlineStep", options, INLINE_STEP_KEYS);

      // SAFETY: public branded handle was constructed by this package with its internal metadata.
      const def = task as TaskDefinitionInternal<I, O, E>;
      const plainInput = carriedOrDefect(encodeSchemaBytes(def._signature.input, input), "ctx.step", "the step input");

      const call = encodeCtxRunInlineStep({
        taskName: def.name,
        plainInput,
        config: {
          retry: stepRetryOfTask(def),
          attemptTimeout: durationToMicros(def._timeout, "timeout"),
        },
        endHooks: encodeEndHooks(options?.endHooks),
        among: namesOf(options?.among),
      });

      const ans = await this.#dispatch(call, decodeCtxRunInlineStepAnswer, "SEND");

      return decodeStepOutcome<O, E>(
        ans,
        def._signature.output,
        def._signature.errors ?? [],
        this.#valueCodec,
        undefined,
        this.ledger,
      );
    } catch (thrown) {
      return this.#endCall("ctx.runInlineStep", thrown);
    }
  }

  async runDatabaseStep<I, O, E>(
    task: DatabaseStepTaskDefinition<I, O, E>,
    input: NoInfer<I>,
    options?: { readonly endHooks?: StepOptions<I, O, E>["endHooks"] } & CandidateOptions<DatabaseStepTaskDefinition<I, O, E>>,
  ): Promise<StepOutcome<O, E>> {
    try {
      this.#requireOpenWakeUp();

      requireKnownOptions("ctx.runDatabaseStep", options, INLINE_STEP_KEYS);

      // SAFETY: public branded handle was constructed by this package with its internal metadata.
      const def = task as DatabaseStepTaskDefinitionInternal<I, O, E>;
      const plainInput = carriedOrDefect(encodeSchemaBytes(def._signature.input, input), "ctx.step", "the step input");

      const call = encodeCtxRunDatabaseStep({
        taskName: def.name,
        plainInput,
        config: {
          retry: stepRetryOfTask(def),
          stepTimeout: durationToMicros(def._timeout, "timeout"),
        },
        endHooks: encodeEndHooks(options?.endHooks),
        among: namesOf(options?.among),
      });

      const ans = await this.#dispatch(call, decodeCtxRunDatabaseStepAnswer, "SEND");

      return decodeStepOutcome<O, E>(
        ans,
        def._signature.output,
        def._signature.errors ?? [],
        this.#valueCodec,
        undefined,
        this.ledger,
      );
    } catch (thrown) {
      return this.#endCall("ctx.runDatabaseStep", thrown);
    }
  }

  runChild<I, O, E>(
    workflow: DurableFunctionDefinition<I, O, E>,
    input: NoInfer<I>,
    options?: ChildOptions<I, O, E, ChildStepEndReason> & CandidateOptions<DurableFunctionDefinition<I, O, E>>,
  ): Promise<DurableChildOutcome<O, E>>;
  runChild<I, O>(
    workflow: GraphDefinition<I, O>,
    input: NoInfer<I>,
    options?: ChildOptions<I, O, never, ChildStepEndReason | EndJoinNotMet> & CandidateOptions<GraphDefinition<I, O>>,
  ): Promise<GraphChildOutcome<O>>;
  async runChild<I, O, E>(
    workflow: WorkflowDefinition<I, O, E>,
    input: NoInfer<I>,
    options?: {
      readonly deadline?: Duration | undefined;
      readonly priority?: number | undefined;
      readonly endHooks?: readonly EndHook<never>[] | undefined;
    } & CandidateOptions<AnyWorkflowDefinition>,
  ): Promise<unknown> {
    try {
      this.#requireOpenWakeUp();

      requireKnownOptions("ctx.runChild", options, CHILD_KEYS);

      // SAFETY: runtime check and wire contract guarantee this narrowed type.
      const def = workflow as unknown as AnyWorkflowDefInternal;
      const plainInput = carriedOrDefect(encodeSchemaBytes(def._signature.input, input), "ctx.step", "the step input");

      const call = encodeCtxRunChild({
        workflowName: def.name,
        version: def.version,
        plainInput,
        priorityOverride: options?.priority ?? null,
        whenParentEnds: "CANCEL",
        limitKey: stepLimitKey(def._runLimit, input, "ctx.runChild"),
        endHooks: encodeEndHooks(options?.endHooks),
        deadline:
          options?.deadline !== undefined
            ? { kind: "after_due", duration: durationToMicros(options.deadline, "deadline") }
            : { kind: "of_version" },
        among: namesOf(options?.among),
      });

      const ans = await this.#dispatch(call, decodeCtxRunChildAnswer, "START");

      return decodeStepOutcome<O, E>(
        ans,
        // SAFETY: schema runtime validator guarantees the value conforms to the declared type.
        def._signature.output as Schema<O>,
        def._signature.errors ?? [],
        this.#valueCodec,
        undefined,
        this.ledger,
      );
    } catch (thrown) {
      return this.#endCall("ctx.runChild", thrown);
    }
  }

  startChild<I, O, E>(
    workflow: DurableFunctionDefinition<I, O, E>,
    input: NoInfer<I>,
    options: ChildOptions<I, O, E, ChildStepEndReason> & CandidateOptions<DurableFunctionDefinition<I, O, E>> & { readonly whenParentEnds: ChildAtParentEnd },
  ): Promise<ChildPending<DurableChildOutcome<O, E>, DurableRunRef<I, O, E>>>;
  startChild<I, O>(
    workflow: GraphDefinition<I, O>,
    input: NoInfer<I>,
    options: ChildOptions<I, O, never, ChildStepEndReason | EndJoinNotMet> &
      CandidateOptions<GraphDefinition<I, O>> & { readonly whenParentEnds: ChildAtParentEnd },
  ): Promise<ChildPending<GraphChildOutcome<O>, GraphRunRef<I, O>>>;
  async startChild<I, O, E>(
    workflow: WorkflowDefinition<I, O, E>,
    input: NoInfer<I>,
    options: {
      readonly whenParentEnds: ChildAtParentEnd;
      readonly deadline?: Duration | undefined;
      readonly priority?: number | undefined;
      readonly endHooks?: readonly EndHook<never>[] | undefined;
    } & CandidateOptions<AnyWorkflowDefinition>,
  ): Promise<ChildPending<unknown, unknown>> {
    try {
      this.#requireOpenWakeUp();

      requireKnownOptions("ctx.startChild", options, START_CHILD_KEYS);

      // SAFETY: runtime check and wire contract guarantee this narrowed type.
      const def = workflow as unknown as AnyWorkflowDefInternal;
      const plainInput = carriedOrDefect(encodeSchemaBytes(def._signature.input, input), "ctx.step", "the step input");

      const call = encodeCtxStartChild({
        workflowName: def.name,
        version: def.version,
        plainInput,
        priorityOverride: options.priority ?? null,
        whenParentEnds: options.whenParentEnds,
        limitKey: stepLimitKey(def._runLimit, input, "ctx.startChild"),
        endHooks: encodeEndHooks(options.endHooks),
        deadline:
          options.deadline !== undefined
            ? { kind: "after_due", duration: durationToMicros(options.deadline, "deadline") }
            : { kind: "of_version" },
        among: namesOf(options.among),
      });

      const ans = await this.#dispatch(call, decodeCtxStartChildAnswer, "START");
      const childId = ans.childWorkflowRunId;

      if (childId === null) {
        throw new PerennialDefect("ctx.startChild", "core fact missing: the child handle names no child workflow run id");
      }

      const run = workflow.ref(makeWorkflowRunIdFromUuid(childId));

      const pending: ChildPendingInternal<unknown, unknown> = {
        ...this.#makePending<unknown>(
          ans,
          // SAFETY: schema runtime validator guarantees the value conforms to the declared type.
          def._signature.output as Schema<unknown>,
          def._signature.errors ?? [],
        ),
        run,
        _refusedStart: this.#refusedStart(ans.refused, def._signature.errors ?? []),
      };

      return Object.freeze(pending);
    } catch (thrown) {
      return this.#endCall("ctx.startChild", thrown);
    }
  }

  // ---- Recorded writes: a recorded call answers no passing fault and no lost reply (a replay handles them) ----

  send<I, O, E>(
    task: TaskDefinition<I, O, E>,
    input: NoInfer<I>,
    options?: SendOptions,
  ): Promise<RecordedSendOutcome<TaskRunRef<I, O, E>>> {
    // SAFETY: with no key the answer never lists `KEY_CONFLICT`.
    return this.#send("ctx.send", task, input, options, SEND_KEYS) as Promise<RecordedSendOutcome<TaskRunRef<I, O, E>>>;
  }

  sendKeyed<I, O, E>(
    task: TaskDefinition<I, O, E>,
    input: NoInfer<I>,
    options: KeyedSendOptions,
  ): Promise<RecordedKeyedSendOutcome<TaskRunRef<I, O, E>>> {
    return this.#send("ctx.sendKeyed", task, input, options, KEYED_SEND_KEYS);
  }

  async #send<I, O, E>(
    call: "ctx.send" | "ctx.sendKeyed",
    task: TaskDefinition<I, O, E>,
    input: NoInfer<I>,
    options: SendOptions | KeyedSendOptions | undefined,
    known: Readonly<Record<string, true>>,
  ): Promise<RecordedKeyedSendOutcome<TaskRunRef<I, O, E>>> {
    try {
      this.#requireOpenWakeUp();

      const notUtf8 = firstTextNotUtf8({ key: onceKeyText(options !== undefined && "key" in options ? options.key : undefined) });

      if (notUtf8 !== undefined) {
        return this.#notSent(makeInvalidCall("TEXT_NOT_UTF8", "SEND", notUtf8.message, notUtf8.field));
      }

      // SAFETY: public branded handle was constructed by this package with its internal metadata.
      const def = task as TaskDefinitionInternal<I, O, E>;
      const encodedPlainInput = encodeSchemaBytes(def._signature.input, input);

      if (!encodedPlainInput.ok) {
        return this.#notSent(makeInvalidCall(encodeRefusalCode(encodedPlainInput.error, "INPUT_REFUSED"), "SEND", encodedPlainInput.error.message, "input"));
      }

      const optionRefusal = firstSendOptionRefusal(options, known);

      if (optionRefusal !== undefined) {
        return this.#notSent(makeInvalidCall(optionRefusal.code, "SEND", optionRefusal.message, optionRefusal.field));
      }

      const runLimit = runLimitOrRefusal(def._runLimit, input, "ctx.send");

      if (!runLimit.ok) {
        return this.#notSent(makeInvalidCall(encodeRefusalCode(runLimit.error, "INPUT_REFUSED"), "SEND", runLimit.error.message, "input"));
      }

      const plainInput = encodedPlainInput.value;
      // SAFETY: `Queue` makes every queue, with its priority.
      const queue = (options?.queue ?? def._execution._queue) as QueueInternal;

      const encoded = encodingDurations(() =>
        encodeCtxSend({
          taskRunId: null,
          taskName: def.name,
          queueOverride: options?.queue?.name ?? null,
          priorityOverride: options?.priority ?? null,
          // The priority of a send that names none: the one of the queue that it goes to, as in `app.send`.
          queuePriority: queue._priority,
          maxAttempts: def._maxAttempts,
          retention: encodeOptCtxRetention(options?.retention),
          plainInput,
          due: encodeCtxDue(options?.delay),
          deadline: encodeStepDeadline(options?.startBy),
          once: encodeCtxOnce(options !== undefined && "key" in options ? options.key : undefined),
          runLimit: runLimit.value,
          trace: contextTrace(),
          sentAt: null,
        }),
      );

      if (encoded instanceof DurationNotWholeMicroseconds) {
        return this.#notSent(makeInvalidCall("DURATION_NOT_WHOLE_MICROSECONDS", "SEND", encoded.message, encoded.field));
      }

      const call = encoded;

      const dispatched = await this.#dispatchChecked(call, decodeCtxSendAnswer, "SEND");

      if (!dispatched.answered) {
        return this.#notSent(dispatched.invalid);
      }

      const ans = dispatched.answer;

      switch (ans.kind) {
        case "sent":
          return this.#outcome("SENT", { run: task.ref(makeTaskRunIdFromUuid(ans.taskRunId)) }, "ctx.send");
        case "key_replayed":
          requireKeyOfReplay(options !== undefined && "key" in options, "ctx.send");

          return this.#outcome("ALREADY_SENT", { run: task.ref(makeTaskRunIdFromUuid(ans.taskRunId)) }, "ctx.send");
        case "refused": {
          const ref = ans.refusal;

          switch (ref.kind) {
            case "key_conflict":
              return this.#outcome("KEY_CONFLICT", { run: task.ref(makeTaskRunIdFromUuid(ref.existingRunId)) }, "ctx.send");
            case "run_limit_full":
              return this.#notSent(runLimitFull("SEND", def._runLimit, ref.maxOpen));
            case "invalid_call":
              return this.#notSent(recordedInvalidCall("SEND", ref));
          }
        }
      }
    } catch (thrown) {
      return this.#endCall(call, thrown);
    }
  }

  #notSent<Why extends Reason>(reason: Reason): NotSent<Why> {
    // SAFETY: the caller states the reasons of its call as `Why`; the wire gives only those.
    return this.#outcome("NOT_SENT", { reason: reason as Why }, "ctx.send");
  }

  start<I, O, E>(
    workflow: DurableFunctionDefinition<I, O, E>,
    input: NoInfer<I>,
    options?: StartOptions,
  ): Promise<RecordedStartOutcome<DurableRunRef<I, O, E>>>;
  start<I, O>(
    workflow: GraphDefinition<I, O>,
    input: NoInfer<I>,
    options?: StartOptions,
  ): Promise<RecordedStartOutcome<GraphRunRef<I, O>>>;
  start<I, O, E>(
    workflow: WorkflowDefinition<I, O, E>,
    input: NoInfer<I>,
    options?: StartOptions,
  ): Promise<unknown> {
    return this.#start("ctx.start", workflow, input, options, START_KEYS);
  }

  startKeyed<I, O, E>(
    workflow: DurableFunctionDefinition<I, O, E>,
    input: NoInfer<I>,
    options: KeyedStartOptions,
  ): Promise<RecordedKeyedStartOutcome<DurableRunRef<I, O, E>>>;
  startKeyed<I, O>(
    workflow: GraphDefinition<I, O>,
    input: NoInfer<I>,
    options: KeyedStartOptions,
  ): Promise<RecordedKeyedStartOutcome<GraphRunRef<I, O>>>;
  startKeyed<I, O, E>(
    workflow: WorkflowDefinition<I, O, E>,
    input: NoInfer<I>,
    options: KeyedStartOptions,
  ): Promise<unknown> {
    return this.#start("ctx.startKeyed", workflow, input, options, KEYED_START_KEYS);
  }

  async #start<I, O, E>(
    call: "ctx.start" | "ctx.startKeyed",
    workflow: WorkflowDefinition<I, O, E>,
    input: NoInfer<I>,
    options: (StartOptions | KeyedStartOptions) | undefined,
    known: Readonly<Record<string, true>>,
  ): Promise<unknown> {
    try {
      this.#requireOpenWakeUp();

      const notUtf8 = firstTextNotUtf8({ key: onceKeyText(options !== undefined && "key" in options ? options.key : undefined) });

      if (notUtf8 !== undefined) {
        return this.#notStarted(makeInvalidCall("TEXT_NOT_UTF8", "START", notUtf8.message, notUtf8.field));
      }

      // SAFETY: runtime check and wire contract guarantee this narrowed type.
      const def = workflow as unknown as AnyWorkflowDefInternal;
      const encodedPlainInput = encodeSchemaBytes(def._signature.input, input);

      if (!encodedPlainInput.ok) {
        return this.#notStarted(makeInvalidCall(encodeRefusalCode(encodedPlainInput.error, "INPUT_REFUSED"), "START", encodedPlainInput.error.message, "input"));
      }

      const optionRefusal = firstSendOptionRefusal(options, known);

      if (optionRefusal !== undefined) {
        return this.#notStarted(makeInvalidCall(optionRefusal.code, "START", optionRefusal.message, optionRefusal.field));
      }

      const runLimit = runLimitOrRefusal(def._runLimit, input, "ctx.start");

      if (!runLimit.ok) {
        return this.#notStarted(makeInvalidCall(encodeRefusalCode(runLimit.error, "INPUT_REFUSED"), "START", runLimit.error.message, "input"));
      }

      const plainInput = encodedPlainInput.value;

      const encoded = encodingDurations(() =>
        encodeCtxStart({
          workflowRunId: null,
          workflowName: def.name,
          version: def.version,
          priorityOverride: options?.priority ?? null,
          retention: encodeOptCtxRetention(options?.retention),
          plainInput,
          due: encodeCtxDue(options?.delay),
          deadline:
            options?.deadline !== undefined
              ? { kind: "after_due", duration: durationToMicros(options.deadline, "deadline") }
              : { kind: "of_version" },
          once: encodeCtxOnce(options?.key),
          runLimit: runLimit.value,
          trace: contextTrace(),
          startedAt: null,
        }),
      );

      if (encoded instanceof DurationNotWholeMicroseconds) {
        return this.#notStarted(makeInvalidCall("DURATION_NOT_WHOLE_MICROSECONDS", "START", encoded.message, encoded.field));
      }

      const call = encoded;

      const dispatched = await this.#dispatchChecked(call, decodeCtxStartAnswer, "START");

      if (!dispatched.answered) {
        return this.#notStarted(dispatched.invalid);
      }

      const ans = dispatched.answer;

      switch (ans.kind) {
        case "started":
          return this.#outcome("STARTED", { run: workflow.ref(makeWorkflowRunIdFromUuid(ans.workflowRunId)) }, "ctx.start");
        case "key_replayed":
          requireKeyOfReplay(options !== undefined && "key" in options, "ctx.start");

          return this.#outcome(
            "ALREADY_STARTED",
            { run: workflow.ref(makeWorkflowRunIdFromUuid(ans.workflowRunId)) },
            "ctx.start",
          );
        case "refused": {
          const ref = ans.refusal;

          switch (ref.kind) {
            case "key_conflict":
              return this.#outcome(
                "KEY_CONFLICT",
                { run: workflow.ref(makeWorkflowRunIdFromUuid(ref.existingRunId)) },
                "ctx.start",
              );
            case "run_limit_full":
              return this.#notStarted(runLimitFull("START", def._runLimit, ref.maxOpen));
            case "invalid_call":
              return this.#notStarted(recordedInvalidCall("START", ref));
          }
        }
      }
    } catch (thrown) {
      return this.#endCall(call, thrown);
    }
  }

  #notStarted<Why extends Reason>(reason: Reason): NotStarted<Why> {
    // SAFETY: the caller states the reasons of its call as `Why`; the wire gives only those.
    return this.#outcome("NOT_STARTED", { reason: reason as Why }, "ctx.start");
  }

  signal<N extends string, P, M extends MatchKey>(
    run: AnyWorkflowRunRef,
    signal: SignalDefinition<N, P, never, M>,
    payload: NoInfer<P>,
    ...options: SignalArguments<M>
  ): Promise<RecordedSignalOutcome<SignalSent>>;
  signal<N extends string, P, R, M extends MatchKey>(
    run: AnyDurableRunRef,
    signal: SignalDefinition<N, P, R, M>,
    payload: NoInfer<P>,
    ...options: SignalArguments<M>
  ): Promise<RecordedSignalOutcome<SentAnswer<R>>>;
  async signal(
    run: AnyWorkflowRunRef,
    signal: AnySignal,
    payload: unknown,
    options?: SignalOptions,
  ): Promise<unknown> {
    try {
      this.#requireOpenWakeUp();

      const unknown = unknownOption(options, SIGNAL_KEYS);

      if (unknown !== undefined) {
        return this.#notSignaled(makeInvalidCall(unknown.code, "SIGNAL", unknown.message, unknown.field));
      }

      const notUtf8 = firstTextNotUtf8({ matchKey: options?.matchKey, dedupKey: options?.dedupKey });

      if (notUtf8 !== undefined) {
        return this.#notSignaled(makeInvalidCall("TEXT_NOT_UTF8", "SIGNAL", notUtf8.message, notUtf8.field));
      }

      // SAFETY: public branded handle was constructed by this package with its internal metadata.
      const sigDef = signal as SignalDefinitionInternal<string, unknown, unknown>;
      const encodedPayloadBytes = encodeSchemaBytes(sigDef._payloadSchema, payload);

      if (!encodedPayloadBytes.ok) {
        return this.#notSignaled(makeInvalidCall(encodeRefusalCode(encodedPayloadBytes.error, "PAYLOAD_REFUSED"), "SIGNAL", encodedPayloadBytes.error.message, "payload"));
      }

      // Every argument is read before the request id, which is a step of the run. A refusal after it would leave the step in
      // the journal, and the corrected code would not meet it again.
      const target = { workflowRunId: workflowRunIdToUuid(run.id), retention: PLACE_NOT_KNOWN };
      const expected = expectedWorkflowOf(run);
      const matchKey = matchKeyOnWire(sigDef, options?.matchKey);

      const dedup =
        options?.dedupKey !== undefined ? ({ kind: "by_key", key: options.dedupKey } as const) : ({ kind: "by_request_id" } as const);

      const requestId = await this.newId();

      const call = encodeCtxSignal({
        target,
        expected,
        signalName: sigDef.name,
        payload: encodedPayloadBytes.value,
        matchKey,
        dedup,
        requestId,
      });

      const dispatched = await this.#dispatchChecked(call, decodeCtxSignalAnswer, "SIGNAL");

      if (!dispatched.answered) {
        return this.#notSignaled(dispatched.invalid);
      }

      const typedAns = dispatched.answer;

      if (typedAns.kind === "refused") {
        return this.#notSignaled(decodeCtxSignalRefusal(typedAns.refusal, "SIGNAL"));
      }

      const sent = this.#signalSent(run.id, typedAns, sigDef._replySchema);

      return this.#outcome("SIGNALED", { sent }, "ctx.signal");
    } catch (thrown) {
      return this.#endCall("ctx.signal", thrown);
    }
  }

  /** The `SignalSent` (or `SignalAwaitingReply`) of an accepted signal answer. */
  #signalSent(
    run: WorkflowRunId,
    typedAns: Extract<CtxSignalAns, { readonly kind: "accepted" }>,
    replySchema: Schema<unknown> | undefined,
  ): SignalSent {
    const inner = typedAns.answer;
    const delivery: SignalDelivery = inner.kind === "duplicate" ? "DUPLICATE" : inner.delivery;

    const buffered: number | null =
      inner.kind === "accepted" ? inner.buffered : inner.kind === "already_applied" ? inner.buffered : null;

    return makeSignalSentOrAwaiting(
      run,
      delivery,
      buffered,
      inner.signalSeq,
      typedAns.sent,
      replySchema,
    );
  }

  #notSignaled<Why extends Reason>(reason: Reason): NotSignaled<Why> {
    // SAFETY: the caller states the reasons of its call as `Why`; the wire gives only those.
    return this.#outcome("NOT_SIGNALED", { reason: reason as Why }, "ctx.signal");
  }

  signalOrStart<I, O, E, N extends string, P, R, M extends MatchKey>(
    workflow: DurableFunctionDefinition<I, O, E>,
    input: NoInfer<I>,
    signal: SignalDefinition<N, P, R, M>,
    payload: NoInfer<P>,
    options: SignalOrStartOptions<M>,
  ): Promise<RecordedSignalOrStartOutcome<DurableRunRef<I, O, E>, SentAnswer<R>>>;
  signalOrStart<I, O, N extends string, P, M extends MatchKey>(
    workflow: GraphDefinition<I, O>,
    input: NoInfer<I>,
    signal: SignalDefinition<N, P, never, M>,
    payload: NoInfer<P>,
    options: SignalOrStartOptions<M>,
  ): Promise<RecordedSignalOrStartOutcome<GraphRunRef<I, O>, SignalSent>>;
  async signalOrStart(
    workflow: AnyWorkflowDefinition,
    input: unknown,
    signal: AnySignal,
    payload: unknown,
    options: SignalOrStartOptions,
  ): Promise<unknown> {
    try {
      this.#requireOpenWakeUp();

      const notUtf8 = firstTextNotUtf8({ key: onceKeyText(options.key), matchKey: options.matchKey, dedupKey: options.dedupKey });

      if (notUtf8 !== undefined) {
        return this.#notSignaledOrStarted(makeInvalidCall("TEXT_NOT_UTF8", "SIGNAL_OR_START", notUtf8.message, notUtf8.field));
      }

      // SAFETY: runtime check and wire contract guarantee this narrowed type.
      const def = workflow as unknown as AnyWorkflowDefInternal;
      // SAFETY: public branded handle was constructed by this package with its internal metadata.
      const sigDef = signal as SignalDefinitionInternal<string, unknown, unknown>;
      const encodedInput = encodeSchemaBytes(def._signature.input, input);

      if (!encodedInput.ok) {
        return this.#notSignaledOrStarted(
          makeInvalidCall(encodeRefusalCode(encodedInput.error, "INPUT_REFUSED"), "SIGNAL_OR_START", encodedInput.error.message, "input"),
        );
      }

      const optionRefusal = firstSendOptionRefusal(options, SIGNAL_OR_START_KEYS);

      if (optionRefusal !== undefined) {
        return this.#notSignaledOrStarted(
          makeInvalidCall(optionRefusal.code, "SIGNAL_OR_START", optionRefusal.message, optionRefusal.field),
        );
      }

      const runLimit = runLimitOrRefusal(def._runLimit, input, "ctx.signalOrStart");

      if (!runLimit.ok) {
        return this.#notSignaledOrStarted(makeInvalidCall(encodeRefusalCode(runLimit.error, "INPUT_REFUSED"), "SIGNAL_OR_START", runLimit.error.message, "input"));
      }

      const encodedPayload = encodeSchemaBytes(sigDef._payloadSchema, payload);

      if (!encodedPayload.ok) {
        return this.#notSignaledOrStarted(
          makeInvalidCall(encodeRefusalCode(encodedPayload.error, "PAYLOAD_REFUSED"), "SIGNAL_OR_START", encodedPayload.error.message, "payload"),
        );
      }

      const plainInput = encodedInput.value;
      const payloadBytes = encodedPayload.value;

      const encoded = encodingDurations(() =>
        encodeCtxSignalOrStart({
          start: {
            workflowRunId: null,
            workflowName: def.name,
            version: def.version,
            priorityOverride: options.priority ?? null,
            retention: encodeOptCtxRetention(options.retention),
            plainInput,
            due: encodeCtxDue(options.delay),
            deadline:
              options.deadline !== undefined
                ? { kind: "after_due", duration: durationToMicros(options.deadline, "deadline") }
                : { kind: "of_version" },
            once: encodeCtxOnce(options.key),
            runLimit: runLimit.value,
            trace: contextTrace(),
            startedAt: null,
          },
          signalName: sigDef.name,
          payload: payloadBytes,
          matchKey: matchKeyOnWire(sigDef, options.matchKey),
          dedup:
            options.dedupKey !== undefined ? { kind: "by_key", key: options.dedupKey } : { kind: "by_request_id" },
        }),
      );

      if (encoded instanceof DurationNotWholeMicroseconds) {
        return this.#notSignaledOrStarted(makeInvalidCall("DURATION_NOT_WHOLE_MICROSECONDS", "SIGNAL_OR_START", encoded.message, encoded.field));
      }

      const call = encoded;

      const dispatched = await this.#dispatchChecked(call, decodeCtxSignalOrStartAnswer, "SIGNAL_OR_START");

      if (!dispatched.answered) {
        return this.#notSignaledOrStarted(dispatched.invalid);
      }

      const typedAns = dispatched.answer;

      if (typedAns.kind === "refused") {
        const refusal = decodeCtxSignalOrStartRefusal(typedAns.refusal, def._runLimit);

        return this.#notSignaledOrStarted(refusal);
      }

      const wfId = makeWorkflowRunIdFromUuid(typedAns.workflowRunId);

      if (typedAns.kind === "started_with_signal") {
        const sent = makeSignalSentOrAwaiting(
          wfId,
          typedAns.delivery,
          typedAns.buffered,
          typedAns.signalSeq,
          typedAns.sent,
          sigDef._replySchema,
        );

        return this.#outcome("STARTED_WITH_SIGNAL", { run: workflow.ref(wfId), sent }, "ctx.signalOrStart");
      }

      const inner = typedAns.answer;
      const delivery: SignalDelivery = inner.kind === "duplicate" ? "DUPLICATE" : inner.delivery;

      const buffered: number | null =
        inner.kind === "accepted" ? inner.buffered : inner.kind === "already_applied" ? inner.buffered : null;

      const sent = makeSignalSentOrAwaiting(
        wfId,
        delivery,
        buffered,
        inner.signalSeq,
        typedAns.sent,
        sigDef._replySchema,
      );

      return this.#outcome("SIGNALED_OPEN_RUN", { run: workflow.ref(wfId), sent }, "ctx.signalOrStart");
    } catch (thrown) {
      return this.#endCall("ctx.signalOrStart", thrown);
    }
  }

  #notSignaledOrStarted<Why extends Reason>(reason: Reason): NotSignaledOrStarted<Why> {
    // SAFETY: the caller states the reasons of its call as `Why`; the wire gives only those.
    return this.#outcome("NOT_SIGNALED_OR_STARTED", { reason: reason as Why }, "ctx.signalOrStart");
  }

  // ---- Recorded reads ----

  state(run: AnyTaskRunRef): Promise<Found<TaskRunFacts> | NotRead<RecordedStateReadReason>>;
  state(run: AnyWorkflowRunRef): Promise<Found<WorkflowRunFacts> | NotRead<RecordedStateReadReason>>;
  async state(run: AnyRunRef): Promise<unknown> {
    try {
      this.#requireOpenWakeUp();

      const isWf = isWorkflowRunRef(run);

      const call = encodeCtxReadOtherRun({
        target: this.#readTarget(run),
        what: { kind: "state" },
      });

      const dispatched = await this.#dispatchChecked(call, decodeCtxReadOtherRunAnswer, "STATE");

      if (!dispatched.answered) {
        return this.#notRead(dispatched.invalid, "ctx.state");
      }

      const typedAns = dispatched.answer;

      switch (typedAns.kind) {
        case "refused":
          return this.#notRead(this.#readRefusal(typedAns.refusal, "STATE", isWf), "ctx.state");
        case "workflow_state":
          return this.#outcome("FOUND", { value: decodeWorkflowRunFacts(typedAns.state, "STATE") }, "ctx.state");
        case "task_state":
          return this.#outcome("FOUND", { value: decodeTaskRunFacts(typedAns.state) }, "ctx.state");
        case "not_published":
        case "task_published":
        case "workflow_published":
          throw new PerennialDefect("ctx.state", `unexpected state read answer kind ${typedAns.kind}`);
      }
    } catch (thrown) {
      return this.#endCall("ctx.state", thrown);
    }
  }

  #notRead<Why extends Reason>(reason: Reason, subject: string): NotRead<Why> {
    // SAFETY: the caller states the reasons of its call as `Why`; the wire gives only those.
    return this.#outcome("NOT_READ", { reason: reason as Why }, subject);
  }

  /** The read target of a ref: the run id with its retention, and the definition name that the core checks. */
  #readTarget(run: AnyRunRef): Parameters<typeof encodeCtxReadOtherRun>[0]["target"] {
    return isWorkflowRunRef(run)
      ? {
          kind: "workflow_run",
          run: {
            workflowRunId: workflowRunIdToUuid(run.id),
            retention: PLACE_NOT_KNOWN,
          },
          expected: expectedWorkflowOf(run),
        }
      : {
          kind: "task_run",
          run: {
            taskRunId: taskRunIdToUuid(run.id),
            retention: PLACE_NOT_KNOWN,
          },
          expected: refDefinitionOf(knownTaskName(run)),
        };
  }

  #readRefusal(
    refusal: CtxReadOtherRunAnsRefusedRefusal,
    call: CallName,
    isWorkflow: boolean,
  ): RunNotFound | RunDroppedByRetention | RunDroppedOutsideRetention | RunNotFoundMayStillCommit | RunOfAnotherDefinition {
    switch (refusal.kind) {
      case "run_of_another_definition":
        return makeRunOfAnotherDefinition(call, "RUN_OF_ANOTHER_DEFINITION", isWorkflow, refusal.found);
      case "run_not_found":
        return makeAbsentRefusal("RUN_NOT_FOUND", call);
      case "run_dropped_by_retention":
        return makeAbsentRefusal("RUN_DROPPED_BY_RETENTION", call);
      case "run_dropped_outside_retention":
        return makeAbsentRefusal("RUN_DROPPED_OUTSIDE_RETENTION", call);
      case "run_not_found_may_still_commit":
        return makeAbsentRefusal("RUN_NOT_FOUND_MAY_STILL_COMMIT", call);
    }
  }

  async published<V>(run: AnyRunRef, published: PublishedValue<V>): Promise<RecordedPublishedReadOutcome<V>> {
    try {
      this.#requireOpenWakeUp();

      const isWf = isWorkflowRunRef(run);
      // SAFETY: public branded handle was constructed by this package with its internal metadata.
      const pub = published as PublishedValueInternal<V>;

      const call = encodeCtxReadOtherRun({
        target: this.#readTarget(run),
        what: { kind: "published_value", valueName: pub.name },
      });

      const dispatched = await this.#dispatchChecked(call, decodeCtxReadOtherRunAnswer, "PUBLISHED");

      if (!dispatched.answered) {
        return this.#notRead(dispatched.invalid, "ctx.published");
      }

      const typedAns = dispatched.answer;

      switch (typedAns.kind) {
        case "workflow_published":
        case "task_published": {
          const role = typedAns.kind === "workflow_published" ? typedAns.codecRole : "PUBLISHED_VALUE";

          const root =
            typedAns.kind === "workflow_published"
              ? makeWorkflowRunIdFromUuid(typedAns.codecRoot)
              : codecRootOfTask(typedAns.codecRoot, "ctx.published");

          const what = "the published value of a run";

          const unwrapped = decodedOrUnreadable(
            plainBytesOf(typedAns.storedValue, this.#valueCodec, role, root),
            "RECORDED_CALL",
            role,
            what,
            this.ledger,
          );

          if (!unwrapped.ok) {
            return this.#notRead(makeValueErased("PUBLISHED", "published value erased by value codec"), "ctx.published");
          }

          const value = decodedOrUnreadable(
            decodeSchemaBytes(pub._schema, unwrapped.bytes),
            "RECORDED_CALL",
            schemaTypeText(pub._schema),
            what,
            this.ledger,
          );

          return this.#outcome("PUBLISHED", { value }, "ctx.published");
        }

        case "not_published":
          return this.#outcome("NOT_PUBLISHED_YET", {}, "ctx.published");
        case "refused":
          return this.#notRead(this.#readRefusal(typedAns.refusal, "PUBLISHED", isWf), "ctx.published");
        case "task_state":
        case "workflow_state":
          throw new PerennialDefect("ctx.published", `unexpected published read answer kind ${typedAns.kind}`);
      }
    } catch (thrown) {
      return this.#endCall("ctx.published", thrown);
    }
  }

  // ---- Progress writes: no outcome ----

  async publish<V>(published: PublishedValue<V>, value: NoInfer<V>): Promise<void> {
    try {
      this.#requireOpenWakeUp();

      // SAFETY: public branded handle was constructed by this package with its internal metadata.
      const pub = published as PublishedValueInternal<V>;
      const plainValue = encodedOrDefect(encodeSchemaBytes(pub._schema, value), "ctx.publish", `the value of \`${pub.name}\``);
      const call = encodeCtxPublish({ name: pub.name, plainValue });
      const dispatched = await this.#dispatchChecked(call, decodeCtxPublishAnswer, "PUBLISH");

      if (!dispatched.answered) {
        throw new PerennialDefect("ctx.publish", `${dispatched.invalid.code}: ${dispatched.invalid.detail}`);
      }
    } catch (thrown) {
      return this.#endCall("ctx.publish", thrown);
    }
  }

  async reply<R>(
    received: SignalReceived<string, unknown, R> & TakesReply<R>,
    value: NoInfer<R>,
  ): Promise<void> {
    try {
      this.#requireOpenWakeUp();

      // SAFETY: runtime check and wire contract guarantee this narrowed type.
      const rec = received as unknown as SignalReceivedInternal<string, unknown, R>;

      if (rec._replySchema === undefined) {
        throw new PerennialDefect("ctx.reply", "signal does not declare a reply schema");
      }

      const plainValue = encodedOrDefect(encodeSchemaBytes(rec._replySchema, value), "ctx.reply", "the reply value");

      const call = encodeCtxReply({
        received: {
          signalSeq: rec._signalSeq,
          payload: rec._rawPayload,
          matchKey: rec.matchKey ?? null,
          sentAt: timeToMicros(rec.sentAt),
          dedupDigest: rec._dedupDigest,
        },
        plainValue,
      });

      // The core answers nothing: a second reply to one signal quarantines the run, which the core records.
      await this.#dispatch(call, decodeCtxReplyAnswer, "REPLY");
    } catch (thrown) {
      return this.#endCall("ctx.reply", thrown);
    }
  }

  // ---- Waits ----

  async wait<A>(
    member: WaitMember<A>,
    options: { readonly until: Duration | Date | Instant; readonly unfinished?: Unfinished | undefined },
  ): Promise<A | TimeReached> {
    try {
      this.#requireOpenWakeUp();

      requireKnownOptions("ctx.wait", options, WAIT_MEMBER_KEYS);

      const members = [member];
      const ans = await this.#waitFirstAt(members, options);

      if (ans.kind === "time_reached") {
        return makeOutcome("TIME_REACHED", { reachedAt: microsToInstant(ans.reachedAt) }, undefined, "ctx.wait");
      }

      // SAFETY: the answer decoded with the types of `member`.
      return this.#firstAnswer(ans, members) as A;
    } catch (thrown) {
      return this.#endCall("ctx.wait", thrown);
    }
  }

  /** The answer of the core to a wait for the first of `members`, which the core knows by their positions. */
  async #waitFirstAt(members: readonly WaitMember<unknown>[], options: WaitFirstOptions): Promise<CtxWaitFirstAns> {
    const unfinished = options.unfinished ?? DEFAULT_UNFINISHED;

    const call = encodeCtxWaitFirst({
      members: members.map(encodeWaitFirstMember),
      until: { kind: "bound", target: encodeWaitUntil(options.until) },
      others: unfinished,
    });

    const ans = await this.#dispatch(call, decodeCtxWaitFirstAnswer, "WAIT");

    if (unfinished === "STOP") {
      for (const member of members) {
        // SAFETY: a wait member is one of the internal members of this package, told apart by `_waitKind`.
        const raw = member as unknown as PendingInternal<unknown> | SignalArrivalInternal | ChangeMemberInternal<unknown>;

        if (raw._waitKind === "PENDING") {
          this.#forgetRefusedStart(raw);
        }
      }
    }

    return ans;
  }

  async waitFirst<const M extends NamedWaitMembers>(
    members: M & TwoOrMoreMembers<M>,
    options: WaitFirstOptions,
  ): Promise<FirstOf<M> | TimeReached> {
    try {
      this.#requireOpenWakeUp();

      requireKnownOptions("ctx.waitFirst", options, WAIT_MEMBER_KEYS);

      // The order of the keys is the order of the positions that the engine records.
      const names = Object.keys(members);
      const listed: WaitMember<unknown>[] = Object.values(members);

      // The type refuses one name; a program with no type check can give it, or none.
      const prototype: unknown = Object.getPrototypeOf(members);

      // `{ __proto__: member }` sets the prototype: the member is not among the keys.
      if (prototype !== Object.prototype && prototype !== null) {
        throw new PerennialDefect("ctx.waitFirst", "the members of waitFirst are not a plain object; `__proto__` is no member name");
      }

      if (names.length < NAMED_MEMBER_MINIMUM || names.length > NAMED_MEMBER_MAXIMUM) {
        throw new PerennialDefect("ctx.waitFirst", `waitFirst takes ${NAMED_MEMBER_MINIMUM} to ${NAMED_MEMBER_MAXIMUM} named members, not ${names.length}; one member is \`wait\`, a longer list is \`waitFirstList\``);
      }

      const misnamed = names.find((name) => !isMemberName(name));

      if (misnamed !== undefined) {
        throw new PerennialDefect("ctx.waitFirst", `${JSON.stringify(misnamed)} is no member name: a name is an identifier, not _ alone and not __proto__`);
      }

      const ans = await this.#waitFirstAt(listed, options);

      if (ans.kind === "time_reached") {
        return makeOutcome("TIME_REACHED", { reachedAt: microsToInstant(ans.reachedAt) }, undefined, "ctx.waitFirst");
      }

      const name = names[ans.member];

      if (name === undefined) {
        throw new PerennialDefect("ctx.waitFirst", `member index ${ans.member} out of bounds`);
      }

      const first = makeOutcome("FIRST", { member: name, answer: this.#firstAnswer(ans, listed) }, undefined, "ctx.waitFirst");

      // SAFETY: `name` is the key of the member whose answer this is, so the two go together as `FirstOf` states.
      return first as unknown as FirstOf<M>;
    } catch (thrown) {
      return this.#endCall("ctx.waitFirst", thrown);
    }
  }

  async waitFirstList<A>(members: readonly WaitMember<A>[], options: WaitFirstOptions): Promise<FirstOfList<A> | TimeReached> {
    try {
      this.#requireOpenWakeUp();

      requireKnownOptions("ctx.waitFirstList", options, WAIT_MEMBER_KEYS);

      if (members.length === 0) {
        throw new PerennialDefect("ctx.waitFirstList", "waitFirstList takes 1 to 10,000 members, and the list is empty");
      }

      const ans = await this.#waitFirstAt(members, options);

      if (ans.kind === "time_reached") {
        return makeOutcome("TIME_REACHED", { reachedAt: microsToInstant(ans.reachedAt) }, undefined, "ctx.waitFirstList");
      }

      if (members[ans.member] === undefined) {
        throw new PerennialDefect("ctx.waitFirstList", `member index ${ans.member} out of bounds`);
      }

      // SAFETY: the answer decoded with the types of the member at `ans.member`, one of the `WaitMember<A>` of the list.
      const answer = this.#firstAnswer(ans, members) as A;

      return makeOutcome("FIRST_OF_LIST", { index: ans.member, answer }, undefined, "ctx.waitFirstList");
    } catch (thrown) {
      return this.#endCall("ctx.waitFirstList", thrown);
    }
  }

  /** The answer of the member that came first. */
  #firstAnswer(ans: Exclude<CtxWaitFirstAns, { readonly kind: "time_reached" }>, members: readonly WaitMember<unknown>[]): unknown {
    switch (ans.kind) {
      case "step_ended": {
        // SAFETY: runtime check and wire contract guarantee this narrowed type.
        const pending = members[ans.member] as unknown as PendingInternal<unknown>;

        this.#forgetRefusedStart(pending);

        return decodeStepOutcome(
          ans.outcome,
          pending._outputSchema,
          pending._declaredErrors,
          this.#valueCodec,
          codecRootOf(pending._taskRunId, pending._childWorkflowRunId),
          this.ledger,
        );
      }

      case "signal_received": {
        // SAFETY: runtime check and wire contract guarantee this narrowed type.
        const arr = members[ans.member] as unknown as SignalArrivalInternal;

        return decodeSignalReceived(arr, ans.signal, this.ledger);
      }

      case "end_requested":
        return makeEndRequested(
          ans.requested.requestedAt,
          ans.requested.windowEndsAt,
          ans.requested.reason,
          ans.requested.commandId,
        );
      case "changed": {
        // SAFETY: runtime check and wire contract guarantee this narrowed type.
        const cm = members[ans.member] as unknown as ChangeMemberInternal<unknown>;

        return decodeChangeAnswer(ans.answer, cm, this.#valueCodec, this.ledger);
      }
    }
  }

  async #runWaitAll(
    members: readonly WaitMember<unknown>[],
    options?: {
      readonly until?: Duration | Date | Instant | undefined;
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
      case "time_reached":
        return makeOutcome("TIME_REACHED", { reachedAt: microsToInstant(ans.reachedAt) }, undefined, "ctx.waitAll");

      case "early_signal": {
        // SAFETY: runtime check and wire contract guarantee this narrowed type.
        const arr = early[ans.member] as unknown as SignalArrivalInternal | undefined;

        if (arr === undefined) {
          throw new PerennialDefect("ctx.waitAll", `early signal index ${ans.member} out of bounds`);
        }

        return decodeSignalReceived(arr, ans.signal, this.ledger);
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
            throw new PerennialDefect("ctx.waitAll", `waitAll member count mismatch at index ${i}`);
          }

          if (item.kind === "step") {
            // SAFETY: runtime check and wire contract guarantee this narrowed type.
            const pending = member as unknown as PendingInternal<unknown>;

            this.#forgetRefusedStart(pending);

            results.push(
              decodeStepOutcome(
                item.outcome,
                pending._outputSchema,
                pending._declaredErrors,
                this.#valueCodec,
                codecRootOf(pending._taskRunId, pending._childWorkflowRunId),
                this.ledger,
              ),
            );
          } else {
            // SAFETY: runtime check and wire contract guarantee this narrowed type.
            const cm = member as unknown as ChangeMemberInternal<unknown>;

            results.push(decodeChangeAnswer(item.answer, cm, this.#valueCodec, this.ledger));
          }
        }

        return results;
      }
    }
  }

  waitAll<const M extends readonly Pending<unknown>[]>(
    members: M & { readonly length: WaitMemberCount },
  ): Promise<{ readonly [K in keyof M]: AnswerOf<M[K]> }>;
  waitAll<
    const M extends readonly WaitMember<unknown, "Pending" | "ChangeOf">[],
    const S extends readonly WaitMember<unknown, "SignalArrival">[] = readonly [],
  >(
    members: M & { readonly length: WaitMemberCount },
    options: { readonly until: Duration | Date | Instant; readonly onSignal?: S | undefined },
  ): Promise<{ readonly [K in keyof M]: AnswerOf<M[K]> } | AnswerOf<S[number]> | TimeReached>;
  async waitAll(
    members: readonly WaitMember<unknown>[],
    options?: {
      readonly until?: Duration | Date | Instant | undefined;
      readonly onSignal?: readonly WaitMember<unknown, "SignalArrival">[] | undefined;
    },
  ): Promise<never> {
    try {
      this.#requireOpenWakeUp();

      requireKnownOptions("ctx.waitAll", options, WAIT_ALL_KEYS);

      // SAFETY: the overloads above give the answer type that the wait decoder builds.
      return (await this.#runWaitAll(members, options)) as never;
    } catch (thrown) {
      return this.#endCall("ctx.waitAll", thrown);
    }
  }

  waitAllList<A>(pending: readonly Pending<A>[]): Promise<readonly A[]>;
  waitAllList<A, const S extends readonly WaitMember<unknown, "SignalArrival">[] = readonly []>(
    members: readonly WaitMember<A, "Pending" | "ChangeOf">[],
    options: { readonly until: Duration | Date | Instant; readonly onSignal?: S | undefined },
  ): Promise<readonly A[] | AnswerOf<S[number]> | TimeReached>;
  async waitAllList(
    members: readonly WaitMember<unknown>[],
    options?: {
      readonly until?: Duration | Date | Instant | undefined;
      readonly onSignal?: readonly WaitMember<unknown, "SignalArrival">[] | undefined;
    },
  ): Promise<never> {
    try {
      this.#requireOpenWakeUp();

      requireKnownOptions("ctx.waitAllList", options, WAIT_ALL_KEYS);

      // SAFETY: the overloads above give the answer type that the wait decoder builds.
      return (await this.#runWaitAll(members, options)) as never;
    } catch (thrown) {
      return this.#endCall("ctx.waitAllList", thrown);
    }
  }

  async stopSteps(pending: readonly Pending<unknown>[]): Promise<void> {
    try {
      this.#requireOpenWakeUp();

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

      for (const stopped of pending) {
        // SAFETY: runtime check and wire contract guarantee this narrowed type.
        this.#forgetRefusedStart(stopped as unknown as PendingInternal<unknown>);
      }
    } catch (thrown) {
      return this.#endCall("ctx.stopSteps", thrown);
    }
  }

  async sleep(until: Duration | Date | Instant): Promise<void> {
    try {
      this.#requireOpenWakeUp();

      const call = encodeCtxSleep({ target: encodeWaitUntil(until) });
      await this.#dispatch(call, decodeCtxSleepAnswer, "WAIT");
    } catch (thrown) {
      return this.#endCall("ctx.sleep", thrown);
    }
  }

  // ---- Records, ids, time ----

  async record<V>(value: Schema<V>, compute: () => V): Promise<Ok<V> | Err<InvalidCall<RecordedValueInvalid>>> {
    try {
      this.#requireOpenWakeUp();

      const beginCall = encodeCtxRecordBegin({});
      const begin = await this.#dispatchChecked(beginCall, decodeCtxRecordBeginAnswer, "START");

      if (!begin.answered) {
        return this.#recordRefused(begin.invalid);
      }

      const typedBegin = begin.answer;

      if (typedBegin.kind === "recorded") {
        return this.#recordedValue(value, typedBegin.outcome);
      }

      let computedVal: V;

      try {
        computedVal = compute();
      } catch (err) {
        const thrown = readThrown(err);

        const finishCall = encodeCtxRecordFinish({
          slot: typedBegin.slot,
          computed: { kind: "raised", errorType: thrown.kind === "ERROR" ? thrown.name : typeof err, message: thrown.message },
        });

        void (await this.#dispatchChecked(finishCall, decodeCtxRecordFinishAnswer, "START"));
        throw err;
      }

      const encodedEncodedBytes = encodeSchemaBytes(value, computedVal);

      // Such a value is not sent: the core records the failure that it records for any value over the bound of a recorded
      // value, and the slot of the record is closed.
      if (!encodedEncodedBytes.ok && encodedEncodedBytes.error.kind === "VALUE_TOO_LARGE") {
        const finishCall = encodeCtxRecordFinish({ slot: typedBegin.slot, computed: { kind: "above_stored_maximum" } });
        const finished = await this.#dispatchChecked(finishCall, decodeCtxRecordFinishAnswer, "START");

        return finished.answered ? this.#recordedValue(value, finished.answer) : this.#recordRefused(finished.invalid);
      }

      if (!encodedEncodedBytes.ok) {
        const finishCall = encodeCtxRecordFinish({
          slot: typedBegin.slot,
          computed: { kind: "raised", errorType: "EncodeFailure", message: encodedEncodedBytes.error.message },
        });

        void (await this.#dispatchChecked(finishCall, decodeCtxRecordFinishAnswer, "START"));

        throw new PerennialDefect("ctx.record", `the computed value cannot be encoded: ${encodedEncodedBytes.error.message}`);
      }

      const encodedBytes = encodedEncodedBytes.value;

      const finishCall = encodeCtxRecordFinish({
        slot: typedBegin.slot,
        computed: { kind: "value", value: encodedBytes },
      });

      const finished = await this.#dispatchChecked(finishCall, decodeCtxRecordFinishAnswer, "START");

      if (!finished.answered) {
        return this.#recordRefused(finished.invalid);
      }

      return this.#recordedValue(value, finished.answer);
    } catch (thrown) {
      return this.#endCall("ctx.record", thrown);
    }
  }

  /** The value of a finished record slot, or the refusal that the slot recorded. */
  #recordedValue<V>(
    value: Schema<V>,
    out: { readonly kind: string; readonly output?: Uint8Array; readonly errorCode?: string; readonly errorMessage?: string | null },
  ): Ok<V> | Err<InvalidCall<RecordedValueInvalid>> {
    if (out.kind === "succeeded" && out.output !== undefined) {
      return makeOk(
        decodedOrUnreadable(
          decodeSchemaBytes(value, stripPlainHeader(out.output)),
          "RECORDED_VALUE",
          schemaTypeText(value),
          "the value that `ctx.record` recorded",
          this.ledger,
        ),
      );
    }

    if (out.kind === "failed" && out.errorCode === BuiltInCode.VALUE_TOO_LARGE_TO_RECORD) {
      return this.#recordRefused(makeInvalidCall("VALUE_TOO_LARGE", "START", out.errorMessage ?? "recorded value too large", "compute"));
    }

    throw new PerennialDefect("ctx.record", `recorded step ended unexpectedly: ${out.kind}`);
  }

  #recordRefused(reason: InvalidCall): Err<InvalidCall<RecordedValueInvalid>> {
    // SAFETY: the boundary of a recorded value gives only the codes of `RecordedValueInvalid`.
    return makeErr(reason as InvalidCall<RecordedValueInvalid>, this.ledger, "ctx.record");
  }

  async now(): Promise<InstantType> {
    try {
      this.#requireOpenWakeUp();

      const call = encodeCtxNow({});
      const micros = await this.#dispatch(call, decodeCtxNowAnswer, "DATABASE_TIME");

      // The core records the time of the database in whole microseconds; the `Instant` keeps them (a `Date` would drop
      // the microseconds).
      return Instant.fromEpochMicroseconds(BigInt(micros));
    } catch (thrown) {
      return this.#endCall("ctx.now", thrown);
    }
  }

  async newId(): Promise<string> {
    try {
      this.#requireOpenWakeUp();

      const call = encodeCtxNewId({});

      return await this.#dispatch(call, decodeCtxNewIdAnswer, "START");
    } catch (thrown) {
      return this.#endCall("ctx.newId", thrown);
    }
  }

  async patchApplies(patch: Patch): Promise<boolean> {
    try {
      this.#requireOpenWakeUp();

      const call = encodeCtxPatchApplies({ patchId: patch.name });

      return await this.#dispatch(call, decodeCtxPatchAppliesAnswer, "START");
    } catch (thrown) {
      return this.#endCall("ctx.patchApplies", thrown);
    }
  }

  segmentStepsLeft(): number {
    try {
      this.#requireOpenWakeUp();

      const reply = unwrapSync("CoreDurableContext.segmentStepsLeft", () => this.#native.segmentStepsLeft());

      if (!reply.answered) {
        void handleUnanswered(reply.meta, "START", false);
      }

      return decodeCtxSegmentStepsLeftAnswer(reply.meta, reply.values);
    } catch (thrown) {
      return this.#endCall("ctx.segmentStepsLeft", thrown);
    }
  }

  newSegment<I>(
    workflow: DurableFunctionDefinition<I, unknown, unknown>,
    input: NoInfer<I>,
  ): Ok<NewSegment> | Err<NewSegmentWithOpenSteps> | Err<InvalidCall<RecordedValueInvalid>> {
    try {
      this.#requireOpenWakeUp();

      // SAFETY: public branded handle was constructed by this package with its internal metadata.
      const def = workflow as DurableFunctionDefinitionInternal<I, unknown, unknown>;

      if (def.name !== this.#workflowName) {
        throw new PerennialDefect(
          "ctx.newSegment",
          `newSegment names the workflow \`${def.name}\`; a segment continues the workflow \`${this.#workflowName}\` only`,
        );
      }

      const carry = carriedOrDefect(encodeSegmentInput(def._signature.input, input), "ctx.newSegment", "the carried input");
      const call = encodeCtxNewSegment({ carry, targetWorkflow: def.name, targetVersion: def.version });

      const reply = unwrapSync("CoreDurableContext.newSegment", () =>
        this.#native.newSegment(call.meta, call.values),
      );

      if (!reply.answered) {
        const refusal = handleUnanswered(reply.meta, "START", false, true);

        return refusal.kind === "NEW_SEGMENT_WITH_OPEN_STEPS"
          ? makeErr(refusal, this.ledger, "ctx.newSegment")
          : // SAFETY: with `allowNewSegmentRefusal` the one other refusal is an input over the limit (`VALUE_TOO_LARGE`).
            makeErr(refusal as InvalidCall<RecordedValueInvalid>, this.ledger, "ctx.newSegment");
      }

      const ans = decodeCtxNewSegmentAnswer(reply.meta, reply.values);

      if (ans.kind !== "new_segment") {
        throw new PerennialDefect("ctx.newSegment", `the core answered with \`${ans.kind}\`, which the call does not take`);
      }

      return makeOk(makeNewSegment(ans.carry, ans.targetVersion ?? def.version));
    } catch (thrown) {
      return this.#endCall("ctx.newSegment", thrown);
    }
  }

  origin(): Origin {
    return this.#origin;
  }

  rootOrigin(): Origin {
    return this.#rootOrigin;
  }

  // ---- Recorded RunCommands ----

  #notApplied<Why extends Reason>(reason: Reason, subject: string): NotApplied<Why> {
    // SAFETY: the caller states the reasons of its call as `Why`; the wire gives only those.
    return this.#outcome("NOT_APPLIED", { reason: reason as Why }, subject);
  }

  /** The refusal of a command with an option that it does not take, or `undefined`. */
  #refusedOption(options: object, known: Readonly<Record<string, true>>, call: CallName, subject: string): NotApplied<InvalidCall> | undefined {
    const unknown = unknownOption(options, known);

    return unknown === undefined
      ? undefined
      : this.#notApplied(makeInvalidCall(unknown.code, call, unknown.message, unknown.field), subject);
  }

  /** The refusal of a command with a reason or a version that the wire cannot carry, or `undefined`. */
  #refusedArgument(
    args: { readonly reason: string; readonly version?: number | undefined },
    call: CallName,
    subject: string,
  ): NotApplied<InvalidCall> | undefined {
    const refused = firstRefusedArgument({ texts: { reason: args.reason }, counts: { version: args.version } });

    return refused === undefined
      ? undefined
      : this.#notApplied(makeInvalidCall(refused.code, call, refused.message, refused.field), subject);
  }

  /** The good outcome of a command on a workflow run. A version move has one, `VERSION_MOVE_RECORDED`: a run that holds the
   * version already, or that an earlier move names it for, answers the version of the call, as the call of the app does. */
  #answeredCommand(
    answer: CtxCommandWorkflowRunAnsAnsweredAnswer,
    action: CtxCommandWorkflowRunReqAction,
    subject: string,
  ): unknown {
    if (action.kind === "move_to_version") {
      const version = answer.kind === "version_move_recorded" ? answer.version : action.version;

      return this.#outcome("VERSION_MOVE_RECORDED", { version }, subject);
    }

    switch (answer.kind) {
      case "applied":
      case "already_applied":
        return this.#outcome("APPLIED", { appliedAt: microsToInstant(answer.appliedAt) }, subject);
      case "already_in_target_state":
        return this.#outcome("ALREADY_IN_TARGET_STATE", {}, subject);
      case "version_move_recorded":
        throw new PerennialDefect(subject, "core contract broken: a command that moves no version answered a version move");
    }
  }

  /** The outcome of a command on a workflow run: `Applied`, `AlreadyInTargetState`, `VersionMoveRecorded` or `NotApplied`. */
  async #commandWorkflow(
    run: AnyWorkflowRunRef,
    action: CtxCommandWorkflowRunReqAction,
    reason: string,
    callName: CallName,
  ): Promise<unknown> {
    const subject = `ctx.${callName}`;
    const version = action.kind === "move_to_version" ? action.version : undefined;
    const refused = this.#refusedArgument({ reason, version }, callName, subject);

    if (refused !== undefined) {
      return refused;
    }

    const call = encodeCtxCommandWorkflowRun({
      target: {
        workflowRunId: workflowRunIdToUuid(run.id),
        retention: PLACE_NOT_KNOWN,
      },
      expected: expectedWorkflowOf(run),
      action,
      reason,
    });

    const dispatched = await this.#dispatchChecked(call, decodeCtxCommandWorkflowRunAnswer, callName);

    if (!dispatched.answered) {
      return this.#notApplied(dispatched.invalid, subject);
    }

    const typedAns = dispatched.answer;

    switch (typedAns.kind) {
      case "answered":
        return this.#answeredCommand(typedAns.answer, action, subject);
      case "absent":
        return this.#notApplied(makeAbsentRefusal(typedAns.reason, callName), subject);
      case "refused":
        return this.#notApplied(
          decodeCtxWorkflowCommandRefusal(typedAns.refusal, callName, workflowRunIdToUuid(run.id)),
          subject,
        );
    }
  }

  cancel(
    run: AnyTaskRunRef,
    options: CommandOptions & { readonly scope: CancelScope },
  ): Promise<CommandOutcomeOf<"RECORDED", Applied | AlreadyInTargetState, CommandReasonOf<"RECORDED", RunCommandTargetReason | CancelRefusedTaskRunning | TaskRunIsStepOfWorkflowRun, CommandFaults, RecordedCommandFaults>>>;
  cancel(
    run: AnyWorkflowRunRef,
    options: CommandOptions & { readonly runningSteps: RunningSteps },
  ): Promise<CommandOutcomeOf<"RECORDED", Applied | AlreadyInTargetState, CommandReasonOf<"RECORDED", RunCommandTargetReason | CommandNotAllowedInState, CommandFaults, RecordedCommandFaults>>>;
  async cancel(
    run: AnyRunRef,
    options: CommandOptions & { readonly scope?: CancelScope | undefined; readonly runningSteps?: RunningSteps | undefined },
  ): Promise<unknown> {
    try {
      this.#requireOpenWakeUp();

      if (isWorkflowRunRef(run)) {
        if (options.runningSteps === undefined) {
          throw new PerennialDefect("ctx.cancel", "the cancel of a workflow run must name its runningSteps");
        }

        const unknownOfRun = this.#refusedOption(options, CANCEL_WORKFLOW_KEYS, "CANCEL_RUN", "ctx.cancel");

        if (unknownOfRun !== undefined) {
          return unknownOfRun;
        }

        return await this.#commandWorkflow(
          run,
          { kind: "cancel", runningSteps: mapRunningStepsToWire(options.runningSteps) },
          options.reason,
          "CANCEL_RUN",
        );
      }

      if (options.scope === undefined) {
        throw new PerennialDefect("ctx.cancel", "the cancel of a task run must name its scope");
      }

      const unknown = this.#refusedOption(options, CANCEL_TASK_KEYS, "CANCEL_RUN", "ctx.cancel");

      if (unknown !== undefined) {
        return unknown;
      }

      const refused = this.#refusedArgument(options, "CANCEL_RUN", "ctx.cancel");

      if (refused !== undefined) {
        return refused;
      }

      const call = encodeCtxCancelTaskRun({
        target: {
          taskRunId: taskRunIdToUuid(run.id),
          retention: PLACE_NOT_KNOWN,
        },
        expected: refDefinitionOf(knownTaskName(run)),
        scope: options.scope,
        reason: options.reason,
      });

      const dispatched = await this.#dispatchChecked(call, decodeCtxCancelTaskRunAnswer, "CANCEL_RUN");

      if (!dispatched.answered) {
        return this.#notApplied(dispatched.invalid, "ctx.cancel");
      }

      const typedAns = dispatched.answer;
      const subject = makeSubject("CANCEL_RUN");

      switch (typedAns.kind) {
        case "applied":
          return this.#outcome("APPLIED", { appliedAt: microsToInstant(typedAns.appliedAt) }, "ctx.cancel");
        case "already_cancelling":
          return this.#outcome("ALREADY_IN_TARGET_STATE", {}, "ctx.cancel");
        case "already_ended":
          return this.#notApplied(
            {
              kind: "RUN_ALREADY_ENDED",
              code: "RUN_ALREADY_ENDED",
              retry: "NEVER",
              subject,
              detail: "task run already ended",
              end: typedAns.outcome,
              endedAt: microsToInstant(typedAns.endedAt),
            } satisfies RunAlreadyEnded,
            "ctx.cancel",
          );
        case "refused_task_running":
          return this.#notApplied(
            {
              kind: "CANCEL_REFUSED_TASK_RUNNING",
              code: "CANCEL_REFUSED_TASK_RUNNING",
              retry: "AFTER_TARGET_STATE_CHANGE",
              subject,
              detail: "task is running",
            } satisfies CancelRefusedTaskRunning,
            "ctx.cancel",
          );
        case "task_run_is_step_of_workflow_run":
          return this.#notApplied(
            {
              kind: "TASK_RUN_IS_STEP_OF_WORKFLOW_RUN",
              code: "TASK_RUN_IS_STEP_OF_WORKFLOW_RUN",
              retry: "AFTER_CALL_CHANGE",
              subject,
              detail: "task run is a step of a workflow run",
              workflowRun: makeWorkflowRunIdFromUuid(typedAns.workflowRunId),
            } satisfies TaskRunIsStepOfWorkflowRun,
            "ctx.cancel",
          );
        case "run_of_another_definition":
          return this.#notApplied(
            makeRunOfAnotherDefinition("CANCEL_RUN", "RUN_OF_ANOTHER_DEFINITION", false, typedAns.found),
            "ctx.cancel",
          );
        case "absent":
          return this.#notApplied(makeAbsentRefusal(typedAns.reason, "CANCEL_RUN"), "ctx.cancel");
      }
    } catch (thrown) {
      return this.#endCall("ctx.cancel", thrown);
    }
  }

  async pause(run: AnyWorkflowRunRef, options: CommandOptions): ReturnType<RunCommands<"RECORDED">["pause"]> {
    try {
      this.#requireOpenWakeUp();

      const unknown = this.#refusedOption(options, COMMAND_KEYS, "PAUSE_WORKFLOW_RUN", "ctx.pause");

      if (unknown !== undefined) {
        // SAFETY: the refused outcome is one of the outcomes of the declared call.
        return unknown as Awaited<ReturnType<RunCommands<"RECORDED">["pause"]>>;
      }

      // SAFETY: `#commandWorkflow` gives the outcomes of the declared call.
      return (await this.#commandWorkflow(run, { kind: "pause" }, options.reason, "PAUSE_WORKFLOW_RUN")) as Awaited<ReturnType<RunCommands<"RECORDED">["pause"]>>;
    } catch (thrown) {
      return this.#endCall("ctx.pause", thrown);
    }
  }

  async resume(run: AnyWorkflowRunRef, options: CommandOptions): ReturnType<RunCommands<"RECORDED">["resume"]> {
    try {
      this.#requireOpenWakeUp();

      const unknown = this.#refusedOption(options, COMMAND_KEYS, "RESUME_WORKFLOW_RUN", "ctx.resume");

      if (unknown !== undefined) {
        // SAFETY: the refused outcome is one of the outcomes of the declared call.
        return unknown as Awaited<ReturnType<RunCommands<"RECORDED">["resume"]>>;
      }

      // SAFETY: `#commandWorkflow` gives the outcomes of the declared call.
      return (await this.#commandWorkflow(run, { kind: "resume" }, options.reason, "RESUME_WORKFLOW_RUN")) as Awaited<ReturnType<RunCommands<"RECORDED">["resume"]>>;
    } catch (thrown) {
      return this.#endCall("ctx.resume", thrown);
    }
  }

  async unblock(
    run: AnyWorkflowRunRef,
    options: CommandOptions & { readonly quarantine: QuarantineId },
  ): ReturnType<RunCommands<"RECORDED">["unblock"]> {
    try {
      this.#requireOpenWakeUp();

      const unknown = this.#refusedOption(options, UNBLOCK_KEYS, "UNBLOCK_WORKFLOW_RUN", "ctx.unblock");

      if (unknown !== undefined) {
        // SAFETY: the refused outcome is one of the outcomes of the declared call.
        return unknown as Awaited<ReturnType<RunCommands<"RECORDED">["unblock"]>>;
      }

      const parsed = unwrapSync("parseQuarantineId", () => getAddon().parseQuarantineId(options.quarantine.toText()));

      if (!parsed.ok || parsed.eventSeq === null || parsed.eventSeq === undefined) {
        const refused = makeInvalidCall(
          // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
          requiredRefFact(parsed.code ?? undefined, "the parse answer of a quarantine id", "code") as InvalidCallCode,
          "UNBLOCK_WORKFLOW_RUN",
          requiredRefFact(parsed.detail ?? undefined, "the parse answer of a quarantine id", "detail"),
          "quarantine",
        );

        // SAFETY: the boundary refusal is one of the reasons of the declared call.
        return this.#notApplied(refused, "ctx.unblock") as Awaited<ReturnType<RunCommands<"RECORDED">["unblock"]>>;
      }

      // SAFETY: `#commandWorkflow` gives the outcomes of the declared call.
      return (await this.#commandWorkflow(
        run,
        { kind: "unblock", quarantine: parsed.eventSeq },
        options.reason,
        "UNBLOCK_WORKFLOW_RUN",
      )) as Awaited<ReturnType<RunCommands<"RECORDED">["unblock"]>>;
    } catch (thrown) {
      return this.#endCall("ctx.unblock", thrown);
    }
  }

  async fail(
    run: AnyWorkflowRunRef,
    options: CommandOptions & { readonly runningSteps: RunningSteps },
  ): ReturnType<RunCommands<"RECORDED">["fail"]> {
    try {
      this.#requireOpenWakeUp();

      const unknown = this.#refusedOption(options, FAIL_KEYS, "FAIL_WORKFLOW_RUN", "ctx.fail");

      if (unknown !== undefined) {
        // SAFETY: the refused outcome is one of the outcomes of the declared call.
        return unknown as Awaited<ReturnType<RunCommands<"RECORDED">["fail"]>>;
      }

      // SAFETY: `#commandWorkflow` gives the outcomes of the declared call.
      return (await this.#commandWorkflow(
        run,
        { kind: "fail", runningSteps: mapRunningStepsToWire(options.runningSteps) },
        options.reason,
        "FAIL_WORKFLOW_RUN",
      )) as Awaited<ReturnType<RunCommands<"RECORDED">["fail"]>>;
    } catch (thrown) {
      return this.#endCall("ctx.fail", thrown);
    }
  }

  async requestEnd(
    run: AnyDurableRunRef,
    options: CommandOptions & { readonly window: Duration },
  ): ReturnType<RunCommands<"RECORDED">["requestEnd"]> {
    try {
      this.#requireOpenWakeUp();

      const unknown = this.#refusedOption(options, REQUEST_END_KEYS, "REQUEST_WORKFLOW_END", "ctx.requestEnd");

      if (unknown !== undefined) {
        // SAFETY: the refused outcome is one of the outcomes of the declared call.
        return unknown as Awaited<ReturnType<RunCommands<"RECORDED">["requestEnd"]>>;
      }

      const window = wholeMicrosOrRefusal(options.window, "window");

      if (window instanceof DurationNotWholeMicroseconds) {
        // SAFETY: the refused outcome is one of the outcomes of the declared call.
        return this.#notApplied(
          makeInvalidCall("DURATION_NOT_WHOLE_MICROSECONDS", "REQUEST_WORKFLOW_END", window.message, window.field),
          "ctx.requestEnd",
        ) as Awaited<ReturnType<RunCommands<"RECORDED">["requestEnd"]>>;
      }

      const refused = this.#refusedArgument(options, "REQUEST_WORKFLOW_END", "ctx.requestEnd");

      if (refused !== undefined) {
        // SAFETY: the refused outcome is one of the outcomes of the declared call.
        return refused as Awaited<ReturnType<RunCommands<"RECORDED">["requestEnd"]>>;
      }

      const call = encodeCtxRequestEnd({
        target: {
          workflowRunId: workflowRunIdToUuid(run.id),
          retention: PLACE_NOT_KNOWN,
        },
        expected: expectedWorkflowOf(run),
        window,
        reason: options.reason,
      });

      const dispatched = await this.#dispatchChecked(call, decodeCtxRequestEndAnswer, "REQUEST_WORKFLOW_END");
      const subject = "ctx.requestEnd";

      // SAFETY: each outcome below is one of the outcomes of the declared call.
      const notApplied = (reason: Reason): Awaited<ReturnType<RunCommands<"RECORDED">["requestEnd"]>> =>
        this.#notApplied(reason, subject) as Awaited<ReturnType<RunCommands<"RECORDED">["requestEnd"]>>;

      if (!dispatched.answered) {
        return notApplied(dispatched.invalid);
      }

      const typedAns = dispatched.answer;
      const reasonSubject = makeSubject("REQUEST_WORKFLOW_END");

      switch (typedAns.kind) {
        case "answered": {
          const windowEndsAt = microsToInstant(typedAns.answer.windowEndsAt);

          switch (typedAns.answer.kind) {
            case "recorded":
            case "already_applied": // the row that this same command wrote before
              return this.#outcome("END_REQUEST_RECORDED", { windowEndsAt }, subject);
            case "already_requested":
              return this.#outcome("EARLIER_END_REQUEST_KEPT", { windowEndsAt }, subject);
          }
        }

        case "absent":
          return notApplied(makeAbsentRefusal(typedAns.reason, "REQUEST_WORKFLOW_END"));
        case "refused": {
          const ref = typedAns.refusal;

          switch (ref.kind) {
            case "run_of_another_definition":
              return notApplied(
                makeRunOfAnotherDefinition("REQUEST_WORKFLOW_END", "RUN_OF_ANOTHER_DEFINITION", true, ref.found),
              );
            case "not_allowed_in_state":
              return notApplied({
                kind: "COMMAND_NOT_ALLOWED_IN_STATE",
                code: "COMMAND_NOT_ALLOWED_IN_STATE",
                retry: "AFTER_TARGET_STATE_CHANGE",
                subject: reasonSubject,
                detail: `not allowed in ${ref.state}`,
                state: mapWfWireStateCode(ref.state, subject),
              } satisfies CommandNotAllowedInState);
            case "run_already_ended":
              return notApplied({
                kind: "RUN_ALREADY_ENDED",
                code: "RUN_ALREADY_ENDED",
                retry: "NEVER",
                subject: reasonSubject,
                detail: "workflow run already ended",
                end: mapWfWireStateToEndKind(ref.state, subject),
                endedAt: microsToInstant(ref.endedAt),
              } satisfies RunAlreadyEnded);
            case "command_on_own_run":
              return notApplied({
                kind: "COMMAND_ON_OWN_RUN",
                code: "COMMAND_ON_OWN_RUN",
                retry: "AFTER_CALL_CHANGE",
                subject: reasonSubject,
                detail: "command on own run",
              } satisfies CommandOnOwnRun);
            case "request_record_lost_to_retention":
              return notApplied({
                kind: "RUN_DROPPED_BY_RETENTION",
                code: "RUN_DROPPED_BY_RETENTION",
                retry: "NEVER",
                subject: reasonSubject,
                detail: "request record lost to retention",
              } satisfies RunDroppedByRetention);
          }
        }
      }
    } catch (thrown) {
      return this.#endCall("ctx.requestEnd", thrown);
    }
  }

  async moveToVersion(
    run: AnyDurableRunRef,
    options: CommandOptions & { readonly version: number },
  ): ReturnType<RunCommands<"RECORDED">["moveToVersion"]> {
    try {
      this.#requireOpenWakeUp();

      const unknown = this.#refusedOption(options, MOVE_VERSION_KEYS, "MOVE_WORKFLOW_TO_VERSION", "ctx.moveToVersion");

      if (unknown !== undefined) {
        // SAFETY: the refused outcome is one of the outcomes of the declared call.
        return unknown as Awaited<ReturnType<RunCommands<"RECORDED">["moveToVersion"]>>;
      }

      // SAFETY: `#commandWorkflow` gives the outcomes of the declared call.
      return (await this.#commandWorkflow(
        run,
        { kind: "move_to_version", version: options.version },
        options.reason,
        "MOVE_WORKFLOW_TO_VERSION",
      )) as Awaited<ReturnType<RunCommands<"RECORDED">["moveToVersion"]>>;
    } catch (thrown) {
      return this.#endCall("ctx.moveToVersion", thrown);
    }
  }
}

/** The codec root of a step or child: the task run, or the child workflow run, or none for an inline step. */
function codecRootOf(taskRunId: string | null, childWorkflowRunId: string | null): TaskRunId | WorkflowRunId | undefined {
  if (taskRunId !== null) {
    return makeTaskRunIdFromUuid(taskRunId);
  }

  return childWorkflowRunId !== null ? makeWorkflowRunIdFromUuid(childWorkflowRunId) : undefined;
}

/** The name of the run limit that a call declares. A refusal for a full limit of a call that declares none is a defect. */
function declaredRunLimitName(call: CallName, runLimit: RunLimitInternal | undefined): string {
  if (runLimit === undefined) {
    throw new PerennialDefect(`ctx.${call}`, "core fact missing: the core refused a call that declares no run limit for a full limit");
  }

  return extractRunLimitName(runLimit);
}

/** `RUN_LIMIT_FULL` of a call with a declared run limit. `maxOpen` is the number of places that the core names. */
function runLimitFull(call: CallName, runLimit: RunLimitInternal | undefined, maxOpen: number): RunLimitFull {
  return {
    kind: "RUN_LIMIT_FULL",
    code: "RUN_LIMIT_FULL",
    retry: "AFTER_TARGET_STATE_CHANGE",
    subject: makeSubject(call),
    detail: "run limit full",
    limit: declaredRunLimitName(call, runLimit),
    maxOpen,
  };
}

/** The options of `wait` and `waitFirst`: the bound of the wait (a length of time > 0, or a time), and what happens to a
 * member that has not finished when the answer comes. */
interface WaitFirstOptions {
  readonly until: Duration | Date | Instant;
  readonly unfinished?: Unfinished | undefined;
}

/** Build a `WorkflowContext` backed by a native `CoreDurableContext`. It carries the ledger of its body. */
export function createWorkflowContext(
  nativeCtx: NativeCoreDurableContext,
  options: {
    readonly valueCodec?: ValueCodec | undefined;
    readonly workflowName: string;
    readonly meta?: NativeDurableContextMeta | undefined;
  },
): WorkflowContextWithLedger {
  return new DurableWorkflowContext(nativeCtx, options.valueCodec, options.workflowName, options.meta);
}
