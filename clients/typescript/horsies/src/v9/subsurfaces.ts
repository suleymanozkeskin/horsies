// Sub-surfaces of Horsies: RunFilter, Schedules, Queues, Limits, Feed, WebUi, Ops,
// plus shared event/summary/lost-call wire conversion helpers.

import { decodeEvent, isEventDecodeError } from "../_catalog/events.ts";
import type {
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
import type { WireJson } from "../_catalog/wire_common.ts";
import {
  decodeChangeScheduleAnswer,
  decodeCheckLiveAnswer,
  decodeCreateScheduleAnswer,
  decodeDrainWorkerAnswer,
  decodeFireScheduleAnswer,
  decodeListLimitRunsAnswer,
  decodeListRunsAnswer,
  decodeListScheduleFiresAnswer,
  decodePauseQueueAnswer,
  decodePauseScheduleAnswer,
  decodeReadDatabaseTimeAnswer,
  decodeReadFeedAnswer,
  decodeReadFeedPositionAnswer,
  decodeReadHealthAnswer,
  decodeReadLimitStateAnswer,
  decodeReadQueueStateAnswer,
  decodeReadRegisteredWorkflowAnswer,
  decodeReadScheduleStateAnswer,
  decodeRegisterFeedReaderAnswer,
  decodeRemoveScheduleAnswer,
  decodeReplayTestAnswer,
  decodeResumeQueueAnswer,
  decodeResumeScheduleAnswer,
  decodeSetMaxOpenAnswer,
  decodeUnregisterFeedReaderAnswer,
  encodeChangeSchedule,
  encodeCheckLive,
  encodeCreateSchedule,
  encodeDrainWorker,
  encodeFireSchedule,
  encodeListLimitRuns,
  encodeListRuns,
  encodeListScheduleFires,
  encodePauseQueue,
  encodePauseSchedule,
  encodeReadDatabaseTime,
  encodeReadFeed,
  encodeReadFeedPosition,
  encodeReadHealth,
  encodeReadLimitState,
  encodeReadQueueState,
  encodeReadRegisteredWorkflow,
  encodeReadScheduleState,
  encodeRegisterFeedReader,
  encodeRemoveSchedule,
  encodeReplayTest,
  encodeResumeQueue,
  encodeResumeSchedule,
  encodeSetMaxOpen,
  encodeUnregisterFeedReader,
} from "../_catalog/wire_ops.ts";
import type {
  ChangeScheduleReqRetention,
  ChangeScheduleReqTarget,
  CreateScheduleReqRetention,
  CreateScheduleReqTarget,
  ListLimitRunsReqKey,
  ListRunsReqFilter,
  ListRunsReqFilterNotCompletedWorkflowRunsTarget,
  ListRunsReqFilterQuarantinedTarget,
  ListRunsReqFilterTaskRunsScope,
  ListRunsReqFilterTaskRunsTarget,
  ListRunsReqFilterWorkflowRunsScope,
  ListRunsReqFilterWorkflowRunsTarget,
  RegisterFeedReaderReqStart,
  RepeatAnsRepaired,
} from "../_catalog/wire_ops.ts";
import { getAddon, unwrapAsync, unwrapSync, wrapNativeCallback } from "./bridge.ts";
import type {
  NativeCoreClient,
  NativeNoticeAnswer,
  NativeNoticeInvocation,
} from "./bridge.ts";
import type {
  DurableFunctionDefinitionInternal,
  GraphDefinitionInternal,
  RetentionInternal,
  SchedulePatternInternal,
  TaskDefinitionInternal,
} from "./definitions.ts";
import {
  FeedPosition as FeedPositionValue,
  WorkerId as WorkerIdValue,
  makePageCursor,
  makeQuarantineIdFromParts,
  makeTaskRunIdFromUuid,
  makeWorkerId,
  makeWorkflowRunIdFromUuid,
  taskRunIdToUuid,
  UTF8_ENCODER,
  workflowRunIdToUuid,
} from "./ids.ts";
import { HorsiesDefect, makeInvalidCall, ok, refusalFromWireMeta } from "./results.ts";
import { encodeSchemaBytes } from "./schema.ts";
import { durationToMicros } from "./units.ts";
import { dateToMicros, microsToDate, nanosToDate, translateStateChangeCause } from "./wire_convert.ts";
import { brand } from "./types.ts";
import type {
  BuiltInCode,
  CancelCause,
  CheckPassed,
  CheckProblemCode,
  ChildProcessFacts,
  CommandApplied,
  ConfigProblem,
  CreatedByNoRun,
  DeadlineCause,
  DeclaredErrorCode,
  Definitions,
  DeployError,
  DroppedByRetention,
  EventAtPosition,
  ExecutionKind,
  Feed,
  FeedEmpty,
  FeedEvent,
  FeedGap,
  FeedPosition,
  FeedPositionAheadOfReader,
  FeedReaderNotRegistered,
  FeedReaderRegistered,
  FeedReaderRemoved,
  FeedStart,
  FeedWindow,
  Fire,
  FiredRun,
  FireRefused,
  FireTimeTakenByAnotherRun,
  HealthCheck,
  IdRangeClosed,
  InvalidCall,
  Limits,
  LiveCheckProblems,
  MaxOpenChanged,
  Ok,
  Ops,
  Origin,
  OutcomeUnknown,
  OutcomeUnknownCallAgain,
  Page,
  Quarantine,
  QuarantineReason,
  Queues,
  QueueState,
  Refusal,
  RegisteredWorkflow,
  ReplayCouldNotTestGroup,
  ReplayQuarantineGroup,
  ReplayReport,
  RunEndKind,
  RunFilter as RunFilterType,
  RunFilterNamespace,
  RunLimitFull,
  RunLimitState,
  RunPage,
  RunSummary,
  ScheduleCreated,
  ScheduleNameTaken,
  ScheduleOwnedByCode,
  SchedulePattern,
  Schedules,
  ScheduleState,
  ScheduleWasRemoved,
  StepKind,
  StoppedAtStopRequest,
  SuspectGroup,
  TaskDefinition,
  TaskRunId,
  TaskRunRef,
  TaskRunStateCode,
  TransientError,
  ValueCodec,
  WebUi,
  WorkerAlreadyDeclaredDead,
  WorkerFacts,
  WorkerId,
  WorkerNotFound,
  WorkerStateCode,
  WorkerWithoutSnapshot,
  WorkflowDefinition,
  WorkflowFailureCause,
  WorkflowRunEvent,
  WorkflowRunId,
  WorkflowRunRef,
  WorkflowRunStateCode,
} from "./types.ts";

// =============================================================================
// Lost-call decoder registry (for app.repeat)
// =============================================================================

export type LostAnswerDecoder = (repaired: RepeatAnsRepaired) => unknown;

const LOST_DECODERS: WeakMap<object, LostAnswerDecoder> = new WeakMap();

/** Attach a typed `RepeatAnsRepaired` decoder to an `OUTCOME_UNKNOWN` refusal. */
export function decodeWireRefusal(
  meta: Uint8Array,
  lostDecoder?: LostAnswerDecoder,
): Refusal {
  const refusal = refusalFromWireMeta(meta);

  if (lostDecoder !== undefined && refusal.kind === "OUTCOME_UNKNOWN") {
    LOST_DECODERS.set(refusal, lostDecoder);
  }

  return refusal;
}

/** Retrieve an attached lost-call decoder for `app.repeat`, if any. */
export function getLostAnswerDecoder(lost: object): LostAnswerDecoder | undefined {
  return LOST_DECODERS.get(lost);
}

// =============================================================================
// Shared runtime type guards and parsers
// =============================================================================

export function isTaskRunIdValue(value: unknown): value is TaskRunId {
  if (value === null || typeof value !== "object") {
    return false;
  }

  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  const rec = value as Record<string | symbol, unknown>;

  return rec[brand] === "TaskRunId" || rec["kind"] === "TASK_RUN_ID" || rec["kind"] === "TASK_RUN";
}

export function isTaskRunRefValue(
  ref: TaskRunRef<unknown, unknown, unknown> | WorkflowRunRef<unknown, unknown, unknown>,
): ref is TaskRunRef<unknown, unknown, unknown> {
  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  const rec = ref as unknown as Record<string | symbol, unknown>;

  if (rec[brand] === "TaskRunRef" || rec["kind"] === "TASK_RUN") {
    return true;
  }

  if (rec[brand] === "WorkflowRunRef" || rec["kind"] === "WORKFLOW_RUN") {
    return false;
  }

  return "taskName" in ref || isTaskRunIdValue(ref.id);
}

export function parseFeedPositionTrusted(text: string): FeedPosition {
  const parsed = FeedPositionValue.parse(text);

  if (parsed.ok) {
    return parsed.value;
  }

  throw new HorsiesDefect("wire.feedPosition", `core returned unparseable feed position ${JSON.stringify(text)}`);
}

export function parseWorkerIdTrusted(text: string): WorkerId {
  const parsed = WorkerIdValue.parse(text);

  if (parsed.ok) {
    return parsed.value;
  }

  throw new HorsiesDefect("wire.workerId", `core returned unparseable worker id ${JSON.stringify(text)}`);
}

// =============================================================================
// Exhaustive event decoders (_catalog/events.ts -> types.ts FeedEvent/WorkflowRunEvent)
// =============================================================================

function convertRunRefNotice(ref: RunRefNotice): TaskRunId | WorkflowRunId {
  if (ref.tag === "Task") {
    return makeTaskRunIdFromUuid(ref.id);
  }

  return makeWorkflowRunIdFromUuid(ref.id);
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

/** Decode a raw wire JSON notice (from `read_feed`) into a v9 `FeedEvent`. */
export function decodeFeedEventRaw(rawWire: WireJson): FeedEvent {
  const decoded = decodeEvent(/* SAFETY: runtime check and wire contract guarantee this narrowed type. */ rawWire as unknown as EventWireValue);

  if (isEventDecodeError(decoded)) {
    throw new HorsiesDefect("events.decode", `malformed wire event: ${JSON.stringify(decoded)}`);
  }

  return convertFeedEventNotice(decoded.event);
}

/** Decode a JSON string (from `onNotice` / child host) into a v9 `FeedEvent`. */
export function decodeFeedEventJson(rawJson: string): FeedEvent {
  let parsed: WireJson;

  try {
    parsed = /* SAFETY: runtime check or wire JSON boundary guarantees an object/JSON value here. */ JSON.parse(rawJson) as WireJson;
  } catch (err) {
    throw new HorsiesDefect(
      "events.decode",
      `invalid notice JSON: ${err instanceof Error ? err.message : String(err)}`,
    );
  }

  return decodeFeedEventRaw(parsed);
}

/** Decode a raw wire JSON notice (from `read_history`) into a v9 `WorkflowRunEvent`. */
export function decodeWorkflowRunEventRaw(rawWire: WireJson): WorkflowRunEvent {
  const decoded = decodeEvent(/* SAFETY: runtime check and wire contract guarantee this narrowed type. */ rawWire as unknown as EventWireValue);

  if (isEventDecodeError(decoded) || decoded.event.tag !== "WorkflowRun") {
    throw new HorsiesDefect(
      "events.decode",
      `expected WorkflowRun history event, got ${JSON.stringify(decoded)}`,
    );
  }

  return convertWorkflowRunNotice(decoded.event.event);
}

// =============================================================================
// RunSummary conversion helper
// =============================================================================

interface WireRunSummaryLike {
  readonly run: { readonly kind: "task" | "workflow"; readonly id: string };
  readonly name: string;
  readonly workflowVersion: number | null;
  readonly state:
    | { readonly kind: "task"; readonly state: TaskRunStateCode }
    | { readonly kind: "workflow"; readonly state: WorkflowRunStateCode };
  readonly sentAt: number;
  readonly end: RunEndKind | null;
  readonly quarantine: {
    readonly id: bigint;
    readonly reason: QuarantineReason;
    readonly detail: string;
    readonly since: number;
  } | null;
}

function decodeRunSummary(item: WireRunSummaryLike): RunSummary {
  const run: TaskRunId | WorkflowRunId =
    item.run.kind === "task"
      ? makeTaskRunIdFromUuid(item.run.id)
      : makeWorkflowRunIdFromUuid(item.run.id);

  let quarantine: Quarantine | undefined;

  if (item.quarantine !== null) {
    quarantine = {
      id: makeQuarantineIdFromParts(
        item.quarantine.id,
        item.run.kind === "workflow" ? item.run.id : undefined,
      ),
      reason: item.quarantine.reason,
      detail: item.quarantine.detail,
      since: microsToDate(item.quarantine.since),
    };
  }

  return {
    run,
    name: item.name,
    ...(item.workflowVersion !== null ? { workflowVersion: item.workflowVersion } : {}),
    state: item.state.state,
    sentAt: microsToDate(item.sentAt),
    ...(item.end !== null ? { end: item.end } : {}),
    ...(quarantine !== undefined ? { quarantine } : {}),
  };
}

// =============================================================================
// Shared CommandApplied answer helper
// =============================================================================

type WireCommandAppliedAns =
  | { readonly kind: "applied"; readonly appliedAt: number }
  | { readonly kind: "already_in_target_state" };

export function convertCommandApplied(ans: WireCommandAppliedAns): CommandApplied {
  if (ans.kind === "applied") {
    return { kind: "COMMAND_COMMITTED", appliedAt: microsToDate(ans.appliedAt) };
  }

  return { kind: "COMMAND_ALREADY_IN_TARGET_STATE" };
}

export function decodeRepeatCommandApplied(repaired: RepeatAnsRepaired): CommandApplied {
  const ans = (/* SAFETY: unanswered/refusal branch returned earlier; remaining value matches the wire answer. */ repaired as { readonly answer?: WireCommandAppliedAns | undefined }).answer;

  if (ans !== undefined && ans.kind === "applied") {
    return { kind: "COMMAND_COMMITTED", appliedAt: microsToDate(ans.appliedAt) };
  }

  return { kind: "COMMAND_ALREADY_IN_TARGET_STATE" };
}

// =============================================================================
// RunFilter
// =============================================================================

interface RunFilterInternal extends RunFilterType {
  readonly _wireFilter: ListRunsReqFilter;
}

function makeRunFilter(wireFilter: ListRunsReqFilter): RunFilterType {
  const filter: RunFilterInternal = {
    [brand]: "RunFilter",
    _wireFilter: wireFilter,
  };

  return Object.freeze(filter);
}

function extractWireFilter(filter: RunFilterType): ListRunsReqFilter {
  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  const internal = filter as unknown as Partial<RunFilterInternal>;

  if (internal._wireFilter === undefined) {
    throw new HorsiesDefect("RunFilter", "expected a RunFilter constructed with RunFilter.*");
  }

  return internal._wireFilter;
}

function toTaskTarget(
  task: TaskDefinition<unknown, unknown, unknown> | string | undefined,
): ListRunsReqFilterTaskRunsTarget {
  if (task === undefined) {
    return { kind: "every_task" };
  }

  return { kind: "task", name: typeof task === "string" ? task : task.name };
}

function toWorkflowTarget(
  workflow: WorkflowDefinition<unknown, unknown, unknown> | string | undefined,
): ListRunsReqFilterWorkflowRunsTarget {
  if (workflow === undefined) {
    return { kind: "every_workflow" };
  }

  if (typeof workflow === "string") {
    return { kind: "all_versions", name: workflow };
  }

  return { kind: "one_version", name: workflow.name, version: workflow.version };
}

export const RunFilter: RunFilterNamespace = Object.freeze({
  taskRuns(options?: {
    readonly task?: TaskDefinition<unknown, unknown, unknown> | string | undefined;
    readonly state?: Exclude<TaskRunStateCode, "ENDED"> | undefined;
    readonly end?: Exclude<RunEndKind, "COMPLETED"> | undefined;
    readonly before?: Date | undefined;
  }): RunFilterType {
    let scope: ListRunsReqFilterTaskRunsScope;

    if (options?.end !== undefined) {
      scope = { kind: "not_completed", end: options.end };
    } else if (options?.state !== undefined) {
      scope = { kind: "open_in_state", state: options.state };
    } else {
      scope = { kind: "open_and_not_completed" };
    }

    return makeRunFilter({
      kind: "task_runs",
      target: toTaskTarget(options?.task),
      scope,
      before: options?.before !== undefined ? dateToMicros(options.before) : null,
    });
  },

  workflowRuns(options?: {
    readonly workflow?: WorkflowDefinition<unknown, unknown, unknown> | string | undefined;
    readonly state?: WorkflowRunStateCode | undefined;
    readonly end?: RunEndKind | undefined;
    readonly before?: Date | undefined;
  }): RunFilterType {
    let scope: ListRunsReqFilterWorkflowRunsScope;

    if (options?.end !== undefined) {
      scope = { kind: "ended_as", end: options.end };
    } else if (options?.state !== undefined) {
      scope = { kind: "in_state", state: options.state };
    } else {
      scope = { kind: "every_run" };
    }

    return makeRunFilter({
      kind: "workflow_runs",
      target: toWorkflowTarget(options?.workflow),
      scope,
      before: options?.before !== undefined ? dateToMicros(options.before) : null,
    });
  },

  quarantined(options?: {
    readonly workflow?: WorkflowDefinition<unknown, unknown, unknown> | string | undefined;
    readonly reasons?: readonly QuarantineReason[] | undefined;
    readonly before?: Date | undefined;
  }): RunFilterType {
    const target: ListRunsReqFilterQuarantinedTarget = toWorkflowTarget(options?.workflow);

    return makeRunFilter({
      kind: "quarantined",
      target,
      reasons: options?.reasons !== undefined ? [...options.reasons] : [],
      before: options?.before !== undefined ? dateToMicros(options.before) : null,
    });
  },

  notCompletedTaskRuns(options?: {
    readonly task?: TaskDefinition<unknown, unknown, unknown> | string | undefined;
    readonly before?: Date | undefined;
  }): RunFilterType {
    return makeRunFilter({
      kind: "task_runs",
      target: toTaskTarget(options?.task),
      scope: { kind: "not_completed", end: null },
      before: options?.before !== undefined ? dateToMicros(options.before) : null,
    });
  },

  notCompletedWorkflowRuns(options?: {
    readonly workflow?: WorkflowDefinition<unknown, unknown, unknown> | string | undefined;
    readonly before?: Date | undefined;
  }): RunFilterType {
    const target: ListRunsReqFilterNotCompletedWorkflowRunsTarget = toWorkflowTarget(options?.workflow);

    return makeRunFilter({
      kind: "not_completed_workflow_runs",
      target,
      end: null,
      before: options?.before !== undefined ? dateToMicros(options.before) : null,
    });
  },

  liveTaskRuns(options?: {
    readonly task?: TaskDefinition<unknown, unknown, unknown> | string | undefined;
  }): RunFilterType {
    return makeRunFilter({
      kind: "live_task_runs",
      target: toTaskTarget(options?.task),
      before: null,
    });
  },

  childrenOf(run: WorkflowRunRef<unknown, unknown, unknown>): RunFilterType {
    return makeRunFilter({
      kind: "children_of",
      parent: workflowRunIdToUuid(run.id),
    });
  },

  stepsOf(run: WorkflowRunRef<unknown, unknown, unknown>): RunFilterType {
    return makeRunFilter({
      kind: "steps_of",
      run: workflowRunIdToUuid(run.id),
    });
  },

  rerunsOf(
    run: TaskRunRef<unknown, unknown, unknown> | WorkflowRunRef<unknown, unknown, unknown>,
  ): RunFilterType {
    if (isTaskRunRefValue(run)) {
      return makeRunFilter({
        kind: "reruns_of",
        source: { kind: "task", id: taskRunIdToUuid(run.id) },
      });
    }

    return makeRunFilter({
      kind: "reruns_of",
      source: { kind: "workflow", id: workflowRunIdToUuid(run.id) },
    });
  },
});

// =============================================================================
// Schedules
// =============================================================================

type ScheduleTargetDef =
  | TaskDefinitionInternal<unknown, unknown, unknown>
  | DurableFunctionDefinitionInternal<unknown, unknown, unknown>
  | GraphDefinitionInternal<unknown, unknown>;

function encodeScheduleRetention(
  ret: RetentionInternal,
): CreateScheduleReqRetention & ChangeScheduleReqRetention {
  if (ret._kind === "FOREVER") {
    return { kind: "forever" };
  }

  return { kind: "days", count: ret._days ?? 1 };
}

function parseSchedulePatternDoc(pattern: SchedulePattern): WireJson {
  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  const internal = pattern as unknown as Partial<SchedulePatternInternal>;

  if (typeof internal._patternJson !== "string") {
    throw new HorsiesDefect("SchedulePattern", "expected a SchedulePattern constructed with SchedulePattern.*");
  }

  // SAFETY: runtime check or wire JSON boundary guarantees an object/JSON value here.
  return JSON.parse(internal._patternJson) as WireJson;
}

export function createSchedules(
  client: NativeCoreClient,
  _options: { readonly valueCodec?: ValueCodec | undefined },
): Schedules {
  return {
    async create(declaration) {
      // SAFETY: runtime check and wire contract guarantee this narrowed type.
      const target = declaration.target as unknown as ScheduleTargetDef;
      let inputBytes: Uint8Array;

      try {
        inputBytes = encodeSchemaBytes(target._signature.input, declaration.input);
      } catch (err) {
        return makeInvalidCall(
          "INPUT_REFUSED",
          "CREATE_SCHEDULE",
          err instanceof Error ? err.message : String(err),
          "input",
        );
      }

      const ret =
        (/* SAFETY: runtime check and wire contract guarantee this narrowed type. */ declaration.retention as unknown as RetentionInternal | undefined) ?? target._retention;

      const wireTarget: CreateScheduleReqTarget =
        target.kind === "TASK"
          ? {
              kind: "task",
              name: target.name,
              priority: declaration.priority ?? null,
              deadlineAfter:
                declaration.deadlineAfter !== undefined
                  ? durationToMicros(declaration.deadlineAfter)
                  : null,
            }
          : {
              kind: "workflow",
              name: target.name,
              version: target.version,
            };

      const call = encodeCreateSchedule({
        name: declaration.name,
        target: wireTarget,
        input: inputBytes,
        pattern: parseSchedulePatternDoc(declaration.pattern),
        timezone: declaration.timezone,
        catchUp: declaration.catchUp,
        retention: encodeScheduleRetention(ret),
        reason: declaration.reason,
      });

      const reply = await unwrapAsync("schedules.create", () =>
        client.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return decodeWireRefusal(reply.meta, (repaired): ScheduleCreated => {
          if (repaired.call === "create_schedule") {
            return { firstFireAt: microsToDate(repaired.answer.firstFireAt) };
          }

          throw new HorsiesDefect("repeat", `unexpected repaired call ${repaired.call} for CREATE_SCHEDULE`);
        }) as
          | ScheduleNameTaken
          | OutcomeUnknown<ScheduleCreated, ScheduleNameTaken>
          | InvalidCall
          | DeployError
          | TransientError;
      }

      const ans = decodeCreateScheduleAnswer(reply.meta, reply.values);

      return ok({ firstFireAt: microsToDate(ans.firstFireAt) });
    },

    async change(declaration) {
      // SAFETY: runtime check and wire contract guarantee this narrowed type.
      const target = declaration.target as unknown as ScheduleTargetDef;
      let inputBytes: Uint8Array;

      try {
        inputBytes = encodeSchemaBytes(target._signature.input, declaration.input);
      } catch (err) {
        return makeInvalidCall(
          "INPUT_REFUSED",
          "CHANGE_SCHEDULE",
          err instanceof Error ? err.message : String(err),
          "input",
        );
      }

      const ret =
        (/* SAFETY: runtime check and wire contract guarantee this narrowed type. */ declaration.retention as unknown as RetentionInternal | undefined) ?? target._retention;

      const wireTarget: ChangeScheduleReqTarget =
        target.kind === "TASK"
          ? {
              kind: "task",
              name: target.name,
              priority: declaration.priority ?? null,
              deadlineAfter:
                declaration.deadlineAfter !== undefined
                  ? durationToMicros(declaration.deadlineAfter)
                  : null,
            }
          : {
              kind: "workflow",
              name: target.name,
              version: target.version,
            };

      const call = encodeChangeSchedule({
        name: declaration.name,
        target: wireTarget,
        input: inputBytes,
        pattern: parseSchedulePatternDoc(declaration.pattern),
        timezone: declaration.timezone,
        catchUp: declaration.catchUp,
        retention: encodeScheduleRetention(ret),
        reason: declaration.reason,
      });

      const reply = await unwrapAsync("schedules.change", () =>
        client.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return decodeWireRefusal(reply.meta, decodeRepeatCommandApplied) as
          | ScheduleOwnedByCode
          | OutcomeUnknown<CommandApplied, ScheduleOwnedByCode | ScheduleWasRemoved>
          | ScheduleWasRemoved
          | InvalidCall
          | DeployError
          | TransientError;
      }

      return ok(convertCommandApplied(decodeChangeScheduleAnswer(reply.meta, reply.values)));
    },

    async remove(name, options) {
      const call = encodeRemoveSchedule({ name, reason: options.reason });

      const reply = await unwrapAsync("schedules.remove", () =>
        client.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return decodeWireRefusal(reply.meta, decodeRepeatCommandApplied) as
          | ScheduleOwnedByCode
          | OutcomeUnknown<CommandApplied, ScheduleOwnedByCode | ScheduleWasRemoved>
          | ScheduleWasRemoved
          | InvalidCall
          | DeployError
          | TransientError;
      }

      return ok(convertCommandApplied(decodeRemoveScheduleAnswer(reply.meta, reply.values)));
    },

    async pause(name, options) {
      const call = encodePauseSchedule({ name, reason: options.reason });

      const reply = await unwrapAsync("schedules.pause", () =>
        client.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return decodeWireRefusal(reply.meta, decodeRepeatCommandApplied) as
          | OutcomeUnknown<CommandApplied, ScheduleWasRemoved>
          | ScheduleWasRemoved
          | InvalidCall
          | DeployError
          | TransientError;
      }

      return ok(convertCommandApplied(decodePauseScheduleAnswer(reply.meta, reply.values)));
    },

    async resume(name, options) {
      const call = encodeResumeSchedule({ name, reason: options.reason });

      const reply = await unwrapAsync("schedules.resume", () =>
        client.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return decodeWireRefusal(reply.meta, decodeRepeatCommandApplied) as
          | OutcomeUnknown<CommandApplied, ScheduleWasRemoved>
          | ScheduleWasRemoved
          | InvalidCall
          | DeployError
          | TransientError;
      }

      return ok(convertCommandApplied(decodeResumeScheduleAnswer(reply.meta, reply.values)));
    },

    async fire(name, options) {
      const call = encodeFireSchedule({
        name,
        fireTime: dateToMicros(options.fireTime),
        reason: options.reason,
      });

      const reply = await unwrapAsync("schedules.fire", () =>
        client.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return decodeWireRefusal(reply.meta, (repaired): FiredRun => {
          if (repaired.call === "fire_schedule") {
            const a = repaired.answer;

            const run: TaskRunId | WorkflowRunId =
              a.run.kind === "task"
                ? makeTaskRunIdFromUuid(a.run.id)
                : makeWorkflowRunIdFromUuid(a.run.id);

            return {
              kind: "FIRED_RUN",
              fireTime: microsToDate(a.fireTime),
              run,
              skippedBefore: a.skippedBefore,
              alreadyFired: a.alreadyFired,
            };
          }

          throw new HorsiesDefect("repeat", `unexpected repaired call ${repaired.call} for FIRE_SCHEDULE`);
        }) as
          | FireTimeTakenByAnotherRun
          | IdRangeClosed
          | RunLimitFull
          | OutcomeUnknown<FiredRun, FireTimeTakenByAnotherRun | IdRangeClosed | RunLimitFull | ScheduleWasRemoved>
          | ScheduleWasRemoved
          | InvalidCall
          | DeployError
          | TransientError;
      }

      const ans = decodeFireScheduleAnswer(reply.meta, reply.values);

      const run: TaskRunId | WorkflowRunId =
        ans.run.kind === "task"
          ? makeTaskRunIdFromUuid(ans.run.id)
          : makeWorkflowRunIdFromUuid(ans.run.id);

      return ok({
        kind: "FIRED_RUN",
        fireTime: microsToDate(ans.fireTime),
        run,
        skippedBefore: ans.skippedBefore,
        alreadyFired: ans.alreadyFired,
      });
    },

    async state(name) {
      const call = encodeReadScheduleState({ name });

      const reply = await unwrapAsync("schedules.state", () =>
        client.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return decodeWireRefusal(reply.meta) as
          | ScheduleWasRemoved
          | InvalidCall
          | DeployError
          | TransientError;
      }

      const ans = decodeReadScheduleStateAnswer(reply.meta, reply.values);

      const state: ScheduleState = {
        state: ans.state,
        owner: ans.owner,
        target: ans.target,
        ...(ans.nextFireAt !== null ? { nextFireAt: microsToDate(ans.nextFireAt) } : {}),
      };

      return ok(state);
    },

    async fires(name, options) {
      const call = encodeListScheduleFires({
        name,
        pageSize: options.pageSize,
        after: options.after?.toText() ?? null,
        fromAt: options.from !== undefined ? dateToMicros(options.from) : null,
        toAt: options.to !== undefined ? dateToMicros(options.to) : null,
      });

      const reply = await unwrapAsync("schedules.fires", () =>
        client.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return decodeWireRefusal(reply.meta) as
          | ScheduleWasRemoved
          | InvalidCall
          | DeployError
          | TransientError;
      }

      const ans = decodeListScheduleFiresAnswer(reply.meta, reply.values);

      const items: Fire[] = ans.entries.map((entry): Fire => {
        const fireTime = microsToDate(entry.fireTime);
        const k = entry.kind;

        if (k.kind === "fired_task_run") {
          return {
            kind: "FIRED_RUN",
            fireTime,
            run: makeTaskRunIdFromUuid(k.taskRunId),
            skippedBefore: k.skippedBefore,
            alreadyFired: false,
          };
        }

        if (k.kind === "fired_workflow_run") {
          return {
            kind: "FIRED_RUN",
            fireTime,
            run: makeWorkflowRunIdFromUuid(k.workflowRunId),
            skippedBefore: k.skippedBefore,
            alreadyFired: false,
          };
        }

        const refused: FireRefused = {
          kind: "FIRE_REFUSED",
          fireTime,
          code: k.cause,
          skippedBefore: k.skippedBefore,
        };

        return refused;
      });

      const page: Page<Fire> = {
        items,
        ...(ans.nextCursor !== null ? { nextPage: makePageCursor(ans.nextCursor) } : {}),
      };

      return ok(page);
    },
  };
}

// =============================================================================
// Queues
// =============================================================================

export function createQueues(client: NativeCoreClient): Queues {
  return {
    async state(name) {
      const call = encodeReadQueueState({ name });

      const reply = await unwrapAsync("queues.state", () =>
        client.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return decodeWireRefusal(reply.meta) as InvalidCall | DeployError | TransientError;
      }

      const ans = decodeReadQueueStateAnswer(reply.meta, reply.values);

      const state: QueueState = {
        state: ans.state.code,
        waiting: Number(ans.waiting),
        claimed: Number(ans.claimed),
      };

      return ok(state);
    },

    async pause(name, options) {
      const call = encodePauseQueue({ name, reason: options.reason });

      const reply = await unwrapAsync("queues.pause", () =>
        client.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return decodeWireRefusal(reply.meta, decodeRepeatCommandApplied) as
          | OutcomeUnknown<CommandApplied, never>
          | InvalidCall
          | DeployError
          | TransientError;
      }

      return ok(convertCommandApplied(decodePauseQueueAnswer(reply.meta, reply.values)));
    },

    async resume(name, options) {
      const call = encodeResumeQueue({ name, reason: options.reason });

      const reply = await unwrapAsync("queues.resume", () =>
        client.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return decodeWireRefusal(reply.meta, decodeRepeatCommandApplied) as
          | OutcomeUnknown<CommandApplied, never>
          | InvalidCall
          | DeployError
          | TransientError;
      }

      return ok(convertCommandApplied(decodeResumeQueueAnswer(reply.meta, reply.values)));
    },
  };
}

// =============================================================================
// Limits
// =============================================================================

function encodeLimitKey(
  key: string | number | TaskRunId | WorkflowRunId | CreatedByNoRun | undefined,
): ListLimitRunsReqKey {
  if (key === undefined) {
    return { kind: "every_key" };
  }

  if (typeof key === "string" || typeof key === "number") {
    return { kind: "input_value", value: UTF8_ENCODER.encode(JSON.stringify(key)) };
  }

  if (key.kind === "CREATED_BY_NO_RUN") {
    return { kind: "created_by_no_run" };
  }

  if (isTaskRunIdValue(key)) {
    return { kind: "creating_run", run: { kind: "task", id: taskRunIdToUuid(key) } };
  }

  return { kind: "creating_run", run: { kind: "workflow", id: workflowRunIdToUuid(key) } };
}

export function createLimits(client: NativeCoreClient): Limits {
  return {
    async setMaxOpen(name, options) {
      const call = encodeSetMaxOpen({
        name,
        maxOpen: options.maxOpen,
        reason: options.reason,
      });

      const reply = await unwrapAsync("limits.setMaxOpen", () =>
        client.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return decodeWireRefusal(reply.meta, (repaired): MaxOpenChanged => {
          if (repaired.call === "set_max_open") {
            return {
              maxOpen: repaired.answer.maxOpen,
              holdersAbove: Number(repaired.answer.holdersAbove),
            };
          }

          throw new HorsiesDefect("repeat", `unexpected repaired call ${repaired.call} for SET_MAX_OPEN`);
        }) as OutcomeUnknown<MaxOpenChanged, never> | InvalidCall | DeployError | TransientError;
      }

      const ans = decodeSetMaxOpenAnswer(reply.meta, reply.values);

      return ok({
        maxOpen: ans.maxOpen,
        holdersAbove: Number(ans.holdersAbove),
      });
    },

    async state(name) {
      const call = encodeReadLimitState({ name });

      const reply = await unwrapAsync("limits.state", () =>
        client.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return decodeWireRefusal(reply.meta) as InvalidCall | DeployError | TransientError;
      }

      const ans = decodeReadLimitStateAnswer(reply.meta, reply.values);

      const state: RunLimitState = {
        maxOpen: ans.maxOpen,
        initialMaxOpen: ans.initialMaxOpen,
        whenFull: ans.whenFull,
      };

      return ok(state);
    },

    async listRuns(name, options) {
      const call = encodeListLimitRuns({
        name,
        key: encodeLimitKey(options.key),
        role: options.role ?? null,
        pageSize: options.pageSize,
        after: options.after?.toText() ?? null,
      });

      const reply = await unwrapAsync("limits.listRuns", () =>
        client.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return decodeWireRefusal(reply.meta) as InvalidCall | DeployError | TransientError;
      }

      const ans = decodeListLimitRunsAnswer(reply.meta, reply.values);
      const items: RunSummary[] = ans.runs.map((r) => decodeRunSummary(r.summary));

      const page: RunPage = {
        items,
        ...(ans.next !== null ? { nextPage: makePageCursor(ans.next) } : {}),
        position: parseFeedPositionTrusted(ans.position),
        scanLimitReached: false,
      };

      return ok(page);
    },
  };
}

// =============================================================================
// Feed
// =============================================================================

function encodeFeedStart(start: FeedStart | FeedPosition): RegisterFeedReaderReqStart {
  if (start === "NOW") {
    return { kind: "now" };
  }

  if (start === "OLDEST") {
    return { kind: "oldest" };
  }

  return { kind: "after", position: start.toText() };
}

export function createFeed(client: NativeCoreClient): Feed {
  return {
    async register(name, options) {
      const call = encodeRegisterFeedReader({
        name,
        start: encodeFeedStart(options.start),
        maxLag: durationToMicros(options.maxLag),
      });

      const reply = await unwrapAsync("feed.register", () =>
        client.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return decodeWireRefusal(reply.meta) as
          | OutcomeUnknownCallAgain
          | InvalidCall
          | DeployError
          | TransientError;
      }

      const ans = decodeRegisterFeedReaderAnswer(reply.meta, reply.values);

      const registered: FeedReaderRegistered = {
        position: parseFeedPositionTrusted(ans.position),
        alreadyRegistered: ans.alreadyRegistered,
      };

      return ok(registered);
    },

    async unregister(name) {
      const call = encodeUnregisterFeedReader({ name });

      const reply = await unwrapAsync("feed.unregister", () =>
        client.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return decodeWireRefusal(reply.meta) as
          | OutcomeUnknownCallAgain
          | InvalidCall
          | DeployError
          | TransientError;
      }

      const ans = decodeUnregisterFeedReaderAnswer(reply.meta, reply.values);

      const removed: FeedReaderRemoved = {
        alreadyAbsent: ans.alreadyAbsent,
      };

      return ok(removed);
    },

    async read(name, options) {
      const call = encodeReadFeed({
        name,
        after: options.after.toText(),
        maxWait: durationToMicros(options.maxWait),
      });

      const reply = await unwrapAsync("feed.read", () =>
        client.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return decodeWireRefusal(reply.meta) as
          | FeedGap
          | FeedReaderNotRegistered
          | FeedPositionAheadOfReader
          | OutcomeUnknownCallAgain
          | InvalidCall
          | DeployError
          | TransientError;
      }

      const ans = decodeReadFeedAnswer(reply.meta, reply.values);

      if (ans.kind === "empty") {
        const empty: FeedEmpty = {
          ok: false,
          kind: "FEED_EMPTY",
          position: parseFeedPositionTrusted(ans.position),
        };

        return empty;
      }

      const events: EventAtPosition<FeedEvent>[] = ans.events.map((item) => ({
        event: decodeFeedEventRaw(item.notice),
        position: parseFeedPositionTrusted(item.position),
        at: microsToDate(item.at),
      }));

      const window: FeedWindow = {
        events,
        lastPosition: parseFeedPositionTrusted(ans.lastPosition),
      };

      return ok(window);
    },

    async currentPosition() {
      const call = encodeReadFeedPosition({});

      const reply = await unwrapAsync("feed.currentPosition", () =>
        client.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return decodeWireRefusal(reply.meta) as DeployError | TransientError;
      }

      const posText = decodeReadFeedPositionAnswer(reply.meta, reply.values);

      return ok(parseFeedPositionTrusted(posText));
    },
  };
}

// =============================================================================
// WebUi
// =============================================================================

function findHeaderCaseInsensitive(
  headers: ReadonlyMap<string, string>,
  lowerKey: string,
): string | null {
  for (const [key, value] of headers.entries()) {
    if (key.toLowerCase() === lowerKey) {
      return value;
    }
  }

  return null;
}

export function createWebUi(
  client: NativeCoreClient,
  options: { readonly allowCommands: boolean },
): WebUi {
  const handler = unwrapSync("createWebHandler", () =>
    getAddon().createWebHandler(client, options.allowCommands),
  );

  const maxBodyBytes = unwrapSync("CoreWebHandler.maxRequestBodyBytes", () =>
    handler.maxRequestBodyBytes(),
  );

  return {
    async handle(request) {
      if (request.body.byteLength > maxBodyBytes) {
        return {
          status: 413,
          headers: new Map<string, string>([["content-type", "text/plain; charset=utf-8"]]),
          body: UTF8_ENCODER.encode("request body too large"),
        };
      }

      const queryIdx = request.path.indexOf("?");
      const pathOnly = queryIdx >= 0 ? request.path.slice(0, queryIdx) : request.path;
      const rawQuery = queryIdx >= 0 ? request.path.slice(queryIdx + 1) : null;

      const access = unwrapSync("CoreWebHandler.routeAccess", () =>
        handler.routeAccess(request.method, pathOnly),
      );

      let viewVerdict: string;
      let actVerdict: string;

      if (access.kind === "PUBLIC") {
        viewVerdict = "NOT_ASKED";
        actVerdict = "NOT_ASKED";
      } else if (access.kind === "VIEW") {
        viewVerdict = "ALLOWED";
        actVerdict = "NOT_ASKED";
      } else {
        viewVerdict = "ALLOWED";
        actVerdict = options.allowCommands ? "ALLOWED" : "REFUSED";
      }

      const intentHeader = findHeaderCaseInsensitive(request.headers, "x-horsies-intent");
      const contentType = findHeaderCaseInsensitive(request.headers, "content-type");

      const resp = await unwrapAsync("CoreWebHandler.handle", () =>
        handler.handle({
          method: request.method,
          path: pathOnly,
          ...(rawQuery !== null ? { rawQuery } : {}),
          ...(intentHeader !== null ? { intentHeader } : {}),
          ...(contentType !== null ? { contentType } : {}),
          body: request.body,
          basePath: "",
          viewVerdict,
          actVerdict,
        }),
      );

      const outHeaders = new Map<string, string>();

      for (const h of resp.headers) {
        const existing = outHeaders.get(h.name);

        outHeaders.set(h.name, existing !== undefined ? `${existing}, ${h.value}` : h.value);
      }

      return {
        status: resp.status,
        headers: outHeaders,
        body: resp.body,
      };
    },
  };
}

// =============================================================================
// Ops
// =============================================================================

const MAX_NOTICE_HANDLERS = 32;

function convertWorkerStateCode(
  state:
    | { readonly kind: "live" }
    | { readonly kind: "drain_requested" }
    | { readonly kind: "declared_dead" },
): WorkerStateCode {
  if (state.kind === "live") {
    return "LIVE";
  }

  if (state.kind === "drain_requested") {
    return "DRAIN_REQUESTED";
  }

  return "DECLARED_DEAD";
}

export function createOps(
  client: NativeCoreClient,
  _definitions: Definitions,
  options: {
    readonly valueCodec?: ValueCodec | undefined;
    readonly replayTestFn?:
      | ((maxRuns: number) => Promise<Ok<ReplayReport> | InvalidCall | DeployError | TransientError>)
      | undefined;
    readonly onNoticeRegister?: ((name: string, handler: (event: FeedEvent) => void) => void) | undefined;
  },
): Ops {
  let noticeCount = 0;

  return {
    async listRuns(filter, pageOptions) {
      const call = encodeListRuns({
        filter: extractWireFilter(filter),
        pageSize: pageOptions.pageSize,
        after: pageOptions.after?.toText() ?? null,
      });

      const reply = await unwrapAsync("ops.listRuns", () =>
        client.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return decodeWireRefusal(reply.meta) as InvalidCall | DeployError | TransientError;
      }

      const ans = decodeListRunsAnswer(reply.meta, reply.values);
      const items: RunSummary[] = ans.items.map((item) => decodeRunSummary(item));

      const page: RunPage = {
        items,
        ...(ans.nextPage !== null ? { nextPage: makePageCursor(ans.nextPage) } : {}),
        position: parseFeedPositionTrusted(ans.position),
        scanLimitReached: ans.scan === "SCAN_LIMIT_REACHED",
      };

      return ok(page);
    },

    async health() {
      const call = encodeReadHealth({});

      const reply = await unwrapAsync("ops.health", () =>
        client.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return decodeWireRefusal(reply.meta) as DeployError | TransientError;
      }

      const ans = decodeReadHealthAnswer(reply.meta, reply.values);

      const workers: (WorkerFacts | WorkerWithoutSnapshot)[] = ans.workers.workers.map((item) => {
        if (item.kind === "reported") {
          const w = item.worker;
          const s = w.snapshot;
          const seatsTotal = s.seats.isolated + s.seats.sharedAsync + s.seats.sharedThread;

          const childProcesses: ChildProcessFacts[] = s.childProcesses.map((cp) => ({
            pid: cp.pid,
            mode: cp.mode,
            state: cp.state,
            occupants: cp.occupants,
            stuck: cp.stuckOccupants,
          }));

          const facts: WorkerFacts = {
            kind: "WORKER_FACTS",
            id: parseWorkerIdTrusted(w.id),
            profile: s.profile,
            state: convertWorkerStateCode(w.state),
            lastBeatAt: microsToDate(w.lastBeatAt),
            hostname: s.hostname,
            pid: s.pid,
            startedAt: microsToDate(w.startedAt),
            snapshotAt: microsToDate(s.snapshotAt),
            ...(s.memoryBytes !== null ? { memoryBytes: Number(s.memoryBytes) } : {}),
            ...(s.childrenMemoryBytes !== null
              ? { childrenMemoryBytes: Number(s.childrenMemoryBytes) }
              : {}),
            ...(s.cpuMillicores !== null ? { cpuMillicores: s.cpuMillicores } : {}),
            attemptsRunning: s.attemptsRunning,
            attemptsClaimed: s.attemptsClaimed,
            wakeUpsRunning: s.wakeUpsRunning,
            seatsIsolated: s.seats.isolated,
            seatsSharedAsync: s.seats.sharedAsync,
            seatsSharedThread: s.seats.sharedThread,
            seatsDown: s.seats.down,
            seatsBusy: s.seatsBusy,
            seatsTotal,
            telemetryState: s.telemetry,
            queues: s.queues,
            tasksWithoutBody: s.tasksWithoutBody,
            tasksWithoutBodyCount: s.tasksWithoutBodyCount,
            childProcesses,
            childProcessCount: s.childProcessCount,
          };

          return facts;
        }

        const w2 = item.worker;

        const without: WorkerWithoutSnapshot = {
          kind: "WORKER_WITHOUT_SNAPSHOT",
          id: parseWorkerIdTrusted(w2.id),
          state: convertWorkerStateCode(w2.state),
          startedAt: microsToDate(w2.startedAt),
          lastBeatAt: microsToDate(w2.lastBeatAt),
        };

        return without;
      });

      const checks: HealthCheck[] = ans.checks.map((c) => ({
        name: c.name,
        status: c.status,
        detail: c.detail,
      }));

      return ok({ workers, checks });
    },

    async drainWorker(worker, drainOptions) {
      const call = encodeDrainWorker({
        worker: worker.toText(),
        reason: drainOptions.reason,
      });

      const reply = await unwrapAsync("ops.drainWorker", () =>
        client.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return decodeWireRefusal(reply.meta, decodeRepeatCommandApplied) as
          | WorkerNotFound
          | WorkerAlreadyDeclaredDead
          | OutcomeUnknown<CommandApplied, WorkerNotFound | WorkerAlreadyDeclaredDead>
          | InvalidCall
          | DeployError
          | TransientError;
      }

      return ok(convertCommandApplied(decodeDrainWorkerAnswer(reply.meta, reply.values)));
    },

    async registeredWorkflow(name, wfOptions) {
      const call = encodeReadRegisteredWorkflow({
        name,
        version: wfOptions?.version ?? null,
      });

      const reply = await unwrapAsync("ops.registeredWorkflow", () =>
        client.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return decodeWireRefusal(reply.meta) as InvalidCall | DeployError | TransientError;
      }

      const ans = decodeReadRegisteredWorkflowAnswer(reply.meta, reply.values);

      const registered: RegisteredWorkflow = {
        name: ans.name,
        versions: ans.versions.map((v) => ({
          version: v.version,
          queue: v.queue,
          execution: /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ v.execution as ExecutionKind,
          registeredAt: microsToDate(v.registeredAt),
        })),
      };

      return ok(registered);
    },

    async databaseTime() {
      const call = encodeReadDatabaseTime({});

      const reply = await unwrapAsync("ops.databaseTime", () =>
        client.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return decodeWireRefusal(reply.meta) as DeployError | TransientError;
      }

      const us = decodeReadDatabaseTimeAnswer(reply.meta, reply.values);

      return ok(microsToDate(us));
    },

    async checkLive() {
      const call = encodeCheckLive({});

      const reply = await unwrapAsync("ops.checkLive", () =>
        client.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return decodeWireRefusal(reply.meta) as DeployError | TransientError;
      }

      const ans = decodeCheckLiveAnswer(reply.meta, reply.values);

      if (ans.kind === "passed") {
        const passed: CheckPassed = {
          definitions: ans.definitions,
          buildersRun: ans.buildersRun,
        };

        return ok(passed);
      }

      const problems: ConfigProblem[] = ans.problems.map((p) => ({
        severity: p.severity,
        code: /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ p.code as CheckProblemCode,
        subject: p.subject,
        detail: p.detail,
      }));

      const first = problems[0];

      if (first === undefined) {
        return ok({ definitions: 0, buildersRun: 0 });
      }

      const liveProblems: LiveCheckProblems = {
        ok: false,
        kind: "LIVE_CHECK_PROBLEMS",
        problems: [first, ...problems.slice(1)],
      };

      return liveProblems;
    },

    async replayTest(replayOptions) {
      if (options.replayTestFn !== undefined) {
        return options.replayTestFn(replayOptions.maxRuns);
      }

      const call = encodeReplayTest({ maxRuns: replayOptions.maxRuns });

      const reply = await unwrapAsync("ops.replayTest", () =>
        client.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return decodeWireRefusal(reply.meta) as InvalidCall | DeployError | TransientError;
      }

      const ans = decodeReplayTestAnswer(reply.meta, reply.values);

      const groups: ReplayQuarantineGroup[] = ans.groups.map((g) => ({
        workflowName: g.workflowName,
        workflowVersion: g.workflowVersion,
        firstDifference: g.firstDifference,
        runs: g.runs.map((u) => makeWorkflowRunIdFromUuid(u)),
        total: g.total,
      }));

      const couldNotTest: ReplayCouldNotTestGroup[] = ans.couldNotTest.map((c) => ({
        workflowName: c.workflowName,
        workflowVersion: c.workflowVersion,
        step: c.step.kind === "no_step_reached" ? { kind: "NO_STEP_REACHED" } : c.step.number,
        reason: c.reason,
        runs: c.runs.map((u) => makeWorkflowRunIdFromUuid(u)),
        total: c.total,
      }));

      const clean = ans.notTested === 0 && groups.length === 0 && couldNotTest.length === 0;

      return ok({
        tested: ans.tested,
        notTested: ans.notTested,
        groups,
        couldNotTest,
        clean,
      });
    },

    onNotice(handler) {
      if (noticeCount >= MAX_NOTICE_HANDLERS) {
        throw new HorsiesDefect(
          "ops.onNotice",
          `notice handler limit reached (maximum ${MAX_NOTICE_HANDLERS})`,
        );
      }

      const name = `notice_handler_${noticeCount + 1}`;

      const wrapped = wrapNativeCallback<NativeNoticeInvocation, NativeNoticeAnswer>((inv) => {
        try {
          const event = decodeFeedEventJson(inv.eventJson);

          handler(event);

          return { ok: true };
        } catch (err) {
          return {
            ok: false,
            message: err instanceof Error ? err.message : String(err),
          };
        }
      });

      unwrapSync("ops.onNotice", () => client.registerNoticeHandler(name, wrapped));
      noticeCount += 1;
      options.onNoticeRegister?.(name, handler);
    },

    webUi(webOptions) {
      return createWebUi(client, { allowCommands: webOptions.allowCommands });
    },
  };
}

export type RunFilter = RunFilterType;
