// Sub-surfaces of Horsies: RunFilter, Schedules, Queues, Limits, Feed, WebUi, Ops,
// plus shared event/summary/lost-call wire conversion helpers.

import { checkSubject } from "../api/invalid_config.ts";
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
  decodeInstallOutboxAnswer,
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
  encodeInstallOutbox,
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
  DefinitionsInternal,
  DurableFunctionDefinitionInternal,
  GraphDefinitionInternal,
  RetentionInternal,
  SchedulePatternInternal,
  TaskDefinitionInternal,
} from "./definitions.ts";
import { DEFAULT_RETENTION_DAYS } from "./definitions.ts";
import {
  FeedPosition as FeedPositionValue,
  WorkerId as WorkerIdValue,
  makePageCursor,
  makeQuarantineIdFromParts,
  makeTaskRunIdFromUuid,
  makeTaskRunRef,
  makeWorkerId,
  makeWorkflowRunIdFromUuid,
  makeWorkflowRunRef,
  taskRunIdToUuid,
  UTF8_ENCODER,
  workflowRunIdToUuid,
} from "./ids.ts";
import { makeOutcome } from "../api/outcomes.ts";
import type { LedgerSlot } from "../api/outcomes.ts";
import { firstTextNotUtf8 } from "./text_utf8.ts";
import { HorsiesDefect, isWireReason, makeInvalidCall, makeLostReply, refusalFromWireMeta } from "./results.ts";
import type { WireRefusal } from "./results.ts";
import { encodeSchemaBytes } from "./schema.ts";
import { DurationNotWholeMicroseconds, wholeMicrosOrRefusal } from "./units.ts";
import { dateToMicros, microsToDate, nanosToDate, taskRunStatus, workflowRunStatus } from "./wire_convert.ts";
import { brand } from "./types.ts";
import type {
  AnyRunRef,
  BuiltInCode,
  CancelCause,
  CheckProblemCode,
  ChildProcessFacts,
  ConfigProblem,
  CreatedByNoRun,
  DeadlineCause,
  DeclaredErrorCode,
  Definitions,
  DroppedByRetention,
  EventAtPosition,
  ExecutionKind,
  Feed,
  FeedEvent,
  FeedPosition,
  FeedStart,
  Fire,
  FireRefused,
  HealthCheck,
  Limits,
  Ops,
  Origin,
  Page,
  Quarantine,
  QuarantineReason,
  Queues,
  QueueState,
  RegisteredWorkflow,
  ReplayCouldNotTestGroup,
  ReplayQuarantineGroup,
  ReplayReport,
  RunEndKind,
  RunFilter as RunFilterType,
  RunFilterApi,
  RunLimitState,
  RunPage,
  RunSummary,
  SchedulePattern,
  Schedules,
  ScheduleState,
  StepKind,
  StoppedAtStopRequest,
  SuspectGroup,
  TaskDefinition,
  TaskRunId,
  TaskRunRef,
  TaskRunStateCode,
  ValueCodec,
  WebUi,
  WorkerFacts,
  WorkerId,
  WorkerStateCode,
  WorkerWithoutSnapshot,
  WorkflowDefinition,
  WorkflowFailureCause,
  WorkflowRunEvent,
  WorkflowRunId,
  WorkflowRunRef,
  WorkflowRunStateCode,
  Applied,
  AlreadyInTargetState,
  Found,
  OutboxInstallOutcome,
  ReplayTestOutcome,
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
): WireRefusal {
  const refusal = refusalFromWireMeta(meta);

  if (lostDecoder !== undefined && refusal.kind === "LOST_REPLY") {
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

/** The typed ref of the target of a manual fire, from the run id and target facts of the core. Pure. */
function firedRunRefOf(ans: ReturnType<typeof decodeFireScheduleAnswer>): AnyRunRef {
  switch (ans.target.kind) {
    case "task":
      if (ans.run.kind !== "task") {
        throw new HorsiesDefect(
          "schedules.fire",
          `the core answered a ${ans.run.kind} run id for the task target ${JSON.stringify(ans.target.name)}`,
        );
      }
      return makeTaskRunRef<unknown, unknown, unknown>(
        makeTaskRunIdFromUuid(ans.run.id),
        undefined,
        true,
        ans.target.name,
      );
    case "durable_function":
      if (ans.run.kind !== "workflow") {
        throw new HorsiesDefect(
          "schedules.fire",
          `the core answered a ${ans.run.kind} run id for the durable function target ${JSON.stringify(ans.target.name)}`,
        );
      }
      return makeWorkflowRunRef<unknown, unknown, unknown>(
        makeWorkflowRunIdFromUuid(ans.run.id),
        undefined,
        true,
        "DURABLE_FUNCTION",
        { workflowName: ans.target.name, workflowVersion: ans.target.version },
      ) as AnyRunRef;
    case "graph":
      if (ans.run.kind !== "workflow") {
        throw new HorsiesDefect(
          "schedules.fire",
          `the core answered a ${ans.run.kind} run id for the graph target ${JSON.stringify(ans.target.name)}`,
        );
      }
      return makeWorkflowRunRef<unknown, unknown, unknown>(
        makeWorkflowRunIdFromUuid(ans.run.id),
        undefined,
        true,
        "GRAPH",
        { workflowName: ans.target.name, workflowVersion: ans.target.version },
      ) as AnyRunRef;
  }
}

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

  if (parsed.kind === "OK") {
    return parsed.value;
  }

  throw new HorsiesDefect("wire.feedPosition", `core returned unparseable feed position ${JSON.stringify(text)}`);
}

export function parseWorkerIdTrusted(text: string): WorkerId {
  const parsed = WorkerIdValue.parse(text);

  if (parsed.kind === "OK") {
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

export function convertWorkflowRunNotice(notice: WorkflowRunNotice): WorkflowRunEvent {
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
        ...(notice.reason.tag === "Present" ? { reason: notice.reason.value } : {}),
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

/** The workflow form of a registered workflow name and version, or `undefined` when this build registers none. */
export type WorkflowFormLookup = (name: string, version: number | null) => "DURABLE_FUNCTION" | "GRAPH" | undefined;

/** The lookup over the implementations of `definitions`. The core's run summary names no form, so a workflow that
 * this build does not register has no known form: listing its run is a defect. */
export function workflowFormLookup(definitions: Definitions | undefined): WorkflowFormLookup {
  // SAFETY: a `Definitions` value is built by this package with its internal fields.
  const internal = definitions as unknown as DefinitionsInternal | undefined;
  const workflows = internal?._workflows ?? [];

  return (name, version) =>
    workflows.find((w) => w.name === name && (version === null || w.version === version))?._kind;
}

function decodeRunSummary(item: WireRunSummaryLike, formOf: WorkflowFormLookup): RunSummary {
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

  if (item.run.kind === "task" && item.state.kind === "task") {
    return {
      kind: "TASK",
      run: makeTaskRunIdFromUuid(item.run.id),
      form: "TASK",
      name: item.name,
      state: taskRunStatus(item.state.state, item.end ?? undefined, "ops.listRuns"),
      sentAt: microsToDate(item.sentAt),
    };
  }

  if (item.run.kind !== "workflow" || item.state.kind !== "workflow" || item.workflowVersion === null) {
    throw new HorsiesDefect("ops.listRuns", "the core listed a run whose kind, state and version do not agree");
  }

  const form = formOf(item.name, item.workflowVersion);

  if (form === undefined) {
    throw new HorsiesDefect("ops.listRuns", `core fact missing: the core listed a run of workflow ${item.name}, which this build does not register, so its form is unknown`);
  }

  // The core's run summary names no pause reason: a paused row is a defect until the core gives it.
  return {
    kind: "WORKFLOW",
    run: makeWorkflowRunIdFromUuid(item.run.id),
    form,
    name: item.name,
    workflowVersion: item.workflowVersion,
    state: workflowRunStatus(
      item.state.state,
      { end: item.end ?? undefined, pauseReason: undefined, quarantine },
      "ops.listRuns",
    ),
    sentAt: microsToDate(item.sentAt),
  };
}

// =============================================================================
// Shared CommandApplied answer helper
// =============================================================================

type WireCommandAppliedAns =
  | { readonly kind: "applied"; readonly appliedAt: number }
  | { readonly kind: "already_in_target_state" };

/** The outcome of a command that the core answered: `APPLIED` with its time, or `ALREADY_IN_TARGET_STATE`. */
export function appliedOutcome(
  ans: WireCommandAppliedAns,
  ledger: LedgerSlot,
): Applied | AlreadyInTargetState {
  if (ans.kind === "applied") {
    return makeOutcome("APPLIED", { appliedAt: microsToDate(ans.appliedAt) }, ledger, "command");
  }

  return makeOutcome("ALREADY_IN_TARGET_STATE", {}, ledger, "command");
}

/**
 * The outcome of a call that the core refused or whose reply was lost. `notKind` is the `NOT_...` kind of the call and
 * `maybeKind` its `MAYBE_...` kind (`undefined`: the call writes nothing, so it has none). A lost reply of a call of
 * these surfaces repeats by the same call (a name or a command is its own key), so its retry is `SAME_CALL_AGAIN`.
 * A wire answer that v10 gives no outcome (a key conflict, a defect code) is a defect of the client.
 */
export function failedOutcome(
  refusal: WireRefusal,
  notKind: string,
  maybeKind: string | undefined,
  ledger: LedgerSlot,
  subject: string,
): never {
  if (!isWireReason(refusal)) {
    switch (refusal.kind) {
      case "SCHEDULE_NAME_TAKEN":
        // SAFETY: only `schedules.create` lists `SCHEDULE_NAME_TAKEN`.
        return makeOutcome("SCHEDULE_NAME_TAKEN", {}, ledger, subject) as never;
      case "KEY_CONFLICT":
      case "DEFECT":
        throw new HorsiesDefect(subject, `the core answered ${refusal.kind}, which this call has no outcome for`);
    }
  }

  if (refusal.kind === "LOST_REPLY") {
    if (maybeKind === undefined) {
      throw new HorsiesDefect(subject, "the core lost the reply of a call that writes nothing");
    }

    const reason = makeLostReply(refusal.subject, refusal.detail, { keyed: true });

    // SAFETY: the kind and the reason field are those of the `MAYBE_...` outcome of this call.
    return makeOutcome(maybeKind, { reason }, ledger, subject) as never;
  }

  // SAFETY: the remaining wire refusals are v10 reasons of the call.
  return makeOutcome(notKind, { reason: refusal }, ledger, subject) as never;
}

/** The command outcome of a core answer, for the commands of `app.ts` that still build their result themselves. */
export function convertCommandApplied(ans: WireCommandAppliedAns): Applied | AlreadyInTargetState {
  return appliedOutcome(ans, undefined);
}

/** The command outcome of a repaired lost command, for `app.repeat` of `app.ts`. */
export function decodeRepeatCommandApplied(repaired: RepeatAnsRepaired): Applied | AlreadyInTargetState {
  // SAFETY: a repaired command answer holds the wire command answer.
  const ans = (repaired as { readonly answer?: WireCommandAppliedAns | undefined }).answer;

  return appliedOutcome(ans ?? { kind: "already_in_target_state" }, undefined);
}

/** `FOUND` with `value`. */
export function foundOutcome<V>(value: V, ledger: LedgerSlot): Found<V> {
  return makeOutcome("FOUND", { value }, ledger, "read");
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

export const RunFilter: RunFilterApi = Object.freeze({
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
  ret: RetentionInternal | undefined,
): CreateScheduleReqRetention & ChangeScheduleReqRetention {
  if (ret === undefined) {
    return { kind: "days", count: DEFAULT_RETENTION_DAYS };
  }

  if (ret._kind === "FOREVER") {
    return { kind: "forever" };
  }

  if (ret._days === undefined) {
    throw new HorsiesDefect("schedule.retention", "a retention of kind PERIOD has no number of days");
  }

  return { kind: "days", count: ret._days };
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
  ledger?: LedgerSlot,
): Schedules {
  return {
    async create(declaration) {
      const notUtf8 = firstTextNotUtf8({ name: declaration.name, reason: declaration.reason });

      if (notUtf8 !== undefined) {
        return failedOutcome(
          makeInvalidCall("TEXT_NOT_UTF8", "CREATE_SCHEDULE", notUtf8.message, notUtf8.field),
          "NOT_CREATED",
          "MAYBE_CREATED",
          ledger,
          "schedules.create",
        );
      }

      // SAFETY: runtime check and wire contract guarantee this narrowed type.
      const target = declaration.target as unknown as ScheduleTargetDef;
      let inputBytes: Uint8Array;

      const encodedInput = encodeSchemaBytes(target._signature.input, declaration.input);

      if (!encodedInput.ok) {
        // SAFETY: the outcome is the one that the call names in the public type.
        return makeOutcome(
        "NOT_CREATED",
          {
            reason: makeInvalidCall(
              "INPUT_REFUSED",
              "CREATE_SCHEDULE",
              encodedInput.error.message,
              "input",
            ),
          },
          ledger,
          "schedules.create",
        ) as never;
      }

      inputBytes = encodedInput.value;

      const deadlineAfterMicros =
        declaration.deadlineAfter === undefined ? null : wholeMicrosOrRefusal(declaration.deadlineAfter, "deadlineAfter");

      if (deadlineAfterMicros instanceof DurationNotWholeMicroseconds) {
        // SAFETY: the outcome is the one that the call names in the public type.
        return makeOutcome(
          "NOT_CREATED",
          { reason: makeInvalidCall("DURATION_NOT_WHOLE_MICROSECONDS", "CREATE_SCHEDULE", deadlineAfterMicros.message, deadlineAfterMicros.field) },
          ledger,
          "schedules.create",
        ) as never;
      }

      const ret =
        (/* SAFETY: runtime check and wire contract guarantee this narrowed type. */ declaration.retention as unknown as RetentionInternal | undefined) ?? target._retention;

      const wireTarget: CreateScheduleReqTarget =
        target.kind === "TASK"
          ? {
              kind: "task",
              name: target.name,
              priority: declaration.priority ?? null,
              deadlineAfter: deadlineAfterMicros,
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
        return failedOutcome(decodeWireRefusal(reply.meta), "NOT_CREATED", "MAYBE_CREATED", ledger, "schedules.create");
      }

      const ans = decodeCreateScheduleAnswer(reply.meta, reply.values);

      return makeOutcome(
        "CREATED",
        { schedule: { name: declaration.name, firstFireAt: microsToDate(ans.firstFireAt) } },
        ledger,
        "schedules.create",
      );
    },

    async change(declaration) {
      const notUtf8 = firstTextNotUtf8({ name: declaration.name, reason: declaration.reason });

      if (notUtf8 !== undefined) {
        return failedOutcome(
          makeInvalidCall("TEXT_NOT_UTF8", "CHANGE_SCHEDULE", notUtf8.message, notUtf8.field),
          "NOT_APPLIED",
          "MAYBE_APPLIED",
          ledger,
          "schedules.change",
        );
      }

      // SAFETY: runtime check and wire contract guarantee this narrowed type.
      const target = declaration.target as unknown as ScheduleTargetDef;
      let inputBytes: Uint8Array;

      const encodedInput = encodeSchemaBytes(target._signature.input, declaration.input);

      if (!encodedInput.ok) {
        // SAFETY: the outcome is the one that the call names in the public type.
        return makeOutcome(
        "NOT_APPLIED",
          {
            reason: makeInvalidCall(
              "INPUT_REFUSED",
              "CHANGE_SCHEDULE",
              encodedInput.error.message,
              "input",
            ),
          },
          ledger,
          "schedules.change",
        ) as never;
      }

      inputBytes = encodedInput.value;

      const deadlineAfterMicros =
        declaration.deadlineAfter === undefined ? null : wholeMicrosOrRefusal(declaration.deadlineAfter, "deadlineAfter");

      if (deadlineAfterMicros instanceof DurationNotWholeMicroseconds) {
        // SAFETY: the outcome is the one that the call names in the public type.
        return makeOutcome(
          "NOT_APPLIED",
          { reason: makeInvalidCall("DURATION_NOT_WHOLE_MICROSECONDS", "CHANGE_SCHEDULE", deadlineAfterMicros.message, deadlineAfterMicros.field) },
          ledger,
          "schedules.change",
        ) as never;
      }

      const ret =
        (/* SAFETY: runtime check and wire contract guarantee this narrowed type. */ declaration.retention as unknown as RetentionInternal | undefined) ?? target._retention;

      const wireTarget: ChangeScheduleReqTarget =
        target.kind === "TASK"
          ? {
              kind: "task",
              name: target.name,
              priority: declaration.priority ?? null,
              deadlineAfter: deadlineAfterMicros,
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
        return failedOutcome(decodeWireRefusal(reply.meta), "NOT_APPLIED", "MAYBE_APPLIED", ledger, "schedules.change");
      }

      return appliedOutcome(decodeChangeScheduleAnswer(reply.meta, reply.values), ledger);
    },

    async remove(name, options) {
      const notUtf8 = firstTextNotUtf8({ name, reason: options.reason });

      if (notUtf8 !== undefined) {
        return failedOutcome(
          makeInvalidCall("TEXT_NOT_UTF8", "REMOVE_SCHEDULE", notUtf8.message, notUtf8.field),
          "NOT_APPLIED",
          "MAYBE_APPLIED",
          ledger,
          "schedules.remove",
        );
      }

      const call = encodeRemoveSchedule({ name, reason: options.reason });

      const reply = await unwrapAsync("schedules.remove", () =>
        client.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return failedOutcome(decodeWireRefusal(reply.meta), "NOT_APPLIED", "MAYBE_APPLIED", ledger, "schedules.remove");
      }

      return appliedOutcome(decodeRemoveScheduleAnswer(reply.meta, reply.values), ledger);
    },

    async pause(name, options) {
      const notUtf8 = firstTextNotUtf8({ name, reason: options.reason });

      if (notUtf8 !== undefined) {
        return failedOutcome(
          makeInvalidCall("TEXT_NOT_UTF8", "PAUSE_SCHEDULE", notUtf8.message, notUtf8.field),
          "NOT_APPLIED",
          "MAYBE_APPLIED",
          ledger,
          "schedules.pause",
        );
      }

      const call = encodePauseSchedule({ name, reason: options.reason });

      const reply = await unwrapAsync("schedules.pause", () =>
        client.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return failedOutcome(decodeWireRefusal(reply.meta), "NOT_APPLIED", "MAYBE_APPLIED", ledger, "schedules.pause");
      }

      return appliedOutcome(decodePauseScheduleAnswer(reply.meta, reply.values), ledger);
    },

    async resume(name, options) {
      const notUtf8 = firstTextNotUtf8({ name, reason: options.reason });

      if (notUtf8 !== undefined) {
        return failedOutcome(
          makeInvalidCall("TEXT_NOT_UTF8", "RESUME_SCHEDULE", notUtf8.message, notUtf8.field),
          "NOT_APPLIED",
          "MAYBE_APPLIED",
          ledger,
          "schedules.resume",
        );
      }

      const call = encodeResumeSchedule({ name, reason: options.reason });

      const reply = await unwrapAsync("schedules.resume", () =>
        client.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return failedOutcome(decodeWireRefusal(reply.meta), "NOT_APPLIED", "MAYBE_APPLIED", ledger, "schedules.resume");
      }

      return appliedOutcome(decodeResumeScheduleAnswer(reply.meta, reply.values), ledger);
    },

    async fire(name, options) {
      const notUtf8 = firstTextNotUtf8({ name, reason: options.reason });

      if (notUtf8 !== undefined) {
        return failedOutcome(
          makeInvalidCall("TEXT_NOT_UTF8", "FIRE_SCHEDULE", notUtf8.message, notUtf8.field),
          "NOT_FIRED",
          "MAYBE_FIRED",
          ledger,
          "schedules.fire",
        );
      }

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
        return failedOutcome(decodeWireRefusal(reply.meta), "NOT_FIRED", "MAYBE_FIRED", ledger, "schedules.fire");
      }

      const ans = decodeFireScheduleAnswer(reply.meta, reply.values);

      const run = firedRunRefOf(ans);

      const fireTime = microsToDate(ans.fireTime);

      return ans.alreadyFired
        ? makeOutcome("ALREADY_FIRED", { fireTime, run }, ledger, "schedules.fire")
        : makeOutcome(
            "FIRED",
            { fireTime, run, skippedBefore: ans.skippedBefore },
            ledger,
            "schedules.fire",
          );
    },

    async state(name) {
      const notUtf8 = firstTextNotUtf8({ name });

      if (notUtf8 !== undefined) {
        return failedOutcome(
          makeInvalidCall("TEXT_NOT_UTF8", "SCHEDULE_STATE", notUtf8.message, notUtf8.field),
          "NOT_READ",
          undefined,
          ledger,
          "schedules.state",
        );
      }

      const call = encodeReadScheduleState({ name });

      const reply = await unwrapAsync("schedules.state", () =>
        client.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return failedOutcome(decodeWireRefusal(reply.meta), "NOT_READ", undefined, ledger, "schedules.state");
      }

      const ans = decodeReadScheduleStateAnswer(reply.meta, reply.values);

      const state: ScheduleState = {
        state: ans.state,
        owner: ans.owner,
        target: ans.target,
        ...(ans.nextFireAt !== null ? { nextFireAt: microsToDate(ans.nextFireAt) } : {}),
      };

      return foundOutcome(state, ledger);
    },

    async fires(name, options) {
      const notUtf8 = firstTextNotUtf8({ name });

      if (notUtf8 !== undefined) {
        return failedOutcome(
          makeInvalidCall("TEXT_NOT_UTF8", "SCHEDULE_FIRES", notUtf8.message, notUtf8.field),
          "NOT_READ",
          undefined,
          ledger,
          "schedules.fires",
        );
      }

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
        return failedOutcome(decodeWireRefusal(reply.meta), "NOT_READ", undefined, ledger, "schedules.fires");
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
          };
        }

        if (k.kind === "fired_workflow_run") {
          return {
            kind: "FIRED_RUN",
            fireTime,
            run: makeWorkflowRunIdFromUuid(k.workflowRunId),
            skippedBefore: k.skippedBefore,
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

      return foundOutcome(page, ledger);
    },
  };
}

// =============================================================================
// Queues
// =============================================================================

export function createQueues(client: NativeCoreClient, ledger?: LedgerSlot): Queues {
  return {
    async state(name) {
      const notUtf8 = firstTextNotUtf8({ name });

      if (notUtf8 !== undefined) {
        return failedOutcome(
          makeInvalidCall("TEXT_NOT_UTF8", "QUEUE_STATE", notUtf8.message, notUtf8.field),
          "NOT_READ",
          undefined,
          ledger,
          "queues.state",
        );
      }

      const call = encodeReadQueueState({ name });

      const reply = await unwrapAsync("queues.state", () =>
        client.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return failedOutcome(decodeWireRefusal(reply.meta), "NOT_READ", undefined, ledger, "queues.state");
      }

      const ans = decodeReadQueueStateAnswer(reply.meta, reply.values);

      const state: QueueState = {
        state: ans.state.code,
        waiting: Number(ans.waiting),
        claimed: Number(ans.claimed),
      };

      return foundOutcome(state, ledger);
    },

    async pause(name, options) {
      const notUtf8 = firstTextNotUtf8({ name, reason: options.reason });

      if (notUtf8 !== undefined) {
        return failedOutcome(
          makeInvalidCall("TEXT_NOT_UTF8", "PAUSE_QUEUE", notUtf8.message, notUtf8.field),
          "NOT_APPLIED",
          "MAYBE_APPLIED",
          ledger,
          "queues.pause",
        );
      }

      const call = encodePauseQueue({ name, reason: options.reason });

      const reply = await unwrapAsync("queues.pause", () =>
        client.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return failedOutcome(decodeWireRefusal(reply.meta), "NOT_APPLIED", "MAYBE_APPLIED", ledger, "queues.pause");
      }

      return appliedOutcome(decodePauseQueueAnswer(reply.meta, reply.values), ledger);
    },

    async resume(name, options) {
      const notUtf8 = firstTextNotUtf8({ name, reason: options.reason });

      if (notUtf8 !== undefined) {
        return failedOutcome(
          makeInvalidCall("TEXT_NOT_UTF8", "RESUME_QUEUE", notUtf8.message, notUtf8.field),
          "NOT_APPLIED",
          "MAYBE_APPLIED",
          ledger,
          "queues.resume",
        );
      }

      const call = encodeResumeQueue({ name, reason: options.reason });

      const reply = await unwrapAsync("queues.resume", () =>
        client.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return failedOutcome(decodeWireRefusal(reply.meta), "NOT_APPLIED", "MAYBE_APPLIED", ledger, "queues.resume");
      }

      return appliedOutcome(decodeResumeQueueAnswer(reply.meta, reply.values), ledger);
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

export function createLimits(client: NativeCoreClient, ledger?: LedgerSlot, definitions?: Definitions): Limits {
  return {
    async setMaxOpen(name, options) {
      const notUtf8 = firstTextNotUtf8({ name, reason: options.reason });

      if (notUtf8 !== undefined) {
        return failedOutcome(
          makeInvalidCall("TEXT_NOT_UTF8", "SET_MAX_OPEN", notUtf8.message, notUtf8.field),
          "NOT_APPLIED",
          "MAYBE_APPLIED",
          ledger,
          "limits.setMaxOpen",
        );
      }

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
        return failedOutcome(decodeWireRefusal(reply.meta), "NOT_APPLIED", "MAYBE_APPLIED", ledger, "limits.setMaxOpen");
      }

      const ans = decodeSetMaxOpenAnswer(reply.meta, reply.values);

      return makeOutcome(
        "MAX_OPEN_CHANGED",
        { maxOpen: ans.maxOpen, holdersAbove: Number(ans.holdersAbove) },
        ledger,
        "limits.setMaxOpen",
      );
    },

    async state(name) {
      const notUtf8 = firstTextNotUtf8({ name });

      if (notUtf8 !== undefined) {
        return failedOutcome(
          makeInvalidCall("TEXT_NOT_UTF8", "LIMIT_STATE", notUtf8.message, notUtf8.field),
          "NOT_READ",
          undefined,
          ledger,
          "limits.state",
        );
      }

      const call = encodeReadLimitState({ name });

      const reply = await unwrapAsync("limits.state", () =>
        client.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return failedOutcome(decodeWireRefusal(reply.meta), "NOT_READ", undefined, ledger, "limits.state");
      }

      const ans = decodeReadLimitStateAnswer(reply.meta, reply.values);

      const state: RunLimitState = {
        maxOpen: ans.maxOpen,
        initialMaxOpen: ans.initialMaxOpen,
        whenFull: ans.whenFull,
      };

      return foundOutcome(state, ledger);
    },

    async listRuns(name, options) {
      const notUtf8 = firstTextNotUtf8({ name, key: typeof options.key === "string" ? options.key : undefined });

      if (notUtf8 !== undefined) {
        return failedOutcome(
          makeInvalidCall("TEXT_NOT_UTF8", "LIMIT_RUNS", notUtf8.message, notUtf8.field),
          "NOT_READ",
          undefined,
          ledger,
          "limits.listRuns",
        );
      }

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
        return failedOutcome(decodeWireRefusal(reply.meta), "NOT_READ", undefined, ledger, "limits.listRuns");
      }

      const ans = decodeListLimitRunsAnswer(reply.meta, reply.values);
      const items: RunSummary[] = ans.runs.map((r) => decodeRunSummary(r.summary, workflowFormLookup(definitions)));

      const page: RunPage = {
        items,
        ...(ans.next !== null ? { nextPage: makePageCursor(ans.next) } : {}),
        position: parseFeedPositionTrusted(ans.position),
        scanLimitReached: false,
      };

      return foundOutcome(page, ledger);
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

export function createFeed(client: NativeCoreClient, ledger?: LedgerSlot): Feed {
  return {
    async register(name, options) {
      const notUtf8 = firstTextNotUtf8({ name });

      if (notUtf8 !== undefined) {
        return failedOutcome(
          makeInvalidCall("TEXT_NOT_UTF8", "REGISTER_FEED_READER", notUtf8.message, notUtf8.field),
          "NOT_REGISTERED",
          "MAYBE_REGISTERED",
          ledger,
          "feed.register",
        );
      }

      const maxLag = wholeMicrosOrRefusal(options.maxLag, "maxLag");

      if (maxLag instanceof DurationNotWholeMicroseconds) {
        return failedOutcome(
          makeInvalidCall("DURATION_NOT_WHOLE_MICROSECONDS", "REGISTER_FEED_READER", maxLag.message, maxLag.field),
          "NOT_REGISTERED",
          "MAYBE_REGISTERED",
          ledger,
          "feed.register",
        );
      }

      const call = encodeRegisterFeedReader({
        name,
        start: encodeFeedStart(options.start),
        maxLag,
      });

      const reply = await unwrapAsync("feed.register", () =>
        client.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return failedOutcome(decodeWireRefusal(reply.meta), "NOT_REGISTERED", "MAYBE_REGISTERED", ledger, "feed.register");
      }

      const ans = decodeRegisterFeedReaderAnswer(reply.meta, reply.values);

      const position = parseFeedPositionTrusted(ans.position);

      return ans.alreadyRegistered
        ? makeOutcome("READER_ALREADY_REGISTERED", { position }, ledger, "feed.register")
        : makeOutcome("READER_REGISTERED", { position }, ledger, "feed.register");
    },

    async unregister(name) {
      const notUtf8 = firstTextNotUtf8({ name });

      if (notUtf8 !== undefined) {
        return failedOutcome(
          makeInvalidCall("TEXT_NOT_UTF8", "UNREGISTER_FEED_READER", notUtf8.message, notUtf8.field),
          "NOT_REMOVED",
          "MAYBE_REMOVED",
          ledger,
          "feed.unregister",
        );
      }

      const call = encodeUnregisterFeedReader({ name });

      const reply = await unwrapAsync("feed.unregister", () =>
        client.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return failedOutcome(decodeWireRefusal(reply.meta), "NOT_REMOVED", "MAYBE_REMOVED", ledger, "feed.unregister");
      }

      const ans = decodeUnregisterFeedReaderAnswer(reply.meta, reply.values);

      return ans.alreadyAbsent
        ? makeOutcome("READER_ALREADY_ABSENT", {}, ledger, "feed.unregister")
        : makeOutcome("READER_REMOVED", {}, ledger, "feed.unregister");
    },

    async read(name, options) {
      const notUtf8 = firstTextNotUtf8({ name });

      if (notUtf8 !== undefined) {
        return failedOutcome(
          makeInvalidCall("TEXT_NOT_UTF8", "READ_FEED", notUtf8.message, notUtf8.field),
          "NOT_READ",
          "MAYBE_READ",
          ledger,
          "feed.read",
        );
      }

      const maxWait = wholeMicrosOrRefusal(options.maxWait, "maxWait");

      if (maxWait instanceof DurationNotWholeMicroseconds) {
        return failedOutcome(
          makeInvalidCall("DURATION_NOT_WHOLE_MICROSECONDS", "READ_FEED", maxWait.message, maxWait.field),
          "NOT_READ",
          "MAYBE_READ",
          ledger,
          "feed.read",
        );
      }

      const call = encodeReadFeed({
        name,
        after: options.after.toText(),
        maxWait,
      });

      const reply = await unwrapAsync("feed.read", () =>
        client.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return failedOutcome(decodeWireRefusal(reply.meta), "NOT_READ", "MAYBE_READ", ledger, "feed.read");
      }

      const ans = decodeReadFeedAnswer(reply.meta, reply.values);

      if (ans.kind === "empty") {
        return makeOutcome(
          "FEED_EMPTY",
          { position: parseFeedPositionTrusted(ans.position) },
          ledger,
          "feed.read",
        );
      }

      const events: EventAtPosition<FeedEvent>[] = ans.events.map((item) => ({
        event: decodeFeedEventRaw(item.notice),
        position: parseFeedPositionTrusted(item.position),
        at: microsToDate(item.at),
      }));

      return makeOutcome(
        "FEED_WINDOW",
        { events, lastPosition: parseFeedPositionTrusted(ans.lastPosition) },
        ledger,
        "feed.read",
      );
    },

    async currentPosition() {
      const call = encodeReadFeedPosition({});

      const reply = await unwrapAsync("feed.currentPosition", () =>
        client.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return failedOutcome(decodeWireRefusal(reply.meta), "NOT_READ", undefined, ledger, "feed.currentPosition");
      }

      const posText = decodeReadFeedPositionAnswer(reply.meta, reply.values);

      return foundOutcome(parseFeedPositionTrusted(posText), ledger);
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
    | { readonly kind: "stopped" }
    | { readonly kind: "declared_dead" },
): WorkerStateCode {
  switch (state.kind) {
    case "live":
      return "LIVE";
    case "drain_requested":
      return "DRAIN_REQUESTED";
    case "stopped":
      return "STOPPED";
    case "declared_dead":
      return "DECLARED_DEAD";
  }
}

/** The kind of client behind an app: only a standalone client has a web UI (the native web handler needs it). */
export type WebUiHost = "STANDALONE" | "TEST_RUNTIME";

/** The code of the answer that a web UI on a test runtime app gives to every request. */
export const WEB_UI_NOT_ON_TEST_RUNTIME = "WEB_UI_NOT_ON_TEST_RUNTIME";

/** The web UI of a test runtime app: it serves nothing and answers each request with status 501 and its code. Pure. */
export function webUiRefusingTestRuntime(): WebUi {
  const body = UTF8_ENCODER.encode(
    JSON.stringify({
      code: WEB_UI_NOT_ON_TEST_RUNTIME,
      detail: "the web UI needs a standalone client; a test runtime app has none",
    }),
  );

  return {
    async handle() {
      return {
        status: 501,
        headers: new Map<string, string>([["content-type", "application/json"]]),
        body,
      };
    },
  };
}

export function createOps(
  client: NativeCoreClient,
  _definitions: Definitions,
  options: {
    readonly webUiHost?: WebUiHost | undefined;
    readonly valueCodec?: ValueCodec | undefined;
    readonly replayTestFn?:
      | ((maxRuns: number) => Promise<ReplayTestOutcome>)
      | undefined;
    readonly onNoticeRegister?: ((name: string, handler: (event: FeedEvent) => void) => void) | undefined;
  },
  ledger?: LedgerSlot,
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
        return failedOutcome(decodeWireRefusal(reply.meta), "NOT_READ", undefined, ledger, "ops.listRuns");
      }

      const ans = decodeListRunsAnswer(reply.meta, reply.values);
      const items: RunSummary[] = ans.items.map((item) => decodeRunSummary(item, workflowFormLookup(_definitions)));

      const page: RunPage = {
        items,
        ...(ans.nextPage !== null ? { nextPage: makePageCursor(ans.nextPage) } : {}),
        position: parseFeedPositionTrusted(ans.position),
        scanLimitReached: ans.scan === "SCAN_LIMIT_REACHED",
      };

      return foundOutcome(page, ledger);
    },

    async health() {
      const call = encodeReadHealth({});

      const reply = await unwrapAsync("ops.health", () =>
        client.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return failedOutcome(decodeWireRefusal(reply.meta), "NOT_READ", undefined, ledger, "ops.health");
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

      return foundOutcome({ workers, checks }, ledger);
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
        return failedOutcome(decodeWireRefusal(reply.meta), "NOT_APPLIED", "MAYBE_APPLIED", ledger, "ops.drainWorker");
      }

      return appliedOutcome(decodeDrainWorkerAnswer(reply.meta, reply.values), ledger);
    },

    async registeredWorkflow(name, wfOptions) {
      const notUtf8 = firstTextNotUtf8({ name });

      if (notUtf8 !== undefined) {
        return failedOutcome(
          makeInvalidCall("TEXT_NOT_UTF8", "REGISTERED_WORKFLOW", notUtf8.message, notUtf8.field),
          "NOT_READ",
          undefined,
          ledger,
          "ops.registeredWorkflow",
        );
      }

      const call = encodeReadRegisteredWorkflow({
        name,
        version: wfOptions?.version ?? null,
      });

      const reply = await unwrapAsync("ops.registeredWorkflow", () =>
        client.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return failedOutcome(decodeWireRefusal(reply.meta), "NOT_READ", undefined, ledger, "ops.registeredWorkflow");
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

      return foundOutcome(registered, ledger);
    },

    async databaseTime() {
      const call = encodeReadDatabaseTime({});

      const reply = await unwrapAsync("ops.databaseTime", () =>
        client.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return failedOutcome(decodeWireRefusal(reply.meta), "NOT_READ", undefined, ledger, "ops.databaseTime");
      }

      const us = decodeReadDatabaseTimeAnswer(reply.meta, reply.values);

      return foundOutcome(microsToDate(us), ledger);
    },

    async checkLive() {
      const call = encodeCheckLive({});

      const reply = await unwrapAsync("ops.checkLive", () =>
        client.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return failedOutcome(decodeWireRefusal(reply.meta), "NOT_CHECKED", undefined, ledger, "ops.checkLive");
      }

      const ans = decodeCheckLiveAnswer(reply.meta, reply.values);

      if (ans.kind === "passed") {
        return makeOutcome("LIVE_CHECK_PASSED", {}, ledger, "ops.checkLive");
      }

      const problems: ConfigProblem[] = ans.problems.map((p) => ({
        severity: p.severity,
        code: /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ p.code as CheckProblemCode,
        subject: checkSubject(p.subject),
        detail: p.detail,
      }));

      const first = problems[0];

      if (first === undefined) {
        throw new HorsiesDefect("ops.checkLive", "the core answered problems and listed none");
      }

      return makeOutcome(
        "LIVE_CHECK_FOUND_PROBLEMS",
        { problems: [first, ...problems.slice(1)] as const },
        ledger,
        "ops.checkLive",
      );
    },

    async installOutbox(database): Promise<OutboxInstallOutcome> {
      const call = encodeInstallOutbox({ database });

      const reply = await unwrapAsync("ops.installOutbox", () =>
        client.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return failedOutcome(decodeWireRefusal(reply.meta), "OUTBOX_NOT_INSTALLED", undefined, ledger, "ops.installOutbox");
      }

      const ans = decodeInstallOutboxAnswer(reply.meta, reply.values);

      if (ans.kind === "installed") {
        return makeOutcome("OUTBOX_INSTALLED", {}, ledger, "ops.installOutbox");
      }

      return makeOutcome("OUTBOX_ALREADY_CURRENT", {}, ledger, "ops.installOutbox");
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
        return failedOutcome(decodeWireRefusal(reply.meta), "NOT_TESTED", undefined, ledger, "ops.replayTest");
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

      const firstGroup = groups[0];

      if (firstGroup !== undefined) {
        return makeOutcome(
          "REPLAY_FOUND_PROBLEMS",
          { groups: [firstGroup, ...groups.slice(1)] as const },
          ledger,
          "ops.replayTest",
        );
      }

      const report: ReplayReport = { tested: ans.tested, notTested: ans.notTested, couldNotTest };

      return ans.notTested === 0 && couldNotTest.length === 0
        ? makeOutcome("REPLAY_CLEAN", { report }, ledger, "ops.replayTest")
        : makeOutcome("REPLAY_INCOMPLETE", { report }, ledger, "ops.replayTest");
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
      if (options.webUiHost === "TEST_RUNTIME") {
        return webUiRefusingTestRuntime();
      }

      return createWebUi(client, { allowCommands: webOptions.allowCommands });
    },
  };
}

export type RunFilter = RunFilterType;
