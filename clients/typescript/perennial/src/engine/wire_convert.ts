// Shared bidirectional conversions between generated `_catalog/*` wire DTOs
// and the frozen v9 TypeScript public types.

import { decodeEvent, isEventDecodeError } from "../_catalog/events.ts";
import { parseExactJson } from "../_catalog/wire_common.ts";
import type {
  AnyEvent as WireEvent,
  CommandNotice,
  EndRequestReasonNotice,
  EventWireValue,
  FailureNotice,
  FeedEventNotice,
  HeldCallDefinitionNotice,
  HeldCallRunNotice,
  TaskPlacementChangeNotice,
  OriginNotice,
  RunRefNotice,
  StepKindNotice,
  TaskEndCauseNotice,
  TaskRunNotice,
  WorkflowEndCauseNotice,
  WorkflowRunNotice,
} from "../_catalog/events.ts";
import type {
  ReadHealthAnsWorkersWorkersItemReportedWorkerSnapshotChildProcessesItemDrain as WireDrainClock,
  ReadTaskStateAns,
  ReadTaskStateAnsRunOrigin,
  ReadWorkflowStateAns,
  ReadWorkflowStateAnsRunOrigin,
} from "../_catalog/wire_ops.ts";
import {
  makeFeedPosition,
  makeQuarantineIdFromParts,
  makeTaskRunIdFromUuid,
  makeTaskRunIdFromWire,
  makeChildProcessIncidentId,
  makeWorkerId,
  makeWorkflowRunIdFromUuid,
  makeWorkflowRunIdFromWire,
} from "./ids.ts";
import { PerennialDefect } from "./results.ts";
import { Instant } from "./value_kinds.ts";
import type {
  BuiltInCode,
  CallName,
  CancelCause,
  DeadlineCause,
  DeclaredErrorCode,
  DrainClock,
  DroppedByRetention,
  EndRequestReasonErased,
  FeedEvent,
  HeldCallDefinition,
  HeldCallRun,
  TaskPlacementChangedEvent,
  Origin,
  RunEndKind,
  StepKind,
  StoppedAtStopRequest,
  SuspectGroup,
  PauseReason,
  Quarantine,
  TaskRunId,
  TaskRunQueue,
  TaskRunFacts,
  TaskRunStateCode,
  TaskRunState,
  WorkflowRunStateCode,
  WorkflowRunState,
  ValueErased,
  WorkflowFailureCause,
  WorkflowRunEvent,
  WorkflowRunId,
  WorkflowRunFacts,
} from "./types.ts";

/** The drain clock of a child process, from its wire form: each wire kind is its own public kind. */
export function convertDrainClock(drain: WireDrainClock): DrainClock {
  switch (drain.kind) {
    case "no_drain_clock":
      return { kind: "NO_DRAIN_CLOCK" };
    case "running":
      return {
        kind: "RUNNING",
        startedAt: microsToInstant(drain.startedAt),
        deadline: microsToInstant(drain.deadline),
      };
  }
}

/** The instant of a time that the core gave, in whole microseconds since the epoch. */
export function microsToInstant(us: number): Instant {
  if (!Number.isSafeInteger(us)) {
    throw new PerennialDefect("wire.timestamp", `core fact broken: expected whole microseconds in the safe integer range, got ${String(us)}`);
  }

  return Instant.fromEpochMicroseconds(BigInt(us));
}

/** The instant of a time of an event, in nanoseconds since the epoch. The core writes whole microseconds. */
export function nanosToInstant(ns: bigint): Instant {
  return Instant.fromEpochMicroseconds(ns / 1_000n);
}

function originField(obj: Readonly<Record<string, unknown>>, field: string, kind: string): unknown {
  if (!(field in obj) || obj[field] === null || obj[field] === undefined) {
    throw new PerennialDefect("wire.origin", `core fact missing: the origin ${kind} names no ${field}`);
  }

  return obj[field];
}

function originText(obj: Readonly<Record<string, unknown>>, field: string, kind: string): string {
  const value = originField(obj, field, kind);

  if (typeof value !== "string") {
    throw new PerennialDefect("wire.origin", `core fact broken: the field ${field} of the origin ${kind} is not text`);
  }

  return value;
}

function originStep(obj: Readonly<Record<string, unknown>>, kind: string): number | undefined {
  if (!("step" in obj)) {
    throw new PerennialDefect("wire.origin", `core fact missing: the origin ${kind} names no step field (a number or null)`);
  }

  const step = obj["step"];

  if (step === null) {
    return undefined;
  }

  if (typeof step !== "number") {
    throw new PerennialDefect("wire.origin", `core fact broken: the step of the origin ${kind} is not a number or null`);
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
        throw new PerennialDefect("wire.origin", `core fact broken: the field fire_time_us of the origin ${kind} is not a number`);
      }

      return { kind: "SCHEDULED_FIRE", schedule: originText(obj, "schedule", kind), fireTime: microsToInstant(fireTimeUs) };
    }

    case "SENT_BY_RUN": {
      const runId = originText(obj, "run_id", kind);
      const runKind = originText(obj, "run_kind", kind);
      const step = originStep(obj, kind);
      let run: TaskRunId | WorkflowRunId;

      switch (runKind) {
        case "TASK":
          run = makeTaskRunIdFromWire(runId);
          break;
        case "WORKFLOW":
          run = makeWorkflowRunIdFromWire(runId);
          break;
        default:
          throw new PerennialDefect("wire.origin", `core fact broken: the field run_kind of the origin ${kind} is ${JSON.stringify(runKind)}, which is neither TASK nor WORKFLOW`);
      }

      return step === undefined ? { kind: "SENT_BY_RUN", runId: run } : { kind: "SENT_BY_RUN", runId: run, step };
    }

    case "RERUN_OF": {
      const sourceId = originText(obj, "source_id", kind);
      const sourceKind = originText(obj, "source_kind", kind);
      let source: TaskRunId | WorkflowRunId;

      switch (sourceKind) {
        case "TASK":
          source = makeTaskRunIdFromWire(sourceId);
          break;
        case "WORKFLOW":
          source = makeWorkflowRunIdFromWire(sourceId);
          break;
        default:
          throw new PerennialDefect("wire.origin", `core fact broken: the field source_kind of the origin ${kind} is ${JSON.stringify(sourceKind)}, which is neither TASK nor WORKFLOW`);
      }

      return { kind: "RERUN_OF", source };
    }

    case "END_HOOK_OF": {
      const run = makeWorkflowRunIdFromWire(originText(obj, "run_id", kind));
      const step = originStep(obj, kind);

      return step === undefined ? { kind: "END_HOOK_OF", runId: run } : { kind: "END_HOOK_OF", runId: run, step };
    }

    default:
      throw new PerennialDefect("wire.origin", `core fact broken: the origin kind ${kind} is none of the five origins`);
  }
}

// ---- Run state wire answers ----

function erasedIdempotencyKey(call: CallName): ValueErased {
  return {
    kind: "VALUE_ERASED",
    code: "VALUE_ERASED",
    retry: "NEVER",
    subject: { call },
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
        fireTime: microsToInstant(origin.fireTime),
      };
    case "sent_by_run": {
      const run =
        origin.run.kind === "task"
          ? makeTaskRunIdFromUuid(origin.run.id)
          : makeWorkflowRunIdFromUuid(origin.run.id);

      return origin.step !== null
        ? { kind: "SENT_BY_RUN", runId: run, step: origin.step }
        : { kind: "SENT_BY_RUN", runId: run };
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
        ? { kind: "END_HOOK_OF", runId: run, step: origin.step }
        : { kind: "END_HOOK_OF", runId: run };
    }
  }
}

/** The state of a task run as a status: open with its state code, or ended with its end. */
export function taskRunStatus(code: TaskRunStateCode, end: RunEndKind | undefined, subject: string): TaskRunState {
  if (code !== "ENDED") {
    return { kind: "OPEN", code, text: `OPEN ${code}` };
  }

  if (end === undefined) {
    throw new PerennialDefect(subject, "the core read an ended task run and named no end");
  }

  return { kind: "ENDED", end, text: `ENDED ${end}` };
}

/** Where a task run waits: a queue by name, or the wake-up of its workflow run (an inline or a database step). */
export function taskRunQueue(
  queue:
    | { readonly kind: "named"; readonly name: string }
    | { readonly kind: "inline_step" }
    | { readonly kind: "database_step" },
): TaskRunQueue {
  switch (queue.kind) {
    case "named":
      return { kind: "ON_QUEUE", name: queue.name };
    case "inline_step":
      return { kind: "INLINE_STEP_RUN" };
    case "database_step":
      return { kind: "DATABASE_STEP_RUN" };
  }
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
): WorkflowRunState {
  const missing = (what: string): PerennialDefect =>
    new PerennialDefect(subject, `the core read a workflow run in ${code} and named no ${what}`);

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
export function decodeTaskRunFacts(ans: ReadTaskStateAns): TaskRunFacts {
  const run = ans.run;
  const state = ans.state.kind === "live" ? ans.state.facts.stateCode : "ENDED";
  const end = ans.state.kind === "ended" ? ans.state.end.outcome : undefined;

  const idempotencyKey =
    run.idempotencyKey === null
      ? undefined
      : run.idempotencyKey.kind === "decoded"
        ? run.idempotencyKey.text
        : erasedIdempotencyKey("STATE");

  return {
    state: taskRunStatus(state, end, "state"),
    taskName: run.taskName,
    queue: taskRunQueue(run.queue),
    origin: convertOpsOrigin(run.origin),
    sentAt: microsToInstant(run.sentAt),
    dueAt: microsToInstant(run.dueAt),
    ...(run.deadline !== null ? { startBy: microsToInstant(run.deadline) } : {}),
    ...(idempotencyKey !== undefined ? { idempotencyKey } : {}),
    operationKey: run.operationKey,
    priority: run.priority,
    limitPlace: ans.limitPlace,
    ...(run.traceId !== null ? { traceId: run.traceId } : {}),
  };
}

/** Decode a workflow run state wire answer (plain read or durable read) into the public state. */
export function decodeWorkflowRunFacts(ans: ReadWorkflowStateAns, call: CallName): WorkflowRunFacts {
  const run = ans.run;

  const idempotencyKey =
    run.idempotencyKey === null
      ? undefined
      : run.idempotencyKey.kind === "decoded"
        ? run.idempotencyKey.text
        : erasedIdempotencyKey(call);

  const quarantine =
    run.quarantine !== null
      ? {
          id: makeQuarantineIdFromParts(run.quarantine.id, run.workflowRunId),
          reason: run.quarantine.reason,
          detail: run.quarantine.detail,
          since: microsToInstant(run.quarantine.since),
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
    startedAt: microsToInstant(run.startedAt),
    dueAt: microsToInstant(run.dueAt),
    ...(run.deadline !== null ? { deadline: microsToInstant(run.deadline) } : {}),
    limitPlace: run.limitPlace,
    ...(idempotencyKey !== undefined ? { idempotencyKey } : {}),
    ...(run.endRequestedAt !== null ? { endRequestedAt: microsToInstant(run.endRequestedAt) } : {}),
    ...(run.endWindowEndsAt !== null ? { endWindowEndsAt: microsToInstant(run.endWindowEndsAt) } : {}),
    ...(run.pendingVersion !== null ? { pendingVersionMove: run.pendingVersion } : {}),
    ...(run.traceId !== null ? { traceId: run.traceId } : {}),
  };
}

// ---- Wire event notice conversions ----

function convertRunRefNotice(ref: RunRefNotice): TaskRunId | WorkflowRunId {
  switch (ref.tag) {
    case "Task":
      return makeTaskRunIdFromUuid(ref.id);
    case "Workflow":
      return makeWorkflowRunIdFromUuid(ref.id);
    default:
      throw new PerennialDefect("wire.runRef", `core fact unknown: a run reference has tag ${JSON.stringify(ref)}`);
  }
}

function convertOriginNotice(origin: OriginNotice): Origin {
  switch (origin.tag) {
    case "SentByCaller":
      return { kind: "SENT_BY_CALLER" };
    case "ScheduledFire":
      return {
        kind: "SCHEDULED_FIRE",
        schedule: origin.schedule,
        fireTime: nanosToInstant(origin.fireTime),
      };
    case "SentByRun": {
      const run = convertRunRefNotice(origin.run);

      return origin.step.tag === "Present"
        ? { kind: "SENT_BY_RUN", runId: run, step: origin.step.value }
        : { kind: "SENT_BY_RUN", runId: run };
    }

    case "RerunOf":
      return {
        kind: "RERUN_OF",
        source: convertRunRefNotice(origin.source),
      };
    case "EndHookOf": {
      const run = makeWorkflowRunIdFromUuid(origin.run);

      return origin.step.tag === "Present"
        ? { kind: "END_HOOK_OF", runId: run, step: origin.step.value }
        : { kind: "END_HOOK_OF", runId: run };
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
  switch (notice.tag) {
    case "BuiltIn":
      return notice.code;
    case "DeclaredError":
      return { kind: "DECLARED_ERROR_CODE", code: notice.code };
    default:
      throw new PerennialDefect("wire.failure", `core fact unknown: a failure notice has tag ${JSON.stringify(notice)}`);
  }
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

/** The reason of an end request: its text, or the mark of a reason that the value codec of the app erased. */
function endRequestReasonOf(reason: EndRequestReasonNotice): string | EndRequestReasonErased {
  switch (reason.tag) {
    case "Given":
      return reason.value;
    case "Erased":
      return Object.freeze({ kind: "END_REQUEST_REASON_ERASED" as const });
  }
}

function unexpectedEndCause(subject: string, end: RunEndKind, tag: string): never {
  throw new PerennialDefect(subject, `core fact broken: the end ${end} carries the cause tag ${JSON.stringify(tag)}, which that end does not take`);
}

export function convertTaskEndFacts(
  end: RunEndKind,
  cause: TaskEndCauseNotice,
):
  | { readonly end: "COMPLETED" }
  | { readonly end: "FAILED"; readonly cause: BuiltInCode | DeclaredErrorCode }
  | { readonly end: "CANCELLED"; readonly cause: CancelCause | StoppedAtStopRequest }
  | { readonly end: "DEADLINE_PASSED"; readonly cause: DeadlineCause } {
  switch (cause.tag) {
    case "NoCause":
      if (end !== "COMPLETED") {
        return unexpectedEndCause("wire.taskEnd", end, cause.tag);
      }

      return { end: "COMPLETED" };
    case "DeclaredError":
      if (end !== "FAILED") {
        return unexpectedEndCause("wire.taskEnd", end, cause.tag);
      }

      return { end: "FAILED", cause: { kind: "DECLARED_ERROR_CODE", code: cause.code } };
    case "BuiltIn":
      if (end !== "FAILED") {
        return unexpectedEndCause("wire.taskEnd", end, cause.tag);
      }

      return { end: "FAILED", cause: cause.code };
    case "Cancel":
      if (end !== "CANCELLED") {
        return unexpectedEndCause("wire.taskEnd", end, cause.tag);
      }

      return { end: "CANCELLED", cause: cause.cause };
    case "StoppedAtStopRequest":
      if (end !== "CANCELLED") {
        return unexpectedEndCause("wire.taskEnd", end, cause.tag);
      }

      return { end: "CANCELLED", cause: { kind: "STOPPED_AT_STOP_REQUEST" } };
    case "Deadline":
      if (end !== "DEADLINE_PASSED") {
        return unexpectedEndCause("wire.taskEnd", end, cause.tag);
      }

      return { end: "DEADLINE_PASSED", cause: cause.cause };
    default:
      throw new PerennialDefect("wire.taskEnd", "core fact broken: an end notice carries a cause tag that the catalog does not name");
  }
}

export function convertWorkflowEndFacts(
  end: RunEndKind,
  cause: WorkflowEndCauseNotice,
):
  | { readonly end: "COMPLETED" }
  | { readonly end: "FAILED"; readonly cause: BuiltInCode | WorkflowFailureCause | DeclaredErrorCode }
  | { readonly end: "CANCELLED"; readonly cause: CancelCause }
  | { readonly end: "DEADLINE_PASSED"; readonly cause: DeadlineCause } {
  switch (cause.tag) {
    case "NoCause":
      if (end !== "COMPLETED") {
        return unexpectedEndCause("wire.workflowEnd", end, cause.tag);
      }

      return { end: "COMPLETED" };
    case "DeclaredError":
      if (end !== "FAILED") {
        return unexpectedEndCause("wire.workflowEnd", end, cause.tag);
      }

      return { end: "FAILED", cause: { kind: "DECLARED_ERROR_CODE", code: cause.code } };
    case "BuiltIn":
      if (end !== "FAILED") {
        return unexpectedEndCause("wire.workflowEnd", end, cause.tag);
      }

      return { end: "FAILED", cause: cause.code };
    case "WorkflowFailure":
      if (end !== "FAILED") {
        return unexpectedEndCause("wire.workflowEnd", end, cause.tag);
      }

      return { end: "FAILED", cause: cause.cause };
    case "Cancel":
      if (end !== "CANCELLED") {
        return unexpectedEndCause("wire.workflowEnd", end, cause.tag);
      }

      return { end: "CANCELLED", cause: cause.cause };
    case "Deadline":
      if (end !== "DEADLINE_PASSED") {
        return unexpectedEndCause("wire.workflowEnd", end, cause.tag);
      }

      return { end: "DEADLINE_PASSED", cause: cause.cause };
    default:
      throw new PerennialDefect("wire.workflowEnd", "core fact broken: an end notice carries a cause tag that the catalog does not name");
  }
}

export function convertTaskRunNotice(notice: TaskRunNotice): FeedEvent {
  const run = makeTaskRunIdFromUuid(notice.run);

  switch (notice.tag) {
    case "Sent":
      return {
        kind: "TASK_RUN_SENT_EVENT",
        runId: run,
        taskName: notice.taskName,
        origin: convertOriginNotice(notice.origin),
      };
    case "Ended":
      return {
        kind: "TASK_RUN_ENDED_EVENT",
        runId: run,
        ended: convertTaskEndFacts(notice.end, notice.cause),
      };
    case "AttemptSuperseded":
      return {
        kind: "ATTEMPT_SUPERSEDED_EVENT",
        runId: run,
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
        runId: run,
        workflowName: notice.workflowName,
        workflowVersion: notice.workflowVersion,
        origin: convertOriginNotice(notice.origin),
      };
    case "Ended":
      return {
        kind: "WORKFLOW_RUN_ENDED_EVENT",
        runId: run,
        ended: convertWorkflowEndFacts(notice.end, notice.cause),
      };
    case "SignalAccepted":
      return {
        kind: "SIGNAL_ACCEPTED_EVENT",
        runId: run,
        signal: notice.signal,
        delivery: notice.delivery,
      };
    case "SignalConsumed":
      return {
        kind: "SIGNAL_CONSUMED_EVENT",
        runId: run,
        signal: notice.signal,
        step: notice.step,
      };
    case "SignalNotConsumedAtEnd":
      return {
        kind: "SIGNAL_NOT_CONSUMED_AT_END_EVENT",
        runId: run,
        signal: notice.signal,
      };
    case "WakeUpEnded":
      return {
        kind: "WAKE_UP_ENDED_EVENT",
        runId: run,
        beganAt: nanosToInstant(notice.beganAt),
        endedAt: nanosToInstant(notice.endedAt),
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
        runId: run,
        state: notice.state,
        cause: notice.cause,
      };
    case "Quarantined":
      return {
        kind: "WORKFLOW_RUN_QUARANTINED_EVENT",
        runId: run,
        quarantineId: makeQuarantineIdFromParts(notice.quarantineSeq, notice.run),
        reason: notice.reason,
        since: nanosToInstant(notice.since),
      };
    case "CommandApplied": {
      const issuedBy = convertCommandIssuer(notice.command);

      return {
        kind: "COMMAND_APPLIED_EVENT",
        runId: run,
        command: notice.action,
        ...(notice.reason.tag === "Present" ? { reason: notice.reason.value } : {}),
        ...(issuedBy !== undefined ? { issuedBy } : {}),
      };
    }

    case "EndRequested":
      return {
        kind: "END_REQUESTED_EVENT",
        runId: run,
        windowEndsAt: nanosToInstant(notice.windowEndsAt),
        reason: endRequestReasonOf(notice.reason),
      };
    case "EndHookNotStarted":
      return {
        kind: "END_HOOK_NOT_STARTED_EVENT",
        runId: run,
        ...(notice.step.tag === "Present" ? { step: notice.step.value } : {}),
        hook: notice.hook,
        code: notice.cause,
      };
    case "StepRecorded":
      return {
        kind: "STEP_RECORDED_EVENT",
        runId: run,
        step: notice.step,
        stepKind: convertStepKindNotice(notice.kind),
        state: notice.state,
      };
    case "ChildStepKeptRunning":
      return {
        kind: "CHILD_STEP_KEPT_RUNNING_EVENT",
        runId: run,
        step: notice.step,
        child: makeWorkflowRunIdFromUuid(notice.child),
      };
    case "DuplicateInboxItemDropped":
      return {
        kind: "DUPLICATE_INBOX_ITEM_DROPPED_EVENT",
        runId: run,
        itemKind: notice.itemKind,
      };
    case "VersionMoved":
      return {
        kind: "VERSION_MOVED_EVENT",
        runId: run,
        version: notice.version,
      };
    case "VersionMoveRefused":
      return {
        kind: "VERSION_MOVE_REFUSED_EVENT",
        runId: run,
        version: notice.version,
        detail: notice.detail,
      };
  }
}

export function convertFeedEventNotice(notice: FeedEventNotice): FeedEvent {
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
        incidentId: makeChildProcessIncidentId(notice.incidentId),
        worker: makeWorkerId(notice.workerId),
        execution: notice.executionMode,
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
          fireTime: nanosToInstant(notice.fireTime),
          code: notice.code,
          skippedBefore: notice.skippedBefore,
        },
      };
    case "HeldCallRefused":
      return {
        kind: "HELD_CALL_REFUSED_EVENT",
        callId: notice.call,
        verb: notice.verb,
        run: heldCallRunOf(notice.run),
        definition: heldCallDefinitionOf(notice.definition),
        ...(notice.item.tag === "Present" ? { item: notice.item.value } : {}),
        code: notice.refusal.code,
        refusedAt: nanosToInstant(notice.refusedAt),
      };
    case "TaskPlacementChanged":
      return { kind: "TASK_PLACEMENT_CHANGED_EVENT", task: notice.task, ...placementChangeOf(notice.change) };
  }
}

function placementChangeOf(change: TaskPlacementChangeNotice): Pick<TaskPlacementChangedEvent, "placement" | "cause"> {
  switch (change.tag) {
    case "CrashedAlone":
      return { placement: "RUNS_ALONE", cause: { kind: "CRASHED_ALONE", runId: makeTaskRunIdFromUuid(change.run) } };
    case "BlockedEventLoop":
      return { placement: "RUNS_ALONE", cause: { kind: "BLOCKED_EVENT_LOOP", runId: makeTaskRunIdFromUuid(change.run) } };
    case "Stuck":
      return { placement: "RUNS_ALONE", cause: { kind: "STUCK", runId: makeTaskRunIdFromUuid(change.run) } };
    case "PassedMemoryLimitAlone":
      return {
        placement: "RUNS_ALONE",
        cause: { kind: "PASSED_MEMORY_LIMIT_ALONE", runId: makeTaskRunIdFromUuid(change.run) },
      };
    case "SetAloneByOperator":
      return { placement: "RUNS_ALONE", cause: { kind: "SET_BY_OPERATOR", reason: change.reason } };
    case "RanWithoutCrash":
      return { placement: "SHARES_PROCESS", cause: { kind: "RAN_WITHOUT_CRASH" } };
    case "SharedAgainByOperator":
      return { placement: "SHARES_PROCESS", cause: { kind: "SET_BY_OPERATOR", reason: change.reason } };
  }
}

function heldCallRunOf(run: HeldCallRunNotice): HeldCallRun {
  switch (run.tag) {
    case "Run":
      return run.run.tag === "Task"
        ? { kind: "TASK_RUN", id: makeTaskRunIdFromUuid(run.run.id) }
        : { kind: "WORKFLOW_RUN", id: makeWorkflowRunIdFromUuid(run.run.id) };
    case "RunsOfBatch":
      return { kind: "RUNS_OF_BATCH" };
    case "NotReadable":
      return { kind: "CALL_NOT_READABLE" };
  }
}

function heldCallDefinitionOf(definition: HeldCallDefinitionNotice): HeldCallDefinition {
  switch (definition.tag) {
    case "Task":
      return { kind: "TASK", name: definition.name };
    case "Workflow":
      return { kind: "WORKFLOW", name: definition.name, version: definition.version };
    case "WorkflowOfAnyVersion":
      return { kind: "WORKFLOW_OF_ANY_VERSION", name: definition.name };
    case "NotRegistered":
      return { kind: "NOT_REGISTERED", name: definition.name };
    case "NotNamed":
      return { kind: "NOT_NAMED" };
    case "NotReadable":
      return { kind: "CALL_NOT_READABLE" };
  }
}

/** Decode a JSON-encoded wire event (from `onNotice` or `feed.acknowledgeAndRead`) into v9 `FeedEvent`. */
export function decodeFeedEventFromJson(jsonText: string): FeedEvent | null {
  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  const raw = parseExactJson(jsonText) as EventWireValue;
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
