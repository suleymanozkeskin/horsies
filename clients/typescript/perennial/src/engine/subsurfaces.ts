// Sub-surfaces of Perennial: RunFilter, Schedules, Queues, Limits, Feed, WebUi, Ops,
// plus shared event/summary/lost-call wire conversion helpers.

import { checkSubject } from "../api/invalid_config.ts";
import {
  COMMAND_KEYS,
  ENDED_TASK_RUNS_KEYS,
  ENDED_WORKFLOW_RUNS_KEYS,
  OPEN_TASK_RUNS_KEYS,
  OPEN_WORKFLOW_RUNS_KEYS,
  QUARANTINED_RUNS_KEYS,
  requireKnownOptions,
  FEED_READ_KEYS,
  FEED_REGISTER_KEYS,
  LIMIT_RUNS_KEYS,
  PAGE_KEYS,
  REGISTERED_WORKFLOW_KEYS,
  REPLAY_TEST_KEYS,
  SCHEDULE_FIRE_KEYS,
  SCHEDULE_FIRES_KEYS,
  SET_MAX_OPEN_KEYS,
  unknownOption,
  WEB_UI_KEYS,
} from "./option_keys.ts";
import { SCHEDULE_WRITE_KEYS } from "./definition_keys.ts";
import { decodeEvent, isEventDecodeError } from "../_catalog/events.ts";
import type { EventWireValue } from "../_catalog/events.ts";
import { QuarantineReason as QuarantineReasonCatalog, RunEndKind as RunEndKindCatalog } from "../_catalog/catalog.ts";
import type { WireJson } from "../_catalog/wire_common.ts";
import { parseExactJson } from "../_catalog/wire_common.ts";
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
  decodeReadTaskPlacementAnswer,
  decodeRegisterFeedReaderAnswer,
  decodeRemoveScheduleAnswer,
  decodeReplayTestAnswer,
  decodeResumeQueueAnswer,
  decodeResumeScheduleAnswer,
  decodeRunTaskAloneAnswer,
  decodeSetMaxOpenAnswer,
  decodeShareTaskAgainAnswer,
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
  encodeReadTaskPlacement,
  encodeRegisterFeedReader,
  encodeRemoveSchedule,
  encodeReplayTest,
  encodeResumeQueue,
  encodeResumeSchedule,
  encodeRunTaskAlone,
  encodeSetMaxOpen,
  encodeShareTaskAgain,
  encodeUnregisterFeedReader,
} from "../_catalog/wire_ops.ts";
import type {
  ChangeScheduleReqRetention,
  ChangeScheduleReqTarget,
  CreateScheduleReqRetention,
  CreateScheduleReqTarget,
  ListLimitRunsReqKey,
  ListRunsReqFilter,
  ListRunsReqFilterOpenTaskRunsTarget,
  ListRunsReqFilterOpenWorkflowRunsTarget,
  ReadTaskPlacementAnsState,
  ReadTaskPlacementAnsStateRUNSALONECause,
  RegisterFeedReaderReqStart,
  RepeatAnsRepaired,
} from "../_catalog/wire_ops.ts";
import { getAddon, unwrapAsync, unwrapSync, wrapNativeCallback } from "./bridge.ts";
import type {
  NativeCoreClient,
  NativeNoticeAnswer,
  NativeNoticeInvocation,
  NativeSegmentLimit,
  NativeWebPage,
  NativeWebResponse,
} from "./bridge.ts";
import type {
  DefinitionsInternal,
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
  makeTaskRunRef,
  makeWorkflowRunIdFromUuid,
  makeWorkflowRunRef,
  taskRunIdToUuid,
  UTF8_ENCODER,
  workflowRunIdToUuid,
} from "./ids.ts";
import { makeOutcome } from "../api/outcomes.ts";
import type { LedgerSlot } from "../api/outcomes.ts";
import { firstRefusedArgument } from "./call_arguments.ts";
import type { CheckedArguments } from "./call_arguments.ts";
import { firstTextNotUtf8 } from "./text_utf8.ts";
import { PerennialDefect, isWireReason, makeInvalidCall, refusalFromWireMeta } from "./results.ts";
import type { WireRefusal } from "./results.ts";
import { encodeRefusalCode, encodeSchemaBytes } from "./schema.ts";
import { Duration, DurationNotWholeMicroseconds, waitBoundMicros, wholeMicrosOrRefusal } from "./units.ts";
import { convertDrainClock, convertFeedEventNotice, convertWorkflowRunNotice, microsToInstant, taskRunStatus, workflowRunStatus } from "./wire_convert.ts";
import { brand } from "./types.ts";
import { askVerdicts, headersByLowerName, servedHostsOf, webCallersOf } from "./web_access.ts";

export { convertWorkflowRunNotice } from "./wire_convert.ts";


import type {
  AnyRunRef,
  Applied,
  CheckProblemCode,
  ChildProcessFacts,
  ConfigProblem,
  CreatedByNoRun,
  Definitions,
  EventAtPosition,
  ExecutionKind,
  Feed,
  FeedEvent,
  FeedPosition,
  FeedStart,
  Fire,
  FireRefused,
  HealthCheck,
  RefusedHeldCallCount,
  RefusedHeldCalls,
  Limits,
  Ops,
  Page,
  PauseReason,
  Quarantine,
  OpenTaskRunState,
  OpenWorkflowRunState,
  QuarantineReason,
  Queues,
  CommandOptions,
  RunsAloneCause,
  Tasks,
  TaskState,
  QueueState,
  RegisteredWorkflow,
  ReplayCouldNotTestGroup,
  ReplayQuarantineGroup,
  ReplayReport,
  Retention,
  RunEndKind,
  RunFilter as RunFilterType,
  RunFilterApi,
  RunLimitState,
  RunPage,
  RunSummary,
  SchedulePattern,
  Schedules,
  ScheduleState,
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
  WorkflowRunEvent,
  WorkflowRunId,
  WorkflowRunRef,
  WorkflowRunStateCode,
  AlreadyInTargetState,
  Found,
  OutboxInstallOutcome,
  ReplayTestOutcome,
  WebAccess,
} from "./types.ts";
import { timeToMicros } from "./value_kinds.ts";
import type { Instant } from "./value_kinds.ts";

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
        throw new PerennialDefect(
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
        throw new PerennialDefect(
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
      );
    case "graph":
      if (ans.run.kind !== "workflow") {
        throw new PerennialDefect(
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
      );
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

  throw new PerennialDefect("wire.feedPosition", `core returned unparseable feed position ${JSON.stringify(text)}`);
}

export function parseWorkerIdTrusted(text: string): WorkerId {
  const parsed = WorkerIdValue.parse(text);

  if (parsed.kind === "OK") {
    return parsed.value;
  }

  throw new PerennialDefect("wire.workerId", `core returned unparseable worker id ${JSON.stringify(text)}`);
}

// =============================================================================
// Exhaustive event decoders (_catalog/events.ts -> types.ts FeedEvent/WorkflowRunEvent)
// =============================================================================

/** Decode a raw wire JSON notice (from `read_feed`) into a v9 `FeedEvent`. */
export function decodeFeedEventRaw(rawWire: WireJson): FeedEvent {
  const decoded = decodeEvent(/* SAFETY: runtime check and wire contract guarantee this narrowed type. */ rawWire as unknown as EventWireValue);

  if (isEventDecodeError(decoded)) {
    throw new PerennialDefect("events.decode", `malformed wire event: ${JSON.stringify(decoded)}`);
  }

  return convertFeedEventNotice(decoded.event);
}

/** Decode a JSON string (from `onNotice` / child host) into a v9 `FeedEvent`. */
export function decodeFeedEventJson(rawJson: string): FeedEvent {
  let parsed: WireJson;

  try {
    parsed = parseExactJson(rawJson);
  } catch (err) {
    throw new PerennialDefect(
      "events.decode",
      `invalid notice JSON: ${err instanceof Error ? err.message : String(err)}`,
    );
  }

  return decodeFeedEventRaw(parsed);
}

/** Gives the event `eventJson` to a notice handler of the program (`app.ops.onNotice`). A handler that throws, and an
 * `async` handler whose promise rejects, is a failure of the handler: the core counts it and logs it, and the handler
 * takes its next event. */
export async function runNoticeHandler(handler: (event: FeedEvent) => void | Promise<void>, eventJson: string): Promise<NativeNoticeAnswer> {
  try {
    // The type of a handler of the program takes an `async` function too: its promise is a part of the call.
    await handler(decodeFeedEventJson(eventJson));

    return { ok: true };
  } catch (cause) {
    return { ok: false, message: cause instanceof Error ? cause.message : String(cause) };
  }
}

/** Decode a raw wire JSON notice (from `read_history`) into a v9 `WorkflowRunEvent`. */
export function decodeWorkflowRunEventRaw(rawWire: WireJson): WorkflowRunEvent {
  const decoded = decodeEvent(/* SAFETY: runtime check and wire contract guarantee this narrowed type. */ rawWire as unknown as EventWireValue);

  if (isEventDecodeError(decoded) || decoded.event.tag !== "WorkflowRun") {
    throw new PerennialDefect(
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
  readonly form: "TASK" | "DURABLE_FUNCTION" | "GRAPH";
  readonly name: string;
  readonly pauseReason: PauseReason | null;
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

/** One run of a list. The core gives the form of the run, so the list also shows a run whose workflow this build does
 * not register. */
function decodeRunSummary(item: WireRunSummaryLike): RunSummary {
  let quarantine: Quarantine | undefined;

  if (item.quarantine !== null) {
    quarantine = {
      id: makeQuarantineIdFromParts(
        item.quarantine.id,
        item.run.kind === "workflow" ? item.run.id : undefined,
      ),
      reason: item.quarantine.reason,
      detail: item.quarantine.detail,
      since: microsToInstant(item.quarantine.since),
    };
  }

  if (item.run.kind === "task" && item.state.kind === "task") {
    return {
      kind: "TASK",
      runId: makeTaskRunIdFromUuid(item.run.id),
      form: "TASK",
      name: item.name,
      state: taskRunStatus(item.state.state, item.end ?? undefined, "ops.listRuns"),
      sentAt: microsToInstant(item.sentAt),
    };
  }

  if (item.run.kind !== "workflow" || item.state.kind !== "workflow" || item.workflowVersion === null || item.form === "TASK") {
    throw new PerennialDefect("ops.listRuns", "the core listed a run whose kind, form, state and version do not agree");
  }

  return {
    kind: "WORKFLOW",
    runId: makeWorkflowRunIdFromUuid(item.run.id),
    form: item.form,
    name: item.name,
    workflowVersion: item.workflowVersion,
    state: workflowRunStatus(
      item.state.state,
      { end: item.end ?? undefined, pauseReason: item.pauseReason ?? undefined, quarantine },
      "ops.listRuns",
    ),
    sentAt: microsToInstant(item.sentAt),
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
    return makeOutcome("APPLIED", { appliedAt: microsToInstant(ans.appliedAt) }, ledger, "command");
  }

  return makeOutcome("ALREADY_IN_TARGET_STATE", {}, ledger, "command");
}

/** The outcome of a change or a removal of a schedule that the core answered. It always writes, so there is no answer for
 * a schedule that is in its state already. */
function scheduleChangedOutcome(ans: { readonly appliedAt: number }, ledger: LedgerSlot): Applied {
  return makeOutcome("APPLIED", { appliedAt: microsToInstant(ans.appliedAt) }, ledger, "command");
}

/** The outcome kind of a call of a surface that the core refused. */
export type SurfaceNotKind =
  | "NOT_APPLIED"
  | "SCHEDULE_NOT_CREATED"
  | "NOT_FIRED"
  | "NOT_READ"
  | "READER_NOT_REGISTERED"
  | "READER_NOT_REMOVED"
  | "NOT_CHECKED"
  | "NOT_TESTED"
  | "OUTBOX_NOT_INSTALLED";

/** The outcome kind of a write of a surface whose reply was lost. */
export type SurfaceMaybeKind =
  | "MAYBE_APPLIED"
  | "MAYBE_SCHEDULE_CREATED"
  | "MAYBE_FIRED"
  | "MAYBE_READER_REGISTERED"
  | "MAYBE_READER_REMOVED"
  | "MAYBE_ACKNOWLEDGED";

/**
 * The expected `LostReply.retry` value for a subsurface `MAYBE_...` outcome.
 * Commands and schedule create/fire use `OutcomeUnknownReadsTheState` (`SAME_CALL_READS_THE_STATE`);
 * feed writes use `OutcomeUnknownCallAgain` (`SAME_CALL_AGAIN`).
 */
function expectedMaybeRetry(maybeKind: SurfaceMaybeKind): "SAME_CALL_READS_THE_STATE" | "SAME_CALL_AGAIN" {
  switch (maybeKind) {
    case "MAYBE_APPLIED":
    case "MAYBE_SCHEDULE_CREATED":
    case "MAYBE_FIRED":
      return "SAME_CALL_READS_THE_STATE";
    case "MAYBE_READER_REGISTERED":
    case "MAYBE_READER_REMOVED":
    case "MAYBE_ACKNOWLEDGED":
      return "SAME_CALL_AGAIN";
  }
}

/**
 * The outcome of a call that the core refused or whose reply was lost. `notKind` is the `NOT_...` kind of the call and
 * `maybeKind` its `MAYBE_...` kind (`undefined`: the call writes nothing, so it has none). A lost reply must carry
 * the exact retry value the core sends for that outcome; any other value is a defect.
 * A wire answer that v10 gives no outcome (a key conflict, a defect code) is a defect of the client.
 */
export function failedOutcome(
  refusal: WireRefusal,
  notKind: SurfaceNotKind,
  maybeKind: SurfaceMaybeKind | undefined,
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
        throw new PerennialDefect(subject, `the core answered ${refusal.kind}, which this call has no outcome for`);
    }
  }

  if (refusal.kind === "LOST_REPLY") {
    if (maybeKind === undefined) {
      throw new PerennialDefect(subject, "the core lost the reply of a call that writes nothing");
    }

    const expected = expectedMaybeRetry(maybeKind);

    if (refusal.retry !== expected) {
      throw new PerennialDefect(
        subject,
        `expected a lost reply with retry ${expected} for ${maybeKind}, got ${refusal.retry}`,
      );
    }

    // SAFETY: the kind and the reason field are those of the `MAYBE_...` outcome of this call.
    return makeOutcome(maybeKind, { reason: refusal }, ledger, subject) as never;
  }

  // SAFETY: the remaining wire refusals are v10 reasons of the call.
  return makeOutcome(notKind, { reason: refusal }, ledger, subject) as never;
}

/** The command outcome of a core answer, for the commands of `app.ts` that still build their result themselves. */
export function convertCommandApplied(ans: WireCommandAppliedAns): Applied | AlreadyInTargetState {
  return appliedOutcome(ans, undefined);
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
    throw new PerennialDefect("RunFilter", "expected a RunFilter constructed with RunFilter.*");
  }

  return internal._wireFilter;
}

/** The name of the task or the workflow whose runs the filter asks for, or `undefined` for a filter that has no name. */
function targetNameOf(filter: ListRunsReqFilter): string | undefined {
  switch (filter.kind) {
    case "open_task_runs":
    case "ended_task_runs":
    case "open_workflow_runs":
    case "ended_workflow_runs":
    case "quarantined_workflow_runs":
      return "name" in filter.target ? filter.target.name : undefined;
    case "children_of":
    case "steps_of":
    case "reruns_of":
      return undefined;
  }
}

function toTaskTarget(
  task: TaskDefinition<unknown, unknown, unknown> | string | undefined,
): ListRunsReqFilterOpenTaskRunsTarget {
  if (task === undefined) {
    return { kind: "every_task" };
  }

  return { kind: "task", name: typeof task === "string" ? task : task.name };
}

function toWorkflowTarget(
  workflow: WorkflowDefinition<unknown, unknown, unknown> | string | undefined,
): ListRunsReqFilterOpenWorkflowRunsTarget {
  if (workflow === undefined) {
    return { kind: "every_workflow" };
  }

  if (typeof workflow === "string") {
    return { kind: "all_versions", name: workflow };
  }

  return { kind: "one_version", name: workflow.name, version: workflow.version };
}

/** The time bound of a run list on the wire: `null` for no bound. */
function toBefore(before: Date | Instant | undefined): number | null {
  return before === undefined ? null : timeToMicros(before);
}

const EVERY_OPEN_TASK_STATE: readonly OpenTaskRunState[] = [
  "WAITING",
  "WAITS_FOR_WORKFLOW_RUN",
  "CLAIMED",
  "RUNNING",
  "CANCELLING",
];

const EVERY_OPEN_WORKFLOW_STATE: readonly OpenWorkflowRunState[] = ["ACTIVE", "PAUSED", "ENDING"];
const EVERY_END: readonly RunEndKind[] = Object.values(RunEndKindCatalog);
const EVERY_QUARANTINE_REASON: readonly QuarantineReason[] = Object.values(QuarantineReasonCatalog);

/** The ends of a run that did not complete: `FAILED`, `CANCELLED` and `DEADLINE_PASSED`. */
export const NOT_COMPLETED_ENDS: readonly ["FAILED", "CANCELLED", "DEADLINE_PASSED"] = Object.freeze(["FAILED", "CANCELLED", "DEADLINE_PASSED"] as const);

export const RunFilter: RunFilterApi = Object.freeze({
  openTaskRuns(options?: {
    readonly task?: TaskDefinition<unknown, unknown, unknown> | string | undefined;
    readonly states?: readonly [OpenTaskRunState, ...OpenTaskRunState[]] | undefined;
    readonly before?: Date | Instant | undefined;
  }): RunFilterType {
    requireKnownOptions("RunFilter.openTaskRuns", options, OPEN_TASK_RUNS_KEYS);

    return makeRunFilter({
      kind: "open_task_runs",
      target: toTaskTarget(options?.task),
      states: [...(options?.states ?? EVERY_OPEN_TASK_STATE)],
      before: toBefore(options?.before),
    });
  },

  endedTaskRuns(options?: {
    readonly task?: TaskDefinition<unknown, unknown, unknown> | string | undefined;
    readonly ends?: readonly [RunEndKind, ...RunEndKind[]] | undefined;
    readonly before?: Date | Instant | undefined;
  }): RunFilterType {
    requireKnownOptions("RunFilter.endedTaskRuns", options, ENDED_TASK_RUNS_KEYS);

    return makeRunFilter({
      kind: "ended_task_runs",
      target: toTaskTarget(options?.task),
      ends: [...(options?.ends ?? EVERY_END)],
      before: toBefore(options?.before),
    });
  },

  openWorkflowRuns(options?: {
    readonly workflow?: WorkflowDefinition<unknown, unknown, unknown> | string | undefined;
    readonly states?: readonly [OpenWorkflowRunState, ...OpenWorkflowRunState[]] | undefined;
    readonly before?: Date | Instant | undefined;
  }): RunFilterType {
    requireKnownOptions("RunFilter.openWorkflowRuns", options, OPEN_WORKFLOW_RUNS_KEYS);

    return makeRunFilter({
      kind: "open_workflow_runs",
      target: toWorkflowTarget(options?.workflow),
      states: [...(options?.states ?? EVERY_OPEN_WORKFLOW_STATE)],
      before: toBefore(options?.before),
    });
  },

  endedWorkflowRuns(options: {
    readonly children: "INCLUDED" | "LEFT_OUT";
    readonly workflow?: WorkflowDefinition<unknown, unknown, unknown> | string | undefined;
    readonly ends?: readonly [RunEndKind, ...RunEndKind[]] | undefined;
    readonly before?: Date | Instant | undefined;
  }): RunFilterType {
    requireKnownOptions("RunFilter.endedWorkflowRuns", options, ENDED_WORKFLOW_RUNS_KEYS);

    return makeRunFilter({
      kind: "ended_workflow_runs",
      target: toWorkflowTarget(options.workflow),
      ends: [...(options.ends ?? EVERY_END)],
      children: options.children,
      before: toBefore(options.before),
    });
  },

  quarantinedWorkflowRuns(options?: {
    readonly workflow?: WorkflowDefinition<unknown, unknown, unknown> | string | undefined;
    readonly reasons?: readonly [QuarantineReason, ...QuarantineReason[]] | undefined;
    readonly before?: Date | Instant | undefined;
  }): RunFilterType {
    requireKnownOptions("RunFilter.quarantinedWorkflowRuns", options, QUARANTINED_RUNS_KEYS);

    return makeRunFilter({
      kind: "quarantined_workflow_runs",
      target: toWorkflowTarget(options?.workflow),
      reasons: [...(options?.reasons ?? EVERY_QUARANTINE_REASON)],
      before: toBefore(options?.before),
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
): (CreateScheduleReqRetention & ChangeScheduleReqRetention) | null {
  if (ret === undefined) {
    return null;
  }

  if (ret._kind === "FOREVER") {
    return { kind: "forever" };
  }

  if (ret._days === undefined) {
    throw new PerennialDefect("schedule.retention", "a retention of kind PERIOD has no number of days");
  }

  return { kind: "days", count: ret._days };
}

function parseSchedulePatternDoc(pattern: SchedulePattern): WireJson {
  // SAFETY: runtime check and wire contract guarantee this narrowed type.
  const internal = pattern as unknown as Partial<SchedulePatternInternal>;

  if (typeof internal._patternJson !== "string") {
    throw new PerennialDefect("SchedulePattern", "expected a SchedulePattern constructed with SchedulePattern.*");
  }

  // SAFETY: runtime check or wire JSON boundary guarantees an object/JSON value here.
  return JSON.parse(internal._patternJson) as WireJson;
}

/** The keys, the texts and the counts of a schedule that a call checks before it is built. */
function scheduleArguments(declaration: {
  readonly name: string;
  readonly reason: string;
  readonly timezone: string;
  readonly catchUp: number;
  readonly priority?: number | undefined;
  readonly retention?: Retention | undefined;
}, known: Readonly<Record<string, true>>): CheckedArguments {
  // SAFETY: a retention is made by `Retention`, which builds a `RetentionInternal`.
  const retention = declaration.retention as RetentionInternal | undefined;

  return {
    options: { given: declaration, known },
    texts: { name: declaration.name, reason: declaration.reason, timezone: declaration.timezone },
    counts: { catchUp: declaration.catchUp, priority: declaration.priority, retention: retention?._days },
  };
}

export function createSchedules(
  client: NativeCoreClient,
  _options: { readonly valueCodec?: ValueCodec | undefined },
  ledger: LedgerSlot,
): Schedules {
  return {
    async create(declaration) {
      const refused = firstRefusedArgument(scheduleArguments(declaration, SCHEDULE_WRITE_KEYS));

      if (refused !== undefined) {
        return failedOutcome(
          makeInvalidCall(refused.code, "CREATE_SCHEDULE", refused.message, refused.field),
          "SCHEDULE_NOT_CREATED",
          "MAYBE_SCHEDULE_CREATED",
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
        "SCHEDULE_NOT_CREATED",
          {
            reason: makeInvalidCall(
              encodeRefusalCode(encodedInput.error, "INPUT_REFUSED"),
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

      const startWithinMicros =
        declaration.startWithin === undefined ? null : wholeMicrosOrRefusal(declaration.startWithin, "startWithin");

      if (startWithinMicros instanceof DurationNotWholeMicroseconds) {
        // SAFETY: the outcome is the one that the call names in the public type.
        return makeOutcome(
          "SCHEDULE_NOT_CREATED",
          { reason: makeInvalidCall("DURATION_NOT_WHOLE_MICROSECONDS", "CREATE_SCHEDULE", startWithinMicros.message, startWithinMicros.field) },
          ledger,
          "schedules.create",
        ) as never;
      }

      const explicit =
        /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ declaration.retention as RetentionInternal | undefined;

      // Absent: the target's explicit retention. An unset target retention stays for the core to resolve.
      const ret = explicit ?? target._retention;

      const wireTarget: CreateScheduleReqTarget =
        target.kind === "TASK"
          ? {
              kind: "task",
              name: target.name,
              priority: declaration.priority ?? null,
              deadlineAfter: startWithinMicros,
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
        return failedOutcome(decodeWireRefusal(reply.meta), "SCHEDULE_NOT_CREATED", "MAYBE_SCHEDULE_CREATED", ledger, "schedules.create");
      }

      const ans = decodeCreateScheduleAnswer(reply.meta, reply.values);

      switch (ans.kind) {
        case "created":
          return makeOutcome(
            "SCHEDULE_CREATED",
            { name: declaration.name, firstFireAt: microsToInstant(ans.firstFireAt) },
            ledger,
            "schedules.create",
          );
        case "already_created":
          return makeOutcome(
            "SCHEDULE_ALREADY_CREATED",
            {
              name: declaration.name,
              ...(ans.nextFireAt !== null ? { nextFireAt: microsToInstant(ans.nextFireAt) } : {}),
            },
            ledger,
            "schedules.create",
          );
      }
    },

    async change(declaration) {
      const refused = firstRefusedArgument(scheduleArguments(declaration, SCHEDULE_WRITE_KEYS));

      if (refused !== undefined) {
        return failedOutcome(
          makeInvalidCall(refused.code, "CHANGE_SCHEDULE", refused.message, refused.field),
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
              encodeRefusalCode(encodedInput.error, "INPUT_REFUSED"),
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

      const startWithinMicros =
        declaration.startWithin === undefined ? null : wholeMicrosOrRefusal(declaration.startWithin, "startWithin");

      if (startWithinMicros instanceof DurationNotWholeMicroseconds) {
        // SAFETY: the outcome is the one that the call names in the public type.
        return makeOutcome(
          "NOT_APPLIED",
          { reason: makeInvalidCall("DURATION_NOT_WHOLE_MICROSECONDS", "CHANGE_SCHEDULE", startWithinMicros.message, startWithinMicros.field) },
          ledger,
          "schedules.change",
        ) as never;
      }

      const explicit =
        /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ declaration.retention as RetentionInternal | undefined;

      // Absent: the target's explicit retention. An unset target retention stays for the core to resolve.
      const ret = explicit ?? target._retention;

      const wireTarget: ChangeScheduleReqTarget =
        target.kind === "TASK"
          ? {
              kind: "task",
              name: target.name,
              priority: declaration.priority ?? null,
              deadlineAfter: startWithinMicros,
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

      return scheduleChangedOutcome(decodeChangeScheduleAnswer(reply.meta, reply.values), ledger);
    },

    async remove(name, options) {
      const unknown = unknownOption(options, COMMAND_KEYS);

      if (unknown !== undefined) {
        return failedOutcome(
          makeInvalidCall(unknown.code, "REMOVE_SCHEDULE", unknown.message, unknown.field),
          "NOT_APPLIED",
          "MAYBE_APPLIED",
          ledger,
          "schedules.remove",
        );
      }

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

      return scheduleChangedOutcome(decodeRemoveScheduleAnswer(reply.meta, reply.values), ledger);
    },

    async pause(name, options) {
      const unknown = unknownOption(options, COMMAND_KEYS);

      if (unknown !== undefined) {
        return failedOutcome(
          makeInvalidCall(unknown.code, "PAUSE_SCHEDULE", unknown.message, unknown.field),
          "NOT_APPLIED",
          "MAYBE_APPLIED",
          ledger,
          "schedules.pause",
        );
      }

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
      const unknown = unknownOption(options, COMMAND_KEYS);

      if (unknown !== undefined) {
        return failedOutcome(
          makeInvalidCall(unknown.code, "RESUME_SCHEDULE", unknown.message, unknown.field),
          "NOT_APPLIED",
          "MAYBE_APPLIED",
          ledger,
          "schedules.resume",
        );
      }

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
      const askedTime = timeToMicros(options.fireTime);

      const refused = firstRefusedArgument({
        options: { given: options, known: SCHEDULE_FIRE_KEYS },
        texts: { name, reason: options.reason },
        times: { fireTime: askedTime },
      });

      if (refused !== undefined) {
        return failedOutcome(
          makeInvalidCall(refused.code, "FIRE_SCHEDULE", refused.message, refused.field),
          "NOT_FIRED",
          "MAYBE_FIRED",
          ledger,
          "schedules.fire",
        );
      }

      const call = encodeFireSchedule({
        name,
        fireTime: askedTime,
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

      const fireTime = microsToInstant(ans.fireTime);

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
        ...(ans.nextFireAt !== null ? { nextFireAt: microsToInstant(ans.nextFireAt) } : {}),
      };

      return foundOutcome(state, ledger);
    },

    async fires(name, options) {
      const fromAt = options.from !== undefined ? timeToMicros(options.from) : null;
      const toAt = options.to !== undefined ? timeToMicros(options.to) : null;

      const refused = firstRefusedArgument({
        options: { given: options, known: SCHEDULE_FIRES_KEYS },
        texts: { name },
        counts: { pageSize: options.pageSize },
        times: { from: fromAt, to: toAt },
      });

      if (refused !== undefined) {
        return failedOutcome(
          makeInvalidCall(refused.code, "SCHEDULE_FIRES", refused.message, refused.field),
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
        fromAt,
        toAt,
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
        const fireTime = microsToInstant(entry.fireTime);
        const k = entry.kind;

        if (k.kind === "fired_task_run") {
          return {
            kind: "FIRED_RUN",
            fireTime,
            runId: makeTaskRunIdFromUuid(k.taskRunId),
            skippedBefore: k.skippedBefore,
          };
        }

        if (k.kind === "fired_workflow_run") {
          return {
            kind: "FIRED_RUN",
            fireTime,
            runId: makeWorkflowRunIdFromUuid(k.workflowRunId),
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

export function createQueues(client: NativeCoreClient, ledger: LedgerSlot): Queues {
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
      const unknown = unknownOption(options, COMMAND_KEYS);

      if (unknown !== undefined) {
        return failedOutcome(
          makeInvalidCall(unknown.code, "PAUSE_QUEUE", unknown.message, unknown.field),
          "NOT_APPLIED",
          "MAYBE_APPLIED",
          ledger,
          "queues.pause",
        );
      }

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
      const unknown = unknownOption(options, COMMAND_KEYS);

      if (unknown !== undefined) {
        return failedOutcome(
          makeInvalidCall(unknown.code, "RESUME_QUEUE", unknown.message, unknown.field),
          "NOT_APPLIED",
          "MAYBE_APPLIED",
          ledger,
          "queues.resume",
        );
      }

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
// Tasks
// =============================================================================

/** The refusal of a command on a task whose options or texts are not right; `undefined`: the core can read them. */
function refusedTaskCommand(call: "RUN_TASK_ALONE" | "SHARE_TASK_AGAIN", name: string, options: CommandOptions) {
  const unknown = unknownOption(options, COMMAND_KEYS);

  if (unknown !== undefined) {
    return makeInvalidCall(unknown.code, call, unknown.message, unknown.field);
  }

  const notUtf8 = firstTextNotUtf8({ name, reason: options.reason });

  return notUtf8 === undefined ? undefined : makeInvalidCall("TEXT_NOT_UTF8", call, notUtf8.message, notUtf8.field);
}

function runsAloneCauseOf(cause: ReadTaskPlacementAnsStateRUNSALONECause): RunsAloneCause {
  switch (cause.code) {
    case "CRASHED_ALONE":
    case "BLOCKED_EVENT_LOOP":
    case "STUCK":
    case "PASSED_MEMORY_LIMIT_ALONE":
      return { kind: cause.code, runId: makeTaskRunIdFromUuid(cause.taskRun) };
    case "SET_BY_OPERATOR":
      return { kind: "SET_BY_OPERATOR", reason: cause.reason };
  }
}

function taskStateOf(state: ReadTaskPlacementAnsState): TaskState {
  switch (state.code) {
    case "SHARES_PROCESS":
      return { kind: "SHARES_PROCESS" };
    case "ON_TEST":
      return { kind: "ON_TEST", runsLeft: Number(state.runsLeft), since: microsToInstant(state.since) };
    case "RUNS_ALONE":
      return {
        kind: "RUNS_ALONE",
        cause: runsAloneCauseOf(state.cause),
        since: microsToInstant(state.since),
        runsWithoutCrash: Number(state.runsWithoutCrash),
      };
  }
}

export function createTasks(client: NativeCoreClient, ledger: LedgerSlot): Tasks {
  return {
    async state(name) {
      const notUtf8 = firstTextNotUtf8({ name });

      if (notUtf8 !== undefined) {
        const refused = makeInvalidCall("TEXT_NOT_UTF8", "TASK_STATE", notUtf8.message, notUtf8.field);

        return failedOutcome(refused, "NOT_READ", undefined, ledger, "tasks.state");
      }

      const call = encodeReadTaskPlacement({ name });
      const reply = await unwrapAsync("tasks.state", () => client.runWire(call.meta, call.values));

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return failedOutcome(decodeWireRefusal(reply.meta), "NOT_READ", undefined, ledger, "tasks.state");
      }

      return foundOutcome(taskStateOf(decodeReadTaskPlacementAnswer(reply.meta, reply.values).state), ledger);
    },

    async runAlone(name, options) {
      const refused = refusedTaskCommand("RUN_TASK_ALONE", name, options);

      if (refused !== undefined) {
        return failedOutcome(refused, "NOT_APPLIED", "MAYBE_APPLIED", ledger, "tasks.runAlone");
      }

      const call = encodeRunTaskAlone({ name, reason: options.reason });
      const reply = await unwrapAsync("tasks.runAlone", () => client.runWire(call.meta, call.values));

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return failedOutcome(decodeWireRefusal(reply.meta), "NOT_APPLIED", "MAYBE_APPLIED", ledger, "tasks.runAlone");
      }

      return appliedOutcome(decodeRunTaskAloneAnswer(reply.meta, reply.values), ledger);
    },

    async shareAgain(name, options) {
      const refused = refusedTaskCommand("SHARE_TASK_AGAIN", name, options);

      if (refused !== undefined) {
        return failedOutcome(refused, "NOT_APPLIED", "MAYBE_APPLIED", ledger, "tasks.shareAgain");
      }

      const call = encodeShareTaskAgain({ name, reason: options.reason });
      const reply = await unwrapAsync("tasks.shareAgain", () => client.runWire(call.meta, call.values));

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return failedOutcome(decodeWireRefusal(reply.meta), "NOT_APPLIED", "MAYBE_APPLIED", ledger, "tasks.shareAgain");
      }

      return appliedOutcome(decodeShareTaskAgainAnswer(reply.meta, reply.values), ledger);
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

/** The limits of the app; `ledger` is the body ledger of an app inside a body (`undefined` outside a body). */
export function createLimits(client: NativeCoreClient, ledger: LedgerSlot): Limits {
  return {
    async setMaxOpen(name, options) {
      const refused = firstRefusedArgument({
        options: { given: options, known: SET_MAX_OPEN_KEYS },
        texts: { name, reason: options.reason },
        counts: { maxOpen: options.maxOpen },
      });

      if (refused !== undefined) {
        return failedOutcome(
          makeInvalidCall(refused.code, "SET_MAX_OPEN", refused.message, refused.field),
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
      const refused = firstRefusedArgument({
        options: { given: options, known: LIMIT_RUNS_KEYS },
        texts: { name, key: typeof options.key === "string" ? options.key : undefined },
        counts: { pageSize: options.pageSize },
      });

      if (refused !== undefined) {
        return failedOutcome(
          makeInvalidCall(refused.code, "LIMIT_RUNS", refused.message, refused.field),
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
      const items: RunSummary[] = ans.runs.map((r) => decodeRunSummary(r.summary));

      const page: RunPage = {
        items,
        ...(ans.next !== null ? { nextPage: makePageCursor(ans.next) } : {}),
        position: parseFeedPositionTrusted(ans.position),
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

export function createFeed(client: NativeCoreClient, ledger: LedgerSlot): Feed {
  return {
    async register(name, options) {
      const unknown = unknownOption(options, FEED_REGISTER_KEYS);

      if (unknown !== undefined) {
        return failedOutcome(
          makeInvalidCall(unknown.code, "REGISTER_FEED_READER", unknown.message, unknown.field),
          "READER_NOT_REGISTERED",
          "MAYBE_READER_REGISTERED",
          ledger,
          "feed.register",
        );
      }

      const notUtf8 = firstTextNotUtf8({ name });

      if (notUtf8 !== undefined) {
        return failedOutcome(
          makeInvalidCall("TEXT_NOT_UTF8", "REGISTER_FEED_READER", notUtf8.message, notUtf8.field),
          "READER_NOT_REGISTERED",
          "MAYBE_READER_REGISTERED",
          ledger,
          "feed.register",
        );
      }

      const maxLag = wholeMicrosOrRefusal(options.maxLag, "maxLag");

      if (maxLag instanceof DurationNotWholeMicroseconds) {
        return failedOutcome(
          makeInvalidCall("DURATION_NOT_WHOLE_MICROSECONDS", "REGISTER_FEED_READER", maxLag.message, maxLag.field),
          "READER_NOT_REGISTERED",
          "MAYBE_READER_REGISTERED",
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
        return failedOutcome(decodeWireRefusal(reply.meta), "READER_NOT_REGISTERED", "MAYBE_READER_REGISTERED", ledger, "feed.register");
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
          "READER_NOT_REMOVED",
          "MAYBE_READER_REMOVED",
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
        return failedOutcome(decodeWireRefusal(reply.meta), "READER_NOT_REMOVED", "MAYBE_READER_REMOVED", ledger, "feed.unregister");
      }

      const ans = decodeUnregisterFeedReaderAnswer(reply.meta, reply.values);

      return ans.alreadyAbsent
        ? makeOutcome("READER_ALREADY_ABSENT", {}, ledger, "feed.unregister")
        : makeOutcome("READER_REMOVED", {}, ledger, "feed.unregister");
    },

    async acknowledgeAndRead(name, options) {
      const unknown = unknownOption(options, FEED_READ_KEYS);

      if (unknown !== undefined) {
        return failedOutcome(
          makeInvalidCall(unknown.code, "READ_FEED", unknown.message, unknown.field),
          "NOT_READ",
          "MAYBE_ACKNOWLEDGED",
          ledger,
          "feed.acknowledgeAndRead",
        );
      }

      const notUtf8 = firstTextNotUtf8({ name });

      if (notUtf8 !== undefined) {
        return failedOutcome(
          makeInvalidCall("TEXT_NOT_UTF8", "READ_FEED", notUtf8.message, notUtf8.field),
          "NOT_READ",
          "MAYBE_ACKNOWLEDGED",
          ledger,
          "feed.acknowledgeAndRead",
        );
      }

      const maxWait = waitBoundMicros(options.maxWait);

      const call = encodeReadFeed({
        name,
        after: options.acknowledgeTo.toText(),
        maxWait,
      });

      const reply = await unwrapAsync("feed.acknowledgeAndRead", () =>
        client.runWire(call.meta, call.values),
      );

      if (!reply.answered) {
        // SAFETY: core refusal envelope narrows to the declared refusal union for this operation.
        return failedOutcome(decodeWireRefusal(reply.meta), "NOT_READ", "MAYBE_ACKNOWLEDGED", ledger, "feed.acknowledgeAndRead");
      }

      const ans = decodeReadFeedAnswer(reply.meta, reply.values);

      if (ans.kind === "empty") {
        return makeOutcome(
          "FEED_EMPTY",
          { position: parseFeedPositionTrusted(ans.position) },
          ledger,
          "feed.acknowledgeAndRead",
        );
      }

      const events: EventAtPosition<FeedEvent>[] = ans.events.map((item) => ({
        event: decodeFeedEventRaw(item.notice),
        position: parseFeedPositionTrusted(item.position),
        at: microsToInstant(item.at),
      }));

      return makeOutcome(
        "FEED_WINDOW",
        { events, lastPosition: parseFeedPositionTrusted(ans.lastPosition) },
        ledger,
        "feed.acknowledgeAndRead",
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

/** The declared step limit of each durable function version of `definitions`. */
function segmentLimitsOf(definitions: Definitions): readonly NativeSegmentLimit[] {
  // SAFETY: a `Definitions` value is built by this package with its internal fields.
  const internal = definitions as DefinitionsInternal;
  const limits: NativeSegmentLimit[] = [];

  for (const workflow of internal._workflows) {
    if (workflow._kind === "DURABLE_FUNCTION") {
      // SAFETY: the definition of a workflow of the kind `DURABLE_FUNCTION` is a durable function definition.
      const durable = workflow._definition as DurableFunctionDefinitionInternal<unknown, unknown, unknown>;

      limits.push({ name: durable.name, version: durable.version, stepLimit: durable._maxStepsPerSegment });
    }
  }

  return limits;
}

/** The answer of the core as the server sends it. The values of a repeated header are joined. Pure. */
function webResponseOf(resp: NativeWebResponse): Awaited<ReturnType<WebUi["handle"]>> {
  const outHeaders = new Map<string, string>();

  for (const h of resp.headers) {
    const existing = outHeaders.get(h.name);

    outHeaders.set(h.name, existing !== undefined ? `${existing}, ${h.value}` : h.value);
  }

  return { status: resp.status, headers: outHeaders, body: resp.body };
}

/** The base path of a web UI that the server mounts at its root: a request that gives no base path. */
const BASE_PATH_OF_THE_ROOT = "";

export function createWebUi(
  client: NativeCoreClient,
  options: {
    readonly access: WebAccess;
    readonly allowCommands: boolean;
    readonly page: NativeWebPage;
    readonly definitions: Definitions;
  },
): WebUi {
  const callers = webCallersOf(options.access);

  const handler = unwrapSync("createWebHandler", () =>
    getAddon().createWebHandler(client, servedHostsOf(callers), options.allowCommands, options.page, segmentLimitsOf(options.definitions)),
  );

  const ownHeaders = unwrapSync("CoreWebHandler.headersOfOwnAnswers", () => handler.headersOfOwnAnswers()).map(
    ({ name, value }): [string, string] => [name, value],
  );

  const maxBodyBytes = unwrapSync("CoreWebHandler.maxRequestBodyBytes", () =>
    handler.maxRequestBodyBytes(),
  );

  return {
    async handle(request) {
      if (request.body.byteLength > maxBodyBytes) {
        return {
          status: 413,
          headers: new Map<string, string>([["content-type", "text/plain; charset=utf-8"], ...ownHeaders]),
          body: UTF8_ENCODER.encode("request body too large"),
        };
      }

      const queryIdx = request.path.indexOf("?");
      const fullPath = queryIdx >= 0 ? request.path.slice(0, queryIdx) : request.path;
      const rawQuery = queryIdx >= 0 ? request.path.slice(queryIdx + 1) : null;

      const basePath = request.basePath === undefined ? BASE_PATH_OF_THE_ROOT : request.basePath;
      const path = unwrapSync("CoreWebHandler.pathBelowMount", () => handler.pathBelowMount(fullPath, basePath));

      const access = unwrapSync("CoreWebHandler.routeAccess", () =>
        handler.routeAccess(request.method, path),
      );

      const headers = headersByLowerName(request.headers);
      const asked = await askVerdicts(callers, access.kind, options.allowCommands, { method: request.method, path, headers });

      if (asked.kind === "ERR") {
        const { cause } = asked.error;

        return webResponseOf(await unwrapAsync("CoreWebHandler.answerToAFailedRule", () => handler.answerToAFailedRule(cause)));
      }

      const verdicts = asked.value;

      const intentHeader = headers.get("x-perennial-intent");
      const contentType = headers.get("content-type");
      // An HTTP/2 server of Node gives the host as `:authority`.
      const host = headers.get("host") ?? headers.get(":authority");

      const resp = await unwrapAsync("CoreWebHandler.handle", () =>
        handler.handle({
          method: request.method,
          path,
          ...(rawQuery !== null ? { rawQuery } : {}),
          ...(intentHeader !== undefined ? { intentHeader } : {}),
          ...(contentType !== undefined ? { contentType } : {}),
          ...(host !== undefined ? { host } : {}),
          body: request.body,
          basePath,
          viewVerdict: verdicts.view,
          actVerdict: verdicts.act,
        }),
      );

      return webResponseOf(resp);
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

export function createOps(
  client: NativeCoreClient,
  _definitions: Definitions,
  options: {
    readonly valueCodec?: ValueCodec | undefined;
    readonly replayTestFn?:
      | ((maxRuns: number) => Promise<ReplayTestOutcome>)
      | undefined;
    readonly onNoticeRegister?: ((name: string, handler: (event: FeedEvent) => void) => void) | undefined;
  },
  ledger: LedgerSlot,
): Ops {
  let noticeCount = 0;

  return {
    async listRuns(filter, pageOptions) {
      const wireFilter = extractWireFilter(filter);

      const refused = firstRefusedArgument({
        options: { given: pageOptions, known: PAGE_KEYS },
        texts: { filter: targetNameOf(wireFilter) },
        counts: { pageSize: pageOptions.pageSize },
        times: { filter: "before" in wireFilter ? wireFilter.before : undefined },
      });

      if (refused !== undefined) {
        return failedOutcome(
          makeInvalidCall(refused.code, "LIST_RUNS", refused.message, refused.field),
          "NOT_READ",
          undefined,
          ledger,
          "ops.listRuns",
        );
      }

      const call = encodeListRuns({
        filter: wireFilter,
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
      const items: RunSummary[] = ans.items.map((item) => decodeRunSummary(item));

      const page: RunPage = {
        items,
        ...(ans.nextPage !== null ? { nextPage: makePageCursor(ans.nextPage) } : {}),
        position: parseFeedPositionTrusted(ans.position),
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
            execution: cp.mode,
            state: cp.state,
            occupants: cp.occupants,
            stuck: cp.stuckOccupants,
            drain: convertDrainClock(cp.drain),
          }));

          const facts: WorkerFacts = {
            kind: "WORKER_FACTS",
            id: parseWorkerIdTrusted(w.id),
            profile: s.profile,
            state: convertWorkerStateCode(w.state),
            lastBeatAt: microsToInstant(w.lastBeatAt),
            hostname: s.hostname,
            pid: s.pid,
            startedAt: microsToInstant(w.startedAt),
            snapshotAt: microsToInstant(s.snapshotAt),
            ...(s.memoryBytes !== null ? { memoryBytes: Number(s.memoryBytes) } : {}),
            ...(s.childrenMemoryBytes !== null
              ? { childrenMemoryBytes: Number(s.childrenMemoryBytes) }
              : {}),
            ...(s.cpuMillicores !== null ? { cpuMillicores: s.cpuMillicores } : {}),
            ...(s.childrenCpuMillicores !== null
              ? { childrenCpuMillicores: s.childrenCpuMillicores }
              : {}),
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
            appDatabasesWithoutListen: s.appDatabasesWithoutListen.map((database) => ({
              name: database.name,
              since: microsToInstant(database.since),
            })),
          };

          return facts;
        }

        const w2 = item.worker;

        const without: WorkerWithoutSnapshot = {
          kind: "WORKER_WITHOUT_SNAPSHOT",
          id: parseWorkerIdTrusted(w2.id),
          state: convertWorkerStateCode(w2.state),
          startedAt: microsToInstant(w2.startedAt),
          lastBeatAt: microsToInstant(w2.lastBeatAt),
        };

        return without;
      });

      const checks: HealthCheck[] = ans.checks.map((c) => ({
        name: c.name,
        status: c.status,
        detail: c.detail,
      }));

      const refusedHeldCalls: RefusedHeldCalls = {
        window: Duration.microseconds(Number(ans.refusedHeldCalls.window)),
        // SAFETY: the core gives a code of the three closed sets only.
        byCode: ans.refusedHeldCalls.byCode.map((one) => ({ code: one.code as RefusedHeldCallCount["code"], calls: Number(one.calls) })),
      };

      return foundOutcome({ workers, checks, refusedHeldCalls }, ledger);
    },

    async drainWorker(worker, drainOptions) {
      const refused = firstRefusedArgument({
        options: { given: drainOptions, known: COMMAND_KEYS },
        texts: { reason: drainOptions.reason },
      });

      if (refused !== undefined) {
        return failedOutcome(
          makeInvalidCall(refused.code, "DRAIN_WORKER", refused.message, refused.field),
          "NOT_APPLIED",
          "MAYBE_APPLIED",
          ledger,
          "ops.drainWorker",
        );
      }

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
      const refused = firstRefusedArgument({
        options: { given: wfOptions, known: REGISTERED_WORKFLOW_KEYS },
        texts: { name },
        counts: { version: wfOptions?.version },
      });

      if (refused !== undefined) {
        return failedOutcome(
          makeInvalidCall(refused.code, "REGISTERED_WORKFLOW", refused.message, refused.field),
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
          registeredAt: microsToInstant(v.registeredAt),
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

      return foundOutcome(microsToInstant(us), ledger);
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
        return makeOutcome(
          "LIVE_CHECK_PASSED",
          { installation: ans.installation, shortSamples: ans.shortSamples },
          ledger,
          "ops.checkLive",
        );
      }

      const problems: ConfigProblem[] = ans.problems.map((p) => ({
        severity: p.severity,
        code: /* SAFETY: runtime check and wire contract guarantee this narrowed type. */ p.code as CheckProblemCode,
        subject: checkSubject(p.subject),
        detail: p.detail,
        location:
          p.location.kind === "AT_SOURCE"
            ? { file: p.location.file, line: p.location.line, column: p.location.column }
            : { cause: p.location.cause },
      }));

      if (problems.length === 0) {
        throw new PerennialDefect("ops.checkLive", "the core answered problems and listed none");
      }

      return makeOutcome(
        "LIVE_CHECK_REPORT",
        {
          problems: problems.filter((found) => found.severity === "PROBLEM"),
          findings: problems.filter((found) => found.severity === "FINDING"),
          installation: ans.installation,
          shortSamples: ans.shortSamples,
        },
        ledger,
        "ops.checkLive",
      );
    },

    async installOutbox(database): Promise<OutboxInstallOutcome> {
      const refused = firstRefusedArgument({ texts: { database } });

      if (refused !== undefined) {
        return failedOutcome(
          makeInvalidCall(refused.code, "INSTALL_OUTBOX", refused.message, refused.field),
          "OUTBOX_NOT_INSTALLED",
          undefined,
          ledger,
          "ops.installOutbox",
        );
      }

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
      const refused = firstRefusedArgument({
        options: { given: replayOptions, known: REPLAY_TEST_KEYS },
        counts: { maxRuns: replayOptions.maxRuns },
      });

      if (refused !== undefined) {
        return failedOutcome(
          makeInvalidCall(refused.code, "REPLAY_TEST", refused.message, refused.field),
          "NOT_TESTED",
          undefined,
          ledger,
          "ops.replayTest",
        );
      }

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
      const report: ReplayReport = { tested: ans.tested, notTested: ans.notTested, couldNotTest };

      if (firstGroup !== undefined) {
        return makeOutcome(
          "REPLAY_FOUND_PROBLEMS",
          { groups: [firstGroup, ...groups.slice(1)] as const, report },
          ledger,
          "ops.replayTest",
        );
      }

      return ans.notTested === 0 && couldNotTest.length === 0
        ? makeOutcome("REPLAY_CLEAN", { report }, ledger, "ops.replayTest")
        : makeOutcome("REPLAY_INCOMPLETE", { report }, ledger, "ops.replayTest");
    },

    onNotice(handler) {
      if (noticeCount >= MAX_NOTICE_HANDLERS) {
        throw new PerennialDefect(
          "ops.onNotice",
          `notice handler limit reached (maximum ${MAX_NOTICE_HANDLERS})`,
        );
      }

      const name = `notice_handler_${noticeCount + 1}`;

      const wrapped = wrapNativeCallback<NativeNoticeInvocation, NativeNoticeAnswer>((inv) =>
        runNoticeHandler(handler, inv.eventJson),
      );

      unwrapSync("ops.onNotice", () => client.registerNoticeHandler(name, wrapped));
      noticeCount += 1;
      options.onNoticeRegister?.(name, handler);
    },

    webUi(webOptions) {
      const unknown = unknownOption(webOptions, WEB_UI_KEYS);

      if (unknown !== undefined) {
        // `webUi` has no refusal outcome.
        throw new PerennialDefect("ops.webUi", unknown.message);
      }

      return createWebUi(client, {
        access: webOptions.access,
        allowCommands: webOptions.allowCommands,
        page: {
          ...(webOptions.traceLink !== undefined ? { traceLink: webOptions.traceLink.toText() } : {}),
          ...(webOptions.styleSheetUrl !== undefined ? { styleSheetUrl: webOptions.styleSheetUrl } : {}),
        },
        definitions: _definitions,
      });
    },
  };
}

export type RunFilter = RunFilterType;
