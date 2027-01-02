// The runtime values of the public surface, paired with their type aliases from `./types.ts`. Most entries bind
// `../engine/*` implementations; `DatabaseStatementFailed` and helpers from `./outcomes.ts` fill out the rest.

import type * as T from "./types.ts";

/** A length of time in whole microseconds. A call refuses a value out of its bound (`INVALID_CALL`). The value holds
 * microseconds (every length of time is microseconds on the wire and in storage), so `Duration.microseconds` is one
 * more constructor. */
export type Duration = T.Duration;

/** An instant in whole microseconds since 1970-01-01T00:00:00Z, in the years 1 to 9999. A `Date` holds milliseconds,
 * so an `Instant` carries the microseconds that the stored form keeps. */
export type Instant = T.Instant;

/** The id of a task run. */
export type TaskRunId = T.TaskRunId;

/** The id of a workflow run: a durable-function run or a graph run. */
export type WorkflowRunId = T.WorkflowRunId;

/** The id of one quarantine of a run. A quarantine id never becomes current again. */
export type QuarantineId = T.QuarantineId;

export type WorkerId = T.WorkerId;

/** The id of one incident of a shared child process that died without a known culprit. */
export type ChildProcessIncidentId = T.ChildProcessIncidentId;

export type RanOnTestRuntime = T.RanOnTestRuntime;

/** The position of one event in the event feed. Save it and pass it back; never build it. */
export type FeedPosition = T.FeedPosition;

/** What a reader has seen of the state or a published value of a run; the next change wait starts after it. */
export type ChangeToken = T.ChangeToken;

/** Where the next page of a list starts. A cursor of another list refuses `CURSOR_OF_ANOTHER_LIST`. */
export type PageCursor = T.PageCursor;

/** The link of a trace id in a task detail of the web UI: an `http` or `https` URL with one `{trace_id}`, such as
 * `https://traces.example.com/trace/{trace_id}`. Another text refuses `TEXT_FORM_MALFORMED`. */
export type TraceLink = T.TraceLink;

/** A run of one task, with the types of its input, value and declared errors. Made by `task.ref(id)` or given by an
 * outcome. A call by this ref checks the task of the run (`RUN_OF_ANOTHER_DEFINITION`) and decodes its values. */
export type TaskRunRef<I, O, E> = T.TaskRunRef<I, O, E>;

/** A run of one durable function (name and version). `form` tells it apart from a graph run, so a call that takes
 * only a durable-function run (`requestEnd`, `moveToVersion`) refuses a graph run by type. */
export type DurableRunRef<I, O, E> = T.DurableRunRef<I, O, E>;

/** A run of one graph (name and version). A graph has no declared errors and takes no end request. */
export type GraphRunRef<I, O> = T.GraphRunRef<I, O>;

/** A stored held call read back by `HeldCall.parse`, with its values left encoded: the closed union of the held
 * verbs. Switch on `kind`; `app.heldAnswer` takes one verb, so narrow first. A rerun is one variant per
 * verb (its run is a task-run ref or a workflow-run ref), so there are twelve kinds; the Rust client splits them by
 * the form of the source run. */
export type HeldCall = T.HeldCall;

/** At most this many attempts and wake-ups of a queue, or of the cluster, are claimed or running at once. */
export type Cap = T.Cap;

/** When a pool closes a connection that no call takes: `IdleClose.after(wait)` or `IdleClose.NEVER`. */
export type IdleClose = T.IdleClose;

/** How much live output one attempt of a task stores: `OutputLimit.atMostBytes(limit)` or `OutputLimit.UNLIMITED`. The limit
 * counts the bytes of each chunk and 112 bytes for its row and index entry. The chunk that would pass it is not stored:
 * the output is cut there, and the body goes on. */
export type OutputLimit = T.OutputLimit;

/** The size limit of one stored value: an input, a result, a signal payload or a published value.
 * `StoredValueLimit.atMostBytes(limit)` or `StoredValueLimit.LARGEST_STORABLE`. A call above the limit is refused with
 * `VALUE_OVER_REGISTERED_LIMIT`, and a larger result ends the run with `RESULT_TOO_LARGE`. */
export type StoredValueLimit = T.StoredValueLimit;

/** Where runs wait to be claimed. `priority` 1 is the highest (1 to 100). `cap`: the most attempts and wake-ups of the
 * queue claimed or running at once (default `Cap.UNLIMITED`). */
export type Queue = T.Queue;

/** How long the record of an ended run is kept: whole days (1 to 18,250), or forever. A call can name only a retention
 * that a registered definition uses (`RETENTION_CLASS_NOT_REGISTERED`): Perennial keeps storage for those only. */
export type Retention = T.Retention;

/** A retry policy. `on` names declared errors of the task (checked by the type) and built-in codes
 * (`UNHANDLED_FAILED_OUTCOME` and `FAILED_OUTCOME_RETURNED` retry only when listed; `UNHANDLED_MAYBE_OUTCOME` never:
 * `on` takes a `RetryableBuiltInCode`). */
export type Retry<X extends T.AnyErrorDefinition> = T.Retry<X>;

/** Only the first attempt of a task run must begin by `time`: a `Duration` from the due time of the run, or that `Date` or
 * `Instant`. */
export type FirstAttempt = T.FirstAttempt;

/** Every attempt of a task run, retries too, must begin by `time`: a `Duration` from the due time of the run, or that
 * `Date` or `Instant`. */
export type EveryAttempt = T.EveryAttempt;

/** The latest time at which an attempt of a task run may begin. A workflow run has a `deadline`: its latest end. */
export type StartBy = T.StartBy;

/** The key of a keyed call. A key belongs to one definition name: the same text on two tasks or workflows is two keys.
 * While the run of the key is open, and for `keep` (>= 0) after its end (or forever with
 * `Once.forever`), the same request with the key gives that run (`ALREADY_SENT`, `ALREADY_STARTED`), and another request gives
 * `KEY_CONFLICT`. Key text: 1 to 255 bytes.
 * The window starts at each end of the run, also when the run failed. Inside it the same request starts no new run. */
export type Once = T.Once;

/** When a place of a run limit may be taken again, beyond the end of its holder. */
export type PlaceReuseDelay = T.PlaceReuseDelay;

/** A bound on the open runs that name this limit. `initialMaxOpen` (1 to 10,000) is the first value only; the live
 * value is in the database. `placeReuseDelay`: a place is free again at the end of the run, and not before this
 * delay passed (absent: at the end of the run). */
export type RunLimit = T.RunLimit;

/** The latest end of the runs of a workflow version: `RunDeadline.after(length)` or `RunDeadline.NO_DEADLINE`. A definition
 * gives it. A start takes only a length, or nothing for the deadline of the version. */
export type RunDeadline = T.RunDeadline;

/** A named change of the code of a durable function: `ctx.patchApplies(patch)` is true in runs that reach it after the
 * patch was deployed, false in older runs. */
export type Patch = T.Patch;

/** A task or a workflow that starts when a run or a step ends, with that end as its input `H` (`RunEndHookInput` of
 * the workflow, or `StepEndHookInput` of the step). It runs for every end. A hook whose target meets the depth limit
 * (> 32) or a full `REFUSE` run limit starts no run: the event `END_HOOK_NOT_STARTED_EVENT` records the cause. */
export type EndHook<H> = T.EndHook<H>;

/** When a schedule fires, in its time zone. */
export type SchedulePattern = T.SchedulePattern;

/** A schedule owned by code (in the `ScheduleSet` of `Definitions.schedules`): each registration writes it. */
export type Schedule = T.Schedule;

/** The code schedules that one service owns, under a name of its own (`name`: 1 to 255 bytes; at most 10,000
 * schedules). A worker that starts writes the schedules of its set, and deletes the schedules of the same set that the
 * set lists no more. It never touches a schedule of another set. A set with an empty list removes every schedule of the
 * set. A schedule name belongs to one set: a worker whose set lists a name of another set does not start
 * (`SCHEDULE_NAME_OWNED_BY_OTHER_SET`). */
export type ScheduleSet = T.ScheduleSet;

/** The registry of an app: every body (at most 10,000 `tasks` and 10,000 `workflows`), the code schedules, the
 * retention of a definition that names none (default `Retention.days(7)`), and the settings of the whole database.
 * A process that runs no body (an app with no `worker`, `check(definitions)`) can list a definition in place of its
 * implementation. An app with a `worker` and a `TestRuntime` refuse it (`IMPLEMENTATION_NOT_LISTED`).
 * Queues, run limits, signals and published values come from the definitions that name them.
 * - `schedules`: the code schedules of this app (absent: it owns none, and a worker deletes none).
 * - `cluster`: the settings of the whole database (absent: the defaults of `Cluster`).
 *
 * The workers of one database share one registry in the database. Each worker writes its definitions there at its
 * start, and the newest registration wins: the queue, the options and the retention of a task, and the cluster
 * settings, are those of the newest worker. */
export type Definitions = T.Definitions;

/** The filter of `ops.listRuns`: one list for each question. A `task` or a `workflow` is a definition or a registered
 * name. A workflow definition names one version, and a name names every version. States, ends or reasons that are absent
 * are every one; an empty list does not type-check. `before` holds only runs whose time is before that time: the time of
 * the id of an open run, the end of an ended run, and the start of the quarantine of a quarantined run. */
export type RunFilter = T.RunFilter;

/** Who reaches the web UI: `WebAccess.checkedBy(rule)` or `WebAccess.openToEveryCaller({ hosts })`. The page itself holds no
 * fact of a run, so each caller gets it; the rule decides about every read and every command. */
export type WebAccess = T.WebAccess;

/** The app (async only). Every call names its target first. A call of the app inside a worker child process is a
 * defect: code in a worker uses its own caller (`attempt.app`, the workflow context). It closes at the end of an
 * `await using` block. */
export type Perennial = T.Perennial;

/** The test runtime in the process, on a real PostgreSQL test database.
 * It starts no child process: a real crash, a kill at a timeout and a thread seat need a running worker. */
export type TestRuntime = T.TestRuntime;

import { Duration as engine_Duration } from "../engine/units.ts";
import { Instant as engine_Instant } from "../engine/value_kinds.ts";
import { ok as engine_ok } from "../engine/results.ts";
import { err as engine_err } from "../engine/results.ts";
import { PROCESS_LOSS_CODES as engine_PROCESS_LOSS_CODES } from "../engine/results.ts";
import { TIMEOUT_CODES as engine_TIMEOUT_CODES } from "../engine/results.ts";
import { TaskRunId as engine_TaskRunId } from "../engine/ids.ts";
import { WorkflowRunId as engine_WorkflowRunId } from "../engine/ids.ts";
import { QuarantineId as engine_QuarantineId } from "../engine/ids.ts";
import { ChildProcessIncidentId as engine_ChildProcessIncidentId } from "../engine/ids.ts";
import { WorkerId as engine_WorkerId } from "../engine/ids.ts";
import { FeedPosition as engine_FeedPosition } from "../engine/ids.ts";
import { ChangeToken as engine_ChangeToken } from "../engine/ids.ts";
import { PageCursor as engine_PageCursor } from "../engine/ids.ts";
import { TraceLink as engine_TraceLink } from "../engine/ids.ts";
import { TaskRunRef as engine_TaskRunRef } from "../engine/ids.ts";
import { HeldCall as engine_HeldCall } from "../engine/ids.ts";
import { Cap as engine_Cap } from "../engine/definitions.ts";
import { IdleClose as engine_IdleClose } from "../engine/definitions.ts";
import { OutputLimit as engine_OutputLimit } from "../engine/definitions.ts";
import { StoredValueLimit as engine_StoredValueLimit } from "../engine/definitions.ts";
import { PlaceReuseDelay as engine_PlaceReuseDelay } from "../engine/definitions.ts";
import { DEFAULT_QUEUE, Queue as engine_Queue } from "../engine/definitions.ts";
import { Retention as engine_Retention } from "../engine/definitions.ts";
import { SUPPORTED_EXECUTION_KINDS as engine_SUPPORTED_EXECUTION_KINDS } from "../engine/definitions.ts";
import { defineError as engine_defineError } from "../engine/definitions.ts";
import { Retry as engine_Retry } from "../engine/definitions.ts";
import { EveryAttempt as engine_EveryAttempt } from "../engine/definitions.ts";
import { FirstAttempt as engine_FirstAttempt } from "../engine/definitions.ts";
import { Once as engine_Once } from "../engine/definitions.ts";
import { definePublishedValue as engine_definePublishedValue } from "../engine/definitions.ts";
import { RunDeadline as engine_RunDeadline } from "../engine/definitions.ts";
import { RunLimit as engine_RunLimit } from "../engine/definitions.ts";
import { defineSignal as engine_defineSignal } from "../engine/definitions.ts";
import { EndRequest as engine_EndRequest } from "../engine/definitions.ts";
import { Patch as engine_Patch } from "../engine/definitions.ts";
import { EndHook as engine_EndHook } from "../engine/definitions.ts";
import { defineTask as engine_defineTask } from "../engine/definitions.ts";
import { defineDatabaseStepTask as engine_defineDatabaseStepTask } from "../engine/definitions.ts";
import { defineDurableFunction as engine_defineDurableFunction } from "../engine/definitions.ts";
import { defineGraph as engine_defineGraph } from "../engine/definitions.ts";
import { implement as engine_implement } from "../engine/definitions.ts";
import { configureLogging as engine_configureLogging } from "../engine/logging.ts";
import { SchedulePattern as engine_SchedulePattern } from "../engine/definitions.ts";
import { Schedule as engine_Schedule } from "../engine/definitions.ts";
import { ScheduleSet as engine_ScheduleSet } from "../engine/definitions.ts";
import { Definitions as engine_Definitions } from "../engine/definitions.ts";
import { ChangeOf as engine_ChangeOf } from "../engine/context.ts";
import { AllOf as engine_AllOf } from "../engine/graph.ts";
import { AnyOf as engine_AnyOf } from "../engine/graph.ts";
import { QuorumOf as engine_QuorumOf } from "../engine/graph.ts";
import { outcomesOf as engine_outcomesOf } from "../engine/graph.ts";
import { valuesOf as engine_valuesOf } from "../engine/graph.ts";
import { check as engine_check } from "../engine/app.ts";
import { NOT_COMPLETED_ENDS as engine_NOT_COMPLETED_ENDS } from "../engine/subsurfaces.ts";
import { RunFilter as engine_RunFilter } from "../engine/subsurfaces.ts";
import { WebAccess as engine_WebAccess } from "../engine/web_access.ts";
import { Perennial as engine_Perennial } from "../engine/app.ts";
import { TestRuntime as engine_TestRuntime } from "../engine/test_runtime.ts";

export { DatabaseStatementFailed } from "../statement_failure.ts";

export { PerennialDefect } from "../engine/results.ts";

export const Duration: T.DurationApi = engine_Duration;
export const Instant: T.InstantApi = engine_Instant;
export const ok: T.okApi = engine_ok;
export const err: T.errApi = engine_err;

/** The codes of an attempt that was lost with its process and that did not cause the loss. A retry policy names them
 * with `on: [..., ...PROCESS_LOSS_CODES]`. */
export const PROCESS_LOSS_CODES: T.PROCESS_LOSS_CODESApi = engine_PROCESS_LOSS_CODES;

/** The codes of an attempt that ran longer than its `timeout`: `TASK_TIMEOUT`, or `TASK_STUCK` when its body did not
 * stop. A policy with `TASK_TIMEOUT` alone does not retry a stuck attempt: write `on: [..., ...TIMEOUT_CODES]`. */
export const TIMEOUT_CODES: T.TIMEOUT_CODESApi = engine_TIMEOUT_CODES;
export const TaskRunId: T.TaskRunIdApi = engine_TaskRunId;
export const WorkflowRunId: T.WorkflowRunIdApi = engine_WorkflowRunId;
export const QuarantineId: T.QuarantineIdApi = engine_QuarantineId;
export const WorkerId: T.WorkerIdApi = engine_WorkerId;
export const ChildProcessIncidentId: T.ChildProcessIncidentIdApi = engine_ChildProcessIncidentId;
export const FeedPosition: T.FeedPositionApi = engine_FeedPosition;
export const ChangeToken: T.ChangeTokenApi = engine_ChangeToken;
export const PageCursor: T.PageCursorApi = engine_PageCursor;
export const TraceLink: T.TraceLinkApi = engine_TraceLink;

/** A ref from the id alone names the form of the run, because the two forms take different calls. No
 * definition check; values are left encoded. A call by it refuses a run of the other form
 * (`RUN_OF_ANOTHER_DEFINITION`). */
export const TaskRunRef: T.TaskRunRefApi = engine_TaskRunRef;
export const HeldCall: T.HeldCallApi = engine_HeldCall;
export const Cap: T.CapApi = engine_Cap;
export const IdleClose: T.IdleCloseApi = engine_IdleClose;
export const OutputLimit: T.OutputLimitApi = engine_OutputLimit;
export const StoredValueLimit: T.StoredValueLimitApi = engine_StoredValueLimit;
export const PlaceReuseDelay: T.PlaceReuseDelayApi = engine_PlaceReuseDelay;

export const Queue: T.QueueWithDefault = Object.assign(engine_Queue, { DEFAULT: DEFAULT_QUEUE });
export const Retention: T.RetentionApi = engine_Retention;

/** The execution kinds that the TypeScript client runs. */
export const SUPPORTED_EXECUTION_KINDS: T.SUPPORTED_EXECUTION_KINDSApi = engine_SUPPORTED_EXECUTION_KINDS;

/** Declares an error with no data: its code (`A-Z` first, then `A-Z`, `0-9`, `_`; 1 to 64 bytes). `perennial check` refuses a malformed or repeated code, a built-in code and a reserved name.
 *
 * Declares an error with typed data: its code and its data schema (no field named `kind`). */
export const defineError: T.defineErrorApi = engine_defineError;
export const Retry: T.RetryApi = engine_Retry;
export const FirstAttempt: T.FirstAttemptApi = engine_FirstAttempt;
export const EveryAttempt: T.EveryAttemptApi = engine_EveryAttempt;
export const Once: T.OnceApi = engine_Once;
export const definePublishedValue: T.definePublishedValueApi = engine_definePublishedValue;
export const RunDeadline: T.RunDeadlineApi = engine_RunDeadline;
export const RunLimit: T.RunLimitApi = engine_RunLimit;

/** Declares a signal. `reply` absent: the signal takes no reply. `bufferLimit` (1 to 10,000): how many signals of it
 * may wait in the buffer of one run. `matchKey` (absent: `"NOT_TAKEN"`): whether each send and each wait gives a match key. */
export const defineSignal: T.defineSignalApi = engine_defineSignal;

/** The built-in end request of a durable-function run (`app.requestEnd`). It is not a signal definition, so a graph
 * signal wait cannot name it. */
export const EndRequest: T.EndRequestApi = engine_EndRequest;
export const Patch: T.PatchApi = engine_Patch;
export const EndHook: T.EndHookApi = engine_EndHook;

/** Declares a task. Give the body with `implement(task, async (attempt, input): Promise<TaskResult<O, E>> => ...)`.
 * `perennial check` prints every default that a definition uses. */
export const defineTask: T.defineTaskApi = engine_defineTask;

/** Declares a database step task. Its body `implement(task, async (tx, input) => ...)` runs in the step transaction
 * of the Perennial database; `tx.connection` runs application SQL in it. `timeout` stays below the wake-up time limit.
 * `retry` (absent: none) rolls back to a savepoint on a retryable error or a timeout. */
export const defineDatabaseStepTask: T.defineDatabaseStepTaskApi = engine_defineDatabaseStepTask;

/** Declares a durable function. Required: `name`, `version` (1 to 32,767), `input`, `output`, `execution`, `deadline`
 * (a `WAIT` run limit needs a finite one). A workflow has no cancel grace: the cleanup
 * time belongs on the tasks that do the work. `maxStepsPerSegment`: 1 to 10,000 (default 1,000). `otherTargets`: the
 * definitions that the check cannot see at a call. They are the definition of each run that the body reads (`ctx.state`,
 * `ctx.published`) or waits on (`ChangeOf`), and each task or workflow that the body calls through a helper or by a
 * name that the check does not follow (`import { sendEmail as mail }`). A call that picks its target at run time does
 * not belong here: it names its candidates in `among`. */
export const defineDurableFunction: T.defineDurableFunctionApi = engine_defineDurableFunction;

/** Declares a graph. Required: `name`, `version`, `input`, `output`, `execution`, `deadline`. A graph takes no end
 * request and no signal with a reply; a graceful stop is `cancel` with `"LET_RUNNING_STEPS_FINISH"`. Give its check
 * inputs and its builder with `implement`. `otherTargets`: each task or workflow of a node that the builder adds
 * through a helper or by a name that the check does not follow. A node that picks its target at run time names its
 * candidates in `among`. */
export const defineGraph: T.defineGraphApi = engine_defineGraph;

/** Gives a definition its body: `(attempt, input)` for a task, `(tx, input)` for a database step task, `(ctx, input)`
 * for a durable function, and `{ checkInputs, build(g, input) }` for a graph. */
export const implement: T.implementApi = engine_implement;

/** Sets the thresholds and the sink of the log records of this process. It starts no core and can run at any time; a
 * program calls it where it loads, so that its worker and its worker children take the same settings. With no call, a
 * worker and its children write INFO and above, and another process writes WARNING and above. */
export const configureLogging: T.configureLoggingApi = engine_configureLogging;
export const SchedulePattern: T.SchedulePatternApi = engine_SchedulePattern;
export const Schedule: T.ScheduleApi = engine_Schedule;
export const ScheduleSet: T.ScheduleSetApi = engine_ScheduleSet;
export const Definitions: T.DefinitionsApi = engine_Definitions;

/** Wait members that watch another run inside `ctx.waitFirst` and `ctx.waitAll`. Each answers as the matching wait of
 * the app; a recorded wait answers no passing fault. */
export const ChangeOf: T.ChangeOfApi = engine_ChangeOf;
export const AllOf: T.AllOfApi = engine_AllOf;
export const AnyOf: T.AnyOfApi = engine_AnyOf;

/** Holds when at least `minCompleted` members hold. */
export const QuorumOf: T.QuorumOfApi = engine_QuorumOf;

/** A stand-in for the outcomes of `nodes`, in order, only for a field of the input of another node. */
export const outcomesOf: T.outcomesOfApi = engine_outcomesOf;

/** A stand-in for the values of `nodes`, in order, only for a field of the input of another node (each one a completed
 * dependency). */
export const valuesOf: T.valuesOfApi = engine_valuesOf;

/** The checks of `perennial check`, from code, with no worker and no database: every definition, every graph builder on
 * its check inputs, every retry policy, end hook and run-limit key, and the scan of durable bodies. It
 * reads the source files that declare the definitions. */
export function check(definitions: T.Definitions): ReturnType<T.checkApi> {
  return engine_check(definitions);
}

/** The ends of a run that did not complete: `FAILED`, `CANCELLED` and `DEADLINE_PASSED`. */
export const NOT_COMPLETED_ENDS: readonly ["FAILED", "CANCELLED", "DEADLINE_PASSED"] = engine_NOT_COMPLETED_ENDS;

export const RunFilter: T.RunFilterApi = engine_RunFilter;
export const WebAccess: T.WebAccessApi = engine_WebAccess;
export const Perennial: T.PerennialApi = engine_Perennial;
export const TestRuntime: T.TestRuntimeApi = engine_TestRuntime;

import { h as engine_h } from "../engine/schema.ts";
import { parseLostWrite } from "../engine/definitions.ts";
import {
  DurableRunRef as engine_DurableRunRef,
  GraphRunRef as engine_GraphRunRef,
  NOT_KNOWN as engine_NOT_KNOWN,
} from "../engine/ids.ts";
import { ignoreOutcome, passedUpOutcome } from "./outcomes.ts";

export const h: T.hApi = engine_h;

/** `h.infer<typeof X>`: the type of the schema `X`, or the error value of the error definition `X`. Each type is
 * written once. `h.infer` also takes an error definition, so `ErrorOf` is not exported (one way per goal). */
export declare namespace h {
  type infer<S> = T.h.infer<S>;
}

export const DurableRunRef: T.DurableRunRefApi = engine_DurableRunRef;
export const GraphRunRef: T.GraphRunRefApi = engine_GraphRunRef;
export const NOT_KNOWN: T.NotKnown = engine_NOT_KNOWN;

/** Reads a stored lost write of any call (`toText()` of a `MAYBE_…` outcome that `app.repeat` takes), with its values
 * left encoded. Switch on `kind`, then repeat it. */
export function parseLostCall(text: string): ReturnType<T.parseLostCallApi> {
  // SAFETY: the outcome has the kind and fields of the `LostCall` member of its operation.
  return parseLostWrite(text) as unknown as ReturnType<T.parseLostCallApi>;
}

/** The one deliberate discard of an outcome. A failed outcome that a body never looked at ends the run as failed;
 * `ignore` marks that the code looked at it and drops it. A `Promise` has no `kind`, so an outcome must be awaited
 * first. (`void expr` hides an outcome from the lint rule, never from the run-time rule.) */
export function ignore(outcome: { readonly kind: string }): void {
  ignoreOutcome(outcome);
}

/** The outcome of a step or a child, ready for a durable body to return its failure: `COMPLETED` and `NOT_COMPLETED` stay as
 * they are, and a declared error becomes `err(error)`. So a body passes every failure up with one
 * `if (outcome.kind !== "COMPLETED") return outcome;`. The compiler refuses the return when the errors of the body do not
 * include a declared error of the step. The call is not a look at the outcome, and neither
 * is a branch on the `ERR` that it gives: handle a failure on the outcome itself. A failure that the body does not return
 * and never looks at ends the run with `UNHANDLED_FAILED_OUTCOME`. */
// SAFETY: `passedUpOutcome` gives each member of `S` in the form that `PassedUp<S>` names.
export const passedUp = passedUpOutcome as T.passedUpApi;
