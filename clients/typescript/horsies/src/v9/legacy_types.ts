// Public type definitions matching the frozen v9 TypeScript API surface.
// Runtime values are implemented in the sibling modules under src/v9/.

// horsies public API, TypeScript client (async only).
//
// Every fallible call returns a flat discriminated union keyed by `kind`:
// - `{ ok: true, kind: "OK", value }` holds a success value. Nothing else has `ok: true`. Every outcome has a `kind`,
//   so one exhaustive `switch (result.kind)` handles a result in one level.
// - Every other outcome is a flat object with `ok: false` and a `kind`: a declared error (its code is its kind), a run
//   end of horsies (`"SYSTEM_FAILURE"`, `"CANCELLED"`, ...), an answer that is not a success (for example
//   `"NOT_PUBLISHED_YET"`), or a refusal.
// - A refusal has a static `retry` literal. Three infrastructure kinds hold database, deployment, and boundary-check
//   causes (`"TRANSIENT_ERROR"`, `"DEPLOY_ERROR"`, `"INVALID_CALL"`), with the specific cause in `code`. Every other
//   refusal is a domain or recovery kind of its own (its code is its kind).
// - An answer that is not a refusal has no `retry`. A `default:` branch that passes the remaining union to a helper of
//   type `(refusal: Refusal) => ...` fails the type check when an answer, a run end, or a declared error is not handled.
// - A programmer defect is never an outcome. It throws `HorsiesDefect` immediately.
//
// TypeScript conventions:
// - Runtime schemas (`signature`, built with `h`) validate and encode values across the wire; `ctx.record` names its
//   value schema explicitly.
// - Closed choices are string-literal unions.
// - A timestamp is a `Date`; a duration is a `Duration`; a time zone is an IANA time-zone name string checked at the
//   boundary; a generated id is a string.
// - A signal payload is a plain object, so signal calls pass the signal definition and the payload separately.

import { brand, phantom } from "../api/types.ts";
export { brand, phantom };
import type {
  AnyErrorDefinition,
  AnyPublishedValue,
  AnySignal,
  AppDatabase,
  ApplyRefused,
  Attempt,
  AttemptCancelled,
  AttemptCompleted,
  AttemptEndedByHorsies,
  AttemptFacts,
  AttemptFailed,
  AttemptSupersededEvent,
  BatchItemRefused,
  BatchItemRunLimitFull,
  BatchSent,
  BuiltInCode,
  CallName,
  CallNotCommitted,
  CallNotCommittedYet,
  CallNotYetApplied,
  CallerConnection,
  CallerTransaction,
  CallerTransactionFailed,
  CancelCause,
  CancelRefusedTaskRunning,
  CancelScope,
  Cancelled,
  Cap,
  ChangeToken,
  CheckPassed,
  CheckProblemCode,
  ChildAtParentEnd,
  ChildProcessExitKind,
  ChildProcessFacts,
  ChildProcessIncidentEvent,
  ChildProcessStart,
  ChildStepReleased,
  ChildStepReleasedEvent,
  Cluster,
  CodecContext,
  CodecHeldCallRoot,
  CodecRole,
  CodecRoot,
  CodecScheduleRoot,
  CommandAppliedEvent,
  CommandNotAllowedInState,
  CommandOnOwnRun,
  ConfigProblem,
  CrashPoint,
  CreatedByNoRun,
  Database,
  DatabaseStepTaskDefinition,
  Deadline,
  DeadlineCause,
  DeadlinePassed,
  DeclaredError,
  DeclaredErrorCode,
  DeferredCall,
  Definitions,
  DeployCode,
  DeployError,
  DroppedByRetention,
  DuplicateInboxItemDroppedEvent,
  DurableFunctionDefinition,
  Duration,
  EncodedError,
  EncodedValue,
  EndHook,
  EndHookNotStartedEvent,
  EndHookOf,
  EndHooksStarted,
  EndJoinNotMet,
  EndRequestRecorded,
  EndRequested,
  EndRequestedEvent,
  EndRunCancelled,
  Ended,
  EndedBy,
  Err,
  ErrorDefinition,
  EventAtPosition,
  ExecutionKind,
  Feed,
  FeedEmpty,
  FeedEvent,
  FeedGap,
  FeedPosition,
  FeedPositionAheadOfReader,
  FeedReaderNotRegistered,
  FeedStart,
  FeedWindow,
  Fire,
  FireRefused,
  FireTimeTakenByAnotherRun,
  FiredRun,
  GraphBody,
  GraphBuilder,
  GraphDefinition,
  GraphEnd,
  GraphNotBuiltYet,
  HealthCheck,
  HealthCheckName,
  HealthCheckStatus,
  HealthReport,
  Horsies,
  IdRangeClosed,
  InvalidCall,
  InvalidCallCode,
  InvalidConfig,
  IsolatedProcesses,
  Join,
  JoinMember,
  JoinNode,
  KeyConflict,
  KeyRunEndedInsideWindow,
  KeyRunEndedKeyKeptForever,
  KeyRunEnding,
  KeyedRun,
  KeyedRunLimit,
  LimitPlace,
  Limits,
  LogFormat,
  MaxOpenChanged,
  NameKind,
  NamedTarget,
  NewSegment,
  NewSegmentWithOpenSteps,
  NoStepReached,
  NoWaitApp,
  Node,
  NodeOutcome,
  NodeSkipped,
  NotPublishedYet,
  NotQuarantined,
  Ok,
  OnStopRequest,
  Once,
  Ops,
  Origin,
  OutboxTransaction,
  OutcomeUnknowable,
  OutputChunk,
  OutputDone,
  OutputPosition,
  OutputRead,
  OutputWriter,
  Page,
  PageCursor,
  ParentCpu,
  Patch,
  Pending,
  PublishedValue,
  Quarantine,
  QuarantineId,
  QuarantineNotCurrent,
  QuarantineReason,
  Queue,
  QueueState,
  QueueStateCode,
  Queues,
  RegisteredVersion,
  RegisteredWorkflow,
  RelayWake,
  RepeatRefusedFirstCallNotCommitted,
  ReplayCouldNotTestGroup,
  ReplayCouldNotTestReason,
  ReplayQuarantineGroup,
  ReplayReport,
  ReplyNotComing,
  ReplyNotComingCause,
  RerunOf,
  RerunRefusedSourceCompleted,
  RerunRefusedSourceNotEnded,
  RerunSourceIsChild,
  Retention,
  Retry,
  RetryCondition,
  RunAlreadyEnded,
  RunDroppedByRetention,
  RunEndHookInput,
  RunEndKind,
  RunEndedValueTooLarge,
  RunFilter,
  RunLimit,
  RunLimitFull,
  RunLimitState,
  RunNotFound,
  RunNotFoundMayStillCommit,
  RunOfAnotherDefinition,
  RunPage,
  RunSummary,
  RunningSteps,
  Schedule,
  ScheduleCreated,
  ScheduleFireRefusedEvent,
  ScheduleNameTaken,
  ScheduleOwnedByCode,
  ScheduleOwner,
  SchedulePattern,
  ScheduleState,
  ScheduleStateCode,
  ScheduleWasRemoved,
  ScheduledFire,
  Scheduler,
  Schedules,
  Schema,
  SchemaVersions,
  Seen,
  Sent,
  SentByCaller,
  SentByRun,
  SharedAsyncProcesses,
  SharedThreadProcesses,
  SignalAcceptedEvent,
  SignalAwaitingReply,
  SignalBufferFull,
  SignalConsumedEvent,
  SignalDedupKeyConflict,
  SignalDefinition,
  SignalDelivery,
  SignalNotConsumedAtEndEvent,
  SignalReceived,
  SignalRefusedWorkflowRunEnding,
  SignalSent,
  SignalWaitNode,
  Signature,
  SleepNode,
  Started,
  StateChangeCause,
  StepEndHookInput,
  StepEndKind,
  StepFacts,
  StepKind,
  StepLimitReached,
  StepNotInGraph,
  StepNotRecordedYet,
  StepOutcome,
  StepRecordedEvent,
  StepState,
  StepStateCode,
  StopCause,
  StopRequested,
  StoppedAtStopRequest,
  SubjectNotEnded,
  SuspectGroup,
  SystemFailure,
  TaskDefinition,
  TaskImplementation,
  TaskResult,
  TaskRunEndedEvent,
  TaskRunEvent,
  TaskRunId,
  TaskRunIsStepOfWorkflowRun,
  TaskRunRef,
  TaskRunSentEvent,
  TaskRunState,
  TaskRunStateCode,
  Telemetry,
  TestClock,
  TestRuntime,
  TimeReached,
  TokenOfAnotherRun,
  TransientCode,
  TransientError,
  ValueCodec,
  ValueErased,
  VersionMoveChangesRunLimit,
  VersionMoveDropsBufferedSignal,
  VersionMoveRecorded,
  VersionMoveRefusedEvent,
  VersionMovedEvent,
  WaitMember,
  WaitTargetRunsInsideWakeUp,
  WakeUpEndCode,
  WakeUpEndedEvent,
  WebUi,
  Weekday,
  WhenFull,
  WorkNode,
  Worker,
  WorkerAlreadyDeclaredDead,
  WorkerExitCode,
  WorkerFacts,
  WorkerId,
  WorkerNotFound,
  WorkerStateCode,
  WorkerStopCause,
  WorkerStopped,
  WorkerWithoutSnapshot,
  WorkflowCommand,
  WorkflowContext,
  WorkflowDefinition,
  WorkflowFailureCause,
  WorkflowImplementation,
  WorkflowPolicy,
  WorkflowResult,
  WorkflowRunEndedEvent,
  WorkflowRunEvent,
  WorkflowRunId,
  WorkflowRunQuarantinedEvent,
  WorkflowRunRef,
  WorkflowRunStartedEvent,
  WorkflowRunState,
  WorkflowRunStateChangedEvent,
  WorkflowRunStateCode,
} from "../api/types.ts";


// =====================================================================================================================
// Units
// =====================================================================================================================

export interface DurationNamespace {
  milliseconds(count: number): Duration;
  seconds(count: number): Duration;
  minutes(count: number): Duration;
  hours(count: number): Duration;
  days(count: number): Duration;
}

// =====================================================================================================================
// Results and refusals
// =====================================================================================================================

/** Every refusal code in horsies. No two causes share a code. */
export type RefusalCode = Refusal["code"];

/** What was refused: the call, and the target that it named (absent: the call names no target). */
export interface RefusalSubject {
  readonly call: CallName;
  readonly target?: TaskRunId | WorkflowRunId | NamedTarget | SchemaVersions | undefined;
}

interface RefusalBase<K extends string, C extends string, R extends RetryCondition> {
  readonly ok: false;
  readonly kind: K;
  readonly code: C;
  readonly retry: R;
  readonly subject: RefusalSubject;
  /** Text for a log line. */
  readonly detail: string;
}

type FlatRefusal<C extends string, R extends RetryCondition> = RefusalBase<C, C, R>;

// ---------------------------------------------------------------------------------------------------------------------
// The three infrastructure kinds
// ---------------------------------------------------------------------------------------------------------------------

/** (`requestEnd`) The run is a graph run. A graph takes no end request. Stop it gracefully with
 * `cancel(run, { runningSteps: "LET_RUNNING_STEPS_FINISH", ... })`; an end hook sees the end. */
export interface GraphRunRefusesEndRequest extends FlatRefusal<"GRAPH_RUN_REFUSES_END_REQUEST", "AFTER_CALL_CHANGE"> {}

/** (`moveToVersion`) A graph run cannot move to another version. */
export interface VersionMoveOfGraphRun extends FlatRefusal<"VERSION_MOVE_OF_GRAPH_RUN", "AFTER_CALL_CHANGE"> {}

/** The run has ended. `runKey` is its idempotency key (absent: it had none; `ValueErased`: its codec key was destroyed). */
export interface SignalRefusedWorkflowRunEnded extends FlatRefusal<"SIGNAL_REFUSED_WORKFLOW_RUN_ENDED", "NEVER"> {
  readonly runKey?: string | ValueErased | undefined;
}

/** This attempt no longer holds its task run; its write is refused. Stop the body. */
export interface AttemptLostClaim extends FlatRefusal<"ATTEMPT_LOST_CLAIM", "NEVER"> {}

/** The attempt's live output reached its bound; nothing more is kept. */
export interface OutputAfterLimit extends FlatRefusal<"OUTPUT_AFTER_LIMIT", "NEVER"> {}

/** The task body runs as an inline step of a workflow wake-up, which has no live output; the write is refused. */
export interface InlineStepHasNoOutput extends FlatRefusal<"INLINE_STEP_HAS_NO_OUTPUT", "NEVER"> {}

/** (`ctx.reply`) The signal has a reply; the first reply stays. Recorded. */
export interface SignalAlreadyReplied extends FlatRefusal<"SIGNAL_ALREADY_REPLIED", "NEVER"> {
  readonly repliedAt: Date;
}

/** The reply was lost after the commit may have happened. Repair it with `app.repeat(it)`, never with a new call.
 * `S` is the success value and `R` the refusals of the repeat. `newRuns` holds pre-assigned ids of runs the lost call
 * may have created (empty for signals and commands). `toText()` stores it; the text holds the request's input, so store
 * it as private data. */
export interface OutcomeUnknown<S, R> extends FlatRefusal<"OUTCOME_UNKNOWN", "ONLY_AS_REPEAT"> {
  readonly newRuns: readonly (TaskRunId | WorkflowRunId)[];
  toText(): string;
  readonly [phantom]?: readonly [S, R];
}

export interface OutcomeUnknownNamespace {
  /** Reads any stored lost reply (a signal, a command); `task.parseLostSend` and `workflow.parseLostStart` read a send
   * or a start with its types. Repeating a generically parsed `OutcomeUnknown` returns `EncodedValue` on success. */
  parse(text: string): Ok<OutcomeUnknown<EncodedValue, Refusal>> | InvalidCall;
}

/** The reply was lost, and the call sets a value (a publish, a write of live output, a feed reader call): the same
 * call again repairs it. */
export interface OutcomeUnknownCallAgain extends FlatRefusal<"OUTCOME_UNKNOWN_CALL_AGAIN", "SAME_CALL_AGAIN"> {}

/** Every refusal. A `default:` branch of a result switch narrows to a part of it. */
export type Refusal =
  | TransientError
  | DeployError
  | InvalidCall
  | KeyConflict
  | RunOfAnotherDefinition
  | TaskRunIsStepOfWorkflowRun
  | GraphRunRefusesEndRequest
  | SignalDedupKeyConflict
  | ScheduleNameTaken
  | StepLimitReached
  | RerunSourceIsChild
  | TokenOfAnotherRun
  | WaitTargetRunsInsideWakeUp
  | CommandOnOwnRun
  | NewSegmentWithOpenSteps
  | VersionMoveOfGraphRun
  | VersionMoveChangesRunLimit
  | VersionMoveDropsBufferedSignal
  | FireTimeTakenByAnotherRun
  | FeedPositionAheadOfReader
  | ScheduleOwnedByCode
  | BatchItemRefused
  | RunNotFound
  | RunDroppedByRetention
  | RunAlreadyEnded
  | SignalRefusedWorkflowRunEnding
  | SignalRefusedWorkflowRunEnded
  | AttemptLostClaim
  | OutputAfterLimit
  | InlineStepHasNoOutput
  | SignalAlreadyReplied
  | ScheduleWasRemoved
  | RepeatRefusedFirstCallNotCommitted
  | NotQuarantined
  | QuarantineNotCurrent
  | RerunRefusedSourceCompleted
  | StepNotInGraph
  | FeedGap
  | IdRangeClosed
  | WorkerNotFound
  | WorkerAlreadyDeclaredDead
  | ValueErased
  | RunLimitFull
  | BatchItemRunLimitFull
  | RunNotFoundMayStillCommit
  | CommandNotAllowedInState
  | CancelRefusedTaskRunning
  | SignalBufferFull
  | RerunRefusedSourceNotEnded
  | KeyRunEnding
  | KeyRunEndedInsideWindow
  | KeyRunEndedKeyKeptForever
  | StepNotRecordedYet
  | GraphNotBuiltYet
  | FeedReaderNotRegistered
  | ApplyRefused
  | OutcomeUnknown<unknown, unknown>
  | OutcomeUnknownCallAgain
  | OutcomeUnknowable
  | CallerTransactionFailed;

// =====================================================================================================================
// Ids, refs, tokens and pages
// =====================================================================================================================

interface TextId<B extends string> {
  readonly [brand]: B;
  toText(): string;
}

interface TextIdParser<I> {
  /** Refuses `TEXT_FORM_MALFORMED`, `TEXT_OF_ANOTHER_KIND` or `TEXT_FROM_NEWER_FORMAT`. */
  parse(text: string): Ok<I> | InvalidCall;
}

export type TaskRunIdValueType = TextIdParser<TaskRunId>;

export type WorkflowRunIdValueType = TextIdParser<WorkflowRunId>;

export type QuarantineIdValueType = TextIdParser<QuarantineId>;

export type WorkerIdValueType = TextIdParser<WorkerId>;

export type FeedPositionValueType = TextIdParser<FeedPosition>;

export type ChangeTokenValueType = TextIdParser<ChangeToken>;

export type PageCursorValueType = TextIdParser<PageCursor>;

export interface TaskRunRefNamespace {
  /** A ref from the id alone: no definition check, values left encoded. The same calls take it. */
  ofId(id: TaskRunId): TaskRunRef<EncodedValue, EncodedValue, EncodedError>;
}

export interface WorkflowRunRefNamespace {
  /** A ref from the id alone: no definition check, values left encoded. The same calls take it. */
  ofId(id: WorkflowRunId): WorkflowRunRef<EncodedValue, EncodedValue, EncodedError>;
}

type AnyTaskRunRef = TaskRunRef<unknown, unknown, unknown>;

type AnyWorkflowRunRef = WorkflowRunRef<unknown, unknown, unknown>;

/** The six `ATTEMPT_LOST_...` codes, `NEIGHBOUR_BLOCKED_LOOP` and `NEIGHBOUR_STUCK`: an attempt that a process loss
 * ended and that the attempt did not cause. A retry policy names them with `on: [..., ...PROCESS_LOSS_CODES]`. */
export type PROCESS_LOSS_CODESValueType = readonly BuiltInCode[];

type Declared<E> = E extends unknown ? E & { readonly ok: false } : never;

/** The end of a task run in an event, keyed by its end kind. */
type TaskEndFacts =
  | { readonly end: "COMPLETED" }
  | { readonly end: "FAILED"; readonly cause: BuiltInCode | DeclaredErrorCode }
  | { readonly end: "CANCELLED"; readonly cause: CancelCause | StoppedAtStopRequest }
  | { readonly end: "DEADLINE_PASSED"; readonly cause: DeadlineCause };

/** The end of a workflow run in an event, keyed by its end kind. A `FAILED` end carries a `BuiltInCode` when horsies fails
 * a workflow run with a built-in code, for example `RESULT_TOO_LARGE`; it is the code that `SystemFailure.code` reports
 * for that run. */
type WorkflowEndFacts =
  | { readonly end: "COMPLETED" }
  | { readonly end: "FAILED"; readonly cause: BuiltInCode | WorkflowFailureCause | DeclaredErrorCode }
  | { readonly end: "CANCELLED"; readonly cause: CancelCause }
  | { readonly end: "DEADLINE_PASSED"; readonly cause: DeadlineCause };

// =====================================================================================================================
// States and facts
// =====================================================================================================================

/** `maxWait` expired before the awaited event occurred (run end, state change, published value, signal reply, or output
 * chunk). `state` is the run's state when `maxWait` expired. An answer, not a refusal. */
export interface WaitTimedOut<S extends TaskRunStateCode | WorkflowRunStateCode = TaskRunStateCode | WorkflowRunStateCode> {
  readonly ok: false;
  readonly kind: "WAIT_TIMED_OUT";
  readonly state: S;
}

// =====================================================================================================================
// Call answers
// =====================================================================================================================

type SentAnswer<R> = [R] extends [never] ? SignalSent : SignalAwaitingReply<R>;

/** `app.repeat` repaired a lost reply. `firstCallCommitted`: the repeat found the first call's record; else it applied
 * the request now. */
export interface Repaired<S> {
  readonly answer: S;
  readonly firstCallCommitted: boolean;
}

/** (`CommandApplied`) The command changed state and committed at `appliedAt`. */
export interface CommandCommitted {
  readonly kind: "COMMAND_COMMITTED";
  readonly appliedAt: Date;
}

/** (`CommandApplied`) The target was already in the state that the command asks for; nothing was written, so there is
 * no commit time. */
export interface CommandAlreadyInTargetState {
  readonly kind: "COMMAND_ALREADY_IN_TARGET_STATE";
}

export type CommandApplied = CommandCommitted | CommandAlreadyInTargetState;

/** No key row names this key: it was never used, or its row passed its window. An answer. */
export interface NoKeyRow {
  readonly ok: false;
  readonly kind: "NO_KEY_ROW";
}

export interface FeedReaderRegistered {
  readonly position: FeedPosition;
  readonly alreadyRegistered: boolean;
}

export interface FeedReaderRemoved {
  readonly alreadyAbsent: boolean;
}

type SchemaValue<S> = S extends Schema<infer T> ? T : never;

export interface hNamespace {
  string(): Schema<string>;
  /** A whole number from -2^53 + 1 to 2^53 - 1. */
  int(): Schema<number>;
  /** A finite number. */
  float(): Schema<number>;
  bool(): Schema<boolean>;
  /** An instant (a `Date`). */
  date(): Schema<Date>;
  /** An empty (`null`) value (for tasks, workflows, or fields with no payload). */
  none(): Schema<null>;
  array<T>(item: Schema<T>): Schema<readonly T[]>;
  /** A field that may be absent. */
  optional<T>(value: Schema<T>): Schema<T | undefined>;
  enumOf<const V extends readonly [string, ...string[]]>(values: V): Schema<V[number]>;
  object<S extends { readonly [field: string]: Schema<unknown> }>(
    fields: S,
  ): Schema<{ readonly [K in keyof S]: SchemaValue<S[K]> }>;
  /** The outcome of a graph task or child node with this signature or definition, for a field of another node's input. */
  nodeOutcome<I, O, X extends AnyErrorDefinition = never>(signature: Signature<I, O, X>): Schema<NodeOutcome<O, ErrorOf<X>>>;
  nodeOutcome<D extends AnyTaskDefinition | AnyWorkflowDefinition>(
    definition: D,
  ): D extends TaskDefinition<unknown, infer O, infer E>
    ? Schema<NodeOutcome<O, E>>
    : D extends WorkflowDefinition<unknown, infer O, infer E>
      ? Schema<NodeOutcome<O, E | EndJoinNotMet>>
      : never;
  /** The input of a run end hook of a workflow with this signature or definition. */
  runEndHookInput<I, O, X extends AnyErrorDefinition = never>(
    signature: Signature<I, O, X>,
  ): Schema<RunEndHookInput<I, O, ErrorOf<X>>>;
  runEndHookInput<I, O, E>(workflow: WorkflowDefinition<I, O, E>): Schema<RunEndHookInput<I, O, E>>;
  /** The input of a step end hook of a step whose task or child workflow has this signature or definition. */
  stepEndHookInput<I, O, X extends AnyErrorDefinition = never>(
    signature: Signature<I, O, X>,
  ): Schema<StepEndHookInput<I, O, ErrorOf<X>>>;
  stepEndHookInput<D extends AnyTaskDefinition | DatabaseStepTaskDefinition<unknown, unknown, unknown> | AnyWorkflowDefinition>(
    definition: D,
  ): D extends TaskDefinition<infer I, infer O, infer E> | DatabaseStepTaskDefinition<infer I, infer O, infer E>
    ? Schema<StepEndHookInput<I, O, E>>
    : D extends WorkflowDefinition<infer I, infer O, infer E>
      ? Schema<StepEndHookInput<I, O, E | EndJoinNotMet>>
      : never;
}

// =====================================================================================================================
// Definitions
// =====================================================================================================================

export interface CapNamespace {
  readonly UNLIMITED: Cap;
  /** At most `limit` (>= 1) attempts claimed or running at once. */
  atMost(limit: number): Cap;
}

export interface RetentionNamespace {
  days(count: number): Retention;
  forever(): Retention;
}

/** Execution modes supported by the TypeScript client. */
export type SUPPORTED_EXECUTION_KINDSValueType = readonly ExecutionKind[];

/** Where and how the runs of a definition run: the queue they wait on, and the execution mode of the seat (one
 * concurrent execution slot in a worker child process: an async task slot or a worker thread) that runs them. Every
 * task and workflow declares it; there is no default. Every TypeScript body is an `async` function. */
export interface Execution {
  readonly [brand]: "Execution";
  readonly queue: Queue;
  readonly kind: ExecutionKind;
}

export interface ExecutionNamespace {
  /** Runs on an async seat of a shared child process. `cancelGrace` (> 0, no maximum): after a stop request, how long the body has to
   * reach a cancel point before its child process drains. */
  sharedAsync(queue: Queue, options: { readonly cancelGrace: Duration }): Execution;
  /** Runs on a thread seat (a worker thread) of a shared child process. A thread cannot be cancelled: it takes no
   * `cancelGrace`; the worker's `SharedThreadProcesses.maxDrainTime` bounds the drain. */
  sharedThread(queue: Queue): Execution;
  /** Runs alone in a child process. `cancelGrace` (> 0, no maximum): after a stop request with `onStopRequest: "KILL_AFTER_GRACE"`, how
   * long the body has before the process is killed (`"LEAVE_TO_BODY"` lets the body decide). */
  isolated(queue: Queue, options: { readonly cancelGrace: Duration; readonly onStopRequest: OnStopRequest }): Execution;
}

/** Where the wake-ups of a workflow (durable function or graph) run: their queue and the mode of the seat. It has no
 * `cancelGrace` and no `onStopRequest`: the cleanup time of a body belongs on the tasks that do the work. A wake-up in
 * progress is cut after the fixed wake-up stop wait, or at the worker's drain time. Required on every workflow. */
export interface WorkflowExecution {
  readonly [brand]: "WorkflowExecution";
  readonly queue: Queue;
  readonly kind: ExecutionKind;
}

export interface WorkflowExecutionNamespace {
  sharedAsync(queue: Queue): WorkflowExecution;
  sharedThread(queue: Queue): WorkflowExecution;
  isolated(queue: Queue): WorkflowExecution;
}

/** The error value type of an error definition (a union for a union). */
export type ErrorOf<X> = X extends ErrorDefinition<infer C, infer D>
  ? DeclaredError<C, [D] extends [void] ? Record<never, never> : D>
  : never;
/** Declares a zero-field error: its code (`A-Z`, `0-9`, `_`; 1 to 64 bytes). Call `MyError()` with no arguments.
 * `horsies check` refuses a repeated code or a reserved code (a `kind` of horsies). */
/** Declares an error with typed payload data: its code (`A-Z`, `0-9`, `_`; 1 to 64 bytes) and its data schema.
 * `horsies check` refuses a repeated code, a reserved code (a `kind` of horsies), and a data field named `kind` or `ok`. */

/** `maxAttempts` (2 to 32,767; `smallint` storage ceiling) counts every attempt including the initial one; the delay before attempt `n` is
 * `base * 2^(n - 2)`, capped at `maxDelay`, then uniformly jittered by ±`jitterPct`% (`0` to `100`, floored at 1 s). */
interface ExponentialRetry<On> {
  readonly maxAttempts: number;
  readonly base: Duration;
  readonly maxDelay: Duration;
  readonly jitterPct: number;
  readonly on: On;
}

/** `maxAttempts` (2 to 32,767; `smallint` storage ceiling) counts every attempt including the initial one; waits `delay` (>= 1 s floor) before each retry, optionally
 * uniformly jittered by ±`jitterPct`% (`0` to `100`, default `0`, floored at 1 s). */
interface FixedRetry<On> {
  readonly maxAttempts: number;
  readonly delay: Duration;
  readonly on: On;
  readonly jitterPct?: number | undefined;
}

/** Each factory has two overloads: `on` with built-in codes only, and `on` with declared errors too. */
export interface RetryNamespace {
  exponential(options: ExponentialRetry<readonly BuiltInCode[]>): Retry<never>;
  exponential<X extends AnyErrorDefinition>(options: ExponentialRetry<readonly (X | BuiltInCode)[]>): Retry<X>;
  /** Fixed delay between retry attempts (`maxAttempts` 2 to 32,767; optional symmetric `jitterPct`, default 0). */
  fixed(options: FixedRetry<readonly BuiltInCode[]>): Retry<never>;
  fixed<X extends AnyErrorDefinition>(options: FixedRetry<readonly (X | BuiltInCode)[]>): Retry<X>;
  /** No retry: the first failed attempt ends the task run. */
  none(): Retry<never>;
}

export interface DeadlineNamespace {
  /** Only the first attempt must begin by then. */
  firstAttempt(options: { readonly startBy: Duration | Date }): Deadline;
  /** Every attempt, retries too, must begin by then. */
  everyAttempt(options: { readonly startBy: Duration | Date }): Deadline;
}

export interface OnceNamespace {
  (key: string, options: { readonly keep: Duration }): Once;
  /** Keeps the idempotency key indefinitely after the run ends (no expiration). */
  forever(key: string): Once;
}

/** The built-in end request of a durable function run (`app.requestEnd`). It is not a signal definition, so a graph
 * signal wait cannot name it: a graph takes no end request. */
export interface EndRequestNamespace {
  arrival(): WaitMember<EndRequested, "SignalArrival">;
}

type AnyTaskDefinition = TaskDefinition<unknown, unknown, unknown>;

type AnyWorkflowDefinition = WorkflowDefinition<unknown, unknown, unknown>;

export interface EndHookNamespace {
  /** Starts a task run when the subject ends. `deadline`: positive duration (no maximum), or `null` / absent for no
   * hook deadline. */
  task<H>(task: TaskDefinition<H, unknown, unknown>, options?: { readonly deadline?: Duration | null | undefined }): EndHook<H>;
  /** Starts a workflow run of the version that `workflow` names. Bounded by the workflow's own deadline (takes no hook
   * deadline). */
  workflow<H>(workflow: WorkflowDefinition<H, unknown, unknown>): EndHook<H>;
}

export interface TaskDeclaration<I, O, X extends AnyErrorDefinition> {
  readonly name: string;
  readonly signature: Signature<I, O, X>;
  readonly execution: Execution;
  /** 1 s to 49.7 days, whole milliseconds. */
  readonly timeout: Duration;
  readonly retry: Retry<NoInfer<X>>;
  readonly retention: Retention;
  readonly published?: readonly AnyPublishedValue[] | undefined;
  readonly runLimit?: RunLimit | KeyedRunLimit<NoInfer<I>> | undefined;
}
/** Declares a task. 6 required members (`signature` is the run-time form of the body's types). Give the body with
 * `implement(task, async (attempt, input) => ...)`. */

export interface DatabaseStepTaskDeclaration<I, O, X extends AnyErrorDefinition> {
  readonly name: string;
  readonly signature: Signature<I, O, X>;
  /** Maximum duration of one attempt within the wake-up's remaining time (must stay below `WorkflowPolicy.wakeUpTimeLimit`). */
  readonly timeout: Duration;
  /** Optional retry policy (rolls back to a savepoint on retryable declared errors or timeout; absent: no retry). */
  readonly retry?: Retry<NoInfer<X>> | undefined;
}
/** Declares a database step task (cannot be sent standalone; inherits its workflow run's retention). Its body
 * `implement(task, async (tx, input) => ...)` runs in the wake-up's seat inside the horsies database's step
 * transaction; use `tx.connection` for application SQL in that same transaction alongside horsies calls on `tx`. */

export interface DurableFunctionDeclaration<I, O, X extends AnyErrorDefinition> {
  readonly name: string;
  /** 1 to 32,767. */
  readonly version: number;
  readonly signature: Signature<I, O, X>;
  readonly execution: WorkflowExecution;
  /** The run ends `DEADLINE_PASSED` after it, in every state (`null`: no deadline; workflows with a `WAIT` `runLimit`
   * must declare a finite deadline). */
  readonly deadline: Duration | null;
  readonly retention: Retention;
  readonly signals?: readonly AnySignal[] | undefined;
  readonly published?: readonly AnyPublishedValue[] | undefined;
  readonly endHooks?: readonly EndHook<RunEndHookInput<NoInfer<I>, NoInfer<O>, NoInfer<ErrorOf<X>>>>[] | undefined;
  readonly runLimit?: RunLimit | KeyedRunLimit<NoInfer<I>> | undefined;
  readonly patches?: readonly Patch[] | undefined;
  /** 1 to 10,000 (default 1,000); a run rolls its segment over with `ctx.newSegment` before it (`SEGMENT_FULL`). */
  readonly maxStepsPerSegment?: number | undefined;
  /** The wait edges (for the run-limit cycle check) are derived from a scan of the body; `waitsOn` names a target that
   * the scan cannot see. */
  readonly waitsOn?: readonly (AnyTaskDefinition | AnyWorkflowDefinition)[] | undefined;
}
/** Declares a durable function. 6 required members. `execution` places its wake-ups. Give the body with
 * `implement(definition, async (ctx, input) => ...)`. */

export interface GraphDeclaration<I, O> {
  readonly name: string;
  /** 1 to 32,767. */
  readonly version: number;
  readonly signature: Signature<I, O>;
  readonly execution: WorkflowExecution;
  /** `null`: no deadline (graphs with a `WAIT` `runLimit` must declare a finite deadline). */
  readonly deadline: Duration | null;
  readonly retention: Retention;
  /** Graph signals take no reply (`SignalDefinition<N, P, never>`). */
  readonly signals?: readonly SignalDefinition<string, unknown, never>[] | undefined;
  readonly published?: readonly AnyPublishedValue[] | undefined;
  readonly endHooks?: readonly EndHook<RunEndHookInput<NoInfer<I>, NoInfer<O>, never>>[] | undefined;
  readonly runLimit?: RunLimit | KeyedRunLimit<NoInfer<I>> | undefined;
  /** Additional wait targets for the static run-limit cycle check that the builder cannot see statically. */
  readonly waitsOn?: readonly (AnyTaskDefinition | AnyWorkflowDefinition)[] | undefined;
}
/** Declares a graph. 6 required members. A graph takes no end request; a graceful stop is `cancel` with
 * `"LET_RUNNING_STEPS_FINISH"` and an end hook. Give the builder and its check inputs with `implement`. */

export type _BodyOf<D> =
  D extends TaskDefinition<infer I, infer O, infer E>
    ? (attempt: Attempt, input: I) => Promise<TaskResult<O, E>>
    : D extends DatabaseStepTaskDefinition<infer I, infer O, infer E>
      ? (tx: CallerTransaction, input: I) => Promise<TaskResult<O, E>>
      : D extends GraphDefinition<infer I, infer O>
        ? GraphBody<I, O>
        : D extends DurableFunctionDefinition<infer I, infer O, infer E>
          ? (ctx: WorkflowContext, input: I) => Promise<WorkflowResult<O, E>>
          : never;

export type _ImplementationOf<D> = D extends WorkflowDefinition<unknown, unknown, unknown> ? WorkflowImplementation : TaskImplementation;

/** Gives a definition its body: `(attempt, input)` for a task, `(tx, input)` for a database step task, `(ctx, input)`
 * for a durable function, and `{ checkInputs, build(g, input) }` for a graph. */

export interface SchedulePatternNamespace {
  /** Fires once each day at `hour` (0 to 23) and `minute` (0 to 59). */
  daily(options: { readonly hour: number; readonly minute: number }): SchedulePattern;
  /** Fires every `every` (>= 1 second, no maximum), anchored to the schedule's first registration, or to the last
   * `schedules.change` that changed the pattern or the time zone. */
  interval(every: Duration): SchedulePattern;
  /** Fires once each hour at `minute` (0 to 59) and `second` (0 to 59, default 0). */
  hourly(options: { readonly minute: number; readonly second?: number | undefined }): SchedulePattern;
  /** Fires on each weekday in `days` (non-empty) at `hour` (0 to 23) and `minute` (0 to 59). */
  weekly(options: { readonly days: readonly Weekday[]; readonly hour: number; readonly minute: number }): SchedulePattern;
  /** Fires once each month on `day` (1 to 31; shorter months skip days that do not exist) at `hour` (0 to 23) and
   * `minute` (0 to 59). */
  monthly(options: { readonly day: number; readonly hour: number; readonly minute: number }): SchedulePattern;
  /** Five-field cron text, at most 255 bytes as stored; `horsies check`, `fireTimes`, or schedule registration refuses
   * malformed or longer text. */
  cron(expression: string): SchedulePattern;
}

/** Common fields of a schedule declaration. `catchUp`: after downtime, how many of the newest missed fire times fire
 * (1 to 2,147,483,647). `retention`: how long fired runs are kept (absent: the target's retention). */
interface ScheduleBase<I> {
  readonly name: string;
  readonly input: NoInfer<I>;
  readonly pattern: SchedulePattern;
  readonly timezone: string;
  readonly catchUp: number;
  readonly retention?: Retention | undefined;
}

interface TaskScheduleOptions {
  /** Task target only: positive duration (no maximum) from each fire time (absent: no deadline). */
  readonly deadlineAfter?: Duration | undefined;
  /** Task target only: 1 to 100 (absent: the target queue's priority). */
  readonly priority?: number | undefined;
}

type TargetInput<T> =
  T extends TaskDefinition<infer I, unknown, unknown>
    ? I
    : T extends WorkflowDefinition<infer I, unknown, unknown>
      ? I
      : never;

type ScheduleDeclaration<T extends AnyTaskDefinition | AnyWorkflowDefinition> = ScheduleBase<TargetInput<T>> & {
  readonly target: T;
} & (T extends AnyTaskDefinition
    ? TaskScheduleOptions
    : { readonly deadlineAfter?: never; readonly priority?: never });

/** The refusals of a read or a wait of one run by its ref. */
export type ReadRefusal =
  | RunNotFound
  | RunDroppedByRetention
  | RunNotFoundMayStillCommit
  | RunOfAnotherDefinition
  | InvalidCall
  | DeployError
  | TransientError;

/** The refusals that a recorded call of durable code records (a replay takes the same branch). */
type RecordedRefusal = RunNotFound | RunDroppedByRetention | RunNotFoundMayStillCommit | RunOfAnotherDefinition | InvalidCall;

/** The result of a send with no key: it never lists `KEY_CONFLICT`. */
export type SendResult<R> = Ok<Sent<R>> | RunLimitFull | OutcomeUnknown<Sent<R>, RunLimitFull> | InvalidCall | DeployError | TransientError;

/** The result of a send with a key (`key: Once`). */
type KeyedSendResult<R> =
  | Ok<Sent<R>>
  | KeyConflict
  | RunLimitFull
  | OutcomeUnknown<Sent<R>, KeyConflict | RunLimitFull>
  | InvalidCall
  | DeployError
  | TransientError;

/** The result of a start with no key: it never lists `KEY_CONFLICT`. */
export type StartResult<R> =
  | Ok<Started<R>>
  | RunLimitFull
  | OutcomeUnknown<Started<R>, RunLimitFull>
  | InvalidCall
  | DeployError
  | TransientError;

/** The result of a start with a key (`key: Once`). */
type KeyedStartResult<R> =
  | Ok<Started<R>>
  | KeyConflict
  | RunLimitFull
  | OutcomeUnknown<Started<R>, KeyConflict | RunLimitFull>
  | InvalidCall
  | DeployError
  | TransientError;

type SignalRepeatRefusal =
  | RunNotFound
  | RunDroppedByRetention
  | RunNotFoundMayStillCommit
  | RunOfAnotherDefinition
  | SignalRefusedWorkflowRunEnding
  | SignalRefusedWorkflowRunEnded
  | SignalBufferFull
  | SignalDedupKeyConflict;

type SignalRefusal = SignalRepeatRefusal | InvalidCall | DeployError | TransientError;

type SignalResult<S> = Ok<S> | SignalRefusal | OutcomeUnknown<S, SignalRepeatRefusal>;

type SignalOrStartRepeatRefusal =
  | KeyConflict
  | KeyRunEnding
  | KeyRunEndedInsideWindow
  | KeyRunEndedKeyKeptForever
  | RunLimitFull
  | SignalBufferFull
  | SignalDedupKeyConflict;

type SignalOrStartRefusal = SignalOrStartRepeatRefusal | InvalidCall | DeployError | TransientError;

type RecordedSignalOrStartRefusal = SignalOrStartRepeatRefusal | InvalidCall;

/** A command of the app or of the no-wait app: its answer `A`, the refusals `R` of its target's state, a lost reply, or
 * a read refusal of its target. */
export type CommandResult<A, R> = Ok<A> | RunAlreadyEnded | R | OutcomeUnknown<A, RunAlreadyEnded | R> | ReadRefusal;

/** A recorded command of durable code. */
type RecordedCommandResult<A, R> = Ok<A> | RunAlreadyEnded | R | CommandOnOwnRun | RecordedRefusal;

/** How a workflow run ended: the outcome of a child run, and the end that a run end hook gets. */
export type RunEnd<O, E> = Ok<O> | Declared<E> | SystemFailure | Cancelled | DeadlinePassed | EndJoinNotMet;

type UnblockRefusal = CommandNotAllowedInState | NotQuarantined | QuarantineNotCurrent;

type VersionMoveRefusal =
  | CommandNotAllowedInState
  | VersionMoveOfGraphRun
  | VersionMoveChangesRunLimit
  | VersionMoveDropsBufferedSignal;

export type TaskWaitResult<O, E> =
  | Ok<O>
  | Declared<E>
  | SystemFailure
  | Cancelled
  | DeadlinePassed
  | WaitTimedOut<TaskRunStateCode>
  | ValueErased
  | ReadRefusal;

export type WorkflowWaitResult<O, E> =
  | Ok<O>
  | Declared<E>
  | SystemFailure
  | Cancelled
  | DeadlinePassed
  | EndJoinNotMet
  | WaitTimedOut<WorkflowRunStateCode>
  | ValueErased
  | ReadRefusal;

type TaskRerunRepeatRefusal =
  | RerunRefusedSourceCompleted
  | RerunRefusedSourceNotEnded
  | KeyConflict
  | RunLimitFull
  | RunNotFound
  | RunDroppedByRetention
  | RunNotFoundMayStillCommit
  | RunOfAnotherDefinition;

type WorkflowRerunRepeatRefusal = TaskRerunRepeatRefusal | RerunSourceIsChild;

type RerunRefusal = RerunRefusedSourceCompleted | RerunRefusedSourceNotEnded | KeyConflict | RunLimitFull | ReadRefusal;

type StepReadRefusal = StepNotInGraph | StepNotRecordedYet | GraphNotBuiltYet | ValueErased | ReadRefusal;

/** `signalOrStart`: the key's open run took the signal (`started` false), or a new run started with it. */
export interface SignaledOrStarted<R, S> {
  readonly run: R;
  readonly started: boolean;
  readonly signal: S;
}

// =====================================================================================================================
// Inside a worker: wait members, signals and the end request
// =====================================================================================================================

type WaitMemberKind = "Pending" | "ChangeOf" | "SignalArrival";

type AnswerOf<W> = W extends WaitMember<infer A, WaitMemberKind> ? A : never;

type WaitMemberCount = 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8;

/** A type error for a signal with no reply type (`R` is `never`). */
type TakesReply<R> = [R] extends [never] ? { readonly "a signal with no reply type has no reply": never } : unknown;

/** Wait members on another run; each answers as the matching app wait. */
export interface ChangeOfNamespace {
  /** Waits for a task run to end (omits `END_JOIN_NOT_MET`). */
  end<I, O, E>(
    run: TaskRunRef<I, O, E>,
  ): WaitMember<
    StepOutcome<O, E> | RunEndedValueTooLarge | WaitTargetRunsInsideWakeUp | ValueErased | RecordedRefusal,
    "ChangeOf"
  >;
  /** Waits for a workflow run to end. */
  end<I, O, E>(
    run: WorkflowRunRef<I, O, E>,
  ): WaitMember<RunEnd<O, E> | RunEndedValueTooLarge | ValueErased | RecordedRefusal, "ChangeOf">;
  /** Waits for the next state change of a workflow run after `after` (absent: returns the current state immediately). A
   * task run has no state wait: wait for its end (`ChangeOf.end`) or a published value (`ChangeOf.published`). */
  state(
    run: AnyWorkflowRunRef,
    after?: ChangeToken | undefined,
  ): WaitMember<Ok<Seen<WorkflowRunState>> | TokenOfAnotherRun | RecordedRefusal, "ChangeOf">;
  /** Waits for the next published value after `after` (absent: returns the latest value if already published, or waits
   * for the first publish). */
  published<V>(
    run: AnyTaskRunRef | AnyWorkflowRunRef,
    published: PublishedValue<V>,
    after?: ChangeToken | undefined,
  ): WaitMember<Ok<Seen<V>> | TokenOfAnotherRun | WaitTargetRunsInsideWakeUp | ValueErased | RecordedRefusal, "ChangeOf">;
  /** Waits for the reply to a signal sent with a reply type. */
  reply<R>(
    sent: SignalAwaitingReply<R>,
  ): WaitMember<Ok<R> | ReplyNotComing | RunDroppedByRetention | ValueErased, "ChangeOf">;
}

// =====================================================================================================================
// Inside a worker: task attempts
// =====================================================================================================================

interface CommandOptions {
  /** Required operator or run reason (1 to 1,024 UTF-8 bytes). */
  readonly reason: string;
}

/** The commands that every caller has, with its own result form `C<A, R>`. */
interface RunCommands<Self extends "APP" | "NO_WAIT" | "RECORDED"> {
  cancel(
    run: AnyTaskRunRef,
    options: CommandOptions & { readonly scope: CancelScope },
  ): Promise<CommandResultOf<Self, CommandApplied, CancelRefusedTaskRunning | TaskRunIsStepOfWorkflowRun>>;
  /** A cancel of a workflow run that is quarantined while ending lifts the quarantine and keeps the run's intended end
   * (`QUARANTINE_LIFTED_BY_OPERATOR_CANCEL`, `QUARANTINE_LIFTED_BY_RUN_CANCEL`). */
  cancel(
    run: AnyWorkflowRunRef,
    options: CommandOptions & { readonly runningSteps: RunningSteps },
  ): Promise<CommandResultOf<Self, CommandApplied, CommandNotAllowedInState>>;
  /** Nothing new starts; running work finishes. */
  pause(run: AnyWorkflowRunRef, options: CommandOptions): Promise<CommandResultOf<Self, CommandApplied, CommandNotAllowedInState>>;
  resume(run: AnyWorkflowRunRef, options: CommandOptions): Promise<CommandResultOf<Self, CommandApplied, CommandNotAllowedInState>>;
  /** Lets a quarantined run go on after its cause is fixed; `quarantine` must be its current one. */
  unblock(
    run: AnyWorkflowRunRef,
    options: CommandOptions & { readonly quarantine: QuarantineId },
  ): Promise<CommandResultOf<Self, CommandApplied, UnblockRefusal>>;
  /** Ends the workflow run as `FAILED` (`FAILED_BY_OPERATOR` or `FAILED_BY_RUN`) and cancels open steps; `runningSteps`
   * controls already-running steps. */
  fail(
    run: AnyWorkflowRunRef,
    options: CommandOptions & { readonly runningSteps: RunningSteps },
  ): Promise<CommandResultOf<Self, CommandApplied, CommandNotAllowedInState>>;
  /** Asks a durable function run to end: delivers the built-in end request once; its code decides. If the run has not
   * ended after `window` (> 0, no maximum), it ends cancelled. A graph run refuses it
   * (`GRAPH_RUN_REFUSES_END_REQUEST`). */
  requestEnd(
    run: AnyWorkflowRunRef,
    options: CommandOptions & { readonly window: Duration },
  ): Promise<CommandResultOf<Self, EndRequestRecorded, CommandNotAllowedInState | GraphRunRefusesEndRequest>>;
  /** Moves an open durable function run to another registered version, checked by replay at its next wake-up. After a
   * successful move, obtain a new typed ref from the target version definition (or use `WorkflowRunRef.ofId`). */
  moveToVersion(
    run: AnyWorkflowRunRef,
    options: CommandOptions & { readonly version: number },
  ): Promise<CommandResultOf<Self, VersionMoveRecorded, VersionMoveRefusal>>;
}

type CommandResultOf<Self, A, R> = Self extends "APP"
  ? CommandResult<A, R>
  : Self extends "NO_WAIT"
    ? CommandResult<A, R | CommandOnOwnRun>
    : RecordedCommandResult<A, R>;

type RepeatResult<S, R> =
  | Ok<Repaired<S>>
  | R
  | RepeatRefusedFirstCallNotCommitted
  | OutcomeUnknowable
  | OutcomeUnknown<S, R>
  | DeployError
  | TransientError;

type RecordedSignalRefusal =
  | RunNotFound
  | RunDroppedByRetention
  | RunNotFoundMayStillCommit
  | RunOfAnotherDefinition
  | SignalRefusedWorkflowRunEnding
  | SignalRefusedWorkflowRunEnded
  | SignalBufferFull
  | SignalDedupKeyConflict
  | InvalidCall;

interface NodeOptions {
  readonly waitsFor?: Join | undefined;
}

/** `ops.checkLive` found problems of this build against the live database. An answer. */
export interface LiveCheckProblems {
  readonly ok: false;
  readonly kind: "LIVE_CHECK_PROBLEMS";
  readonly problems: readonly [ConfigProblem, ...ConfigProblem[]];
}

export type DeferredCallValueType = TextIdParser<DeferredCall<EncodedValue, Refusal>>;

/** One item of a batch, with its own options. `delay`: a duration or a timestamp before the run may start. `queue`
 * (absent: the task's queue) exists on a `sendBatch` item only (`D` is `Deadline`). */
export interface BatchItem<I, D = Deadline> {
  readonly input: I;
  readonly key?: Once | undefined;
  readonly deadline?: D | undefined;
  readonly delay?: Duration | Date | undefined;
  readonly priority?: number | undefined;
  readonly retention?: Retention | undefined;
  readonly queue?: (D extends Deadline ? Queue : never) | undefined;
}

type UnkeyedBatchItem<I, D = Deadline> = Omit<BatchItem<I, D>, "key"> & { readonly key?: never };

/** One item of a keyed batch: the item carries its `key`. */
export type KeyedBatchItem<I, D = Deadline> = BatchItem<I, D> & { readonly key: Once };

/** `TransientError` (retry `LATER`): the lazy connect, or a short read on the client's own pool, failed before the
 * caller's statements ran. The caller's own transaction is untouched; the same call can run again in it. */
type CallerTransactionRefusal = CallerTransactionFailed | InvalidCall | DeployError | TransientError;

type TxBatchRefusal = BatchItemRefused | CallerTransactionRefusal;

type UnkeyedSendApplyRefusal = RunLimitFull | IdRangeClosed;

type KeyedSendApplyRefusal = KeyConflict | RunLimitFull | IdRangeClosed;

type UnkeyedStartApplyRefusal = RunLimitFull | IdRangeClosed;

type KeyedStartApplyRefusal = KeyConflict | RunLimitFull | IdRangeClosed;

type SignalApplyRefusal =
  | RunNotFound
  | RunDroppedByRetention
  | RunNotFoundMayStillCommit
  | RunOfAnotherDefinition
  | SignalRefusedWorkflowRunEnding
  | SignalRefusedWorkflowRunEnded
  | SignalBufferFull
  | SignalDedupKeyConflict
  | ValueErased;

type SignalOrStartApplyRefusal =
  | KeyConflict
  | KeyRunEnding
  | KeyRunEndedInsideWindow
  | KeyRunEndedKeyKeptForever
  | RunLimitFull
  | SignalBufferFull
  | SignalDedupKeyConflict
  | IdRangeClosed
  | ValueErased;

type TaskRerunApplyRefusal =
  | RunNotFound
  | RunDroppedByRetention
  | RunOfAnotherDefinition
  | RerunRefusedSourceCompleted
  | RerunRefusedSourceNotEnded
  | RunLimitFull
  | IdRangeClosed;

type KeyedTaskRerunApplyRefusal = TaskRerunApplyRefusal | KeyConflict;

type WorkflowRerunApplyRefusal = TaskRerunApplyRefusal | RerunSourceIsChild;

type KeyedWorkflowRerunApplyRefusal = WorkflowRerunApplyRefusal | KeyConflict;

type BatchApplyRefusal = BatchItemRefused | BatchItemRunLimitFull | IdRangeClosed;

export interface RunFilterNamespace {
  /** Lists open or non-completed task runs (completed task runs are read from the event feed, not run lists). `task`:
   * a definition or a plain registered task name. */
  taskRuns(options?: {
    readonly task?: AnyTaskDefinition | string | undefined;
    readonly state?: Exclude<TaskRunStateCode, "ENDED"> | undefined;
    readonly end?: Exclude<RunEndKind, "COMPLETED"> | undefined;
    readonly before?: Date | undefined;
  }): RunFilter;
  /** Lists workflow runs. `workflow`: a definition (one version) or a plain registered workflow name (all versions). */
  workflowRuns(options?: {
    readonly workflow?: AnyWorkflowDefinition | string | undefined;
    readonly state?: WorkflowRunStateCode | undefined;
    readonly end?: RunEndKind | undefined;
    readonly before?: Date | undefined;
  }): RunFilter;
  /** Lists quarantined workflow runs. `workflow`: a definition (one version) or a plain registered workflow name (all
   * versions). `reasons`: absent means every reason. */
  quarantined(options?: {
    readonly workflow?: AnyWorkflowDefinition | string | undefined;
    readonly reasons?: readonly QuarantineReason[] | undefined;
    readonly before?: Date | undefined;
  }): RunFilter;
  notCompletedTaskRuns(options?: {
    readonly task?: AnyTaskDefinition | string | undefined;
    readonly before?: Date | undefined;
  }): RunFilter;
  notCompletedWorkflowRuns(options?: {
    readonly workflow?: AnyWorkflowDefinition | string | undefined;
    readonly before?: Date | undefined;
  }): RunFilter;
  /** Lists task runs currently in `CLAIMED`, `RUNNING`, or `CANCELLING` using a bounded scan of open runs (at most
   * 10,000 entries scanned per page; a page may return empty `items` with `nextPage` present and
   * `scanLimitReached: true` — continue paging until `nextPage` is absent). */
  liveTaskRuns(options?: { readonly task?: AnyTaskDefinition | string | undefined }): RunFilter;
  childrenOf(run: AnyWorkflowRunRef): RunFilter;
  stepsOf(run: AnyWorkflowRunRef): RunFilter;
  rerunsOf(run: AnyTaskRunRef | AnyWorkflowRunRef): RunFilter;
}

interface PageOptions {
  /** Requested items per page (1 to 1,000). */
  readonly pageSize: number;
  readonly after?: PageCursor | undefined;
}

type ScheduleRefusal = ScheduleWasRemoved | InvalidCall | DeployError | TransientError;

type FeedRefusal = OutcomeUnknownCallAgain | InvalidCall | DeployError | TransientError;

interface SendOptions {
  readonly deadline?: Deadline | undefined;
  /** A duration or a timestamp before the run may start. */
  readonly delay?: Duration | Date | undefined;
  /** Absent: the queue's priority. */
  readonly priority?: number | undefined;
  /** Absent: the task's retention. A class that no registered task definition declares answers `DeployError`
   * (`RETENTION_CLASS_NOT_REGISTERED`). */
  readonly retention?: Retention | undefined;
  /** Absent: the task's queue. */
  readonly queue?: Queue | undefined;
}

interface StartOptions {
  /** Absent: the workflow version's deadline. */
  readonly deadline?: Duration | undefined;
  /** A duration or a timestamp before the run may start. */
  readonly delay?: Duration | Date | undefined;
  /** Absent: the workflow's queue priority. */
  readonly priority?: number | undefined;
  /** Absent: the workflow version's retention. A class that no registered workflow definition declares answers
   * `DeployError` (`RETENTION_CLASS_NOT_REGISTERED`). */
  readonly retention?: Retention | undefined;
}

type BatchResult<S> =
  | Ok<BatchSent<S>>
  | BatchItemRefused
  | BatchItemRunLimitFull
  | OutcomeUnknown<BatchSent<S>, BatchItemRefused | BatchItemRunLimitFull>
  | InvalidCall
  | DeployError
  | TransientError;

export interface HorsiesNamespace {
  /** Checks the configuration and the definitions, with no I/O. `worker` absent: a sender-only process. `scheduler`
   * absent: no scheduler. `valueCodec` absent: values are stored as they are. It parses the database settings and reads
   * no file (`DATABASE_CONNECTION_SETTINGS_UNREADABLE` shows at the first connect). `refuseSendsAndStarts`: when true, this
   * process refuses external `send`, `sendBatch`, `start`, `startBatch`, `signalOrStart`, and `rerun` calls
   * (`SENDS_AND_STARTS_TURNED_OFF`), for rolling deploys (default false). */
  create(
    definitions: Definitions,
    options: {
      readonly database: Database;
      readonly worker?: Worker | undefined;
      readonly scheduler?: Scheduler | undefined;
      readonly appDatabases?: readonly AppDatabase[] | undefined;
      readonly telemetry?: Telemetry | undefined;
      readonly valueCodec?: ValueCodec | undefined;
      readonly refuseSendsAndStarts?: boolean | undefined;
    },
  ): Ok<Horsies> | InvalidConfig;
}

// =====================================================================================================================
// The test runtime: the real engine on a real PostgreSQL test database; it fakes only the clock and injected faults.
// =====================================================================================================================

export interface TestRuntimeNamespace {
  /** Makes a fresh horsies schema in the test database at `url` and registers `definitions` on an in-process worker:
   * it needs no worker profile and runs every execution mode in this process. `wakeUpCrashLimit`: a test value,
   * 1 to 1,000, default 3 (an app declares its own in `WorkflowPolicy`). Refuses a database that holds a production schema
   * (`TEST_DATABASE_IS_PRODUCTION`), and a test database that another live runtime holds (`TEST_DATABASE_IN_USE`):
   * run parallel tests on separate test databases. */
  create(
    definitions: Definitions,
    options: { readonly url: string; readonly wakeUpCrashLimit?: number | undefined },
  ): Promise<Ok<TestRuntime> | InvalidConfig | InvalidCall | DeployError | TransientError>;
}
