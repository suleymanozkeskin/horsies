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

export const brand: unique symbol = Symbol("horsies.brand");
export const phantom: unique symbol = Symbol("horsies.phantom");

// =====================================================================================================================
// Units
// =====================================================================================================================

/** A length of time. A call that takes it refuses a value out of its bound (`INVALID_CALL`, `DURATION_OUT_OF_RANGE`).
 * A length of time in a definition is whole microseconds, at most 100,000 years. */
export interface Duration {
  readonly [brand]: "Duration";
  readonly milliseconds: number;
}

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

/** The call succeeded. `value` is its success value. */
export interface Ok<T> {
  readonly ok: true;
  readonly kind: "OK";
  readonly value: T;
}

/** A task body or a durable function body ends with a declared error. Used only as a return value from a task or
 * durable function body. Callers (`wait`, `runStep`, `runChild`) receive declared errors directly in the result union,
 * not wrapped in `Err`. */
export interface Err<E> {
  readonly ok: false;
  readonly error: E;
}

/** What a task body returns. `E` is the union of the task's declared errors; a task with none omits it. */
export type TaskResult<T, E = never> = Ok<T> | Err<E>;

/** A programmer defect or a catastrophic failure. It is thrown immediately, never returned. */

/** When the same call can succeed after a refusal, and what to do. Each value has one meaning.
 * - `AFTER_CALL_CHANGE`: the same call is refused again; change the call or its input.
 * - `NEVER`: the target is gone for good; drop the call.
 * - `AFTER_DEPLOYMENT_CHANGE`: the same call can succeed after an operator changes the deployment.
 * - `LATER`: nothing was written; the same call later can succeed with no other change.
 * - `AFTER_TARGET_STATE_CHANGE`: nothing was written; the target's state refuses the call now.
 * - `ONLY_AS_REPEAT`: the reply was lost after the commit may have happened; repair it with `app.repeat`.
 * - `SAME_CALL_AGAIN`: the reply was lost, and the call sets a value; the same call again repairs it.
 * - `RECONCILE_BY_IDS`: no call can tell whether the first call committed; reconcile with the ids that it holds.
 * - `AFTER_CALLER_TRANSACTION_RESTART`: the caller's transaction is aborted; roll it back and run it again. */
export type RetryCondition =
  | "AFTER_CALL_CHANGE"
  | "NEVER"
  | "AFTER_DEPLOYMENT_CHANGE"
  | "LATER"
  | "AFTER_TARGET_STATE_CHANGE"
  | "ONLY_AS_REPEAT"
  | "SAME_CALL_AGAIN"
  | "RECONCILE_BY_IDS"
  | "AFTER_CALLER_TRANSACTION_RESTART";

/** The causes of `TransientError`. `DATABASE_STATEMENT_COMPLETION_UNKNOWN` occurs only on read-only calls where
 * PostgreSQL returned SQLSTATE 40003. */
export type TransientCode =
  | "DATABASE_UNREACHABLE"
  | "DATABASE_CONNECTION_LOST"
  | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED"
  | "DATABASE_SERVER_RESOURCES_EXHAUSTED"
  | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT"
  | "DATABASE_TRANSACTION_ROLLED_BACK"
  | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT"
  | "DATABASE_SERVER_UNAVAILABLE"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN"
  | "ID_RANGE_NOT_OPEN"
  | "KEY_MOVED_DURING_CALL"
  | "APP_DATABASE_UNREACHABLE";

/** The causes of `DeployError`. */
export type DeployCode =
  | "DATABASE_SERVER_DISK_FULL"
  | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_PERMISSION_DENIED"
  | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT"
  | "SCHEMA_MIGRATION_BLOCKED_BY_OLDER_WORKERS"
  | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT"
  | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_READ_ONLY"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED"
  | "DATABASE_DROPPED"
  | "TASK_NOT_REGISTERED"
  | "WORKFLOW_VERSION_NOT_REGISTERED"
  | "NAME_NEVER_REGISTERED"
  | "QUEUE_NOT_REGISTERED"
  | "QUEUE_NOT_SERVED_FOR_TASK_MODE"
  | "RETENTION_CLASS_NOT_REGISTERED"
  | "RUN_LIMIT_NOT_REGISTERED"
  | "RUN_LIMIT_OF_DEFINITION_DIFFERS"
  | "SCHEDULE_NOT_REGISTERED"
  | "SCHEDULE_TARGET_NOT_REGISTERED"
  | "CLUSTER_SETTINGS_NOT_REGISTERED"
  | "SENDS_AND_STARTS_TURNED_OFF"
  | "CLIENT_CLOCK_SKEW_TOO_LARGE"
  | "VALUE_OVER_REGISTERED_LIMIT"
  | "BATCH_TOO_LARGE"
  | "CALLER_CONNECTION_OTHER_DATABASE"
  | "APP_DATABASE_READ_REFUSED"
  | "RUN_VALUE_UNREADABLE"
  | "RUN_ERROR_CODE_UNKNOWN"
  | "VALUE_CODEC_REFUSED"
  /** The cluster has the maximum number of distinct end hook targets (task and deadline, or workflow version); a
   * deadline computed per call adds one each time. */
  | "END_HOOK_TARGET_MAXIMUM_REACHED"
  /** `PGPASSWORD`, a TLS file, `~/.pgpass`, or the user name cannot be read. `create` parses the settings and reads no
   * file; the files are read at the first connect, so this shows at the first call that needs the database. `detail`
   * names the source. */
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  /** A run limit of the definitions differs from the run limit that the database stores under its name (reuse
   * time, behavior when full, key field or scope). `detail` names the field. */
  | "RUN_LIMIT_DEFINITION_CONFLICT"
  /** A task is registered with another run limit or another scope than the database stores for its name. */
  | "TASK_RUN_LIMIT_CONFLICT"
  /** A workflow is registered in the other form (graph or durable function) than the database stores for its
   * name. */
  | "WORKFLOW_FORM_CONFLICT"
  /** A workflow version differs from the definition that the database stores under its number. `detail` names the
   * field. */
  | "VERSION_DEFINITION_CONFLICT"
  /** A code schedule has the name of a schedule that data owns. Code does not take the name over. */
  | "SCHEDULE_NAME_OWNED_BY_DATA"
  /** The host name of the worker process is empty or longer than the registry stores. The worker registers with
   * its host name. */
  | "WORKER_HOST_NAME_INVALID"
  /** A registry table of the database has no free id left. `detail` names the table. */
  | "REGISTRY_ID_RANGE_EXHAUSTED"
  /** The profile asks for `OWN_CORE` placement and the platform is not Linux. */
  | "WORKER_PLACEMENT_NOT_ON_LINUX"
  /** The CPUs that the worker process may use cannot be read, so `OWN_CORE` placement cannot be planned. */
  | "WORKER_ALLOWED_CPUS_UNREADABLE"
  /** The profile asks for `OWN_CORE` placement and the CPUs that the worker may use hold fewer than 2 physical
   * cores. */
  | "WORKER_TOO_FEW_CORES_FOR_OWN_CORE"
  /** The sibling threads of a CPU cannot be read, so `OWN_CORE` placement cannot be planned. */
  | "WORKER_CPU_TOPOLOGY_UNREADABLE"
  /** The threads of the worker process cannot be listed, so they cannot be placed on their CPUs. */
  | "WORKER_THREADS_UNLISTED"
  /** The worker process has more threads than the placement handles. */
  | "WORKER_THREADS_ABOVE_MAXIMUM"
  /** The operating system refused to set the CPUs of a worker thread. */
  | "WORKER_THREAD_CPUS_REFUSED"
  /** The `ChildProcessStart` hook of a child process failed or ran past its `max_duration`. The worker stops and
   * does not restart the child. */
  | "CHILD_START_HOOK_FAILED"
  /** A child process slot used all its boot attempts and no child came up. `detail` names the last failure. */
  | "CHILD_BOOT_ATTEMPTS_EXHAUSTED"
  /** A child process slot met a defect again and again, with no finished task between them. `detail` names the
   * last one. */
  | "CHILD_SLOT_DEFECTS_REPEATED"
  /** The settled memory of a ready child process is at or above the memory limit of its kind. The app does not
   * fit the per-child budget. */
  | "CHILD_BASELINE_OVER_LIMIT"
  /** `LISTEN` on the session URL was accepted and the `NOTIFY` did not arrive in time. The URL does not keep
   * session state (for example a transaction pooler). Set a direct or session-pooled session URL. */
  | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  /** `LISTEN` on the relay of an app database was accepted and a `NOTIFY` through the app database URL did not
   * arrive in time. The URL goes through a transaction pooler or reaches another database. */
  | "APP_DATABASE_RELAY_LISTEN_NOT_DELIVERED"
  /** The process listener holds the most subscriptions it takes, so the worker cannot subscribe the channels of
   * its served routes. */
  | "LISTENER_SUBSCRIPTION_LIMIT_REACHED";

/** The causes of `InvalidCall`: a value refused at the call boundary. */
export type InvalidCallCode =
  | "INPUT_REFUSED"
  | "PAYLOAD_REFUSED"
  | "VALUE_TOO_LARGE"
  | "DEADLINE_NOT_AFTER_DUE_TIME"
  | "DUE_TIME_OVER_MAXIMUM"
  | "COUNT_OUT_OF_RANGE"
  | "TEXT_SIZE_OUT_OF_RANGE"
  | "DURATION_OUT_OF_RANGE"
  | "DURATION_OVER_MAXIMUM"
  | "BYTE_SIZE_OUT_OF_RANGE"
  | "TIME_ZONE_MISSING"
  | "TIME_ZONE_PRESENT"
  | "NAME_INVALID"
  | "TEXT_FORM_MALFORMED"
  | "TEXT_OF_ANOTHER_KIND"
  | "TEXT_FROM_NEWER_FORMAT"
  | "TEXT_OF_ANOTHER_DEFINITION"
  | "TEXT_OF_ANOTHER_LIST"
  | "SIGNAL_NOT_DECLARED"
  | "PUBLISHED_VALUE_NOT_DECLARED"
  | "STEP_OF_ANOTHER_DEFINITION"
  | "NODE_ID_ON_DURABLE_FUNCTION_RUN"
  | "NO_NODE_NAMED"
  | "GRAPH_BUILD_REFUSED"
  | "APP_DATABASE_NOT_IN_CONFIG"
  | "CALLER_TRANSACTION_NOT_OPEN"
  | "CURSOR_OF_ANOTHER_LIST"
  | "KEY_REPEATED_IN_BATCH"
  | "BATCH_ITEM_OF_ANOTHER_DEFINITION"
  | "CALL_OF_ANOTHER_DATABASE"
  | "NOT_A_FIRE_TIME_OF_PATTERN"
  | "WORKER_CONFIG_MISSING"
  | "TEST_DATABASE_IS_PRODUCTION"
  | "TEST_DATABASE_IN_USE"
  | "FEED_START_POSITION_OUT_OF_RANGE"
  | "RUN_LIMIT_HAS_NO_KEY_FIELD"
  | "RUN_LIMIT_NOT_KEYED_BY_CREATING_RUN"
  | "STEP_NOT_IN_SEGMENT"
  | "RUN_LIMIT_KEY_MISSING"
  | "ERROR_CODE_TEXT_INVALID"
  | "END_HOOK_TARGET_NOT_QUEUED_TASK"
  | "RUN_LIMIT_KEY_ON_END_HOOK_TARGET"
  | "WAIT_NEEDS_UNTIL"
  | "WAIT_ALL_SIGNAL_NOT_EARLY"
  | "TIME_BEFORE_MINIMUM"
  | "TIME_NOT_WHOLE_MICROSECONDS"
  | "DURATION_NOT_WHOLE_MICROSECONDS";

/** Every refusal code in horsies. No two causes share a code. */
export type RefusalCode = Refusal["code"];

/** The call that a refusal names, and the call whose next reply a test runtime can lose: one value per call. */
export type CallName =
  | "SEND"
  | "SEND_BATCH"
  | "START"
  | "START_BATCH"
  | "SIGNAL"
  | "SIGNAL_OR_START"
  | "RERUN"
  | "REPEAT"
  | "RUN_FOR_KEY"
  | "CALL_ANSWER"
  | "WAIT"
  | "WAIT_CHANGE"
  | "WAIT_PUBLISHED"
  | "WAIT_REPLY"
  | "WAIT_OUTPUT"
  | "STATE"
  | "INPUT"
  | "PUBLISHED"
  | "ATTEMPTS"
  | "STEPS"
  | "STEP"
  | "END_HOOKS"
  | "HISTORY"
  | "CANCEL_RUN"
  | "PAUSE_WORKFLOW_RUN"
  | "RESUME_WORKFLOW_RUN"
  | "UNBLOCK_WORKFLOW_RUN"
  | "FAIL_WORKFLOW_RUN"
  | "REQUEST_WORKFLOW_END"
  | "MOVE_WORKFLOW_TO_VERSION"
  | "PUBLISH"
  | "READ_PUBLISHED"
  | "WRITE_OUTPUT"
  | "REPLY"
  | "CREATE_SCHEDULE"
  | "CHANGE_SCHEDULE"
  | "REMOVE_SCHEDULE"
  | "PAUSE_SCHEDULE"
  | "RESUME_SCHEDULE"
  | "FIRE_SCHEDULE"
  | "SCHEDULE_STATE"
  | "SCHEDULE_FIRES"
  | "QUEUE_STATE"
  | "PAUSE_QUEUE"
  | "RESUME_QUEUE"
  | "SET_MAX_OPEN"
  | "LIMIT_STATE"
  | "LIMIT_RUNS"
  | "REGISTER_FEED_READER"
  | "UNREGISTER_FEED_READER"
  | "READ_FEED"
  | "FEED_POSITION"
  | "LIST_RUNS"
  | "HEALTH"
  | "DRAIN_WORKER"
  | "REGISTERED_WORKFLOW"
  | "DATABASE_TIME"
  | "CHECK_LIVE"
  | "REPLAY_TEST"
  | "SERVE"
  | "PARSE"
  | "TEST_RUNTIME";

export type NameKind = "TASK" | "WORKFLOW" | "SCHEDULE" | "QUEUE" | "RUN_LIMIT";

/** A target named by its registered name. */
export interface NamedTarget {
  readonly kind: NameKind;
  readonly name: string;
}

/** Schema versions carried as the refusal target on schema refusals (`DATABASE_SCHEMA_NEWER_THAN_CLIENT`, `DATABASE_SCHEMA_OLDER_THAN_CLIENT`, `SCHEMA_MIGRATION_BLOCKED_BY_OLDER_WORKERS`). */
export interface SchemaVersions {
  readonly kind: "SCHEMA_VERSIONS";
  readonly found: number;
  readonly build: number;
  readonly oldestServed?: number | undefined;
}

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

/** The database could not serve the call. Nothing was written. The same call later can succeed.
 * (`DATABASE_STATEMENT_COMPLETION_UNKNOWN` occurs only on read-only calls.) */
export interface TransientError extends RefusalBase<"TRANSIENT_ERROR", TransientCode, "LATER"> {}

/** The call is valid, but the deployment is not ready for it. Nothing was written. */
export interface DeployError extends RefusalBase<"DEPLOY_ERROR", DeployCode, "AFTER_DEPLOYMENT_CHANGE"> {}

/** A value of the call is refused at the boundary. Nothing was written. `field` names the argument. */
export interface InvalidCall extends RefusalBase<"INVALID_CALL", InvalidCallCode, "AFTER_CALL_CHANGE"> {
  readonly field: string;
}

// ---------------------------------------------------------------------------------------------------------------------
// Domain refusals: the call is wrong for this target (retry AFTER_CALL_CHANGE)
// ---------------------------------------------------------------------------------------------------------------------

/** The idempotency key names a run made from another request. `existing` is that run. */
export interface KeyConflict extends FlatRefusal<"KEY_CONFLICT", "AFTER_CALL_CHANGE"> {
  readonly existing: TaskRunId | WorkflowRunId;
}

/** A typed ref names a run of another definition. */
export interface RunOfAnotherDefinition extends FlatRefusal<"RUN_OF_ANOTHER_DEFINITION", "AFTER_CALL_CHANGE"> {
  readonly found: NamedTarget;
}

/** (`cancel` of a task run) The task run is a step of a workflow run; command the workflow run. */
export interface TaskRunIsStepOfWorkflowRun extends FlatRefusal<"TASK_RUN_IS_STEP_OF_WORKFLOW_RUN", "AFTER_CALL_CHANGE"> {
  readonly workflowRun: WorkflowRunId;
}

/** (`requestEnd`) The run is a graph run. A graph takes no end request. Stop it gracefully with
 * `cancel(run, { runningSteps: "LET_RUNNING_STEPS_FINISH", ... })`; an end hook sees the end. */
export interface GraphRunRefusesEndRequest extends FlatRefusal<"GRAPH_RUN_REFUSES_END_REQUEST", "AFTER_CALL_CHANGE"> {}

/** The run holds a signal with this dedup key and another payload. */
export interface SignalDedupKeyConflict extends FlatRefusal<"SIGNAL_DEDUP_KEY_CONFLICT", "AFTER_CALL_CHANGE"> {
  readonly firstSentAt: Date;
}

/** A schedule of this name exists (owned by code or by data). Choose another name. */
export interface ScheduleNameTaken extends FlatRefusal<"SCHEDULE_NAME_TAKEN", "AFTER_CALL_CHANGE"> {}

/** (test runtime) `runUntilIdle` ran `maxSteps` steps and work is still due. Steps already run remain committed in the
 * test database. */
export interface StepLimitReached extends FlatRefusal<"STEP_LIMIT_REACHED", "AFTER_CALL_CHANGE"> {
  readonly steps: number;
}

/** (`rerun`) The source is a child run; rerun its root. */
export interface RerunSourceIsChild extends FlatRefusal<"RERUN_SOURCE_IS_CHILD", "AFTER_CALL_CHANGE"> {
  readonly root: WorkflowRunId;
}

/** The `ChangeToken` belongs to a different run than the target run. */
export interface TokenOfAnotherRun extends FlatRefusal<"TOKEN_OF_ANOTHER_RUN", "AFTER_CALL_CHANGE"> {}

/** (`ChangeOf`) The target is an inline or database step task run; it runs inside a wake-up. */
export interface WaitTargetRunsInsideWakeUp extends FlatRefusal<"WAIT_TARGET_RUNS_INSIDE_WAKE_UP", "AFTER_CALL_CHANGE"> {}

/** A run's own code commands its own run; return or end it from its code. */
export interface CommandOnOwnRun extends FlatRefusal<"COMMAND_ON_OWN_RUN", "AFTER_CALL_CHANGE"> {}

/** (`newSegment`) Steps are open; wait for them or stop them first. */
export interface NewSegmentWithOpenSteps extends FlatRefusal<"NEW_SEGMENT_WITH_OPEN_STEPS", "AFTER_CALL_CHANGE"> {
  readonly openSteps: number;
}

/** (`moveToVersion`) A graph run cannot move to another version. */
export interface VersionMoveOfGraphRun extends FlatRefusal<"VERSION_MOVE_OF_GRAPH_RUN", "AFTER_CALL_CHANGE"> {}

/** (`moveToVersion`) The target version names another run limit. */
export interface VersionMoveChangesRunLimit extends FlatRefusal<"VERSION_MOVE_CHANGES_RUN_LIMIT", "AFTER_CALL_CHANGE"> {}

/** (`moveToVersion`) The run buffers a signal that the target version does not declare. */
export interface VersionMoveDropsBufferedSignal extends FlatRefusal<"VERSION_MOVE_DROPS_BUFFERED_SIGNAL", "AFTER_CALL_CHANGE"> {
  readonly signal: string;
}

/** (`schedules.fire`) Another run took this fire time. */
export interface FireTimeTakenByAnotherRun extends FlatRefusal<"FIRE_TIME_TAKEN_BY_ANOTHER_RUN", "AFTER_CALL_CHANGE"> {
  readonly run: TaskRunId | WorkflowRunId;
}

/** (`feed.read`) `after` is above every position that the reader was given. */
export interface FeedPositionAheadOfReader extends FlatRefusal<"FEED_POSITION_AHEAD_OF_READER", "AFTER_CALL_CHANGE"> {}

/** (`schedules.change`, `remove`) The schedule is owned by code; change the code. */
export interface ScheduleOwnedByCode extends FlatRefusal<"SCHEDULE_OWNED_BY_CODE", "AFTER_CALL_CHANGE"> {}

/** One item of a batch was refused, so the batch wrote nothing. `item` is the 0-based item index; `cause` is the
 * item's refusal. */
export interface BatchItemRefused extends FlatRefusal<"BATCH_ITEM_REFUSED", "AFTER_CALL_CHANGE"> {
  readonly item: number;
  readonly cause: KeyConflict | InvalidCall;
}

// ---------------------------------------------------------------------------------------------------------------------
// Domain refusals: the target is gone for good (retry NEVER)
// ---------------------------------------------------------------------------------------------------------------------

/** No run has this id, and its time-bounded id range is closed for new writes. */
export interface RunNotFound extends FlatRefusal<"RUN_NOT_FOUND", "NEVER"> {}

/** The id belongs to a time-bounded id range already dropped by retention: if the run existed, its record is gone. */
export interface RunDroppedByRetention extends FlatRefusal<"RUN_DROPPED_BY_RETENTION", "NEVER"> {}

/** (a command) The run has already ended. Commands are refused even if the run ended in the requested state (for
 * example, cancelling an already-cancelled run). */
export interface RunAlreadyEnded extends FlatRefusal<"RUN_ALREADY_ENDED", "NEVER"> {
  readonly end: RunEndKind;
  readonly endedAt: Date;
}

/** The run is ending; it will never read this signal. */
export interface SignalRefusedWorkflowRunEnding extends FlatRefusal<"SIGNAL_REFUSED_WORKFLOW_RUN_ENDING", "NEVER"> {}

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

/** The schedule of this name was removed; it never fires again. A create of the name makes a new schedule. */
export interface ScheduleWasRemoved extends FlatRefusal<"SCHEDULE_WAS_REMOVED", "NEVER"> {}

/** `app.repeat` found no record of the first call, and its id can no longer be written. Make a new call. */
export interface RepeatRefusedFirstCallNotCommitted extends FlatRefusal<"REPEAT_REFUSED_FIRST_CALL_NOT_COMMITTED", "NEVER"> {}

/** (`unblock`) The run is in no quarantine now. */
export interface NotQuarantined extends FlatRefusal<"NOT_QUARANTINED", "NEVER"> {}

/** (`unblock`) The quarantine id is not the run's current one; an id never becomes current again. `current`: absent
 * when the run is in no quarantine. */
export interface QuarantineNotCurrent extends FlatRefusal<"QUARANTINE_NOT_CURRENT", "NEVER"> {
  readonly current?: QuarantineId | undefined;
}

/** (`rerun`) The source completed. */
export interface RerunRefusedSourceCompleted extends FlatRefusal<"RERUN_REFUSED_SOURCE_COMPLETED", "NEVER"> {}

/** The built graph of the run has no node with this id. */
export interface StepNotInGraph extends FlatRefusal<"STEP_NOT_IN_GRAPH", "NEVER"> {}

/** (`feed.read`) Retention dropped the events below `lowestPosition`; go on from it. */
export interface FeedGap extends FlatRefusal<"FEED_GAP", "NEVER"> {
  readonly lowestPosition: FeedPosition;
}

/** The time-bounded id range for this fire time or call is closed for new writes; no run can be created in it. */
export interface IdRangeClosed extends FlatRefusal<"ID_RANGE_CLOSED", "NEVER"> {}

/** No worker has this id. */
export interface WorkerNotFound extends FlatRefusal<"WORKER_NOT_FOUND", "NEVER"> {}

/** The worker was declared dead; the reaper takes over its work. */
export interface WorkerAlreadyDeclaredDead extends FlatRefusal<"WORKER_ALREADY_DECLARED_DEAD", "NEVER"> {
  readonly deadAt: Date;
}

/** The value was erased (its codec key was destroyed). A read of the state still shows every id, state and time. */
export interface ValueErased extends FlatRefusal<"VALUE_ERASED", "NEVER"> {}

// ---------------------------------------------------------------------------------------------------------------------
// Domain refusals: the target is not ready (retry AFTER_TARGET_STATE_CHANGE)
// ---------------------------------------------------------------------------------------------------------------------

/** The run's limit key has no free place, and the limit declares `whenFull: "REFUSE"`. Nothing was written. */
export interface RunLimitFull extends FlatRefusal<"RUN_LIMIT_FULL", "AFTER_TARGET_STATE_CHANGE"> {
  readonly limit: string;
  readonly maxOpen: number;
}

/** One item of a batch met a full `REFUSE` run limit, so the batch wrote nothing. `item` is the 0-based item index. */
export interface BatchItemRunLimitFull extends FlatRefusal<"BATCH_ITEM_RUN_LIMIT_FULL", "AFTER_TARGET_STATE_CHANGE"> {
  readonly item: number;
  readonly limit: string;
}

/** No run has this id yet, and its time-bounded id range is still open for writes (an in-flight transaction may commit
 * it). */
export interface RunNotFoundMayStillCommit extends FlatRefusal<"RUN_NOT_FOUND_MAY_STILL_COMMIT", "AFTER_TARGET_STATE_CHANGE"> {}

/** The run's state does not allow the command. `state` is the state now. */
export interface CommandNotAllowedInState extends FlatRefusal<"COMMAND_NOT_ALLOWED_IN_STATE", "AFTER_TARGET_STATE_CHANGE"> {
  readonly state: TaskRunStateCode | WorkflowRunStateCode;
}

/** The body runs and the scope is `"ONLY_IF_NOT_RUNNING"`; nothing changed. */
export interface CancelRefusedTaskRunning extends FlatRefusal<"CANCEL_REFUSED_TASK_RUNNING", "AFTER_TARGET_STATE_CHANGE"> {}

/** The run's buffer for this signal name holds `bufferLimit` signals. */
export interface SignalBufferFull extends FlatRefusal<"SIGNAL_BUFFER_FULL", "AFTER_TARGET_STATE_CHANGE"> {
  readonly bufferLimit: number;
}

/** (`rerun`) The source has not ended. */
export interface RerunRefusedSourceNotEnded extends FlatRefusal<"RERUN_REFUSED_SOURCE_NOT_ENDED", "AFTER_TARGET_STATE_CHANGE"> {}

/** (`signalOrStart`) The key's run is ending; the key names it until it ends. */
export interface KeyRunEnding extends FlatRefusal<"KEY_RUN_ENDING", "AFTER_TARGET_STATE_CHANGE"> {
  readonly run: WorkflowRunId;
}

/** (`signalOrStart`) The key names a run that ended; a new run can start after `windowEndsAt`. */
export interface KeyRunEndedInsideWindow extends FlatRefusal<"KEY_RUN_ENDED_INSIDE_WINDOW", "AFTER_TARGET_STATE_CHANGE"> {
  readonly endedRun: WorkflowRunId;
  readonly windowEndsAt: Date;
}

/** (`signalOrStart`) `Once.forever(key)` keeps the key forever, and the key names a run that ended. Only another key can start a run. */
export interface KeyRunEndedKeyKeptForever extends FlatRefusal<"KEY_RUN_ENDED_KEY_KEPT_FOREVER", "AFTER_CALL_CHANGE"> {
  readonly endedRun: WorkflowRunId;
}

/** The durable function has not recorded a step with this number yet. */
export interface StepNotRecordedYet extends FlatRefusal<"STEP_NOT_RECORDED_YET", "AFTER_TARGET_STATE_CHANGE"> {}

/** The graph waits for its first wake-up to build it. */
export interface GraphNotBuiltYet extends FlatRefusal<"GRAPH_NOT_BUILT_YET", "AFTER_TARGET_STATE_CHANGE"> {}

/** No feed reader has this name. */
export interface FeedReaderNotRegistered extends FlatRefusal<"FEED_READER_NOT_REGISTERED", "AFTER_TARGET_STATE_CHANGE"> {}

// ---------------------------------------------------------------------------------------------------------------------
// Recovery refusals
// ---------------------------------------------------------------------------------------------------------------------

/** (`callAnswer`) The caller's transaction committed the deferred call, and its apply was refused for a deployment or
 * validation cause. */
export interface ApplyRefused extends FlatRefusal<"APPLY_REFUSED", "AFTER_DEPLOYMENT_CHANGE"> {
  readonly cause: DeployError | InvalidCall;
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

/** Retention removed the record that `repeat` or `callAnswer` reads. Reconcile using the pre-assigned `runIds` that the
 * call may have created. `runIds` is empty for a lost command that names no run (a queue, limit, schedule or worker
 * command); then reconcile by reading the command's `subject`. */
export interface OutcomeUnknowable extends FlatRefusal<"OUTCOME_UNKNOWABLE", "RECONCILE_BY_IDS"> {
  readonly runIds: readonly (TaskRunId | WorkflowRunId)[];
}

/** A statement failed on the caller's connection, so the caller's transaction is aborted. Roll it back. */
export interface CallerTransactionFailed extends FlatRefusal<"CALLER_TRANSACTION_FAILED", "AFTER_CALLER_TRANSACTION_RESTART"> {
  readonly cause: TransientCode | DeployCode;
}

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

/** The id of a task run. Opaque. Discriminated from `WorkflowRunId` by `kind`. */
export interface TaskRunId extends TextId<"TaskRunId"> {
  readonly kind: "TASK_RUN_ID";
}

export type TaskRunIdValueType = TextIdParser<TaskRunId>;

/** The id of a workflow run (a graph run or a durable function run). Opaque. Discriminated from `TaskRunId` by `kind`. */
export interface WorkflowRunId extends TextId<"WorkflowRunId"> {
  readonly kind: "WORKFLOW_RUN_ID";
}

export type WorkflowRunIdValueType = TextIdParser<WorkflowRunId>;

/** The id of one quarantine of a run. A quarantine id never becomes current again. */
export interface QuarantineId extends TextId<"QuarantineId"> {}

export type QuarantineIdValueType = TextIdParser<QuarantineId>;

export interface WorkerId extends TextId<"WorkerId"> {}

export type WorkerIdValueType = TextIdParser<WorkerId>;

/** The position of one event in the event feed: a (group, index) pair that the user never builds or reads, only saves
 * and passes back. Positions order the events of the feed, one position per event. */
export interface FeedPosition extends TextId<"FeedPosition"> {}

export type FeedPositionValueType = TextIdParser<FeedPosition>;

/** What a reader has seen of a run's state or published value; the next change wait starts after it. */
export interface ChangeToken extends TextId<"ChangeToken"> {}

export type ChangeTokenValueType = TextIdParser<ChangeToken>;

/** Where the next page of a list starts. A cursor of another list refuses `CURSOR_OF_ANOTHER_LIST`. */
export interface PageCursor extends TextId<"PageCursor"> {}

export type PageCursorValueType = TextIdParser<PageCursor>;

/** A task run of one task, with the types of its input, value and declared errors. Made by `task.ref(id)` or given
 * by an answer. A call by this ref checks the run's task (`RUN_OF_ANOTHER_DEFINITION`) and decodes its values. */
export interface TaskRunRef<I, O, E> {
  readonly id: TaskRunId;
  readonly taskName: string;
  readonly [phantom]?: readonly [I, O, E];
}

/** A run of one workflow name + version (a graph or a durable function). One ref type for both forms. */
export interface WorkflowRunRef<I, O, E> {
  readonly id: WorkflowRunId;
  readonly workflowName: string;
  readonly workflowVersion: number;
  readonly [phantom]?: readonly [I, O, E];
}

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

/** A change wait saw `value`. `skipped`: changes between the reader's token and this one. */
export interface Seen<V> {
  readonly value: V;
  readonly token: ChangeToken;
  readonly skipped: number;
}

/** One page of a list (1 to 1,000 items). `nextPage`: absent when the list has no more items. */
export interface Page<T> {
  readonly items: readonly T[];
  readonly nextPage?: PageCursor | undefined;
}

/** A stored value left encoded (from a read by id via `ofId`, or from parsing a stored `OutcomeUnknown` or
 * `DeferredCall`): its text form and byte size. */
export interface EncodedValue {
  readonly text: string;
  readonly sizeBytes: number;
}

/** A declared error left encoded (a read by id): its code and its data. */
export interface EncodedError {
  readonly kind: "ENCODED_ERROR";
  readonly code: string;
  readonly data: EncodedValue;
}

// =====================================================================================================================
// Run ends
// =====================================================================================================================

/** How a run ended (a task run or a workflow run). */
export type RunEndKind = "COMPLETED" | "FAILED" | "CANCELLED" | "DEADLINE_PASSED";

/** How a workflow step ended, as its step end hook sees it: the run end kinds, or `CHILD_RELEASED` (the parent run
 * ended and released the step's child run, which keeps running). */
export type StepEndKind = RunEndKind | "CHILD_RELEASED";

/** Built-in failure codes written by horsies for task runs and workflow steps. `Retry` can name retryable attempt
 * codes; the `DEADLINE_PASSED_*` codes appear in attempt history and are never retryable. */
export type BuiltInCode =
  | "UNHANDLED_EXCEPTION"
  | "RETURN_TYPE_MISMATCH"
  | "RETURN_NOT_A_TASK_RESULT"
  | "STORED_INPUT_UNREADABLE"
  | "RESULT_TOO_LARGE"
  | "TASK_TIMEOUT"
  | "TASK_STUCK"
  | "INLINE_STEP_STOPPED_BY_WAKE_UP_TIME_LIMIT"
  | "ATTEMPT_CRASHED_ITS_CHILD_PROCESS"
  | "ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS"
  | "ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED"
  | "ATTEMPT_LOST_WITH_WORKER"
  | "ATTEMPT_LOST_AT_WORKER_SHUTDOWN"
  | "ATTEMPT_LOST_SEAT_LEASE_EXPIRED"
  | "ATTEMPT_LOST_SEAT_DEFECT"
  | "NEIGHBOUR_BLOCKED_LOOP"
  | "NEIGHBOUR_STUCK"
  | "TASK_BLOCKED_EVENT_LOOP"
  | "DEADLINE_PASSED_BEFORE_ATTEMPT"
  | "DEADLINE_PASSED_WAITING_FOR_LIMIT_PLACE"
  | "DEADLINE_PASSED_WHILE_QUEUE_PAUSED"
  | "STEP_INPUT_REFUSED"
  | "RUN_LIMIT_FULL"
  | "CHILD_DEPTH_LIMIT_REACHED"
  | "SIGNAL_WAIT_TIMED_OUT";

/** The six `ATTEMPT_LOST_...` codes, `NEIGHBOUR_BLOCKED_LOOP` and `NEIGHBOUR_STUCK`: an attempt that a process loss
 * ended and that the attempt did not cause. A retry policy names them with `on: [..., ...PROCESS_LOSS_CODES]`. */
export type PROCESS_LOSS_CODESValueType = readonly BuiltInCode[];

/** Why a workflow run failed when its code returned no declared error. */
export type WorkflowFailureCause = "FAILED_BY_OPERATOR" | "FAILED_BY_RUN" | "END_JOIN_NOT_MET";

/** Why a run ended cancelled.
 * - `TASK_RUN_CANCELLED_BY_OPERATOR`: an operator cancelled the task run.
 * - `CANCELLED_BY_WORKFLOW_ENDING`: a task step was cancelled because its enclosing workflow run was ending.
 * - `STOPPED_BY_WORKFLOW_CODE`: a task step was cancelled by workflow code (`ctx.stopSteps`).
 * - `REFUSED_BY_RUN_LIMIT`: a delayed send/start or a caller-transaction send/start of a `REFUSE` run limit arrived
 *   after delay/commit and found its key full; it never ran. */
export type CancelCause =
  | "TASK_RUN_CANCELLED_BY_OPERATOR"
  | "CANCELLED_BY_WORKFLOW_ENDING"
  | "STOPPED_BY_WORKFLOW_CODE"
  | "CANCELLED_BY_OPERATOR"
  | "CANCELLED_BY_RUN"
  | "CANCELLED_BY_PARENT"
  | "END_REQUEST_ACCEPTED_BY_CODE"
  | "END_WINDOW_PASSED"
  | "END_WINDOW_PASSED_WAITING_FOR_LIMIT_PLACE"
  | "END_WINDOW_PASSED_WHILE_QUEUE_PAUSED"
  | "REFUSED_BY_RUN_LIMIT";

/** Where a run waited when its deadline passed. */
export type DeadlineCause =
  | "DEADLINE_PASSED_BEFORE_ATTEMPT"
  | "DEADLINE_PASSED_WAITING_FOR_LIMIT_PLACE"
  | "DEADLINE_PASSED_WHILE_QUEUE_PAUSED"
  | "WORKFLOW_RUN_DEADLINE_PASSED"
  | "WORKFLOW_RUN_DEADLINE_PASSED_WAITING_FOR_LIMIT_PLACE"
  | "WORKFLOW_RUN_DEADLINE_PASSED_WHILE_QUEUE_PAUSED";

/** The run failed with a cause that horsies wrote. */
export interface SystemFailure {
  readonly ok: false;
  readonly kind: "SYSTEM_FAILURE";
  readonly code: BuiltInCode | WorkflowFailureCause;
  readonly detail: string;
  readonly endedAt: Date;
}

/** The run ended cancelled. Work done before the stop stays done; horsies undoes nothing. */
export interface Cancelled {
  readonly ok: false;
  readonly kind: "CANCELLED";
  readonly cause: CancelCause;
  readonly endedAt: Date;
}

/** The run's deadline passed before it ended. */
export interface DeadlinePassed {
  readonly ok: false;
  readonly kind: "DEADLINE_PASSED";
  readonly cause: DeadlineCause;
  readonly endedAt: Date;
}

/** (graph run) Every node ended and the end join did not hold. `notCompleted`: at most 100 node ids, in end order. */
export interface EndJoinNotMet {
  readonly ok: false;
  readonly kind: "END_JOIN_NOT_MET";
  readonly notCompleted: readonly string[];
  readonly total: number;
  readonly endedAt: Date;
}

/** (graph node) The node never ran: its `waitsFor` join can no longer hold. */
export interface NodeSkipped {
  readonly ok: false;
  readonly kind: "NODE_SKIPPED";
  readonly node: string;
}

type Declared<E> = E extends unknown ? E & { readonly ok: false } : never;

/** The code of a declared error, as an event carries it. Feed and history events never carry the error's `data`; read
 * the run's `outcome` for the full `EncodedError`. */
export interface DeclaredErrorCode {
  readonly kind: "DECLARED_ERROR_CODE";
  readonly code: string;
}

/** A task run that an operator cancel stopped while it was running (its attempt ended at the stop request). */
export interface StoppedAtStopRequest {
  readonly kind: "STOPPED_AT_STOP_REQUEST";
}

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

/** Lifecycle state of a task run. `WAITS_FOR_WORKFLOW_RUN`: a step task waiting until its enclosing workflow run
 * releases it (for example while paused or pending commit). */
export type TaskRunStateCode = "WAITING" | "WAITS_FOR_WORKFLOW_RUN" | "CLAIMED" | "RUNNING" | "CANCELLING" | "ENDED";

/** Lifecycle state of a workflow run. `ENDING`: an end or cancellation is in progress while running steps finish or
 * cancel before the run reaches `ENDED`. */
export type WorkflowRunStateCode =
  | "ACTIVE"
  | "PAUSED"
  | "QUARANTINED"
  | "QUARANTINED_WHILE_PAUSED"
  | "ENDING"
  | "QUARANTINED_WHILE_ENDING"
  | "ENDED";

export type WorkflowCommand = "PAUSE" | "RESUME" | "UNBLOCK" | "FAIL" | "CANCEL" | "REQUEST_END" | "MOVE_TO_VERSION";

/** The `key` of `limits.listRuns` for a `perCreatingRun` limit: the runs created outside any run (top-level,
 * scheduled, and rerun runs). */
export interface CreatedByNoRun {
  readonly kind: "CREATED_BY_NO_RUN";
}

/** A run's place under its run limit. `ARRIVES_WHEN_DUE`: the run has a future due time (`delay`) and will request a
 * limit place when due. `PLACE_RELEASED`: a limited run that ended and gave its place back (a run with no run limit
 * stays `NO_RUN_LIMIT`). */
export type LimitPlace = "NO_RUN_LIMIT" | "HOLDS_PLACE" | "WAITS_FOR_PLACE" | "ARRIVES_WHEN_DUE" | "PLACE_RELEASED";

/** The run was sent or started by a caller outside every run. */
export interface SentByCaller {
  readonly kind: "SENT_BY_CALLER";
}

/** A schedule fired the run. */
export interface ScheduledFire {
  readonly kind: "SCHEDULED_FIRE";
  readonly schedule: string;
  readonly fireTime: Date;
}

/** A run made it: a step, a child, or a recorded send or start of a workflow run `run` (`step`: 1-based step number;
 * absent for a no-wait send), or a task run `run` whose attempt sent or started it through `attempt.app` (`step`
 * absent). */
export interface SentByRun {
  readonly kind: "SENT_BY_RUN";
  readonly run: WorkflowRunId | TaskRunId;
  readonly step?: number | undefined;
}

export interface RerunOf {
  readonly kind: "RERUN_OF";
  readonly source: TaskRunId | WorkflowRunId;
}

/** An end hook started it when `run` (or its 1-based step `step`) ended. */
export interface EndHookOf {
  readonly kind: "END_HOOK_OF";
  readonly run: WorkflowRunId;
  readonly step?: number | undefined;
}

/** Where a run came from. */
export type Origin = SentByCaller | ScheduledFire | SentByRun | RerunOf | EndHookOf;

/** Where a task run is in its life, with its facts. `traceId` comes from the caller's active OpenTelemetry span when
 * the run was sent (absent: none). Absent `deadline`, `idempotencyKey`, `traceId`, `end`: none. Absent `queue`: none for an inline or database step task run. */
export interface TaskRunState {
  readonly state: TaskRunStateCode;
  readonly taskName: string;
  readonly queue?: string | undefined;
  readonly origin: Origin;
  readonly sentAt: Date;
  readonly dueAt: Date;
  readonly deadline?: Date | undefined;
  readonly idempotencyKey?: string | ValueErased | undefined;
  readonly operationKey: string;
  readonly priority: number;
  readonly limitPlace: LimitPlace;
  readonly traceId?: string | undefined;
  readonly end?: RunEndKind | undefined;
}

/** Closed reason why the engine quarantined a workflow run. */
export type QuarantineReason =
  /** The durable function body threw an unhandled exception. */
  | "WORKFLOW_CODE_RAISED"
  /** Replay produced a different step kind or sequence than the recorded journal. */
  | "JOURNAL_MISMATCH"
  /** Replay supplied a different input to a previously recorded step. */
  | "STEP_INPUT_CHANGED"
  /** The run's wake-ups crashed `WorkflowPolicy.wakeUpCrashLimit` consecutive times. */
  | "WAKE_UP_CRASH_LIMIT_REACHED"
  /** A step references a task or workflow missing from `Definitions`. */
  | "STEP_NOT_IN_DEFINITIONS"
  /** A recorded send or start references a task or workflow missing from `Definitions`. */
  | "SENT_RUN_NOT_IN_DEFINITIONS"
  /** A recorded read or `ChangeOf` wait references a task or workflow missing from `Definitions`. */
  | "OBSERVED_RUN_NOT_IN_DEFINITIONS"
  /** The segment reached `maxStepsPerSegment` without rolling over via `ctx.newSegment`. */
  | "SEGMENT_FULL"
  /** A stored record for this run could not be decoded against the current schema. */
  | "RECORD_UNREADABLE"
  /** The worker has no registered builder implementation for this graph version. */
  | "GRAPH_BUILDER_NOT_ON_WORKER"
  /** The graph builder threw or returned an invalid graph at run time. */
  | "GRAPH_BUILD_REFUSED"
  /** A wake-up returned without recording a valid terminal or suspend decision. */
  | "WAKE_UP_END_NOT_RECORDED"
  /** A step end hook named a task or workflow version that is not registered (not in `Definitions`). */
  | "END_HOOK_TARGET_NOT_IN_DEFINITIONS"
  /** `ctx.newSegment` named a workflow version that is not registered. */
  | "NEW_SEGMENT_VERSION_NOT_REGISTERED"
  /** User code caught and suppressed a durable suspend control signal inside a wake-up. */
  | "DURABLE_SUSPEND_SWALLOWED"
  /** A step or recorded call encountered a deployment problem (for example a missing registration or codec refusal). */
  | "STEP_START_DEPLOYMENT_PROBLEM";

/** Why the engine stopped the run, and what is needed to fix it. */
export interface Quarantine {
  readonly id: QuarantineId;
  readonly reason: QuarantineReason;
  readonly detail: string;
  readonly since: Date;
}

/** Where a workflow run is in its life, the commands that its state allows now, and its facts. `traceId` comes from the
 * caller's active OpenTelemetry span when the run was started (absent: none). */
export interface WorkflowRunState {
  readonly state: WorkflowRunStateCode;
  readonly allowedCommands: ReadonlySet<WorkflowCommand>;
  readonly workflowName: string;
  readonly workflowVersion: number;
  readonly form: "GRAPH" | "DURABLE_FUNCTION";
  readonly origin: Origin;
  readonly startedAt: Date;
  readonly dueAt: Date;
  readonly deadline?: Date | undefined;
  readonly limitPlace: LimitPlace;
  readonly idempotencyKey?: string | ValueErased | undefined;
  readonly pauseReason?: "OPERATOR" | "RUN" | "PARENT" | undefined;
  readonly quarantine?: Quarantine | undefined;
  readonly endRequestedAt?: Date | undefined;
  readonly endWindowEndsAt?: Date | undefined;
  readonly pendingVersionMove?: number | undefined;
  readonly traceId?: string | undefined;
  readonly end?: RunEndKind | undefined;
}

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

/** What a cancel of a task run does when its body runs. */
export type CancelScope = "STOP_IF_RUNNING" | "ONLY_IF_NOT_RUNNING";

/** What an end of a workflow run does to steps whose body runs. Waiting and claimed steps are always cancelled. A stop
 * is not instant: an isolated body gets its cancel grace, then a kill; a shared child process stops it at its next
 * cancel point, or drains up to the declared maximum drain time. */
export type RunningSteps = "STOP_RUNNING_STEPS" | "LET_RUNNING_STEPS_FINISH";

/** A send committed. `replayed`: the idempotency key named an earlier run of the same request; nothing was written. */
export interface Sent<R> {
  readonly run: R;
  readonly replayed: boolean;
}

/** A start committed. `replayed`: as for `Sent`. */
export interface Started<R> {
  readonly run: R;
  readonly replayed: boolean;
}

/** `DELIVERED`: a waiting step took it. `BUFFERED`: the run keeps it until a wait takes it. `DUPLICATE`: the run holds
 * a signal with this dedup key and payload from an earlier request; this call wrote nothing. */
export type SignalDelivery = "DELIVERED" | "BUFFERED" | "DUPLICATE";

/** A signal committed: `run` took it as `delivery` says. The answer of a signal with no reply type. `buffered`: when
 * `delivery` is `"BUFFERED"`, the number of signals of this name buffered on the run. */
export interface SignalSent {
  readonly run: WorkflowRunId;
  readonly delivery: SignalDelivery;
  readonly buffered?: number | undefined;
}

/** A signal with the reply type `R` committed. Wait for the reply with `app.waitReply(it, ...)`. */
export interface SignalAwaitingReply<R> extends SignalSent {
  readonly [brand]: "SignalAwaitingReply";
  readonly [phantom]?: (reply: R) => R;
}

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

/** `requestEnd` delivered the built-in end request once. If the run has not ended at `windowEndsAt`, it ends cancelled
 * (`END_WINDOW_PASSED`). `earlierRequestKept`: an earlier request exists; its window stays. */
export interface EndRequestRecorded {
  readonly windowEndsAt: Date;
  readonly earlierRequestKept: boolean;
}

/** (a published value read) The run has not published a value under this name. An answer, not a refusal. */
export interface NotPublishedYet {
  readonly ok: false;
  readonly kind: "NOT_PUBLISHED_YET";
}

/** (`callAnswer`) No record of the call yet, and it can still commit: the caller's transaction may still be open. */
export interface CallNotCommittedYet {
  readonly ok: false;
  readonly kind: "CALL_NOT_COMMITTED_YET";
}

/** (`callAnswer`) The caller's transaction committed; horsies has not applied the deferred call yet. */
export interface CallNotYetApplied {
  readonly ok: false;
  readonly kind: "CALL_NOT_YET_APPLIED";
}

/** (`callAnswer`) The caller's transaction rolled back. The deferred call never applies. */
export interface CallNotCommitted {
  readonly ok: false;
  readonly kind: "CALL_NOT_COMMITTED";
}

/** `SIGNAL_NOT_CONSUMED`: the run ended before a wait took the signal. `CONSUMED_WITH_NO_REPLY`: a wait took it, and
 * the run ended with no reply. */
export type ReplyNotComingCause = "SIGNAL_NOT_CONSUMED" | "CONSUMED_WITH_NO_REPLY";

/** (`waitReply`) No reply can come. An answer, not a refusal. */
export interface ReplyNotComing {
  readonly ok: false;
  readonly kind: "REPLY_NOT_COMING";
  readonly cause: ReplyNotComingCause;
  readonly receiverEnd: RunEndKind;
}

/** How a worker child process exited when observed by the worker. */
export type ChildProcessExitKind = "OS_SIGNAL" | "CORE_STOPPED" | "EXIT_CODE" | "PROTOCOL_VIOLATION" | "NOT_SEEN";

export type EndedBy = "WORKER" | "RECOVERY";

export interface AttemptCompleted {
  readonly kind: "ATTEMPT_COMPLETED";
  readonly endedAt: Date;
}

/** The body returned a declared error. */
export interface AttemptFailed {
  readonly kind: "ATTEMPT_FAILED";
  readonly error: EncodedError;
  readonly endedAt: Date;
}

/** horsies ended the attempt with a built-in code, written by its worker or by a recovery. */
export interface AttemptEndedByHorsies {
  readonly kind: "ATTEMPT_ENDED_BY_HORSIES";
  readonly code: BuiltInCode;
  readonly endedBy: EndedBy;
  readonly endedAt: Date;
}

/** A running attempt ended because a stop request cancelled it. */
export interface AttemptCancelled {
  readonly kind: "ATTEMPT_CANCELLED";
  readonly cause: CancelCause;
  readonly endedAt: Date;
  readonly endedHow?: BuiltInCode | undefined;
  readonly exitKind?: ChildProcessExitKind | undefined;
  readonly exitValue?: number | undefined;
}

/** One attempt (1-based `number`): who ran it, claim count, timing, exit facts, and how it ended (`end`: absent while
 * it runs). */
export interface AttemptFacts {
  readonly number: number;
  readonly worker: WorkerId;
  readonly claims: number;
  readonly claimedAt: Date;
  readonly beganAt?: Date | undefined;
  readonly endedHow?: BuiltInCode | undefined;
  readonly exitKind?: ChildProcessExitKind | undefined;
  readonly exitValue?: number | undefined;
  readonly end?: AttemptCompleted | AttemptFailed | AttemptEndedByHorsies | AttemptCancelled | undefined;
}

/** Closed lifecycle state of one workflow step (durable function step or graph node). */
export type StepStateCode = "PENDING" | "READY" | "STARTED" | "SUCCEEDED" | "FAILED" | "SKIPPED" | "CANCELLED" | "RELEASED";

/** The parent workflow run ended while this child step kept running (`whenParentEnds: "KEEP_RUNNING"`). */
export interface ChildStepReleased {
  readonly ok: false;
  readonly kind: "CHILD_STEP_RELEASED";
  /** The released child run, which keeps running. */
  readonly child: WorkflowRunId;
  readonly releasedAt: Date;
}

export type StepKind =
  | "TASK"
  | "INLINE_TASK"
  | "DATABASE_STEP"
  | "CHILD"
  | "SLEEP"
  | "SIGNAL_WAIT"
  | "JOIN"
  | "PUBLISHED_VALUE"
  | "RECORDED_VALUE"
  | "WAIT_FOR_FIRST"
  | "WAIT_FOR_ALL"
  | "STOP_STEPS"
  | "SEND"
  | "START"
  | "SIGNAL"
  | "SIGNAL_OR_START"
  | "RECORDED_READ"
  | "REPLY"
  | "RECORDED_COMMAND";

/** One step of a workflow run (`number` is 1-based). `node`: the node id of a graph step. `run`: the task run or child
 * run of the step. */
export interface StepFacts {
  readonly number: number;
  readonly node?: string | undefined;
  readonly kind: StepKind;
  readonly state: StepStateCode;
  readonly run?: TaskRunId | WorkflowRunId | undefined;
  readonly recordedAt: Date;
  readonly end?: RunEndKind | undefined;
}

/** One step read with its definition: its facts and its typed outcome (absent: not ended). */
export interface StepState<O, E, Extra = never> {
  readonly facts: StepFacts;
  readonly outcome?: Ok<O> | Declared<E> | SystemFailure | Cancelled | DeadlinePassed | NodeSkipped | Extra | undefined;
}

export interface EndHooksStarted {
  readonly runs: readonly (TaskRunId | WorkflowRunId)[];
}

/** The run or step has not ended, so its end hooks have not started. An answer. */
export interface SubjectNotEnded {
  readonly ok: false;
  readonly kind: "SUBJECT_NOT_ENDED";
}

/** One row of a run list. `workflowVersion`: present for workflow runs, absent for task runs. */
export interface RunSummary {
  readonly run: TaskRunId | WorkflowRunId;
  readonly name: string;
  readonly workflowVersion?: number | undefined;
  readonly state: TaskRunStateCode | WorkflowRunStateCode;
  readonly sentAt: Date;
  readonly end?: RunEndKind | undefined;
  readonly quarantine?: Quarantine | undefined;
}

/** A page of a run list (at most 1,000 items). `position`: the feed position of the page's snapshot (one per page, not
 * per row); read the feed from it after the list and no event is missed (some may be read twice). On bounded-scan lists
 * (`RunFilter.liveTaskRuns`, scanning at most 10,000 entries per page), `scanLimitReached` is `true` when the scan limit
 * stopped the page early — `items` may be empty with `nextPage` still present; continue paging until `nextPage` is absent. */
export interface RunPage {
  readonly items: readonly RunSummary[];
  readonly nextPage?: PageCursor | undefined;
  readonly position: FeedPosition;
  readonly scanLimitReached: boolean;
}

/** The run that an idempotency key names, and its end so far (absent: open). */
export interface KeyedRun<R> {
  readonly run: R;
  readonly end?: RunEndKind | undefined;
}

/** No key row names this key: it was never used, or its row passed its window. An answer. */
export interface NoKeyRow {
  readonly ok: false;
  readonly kind: "NO_KEY_ROW";
}

/** Every item of a batch committed in one transaction; one answer per item, in input order. */
export interface BatchSent<S> {
  readonly kind: "BATCH_SENT";
  readonly answers: readonly S[];
}

/** The move is recorded; the run's next wake-up replays it on `version` (a refused replay leaves it as it was). */
export interface VersionMoveRecorded {
  readonly version: number;
}

/** (`ChangeOf.end`) The run ended with a value over the recorded value maximum; read the outcome outside the run with
 * `app.wait`. */
export interface RunEndedValueTooLarge {
  readonly ok: false;
  readonly kind: "RUN_ENDED_VALUE_TOO_LARGE";
  readonly end: RunEndKind;
}

/** One chunk of live attempt output (`number` is 1-based within the attempt). */
export interface OutputChunk {
  readonly number: number;
  readonly data: Uint8Array;
}

/** A read cursor in live output: chunk `number` (0: before the first chunk) of attempt `attempt` (1-based). Chunk
 * numbers restart at 1 in every attempt. */
export interface OutputPosition {
  readonly attempt: number;
  readonly number: number;
}

/** Chunks of live output of attempt `attempt` after the requested position (up to 1,000 chunks or 4 MiB per read).
 * `endMarker`: the attempt's output stopped at its storage bound at this chunk number. */
export interface OutputRead {
  readonly attempt: number;
  readonly chunks: readonly OutputChunk[];
  readonly endMarker?: number | undefined;
}

/** The run ended and every chunk after the position was read. An answer. */
export interface OutputDone {
  readonly ok: false;
  readonly kind: "OUTPUT_DONE";
  readonly end: RunEndKind;
}

/** Why a stop request was delivered to a running task attempt (8 causes). `CLAIM_LOST`: the attempt no longer holds its claim. */
export type StopCause =
  | "TASK_RUN_CANCEL"
  | "TASK_RUN_CANCEL_BY_RUN"
  | "WORKFLOW_RUN_ENDING"
  | "STOPPED_BY_WORKFLOW_CODE"
  | "TIMEOUT_PASSED"
  | "WAKE_UP_TIME_LIMIT"
  | "WORKER_DRAINING"
  | "CLAIM_LOST";

/** (`attempt.stopRequest()`) A stop request reached this attempt. */
export interface StopRequested {
  readonly cause: StopCause;
  readonly requestedAt: Date;
}

export type ScheduleStateCode = "FIRING" | "PAUSED";

export type ScheduleOwner = "CODE" | "DATA";

export interface ScheduleState {
  readonly state: ScheduleStateCode;
  readonly owner: ScheduleOwner;
  readonly target: string;
  readonly nextFireAt?: Date | undefined;
}

/** A fire time made a run. `skippedBefore`: fire times skipped before it (beyond the catch-up). `alreadyFired`: true
 * when `schedules.fire` found an existing run already fired for this fire time. */
export interface FiredRun {
  readonly kind: "FIRED_RUN";
  readonly fireTime: Date;
  readonly run: TaskRunId | WorkflowRunId;
  readonly skippedBefore: number;
  readonly alreadyFired: boolean;
}

/** A fire time made no run, and why: one of five causes. The same type is the feed event payload and the schedule fire
 * history entry. */
export interface FireRefused {
  readonly kind: "FIRE_REFUSED";
  readonly fireTime: Date;
  readonly code:
    | "ID_RANGE_CLOSED"
    | "RUN_LIMIT_FULL"
    | "QUEUE_NOT_SERVED_FOR_TASK_MODE"
    | "VALUE_OVER_REGISTERED_LIMIT"
    | "FIRE_TIME_TAKEN_BY_ANOTHER_RUN";
  readonly skippedBefore: number;
}

export type Fire = FiredRun | FireRefused;

export type QueueStateCode = "CLAIMING" | "PAUSED";

export interface QueueState {
  readonly state: QueueStateCode;
  readonly waiting: number;
  readonly claimed: number;
}

/** The live bound of a run limit; it differs from `initialMaxOpen` after `limits.setMaxOpen`. `initialMaxOpen` is the
 * seed that the database stored when the limit was first registered; every reader sees the same value. */
export interface RunLimitState {
  readonly maxOpen: number;
  readonly initialMaxOpen: number;
  readonly whenFull: WhenFull;
}

/** `holdersAbove`: runs that hold places above the new bound; they keep them until they end. */
export interface MaxOpenChanged {
  readonly maxOpen: number;
  readonly holdersAbove: number;
}

export interface FeedReaderRegistered {
  readonly position: FeedPosition;
  readonly alreadyRegistered: boolean;
}

export interface FeedReaderRemoved {
  readonly alreadyAbsent: boolean;
}

export type FeedStart = "NOW" | "OLDEST";

export type WorkerStateCode = "LIVE" | "DRAIN_REQUESTED" | "DECLARED_DEAD";

/** Runtime snapshot of one worker child process. */
export interface ChildProcessFacts {
  readonly pid: number;
  readonly mode: ExecutionKind;
  readonly state: "SERVING" | "DRAINING" | "KILLED_EXIT_NOT_SEEN";
  readonly occupants: number;
  /** The number of occupants that are stuck. */
  readonly stuck: number;
}

/** Latest typed worker snapshot. `tasksWithoutBody` and `childProcesses` hold up to 64 items each alongside their full
 * counts (`tasksWithoutBodyCount`, `childProcessCount`). */
export interface WorkerFacts {
  readonly kind: "WORKER_FACTS";
  readonly id: WorkerId;
  /** Worker profile name (`null` when the worker runs with no profile). */
  readonly profile: string | null;
  readonly state: WorkerStateCode;
  readonly lastBeatAt: Date;
  readonly hostname: string;
  readonly pid: number;
  readonly startedAt: Date;
  readonly snapshotAt: Date;
  readonly memoryBytes?: number | undefined;
  readonly childrenMemoryBytes?: number | undefined;
  readonly cpuMillicores?: number | undefined;
  readonly attemptsRunning: number;
  readonly attemptsClaimed: number;
  readonly wakeUpsRunning: number;
  readonly seatsIsolated: number;
  readonly seatsSharedAsync: number;
  readonly seatsSharedThread: number;
  readonly seatsDown: number;
  /** Seats in use: `attemptsRunning` + `wakeUpsRunning`. */
  readonly seatsBusy: number;
  readonly seatsTotal: number;
  readonly telemetryState: "OFF" | "BINDING" | "SERVING" | "DOWN";
  readonly queues: readonly string[];
  readonly tasksWithoutBody: readonly string[];
  readonly tasksWithoutBodyCount: number;
  readonly childProcesses: readonly ChildProcessFacts[];
  readonly childProcessCount: number;
}

/** A worker that has registered but has not written a snapshot yet (it holds no snapshot fields). */
export interface WorkerWithoutSnapshot {
  readonly kind: "WORKER_WITHOUT_SNAPSHOT";
  readonly id: WorkerId;
  readonly state: WorkerStateCode;
  readonly startedAt: Date;
  readonly lastBeatAt: Date;
}

/** Cluster health checks returned by `ops.health()`. */
export type HealthCheckName =
  /** Verifies the horsies schema version and required database objects. */
  | "SCHEMA"
  /** Verifies that upcoming time-bounded id ranges are pre-created and open. */
  | "FUTURE_ID_RANGES"
  /** Checks whether any registered feed reader is approaching its `maxLag` retention cutoff. */
  | "FEED_READER_LAG"
  /** Checks pending feed-sequencer rows and their oldest age. */
  | "FEED_SEQUENCER_LAG"
  /** Checks id ranges pinned by old open runs and reports the oldest open run. */
  | "PINNED_RANGES"
  /** Reports tasks claimed and released because no worker registered their body. */
  | "TASK_BODY_MISSING"
  /** Reports workflow runs remaining in `ENDING` beyond expected drain bounds. */
  | "ENDING_RUNS";

export type HealthCheckStatus = "PASSING" | "FAILING";

export interface HealthCheck {
  readonly name: HealthCheckName;
  readonly status: HealthCheckStatus;
  readonly detail: string;
}

export interface HealthReport {
  readonly workers: readonly (WorkerFacts | WorkerWithoutSnapshot)[];
  readonly checks: readonly HealthCheck[];
}

export interface RegisteredVersion {
  readonly version: number;
  readonly queue: string;
  readonly execution: ExecutionKind;
  readonly registeredAt: Date;
}

export interface RegisteredWorkflow {
  readonly name: string;
  readonly versions: readonly RegisteredVersion[];
}

/** Process exit status of the `horsies worker` CLI:
 * - `0` `STOPPED`: exited cleanly on stop signal or drain request.
 * - `1` `CONFIG_INVALID`: configuration or static check failed.
 * - `2` `WORKER_CONFIG_MISSING`: started without a `Worker` configuration.
 * - `3` `DEPLOYMENT_PROBLEM`: database deployment or registration refused startup.
 * - `4` `DATABASE_UNREACHABLE`: could not reach the database at startup.
 * - `5` `SELF_STOPPED_BY_LIVENESS`: worker self-stopped after exceeding `selfStopAfter`. */
export type WorkerExitCode =
  | "STOPPED"
  | "CONFIG_INVALID"
  | "WORKER_CONFIG_MISSING"
  | "DEPLOYMENT_PROBLEM"
  | "DATABASE_UNREACHABLE"
  | "SELF_STOPPED_BY_LIVENESS";

// =====================================================================================================================
// Events: one family for `app.history` and `app.feed` (each event is written once and never changes)
// =====================================================================================================================

export interface TaskRunSentEvent {
  readonly kind: "TASK_RUN_SENT_EVENT";
  readonly run: TaskRunId;
  readonly taskName: string;
  readonly origin: Origin;
}

/** Emitted once when a task run reaches a terminal outcome. */
export interface TaskRunEndedEvent {
  readonly kind: "TASK_RUN_ENDED_EVENT";
  readonly run: TaskRunId;
  readonly ended: TaskEndFacts;
}

/** Emitted when a task attempt fails with a retryable code and is superseded by a retry attempt (`attempt` is 1-based). */
export interface AttemptSupersededEvent {
  readonly kind: "ATTEMPT_SUPERSEDED_EVENT";
  readonly run: TaskRunId;
  readonly attempt: number;
  readonly code: BuiltInCode | DeclaredErrorCode;
}

export interface WorkflowRunStartedEvent {
  readonly kind: "WORKFLOW_RUN_STARTED_EVENT";
  readonly run: WorkflowRunId;
  readonly workflowName: string;
  readonly workflowVersion: number;
  readonly origin: Origin;
}

/** Emitted once when a workflow run reaches a terminal outcome. */
export interface WorkflowRunEndedEvent {
  readonly kind: "WORKFLOW_RUN_ENDED_EVENT";
  readonly run: WorkflowRunId;
  readonly ended: WorkflowEndFacts;
}

export interface SignalAcceptedEvent {
  readonly kind: "SIGNAL_ACCEPTED_EVENT";
  readonly run: WorkflowRunId;
  readonly signal: string;
  readonly delivery: SignalDelivery;
}

export interface SignalConsumedEvent {
  readonly kind: "SIGNAL_CONSUMED_EVENT";
  readonly run: WorkflowRunId;
  readonly signal: string;
  readonly step: number;
}

export interface SignalNotConsumedAtEndEvent {
  readonly kind: "SIGNAL_NOT_CONSUMED_AT_END_EVENT";
  readonly run: WorkflowRunId;
  readonly signal: string;
}

/** How a workflow wake-up ended (21 codes). */
export type WakeUpEndCode =
  /** The body waited; the run suspends until its next wake-up. */
  | "SUSPENDED"
  /** The wake-up ended and the run is due again at once. */
  | "RE_ARMED"
  /** The wake-up reached its slice and gave its seat to other work. */
  | "YIELDED"
  /** The run ended in this wake-up. */
  | "WORKFLOW_RUN_ENDED"
  /** The run was quarantined in this wake-up. */
  | "QUARANTINED_WORKFLOW_RUN"
  /** The run rolled over into a new segment. */
  | "NEW_SEGMENT"
  /** The worker's drain time passed before the wake-up ended. */
  | "WORKER_SHUTDOWN_DRAIN_BOUND"
  /** The wake-up's child process crashed with this wake-up alone in it. */
  | "CRASHED_ALONE_IN_FRESH_CHILD_PROCESS"
  /** The wake-up passed the wake-up time limit, alone in its child process. */
  | "TIME_LIMIT_ALONE_IN_OWN_CODE"
  /** The worker was declared dead. */
  | "WORKER_LOST"
  /** The shared child process was lost with other occupants; the wake-up is not the culprit. */
  | "LOST_WITH_SHARED_CHILD_PROCESS"
  /** The child process was killed because another occupant blocked the shared event loop. */
  | "KILLED_AS_NEIGHBOUR_OF_BLOCKED_LOOP"
  /** This wake-up blocked the shared event loop. */
  | "BLOCKED_SHARED_EVENT_LOOP"
  /** The wake-up was stuck and its child process was killed. */
  | "STUCK_CHILD_KILLED"
  /** The wake-up ended without a recorded end; the next claim closed it. */
  | "END_NOT_RECORDED"
  /** A reused child process died with this wake-up in it. */
  | "LOST_IN_REUSED_CHILD_PROCESS"
  /** The wake-up passed the wake-up time limit on a shared seat. */
  | "TIME_LIMIT_ON_SHARED_SEAT"
  /** The wake-up passed the wake-up time limit inside a database call. */
  | "TIME_LIMIT_IN_DATABASE_CALL"
  /** The child process was killed because another occupant was stuck. */
  | "KILLED_AS_NEIGHBOUR_OF_STUCK_OCCUPANT"
  /** The seat lease of the wake-up expired. */
  | "SEAT_OCCUPANT_LEASE_EXPIRED"
  /** The seat failed with a defect. */
  | "SEAT_DEFECT";

export interface WakeUpEndedEvent {
  readonly kind: "WAKE_UP_ENDED_EVENT";
  readonly run: WorkflowRunId;
  readonly beganAt: Date;
  readonly endedAt: Date;
  readonly stepsRecorded: number;
  readonly generation: number;
  readonly worker: WorkerId;
  readonly endedHow: WakeUpEndCode;
  readonly exitKind?: ChildProcessExitKind | undefined;
  readonly exitValue?: number | undefined;
}

export type StateChangeCause =
  | "PAUSED_BY_OPERATOR"
  | "PAUSED_BY_RUN"
  | "PAUSED_BY_PARENT"
  | "RESUMED_BY_OPERATOR"
  | "RESUMED_BY_RUN"
  | "RESUMED_BY_PARENT"
  | "UNBLOCKED_BY_OPERATOR"
  | "UNBLOCKED_BY_RUN"
  | "ENDING_BY_RETURN"
  | "ENDING_BY_CODE_AFTER_END_REQUEST"
  | "ENDING_BY_OPERATOR_FAIL"
  | "ENDING_BY_OPERATOR_CANCEL"
  | "ENDING_BY_RUN_FAIL"
  | "ENDING_BY_RUN_CANCEL"
  | "ENDING_BY_PARENT_CANCEL"
  | "ENDING_BY_END_WINDOW"
  | "ENDING_BY_END_WINDOW_WAITING_FOR_LIMIT_PLACE"
  | "ENDING_BY_END_WINDOW_WHILE_QUEUE_PAUSED"
  | "ENDING_BY_DEADLINE"
  | "ENDING_BY_DEADLINE_WAITING_FOR_LIMIT_PLACE"
  | "ENDING_BY_DEADLINE_WHILE_QUEUE_PAUSED"
  /** A run of a `REFUSE` limit that arrived after a delay or a caller's commit found its key full and ended. */
  | "REFUSED_BY_RUN_LIMIT"
  | "ENDED"
  /** An operator's cancel lifted the quarantine of a run that was quarantined while ending. The run keeps its intended end. */
  | "QUARANTINE_LIFTED_BY_OPERATOR_CANCEL"
  /** A run's cancel lifted the quarantine of a run that was quarantined while ending. The run keeps its intended end. */
  | "QUARANTINE_LIFTED_BY_RUN_CANCEL";

export interface WorkflowRunStateChangedEvent {
  readonly kind: "WORKFLOW_RUN_STATE_CHANGED_EVENT";
  readonly run: WorkflowRunId;
  readonly state: WorkflowRunStateCode;
  readonly cause: StateChangeCause;
}

/** A workflow run was quarantined. The event has no `detail` (it can hold user exception text); read the run's
 * `Quarantine` for it. */
export interface WorkflowRunQuarantinedEvent {
  readonly kind: "WORKFLOW_RUN_QUARANTINED_EVENT";
  readonly run: WorkflowRunId;
  readonly quarantineId: QuarantineId;
  readonly reason: QuarantineReason;
  readonly since: Date;
}

/** A command that changed no state was applied to workflow run `run` (a `cancel` that only widened the policy of an
 * ending run, or a `moveToVersion`). A command that changes state is a `WorkflowRunStateChangedEvent` or a
 * `TaskRunEndedEvent`. `issuedBy`: the run whose code issued it (absent: an operator). */
export interface CommandAppliedEvent {
  readonly kind: "COMMAND_APPLIED_EVENT";
  readonly run: WorkflowRunId;
  readonly command: WorkflowCommand;
  readonly reason: string;
  readonly issuedBy?: WorkflowRunId | TaskRunId | undefined;
}

export interface EndRequestedEvent {
  readonly kind: "END_REQUESTED_EVENT";
  readonly run: WorkflowRunId;
  readonly windowEndsAt: Date;
  readonly reason: string;
}

/** An end hook did not start: the depth limit (> 32), a full `REFUSE` run limit, or a target task that a later deploy
 * made a database step task. `step`: 1-based step number for a step end hook (absent for a run end hook). `hook`:
 * 1-based position in `endHooks`. */
export interface EndHookNotStartedEvent {
  readonly kind: "END_HOOK_NOT_STARTED_EVENT";
  readonly run: WorkflowRunId;
  readonly step?: number | undefined;
  readonly hook: number;
  readonly code: "DEPTH_LIMIT_REACHED" | "RUN_LIMIT_FULL" | "TARGET_IS_NOT_A_QUEUED_TASK";
}

export interface StepRecordedEvent {
  readonly kind: "STEP_RECORDED_EVENT";
  readonly run: WorkflowRunId;
  readonly step: number;
  readonly stepKind: StepKind;
  /** The state the step was recorded in (a step has several records: for example `STARTED` then `SUCCEEDED`). */
  readonly state: StepStateCode;
}

/** A parent workflow run ended and released a child step configured with `whenParentEnds: "KEEP_RUNNING"`. */
export interface ChildStepReleasedEvent {
  readonly kind: "CHILD_STEP_RELEASED_EVENT";
  readonly run: WorkflowRunId;
  readonly step: number;
  readonly child: WorkflowRunId;
}

/** A duplicate workflow wake-up inbox delivery (step end, signal, child end, command, change watch, or reply) was
 * dropped when applied to the run. */
export interface DuplicateInboxItemDroppedEvent {
  readonly kind: "DUPLICATE_INBOX_ITEM_DROPPED_EVENT";
  readonly run: WorkflowRunId;
  readonly itemKind: "STEP_ENDED" | "SIGNAL_ARRIVED" | "CHILD_ENDED" | "COMMAND" | "OTHER_RUN_CHANGED" | "REPLY_ARRIVED";
}

/** Suspects from a child process crash incident, grouped by task name or workflow name and version. */
export interface SuspectGroup {
  readonly name: string;
  readonly workflowVersion?: number | undefined;
  readonly count: number;
  readonly alreadySuspects: number;
  readonly runs: readonly (TaskRunId | WorkflowRunId)[];
}

/** Retention dropped this fact after it was recorded. */
export interface DroppedByRetention {
  readonly kind: "DROPPED_BY_RETENTION";
}

/** A shared child process died without a known culprit; each suspect runs alone in an isolated child process to
 * identify the culprit. `suspects` is `DroppedByRetention` after the incident record window. */
export interface ChildProcessIncidentEvent {
  readonly kind: "CHILD_PROCESS_INCIDENT_EVENT";
  readonly incidentId: number;
  readonly worker: WorkerId;
  readonly executionMode: ExecutionKind;
  readonly exitKind: ChildProcessExitKind;
  readonly exitValue?: number | undefined;
  readonly suspectCount: number;
  readonly suspects: readonly SuspectGroup[] | DroppedByRetention;
}

export interface ScheduleFireRefusedEvent {
  readonly kind: "SCHEDULE_FIRE_REFUSED_EVENT";
  readonly schedule: string;
  readonly fire: FireRefused;
}

export interface VersionMovedEvent {
  readonly kind: "VERSION_MOVED_EVENT";
  readonly run: WorkflowRunId;
  readonly version: number;
}

export interface VersionMoveRefusedEvent {
  readonly kind: "VERSION_MOVE_REFUSED_EVENT";
  readonly run: WorkflowRunId;
  readonly version: number;
  readonly detail: string;
}

export type TaskRunEvent = TaskRunSentEvent | TaskRunEndedEvent | AttemptSupersededEvent;

export type WorkflowRunEvent =
  | WorkflowRunStartedEvent
  | WorkflowRunEndedEvent
  | SignalAcceptedEvent
  | SignalConsumedEvent
  | SignalNotConsumedAtEndEvent
  | WakeUpEndedEvent
  | WorkflowRunStateChangedEvent
  | WorkflowRunQuarantinedEvent
  | CommandAppliedEvent
  | EndRequestedEvent
  | EndHookNotStartedEvent
  | StepRecordedEvent
  | ChildStepReleasedEvent
  | DuplicateInboxItemDroppedEvent
  | VersionMovedEvent
  | VersionMoveRefusedEvent;

export type FeedEvent = TaskRunEvent | WorkflowRunEvent | ChildProcessIncidentEvent | ScheduleFireRefusedEvent;

/** An event with its own `position`: pass it as `after` to resume at the next event. */
export interface EventAtPosition<E> {
  readonly event: E;
  readonly position: FeedPosition;
  readonly at: Date;
}

/** Events after the reader's position, in feed order (1 to 1,000 events per read). `lastPosition` is the position of the
 * last event. */
export interface FeedWindow {
  readonly events: readonly EventAtPosition<FeedEvent>[];
  readonly lastPosition: FeedPosition;
}

/** No event came within the wait. An answer. */
export interface FeedEmpty {
  readonly ok: false;
  readonly kind: "FEED_EMPTY";
  readonly position: FeedPosition;
}

// =====================================================================================================================
// Schemas: the run-time form of a type (TypeScript types vanish at run time)
// =====================================================================================================================

/** A run-time schema of a value of type `T`: horsies encodes, decodes and checks values with it. */
export interface Schema<T> {
  readonly [brand]: "Schema";
  readonly [phantom]?: T;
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

/** Concurrency cap on concurrently claimed or running work: `Cap.UNLIMITED` or `Cap.atMost(limit)` (`limit >= 1`). */
export interface Cap {
  readonly [brand]: "Cap";
}

export interface CapNamespace {
  readonly UNLIMITED: Cap;
  /** At most `limit` (>= 1) attempts claimed or running at once. */
  atMost(limit: number): Cap;
}

/** A queue: where runs wait to be claimed. `priority` 1 is the highest (1 to 100). `cap`: the most task attempts and
 * workflow wake-ups of this queue claimed or running at once (`Cap.UNLIMITED` by default). */
export interface Queue {
  readonly [brand]: "Queue";
  readonly name: string;
}

/** How long the record of an ended run is kept: whole days (1 to 18,250), or forever. */
export interface Retention {
  readonly [brand]: "Retention";
}

export interface RetentionNamespace {
  days(count: number): Retention;
  forever(): Retention;
}

export type ExecutionKind = "ISOLATED" | "SHARED_ASYNC" | "SHARED_THREAD";

/** Execution modes supported by the TypeScript client. */
export type SUPPORTED_EXECUTION_KINDSValueType = readonly ExecutionKind[];

/** What an isolated task does at a stop request: the body is killed after `cancelGrace`, or the body decides. */
export type OnStopRequest = "KILL_AFTER_GRACE" | "LEAVE_TO_BODY";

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

/** The base of every error definition. */
export interface AnyErrorDefinition {
  readonly code: string;
}

/** A declared task or workflow error: its code and its data are one fact. Call it to construct an error value. */
export interface ErrorDefinition<C extends string, D = void> extends AnyErrorDefinition {
  (...args: [D] extends [void] ? [] : [data: D]): DeclaredError<C, [D] extends [void] ? Record<never, never> : D>;
  readonly code: C;
}

/** A declared error value: its code is its `kind`. */
export type DeclaredError<C extends string, D = Record<never, never>> = { readonly kind: C } & Readonly<D>;

/** The error value type of an error definition (a union for a union). */
export type ErrorOf<X> = X extends ErrorDefinition<infer C, infer D>
  ? DeclaredError<C, [D] extends [void] ? Record<never, never> : D>
  : never;
/** Declares a zero-field error: its code (`A-Z`, `0-9`, `_`; 1 to 64 bytes). Call `MyError()` with no arguments.
 * `horsies check` refuses a repeated code or a reserved code (a `kind` of horsies). */
/** Declares an error with typed payload data: its code (`A-Z`, `0-9`, `_`; 1 to 64 bytes) and its data schema.
 * `horsies check` refuses a repeated code, a reserved code (a `kind` of horsies), and a data field named `kind` or `ok`. */

/** The run-time form of a body's types: its input, its value and its declared errors (absent: none). */
export interface Signature<I, O, X extends AnyErrorDefinition = never> {
  readonly input: Schema<I>;
  readonly output: Schema<O>;
  readonly errors?: readonly X[] | undefined;
}

/** A retry policy. `on` names declared errors of the task (checked by the type) and retryable built-in codes; it names at
 * least one (`horsies check`: `RETRY_POLICY_HAS_NO_CODES`; use `Retry.none()` for no retry). */
export interface Retry<X extends AnyErrorDefinition> {
  readonly [brand]: "Retry";
  readonly [phantom]?: X;
}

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

/** The latest time at which an attempt of a task run may begin. A `Duration` counts from the run's due time; a `Date`
 * is that time. */
export interface Deadline {
  readonly [brand]: "Deadline";
}

export interface DeadlineNamespace {
  /** Only the first attempt must begin by then. */
  firstAttempt(options: { readonly startBy: Duration | Date }): Deadline;
  /** Every attempt, retries too, must begin by then. */
  everyAttempt(options: { readonly startBy: Duration | Date }): Deadline;
}

/** An idempotency key for one send or start. While the key's run is open, and for `keep` (>= 0; 0 frees at end) after
 * its end — or forever with `Once.forever(key)` — the same request with the key gives that run (`replayed`), and
 * another request is refused (`KEY_CONFLICT`). */
export interface Once {
  readonly [brand]: "Once";
}

export interface OnceNamespace {
  (key: string, options: { readonly keep: Duration }): Once;
  /** Keeps the idempotency key indefinitely after the run ends (no expiration). */
  forever(key: string): Once;
}

/** The base of every published value declaration. */
export interface AnyPublishedValue {
  readonly name: string;
}

/** A named value that a run publishes for readers outside the run; readers see the latest one. */
export interface PublishedValue<V> extends AnyPublishedValue {
  readonly [phantom]?: (value: V) => V;
}

/** What a new run does when its limit key has no free place. `WAIT`: it waits for a place, in arrival order, bounded
 * by its deadline (workflows declaring a `WAIT` limit must declare a finite `deadline`, checked by `horsies check`).
 * `REFUSE`: an immediate send or start is refused (`RUN_LIMIT_FULL`, nothing written); a delayed run or a run created
 * in a caller transaction that arrives later and finds its key full ends `CANCELLED` (`REFUSED_BY_RUN_LIMIT`). */
export type WhenFull = "WAIT" | "REFUSE";

/** A bound on the open runs that name this limit. `initialMaxOpen` is the first value only; the live value is in the
 * database. `placeReuseDelay`: a place taken at time t is free again at the run's end, but not before t + delay
 * (absent: at the run's end). A place is free only when it has no holder and its reuse time has passed; a `REFUSE`
 * limit refuses before that time. */
export interface RunLimit {
  readonly [brand]: "RunLimit";
  readonly name: string;
  /** The limit applies per key; `key` computes the key of a run from its input, in the client, when the run is made.
   * `field` names the top-level input field that `key` reads (1 to 255 bytes); it is part of the limit definition, so
   * the database stores it and makes the key digest. */
  perKey<I>(key: (input: I) => string | number, options: { readonly field: string }): KeyedRunLimit<I>;
  /** The limit applies per creating run (the run whose step, child, hook, or recorded call created it). Top-level runs
   * created by an external caller or schedule share a single no-creating-run key. */
  perCreatingRun(): KeyedRunLimit<unknown>;
}

/** A run limit applied per key (computed from the run's input via `perKey`, or keyed by the creating run via
 * `perCreatingRun`). */
export interface KeyedRunLimit<I> {
  readonly limit: RunLimit;
  readonly [phantom]?: (input: I) => void;
}

/** The base of every signal definition. */
export interface AnySignal {
  readonly name: string;
}

/** A signal: its name, payload type `P` and reply type `R` (`never`: the signal takes no reply, so a reply to it and a
 * wait for its reply are type errors). */
export interface SignalDefinition<N extends string, P, R> extends AnySignal {
  readonly name: N;
  /** A wait member: the next signal of this name. When `matchKey` is given, matches only signals sent with that exact
   * `matchKey`; when omitted, matches only signals sent without a `matchKey`. */
  arrival(options?: { readonly matchKey?: string | undefined }): WaitMember<SignalReceived<N, P, R>, "SignalArrival">;
  readonly [phantom]?: { readonly payload: P; readonly reply: (value: R) => R };
}
/** Declares a signal. `reply` absent: the signal takes no reply. `bufferLimit`: how many signals of it may wait in the
 * buffer of one run (1 to 10,000): the limit belongs to the workflow and the signal name, and `horsies check` refuses
 * different limits across versions of one workflow (`SIGNAL_BUFFER_LIMIT_CONFLICT`). */

/** The built-in end request of a durable function run (`app.requestEnd`). It is not a signal definition, so a graph
 * signal wait cannot name it: a graph takes no end request. */
export interface EndRequestNamespace {
  arrival(): WaitMember<EndRequested, "SignalArrival">;
}

/** A named change of a durable function's code: `ctx.patchApplies(patch)` is true in runs that start after the patch,
 * false in older runs. */
export interface Patch {
  readonly [brand]: "Patch";
  readonly name: string;
}

/** A task definition: typed input `I`, value `O` and declared error union `E`. A pure value with no body. */
export interface TaskDefinition<I, O, E> {
  readonly kind: "TASK";
  readonly name: string;
  ref(id: TaskRunId): TaskRunRef<I, O, E>;
  /** Reads a stored lost reply (`OutcomeUnknown.toText()`) of a send of this task, typed for `app.repeat`. */
  parseLostSend(text: string): Ok<OutcomeUnknown<Sent<TaskRunRef<I, O, E>>, KeyConflict | RunLimitFull>> | InvalidCall;
  readonly [phantom]?: readonly [I, O, E];
}

/** A database step task: its body runs in the horsies database's step transaction (when app tables share the horsies
 * database, not a separate `AppDatabase`), committing application SQL and the step record together exactly once. */
export interface DatabaseStepTaskDefinition<I, O, E> {
  readonly kind: "DATABASE_STEP_TASK";
  readonly name: string;
  readonly [phantom]?: readonly [I, O, E];
}

/** A workflow definition: a graph or a durable function. One ref type names a run of either form. */
export interface WorkflowDefinition<I, O, E> {
  readonly kind: "DURABLE_FUNCTION" | "GRAPH";
  readonly name: string;
  readonly version: number;
  ref(id: WorkflowRunId): WorkflowRunRef<I, O, E>;
  /** Reads a stored lost reply of a start of this workflow, typed for `app.repeat`. */
  parseLostStart(text: string): Ok<OutcomeUnknown<Started<WorkflowRunRef<I, O, E>>, KeyConflict | RunLimitFull>> | InvalidCall;
  readonly [phantom]?: readonly [I, O, E];
}

export interface DurableFunctionDefinition<I, O, E> extends WorkflowDefinition<I, O, E> {
  readonly kind: "DURABLE_FUNCTION";
}

export interface GraphDefinition<I, O> extends WorkflowDefinition<I, O, never> {
  readonly kind: "GRAPH";
}

type AnyTaskDefinition = TaskDefinition<unknown, unknown, unknown>;

type AnyWorkflowDefinition = WorkflowDefinition<unknown, unknown, unknown>;

/** A task or a workflow that starts when a run or a step ends, with that end as its input (`H`: `RunEndHookInput` of
 * the workflow, or `StepEndHookInput` of the step). It runs for every end. The type checks the hook's input. A hook
 * whose target meets a depth limit (> 32) or a full `REFUSE` run limit starts no run: the event
 * `END_HOOK_NOT_STARTED_EVENT` records the cause, and the end goes on. */
export interface EndHook<H> {
  readonly [brand]: "EndHook";
  readonly [phantom]?: (input: H) => void;
}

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

/** The body of a graph: `checkInputs` (1 to 100 sample inputs) lets `horsies check` run `build` across its branches
 * and validate nodes, dependencies, inputs, and end joins before deployment. */
export interface GraphBody<I, O> {
  readonly checkInputs: readonly [I, ...I[]];
  build(g: GraphBuilder, input: I): GraphEnd<O>;
}

/** A definition with its body: what a worker runs. */
export interface TaskImplementation {
  readonly [brand]: "TaskImplementation";
  readonly name: string;
}

export interface WorkflowImplementation {
  readonly [brand]: "WorkflowImplementation";
  readonly name: string;
  readonly version: number;
}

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

export type Weekday = "MONDAY" | "TUESDAY" | "WEDNESDAY" | "THURSDAY" | "FRIDAY" | "SATURDAY" | "SUNDAY";

/** When a schedule fires, in its time zone. */
export interface SchedulePattern {
  readonly [brand]: "SchedulePattern";
  /** The fire times in `[start, end)`, at most `limit` (1 to 10,000). Pure. Refuses `INVALID_CALL` on bad `timezone`,
   * `end < start`, `limit` outside 1..10,000, or a malformed `cron` expression. */
  fireTimes(options: {
    readonly timezone: string;
    readonly start: Date;
    readonly end: Date;
    readonly limit: number;
  }): Ok<readonly Date[]> | InvalidCall;
}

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

/** A schedule owned by code: written by each registration from `Definitions.schedules`. Task targets optionally accept
 * `priority` (1 to 100) and `deadlineAfter` (> 0, no maximum); workflow targets take neither. */
export interface Schedule {
  readonly [brand]: "Schedule";
  readonly name: string;
}

/** The registry of an app: every task and workflow with its body, and every code schedule (at most 10,000 items per
 * list; larger lists fail check with `DEFINITION_LIST_ABOVE_MAXIMUM`). Queues, run limits, signals and published values
 * come from the definitions that name them. */
export interface Definitions {
  readonly [brand]: "Definitions";
}

// =====================================================================================================================
// Result forms shared by every caller
// =====================================================================================================================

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

/** How a step (a task run of a durable function) ended: its value, a declared error, or a run end of horsies. */
export type StepOutcome<O, E> = Ok<O> | Declared<E> | SystemFailure | Cancelled | DeadlinePassed;

/** How a workflow run ended: the outcome of a child run, and the end that a run end hook gets. */
export type RunEnd<O, E> = Ok<O> | Declared<E> | SystemFailure | Cancelled | DeadlinePassed | EndJoinNotMet;

/** How a graph node ended, as a node input gets it (a child node holds `END_JOIN_NOT_MET` in its `E`). */
export type NodeOutcome<O, E> = Ok<O> | Declared<E> | SystemFailure | Cancelled | DeadlinePassed | NodeSkipped;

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

/** What a started child run does when its parent ends. */
export type ChildAtParentEnd = "CANCEL" | "KEEP_RUNNING";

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

/** One member of a wait. `A` is what the wait answers when this member comes first. */
export interface WaitMember<A, K extends WaitMemberKind = WaitMemberKind> {
  readonly [brand]: K;
  readonly [phantom]?: A;
}

type AnswerOf<W> = W extends WaitMember<infer A, WaitMemberKind> ? A : never;

type WaitMemberCount = 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8;

/** A type error for a signal with no reply type (`R` is `never`). */
type TakesReply<R> = [R] extends [never] ? { readonly "a signal with no reply type has no reply": never } : unknown;

/** A signal that a wait took. `signal` is its name; reply with `ctx.reply(it, value)`. */
export interface SignalReceived<N extends string, P, R> {
  readonly kind: "SIGNAL_RECEIVED";
  readonly signal: N;
  readonly payload: P;
  readonly matchKey?: string | undefined;
  readonly sentAt: Date;
  readonly [phantom]?: (reply: R) => R;
}

/** The return value that ends the run cancelled because of an end request. Only `endRunCancelled()` makes it. */
export interface EndRunCancelled {
  readonly ok: false;
  readonly kind: "END_RUN_CANCELLED";
  readonly [brand]: "EndRunCancelled";
}

/** A wait took the run's end request. The code decides; `windowEndsAt` is when the run ends cancelled if it has not
 * ended. */
export interface EndRequested {
  readonly kind: "END_REQUESTED";
  readonly requestedAt: Date;
  readonly windowEndsAt: Date;
  readonly reason: string;
  endRunCancelled(): EndRunCancelled;
}

/** The `until` bound of a wait came first. */
export interface TimeReached {
  readonly kind: "TIME_REACHED";
  readonly reachedAt: Date;
}

/** The return value that continues the run in a fresh record with the same run id (`ctx.newSegment(workflow, input)`). */
export interface NewSegment {
  readonly ok: false;
  readonly kind: "NEW_SEGMENT";
  readonly [brand]: "NewSegment";
}

/** What a durable function body returns: its value, a declared error, the end that an end request asked for, or a new
 * segment. */
export type WorkflowResult<O, E = never> = Ok<O> | Err<E> | EndRunCancelled | NewSegment;

/** A started step or child that the code has not waited for: a member of `waitFirst`, `waitAll`, `stopSteps`. */
export interface Pending<A> extends WaitMember<A, "Pending"> {
  readonly [brand]: "Pending";
}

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

/** The live output of one attempt: an ordered history of byte chunks (1-based chunk numbers) that readers outside the
 * run follow via `app.waitOutput`. A retry starts a new attempt's output history (chunk numbers restart at 1; the reader's `OutputPosition` carries the attempt). A chunk is at most 65,536 bytes; no
 * per-attempt chunk or 16 MiB cap. */
export interface OutputWriter {
  write(
    chunk: Uint8Array,
  ): Promise<Ok<null> | AttemptLostClaim | OutputAfterLimit | InlineStepHasNoOutput | InvalidCall | DeployError | TransientError | OutcomeUnknownCallAgain>;
}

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

/** The calls of a task body that start or command other work. It has no wait: a body must not hold its seat while
 * another run needs one. Do not poll `state` or `published` in a loop from a task body (a body is limited in read polls
 * per attempt; wait from a durable function instead). A lost reply is repaired with `repeat`. */
export interface NoWaitApp extends RunCommands<"NO_WAIT"> {
  send<I, O, E>(
    task: TaskDefinition<I, O, E>,
    input: NoInfer<I>,
    options?: SendOptions,
  ): Promise<SendResult<TaskRunRef<I, O, E>>>;
  send<I, O, E>(
    task: TaskDefinition<I, O, E>,
    input: NoInfer<I>,
    options: SendOptions & { readonly key: Once },
  ): Promise<KeyedSendResult<TaskRunRef<I, O, E>>>;
  start<I, O, E>(
    workflow: WorkflowDefinition<I, O, E>,
    input: NoInfer<I>,
    options?: StartOptions,
  ): Promise<StartResult<WorkflowRunRef<I, O, E>>>;
  start<I, O, E>(
    workflow: WorkflowDefinition<I, O, E>,
    input: NoInfer<I>,
    options: StartOptions & { readonly key: Once },
  ): Promise<KeyedStartResult<WorkflowRunRef<I, O, E>>>;
  signal<N extends string, P, R>(
    run: AnyWorkflowRunRef,
    signal: SignalDefinition<N, P, R>,
    payload: NoInfer<P>,
    options?: { readonly matchKey?: string | undefined; readonly dedupKey?: string | undefined },
  ): Promise<SignalResult<SentAnswer<R>>>;
  /** In one transaction: signals the open run of the key, or starts a run with the key and the signal. */
  signalOrStart<I, O, E, N extends string, P, R>(
    workflow: WorkflowDefinition<I, O, E>,
    input: NoInfer<I>,
    signal: SignalDefinition<N, P, R>,
    payload: NoInfer<P>,
    options: StartOptions & {
      readonly key: Once;
      readonly matchKey?: string | undefined;
      readonly dedupKey?: string | undefined;
    },
  ): Promise<
    | Ok<SignaledOrStarted<WorkflowRunRef<I, O, E>, SentAnswer<R>>>
    | SignalOrStartRefusal
    | OutcomeUnknown<SignaledOrStarted<WorkflowRunRef<I, O, E>, SentAnswer<R>>, SignalOrStartRepeatRefusal>
  >;
  /** Single-shot read of another run's state (not for polling loops). */
  state(run: AnyTaskRunRef): Promise<Ok<TaskRunState> | ReadRefusal>;
  state(run: AnyWorkflowRunRef): Promise<Ok<WorkflowRunState> | ReadRefusal>;
  /** Single-shot read of another run's latest published value (not for polling loops). */
  published<V>(
    run: AnyTaskRunRef | AnyWorkflowRunRef,
    published: PublishedValue<V>,
  ): Promise<Ok<V> | NotPublishedYet | ValueErased | ReadRefusal>;
  repeat<S, R>(lost: OutcomeUnknown<S, R>): Promise<RepeatResult<S, R>>;
}

type RepeatResult<S, R> =
  | Ok<Repaired<S>>
  | R
  | RepeatRefusedFirstCallNotCommitted
  | OutcomeUnknowable
  | OutcomeUnknown<S, R>
  | DeployError
  | TransientError;

/** One attempt of a task run, as its body sees it. */
export interface Attempt {
  readonly output: OutputWriter;
  /** The same text in every attempt of this task run. Give it alone as the idempotency key of an outside system. */
  readonly operationKey: string;
  /** A number that grows with every attempt. Give it only to a store that compares tokens. */
  readonly fencingToken: number;
  readonly app: NoWaitApp;
  readonly run: TaskRunId;
  /** 1-based attempt number of this task run (1 to 32,767). */
  readonly number: number;
  readonly worker: WorkerId;
  /** Immediate origin of this task run. */
  readonly origin: Origin;
  /** Original root origin traced back through parent workflows, reruns, and end hooks. */
  readonly rootOrigin: Origin;
  /** The stop request that reached this attempt (absent: none). A body with `LEAVE_TO_BODY` stops when it sees one. */
  stopRequest(): StopRequested | undefined;
  /** Publishes the latest value of a declared name of this task run. Fenced by the attempt's claim. */
  publish<V>(
    published: PublishedValue<V>,
    value: NoInfer<V>,
  ): Promise<Ok<null> | AttemptLostClaim | InvalidCall | DeployError | TransientError | OutcomeUnknownCallAgain>;
  /** The latest value published under this name by this task run (from an earlier attempt or earlier in this attempt). */
  readPublished<V>(
    published: PublishedValue<V>,
  ): Promise<Ok<V> | NotPublishedYet | ValueErased | InvalidCall | DeployError | TransientError>;
}

// =====================================================================================================================
// Inside a worker: durable functions
// =====================================================================================================================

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

/** The context of a durable function body. Every call is recorded; a replay gives the recorded answer. A recorded call
 * answers no lost reply and no temporary or deployment problem: those quarantine the run, or the next wake-up makes
 * the call again. The body must not read the clock, randomness, files, the network or the database directly. */
export interface WorkflowContext extends RunCommands<"RECORDED"> {
  /** Runs a task as a queued step and waits for its end. `endHooks`: 1 to 8 hooks started when this step ends. */
  runStep<I, O, E>(
    task: TaskDefinition<I, O, E>,
    input: NoInfer<I>,
    options?: {
      readonly deadline?: Deadline | undefined;
      readonly priority?: number | undefined;
      readonly endHooks?: readonly EndHook<StepEndHookInput<NoInfer<I>, NoInfer<O>, NoInfer<E>>>[] | undefined;
    },
  ): Promise<StepOutcome<O, E>>;
  /** Starts a queued task step without waiting; wait on the returned `Pending` handle with `waitFirst` or `waitAll`.
   * `endHooks`: 1 to 8 hooks started when this step ends. */
  startStep<I, O, E>(
    task: TaskDefinition<I, O, E>,
    input: NoInfer<I>,
    options?: {
      readonly deadline?: Deadline | undefined;
      readonly priority?: number | undefined;
      readonly endHooks?: readonly EndHook<StepEndHookInput<NoInfer<I>, NoInfer<O>, NoInfer<E>>>[] | undefined;
    },
  ): Promise<Pending<StepOutcome<O, E>>>;
  /** Runs a short non-limited, non-isolated task in the wake-up's own seat with no queue round trip; it takes no
   * `deadline` and no `priority` (the options type has neither; `horsies check` refuses a call that sets either:
   * `INLINE_STEP_HAS_DEADLINE`, `INLINE_STEP_HAS_PRIORITY`; it also refuses the call if the task declares `ISOLATED` execution, a `runLimit`, or `published` values). `endHooks`: 1 to 8
   * hooks started when this step ends. */
  runInlineStep<I, O, E>(
    task: TaskDefinition<I, O, E>,
    input: NoInfer<I>,
    options?: {
      readonly endHooks?: readonly EndHook<StepEndHookInput<NoInfer<I>, NoInfer<O>, NoInfer<E>>>[] | undefined;
    },
  ): Promise<StepOutcome<O, E>>;
  /** Runs a `DatabaseStepTask` inside the horsies database's step transaction, committing application SQL and the step
   * record atomically. `endHooks`: 1 to 8 hooks started when this step ends. */
  runDatabaseStep<I, O, E>(
    task: DatabaseStepTaskDefinition<I, O, E>,
    input: NoInfer<I>,
    options?: {
      readonly endHooks?: readonly EndHook<StepEndHookInput<NoInfer<I>, NoInfer<O>, NoInfer<E>>>[] | undefined;
    },
  ): Promise<StepOutcome<O, E>>;
  /** Starts a child workflow run and waits for its end. `endHooks`: 1 to 8 hooks started when this child step ends. */
  runChild<I, O, E>(
    workflow: WorkflowDefinition<I, O, E>,
    input: NoInfer<I>,
    options?: {
      readonly deadline?: Duration | undefined;
      readonly priority?: number | undefined;
      readonly endHooks?: readonly EndHook<StepEndHookInput<NoInfer<I>, NoInfer<O>, NoInfer<E> | EndJoinNotMet>>[] | undefined;
    },
  ): Promise<RunEnd<O, E>>;
  /** Starts a child workflow run without waiting; `whenParentEnds` decides whether the child cancels or keeps running if
   * this parent ends first. `endHooks`: 1 to 8 hooks started when this child step ends. */
  startChild<I, O, E>(
    workflow: WorkflowDefinition<I, O, E>,
    input: NoInfer<I>,
    options: {
      readonly whenParentEnds: ChildAtParentEnd;
      readonly deadline?: Duration | undefined;
      readonly priority?: number | undefined;
      readonly endHooks?: readonly EndHook<StepEndHookInput<NoInfer<I>, NoInfer<O>, NoInfer<E> | EndJoinNotMet>>[] | undefined;
    },
  ): Promise<Pending<RunEnd<O, E>>>;
  /** Sends a task run that lives outside this run; the run does not wait for it. */
  send<I, O, E>(
    task: TaskDefinition<I, O, E>,
    input: NoInfer<I>,
    options?: SendOptions,
  ): Promise<Ok<Sent<TaskRunRef<I, O, E>>> | RunLimitFull | InvalidCall>;
  send<I, O, E>(
    task: TaskDefinition<I, O, E>,
    input: NoInfer<I>,
    options: SendOptions & { readonly key: Once },
  ): Promise<Ok<Sent<TaskRunRef<I, O, E>>> | KeyConflict | RunLimitFull | InvalidCall>;
  /** Starts an independent workflow run outside this run; the run does not wait for it. */
  start<I, O, E>(
    workflow: WorkflowDefinition<I, O, E>,
    input: NoInfer<I>,
    options?: StartOptions,
  ): Promise<Ok<Started<WorkflowRunRef<I, O, E>>> | RunLimitFull | InvalidCall>;
  start<I, O, E>(
    workflow: WorkflowDefinition<I, O, E>,
    input: NoInfer<I>,
    options: StartOptions & { readonly key: Once },
  ): Promise<Ok<Started<WorkflowRunRef<I, O, E>>> | KeyConflict | RunLimitFull | InvalidCall>;
  signal<N extends string, P, R>(
    run: AnyWorkflowRunRef,
    signal: SignalDefinition<N, P, R>,
    payload: NoInfer<P>,
    options?: { readonly matchKey?: string | undefined; readonly dedupKey?: string | undefined },
  ): Promise<Ok<SentAnswer<R>> | RecordedSignalRefusal>;
  signalOrStart<I, O, E, N extends string, P, R>(
    workflow: WorkflowDefinition<I, O, E>,
    input: NoInfer<I>,
    signal: SignalDefinition<N, P, R>,
    payload: NoInfer<P>,
    options: StartOptions & {
      readonly key: Once;
      readonly matchKey?: string | undefined;
      readonly dedupKey?: string | undefined;
    },
  ): Promise<Ok<SignaledOrStarted<WorkflowRunRef<I, O, E>, SentAnswer<R>>> | RecordedSignalOrStartRefusal>;
  state(run: AnyTaskRunRef): Promise<Ok<TaskRunState> | RecordedRefusal>;
  state(run: AnyWorkflowRunRef): Promise<Ok<WorkflowRunState> | RecordedRefusal>;
  published<V>(
    run: AnyTaskRunRef | AnyWorkflowRunRef,
    published: PublishedValue<V>,
  ): Promise<Ok<V> | NotPublishedYet | ValueErased | RecordedRefusal>;
  /** Publishes the latest value of a declared name. A value over the protocol hard maximum answers `INVALID_CALL`
   * (`VALUE_TOO_LARGE`); a value over `Cluster.storedValueLimitBytes` quarantines the run. */
  publish<V>(published: PublishedValue<V>, value: NoInfer<V>): Promise<Ok<null> | InvalidCall>;
  /** Replies to a signal that a wait took. A signal with no reply type takes no reply (a type error). */
  reply<R>(
    received: SignalReceived<string, unknown, R> & TakesReply<R>,
    value: NoInfer<R>,
  ): Promise<Ok<null> | SignalAlreadyReplied>;
  /** Waits for the first member that resolves, or for `until` (a positive duration or future timestamp, no maximum).
   * 1 to 8 members (the arity bound, checked by the type). A wait never stops remaining members. */
  waitFirst<const M extends readonly WaitMember<unknown>[]>(
    members: M & { readonly length: WaitMemberCount },
    options: { readonly until: Duration | Date },
  ): Promise<AnswerOf<M[number]> | TimeReached>;
  /** Waits for every pending step/child member (1 to 8 members); answers keep their input order. */
  waitAll<const M extends readonly Pending<unknown>[]>(
    members: M & { readonly length: WaitMemberCount },
  ): Promise<{ readonly [K in keyof M]: AnswerOf<M[K]> }>;
  /** Waits for every pending and/or `ChangeOf` member (1 to 8 members), returning early if an `onSignal` arrival (such
   * as `EndRequest.arrival()`) or `until` (a positive duration or future timestamp, no maximum) occurs first. */
  waitAll<
    const M extends readonly WaitMember<unknown, "Pending" | "ChangeOf">[],
    const S extends readonly WaitMember<unknown, "SignalArrival">[] = readonly [],
  >(
    members: M & { readonly length: WaitMemberCount },
    options: {
      readonly until: Duration | Date;
      readonly onSignal?: S | undefined;
    },
  ): Promise<{ readonly [K in keyof M]: AnswerOf<M[K]> } | AnswerOf<S[number]> | TimeReached>;
  /** Waits for every pending member of a homogeneous list (1 to 10,000 members). */
  waitAllList<A>(pending: readonly Pending<A>[]): Promise<readonly A[]>;
  /** Waits for every pending and/or `ChangeOf` member of a homogeneous list (1 to 10,000 members), returning early if an
   * `onSignal` arrival or `until` (> 0, no maximum) occurs first. */
  waitAllList<A, const S extends readonly WaitMember<unknown, "SignalArrival">[] = readonly []>(
    members: readonly WaitMember<A, "Pending" | "ChangeOf">[],
    options: {
      readonly until: Duration | Date;
      readonly onSignal?: S | undefined;
    },
  ): Promise<readonly A[] | AnswerOf<S[number]> | TimeReached>;
  /** Requests cancellation of 1 to 1,000 still-open steps (`STOPPED_BY_WORKFLOW_CODE`) and child workflows
   * (`CANCELLED_BY_PARENT`) that the run no longer needs. Already-ended items keep their outcome; wait on them if you
   * need each final outcome. */
  stopSteps(pending: readonly Pending<unknown>[]): Promise<void>;
  /** Waits with no worker held until `until` (a positive duration or future timestamp, no maximum). */
  sleep(until: Duration | Date): Promise<void>;
  /** Runs `compute` once and records its value using `value`; a replay returns the recorded value. Use it for
   * non-deterministic local computation (such as generating a random value). `compute` must not do I/O or call horsies
   * (use a step for I/O). Refuses `INVALID_CALL` (`VALUE_TOO_LARGE`) if the value exceeds the recorded-value maximum. */
  record<V>(value: Schema<V>, compute: () => V): Promise<Ok<V> | InvalidCall>;
  /** Recorded current database timestamp (deterministic across replays). */
  now(): Promise<Date>;
  /** Recorded newly generated unique identifier text (deterministic across replays). */
  newId(): Promise<string>;
  /** Recorded patch check: true in runs that reached this point after `patch` was introduced, false in older runs. */
  patchApplies(patch: Patch): Promise<boolean>;
  /** Remaining step slots in this segment before `maxStepsPerSegment` (`SEGMENT_FULL`). */
  segmentStepsLeft(): number;
  /** Continues this durable function run in a fresh segment with the same run id. `workflow` must have the same
   * workflow name as this run and may name this version or another registered version. Wait for or stop all open steps
   * and children first, or this call refuses `NEW_SEGMENT_WITH_OPEN_STEPS`. */
  newSegment<I>(
    workflow: DurableFunctionDefinition<I, unknown, unknown>,
    input: NoInfer<I>,
  ): Ok<NewSegment> | NewSegmentWithOpenSteps;
  /** Immediate origin of this workflow run. */
  origin(): Origin;
  /** Original root origin traced back through parent workflows, reruns, and end hooks. */
  rootOrigin(): Origin;
}

// =====================================================================================================================
// Inside a worker: graphs
// =====================================================================================================================

/** A node of a graph that is being built. As a join member it means "this node completed". */
export interface Node {
  readonly [brand]: "Node";
  readonly id: string;
  /** A join member: the node ended, with any outcome. */
  ended(): Ended;
}

/** A join member: the node ended, with any outcome. */
export interface Ended {
  readonly [brand]: "Ended";
}

/** A join: the rule of `waitsFor` and `completesWhen`. */
export interface Join {
  readonly [brand]: "Join";
}

export type JoinMember = Node | Ended | Join;
/** Holds when at least `minCompleted` members hold (completed for `Node` members, or satisfied for `Ended` / nested
 * `Join` members). */

/** A node that runs a task or a child workflow. */
export interface WorkNode<O, E> extends Node {
  /** A stand-in for the node's value, only for a field of another node's input. Elsewhere it throws `HorsiesDefect`. */
  value(): O;
  /** A stand-in for the node's outcome, only for a field of another node's input. */
  outcome(): NodeOutcome<O, E>;
}

/** A node that waits for one signal (no reply in a graph). If `until` passes before a matching signal arrives, the node
 * fails with `SIGNAL_WAIT_TIMED_OUT`, so downstream nodes referencing `value()` are `NODE_SKIPPED` while `.ended()`
 * joins proceed. */
export interface SignalWaitNode<P> extends Node {
  /** A stand-in for the received signal's payload, only for a field of another node's input (runs only if the signal
   * arrived before `until`). */
  value(): P;
}

export interface SleepNode extends Node {
  readonly sleep: true;
}

/** A node that holds a join and runs no work. */
export interface JoinNode extends Node {
  readonly join: Join;
}
/** A stand-in for the outcomes of `nodes`, in order, only for a field of another node's input. */
/** A stand-in for the values of `nodes`, in order, only for a field of another node's input (every node must be a
 * completed dependency). */

/** The end rule of a graph: its output node and its end join. */
export interface GraphEnd<O> {
  readonly [brand]: "GraphEnd";
  readonly [phantom]?: O;
}

interface NodeOptions {
  readonly waitsFor?: Join | undefined;
}

/** Builds the nodes of one graph run from its input. At most 10,000 nodes; node ids are unique (1 to 255 bytes). */
export interface GraphBuilder {
  /** A node that runs `task`. `waitsFor`: the join that must hold before it runs (absent: at once). `publishAs`: the
   * run publishes the node's value under this name. `endHooks`: 1 to 8 hooks started when this node ends. */
  task<I, O, E>(
    nodeId: string,
    task: TaskDefinition<I, O, E>,
    input: NoInfer<I>,
    options?: NodeOptions & {
      readonly deadline?: Deadline | undefined;
      readonly publishAs?: PublishedValue<NoInfer<O>> | undefined;
      readonly endHooks?: readonly EndHook<StepEndHookInput<NoInfer<I>, NoInfer<O>, NoInfer<E>>>[] | undefined;
    },
  ): WorkNode<O, E>;
  /** A node that runs a child workflow run; a child graph's end join failure is in the node's error type. `endHooks`: 1
   * to 8 hooks started when this child node ends. */
  child<I, O, E>(
    nodeId: string,
    workflow: WorkflowDefinition<I, O, E>,
    input: NoInfer<I>,
    options?: NodeOptions & {
      readonly deadline?: Duration | undefined;
      readonly endHooks?: readonly EndHook<StepEndHookInput<NoInfer<I>, NoInfer<O>, NoInfer<E> | EndJoinNotMet>>[] | undefined;
    },
  ): WorkNode<O, E | EndJoinNotMet>;
  /** A node that waits for a signal until `until` (a positive duration counted from when the node becomes ready, or a
   * future timestamp; no maximum). If `until` passes first, the node fails (`SIGNAL_WAIT_TIMED_OUT`), skipping
   * downstream `value()` consumers while allowing `.ended()` joins to proceed. A graph signal takes no reply, and
   * `EndRequest` is not a signal definition. */
  signalWait<N extends string, P>(
    nodeId: string,
    signal: SignalDefinition<N, P, never>,
    options: NodeOptions & { readonly until: Duration | Date; readonly matchKey?: string | undefined },
  ): SignalWaitNode<P>;
  /** A durable timer node that completes after `until` (a positive duration counted from when the node's `waitsFor`
   * join holds, or a future timestamp; no maximum). */
  sleep(nodeId: string, until: Duration | Date, options?: NodeOptions): SleepNode;
  /** A named synchronization node that holds when `join` holds without running a task (useful for sharing a complex
   * join expression across multiple downstream nodes). */
  join(nodeId: string, join: Join): JoinNode;
  /** The run completes with `output`'s value when `completesWhen` holds; else it fails `END_JOIN_NOT_MET`. */
  end<O>(rule: { readonly output: WorkNode<O, unknown>; readonly completesWhen: Join }): GraphEnd<O>;
  /** Immediate origin of this graph run. */
  origin(): Origin;
  /** Original root origin traced back through parent workflows, reruns, and end hooks. */
  rootOrigin(): Origin;
}

/** The input of a run end hook: the run, its input and how it ended. */
export interface RunEndHookInput<I, O, E> {
  readonly run: WorkflowRunRef<I, O, E>;
  readonly input: I;
  readonly end: RunEnd<O, E>;
  readonly endKind: RunEndKind;
}

/** The input of a step end hook: the workflow run, the 1-based step number, its input and how it ended. */
export interface StepEndHookInput<I, O, E> {
  readonly run: WorkflowRunId;
  readonly step: number;
  readonly input: I;
  /** `CHILD_STEP_RELEASED` when the parent run ended and released a child step's run, which keeps running. */
  readonly end: StepOutcome<O, E> | ChildStepReleased;
  readonly endKind: StepEndKind;
}

// =====================================================================================================================
// Configuration: plain objects. `Horsies.create` checks each value; a bad value is a config problem.
// =====================================================================================================================

/** The horsies database. horsies never writes `url` to a log.
 * - `url`: required PostgreSQL connection URL.
 * - `poolSize`: max pooled connections (default 5).
 * - `acquireTimeout`: max wait to acquire a connection from the pool (default 30 s).
 * - `recycleAfter`: max age before a pooled connection is recycled (default 30 minutes).
 * - `tcpUserTimeout`: TCP retransmit timeout on database sockets (default 30 s).
 * - `poolerSessionUrl`: direct session-mode URL used for advisory locks and notices when a transaction pooler sits in
 *   front of PostgreSQL (absent: direct connection via `url`). */
export interface Database {
  readonly url: string;
  readonly poolSize?: number | undefined;
  readonly acquireTimeout?: Duration | undefined;
  readonly recycleAfter?: Duration | undefined;
  readonly tcpUserTimeout?: Duration | undefined;
  readonly poolerSessionUrl?: string | undefined;
}

/** A separate application database: a caller transaction on it (`app.transaction(conn, { database: name })`) defers
 * every call in its outbox table. horsies uses `url` to relay outbox rows and run live checks and never logs `url`.
 * `name`: `[a-z][a-z0-9_]{0,62}`; an app declares at most 64 app databases. */
export interface AppDatabase {
  readonly name: string;
  readonly url: string;
  /** Required; there is no fallback. */
  readonly relayWake: RelayWake;
  /** The schema of the app database that holds the outbox table (1 to 63 bytes, the PostgreSQL name limit; default
   * `"public"`). */
  readonly schema?: string;
}

/** How a worker learns that an app database's outbox has new rows. `LISTEN_ON_DATABASE_URL`: LISTEN through the app
 * database `url` (a worker refuses to start when `url` goes through a transaction pooler, where LISTEN does not work).
 * `LISTEN_ON_SESSION_URL`: LISTEN through a session-mode URL of the same database (never logged). `POLL`: no LISTEN;
 * read the outbox every `every` (at least 100 ms, which keeps a busy poll off the app database). */
export type RelayWake =
  | { readonly kind: "LISTEN_ON_DATABASE_URL" }
  | { readonly kind: "LISTEN_ON_SESSION_URL"; readonly url: string }
  | { readonly kind: "POLL"; readonly every: Duration };

/** Cluster-wide settings registered by each worker and shared across every process. Defaults:
 * - `storedValueLimitBytes`: 8,388,608 (8 MiB), max encoded size of one stored input, output, payload, or published value (1 KiB to 256 MiB).
 * - `repeatRecords`: 1 day, retention window for lost-reply repeat records (whole days, 1 to 1,825).
 * - `workerSnapshots`: 7 days, retention window for worker health snapshots (whole days, 1 to 1,825).
 * - `incidentRecords`: 30 days, retention window for child-process crash incident records (whole days, 1 to 1,825).
 *   `horsies check` refuses a part of a day in a retention window.
 * - `batchesAtOnce`: 4 (0 to 10,000), expected concurrent large batches used to size PostgreSQL lock-table live checks.
 * - `lockEntriesForOtherApps`: 1,000, lock-table headroom reserved for non-horsies queries in live checks.
 * - `clusterCap`: `Cap.UNLIMITED` (default; no cluster-wide cap on concurrently claimed/running task attempts). */
export interface Cluster {
  readonly storedValueLimitBytes?: number | undefined;
  readonly repeatRecords?: Duration | undefined;
  readonly workerSnapshots?: Duration | undefined;
  readonly incidentRecords?: Duration | undefined;
  readonly batchesAtOnce?: number | undefined;
  readonly lockEntriesForOtherApps?: number | undefined;
  readonly clusterCap?: Cap | undefined;
}

/** Workflow execution policy of a worker running workflows:
 * - `wakeUpCrashLimit`: required consecutive wake-up crash limit before a workflow run is quarantined (1 to 1,000; also in `TestRuntime`).
 * - `wakeUpTimeLimit`: max total wall time of one workflow wake-up (1 s to 1 h; default 60 s).
 * - `wakeUpTimeSlice`: max CPU/step slice before checkpointing within a wake-up (1 s to 10 min; default 10 s).
 * - `linger`: how long a wake-up waits for fast-completing steps before suspending (0 to 60 s; default 2 s). */
export interface WorkflowPolicy {
  readonly wakeUpCrashLimit: number;
  readonly wakeUpTimeLimit?: Duration | undefined;
  readonly wakeUpTimeSlice?: Duration | undefined;
  readonly linger?: Duration | undefined;
}

/** Shared child processes of a worker that run bodies on async seats.
 * - `count` (1 to 1,024), `seatsPerProcess` (1 to 1,000 on async seats, 1 to 256 on thread seats): required (worker capacity is explicit).
 * - `maxDrainTime`: required max time a draining child process waits for stuck seats before force-killing them; work
 *   killed with a drained child process ends `NEIGHBOUR_STUCK`. If a shared child process dies without a known culprit,
 *   each attempt that was running in it runs alone in an isolated child process to identify the culprit.
 * - `databaseStepConnections`: pooled horsies connections per child for database steps (default 0: runs no database step).
 * - `recycleAfterCount`, `recycleAboveMemoryBytes`: recycle a child process after that many attempts or above that
 *   resident memory (absent: never recycled for that reason). */
export interface SharedAsyncProcesses {
  readonly count: number;
  readonly seatsPerProcess: number;
  readonly maxDrainTime: Duration;
  readonly databaseStepConnections?: number | undefined;
  readonly recycleAfterCount?: number | undefined;
  readonly recycleAboveMemoryBytes?: number | undefined;
}

/** Shared child processes of a worker that run bodies on thread seats (worker threads). Same rules as `SharedAsyncProcesses`. */
export type SharedThreadProcesses = SharedAsyncProcesses;

/** Isolated child processes of a worker that run one attempt or wake-up each (`count`: 1 to 1,024). */
export interface IsolatedProcesses {
  readonly count: number;
  readonly recycleAfterCount?: number | undefined;
  readonly recycleAboveMemoryBytes?: number | undefined;
}

/** Startup hook run once in each new child process before any work, bounded by `maxDuration`. If `run` rejects or
 * exceeds `maxDuration`, the child process exits and fails startup before claiming work. */
export interface ChildProcessStart {
  readonly run: () => Promise<void>;
  readonly maxDuration: Duration;
}

/** A worker profile: what this process runs when `app.serve()` is called. One profile per process. Its capacity is
 * its child process groups; `horsies check` refuses a worker with none (`WORKER_HAS_NO_CHILD_PROCESSES`).
 * - `name`: required profile name.
 * - `prefetchBuffer`: attempts claimed ahead of available seats (absent: no prefetch; forbidden with `clusterCap`).
 * - `claimLease`: duration of a claimed attempt lease before recovery (1 s to 1 h; default 60 s).
 * - `beatInterval`: worker heartbeat cadence (1 s to 2 min; default 30 s).
 * - `selfStopAfter`: max time without a confirmed heartbeat before the worker self-stops (2 s to 1 h; default 120 s).
 * - `livenessMargin`: grace window beyond `selfStopAfter` before other workers declare this worker dead (1 s to 10 min; default 30 s).
 * - `shutdownWaitLimit`: max graceful wait for running work during shutdown/drain (default 300 s).
 * - `cluster`: cluster settings (defaults to `Cluster` defaults).
 * - `workflows`: required when the definitions list a workflow (`WORKFLOW_POLICY_MISSING`).
 * - `parentCpu`: `"SHARED"` (default) or `"OWN_CORE"` (see `ParentCpu`). */
export interface Worker {
  readonly name: string;
  readonly sharedAsync?: SharedAsyncProcesses | undefined;
  readonly sharedThread?: SharedThreadProcesses | undefined;
  readonly isolated?: IsolatedProcesses | undefined;
  readonly workflows?: WorkflowPolicy | undefined;
  readonly prefetchBuffer?: number | undefined;
  readonly childProcessStart?: ChildProcessStart | undefined;
  readonly cluster?: Cluster | undefined;
  readonly claimLease?: Duration | undefined;
  readonly beatInterval?: Duration | undefined;
  readonly selfStopAfter?: Duration | undefined;
  readonly livenessMargin?: Duration | undefined;
  readonly shutdownWaitLimit?: Duration | undefined;
  readonly parentCpu?: ParentCpu | undefined;
}

/** Where the worker's parent process runs. `"SHARED"` (default): the operating system places it on any CPU.
 * `"OWN_CORE"`: on Linux, the parent process gets a CPU core of its own, so its beats and claims stay on time while task
 * bodies use the other cores. Refusals at deploy (`DeployError`): `WORKER_PLACEMENT_NOT_ON_LINUX`,
 * `WORKER_ALLOWED_CPUS_UNREADABLE`, `WORKER_TOO_FEW_CORES_FOR_OWN_CORE`, `WORKER_CPU_TOPOLOGY_UNREADABLE`,
 * `WORKER_THREADS_UNLISTED`, `WORKER_THREADS_ABOVE_MAXIMUM`, `WORKER_THREAD_CPUS_REFUSED`. */
export type ParentCpu = "SHARED" | "OWN_CORE";

/** The scheduler of this process. `checkInterval`: how often due schedules are polled (whole seconds, 1 to 60; default 1 s); `scheduler: {}`
 * enables the scheduler with defaults. */
export interface Scheduler {
  readonly checkInterval?: Duration | undefined;
}

export type LogFormat = "TEXT" | "JSON";

/** Logs, metrics and traces. Defaults: text logs, no metrics endpoint, no trace export. `metricsPort`: TCP port for the
 * Prometheus-format metrics HTTP server (absent: metrics endpoint off). */
export interface Telemetry {
  readonly logs?: LogFormat | undefined;
  readonly metricsPort?: number | undefined;
  readonly otlpTraceEndpoint?: string | undefined;
}

/** What a stored value is, for the value codec. */
export type CodecRole =
  | "INPUT"
  | "OUTPUT"
  | "ERROR_DATA"
  | "SIGNAL_PAYLOAD"
  | "REPLY"
  | "PUBLISHED_VALUE"
  | "RECORDED_VALUE"
  | "OUTPUT_CHUNK"
  | "STORED_SCHEDULE_INPUT"
  | "KEY_TEXT"
  | "MATCH_KEY_TEXT";

/** (`CodecRoot`) The root of a `STORED_SCHEDULE_INPUT`: the schedule's id, before any run exists. */
export interface CodecScheduleRoot {
  readonly kind: "CODEC_SCHEDULE_ROOT";
  readonly id: string;
  toText(): string;
}

/** (`CodecRoot`) The root of the `SIGNAL_PAYLOAD` and `MATCH_KEY_TEXT` of a signal or signal-or-start held in a caller
 * transaction: the call's id, until the relay delivers it and encodes it again for the receiving run's tree (a
 * destroyed key at that decode answers the call `VALUE_ERASED`). */
export interface CodecHeldCallRoot {
  readonly kind: "CODEC_HELD_CALL_ROOT";
  readonly id: string;
  toText(): string;
}

/** The root of the tree whose key protects a value: a task run, a workflow run, a schedule, or a held call. Every
 * member has `toText()`, one text form for a codec that derives one key id and does not branch on the kind. */
export type CodecRoot = TaskRunId | WorkflowRunId | CodecScheduleRoot | CodecHeldCallRoot;

/** What the value codec knows of one value: its role and the root of its tree (one key per tree: erasure of a tree is
 * one key destroyed). */
export interface CodecContext {
  readonly role: CodecRole;
  readonly root: CodecRoot;
}

/** Encrypts or compresses every stored value. Every process of an app declares the same codec. Returning `undefined`
 * from `decode` reports a destroyed key (`VALUE_ERASED` on typed reads); throwing from `encode` or `decode` refuses the
 * call with `DEPLOY_ERROR` (`VALUE_CODEC_REFUSED`). */
export interface ValueCodec {
  encode(data: Uint8Array, context: CodecContext): Uint8Array;
  decode(data: Uint8Array, context: CodecContext): Uint8Array | undefined;
}

/** Closed list of configuration, static-check, and live-check problem codes. */
export type CheckProblemCode =
  | "NODE_ID_REPEATED"
  | "NODE_ID_INVALID"
  | "NODE_INPUT_TYPE_MISMATCH"
  | "NODE_VALUE_USED_OUTSIDE_INPUT"
  /** A node reads the outcome or value of a node that is not in its `waits_for`. Add that node to `waits_for`. */
  | "NODE_INPUT_NOT_A_DEPENDENCY"
  /** A node reads the value of a node that is in its `waits_for`, but the `waits_for` does not make sure that the node succeeded. Read the outcome, or require success in `waits_for`. */
  | "NODE_VALUE_NOT_REQUIRED_BY_WAITS_FOR"
  | "NODE_OF_ANOTHER_BUILDER"
  /** A quorum is larger than the number of nodes it counts. */
  | "QUORUM_ABOVE_DEPENDENCY_COUNT"
  /** A quorum is 0. A quorum must be 1 or more. */
  | "QUORUM_NOT_ABOVE_ZERO"
  | "GRAPH_TOO_MANY_NODES"
  /** A graph that a builder gave is too large to store: its stored text is over 64 MiB. */
  | "GRAPH_TOO_LARGE"
  /** A join tree of a graph is nested deeper than 16 levels. */
  | "GRAPH_JOIN_TREE_TOO_DEEP"
  /** A join tree of a graph holds more than 16384 items. */
  | "GRAPH_JOIN_TREE_TOO_LARGE"
  | "GRAPH_BUILDER_READS_CLOCK"
  | "GRAPH_BUILDER_RAISED_ON_CHECK_INPUT"
  | "BUILDER_BRANCH_NOT_RUN_BY_CHECK_INPUTS"
  | "SINK_NODE_NOT_IN_END_JOIN"
  | "OUTPUT_NODE_NOT_REQUIRED_BY_END_JOIN"
  | "RUN_LIMIT_KEY_OF_ANOTHER_INPUT"
  | "RUN_LIMIT_WAIT_CYCLE"
  | "LIMITED_WORKFLOW_WITHOUT_DEADLINE"
  | "SIGNAL_NAME_RESERVED"
  | "SIGNAL_REPLY_ON_GRAPH"
  | "GRAPH_SIGNAL_WAIT_OF_END_REQUEST"
  | "ERROR_CODE_TEXT_INVALID"
  | "ERROR_CODE_REPEATED"
  | "ERROR_CODE_RESERVED"
  | "TYPE_CANNOT_CROSS_WIRE"
  | "RETRY_CODE_NOT_DECLARED_BY_TASK"
  | "RETRY_CODE_NAMED_TWICE"
  /** A number is outside its bound (for example above the maximum). */
  | "VALUE_OUT_OF_BOUND"
  /** A duration has a part below one microsecond. PostgreSQL stores a duration in whole microseconds. */
  | "DURATION_NOT_WHOLE_MICROSECONDS"
  | "NAME_INVALID"
  | "DEFINITION_REFERENCED_NOT_LISTED"
  /** A run hook names a task that is not a queued task (for example a database step task). */
  | "END_HOOK_TARGET_NOT_QUEUED_TASK"
  /** A code schedule names a task that is not a queued task as its target. */
  | "SCHEDULE_TARGET_NOT_QUEUED_TASK"
  | "DEFINITION_LIST_ABOVE_MAXIMUM"
  | "IMPLEMENTATION_NOT_LISTED"
  /** A database URL does not parse, or its scheme is not accepted. `subject` names the URL. */
  | "DATABASE_URL_MALFORMED"
  /** `pooler_session_url` is the same URL as the database URL. The session URL must reach the database without the transaction pooler. */
  | "POOLER_SESSION_URL_EQUALS_DATABASE_URL"
  | "WORKFLOW_POLICY_MISSING"
  | "WORKER_HAS_NO_CHILD_PROCESSES"
  /** A worker is configured and the definitions give it no queue to serve. */
  | "WORKER_SERVES_NO_QUEUE"
  | "WAKE_UP_SLICE_AND_LINGER_NOT_BELOW_TIME_LIMIT"
  | "SELF_STOP_NOT_ABOVE_BEAT_INTERVAL"
  | "CLUSTER_CAP_WITH_PREFETCH"
  | "TASK_NAME_REPEATED"
  | "WORKFLOW_VERSION_LISTED_TWICE"
  | "QUEUE_NAME_REPEATED"
  | "SIGNAL_NAME_REPEATED"
  /** Two versions of one workflow declare the same signal name with different `bufferLimit` values. */
  | "SIGNAL_BUFFER_LIMIT_CONFLICT"
  | "PUBLISHED_VALUE_NAME_REPEATED"
  | "RUN_LIMIT_NAME_REPEATED"
  | "SCHEDULE_NAME_REPEATED"
  /** Two workflow declarations of one form have the same name. A workflow is declared once. */
  | "WORKFLOW_NAME_REPEATED"
  /** A graph and a durable function are declared under one workflow name. */
  | "WORKFLOW_FORM_MISMATCH"
  | "SCHEDULE_INPUT_DOES_NOT_FIT"
  | "DURABLE_BODY_READS_CLOCK"
  | "DURABLE_BODY_READS_RANDOMNESS"
  | "DURABLE_BODY_CALLS_NETWORK"
  | "DURABLE_BODY_CALLS_DATABASE"
  | "END_HOOK_INPUT_TYPE_MISMATCH"
  | "END_HOOK_COUNT_ABOVE_MAXIMUM"
  | "SIGNAL_NOT_DECLARED"
  | "PUBLISHED_VALUE_NOT_DECLARED"
  | "SLEEP_LONGER_THAN_DEADLINE"
  | "APP_CALL_INSIDE_WORKER_CHILD_PROCESS"
  | "EXECUTION_MODE_NOT_SUPPORTED_BY_CLIENT"
  | "NODE_DEFINITION_NOT_IN_DEFINITIONS"
  /** A graph node nests the same graph, with the same check input and no `waits_for`. The graph would build itself without end. */
  | "GRAPH_NESTS_ITSELF_WITHOUT_WAITS_FOR"
  /** Found by a client-side walk of the builders, a bounded number of levels deep. Child graph nodes with no `waits_for` and no input binding repeat one graph, version and input, or go deeper than the walk bound. The nesting cannot end. */
  | "CHILD_NESTING_CANNOT_END"
  | "RUN_LIMIT_SCOPE_INVALID"
  | "RUN_LIMIT_KEY_IS_NODE_REFERENCE"
  | "NODE_INPUT_TOO_LARGE"
  | "DURATION_NOT_ABOVE_ZERO"
  | "EXECUTION_MODE_BODY_KIND_MISMATCH"
  | "BLOCKING_DURABLE_BODY_NEEDS_PANIC_UNWIND"
  | "CERTAIN_CRASH_RETRY_WITHOUT_LOSS_CODES"
  /** A `Retry.exponential` or `Retry.fixed` names no code. Use `Retry.none()` for no retry. */
  | "RETRY_POLICY_HAS_NO_CODES"
  | "DEFINITION_NOT_LISTED"
  | "INLINE_STEP_TIMEOUT_NOT_BELOW_WAKE_UP_TIME_LIMIT"
  | "INLINE_STEP_OF_LIMITED_TASK"
  /** An inline step call sets a `deadline`. The typed options have no `deadline`; the check finds a call that passes one anyway. */
  | "INLINE_STEP_HAS_DEADLINE"
  /** An inline step call sets a `priority`. The typed options have no `priority`; the check finds a call that passes one anyway. */
  | "INLINE_STEP_HAS_PRIORITY"
  | "DURABLE_BODY_READS_ENVIRONMENT"
  | "DURABLE_BODY_READS_FILE"
  | "DURABLE_BODY_UNORDERED_ITERATION"
  | "DURABLE_BODY_CONCURRENCY_PRIMITIVE"
  | "DURABLE_BODY_SWALLOWS_SUSPEND"
  | "STEP_CALL_NOT_IN_DEFINITIONS"
  | "INLINE_STEP_ISOLATION_REFUSED"
  | "OBSERVED_RUN_NOT_IN_DEFINITIONS"
  | "SENT_RUN_NOT_IN_DEFINITIONS"
  | "END_HOOK_CYCLE"
  | "END_HOOK_TARGET_MAXIMUM_REACHED"
  | "RUN_LIMIT_KEY_ON_END_HOOK_TARGET"
  | "RECORD_FUNCTION_CALLS_HORSIES"
  | "RECORD_FUNCTION_DOES_IO"
  | "PATCH_NOT_DECLARED"
  | "NEW_SEGMENT_OF_ANOTHER_WORKFLOW"
  | "INLINE_STEP_TASK_PUBLISHES_VALUE"
  | "APP_IMPORT_RAISED"
  | "SCHEDULE_INPUT_TOO_LARGE"
  | "SIGNAL_PAYLOAD_IS_END_REQUEST"
  | "VERSION_DEFINITION_CONFLICT"
  | "VERSION_WITH_OPEN_RUNS_REMOVED"
  | "IDLE_TRANSACTION_TIMEOUT_NOT_BELOW_WAKE_UP_TIME_LIMIT"
  | "STORED_OUTCOME_TYPE_CHANGED"
  | "AWAITED_SIGNAL_REMOVED"
  | "REFERENCED_TASK_REMOVED"
  | "BUILDER_WITH_PENDING_CHILD_CHANGED"
  | "APP_DATABASE_OUTBOX_MISSING"
  | "APP_DATABASE_OUTBOX_SCHEMA_OLD"
  | "CONNECTIONS_ABOVE_SERVER_LIMIT"
  | "WORKERS_DISAGREE_ON_TASK_MODE"
  | "WORKERS_DISAGREE_ON_TASK_QUEUE_OR_OPTIONS"
  | "WAITING_WORK_ON_UNSERVED_ROUTE"
  | "WORKERS_DISAGREE_ON_CLUSTER_SETTINGS"
  | "RUN_LIMIT_DEFINITION_CONFLICT"
  | "RUN_LIMIT_LIVE_MAX_OPEN_DIFFERS_FROM_INITIAL"
  | "TASK_RUN_LIMIT_CONFLICT"
  | "SCHEDULE_NAME_OWNED_BY_DATA"
  | "CHILD_PROCESS_EXIT_NOT_SEEN"
  | "SYNCHRONOUS_REPLICATION_OFF"
  | "IDLE_TRANSACTION_TIMEOUT_OFF"
  | "SHARED_LOCK_TABLE_SMALL_FOR_BATCHES"
  | "VALUE_CODEC_CANNOT_DECODE"
  | "TASK_RUNS_WITHOUT_LIVE_WORKER"
  | "AUTOVACUUM_NAPTIME_ABOVE_ONE_SECOND"
  | "SCHEDULE_STORED_INPUT_DOES_NOT_FIT"
  /** Live check: this build has no graph builder for a workflow version that still has runs whose graph is not built. */
  | "GRAPH_BUILDER_REMOVED_WITH_UNBUILT_RUNS"
  /** Live check: an `AppDatabase` is the horsies database itself; an app database must be a separate database. */
  | "APP_DATABASE_IS_HORSIES_DATABASE"
  /** Live check: an `AppDatabase` cannot be read, so its outbox cannot be checked. */
  | "APP_DATABASE_UNREADABLE"
  /** Live check: the server's connection limit cannot be read, so `CONNECTIONS_ABOVE_SERVER_LIMIT` cannot be checked. */
  | "SERVER_CONNECTION_LIMIT_UNREADABLE";

/** One check problem or advisory finding: its severity (`"PROBLEM"` blocks startup/deploy; `"FINDING"` is non-fatal),
 * code, subject (the definition or setting, by name), and what to fix. */
export interface ConfigProblem {
  readonly severity: "PROBLEM" | "FINDING";
  readonly code: CheckProblemCode;
  readonly subject: string;
  readonly detail: string;
}

/** `Horsies.create` or `check` found problems. Every problem is in `problems`, at once. Not a refusal of a call. */
export interface InvalidConfig {
  readonly ok: false;
  readonly kind: "INVALID_CONFIG";
  readonly problems: readonly [ConfigProblem, ...ConfigProblem[]];
}

/** `ops.checkLive` found problems of this build against the live database. An answer. */
export interface LiveCheckProblems {
  readonly ok: false;
  readonly kind: "LIVE_CHECK_PROBLEMS";
  readonly problems: readonly [ConfigProblem, ...ConfigProblem[]];
}

export interface CheckPassed {
  readonly definitions: number;
  readonly buildersRun: number;
}
/** The checks of `horsies check`, from code, with no worker and no database: every definition, every graph builder on
 * its check inputs, every retry policy, end hook and run-limit key, and the scan of durable bodies. Pure. */

// =====================================================================================================================
// Caller transactions
// =====================================================================================================================

/** The caller's driver client in an open transaction (for example node-postgres `PoolClient`). horsies writes its rows
 * through it, and database step tasks use `tx.connection` for application SQL in the same transaction. */
export interface CallerConnection {
  query(text: string, params?: readonly unknown[]): Promise<unknown>;
}

/** A deferred call written by a caller's transaction (or any call on a separate `AppDatabase` outbox transaction).
 * horsies applies it after the commit; `app.callAnswer(it)` reads its answer (`S` on success, `R` on apply-time domain
 * refusal). `toText()` stores it; `DeferredCall.parse(text)` reads it back (`EncodedValue` on success). */
export interface DeferredCall<S = EncodedValue, R extends Refusal = Refusal> {
  readonly kind: "DEFERRED_CALL";
  toText(): string;
  readonly [phantom]?: readonly [S, R];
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

/** The caller's open transaction on the horsies database (or a `DatabaseStepTask`'s step transaction).
 * - Unkeyed `send`, unkeyed `sendBatch`, and unkeyed `rerun` (task or workflow) write inline and commit with the
 *   caller's transaction.
 * - Every workflow `start` (keyed or unkeyed), keyed `send`, `signal`, `signalOrStart`, `rerunKeyed`, `sendBatchKeyed`,
 *   and `startBatch` is deferred: written as one row and applied after the commit so no horsies writer waits for the
 *   caller's transaction (`app.callAnswer` reads its result).
 * - A deferred `signal` finds its target run when the relay applies it, so a signal to a run that the same
 *   transaction starts is delivered after the commit; a missing target is answered at the apply (`RunNotFound`), not
 *   at the call.
 * - A rollback writes nothing. Use `connection` to execute application SQL in this transaction. */
export interface CallerTransaction<Conn extends CallerConnection = CallerConnection> {
  /** The open database connection of this transaction (for application SQL alongside horsies calls). */
  readonly connection: Conn;
  send<I, O, E>(
    task: TaskDefinition<I, O, E>,
    input: NoInfer<I>,
    options?: SendOptions,
  ): Promise<Ok<Sent<TaskRunRef<I, O, E>>> | CallerTransactionRefusal>;
  send<I, O, E>(
    task: TaskDefinition<I, O, E>,
    input: NoInfer<I>,
    options: SendOptions & { readonly key: Once },
  ): Promise<Ok<DeferredCall<Sent<TaskRunRef<I, O, E>>, KeyedSendApplyRefusal>> | CallerTransactionRefusal>;
  /** Every workflow start in a caller transaction (keyed or unkeyed) is deferred and applied after commit. */
  start<I, O, E>(
    workflow: WorkflowDefinition<I, O, E>,
    input: NoInfer<I>,
    options?: StartOptions,
  ): Promise<Ok<DeferredCall<Started<WorkflowRunRef<I, O, E>>, UnkeyedStartApplyRefusal>> | CallerTransactionRefusal>;
  start<I, O, E>(
    workflow: WorkflowDefinition<I, O, E>,
    input: NoInfer<I>,
    options: StartOptions & { readonly key: Once },
  ): Promise<Ok<DeferredCall<Started<WorkflowRunRef<I, O, E>>, KeyedStartApplyRefusal>> | CallerTransactionRefusal>;
  signal<N extends string, P, R>(
    run: AnyWorkflowRunRef,
    signal: SignalDefinition<N, P, R>,
    payload: NoInfer<P>,
    options?: { readonly matchKey?: string | undefined; readonly dedupKey?: string | undefined },
  ): Promise<Ok<DeferredCall<SentAnswer<R>, SignalApplyRefusal>> | CallerTransactionRefusal>;
  signalOrStart<I, O, E, N extends string, P, R>(
    workflow: WorkflowDefinition<I, O, E>,
    input: NoInfer<I>,
    signal: SignalDefinition<N, P, R>,
    payload: NoInfer<P>,
    options: StartOptions & {
      readonly key: Once;
      readonly matchKey?: string | undefined;
      readonly dedupKey?: string | undefined;
    },
  ): Promise<
    Ok<DeferredCall<SignaledOrStarted<WorkflowRunRef<I, O, E>, SentAnswer<R>>, SignalOrStartApplyRefusal>> | CallerTransactionRefusal
  >;
  /** Unkeyed task or workflow rerun on the horsies database: written inline with the caller's transaction. */
  rerun<I, O, E>(
    source: TaskRunRef<I, O, E>,
    options: CommandOptions,
  ): Promise<Ok<Sent<TaskRunRef<I, O, E>>> | RerunRefusedSourceCompleted | RerunRefusedSourceNotEnded | RecordedRefusal | CallerTransactionRefusal>;
  rerun<I, O, E>(
    source: WorkflowRunRef<I, O, E>,
    options: CommandOptions,
  ): Promise<
    | Ok<Started<WorkflowRunRef<I, O, E>>>
    | RerunRefusedSourceCompleted
    | RerunRefusedSourceNotEnded
    | RerunSourceIsChild
    | RecordedRefusal
    | CallerTransactionRefusal
  >;
  /** Keyed task or workflow rerun in a caller transaction: deferred and applied after commit. */
  rerunKeyed<I, O, E>(
    source: TaskRunRef<I, O, E>,
    options: CommandOptions & { readonly key: Once },
  ): Promise<Ok<DeferredCall<Sent<TaskRunRef<I, O, E>>, KeyedTaskRerunApplyRefusal>> | CallerTransactionRefusal>;
  rerunKeyed<I, O, E>(
    source: WorkflowRunRef<I, O, E>,
    options: CommandOptions & { readonly key: Once },
  ): Promise<Ok<DeferredCall<Started<WorkflowRunRef<I, O, E>>, KeyedWorkflowRerunApplyRefusal>> | CallerTransactionRefusal>;
  /** Unkeyed task batch on the horsies database (1 to 1,000 items): written inline (`BatchSent`). */
  sendBatch<I, O, E>(
    task: TaskDefinition<I, O, E>,
    items: readonly UnkeyedBatchItem<NoInfer<I>, Deadline>[],
  ): Promise<Ok<BatchSent<Sent<TaskRunRef<I, O, E>>>> | TxBatchRefusal>;
  /** Task batch with a key on every item (1 to 1,000 items): deferred and applied after commit (`app.callAnswer`). */
  sendBatchKeyed<I, O, E>(
    task: TaskDefinition<I, O, E>,
    items: readonly KeyedBatchItem<NoInfer<I>, Deadline>[],
  ): Promise<Ok<DeferredCall<BatchSent<Sent<TaskRunRef<I, O, E>>>, BatchApplyRefusal>> | TxBatchRefusal>;
  /** Workflow start batch (1 to 1,000 items): deferred and applied after commit (`app.callAnswer`). */
  startBatch<I, O, E>(
    workflow: WorkflowDefinition<I, O, E>,
    items: readonly BatchItem<NoInfer<I>, Duration>[],
  ): Promise<Ok<DeferredCall<BatchSent<Started<WorkflowRunRef<I, O, E>>>, BatchApplyRefusal>> | TxBatchRefusal>;
}

/** The caller's open transaction on a separate `AppDatabase`. Every call writes an outbox row in the app database and
 * returns `DeferredCall`; horsies relays and applies each call after the transaction commits (`app.callAnswer` reads
 * its outcome). A rollback writes nothing. */
export interface OutboxTransaction<Conn extends CallerConnection = CallerConnection> {
  /** The open app-database connection of this transaction. */
  readonly connection: Conn;
  send<I, O, E>(
    task: TaskDefinition<I, O, E>,
    input: NoInfer<I>,
    options?: SendOptions,
  ): Promise<Ok<DeferredCall<Sent<TaskRunRef<I, O, E>>, UnkeyedSendApplyRefusal>> | CallerTransactionRefusal>;
  send<I, O, E>(
    task: TaskDefinition<I, O, E>,
    input: NoInfer<I>,
    options: SendOptions & { readonly key: Once },
  ): Promise<Ok<DeferredCall<Sent<TaskRunRef<I, O, E>>, KeyedSendApplyRefusal>> | CallerTransactionRefusal>;
  start<I, O, E>(
    workflow: WorkflowDefinition<I, O, E>,
    input: NoInfer<I>,
    options?: StartOptions,
  ): Promise<Ok<DeferredCall<Started<WorkflowRunRef<I, O, E>>, UnkeyedStartApplyRefusal>> | CallerTransactionRefusal>;
  start<I, O, E>(
    workflow: WorkflowDefinition<I, O, E>,
    input: NoInfer<I>,
    options: StartOptions & { readonly key: Once },
  ): Promise<Ok<DeferredCall<Started<WorkflowRunRef<I, O, E>>, KeyedStartApplyRefusal>> | CallerTransactionRefusal>;
  signal<N extends string, P, R>(
    run: AnyWorkflowRunRef,
    signal: SignalDefinition<N, P, R>,
    payload: NoInfer<P>,
    options?: { readonly matchKey?: string | undefined; readonly dedupKey?: string | undefined },
  ): Promise<Ok<DeferredCall<SentAnswer<R>, SignalApplyRefusal>> | CallerTransactionRefusal>;
  signalOrStart<I, O, E, N extends string, P, R>(
    workflow: WorkflowDefinition<I, O, E>,
    input: NoInfer<I>,
    signal: SignalDefinition<N, P, R>,
    payload: NoInfer<P>,
    options: StartOptions & {
      readonly key: Once;
      readonly matchKey?: string | undefined;
      readonly dedupKey?: string | undefined;
    },
  ): Promise<
    Ok<DeferredCall<SignaledOrStarted<WorkflowRunRef<I, O, E>, SentAnswer<R>>, SignalOrStartApplyRefusal>> | CallerTransactionRefusal
  >;
  rerun<I, O, E>(
    source: TaskRunRef<I, O, E>,
    options: CommandOptions,
  ): Promise<Ok<DeferredCall<Sent<TaskRunRef<I, O, E>>, TaskRerunApplyRefusal>> | CallerTransactionRefusal>;
  rerun<I, O, E>(
    source: WorkflowRunRef<I, O, E>,
    options: CommandOptions,
  ): Promise<Ok<DeferredCall<Started<WorkflowRunRef<I, O, E>>, WorkflowRerunApplyRefusal>> | CallerTransactionRefusal>;
  rerunKeyed<I, O, E>(
    source: TaskRunRef<I, O, E>,
    options: CommandOptions & { readonly key: Once },
  ): Promise<Ok<DeferredCall<Sent<TaskRunRef<I, O, E>>, KeyedTaskRerunApplyRefusal>> | CallerTransactionRefusal>;
  rerunKeyed<I, O, E>(
    source: WorkflowRunRef<I, O, E>,
    options: CommandOptions & { readonly key: Once },
  ): Promise<Ok<DeferredCall<Started<WorkflowRunRef<I, O, E>>, KeyedWorkflowRerunApplyRefusal>> | CallerTransactionRefusal>;
  /** Task batch (1 to 1,000 items, keyed or unkeyed): written to the outbox and applied after commit. */
  sendBatch<I, O, E>(
    task: TaskDefinition<I, O, E>,
    items: readonly BatchItem<NoInfer<I>, Deadline>[],
  ): Promise<Ok<DeferredCall<BatchSent<Sent<TaskRunRef<I, O, E>>>, BatchApplyRefusal>> | TxBatchRefusal>;
  /** Workflow start batch (1 to 1,000 items): written to the outbox and applied after commit. */
  startBatch<I, O, E>(
    workflow: WorkflowDefinition<I, O, E>,
    items: readonly BatchItem<NoInfer<I>, Duration>[],
  ): Promise<Ok<DeferredCall<BatchSent<Started<WorkflowRunRef<I, O, E>>>, BatchApplyRefusal>> | TxBatchRefusal>;
}

// =====================================================================================================================
// Lists, sub-surfaces and operations
// =====================================================================================================================

/** Which runs a list holds. Every filter that accepts `before` returns only runs recorded before that timestamp. */
export interface RunFilter {
  readonly [brand]: "RunFilter";
}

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

export interface ScheduleCreated {
  readonly firstFireAt: Date;
}

type ScheduleRefusal = ScheduleWasRemoved | InvalidCall | DeployError | TransientError;

/** Schedules at run time. A schedule is declared in code (`Definitions.schedules`, owner `"CODE"`) or created at run
 * time with `schedules.create` (owner `"DATA"`). Pause and resume work for both owners; change and remove only for
 * runtime-created (`"DATA"`) schedules. */
export interface Schedules {
  /** Stores a schedule created at run time (`owner: "DATA"`). Its input is stored now; a fire runs no user code. */
  create<T extends AnyTaskDefinition | AnyWorkflowDefinition>(
    declaration: ScheduleDeclaration<T> & CommandOptions,
  ): Promise<Ok<ScheduleCreated> | ScheduleNameTaken | OutcomeUnknown<ScheduleCreated, ScheduleNameTaken> | InvalidCall | DeployError | TransientError>;
  change<T extends AnyTaskDefinition | AnyWorkflowDefinition>(
    declaration: ScheduleDeclaration<T> & CommandOptions,
  ): Promise<
    | Ok<CommandApplied>
    | ScheduleOwnedByCode
    | OutcomeUnknown<CommandApplied, ScheduleOwnedByCode | ScheduleWasRemoved>
    | ScheduleRefusal
  >;
  remove(
    name: string,
    options: CommandOptions,
  ): Promise<
    | Ok<CommandApplied>
    | ScheduleOwnedByCode
    | OutcomeUnknown<CommandApplied, ScheduleOwnedByCode | ScheduleWasRemoved>
    | ScheduleRefusal
  >;
  pause(
    name: string,
    options: CommandOptions,
  ): Promise<Ok<CommandApplied> | OutcomeUnknown<CommandApplied, ScheduleWasRemoved> | ScheduleRefusal>;
  resume(
    name: string,
    options: CommandOptions,
  ): Promise<Ok<CommandApplied> | OutcomeUnknown<CommandApplied, ScheduleWasRemoved> | ScheduleRefusal>;
  /** Fires one fire time by hand; the manual fire and the scheduled fire of that time are one run (`alreadyFired` is
   * true if a matching run already fired that slot). */
  fire(
    name: string,
    options: CommandOptions & { readonly fireTime: Date },
  ): Promise<
    | Ok<FiredRun>
    | FireTimeTakenByAnotherRun
    | IdRangeClosed
    | RunLimitFull
    | OutcomeUnknown<FiredRun, FireTimeTakenByAnotherRun | IdRangeClosed | RunLimitFull | ScheduleWasRemoved>
    | ScheduleRefusal
  >;
  state(name: string): Promise<Ok<ScheduleState> | ScheduleRefusal>;
  /** Lists recorded fire history for `name`, optionally bounded to fire times in `[from, to]`. */
  fires(
    name: string,
    options: PageOptions & { readonly from?: Date | undefined; readonly to?: Date | undefined },
  ): Promise<Ok<Page<Fire>> | ScheduleRefusal>;
}

export interface Queues {
  state(name: string): Promise<Ok<QueueState> | InvalidCall | DeployError | TransientError>;
  /** Stops new claims from the queue; running attempts go on. */
  pause(name: string, options: CommandOptions): Promise<Ok<CommandApplied> | OutcomeUnknown<CommandApplied, never> | InvalidCall | DeployError | TransientError>;
  resume(name: string, options: CommandOptions): Promise<Ok<CommandApplied> | OutcomeUnknown<CommandApplied, never> | InvalidCall | DeployError | TransientError>;
}

export interface Limits {
  /** Changes the live bound of a run limit; the code's `initialMaxOpen` is the first value only. */
  setMaxOpen(
    name: string,
    options: CommandOptions & { readonly maxOpen: number },
  ): Promise<Ok<MaxOpenChanged> | OutcomeUnknown<MaxOpenChanged, never> | InvalidCall | DeployError | TransientError>;
  state(name: string): Promise<Ok<RunLimitState> | InvalidCall | DeployError | TransientError>;
  /** Lists runs holding and/or waiting for a place under a run limit. `role`: filter (`"HOLDS_PLACE"`
   * or `"WAITS_FOR_PLACE"`; absent: both). `key`: a string or number is the value of the top-level input field that
   * the limit declares as its key field (`perKey(..., { field })`); a creating `TaskRunId | WorkflowRunId`, or
   * `{ kind: "CREATED_BY_NO_RUN" }` for the runs created outside any run, selects the runs of a `perCreatingRun` limit
   * (absent: every key). Refuses `InvalidCall` (field `key`) with `RUN_LIMIT_HAS_NO_KEY_FIELD` for a string or number
   * on a limit that is not keyed by an input field, and with `RUN_LIMIT_NOT_KEYED_BY_CREATING_RUN` for a creating run
   * id or `CreatedByNoRun` on a limit that is not keyed by the creating run. */
  listRuns(
    name: string,
    options: PageOptions & {
      readonly role?: "HOLDS_PLACE" | "WAITS_FOR_PLACE" | undefined;
      readonly key?: string | number | TaskRunId | WorkflowRunId | CreatedByNoRun | undefined;
    },
  ): Promise<Ok<RunPage> | InvalidCall | DeployError | TransientError>;
}

type FeedRefusal = OutcomeUnknownCallAgain | InvalidCall | DeployError | TransientError;

/** The event feed: every event in transaction order. A registered reader pins unread events up to its `maxLag`. */
export interface Feed {
  /** Registers a durable feed reader starting at `start`. `maxLag` (>= 1 minute, no maximum): retention keeps
   * unread events up to `maxLag`, after which retention may drop them and `read` returns `FEED_GAP`. A `FeedPosition`
   * start is exclusive, as `read`'s `after`: the reader's first event is the one after that position. A `FeedPosition`
   * start that is out of range refuses `InvalidCall` (`FEED_START_POSITION_OUT_OF_RANGE`). */
  register(
    name: string,
    options: { readonly start: FeedStart | FeedPosition; readonly maxLag: Duration },
  ): Promise<Ok<FeedReaderRegistered> | FeedRefusal>;
  unregister(name: string): Promise<Ok<FeedReaderRemoved> | FeedRefusal>;
  /** Reads at most 1,000 events after `after`, in feed order, waiting up to `maxWait` (> 0, no maximum). Passing
   * `after` acknowledges and advances the reader's durable position up to `after` (positions above what the reader has
   * been given refuse `FEED_POSITION_AHEAD_OF_READER`). Every event has its own position: a reader that saves the
   * position of an event and crashes passes it as `after` and resumes at the next event, with no event lost or
   * repeated. */
  read(
    name: string,
    options: { readonly after: FeedPosition; readonly maxWait: Duration },
  ): Promise<Ok<FeedWindow> | FeedEmpty | FeedGap | FeedReaderNotRegistered | FeedPositionAheadOfReader | FeedRefusal>;
  /** Every fact below this position is final. */
  currentPosition(): Promise<Ok<FeedPosition> | DeployError | TransientError>;
}

/** The monitoring web UI, to mount in the caller's server: it takes one HTTP request and answers one response. */
export interface WebUi {
  handle(request: {
    readonly method: string;
    readonly path: string;
    readonly headers: ReadonlyMap<string, string>;
    readonly body: Uint8Array;
  }): Promise<{ readonly status: number; readonly headers: ReadonlyMap<string, string>; readonly body: Uint8Array }>;
}

/** Live runs of one version that the new code would quarantine at the same first difference. `runs` holds a bounded
 * sample of up to 100 run ids; `total` is the full count of affected runs in the group. */
export interface ReplayQuarantineGroup {
  readonly workflowName: string;
  readonly workflowVersion: number;
  readonly firstDifference: string;
  readonly runs: readonly WorkflowRunId[];
  readonly total: number;
}

export type ReplayCouldNotTestReason =
  /** This build has no code for the run's workflow version. */
  | "NO_BODY_IN_THIS_BUILD"
  /** Reading the run's recorded steps failed. */
  | "READ_FAILED"
  /** The run ended while the replay ran. */
  | "RUN_ENDED_DURING_TEST"
  /** A call of the body was refused during the replay. */
  | "BODY_CALL_REFUSED"
  /** A recorded step of the run could not be decoded. */
  | "RECORD_UNREADABLE";

/** (`ReplayCouldNotTestGroup.step`) The replay stopped before it reached any step. */
export interface NoStepReached {
  readonly kind: "NO_STEP_REACHED";
}

/** Live runs of one workflow version that stopped at the same 1-based `step` (or `NoStepReached`) for the same
 * `reason`. `runs` holds a bounded sample of up to 100 run ids; `total` is the full count. */
export interface ReplayCouldNotTestGroup {
  readonly workflowName: string;
  readonly workflowVersion: number;
  readonly step: number | NoStepReached;
  readonly reason: ReplayCouldNotTestReason;
  readonly runs: readonly WorkflowRunId[];
  readonly total: number;
}

/** `notTested`: live runs over `maxRuns`. `couldNotTest`: runs within `maxRuns` that could not be replayed (in neither
 * `tested` nor `notTested`). `clean`: `notTested` is 0, and `groups` and `couldNotTest` are empty. */
export interface ReplayReport {
  readonly tested: number;
  readonly notTested: number;
  readonly groups: readonly ReplayQuarantineGroup[];
  readonly couldNotTest: readonly ReplayCouldNotTestGroup[];
  readonly clean: boolean;
}

/** Operator, deploy and monitoring calls. */
export interface Ops {
  listRuns(filter: RunFilter, options: PageOptions): Promise<Ok<RunPage> | InvalidCall | DeployError | TransientError>;
  /** Reads live worker snapshots (lists capped at 64 items per worker) and cluster health checks. */
  health(): Promise<Ok<HealthReport> | DeployError | TransientError>;
  /** Asks a worker on any host to drain: it takes no new work and lets running work finish. */
  drainWorker(
    worker: WorkerId,
    options: CommandOptions,
  ): Promise<
    | Ok<CommandApplied>
    | WorkerNotFound
    | WorkerAlreadyDeclaredDead
    | OutcomeUnknown<CommandApplied, WorkerNotFound | WorkerAlreadyDeclaredDead>
    | InvalidCall
    | DeployError
    | TransientError
  >;
  /** Reads registered version metadata of a workflow (or one specific `version` when provided; up to all registered
   * versions of that workflow name). */
  registeredWorkflow(
    name: string,
    options?: { readonly version?: number | undefined },
  ): Promise<Ok<RegisteredWorkflow> | InvalidCall | DeployError | TransientError>;
  /** Current authoritative PostgreSQL database timestamp. */
  databaseTime(): Promise<Ok<Date> | DeployError | TransientError>;
  /** Runs live deployment checks of this build against the database (returns fatal `PROBLEM` and advisory `FINDING`
   * entries in `LIVE_CHECK_PROBLEMS`). */
  checkLive(): Promise<Ok<CheckPassed> | LiveCheckProblems | DeployError | TransientError>;
  /** Replays the live runs of each durable function against this code, with no side effect. `maxRuns`: 1 to 1,000,000. */
  replayTest(options: { readonly maxRuns: number }): Promise<Ok<ReplayReport> | InvalidCall | DeployError | TransientError>;
  /** Registers a best-effort local telemetry callback invoked in this worker process for each event this worker writes
   * (requires a `Worker` configuration; not durable — use `feed` for durable consumption). It takes no name: the client
   * names its handlers. At most 32 handlers; a call without a `Worker`, after `serve()` starts, or past the 32nd handler
   * is setup misuse and throws `HorsiesDefect`. */
  onNotice(handler: (event: FeedEvent) => void): void;
  /** `allowCommands` false: view only. */
  webUi(options: { readonly allowCommands: boolean }): WebUi;
}

export type WorkerStopCause = "STOP_SIGNAL" | "DRAIN_REQUEST";

export interface WorkerStopped {
  readonly cause: WorkerStopCause;
  readonly stoppedAt: Date;
}

// =====================================================================================================================
// The app
// =====================================================================================================================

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

/** The app (async only). Every call names its target first. A call of the app inside a worker child process throws
 * `HorsiesDefect`; code in a worker uses its own caller (`attempt.app`, the workflow context). */
export interface Horsies extends RunCommands<"APP"> {
  readonly schedules: Schedules;
  readonly queues: Queues;
  readonly limits: Limits;
  readonly feed: Feed;
  readonly ops: Ops;
  /** Sends a task run. One send is one row. With no key the result never lists `KEY_CONFLICT`. */
  send<I, O, E>(task: TaskDefinition<I, O, E>, input: NoInfer<I>, options?: SendOptions): Promise<SendResult<TaskRunRef<I, O, E>>>;
  send<I, O, E>(
    task: TaskDefinition<I, O, E>,
    input: NoInfer<I>,
    options: SendOptions & { readonly key: Once },
  ): Promise<KeyedSendResult<TaskRunRef<I, O, E>>>;
  /** Starts a workflow run. A graph run is built by its first wake-up. With no key the result never lists
   * `KEY_CONFLICT`. */
  start<I, O, E>(workflow: WorkflowDefinition<I, O, E>, input: NoInfer<I>, options?: StartOptions): Promise<StartResult<WorkflowRunRef<I, O, E>>>;
  start<I, O, E>(
    workflow: WorkflowDefinition<I, O, E>,
    input: NoInfer<I>,
    options: StartOptions & { readonly key: Once },
  ): Promise<KeyedStartResult<WorkflowRunRef<I, O, E>>>;
  /** Sends every item in one transaction, or none (1 to 1,000 items). */
  sendBatch<I, O, E>(
    task: TaskDefinition<I, O, E>,
    items: readonly BatchItem<NoInfer<I>, Deadline>[],
  ): Promise<BatchResult<Sent<TaskRunRef<I, O, E>>>>;
  /** Starts every workflow item in one transaction, or none (1 to 1,000 items). */
  startBatch<I, O, E>(
    workflow: WorkflowDefinition<I, O, E>,
    items: readonly BatchItem<NoInfer<I>, Duration>[],
  ): Promise<BatchResult<Started<WorkflowRunRef<I, O, E>>>>;
  /** Sends a signal to a workflow run. `matchKey`: only a wait with this key takes it. `dedupKey`: a second signal with
   * this key and payload is `"DUPLICATE"` (absent: no dedup). A signal with a reply type answers
   * `SignalAwaitingReply`, which `waitReply` takes; a signal with none answers `SignalSent`. */
  signal<N extends string, P, R>(
    run: AnyWorkflowRunRef,
    signal: SignalDefinition<N, P, R>,
    payload: NoInfer<P>,
    options?: { readonly matchKey?: string | undefined; readonly dedupKey?: string | undefined },
  ): Promise<SignalResult<SentAnswer<R>>>;
  /** In one transaction: signals the open run of the key, or starts a run with the key and the signal. */
  signalOrStart<I, O, E, N extends string, P, R>(
    workflow: WorkflowDefinition<I, O, E>,
    input: NoInfer<I>,
    signal: SignalDefinition<N, P, R>,
    payload: NoInfer<P>,
    options: StartOptions & {
      readonly key: Once;
      readonly matchKey?: string | undefined;
      readonly dedupKey?: string | undefined;
    },
  ): Promise<
    | Ok<SignaledOrStarted<WorkflowRunRef<I, O, E>, SentAnswer<R>>>
    | SignalOrStartRefusal
    | OutcomeUnknown<SignaledOrStarted<WorkflowRunRef<I, O, E>, SentAnswer<R>>, SignalOrStartRepeatRefusal>
  >;
  /** Creates a new run from the input of a run that failed, was cancelled, or passed its deadline, linked via
   * `Origin` (`RERUN_OF`). A rerun of a task keeps the run limit of the task: an input-field limit keeps the source
   * run's key; a per-creating-run limit counts the rerun's issuer, so a rerun issued by an app or an operator is
   * created by no run (`CreatedByNoRun`). */
  rerun<I, O, E>(
    source: TaskRunRef<I, O, E>,
    options: { readonly reason: string; readonly key?: Once | undefined },
  ): Promise<Ok<Sent<TaskRunRef<I, O, E>>> | RerunRefusal | OutcomeUnknown<Sent<TaskRunRef<I, O, E>>, TaskRerunRepeatRefusal>>;
  rerun<I, O, E>(
    source: WorkflowRunRef<I, O, E>,
    options: { readonly reason: string; readonly key?: Once | undefined },
  ): Promise<
    | Ok<Started<WorkflowRunRef<I, O, E>>>
    | RerunRefusal
    | RerunSourceIsChild
    | OutcomeUnknown<Started<WorkflowRunRef<I, O, E>>, WorkflowRerunRepeatRefusal>
  >;
  /** Repairs a lost reply: finds the record of the first call, or applies the exact request now. */
  repeat<S, R>(lost: OutcomeUnknown<S, R>): Promise<RepeatResult<S, R>>;
  /** The run that an idempotency key names, or `NO_KEY_ROW` (an answer). */
  runForKey<I, O, E>(definition: TaskDefinition<I, O, E>, key: string): Promise<Ok<KeyedRun<TaskRunRef<I, O, E>>> | NoKeyRow | InvalidCall | DeployError | TransientError>;
  runForKey<I, O, E>(
    definition: WorkflowDefinition<I, O, E>,
    key: string,
  ): Promise<Ok<KeyedRun<WorkflowRunRef<I, O, E>>> | NoKeyRow | InvalidCall | DeployError | TransientError>;
  /** Wraps the caller's open horsies-database transaction connection. No I/O. */
  transaction<Conn extends CallerConnection = CallerConnection>(connection: Conn): CallerTransaction<Conn>;
  /** Wraps the caller's open transaction connection on a configured separate `AppDatabase` (every call returns
   * `DeferredCall`). No I/O. */
  transaction<Conn extends CallerConnection = CallerConnection>(
    connection: Conn,
    options: { readonly database: string },
  ): OutboxTransaction<Conn>;
  /** Reads the answer of a deferred call after the caller's commit: `Ok<S>` on apply success, `R` on an apply-time
   * domain refusal, `APPLY_REFUSED` on a deployment/validation refusal, or a pending/rolled-back status answer. */
  callAnswer<S, R extends Refusal>(
    call: DeferredCall<S, R>,
  ): Promise<
    | Ok<S>
    | R
    | CallNotCommittedYet
    | CallNotYetApplied
    | CallNotCommitted
    | ApplyRefused
    | OutcomeUnknowable
    | InvalidCall
    | DeployError
    | TransientError
  >;
  /** Waits until the run ends, up to `maxWait` (> 0, no maximum; shared listener + bounded internal slices). A pause is not an end: the wait goes on. */
  wait<I, O, E>(run: TaskRunRef<I, O, E>, options: { readonly maxWait: Duration }): Promise<TaskWaitResult<O, E>>;
  wait<I, O, E>(run: WorkflowRunRef<I, O, E>, options: { readonly maxWait: Duration }): Promise<WorkflowWaitResult<O, E>>;
  /** Waits for the next change of a workflow run's state after `after` (absent: returns the current state immediately;
   * a token can answer `TOKEN_OF_ANOTHER_RUN`). A task run has no state wait: wait for its end (`wait`), a published
   * value or its output. */
  waitChange(
    run: AnyWorkflowRunRef,
    options: { readonly after?: undefined; readonly maxWait: Duration },
  ): Promise<Ok<Seen<WorkflowRunState>> | WaitTimedOut<WorkflowRunStateCode> | ReadRefusal>;
  waitChange(
    run: AnyWorkflowRunRef,
    options: { readonly after: ChangeToken; readonly maxWait: Duration },
  ): Promise<Ok<Seen<WorkflowRunState>> | WaitTimedOut<WorkflowRunStateCode> | TokenOfAnotherRun | ReadRefusal>;
  /** Waits for the next published value after `after` (absent: returns the latest value if published, or waits for the
   * first publish up to `maxWait`). A run that has ended with no publish newer than `after` answers `WAIT_TIMED_OUT`
   * with its ended state code at once. */
  waitPublished<V, Ref extends AnyTaskRunRef | AnyWorkflowRunRef>(
    run: Ref,
    published: PublishedValue<V>,
    options: { readonly after?: undefined; readonly maxWait: Duration },
  ): Promise<
    | Ok<Seen<V>>
    | WaitTimedOut<
        [Ref] extends [AnyTaskRunRef]
          ? TaskRunStateCode
          : [Ref] extends [AnyWorkflowRunRef]
            ? WorkflowRunStateCode
            : TaskRunStateCode | WorkflowRunStateCode
      >
    | ValueErased
    | ReadRefusal
  >;
  waitPublished<V, Ref extends AnyTaskRunRef | AnyWorkflowRunRef>(
    run: Ref,
    published: PublishedValue<V>,
    options: { readonly after: ChangeToken; readonly maxWait: Duration },
  ): Promise<
    | Ok<Seen<V>>
    | WaitTimedOut<
        [Ref] extends [AnyTaskRunRef]
          ? TaskRunStateCode
          : [Ref] extends [AnyWorkflowRunRef]
            ? WorkflowRunStateCode
            : TaskRunStateCode | WorkflowRunStateCode
      >
    | TokenOfAnotherRun
    | ValueErased
    | ReadRefusal
  >;
  /** Waits up to `maxWait` (> 0, no maximum) for the reply to a signal sent with a reply type. */
  waitReply<R>(
    sent: SignalAwaitingReply<R>,
    options: { readonly maxWait: Duration },
  ): Promise<
    | Ok<R>
    | ReplyNotComing
    | WaitTimedOut<WorkflowRunStateCode>
    | RunDroppedByRetention
    | ValueErased
    | InvalidCall
    | DeployError
    | TransientError
  >;
  /** Live output after the position `after` (default: chunk 1 of the newest attempt), in order, up to 1,000 chunks /
   * 4 MiB per read, with a bounded wait up to `maxWait`. Each attempt has its own 1-based chunk sequence; a position of
   * an earlier attempt than the newest starts the newest attempt at chunk 1. `waitOutput` follows the newest attempt
   * until the task run ends (`OUTPUT_DONE`). */
  waitOutput(
    run: AnyTaskRunRef,
    options: { readonly after?: OutputPosition | undefined; readonly maxWait: Duration },
  ): Promise<Ok<OutputRead> | OutputDone | WaitTimedOut<TaskRunStateCode> | ValueErased | ReadRefusal>;
  state(run: AnyTaskRunRef): Promise<Ok<TaskRunState> | ReadRefusal>;
  state(run: AnyWorkflowRunRef): Promise<Ok<WorkflowRunState> | ReadRefusal>;
  input<I>(run: TaskRunRef<I, unknown, unknown> | WorkflowRunRef<I, unknown, unknown>): Promise<Ok<I> | ValueErased | ReadRefusal>;
  /** Reads the latest value that the run published under this name. */
  published<V>(
    run: AnyTaskRunRef | AnyWorkflowRunRef,
    published: PublishedValue<V>,
  ): Promise<Ok<V> | NotPublishedYet | ValueErased | ReadRefusal>;
  /** Lists all recorded attempts of a task run (1 to 32,767 attempts), in attempt order. */
  attempts(run: AnyTaskRunRef): Promise<Ok<readonly AttemptFacts[]> | ReadRefusal>;
  steps(run: AnyWorkflowRunRef, options: PageOptions): Promise<Ok<Page<StepFacts>> | GraphNotBuiltYet | ReadRefusal>;
  /** Reads one task or database step by its node id (graph) or 1-based step number (durable function), typed by its
   * definition (omits `END_JOIN_NOT_MET` and `CHILD_STEP_RELEASED`). */
  step<I, O, E>(
    run: AnyWorkflowRunRef,
    step: string | number,
    definition: TaskDefinition<I, O, E> | DatabaseStepTaskDefinition<I, O, E>,
  ): Promise<Ok<StepState<O, E>> | StepReadRefusal>;
  /** Reads one child workflow step by its node id (graph) or 1-based step number (durable function), typed by its
   * workflow definition (includes `END_JOIN_NOT_MET` and `CHILD_STEP_RELEASED`). */
  step<I, O, E>(
    run: AnyWorkflowRunRef,
    step: string | number,
    definition: WorkflowDefinition<I, O, E>,
  ): Promise<Ok<StepState<O, E, EndJoinNotMet | ChildStepReleased>> | StepReadRefusal>;
  /** The runs started by the end hooks of the workflow run, or of one step (`step`: the node id of a graph or the 1-based
   * step number of a durable function; it adds the step refusals). */
  endHooks(
    run: AnyWorkflowRunRef,
    options?: { readonly step?: undefined },
  ): Promise<Ok<EndHooksStarted> | SubjectNotEnded | ReadRefusal>;
  endHooks(
    run: AnyWorkflowRunRef,
    options: { readonly step: string | number },
  ): Promise<
    | Ok<EndHooksStarted>
    | SubjectNotEnded
    | StepNotRecordedYet
    | StepNotInGraph
    | GraphNotBuiltYet
    | ReadRefusal
  >;
  /** The run's events with their times, in order (the feed gives positions; a history row has none). */
  history(
    run: AnyWorkflowRunRef,
    options: PageOptions,
  ): Promise<Ok<Page<{ readonly at: Date; readonly event: WorkflowRunEvent }>> | ReadRefusal>;
  /** Registers the definitions and runs the worker (and the scheduler, when configured) until a stop signal or a drain
   * request. A process without `worker` refuses `WORKER_CONFIG_MISSING`. A start that the deployment cannot give is a
   * `DeployError` whose code names the cause (the codes of the registry, the served queues, the placement of the worker
   * and its children, and the session URL); a database fault that can clear is a `TransientError`. A worker that runs
   * when a migration commits whose oldest served schema version is above the schema version of this build stops at once,
   * with no drain: it closes its claim gate, kills its held child processes and answers a `DeployError` with
   * `DATABASE_SCHEMA_NEWER_THAN_CLIENT`. */
  serve(): Promise<Ok<WorkerStopped> | InvalidCall | DeployError | TransientError>;
  /** Closes the app's connections. */
  close(): Promise<void>;
}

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

/** Deterministic fault-injection points for `TestRuntime.crashAt`. */
export type CrashPoint =
  /** Immediately after a run-creating call commits (`send`, `sendBatch`, `start`, `startBatch`, `signalOrStart`, or `rerun`). */
  | "AFTER_SEND_COMMIT"
  | "AFTER_CLAIM_COMMIT"
  | "AFTER_BEGIN_COMMIT"
  | "CHILD_PROCESS_DIES_IN_BODY"
  | "BEFORE_END_COMMIT"
  | "AFTER_END_COMMIT"
  | "AFTER_WAKE_UP_CLAIM_COMMIT"
  | "AFTER_WAKE_UP_BEGIN_COMMIT"
  | "BEFORE_WAKE_UP_SLICE_COMMIT"
  | "AFTER_WAKE_UP_SLICE_COMMIT"
  /** Right after committing a graph's newly ready frontier of nodes and before dispatching them. */
  | "AFTER_FRONTIER_COMMIT"
  | "BEFORE_DATABASE_STEP_COMMIT"
  | "AFTER_QUARANTINE_COMMIT"
  /** Right after committing a run's terminal end and before emitting local wake-up/telemetry notices. */
  | "AFTER_RUN_END_BEFORE_NOTICE";

/** The database clock of a test runtime. */
export interface TestClock {
  /** Moves the clock forward by `by` (above 0); answers the new time. Timers that are now due fire at the next step. */
  advance(by: Duration): Promise<Ok<Date> | InvalidCall | DeployError | TransientError>;
  now(): Promise<Ok<Date> | DeployError | TransientError>;
}

export interface TestRuntime {
  readonly app: Horsies;
  readonly clock: TestClock;
  /** The next engine pass that reaches `point` dies there; the runtime then recovers as a new worker would. */
  crashAt(point: CrashPoint): void;
  /** The next call of this name commits and then answers `OUTCOME_UNKNOWN` (or `OUTCOME_UNKNOWN_CALL_AGAIN` for
   * value-setting calls such as `PUBLISH`, `WRITE_OUTPUT`, and feed reader calls). `SERVE`, `PARSE` and `TEST_RUNTIME`
   * have no reply to lose: naming one is test-setup misuse and throws `HorsiesDefect`. */
  loseNextReply(call: CallName): void;
  /** Runs one due item (an attempt, a wake-up, a timer or a fire). `ok(false)`: nothing was due. */
  step(): Promise<Ok<boolean> | DeployError | TransientError>;
  /** The in-process worker dies with its claims; the next step recovers as a new worker would. */
  loseWorker(): Promise<Ok<null> | DeployError | TransientError>;
  /** Runs `standIn` in place of the task's or database step task's body in this runtime (an outside call faked by the
   * test). */
  withBody<I, O, E>(task: TaskDefinition<I, O, E>, standIn: (attempt: Attempt, input: I) => Promise<TaskResult<O, E>>): void;
  withBody<I, O, E>(
    task: DatabaseStepTaskDefinition<I, O, E>,
    standIn: (tx: CallerTransaction, input: I) => Promise<TaskResult<O, E>>,
  ): void;
  /** Runs due work until none is due; answers the step count. `maxSteps`: 1 to 1,000,000. */
  runUntilIdle(options: { readonly maxSteps: number }): Promise<Ok<number> | StepLimitReached | DeployError | TransientError>;
  /** Drops the test schema. */
  close(): Promise<void>;
}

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
