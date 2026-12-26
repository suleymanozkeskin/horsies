// horsies public API v10, TypeScript client (async only). A projection of the language-neutral model in
// `spec/model/`; `spec/tools/check_parity.py` compares the two.
//
// The shape:
// - No call throws. A call gives its outcome as a value. Only a defect of the code throws `HorsiesDefect`.
// - Each verb has its own outcome kinds. An outcome is an object with a `kind`. A write has three facts: it happened,
//   it did not happen (`NOT_…`), it may have happened (`MAYBE_…`). `MAYBE_…` is never a kind of `NOT_…`.
// - A call that can only work or fail gives `Ok` (`{ kind: "OK", value }`) or `Err`
//   (`{ kind: "ERR", error }`). So one `switch (x.kind)` reads every member of a body result.
// - Each call returns one exact union. Each `NOT_…`, `MAYBE_…` and `NOT_READ` outcome holds one exact set of reasons.
//   No type is a base over an answer and a failure: `Reason` holds reasons, never outcomes.
// - Every reason has `kind`, `code`, `retry` (what must change before a second try can work), `subject` and `detail`.
// - A lost reply: horsies repeats a lost write inside `giveUpAfter`, always with the same run id. After that the
//   outcome is `MAYBE_…` with the reason `LostReply`. Its `retry` says the repair. `"SAME_CALL_AGAIN"`: the call
//   had a key (a key, a dedup key, a feed reader name), and the same call again is safe. `"ONLY_AS_REPEAT"`: a send, a
//   start, a signal or a rerun without a key, and only `app.repeat` is safe. `"SAME_CALL_READS_THE_STATE"`: a command,
//   a schedule create or a schedule fire, and the same call again is safe, because it acts on the state that it finds.
// - A failed outcome that a task or durable body never looked at ends the run as failed
//   (`UNHANDLED_FAILED_OUTCOME`; a Maybe outcome that it never looked at: `UNHANDLED_MAYBE_OUTCOME`). A task body can
//   return a failure that its next attempt can safely repeat (a `NOT_…` outcome, or the `MAYBE_…` of a keyed call),
//   never the `MAYBE_…` of an unkeyed call. `ignore(outcome)` is the one discard. `publish` and `output.write` give no outcome:
//   horsies records a failure there, and the run goes on.
// - Every outcome type carries the mark that the client's ESLint rule `horsies/no-dropped-result` reads, so a dropped
//   outcome is a lint error also in code that horsies does not run (an HTTP handler).
//
// TypeScript forms:
// - TypeScript types vanish at run time, so a definition carries run-time schemas built with `h`. `h.infer<typeof X>`
//   is the type of the schema (or the error definition) `X`, so each type is written once.
// - Closed choices are string-literal unions. A time that a call gives is an `Instant`; a time argument
//   is a `Date` or an `Instant`. A length of time is a `Duration`. A time zone is an IANA name, checked at the boundary.
// - A signal payload is a plain object, so a signal call names the signal and the payload apart.
// - Write the return type of a body (`async (ctx, input): Promise<WorkflowResult<O, E>> => ...`): then a declared
//   error that a step gets later fails the check on the line of the short form, not on the `implement` line.
//
// Forms the model does not fix are recorded in the report.

declare const brand: unique symbol;
declare const phantom: unique symbol;
/** The key of the outcome mark. `horsies/no-dropped-result` finds an outcome by a property whose key is a
 * `unique symbol` and whose type is the text `"horsies.Result"`. */
declare const outcomeMark: unique symbol;
/** The key of the outcome type that `app.repeat` gives for a lost write. */
declare const repeatOutcome: unique symbol;

/** The mark of every outcome type. It is optional, so it never changes what a value can be assigned to. */
interface Marked {
  readonly [outcomeMark]?: "horsies.Result";
}
/** One outcome of a call: its `kind` and the mark. */
interface Outcome<K extends string> extends Marked {
  readonly kind: K;
}

// =====================================================================================================================
// Units
// =====================================================================================================================

/** A length of time in whole microseconds. A call refuses a value out of its bound (`INVALID_CALL`). The value holds
 * microseconds (every length of time is microseconds on the wire and in storage), so `Duration.microseconds` is one
 * more constructor. */
export interface Duration {
  readonly [brand]: "Duration";
  readonly microseconds: number;
}
export declare const Duration: {
  microseconds(count: number): Duration;
  milliseconds(count: number): Duration;
  seconds(count: number): Duration;
  minutes(count: number): Duration;
  hours(count: number): Duration;
  days(count: number): Duration;
};

// =====================================================================================================================
// Two-ended results: a call that can only work or fail, and the return value of a body
// =====================================================================================================================

/** The call worked. */
export interface Ok<T> extends Outcome<"OK"> {
  readonly value: T;
}
/** The call failed, or a body ends with a declared error. */
export interface Err<E> extends Outcome<"ERR"> {
  readonly error: E;
}
export declare function ok<T>(value: T): Ok<T>;
export declare function err<E>(error: E): Err<E>;

/** A defect of the code or a catastrophic failure. It is thrown at once, never returned. */
export declare class HorsiesDefect extends Error {
  /** The API surface, definition or invariant that found the defect. */
  readonly subject: string;
  /** A short machine-readable cause, for example `"SIGNAL_ALREADY_REPLIED"`. */
  readonly cause: string;
}

/** The one deliberate discard of an outcome. A failed outcome that a body never looked at ends the run as failed;
 * `ignore` marks that the code looked at it and drops it. A `Promise` has no `kind`, so an outcome must be awaited
 * first. (`void expr` hides an outcome from the lint rule, never from the run-time rule.) */
export declare function ignore(outcome: { readonly kind: string }): void;

// =====================================================================================================================
// Codes (the closed catalogs of the model, `model/catalog.toml`)
// =====================================================================================================================

/** What must change before a second try can work. Closed.
 * - `AFTER_CALL_CHANGE`: the same call is refused again. Change the call or its input.
 * - `NEVER`: the target is gone for good, or the run ended. A second try never helps.
 * - `AFTER_DEPLOYMENT_CHANGE`: the same call can work after a deployment change.
 * - `LATER`: nothing was written. The same call later can work with no other change.
 * - `AFTER_TARGET_STATE_CHANGE`: nothing was written. The state of the target refuses the call now.
 * - `ONLY_AS_REPEAT`: the write may have happened and the call had no key. Only `app.repeat` is safe: it keeps the ids
 *   of the first call.
 * - `SAME_CALL_AGAIN`: the write may have happened and the call had a key (a key, a dedup key, a feed reader name).
 *   The same call again is safe.
 * - `SAME_CALL_READS_THE_STATE`: the write may have happened (a command, a schedule create, a schedule fire). The same
 *   call again is safe: it finds the state that the first call set, or sets it now, and its answer says which state it
 *   found. `app.repeat` does not take it.
 * - `RECONCILE_BY_IDS`: no call can tell whether the first call committed. Reconcile by the run ids.
 * - `AFTER_CALLER_TRANSACTION_RESTART`: the caller transaction can only roll back. Run it again. */
export type RetryCondition =
  | "AFTER_CALL_CHANGE"
  | "NEVER"
  | "AFTER_DEPLOYMENT_CHANGE"
  | "LATER"
  | "AFTER_TARGET_STATE_CHANGE"
  | "ONLY_AS_REPEAT"
  | "SAME_CALL_AGAIN"
  | "SAME_CALL_READS_THE_STATE"
  | "RECONCILE_BY_IDS"
  | "AFTER_CALLER_TRANSACTION_RESTART";

/** The retry values of a lost reply: `"SAME_CALL_AGAIN"` for a call with a key, `"ONLY_AS_REPEAT"` for a send, a start, a
 * signal or a rerun without one, `"SAME_CALL_READS_THE_STATE"` for a command, a schedule create and a schedule fire. */
export type LostReplyRetry = "SAME_CALL_AGAIN" | "ONLY_AS_REPEAT" | "SAME_CALL_READS_THE_STATE";

/** The causes of `TransientError`. */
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
  | "APP_DATABASE_UNREACHABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION"
  | "DATABASE_CONNECTION_REJECTED"
  | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED"
  | "DATABASE_PROTOCOL_VIOLATION"
  | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN"
  | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION"
  | "DATABASE_SERVER_ADMIN_SHUTDOWN"
  | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE"
  | "DATABASE_OBJECT_IN_USE"
  | "DATABASE_STORAGE_FAILED";

/** The causes of `CallerTransactionFailed` that are neither a transient nor a deployment code.
 * `TRANSACTION_ALREADY_ABORTED`: the caller's transaction was aborted before this call (SQLSTATE 25P02). */
export type CallerTransactionCode = "TRANSACTION_ALREADY_ABORTED";
/** The causes of `DeployError`. Each call gives only the codes of its own set (the `…Code` aliases at the end of this
 * file). */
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
  /** The cluster has the most distinct end hook targets it takes. */
  | "END_HOOK_TARGET_MAXIMUM_REACHED"
  /** `PGPASSWORD`, a TLS file, `~/.pgpass` or the user name cannot be read. `create` reads none of them, so this shows at
   * the first call that needs the database. `detail` names the source. */
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "RUN_LIMIT_DEFINITION_CONFLICT"
  | "TASK_RUN_LIMIT_CONFLICT"
  | "RUN_LIMIT_WAIT_CYCLE_WITH_ANOTHER_BUILD"
  | "WORKFLOW_FORM_CONFLICT"
  | "VERSION_DEFINITION_CONFLICT"
  | "SCHEDULE_NAME_OWNED_BY_DATA"
  | "SCHEDULE_NAME_OWNED_BY_OTHER_SET"
  | "WORKER_HOST_NAME_INVALID"
  | "REGISTRY_ID_RANGE_EXHAUSTED"
  | "WORKER_PLACEMENT_NOT_ON_LINUX"
  | "WORKER_ALLOWED_CPUS_UNREADABLE"
  | "WORKER_TOO_FEW_CORES_FOR_OWN_CORE"
  | "WORKER_CPU_TOPOLOGY_UNREADABLE"
  | "WORKER_THREADS_UNLISTED"
  | "WORKER_THREADS_ABOVE_MAXIMUM"
  | "WORKER_THREAD_CPUS_REFUSED"
  | "CHILD_START_HOOK_FAILED"
  | "CHILD_BOOT_ATTEMPTS_EXHAUSTED"
  | "CHILD_SLOT_DEFECTS_REPEATED"
  | "CHILD_BASELINE_OVER_LIMIT"
  | "APP_PRELOAD_REFUSED"
  | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "APP_DATABASE_RELAY_LISTEN_NOT_DELIVERED"
  | "LISTENER_SUBSCRIPTION_LIMIT_REACHED"
  | "DATABASE_DATA_CORRUPTED"
  | "APP_DATABASE_IS_HORSIES_DATABASE"
  | "APP_DATABASE_OUTBOX_SCHEMA_OLD"
  | "APP_DATABASE_OUTBOX_OF_ANOTHER_INSTALLATION"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID"
  | "DATABASE_TABLE_MISSING"
  | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING"
  | "DATABASE_SCHEMA_MISSING"
  | "DATABASE_INSTALLATION_NOT_RECORDED"
  | "DATABASE_INSTALLATION_TABLE_MISSING"
  | "WORKER_STOPPED_DURING_CHECK"
  | "DATABASE_SERVER_VERSION_UNSUPPORTED"
  | "WAKE_UP_ROUTE_NOT_REGISTERED"
  | "TASK_NOT_QUEUED"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED"
  | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT";

/** The causes of `InvalidCall`: a value refused at the call boundary. Each call gives only the codes of its own set. */
export type InvalidCallCode =
  | "INPUT_REFUSED"
  | "OPTION_KEY_UNKNOWN"
  | "PAYLOAD_REFUSED"
  | "VALUE_TOO_LARGE"
  | "DEADLINE_NOT_AFTER_DUE_TIME"
  | "DUE_TIME_OVER_MAXIMUM"
  | "COUNT_OUT_OF_RANGE"
  | "TEXT_SIZE_OUT_OF_RANGE"
  | "DURATION_OUT_OF_RANGE"
  | "BYTE_SIZE_OUT_OF_RANGE"
  | "TIME_ZONE_MISSING"
  | "NAME_INVALID"
  | "TEXT_FORM_MALFORMED"
  | "TEXT_OF_ANOTHER_KIND"
  | "TEXT_FROM_NEWER_FORMAT"
  | "TEXT_OF_ANOTHER_DEFINITION"
  | "SIGNAL_NOT_DECLARED"
  | "PUBLISHED_VALUE_NOT_DECLARED"
  | "NOT_A_FIRE_TIME_OF_PATTERN"
  | "WORKER_CONFIG_MISSING"
  | "WORKER_ENTRY_NOT_RERUNNABLE"
  | "TEST_DATABASE_IS_PRODUCTION"
  | "TEST_DATABASE_IN_USE"
  | "DURATION_OVER_MAXIMUM"
  | "STEP_OF_ANOTHER_DEFINITION"
  | "NODE_ID_ON_DURABLE_FUNCTION_RUN"
  | "APP_DATABASE_NOT_IN_CONFIG"
  | "CURSOR_OF_ANOTHER_LIST"
  | "KEY_REPEATED_IN_BATCH"
  | "BATCH_ITEM_OF_ANOTHER_DEFINITION"
  | "CALL_OF_ANOTHER_DATABASE"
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
  | "DURATION_NOT_WHOLE_MICROSECONDS"
  | "CALLER_TRANSACTION_NOT_OPEN"
  | "TEXT_NOT_UTF8"
  | "SIGNAL_NAME_RESERVED"
  | "WINDOW_ENDS_BEFORE_START"
  | "BATCH_EMPTY"
  | "QUEUE_NAME_INVALID"
  | "CALL_STORAGE_MISMATCH"
  | "INPUT_NOT_JSON"
  | "ID_GENERATION_FAILED"
  | "TEXT_HAS_NUL"
  | "SIGNAL_MATCH_KEY_MISSING"
  | "SIGNAL_MATCH_KEY_NOT_TAKEN";

/** Built-in failure codes that horsies writes for a task run, a step or a workflow run. `Retry.on` can name the
 * retryable attempt codes. A passed deadline is no failure: its codes are a `DeadlineCause`.
 * `UNHANDLED_FAILED_OUTCOME`: the body never looked at a failed outcome of one of its calls.
 * `FAILED_OUTCOME_RETURNED`: the body returned the failed outcome of one of its calls.
 * `UNHANDLED_MAYBE_OUTCOME`: the body never looked at a Maybe outcome of one of its calls (the write may have
 * happened). No retry takes it; `create` refuses a `Retry.on` that names it (`RETRY_ON_UNHANDLED_MAYBE_OUTCOME`). */
export type BuiltInCode =
  | "UNHANDLED_EXCEPTION"
  | "RETURN_TYPE_MISMATCH"
  | "RETURN_NOT_A_TASK_RESULT"
  | "STORED_INPUT_UNREADABLE"
  | "TASK_RUN_RECORD_UNREADABLE"
  | "RESULT_TOO_LARGE"
  | "TASK_TIMEOUT"
  | "TASK_STUCK"
  | "INLINE_STEP_STOPPED_BY_WAKE_UP_TIME_LIMIT"
  | "INLINE_STEP_STOPPED_BY_DATABASE_FAILURE"
  | "STEP_TRANSACTION_ABORTED"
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
  | "STEP_INPUT_REFUSED"
  | "RUN_LIMIT_FULL"
  | "CHILD_DEPTH_LIMIT_REACHED"
  | "SIGNAL_WAIT_TIMED_OUT"
  | "UNHANDLED_FAILED_OUTCOME"
  | "FAILED_OUTCOME_RETURNED"
  | "UNHANDLED_MAYBE_OUTCOME"
  | "WORKER_RESOLUTION_ERROR"
  | "WORKER_SERIALIZATION_ERROR"
  | "TASK_CANCELLED"
  | "VALUE_TOO_LARGE_TO_RECORD"
  | "VALUE_TOO_LARGE_TO_PUBLISH";

/** The six `ATTEMPT_LOST_...` codes, `NEIGHBOUR_BLOCKED_LOOP` and `NEIGHBOUR_STUCK`: an attempt that a process loss
 * ended and that the attempt did not cause. A retry policy names them with `on: [..., ...PROCESS_LOSS_CODES]`. */
export declare const PROCESS_LOSS_CODES: readonly RetryableBuiltInCode[];

/** The codes of an attempt that ran longer than its `timeout`: `TASK_TIMEOUT`, or `TASK_STUCK` when its body did not
 * stop. A policy with `TASK_TIMEOUT` alone does not retry a stuck attempt: write `on: [..., ...TIMEOUT_CODES]`. */
export declare const TIMEOUT_CODES: readonly RetryableBuiltInCode[];

/** Why a workflow run failed when its code returned no declared error. */
export type WorkflowFailureCause = "FAILED_BY_OPERATOR" | "FAILED_BY_RUN" | "END_JOIN_NOT_MET";

/** Why a run ended cancelled.
 * - `TASK_RUN_CANCELLED_BY_OPERATOR`: an operator cancelled the task run.
 * - `CANCELLED_BY_WORKFLOW_ENDING`: a task step was cancelled because its workflow run was ending.
 * - `STOPPED_BY_WORKFLOW_CODE`: a task step was cancelled by workflow code (`ctx.stopSteps`).
 * - `REFUSED_BY_RUN_LIMIT`: a delayed run, or a run written in a caller transaction, arrived at a full `REFUSE` run
 *   limit; it never ran. */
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

/** The call that a reason names, and the call whose next reply a test runtime can lose: one value per call. A refusal
 * of `Horsies.create` or `check` names `CREATE` or `CHECK`, never `PARSE`. */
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
  | "INSTALL_OUTBOX"
  | "SERVE"
  | "CREATE"
  | "CHECK"
  | "PARSE"
  | "TEST_RUNTIME";

export type NameKind = "TASK" | "WORKFLOW" | "SCHEDULE" | "QUEUE" | "RUN_LIMIT";

/** A target named by its registered name. */
export interface NamedTarget {
  readonly kind: NameKind;
  readonly name: string;
}

/** The schema versions of a schema reason (`DATABASE_SCHEMA_NEWER_THAN_CLIENT`, `DATABASE_SCHEMA_OLDER_THAN_CLIENT`,
 * `SCHEMA_MIGRATION_BLOCKED_BY_OLDER_WORKERS`). `oldestServed`: absent when the schema states none. */
export interface SchemaVersions {
  readonly kind: "SCHEMA_VERSIONS";
  readonly found: number;
  readonly build: number;
  readonly oldestServed?: number | undefined;
}

// =====================================================================================================================
// Ids, refs, tokens and pages
// =====================================================================================================================

interface TextId<B extends string> {
  readonly [brand]: B;
  toText(): string;
  /** The text form, so that `JSON.stringify` of an answer names the id. */
  toJSON(): string;
}
interface TextIdParser<I> {
  /** Refuses `TEXT_FORM_MALFORMED`, `TEXT_OF_ANOTHER_KIND` or `TEXT_FROM_NEWER_FORMAT`. */
  parse(text: string): Ok<I> | Err<InvalidCall<ParseInvalid>>;
}

/** The id of a task run. */
export interface TaskRunId extends TextId<"TaskRunId"> {
  readonly kind: "TASK_RUN_ID";
}
export declare const TaskRunId: TextIdParser<TaskRunId>;
/** The id of a workflow run: a durable-function run or a graph run. */
export interface WorkflowRunId extends TextId<"WorkflowRunId"> {
  readonly kind: "WORKFLOW_RUN_ID";
}
export declare const WorkflowRunId: TextIdParser<WorkflowRunId>;
/** The id of one quarantine of a run. A quarantine id never becomes current again. */
export interface QuarantineId extends TextId<"QuarantineId"> {}
export declare const QuarantineId: TextIdParser<QuarantineId>;
export interface WorkerId extends TextId<"WorkerId"> {}
export declare const WorkerId: TextIdParser<WorkerId>;
/** The attempt ran on the test runtime: no worker process claimed it, so it has no `WorkerId`. */
export interface RanOnTestRuntime {
  readonly kind: "RAN_ON_TEST_RUNTIME";
}
/** The position of one event in the event feed. Save it and pass it back; never build it. */
export interface FeedPosition extends TextId<"FeedPosition"> {}
export declare const FeedPosition: TextIdParser<FeedPosition>;
/** What a reader has seen of the state or a published value of a run; the next change wait starts after it. */
export interface ChangeToken extends TextId<"ChangeToken"> {}
export declare const ChangeToken: TextIdParser<ChangeToken>;
/** Where the next page of a list starts. A cursor of another list refuses `CURSOR_OF_ANOTHER_LIST`. */
export interface PageCursor extends TextId<"PageCursor"> {}
export declare const PageCursor: TextIdParser<PageCursor>;
/** The link of a trace id in a task detail of the web UI: an `http` or `https` URL with one `{trace_id}`, such as
 * `https://traces.example.com/trace/{trace_id}`. Another text refuses `TEXT_FORM_MALFORMED`. */
export interface TraceLink extends TextId<"TraceLink"> {}
export declare const TraceLink: TextIdParser<TraceLink>;

/** Returned by a run ref getter (`taskName`, `workflowName`, `workflowVersion`) when the ref was made from an id alone. */
export interface NotKnown {
  readonly kind: "NOT_KNOWN";
}
export declare const NOT_KNOWN: NotKnown;

/** A run of one task, with the types of its input, value and declared errors. Made by `task.ref(id)` or given by an
 * outcome. A call by this ref checks the task of the run (`RUN_OF_ANOTHER_DEFINITION`) and decodes its values. */
export interface TaskRunRef<I, O, E> {
  readonly id: TaskRunId;
  readonly taskName: string | NotKnown;
  /** The id in its text form, so that `JSON.stringify` of an answer names the run. */
  toJSON(): string;
  readonly [phantom]?: readonly [I, O, E];
}
/** A run of one durable function (name and version). `form` tells it apart from a graph run, so a call that takes
 * only a durable-function run (`requestEnd`, `moveToVersion`) refuses a graph run by type. */
export interface DurableRunRef<I, O, E> {
  readonly form: "DURABLE_FUNCTION";
  readonly id: WorkflowRunId;
  readonly workflowName: string | NotKnown;
  readonly workflowVersion: number | NotKnown;
  /** The id in its text form, so that `JSON.stringify` of an answer names the run. */
  toJSON(): string;
  readonly [phantom]?: readonly [I, O, E];
}
/** A run of one graph (name and version). A graph has no declared errors and takes no end request. */
export interface GraphRunRef<I, O> {
  readonly form: "GRAPH";
  readonly id: WorkflowRunId;
  readonly workflowName: string | NotKnown;
  readonly workflowVersion: number | NotKnown;
  /** The id in its text form, so that `JSON.stringify` of an answer names the run. */
  toJSON(): string;
  readonly [phantom]?: readonly [I, O];
}
/** A run of a workflow of either form. A call that takes it is valid for both forms. */
export type WorkflowRunRef<I, O, E> = DurableRunRef<I, O, E> | GraphRunRef<I, O>;

/** A ref from the id alone names the form of the run, because the two forms take different calls. No
 * definition check; values are left encoded. A call by it refuses a run of the other form
 * (`RUN_OF_ANOTHER_DEFINITION`). */
export declare const TaskRunRef: {
  ofId(id: TaskRunId): TaskRunRef<EncodedValue, EncodedValue, EncodedError>;
};
export declare const DurableRunRef: {
  ofId(id: WorkflowRunId): DurableRunRef<EncodedValue, EncodedValue, EncodedError>;
};
export declare const GraphRunRef: {
  ofId(id: WorkflowRunId): GraphRunRef<EncodedValue, EncodedValue>;
};

type AnyTaskRunRef = TaskRunRef<unknown, unknown, unknown>;
type AnyDurableRunRef = DurableRunRef<unknown, unknown, unknown>;
type AnyGraphRunRef = GraphRunRef<unknown, unknown>;
type AnyWorkflowRunRef = AnyDurableRunRef | AnyGraphRunRef;
type AnyRunRef = AnyTaskRunRef | AnyWorkflowRunRef;

/** One page of a list (1 to 1,000 items). `nextPage`: absent when the list has no more items. */
export interface Page<T> {
  readonly items: readonly T[];
  readonly nextPage?: PageCursor | undefined;
}
/** A stored value left encoded (a read by id, or a parsed lost call): its text form and byte size. */
export interface EncodedValue {
  readonly text: string;
  readonly sizeBytes: number;
}
/** The declared error's data existed and was erased: its codec key was destroyed. */
export interface ErrorDataErased {
  readonly kind: "ERROR_DATA_ERASED";
}
/** A declared error left encoded (a read by id): its code and its data. */
export interface EncodedError {
  readonly kind: "ENCODED_ERROR";
  readonly code: string;
  /** The encoded data (absent: the error carries no data; `ErrorDataErased`: its codec key was destroyed). */
  readonly data?: EncodedValue | ErrorDataErased | undefined;
}
/** The code of any reason. Each reason narrows it to its own closed list. */
export type AnyReasonCode =
  | TransientCode
  | DeployCode
  | CallerTransactionCode
  | InvalidCallCode
  | ReasonCode
  | BuiltInCode
  | WorkflowFailureCause
  | CancelCause
  | DeadlineCause;
/** A declared error that a body returned, left encoded: its code and its encoded data. */
export interface ReturnedDeclaredError {
  readonly kind: "DECLARED_ERROR";
  readonly code: string;
  readonly data: EncodedValue;
}
/** A failed outcome that a body returned: the reason code of the failed outcome (never FAILED_OUTCOME_RETURNED) and
 * the text of the reason. */
export interface FailedOutcome {
  readonly kind: "FAILED_OUTCOME";
  readonly code: AnyReasonCode;
  /** Text of the reason (absent: the core gave no message). */
  readonly detail?: string | undefined;
}
/** A failed outcome whose own code is FAILED_OUTCOME_RETURNED: its text and the nested returned outcome. */
export interface FailedOutcomeWithCause {
  readonly kind: "FAILED_OUTCOME_RETURNED";
  /** Text of the reason (absent: the core gave no message). */
  readonly detail?: string | undefined;
  readonly cause: ReturnedOutcome;
}
/** The outcome that a body returned in a FAILED_OUTCOME_RETURNED end. */
export type ReturnedOutcome = ReturnedDeclaredError | FailedOutcome | FailedOutcomeWithCause;

// =====================================================================================================================
// Reasons: why a call did not happen, may have happened, or could not read; and how a run ended with no output.
// Each has its retry value. The model: `model/reasons.toml`.
// =====================================================================================================================

/** What a reason names: the call, and the target that it named (absent: the call names no target). */
export interface ReasonSubject {
  readonly call: CallName;
  readonly target?: TaskRunId | WorkflowRunId | NamedTarget | SchemaVersions | undefined;
}
interface ReasonShape<K extends string, C extends string, R extends RetryCondition> {
  readonly kind: K;
  readonly code: C;
  readonly retry: R;
  readonly subject: ReasonSubject;
  /** Text for a log line. */
  readonly detail: string;
}
/** A reason with one code: its code is its kind. */
type FlatReason<C extends string, R extends RetryCondition> = ReasonShape<C, C, R>;

// ── the three coded classes ──────────────────────────────────────────────────────────────────────────────────────────

/** The database could not serve the call within `giveUpAfter`, and no try can have written. The same call later can
 * work. `C`: the codes of this call. */
export interface TransientError<C extends TransientCode = TransientCode>
  extends ReasonShape<"TRANSIENT_ERROR", C, "LATER"> {}
/** The call is valid, and the deployment is not ready for it. Nothing was written. `C`: the codes of this call. */
export interface DeployError<C extends DeployCode = DeployCode>
  extends ReasonShape<"DEPLOY_ERROR", C, "AFTER_DEPLOYMENT_CHANGE"> {}
/** An argument failed the check at the boundary. Nothing was written. `field` names the argument. `C`: the codes of
 * this call. */
export interface InvalidCall<C extends InvalidCallCode = InvalidCallCode>
  extends ReasonShape<"INVALID_CALL", C, "AFTER_CALL_CHANGE"> {
  /** The argument that failed (absent: a local check that names no argument). */
  readonly field?: string | undefined;
}

// ── configuration ────────────────────────────────────────────────────────────────────────────────────────────────────

/** `Horsies.create`, `check` or `TestRuntime.create` found problems in the configuration or the definitions. Every
 * problem is in `problems`, at once. */
export interface InvalidConfig extends FlatReason<"INVALID_CONFIG", "AFTER_CALL_CHANGE"> {
  readonly problems: readonly [ConfigProblem, ...ConfigProblem[]];
}

// ── the reasons of a lost or unknowable write ────────────────────────────────────────────────────────────────────────

/** The reply of a write was lost after every repeat inside `giveUpAfter`; the write may have happened. `R` says the
 * repair: `"SAME_CALL_AGAIN"` for a call with a key (a key, a dedup key, a feed reader name), `"ONLY_AS_REPEAT"` for a
 * send, a start, a signal or a rerun without one, `"SAME_CALL_READS_THE_STATE"` for a command, a schedule create and a
 * schedule fire. */
export interface LostReply<R extends LostReplyRetry = LostReplyRetry> extends ReasonShape<"LOST_REPLY", "LOST_REPLY", R> {
  /** What is unknown: after a refused repeat it holds the refusal, and from when a repeat gives a final answer. */
  readonly why: WhyUnknown;
}
/** The reply of the call, or of its repeat, was lost. Repeat the call now, as `retry` says. */
export interface ReplyLost {
  readonly kind: "REPLY_LOST";
}
/** The repeat was refused with the code `refusal` and wrote nothing. The first call did not run then, and it can still
 * arrive and write. A repeat at `finalFrom` or later gives a final answer. */
export interface RepeatRefusedFirstMayArrive {
  readonly kind: "REPEAT_REFUSED_FIRST_MAY_ARRIVE";
  readonly refusal: AnyReasonCode;
  readonly finalFrom: Instant;
}
/** The repeat was refused with the code `refusal` and wrote nothing, while the first call ran. Repeat it again. */
export interface RepeatRefusedFirstStillRuns {
  readonly kind: "REPEAT_REFUSED_FIRST_STILL_RUNS";
  readonly refusal: AnyReasonCode;
}
/** Why the outcome of a write is unknown. */
export type WhyUnknown = ReplyLost | RepeatRefusedFirstMayArrive | RepeatRefusedFirstStillRuns;
/** The lost reply of a command, a schedule create or a schedule fire: the same call again is safe, and its answer says
 * which state it found. `app.repeat` does not take the `MAYBE_…`. */
export type LostReplyReadsTheState = LostReply<"SAME_CALL_READS_THE_STATE">;
/** Only from `app.repeat` and `app.callAnswer`: retention removed the record of the first call, so no call can tell
 * whether it committed. Reconcile by `runIds`, the ids that the call may have made (empty: a call that names no run;
 * read the target of `subject`). */
export interface OutcomeUnknowable extends FlatReason<"OUTCOME_UNKNOWABLE", "RECONCILE_BY_IDS"> {
  readonly runIds: readonly (TaskRunId | WorkflowRunId)[];
}
/** The reasons of a `MAYBE_…` outcome. */
export type MaybeReason = LostReply | OutcomeUnknowable;

// ── caller transactions and held calls ───────────────────────────────────────────────────────────────────────────────

/** A statement failed on the caller connection, or the caller's transaction was aborted before the call
 * (`TRANSACTION_ALREADY_ABORTED`); the caller transaction can only roll back. A transient or deployment fault on the
 * caller connection is a cause here, never a `TRANSIENT_ERROR` of the call. `C`: the causes of this call. */
export interface CallerTransactionFailed<
  C extends TransientCode | DeployCode | CallerTransactionCode = TransientCode | DeployCode | CallerTransactionCode,
>
  extends FlatReason<"CALLER_TRANSACTION_FAILED", "AFTER_CALLER_TRANSACTION_RESTART"> {
  readonly cause: C;
}
/** The caller transaction committed a held call, and its apply was refused. The call never applies. */
export interface ApplyRefused<C extends DeployError | InvalidCall = DeployError | InvalidCall>
  extends FlatReason<"APPLY_REFUSED", "AFTER_DEPLOYMENT_CHANGE"> {
  readonly cause: C;
}

// ── the target of a call ─────────────────────────────────────────────────────────────────────────────────────────────

/** The limit key of the run has no free place, and the limit uses `whenFull: "REFUSE"`. Nothing was written. */
export interface RunLimitFull extends FlatReason<"RUN_LIMIT_FULL", "AFTER_TARGET_STATE_CHANGE"> {
  readonly limit: string;
  readonly maxOpen: number;
}
/** No run has this id, and its id window is closed: the run never committed and never will. */
export interface RunNotFound extends FlatReason<"RUN_NOT_FOUND", "NEVER"> {}
/** Retention dropped the id window; if the run existed, its record is gone. */
export interface RunDroppedByRetention extends FlatReason<"RUN_DROPPED_BY_RETENTION", "NEVER"> {}
/** No run has this id yet, and its id window is still open (a transaction can still commit it). */
export interface RunNotFoundMayStillCommit
  extends FlatReason<"RUN_NOT_FOUND_MAY_STILL_COMMIT", "AFTER_TARGET_STATE_CHANGE"> {}
/** The ref names a run of another definition, or of the other workflow form. `found` names it. */
export interface RunOfAnotherDefinition extends FlatReason<"RUN_OF_ANOTHER_DEFINITION", "AFTER_CALL_CHANGE"> {
  readonly found: NamedTarget;
}
/** The run has ended. The one name for an ended run, for commands and signals alike. */
export interface RunAlreadyEnded extends FlatReason<"RUN_ALREADY_ENDED", "NEVER"> {
  readonly end: RunEndKind;
  readonly endedAt: Instant;
}
/** The workflow run is ending and will never read this signal. */
export interface SignalRefusedWorkflowRunEnding extends FlatReason<"SIGNAL_REFUSED_WORKFLOW_RUN_ENDING", "NEVER"> {}
/** The buffer of the run for this signal name is full. Nothing was written. */
export interface SignalBufferFull extends FlatReason<"SIGNAL_BUFFER_FULL", "AFTER_TARGET_STATE_CHANGE"> {
  readonly bufferLimit: number;
}
/** The run holds a signal with this dedup key and another payload. */
export interface SignalDedupKeyConflict extends FlatReason<"SIGNAL_DEDUP_KEY_CONFLICT", "AFTER_CALL_CHANGE"> {
  readonly firstSentAt: Instant;
}
/** The current state of the run does not allow the command. Nothing was written. */
export interface CommandNotAllowedInState
  extends FlatReason<"COMMAND_NOT_ALLOWED_IN_STATE", "AFTER_TARGET_STATE_CHANGE"> {
  readonly state: TaskRunStateCode | WorkflowRunStateCode;
}
/** The task body runs and the scope is `"ONLY_IF_NOT_RUNNING"`. Nothing changed. */
export interface CancelRefusedTaskRunning extends FlatReason<"CANCEL_REFUSED_TASK_RUNNING", "AFTER_TARGET_STATE_CHANGE"> {}
/** The task run is a step of a workflow run; command the workflow run. */
export interface TaskRunIsStepOfWorkflowRun extends FlatReason<"TASK_RUN_IS_STEP_OF_WORKFLOW_RUN", "AFTER_CALL_CHANGE"> {
  readonly workflowRun: WorkflowRunId;
}
/** A run cannot command itself; return or end from its body. */
export interface CommandOnOwnRun extends FlatReason<"COMMAND_ON_OWN_RUN", "AFTER_CALL_CHANGE"> {}
/** Only from `attempt.app`: the attempt that made the call ended or lost its claim before the call committed. Nothing was
 * written. */
export interface AttemptLostClaim extends FlatReason<"ATTEMPT_LOST_CLAIM", "NEVER"> {}
/** (`unblock`) The run is not quarantined now. */
export interface NotQuarantined extends FlatReason<"NOT_QUARANTINED", "NEVER"> {}
/** (`unblock`) The quarantine id is no longer current. `current`: absent when the run is in no quarantine. */
export interface QuarantineNotCurrent extends FlatReason<"QUARANTINE_NOT_CURRENT", "NEVER"> {
  readonly current?: QuarantineId | undefined;
}
/** (`moveToVersion`) The target version declares another run limit. */
export interface VersionMoveChangesRunLimit extends FlatReason<"VERSION_MOVE_CHANGES_RUN_LIMIT", "AFTER_CALL_CHANGE"> {}
/** (`moveToVersion`) The run buffers a signal that the target version does not declare. */
export interface VersionMoveDropsBufferedSignal
  extends FlatReason<"VERSION_MOVE_DROPS_BUFFERED_SIGNAL", "AFTER_CALL_CHANGE"> {
  readonly signal: string;
}
/** The stored value was erased (its codec key was destroyed). A state read still shows every id, state and time. */
export interface ValueErased extends FlatReason<"VALUE_ERASED", "NEVER"> {}
/** The id window of this call is closed for new writes; no run can be made in it. */
export interface IdRangeClosed extends FlatReason<"ID_RANGE_CLOSED", "NEVER"> {}

// ── batches ──────────────────────────────────────────────────────────────────────────────────────────────────────────

/** One item failed its check, so the batch wrote nothing. `item`: the index from 0; `cause`: its check. */
export interface BatchItemRefused extends FlatReason<"BATCH_ITEM_REFUSED", "AFTER_CALL_CHANGE"> {
  readonly item: number;
  readonly cause: InvalidCall;
}
/** The key of one item names a run of another request, so the batch wrote nothing. `existing`: that run. */
export interface BatchItemKeyConflict extends FlatReason<"BATCH_ITEM_KEY_CONFLICT", "AFTER_CALL_CHANGE"> {
  readonly item: number;
  readonly existing: TaskRunId | WorkflowRunId;
}
/** One item met a full `REFUSE` run limit, so the batch wrote nothing. */
export interface BatchItemRunLimitFull extends FlatReason<"BATCH_ITEM_RUN_LIMIT_FULL", "AFTER_TARGET_STATE_CHANGE"> {
  readonly item: number;
  readonly limit: string;
}

// ── repeats and reruns ───────────────────────────────────────────────────────────────────────────────────────────────

/** `app.repeat`: the first call did not commit and its id window is closed. Make a new call. */
export interface RepeatRefusedFirstCallNotCommitted
  extends FlatReason<"REPEAT_REFUSED_FIRST_CALL_NOT_COMMITTED", "NEVER"> {}
/** (`rerun`) The source is a child workflow run; rerun its root. */
export interface RerunSourceIsChild extends FlatReason<"RERUN_SOURCE_IS_CHILD", "AFTER_CALL_CHANGE"> {
  readonly root: WorkflowRunId;
}
/** (`rerun`) The source run completed; only a failed, cancelled or deadline-passed run can be rerun. */
export interface RerunRefusedSourceCompleted extends FlatReason<"RERUN_REFUSED_SOURCE_COMPLETED", "NEVER"> {}
/** (`rerun`) The source run has not ended yet. */
export interface RerunRefusedSourceNotEnded
  extends FlatReason<"RERUN_REFUSED_SOURCE_NOT_ENDED", "AFTER_TARGET_STATE_CHANGE"> {}

// ── signal-or-start keys ─────────────────────────────────────────────────────────────────────────────────────────────

/** (`signalOrStart`) The run of the key is ending; the key names it until it ends. */
export interface KeyRunEnding extends FlatReason<"KEY_RUN_ENDING", "AFTER_TARGET_STATE_CHANGE"> {
  readonly run: WorkflowRunId;
}
/** (`signalOrStart`) The key names an ended run; a new run can start after `windowEndsAt`. */
export interface KeyRunEndedInsideWindow extends FlatReason<"KEY_RUN_ENDED_INSIDE_WINDOW", "AFTER_TARGET_STATE_CHANGE"> {
  readonly endedRun: WorkflowRunId;
  readonly windowEndsAt: Instant;
}
/** (`signalOrStart`) `Once.forever` keeps the key, and the key names an ended run. Only another key starts a run. */
export interface KeyRunEndedKeyKeptForever extends FlatReason<"KEY_RUN_ENDED_KEY_KEPT_FOREVER", "AFTER_CALL_CHANGE"> {
  readonly endedRun: WorkflowRunId;
}

// ── waits, segments, schedules, steps, feed, workers, the test runtime ───────────────────────────────────────────────

/** The `ChangeToken` belongs to another run. */
export interface TokenOfAnotherRun extends FlatReason<"TOKEN_OF_ANOTHER_RUN", "AFTER_CALL_CHANGE"> {}
/** (`ChangeOf`) The target task run is an inline or database step that runs inside a wake-up. */
export interface WaitTargetRunsInsideWakeUp extends FlatReason<"WAIT_TARGET_RUNS_INSIDE_WAKE_UP", "AFTER_CALL_CHANGE"> {}
/** (`ctx.newSegment`) Steps or children are still open; wait for them or stop them first. */
export interface NewSegmentWithOpenSteps extends FlatReason<"NEW_SEGMENT_WITH_OPEN_STEPS", "AFTER_CALL_CHANGE"> {
  readonly openSteps: number;
}
/** (`schedules.fire`) Another run holds this fire time. */
export interface FireTimeTakenByAnotherRun extends FlatReason<"FIRE_TIME_TAKEN_BY_ANOTHER_RUN", "AFTER_CALL_CHANGE"> {
  readonly run: TaskRunId | WorkflowRunId;
}
/** (`schedules.change`, `remove`) The schedule is owned by code; change it in code. */
export interface ScheduleOwnedByCode extends FlatReason<"SCHEDULE_OWNED_BY_CODE", "AFTER_CALL_CHANGE"> {}
/** The schedule was removed and will never fire again. A create of the name makes a new schedule. */
export interface ScheduleWasRemoved extends FlatReason<"SCHEDULE_WAS_REMOVED", "NEVER"> {}
/** The built graph of the run has no node with this id. */
export interface StepNotInGraph extends FlatReason<"STEP_NOT_IN_GRAPH", "NEVER"> {}
/** The durable function has not recorded a step with this number yet. */
export interface StepNotRecordedYet extends FlatReason<"STEP_NOT_RECORDED_YET", "AFTER_TARGET_STATE_CHANGE"> {}
/** The graph waits for its first wake-up to build its nodes. */
export interface GraphNotBuiltYet extends FlatReason<"GRAPH_NOT_BUILT_YET", "AFTER_TARGET_STATE_CHANGE"> {}
/** (`feed.read`) Retention dropped unread events; resume from `lowestPosition`. */
export interface FeedGap extends FlatReason<"FEED_GAP", "NEVER"> {
  readonly lowestPosition: FeedPosition;
}
/** No feed reader has this name. */
export interface FeedReaderNotRegistered extends FlatReason<"FEED_READER_NOT_REGISTERED", "AFTER_TARGET_STATE_CHANGE"> {}
/** (`feed.read`) `after` is ahead of every position that the reader was given. */
export interface FeedPositionAheadOfReader extends FlatReason<"FEED_POSITION_AHEAD_OF_READER", "AFTER_CALL_CHANGE"> {}
/** No worker has this id. */
export interface WorkerNotFound extends FlatReason<"WORKER_NOT_FOUND", "NEVER"> {}
/** The worker was declared dead; recovery took over its work. */
export interface WorkerAlreadyDeclaredDead extends FlatReason<"WORKER_ALREADY_DECLARED_DEAD", "NEVER"> {
  readonly deadAt: Instant;
}
/** (test runtime) `runUntilIdle` ran `maxItems` items and work is still due. The items that ran stay committed. */
export interface ItemLimitReached extends FlatReason<"ITEM_LIMIT_REACHED", "AFTER_CALL_CHANGE"> {
  readonly items: number;
}

/** Every reason of every call. A function of the service takes it, for example to map a reason to a reply by its
 * `retry`. No outcome is a `Reason`. */
export type Reason =
  | TransientError
  | DeployError
  | InvalidCall
  | InvalidConfig
  | LostReply
  | OutcomeUnknowable
  | CallerTransactionFailed
  | ApplyRefused
  | RunLimitFull
  | RunNotFound
  | RunDroppedByRetention
  | RunNotFoundMayStillCommit
  | RunOfAnotherDefinition
  | RunAlreadyEnded
  | SignalRefusedWorkflowRunEnding
  | SignalBufferFull
  | SignalDedupKeyConflict
  | CommandNotAllowedInState
  | CancelRefusedTaskRunning
  | TaskRunIsStepOfWorkflowRun
  | CommandOnOwnRun
  | AttemptLostClaim
  | NotQuarantined
  | QuarantineNotCurrent
  | VersionMoveChangesRunLimit
  | VersionMoveDropsBufferedSignal
  | ValueErased
  | IdRangeClosed
  | BatchItemRefused
  | BatchItemKeyConflict
  | BatchItemRunLimitFull
  | RepeatRefusedFirstCallNotCommitted
  | RerunSourceIsChild
  | RerunRefusedSourceCompleted
  | RerunRefusedSourceNotEnded
  | KeyRunEnding
  | KeyRunEndedInsideWindow
  | KeyRunEndedKeyKeptForever
  | TokenOfAnotherRun
  | WaitTargetRunsInsideWakeUp
  | NewSegmentWithOpenSteps
  | FireTimeTakenByAnotherRun
  | ScheduleOwnedByCode
  | ScheduleWasRemoved
  | StepNotInGraph
  | StepNotRecordedYet
  | GraphNotBuiltYet
  | FeedGap
  | FeedReaderNotRegistered
  | FeedPositionAheadOfReader
  | WorkerNotFound
  | WorkerAlreadyDeclaredDead
  | ItemLimitReached;

/** The code of each reason that has one code (the coded classes carry a code of their own catalog). */
export type ReasonCode =
  | "INVALID_CONFIG"
  | "LOST_REPLY"
  | "OUTCOME_UNKNOWABLE"
  | "CALLER_TRANSACTION_FAILED"
  | "APPLY_REFUSED"
  | "RUN_LIMIT_FULL"
  | "RUN_NOT_FOUND"
  | "RUN_DROPPED_BY_RETENTION"
  | "RUN_NOT_FOUND_MAY_STILL_COMMIT"
  | "RUN_OF_ANOTHER_DEFINITION"
  | "RUN_ALREADY_ENDED"
  | "SIGNAL_REFUSED_WORKFLOW_RUN_ENDING"
  | "SIGNAL_BUFFER_FULL"
  | "SIGNAL_DEDUP_KEY_CONFLICT"
  | "COMMAND_NOT_ALLOWED_IN_STATE"
  | "CANCEL_REFUSED_TASK_RUNNING"
  | "TASK_RUN_IS_STEP_OF_WORKFLOW_RUN"
  | "COMMAND_ON_OWN_RUN"
  | "ATTEMPT_LOST_CLAIM"
  | "NOT_QUARANTINED"
  | "QUARANTINE_NOT_CURRENT"
  | "VERSION_MOVE_CHANGES_RUN_LIMIT"
  | "VERSION_MOVE_DROPS_BUFFERED_SIGNAL"
  | "VALUE_ERASED"
  | "ID_RANGE_CLOSED"
  | "BATCH_ITEM_REFUSED"
  | "BATCH_ITEM_KEY_CONFLICT"
  | "BATCH_ITEM_RUN_LIMIT_FULL"
  | "REPEAT_REFUSED_FIRST_CALL_NOT_COMMITTED"
  | "RERUN_SOURCE_IS_CHILD"
  | "RERUN_REFUSED_SOURCE_COMPLETED"
  | "RERUN_REFUSED_SOURCE_NOT_ENDED"
  | "KEY_RUN_ENDING"
  | "KEY_RUN_ENDED_INSIDE_WINDOW"
  | "KEY_RUN_ENDED_KEY_KEPT_FOREVER"
  | "TOKEN_OF_ANOTHER_RUN"
  | "WAIT_TARGET_RUNS_INSIDE_WAKE_UP"
  | "NEW_SEGMENT_WITH_OPEN_STEPS"
  | "FIRE_TIME_TAKEN_BY_ANOTHER_RUN"
  | "SCHEDULE_OWNED_BY_CODE"
  | "SCHEDULE_WAS_REMOVED"
  | "STEP_NOT_IN_GRAPH"
  | "STEP_NOT_RECORDED_YET"
  | "GRAPH_NOT_BUILT_YET"
  | "FEED_GAP"
  | "FEED_READER_NOT_REGISTERED"
  | "FEED_POSITION_AHEAD_OF_READER"
  | "WORKER_NOT_FOUND"
  | "WORKER_ALREADY_DECLARED_DEAD"
  | "ITEM_LIMIT_REACHED"
  | "END_JOIN_NOT_MET"
  | "NODE_SKIPPED"
  | "CHILD_STEP_RELEASED";

// ── run ends: how a run, a step or a node ended with no output and no declared error (the reasons of NOT_COMPLETED) ─

/** How a run ended. */
export type RunEndKind = "COMPLETED" | "FAILED" | "CANCELLED" | "DEADLINE_PASSED";
/** How a step ended, as its step end hook sees it: the run end kinds, or `CHILD_RELEASED` (the parent run ended and
 * released the child run of the step, which keeps running). */
export type StepEndKind = RunEndKind | "CHILD_RELEASED";

/** The run failed with a cause that horsies wrote. `C`: the codes of this end. Its code is never
 * `FAILED_OUTCOME_RETURNED`: that code is `FailedOutcomeReturned`. */
export interface BuiltInFailure<
  C extends Exclude<BuiltInCode, "FAILED_OUTCOME_RETURNED"> | WorkflowFailureCause =
    Exclude<BuiltInCode, "FAILED_OUTCOME_RETURNED"> | WorkflowFailureCause,
> extends Omit<ReasonShape<"BUILT_IN_FAILURE", C, "NEVER">, "detail"> {
  /** Text for a log line (absent: the core gave no message). */
  readonly detail?: string | undefined;
  readonly endedAt: Instant;
}
/** The body returned the failed outcome of one of its calls. Its fixed code is `FAILED_OUTCOME_RETURNED` and
 * `cause` is the typed returned outcome. No other reason has this field. */
export interface FailedOutcomeReturned
  extends Omit<ReasonShape<"FAILED_OUTCOME_RETURNED", "FAILED_OUTCOME_RETURNED", "NEVER">, "detail"> {
  /** Text for a log line (absent: the core gave no message). */
  readonly detail?: string | undefined;
  readonly endedAt: Instant;
  readonly cause: ReturnedOutcome;
}
/** The run ended cancelled. Work done before the stop stays done; horsies undoes nothing. */
export interface Cancelled<C extends CancelCause = CancelCause> extends ReasonShape<"CANCELLED", C, "NEVER"> {
  readonly endedAt: Instant;
}
/** The deadline of the run passed before it ended. */
export interface DeadlinePassed<C extends DeadlineCause = DeadlineCause>
  extends ReasonShape<"DEADLINE_PASSED", C, "NEVER"> {
  readonly endedAt: Instant;
}
/** (graph run) Every node ended and `completesWhen` did not hold. `notCompleted`: at most 100 node ids, in end order. */
export interface EndJoinNotMet extends FlatReason<"END_JOIN_NOT_MET", "NEVER"> {
  readonly notCompleted: readonly string[];
  readonly total: number;
  readonly endedAt: Instant;
}
/** (graph node) The node never ran: its `waitsFor` join can no longer hold. */
export interface NodeSkipped extends FlatReason<"NODE_SKIPPED", "NEVER"> {
  readonly node: string;
}
/** (child step) The parent run ended and released the child run of the step (`whenParentEnds: "KEEP_RUNNING"`),
 * which keeps running. */
export interface ChildStepReleased extends FlatReason<"CHILD_STEP_RELEASED", "NEVER"> {
  readonly child: WorkflowRunId;
  readonly releasedAt: Instant;
}
/** Every reason of `NOT_COMPLETED`. */
export type RunEndReason =
  | BuiltInFailure
  | FailedOutcomeReturned
  | Cancelled
  | DeadlinePassed
  | EndJoinNotMet
  | NodeSkipped
  | ChildStepReleased;

// =====================================================================================================================
// States, facts and events
// =====================================================================================================================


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
 * a workflow run with a built-in code, for example `RESULT_TOO_LARGE`; it is the code that `BuiltInFailure.code` reports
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
  readonly fireTime: Instant;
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

/** A task run that has not ended; `code` is its state code (never `ENDED`). */
export interface TaskRunOpen {
  readonly kind: "OPEN";
  readonly code: Exclude<TaskRunStateCode, "ENDED">;
  /** The text form: `OPEN` and the code (`OPEN RUNNING`). */
  readonly text: string;
}
/** A run that ended; `end` is how. The one place where an end exists in a state read. */
export interface RunEnded {
  readonly kind: "ENDED";
  readonly end: RunEndKind;
  /** The text form: `ENDED` and the end (`ENDED COMPLETED`). */
  readonly text: string;
}
/** The state of a task run: open (with its state code), or ended (with its end). */
export type TaskRunState = TaskRunOpen | RunEnded;

/** A task run that waits on a named queue for a worker. */
export interface OnQueue {
  readonly kind: "ON_QUEUE";
  readonly name: string;
}
/** An inline step of a workflow run: it runs in the wake-up of that run, on no queue. */
export interface InlineStepRun {
  readonly kind: "INLINE_STEP_RUN";
}
/** A database step of a workflow run: it runs in the wake-up of that run, on no queue. */
export interface DatabaseStepRun {
  readonly kind: "DATABASE_STEP_RUN";
}
/** Where a task run waits for a worker. */
export type TaskRunQueue = OnQueue | InlineStepRun | DatabaseStepRun;

/** Where a task run is in its life, with its facts. `traceId` comes from the caller's active OpenTelemetry span when
 * the run was sent (absent: none). Absent `deadline`, `idempotencyKey`, `traceId`: none. */
export interface TaskRunFacts {
  readonly state: TaskRunState;
  readonly taskName: string;
  readonly queue: TaskRunQueue;
  readonly origin: Origin;
  readonly sentAt: Instant;
  readonly dueAt: Instant;
  readonly deadline?: Instant | undefined;
  readonly idempotencyKey?: string | ValueErased | undefined;
  readonly operationKey: string;
  readonly priority: number;
  readonly limitPlace: LimitPlace;
  readonly traceId?: string | undefined;
}

/** Closed reason why the engine quarantined a workflow run. */
export type QuarantineReason =
  /** The durable function body or the graph builder threw at run time (a wrong call of a durable body too; the
   * detail holds the cause). */
  | "WORKFLOW_CODE_RAISED"
  /** Replay produced a different step kind or sequence than the recorded journal. */
  | "JOURNAL_MISMATCH"
  /** Replay supplied a different input to a previously recorded step. */
  | "STEP_INPUT_CHANGED"
  /** The run's wake-ups crashed `WorkflowPolicy.wakeUpCrashLimit` consecutive times. */
  | "WAKE_UP_CRASH_LIMIT_REACHED"
  /** A step references a task or workflow that is not registered, or that the version does not list as a step
   * target (`otherTargets` adds a target that the body scan cannot see). */
  | "STEP_NOT_IN_DEFINITIONS"
  /** A recorded send or start references a task or workflow missing from `Definitions`. */
  | "SENT_RUN_NOT_IN_DEFINITIONS"
  /** A recorded read or `ChangeOf` wait names a run of a definition that the version does not list (`otherTargets` adds a
   * target that the body scan cannot see). */
  | "OBSERVED_RUN_NOT_IN_DEFINITIONS"
  /** The segment reached `maxStepsPerSegment` without rolling over via `ctx.newSegment`. */
  | "SEGMENT_FULL"
  /** A stored record of the run cannot be read, or does not decode into its declared type: the input of the run, a
   * step outcome, a signal payload, a reply; or a row that horsies keeps for the run breaks its contract. The detail
   * names the record. */
  | "RECORD_UNREADABLE"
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
  | "STEP_START_DEPLOYMENT_PROBLEM"
  /** The database refused a statement of horsies for this run, in `WorkflowPolicy.wakeUpCrashLimit` wake-ups in a row.
   * The detail names the statement, the SQLSTATE and the text of the server. */
  | "DATABASE_STATEMENT_REFUSED"
  | "NEW_SEGMENT_DROPS_BUFFERED_SIGNAL"
  | "NEW_SEGMENT_CHANGES_RUN_LIMIT";

/** Why the engine stopped the run, and what is needed to fix it. */
export interface Quarantine {
  readonly id: QuarantineId;
  readonly reason: QuarantineReason;
  readonly detail: string;
  readonly since: Instant;
}

/** Who paused a workflow run: an operator, a run (a command of a body), or its parent run. */
export type PauseReason = "OPERATOR" | "RUN" | "PARENT";
/** A workflow run that runs (`ACTIVE`) or is ending (`ENDING`). */
export interface WorkflowRunOpen {
  readonly kind: "OPEN";
  readonly code: "ACTIVE" | "ENDING";
  /** The text form: `OPEN` and the code (`OPEN ACTIVE`). */
  readonly text: string;
}
/** A paused workflow run; `pauseReason` says who paused it. */
export interface WorkflowRunPaused {
  readonly kind: "PAUSED";
  readonly pauseReason: PauseReason;
  /** The text form: `PAUSED` and the reason (`PAUSED OPERATOR`). */
  readonly text: string;
}
/** A quarantined workflow run that was running (`QUARANTINED`) or ending (`QUARANTINED_WHILE_ENDING`); `unblock`
 * returns it there. */
export interface WorkflowRunQuarantined {
  readonly kind: "QUARANTINED";
  readonly code: "QUARANTINED" | "QUARANTINED_WHILE_ENDING";
  readonly quarantine: Quarantine;
  /** The text form: the code and the quarantine reason (`QUARANTINED_WHILE_ENDING JOURNAL_MISMATCH`). */
  readonly text: string;
}
/** A quarantined workflow run that was paused; `unblock` returns it to `PAUSED` with `pauseReason`. */
export interface WorkflowRunQuarantinedWhilePaused {
  readonly kind: "QUARANTINED_WHILE_PAUSED";
  readonly quarantine: Quarantine;
  readonly pauseReason: PauseReason;
  /** The text form: `QUARANTINED_WHILE_PAUSED`, the quarantine reason and the pause reason. */
  readonly text: string;
}
/** The state of a workflow run, with the data that only that state has. */
export type WorkflowRunState =
  | WorkflowRunOpen
  | WorkflowRunPaused
  | WorkflowRunQuarantined
  | WorkflowRunQuarantinedWhilePaused
  | RunEnded;

/** Where a workflow run is in its life, the commands that its state allows now, and its facts. `traceId` comes from the
 * caller's active OpenTelemetry span when the run was started (absent: none). */
export interface WorkflowRunFacts {
  readonly state: WorkflowRunState;
  readonly allowedCommands: ReadonlySet<WorkflowCommand>;
  readonly workflowName: string;
  readonly workflowVersion: number;
  readonly form: "GRAPH" | "DURABLE_FUNCTION";
  readonly origin: Origin;
  readonly startedAt: Instant;
  readonly dueAt: Instant;
  readonly deadline?: Instant | undefined;
  readonly limitPlace: LimitPlace;
  readonly idempotencyKey?: string | ValueErased | undefined;
  readonly endRequestedAt?: Instant | undefined;
  readonly endWindowEndsAt?: Instant | undefined;
  readonly pendingVersionMove?: number | undefined;
  readonly traceId?: string | undefined;
}


/** How a worker child process exited when observed by the worker. */
export type ChildProcessExitKind = "OS_SIGNAL" | "CORE_STOPPED" | "EXIT_CODE" | "PROTOCOL_VIOLATION" | "NOT_SEEN";
export type EndedBy = "WORKER" | "RECOVERY";
export interface AttemptCompleted {
  readonly kind: "ATTEMPT_COMPLETED";
  readonly endedAt: Instant;
}
/** The body returned a declared error. */
export interface AttemptFailed {
  readonly kind: "ATTEMPT_FAILED";
  readonly error: EncodedError;
  readonly endedAt: Instant;
}
/** horsies ended the attempt with a built-in code, or with the deadline cause of a task run whose deadline passed
 * (`DeadlineCause`), written by its worker or by a recovery. */
export interface AttemptEndedByHorsies {
  readonly kind: "ATTEMPT_ENDED_BY_HORSIES";
  readonly code: BuiltInCode | DeadlineCause;
  readonly endedBy: EndedBy;
  readonly endedAt: Instant;
}
/** A running attempt ended because a stop request cancelled it. */
export interface AttemptCancelled {
  readonly kind: "ATTEMPT_CANCELLED";
  readonly cause: CancelCause;
  readonly endedAt: Instant;
}
/** An attempt that has not ended (1-based `number`): who ran it, claim count and timing. `beganAt` is absent until the
 * body starts. */
export interface AttemptOpen {
  readonly kind: "OPEN";
  readonly number: number;
  readonly worker: WorkerId;
  readonly claims: number;
  readonly claimedAt: Instant;
  readonly beganAt?: Instant | undefined;
  /** The text form: `OPEN`. */
  readonly text: string;
}
/** The attempt began, and its worker released it at a drain. The attempt is not ended: the same `number` appears again when a worker claims it again. */
export interface AttemptReleasedAtDrain {
  readonly kind: "RELEASED_AT_DRAIN";
  readonly number: number;
  readonly worker: WorkerId;
  readonly claims: number;
  readonly claimedAt: Instant;
  readonly beganAt: Instant;
  readonly releasedAt: Instant;
  /** The text form: `RELEASED_AT_DRAIN`. */
  readonly text: string;
}
/** An attempt that ended: how it ended (`end`) and the exit facts that the end gave (absent: none). */
export interface AttemptEnded {
  readonly kind: "ENDED";
  readonly number: number;
  readonly worker: WorkerId;
  readonly claims: number;
  readonly claimedAt: Instant;
  readonly beganAt?: Instant | undefined;
  readonly endedHow?: BuiltInCode | undefined;
  readonly exitKind?: ChildProcessExitKind | undefined;
  readonly exitValue?: number | undefined;
  readonly end: AttemptCompleted | AttemptFailed | AttemptEndedByHorsies | AttemptCancelled;
  /** The text form: `ENDED` and the end: `ENDED COMPLETED`, `ENDED FAILED`, `ENDED BY_HORSIES <code>`, `ENDED CANCELLED <cause>`. */
  readonly text: string;
}
/** One attempt of a task run: open, released at a drain, or ended. */
export type AttemptFacts = AttemptOpen | AttemptReleasedAtDrain | AttemptEnded;

/** Closed lifecycle state of one workflow step (durable function step or graph node). */
export type StepStateCode = "PENDING" | "READY" | "STARTED" | "SUCCEEDED" | "FAILED" | "SKIPPED" | "CANCELLED" | "RELEASED";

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

/** A step of a workflow run that has not ended (`number` is 1-based). `node`: the node id of a graph step. `run`: the
 * run of the step, or the statement that it has none or has not made it yet. */
export interface StepOpen {
  readonly number: number;
  readonly node?: string | undefined;
  readonly kind: StepKind;
  readonly state: "PENDING" | "READY" | "STARTED";
  readonly run: OpenStepRun;
  readonly recordedAt: Instant;
  /** The text form: `OPEN` and the state (`OPEN STARTED`). */
  readonly text: string;
}
/** The step made a run: `run` is its task run or child workflow run. */
export interface StepHasRun {
  readonly kind: "RUN";
  readonly run: TaskRunId | WorkflowRunId;
}
/** The step has no run: its kind never makes one (a sleep step), or the step ended before a run was made (its run limit was full, its deadline had passed, or its call was refused). */
export interface StepHasNoRun {
  readonly kind: "NO_RUN";
}
/** The step has not made its run yet. */
export interface StepRunNotMadeYet {
  readonly kind: "NOT_MADE_YET";
}
/** The run of an ended step: the run that it made, or the statement that the step has no run. */
export type StepRun = StepHasRun | StepHasNoRun;
/** The run of an open step: the run that it made, the statement that the step has no run, or the statement that
 * the run is not made yet. */
export type OpenStepRun = StepHasRun | StepHasNoRun | StepRunNotMadeYet;
/** A step whose run ended. `state` is the one value `"ENDED"`: it tells this step from the other `StepFacts` (`StepFacts`
 * is discriminated by `state` because `kind` is the kind of the step). `endedAt` is when the step ended; `recordedAt`
 * is when its row was first written. `end` is the only statement of how it ended: the state word of the step is derived
 * from it (`COMPLETED` is `SUCCEEDED`, `CANCELLED` is `CANCELLED`, every other end is `FAILED`). */
export interface StepEnded {
  readonly number: number;
  readonly node?: string | undefined;
  readonly kind: StepKind;
  readonly state: "ENDED";
  readonly run: StepRun;
  readonly recordedAt: Instant;
  readonly endedAt: Instant;
  readonly end: RunEndKind;
  /** The text form: `ENDED`, the state word derived from the end, and the end (`ENDED SUCCEEDED COMPLETED`). */
  readonly text: string;
}
/** A step that never ran: it has no run and no end. */
export interface StepSkipped {
  readonly number: number;
  readonly node?: string | undefined;
  readonly kind: StepKind;
  readonly state: "SKIPPED";
  readonly recordedAt: Instant;
  /** The text form: `SKIPPED`. */
  readonly text: string;
}
/** A child workflow step that the parent run released when it ended: `child` keeps running, so the step has no end.
 * `releasedAt`: when the parent released it. */
export interface StepReleased {
  readonly number: number;
  readonly node?: string | undefined;
  readonly kind: StepKind;
  readonly state: "RELEASED";
  readonly child: WorkflowRunId;
  readonly recordedAt: Instant;
  readonly releasedAt: Instant;
  /** The text form: `RELEASED`. */
  readonly text: string;
}
/** One step of a workflow run: open, ended, skipped or released. */
export type StepFacts = StepOpen | StepEnded | StepSkipped | StepReleased;
/** The ends of a task step or a graph node of a task that `app.step` reads (the codes of the profile `node_end`). */
type TaskStepReadEnd = NodeEndReason | NodeSkipped;
/** The ends of a durable-function child that `app.step` reads (the codes of the profile `child_end`). */
type DurableFunctionStepReadEnd = ChildEndReason | NodeSkipped | ChildStepReleased;
/** The ends of a child graph that `app.step` reads (the codes of the profile `child_end`). */
type GraphStepReadEnd = DurableFunctionStepReadEnd | EndJoinNotMet;
/** The ends of a signal wait node that `app.step` reads (the codes of the profile `signal_wait_end`). */
type SignalWaitStepReadEnd = SignalWaitEndReason | NodeSkipped;
/** One step read with its definition: its facts and how it ended (absent: not ended). `N`: the end reasons of the
 * definition's kind (`TaskStepReadEnd`, `DurableFunctionStepReadEnd`, `GraphStepReadEnd`, `SignalWaitStepReadEnd`). */
export interface StepState<O, E, N extends RunEndReason = TaskStepReadEnd> {
  readonly facts: StepFacts;
  readonly outcome?: Completed<O> | E | NotCompleted<N> | undefined;
}
/** The runs that the end hooks of a run or a step started. */
export interface EndHooksStarted {
  readonly runs: readonly (TaskRunId | WorkflowRunId)[];
}
/** The kind of a run: a task run, a durable-function run or a graph run. */
export type RunForm = "TASK" | "DURABLE_FUNCTION" | "GRAPH";
/** One task-run row of a run list. `form` names the kind of the run, so a tool makes the ref with `TaskRunRef.ofId`. */
export interface TaskRunSummary {
  readonly kind: "TASK";
  readonly run: TaskRunId;
  readonly form: "TASK";
  readonly name: string;
  readonly state: TaskRunState;
  readonly sentAt: Instant;
}
/** One workflow-run row of a run list. `form` names the form of the run, so a tool makes the ref of that form
 * (`DurableRunRef.ofId`, `GraphRunRef.ofId`). `state`: the same state as the state read, so a paused row names its
 * pause reason. */
export interface WorkflowRunSummary {
  readonly kind: "WORKFLOW";
  readonly run: WorkflowRunId;
  readonly form: "DURABLE_FUNCTION" | "GRAPH";
  readonly name: string;
  readonly workflowVersion: number;
  readonly state: WorkflowRunState;
  readonly sentAt: Instant;
}
/** One row of a run list: a task run or a workflow run. */
export type RunSummary = TaskRunSummary | WorkflowRunSummary;
/** A page of a run list (at most 1,000 items). `position`: the feed position of the page's snapshot (one per page, not
 * per row); read the feed from it after the list and no event is missed (some may be read twice).
 * `nextPage` is absent on the last page. */
export interface RunPage {
  readonly items: readonly RunSummary[];
  readonly nextPage?: PageCursor | undefined;
  readonly position: FeedPosition;
}
/** The run that an idempotency key names, not ended. */
export interface KeyedRunOpen<R> {
  readonly kind: "OPEN";
  readonly run: R;
  /** The text form: `OPEN`. */
  readonly text: string;
}
/** The run that an idempotency key names, ended with `end`. */
export interface KeyedRunEnded<R> {
  readonly kind: "ENDED";
  readonly run: R;
  readonly end: RunEndKind;
  /** The text form: `ENDED` and the end (`ENDED COMPLETED`). */
  readonly text: string;
}
/** The run that an idempotency key names now: open, or ended. */
export type KeyedRun<R> = KeyedRunOpen<R> | KeyedRunEnded<R>;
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
export type ScheduleStateCode = "FIRING" | "PAUSED";
export type ScheduleOwner = "CODE" | "DATA";
export interface ScheduleState {
  readonly state: ScheduleStateCode;
  readonly owner: ScheduleOwner;
  readonly target: string;
  readonly nextFireAt?: Instant | undefined;
}
/** (fire history) A fire time made a run. `skippedBefore`: fire times skipped before it (beyond the catch-up). */
export interface FiredRun {
  readonly kind: "FIRED_RUN";
  readonly fireTime: Instant;
  readonly run: TaskRunId | WorkflowRunId;
  readonly skippedBefore: number;
}
/** Why a fire time made no run: one of eight causes. */
export type FireRefusalCode =
  | "ID_RANGE_CLOSED"
  | "RUN_LIMIT_FULL"
  | "QUEUE_NOT_SERVED_FOR_TASK_MODE"
  | "VALUE_OVER_REGISTERED_LIMIT"
  | "FIRE_TIME_TAKEN_BY_ANOTHER_RUN"
  | "LIMIT_KEY_INVALID"
  | "STORED_INPUT_UNREADABLE"
  | "TARGET_IS_NOT_A_QUEUED_TASK";
/** A fire time made no run, and why. The same type is the feed event payload and the schedule fire history entry. */
export interface FireRefused {
  readonly kind: "FIRE_REFUSED";
  readonly fireTime: Instant;
  readonly code: FireRefusalCode;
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
export type FeedStart = "NOW" | "OLDEST";
export type WorkerStateCode = "LIVE" | "DRAIN_REQUESTED" | "STOPPED" | "DECLARED_DEAD";
/** The child process has no drain clock: it serves, it closes while its occupants finish, or it was killed. */
export interface NoDrainClock {
  readonly kind: "NO_DRAIN_CLOCK";
}
/** The drain clock of a draining child process: it runs since `startedAt`, when an occupant of the child process was
 * first stuck; the worker kills the child process at `deadline` at the latest. */
export interface DrainClockRunning {
  readonly kind: "RUNNING";
  readonly startedAt: Instant;
  readonly deadline: Instant;
}
/** The drain clock of a child process: none, or running. It runs exactly when the state of the child process is
 * `"DRAINING"`. */
export type DrainClock = NoDrainClock | DrainClockRunning;
/** Runtime snapshot of one worker child process. */
export interface ChildProcessFacts {
  readonly pid: number;
  readonly mode: ExecutionKind;
  readonly state: "SERVING" | "CLOSING" | "DRAINING" | "KILLED_EXIT_NOT_SEEN";
  readonly occupants: number;
  /** The number of occupants that are stuck. */
  readonly stuck: number;
  readonly drain: DrainClock;
}
/** Latest typed worker snapshot. `tasksWithoutBody` and `childProcesses` hold up to 64 items each alongside their full
 * counts (`tasksWithoutBodyCount`, `childProcessCount`). */
export interface WorkerFacts {
  readonly kind: "WORKER_FACTS";
  readonly id: WorkerId;
  /** Worker profile name (`null` when the worker runs with no profile). */
  readonly profile: string | null;
  readonly state: WorkerStateCode;
  readonly lastBeatAt: Instant;
  readonly hostname: string;
  readonly pid: number;
  readonly startedAt: Instant;
  readonly snapshotAt: Instant;
  readonly memoryBytes?: number | undefined;
  readonly childrenMemoryBytes?: number | undefined;
  readonly cpuMillicores?: number | undefined;
  readonly childrenCpuMillicores?: number | undefined;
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
  readonly startedAt: Instant;
  readonly lastBeatAt: Instant;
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
  | "ENDING_RUNS"
  /** Reports due work on a queue and execution mode that no live worker serves. */
  | "UNSERVED_ROUTES";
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
  readonly registeredAt: Instant;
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
 * - `5` `SELF_STOPPED_BY_LIVENESS`: worker self-stopped after exceeding `selfStopAfter`.
 * - `6` `MODULE_IMPORT_FAILED`: importing the module of the app raised.
 * - `64` `USAGE_INVALID`: the command line was called wrong (an unknown option, a missing argument); 64 is `EX_USAGE` of `sysexits.h`.
 * - `70` `WORKER_DEFECT`: a defect ended the worker, for example a service loop of it that died. The settings were accepted, and a start of the worker again can repair it; 70 is `EX_SOFTWARE` of `sysexits.h`. */
export type WorkerExitCode =
  | "STOPPED"
  | "CONFIG_INVALID"
  | "WORKER_CONFIG_MISSING"
  | "DEPLOYMENT_PROBLEM"
  | "DATABASE_UNREACHABLE"
  | "SELF_STOPPED_BY_LIVENESS"
  | "MODULE_IMPORT_FAILED"
  | "USAGE_INVALID"
  | "WORKER_DEFECT";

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
/** How a workflow wake-up ended (22 codes). */
export type WakeUpEndCode =
  /** The run waits, and only an event starts its next wake-up. Its deadline can still end it. */
  | "SUSPENDED"
  /** The run waits, and its next wake-up is due at a time: the end of a sleep, of a wait or of a retry delay. */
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
  | "SEAT_DEFECT"
  /** A database call of the wake-up failed for a cause that can clear. The wake-up is due again after a delay that
   * grows with each failure in a row, and nobody is blamed. */
  | "DATABASE_CALL_FAILED";
export interface WakeUpEndedEvent {
  readonly kind: "WAKE_UP_ENDED_EVENT";
  readonly run: WorkflowRunId;
  readonly beganAt: Instant;
  readonly endedAt: Instant;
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
  readonly since: Instant;
}
/** A command that changed no state was applied to workflow run `run` (a `cancel` that only widened the policy of an
 * ending run, or a `moveToVersion`). A command that changes state is a `WorkflowRunStateChangedEvent` or a
 * `TaskRunEndedEvent`. `issuedBy`: the run whose code issued it (absent: an operator). */
export interface CommandAppliedEvent {
  readonly kind: "COMMAND_APPLIED_EVENT";
  readonly run: WorkflowRunId;
  readonly command: WorkflowCommand;
  /** The reason of the command (absent: the command gave none). */
  readonly reason?: string | undefined;
  readonly issuedBy?: WorkflowRunId | TaskRunId | undefined;
}
/** The reason of an end request was erased: the value codec of the app no longer has the key of the run. */
export interface EndRequestReasonErased {
  readonly kind: "END_REQUEST_REASON_ERASED";
}
/** An end request was recorded. `reason`: the text of the request; only `app.history` can give it as
 * `EndRequestReasonErased`. */
export interface EndRequestedEvent {
  readonly kind: "END_REQUESTED_EVENT";
  readonly run: WorkflowRunId;
  readonly windowEndsAt: Instant;
  readonly reason: string | EndRequestReasonErased;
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
/** A shared child process died without a known culprit. Each suspect attempt ended
 * `ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS`; it runs again, alone in an isolated child process, only if its retry policy
 * lists that code. `suspects` is `DroppedByRetention` after the incident record window. */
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
/** The run of a refused held call: the run that the call would have made, or the run that a signal was sent to.
 * `RUNS_OF_BATCH`: the call is a batch, and its runs are in the outcome that held it. `CALL_NOT_READABLE`: the stored
 * signal does not read. */
export type HeldCallRun =
  | { readonly kind: "TASK_RUN"; readonly id: TaskRunId }
  | { readonly kind: "WORKFLOW_RUN"; readonly id: WorkflowRunId }
  | { readonly kind: "RUNS_OF_BATCH" }
  | { readonly kind: "CALL_NOT_READABLE" };
/** The definition that a refused held call names. `WORKFLOW_OF_ANY_VERSION`: a signal, whose run ref does not name the
 * version. `NOT_REGISTERED`: no registered definition has the name (and version). `NOT_NAMED`: the call holds a run ref
 * made from an id. `CALL_NOT_READABLE`: the stored call does not read. */
export type HeldCallDefinition =
  | { readonly kind: "TASK"; readonly name: string }
  | { readonly kind: "WORKFLOW"; readonly name: string; readonly version: number }
  | { readonly kind: "WORKFLOW_OF_ANY_VERSION"; readonly name: string }
  | { readonly kind: "NOT_REGISTERED"; readonly name: string }
  | { readonly kind: "NOT_NAMED" }
  | { readonly kind: "CALL_NOT_READABLE" };
export type HeldCallRefusalCode =
  | "KEY_CONFLICT"
  | "RUN_LIMIT_FULL"
  | "ID_RANGE_CLOSED"
  | "VALUE_ERASED"
  | "RERUN_REFUSED_SOURCE_COMPLETED"
  | "RERUN_REFUSED_SOURCE_NOT_ENDED"
  | "RERUN_SOURCE_IS_CHILD"
  | "RUN_NOT_FOUND"
  | "RUN_DROPPED_BY_RETENTION"
  | "RUN_NOT_FOUND_MAY_STILL_COMMIT"
  | "RUN_OF_ANOTHER_DEFINITION"
  | "RUN_ALREADY_ENDED"
  | "SIGNAL_REFUSED_WORKFLOW_RUN_ENDING"
  | "SIGNAL_BUFFER_FULL"
  | "SIGNAL_DEDUP_KEY_CONFLICT"
  | "KEY_RUN_ENDING"
  | "KEY_RUN_ENDED_INSIDE_WINDOW"
  | "KEY_RUN_ENDED_KEY_KEPT_FOREVER"
  | "RUN_ID_TAKEN"
  | "CALL_NOT_READABLE";
/** A call held by `tx.afterCommit` was refused at its apply. The transaction of the caller committed, and nothing of the
 * call was written. `item`: the refused item of a batch, from 0 (absent: the whole call). `code`: the code of the reason
 * that `app.callAnswer` gives, and for `APPLY_REFUSED` the code of its cause. `RUN_ID_TAKEN` and `CALL_NOT_READABLE` are
 * defects of the stored call. */
export interface HeldCallRefusedEvent {
  readonly kind: "HELD_CALL_REFUSED_EVENT";
  readonly callId: string;
  readonly verb: CallName;
  readonly run: HeldCallRun;
  readonly definition: HeldCallDefinition;
  readonly item?: number | undefined;
  readonly code: HeldCallRefusalCode | DeployCode | InvalidCallCode;
  readonly refusedAt: Instant;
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
export type FeedEvent =
  | TaskRunEvent
  | WorkflowRunEvent
  | ChildProcessIncidentEvent
  | ScheduleFireRefusedEvent
  | HeldCallRefusedEvent;
/** An event with its own `position`: pass it as `after` to resume at the next event. */
export interface EventAtPosition<E> {
  readonly event: E;
  readonly position: FeedPosition;
  readonly at: Instant;
}

// =====================================================================================================================
// Outcomes, one set per verb (the model: `model/outcomes.toml`). Every type parameter has a default, so
// `Sent | NotSent | MaybeSent` takes the outcome of a send of any task.
// =====================================================================================================================

/** The `MAYBE_…` of an unkeyed send, start, signal or rerun: only `app.repeat` repairs it, because it keeps the run id
 * (`MAYBE_APPLIED`, `MAYBE_SCHEDULE_CREATED`, `MAYBE_FIRED` and `MAYBE_SIGNALED_OR_STARTED` are not `Repeatable`). `O`: the
 * outcome that the repeat gives. `toText()` stores it (it holds the input of the call: store it as private data).
 * Each repeatable `MAYBE_…` carries the outcome type of its repeat as a phantom, so one `app.repeat`
 * signature gives the exact outcome of each verb; a keyed `MAYBE_…` (`SAME_CALL_AGAIN`) is not `Repeatable`. */
export interface Repeatable<O> {
  readonly reason: LostReply<"ONLY_AS_REPEAT">;
  toText(): string;
  readonly [repeatOutcome]: O;
}

// ── send, sendKeyed, sendBatch, sendBatchKeyed ───────────────────────────────────────────────────────────────────────

/** The send committed. `alreadySent`: the key named a run of an earlier, equal send; nothing was written. */
export interface Sent<R = AnyTaskRunRef> extends Outcome<"SENT"> {
  readonly run: R;
  readonly alreadySent: boolean;
}
/** Nothing was sent, and nothing will be. */
export interface NotSent<Why extends Reason = NotSentReason> extends Outcome<"NOT_SENT"> {
  readonly reason: Why;
}
/** The `toText` of a `MAYBE_…`: the text of the lost call, to store for a later repair. A `MAYBE_…` whose reason is
 * `OutcomeUnknowable` has none, because no call takes such a text. */
type LostCallText<Why extends MaybeReason> = Why extends LostReply ? () => string : undefined;

/** The send may have committed. `run`: the run that it has if it exists. With `LostReply<"ONLY_AS_REPEAT">` it is
 * `Repeatable`: `app.repeat(it)` repairs it; with `"SAME_CALL_AGAIN"` the same call again repairs it. */
export interface MaybeSent<R = AnyTaskRunRef, Why extends MaybeReason = MaybeReason, Rep = RepeatedSendOutcome<R>>
  extends Outcome<"MAYBE_SENT"> {
  readonly run: R;
  readonly reason: Why;
  readonly toText: LostCallText<Why>;
  readonly [repeatOutcome]: Rep;
}
/** (keyed calls only) The key names a run made from another request. `run` is that run. */
export interface KeyConflict<R = AnyRunRef> extends Outcome<"KEY_CONFLICT"> {
  readonly run: R;
}
/** Every item of the batch committed in one transaction: one `Sent` per item, in input order. */
export interface BatchSent<R = AnyTaskRunRef> extends Outcome<"BATCH_SENT"> {
  readonly answers: readonly Sent<R>[];
}

// ── start, startKeyed, startBatch, startBatchKeyed ───────────────────────────────────────────────────────────────────

/** The start committed. `alreadyStarted`: the key named a run of an earlier, equal start; nothing was written. */
export interface Started<R = AnyWorkflowRunRef> extends Outcome<"STARTED"> {
  readonly run: R;
  readonly alreadyStarted: boolean;
}
/** Nothing was started, and nothing will be. */
export interface NotStarted<Why extends Reason = NotStartedReason> extends Outcome<"NOT_STARTED"> {
  readonly reason: Why;
}
/** The start may have committed. `run`: the run that it has if it exists. */
export interface MaybeStarted<R = AnyWorkflowRunRef, Why extends MaybeReason = MaybeReason, Rep = RepeatedStartOutcome<R>>
  extends Outcome<"MAYBE_STARTED"> {
  readonly run: R;
  readonly reason: Why;
  readonly toText: LostCallText<Why>;
  readonly [repeatOutcome]: Rep;
}
/** Every item of the batch committed in one transaction: one `Started` per item, in input order. */
export interface BatchStarted<R = AnyWorkflowRunRef> extends Outcome<"BATCH_STARTED"> {
  readonly answers: readonly Started<R>[];
}

// ── signal ───────────────────────────────────────────────────────────────────────────────────────────────────────────

/** `DELIVERED`: a waiting step took it. `BUFFERED`: the run keeps it until a wait takes it. `DUPLICATE`: the run holds
 * a signal with this dedup key and payload from an earlier request; this call wrote nothing. */
export type SignalDelivery = "DELIVERED" | "BUFFERED" | "DUPLICATE";
/** A signal committed: `run` took it as `delivery` says. The answer of a signal with no reply type. `buffered`: when
 * `delivery` is `"BUFFERED"`, the number of signals of this name in the buffer of the run. */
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

/** The signal committed. */
export interface Signaled<S = SignalSent> extends Outcome<"SIGNALED"> {
  readonly sent: S;
}
/** The signal was not written. An ended run gives `RunAlreadyEnded`. */
export interface NotSignaled<Why extends Reason = NotSignaledReason> extends Outcome<"NOT_SIGNALED"> {
  readonly reason: Why;
}
/** The signal may have committed. With a dedup key the same call again is safe; with none only `app.repeat`. */
export interface MaybeSignaled<S = SignalSent, Why extends MaybeReason = MaybeReason, Rep = RepeatedSignalOutcome<S>>
  extends Outcome<"MAYBE_SIGNALED"> {
  readonly reason: Why;
  readonly toText: LostCallText<Why>;
  readonly [phantom]?: (sent: S) => S;
  readonly [repeatOutcome]: Rep;
}

// ── signalOrStart ────────────────────────────────────────────────────────────────────────────────────────────────────

/** The key named an open run; the signal went to it. */
export interface SignaledOpenRun<R = AnyWorkflowRunRef, S = SignalSent> extends Outcome<"SIGNALED_OPEN_RUN"> {
  readonly run: R;
  readonly sent: S;
}
/** No open run had the key; a new run started with the key and the signal. */
export interface StartedWithSignal<R = AnyWorkflowRunRef, S = SignalSent> extends Outcome<"STARTED_WITH_SIGNAL"> {
  readonly run: R;
  readonly sent: S;
}
/** Nothing was signaled and nothing was started. */
export interface NotSignaledOrStarted<Why extends Reason = SignalOrStartReason> extends Outcome<"NOT_SIGNALED_OR_STARTED"> {
  readonly reason: Why;
}
/** The call may have committed. `run`: the run that a start would make. After a lost reply (`SAME_CALL_AGAIN`) the same
 * call again is safe: its dedup key stops a second signal, and a signal that was written answers `delivery`
 * `"DUPLICATE"`. */
export interface MaybeSignaledOrStarted<R = AnyWorkflowRunRef, S = SignalSent, Why extends MaybeReason = MaybeReason>
  extends Outcome<"MAYBE_SIGNALED_OR_STARTED"> {
  readonly run: R;
  readonly reason: Why;
  readonly [phantom]?: (sent: S) => S;
}

// ── rerun, rerunKeyed ────────────────────────────────────────────────────────────────────────────────────────────────

/** The rerun committed: `run` is the new run. `alreadyRerun`: the key named an earlier, equal rerun. */
export interface Rerun<R = AnyRunRef> extends Outcome<"RERUN"> {
  readonly run: R;
  readonly alreadyRerun: boolean;
}
/** No rerun was made. */
export interface NotRerun<Why extends Reason = NotRerunReason> extends Outcome<"NOT_RERUN"> {
  readonly reason: Why;
}
/** The rerun may have committed. `run`: the new run if it exists. */
export interface MaybeRerun<R = AnyRunRef, Why extends MaybeReason = MaybeReason, Rep = RepeatedRerunOutcome<R>>
  extends Outcome<"MAYBE_RERUN"> {
  readonly run: R;
  readonly reason: Why;
  readonly toText: LostCallText<Why>;
  readonly [repeatOutcome]: Rep;
}

// ── caller transactions: written with the transaction, or held and applied after its commit ─────────────────────────

/** (caller transaction) The send is written in the transaction; the run exists if and only if it commits. */
export interface SentOnCommit<R = AnyTaskRunRef> extends Outcome<"SENT_ON_COMMIT"> {
  readonly run: R;
}
/** (caller transaction) The batch is written in the transaction; the runs exist if and only if it commits. */
export interface BatchSentOnCommit<R = AnyTaskRunRef> extends Outcome<"BATCH_SENT_ON_COMMIT"> {
  readonly runs: readonly R[];
}
/** (caller transaction) The start is written in the transaction; the run exists if and only if it commits. */
export interface StartedOnCommit<R = AnyWorkflowRunRef> extends Outcome<"STARTED_ON_COMMIT"> {
  readonly run: R;
}
/** (caller transaction) The batch is written in the transaction; the runs exist if and only if it commits. */
export interface BatchStartedOnCommit<R = AnyWorkflowRunRef> extends Outcome<"BATCH_STARTED_ON_COMMIT"> {
  readonly runs: readonly R[];
}
/** (caller transaction) The rerun is written in the transaction; the run exists if and only if it commits. */
export interface RerunOnCommit<R = AnyRunRef> extends Outcome<"RERUN_ON_COMMIT"> {
  readonly run: R;
}

/** A call held in a caller transaction (or written to the outbox of an app database): one type per held verb, told
 * apart by `kind`. horsies applies it after the commit; `app.callAnswer(it)` reads the answer of the apply, and only
 * the answers of its own verb. `toText()` stores it; `DeferredCall.parse(text)` reads it back as the closed union
 * `DeferredCall`, with its values left encoded. Only horsies makes one. */
interface DeferredCallOf<K extends string, R> {
  readonly kind: K;
  /** The id of the held call. A `HeldCallRefusedEvent` of the call has the same id. */
  readonly id: string;
  toText(): string;
  readonly [phantom]?: (run: R) => R;
}
/** A held send with no key (a send on an app database). */
export interface DeferredSend<R = AnyTaskRunRef> extends DeferredCallOf<"SEND", R> {}
/** A held keyed send. */
export interface DeferredSendKeyed<R = AnyTaskRunRef> extends DeferredCallOf<"SEND_KEYED", R> {}
/** A held send batch with no keys (a batch on an app database). */
export interface DeferredSendBatch<R = AnyTaskRunRef> extends DeferredCallOf<"SEND_BATCH", R> {}
/** A held keyed send batch. */
export interface DeferredSendBatchKeyed<R = AnyTaskRunRef> extends DeferredCallOf<"SEND_BATCH_KEYED", R> {}
/** A held start with no key. */
export interface DeferredStart<R = AnyWorkflowRunRef> extends DeferredCallOf<"START", R> {}
/** A held keyed start. */
export interface DeferredStartKeyed<R = AnyWorkflowRunRef> extends DeferredCallOf<"START_KEYED", R> {}
/** A held start batch with no keys. */
export interface DeferredStartBatch<R = AnyWorkflowRunRef> extends DeferredCallOf<"START_BATCH", R> {}
/** A held keyed start batch. */
export interface DeferredStartBatchKeyed<R = AnyWorkflowRunRef> extends DeferredCallOf<"START_BATCH_KEYED", R> {}
/** A held signal. `S`: what the signal answers when it is applied (`SignalSent`, or `SignalAwaitingReply<R>`). */
export interface DeferredSignal<S = SignalSent> extends DeferredCallOf<"SIGNAL", S> {}
/** A held signal-or-start. `R`: the run ref of the workflow; `S`: what the signal answers. */
export interface DeferredSignalOrStart<R = AnyWorkflowRunRef, S = SignalSent>
  extends DeferredCallOf<"SIGNAL_OR_START", readonly [R, S]> {}
/** A held rerun with no key (a rerun on an app database). */
export interface DeferredRerun<R = AnyRunRef> extends DeferredCallOf<"RERUN", R> {}
/** A held keyed rerun. */
export interface DeferredRerunKeyed<R = AnyRunRef> extends DeferredCallOf<"RERUN_KEYED", R> {}

type EncodedTaskRunRef = TaskRunRef<EncodedValue, EncodedValue, EncodedError>;
/** A stored held call read back by `DeferredCall.parse`, with its values left encoded: the closed union of the held
 * verbs. Switch on `kind`; `app.callAnswer` takes one verb, so narrow first. A rerun is one variant per
 * verb (its run is a task-run ref or a workflow-run ref), so there are twelve kinds; the Rust client splits them by
 * the form of the source run. */
export type DeferredCall =
  | DeferredSend<EncodedTaskRunRef>
  | DeferredSendKeyed<EncodedTaskRunRef>
  | DeferredSendBatch<EncodedTaskRunRef>
  | DeferredSendBatchKeyed<EncodedTaskRunRef>
  | DeferredStart<EncodedWorkflowRunRef>
  | DeferredStartKeyed<EncodedWorkflowRunRef>
  | DeferredStartBatch<EncodedWorkflowRunRef>
  | DeferredStartBatchKeyed<EncodedWorkflowRunRef>
  | DeferredSignal<SignalSent>
  | DeferredSignalOrStart<EncodedWorkflowRunRef, SignalSent>
  | DeferredRerun<EncodedTaskRunRef | EncodedWorkflowRunRef>
  | DeferredRerunKeyed<EncodedTaskRunRef | EncodedWorkflowRunRef>;
export declare const DeferredCall: {
  parse(text: string): Ok<DeferredCall> | Err<InvalidCall<ParseDeferredInvalid>>;
};

/** (caller transaction) The send is held; after the commit horsies applies it. `run`: its pre-assigned run. `C`: the
 * deferred call of the form (`DeferredSend`, or `DeferredSendKeyed` for a keyed send). */
export interface SendHeld<
  R = AnyTaskRunRef,
  C extends DeferredSend<R> | DeferredSendKeyed<R> = DeferredSend<R> | DeferredSendKeyed<R>,
> extends Outcome<"SEND_HELD"> {
  readonly run: R;
  readonly call: C;
}
/** (caller transaction) The start is held; after the commit horsies applies it. `run`: its pre-assigned run. */
export interface StartHeld<
  R = AnyWorkflowRunRef,
  C extends DeferredStart<R> | DeferredStartKeyed<R> = DeferredStart<R> | DeferredStartKeyed<R>,
> extends Outcome<"START_HELD"> {
  readonly run: R;
  readonly call: C;
}
/** (caller transaction) The batch is held; after the commit horsies applies it. `runs`: the pre-assigned runs. */
export interface SendBatchHeld<
  R = AnyTaskRunRef,
  C extends DeferredSendBatch<R> | DeferredSendBatchKeyed<R> = DeferredSendBatch<R> | DeferredSendBatchKeyed<R>,
> extends Outcome<"SEND_BATCH_HELD"> {
  readonly runs: readonly R[];
  readonly call: C;
}
/** (caller transaction) The start batch is held; after the commit horsies applies it. */
export interface StartBatchHeld<
  R = AnyWorkflowRunRef,
  C extends DeferredStartBatch<R> | DeferredStartBatchKeyed<R> = DeferredStartBatch<R> | DeferredStartBatchKeyed<R>,
> extends Outcome<"START_BATCH_HELD"> {
  readonly runs: readonly R[];
  readonly call: C;
}
/** (caller transaction) The signal is held; after the commit horsies applies it and finds its run then. */
export interface SignalHeld<S = SignalSent> extends Outcome<"SIGNAL_HELD"> {
  readonly call: DeferredSignal<S>;
}
/** (caller transaction) The signal-or-start is held. `run`: the pre-assigned run of a start. */
export interface SignalOrStartHeld<R = AnyWorkflowRunRef, S = SignalSent> extends Outcome<"SIGNAL_OR_START_HELD"> {
  readonly run: R;
  readonly call: DeferredSignalOrStart<R, S>;
}
/** (caller transaction) The rerun is held. `run`: its pre-assigned run. `C`: `DeferredRerun`, or `DeferredRerunKeyed`
 * for a keyed rerun. */
export interface RerunHeld<
  R = AnyRunRef,
  C extends DeferredRerun<R> | DeferredRerunKeyed<R> = DeferredRerun<R> | DeferredRerunKeyed<R>,
> extends Outcome<"RERUN_HELD"> {
  readonly run: R;
  readonly call: C;
}

/** (`callAnswer`) No record yet, and its id window is open: the caller transaction may still be open. */
export interface CallNotCommittedYet extends Outcome<"CALL_NOT_COMMITTED_YET"> {}
/** (`callAnswer`) The caller transaction committed; horsies has not applied the held call yet. */
export interface CallNotYetApplied extends Outcome<"CALL_NOT_YET_APPLIED"> {}
/** (`callAnswer`) The caller transaction rolled back, or a failover lost it before it reached the new primary; the held
 * call never applies. */
export interface CallNotCommitted extends Outcome<"CALL_NOT_COMMITTED"> {}

// ── app.inTransaction (TypeScript only: horsies owns BEGIN and COMMIT) ───────────────────────────────────────────────

/** The transaction committed. `value`: what the body returned. Every `…_ON_COMMIT` and `…_HELD` outcome of the body
 * now holds. */
export interface Committed<T> extends Outcome<"COMMITTED"> {
  readonly value: T;
}
/** A horsies call or a statement of the body failed, so PostgreSQL turned the `COMMIT` into a rollback. Nothing of the
 * transaction is stored. `value`: what the body returned (for example the reply that names the failure). */
export interface RolledBack<T> extends Outcome<"ROLLED_BACK"> {
  readonly value: T;
}
/** The `BEGIN` or the `COMMIT` failed, and nothing is stored. The same transaction later can work. */
export interface NotCommitted extends Outcome<"NOT_COMMITTED"> {
  readonly reason: TransientError<TxBeginCommitTransient>;
}
/** The reply of the `COMMIT` was lost: the transaction may have committed. Reconcile by `reason.runIds`, the runs that
 * the transaction wrote or held. */
export interface MaybeCommitted<T> extends Outcome<"MAYBE_COMMITTED"> {
  readonly reason: OutcomeUnknowable;
  readonly value: T;
}
/** The outcome of `app.inTransaction` (horsies owns `BEGIN` and `COMMIT` in TypeScript, because node-pg has no
 * transaction scope): a write of three facts, plus `ROLLED_BACK`. */
export type TransactionOutcome<T> = Committed<T> | RolledBack<T> | NotCommitted | MaybeCommitted<T>;

// ── commands ─────────────────────────────────────────────────────────────────────────────────────────────────────────

/** The command changed the state of its target. */
export interface Applied extends Outcome<"APPLIED"> {
  readonly appliedAt: Instant;
}
/** The target was already in the state that the command asks for. Nothing was written. */
export interface AlreadyInTargetState extends Outcome<"ALREADY_IN_TARGET_STATE"> {}
/** The command was not applied. */
export interface NotApplied<Why extends Reason = NotAppliedReason> extends Outcome<"NOT_APPLIED"> {
  readonly reason: Why;
}
/** The command may have been applied (`retry` is `"SAME_CALL_READS_THE_STATE"`). `app.repeat` does not take it. A command
 * sets a state, so the same command again is safe: after an applied first command it finds the state set and answers so
 * (`ALREADY_IN_TARGET_STATE`, or the refusal of that state: `RUN_ALREADY_ENDED` after a cancel or a fail ended the run,
 * `COMMAND_NOT_ALLOWED_IN_STATE` while a failed run ends, `NOT_QUARANTINED` after an unblock, `SCHEDULE_WAS_REMOVED`
 * after a remove; `EARLIER_END_REQUEST_KEPT` for `requestEnd`; the same `VERSION_MOVE_RECORDED` or `MAX_OPEN_CHANGED`;
 * `APPLIED` again for a schedule change, which writes the same values); after a first command that wrote nothing it
 * applies now. */
export interface MaybeApplied extends Outcome<"MAYBE_APPLIED"> {
  readonly reason: LostReplyReadsTheState;
}
/** (`requestEnd`) The end request is recorded; a run still open at `windowEndsAt` ends cancelled
 * (`END_WINDOW_PASSED`). */
export interface EndRequestRecorded extends Outcome<"END_REQUEST_RECORDED"> {
  readonly windowEndsAt: Instant;
}
/** (`requestEnd`) An earlier end request of the run stays in effect, with its window. */
export interface EarlierEndRequestKept extends Outcome<"EARLIER_END_REQUEST_KEPT"> {
  readonly windowEndsAt: Instant;
}
/** (`moveToVersion`) The move is recorded; the next wake-up of the run replays it on `version` (a refused replay
 * leaves the run as it was). */
export interface VersionMoveRecorded extends Outcome<"VERSION_MOVE_RECORDED"> {
  readonly version: number;
}
/** (`limits.setMaxOpen`) The live bound changed. `holdersAbove`: runs that hold places above the new bound; they keep
 * them until they end. */
export interface MaxOpenChanged extends Outcome<"MAX_OPEN_CHANGED"> {
  readonly maxOpen: number;
  readonly holdersAbove: number;
}

// ── schedules ────────────────────────────────────────────────────────────────────────────────────────────────────────

/** The data schedule `name` was created; `firstFireAt` is its first fire time. */
export interface ScheduleCreated extends Outcome<"SCHEDULE_CREATED"> {
  readonly name: string;
  readonly firstFireAt: Instant;
}
/** A data schedule with this name and this definition exists; nothing was written. `nextFireAt` is its next fire time;
 * absent while the schedule is paused. */
export interface ScheduleAlreadyCreated extends Outcome<"SCHEDULE_ALREADY_CREATED"> {
  readonly name: string;
  readonly nextFireAt?: Instant | undefined;
}
/** A schedule with this name exists and has another definition, or the code owns it; nothing was written. A name names
 * one schedule. */
export interface ScheduleNameTaken extends Outcome<"SCHEDULE_NAME_TAKEN"> {}
/** No schedule was created. */
export interface ScheduleNotCreated<Why extends Reason = ScheduleCreateReason> extends Outcome<"SCHEDULE_NOT_CREATED"> {
  readonly reason: Why;
}
/** The create may have committed (`retry` is `"SAME_CALL_READS_THE_STATE"`). `app.repeat` does not take it. The same call
 * again is safe: it answers `SCHEDULE_ALREADY_CREATED` when the first create committed, and `SCHEDULE_CREATED` when it did
 * not. */
export interface MaybeScheduleCreated extends Outcome<"MAYBE_SCHEDULE_CREATED"> {
  readonly reason: LostReplyReadsTheState;
}
/** The fire time made a run. `run` is the typed ref of the schedule's target; `skippedBefore`: fire times skipped
 * before it (beyond the catch-up). */
export interface Fired extends Outcome<"FIRED"> {
  readonly fireTime: Instant;
  readonly run: AnyRunRef;
  readonly skippedBefore: number;
}
/** The fire time had fired already (by the scheduler or by an earlier fire by hand); `run` is its typed ref. */
export interface AlreadyFired extends Outcome<"ALREADY_FIRED"> {
  readonly fireTime: Instant;
  readonly run: AnyRunRef;
}
/** The fire time made no run. */
export interface NotFired<Why extends Reason = ScheduleFireReason> extends Outcome<"NOT_FIRED"> {
  readonly reason: Why;
}
/** The fire may have committed (`retry` is `"SAME_CALL_READS_THE_STATE"`). `app.repeat` does not take it. The same call
 * again is safe: the schedule name and the fire time fix the id of the run, so it answers `ALREADY_FIRED` with that run when
 * the first fire committed, and `FIRED` when it did not. After a change of the input or the target of the schedule, a
 * fired time answers `NOT_FIRED` (`FIRE_TIME_TAKEN_BY_ANOTHER_RUN`) with that run. */
export interface MaybeFired extends Outcome<"MAYBE_FIRED"> {
  readonly reason: LostReplyReadsTheState;
}

// ── the feed ─────────────────────────────────────────────────────────────────────────────────────────────────────────

/** The feed reader is registered at `position`. */
export interface ReaderRegistered extends Outcome<"READER_REGISTERED"> {
  readonly position: FeedPosition;
}
/** A reader had this name already; its position stays. */
export interface ReaderAlreadyRegistered extends Outcome<"READER_ALREADY_REGISTERED"> {
  readonly position: FeedPosition;
}
/** The reader was not registered. */
export interface ReaderNotRegistered<Why extends Reason = FeedRegisterReason> extends Outcome<"READER_NOT_REGISTERED"> {
  readonly reason: Why;
}
/** The register may have committed. The same call again is safe. */
export interface MaybeReaderRegistered extends Outcome<"MAYBE_READER_REGISTERED"> {
  readonly reason: LostReply<"SAME_CALL_AGAIN">;
}
/** The feed reader was removed. */
export interface ReaderRemoved extends Outcome<"READER_REMOVED"> {}
/** No reader had this name. */
export interface ReaderAlreadyAbsent extends Outcome<"READER_ALREADY_ABSENT"> {}
/** The reader was not removed. */
export interface ReaderNotRemoved<Why extends Reason = FeedUnregisterReason> extends Outcome<"READER_NOT_REMOVED"> {
  readonly reason: Why;
}
/** The remove may have committed. The same call again is safe. */
export interface MaybeReaderRemoved extends Outcome<"MAYBE_READER_REMOVED"> {
  readonly reason: LostReply<"SAME_CALL_AGAIN">;
}
/** An event with its own `position`: pass it as `after` to resume at the next event. */
export interface EventAtPosition<E> {
  readonly event: E;
  readonly position: FeedPosition;
  readonly at: Instant;
}
/** Events after the position of the reader, in feed order (1 to 1,000 per read). `lastPosition`: the position of the
 * last event. */
export interface FeedWindow extends Outcome<"FEED_WINDOW"> {
  readonly events: readonly EventAtPosition<FeedEvent>[];
  readonly lastPosition: FeedPosition;
}
/** No event came within `maxWait`. */
export interface FeedEmpty extends Outcome<"FEED_EMPTY"> {
  readonly position: FeedPosition;
}
/** `feed.read` acknowledges `after`; its reply was lost, so the acknowledgment may have happened and no events came
 * back. The same call again is safe. */
export interface MaybeAcknowledged extends Outcome<"MAYBE_ACKNOWLEDGED"> {
  readonly reason: LostReply<"SAME_CALL_AGAIN">;
}

// ── steps, runs and waits ────────────────────────────────────────────────────────────────────────────────────────────

/** The step or the run completed with its value. */
export interface Completed<T = unknown> extends Outcome<"COMPLETED"> {
  readonly value: T;
}
/** The step or the run ended with no output and with no declared error. Returning it from a body ends the body as
 * failed (`FAILED_OUTCOME_RETURNED`), with this call as the cause. */
export interface NotCompleted<Why extends RunEndReason = RunEndReason> extends Outcome<"NOT_COMPLETED"> {
  readonly reason: Why;
}
/** A graph node that had not ended when a task read its outcome. A member of an any-of join that the join left unended
 * is read this way: the task runs without waiting for the member. `node` names it. */
export interface NodeNotEnded extends Outcome<"NODE_NOT_ENDED"> {
  readonly node: string;
}
/** `maxWait` passed (or was zero) and the run is still open. `state`: the state of the run then. */
export interface StillOpen<S extends TaskRunStateCode | WorkflowRunStateCode = TaskRunStateCode | WorkflowRunStateCode>
  extends Outcome<"STILL_OPEN"> {
  readonly state: S;
}
/** The read or the wait could not read. */
export interface NotRead<Why extends Reason = Reason> extends Outcome<"NOT_READ"> {
  readonly reason: Why;
}
/** The run replied to the signal with `value`. */
export interface Replied<V> extends Outcome<"REPLIED"> {
  readonly value: V;
}
/** `SIGNAL_NOT_CONSUMED`: the run ended before a wait took the signal. `CONSUMED_WITH_NO_REPLY`: a wait took it, and
 * the run ended with no reply. */
export type ReplyNotComingCause = "SIGNAL_NOT_CONSUMED" | "CONSUMED_WITH_NO_REPLY";
/** No reply can come: the run ended. */
export interface ReplyNotComing extends Outcome<"REPLY_NOT_COMING"> {
  readonly cause: ReplyNotComingCause;
  readonly receiverEnd: RunEndKind;
}

// ── reads ────────────────────────────────────────────────────────────────────────────────────────────────────────────

/** The read found its value (a state, an input, a page, a report). One name for every read that finds a value. */
export interface Found<V> extends Outcome<"FOUND"> {
  readonly value: V;
}
/** The latest value that the run published under this name. */
export interface Published<V> extends Outcome<"PUBLISHED"> {
  readonly value: V;
}
/** The run has not published a value under this name yet. A fact, not a failure. */
export interface NotPublishedYet extends Outcome<"NOT_PUBLISHED_YET"> {}
/** (`runForKey`) No run holds this key: it was never used, or its keep window passed. */
export interface NoRunForKey extends Outcome<"NO_RUN_FOR_KEY"> {}
/** (`endHooks`) The run or the step has not ended, so its end hooks have not started. */
export interface SubjectNotEnded extends Outcome<"SUBJECT_NOT_ENDED"> {}
/** A change wait saw `value` at `token`. `skipped`: the changes between `after` and `token`. */
export interface Seen<V> extends Outcome<"SEEN"> {
  readonly value: V;
  readonly token: ChangeToken;
  readonly skipped: number;
}
/** (`waitChange`) `maxWait` passed with no newer state. */
export interface NoChangeYet<S extends WorkflowRunStateCode = WorkflowRunStateCode> extends Outcome<"NO_CHANGE_YET"> {
  readonly state: S;
}
/** (`waitPublished`) The run ended, and it published no value after the given token (or none, with no token). An ended
 * run cannot publish, so no later wait finds one. */
export interface NoMoreValues extends Outcome<"NO_MORE_VALUES"> {
  readonly end: RunEndKind;
}
/** (`waitPublished`) `maxWait` passed on an open run with no newer value. `state` is the state of the run then. */
export interface NoNewValueYet<S extends TaskRunStateCode | WorkflowRunStateCode = TaskRunStateCode | WorkflowRunStateCode>
  extends Outcome<"NO_NEW_VALUE_YET"> {
  readonly state: S;
}
/** (`waitOutput`) Chunks of live output of attempt `attempt` after the position (at most 1,000 chunks and 4 MiB per
 * read). */
export interface OutputRead extends Outcome<"OUTPUT_READ"> {
  readonly attempt: number;
  readonly chunks: readonly OutputChunk[];
}
/** (`waitOutput`) The output of the attempt of `position` reached the output limit of its task, and every stored chunk
 * was read. Nothing more of this attempt comes. A read after `position` waits for the next attempt or the end of the
 * run. */
export interface OutputCut extends Outcome<"OUTPUT_CUT"> {
  readonly position: OutputPosition;
}
/** (`waitOutput`) The task run ended and every chunk after the position was read. */
export interface OutputDone extends Outcome<"OUTPUT_DONE"> {
  readonly end: RunEndKind;
}
/** (`waitOutput`) `maxWait` passed with no new chunk. */
export interface NoOutputYet extends Outcome<"NO_OUTPUT_YET"> {
  readonly state: TaskRunStateCode;
}
/** (`ChangeOf.end`) The run ended with a value over the recorded-value limit; read it outside with `app.wait`. */
export interface RunEndedValueTooLarge extends Outcome<"RUN_ENDED_VALUE_TOO_LARGE"> {
  readonly end: RunEndKind;
}

// ── ops.replayTest, ops.checkLive ────────────────────────────────────────────────────────────────────────────────────

/** Open runs of one version that this build would quarantine at the same first difference. `runs`: a sample of up to
 * 100 run ids; `total`: the full count. */
export interface ReplayQuarantineGroup {
  readonly workflowName: string;
  readonly workflowVersion: number;
  readonly firstDifference: string;
  readonly runs: readonly WorkflowRunId[];
  readonly total: number;
}
export type ReplayCouldNotTestReason =
  /** This build has no code for the version of the run. */
  | "NO_BODY_IN_THIS_BUILD"
  /** Reading the recorded steps of the run failed. */
  | "READ_FAILED"
  /** The run ended while the replay ran. */
  | "RUN_ENDED_DURING_TEST"
  /** The body called `new_segment` and the call was refused during the replay (open steps remain, or the carried value is too large or does not encode). */
  | "BODY_NEW_SEGMENT_REFUSED"
  /** The body returned a declared workflow failure during the replay. */
  | "BODY_WORKFLOW_FAILED"
  /** The body called a context method with an argument that the call refuses. */
  | "BODY_CALL_INVALID"
  /** The body made a recorded call that the next wake-up makes again. */
  | "BODY_CALL_DEFERRED"
  /** A recorded step of the run could not be decoded. */
  | "RECORD_UNREADABLE";
/** (`ReplayCouldNotTestGroup.step`) The replay stopped before it reached any step. */
export interface NoStepReached {
  readonly kind: "NO_STEP_REACHED";
}
/** Open runs of one version that stopped at the same 1-based `step` for the same `reason`. */
export interface ReplayCouldNotTestGroup {
  readonly workflowName: string;
  readonly workflowVersion: number;
  readonly step: number | NoStepReached;
  readonly reason: ReplayCouldNotTestReason;
  readonly runs: readonly WorkflowRunId[];
  readonly total: number;
}
/** `tested`: runs replayed. `notTested`: open runs above `maxRuns`. `couldNotTest`: runs within `maxRuns` that could not
 * be replayed. */
export interface ReplayReport {
  readonly tested: number;
  readonly notTested: number;
  readonly couldNotTest: readonly ReplayCouldNotTestGroup[];
}
/** Every open run replays on this build with no problem. */
export interface ReplayClean extends Outcome<"REPLAY_CLEAN"> {
  readonly report: ReplayReport;
}
/** This build would quarantine open runs (`groups`). It wins over `REPLAY_INCOMPLETE` when both hold. `report` holds
 * the counts of the test. */
export interface ReplayFoundProblems extends Outcome<"REPLAY_FOUND_PROBLEMS"> {
  readonly groups: readonly [ReplayQuarantineGroup, ...ReplayQuarantineGroup[]];
  readonly report: ReplayReport;
}
/** No problem found, but some runs could not be tested or were above `maxRuns`. */
export interface ReplayIncomplete extends Outcome<"REPLAY_INCOMPLETE"> {
  readonly report: ReplayReport;
}
/** The replay test did not run. */
export interface NotTested<Why extends Reason = ReplayTestReason> extends Outcome<"NOT_TESTED"> {
  readonly reason: Why;
}
/** The live check found no problem. `installation` is the installation id line of the database.
 * `shortSamples` lists the samples of stored values that the check could not fill in its time; they are no finding. */
export interface LiveCheckPassed extends Outcome<"LIVE_CHECK_PASSED"> {
  readonly installation: string;
  readonly shortSamples: readonly ShortSample[];
}
/** The live check found something. `problems` block a start, and `findings` do not; at least one of the two lists has
 * an entry. `installation` is the installation id line of the database.
 * `shortSamples` lists the samples of stored values that the check could not fill in its time; they are no finding. */
export interface LiveCheckReport extends Outcome<"LIVE_CHECK_REPORT"> {
  readonly problems: readonly ConfigProblem[];
  readonly findings: readonly ConfigProblem[];
  readonly installation: string;
  readonly shortSamples: readonly ShortSample[];
}
/** A sample of stored values that the live check could not fill: it stopped the read of the table at its time bound,
 * before the oldest row. It judged the newest values only. `valuesOf` names a task, a workflow version, a step, or the
 * value codec. `judged` of `wanted` values were judged, after `rowsRead` rows of the table. */
export interface ShortSample {
  readonly valuesOf: string;
  readonly judged: number;
  readonly wanted: number;
  readonly rowsRead: number;
}
/** The live check did not run. */
export interface NotChecked<Why extends Reason = CheckLiveReason> extends Outcome<"NOT_CHECKED"> {
  readonly reason: Why;
}
/** The call created the outbox table and its queue index in the separate app database. */
export interface OutboxInstalled extends Outcome<"OUTBOX_INSTALLED"> {}
/** The outbox table and its queue index were already those of this build; the call wrote nothing. */
export interface OutboxAlreadyCurrent extends Outcome<"OUTBOX_ALREADY_CURRENT"> {}
/** Nothing was installed, and the app database is unchanged. */
export interface OutboxNotInstalled<Why extends Reason = OutboxInstallReason> extends Outcome<"OUTBOX_NOT_INSTALLED"> {
  readonly reason: Why;
}

// ── attempt.stopRequest ──────────────────────────────────────────────────────────────────────────────────────────────

/** A stop request reached this attempt. */
export interface StopRequested extends Outcome<"STOP_REQUESTED"> {
  readonly cause: StopCause;
  readonly requestedAt: Instant;
}
/** No stop request reached this attempt. */
export interface NoStopRequest extends Outcome<"NO_STOP_REQUEST"> {}

// =====================================================================================================================
// The exact reason set and outcome union of each call (the model: `model/calls-*.toml`). The coded classes take the
// code sets of their profile (the generated aliases at the end of this file).
// =====================================================================================================================

/** The target run cannot be read: it never committed, retention dropped it, it may still commit, or it is a run of
 * another definition. */
export type TargetNotReadable = RunNotFound | RunDroppedByRetention | RunNotFoundMayStillCommit | RunOfAnotherDefinition;

// ── send ─────────────────────────────────────────────────────────────────────────────────────────────────────────────

export type SendReason = RunLimitFull | SendFaults;
export type SendKeyedReason = RunLimitFull | SendKeyedFaults;
export type SendBatchReason = BatchItemRefused | BatchItemRunLimitFull | SendBatchFaults;
export type SendBatchKeyedReason = BatchItemRefused | BatchItemKeyConflict | BatchItemRunLimitFull | SendBatchKeyedFaults;
export type RepeatSendReason = RepeatRefusedFirstCallNotCommitted | RunLimitFull | RepeatSendFaults;
export type RepeatSendBatchReason =
  | RepeatRefusedFirstCallNotCommitted
  | BatchItemRefused
  | BatchItemRunLimitFull
  | RepeatSendBatchFaults;
/** `ctx.send` of a durable body: a recorded call answers no passing fault and no lost reply. */
export type RecordedSendReason = RunLimitFull | RecordedSendFaults;
export type RecordedSendKeyedReason = RunLimitFull | RecordedSendKeyedFaults;
export type TransactionSendReason = TxSendTransactionFailure | TxSendFaults;
export type TransactionSendKeyedReason = TxSendKeyedTransactionFailure | TxSendKeyedFaults;
export type TransactionSendBatchReason = BatchItemRefused | TxSendBatchTransactionFailure | TxSendBatchFaults;
export type TransactionSendBatchKeyedReason = BatchItemRefused | TxSendBatchKeyedTransactionFailure | TxSendBatchKeyedFaults;
export type OutboxSendReason = OutboxCallTransactionFailure | OutboxCallFaults;
export type OutboxSendBatchReason = BatchItemRefused | OutboxCallTransactionFailure | OutboxCallFaults;
/** The reasons of a held call that horsies applied after the commit. */
export type HeldSendReason = RunLimitFull | IdRangeClosed | ValueErased | ApplyRefused<ApplyRefusedFaults>;
export type HeldSendBatchReason = BatchItemRunLimitFull | IdRangeClosed | ValueErased | ApplyRefused<ApplyRefusedFaults>;
export type HeldSendBatchKeyedReason =
  | BatchItemKeyConflict
  | BatchItemRunLimitFull
  | IdRangeClosed
  | ValueErased
  | ApplyRefused<ApplyRefusedFaults>;
/** Every reason of `NOT_SENT`. */
export type NotSentReason =
  | AttemptLostClaim
  | SendReason
  | SendKeyedReason
  | SendBatchReason
  | SendBatchKeyedReason
  | RepeatSendReason
  | RepeatSendBatchReason
  | RecordedSendReason
  | RecordedSendKeyedReason
  | TransactionSendReason
  | TransactionSendKeyedReason
  | TransactionSendBatchReason
  | TransactionSendBatchKeyedReason
  | OutboxSendReason
  | OutboxSendBatchReason
  | HeldSendReason
  | HeldSendBatchKeyedReason;

/** The runs of a batch whose send may have committed. */
export interface MaybeBatchSent<R = AnyTaskRunRef, Why extends MaybeReason = MaybeReason, Rep = RepeatedSendBatchOutcome<R>>
  extends Outcome<"MAYBE_BATCH_SENT"> {
  readonly runs: readonly R[];
  readonly reason: Why;
  readonly toText: LostCallText<Why>;
  readonly [repeatOutcome]: Rep;
}

export type SendOutcome<R = AnyTaskRunRef> =
  | Sent<R>
  | NotSent<SendReason>
  | MaybeSent<R, LostReply<"ONLY_AS_REPEAT">, RepeatedSendOutcome<R>>;
export type KeyedSendOutcome<R = AnyTaskRunRef> =
  | Sent<R>
  | KeyConflict<R>
  | NotSent<SendKeyedReason>
  | MaybeSent<R, LostReply<"SAME_CALL_AGAIN">, never>;
export type SendBatchOutcome<R = AnyTaskRunRef> =
  | BatchSent<R>
  | NotSent<SendBatchReason>
  | MaybeBatchSent<R, LostReply<"ONLY_AS_REPEAT">, RepeatedSendBatchOutcome<R>>;
export type KeyedSendBatchOutcome<R = AnyTaskRunRef> =
  | BatchSent<R>
  | NotSent<SendBatchKeyedReason>
  | MaybeBatchSent<R, LostReply<"SAME_CALL_AGAIN">, never>;
/** What `app.repeat` gives for a lost send: the first call if it committed, else the same request applied now. */
export type RepeatedSendOutcome<R = AnyTaskRunRef> =
  | Sent<R>
  | NotSent<RepeatSendReason>
  | MaybeSent<R, LostReply<"ONLY_AS_REPEAT">, RepeatedSendOutcome<R>>
  | MaybeSent<R, OutcomeUnknowable, never>;
export type RepeatedSendBatchOutcome<R = AnyTaskRunRef> =
  | BatchSent<R>
  | NotSent<RepeatSendBatchReason>
  | MaybeBatchSent<R, LostReply<"ONLY_AS_REPEAT">, RepeatedSendBatchOutcome<R>>
  | MaybeBatchSent<R, OutcomeUnknowable, never>;
export type RecordedSendOutcome<R = AnyTaskRunRef> = Sent<R> | NotSent<RecordedSendReason>;
export type RecordedKeyedSendOutcome<R = AnyTaskRunRef> = Sent<R> | KeyConflict<R> | NotSent<RecordedSendKeyedReason>;
export type TransactionSendOutcome<R = AnyTaskRunRef> = SentOnCommit<R> | NotSent<TransactionSendReason>;
export type TransactionKeyedSendOutcome<R = AnyTaskRunRef> =
  | SendHeld<R, DeferredSendKeyed<R>>
  | NotSent<TransactionSendKeyedReason>;
export type TransactionSendBatchOutcome<R = AnyTaskRunRef> =
  | BatchSentOnCommit<R>
  | NotSent<TransactionSendBatchReason>;
export type TransactionKeyedSendBatchOutcome<R = AnyTaskRunRef> =
  | SendBatchHeld<R, DeferredSendBatchKeyed<R>>
  | NotSent<TransactionSendBatchKeyedReason>;
export type OutboxSendOutcome<R = AnyTaskRunRef> = SendHeld<R, DeferredSend<R>> | NotSent<OutboxSendReason>;
export type OutboxKeyedSendOutcome<R = AnyTaskRunRef> = SendHeld<R, DeferredSendKeyed<R>> | NotSent<OutboxSendReason>;
export type OutboxSendBatchOutcome<R = AnyTaskRunRef> =
  | SendBatchHeld<R, DeferredSendBatch<R>>
  | NotSent<OutboxSendBatchReason>;
export type OutboxKeyedSendBatchOutcome<R = AnyTaskRunRef> =
  | SendBatchHeld<R, DeferredSendBatchKeyed<R>>
  | NotSent<OutboxSendBatchReason>;
/** What `app.callAnswer` gives for a held send, after the apply. */
export type HeldSendAnswer<R = AnyTaskRunRef> = Sent<R> | NotSent<HeldSendReason> | MaybeSent<R, OutcomeUnknowable, never>;
export type HeldSendKeyedAnswer<R = AnyTaskRunRef> =
  | Sent<R>
  | KeyConflict<R>
  | NotSent<HeldSendReason>
  | MaybeSent<R, OutcomeUnknowable, never>;
export type HeldSendBatchAnswer<R = AnyTaskRunRef> =
  | BatchSent<R>
  | NotSent<HeldSendBatchReason>
  | MaybeBatchSent<R, OutcomeUnknowable, never>;
export type HeldSendBatchKeyedAnswer<R = AnyTaskRunRef> =
  | BatchSent<R>
  | NotSent<HeldSendBatchKeyedReason>
  | MaybeBatchSent<R, OutcomeUnknowable, never>;

// ── start ────────────────────────────────────────────────────────────────────────────────────────────────────────────

export type StartReason = RunLimitFull | StartFaults;
export type StartKeyedReason = RunLimitFull | StartKeyedFaults;
export type StartBatchReason = BatchItemRefused | BatchItemRunLimitFull | StartBatchFaults;
export type StartBatchKeyedReason = BatchItemRefused | BatchItemKeyConflict | BatchItemRunLimitFull | StartBatchKeyedFaults;
export type RepeatStartReason = RepeatRefusedFirstCallNotCommitted | RunLimitFull | RepeatStartFaults;
export type RepeatStartBatchReason =
  | RepeatRefusedFirstCallNotCommitted
  | BatchItemRefused
  | BatchItemRunLimitFull
  | RepeatStartBatchFaults;
/** `ctx.start` takes the codes of a recorded send: a start has the same checks as a send. */
export type RecordedStartReason = RunLimitFull | RecordedSendFaults;
export type RecordedStartKeyedReason = RunLimitFull | RecordedSendKeyedFaults;
export type TransactionStartReason = TxStartTransactionFailure | TxStartFaults;
export type TransactionStartKeyedReason = TxStartKeyedTransactionFailure | TxStartKeyedFaults;
export type TransactionStartBatchReason = BatchItemRefused | TxStartBatchTransactionFailure | TxStartBatchFaults;
export type OutboxStartReason = OutboxCallTransactionFailure | OutboxCallFaults;
export type OutboxStartBatchReason = BatchItemRefused | OutboxCallTransactionFailure | OutboxCallFaults;
export type HeldStartReason = RunLimitFull | IdRangeClosed | ValueErased | ApplyRefused<ApplyRefusedFaults>;
export type HeldStartBatchReason = BatchItemRunLimitFull | IdRangeClosed | ValueErased | ApplyRefused<ApplyRefusedFaults>;
export type HeldStartBatchKeyedReason =
  | BatchItemKeyConflict
  | BatchItemRunLimitFull
  | IdRangeClosed
  | ValueErased
  | ApplyRefused<ApplyRefusedFaults>;
/** Every reason of `NOT_STARTED`. */
export type NotStartedReason =
  | AttemptLostClaim
  | StartReason
  | StartKeyedReason
  | StartBatchReason
  | StartBatchKeyedReason
  | RepeatStartReason
  | RepeatStartBatchReason
  | RecordedStartReason
  | RecordedStartKeyedReason
  | TransactionStartReason
  | TransactionStartKeyedReason
  | TransactionStartBatchReason
  | OutboxStartReason
  | OutboxStartBatchReason
  | HeldStartReason
  | HeldStartBatchKeyedReason;

/** The runs of a batch whose start may have committed. */
export interface MaybeBatchStarted<
  R = AnyWorkflowRunRef,
  Why extends MaybeReason = MaybeReason,
  Rep = RepeatedStartBatchOutcome<R>,
> extends Outcome<"MAYBE_BATCH_STARTED"> {
  readonly runs: readonly R[];
  readonly reason: Why;
  readonly toText: LostCallText<Why>;
  readonly [repeatOutcome]: Rep;
}

export type StartOutcome<R = AnyWorkflowRunRef> =
  | Started<R>
  | NotStarted<StartReason>
  | MaybeStarted<R, LostReply<"ONLY_AS_REPEAT">, RepeatedStartOutcome<R>>;
export type KeyedStartOutcome<R = AnyWorkflowRunRef> =
  | Started<R>
  | KeyConflict<R>
  | NotStarted<StartKeyedReason>
  | MaybeStarted<R, LostReply<"SAME_CALL_AGAIN">, never>;
export type StartBatchOutcome<R = AnyWorkflowRunRef> =
  | BatchStarted<R>
  | NotStarted<StartBatchReason>
  | MaybeBatchStarted<R, LostReply<"ONLY_AS_REPEAT">, RepeatedStartBatchOutcome<R>>;
export type KeyedStartBatchOutcome<R = AnyWorkflowRunRef> =
  | BatchStarted<R>
  | NotStarted<StartBatchKeyedReason>
  | MaybeBatchStarted<R, LostReply<"SAME_CALL_AGAIN">, never>;
export type RepeatedStartOutcome<R = AnyWorkflowRunRef> =
  | Started<R>
  | NotStarted<RepeatStartReason>
  | MaybeStarted<R, LostReply<"ONLY_AS_REPEAT">, RepeatedStartOutcome<R>>
  | MaybeStarted<R, OutcomeUnknowable, never>;
export type RepeatedStartBatchOutcome<R = AnyWorkflowRunRef> =
  | BatchStarted<R>
  | NotStarted<RepeatStartBatchReason>
  | MaybeBatchStarted<R, LostReply<"ONLY_AS_REPEAT">, RepeatedStartBatchOutcome<R>>
  | MaybeBatchStarted<R, OutcomeUnknowable, never>;
export type RecordedStartOutcome<R = AnyWorkflowRunRef> = Started<R> | NotStarted<RecordedStartReason>;
export type RecordedKeyedStartOutcome<R = AnyWorkflowRunRef> =
  | Started<R>
  | KeyConflict<R>
  | NotStarted<RecordedStartKeyedReason>;
export type TransactionStartOutcome<R = AnyWorkflowRunRef> =
  | StartedOnCommit<R>
  | NotStarted<TransactionStartReason>;
export type TransactionKeyedStartOutcome<R = AnyWorkflowRunRef> =
  | StartHeld<R, DeferredStartKeyed<R>>
  | NotStarted<TransactionStartKeyedReason>;
export type TransactionStartBatchOutcome<R = AnyWorkflowRunRef> =
  | BatchStartedOnCommit<R>
  | NotStarted<TransactionStartBatchReason>;
export type TransactionKeyedStartBatchOutcome<R = AnyWorkflowRunRef> =
  | StartBatchHeld<R, DeferredStartBatchKeyed<R>>
  | NotStarted<TransactionStartBatchReason>;
export type OutboxStartOutcome<R = AnyWorkflowRunRef> = StartHeld<R, DeferredStart<R>> | NotStarted<OutboxStartReason>;
export type OutboxKeyedStartOutcome<R = AnyWorkflowRunRef> =
  | StartHeld<R, DeferredStartKeyed<R>>
  | NotStarted<OutboxStartReason>;
export type OutboxStartBatchOutcome<R = AnyWorkflowRunRef> =
  | StartBatchHeld<R, DeferredStartBatch<R>>
  | NotStarted<OutboxStartBatchReason>;
export type OutboxKeyedStartBatchOutcome<R = AnyWorkflowRunRef> =
  | StartBatchHeld<R, DeferredStartBatchKeyed<R>>
  | NotStarted<OutboxStartBatchReason>;
export type HeldStartAnswer<R = AnyWorkflowRunRef> =
  | Started<R>
  | NotStarted<HeldStartReason>
  | MaybeStarted<R, OutcomeUnknowable, never>;
export type HeldStartKeyedAnswer<R = AnyWorkflowRunRef> =
  | Started<R>
  | KeyConflict<R>
  | NotStarted<HeldStartReason>
  | MaybeStarted<R, OutcomeUnknowable, never>;
export type HeldStartBatchAnswer<R = AnyWorkflowRunRef> =
  | BatchStarted<R>
  | NotStarted<HeldStartBatchReason>
  | MaybeBatchStarted<R, OutcomeUnknowable, never>;
export type HeldStartBatchKeyedAnswer<R = AnyWorkflowRunRef> =
  | BatchStarted<R>
  | NotStarted<HeldStartBatchKeyedReason>
  | MaybeBatchStarted<R, OutcomeUnknowable, never>;

// ── signal ───────────────────────────────────────────────────────────────────────────────────────────────────────────

type SignalTargetReason =
  | TargetNotReadable
  | RunAlreadyEnded
  | SignalRefusedWorkflowRunEnding
  | SignalBufferFull
  | SignalDedupKeyConflict;
export type SignalReason = SignalTargetReason | SignalFaults;
export type RepeatSignalReason = RepeatRefusedFirstCallNotCommitted | SignalTargetReason | RepeatSignalFaults;
export type RecordedSignalReason = SignalTargetReason | RecordedSignalFaults;
export type TransactionSignalReason = TxSignalTransactionFailure | TxSignalFaults;
export type OutboxSignalReason = OutboxCallTransactionFailure | OutboxCallFaults;
export type HeldSignalReason = SignalTargetReason | ValueErased | ApplyRefused<ApplyRefusedFaults>;
/** Every reason of `NOT_SIGNALED`. */
export type NotSignaledReason =
  | AttemptLostClaim
  | SignalReason
  | RepeatSignalReason
  | RecordedSignalReason
  | TransactionSignalReason
  | OutboxSignalReason
  | HeldSignalReason;

/** The lost reply of a signal follows its dedup key: with one, the same call again is safe. A key that may be absent
 * gives both values. (The absent key is tested with `keyof`, because a test against `{ dedupKey?: undefined }` fails
 * the weak-type rule for `{ matchKey }`.) */
type SignalLostReply<Opt> = Opt extends { readonly dedupKey: string }
  ? LostReply<"SAME_CALL_AGAIN">
  : "dedupKey" extends keyof Opt
    ? LostReply
    : LostReply<"ONLY_AS_REPEAT">;
/** The repeat outcome of a lost signal: only a signal with no dedup key is repaired by `app.repeat`. */
type SignalRepeat<S, L extends LostReply> = L extends LostReply<"ONLY_AS_REPEAT"> ? RepeatedSignalOutcome<S> : never;

export type SignalOutcome<S = SignalSent, L extends LostReply = LostReply> =
  | Signaled<S>
  | NotSignaled<SignalReason>
  | MaybeSignaled<S, L, SignalRepeat<S, L>>;
export type RepeatedSignalOutcome<S = SignalSent> =
  | Signaled<S>
  | NotSignaled<RepeatSignalReason>
  | MaybeSignaled<S, LostReply<"ONLY_AS_REPEAT">, RepeatedSignalOutcome<S>>
  | MaybeSignaled<S, OutcomeUnknowable, never>;
export type RecordedSignalOutcome<S = SignalSent> = Signaled<S> | NotSignaled<RecordedSignalReason>;
export type TransactionSignalOutcome<S = SignalSent> =
  | SignalHeld<S>
  | NotSignaled<TransactionSignalReason>;
export type OutboxSignalOutcome<S = SignalSent> = SignalHeld<S> | NotSignaled<OutboxSignalReason>;
export type HeldSignalAnswer<S = SignalSent> =
  | Signaled<S>
  | NotSignaled<HeldSignalReason>
  | MaybeSignaled<S, OutcomeUnknowable, never>;

// ── signalOrStart ────────────────────────────────────────────────────────────────────────────────────────────────────

type SignalOrStartTargetReason =
  | KeyRunEnding
  | KeyRunEndedInsideWindow
  | KeyRunEndedKeyKeptForever
  | RunLimitFull
  | SignalBufferFull
  | SignalDedupKeyConflict;
export type SignalOrStartReason = SignalOrStartTargetReason | SignalOrStartFaults;
export type RecordedSignalOrStartReason = SignalOrStartTargetReason | RecordedSignalOrStartFaults;
export type TransactionSignalOrStartReason = TxSignalOrStartTransactionFailure | TxSignalOrStartFaults;
export type OutboxSignalOrStartReason = OutboxCallTransactionFailure | OutboxCallFaults;
export type HeldSignalOrStartReason =
  | SignalOrStartTargetReason
  | IdRangeClosed
  | ValueErased
  | ApplyRefused<ApplyRefusedFaults>;

export type SignalOrStartOutcome<R = AnyWorkflowRunRef, S = SignalSent> =
  | SignaledOpenRun<R, S>
  | StartedWithSignal<R, S>
  | KeyConflict<R>
  | NotSignaledOrStarted<SignalOrStartReason>
  | MaybeSignaledOrStarted<R, S, LostReply<"SAME_CALL_AGAIN">>;
export type RecordedSignalOrStartOutcome<R = AnyWorkflowRunRef, S = SignalSent> =
  | SignaledOpenRun<R, S>
  | StartedWithSignal<R, S>
  | KeyConflict<R>
  | NotSignaledOrStarted<RecordedSignalOrStartReason>;
export type TransactionSignalOrStartOutcome<R = AnyWorkflowRunRef, S = SignalSent> =
  | SignalOrStartHeld<R, S>
  | NotSignaledOrStarted<TransactionSignalOrStartReason>;
export type OutboxSignalOrStartOutcome<R = AnyWorkflowRunRef, S = SignalSent> =
  | SignalOrStartHeld<R, S>
  | NotSignaledOrStarted<OutboxSignalOrStartReason>;
export type HeldSignalOrStartAnswer<R = AnyWorkflowRunRef, S = SignalSent> =
  | SignaledOpenRun<R, S>
  | StartedWithSignal<R, S>
  | KeyConflict<R>
  | NotSignaledOrStarted<HeldSignalOrStartReason>
  | MaybeSignaledOrStarted<R, S, OutcomeUnknowable>;

// ── rerun ────────────────────────────────────────────────────────────────────────────────────────────────────────────

type RerunTaskTargetReason = RerunRefusedSourceCompleted | RerunRefusedSourceNotEnded | RunLimitFull | TargetNotReadable;
type RerunWorkflowTargetReason = RerunTaskTargetReason | RerunSourceIsChild;
export type RerunTaskReason = RerunTaskTargetReason | RerunTaskFaults;
export type RerunTaskKeyedReason = RerunTaskTargetReason | RerunTaskKeyedFaults;
export type RerunWorkflowReason = RerunWorkflowTargetReason | RerunWorkflowFaults;
export type RerunWorkflowKeyedReason = RerunWorkflowTargetReason | RerunWorkflowKeyedFaults;
export type RepeatRerunTaskReason = RepeatRefusedFirstCallNotCommitted | RerunTaskTargetReason | RepeatRerunTaskFaults;
export type RepeatRerunWorkflowReason =
  | RepeatRefusedFirstCallNotCommitted
  | RerunWorkflowTargetReason
  | RepeatRerunWorkflowFaults;
export type TransactionRerunTaskReason =
  | RerunRefusedSourceCompleted
  | RerunRefusedSourceNotEnded
  | TargetNotReadable
  | TxRerunTransactionFailure
  | TxRerunFaults;
export type TransactionRerunWorkflowReason = TransactionRerunTaskReason | RerunSourceIsChild;
export type TransactionRerunKeyedReason =
  | RerunRefusedSourceCompleted
  | RerunRefusedSourceNotEnded
  | RerunSourceIsChild
  | TargetNotReadable
  | TxRerunKeyedTransactionFailure
  | TxRerunKeyedFaults;
export type OutboxRerunReason = OutboxCallTransactionFailure | OutboxCallFaults;
export type HeldRerunReason =
  | RerunRefusedSourceCompleted
  | RerunRefusedSourceNotEnded
  | RerunSourceIsChild
  | RunLimitFull
  | RunNotFound
  | RunDroppedByRetention
  | RunOfAnotherDefinition
  | IdRangeClosed
  | ApplyRefused<ApplyRefusedFaults>;
export type HeldRerunKeyedReason = HeldRerunReason | ValueErased;
/** Every reason of `NOT_RERUN`. */
export type NotRerunReason =
  | RerunTaskReason
  | RerunTaskKeyedReason
  | RerunWorkflowReason
  | RerunWorkflowKeyedReason
  | RepeatRerunTaskReason
  | RepeatRerunWorkflowReason
  | TransactionRerunWorkflowReason
  | TransactionRerunKeyedReason
  | OutboxRerunReason
  | HeldRerunKeyedReason;

export type RerunTaskOutcome<R = AnyTaskRunRef> =
  | Rerun<R>
  | NotRerun<RerunTaskReason>
  | MaybeRerun<R, LostReply<"ONLY_AS_REPEAT">, RepeatedRerunTaskOutcome<R>>;
export type RerunTaskKeyedOutcome<R = AnyTaskRunRef> =
  | Rerun<R>
  | KeyConflict<R>
  | NotRerun<RerunTaskKeyedReason>
  | MaybeRerun<R, LostReply<"SAME_CALL_AGAIN">, never>;
export type RerunWorkflowOutcome<R = AnyWorkflowRunRef> =
  | Rerun<R>
  | NotRerun<RerunWorkflowReason>
  | MaybeRerun<R, LostReply<"ONLY_AS_REPEAT">, RepeatedRerunWorkflowOutcome<R>>;
export type RerunWorkflowKeyedOutcome<R = AnyWorkflowRunRef> =
  | Rerun<R>
  | KeyConflict<R>
  | NotRerun<RerunWorkflowKeyedReason>
  | MaybeRerun<R, LostReply<"SAME_CALL_AGAIN">, never>;
export type RepeatedRerunTaskOutcome<R = AnyTaskRunRef> =
  | Rerun<R>
  | NotRerun<RepeatRerunTaskReason>
  | MaybeRerun<R, LostReply<"ONLY_AS_REPEAT">, RepeatedRerunTaskOutcome<R>>
  | MaybeRerun<R, OutcomeUnknowable, never>;
export type RepeatedRerunWorkflowOutcome<R = AnyWorkflowRunRef> =
  | Rerun<R>
  | NotRerun<RepeatRerunWorkflowReason>
  | MaybeRerun<R, LostReply<"ONLY_AS_REPEAT">, RepeatedRerunWorkflowOutcome<R>>
  | MaybeRerun<R, OutcomeUnknowable, never>;
/** The repeat outcome of a lost rerun of a task run or of a workflow run. */
export type RepeatedRerunOutcome<R = AnyRunRef> =
  | Rerun<R>
  | NotRerun<RepeatRerunTaskReason | RepeatRerunWorkflowReason>
  | MaybeRerun<R, LostReply<"ONLY_AS_REPEAT">, RepeatedRerunOutcome<R>>
  | MaybeRerun<R, OutcomeUnknowable, never>;
export type TransactionRerunTaskOutcome<R = AnyTaskRunRef> = RerunOnCommit<R> | NotRerun<TransactionRerunTaskReason>;
export type TransactionRerunWorkflowOutcome<R = AnyWorkflowRunRef> =
  | RerunOnCommit<R>
  | NotRerun<TransactionRerunWorkflowReason>;
export type TransactionRerunKeyedOutcome<R = AnyRunRef> =
  | RerunHeld<R, DeferredRerunKeyed<R>>
  | NotRerun<TransactionRerunKeyedReason>;
export type OutboxRerunOutcome<R = AnyRunRef> = RerunHeld<R, DeferredRerun<R>> | NotRerun<OutboxRerunReason>;
export type OutboxRerunKeyedOutcome<R = AnyRunRef> = RerunHeld<R, DeferredRerunKeyed<R>> | NotRerun<OutboxRerunReason>;
export type HeldRerunAnswer<R = AnyRunRef> =
  | Rerun<R>
  | NotRerun<HeldRerunReason>
  | MaybeRerun<R, OutcomeUnknowable, never>;
export type HeldRerunKeyedAnswer<R = AnyRunRef> =
  | Rerun<R>
  | KeyConflict<R>
  | NotRerun<HeldRerunKeyedReason>
  | MaybeRerun<R, OutcomeUnknowable, never>;

/** A workflow run ref of either form, with its values left encoded: the answer of `app.workflowRun(id)`, and the run
 * of a parsed held start. */
export type EncodedWorkflowRunRef =
  | DurableRunRef<EncodedValue, EncodedValue, EncodedError>
  | GraphRunRef<EncodedValue, EncodedValue>;

/** What `app.callAnswer` gives besides the answer of the apply. */
export type CallAnswerPending = CallNotCommittedYet | CallNotYetApplied | CallNotCommitted | NotRead<CallAnswerFaults>;

// ── reads and waits ──────────────────────────────────────────────────────────────────────────────────────────────────

export type StateReason = TargetNotReadable | ReadStateFaults;
export type InputReason = TargetNotReadable | ValueErased | ReadValueFaults;
export type PublishedReason = TargetNotReadable | ValueErased | ReadPublishedFaults;
export type AttemptsReason = TargetNotReadable | ReadStateFaults;
export type DurableStepsReason = TargetNotReadable | ReadPagesFaults;
export type GraphStepsReason = GraphNotBuiltYet | TargetNotReadable | ReadPagesFaults;
export type DurableStepReason = StepNotRecordedYet | ValueErased | TargetNotReadable | ReadStepFaults;
export type GraphStepReason = StepNotInGraph | GraphNotBuiltYet | ValueErased | TargetNotReadable | ReadStepFaults;
export type EndHooksReason = TargetNotReadable | EndHooksReadFaults;
export type DurableStepEndHooksReason = StepNotRecordedYet | TargetNotReadable | ReadEndHooksFaults;
export type GraphStepEndHooksReason = StepNotInGraph | GraphNotBuiltYet | TargetNotReadable | ReadEndHooksFaults;
export type HistoryReason = TargetNotReadable | ReadPagesFaults;
export type WaitReason = TargetNotReadable | ValueErased | WaitRunFaults;
export type WaitChangeReason = TargetNotReadable | WaitChangeFaults;
export type WaitChangeAfterTokenReason = TokenOfAnotherRun | TargetNotReadable | WaitChangeAfterFaults;
export type WaitPublishedReason = TargetNotReadable | ValueErased | WaitPublishedFaults;
export type WaitPublishedAfterTokenReason =
  | TokenOfAnotherRun
  | TargetNotReadable
  | ValueErased
  | WaitPublishedAfterFaults;
export type WaitOutputReason = TargetNotReadable | ValueErased | WaitOutputFaults;
export type WaitReplyReason = RunDroppedByRetention | ValueErased | WaitReplyFaults;
export type RunForKeyReason = RunForKeyFaults;
/** `app.workflowRun`: the run of the id is not readable, or the read failed. */
export type WorkflowRunReason = RunNotFound | RunDroppedByRetention | RunNotFoundMayStillCommit | ReadByIdFaults;
export type ListRunsReason = ListRunsFaults;
/** `ctx.state`: a recorded read answers no passing fault. */
export type RecordedStateReason = TargetNotReadable | RecordedReadFaults;
export type RecordedPublishedReason = TargetNotReadable | ValueErased | RecordedPublishedFaults;

export type TaskWaitOutcome<O, E> =
  | Completed<O>
  | E
  | NotCompleted<TaskRunEndReason>
  | StillOpen<TaskRunStateCode>
  | NotRead<WaitReason>;
export type DurableWaitOutcome<O, E> =
  | Completed<O>
  | E
  | NotCompleted<WorkflowRunEndReason>
  | StillOpen<WorkflowRunStateCode>
  | NotRead<WaitReason>;
export type GraphWaitOutcome<O> =
  | Completed<O>
  | NotCompleted<WorkflowRunEndReason | EndJoinNotMet>
  | StillOpen<WorkflowRunStateCode>
  | NotRead<WaitReason>;
export type WaitReplyOutcome<V> = Replied<V> | ReplyNotComing | StillOpen<WorkflowRunStateCode> | NotRead<WaitReplyReason>;
export type StateOutcome<S> = Found<S> | NotRead<StateReason>;
export type PublishedOutcome<V> = Published<V> | NotPublishedYet | NotRead<PublishedReason>;
export type RecordedPublishedOutcome<V> = Published<V> | NotPublishedYet | NotRead<RecordedPublishedReason>;

// ── commands ─────────────────────────────────────────────────────────────────────────────────────────────────────────

type RunCommandTargetReason = TargetNotReadable | RunAlreadyEnded;
export type CancelTaskRunReason =
  | RunCommandTargetReason
  | CancelRefusedTaskRunning
  | TaskRunIsStepOfWorkflowRun
  | CommandFaults;
export type WorkflowCommandReason = RunCommandTargetReason | CommandNotAllowedInState | CommandFaults;
export type UnblockReason =
  | RunCommandTargetReason
  | CommandNotAllowedInState
  | NotQuarantined
  | QuarantineNotCurrent
  | CommandFaults;
export type RequestEndReason = RunCommandTargetReason | CommandNotAllowedInState | CommandRequestEndFaults;
export type MoveToVersionReason =
  | RunCommandTargetReason
  | CommandNotAllowedInState
  | VersionMoveChangesRunLimit
  | VersionMoveDropsBufferedSignal
  | CommandMoveVersionFaults;
/** The reasons of a command of the app (`"APP"`), of `attempt.app` (`"NO_WAIT"`: a run cannot command itself, and the
 * attempt must hold its claim), or of a durable body (`"RECORDED"`: a recorded call answers no passing fault). */
type CommandCaller = "APP" | "NO_WAIT" | "RECORDED";
type CommandReasonOf<Self extends CommandCaller, Domain extends Reason, Faults extends Reason, RecordedFaults extends Reason> =
  Self extends "APP"
    ? Domain | Faults
    : Self extends "NO_WAIT"
      ? Domain | CommandOnOwnRun | AttemptLostClaim | Faults
      : Domain | CommandOnOwnRun | RecordedFaults;
/** A command answers its own fact `A`, `ALREADY_IN_TARGET_STATE` (when `Already` is), `NOT_APPLIED`, or (outside a
 * durable body) `MAYBE_APPLIED`. */
type CommandOutcomeOf<Self extends CommandCaller, A, Why extends Reason> =
  | A
  | NotApplied<Why>
  | (Self extends "RECORDED" ? never : MaybeApplied);
/** Every reason of `NOT_APPLIED`. */
export type NotAppliedReason =
  | CancelTaskRunReason
  | WorkflowCommandReason
  | UnblockReason
  | RequestEndReason
  | MoveToVersionReason
  | CommandOnOwnRun
  | AttemptLostClaim
  | RecordedCommandFaults
  | RecordedRequestEndFaults
  | RecordedMoveVersionFaults
  | ScheduleChangeReason
  | ScheduleCommandReason
  | QueueCommandReason
  | LimitCommandReason
  | DrainWorkerReason;

// ── schedules, queues, limits, the feed, operations ──────────────────────────────────────────────────────────────────

export type ScheduleCreateReason = ScheduleCreateFaults;
export type ScheduleChangeReason = ScheduleOwnedByCode | ScheduleWasRemoved | ScheduleChangeFaults;
export type ScheduleRemoveReason = ScheduleOwnedByCode | ScheduleWasRemoved | ScheduleCommandFaults;
export type ScheduleCommandReason = ScheduleWasRemoved | ScheduleCommandFaults;
export type ScheduleFireReason =
  | FireTimeTakenByAnotherRun
  | IdRangeClosed
  | RunLimitFull
  | ScheduleWasRemoved
  | ScheduleFireFaults;
export type ScheduleReadReason = ScheduleWasRemoved | ScheduleReadFaults;
export type ScheduleFiresReason = ScheduleWasRemoved | ScheduleFiresFaults;
export type FeedRegisterReason = FeedRegisterFaults;
export type FeedUnregisterReason = FeedUnregisterFaults;
export type FeedReadReason = FeedGap | FeedReaderNotRegistered | FeedPositionAheadOfReader | FeedReadFaults;
export type DrainWorkerReason = WorkerNotFound | WorkerAlreadyDeclaredDead | OpsDrainFaults;
export type QueueCommandReason = QueueCommandFaults;
export type LimitCommandReason = LimitCommandFaults;
export type ReplayTestReason = ReplayTestFaults;
export type CheckLiveReason = OpsReadFaults;
export type OutboxInstallReason = OutboxInstallFaults;

export type ScheduleCreateOutcome = ScheduleCreated | ScheduleAlreadyCreated | ScheduleNameTaken | ScheduleNotCreated<ScheduleCreateReason> | MaybeScheduleCreated;
export type ScheduleFireOutcome = Fired | AlreadyFired | NotFired<ScheduleFireReason> | MaybeFired;
export type FeedRegisterOutcome =
  | ReaderRegistered
  | ReaderAlreadyRegistered
  | ReaderNotRegistered<FeedRegisterReason>
  | MaybeReaderRegistered;
export type FeedUnregisterOutcome = ReaderRemoved | ReaderAlreadyAbsent | ReaderNotRemoved<FeedUnregisterReason> | MaybeReaderRemoved;
export type FeedReadOutcome = FeedWindow | FeedEmpty | NotRead<FeedReadReason> | MaybeAcknowledged;
export type ReplayTestOutcome = ReplayClean | ReplayFoundProblems | ReplayIncomplete | NotTested<ReplayTestReason>;
export type CheckLiveOutcome = LiveCheckPassed | LiveCheckReport | NotChecked<CheckLiveReason>;
export type OutboxInstallOutcome = OutboxInstalled | OutboxAlreadyCurrent | OutboxNotInstalled<OutboxInstallReason>;

// ── what a body returns ──────────────────────────────────────────────────────────────────────────────────────────────

/** The failures of the calls of `attempt.app` and of the reads of an attempt that the next attempt can safely repeat. A
 * task body can return one: the attempt fails with `FAILED_OUTCOME_RETURNED`, and that call is its cause. Those are
 * the `NOT_…` outcomes (nothing was written) and the `MAYBE_…` outcome of a KEYED call (`LostReply<"SAME_CALL_AGAIN">`:
 * the same call again is safe). The `MAYBE_…` outcome of an unkeyed call (`LostReply<"ONLY_AS_REPEAT">`: a repeat
 * would write twice) is not in it, so returning one is a type error. A body that never looks at a Maybe ends with
 * `UNHANDLED_MAYBE_OUTCOME`. */
export type AttemptCallFailure =
  | NotSent
  | MaybeSent<AnyTaskRunRef, LostReply<"SAME_CALL_AGAIN">, unknown>
  | MaybeBatchSent<AnyTaskRunRef, LostReply<"SAME_CALL_AGAIN">, unknown>
  | NotStarted
  | MaybeStarted<AnyWorkflowRunRef, LostReply<"SAME_CALL_AGAIN">, unknown>
  | MaybeBatchStarted<AnyWorkflowRunRef, LostReply<"SAME_CALL_AGAIN">, unknown>
  | NotSignaled
  | MaybeSignaled<unknown, LostReply<"SAME_CALL_AGAIN">, unknown>
  | NotSignaledOrStarted
  | MaybeSignaledOrStarted<AnyWorkflowRunRef, unknown, LostReply<"SAME_CALL_AGAIN">>
  | NotApplied
  | NotRead;
/** What a task body returns: its value, a declared error (`E`, absent: none), the failure of one of its calls, or the
 * `StopRequested` that `attempt.stopRequest()` gave it (the clean end after a stop request). The end of a returned
 * `StopRequested` follows its cause: `TASK_RUN_CANCEL`, `TASK_RUN_CANCEL_BY_RUN`, `WORKFLOW_RUN_ENDING` and
 * `STOPPED_BY_WORKFLOW_CODE` end the run cancelled with the cancel cause of the request
 * (`TASK_RUN_CANCELLED_BY_OPERATOR`, `CANCELLED_BY_RUN`, `CANCELLED_BY_WORKFLOW_ENDING`, `STOPPED_BY_WORKFLOW_CODE`);
 * `WORKER_DRAINING` releases the attempt (the run waits for the next claim; no failure, no retry); `TIMEOUT_PASSED`,
 * `WAKE_UP_TIME_LIMIT` and `CLAIM_LOST` keep the end that horsies writes for them. */
export type TaskResult<T, E = never> = Ok<T> | Err<E> | StopRequested | AttemptCallFailure;
/** What a database step body returns: its value, a declared error, or the failure of one of its calls. A
 * database step has no attempt and gets no stop request, so its result has no `StopRequested`. */
export type DatabaseStepResult<T, E = never> = Ok<T> | Err<E> | AttemptCallFailure;

/** The failures of the calls of `ctx` (`ctx.record` and `ctx.newSegment` fail with an `Err`). A durable body can
 * return one: the run ends failed with `FAILED_OUTCOME_RETURNED`, and that step is its cause. A declared error of a step is not one of them: the body maps
 * it to an error of its own, so a declared error that a task gets later fails the type check of the short form
 * `if (x.kind !== "COMPLETED") return x;`. */
export type RecordedCallFailure =
  | NotCompleted
  | NotSent
  | NotStarted
  | NotSignaled
  | NotSignaledOrStarted
  | NotApplied
  | NotRead
  | Err<InvalidCall<RecordedValueInvalid>>
  | Err<NewSegmentWithOpenSteps>;
/** What a durable body returns: its value, its declared error, the failure of a `ctx` call, the end that an end request
 * asked for, or a new segment. */
export type WorkflowResult<O, E = never> = Ok<O> | Err<E> | RecordedCallFailure | EndRunCancelled | NewSegment;

// =====================================================================================================================
// Schemas: the run-time form of a type (TypeScript types vanish at run time)
// =====================================================================================================================

/** A run-time schema of a value of type `T`: horsies encodes, decodes and checks values with it. */
export interface Schema<T> {
  readonly [brand]: "Schema";
  readonly [phantom]?: T;
}
type SchemaValue<S> = S extends Schema<infer T> ? T : never;
/** The type that `h.infer` reads: the value of a schema, or the error value of an error definition (a union for a
 * union). */
type Inferred<S> =
  S extends Schema<infer T>
    ? T
    : S extends ErrorDefinition<infer C, infer D>
      ? DeclaredError<C, [D] extends [void] ? Record<never, never> : D>
      : never;
/** The error value type of an error definition (a union for a union). */
type ErrorOf<X> = X extends ErrorDefinition<infer C, infer D>
  ? DeclaredError<C, [D] extends [void] ? Record<never, never> : D>
  : never;

/** The run-time form of the types of a body: its input, its value and its declared errors (absent: none). The input of
 * `h.runEndHookInput` and `h.stepEndHookInput` when the definition is not at hand. */
export interface Signature<I, O, X extends AnyErrorDefinition = never> {
  readonly input: Schema<I>;
  readonly output: Schema<O>;
  readonly errors?: readonly X[] | undefined;
}

/** An instant in whole microseconds since 1970-01-01T00:00:00Z, in the years 1 to 9999. A `Date` holds milliseconds,
 * so an `Instant` carries the microseconds that the stored form keeps. */
export interface Instant {
  readonly [brand]: "Instant";
  readonly epochMicroseconds: bigint;
  /** The `Date` of the instant: the microseconds below one millisecond are dropped (rounded down). */
  toDate(): Date;
  /** Whether both are the same instant. `==` and `===` compare the two objects, as for a `Date`. */
  equals(other: Instant): boolean;
  /** The microseconds since the epoch, so that `<`, `<=`, `>` and `>=` compare two instants. */
  valueOf(): bigint;
  /** The text of `toJSON()`. */
  toString(): string;
  /** The stored text form (`2026-08-12T09:10:12.654321Z`), so that `JSON.stringify` of a value writes the instant as text. */
  toJSON(): string;
}
export declare const Instant: {
  /** Throws `HorsiesDefect` for a count outside the years 1 to 9999. */
  fromEpochMicroseconds(count: bigint): Instant;
  /** Throws `HorsiesDefect` for an invalid `Date` or a `Date` outside the years 1 to 9999. */
  fromDate(date: Date): Instant;
};
/** A calendar date with no zone: year 1 to 9999, month 1 to 12, a day that exists. */
export interface PlainDate {
  readonly year: number;
  readonly month: number;
  readonly day: number;
}
/** A time of day with no zone: hour 0 to 23, minute 0 to 59, second 0 to 59, microsecond 0 to 999,999. */
export interface PlainTime {
  readonly hour: number;
  readonly minute: number;
  readonly second: number;
  readonly microsecond: number;
}
/** A date and a time of day with no zone. */
export interface PlainDateTime {
  readonly date: PlainDate;
  readonly time: PlainTime;
}
/** A uuid in the hyphenated form (`0192f3b4-5c6d-7e8f-9a0b-1c2d3e4f5a6b`). */
export type Uuid = `${string}-${string}-${string}-${string}-${string}`;
/** The exact text of a finite decimal number: a sign, digits, a point and an exponent (`1.10`, `-0.5`, `1E+3`). */
export type Decimal = string;
/** A JSON value. A whole number above the safe range is a `bigint`. */
export type JsonValue =
  | null
  | boolean
  | number
  | bigint
  | string
  | readonly JsonValue[]
  | { readonly [key: string]: JsonValue };

export declare const h: {
  string(): Schema<string>;
  /** A whole number from -2^53 + 1 to 2^53 - 1. */
  int(): Schema<number>;
  /** A finite number. */
  float(): Schema<number>;
  bool(): Schema<boolean>;
  /** A whole number from -2^63 to 2^63 - 1, as a `bigint`. */
  int64(): Schema<bigint>;
  /** An instant in the years 1 to 9999, with its microseconds. */
  instant(): Schema<Instant>;
  /** A calendar date with no zone. */
  plainDate(): Schema<PlainDate>;
  /** A time of day with no zone. */
  plainTime(): Schema<PlainTime>;
  /** A date and a time of day with no zone. */
  plainDateTime(): Schema<PlainDateTime>;
  /** Bytes, stored as base64 text. */
  bytes(): Schema<Uint8Array>;
  /** A uuid in the hyphenated form; a read gives it in lower case. */
  uuid(): Schema<Uuid>;
  /** An exact decimal number, carried as its text. */
  decimal(): Schema<Decimal>;
  /** Any JSON value. */
  json(): Schema<JsonValue>;
  /** An object with any string keys and one value type; it keeps the order of its entries. */
  map<T>(value: Schema<T>): Schema<ReadonlyMap<string, T>>;
  /** No value (`null`), for a task or a field with no payload. */
  none(): Schema<null>;
  array<T>(item: Schema<T>): Schema<readonly T[]>;
  /** A field that may be absent. */
  optional<T>(value: Schema<T>): Schema<T | undefined>;
  enumOf<const V extends readonly [string, ...string[]]>(values: V): Schema<V[number]>;
  /** One of these whole numbers, stored as a JSON integer. */
  intEnumOf<const V extends readonly [number, ...number[]]>(values: V): Schema<V[number]>;
  object<S extends { readonly [field: string]: Schema<unknown> }>(
    fields: S,
  ): Schema<{ readonly [K in keyof S]: SchemaValue<S[K]> }>;
  /** The outcome of a graph node of this task or child workflow, for a field of the input of another node. */
  nodeOutcome<I, O, E>(task: TaskDefinition<I, O, E>): Schema<NodeOutcome<O, E>>;
  nodeOutcome<I, O, E>(workflow: DurableFunctionDefinition<I, O, E>): Schema<NodeOutcome<O, E>>;
  nodeOutcome<I, O>(workflow: GraphDefinition<I, O>): Schema<NodeOutcome<O, never, GraphNodeEndReason>>;
  /** The outcome of a signal wait node of this signal. */
  nodeOutcome<N extends string, P>(signal: SignalDefinition<N, P, never>): Schema<NodeOutcome<P, never>>;
  /** The outcome of a sleep node or a join node: it has no value. */
  nodeOutcome(): Schema<NodeOutcome<null, never>>;
  /** The input of a run end hook of a workflow with this definition or these schemas. */
  runEndHookInput<I, O, E>(workflow: DurableFunctionDefinition<I, O, E>): Schema<RunEndHookInput<I, O, E>>;
  runEndHookInput<I, O>(workflow: GraphDefinition<I, O>): Schema<RunEndHookInput<I, O, never>>;
  runEndHookInput<I, O, X extends AnyErrorDefinition = never>(
    signature: Signature<I, O, X>,
  ): Schema<RunEndHookInput<I, O, ErrorOf<X>>>;
  /** The input of a step end hook of a step whose task or child workflow has this definition or these schemas. */
  stepEndHookInput<I, O, E>(task: TaskDefinition<I, O, E> | DatabaseStepTaskDefinition<I, O, E>): Schema<StepEndHookInput<I, O, E>>;
  stepEndHookInput<I, O, E>(
    workflow: DurableFunctionDefinition<I, O, E>,
  ): Schema<StepEndHookInput<I, O, E, ChildStepEndReason>>;
  stepEndHookInput<I, O>(
    workflow: GraphDefinition<I, O>,
  ): Schema<StepEndHookInput<I, O, never, ChildStepEndReason | EndJoinNotMet>>;
  stepEndHookInput<I, O, X extends AnyErrorDefinition = never>(
    signature: Signature<I, O, X>,
  ): Schema<StepEndHookInput<I, O, ErrorOf<X>>>;
};
/** `h.infer<typeof X>`: the type of the schema `X`, or the error value of the error definition `X`. Each type is
 * written once. `h.infer` also takes an error definition, so `ErrorOf` is not exported (one way per goal). */
export declare namespace h {
  type infer<S> = Inferred<S>;
}

// =====================================================================================================================
// Definitions (the model: `model/definitions.toml`)
// =====================================================================================================================

/** At most this many attempts and wake-ups of a queue, or of the cluster, are claimed or running at once. */
export interface Cap {
  readonly [brand]: "Cap";
}
export declare const Cap: {
  readonly UNLIMITED: Cap;
  /** At most `limit` (1 to 2,147,483,647) at once. */
  atMost(limit: number): Cap;
};

/** How much live output one attempt of a task stores: `OutputLimit.atMost(limit)` or `OutputLimit.UNLIMITED`. The limit
 * counts the bytes of each chunk and 112 bytes for its row and index entry. The chunk that would pass it is not stored:
 * the output is cut there, and the body goes on. */
export interface OutputLimit {
  readonly [brand]: "OutputLimit";
}
export declare const OutputLimit: {
  /** No limit. The output of an attempt then ends only before chunk number 2,147,483,647. */
  readonly UNLIMITED: OutputLimit;
  /** At most `limit` (a whole number from 1) stored bytes for each attempt. */
  atMost(limit: number): OutputLimit;
};

/** Where runs wait to be claimed. `priority` 1 is the highest (1 to 100). `cap`: the most attempts and wake-ups of the
 * queue claimed or running at once (default `Cap.UNLIMITED`). */
export interface Queue {
  readonly [brand]: "Queue";
  readonly name: string;
}
export declare function Queue(name: string, options: { readonly priority: number; readonly cap?: Cap | undefined }): Queue;
export declare namespace Queue {
  /** The queue of a definition that names none: name `default`, priority 50, `Cap.UNLIMITED`. */
  const DEFAULT: Queue;
}

/** How long the record of an ended run is kept: whole days (1 to 18,250), or forever. A call can name only a retention
 * that a registered definition uses (`RETENTION_CLASS_NOT_REGISTERED`): horsies keeps storage for those only. */
export interface Retention {
  readonly [brand]: "Retention";
}
export declare const Retention: {
  days(count: number): Retention;
  forever(): Retention;
};

/** Where a body runs. Required on every task and workflow; there is no default. Every TypeScript body is
 * async, so the body cannot say whether it needs a thread seat; the word names the seat too: a shared child process has an
 * async seat and a thread seat.
 * - `"SHARED_ASYNC"`: an async seat of a shared child process.
 * - `"SHARED_THREAD"`: a thread seat (a worker thread) of a shared child process. A thread cannot be cancelled.
 * - `"ISOLATED"`: alone in a child process. */
export type ExecutionKind = "SHARED_ASYNC" | "SHARED_THREAD" | "ISOLATED";
/** The execution kinds that the TypeScript client runs. */
export declare const SUPPORTED_EXECUTION_KINDS: readonly ExecutionKind[];
/** What an isolated task does at a stop request: the body is killed after `cancelGrace`, or the body decides. */
export type OnStopRequest = "KILL_AFTER_GRACE" | "LEAVE_TO_BODY";
/** The execution of a task with the parts that belong to its kind. `cancelGrace` (> 0, default 5 s): after a stop
 * request, how long the body has before its child process drains (shared) or is killed (isolated). A thread seat takes
 * no cancel grace, and only an isolated task names `onStopRequest` (default `"KILL_AFTER_GRACE"`). */
type TaskExecution =
  | {
      readonly execution: "SHARED_ASYNC";
      readonly cancelGrace?: Duration | undefined;
      readonly onStopRequest?: never;
    }
  | { readonly execution: "SHARED_THREAD"; readonly cancelGrace?: never; readonly onStopRequest?: never }
  | {
      readonly execution: "ISOLATED";
      readonly cancelGrace?: Duration | undefined;
      readonly onStopRequest?: OnStopRequest | undefined;
    };

/** The base of every error definition. */
export interface AnyErrorDefinition {
  readonly code: string;
}
/** A declared error: its code and its data are one fact. Call it to make an error value. */
export interface ErrorDefinition<C extends string, D = void> extends AnyErrorDefinition {
  (...args: [D] extends [void] ? [] : [data: D]): DeclaredError<C, [D] extends [void] ? Record<never, never> : D>;
  readonly code: C;
}
/** A declared error value: its code is its `kind`, and its data fields sit beside it. */
export type DeclaredError<C extends string, D = Record<never, never>> = { readonly kind: C } & Readonly<D>;
/** The kinds of the two return values of a durable body that only horsies makes (`EndRunCancelled`, `NewSegment`). They are not outcomes of a call, so they stay out of `OutcomeKind`. */
export type ReturnValueKind = "END_RUN_CANCELLED" | "NEW_SEGMENT";
/** Declares an error with no data: its code (`A-Z` first, then `A-Z`, `0-9`, `_`; 1 to 64 bytes). `horsies check` refuses a malformed or repeated code, a built-in code and a reserved name. */
export declare function defineError<const C extends string>(code: C): ErrorDefinition<C, void>;
/** Declares an error with typed data: its code and its data schema (no field named `kind`). */
export declare function defineError<const C extends string, D>(
  code: C,
  data: Schema<D>,
): ErrorDefinition<C, D>;

/** The built-in codes that a retry policy can name. The type leaves out the codes that no policy retries:
 *
 * - `UNHANDLED_MAYBE_OUTCOME`: the forgotten Maybe may be the Maybe of an unkeyed call, and a retry could write twice.
 * - `STORED_INPUT_UNREADABLE` and `TASK_RUN_RECORD_UNREADABLE`: the next attempt reads the same stored bytes.
 * - `STEP_INPUT_REFUSED`, `RUN_LIMIT_FULL`, `CHILD_DEPTH_LIMIT_REACHED` and `SIGNAL_WAIT_TIMED_OUT`: a step or a wait
 *   of a workflow ends with them, and no attempt of a task does.
 *
 * `create` and `horsies check` refuse them too, for a policy that the type did not see:
 * `RETRY_ON_UNHANDLED_MAYBE_OUTCOME` for the first code, `RETRY_CODE_NOT_DECLARED_BY_TASK` for the others. */
export type RetryableBuiltInCode = Exclude<
  BuiltInCode,
  | "UNHANDLED_MAYBE_OUTCOME"
  | "STORED_INPUT_UNREADABLE"
  | "TASK_RUN_RECORD_UNREADABLE"
  | "STEP_INPUT_REFUSED"
  | "RUN_LIMIT_FULL"
  | "CHILD_DEPTH_LIMIT_REACHED"
  | "SIGNAL_WAIT_TIMED_OUT"
>;

/** A retry policy. `on` names declared errors of the task (checked by the type) and built-in codes
 * (`UNHANDLED_FAILED_OUTCOME` and `FAILED_OUTCOME_RETURNED` retry only when listed; `UNHANDLED_MAYBE_OUTCOME` never:
 * `on` takes a `RetryableBuiltInCode`). */
export interface Retry<X extends AnyErrorDefinition> {
  readonly [brand]: "Retry";
  readonly [phantom]?: X;
}
/** `maxAttempts` (2 to 32,767) counts every attempt; the delay before attempt `n` is `base * 2^(n - 2)`,
 * jittered by ±`jitterPct`% (0 to 100) and never above `maxDelay`. */
interface ExponentialRetry<On> {
  readonly maxAttempts: number;
  readonly base: Duration;
  readonly maxDelay: Duration;
  readonly jitterPct: number;
  readonly on: On;
}
/** `maxAttempts` (2 to 32,767) counts every attempt; waits `delay` before each retry, jittered by ±`jitterPct`%
 * (default 0). */
interface FixedRetry<On> {
  readonly maxAttempts: number;
  readonly delay: Duration;
  readonly on: On;
  readonly jitterPct?: number | undefined;
}
export declare const Retry: {
  exponential(options: ExponentialRetry<readonly RetryableBuiltInCode[]>): Retry<never>;
  exponential<X extends AnyErrorDefinition>(options: ExponentialRetry<readonly (X | RetryableBuiltInCode)[]>): Retry<X>;
  fixed(options: FixedRetry<readonly RetryableBuiltInCode[]>): Retry<never>;
  fixed<X extends AnyErrorDefinition>(options: FixedRetry<readonly (X | RetryableBuiltInCode)[]>): Retry<X>;
  /** No retry: at most one attempt. The default. */
  none(): Retry<never>;
};

/** The latest time at which an attempt of a task run may begin. A `Duration` counts from the due time of the run; a
 * `Date` or an `Instant` is that time. */
export interface Deadline {
  readonly [brand]: "Deadline";
}
export declare const Deadline: {
  /** Only the first attempt must begin by then. */
  firstAttempt(options: { readonly startBy: Duration | Date | Instant }): Deadline;
  /** Every attempt, retries too, must begin by then. */
  everyAttempt(options: { readonly startBy: Duration | Date | Instant }): Deadline;
};

/** The key of a keyed call. A key belongs to one definition name: the same text on two tasks or workflows is two keys.
 * While the run of the key is open, and for `keep` (>= 0) after its end (or forever with
 * `Once.forever`), the same request with the key gives that run (`alreadySent`), and another request gives
 * `KEY_CONFLICT`. Key text: 1 to 255 bytes. */
export interface Once {
  readonly [brand]: "Once";
}
export declare const Once: {
  (key: string, options: { readonly keep: Duration }): Once;
  /** Keeps the key forever after the run ends. */
  forever(key: string): Once;
};

/** The base of every published value declaration. */
export interface AnyPublishedValue {
  readonly name: string;
}
/** A named value that a run publishes for readers outside the run; readers see the latest one. */
export interface PublishedValue<V> extends AnyPublishedValue {
  readonly [phantom]?: (value: V) => V;
}
export declare function definePublishedValue<V>(declaration: {
  readonly name: string;
  readonly value: Schema<V>;
}): PublishedValue<V>;

/** What a new run does when its limit key has no free place. `WAIT`: it waits for a place, bounded by its deadline (a
 * workflow with a `WAIT` limit declares a finite deadline). `REFUSE`: a send or start gives `RUN_LIMIT_FULL`; a delayed
 * run or a run of a caller transaction that arrives later at a full key ends `CANCELLED` (`REFUSED_BY_RUN_LIMIT`). */
export type WhenFull = "WAIT" | "REFUSE";
/** When a place of a run limit may be taken again, beyond the end of its holder. */
export interface PlaceReuseDelay {
  readonly [brand]: "PlaceReuseDelay";
}
export declare const PlaceReuseDelay: {
  /** The least time from one take of the place to the next, a rate. A run longer than the delay is followed at once. The
   * duration is above 0. */
  fromTake(delay: Duration): PlaceReuseDelay;
  /** The least time from the end of a run to the next take, a gap, also after a crash or a timeout. The duration is
   * above 0. */
  fromEnd(delay: Duration): PlaceReuseDelay;
};
/** A bound on the open runs that name this limit. `initialMaxOpen` (1 to 10,000) is the first value only; the live
 * value is in the database. `placeReuseDelay`: a place is free again at the end of the run, and not before this
 * delay passed (absent: at the end of the run). */
export interface RunLimit {
  readonly [brand]: "RunLimit";
  readonly name: string;
  /** The limit applies per key; `key` computes the key of a run from its input, in the client. `field` names the
   * top-level input field that `key` reads (1 to 255 bytes). */
  perKey<I>(key: (input: I) => string | number, options: { readonly field: string }): KeyedRunLimit<I>;
  /** The limit applies per creating run. Runs made outside every run share one key. */
  perCreatingRun(): KeyedRunLimit<unknown>;
}
export declare function RunLimit(
  name: string,
  options: { readonly initialMaxOpen: number; readonly whenFull: WhenFull; readonly placeReuseDelay?: PlaceReuseDelay | undefined },
): RunLimit;
/** A run limit applied per key. */
export interface KeyedRunLimit<I> {
  readonly limit: RunLimit;
  readonly [phantom]?: (input: I) => void;
}

/** Whether the sends and the waits of a signal give a match key (`matchKey`: only a wait with the key of a signal takes
 * the signal). `NOT_TAKEN`: none of them gives one. `REQUIRED`: each of them gives one. So a forgotten key is refused, and
 * the signal does not stay in the buffer for a wait that has another key. */
export type MatchKey = "NOT_TAKEN" | "REQUIRED";
/** The match key of one send or one wait of a signal that declares `M`. */
type MatchKeyOption<M extends MatchKey> = M extends "REQUIRED"
  ? { readonly matchKey: string }
  : { readonly matchKey?: undefined };
/** The argument of `arrival`: the match key of a signal that requires one, else no argument. */
type ArrivalArguments<M extends MatchKey> = M extends "REQUIRED" ? [options: MatchKeyOption<M>] : [];

/** The base of every signal definition. */
export interface AnySignal {
  readonly name: string;
}
/** A signal: its name, payload type `P`, reply type `R` (`never`: the signal takes no reply, so a reply to it and a
 * wait for its reply are type errors) and whether it takes a match key (`M`). */
export interface SignalDefinition<N extends string, P, R, M extends MatchKey = MatchKey> extends AnySignal {
  readonly name: N;
  readonly matchKey: M;
  /** A wait member: the next signal of this name. A signal that requires a match key takes `{ matchKey }`: the next
   * signal with this key. */
  arrival(...options: ArrivalArguments<M>): WaitMember<SignalReceived<N, P, R>, "SignalArrival">;
  readonly [phantom]?: { readonly payload: P; readonly reply: (value: R) => R };
}
/** Declares a signal. `reply` absent: the signal takes no reply. `bufferLimit` (1 to 10,000): how many signals of it
 * may wait in the buffer of one run. `matchKey` (absent: `"NOT_TAKEN"`): whether each send and each wait gives a match key. */
export declare function defineSignal<const N extends string, P, R = never, const M extends MatchKey = "NOT_TAKEN">(declaration: {
  readonly name: N;
  readonly payload: Schema<P>;
  readonly reply?: Schema<R> | undefined;
  readonly bufferLimit: number;
  readonly matchKey?: M | undefined;
}): SignalDefinition<N, P, R, M>;

/** The built-in end request of a durable-function run (`app.requestEnd`). It is not a signal definition, so a graph
 * signal wait cannot name it. */
export declare const EndRequest: {
  arrival(): WaitMember<EndRequested, "SignalArrival">;
};

/** A named change of the code of a durable function: `ctx.patchApplies(patch)` is true in runs that reach it after the
 * patch was deployed, false in older runs. */
export interface Patch {
  readonly [brand]: "Patch";
  readonly name: string;
}
export declare function Patch(name: string): Patch;

/** A task definition: input `I`, value `O`, declared errors `E`. A pure value with no body. */
export interface TaskDefinition<I, O, E> {
  readonly kind: "TASK";
  readonly name: string;
  ref(id: TaskRunId): TaskRunRef<I, O, E>;
  /** Reads a stored lost send of this task (`MaybeSent.toText()`), typed for `app.repeat`. */
  parseLostSend(
    text: string,
  ): Ok<MaybeSent<TaskRunRef<I, O, E>, LostReply<"ONLY_AS_REPEAT">>> | Err<InvalidCall<ParseLostInvalid>>;
  readonly [phantom]?: readonly [I, O, E];
}
/** A database step task: its body runs in the step transaction of the horsies database, so application SQL and the
 * step record commit together. It is never sent alone; it keeps the retention of its workflow run. */
export interface DatabaseStepTaskDefinition<I, O, E> {
  readonly kind: "DATABASE_STEP_TASK";
  readonly name: string;
  readonly [phantom]?: readonly [I, O, E];
}
/** A durable-function definition (one name and version). */
export interface DurableFunctionDefinition<I, O, E> {
  readonly kind: "DURABLE_FUNCTION";
  readonly name: string;
  readonly version: number;
  ref(id: WorkflowRunId): DurableRunRef<I, O, E>;
  /** Reads a stored lost start of this workflow, typed for `app.repeat`. */
  parseLostStart(
    text: string,
  ): Ok<MaybeStarted<DurableRunRef<I, O, E>, LostReply<"ONLY_AS_REPEAT">>> | Err<InvalidCall<ParseLostInvalid>>;
  readonly [phantom]?: readonly [I, O, E];
}
/** A graph definition (one name and version). A graph has no declared errors. */
export interface GraphDefinition<I, O> {
  readonly kind: "GRAPH";
  readonly name: string;
  readonly version: number;
  ref(id: WorkflowRunId): GraphRunRef<I, O>;
  /** Reads a stored lost start of this graph, typed for `app.repeat`. */
  parseLostStart(
    text: string,
  ): Ok<MaybeStarted<GraphRunRef<I, O>, LostReply<"ONLY_AS_REPEAT">>> | Err<InvalidCall<ParseLostInvalid>>;
  readonly [phantom]?: readonly [I, O];
}
/** A workflow definition of either form. A call that takes it is valid for both forms. */
export type WorkflowDefinition<I, O, E> = DurableFunctionDefinition<I, O, E> | GraphDefinition<I, O>;
/** The run ref type of a definition: `RunRefOf<typeof chargeCard>` is the `TaskRunRef` of that task, as
 * `chargeCard.ref(id)` gives it. A database step task has no ref. */
export type RunRefOf<D extends AnyTaskDefinition | AnyWorkflowDefinition> =
  D extends TaskDefinition<infer I, infer O, infer E>
    ? TaskRunRef<I, O, E>
    : D extends DurableFunctionDefinition<infer I, infer O, infer E>
      ? DurableRunRef<I, O, E>
      : D extends GraphDefinition<infer I, infer O>
        ? GraphRunRef<I, O>
        : never;
type AnyTaskDefinition = TaskDefinition<unknown, unknown, unknown>;
type AnyDurableFunctionDefinition = DurableFunctionDefinition<unknown, unknown, unknown>;
type AnyGraphDefinition = GraphDefinition<unknown, unknown>;
type AnyWorkflowDefinition = AnyDurableFunctionDefinition | AnyGraphDefinition;

/** Every stored lost write that `app.repeat` takes, with its values left encoded. */
export type LostCall =
  | MaybeSent<TaskRunRef<EncodedValue, EncodedValue, EncodedError>, LostReply<"ONLY_AS_REPEAT">>
  | MaybeBatchSent<TaskRunRef<EncodedValue, EncodedValue, EncodedError>, LostReply<"ONLY_AS_REPEAT">>
  | MaybeStarted<EncodedWorkflowRunRef, LostReply<"ONLY_AS_REPEAT">>
  | MaybeBatchStarted<EncodedWorkflowRunRef, LostReply<"ONLY_AS_REPEAT">>
  | MaybeSignaled<SignalSent, LostReply<"ONLY_AS_REPEAT">>
  | MaybeRerun<TaskRunRef<EncodedValue, EncodedValue, EncodedError> | EncodedWorkflowRunRef, LostReply<"ONLY_AS_REPEAT">>;
/** Reads a stored lost write of any call (`toText()` of a `MAYBE_…` outcome that `app.repeat` takes), with its values
 * left encoded. Switch on `kind`, then repeat it. */
export declare function parseLostCall(text: string): Ok<LostCall> | Err<InvalidCall<ParseInvalid>>;

/** A task or a workflow that starts when a run or a step ends, with that end as its input `H` (`RunEndHookInput` of
 * the workflow, or `StepEndHookInput` of the step). It runs for every end. A hook whose target meets the depth limit
 * (> 32) or a full `REFUSE` run limit starts no run: the event `END_HOOK_NOT_STARTED_EVENT` records the cause. */
export interface EndHook<H> {
  readonly [brand]: "EndHook";
  readonly [phantom]?: (input: H) => void;
}
export declare const EndHook: {
  /** Starts a task run when the subject ends. `deadline`: > 0, or absent for none. */
  task<H>(task: TaskDefinition<H, unknown, unknown>, options?: { readonly deadline?: Duration | undefined }): EndHook<H>;
  /** Starts a run of the workflow version that `workflow` names. Its own deadline bounds it. */
  workflow<H>(workflow: DurableFunctionDefinition<H, unknown, unknown> | GraphDefinition<H, unknown>): EndHook<H>;
};

/** The parts of every task declaration. Required: `name`, `input`, `output`, `execution`, `timeout`. */
interface TaskDeclarationParts<I, O, X extends AnyErrorDefinition> {
  readonly name: string;
  readonly input: Schema<I>;
  readonly output: Schema<O>;
  /** The declared errors (absent: none). */
  readonly errors?: readonly X[] | undefined;
  /** 1 s to 49.7 days. */
  readonly timeout: Duration;
  /** Absent: `Queue.DEFAULT`. */
  readonly queue?: Queue | undefined;
  /** Absent: `Retry.none()`, at most one attempt. */
  readonly retry?: Retry<NoInfer<X>> | undefined;
  /** Absent: the `defaultRetention` of `Definitions`. */
  readonly retention?: Retention | undefined;
  /** How much live output one attempt stores. Absent: 1 GiB. */
  readonly outputLimit?: OutputLimit | undefined;
  readonly published?: readonly AnyPublishedValue[] | undefined;
  readonly runLimit?: RunLimit | KeyedRunLimit<NoInfer<I>> | undefined;
}
/** Declares a task. Give the body with `implement(task, async (attempt, input): Promise<TaskResult<O, E>> => ...)`.
 * `horsies check` prints every default that a definition uses. */
export declare function defineTask<I, O, X extends AnyErrorDefinition = never>(
  declaration: TaskDeclarationParts<I, O, X> & TaskExecution,
): TaskDefinition<I, O, ErrorOf<X>>;

/** Declares a database step task. Its body `implement(task, async (tx, input) => ...)` runs in the step transaction
 * of the horsies database; `tx.connection` runs application SQL in it. `timeout` stays below the wake-up time limit.
 * `retry` (absent: none) rolls back to a savepoint on a retryable error or a timeout. */
export declare function defineDatabaseStepTask<I, O, X extends AnyErrorDefinition = never>(declaration: {
  readonly name: string;
  readonly input: Schema<I>;
  readonly output: Schema<O>;
  readonly errors?: readonly X[] | undefined;
  readonly timeout: Duration;
  readonly retry?: Retry<NoInfer<X>> | undefined;
}): DatabaseStepTaskDefinition<I, O, ErrorOf<X>>;

/** Declares a durable function. Required: `name`, `version` (1 to 32,767), `input`, `output`, `execution`, `deadline`
 * (`null`: none, a written choice; a `WAIT` run limit needs a finite one). A workflow has no cancel grace: the cleanup
 * time belongs on the tasks that do the work. `maxStepsPerSegment`: 1 to 10,000 (default 1,000). `otherTargets`: the
 * definitions that the check cannot see at a call. They are the definition of each run that the body reads (`ctx.state`,
 * `ctx.published`) or waits on (`ChangeOf`), and each task or workflow that the body calls through a helper or by a
 * name that the check does not follow (`import { sendEmail as mail }`). A call that picks its target at run time does
 * not belong here: it names its candidates in `among`. */
export declare function defineDurableFunction<I, O, X extends AnyErrorDefinition = never>(declaration: {
  readonly name: string;
  readonly version: number;
  readonly input: Schema<I>;
  readonly output: Schema<O>;
  readonly errors?: readonly X[] | undefined;
  readonly execution: ExecutionKind;
  readonly deadline: Duration | null;
  readonly queue?: Queue | undefined;
  readonly retention?: Retention | undefined;
  readonly signals?: readonly AnySignal[] | undefined;
  readonly published?: readonly AnyPublishedValue[] | undefined;
  /** 0 to 8 hooks. */
  readonly endHooks?: readonly EndHook<RunEndHookInput<NoInfer<I>, NoInfer<O>, NoInfer<ErrorOf<X>>>>[] | undefined;
  readonly runLimit?: RunLimit | KeyedRunLimit<NoInfer<I>> | undefined;
  readonly patches?: readonly Patch[] | undefined;
  readonly maxStepsPerSegment?: number | undefined;
  readonly otherTargets?: readonly (AnyTaskDefinition | DatabaseStepTaskDefinition<unknown, unknown, unknown> | AnyWorkflowDefinition)[] | undefined;
}): DurableFunctionDefinition<I, O, ErrorOf<X>>;

/** Declares a graph. Required: `name`, `version`, `input`, `output`, `execution`, `deadline`. A graph takes no end
 * request and no signal with a reply; a graceful stop is `cancel` with `"LET_RUNNING_STEPS_FINISH"`. Give its check
 * inputs and its builder with `implement`. `otherTargets`: each task or workflow of a node that the builder adds
 * through a helper or by a name that the check does not follow. A node that picks its target at run time names its
 * candidates in `among`. */
export declare function defineGraph<I, O>(declaration: {
  readonly name: string;
  readonly version: number;
  readonly input: Schema<I>;
  readonly output: Schema<O>;
  readonly execution: ExecutionKind;
  readonly deadline: Duration | null;
  readonly queue?: Queue | undefined;
  readonly retention?: Retention | undefined;
  readonly signals?: readonly SignalDefinition<string, unknown, never>[] | undefined;
  readonly published?: readonly AnyPublishedValue[] | undefined;
  readonly endHooks?: readonly EndHook<RunEndHookInput<NoInfer<I>, NoInfer<O>, never>>[] | undefined;
  readonly runLimit?: RunLimit | KeyedRunLimit<NoInfer<I>> | undefined;
  readonly otherTargets?: readonly (AnyTaskDefinition | AnyWorkflowDefinition)[] | undefined;
}): GraphDefinition<I, O>;

/** The body of a graph: `checkInputs` (1 to 100 sample inputs) lets `horsies check` build the graph of each and check
 * its nodes, inputs and joins before a deploy. */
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
type BodyOf<D> =
  D extends TaskDefinition<infer I, infer O, infer E>
    ? (attempt: Attempt, input: I) => Promise<TaskResult<O, E>>
    : D extends DatabaseStepTaskDefinition<infer I, infer O, infer E>
      ? (tx: CallerTransaction, input: I) => Promise<DatabaseStepResult<O, E>>
      : D extends DurableFunctionDefinition<infer I, infer O, infer E>
        ? (ctx: WorkflowContext, input: I) => Promise<WorkflowResult<O, E>>
        : D extends GraphDefinition<infer I, infer O>
          ? GraphBody<I, O>
          : never;
type ImplementationOf<D> = D extends AnyWorkflowDefinition ? WorkflowImplementation : TaskImplementation;
/** Gives a definition its body: `(attempt, input)` for a task, `(tx, input)` for a database step task, `(ctx, input)`
 * for a durable function, and `{ checkInputs, build(g, input) }` for a graph. */
export declare function implement<
  D extends AnyTaskDefinition | DatabaseStepTaskDefinition<unknown, unknown, unknown> | AnyWorkflowDefinition,
>(definition: D, body: BodyOf<D>): ImplementationOf<D>;

// ── schedules ────────────────────────────────────────────────────────────────────────────────────────────────────────

export type Weekday = "MONDAY" | "TUESDAY" | "WEDNESDAY" | "THURSDAY" | "FRIDAY" | "SATURDAY" | "SUNDAY";
/** When a schedule fires, in its time zone. */
export interface SchedulePattern {
  readonly [brand]: "SchedulePattern";
  /** The fire times in `[start, end)`, at most `limit` (1 to 10,000). Pure. */
  fireTimes(options: {
    readonly timezone: string;
    readonly start: Date | Instant;
    readonly end: Date | Instant;
    readonly limit: number;
  }): Ok<readonly Instant[]> | Err<InvalidCall<FireTimesInvalid>>;
}
export declare const SchedulePattern: {
  /** Fires once each day at `hour` (0 to 23) and `minute` (0 to 59). */
  daily(options: { readonly hour: number; readonly minute: number }): SchedulePattern;
  /** Fires every `every` (>= 1 s), counted from the first registration or the last change of the pattern. */
  interval(every: Duration): SchedulePattern;
  /** Fires once each hour at `minute` (0 to 59) and `second` (0 to 59, default 0). */
  hourly(options: { readonly minute: number; readonly second?: number | undefined }): SchedulePattern;
  /** Fires on each weekday in `days` (not empty) at `hour` and `minute`. */
  weekly(options: { readonly days: readonly Weekday[]; readonly hour: number; readonly minute: number }): SchedulePattern;
  /** Fires once each month on `day` (1 to 31; a shorter month skips a day it does not have) at `hour` and `minute`. */
  monthly(options: { readonly day: number; readonly hour: number; readonly minute: number }): SchedulePattern;
  /** Five-field cron text, at most 255 bytes. */
  cron(expression: string): SchedulePattern;
};
type TargetInput<T> =
  T extends TaskDefinition<infer I, unknown, unknown>
    ? I
    : T extends DurableFunctionDefinition<infer I, unknown, unknown>
      ? I
      : T extends GraphDefinition<infer I, unknown>
        ? I
        : never;
/** A schedule. `timezone`: an IANA name, checked at the boundary. `catchUp` (1 to 2,147,483,647): after a downtime, how
 * many of the newest missed fire times fire. `retention`: of the fired runs (absent: the target's). A task target also
 * takes `priority` (1 to 100) and `deadlineAfter` (> 0 from each fire time); a workflow target takes neither. */
export type ScheduleDeclaration<T extends AnyTaskDefinition | AnyWorkflowDefinition> = {
  readonly name: string;
  readonly target: T;
  readonly input: NoInfer<TargetInput<T>>;
  readonly pattern: SchedulePattern;
  readonly timezone: string;
  readonly catchUp: number;
  readonly retention?: Retention | undefined;
} & (T extends AnyTaskDefinition
  ? { readonly deadlineAfter?: Duration | undefined; readonly priority?: number | undefined }
  : { readonly deadlineAfter?: never; readonly priority?: never });
/** A schedule owned by code (in the `ScheduleSet` of `Definitions.schedules`): each registration writes it. */
export interface Schedule {
  readonly [brand]: "Schedule";
  readonly name: string;
}
export declare function Schedule<T extends AnyTaskDefinition | AnyWorkflowDefinition>(
  declaration: ScheduleDeclaration<T>,
): Schedule;

/** The code schedules that one service owns, under a name of its own (`name`: 1 to 255 bytes; at most 10,000
 * schedules). A worker that starts writes the schedules of its set, and deletes the schedules of the same set that the
 * set lists no more. It never touches a schedule of another set. A set with an empty list removes every schedule of the
 * set. A schedule name belongs to one set: a worker whose set lists a name of another set does not start
 * (`SCHEDULE_NAME_OWNED_BY_OTHER_SET`). */
export interface ScheduleSet {
  readonly [brand]: "ScheduleSet";
  readonly name: string;
}
export declare function ScheduleSet(declaration: {
  readonly name: string;
  readonly schedules: readonly Schedule[];
}): ScheduleSet;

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
export interface Definitions {
  readonly [brand]: "Definitions";
}
export declare function Definitions(registry: {
  readonly tasks?: readonly (TaskImplementation | AnyTaskDefinition | DatabaseStepTaskDefinition<unknown, unknown, unknown>)[] | undefined;
  readonly workflows?: readonly (WorkflowImplementation | AnyWorkflowDefinition)[] | undefined;
  readonly schedules?: ScheduleSet | undefined;
  readonly defaultRetention?: Retention | undefined;
  readonly cluster?: Cluster | undefined;
}): Definitions;

// =====================================================================================================================
// Inside a worker: wait members, signals, the end request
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

/** A signal that a wait took. Reply with `ctx.reply(it, value)` when the signal has a reply type. */
export interface SignalReceived<N extends string, P, R> extends Outcome<"SIGNAL_RECEIVED"> {
  readonly signal: N;
  readonly payload: P;
  readonly matchKey?: string | undefined;
  readonly sentAt: Instant;
  readonly [phantom]?: (reply: R) => R;
}
/** The return value that ends the run cancelled because of an end request. Only `endRunCancelled()` makes it. */
export interface EndRunCancelled {
  readonly kind: "END_RUN_CANCELLED";
  readonly [brand]: "EndRunCancelled";
}
/** A wait took the end request of the run. The code decides; a run still open at `windowEndsAt` ends cancelled. */
export interface EndRequested extends Outcome<"END_REQUESTED"> {
  readonly requestedAt: Instant;
  readonly windowEndsAt: Instant;
  readonly reason: string;
  endRunCancelled(): EndRunCancelled;
}
/** The `until` bound of a durable wait came first. */
export interface TimeReached extends Outcome<"TIME_REACHED"> {
  readonly reachedAt: Instant;
}
/** The answers of `ctx.waitFirst`: each names the member that came first by its position, and `value` is the answer
 * of that member. */
export interface First<A> extends Outcome<"FIRST"> {
  readonly value: A;
}
export interface Second<A> extends Outcome<"SECOND"> {
  readonly value: A;
}
export interface Third<A> extends Outcome<"THIRD"> {
  readonly value: A;
}
export interface Fourth<A> extends Outcome<"FOURTH"> {
  readonly value: A;
}
export interface Fifth<A> extends Outcome<"FIFTH"> {
  readonly value: A;
}
export interface Sixth<A> extends Outcome<"SIXTH"> {
  readonly value: A;
}
export interface Seventh<A> extends Outcome<"SEVENTH"> {
  readonly value: A;
}
export interface Eighth<A> extends Outcome<"EIGHTH"> {
  readonly value: A;
}
/** The return value that goes on with the run in a fresh segment with the same run id. Only `ctx.newSegment` makes
 * it. */
export interface NewSegment {
  readonly kind: "NEW_SEGMENT";
  readonly [brand]: "NewSegment";
}
/** What `ctx.waitFirst` does with the members that did not come first (each member, when `until` passed). `LET_RUN`: they
 * go on; a step or a child that the body does not stop runs to its end. `STOP`: the open steps and children among them
 * are stopped, as `ctx.stopSteps` does. The answer comes when they have ended, so the body never goes on beside one. */
export type OtherMembers = "LET_RUN" | "STOP";
/** A started step that the code has not waited for: a member of `waitFirst`, `waitAll`, `stopSteps`. */
export interface Pending<A> extends WaitMember<A, "Pending"> {
  readonly [brand]: "Pending";
}
/** A started child workflow run that the code has not waited for: a `Pending` for every wait, with the typed `run`
 * ref of the child run. */
export interface ChildPending<A, R> extends Pending<A> {
  readonly run: R;
}

/** Wait members that watch another run inside `ctx.waitFirst` and `ctx.waitAll`. Each answers as the matching wait of
 * the app; a recorded wait answers no passing fault. */
export declare const ChangeOf: {
  /** Waits for a task run to end. */
  end<I, O, E>(
    run: TaskRunRef<I, O, E>,
  ): WaitMember<
    | Completed<O>
    | E
    | NotCompleted<TaskRunEndReason>
    | RunEndedValueTooLarge
    | NotRead<WaitTargetRunsInsideWakeUp | ValueErased | TargetNotReadable | RecordedReadFaults>,
    "ChangeOf"
  >;
  /** Waits for a durable-function run to end. */
  end<I, O, E>(
    run: DurableRunRef<I, O, E>,
  ): WaitMember<
    | Completed<O>
    | E
    | NotCompleted<WorkflowRunEndReason>
    | RunEndedValueTooLarge
    | NotRead<ValueErased | TargetNotReadable | RecordedReadFaults>,
    "ChangeOf"
  >;
  /** Waits for a graph run to end. */
  end<I, O>(
    run: GraphRunRef<I, O>,
  ): WaitMember<
    | Completed<O>
    | NotCompleted<WorkflowRunEndReason | EndJoinNotMet>
    | RunEndedValueTooLarge
    | NotRead<ValueErased | TargetNotReadable | RecordedReadFaults>,
    "ChangeOf"
  >;
  /** Waits for the next state of a workflow run after `after` (absent: the current state at once). A task run has no
   * state wait: wait for its end or a published value. */
  state(
    run: AnyWorkflowRunRef,
    after?: ChangeToken | undefined,
  ): WaitMember<Seen<WorkflowRunFacts> | NotRead<TokenOfAnotherRun | TargetNotReadable | RecordedReadFaults>, "ChangeOf">;
  /** Waits for the next published value after `after` (absent: the latest one, or the first publish). */
  published<V>(
    run: AnyRunRef,
    published: PublishedValue<V>,
    after?: ChangeToken | undefined,
  ): WaitMember<
    | Seen<V>
    | NotRead<TokenOfAnotherRun | WaitTargetRunsInsideWakeUp | ValueErased | TargetNotReadable | RecordedPublishedFaults>,
    "ChangeOf"
  >;
  /** Waits for the reply to a signal sent with a reply type. */
  reply<R>(
    sent: SignalAwaitingReply<R>,
  ): WaitMember<Replied<R> | ReplyNotComing | NotRead<RunDroppedByRetention | ValueErased>, "ChangeOf">;
};

// =====================================================================================================================
// Inside a worker: task attempts
// =====================================================================================================================

/** The live output of one attempt: byte chunks (1-based numbers, again from 1 in every attempt) that readers follow
 * with `app.waitOutput`. A chunk is at most 65,536 bytes. A write gives no outcome: horsies records a failure, and the
 * run goes on; a chunk over its bound is a defect. */
export interface OutputWriter {
  write(chunk: Uint8Array): Promise<void>;
}

/** What a cancel of a task run does when its body runs. */
export type CancelScope = "STOP_IF_RUNNING" | "ONLY_IF_NOT_RUNNING";
/** What an end of a workflow run does to steps whose body runs. Waiting and claimed steps are always cancelled. */
export type RunningSteps = "STOP_RUNNING_STEPS" | "LET_RUNNING_STEPS_FINISH";

interface CommandOptions {
  /** The operator or run reason (1 to 1,024 UTF-8 bytes). */
  readonly reason: string;
}
/** The commands on runs, for the app (`"APP"`), `attempt.app` (`"NO_WAIT"`) and a durable body (`"RECORDED"`). A
 * command sets a state, so after a lost reply (`MAYBE_APPLIED`, which `app.repeat` does not take) the same command
 * again is safe. */
interface RunCommands<Self extends CommandCaller> {
  cancel(
    run: AnyTaskRunRef,
    options: CommandOptions & { readonly scope: CancelScope },
  ): Promise<
    CommandOutcomeOf<
      Self,
      Applied | AlreadyInTargetState,
      CommandReasonOf<
        Self,
        RunCommandTargetReason | CancelRefusedTaskRunning | TaskRunIsStepOfWorkflowRun,
        CommandFaults,
        RecordedCommandFaults
      >
    >
  >;
  /** A cancel of a run quarantined while ending lifts the quarantine and keeps the end it had. */
  cancel(
    run: AnyWorkflowRunRef,
    options: CommandOptions & { readonly runningSteps: RunningSteps },
  ): Promise<
    CommandOutcomeOf<
      Self,
      Applied | AlreadyInTargetState,
      CommandReasonOf<Self, RunCommandTargetReason | CommandNotAllowedInState, CommandFaults, RecordedCommandFaults>
    >
  >;
  /** Nothing new starts; running work finishes. */
  pause(
    run: AnyWorkflowRunRef,
    options: CommandOptions,
  ): Promise<
    CommandOutcomeOf<
      Self,
      Applied | AlreadyInTargetState,
      CommandReasonOf<Self, RunCommandTargetReason | CommandNotAllowedInState, CommandFaults, RecordedCommandFaults>
    >
  >;
  resume(
    run: AnyWorkflowRunRef,
    options: CommandOptions,
  ): Promise<
    CommandOutcomeOf<
      Self,
      Applied | AlreadyInTargetState,
      CommandReasonOf<Self, RunCommandTargetReason | CommandNotAllowedInState, CommandFaults, RecordedCommandFaults>
    >
  >;
  /** Lets a quarantined run go on after its cause is fixed; `quarantine` is its current one. */
  unblock(
    run: AnyWorkflowRunRef,
    options: CommandOptions & { readonly quarantine: QuarantineId },
  ): Promise<
    CommandOutcomeOf<
      Self,
      Applied | AlreadyInTargetState,
      CommandReasonOf<
        Self,
        RunCommandTargetReason | CommandNotAllowedInState | NotQuarantined | QuarantineNotCurrent,
        CommandFaults,
        RecordedCommandFaults
      >
    >
  >;
  /** Ends the workflow run as `FAILED` (`FAILED_BY_OPERATOR` or `FAILED_BY_RUN`) and cancels its open steps. */
  fail(
    run: AnyWorkflowRunRef,
    options: CommandOptions & { readonly runningSteps: RunningSteps },
  ): Promise<
    CommandOutcomeOf<
      Self,
      Applied | AlreadyInTargetState,
      CommandReasonOf<Self, RunCommandTargetReason | CommandNotAllowedInState, CommandFaults, RecordedCommandFaults>
    >
  >;
  /** Asks a durable-function run to end: it delivers the built-in end request once, and the code decides. A run still
   * open after `window` (> 0) ends cancelled. A graph run takes no end request, so the type refuses a `GraphRunRef`. */
  requestEnd(
    run: AnyDurableRunRef,
    options: CommandOptions & { readonly window: Duration },
  ): Promise<
    CommandOutcomeOf<
      Self,
      EndRequestRecorded | EarlierEndRequestKept,
      CommandReasonOf<Self, RunCommandTargetReason | CommandNotAllowedInState, CommandRequestEndFaults, RecordedRequestEndFaults>
    >
  >;
  /** Moves an open durable-function run to another registered version; its next wake-up checks the move by replay.
   * After a move, make a new typed ref from the definition of the target version. A graph run cannot move. */
  moveToVersion(
    run: AnyDurableRunRef,
    options: CommandOptions & { readonly version: number },
  ): Promise<
    CommandOutcomeOf<
      Self,
      VersionMoveRecorded,
      CommandReasonOf<
        Self,
        RunCommandTargetReason | CommandNotAllowedInState | VersionMoveChangesRunLimit | VersionMoveDropsBufferedSignal,
        CommandMoveVersionFaults,
        RecordedMoveVersionFaults
      >
    >
  >;
}

/** The options of a send. A key makes a keyed call: use `sendKeyed`. */
export interface SendOptions {
  readonly deadline?: Deadline | undefined;
  /** A duration or a time before the run may start. */
  readonly delay?: Duration | Date | Instant | undefined;
  /** 1 to 100. Absent: the priority of the queue. */
  readonly priority?: number | undefined;
  /** Absent: the retention of the task. A registered definition must use the value, or the send is refused
   * (`RETENTION_CLASS_NOT_REGISTERED`). */
  readonly retention?: Retention | undefined;
  /** Absent: the queue of the task. */
  readonly queue?: Queue | undefined;
  readonly key?: never;
}
export interface KeyedSendOptions extends Omit<SendOptions, "key"> {
  readonly key: Once;
}
/** The options of a start. A key makes a keyed call: use `startKeyed`. */
export interface StartOptions {
  /** > 0. Absent: the deadline of the version. */
  readonly deadline?: Duration | undefined;
  readonly delay?: Duration | Date | Instant | undefined;
  readonly priority?: number | undefined;
  /** Absent: the retention of the version. A registered definition must use the value, or the start is refused
   * (`RETENTION_CLASS_NOT_REGISTERED`). */
  readonly retention?: Retention | undefined;
  readonly key?: never;
}
export interface KeyedStartOptions extends Omit<StartOptions, "key"> {
  readonly key: Once;
}
/** One item of a batch send (no key: use `sendBatchKeyed`). */
export interface SendItem<I> extends SendOptions {
  readonly input: I;
}
export interface KeyedSendItem<I> extends KeyedSendOptions {
  readonly input: I;
}
/** One item of a batch start (no key: use `startBatchKeyed`). */
export interface StartItem<I> extends StartOptions {
  readonly input: I;
}
export interface KeyedStartItem<I> extends KeyedStartOptions {
  readonly input: I;
}
/** The options of a signal that declares `M`. `matchKey` (1 to 255 bytes): only a wait with this key takes it; given
 * exactly when the signal declares `matchKey: "REQUIRED"`. `dedupKey` (1 to 255 bytes): a second signal with this key
 * and payload is `"DUPLICATE"`, and a lost reply is repaired by the same call again. */
export type SignalOptions<M extends MatchKey = MatchKey> = { readonly dedupKey?: string | undefined } & MatchKeyOption<M>;
/** The options argument of a signal that declares `M`: required when the signal requires a match key. */
type SignalArguments<M extends MatchKey, Opt extends SignalOptions = SignalOptions> = M extends "REQUIRED"
  ? [options: Opt & MatchKeyOption<M>]
  : [options?: Opt & MatchKeyOption<M>];
/** The options of a signal-or-start in a caller transaction or a durable body: the start, the key, and the signal.
 * `dedupKey` is optional there: the commit, or the record of the run, decides whether the call exists. */
export type SignalOrStartOptions<M extends MatchKey = MatchKey> = KeyedStartOptions & SignalOptions<M>;
/** The options of a signal-or-start whose reply can be lost (`app`, `attempt.app`). `dedupKey` is required: it makes the
 * same call again safe, and the signal is delivered once. */
export type DedupedSignalOrStartOptions<M extends MatchKey = MatchKey> = SignalOrStartOptions<M> & {
  readonly dedupKey: string;
};

/** Who makes a write call: the app (`"APP"`) or `attempt.app` (`"NO_WAIT"`). */
type WriteCaller = "APP" | "NO_WAIT";
/** The refusal `Refused` of a call whose attempt lost its claim: only a call of `attempt.app` gives it. */
type LostClaimOf<Self extends WriteCaller, Refused> = Self extends "NO_WAIT" ? Refused : never;
/** The refusal of a lost claim, in the form of the repeat outcome `O`. A lost rerun is no call of `attempt.app`. */
type LostClaimOfRepeat<O> = O extends { readonly kind: "NOT_SENT" }
  ? NotSent<AttemptLostClaim>
  : O extends { readonly kind: "NOT_STARTED" }
    ? NotStarted<AttemptLostClaim>
    : O extends { readonly kind: "NOT_SIGNALED" }
      ? NotSignaled<AttemptLostClaim>
      : never;

/** The outcomes that `repeat` can give to the caller `Self`. A rerun is no call of `attempt.app`, so its `repeat` refuses
 * a `MAYBE_RERUN` by type. */
type RepeatOutcomeFor<Self extends WriteCaller> = Self extends "NO_WAIT"
  ? { readonly kind: Exclude<OutcomeKind, "RERUN" | "NOT_RERUN" | "MAYBE_RERUN"> }
  : unknown;

/** The calls that do not wait for another run, on the app and on `attempt.app`. horsies repeats a lost write and
 * retries a passing fault inside `giveUpAfter`, always with the same run id. */
interface WriteCalls<Self extends WriteCaller> {
  /** Sends a task run with no key. A lost reply is repaired by `app.repeat`. */
  send<I, O, E>(
    task: TaskDefinition<I, O, E>,
    input: NoInfer<I>,
    options?: SendOptions,
  ): Promise<SendOutcome<TaskRunRef<I, O, E>> | LostClaimOf<Self, NotSent<AttemptLostClaim>>>;
  /** Sends a task run with a key: `KEY_CONFLICT` is one more outcome, and a lost reply is repaired by the same call. */
  sendKeyed<I, O, E>(
    task: TaskDefinition<I, O, E>,
    input: NoInfer<I>,
    options: KeyedSendOptions,
  ): Promise<KeyedSendOutcome<TaskRunRef<I, O, E>> | LostClaimOf<Self, NotSent<AttemptLostClaim>>>;
  /** Sends every item in one transaction, or none (1 to 1,000 items). An item has no key. */
  sendBatch<I, O, E>(
    task: TaskDefinition<I, O, E>,
    items: readonly SendItem<NoInfer<I>>[],
  ): Promise<SendBatchOutcome<TaskRunRef<I, O, E>> | LostClaimOf<Self, NotSent<AttemptLostClaim>>>;
  /** Sends every keyed item in one transaction, or none (1 to 1,000 items). */
  sendBatchKeyed<I, O, E>(
    task: TaskDefinition<I, O, E>,
    items: readonly KeyedSendItem<NoInfer<I>>[],
  ): Promise<KeyedSendBatchOutcome<TaskRunRef<I, O, E>> | LostClaimOf<Self, NotSent<AttemptLostClaim>>>;
  /** Starts a workflow run with no key. A graph run is built by its first wake-up. */
  start<I, O, E>(
    workflow: DurableFunctionDefinition<I, O, E>,
    input: NoInfer<I>,
    options?: StartOptions,
  ): Promise<StartOutcome<DurableRunRef<I, O, E>> | LostClaimOf<Self, NotStarted<AttemptLostClaim>>>;
  start<I, O>(
    workflow: GraphDefinition<I, O>,
    input: NoInfer<I>,
    options?: StartOptions,
  ): Promise<StartOutcome<GraphRunRef<I, O>> | LostClaimOf<Self, NotStarted<AttemptLostClaim>>>;
  startKeyed<I, O, E>(
    workflow: DurableFunctionDefinition<I, O, E>,
    input: NoInfer<I>,
    options: KeyedStartOptions,
  ): Promise<KeyedStartOutcome<DurableRunRef<I, O, E>> | LostClaimOf<Self, NotStarted<AttemptLostClaim>>>;
  startKeyed<I, O>(
    workflow: GraphDefinition<I, O>,
    input: NoInfer<I>,
    options: KeyedStartOptions,
  ): Promise<KeyedStartOutcome<GraphRunRef<I, O>> | LostClaimOf<Self, NotStarted<AttemptLostClaim>>>;
  /** Starts every item in one transaction, or none (1 to 1,000 items). */
  startBatch<I, O, E>(
    workflow: DurableFunctionDefinition<I, O, E>,
    items: readonly StartItem<NoInfer<I>>[],
  ): Promise<StartBatchOutcome<DurableRunRef<I, O, E>> | LostClaimOf<Self, NotStarted<AttemptLostClaim>>>;
  startBatch<I, O>(
    workflow: GraphDefinition<I, O>,
    items: readonly StartItem<NoInfer<I>>[],
  ): Promise<StartBatchOutcome<GraphRunRef<I, O>> | LostClaimOf<Self, NotStarted<AttemptLostClaim>>>;
  startBatchKeyed<I, O, E>(
    workflow: DurableFunctionDefinition<I, O, E>,
    items: readonly KeyedStartItem<NoInfer<I>>[],
  ): Promise<KeyedStartBatchOutcome<DurableRunRef<I, O, E>> | LostClaimOf<Self, NotStarted<AttemptLostClaim>>>;
  startBatchKeyed<I, O>(
    workflow: GraphDefinition<I, O>,
    items: readonly KeyedStartItem<NoInfer<I>>[],
  ): Promise<KeyedStartBatchOutcome<GraphRunRef<I, O>> | LostClaimOf<Self, NotStarted<AttemptLostClaim>>>;
  /** Sends a signal with no reply type to a workflow run. The lost reply follows the dedup key. */
  signal<N extends string, P, M extends MatchKey, const Opt extends SignalOptions = {}>(
    run: AnyWorkflowRunRef,
    signal: SignalDefinition<N, P, never, M>,
    payload: NoInfer<P>,
    ...options: SignalArguments<M, Opt>
  ): Promise<SignalOutcome<SignalSent, SignalLostReply<Opt>> | LostClaimOf<Self, NotSignaled<AttemptLostClaim>>>;
  /** Sends a signal with the reply type `R` to a durable-function run (a graph takes no reply). Wait for the reply with
   * `app.waitReply(signaled.sent, ...)`. */
  signal<N extends string, P, R, M extends MatchKey, const Opt extends SignalOptions = {}>(
    run: AnyDurableRunRef,
    signal: SignalDefinition<N, P, R, M>,
    payload: NoInfer<P>,
    ...options: SignalArguments<M, Opt>
  ): Promise<SignalOutcome<SentAnswer<R>, SignalLostReply<Opt>> | LostClaimOf<Self, NotSignaled<AttemptLostClaim>>>;
  /** In one transaction: signals the open run of the key, or starts a run with the key and the signal. After a lost
   * reply the same call again is safe: the dedup key stops a second signal. */
  signalOrStart<I, O, E, N extends string, P, R, M extends MatchKey>(
    workflow: DurableFunctionDefinition<I, O, E>,
    input: NoInfer<I>,
    signal: SignalDefinition<N, P, R, M>,
    payload: NoInfer<P>,
    options: DedupedSignalOrStartOptions<M>,
  ): Promise<SignalOrStartOutcome<DurableRunRef<I, O, E>, SentAnswer<R>> | LostClaimOf<Self, NotSignaledOrStarted<AttemptLostClaim>>>;
  signalOrStart<I, O, N extends string, P, M extends MatchKey>(
    workflow: GraphDefinition<I, O>,
    input: NoInfer<I>,
    signal: SignalDefinition<N, P, never, M>,
    payload: NoInfer<P>,
    options: DedupedSignalOrStartOptions<M>,
  ): Promise<SignalOrStartOutcome<GraphRunRef<I, O>, SignalSent> | LostClaimOf<Self, NotSignaledOrStarted<AttemptLostClaim>>>;
  /** One read of the state of another run (not for polling loops in a task body). */
  state(run: AnyTaskRunRef): Promise<StateOutcome<TaskRunFacts>>;
  state(run: AnyWorkflowRunRef): Promise<StateOutcome<WorkflowRunFacts>>;
  /** The ref of a workflow run from its id alone, of the form that the run has (`form`: `"DURABLE_FUNCTION"` or
   * `"GRAPH"`), with its values left encoded. To make a ref of a form that the caller knows, use `DurableRunRef.ofId`
   * or `GraphRunRef.ofId`. */
  workflowRun(id: WorkflowRunId): Promise<Found<EncodedWorkflowRunRef> | NotRead<WorkflowRunReason>>;
  /** One read of the latest value that another run published under this name. */
  published<V>(run: AnyRunRef, published: PublishedValue<V>): Promise<PublishedOutcome<V>>;
  /** Repairs a lost send, start, signal or rerun that had no key (`LostReply<"ONLY_AS_REPEAT">`): it gives the first
   * call if it committed, else it applies the same request now, with the same run id. A lost write with a key is
   * repaired by the same call again, so the type refuses it here; so is the `MAYBE_…` of a command, a schedule create,
   * a schedule fire and a `signalOrStart` (see each outcome). */
  repeat<O extends RepeatOutcomeFor<Self>>(maybe: Repeatable<O>): Promise<O | LostClaimOf<Self, LostClaimOfRepeat<O>>>;
}

/** The calls of a task body that send, start, signal, read once or command. It has no wait: a body must not hold its
 * seat while another run needs one. A call commits only while the attempt holds its claim: after that it gives
 * `ATTEMPT_LOST_CLAIM`, and nothing was written. */
export interface NoWaitApp extends WriteCalls<"NO_WAIT">, RunCommands<"NO_WAIT"> {}

/** One attempt of a task run, as its body sees it. */
export interface Attempt {
  readonly output: OutputWriter;
  /** The same text in every attempt of this task run. Give it alone as the idempotency key of an outside system. */
  readonly operationKey: string;
  /** A number that grows with every attempt (and over a rerun chain). Give it only to a store that compares tokens. */
  readonly fencingToken: number;
  readonly app: NoWaitApp;
  readonly run: TaskRunId;
  /** 1-based attempt number (1 to 32,767). */
  readonly number: number;
  /** The worker that claimed this attempt, or `RanOnTestRuntime` when the test runtime ran it. */
  readonly worker: WorkerId | RanOnTestRuntime;
  /** The origin of this task run. */
  readonly origin: Origin;
  /** The origin of the root run of this run's tree (a rerun starts a new tree, so its root origin is `RerunOf` of its direct source). */
  readonly rootOrigin: Origin;
  /** The stop request that reached this attempt. A body with `"LEAVE_TO_BODY"` stops when it sees one: it returns the
   * `StopRequested` (see `TaskResult`). */
  stopRequest(): StopRequested | NoStopRequest;
  /** Aborts when the first stop request reaches this attempt while its body runs; aborted already when one reached it
   * before. Give it to a call that takes an `AbortSignal`, such as `fetch`: the call then rejects with an `AbortError`.
   * Catch that error, and return the `StopRequested` that `stopRequest()` gives. Each read gives the same signal. A body
   * that blocks its thread gets no event: it reads `stopRequest()`. */
  readonly stopSignal: AbortSignal;
  /** Publishes the latest value of a declared name of this task run. No outcome: horsies records a failure, and the
   * run goes on. */
  publish<V>(published: PublishedValue<V>, value: NoInfer<V>): Promise<void>;
  /** The latest value that this task run published under this name (an earlier attempt, or earlier in this one). */
  readPublished<V>(
    published: PublishedValue<V>,
  ): Promise<Published<V> | NotPublishedYet | NotRead<ValueErased | ReadPublishedFaults>>;
}

// =====================================================================================================================
// Inside a worker: durable functions
// =====================================================================================================================

/** The options of a task step. `endHooks`: 1 to 8 hooks that start when this step ends. */
interface StepOptions<I, O, E> {
  readonly deadline?: Deadline | undefined;
  readonly priority?: number | undefined;
  readonly endHooks?: readonly EndHook<StepEndHookInput<NoInfer<I>, NoInfer<O>, NoInfer<E>>>[] | undefined;
}
/** The candidates of a step call, a child call or a graph node whose definition the code picks at run time.
 * `among`: the definitions that this call can start. A pick outside the list quarantines the run: a durable function with
 * `STEP_NOT_IN_DEFINITIONS`, a graph with `GRAPH_BUILD_REFUSED`. */
export interface CandidateOptions<D> {
  readonly among?: readonly D[] | undefined;
}
/** One item of `ctx.startSteps`: an input with the options of `ctx.startStep`. */
export interface StepItem<I, O, E> extends StepOptions<I, O, E> {
  readonly input: NoInfer<I>;
}
/** The options of a child step. */
interface ChildOptions<I, O, E, N extends RunEndReason> {
  readonly deadline?: Duration | undefined;
  readonly priority?: number | undefined;
  readonly endHooks?: readonly EndHook<StepEndHookInput<NoInfer<I>, NoInfer<O>, NoInfer<E>, N>>[] | undefined;
}
/** What a child step ends with: its run end, or the release of the child at the end of the parent. */
type ChildStepEndReason = ChildEndReason | ChildStepReleased;
/** What a child of the parent `ChildAtParentEnd` does when its parent ends first. */
export type ChildAtParentEnd = "CANCEL" | "KEEP_RUNNING";

/** `ctx.runStep`: the value, a declared error of the task as itself (its code is its kind), or no output. */
export type StepOutcome<O, E> = Completed<O> | E | NotCompleted<StepEndReason>;
/** `ctx.runChild` of a durable function. */
export type DurableChildOutcome<O, E> = Completed<O> | E | NotCompleted<ChildEndReason>;
/** `ctx.runChild` of a graph. */
export type GraphChildOutcome<O> = Completed<O> | NotCompleted<ChildEndReason | EndJoinNotMet>;
/** What `passedUp` gives for the outcome `S` of a step or a child: `COMPLETED` and `NOT_COMPLETED` as they are, and each
 * declared error `E` as `Err<E>`. */
export type PassedUp<S> = S extends Completed | NotCompleted ? S : Err<S>;
/** `S`, when it is the outcome of a step or a child. `never` for an outcome with another kind of horsies (`NOT_SENT`,
 * `STILL_OPEN`, ...), which is no declared error. */
type StepOutcomeOnly<S extends { readonly kind: string }> =
  [Extract<S["kind"], Exclude<OutcomeKind, "COMPLETED" | "NOT_COMPLETED">>] extends [never] ? S : never;
/** The outcome of a step or a child, ready for a durable body to return its failure: `COMPLETED` and `NOT_COMPLETED` stay as
 * they are, and a declared error becomes `err(error)`. So a body passes every failure up with one
 * `if (outcome.kind !== "COMPLETED") return outcome;`. The compiler refuses the return when the errors of the body do not
 * include a declared error of the step. The call is not a look at the outcome, and neither
 * is a branch on the `ERR` that it gives: handle a failure on the outcome itself. A failure that the body does not return
 * and never looks at ends the run with `UNHANDLED_FAILED_OUTCOME`. */
export declare function passedUp<S extends { readonly kind: string }>(outcome: S & StepOutcomeOnly<S>): PassedUp<S>;

/** The context of a durable body. Every call is recorded; a replay gives the recorded answer. A recorded call answers
 * no passing fault and no lost reply (a replay handles them), so it has no `MAYBE_…` outcome. The body must not read
 * the clock, randomness, files, the network or the database directly. */
export interface WorkflowContext extends RunCommands<"RECORDED"> {
  /** Runs a task as a queued step and waits for its end. */
  runStep<I, O, E>(task: TaskDefinition<I, O, E>, input: NoInfer<I>, options?: StepOptions<I, O, E> & CandidateOptions<TaskDefinition<I, O, E>>): Promise<StepOutcome<O, E>>;
  /** Starts a queued task step with no wait; wait for it with `waitFirst` or `waitAll`. */
  startStep<I, O, E>(
    task: TaskDefinition<I, O, E>,
    input: NoInfer<I>,
    options?: StepOptions<I, O, E> & CandidateOptions<TaskDefinition<I, O, E>>,
  ): Promise<Pending<StepOutcome<O, E>>>;
  /** Starts one queued step of `task` for each item (1 to 10,000) with no wait, and gives their `Pending` in item order:
   * pass them to `waitAllList`. An item that a full run limit or a passed deadline refuses is a step that failed; the
   * other items start. */
  startSteps<I, O, E>(
    task: TaskDefinition<I, O, E>,
    items: readonly StepItem<I, O, E>[],
    options?: CandidateOptions<TaskDefinition<I, O, E>>,
  ): Promise<readonly Pending<StepOutcome<O, E>>[]>;
  /** Runs a short task in the seat of the wake-up, with no queue round trip. It takes no deadline and no priority. */
  runInlineStep<I, O, E>(
    task: TaskDefinition<I, O, E>,
    input: NoInfer<I>,
    options?: { readonly endHooks?: StepOptions<I, O, E>["endHooks"] } & CandidateOptions<TaskDefinition<I, O, E>>,
  ): Promise<StepOutcome<O, E>>;
  /** Runs a database step task in the step transaction of the horsies database. */
  runDatabaseStep<I, O, E>(
    task: DatabaseStepTaskDefinition<I, O, E>,
    input: NoInfer<I>,
    options?: { readonly endHooks?: StepOptions<I, O, E>["endHooks"] } & CandidateOptions<DatabaseStepTaskDefinition<I, O, E>>,
  ): Promise<StepOutcome<O, E>>;
  /** Starts a child workflow run and waits for its end. */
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
  /** Starts a child workflow run with no wait; `whenParentEnds` decides whether it is cancelled or keeps running when
   * this run ends first. */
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
  /** Sends a task run that lives outside this run; the run does not wait for it. */
  send<I, O, E>(
    task: TaskDefinition<I, O, E>,
    input: NoInfer<I>,
    options?: SendOptions,
  ): Promise<RecordedSendOutcome<TaskRunRef<I, O, E>>>;
  sendKeyed<I, O, E>(
    task: TaskDefinition<I, O, E>,
    input: NoInfer<I>,
    options: KeyedSendOptions,
  ): Promise<RecordedKeyedSendOutcome<TaskRunRef<I, O, E>>>;
  /** Starts a workflow run that lives outside this run. */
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
  /** A recorded read of the state of another run. */
  state(run: AnyTaskRunRef): Promise<Found<TaskRunFacts> | NotRead<RecordedStateReason>>;
  state(run: AnyWorkflowRunRef): Promise<Found<WorkflowRunFacts> | NotRead<RecordedStateReason>>;
  /** A recorded read of the latest value that another run published under this name. */
  published<V>(run: AnyRunRef, published: PublishedValue<V>): Promise<RecordedPublishedOutcome<V>>;
  /** Publishes the latest value of a declared name. No outcome. A value over the registered limit quarantines the run. */
  publish<V>(published: PublishedValue<V>, value: NoInfer<V>): Promise<void>;
  /** Replies to a signal that a wait took. A second reply to one signal is a defect (`HorsiesDefect`). */
  reply<R>(received: SignalReceived<string, unknown, R> & TakesReply<R>, value: NoInfer<R>): Promise<void>;
  /** Waits for one member, or for `until` (> 0 or a future time), and gives the answer of the member itself. It stops
   * no work. For more than one member: `waitFirst` or `waitAll`. */
  wait<A>(member: WaitMember<A>, options: { readonly until: Duration | Date | Instant }): Promise<A | TimeReached>;
  /** Waits for the first member, or for `until` (> 0 or a future time). 1 to 8 members, one form per count. The answer
   * names the member that came first by its position (`FIRST`, `SECOND`, ...; `value` is its answer), so two members
   * with the same answer type stay apart. `others` (absent: `"LET_RUN"`): what happens to the members that did not come
   * first. */
  waitFirst<A>(
    members: readonly [WaitMember<A>],
    options: { readonly until: Duration | Date | Instant; readonly others?: OtherMembers | undefined },
  ): Promise<First<A> | TimeReached>;
  waitFirst<A, B>(
    members: readonly [WaitMember<A>, WaitMember<B>],
    options: { readonly until: Duration | Date | Instant; readonly others?: OtherMembers | undefined },
  ): Promise<First<A> | Second<B> | TimeReached>;
  waitFirst<A, B, C>(
    members: readonly [WaitMember<A>, WaitMember<B>, WaitMember<C>],
    options: { readonly until: Duration | Date | Instant; readonly others?: OtherMembers | undefined },
  ): Promise<First<A> | Second<B> | Third<C> | TimeReached>;
  waitFirst<A, B, C, D>(
    members: readonly [WaitMember<A>, WaitMember<B>, WaitMember<C>, WaitMember<D>],
    options: { readonly until: Duration | Date | Instant; readonly others?: OtherMembers | undefined },
  ): Promise<First<A> | Second<B> | Third<C> | Fourth<D> | TimeReached>;
  waitFirst<A, B, C, D, E>(
    members: readonly [WaitMember<A>, WaitMember<B>, WaitMember<C>, WaitMember<D>, WaitMember<E>],
    options: { readonly until: Duration | Date | Instant; readonly others?: OtherMembers | undefined },
  ): Promise<First<A> | Second<B> | Third<C> | Fourth<D> | Fifth<E> | TimeReached>;
  waitFirst<A, B, C, D, E, F>(
    members: readonly [WaitMember<A>, WaitMember<B>, WaitMember<C>, WaitMember<D>, WaitMember<E>, WaitMember<F>],
    options: { readonly until: Duration | Date | Instant; readonly others?: OtherMembers | undefined },
  ): Promise<First<A> | Second<B> | Third<C> | Fourth<D> | Fifth<E> | Sixth<F> | TimeReached>;
  waitFirst<A, B, C, D, E, F, G>(
    members: readonly [
      WaitMember<A>, WaitMember<B>, WaitMember<C>, WaitMember<D>,
      WaitMember<E>, WaitMember<F>, WaitMember<G>,
    ],
    options: { readonly until: Duration | Date | Instant; readonly others?: OtherMembers | undefined },
  ): Promise<First<A> | Second<B> | Third<C> | Fourth<D> | Fifth<E> | Sixth<F> | Seventh<G> | TimeReached>;
  waitFirst<A, B, C, D, E, F, G, H>(
    members: readonly [
      WaitMember<A>, WaitMember<B>, WaitMember<C>, WaitMember<D>,
      WaitMember<E>, WaitMember<F>, WaitMember<G>, WaitMember<H>,
    ],
    options: { readonly until: Duration | Date | Instant; readonly others?: OtherMembers | undefined },
  ): Promise<First<A> | Second<B> | Third<C> | Fourth<D> | Fifth<E> | Sixth<F> | Seventh<G> | Eighth<H> | TimeReached>;
  /** Waits for every pending step and child (1 to 8 members); the answers keep their order. */
  waitAll<const M extends readonly Pending<unknown>[]>(
    members: M & { readonly length: WaitMemberCount },
  ): Promise<{ readonly [K in keyof M]: AnswerOf<M[K]> }>;
  /** Waits for every pending and `ChangeOf` member (1 to 8), or ends early at an `onSignal` arrival (such as
   * `EndRequest.arrival()`) or at `until`. */
  waitAll<
    const M extends readonly WaitMember<unknown, "Pending" | "ChangeOf">[],
    const S extends readonly WaitMember<unknown, "SignalArrival">[] = readonly [],
  >(
    members: M & { readonly length: WaitMemberCount },
    options: { readonly until: Duration | Date | Instant; readonly onSignal?: S | undefined },
  ): Promise<{ readonly [K in keyof M]: AnswerOf<M[K]> } | AnswerOf<S[number]> | TimeReached>;
  /** Waits for every pending member of a list of one kind (1 to 10,000). */
  waitAllList<A>(pending: readonly Pending<A>[]): Promise<readonly A[]>;
  waitAllList<A, const S extends readonly WaitMember<unknown, "SignalArrival">[] = readonly []>(
    members: readonly WaitMember<A, "Pending" | "ChangeOf">[],
    options: { readonly until: Duration | Date | Instant; readonly onSignal?: S | undefined },
  ): Promise<readonly A[] | AnswerOf<S[number]> | TimeReached>;
  /** Asks to stop 1 to 1,000 open steps (`STOPPED_BY_WORKFLOW_CODE`) and children (`CANCELLED_BY_PARENT`) that the run
   * no longer needs. An ended one keeps its outcome. */
  stopSteps(pending: readonly Pending<unknown>[]): Promise<void>;
  /** Waits with no worker held until `until` (> 0 or a future time). */
  sleep(until: Duration | Date | Instant): Promise<void>;
  /** Runs `compute` once and records its value with `value`; a replay gives the recorded value. For a value that is not
   * the same in every run (a random number). `compute` does no I/O and calls no horsies. */
  record<V>(value: Schema<V>, compute: () => V): Promise<Ok<V> | Err<InvalidCall<RecordedValueInvalid>>>;
  /** The recorded time of the database, with the microseconds that the core records. */
  now(): Promise<Instant>;
  /** A recorded new unique id text. */
  newId(): Promise<string>;
  /** Recorded: true in a run that first asks for `patch` after the deploy that adds it, false in a run that passed that
   * first call before the deploy. The first call decides: each later call gives the same answer, until a new segment. */
  patchApplies(patch: Patch): Promise<boolean>;
  /** The step places left in this segment before `maxStepsPerSegment` (`SEGMENT_FULL`). */
  segmentStepsLeft(): number;
  /** Goes on with this run in a fresh segment with the same run id: return the `NewSegment` value. `workflow` has the
   * name of this run (another name is a defect) and may name another registered version. */
  newSegment<I>(
    workflow: DurableFunctionDefinition<I, unknown, unknown>,
    input: NoInfer<I>,
  ): Ok<NewSegment> | Err<NewSegmentWithOpenSteps>;
  /** The origin of this workflow run. */
  origin(): Origin;
  /** The origin of the root run of this run's tree (a rerun starts a new tree, so its root origin is `RerunOf` of its direct source). */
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
/** A join: the rule of `waitsFor` and `completesWhen`. Joins nest (at most 16 levels, 16,384 items). */
export interface Join {
  readonly [brand]: "Join";
}
export type JoinMember = Node | Ended | Join;
/** The members of a join: at least one. A join built with none anyway is the check problem `GRAPH_JOIN_WITHOUT_MEMBERS`. */
export type JoinMembers = readonly [JoinMember, ...JoinMember[]];
export declare function AllOf(members: JoinMembers): Join;
export declare function AnyOf(members: JoinMembers): Join;
/** Holds when at least `minCompleted` members hold. */
export declare function QuorumOf(minCompleted: number, members: JoinMembers): Join;

/** The node-end reasons of a task node and of a durable child node. */
type GraphNodeEndReason = NodeEndReason | NodeSkipped | EndJoinNotMet;
/** How a graph node ended, as the input of another node gets it. `N`: its run-end reasons (a graph child node adds
 * `EndJoinNotMet`). */
export type NodeOutcome<O, E, N extends RunEndReason = NodeEndReason | NodeSkipped> =
  | Completed<O>
  | E
  | NotCompleted<N>
  | NodeNotEnded;

/** A node that runs a task or a child workflow. */
export interface WorkNode<O, E, N extends RunEndReason = NodeEndReason | NodeSkipped> extends Node {
  /** A stand-in for the value of the node, only for a field of the input of another node. Elsewhere it throws
   * `HorsiesDefect`. */
  value(): O;
  /** A stand-in for the outcome of the node, only for a field of the input of another node. */
  outcome(): NodeOutcome<O, E, N>;
}
/** A node that runs a child graph run: a work node whose end join is one more way to end with no output. The
 * a graph child node has its own type name, as in Python, so its outcome set is named. */
export type GraphChildNode<O> = WorkNode<O, never, GraphNodeEndReason>;
/** A node that waits for one signal (with no reply) until `until`. If `until` passes first, the node fails
 * (`SIGNAL_WAIT_TIMED_OUT`): a node that reads its `value()` is skipped, and an `.ended()` join goes on. */
export interface SignalWaitNode<P> extends Node {
  /** A stand-in for the payload of the signal, only for a field of the input of another node. */
  value(): P;
  /** A stand-in for the outcome of the node, only for a field of the input of another node. */
  outcome(): NodeOutcome<P, never>;
}
/** A durable timer node. */
export interface SleepNode extends Node {
  readonly sleep: true;
  /** A stand-in for the outcome of the node, only for a field of the input of another node. */
  outcome(): NodeOutcome<null, never>;
}
/** A node that holds a join and runs no work. */
export interface JoinNode extends Node {
  readonly join: Join;
  /** A stand-in for the outcome of the node, only for a field of the input of another node. */
  outcome(): NodeOutcome<null, never>;
}
/** A stand-in for the outcomes of `nodes`, in order, only for a field of the input of another node. */
export declare function outcomesOf<O, E, N extends RunEndReason>(nodes: readonly WorkNode<O, E, N>[]): readonly NodeOutcome<O, E, N>[];
/** A stand-in for the values of `nodes`, in order, only for a field of the input of another node (each one a completed
 * dependency). */
export declare function valuesOf<O>(nodes: readonly WorkNode<O, unknown, RunEndReason>[]): readonly O[];

/** The end rule of a graph: its output node and its end join. */
export interface GraphEnd<O> {
  readonly [brand]: "GraphEnd";
  readonly [phantom]?: O;
}
interface NodeOptions {
  /** The join that must hold before the node runs (absent: at once). */
  readonly waitsFor?: Join | undefined;
}
/** Builds the nodes of one graph run from its input. At most 10,000 nodes; node ids are unique (1 to 255 bytes). */
export interface GraphBuilder {
  /** A node that runs `task`. `publishAs`: the run publishes the value of the node under this name. `endHooks`: 1 to 8
   * hooks that start when this node ends. `among`: the build refuses a pick outside the list
   * (`NODE_DEFINITION_NOT_IN_CANDIDATES`). */
  task<I, O, E>(
    nodeId: string,
    task: TaskDefinition<I, O, E>,
    input: NoInfer<I>,
    options?: NodeOptions & CandidateOptions<TaskDefinition<I, O, E>> & {
      readonly deadline?: Deadline | undefined;
      /** The queue of the node's task run, in place of the task's queue. */
      readonly queue?: Queue | undefined;
      /** 1 to 100, 1 first; absent: the priority of the queue of the run. */
      readonly priority?: number | undefined;
      readonly publishAs?: PublishedValue<NoInfer<O>> | undefined;
      readonly endHooks?: readonly EndHook<StepEndHookInput<NoInfer<I>, NoInfer<O>, NoInfer<E>>>[] | undefined;
    },
  ): WorkNode<O, E>;
  /** A node that runs a child workflow run. */
  child<I, O, E>(
    nodeId: string,
    workflow: DurableFunctionDefinition<I, O, E>,
    input: NoInfer<I>,
    options?: NodeOptions & CandidateOptions<DurableFunctionDefinition<I, O, E>> & {
      readonly deadline?: Duration | undefined;
      readonly priority?: number | undefined;
      readonly endHooks?: readonly EndHook<StepEndHookInput<NoInfer<I>, NoInfer<O>, NoInfer<E>, ChildStepEndReason>>[] | undefined;
    },
  ): WorkNode<O, E>;
  /** A node that runs a child graph run: its end join is one more way for the node to end with no output. */
  child<I, O>(
    nodeId: string,
    workflow: GraphDefinition<I, O>,
    input: NoInfer<I>,
    options?: NodeOptions & CandidateOptions<GraphDefinition<I, O>> & {
      readonly deadline?: Duration | undefined;
      readonly priority?: number | undefined;
      readonly endHooks?:
        | readonly EndHook<StepEndHookInput<NoInfer<I>, NoInfer<O>, never, ChildStepEndReason | EndJoinNotMet>>[]
        | undefined;
    },
  ): GraphChildNode<O>;
  /** A node that waits for a signal until `until` (> 0, counted from when the node is ready, or a future time). */
  signalWait<N extends string, P, M extends MatchKey>(
    nodeId: string,
    signal: SignalDefinition<N, P, never, M>,
    options: NodeOptions & { readonly until: Duration | Date | Instant } & MatchKeyOption<M>,
  ): SignalWaitNode<P>;
  /** A durable timer node that completes after `until` (> 0, counted from when its join holds, or a future time). */
  sleep(nodeId: string, until: Duration | Date | Instant, options?: NodeOptions): SleepNode;
  /** A node that holds when `join` holds, with no work (one join for several nodes). */
  join(nodeId: string, join: Join): JoinNode;
  /** The run completes with the value of `output` when `completesWhen` holds; else it ends `END_JOIN_NOT_MET`. */
  end<O>(rule: { readonly output: WorkNode<O, unknown, RunEndReason> | SignalWaitNode<O>; readonly completesWhen: Join }): GraphEnd<O>;
  /** The origin of this graph run. */
  origin(): Origin;
  /** The origin of the root run of this run's tree (a rerun starts a new tree, so its root origin is `RerunOf` of its direct source). */
  rootOrigin(): Origin;
}

/** The input of a run end hook: the run, its input, and how it ended. */
export interface RunEndHookInput<I, O, E> {
  readonly run: WorkflowRunRef<I, O, E>;
  readonly input: I;
  readonly end: Completed<O> | E | NotCompleted<WorkflowRunEndReason | EndJoinNotMet>;
  readonly endKind: RunEndKind;
}
/** The input of a step end hook: the workflow run, the 1-based step number, the input of the step, and how it ended.
 * `N`: the run-end reasons of the step (a child step adds `ChildStepReleased`: the parent ended and released it). */
export interface StepEndHookInput<I, O, E, N extends RunEndReason = StepEndReason> {
  readonly run: WorkflowRunId;
  readonly step: number;
  readonly input: I;
  readonly end: Completed<O> | E | NotCompleted<N>;
  readonly endKind: StepEndKind;
}
// =====================================================================================================================
// Configuration: plain objects. `Horsies.create` checks each value; a bad value is a config problem.
// =====================================================================================================================

/** The horsies database. horsies never writes `url` to a log.
 * - `url`: required PostgreSQL connection URL.
 * - `poolSize`: the most connections of the pool of the process (default 15).
 * - `acquireTimeout`: max wait to acquire a connection from the pool (default 30 s).
 * - `recycleAfter`: max age before a pooled connection is recycled (default 30 minutes).
 * - `tcpUserTimeout`: TCP retransmit timeout on database sockets (default 30 s).
 * - `poolerSessionUrl`: direct session-mode URL used for advisory locks and notices when a transaction pooler sits in
 *   front of PostgreSQL (absent: direct connection via `url`).
 * - `logStatements`: log each SQL statement of the client as one INFO record on the `horsies.sql` logger (default
 *   false). */
export interface Database {
  readonly url: string;
  readonly poolSize?: number | undefined;
  readonly acquireTimeout?: Duration | undefined;
  readonly recycleAfter?: Duration | undefined;
  readonly tcpUserTimeout?: Duration | undefined;
  readonly poolerSessionUrl?: string | undefined;
  readonly logStatements?: boolean | undefined;
}
/** A separate application database: a caller transaction on it (`app.inTransaction(conn, { database: name }, body)`)
 * holds every call in its outbox table. horsies uses `url` to relay outbox rows and run live checks and never logs `url`.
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
/** Settings of the whole database, given once in `Definitions`. Defaults:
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
 *   It also limits the wake-ups in a row of a run whose statement the database refuses.
 * - `wakeUpTimeLimit`: max total wall time of one workflow wake-up (1 s to 1 h; default 60 s).
 * - `wakeUpTimeSlice`: max CPU/step slice before checkpointing within a wake-up (1 s to 10 min; default 10 s).
 * - `linger`: how long a wake-up keeps its seat for a task step, a child run or a signal (0 to 60 s; default 2 s).
 *   A due run or task that finds no free seat takes the seat at once. */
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
 *   each attempt that was running in it ends `ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS` (in `PROCESS_LOSS_CODES`). It runs
 *   again only if its retry policy lists that code; the retry runs alone in an isolated child process. A worker with
 *   no `isolated` processes starts one for it, in the place of one shared seat.
 * - `databaseStepConnections`: pooled horsies connections per child for database steps. Absent: as many as the pool of
 *   the wake-ups has, when a workflow of the kind of the group runs a database step. 0 disables database steps: the
 *   check refuses such a workflow.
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
 * - `prefetchBuffer`: attempts claimed ahead of available seats (absent: no prefetch; forbidden with the `clusterCap` of the definitions).
 * - `claimLease`: duration of a claimed attempt lease before recovery (1 s to 1 h; default 60 s).
 * - `beatInterval`: worker heartbeat cadence (1 s to 2 min; default 30 s).
 * - `selfStopAfter`: max time without a confirmed heartbeat before the worker self-stops (2 s to 1 h; default 120 s).
 * - `livenessMargin`: grace window beyond `selfStopAfter` before other workers declare this worker dead (1 s to 10 min; default 30 s).
 * - `shutdownWaitLimit`: max graceful wait for running work during shutdown/drain (default 300 s).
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
/** The scheduler of this process. `checkInterval`: how often due schedules are polled (whole seconds, 1 to 60; default 1 s).
 * A worker fires schedules, the ones of `Definitions` and the data schedules of the database (`schedules.create`), only
 * when its app has `scheduler`: `scheduler: {}` runs it with the defaults. `horsies check` gives the finding
 * `WORKER_HAS_NO_SCHEDULER` for a worker that lists schedules and has none. */
export interface Scheduler {
  readonly checkInterval?: Duration | undefined;
}
export type LogFormat = "TEXT" | "JSON";
/** Where a worker serves its Prometheus metrics and its health probes (`/metrics`, `/livez`, `/readyz`).
 *
 * - `port`: a TCP port, 1 to 65,535.
 * - `host`: the host name or IP address that it listens on, 1 to 253 bytes; an IPv6 address without brackets. With
 *   `"localhost"` (the default) only the same machine or container reaches it. `"0.0.0.0"` listens on every IPv4
 *   address, for a Prometheus or a Kubernetes probe that comes from outside. The endpoint has no authentication. */
export interface MetricsEndpoint {
  readonly port: number;
  readonly host?: string | undefined;
}
/** Logs, metrics and traces. Defaults: text logs, no metrics endpoint, no trace export. */
export interface Telemetry {
  readonly logs?: LogFormat | undefined;
  readonly metrics?: MetricsEndpoint | undefined;
  readonly otlpTraceEndpoint?: string | undefined;
}
/** A logger of the core. The names are those of the Python client, so a record has the same logger in every client. */
export type LoggerName =
  | "horsies.app"
  | "horsies.bridge"
  | "horsies.broker"
  | "horsies.cli"
  | "horsies.codec"
  | "horsies.core"
  | "horsies.db"
  | "horsies.lifecycle"
  | "horsies.listener"
  | "horsies.monitoring"
  | "horsies.scheduler"
  | "horsies.scheduler.state"
  | "horsies.sql"
  | "horsies.telemetry"
  | "horsies.web"
  | "horsies.worker"
  | "horsies.workflow.engine"
  | "horsies.workflow.handle"
  | "horsies.workflow.recovery";
/** A key of the thresholds: a logger, or a dotted parent of loggers. */
export type LoggerKey = LoggerName | "horsies" | "horsies.workflow";
/** The level of one record. */
export type LogLevel = "TRACE" | "DEBUG" | "INFO" | "WARNING" | "ERROR";
/** The lowest level that a logger forwards. `CRITICAL` forwards no record. */
export type LogThreshold = LogLevel | "CRITICAL";
/** The value of one field of a record. */
export type LogFieldValue =
  | { readonly kind: "FLAG"; readonly value: boolean }
  | { readonly kind: "INTEGER"; readonly value: bigint }
  | { readonly kind: "FLOAT"; readonly value: number }
  | { readonly kind: "TEXT"; readonly text: string };
/** One field of a record other than its message. */
export interface LogField {
  readonly name: string;
  readonly value: LogFieldValue;
}
/** Where in the core's source a record was written. */
export type LogSource =
  | { readonly kind: "KNOWN"; readonly file: string; readonly line: number }
  | { readonly kind: "UNKNOWN" };
/** One log record of the core. */
export interface LogRecord {
  readonly logger: LoggerName;
  readonly level: LogLevel;
  readonly message: string;
  readonly fields: readonly LogField[];
  readonly time: Instant;
  /** The name of the core thread that wrote the record. */
  readonly thread: string;
  readonly source: LogSource;
}
/** A sink of log records. It runs on the JavaScript thread, with one batch at a time, and returns when it took the
 * batch. It is sync: its type refuses an async function. A batch that the sink throws on goes to stderr. */
export type LogSink = (records: readonly LogRecord[]) => undefined;
/** Where the log records go: one line per record on stderr (the default), or a sink function. */
export type LogSinkSetting = { readonly kind: "STDERR" } | { readonly kind: "FUNCTION"; readonly sink: LogSink };
/** A default threshold, and thresholds by key. A key applies to the logger of its name and to the loggers below it in
 * the dotted names; the longest key that applies wins. */
export interface LogLevels {
  readonly default: LogThreshold;
  readonly loggers?: Readonly<Partial<Record<LoggerKey, LogThreshold>>> | undefined;
}
/** What `configureLogging` changes. An absent member keeps its setting. */
export interface LoggingOptions {
  readonly sink?: LogSinkSetting | undefined;
  readonly levels?: LogLevels | undefined;
}
/** Sets the thresholds and the sink of the log records of this process. It starts no core and can run at any time; a
 * program calls it where it loads, so that its worker and its worker children take the same settings. With no call, a
 * worker and its children write INFO and above, and another process writes WARNING and above. */
export declare function configureLogging(options: LoggingOptions): void;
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


/** The closed list of configuration, static-check and live-check problem codes. */
export type CheckProblemCode =
  | "NODE_ID_REPEATED"
  | "NODE_ID_INVALID"
  | "NODE_VALUE_USED_OUTSIDE_INPUT"
  | "NODE_INPUT_NOT_A_DEPENDENCY"
  | "NODE_VALUE_NOT_REQUIRED_BY_WAITS_FOR"
  | "NODE_OF_ANOTHER_BUILDER"
  | "QUORUM_ABOVE_DEPENDENCY_COUNT"
  | "QUORUM_NOT_ABOVE_ZERO"
  | "GRAPH_TOO_MANY_NODES"
  | "GRAPH_TOO_LARGE"
  | "GRAPH_JOIN_TREE_TOO_DEEP"
  | "GRAPH_JOIN_TREE_TOO_LARGE"
  | "GRAPH_BUILDER_READS_CLOCK"
  | "GRAPH_BUILDER_RAISED_ON_CHECK_INPUT"
  | "SINK_NODE_NOT_IN_END_JOIN"
  | "OUTPUT_NODE_NOT_REQUIRED_BY_END_JOIN"
  | "RUN_LIMIT_KEY_OF_ANOTHER_INPUT"
  | "RUN_LIMIT_WAIT_CYCLE"
  | "LIMITED_WORKFLOW_WITHOUT_DEADLINE"
  | "SIGNAL_NAME_RESERVED"
  | "GRAPH_SIGNAL_WAIT_OF_END_REQUEST"
  | "SIGNAL_MATCH_KEY_MISSING"
  | "SIGNAL_MATCH_KEY_NOT_TAKEN"
  | "ERROR_CODE_TEXT_INVALID"
  | "ERROR_CODE_REPEATED"
  | "ERROR_CODE_RESERVED"
  | "RETRY_CODE_NOT_DECLARED_BY_TASK"
  | "RETRY_CODE_NAMED_TWICE"
  | "RETRY_ON_UNHANDLED_MAYBE_OUTCOME"
  | "VALUE_OUT_OF_BOUND"
  | "DURATION_NOT_WHOLE_MICROSECONDS"
  | "NAME_INVALID"
  | "DEFINITION_REFERENCED_NOT_LISTED"
  | "END_HOOK_TARGET_NOT_QUEUED_TASK"
  | "DEFINITION_LIST_ABOVE_MAXIMUM"
  | "DATABASE_URL_MALFORMED"
  | "POOLER_SESSION_URL_EQUALS_DATABASE_URL"
  | "WORKFLOW_POLICY_MISSING"
  | "WORKER_HAS_NO_CHILD_PROCESSES"
  | "WORKER_SERVES_NO_QUEUE"
  | "WAKE_UP_SLICE_AND_LINGER_NOT_BELOW_TIME_LIMIT"
  | "SELF_STOP_NOT_ABOVE_BEAT_INTERVAL"
  | "CLUSTER_CAP_WITH_PREFETCH"
  | "TASK_NAME_REPEATED"
  | "WORKFLOW_VERSION_LISTED_TWICE"
  | "QUEUE_NAME_REPEATED"
  | "SIGNAL_NAME_REPEATED"
  | "SIGNAL_BUFFER_LIMIT_CONFLICT"
  | "PUBLISHED_VALUE_NAME_REPEATED"
  | "RUN_LIMIT_NAME_REPEATED"
  | "SCHEDULE_NAME_REPEATED"
  | "WORKFLOW_FORM_MISMATCH"
  | "SCHEDULE_INPUT_DOES_NOT_FIT"
  | "DURABLE_BODY_READS_CLOCK"
  | "DURABLE_BODY_READS_RANDOMNESS"
  | "DURABLE_BODY_CALLS_NETWORK"
  | "DURABLE_BODY_CALLS_DATABASE"
  | "END_HOOK_COUNT_ABOVE_MAXIMUM"
  | "SIGNAL_NOT_DECLARED"
  | "PUBLISHED_VALUE_NOT_DECLARED"
  | "SLEEP_LONGER_THAN_DEADLINE"
  | "EXECUTION_MODE_NOT_SUPPORTED_BY_CLIENT"
  | "NODE_DEFINITION_NOT_IN_DEFINITIONS"
  | "NODE_DEFINITION_NOT_IN_CANDIDATES"
  | "NODE_QUEUE_NOT_IN_DEFINITIONS"
  | "GRAPH_NESTS_ITSELF_WITHOUT_WAITS_FOR"
  | "CHILD_NESTING_CANNOT_END"
  | "RUN_LIMIT_KEY_IS_NODE_REFERENCE"
  | "NODE_INPUT_TOO_LARGE"
  | "DURATION_NOT_ABOVE_ZERO"
  | "EXECUTION_MODE_BODY_KIND_MISMATCH"
  | "CERTAIN_CRASH_RETRY_WITHOUT_LOSS_CODES"
  | "RETRY_POLICY_HAS_NO_CODES"
  | "INLINE_STEP_TIMEOUT_NOT_BELOW_WAKE_UP_TIME_LIMIT"
  | "INLINE_STEP_OF_LIMITED_TASK"
  | "DURABLE_BODY_READS_ENVIRONMENT"
  | "DURABLE_BODY_READS_FILE"
  | "DURABLE_BODY_CONCURRENCY_PRIMITIVE"
  | "STEP_CALL_NOT_IN_DEFINITIONS"
  | "INLINE_STEP_ISOLATION_REFUSED"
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
  | "VERSION_DEFINITION_CONFLICT"
  | "WORKFLOW_FORM_CONFLICT"
  | "VERSION_WITH_OPEN_RUNS_REMOVED"
  | "IDLE_TRANSACTION_TIMEOUT_NOT_BELOW_WAKE_UP_TIME_LIMIT"
  | "STORED_OUTCOME_TYPE_CHANGED"
  | "AWAITED_SIGNAL_REMOVED"
  | "REFERENCED_TASK_REMOVED"
  | "BUILDER_WITH_PENDING_CHILD_CHANGED"
  | "APP_DATABASE_OUTBOX_MISSING"
  | "APP_DATABASE_OUTBOX_SCHEMA_OLD"
  | "APP_DATABASE_OUTBOX_OF_ANOTHER_INSTALLATION"
  | "CONNECTIONS_ABOVE_SERVER_LIMIT"
  | "WORKERS_DISAGREE_ON_TASK_MODE"
  | "WORKERS_DISAGREE_ON_TASK_QUEUE_OR_OPTIONS"
  | "WAITING_WORK_ON_UNSERVED_ROUTE"
  | "WORKERS_DISAGREE_ON_CLUSTER_SETTINGS"
  | "WORKERS_DISAGREE_ON_SCHEDULES"
  | "RUN_LIMIT_DEFINITION_CONFLICT"
  | "RUN_LIMIT_LIVE_MAX_OPEN_DIFFERS_FROM_INITIAL"
  | "TASK_RUN_LIMIT_CONFLICT"
  | "SCHEDULE_NAME_OWNED_BY_DATA"
  | "SCHEDULE_NAME_OWNED_BY_OTHER_SET"
  | "CHILD_PROCESS_EXIT_NOT_SEEN"
  | "SYNCHRONOUS_REPLICATION_OFF"
  | "SERVER_DEFAULT_ISOLATION_NOT_READ_COMMITTED"
  | "IDLE_TRANSACTION_TIMEOUT_OFF"
  | "SHARED_LOCK_TABLE_SMALL_FOR_BATCHES"
  | "VALUE_CODEC_CANNOT_DECODE"
  | "TASK_RUNS_WITHOUT_LIVE_WORKER"
  | "SCHEDULE_STORED_INPUT_DOES_NOT_FIT"
  | "GRAPH_BUILDER_REMOVED_WITH_UNBUILT_RUNS"
  | "APP_DATABASE_IS_HORSIES_DATABASE"
  | "APP_DATABASE_UNREADABLE"
  | "SERVER_CONNECTION_LIMIT_UNREADABLE"
  | "BODY_SOURCE_NOT_AVAILABLE"
  | "BODY_SCAN_BOUND_REACHED"
  | "GRAPH_CHECK_INPUT_DOES_NOT_ENCODE"
  | "CANCEL_GRACE_ON_BLOCKING_SHARED_TASK"
  | "WORKER_HAS_NO_SEAT_FOR_TASK_MODE"
  | "WORKER_HAS_NO_DATABASE_STEP_CONNECTIONS"
  | "WORKER_HAS_NO_SCHEDULER"
  | "TIME_ZONE_UNKNOWN"
  | "CRON_EXPRESSION_MALFORMED"
  | "DURATION_NOT_WHOLE_SECONDS"
  | "GRAPH_JOIN_WITHOUT_MEMBERS"
  | "GRAPH_JOIN_MEMBER_REPEATED"
  | "OUTPUT_NODE_HAS_NO_VALUE"
  | "NODE_VALUE_OF_NODE_WITHOUT_VALUE"
  | "DURATION_NOT_WHOLE_DAYS"
  | "TEXT_NOT_UTF8"
  | "APP_DATABASE_NAME_REPEATED"
  | "CONFIG_KEY_UNKNOWN"
  | "RECORD_UNION_MEMBERS_OVERLAP"
  | "SCHEDULE_LIMIT_KEY_INVALID"
  | "WAIT_TARGETS_NOT_DECLARED"
  | "NAME_TEXT_INVALID"
  | "ERROR_DATA_MEMBER_RESERVED"
  | "ENDED_NODE_REQUIRED_BY_END_JOIN"
  | "WAIT_TARGET_NOT_NAMED"
  | "STOP_REQUEST_NOT_READ";

/** What a problem or a finding of `Horsies.create`, `check` or `ops.checkLive` is about (a task, a workflow version, a
 * schedule, a queue, a run limit, a setting), as the core writes it: `task charge`, `workflow order version 2`,
 * `schedule nightly`. `text`: 1 to 1,024 bytes; a longer text is cut and ends with the truncation mark. */
export interface CheckSubject {
  readonly text: string;
}
/** Why a problem has no place in the user's source. */
export type NoSourceCause =
  | "SERVER_SETTING"
  | "RUNTIME_STATE"
  | "REMOVED_FROM_THIS_BUILD"
  | "BUILD_SETTING"
  | "NOT_CAPTURED";
/** A place in a source file of the user's program; `line` and `column` count from 1. */
export interface SourceLocation {
  readonly file: string;
  readonly line: number;
  readonly column: number;
}
/** A problem with no place in the user's source; `cause` says why. */
export interface NoSourceLocation {
  readonly cause: NoSourceCause;
}
/** Where a problem is in the user's source, or why it has no source location. */
export type ProblemLocation = SourceLocation | NoSourceLocation;
/** One problem or finding of a check: its severity (`"PROBLEM"` blocks a start or a deploy; `"FINDING"` does not), its
 * code, its subject, what happened, and where. `remedy` is derived from `code`. */
export interface ConfigProblem {
  readonly severity: "PROBLEM" | "FINDING";
  readonly code: CheckProblemCode;
  readonly subject: CheckSubject;
  readonly detail: string;
  readonly location: ProblemLocation;
}
/** An option of a definition that has a default. */
export type DefaultedOption = "QUEUE" | "RETRY" | "RETENTION" | "CANCEL_GRACE" | "OUTPUT_LIMIT";
/** A default that a definition uses: the option, and its value as `check` prints it (`default (priority 50)`,
 * `none (at most one attempt)`, `7 days`, `forever`, `5 s`). */
export interface UsedDefault {
  readonly option: DefaultedOption;
  readonly value: string;
}
/** The defaults that one definition uses: at least one. `subject`: the task or the workflow version. */
export interface DefinitionDefaults {
  readonly subject: CheckSubject;
  readonly used: readonly [UsedDefault, ...UsedDefault[]];
}
/** `check` found no problem that blocks a start. `findings` lists what does not block: a body that the check could
 * not read (for example a body with no source), a target that the check cannot name beside an `otherTargets`, and a stop
 * request that a body does not ask for.
 * `defaults` lists the defaults that each definition uses (queue, retry, retention, cancel grace), in the order of
 * the definitions; `horsies check` prints one line for each: `[DEFAULT] queue (task charge): default (priority 50)`. */
export interface CheckPassed {
  readonly definitions: number;
  readonly buildersRun: number;
  readonly findings: readonly ConfigProblem[];
  readonly defaults: readonly DefinitionDefaults[];
}
/** The checks of `horsies check`, from code, with no worker and no database: every definition, every graph builder on
 * its check inputs, every retry policy, end hook and run-limit key, and the scan of durable bodies. It
 * reads the source files that declare the definitions. */
export declare function check(definitions: Definitions): Ok<CheckPassed> | Err<InvalidConfig>;

// =====================================================================================================================
// Caller transactions (the model: `model/calls-transactions.toml`)
// =====================================================================================================================

/** The driver client of the caller (for example node-postgres `PoolClient`). horsies writes its rows through it. */
export interface CallerConnection {
  query(text: string, params?: readonly unknown[]): Promise<unknown>;
}

/** What a statement of a database step answers. */
export interface StatementAnswer {
  /** Each row is the list of its values in column order. A statement with no result set answers no row. */
  readonly rows: ReadonlyArray<ReadonlyArray<unknown>>;
  /** The rows that the command read or wrote, also when it answers none of them (`UPDATE` with no `RETURNING`). `null`:
   * the command has no count (`CREATE TABLE`, `SET`). */
  readonly rowCount: number | null;
}

/** The rules of horsies for a statement of a database step.
 * - `NO_OPEN_STEP`: the body of the step has ended. The statement did not run.
 * - `TRANSACTION_CONTROL`: the statement starts with a word that controls the transaction (`COMMIT`, `ROLLBACK`,
 *   `SAVEPOINT`). It did not run.
 * - `TRANSACTION_ABORTED`: an earlier statement of the transaction failed, or an earlier call in it was refused, so the
 *   transaction can only roll back. The statement did not run.
 * - `ANSWER_TOO_LARGE`: the statement ran and answered more than 10,000 rows.
 * - `COLUMN_TYPE_NOT_SUPPORTED`: the statement ran and answered a column of a type that no value holds. Cast the column in
 *   the statement (`ids::text`).
 * - `PARAMETER_REFUSED`: a parameter has a type or a value that no statement takes. The statement did not run. */
export type StatementRefusalCode =
  | "NO_OPEN_STEP"
  | "TRANSACTION_CONTROL"
  | "TRANSACTION_ABORTED"
  | "ANSWER_TOO_LARGE"
  | "COLUMN_TYPE_NOT_SUPPORTED"
  | "PARAMETER_REFUSED";

/** Why a statement of a database step failed.
 * - `REFUSED_BY_DATABASE`: the database refused the statement. The transaction of the step can only roll back. `sqlstate`:
 *   the SQLSTATE that the database gave.
 * - `CONNECTION_LOST`: the connection of the step was lost, or the statement was not sent on it. Nothing of the
 *   transaction of the step commits, whatever the body does next. The step is not recorded and uses no attempt of its
 *   retry policy: the next wake-up runs its body again.
 * - `REFUSED_BY_HORSIES`: horsies refused the statement, or the answer of a statement that ran. `code`: the rule that it
 *   broke. */
export type StatementFailureCause =
  | { readonly kind: "REFUSED_BY_DATABASE"; readonly sqlstate: string }
  | { readonly kind: "CONNECTION_LOST" }
  | { readonly kind: "REFUSED_BY_HORSIES"; readonly code: StatementRefusalCode };

/** A statement of a database step that the database or horsies refused, or that a lost connection ended. `query` of the
 * step connection rejects with it. `cause` says which of the three it is. */
export declare class DatabaseStatementFailed extends Error {
  readonly cause: StatementFailureCause;
}

/** The connection of a database step body: its statements run in the transaction of the step, which commits or rolls back
 * with the step. A statement that controls the transaction (`COMMIT`, `ROLLBACK`, `SAVEPOINT`) is refused.
 *
 * A parameter is `null`, a `boolean`, a `number`, a `bigint`, a `string`, a `Uint8Array`, a `Date`, or another object or an
 * array (as `jsonb`). An answered value has one of these types: cast a column of another type in the statement
 * (`ids::text`). One statement answers at most 10,000 rows. */
export interface StepConnection {
  /** Runs one statement and answers its rows and the row count of its command. */
  query(text: string, params?: readonly unknown[]): Promise<StatementAnswer>;
}

/** `tx.now`: the calls that horsies writes in the caller transaction (`…_ON_COMMIT`). The run exists if and only if the
 * transaction commits, and a refusal comes before the commit. A new run with no key is written there: a send, a start, a
 * batch of each, and a rerun. Every other call is in `tx.afterCommit`. Nothing of the run executes at the call: a worker
 * takes it after the commit. */
export interface CallsNow {
  send<I, O, E>(
    task: TaskDefinition<I, O, E>,
    input: NoInfer<I>,
    options?: SendOptions,
  ): Promise<TransactionSendOutcome<TaskRunRef<I, O, E>>>;
  /** 1 to 1,000 items. */
  sendBatch<I, O, E>(
    task: TaskDefinition<I, O, E>,
    items: readonly SendItem<NoInfer<I>>[],
  ): Promise<TransactionSendBatchOutcome<TaskRunRef<I, O, E>>>;
  start<I, O, E>(
    workflow: DurableFunctionDefinition<I, O, E>,
    input: NoInfer<I>,
    options?: StartOptions,
  ): Promise<TransactionStartOutcome<DurableRunRef<I, O, E>>>;
  start<I, O>(
    workflow: GraphDefinition<I, O>,
    input: NoInfer<I>,
    options?: StartOptions,
  ): Promise<TransactionStartOutcome<GraphRunRef<I, O>>>;
  /** 1 to 1,000 items. */
  startBatch<I, O, E>(
    workflow: DurableFunctionDefinition<I, O, E>,
    items: readonly StartItem<NoInfer<I>>[],
  ): Promise<TransactionStartBatchOutcome<DurableRunRef<I, O, E>>>;
  startBatch<I, O>(
    workflow: GraphDefinition<I, O>,
    items: readonly StartItem<NoInfer<I>>[],
  ): Promise<TransactionStartBatchOutcome<GraphRunRef<I, O>>>;
  rerun<I, O, E>(source: TaskRunRef<I, O, E>, options: CommandOptions): Promise<TransactionRerunTaskOutcome<TaskRunRef<I, O, E>>>;
  rerun<I, O, E>(
    source: DurableRunRef<I, O, E>,
    options: CommandOptions,
  ): Promise<TransactionRerunWorkflowOutcome<DurableRunRef<I, O, E>>>;
  rerun<I, O>(source: GraphRunRef<I, O>, options: CommandOptions): Promise<TransactionRerunWorkflowOutcome<GraphRunRef<I, O>>>;
}

/** `tx.afterCommit`: the held calls (`…_HELD`). The transaction stores the call in one row, and horsies applies it after
 * the commit, so no horsies writer waits for the transaction of the caller. The apply can refuse the call when the
 * transaction has already committed: `app.callAnswer(held.call)` reads its answer. A rollback leaves no call. */
export interface CallsAfterCommit {
  sendKeyed<I, O, E>(
    task: TaskDefinition<I, O, E>,
    input: NoInfer<I>,
    options: KeyedSendOptions,
  ): Promise<TransactionKeyedSendOutcome<TaskRunRef<I, O, E>>>;
  /** 1 to 1,000 keyed items. */
  sendBatchKeyed<I, O, E>(
    task: TaskDefinition<I, O, E>,
    items: readonly KeyedSendItem<NoInfer<I>>[],
  ): Promise<TransactionKeyedSendBatchOutcome<TaskRunRef<I, O, E>>>;
  startKeyed<I, O, E>(
    workflow: DurableFunctionDefinition<I, O, E>,
    input: NoInfer<I>,
    options: KeyedStartOptions,
  ): Promise<TransactionKeyedStartOutcome<DurableRunRef<I, O, E>>>;
  startKeyed<I, O>(
    workflow: GraphDefinition<I, O>,
    input: NoInfer<I>,
    options: KeyedStartOptions,
  ): Promise<TransactionKeyedStartOutcome<GraphRunRef<I, O>>>;
  startBatchKeyed<I, O, E>(
    workflow: DurableFunctionDefinition<I, O, E>,
    items: readonly KeyedStartItem<NoInfer<I>>[],
  ): Promise<TransactionKeyedStartBatchOutcome<DurableRunRef<I, O, E>>>;
  startBatchKeyed<I, O>(
    workflow: GraphDefinition<I, O>,
    items: readonly KeyedStartItem<NoInfer<I>>[],
  ): Promise<TransactionKeyedStartBatchOutcome<GraphRunRef<I, O>>>;
  /** The apply finds its run after the commit, so a signal to a run that the same transaction starts arrives. */
  signal<N extends string, P, M extends MatchKey>(
    run: AnyWorkflowRunRef,
    signal: SignalDefinition<N, P, never, M>,
    payload: NoInfer<P>,
    ...options: SignalArguments<M>
  ): Promise<TransactionSignalOutcome<SignalSent>>;
  signal<N extends string, P, R, M extends MatchKey>(
    run: AnyDurableRunRef,
    signal: SignalDefinition<N, P, R, M>,
    payload: NoInfer<P>,
    ...options: SignalArguments<M>
  ): Promise<TransactionSignalOutcome<SentAnswer<R>>>;
  signalOrStart<I, O, E, N extends string, P, R, M extends MatchKey>(
    workflow: DurableFunctionDefinition<I, O, E>,
    input: NoInfer<I>,
    signal: SignalDefinition<N, P, R, M>,
    payload: NoInfer<P>,
    options: SignalOrStartOptions<M>,
  ): Promise<TransactionSignalOrStartOutcome<DurableRunRef<I, O, E>, SentAnswer<R>>>;
  signalOrStart<I, O, N extends string, P, M extends MatchKey>(
    workflow: GraphDefinition<I, O>,
    input: NoInfer<I>,
    signal: SignalDefinition<N, P, never, M>,
    payload: NoInfer<P>,
    options: SignalOrStartOptions<M>,
  ): Promise<TransactionSignalOrStartOutcome<GraphRunRef<I, O>, SignalSent>>;
  rerunKeyed<R extends AnyRunRef>(
    source: R,
    options: CommandOptions & { readonly key: Once },
  ): Promise<TransactionRerunKeyedOutcome<R>>;
}

/** The open transaction of the caller on the horsies database (or the step transaction of a database step task). Its two
 * objects say when a call takes effect.
 * - `now` writes the call in the transaction.
 * - `afterCommit` holds the call, which horsies applies after the commit.
 * - A failed call leaves the transaction able only to roll back: PostgreSQL turns its `COMMIT` into a rollback. So a
 *   call here has no `MAYBE_…`: the commit decides.
 * - `connection` runs application SQL in the same transaction. */
export interface CallerTransaction<Conn extends CallerConnection = StepConnection> {
  readonly connection: Conn;
  readonly now: CallsNow;
  readonly afterCommit: CallsAfterCommit;
}

/** `tx.afterCommit` of a transaction on an app database. Every call writes one outbox row and is held (`…_HELD`); horsies
 * relays and applies it after the commit. The apply can refuse the call: `app.callAnswer(held.call)` reads its answer. */
export interface OutboxCallsAfterCommit {
  send<I, O, E>(
    task: TaskDefinition<I, O, E>,
    input: NoInfer<I>,
    options?: SendOptions,
  ): Promise<OutboxSendOutcome<TaskRunRef<I, O, E>>>;
  sendKeyed<I, O, E>(
    task: TaskDefinition<I, O, E>,
    input: NoInfer<I>,
    options: KeyedSendOptions,
  ): Promise<OutboxKeyedSendOutcome<TaskRunRef<I, O, E>>>;
  sendBatch<I, O, E>(
    task: TaskDefinition<I, O, E>,
    items: readonly SendItem<NoInfer<I>>[],
  ): Promise<OutboxSendBatchOutcome<TaskRunRef<I, O, E>>>;
  sendBatchKeyed<I, O, E>(
    task: TaskDefinition<I, O, E>,
    items: readonly KeyedSendItem<NoInfer<I>>[],
  ): Promise<OutboxKeyedSendBatchOutcome<TaskRunRef<I, O, E>>>;
  start<I, O, E>(
    workflow: DurableFunctionDefinition<I, O, E>,
    input: NoInfer<I>,
    options?: StartOptions,
  ): Promise<OutboxStartOutcome<DurableRunRef<I, O, E>>>;
  start<I, O>(
    workflow: GraphDefinition<I, O>,
    input: NoInfer<I>,
    options?: StartOptions,
  ): Promise<OutboxStartOutcome<GraphRunRef<I, O>>>;
  startKeyed<I, O, E>(
    workflow: DurableFunctionDefinition<I, O, E>,
    input: NoInfer<I>,
    options: KeyedStartOptions,
  ): Promise<OutboxKeyedStartOutcome<DurableRunRef<I, O, E>>>;
  startKeyed<I, O>(
    workflow: GraphDefinition<I, O>,
    input: NoInfer<I>,
    options: KeyedStartOptions,
  ): Promise<OutboxKeyedStartOutcome<GraphRunRef<I, O>>>;
  startBatch<I, O, E>(
    workflow: DurableFunctionDefinition<I, O, E>,
    items: readonly StartItem<NoInfer<I>>[],
  ): Promise<OutboxStartBatchOutcome<DurableRunRef<I, O, E>>>;
  startBatch<I, O>(
    workflow: GraphDefinition<I, O>,
    items: readonly StartItem<NoInfer<I>>[],
  ): Promise<OutboxStartBatchOutcome<GraphRunRef<I, O>>>;
  startBatchKeyed<I, O, E>(
    workflow: DurableFunctionDefinition<I, O, E>,
    items: readonly KeyedStartItem<NoInfer<I>>[],
  ): Promise<OutboxKeyedStartBatchOutcome<DurableRunRef<I, O, E>>>;
  startBatchKeyed<I, O>(
    workflow: GraphDefinition<I, O>,
    items: readonly KeyedStartItem<NoInfer<I>>[],
  ): Promise<OutboxKeyedStartBatchOutcome<GraphRunRef<I, O>>>;
  signal<N extends string, P, M extends MatchKey>(
    run: AnyWorkflowRunRef,
    signal: SignalDefinition<N, P, never, M>,
    payload: NoInfer<P>,
    ...options: SignalArguments<M>
  ): Promise<OutboxSignalOutcome<SignalSent>>;
  signal<N extends string, P, R, M extends MatchKey>(
    run: AnyDurableRunRef,
    signal: SignalDefinition<N, P, R, M>,
    payload: NoInfer<P>,
    ...options: SignalArguments<M>
  ): Promise<OutboxSignalOutcome<SentAnswer<R>>>;
  signalOrStart<I, O, E, N extends string, P, R, M extends MatchKey>(
    workflow: DurableFunctionDefinition<I, O, E>,
    input: NoInfer<I>,
    signal: SignalDefinition<N, P, R, M>,
    payload: NoInfer<P>,
    options: SignalOrStartOptions<M>,
  ): Promise<OutboxSignalOrStartOutcome<DurableRunRef<I, O, E>, SentAnswer<R>>>;
  signalOrStart<I, O, N extends string, P, M extends MatchKey>(
    workflow: GraphDefinition<I, O>,
    input: NoInfer<I>,
    signal: SignalDefinition<N, P, never, M>,
    payload: NoInfer<P>,
    options: SignalOrStartOptions<M>,
  ): Promise<OutboxSignalOrStartOutcome<GraphRunRef<I, O>, SignalSent>>;
  rerun<R extends AnyRunRef>(source: R, options: CommandOptions): Promise<OutboxRerunOutcome<R>>;
  rerunKeyed<R extends AnyRunRef>(
    source: R,
    options: CommandOptions & { readonly key: Once },
  ): Promise<OutboxRerunKeyedOutcome<R>>;
}

/** The open transaction of the caller on a separate `AppDatabase`. It has only `afterCommit`: no call can be a part of the
 * commit of another database. A rollback writes nothing. */
export interface OutboxTransaction<Conn extends CallerConnection = CallerConnection> {
  readonly connection: Conn;
  readonly afterCommit: OutboxCallsAfterCommit;
}

// =====================================================================================================================
// Sub-surfaces of the app (the model: `model/calls-operations.toml`)
// =====================================================================================================================

/** The state of a task run that did not end. */
export type OpenTaskRunState = Exclude<TaskRunStateCode, "ENDED">;
/** The state of a workflow run that did not end and is not quarantined. */
export type OpenWorkflowRunState = "ACTIVE" | "PAUSED" | "ENDING";
/** The ends of a run that did not complete: `FAILED`, `CANCELLED` and `DEADLINE_PASSED`. */
export declare const NOT_COMPLETED_ENDS: readonly ["FAILED", "CANCELLED", "DEADLINE_PASSED"];
/** The filter of `ops.listRuns`: one list for each question. A `task` or a `workflow` is a definition or a registered
 * name. A workflow definition names one version, and a name names every version. States, ends or reasons that are absent
 * are every one; an empty list does not type-check. `before` holds only runs whose time is before that time: the time of
 * the id of an open run, the end of an ended run, and the start of the quarantine of a quarantined run. */
export interface RunFilter {
  readonly [brand]: "RunFilter";
}
export declare const RunFilter: {
  /** The task runs that did not end, the newest first, the runs of steps included. */
  openTaskRuns(options?: {
    readonly task?: AnyTaskDefinition | string | undefined;
    readonly states?: readonly [OpenTaskRunState, ...OpenTaskRunState[]] | undefined;
    readonly before?: Date | Instant | undefined;
  }): RunFilter;
  /** The task runs that ended, the last end first. The runs of steps are left out: `stepsOf` lists them.
   * `ends: NOT_COMPLETED_ENDS`: the runs that did not complete. */
  endedTaskRuns(options?: {
    readonly task?: AnyTaskDefinition | string | undefined;
    readonly ends?: readonly [RunEndKind, ...RunEndKind[]] | undefined;
    readonly before?: Date | Instant | undefined;
  }): RunFilter;
  /** The workflow runs that did not end and are not quarantined, the newest first, child runs included. */
  openWorkflowRuns(options?: {
    readonly workflow?: AnyWorkflowDefinition | string | undefined;
    readonly states?: readonly [OpenWorkflowRunState, ...OpenWorkflowRunState[]] | undefined;
    readonly before?: Date | Instant | undefined;
  }): RunFilter;
  /** The workflow runs that ended, the last end first. `children`: whether the list holds the child runs too.
   * `ends: NOT_COMPLETED_ENDS`: the runs that did not complete. */
  endedWorkflowRuns(options: {
    readonly children: "INCLUDED" | "LEFT_OUT";
    readonly workflow?: AnyWorkflowDefinition | string | undefined;
    readonly ends?: readonly [RunEndKind, ...RunEndKind[]] | undefined;
    readonly before?: Date | Instant | undefined;
  }): RunFilter;
  /** The quarantined workflow runs, also the ones that were paused or ending, child runs included. */
  quarantinedWorkflowRuns(options?: {
    readonly workflow?: AnyWorkflowDefinition | string | undefined;
    readonly reasons?: readonly [QuarantineReason, ...QuarantineReason[]] | undefined;
    readonly before?: Date | Instant | undefined;
  }): RunFilter;
  /** The child runs of a workflow run, in step order. */
  childrenOf(run: AnyWorkflowRunRef): RunFilter;
  /** The task runs of the steps of a workflow run, in step order. */
  stepsOf(run: AnyWorkflowRunRef): RunFilter;
  /** The reruns of a run, the newest first. */
  rerunsOf(run: AnyRunRef): RunFilter;
};

interface PageOptions {
  /** Items per page (1 to 1,000). */
  readonly pageSize: number;
  readonly after?: PageCursor | undefined;
}

/** Schedules at run time. A schedule is owned by code (`Definitions.schedules`) or by data (`schedules.create`). Pause,
 * resume and fire work for both owners; change and remove only for a data schedule. The lost reply of a write
 * here has `retry` `"SAME_CALL_READS_THE_STATE"`, and `app.repeat` does not take it. Each write sets a state, so the same call
 * again is safe (see `MaybeScheduleCreated`, `MaybeApplied` and `MaybeFired`). */
export interface Schedules {
  /** Stores a data schedule. Its input is stored now; a fire runs no user code. */
  create<T extends AnyTaskDefinition | AnyWorkflowDefinition>(
    declaration: ScheduleDeclaration<T> & CommandOptions,
  ): Promise<ScheduleCreateOutcome>;
  change<T extends AnyTaskDefinition | AnyWorkflowDefinition>(
    declaration: ScheduleDeclaration<T> & CommandOptions,
  ): Promise<Applied | AlreadyInTargetState | NotApplied<ScheduleChangeReason> | MaybeApplied>;
  remove(
    name: string,
    options: CommandOptions,
  ): Promise<Applied | AlreadyInTargetState | NotApplied<ScheduleRemoveReason> | MaybeApplied>;
  pause(
    name: string,
    options: CommandOptions,
  ): Promise<Applied | AlreadyInTargetState | NotApplied<ScheduleCommandReason> | MaybeApplied>;
  /** Fires the schedule again. The fire times that passed during the pause follow the `catchUp` of the schedule: at
   * the resume, the newest `catchUp` of them fire (once each, oldest first); the older ones are skipped and counted.
   * Later fire times follow the pattern. */
  resume(
    name: string,
    options: CommandOptions,
  ): Promise<Applied | AlreadyInTargetState | NotApplied<ScheduleCommandReason> | MaybeApplied>;
  /** Fires one fire time by hand. The fire by hand and the scheduled fire of that time are one run. */
  fire(name: string, options: CommandOptions & { readonly fireTime: Date | Instant }): Promise<ScheduleFireOutcome>;
  state(name: string): Promise<Found<ScheduleState> | NotRead<ScheduleReadReason>>;
  /** The fire history of `name`, optionally only fire times in `[from, to]`. */
  fires(
    name: string,
    options: PageOptions & { readonly from?: Date | Instant | undefined; readonly to?: Date | Instant | undefined },
  ): Promise<Found<Page<Fire>> | NotRead<ScheduleFiresReason>>;
}

export interface Queues {
  state(name: string): Promise<Found<QueueState> | NotRead<QueueReadFaults>>;
  /** No new claims from the queue; running attempts go on. */
  pause(name: string, options: CommandOptions): Promise<Applied | AlreadyInTargetState | NotApplied<QueueCommandReason> | MaybeApplied>;
  resume(name: string, options: CommandOptions): Promise<Applied | AlreadyInTargetState | NotApplied<QueueCommandReason> | MaybeApplied>;
}

export interface Limits {
  /** Changes the live bound of a run limit; `initialMaxOpen` of the code is the first value only. */
  setMaxOpen(
    name: string,
    options: CommandOptions & { readonly maxOpen: number },
  ): Promise<MaxOpenChanged | NotApplied<LimitCommandReason> | MaybeApplied>;
  state(name: string): Promise<Found<RunLimitState> | NotRead<LimitReadFaults>>;
  /** The runs that hold or wait for a place under a run limit. `role` absent: both. `key`: a value of the key field of
   * the limit (`perKey`), or a creating run id or `{ kind: "CREATED_BY_NO_RUN" }` (`perCreatingRun`); absent: every
   * key. A key of the other scope refuses `RUN_LIMIT_HAS_NO_KEY_FIELD` or `RUN_LIMIT_NOT_KEYED_BY_CREATING_RUN`. */
  listRuns(
    name: string,
    options: PageOptions & {
      readonly role?: "HOLDS_PLACE" | "WAITS_FOR_PLACE" | undefined;
      readonly key?: string | number | TaskRunId | WorkflowRunId | CreatedByNoRun | undefined;
    },
  ): Promise<Found<RunPage> | NotRead<LimitListFaults>>;
}

/** The event feed: every event in transaction order. A registered reader keeps its unread events for up to `maxLag`. */
export interface Feed {
  /** Registers a durable reader at `start` (exclusive, as `read`'s `after`). `maxLag` (>= 1 minute): retention keeps
   * unread events that long, then `read` can answer `FEED_GAP`. */
  register(
    name: string,
    options: { readonly start: FeedStart | FeedPosition; readonly maxLag: Duration },
  ): Promise<FeedRegisterOutcome>;
  unregister(name: string): Promise<FeedUnregisterOutcome>;
  /** Reads at most 1,000 events after `after`, waiting up to `maxWait` (> 0). `after` acknowledges the events up to it,
   * so a reader that saves the position of an event and crashes resumes at the next event, none lost or repeated. */
  read(name: string, options: { readonly after: FeedPosition; readonly maxWait: Duration }): Promise<FeedReadOutcome>;
  /** Every fact below this position is final. */
  currentPosition(): Promise<Found<FeedPosition> | NotRead<OpsReadFaults>>;
}

/** The monitoring web UI, to mount in the server of the caller: one HTTP request in, one response out. */
export interface WebUi {
  handle(request: {
    readonly method: string;
    /** The path and the query as the client sent them, percent-encoded. It has the mount path or not: both are served. */
    readonly path: string;
    readonly headers: ReadonlyMap<string, string>;
    readonly body: Uint8Array;
    /** The path under which the server mounts the web UI, such as `/ops`. Not given: the root. */
    readonly basePath?: string;
  }): Promise<{ readonly status: number; readonly headers: ReadonlyMap<string, string>; readonly body: Uint8Array }>;
}

/** Operator, deploy and monitoring calls. */
export interface Ops {
  listRuns(filter: RunFilter, options: PageOptions): Promise<Found<RunPage> | NotRead<ListRunsReason>>;
  /** The live worker snapshots (lists capped at 64 items per worker) and the cluster health checks. */
  health(): Promise<Found<HealthReport> | NotRead<OpsReadFaults>>;
  /** Asks a worker on any host to drain: it takes no new work and lets running work finish. */
  drainWorker(
    worker: WorkerId,
    options: CommandOptions,
  ): Promise<Applied | AlreadyInTargetState | NotApplied<DrainWorkerReason> | MaybeApplied>;
  /** The registered versions of a workflow (or one `version`). */
  registeredWorkflow(
    name: string,
    options?: { readonly version?: number | undefined },
  ): Promise<Found<RegisteredWorkflow> | NotRead<OpsRegisteredWorkflowFaults>>;
  /** The time of the PostgreSQL database. */
  databaseTime(): Promise<Found<Instant> | NotRead<OpsReadFaults>>;
  /** The live checks of this build against the database. */
  checkLive(): Promise<CheckLiveOutcome>;
  /** Installs the outbox table and its queue index in the separate app database `database` (idempotent; one
   * transaction). The schema must exist. */
  installOutbox(database: string): Promise<OutboxInstallOutcome>;
  /** Replays the open runs of each durable function on this build, with no side effect. `maxRuns`: 1 to 1,000,000. */
  replayTest(options: { readonly maxRuns: number }): Promise<ReplayTestOutcome>;
  /** Registers a best-effort local callback for each event that this worker process writes (not durable: use `feed`).
   * At most 32 handlers. A call with no `Worker`, after `serve()` starts, or past the 32nd handler is a defect. */
  onNotice(handler: (event: FeedEvent) => void): void;
  /** `allowCommands` false: view only. `traceLink` links the trace id in a task detail (`TraceLink.parse(text)`). The page
   * adds the style sheet at `styleSheetUrl` after its own. */
  webUi(options: { readonly allowCommands: boolean; readonly traceLink?: TraceLink; readonly styleSheetUrl?: string }): WebUi;
}

export type WorkerStopCause = "STOP_SIGNAL" | "DRAIN_REQUEST";
export interface WorkerStopped {
  readonly cause: WorkerStopCause;
  readonly stoppedAt: Instant;
}

// =====================================================================================================================
// The app
// =====================================================================================================================

/** The app (async only). Every call names its target first. A call of the app inside a worker child process is a
 * defect: code in a worker uses its own caller (`attempt.app`, the workflow context). It closes at the end of an
 * `await using` block. */
export interface Horsies extends WriteCalls<"APP">, RunCommands<"APP"> {
  readonly schedules: Schedules;
  readonly queues: Queues;
  readonly limits: Limits;
  readonly feed: Feed;
  readonly ops: Ops;
  /** Makes a new run from the input of a run that failed, was cancelled or passed its deadline (origin `RERUN_OF`). A
   * rerun of a task run has the queue, the priority of that queue, the attempts and the run limit that the task has now.
   * A rerun of a workflow run keeps the version and the run limit of its source. A lost reply is repaired by
   * `app.repeat`. */
  rerun<I, O, E>(source: TaskRunRef<I, O, E>, options: CommandOptions): Promise<RerunTaskOutcome<TaskRunRef<I, O, E>>>;
  rerun<I, O, E>(
    source: DurableRunRef<I, O, E>,
    options: CommandOptions,
  ): Promise<RerunWorkflowOutcome<DurableRunRef<I, O, E>>>;
  rerun<I, O>(source: GraphRunRef<I, O>, options: CommandOptions): Promise<RerunWorkflowOutcome<GraphRunRef<I, O>>>;
  /** A rerun with a key: `KEY_CONFLICT` is one more outcome, and a lost reply is repaired by the same call. */
  rerunKeyed<I, O, E>(
    source: TaskRunRef<I, O, E>,
    options: CommandOptions & { readonly key: Once },
  ): Promise<RerunTaskKeyedOutcome<TaskRunRef<I, O, E>>>;
  rerunKeyed<I, O, E>(
    source: DurableRunRef<I, O, E>,
    options: CommandOptions & { readonly key: Once },
  ): Promise<RerunWorkflowKeyedOutcome<DurableRunRef<I, O, E>>>;
  rerunKeyed<I, O>(
    source: GraphRunRef<I, O>,
    options: CommandOptions & { readonly key: Once },
  ): Promise<RerunWorkflowKeyedOutcome<GraphRunRef<I, O>>>;
  /** The run that a key names (key text: 1 to 255 bytes). */
  runForKey<I, O, E>(
    definition: TaskDefinition<I, O, E>,
    key: string,
  ): Promise<Found<KeyedRun<TaskRunRef<I, O, E>>> | NoRunForKey | NotRead<RunForKeyReason>>;
  runForKey<I, O, E>(
    definition: DurableFunctionDefinition<I, O, E>,
    key: string,
  ): Promise<Found<KeyedRun<DurableRunRef<I, O, E>>> | NoRunForKey | NotRead<RunForKeyReason>>;
  runForKey<I, O>(
    definition: GraphDefinition<I, O>,
    key: string,
  ): Promise<Found<KeyedRun<GraphRunRef<I, O>>> | NoRunForKey | NotRead<RunForKeyReason>>;
  /** Runs `body` in a transaction of the caller on the horsies database: horsies sends `BEGIN`, runs the body, and
   * sends `COMMIT`. A failed call in the body leaves the transaction able only to roll back, so its row and its runs
   * are stored together, or not at all, also when the body forgets the failure. An exception that the body throws
   * (for example of the driver) rolls back and is thrown again; it is not a horsies failure. */
  inTransaction<Conn extends CallerConnection, T>(
    connection: Conn,
    body: (tx: CallerTransaction<Conn>) => Promise<T>,
  ): Promise<TransactionOutcome<T>>;
  /** The same on a separate `AppDatabase` (`database`: its configured name): every call of the body is held. */
  inTransaction<Conn extends CallerConnection, T>(
    connection: Conn,
    options: { readonly database: string },
    body: (tx: OutboxTransaction<Conn>) => Promise<T>,
  ): Promise<TransactionOutcome<T>>;
  /** Reads the answer of a held call after the commit of the caller: the outcome of its apply, or that it is not
   * committed yet, not applied yet, or never committed. One form per held verb: it gives the answers of that verb
   * only. The parsed union `DeferredCall` is refused: switch on its `kind` first. */
  callAnswer<R>(call: DeferredSend<R>): Promise<HeldSendAnswer<R> | CallAnswerPending>;
  callAnswer<R>(call: DeferredSendKeyed<R>): Promise<HeldSendKeyedAnswer<R> | CallAnswerPending>;
  callAnswer<R>(call: DeferredSendBatch<R>): Promise<HeldSendBatchAnswer<R> | CallAnswerPending>;
  callAnswer<R>(call: DeferredSendBatchKeyed<R>): Promise<HeldSendBatchKeyedAnswer<R> | CallAnswerPending>;
  callAnswer<R>(call: DeferredStart<R>): Promise<HeldStartAnswer<R> | CallAnswerPending>;
  callAnswer<R>(call: DeferredStartKeyed<R>): Promise<HeldStartKeyedAnswer<R> | CallAnswerPending>;
  callAnswer<R>(call: DeferredStartBatch<R>): Promise<HeldStartBatchAnswer<R> | CallAnswerPending>;
  callAnswer<R>(call: DeferredStartBatchKeyed<R>): Promise<HeldStartBatchKeyedAnswer<R> | CallAnswerPending>;
  callAnswer<S>(call: DeferredSignal<S>): Promise<HeldSignalAnswer<S> | CallAnswerPending>;
  callAnswer<R, S>(call: DeferredSignalOrStart<R, S>): Promise<HeldSignalOrStartAnswer<R, S> | CallAnswerPending>;
  callAnswer<R>(call: DeferredRerun<R>): Promise<HeldRerunAnswer<R> | CallAnswerPending>;
  callAnswer<R>(call: DeferredRerunKeyed<R>): Promise<HeldRerunKeyedAnswer<R> | CallAnswerPending>;
  /** Waits until the run ends, up to `maxWait` (>= 0, no maximum). A `maxWait` of zero reads the current answer once:
   * `STILL_OPEN` when the run is open (zero is a length, not a sentinel). A pause is not an end: the wait goes on. The
   * app waits below take the same `maxWait`; the durable waits of a workflow body take `until` > 0. A part of `maxWait`
   * below one microsecond is rounded up. */
  wait<I, O, E>(run: TaskRunRef<I, O, E>, options: { readonly maxWait: Duration }): Promise<TaskWaitOutcome<O, E>>;
  wait<I, O, E>(run: DurableRunRef<I, O, E>, options: { readonly maxWait: Duration }): Promise<DurableWaitOutcome<O, E>>;
  wait<I, O>(run: GraphRunRef<I, O>, options: { readonly maxWait: Duration }): Promise<GraphWaitOutcome<O>>;
  /** Waits for the next state of a workflow run after `after` (absent: the current state at once), up to `maxWait`
   * (>= 0; zero reads once and gives `NO_CHANGE_YET` when there is no newer state). A task run has no state wait: wait
   * for its end, a published value or its output. */
  waitChange(
    run: AnyWorkflowRunRef,
    options: { readonly after?: undefined; readonly maxWait: Duration },
  ): Promise<Seen<WorkflowRunFacts> | NoChangeYet | NotRead<WaitChangeReason>>;
  waitChange(
    run: AnyWorkflowRunRef,
    options: { readonly after: ChangeToken; readonly maxWait: Duration },
  ): Promise<Seen<WorkflowRunFacts> | NoChangeYet | NotRead<WaitChangeAfterTokenReason>>;
  /** Waits for the next published value after `after` (absent: the latest one, or the first publish), up to `maxWait`
   * (>= 0; zero reads once). A run that ended with no newer value answers `NO_MORE_VALUES` at once. */
  waitPublished<V, Ref extends AnyRunRef>(
    run: Ref,
    published: PublishedValue<V>,
    options: { readonly after?: undefined; readonly maxWait: Duration },
  ): Promise<Seen<V> | NoMoreValues | NoNewValueYet<StateCodeOf<Ref>> | NotRead<WaitPublishedReason>>;
  waitPublished<V, Ref extends AnyRunRef>(
    run: Ref,
    published: PublishedValue<V>,
    options: { readonly after: ChangeToken; readonly maxWait: Duration },
  ): Promise<Seen<V> | NoMoreValues | NoNewValueYet<StateCodeOf<Ref>> | NotRead<WaitPublishedAfterTokenReason>>;
  /** Waits up to `maxWait` (>= 0; zero reads once and gives `STILL_OPEN` when no reply came yet) for the reply to a
   * signal sent with a reply type. */
  waitReply<R>(sent: SignalAwaitingReply<R>, options: { readonly maxWait: Duration }): Promise<WaitReplyOutcome<R>>;
  /** Live output after `after` (default: chunk 1 of the newest attempt), up to 1,000 chunks or 4 MiB per read, waiting
   * up to `maxWait` (>= 0; zero reads once and gives `NO_OUTPUT_YET` when no chunk is there). It follows the newest
   * attempt until the task run ends (`OUTPUT_DONE`). */
  waitOutput(
    run: AnyTaskRunRef,
    options: { readonly after?: OutputPosition | undefined; readonly maxWait: Duration },
  ): Promise<OutputRead | OutputCut | OutputDone | NoOutputYet | NotRead<WaitOutputReason>>;
  input<I>(
    run: TaskRunRef<I, unknown, unknown> | DurableRunRef<I, unknown, unknown> | GraphRunRef<I, unknown>,
  ): Promise<Found<I> | NotRead<InputReason>>;
  /** Every recorded attempt of a task run (1 to 32,767), in order. */
  attempts(run: AnyTaskRunRef): Promise<Found<readonly AttemptFacts[]> | NotRead<AttemptsReason>>;
  steps(run: AnyDurableRunRef, options: PageOptions): Promise<Found<Page<StepFacts>> | NotRead<DurableStepsReason>>;
  steps(run: AnyGraphRunRef, options: PageOptions): Promise<Found<Page<StepFacts>> | NotRead<GraphStepsReason>>;
  /** One step of a durable-function run by its 1-based number, typed by its definition. One overload set per form (a
   * number for a durable-function run, a node id for a graph run). */
  step<I, O, E>(
    run: AnyDurableRunRef,
    step: number,
    definition: TaskDefinition<I, O, E> | DatabaseStepTaskDefinition<I, O, E>,
  ): Promise<Found<StepState<O, E>> | NotRead<DurableStepReason>>;
  step<I, O, E>(
    run: AnyDurableRunRef,
    step: number,
    definition: DurableFunctionDefinition<I, O, E>,
  ): Promise<Found<StepState<O, E, DurableFunctionStepReadEnd>> | NotRead<DurableStepReason>>;
  step<I, O>(
    run: AnyDurableRunRef,
    step: number,
    definition: GraphDefinition<I, O>,
  ): Promise<Found<StepState<O, never, GraphStepReadEnd>> | NotRead<DurableStepReason>>;
  /** One node of a graph run by its node id, typed by its definition. */
  step<I, O, E>(
    run: AnyGraphRunRef,
    node: string,
    definition: TaskDefinition<I, O, E>,
  ): Promise<Found<StepState<O, E>> | NotRead<GraphStepReason>>;
  step<I, O, E>(
    run: AnyGraphRunRef,
    node: string,
    definition: DurableFunctionDefinition<I, O, E>,
  ): Promise<Found<StepState<O, E, DurableFunctionStepReadEnd>> | NotRead<GraphStepReason>>;
  step<I, O>(
    run: AnyGraphRunRef,
    node: string,
    definition: GraphDefinition<I, O>,
  ): Promise<Found<StepState<O, never, GraphStepReadEnd>> | NotRead<GraphStepReason>>;
  /** One signal wait node of a graph run, by the signal that it waits for: `COMPLETED` holds the payload. */
  step<N extends string, P>(
    run: AnyGraphRunRef,
    node: string,
    signal: SignalDefinition<N, P, never>,
  ): Promise<Found<StepState<P, never, SignalWaitStepReadEnd>> | NotRead<GraphStepReason>>;
  /** The runs that the end hooks of the run started. */
  endHooks(run: AnyWorkflowRunRef): Promise<Found<EndHooksStarted> | SubjectNotEnded | NotRead<EndHooksReason>>;
  /** The runs that the end hooks of one step (its 1-based number) or one node (its id) started. The option names the
   * form (`step` for a durable-function run, `node` for a graph run), so a node id on a durable-function run is a type
   * error. */
  endHooks(
    run: AnyDurableRunRef,
    options: { readonly step: number },
  ): Promise<Found<EndHooksStarted> | SubjectNotEnded | NotRead<DurableStepEndHooksReason>>;
  endHooks(
    run: AnyGraphRunRef,
    options: { readonly node: string },
  ): Promise<Found<EndHooksStarted> | SubjectNotEnded | NotRead<GraphStepEndHooksReason>>;
  /** The events of a workflow run with their times, in order. */
  history(
    run: AnyWorkflowRunRef,
    options: PageOptions,
  ): Promise<Found<Page<{ readonly at: Instant; readonly event: WorkflowRunEvent }>> | NotRead<HistoryReason>>;
  /** Registers the definitions and runs the worker (and the scheduler, when configured) until a stop signal or a drain
   * request. A process with no `worker` gives `WORKER_CONFIG_MISSING`. A worker that runs when a migration commits whose
   * oldest served schema version is above this build stops at once (`DATABASE_SCHEMA_NEWER_THAN_CLIENT`, with
   * `SchemaVersions` as `subject.target`). */
  serve(): Promise<Ok<WorkerStopped> | Err<ServeFaults>>;
  /** The same app with `giveUpAfter` as the bound of its calls (zero is one try), in place of the bound of the app. It
   * shares the connections: `close()` on either closes both. A call in a caller's transaction is not repeated, so the
   * bound does not change it. Two bounds are defects (`HorsiesDefect`), as the call has no refusal for them: a negative
   * bound and a bound with a part below a microsecond. */
  withGiveUpAfter(giveUpAfter: Duration): Horsies;
  /** Closes the connections of the app. A call of the app after it is a defect. A worker of the app that still drains
   * has connections of its own: the calls of its running attempts go on. `await using app = ...` closes it at the end of
   * the block. */
  close(): Promise<void>;
  [Symbol.asyncDispose](): Promise<void>;
}
/** The state code of a run of this ref. */
type StateCodeOf<Ref> = [Ref] extends [AnyTaskRunRef]
  ? TaskRunStateCode
  : [Ref] extends [AnyWorkflowRunRef]
    ? WorkflowRunStateCode
    : TaskRunStateCode | WorkflowRunStateCode;

export declare const Horsies: {
  /** Checks the configuration and the definitions. It reads the source files that declare the definitions, and no
   * database. `worker` absent: a process that only sends.
   * `scheduler` absent: no scheduler. `giveUpAfter` (0 or more, default 5 s; zero is one try): how long a call
   * repeats a lost write and retries a passing fault, always with the same run id. `valueCodec` absent: values are stored as they are.
   * `refuseSendsAndStarts`: this process refuses sends, starts, signal-or-starts and reruns
   * (`SENDS_AND_STARTS_TURNED_OFF`), for rolling deploys (default false). */
  create(
    definitions: Definitions,
    options: {
      readonly database: Database;
      readonly giveUpAfter?: Duration | undefined;
      readonly worker?: Worker | undefined;
      readonly scheduler?: Scheduler | undefined;
      readonly appDatabases?: readonly AppDatabase[] | undefined;
      readonly telemetry?: Telemetry | undefined;
      readonly valueCodec?: ValueCodec | undefined;
      readonly refuseSendsAndStarts?: boolean | undefined;
    },
  ): Ok<Horsies> | Err<InvalidConfig>;
};

// =====================================================================================================================
// The test runtime: the real engine on a real PostgreSQL test database; it fakes only the clock and injected faults.
// =====================================================================================================================

/** The fault points of `TestRuntime.crashAt`. */
export type CrashPoint =
  /** Right after a call that makes runs commits (a send, a start, a batch, a signal-or-start, a rerun). */
  | "AFTER_SEND_COMMIT"
  | "AFTER_CLAIM_COMMIT"
  | "AFTER_BEGIN_COMMIT"
  /** The body of an attempt runs to its end, then its child process dies: the attempt is lost, and its effects stay. */
  | "CHILD_PROCESS_DIES_IN_BODY"
  | "BEFORE_END_COMMIT"
  | "AFTER_END_COMMIT"
  | "AFTER_WAKE_UP_CLAIM_COMMIT"
  | "AFTER_WAKE_UP_BEGIN_COMMIT"
  /** The child process of a wake-up dies before the wake-up commits its end: it counts as a crash of the run, up to the
   * crash limit, and the worker lives on. */
  | "CHILD_PROCESS_DIES_IN_WAKE_UP"
  | "BEFORE_WAKE_UP_SLICE_COMMIT"
  | "AFTER_WAKE_UP_SLICE_COMMIT"
  /** Right after a graph commits its newly ready nodes, before it dispatches them. */
  | "AFTER_FRONTIER_COMMIT"
  /** Right after a call of a durable body on another run (a send, a start, a signal, a command, a read) commits with its
   * record. */
  | "AFTER_RECORDED_CALL_COMMIT"
  | "BEFORE_DATABASE_STEP_COMMIT"
  /** Right after a durable run moved to its next segment. */
  | "AFTER_SEGMENT_COMMIT"
  | "AFTER_QUARANTINE_COMMIT"
  /** Right after a run commits its end, before the local notices. */
  | "AFTER_RUN_END_BEFORE_NOTICE";

/** The database clock of a test runtime. */
export interface TestClock {
  /** Moves the clock forward by `by` (> 0); answers the new time. Timers that are now due fire at the next step. */
  advance(by: Duration): Promise<Ok<Instant> | Err<TestClockAdvanceFaults>>;
  now(): Promise<Ok<Instant> | Err<TestClockNowFaults>>;
}
/** The test runtime in the process, on a real PostgreSQL test database.
 * It starts no child process: a real crash, a kill at a timeout and a thread seat need a running worker. */
export interface TestRuntime {
  readonly app: Horsies;
  readonly clock: TestClock;
  /** The next engine pass that reaches `point` dies there; the runtime then recovers as a new worker would. */
  crashAt(point: CrashPoint): void;
  /** The next call of this name commits, and its reply is lost; the call repeats it inside `giveUpAfter`, so a test
   * sees the repair. `SERVE`, `CREATE`, `CHECK`, `PARSE` and `TEST_RUNTIME` have no reply to lose: naming one is a
   * defect. */
  loseNextReply(call: CallName): void;
  /** The next call of this name commits, and the reply of every try is lost until the bound of `giveUpAfter` passes:
   * the app sees the Maybe outcome (with `LostReply`). `loseNextReply` loses one reply, which the in-call repair
   * repairs, so the app sees the success. Naming `SERVE`, `CREATE`, `CHECK`, `PARSE` or `TEST_RUNTIME` is a defect. */
  loseReplyUntilGiveUp(call: CallName): void;
  /** Runs one due item (an attempt, a wake-up, a timer or a fire). `ok(false)`: nothing was due. */
  runNext(): Promise<Ok<boolean> | Err<TestRunFaults>>;
  /** The worker in this process dies with its claims; the next `runNext` recovers as a new worker would. */
  loseWorker(): Promise<Ok<null> | Err<TestRunFaults>>;
  /** Runs `standIn` in place of the body of the task in this runtime (an outside call that the test fakes). */
  withBody<I, O, E>(task: TaskDefinition<I, O, E>, standIn: (attempt: Attempt, input: I) => Promise<TaskResult<O, E>>): void;
  withBody<I, O, E>(
    task: DatabaseStepTaskDefinition<I, O, E>,
    standIn: (tx: CallerTransaction, input: I) => Promise<DatabaseStepResult<O, E>>,
  ): void;
  /** Runs due work until none is due; answers the number of items that ran. `maxItems`: 1 to 1,000,000. */
  runUntilIdle(options: { readonly maxItems: number }): Promise<Ok<number> | Err<ItemLimitReached | TestRunUntilIdleFaults>>;
  /** Drops the test schema and closes the database connections of the runtime. `await using runtime = ...` closes it
   * at the end of the block. A fault that the test armed and that never happened, or that another armed fault replaced
   * before it happened, is a `HorsiesDefect` after the close. */
  close(): Promise<void>;
  [Symbol.asyncDispose](): Promise<void>;
}
export declare const TestRuntime: {
  /** Makes a fresh horsies schema in the test database at `url` and registers `definitions` on a worker in this
   * process: it needs no worker profile and runs every execution kind. `wakeUpCrashLimit`: 1 to 1,000, default 3.
   * `giveUpAfter` (0 or more, default 5 s; zero is one try): the bound of the app's calls. Refuses a database with a
   * production schema (`TEST_DATABASE_IS_PRODUCTION`) and one that another live runtime holds (`TEST_DATABASE_IN_USE`). */
  create(
    definitions: Definitions,
    options: {
      readonly url: string;
      readonly wakeUpCrashLimit?: number | undefined;
      readonly giveUpAfter?: Duration | undefined;
    },
  ): Promise<Ok<TestRuntime> | Err<InvalidConfig | TestCreateFaults>>;
};

/** Every outcome kind of horsies. */
export type OutcomeKind =
  | "ALREADY_FIRED" | "ALREADY_IN_TARGET_STATE" | "APPLIED" | "BATCH_SENT" | "BATCH_SENT_ON_COMMIT" | "BATCH_STARTED"
  | "BATCH_STARTED_ON_COMMIT" | "STARTED_ON_COMMIT"
  | "CALL_NOT_COMMITTED" | "CALL_NOT_COMMITTED_YET" | "CALL_NOT_YET_APPLIED" | "COMMITTED" | "COMPLETED" | "SCHEDULE_CREATED"
  | "EARLIER_END_REQUEST_KEPT" | "EIGHTH" | "END_REQUESTED" | "END_REQUEST_RECORDED" | "ERR" | "FEED_EMPTY"
  | "FEED_WINDOW" | "FIFTH" | "FIRED" | "FIRST" | "FOUND" | "FOURTH" | "KEY_CONFLICT" | "LIVE_CHECK_REPORT"
  | "LIVE_CHECK_PASSED" | "MAX_OPEN_CHANGED" | "MAYBE_APPLIED" | "MAYBE_BATCH_SENT" | "MAYBE_BATCH_STARTED"
  | "MAYBE_COMMITTED" | "MAYBE_SCHEDULE_CREATED" | "MAYBE_FIRED" | "MAYBE_ACKNOWLEDGED" | "MAYBE_READER_REGISTERED" | "MAYBE_READER_REMOVED"
  | "MAYBE_RERUN" | "MAYBE_SENT" | "MAYBE_SIGNALED" | "MAYBE_SIGNALED_OR_STARTED" | "MAYBE_STARTED" | "NODE_NOT_ENDED" | "NOT_APPLIED"
  | "NOT_CHECKED" | "NOT_COMMITTED" | "NOT_COMPLETED" | "SCHEDULE_NOT_CREATED" | "NOT_FIRED" | "NOT_PUBLISHED_YET" | "NOT_READ"
  | "READER_NOT_REGISTERED" | "READER_NOT_REMOVED" | "NOT_RERUN" | "NOT_SENT" | "NOT_SIGNALED" | "NOT_SIGNALED_OR_STARTED"
  | "NOT_STARTED" | "NOT_TESTED" | "NO_CHANGE_YET" | "NO_MORE_VALUES" | "NO_NEW_VALUE_YET" | "NO_OUTPUT_YET"
  | "NO_RUN_FOR_KEY"
  | "NO_STOP_REQUEST" | "OK" | "OUTBOX_ALREADY_CURRENT" | "OUTBOX_INSTALLED" | "OUTBOX_NOT_INSTALLED" | "OUTPUT_CUT" | "OUTPUT_DONE"
  | "OUTPUT_READ" | "PUBLISHED" | "READER_ALREADY_ABSENT"
  | "READER_ALREADY_REGISTERED" | "READER_REGISTERED" | "READER_REMOVED" | "REPLAY_CLEAN" | "REPLAY_FOUND_PROBLEMS"
  | "REPLAY_INCOMPLETE" | "REPLIED" | "REPLY_NOT_COMING" | "RERUN" | "RERUN_HELD" | "RERUN_ON_COMMIT" | "ROLLED_BACK"
  | "RUN_ENDED_VALUE_TOO_LARGE" | "SCHEDULE_ALREADY_CREATED" | "SCHEDULE_NAME_TAKEN" | "SECOND" | "SEEN" | "SEND_BATCH_HELD" | "SEND_HELD" | "SENT"
  | "SENT_ON_COMMIT" | "SEVENTH" | "SIGNALED" | "SIGNALED_OPEN_RUN" | "SIGNAL_HELD" | "SIGNAL_OR_START_HELD"
  | "SIGNAL_RECEIVED" | "SIXTH" | "STARTED" | "STARTED_WITH_SIGNAL" | "START_BATCH_HELD" | "START_HELD" | "STILL_OPEN"
  | "STOP_REQUESTED" | "SUBJECT_NOT_ENDED" | "THIRD" | "TIME_REACHED" | "VERSION_MOVE_RECORDED";

// =====================================================================================================================
// The exact code sets of each call (`gen_code_sets.py` writes them from the profiles of `model/catalog.toml`).
// The alias names are those of the Python projection: `<Profile>Transient`, `Deploy`, `Invalid`, `CallerCause`, `Failure`,
// `Cancel`, `Deadline`. `<Profile>Faults` joins the coded classes of a call.
// A coded reason class with no code is not in the reason set of a call that uses the profile.
// =====================================================================================================================

// profile send
export type SendTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "ID_RANGE_NOT_OPEN";
export type SendDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_READ_ONLY" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "TASK_NOT_REGISTERED"
  | "TASK_NOT_QUEUED" | "QUEUE_NOT_REGISTERED" | "QUEUE_NOT_SERVED_FOR_TASK_MODE" | "RETENTION_CLASS_NOT_REGISTERED"
  | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS" | "CLUSTER_SETTINGS_NOT_REGISTERED"
  | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED"
  | "SENDS_AND_STARTS_TURNED_OFF";
export type SendInvalid =
  | "INPUT_REFUSED" | "INPUT_NOT_JSON" | "VALUE_TOO_LARGE" | "TIME_ZONE_MISSING" | "TIME_BEFORE_MINIMUM"
  | "TIME_NOT_WHOLE_MICROSECONDS" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM"
  | "DURATION_NOT_WHOLE_MICROSECONDS" | "COUNT_OUT_OF_RANGE" | "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM"
  | "ID_GENERATION_FAILED" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN";
export type SendFaults = TransientError<SendTransient> | DeployError<SendDeploy> | InvalidCall<SendInvalid>;

// profile send_keyed
export type SendKeyedTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "ID_RANGE_NOT_OPEN";
export type SendKeyedDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_READ_ONLY" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "TASK_NOT_REGISTERED"
  | "TASK_NOT_QUEUED" | "QUEUE_NOT_REGISTERED" | "QUEUE_NOT_SERVED_FOR_TASK_MODE" | "RETENTION_CLASS_NOT_REGISTERED"
  | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS" | "CLUSTER_SETTINGS_NOT_REGISTERED"
  | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED"
  | "SENDS_AND_STARTS_TURNED_OFF" | "RUN_VALUE_UNREADABLE";
export type SendKeyedInvalid =
  | "INPUT_REFUSED" | "INPUT_NOT_JSON" | "VALUE_TOO_LARGE" | "TIME_ZONE_MISSING" | "TIME_BEFORE_MINIMUM"
  | "TIME_NOT_WHOLE_MICROSECONDS" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM"
  | "DURATION_NOT_WHOLE_MICROSECONDS" | "COUNT_OUT_OF_RANGE" | "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM"
  | "ID_GENERATION_FAILED" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN" | "TEXT_SIZE_OUT_OF_RANGE" | "TEXT_NOT_UTF8";
export type SendKeyedFaults =
  | TransientError<SendKeyedTransient> | DeployError<SendKeyedDeploy> | InvalidCall<SendKeyedInvalid>;

// profile send_batch
export type SendBatchTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "ID_RANGE_NOT_OPEN";
export type SendBatchDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_READ_ONLY" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "TASK_NOT_REGISTERED"
  | "TASK_NOT_QUEUED" | "QUEUE_NOT_REGISTERED" | "QUEUE_NOT_SERVED_FOR_TASK_MODE" | "RETENTION_CLASS_NOT_REGISTERED"
  | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS" | "CLUSTER_SETTINGS_NOT_REGISTERED"
  | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED"
  | "SENDS_AND_STARTS_TURNED_OFF" | "BATCH_TOO_LARGE";
export type SendBatchInvalid =
  | "INPUT_REFUSED" | "INPUT_NOT_JSON" | "VALUE_TOO_LARGE" | "TIME_ZONE_MISSING" | "TIME_BEFORE_MINIMUM"
  | "TIME_NOT_WHOLE_MICROSECONDS" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM"
  | "DURATION_NOT_WHOLE_MICROSECONDS" | "COUNT_OUT_OF_RANGE" | "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM"
  | "ID_GENERATION_FAILED" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN" | "KEY_REPEATED_IN_BATCH"
  | "BATCH_ITEM_OF_ANOTHER_DEFINITION" | "BATCH_EMPTY";
export type SendBatchFaults =
  | TransientError<SendBatchTransient> | DeployError<SendBatchDeploy> | InvalidCall<SendBatchInvalid>;

// profile send_batch_keyed
export type SendBatchKeyedTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "ID_RANGE_NOT_OPEN";
export type SendBatchKeyedDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_READ_ONLY" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "TASK_NOT_REGISTERED"
  | "TASK_NOT_QUEUED" | "QUEUE_NOT_REGISTERED" | "QUEUE_NOT_SERVED_FOR_TASK_MODE" | "RETENTION_CLASS_NOT_REGISTERED"
  | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS" | "CLUSTER_SETTINGS_NOT_REGISTERED"
  | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED"
  | "SENDS_AND_STARTS_TURNED_OFF" | "RUN_VALUE_UNREADABLE" | "BATCH_TOO_LARGE";
export type SendBatchKeyedInvalid =
  | "INPUT_REFUSED" | "INPUT_NOT_JSON" | "VALUE_TOO_LARGE" | "TIME_ZONE_MISSING" | "TIME_BEFORE_MINIMUM"
  | "TIME_NOT_WHOLE_MICROSECONDS" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM"
  | "DURATION_NOT_WHOLE_MICROSECONDS" | "COUNT_OUT_OF_RANGE" | "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM"
  | "ID_GENERATION_FAILED" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN" | "TEXT_SIZE_OUT_OF_RANGE" | "TEXT_NOT_UTF8"
  | "KEY_REPEATED_IN_BATCH" | "BATCH_ITEM_OF_ANOTHER_DEFINITION" | "BATCH_EMPTY";
export type SendBatchKeyedFaults =
  | TransientError<SendBatchKeyedTransient> | DeployError<SendBatchKeyedDeploy> | InvalidCall<SendBatchKeyedInvalid>;

// profile start
export type StartTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "ID_RANGE_NOT_OPEN";
export type StartDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_READ_ONLY" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "WORKFLOW_VERSION_NOT_REGISTERED"
  | "WAKE_UP_ROUTE_NOT_REGISTERED" | "RETENTION_CLASS_NOT_REGISTERED" | "RUN_LIMIT_NOT_REGISTERED"
  | "RUN_LIMIT_OF_DEFINITION_DIFFERS" | "CLUSTER_SETTINGS_NOT_REGISTERED" | "CLIENT_CLOCK_SKEW_TOO_LARGE"
  | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED" | "SENDS_AND_STARTS_TURNED_OFF";
export type StartInvalid =
  | "INPUT_REFUSED" | "INPUT_NOT_JSON" | "VALUE_TOO_LARGE" | "TIME_ZONE_MISSING" | "TIME_BEFORE_MINIMUM"
  | "TIME_NOT_WHOLE_MICROSECONDS" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM"
  | "DURATION_NOT_WHOLE_MICROSECONDS" | "COUNT_OUT_OF_RANGE" | "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM"
  | "ID_GENERATION_FAILED" | "OPTION_KEY_UNKNOWN";
export type StartFaults = TransientError<StartTransient> | DeployError<StartDeploy> | InvalidCall<StartInvalid>;

// profile start_keyed
export type StartKeyedTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "ID_RANGE_NOT_OPEN";
export type StartKeyedDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_READ_ONLY" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "WORKFLOW_VERSION_NOT_REGISTERED"
  | "WAKE_UP_ROUTE_NOT_REGISTERED" | "RETENTION_CLASS_NOT_REGISTERED" | "RUN_LIMIT_NOT_REGISTERED"
  | "RUN_LIMIT_OF_DEFINITION_DIFFERS" | "CLUSTER_SETTINGS_NOT_REGISTERED" | "CLIENT_CLOCK_SKEW_TOO_LARGE"
  | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED" | "SENDS_AND_STARTS_TURNED_OFF" | "RUN_VALUE_UNREADABLE";
export type StartKeyedInvalid =
  | "INPUT_REFUSED" | "INPUT_NOT_JSON" | "VALUE_TOO_LARGE" | "TIME_ZONE_MISSING" | "TIME_BEFORE_MINIMUM"
  | "TIME_NOT_WHOLE_MICROSECONDS" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM"
  | "DURATION_NOT_WHOLE_MICROSECONDS" | "COUNT_OUT_OF_RANGE" | "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM"
  | "ID_GENERATION_FAILED" | "OPTION_KEY_UNKNOWN" | "TEXT_SIZE_OUT_OF_RANGE" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL";
export type StartKeyedFaults =
  | TransientError<StartKeyedTransient> | DeployError<StartKeyedDeploy> | InvalidCall<StartKeyedInvalid>;

// profile start_batch
export type StartBatchTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "ID_RANGE_NOT_OPEN";
export type StartBatchDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_READ_ONLY" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "WORKFLOW_VERSION_NOT_REGISTERED"
  | "WAKE_UP_ROUTE_NOT_REGISTERED" | "RETENTION_CLASS_NOT_REGISTERED" | "RUN_LIMIT_NOT_REGISTERED"
  | "RUN_LIMIT_OF_DEFINITION_DIFFERS" | "CLUSTER_SETTINGS_NOT_REGISTERED" | "CLIENT_CLOCK_SKEW_TOO_LARGE"
  | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED" | "SENDS_AND_STARTS_TURNED_OFF" | "BATCH_TOO_LARGE";
export type StartBatchInvalid =
  | "INPUT_REFUSED" | "INPUT_NOT_JSON" | "VALUE_TOO_LARGE" | "TIME_ZONE_MISSING" | "TIME_BEFORE_MINIMUM"
  | "TIME_NOT_WHOLE_MICROSECONDS" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM"
  | "DURATION_NOT_WHOLE_MICROSECONDS" | "COUNT_OUT_OF_RANGE" | "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM"
  | "ID_GENERATION_FAILED" | "OPTION_KEY_UNKNOWN" | "KEY_REPEATED_IN_BATCH" | "BATCH_ITEM_OF_ANOTHER_DEFINITION"
  | "BATCH_EMPTY";
export type StartBatchFaults =
  | TransientError<StartBatchTransient> | DeployError<StartBatchDeploy> | InvalidCall<StartBatchInvalid>;

// profile start_batch_keyed
export type StartBatchKeyedTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "ID_RANGE_NOT_OPEN";
export type StartBatchKeyedDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_READ_ONLY" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "WORKFLOW_VERSION_NOT_REGISTERED"
  | "WAKE_UP_ROUTE_NOT_REGISTERED" | "RETENTION_CLASS_NOT_REGISTERED" | "RUN_LIMIT_NOT_REGISTERED"
  | "RUN_LIMIT_OF_DEFINITION_DIFFERS" | "CLUSTER_SETTINGS_NOT_REGISTERED" | "CLIENT_CLOCK_SKEW_TOO_LARGE"
  | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED" | "SENDS_AND_STARTS_TURNED_OFF" | "RUN_VALUE_UNREADABLE"
  | "BATCH_TOO_LARGE";
export type StartBatchKeyedInvalid =
  | "INPUT_REFUSED" | "INPUT_NOT_JSON" | "VALUE_TOO_LARGE" | "TIME_ZONE_MISSING" | "TIME_BEFORE_MINIMUM"
  | "TIME_NOT_WHOLE_MICROSECONDS" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM"
  | "DURATION_NOT_WHOLE_MICROSECONDS" | "COUNT_OUT_OF_RANGE" | "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM"
  | "ID_GENERATION_FAILED" | "OPTION_KEY_UNKNOWN" | "TEXT_SIZE_OUT_OF_RANGE" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL"
  | "KEY_REPEATED_IN_BATCH" | "BATCH_ITEM_OF_ANOTHER_DEFINITION" | "BATCH_EMPTY";
export type StartBatchKeyedFaults =
  | TransientError<StartBatchKeyedTransient> | DeployError<StartBatchKeyedDeploy> | InvalidCall<StartBatchKeyedInvalid>;

// profile signal
export type SignalTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "ID_RANGE_NOT_OPEN";
export type SignalDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_READ_ONLY" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "CLUSTER_SETTINGS_NOT_REGISTERED"
  | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED" | "RUN_VALUE_UNREADABLE";
export type SignalInvalid =
  | "PAYLOAD_REFUSED" | "VALUE_TOO_LARGE" | "SIGNAL_NOT_DECLARED" | "SIGNAL_NAME_RESERVED" | "SIGNAL_MATCH_KEY_MISSING"
  | "SIGNAL_MATCH_KEY_NOT_TAKEN" | "TEXT_SIZE_OUT_OF_RANGE" | "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL"
  | "OPTION_KEY_UNKNOWN";
export type SignalFaults = TransientError<SignalTransient> | DeployError<SignalDeploy> | InvalidCall<SignalInvalid>;

// profile signal_or_start
export type SignalOrStartTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "ID_RANGE_NOT_OPEN" | "KEY_MOVED_DURING_CALL";
export type SignalOrStartDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_READ_ONLY" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "WORKFLOW_VERSION_NOT_REGISTERED"
  | "WAKE_UP_ROUTE_NOT_REGISTERED" | "RETENTION_CLASS_NOT_REGISTERED" | "RUN_LIMIT_NOT_REGISTERED"
  | "RUN_LIMIT_OF_DEFINITION_DIFFERS" | "CLUSTER_SETTINGS_NOT_REGISTERED" | "CLIENT_CLOCK_SKEW_TOO_LARGE"
  | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED" | "SENDS_AND_STARTS_TURNED_OFF" | "RUN_VALUE_UNREADABLE";
export type SignalOrStartInvalid =
  | "INPUT_REFUSED" | "INPUT_NOT_JSON" | "VALUE_TOO_LARGE" | "PAYLOAD_REFUSED" | "SIGNAL_NOT_DECLARED"
  | "SIGNAL_NAME_RESERVED" | "SIGNAL_MATCH_KEY_MISSING" | "SIGNAL_MATCH_KEY_NOT_TAKEN" | "TEXT_SIZE_OUT_OF_RANGE"
  | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM" | "DURATION_NOT_WHOLE_MICROSECONDS" | "COUNT_OUT_OF_RANGE"
  | "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM" | "TEXT_NOT_UTF8" | "ID_GENERATION_FAILED"
  | "TIME_ZONE_MISSING" | "TIME_BEFORE_MINIMUM" | "TIME_NOT_WHOLE_MICROSECONDS" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN";
export type SignalOrStartFaults =
  | TransientError<SignalOrStartTransient> | DeployError<SignalOrStartDeploy> | InvalidCall<SignalOrStartInvalid>;

// profile rerun_task
export type RerunTaskTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "ID_RANGE_NOT_OPEN";
export type RerunTaskDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_READ_ONLY" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "TASK_NOT_REGISTERED"
  | "TASK_NOT_QUEUED" | "QUEUE_NOT_REGISTERED" | "QUEUE_NOT_SERVED_FOR_TASK_MODE" | "RETENTION_CLASS_NOT_REGISTERED"
  | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS" | "CLUSTER_SETTINGS_NOT_REGISTERED"
  | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED"
  | "SENDS_AND_STARTS_TURNED_OFF" | "RUN_VALUE_UNREADABLE";
export type RerunTaskInvalid =
  | "TEXT_SIZE_OUT_OF_RANGE" | "NAME_INVALID" | "TEXT_NOT_UTF8" | "QUEUE_NAME_INVALID" | "TEXT_HAS_NUL"
  | "OPTION_KEY_UNKNOWN";
export type RerunTaskFaults =
  | TransientError<RerunTaskTransient> | DeployError<RerunTaskDeploy> | InvalidCall<RerunTaskInvalid>;

// profile rerun_task_keyed
export type RerunTaskKeyedTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "ID_RANGE_NOT_OPEN";
export type RerunTaskKeyedDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_READ_ONLY" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "TASK_NOT_REGISTERED"
  | "TASK_NOT_QUEUED" | "QUEUE_NOT_REGISTERED" | "QUEUE_NOT_SERVED_FOR_TASK_MODE" | "RETENTION_CLASS_NOT_REGISTERED"
  | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS" | "CLUSTER_SETTINGS_NOT_REGISTERED"
  | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED"
  | "SENDS_AND_STARTS_TURNED_OFF" | "RUN_VALUE_UNREADABLE";
export type RerunTaskKeyedInvalid =
  | "TEXT_SIZE_OUT_OF_RANGE" | "NAME_INVALID" | "TEXT_NOT_UTF8" | "QUEUE_NAME_INVALID" | "TEXT_HAS_NUL"
  | "OPTION_KEY_UNKNOWN" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM" | "DURATION_NOT_WHOLE_MICROSECONDS";
export type RerunTaskKeyedFaults =
  | TransientError<RerunTaskKeyedTransient> | DeployError<RerunTaskKeyedDeploy> | InvalidCall<RerunTaskKeyedInvalid>;

// profile rerun_workflow
export type RerunWorkflowTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "ID_RANGE_NOT_OPEN";
export type RerunWorkflowDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_READ_ONLY" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "WORKFLOW_VERSION_NOT_REGISTERED"
  | "WAKE_UP_ROUTE_NOT_REGISTERED" | "RETENTION_CLASS_NOT_REGISTERED" | "RUN_LIMIT_NOT_REGISTERED"
  | "RUN_LIMIT_OF_DEFINITION_DIFFERS" | "CLUSTER_SETTINGS_NOT_REGISTERED" | "CLIENT_CLOCK_SKEW_TOO_LARGE"
  | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED" | "SENDS_AND_STARTS_TURNED_OFF" | "RUN_VALUE_UNREADABLE";
export type RerunWorkflowInvalid =
  | "TEXT_SIZE_OUT_OF_RANGE" | "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN";
export type RerunWorkflowFaults =
  | TransientError<RerunWorkflowTransient> | DeployError<RerunWorkflowDeploy> | InvalidCall<RerunWorkflowInvalid>;

// profile rerun_workflow_keyed
export type RerunWorkflowKeyedTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "ID_RANGE_NOT_OPEN";
export type RerunWorkflowKeyedDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_READ_ONLY" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "WORKFLOW_VERSION_NOT_REGISTERED"
  | "WAKE_UP_ROUTE_NOT_REGISTERED" | "RETENTION_CLASS_NOT_REGISTERED" | "RUN_LIMIT_NOT_REGISTERED"
  | "RUN_LIMIT_OF_DEFINITION_DIFFERS" | "CLUSTER_SETTINGS_NOT_REGISTERED" | "CLIENT_CLOCK_SKEW_TOO_LARGE"
  | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED" | "SENDS_AND_STARTS_TURNED_OFF" | "RUN_VALUE_UNREADABLE";
export type RerunWorkflowKeyedInvalid =
  | "TEXT_SIZE_OUT_OF_RANGE" | "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN"
  | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM" | "DURATION_NOT_WHOLE_MICROSECONDS";
export type RerunWorkflowKeyedFaults =
  | TransientError<RerunWorkflowKeyedTransient> | DeployError<RerunWorkflowKeyedDeploy>
  | InvalidCall<RerunWorkflowKeyedInvalid>;

// profile repeat_send
export type RepeatSendDeploy =
  | "TASK_NOT_REGISTERED" | "TASK_NOT_QUEUED" | "QUEUE_NOT_REGISTERED" | "QUEUE_NOT_SERVED_FOR_TASK_MODE"
  | "RETENTION_CLASS_NOT_REGISTERED" | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS"
  | "CLUSTER_SETTINGS_NOT_REGISTERED" | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT"
  | "VALUE_CODEC_REFUSED" | "SENDS_AND_STARTS_TURNED_OFF";
export type RepeatSendInvalid = "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM";
export type RepeatSendFaults = DeployError<RepeatSendDeploy> | InvalidCall<RepeatSendInvalid>;

// profile repeat_send_batch
export type RepeatSendBatchDeploy =
  | "TASK_NOT_REGISTERED" | "TASK_NOT_QUEUED" | "QUEUE_NOT_REGISTERED" | "QUEUE_NOT_SERVED_FOR_TASK_MODE"
  | "RETENTION_CLASS_NOT_REGISTERED" | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS"
  | "CLUSTER_SETTINGS_NOT_REGISTERED" | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT"
  | "VALUE_CODEC_REFUSED" | "SENDS_AND_STARTS_TURNED_OFF" | "BATCH_TOO_LARGE";
export type RepeatSendBatchInvalid = "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM";
export type RepeatSendBatchFaults = DeployError<RepeatSendBatchDeploy> | InvalidCall<RepeatSendBatchInvalid>;

// profile repeat_start
export type RepeatStartDeploy =
  | "WORKFLOW_VERSION_NOT_REGISTERED" | "WAKE_UP_ROUTE_NOT_REGISTERED" | "RETENTION_CLASS_NOT_REGISTERED"
  | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS" | "CLUSTER_SETTINGS_NOT_REGISTERED"
  | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED"
  | "SENDS_AND_STARTS_TURNED_OFF";
export type RepeatStartInvalid = "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM";
export type RepeatStartFaults = DeployError<RepeatStartDeploy> | InvalidCall<RepeatStartInvalid>;

// profile repeat_start_batch
export type RepeatStartBatchDeploy =
  | "WORKFLOW_VERSION_NOT_REGISTERED" | "WAKE_UP_ROUTE_NOT_REGISTERED" | "RETENTION_CLASS_NOT_REGISTERED"
  | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS" | "CLUSTER_SETTINGS_NOT_REGISTERED"
  | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED"
  | "SENDS_AND_STARTS_TURNED_OFF" | "BATCH_TOO_LARGE";
export type RepeatStartBatchInvalid = "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM";
export type RepeatStartBatchFaults = DeployError<RepeatStartBatchDeploy> | InvalidCall<RepeatStartBatchInvalid>;

// profile repeat_signal
export type RepeatSignalDeploy =
  | "CLUSTER_SETTINGS_NOT_REGISTERED" | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT"
  | "VALUE_CODEC_REFUSED" | "RUN_VALUE_UNREADABLE";
export type RepeatSignalInvalid = "SIGNAL_NOT_DECLARED";
export type RepeatSignalFaults = DeployError<RepeatSignalDeploy> | InvalidCall<RepeatSignalInvalid>;

// profile repeat_rerun_task
export type RepeatRerunTaskDeploy =
  | "TASK_NOT_REGISTERED" | "TASK_NOT_QUEUED" | "QUEUE_NOT_REGISTERED" | "QUEUE_NOT_SERVED_FOR_TASK_MODE"
  | "RETENTION_CLASS_NOT_REGISTERED" | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS"
  | "CLUSTER_SETTINGS_NOT_REGISTERED" | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT"
  | "VALUE_CODEC_REFUSED" | "SENDS_AND_STARTS_TURNED_OFF";
export type RepeatRerunTaskFaults = DeployError<RepeatRerunTaskDeploy>;

// profile repeat_rerun_workflow
export type RepeatRerunWorkflowDeploy =
  | "WORKFLOW_VERSION_NOT_REGISTERED" | "WAKE_UP_ROUTE_NOT_REGISTERED" | "RETENTION_CLASS_NOT_REGISTERED"
  | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS" | "CLUSTER_SETTINGS_NOT_REGISTERED"
  | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED"
  | "SENDS_AND_STARTS_TURNED_OFF";
export type RepeatRerunWorkflowFaults = DeployError<RepeatRerunWorkflowDeploy>;

// profile command
export type CommandTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "ID_RANGE_NOT_OPEN";
export type CommandDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_READ_ONLY" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "CLIENT_CLOCK_SKEW_TOO_LARGE";
export type CommandInvalid =
  | "TEXT_SIZE_OUT_OF_RANGE" | "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN";
export type CommandFaults = TransientError<CommandTransient> | DeployError<CommandDeploy> | InvalidCall<CommandInvalid>;

// profile command_request_end
export type CommandRequestEndTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "ID_RANGE_NOT_OPEN";
export type CommandRequestEndDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_READ_ONLY" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "CLIENT_CLOCK_SKEW_TOO_LARGE"
  | "CLUSTER_SETTINGS_NOT_REGISTERED" | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED"
  | "WORKFLOW_VERSION_NOT_REGISTERED";
export type CommandRequestEndInvalid =
  | "TEXT_SIZE_OUT_OF_RANGE" | "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN"
  | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM" | "DURATION_NOT_WHOLE_MICROSECONDS";
export type CommandRequestEndFaults =
  | TransientError<CommandRequestEndTransient> | DeployError<CommandRequestEndDeploy>
  | InvalidCall<CommandRequestEndInvalid>;

// profile command_move_version
export type CommandMoveVersionTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "ID_RANGE_NOT_OPEN";
export type CommandMoveVersionDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_READ_ONLY" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "CLIENT_CLOCK_SKEW_TOO_LARGE"
  | "WORKFLOW_VERSION_NOT_REGISTERED";
export type CommandMoveVersionInvalid =
  | "TEXT_SIZE_OUT_OF_RANGE" | "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN"
  | "COUNT_OUT_OF_RANGE";
export type CommandMoveVersionFaults =
  | TransientError<CommandMoveVersionTransient> | DeployError<CommandMoveVersionDeploy>
  | InvalidCall<CommandMoveVersionInvalid>;

// profile recorded_command
export type RecordedCommandInvalid =
  | "TEXT_SIZE_OUT_OF_RANGE" | "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN";
export type RecordedCommandFaults = InvalidCall<RecordedCommandInvalid>;

// profile recorded_request_end
export type RecordedRequestEndInvalid =
  | "TEXT_SIZE_OUT_OF_RANGE" | "NAME_INVALID" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM"
  | "DURATION_NOT_WHOLE_MICROSECONDS" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN";
export type RecordedRequestEndFaults = InvalidCall<RecordedRequestEndInvalid>;

// profile recorded_move_version
export type RecordedMoveVersionInvalid =
  | "TEXT_SIZE_OUT_OF_RANGE" | "NAME_INVALID" | "COUNT_OUT_OF_RANGE" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL"
  | "OPTION_KEY_UNKNOWN";
export type RecordedMoveVersionFaults = InvalidCall<RecordedMoveVersionInvalid>;

// profile read_state
export type ReadStateTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN";
export type ReadStateDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "RUN_VALUE_UNREADABLE"
  | "RUN_ERROR_CODE_UNKNOWN" | "VALUE_CODEC_REFUSED";
export type ReadStateInvalid = "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL";
export type ReadStateFaults =
  | TransientError<ReadStateTransient> | DeployError<ReadStateDeploy> | InvalidCall<ReadStateInvalid>;

// profile end_hooks_read
export type EndHooksReadTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN";
export type EndHooksReadDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "RUN_VALUE_UNREADABLE"
  | "RUN_ERROR_CODE_UNKNOWN" | "VALUE_CODEC_REFUSED";
export type EndHooksReadInvalid = "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN";
export type EndHooksReadFaults =
  | TransientError<EndHooksReadTransient> | DeployError<EndHooksReadDeploy> | InvalidCall<EndHooksReadInvalid>;

// profile read_by_id
export type ReadByIdTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN";
export type ReadByIdDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING";
export type ReadByIdFaults = TransientError<ReadByIdTransient> | DeployError<ReadByIdDeploy>;

// profile read_value
export type ReadValueTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN";
export type ReadValueDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "RUN_VALUE_UNREADABLE"
  | "RUN_ERROR_CODE_UNKNOWN" | "VALUE_CODEC_REFUSED";
export type ReadValueInvalid = "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL";
export type ReadValueFaults =
  | TransientError<ReadValueTransient> | DeployError<ReadValueDeploy> | InvalidCall<ReadValueInvalid>;

// profile read_published
export type ReadPublishedTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN";
export type ReadPublishedDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "RUN_VALUE_UNREADABLE"
  | "RUN_ERROR_CODE_UNKNOWN" | "VALUE_CODEC_REFUSED";
export type ReadPublishedInvalid = "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "PUBLISHED_VALUE_NOT_DECLARED";
export type ReadPublishedFaults =
  | TransientError<ReadPublishedTransient> | DeployError<ReadPublishedDeploy> | InvalidCall<ReadPublishedInvalid>;

// profile read_pages
export type ReadPagesTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN";
export type ReadPagesDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "RUN_VALUE_UNREADABLE"
  | "RUN_ERROR_CODE_UNKNOWN" | "VALUE_CODEC_REFUSED";
export type ReadPagesInvalid =
  | "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "COUNT_OUT_OF_RANGE" | "CURSOR_OF_ANOTHER_LIST"
  | "TEXT_FORM_MALFORMED" | "TEXT_FROM_NEWER_FORMAT" | "OPTION_KEY_UNKNOWN";
export type ReadPagesFaults =
  | TransientError<ReadPagesTransient> | DeployError<ReadPagesDeploy> | InvalidCall<ReadPagesInvalid>;

// profile read_step
export type ReadStepTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN";
export type ReadStepDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "RUN_VALUE_UNREADABLE"
  | "RUN_ERROR_CODE_UNKNOWN" | "VALUE_CODEC_REFUSED";
export type ReadStepInvalid =
  | "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "STEP_OF_ANOTHER_DEFINITION" | "NODE_ID_ON_DURABLE_FUNCTION_RUN"
  | "COUNT_OUT_OF_RANGE" | "TEXT_SIZE_OUT_OF_RANGE";
export type ReadStepFaults =
  | TransientError<ReadStepTransient> | DeployError<ReadStepDeploy> | InvalidCall<ReadStepInvalid>;

// profile read_end_hooks
export type ReadEndHooksTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN";
export type ReadEndHooksDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "RUN_VALUE_UNREADABLE"
  | "RUN_ERROR_CODE_UNKNOWN" | "VALUE_CODEC_REFUSED";
export type ReadEndHooksInvalid =
  | "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "STEP_OF_ANOTHER_DEFINITION" | "NODE_ID_ON_DURABLE_FUNCTION_RUN"
  | "COUNT_OUT_OF_RANGE" | "TEXT_SIZE_OUT_OF_RANGE" | "OPTION_KEY_UNKNOWN";
export type ReadEndHooksFaults =
  | TransientError<ReadEndHooksTransient> | DeployError<ReadEndHooksDeploy> | InvalidCall<ReadEndHooksInvalid>;

// profile wait_run
export type WaitRunTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN";
export type WaitRunDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "RUN_VALUE_UNREADABLE"
  | "RUN_ERROR_CODE_UNKNOWN" | "VALUE_CODEC_REFUSED";
export type WaitRunInvalid =
  | "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM"
  | "DURATION_NOT_WHOLE_MICROSECONDS" | "OPTION_KEY_UNKNOWN";
export type WaitRunFaults = TransientError<WaitRunTransient> | DeployError<WaitRunDeploy> | InvalidCall<WaitRunInvalid>;

// profile wait_change
export type WaitChangeTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN";
export type WaitChangeDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "RUN_VALUE_UNREADABLE"
  | "RUN_ERROR_CODE_UNKNOWN" | "VALUE_CODEC_REFUSED";
export type WaitChangeInvalid =
  | "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM"
  | "DURATION_NOT_WHOLE_MICROSECONDS" | "OPTION_KEY_UNKNOWN";
export type WaitChangeFaults =
  | TransientError<WaitChangeTransient> | DeployError<WaitChangeDeploy> | InvalidCall<WaitChangeInvalid>;

// profile wait_published
export type WaitPublishedTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN";
export type WaitPublishedDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "RUN_VALUE_UNREADABLE"
  | "RUN_ERROR_CODE_UNKNOWN" | "VALUE_CODEC_REFUSED";
export type WaitPublishedInvalid =
  | "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "PUBLISHED_VALUE_NOT_DECLARED" | "DURATION_OUT_OF_RANGE"
  | "DURATION_OVER_MAXIMUM" | "DURATION_NOT_WHOLE_MICROSECONDS" | "OPTION_KEY_UNKNOWN";
export type WaitPublishedFaults =
  | TransientError<WaitPublishedTransient> | DeployError<WaitPublishedDeploy> | InvalidCall<WaitPublishedInvalid>;

// profile wait_change_after
export type WaitChangeAfterTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN";
export type WaitChangeAfterDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "RUN_VALUE_UNREADABLE"
  | "RUN_ERROR_CODE_UNKNOWN" | "VALUE_CODEC_REFUSED";
export type WaitChangeAfterInvalid =
  | "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM"
  | "DURATION_NOT_WHOLE_MICROSECONDS" | "OPTION_KEY_UNKNOWN" | "TEXT_OF_ANOTHER_KIND";
export type WaitChangeAfterFaults =
  | TransientError<WaitChangeAfterTransient> | DeployError<WaitChangeAfterDeploy> | InvalidCall<WaitChangeAfterInvalid>;

// profile wait_published_after
export type WaitPublishedAfterTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN";
export type WaitPublishedAfterDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "RUN_VALUE_UNREADABLE"
  | "RUN_ERROR_CODE_UNKNOWN" | "VALUE_CODEC_REFUSED";
export type WaitPublishedAfterInvalid =
  | "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "PUBLISHED_VALUE_NOT_DECLARED" | "DURATION_OUT_OF_RANGE"
  | "DURATION_OVER_MAXIMUM" | "DURATION_NOT_WHOLE_MICROSECONDS" | "OPTION_KEY_UNKNOWN" | "TEXT_OF_ANOTHER_KIND"
  | "TEXT_OF_ANOTHER_DEFINITION";
export type WaitPublishedAfterFaults =
  | TransientError<WaitPublishedAfterTransient> | DeployError<WaitPublishedAfterDeploy>
  | InvalidCall<WaitPublishedAfterInvalid>;

// profile wait_output
export type WaitOutputTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN";
export type WaitOutputDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "RUN_VALUE_UNREADABLE"
  | "RUN_ERROR_CODE_UNKNOWN" | "VALUE_CODEC_REFUSED";
export type WaitOutputInvalid =
  | "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM"
  | "DURATION_NOT_WHOLE_MICROSECONDS" | "COUNT_OUT_OF_RANGE" | "OPTION_KEY_UNKNOWN";
export type WaitOutputFaults =
  | TransientError<WaitOutputTransient> | DeployError<WaitOutputDeploy> | InvalidCall<WaitOutputInvalid>;

// profile wait_reply
export type WaitReplyTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN";
export type WaitReplyDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "RUN_VALUE_UNREADABLE"
  | "RUN_ERROR_CODE_UNKNOWN" | "VALUE_CODEC_REFUSED";
export type WaitReplyInvalid =
  | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM" | "DURATION_NOT_WHOLE_MICROSECONDS" | "OPTION_KEY_UNKNOWN";
export type WaitReplyFaults =
  | TransientError<WaitReplyTransient> | DeployError<WaitReplyDeploy> | InvalidCall<WaitReplyInvalid>;

// profile run_for_key
export type RunForKeyTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN";
export type RunForKeyDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "RUN_VALUE_UNREADABLE"
  | "RUN_ERROR_CODE_UNKNOWN" | "VALUE_CODEC_REFUSED";
export type RunForKeyInvalid = "TEXT_SIZE_OUT_OF_RANGE" | "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL";
export type RunForKeyFaults =
  | TransientError<RunForKeyTransient> | DeployError<RunForKeyDeploy> | InvalidCall<RunForKeyInvalid>;

// profile call_answer
export type CallAnswerTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN" | "APP_DATABASE_UNREACHABLE";
export type CallAnswerDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "RUN_VALUE_UNREADABLE"
  | "RUN_ERROR_CODE_UNKNOWN" | "VALUE_CODEC_REFUSED" | "APP_DATABASE_READ_REFUSED";
export type CallAnswerInvalid = "CALL_OF_ANOTHER_DATABASE" | "CALL_STORAGE_MISMATCH" | "APP_DATABASE_NOT_IN_CONFIG";
export type CallAnswerFaults =
  | TransientError<CallAnswerTransient> | DeployError<CallAnswerDeploy> | InvalidCall<CallAnswerInvalid>;

// profile list_runs
export type ListRunsTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN";
export type ListRunsDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING";
export type ListRunsInvalid =
  | "COUNT_OUT_OF_RANGE" | "CURSOR_OF_ANOTHER_LIST" | "TEXT_FORM_MALFORMED" | "TEXT_FROM_NEWER_FORMAT" | "NAME_INVALID"
  | "TIME_ZONE_MISSING" | "TIME_BEFORE_MINIMUM" | "TIME_NOT_WHOLE_MICROSECONDS" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL"
  | "DUE_TIME_OVER_MAXIMUM" | "OPTION_KEY_UNKNOWN";
export type ListRunsFaults =
  | TransientError<ListRunsTransient> | DeployError<ListRunsDeploy> | InvalidCall<ListRunsInvalid>;

// profile tx_send
export type TxSendDeploy =
  | "TASK_NOT_REGISTERED" | "TASK_NOT_QUEUED" | "QUEUE_NOT_REGISTERED" | "QUEUE_NOT_SERVED_FOR_TASK_MODE"
  | "RETENTION_CLASS_NOT_REGISTERED" | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS"
  | "CLUSTER_SETTINGS_NOT_REGISTERED" | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT"
  | "VALUE_CODEC_REFUSED" | "SENDS_AND_STARTS_TURNED_OFF" | "CALLER_CONNECTION_OTHER_DATABASE";
export type TxSendInvalid =
  | "INPUT_REFUSED" | "INPUT_NOT_JSON" | "VALUE_TOO_LARGE" | "TIME_ZONE_MISSING" | "TIME_BEFORE_MINIMUM"
  | "TIME_NOT_WHOLE_MICROSECONDS" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM"
  | "DURATION_NOT_WHOLE_MICROSECONDS" | "COUNT_OUT_OF_RANGE" | "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM"
  | "CALLER_TRANSACTION_NOT_OPEN" | "ID_GENERATION_FAILED" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN";
export type TxSendCallerCause =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_READ_ONLY" | "TRANSACTION_ALREADY_ABORTED"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "ID_RANGE_NOT_OPEN";
export type TxSendFaults = DeployError<TxSendDeploy> | InvalidCall<TxSendInvalid>;
export type TxSendTransactionFailure = CallerTransactionFailed<TxSendCallerCause>;

// profile tx_begin_commit
export type TxBeginCommitTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED";
export type TxBeginCommitFaults = TransientError<TxBeginCommitTransient>;

// profile tx_send_keyed
export type TxSendKeyedDeploy =
  | "TASK_NOT_REGISTERED" | "TASK_NOT_QUEUED" | "QUEUE_NOT_REGISTERED" | "QUEUE_NOT_SERVED_FOR_TASK_MODE"
  | "RETENTION_CLASS_NOT_REGISTERED" | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS"
  | "CLUSTER_SETTINGS_NOT_REGISTERED" | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT"
  | "VALUE_CODEC_REFUSED" | "SENDS_AND_STARTS_TURNED_OFF" | "CALLER_CONNECTION_OTHER_DATABASE" | "RUN_VALUE_UNREADABLE";
export type TxSendKeyedInvalid =
  | "INPUT_REFUSED" | "INPUT_NOT_JSON" | "VALUE_TOO_LARGE" | "TIME_ZONE_MISSING" | "TIME_BEFORE_MINIMUM"
  | "TIME_NOT_WHOLE_MICROSECONDS" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM"
  | "DURATION_NOT_WHOLE_MICROSECONDS" | "COUNT_OUT_OF_RANGE" | "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM"
  | "CALLER_TRANSACTION_NOT_OPEN" | "ID_GENERATION_FAILED" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN"
  | "TEXT_SIZE_OUT_OF_RANGE" | "TEXT_NOT_UTF8";
export type TxSendKeyedCallerCause =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_READ_ONLY" | "TRANSACTION_ALREADY_ABORTED"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "ID_RANGE_NOT_OPEN";
export type TxSendKeyedFaults = DeployError<TxSendKeyedDeploy> | InvalidCall<TxSendKeyedInvalid>;
export type TxSendKeyedTransactionFailure = CallerTransactionFailed<TxSendKeyedCallerCause>;

// profile tx_send_batch
export type TxSendBatchDeploy =
  | "TASK_NOT_REGISTERED" | "TASK_NOT_QUEUED" | "QUEUE_NOT_REGISTERED" | "QUEUE_NOT_SERVED_FOR_TASK_MODE"
  | "RETENTION_CLASS_NOT_REGISTERED" | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS"
  | "CLUSTER_SETTINGS_NOT_REGISTERED" | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT"
  | "VALUE_CODEC_REFUSED" | "SENDS_AND_STARTS_TURNED_OFF" | "CALLER_CONNECTION_OTHER_DATABASE" | "BATCH_TOO_LARGE";
export type TxSendBatchInvalid =
  | "INPUT_REFUSED" | "INPUT_NOT_JSON" | "VALUE_TOO_LARGE" | "TIME_ZONE_MISSING" | "TIME_BEFORE_MINIMUM"
  | "TIME_NOT_WHOLE_MICROSECONDS" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM"
  | "DURATION_NOT_WHOLE_MICROSECONDS" | "COUNT_OUT_OF_RANGE" | "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM"
  | "CALLER_TRANSACTION_NOT_OPEN" | "ID_GENERATION_FAILED" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN"
  | "KEY_REPEATED_IN_BATCH" | "BATCH_ITEM_OF_ANOTHER_DEFINITION" | "BATCH_EMPTY";
export type TxSendBatchCallerCause =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_READ_ONLY" | "TRANSACTION_ALREADY_ABORTED"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "ID_RANGE_NOT_OPEN";
export type TxSendBatchFaults = DeployError<TxSendBatchDeploy> | InvalidCall<TxSendBatchInvalid>;
export type TxSendBatchTransactionFailure = CallerTransactionFailed<TxSendBatchCallerCause>;

// profile tx_send_batch_keyed
export type TxSendBatchKeyedDeploy =
  | "TASK_NOT_REGISTERED" | "TASK_NOT_QUEUED" | "QUEUE_NOT_REGISTERED" | "QUEUE_NOT_SERVED_FOR_TASK_MODE"
  | "RETENTION_CLASS_NOT_REGISTERED" | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS"
  | "CLUSTER_SETTINGS_NOT_REGISTERED" | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT"
  | "VALUE_CODEC_REFUSED" | "SENDS_AND_STARTS_TURNED_OFF" | "CALLER_CONNECTION_OTHER_DATABASE" | "RUN_VALUE_UNREADABLE"
  | "BATCH_TOO_LARGE";
export type TxSendBatchKeyedInvalid =
  | "INPUT_REFUSED" | "INPUT_NOT_JSON" | "VALUE_TOO_LARGE" | "TIME_ZONE_MISSING" | "TIME_BEFORE_MINIMUM"
  | "TIME_NOT_WHOLE_MICROSECONDS" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM"
  | "DURATION_NOT_WHOLE_MICROSECONDS" | "COUNT_OUT_OF_RANGE" | "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM"
  | "CALLER_TRANSACTION_NOT_OPEN" | "ID_GENERATION_FAILED" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN"
  | "TEXT_SIZE_OUT_OF_RANGE" | "TEXT_NOT_UTF8" | "KEY_REPEATED_IN_BATCH" | "BATCH_ITEM_OF_ANOTHER_DEFINITION"
  | "BATCH_EMPTY";
export type TxSendBatchKeyedCallerCause =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_READ_ONLY" | "TRANSACTION_ALREADY_ABORTED"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "ID_RANGE_NOT_OPEN";
export type TxSendBatchKeyedFaults = DeployError<TxSendBatchKeyedDeploy> | InvalidCall<TxSendBatchKeyedInvalid>;
export type TxSendBatchKeyedTransactionFailure = CallerTransactionFailed<TxSendBatchKeyedCallerCause>;

// profile tx_start
export type TxStartDeploy =
  | "WORKFLOW_VERSION_NOT_REGISTERED" | "WAKE_UP_ROUTE_NOT_REGISTERED" | "RETENTION_CLASS_NOT_REGISTERED"
  | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS" | "CLUSTER_SETTINGS_NOT_REGISTERED"
  | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED"
  | "SENDS_AND_STARTS_TURNED_OFF" | "CALLER_CONNECTION_OTHER_DATABASE";
export type TxStartInvalid =
  | "INPUT_REFUSED" | "INPUT_NOT_JSON" | "VALUE_TOO_LARGE" | "TIME_ZONE_MISSING" | "TIME_BEFORE_MINIMUM"
  | "TIME_NOT_WHOLE_MICROSECONDS" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM"
  | "DURATION_NOT_WHOLE_MICROSECONDS" | "COUNT_OUT_OF_RANGE" | "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM"
  | "CALLER_TRANSACTION_NOT_OPEN" | "ID_GENERATION_FAILED" | "OPTION_KEY_UNKNOWN";
export type TxStartCallerCause =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_READ_ONLY" | "TRANSACTION_ALREADY_ABORTED"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "ID_RANGE_NOT_OPEN";
export type TxStartFaults = DeployError<TxStartDeploy> | InvalidCall<TxStartInvalid>;
export type TxStartTransactionFailure = CallerTransactionFailed<TxStartCallerCause>;

// profile tx_start_keyed
export type TxStartKeyedDeploy =
  | "WORKFLOW_VERSION_NOT_REGISTERED" | "WAKE_UP_ROUTE_NOT_REGISTERED" | "RETENTION_CLASS_NOT_REGISTERED"
  | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS" | "CLUSTER_SETTINGS_NOT_REGISTERED"
  | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED"
  | "SENDS_AND_STARTS_TURNED_OFF" | "CALLER_CONNECTION_OTHER_DATABASE" | "RUN_VALUE_UNREADABLE";
export type TxStartKeyedInvalid =
  | "INPUT_REFUSED" | "INPUT_NOT_JSON" | "VALUE_TOO_LARGE" | "TIME_ZONE_MISSING" | "TIME_BEFORE_MINIMUM"
  | "TIME_NOT_WHOLE_MICROSECONDS" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM"
  | "DURATION_NOT_WHOLE_MICROSECONDS" | "COUNT_OUT_OF_RANGE" | "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM"
  | "CALLER_TRANSACTION_NOT_OPEN" | "ID_GENERATION_FAILED" | "OPTION_KEY_UNKNOWN" | "TEXT_SIZE_OUT_OF_RANGE"
  | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL";
export type TxStartKeyedCallerCause =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_READ_ONLY" | "TRANSACTION_ALREADY_ABORTED"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "ID_RANGE_NOT_OPEN";
export type TxStartKeyedFaults = DeployError<TxStartKeyedDeploy> | InvalidCall<TxStartKeyedInvalid>;
export type TxStartKeyedTransactionFailure = CallerTransactionFailed<TxStartKeyedCallerCause>;

// profile tx_start_batch
export type TxStartBatchDeploy =
  | "WORKFLOW_VERSION_NOT_REGISTERED" | "WAKE_UP_ROUTE_NOT_REGISTERED" | "RETENTION_CLASS_NOT_REGISTERED"
  | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS" | "CLUSTER_SETTINGS_NOT_REGISTERED"
  | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED"
  | "SENDS_AND_STARTS_TURNED_OFF" | "CALLER_CONNECTION_OTHER_DATABASE" | "BATCH_TOO_LARGE";
export type TxStartBatchInvalid =
  | "INPUT_REFUSED" | "INPUT_NOT_JSON" | "VALUE_TOO_LARGE" | "TIME_ZONE_MISSING" | "TIME_BEFORE_MINIMUM"
  | "TIME_NOT_WHOLE_MICROSECONDS" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM"
  | "DURATION_NOT_WHOLE_MICROSECONDS" | "COUNT_OUT_OF_RANGE" | "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM"
  | "CALLER_TRANSACTION_NOT_OPEN" | "ID_GENERATION_FAILED" | "OPTION_KEY_UNKNOWN" | "KEY_REPEATED_IN_BATCH"
  | "BATCH_ITEM_OF_ANOTHER_DEFINITION" | "BATCH_EMPTY" | "TEXT_SIZE_OUT_OF_RANGE" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL";
export type TxStartBatchCallerCause =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_READ_ONLY" | "TRANSACTION_ALREADY_ABORTED"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "ID_RANGE_NOT_OPEN";
export type TxStartBatchFaults = DeployError<TxStartBatchDeploy> | InvalidCall<TxStartBatchInvalid>;
export type TxStartBatchTransactionFailure = CallerTransactionFailed<TxStartBatchCallerCause>;

// profile tx_signal
export type TxSignalDeploy =
  | "CLUSTER_SETTINGS_NOT_REGISTERED" | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT"
  | "VALUE_CODEC_REFUSED" | "CALLER_CONNECTION_OTHER_DATABASE" | "RETENTION_CLASS_NOT_REGISTERED";
export type TxSignalInvalid =
  | "PAYLOAD_REFUSED" | "VALUE_TOO_LARGE" | "SIGNAL_NOT_DECLARED" | "SIGNAL_NAME_RESERVED" | "SIGNAL_MATCH_KEY_MISSING"
  | "SIGNAL_MATCH_KEY_NOT_TAKEN" | "TEXT_SIZE_OUT_OF_RANGE" | "NAME_INVALID" | "CALLER_TRANSACTION_NOT_OPEN"
  | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN";
export type TxSignalCallerCause =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_READ_ONLY" | "TRANSACTION_ALREADY_ABORTED"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "ID_RANGE_NOT_OPEN";
export type TxSignalFaults = DeployError<TxSignalDeploy> | InvalidCall<TxSignalInvalid>;
export type TxSignalTransactionFailure = CallerTransactionFailed<TxSignalCallerCause>;

// profile tx_signal_or_start
export type TxSignalOrStartDeploy =
  | "WORKFLOW_VERSION_NOT_REGISTERED" | "WAKE_UP_ROUTE_NOT_REGISTERED" | "RETENTION_CLASS_NOT_REGISTERED"
  | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS" | "CLUSTER_SETTINGS_NOT_REGISTERED"
  | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED"
  | "SENDS_AND_STARTS_TURNED_OFF" | "CALLER_CONNECTION_OTHER_DATABASE";
export type TxSignalOrStartInvalid =
  | "INPUT_REFUSED" | "INPUT_NOT_JSON" | "VALUE_TOO_LARGE" | "PAYLOAD_REFUSED" | "SIGNAL_NOT_DECLARED"
  | "SIGNAL_NAME_RESERVED" | "SIGNAL_MATCH_KEY_MISSING" | "SIGNAL_MATCH_KEY_NOT_TAKEN" | "TEXT_SIZE_OUT_OF_RANGE"
  | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM" | "DURATION_NOT_WHOLE_MICROSECONDS" | "COUNT_OUT_OF_RANGE"
  | "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM" | "CALLER_TRANSACTION_NOT_OPEN" | "TEXT_NOT_UTF8"
  | "ID_GENERATION_FAILED" | "TIME_ZONE_MISSING" | "TIME_BEFORE_MINIMUM" | "TIME_NOT_WHOLE_MICROSECONDS"
  | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN";
export type TxSignalOrStartCallerCause =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_READ_ONLY" | "TRANSACTION_ALREADY_ABORTED"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "ID_RANGE_NOT_OPEN";
export type TxSignalOrStartFaults = DeployError<TxSignalOrStartDeploy> | InvalidCall<TxSignalOrStartInvalid>;
export type TxSignalOrStartTransactionFailure = CallerTransactionFailed<TxSignalOrStartCallerCause>;

// profile tx_rerun
export type TxRerunDeploy =
  | "CLUSTER_SETTINGS_NOT_REGISTERED" | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT"
  | "VALUE_CODEC_REFUSED" | "SENDS_AND_STARTS_TURNED_OFF" | "CALLER_CONNECTION_OTHER_DATABASE" | "RUN_VALUE_UNREADABLE";
export type TxRerunInvalid =
  | "TEXT_SIZE_OUT_OF_RANGE" | "NAME_INVALID" | "CALLER_TRANSACTION_NOT_OPEN" | "TEXT_NOT_UTF8" | "QUEUE_NAME_INVALID"
  | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN";
export type TxRerunCallerCause =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_READ_ONLY" | "TRANSACTION_ALREADY_ABORTED"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "ID_RANGE_NOT_OPEN";
export type TxRerunFaults = DeployError<TxRerunDeploy> | InvalidCall<TxRerunInvalid>;
export type TxRerunTransactionFailure = CallerTransactionFailed<TxRerunCallerCause>;

// profile tx_rerun_keyed
export type TxRerunKeyedDeploy =
  | "CLUSTER_SETTINGS_NOT_REGISTERED" | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT"
  | "VALUE_CODEC_REFUSED" | "SENDS_AND_STARTS_TURNED_OFF" | "CALLER_CONNECTION_OTHER_DATABASE" | "RUN_VALUE_UNREADABLE";
export type TxRerunKeyedInvalid =
  | "TEXT_SIZE_OUT_OF_RANGE" | "NAME_INVALID" | "CALLER_TRANSACTION_NOT_OPEN" | "TEXT_NOT_UTF8" | "QUEUE_NAME_INVALID"
  | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM"
  | "DURATION_NOT_WHOLE_MICROSECONDS";
export type TxRerunKeyedCallerCause =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_READ_ONLY" | "TRANSACTION_ALREADY_ABORTED"
  | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "ID_RANGE_NOT_OPEN";
export type TxRerunKeyedFaults = DeployError<TxRerunKeyedDeploy> | InvalidCall<TxRerunKeyedInvalid>;
export type TxRerunKeyedTransactionFailure = CallerTransactionFailed<TxRerunKeyedCallerCause>;

// profile outbox_call
export type OutboxCallDeploy =
  | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED" | "SENDS_AND_STARTS_TURNED_OFF" | "BATCH_TOO_LARGE";
export type OutboxCallInvalid =
  | "INPUT_REFUSED" | "INPUT_NOT_JSON" | "VALUE_TOO_LARGE" | "PAYLOAD_REFUSED" | "SIGNAL_NOT_DECLARED"
  | "SIGNAL_NAME_RESERVED" | "SIGNAL_MATCH_KEY_MISSING" | "SIGNAL_MATCH_KEY_NOT_TAKEN" | "TIME_ZONE_MISSING"
  | "TIME_BEFORE_MINIMUM" | "TIME_NOT_WHOLE_MICROSECONDS" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM"
  | "DURATION_NOT_WHOLE_MICROSECONDS" | "COUNT_OUT_OF_RANGE" | "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM"
  | "TEXT_SIZE_OUT_OF_RANGE" | "NAME_INVALID" | "KEY_REPEATED_IN_BATCH" | "BATCH_ITEM_OF_ANOTHER_DEFINITION"
  | "BATCH_EMPTY" | "APP_DATABASE_NOT_IN_CONFIG" | "CALLER_TRANSACTION_NOT_OPEN" | "TEXT_NOT_UTF8"
  | "ID_GENERATION_FAILED" | "QUEUE_NAME_INVALID" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN";
export type OutboxCallCallerCause =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "APP_DATABASE_UNREACHABLE" | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED"
  | "DATABASE_SCHEMA_OBJECT_MISSING" | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED"
  | "DATABASE_DATA_CORRUPTED" | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING"
  | "DATABASE_COLUMN_MISSING" | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_READ_ONLY"
  | "APP_DATABASE_READ_REFUSED" | "TRANSACTION_ALREADY_ABORTED";
export type OutboxCallFaults = DeployError<OutboxCallDeploy> | InvalidCall<OutboxCallInvalid>;
export type OutboxCallTransactionFailure = CallerTransactionFailed<OutboxCallCallerCause>;

// profile apply_refused
export type ApplyRefusedDeploy =
  | "TASK_NOT_REGISTERED" | "TASK_NOT_QUEUED" | "QUEUE_NOT_REGISTERED" | "QUEUE_NOT_SERVED_FOR_TASK_MODE"
  | "RETENTION_CLASS_NOT_REGISTERED" | "RUN_LIMIT_NOT_REGISTERED" | "RUN_LIMIT_OF_DEFINITION_DIFFERS"
  | "WORKFLOW_VERSION_NOT_REGISTERED" | "WAKE_UP_ROUTE_NOT_REGISTERED" | "CLUSTER_SETTINGS_NOT_REGISTERED"
  | "CLIENT_CLOCK_SKEW_TOO_LARGE" | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED"
  | "SENDS_AND_STARTS_TURNED_OFF" | "DATABASE_AUTHENTICATION_REFUSED" | "DATABASE_CONNECTION_SETTINGS_UNREADABLE"
  | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING" | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT"
  | "DATABASE_SCHEMA_NEWER_THAN_CLIENT" | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "BATCH_TOO_LARGE"
  | "RUN_VALUE_UNREADABLE";
export type ApplyRefusedInvalid =
  | "INPUT_REFUSED" | "INPUT_NOT_JSON" | "VALUE_TOO_LARGE" | "PAYLOAD_REFUSED" | "SIGNAL_NOT_DECLARED"
  | "SIGNAL_NAME_RESERVED" | "NAME_INVALID" | "TEXT_NOT_UTF8" | "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM";
export type ApplyRefusedFaults = DeployError<ApplyRefusedDeploy> | InvalidCall<ApplyRefusedInvalid>;

// profile schedule_create
export type ScheduleCreateTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED";
export type ScheduleCreateDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_READ_ONLY" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SCHEDULE_TARGET_NOT_REGISTERED"
  | "QUEUE_NOT_SERVED_FOR_TASK_MODE" | "RETENTION_CLASS_NOT_REGISTERED" | "VALUE_OVER_REGISTERED_LIMIT"
  | "VALUE_CODEC_REFUSED" | "CLUSTER_SETTINGS_NOT_REGISTERED" | "CLIENT_CLOCK_SKEW_TOO_LARGE";
export type ScheduleCreateInvalid =
  | "NAME_INVALID" | "INPUT_REFUSED" | "INPUT_NOT_JSON" | "VALUE_TOO_LARGE" | "TIME_ZONE_MISSING" | "COUNT_OUT_OF_RANGE"
  | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM" | "DURATION_NOT_WHOLE_MICROSECONDS" | "TEXT_SIZE_OUT_OF_RANGE"
  | "TEXT_NOT_UTF8" | "TEXT_FORM_MALFORMED" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN";
export type ScheduleCreateFaults =
  | TransientError<ScheduleCreateTransient> | DeployError<ScheduleCreateDeploy> | InvalidCall<ScheduleCreateInvalid>;

// profile schedule_change
export type ScheduleChangeTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED";
export type ScheduleChangeDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_READ_ONLY" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SCHEDULE_TARGET_NOT_REGISTERED"
  | "QUEUE_NOT_SERVED_FOR_TASK_MODE" | "RETENTION_CLASS_NOT_REGISTERED" | "VALUE_OVER_REGISTERED_LIMIT"
  | "VALUE_CODEC_REFUSED" | "CLUSTER_SETTINGS_NOT_REGISTERED" | "CLIENT_CLOCK_SKEW_TOO_LARGE"
  | "SCHEDULE_NOT_REGISTERED";
export type ScheduleChangeInvalid =
  | "NAME_INVALID" | "INPUT_REFUSED" | "INPUT_NOT_JSON" | "VALUE_TOO_LARGE" | "TIME_ZONE_MISSING" | "COUNT_OUT_OF_RANGE"
  | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM" | "DURATION_NOT_WHOLE_MICROSECONDS" | "TEXT_SIZE_OUT_OF_RANGE"
  | "TEXT_NOT_UTF8" | "TEXT_FORM_MALFORMED" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN";
export type ScheduleChangeFaults =
  | TransientError<ScheduleChangeTransient> | DeployError<ScheduleChangeDeploy> | InvalidCall<ScheduleChangeInvalid>;

// profile schedule_command
export type ScheduleCommandTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED";
export type ScheduleCommandDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_READ_ONLY" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SCHEDULE_NOT_REGISTERED"
  | "SCHEDULE_TARGET_NOT_REGISTERED" | "CLIENT_CLOCK_SKEW_TOO_LARGE";
export type ScheduleCommandInvalid =
  | "NAME_INVALID" | "TEXT_SIZE_OUT_OF_RANGE" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN";
export type ScheduleCommandFaults =
  | TransientError<ScheduleCommandTransient> | DeployError<ScheduleCommandDeploy> | InvalidCall<ScheduleCommandInvalid>;

// profile schedule_fire
export type ScheduleFireTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "ID_RANGE_NOT_OPEN";
export type ScheduleFireDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_READ_ONLY" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SCHEDULE_NOT_REGISTERED"
  | "SCHEDULE_TARGET_NOT_REGISTERED" | "QUEUE_NOT_SERVED_FOR_TASK_MODE" | "RETENTION_CLASS_NOT_REGISTERED"
  | "VALUE_OVER_REGISTERED_LIMIT" | "VALUE_CODEC_REFUSED" | "CLIENT_CLOCK_SKEW_TOO_LARGE";
export type ScheduleFireInvalid =
  | "NAME_INVALID" | "TEXT_SIZE_OUT_OF_RANGE" | "TIME_ZONE_MISSING" | "TIME_BEFORE_MINIMUM"
  | "TIME_NOT_WHOLE_MICROSECONDS" | "NOT_A_FIRE_TIME_OF_PATTERN" | "TEXT_NOT_UTF8" | "INPUT_REFUSED" | "INPUT_NOT_JSON"
  | "VALUE_TOO_LARGE" | "TEXT_HAS_NUL" | "DUE_TIME_OVER_MAXIMUM" | "OPTION_KEY_UNKNOWN";
export type ScheduleFireFaults =
  | TransientError<ScheduleFireTransient> | DeployError<ScheduleFireDeploy> | InvalidCall<ScheduleFireInvalid>;

// profile schedule_read
export type ScheduleReadTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN";
export type ScheduleReadDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SCHEDULE_NOT_REGISTERED"
  | "SCHEDULE_TARGET_NOT_REGISTERED";
export type ScheduleReadInvalid = "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL";
export type ScheduleReadFaults =
  | TransientError<ScheduleReadTransient> | DeployError<ScheduleReadDeploy> | InvalidCall<ScheduleReadInvalid>;

// profile schedule_fires
export type ScheduleFiresTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN";
export type ScheduleFiresDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "SCHEDULE_NOT_REGISTERED"
  | "SCHEDULE_TARGET_NOT_REGISTERED";
export type ScheduleFiresInvalid =
  | "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "COUNT_OUT_OF_RANGE" | "CURSOR_OF_ANOTHER_LIST"
  | "TEXT_FORM_MALFORMED" | "TEXT_FROM_NEWER_FORMAT" | "TIME_ZONE_MISSING" | "TIME_BEFORE_MINIMUM"
  | "TIME_NOT_WHOLE_MICROSECONDS" | "DUE_TIME_OVER_MAXIMUM" | "OPTION_KEY_UNKNOWN";
export type ScheduleFiresFaults =
  | TransientError<ScheduleFiresTransient> | DeployError<ScheduleFiresDeploy> | InvalidCall<ScheduleFiresInvalid>;

// profile queue_read
export type QueueReadTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN";
export type QueueReadDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "QUEUE_NOT_REGISTERED";
export type QueueReadInvalid = "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL";
export type QueueReadFaults =
  | TransientError<QueueReadTransient> | DeployError<QueueReadDeploy> | InvalidCall<QueueReadInvalid>;

// profile queue_command
export type QueueCommandTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED";
export type QueueCommandDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_READ_ONLY" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "QUEUE_NOT_REGISTERED"
  | "CLIENT_CLOCK_SKEW_TOO_LARGE";
export type QueueCommandInvalid =
  | "NAME_INVALID" | "TEXT_SIZE_OUT_OF_RANGE" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN";
export type QueueCommandFaults =
  | TransientError<QueueCommandTransient> | DeployError<QueueCommandDeploy> | InvalidCall<QueueCommandInvalid>;

// profile limit_read
export type LimitReadTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN";
export type LimitReadDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "RUN_LIMIT_NOT_REGISTERED";
export type LimitReadInvalid = "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL";
export type LimitReadFaults =
  | TransientError<LimitReadTransient> | DeployError<LimitReadDeploy> | InvalidCall<LimitReadInvalid>;

// profile limit_list
export type LimitListTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN";
export type LimitListDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "RUN_LIMIT_NOT_REGISTERED";
export type LimitListInvalid =
  | "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "COUNT_OUT_OF_RANGE" | "CURSOR_OF_ANOTHER_LIST"
  | "TEXT_FORM_MALFORMED" | "TEXT_FROM_NEWER_FORMAT" | "RUN_LIMIT_HAS_NO_KEY_FIELD"
  | "RUN_LIMIT_NOT_KEYED_BY_CREATING_RUN" | "TEXT_SIZE_OUT_OF_RANGE" | "INPUT_REFUSED" | "OPTION_KEY_UNKNOWN";
export type LimitListFaults =
  | TransientError<LimitListTransient> | DeployError<LimitListDeploy> | InvalidCall<LimitListInvalid>;

// profile limit_command
export type LimitCommandTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED";
export type LimitCommandDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_READ_ONLY" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "RUN_LIMIT_NOT_REGISTERED"
  | "CLIENT_CLOCK_SKEW_TOO_LARGE";
export type LimitCommandInvalid =
  | "NAME_INVALID" | "COUNT_OUT_OF_RANGE" | "TEXT_SIZE_OUT_OF_RANGE" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL"
  | "OPTION_KEY_UNKNOWN";
export type LimitCommandFaults =
  | TransientError<LimitCommandTransient> | DeployError<LimitCommandDeploy> | InvalidCall<LimitCommandInvalid>;

// profile feed_register
export type FeedRegisterTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED";
export type FeedRegisterDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_READ_ONLY" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING";
export type FeedRegisterInvalid =
  | "NAME_INVALID" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM" | "DURATION_NOT_WHOLE_MICROSECONDS"
  | "FEED_START_POSITION_OUT_OF_RANGE" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN";
export type FeedRegisterFaults =
  | TransientError<FeedRegisterTransient> | DeployError<FeedRegisterDeploy> | InvalidCall<FeedRegisterInvalid>;

// profile feed_unregister
export type FeedUnregisterTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED";
export type FeedUnregisterDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_READ_ONLY" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING";
export type FeedUnregisterInvalid = "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL";
export type FeedUnregisterFaults =
  | TransientError<FeedUnregisterTransient> | DeployError<FeedUnregisterDeploy> | InvalidCall<FeedUnregisterInvalid>;

// profile feed_read
export type FeedReadTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED";
export type FeedReadDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_READ_ONLY" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING";
export type FeedReadInvalid =
  | "NAME_INVALID" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM" | "DURATION_NOT_WHOLE_MICROSECONDS"
  | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN";
export type FeedReadFaults =
  | TransientError<FeedReadTransient> | DeployError<FeedReadDeploy> | InvalidCall<FeedReadInvalid>;

// profile ops_read
export type OpsReadTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN";
export type OpsReadDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING";
export type OpsReadFaults = TransientError<OpsReadTransient> | DeployError<OpsReadDeploy>;

// profile ops_registered_workflow
export type OpsRegisteredWorkflowTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN";
export type OpsRegisteredWorkflowDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "NAME_NEVER_REGISTERED"
  | "WORKFLOW_VERSION_NOT_REGISTERED";
export type OpsRegisteredWorkflowInvalid =
  | "NAME_INVALID" | "COUNT_OUT_OF_RANGE" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN";
export type OpsRegisteredWorkflowFaults =
  | TransientError<OpsRegisteredWorkflowTransient> | DeployError<OpsRegisteredWorkflowDeploy>
  | InvalidCall<OpsRegisteredWorkflowInvalid>;

// profile ops_drain
export type OpsDrainTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED";
export type OpsDrainDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_READ_ONLY" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "CLIENT_CLOCK_SKEW_TOO_LARGE";
export type OpsDrainInvalid = "TEXT_SIZE_OUT_OF_RANGE" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN";
export type OpsDrainFaults =
  | TransientError<OpsDrainTransient> | DeployError<OpsDrainDeploy> | InvalidCall<OpsDrainInvalid>;

// profile outbox_install
export type OutboxInstallTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "APP_DATABASE_UNREACHABLE";
export type OutboxInstallDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_READ_ONLY" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING" | "APP_DATABASE_READ_REFUSED"
  | "APP_DATABASE_IS_HORSIES_DATABASE" | "APP_DATABASE_OUTBOX_SCHEMA_OLD"
  | "APP_DATABASE_OUTBOX_OF_ANOTHER_INSTALLATION";
export type OutboxInstallInvalid =
  | "TEXT_SIZE_OUT_OF_RANGE" | "APP_DATABASE_NOT_IN_CONFIG" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL";
export type OutboxInstallFaults =
  | TransientError<OutboxInstallTransient> | DeployError<OutboxInstallDeploy> | InvalidCall<OutboxInstallInvalid>;

// profile replay_test
export type ReplayTestTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN";
export type ReplayTestDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING";
export type ReplayTestInvalid = "COUNT_OUT_OF_RANGE" | "OPTION_KEY_UNKNOWN";
export type ReplayTestFaults =
  | TransientError<ReplayTestTransient> | DeployError<ReplayTestDeploy> | InvalidCall<ReplayTestInvalid>;

// profile serve
export type ServeTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "APP_DATABASE_UNREACHABLE";
export type ServeDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_READ_ONLY" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING"
  | "SCHEMA_MIGRATION_BLOCKED_BY_OLDER_WORKERS" | "DATABASE_SERVER_VERSION_UNSUPPORTED"
  | "RUN_LIMIT_DEFINITION_CONFLICT" | "TASK_RUN_LIMIT_CONFLICT" | "RUN_LIMIT_WAIT_CYCLE_WITH_ANOTHER_BUILD"
  | "WORKFLOW_FORM_CONFLICT" | "VERSION_DEFINITION_CONFLICT" | "SCHEDULE_NAME_OWNED_BY_DATA"
  | "SCHEDULE_NAME_OWNED_BY_OTHER_SET" | "REGISTRY_ID_RANGE_EXHAUSTED" | "END_HOOK_TARGET_MAXIMUM_REACHED"
  | "APP_DATABASE_IS_HORSIES_DATABASE" | "APP_DATABASE_OUTBOX_SCHEMA_OLD"
  | "APP_DATABASE_OUTBOX_OF_ANOTHER_INSTALLATION" | "WORKER_HOST_NAME_INVALID" | "WORKER_PLACEMENT_NOT_ON_LINUX"
  | "WORKER_ALLOWED_CPUS_UNREADABLE" | "WORKER_TOO_FEW_CORES_FOR_OWN_CORE" | "WORKER_CPU_TOPOLOGY_UNREADABLE"
  | "WORKER_THREADS_UNLISTED" | "WORKER_THREADS_ABOVE_MAXIMUM" | "WORKER_THREAD_CPUS_REFUSED"
  | "CHILD_START_HOOK_FAILED" | "CHILD_BOOT_ATTEMPTS_EXHAUSTED" | "CHILD_SLOT_DEFECTS_REPEATED"
  | "CHILD_BASELINE_OVER_LIMIT" | "APP_PRELOAD_REFUSED" | "SESSION_URL_KEEPS_NO_SESSION_STATE"
  | "APP_DATABASE_RELAY_LISTEN_NOT_DELIVERED" | "LISTENER_SUBSCRIPTION_LIMIT_REACHED" | "WORKER_STOPPED_DURING_CHECK"
  | "QUEUE_NOT_REGISTERED";
export type ServeInvalid = "WORKER_CONFIG_MISSING" | "WORKER_ENTRY_NOT_RERUNNABLE";
export type ServeFaults = TransientError<ServeTransient> | DeployError<ServeDeploy> | InvalidCall<ServeInvalid>;

// profile test_create
export type TestCreateTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED";
export type TestCreateDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_READ_ONLY" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING"
  | "SCHEMA_MIGRATION_BLOCKED_BY_OLDER_WORKERS" | "DATABASE_SERVER_VERSION_UNSUPPORTED"
  | "RUN_LIMIT_DEFINITION_CONFLICT" | "TASK_RUN_LIMIT_CONFLICT" | "RUN_LIMIT_WAIT_CYCLE_WITH_ANOTHER_BUILD"
  | "WORKFLOW_FORM_CONFLICT" | "VERSION_DEFINITION_CONFLICT" | "SCHEDULE_NAME_OWNED_BY_DATA"
  | "SCHEDULE_NAME_OWNED_BY_OTHER_SET" | "REGISTRY_ID_RANGE_EXHAUSTED" | "END_HOOK_TARGET_MAXIMUM_REACHED";
export type TestCreateInvalid = "TEST_DATABASE_IS_PRODUCTION" | "TEST_DATABASE_IN_USE" | "COUNT_OUT_OF_RANGE";
export type TestCreateFaults =
  | TransientError<TestCreateTransient> | DeployError<TestCreateDeploy> | InvalidCall<TestCreateInvalid>;

// profile test_clock_advance
export type TestClockAdvanceTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED";
export type TestClockAdvanceDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_READ_ONLY" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING";
export type TestClockAdvanceInvalid =
  | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM" | "DURATION_NOT_WHOLE_MICROSECONDS";
export type TestClockAdvanceFaults =
  | TransientError<TestClockAdvanceTransient> | DeployError<TestClockAdvanceDeploy>
  | InvalidCall<TestClockAdvanceInvalid>;

// profile test_clock_now
export type TestClockNowTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED"
  | "DATABASE_STATEMENT_COMPLETION_UNKNOWN";
export type TestClockNowDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING";
export type TestClockNowFaults = TransientError<TestClockNowTransient> | DeployError<TestClockNowDeploy>;

// profile test_run
export type TestRunTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED";
export type TestRunDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_READ_ONLY" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING";
export type TestRunFaults = TransientError<TestRunTransient> | DeployError<TestRunDeploy>;

// profile test_run_until_idle
export type TestRunUntilIdleTransient =
  | "DATABASE_UNREACHABLE" | "DATABASE_CONNECTION_LOST" | "DATABASE_POOL_WAIT_TIMED_OUT"
  | "DATABASE_CONNECTION_LIMIT_REACHED" | "DATABASE_SERVER_RESOURCES_EXHAUSTED" | "DATABASE_SERVER_OUT_OF_MEMORY"
  | "DATABASE_TRANSACTION_CONFLICT" | "DATABASE_TRANSACTION_ROLLED_BACK" | "DATABASE_LOCK_WAIT_TIMED_OUT"
  | "DATABASE_STATEMENT_TIMED_OUT" | "DATABASE_SERVER_UNAVAILABLE" | "DATABASE_SERVER_INTERNAL_ERROR"
  | "DATABASE_CONNECTION_EXCEPTION" | "DATABASE_CONNECTION_REJECTED" | "DATABASE_CONNECTION_CLOSED"
  | "DATABASE_CONNECTION_DISCARDED" | "DATABASE_PROTOCOL_VIOLATION" | "DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT"
  | "DATABASE_TRANSACTION_RESOLUTION_UNKNOWN" | "DATABASE_DEADLOCK_DETECTED"
  | "DATABASE_TRANSACTION_INTEGRITY_VIOLATION" | "DATABASE_SERVER_ADMIN_SHUTDOWN" | "DATABASE_SERVER_CRASH_SHUTDOWN"
  | "DATABASE_OBJECT_NOT_IN_PREREQUISITE_STATE" | "DATABASE_OBJECT_IN_USE" | "DATABASE_STORAGE_FAILED";
export type TestRunUntilIdleDeploy =
  | "DATABASE_SERVER_DISK_FULL" | "DATABASE_PERMISSION_DENIED" | "DATABASE_SCHEMA_OBJECT_MISSING"
  | "DATABASE_CONFIGURATION_LIMIT_REACHED" | "DATABASE_DROPPED" | "DATABASE_DATA_CORRUPTED"
  | "DATABASE_AUTHORIZATION_SPECIFICATION_INVALID" | "DATABASE_TABLE_MISSING" | "DATABASE_COLUMN_MISSING"
  | "DATABASE_FUNCTION_MISSING" | "DATABASE_SCHEMA_MISSING" | "DATABASE_READ_ONLY" | "DATABASE_AUTHENTICATION_REFUSED"
  | "DATABASE_CONNECTION_SETTINGS_UNREADABLE" | "DATABASE_CONNECTION_VARIABLE_REFUSED" | "DATABASE_PASSWORD_MISSING"
  | "DATABASE_AUTHENTICATION_FAILED_IN_CLIENT" | "DATABASE_SCHEMA_NEWER_THAN_CLIENT"
  | "DATABASE_SCHEMA_OLDER_THAN_CLIENT" | "DATABASE_SCHEMA_NOT_OWN_CHAIN"
  | "DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT" | "DATABASE_OF_OTHER_CLIENT_FAMILY"
  | "DATABASE_INSTALLATION_NOT_RECORDED" | "DATABASE_INSTALLATION_TABLE_MISSING";
export type TestRunUntilIdleInvalid = "COUNT_OUT_OF_RANGE";
export type TestRunUntilIdleFaults =
  | TransientError<TestRunUntilIdleTransient> | DeployError<TestRunUntilIdleDeploy>
  | InvalidCall<TestRunUntilIdleInvalid>;

// profile parse
export type ParseInvalid = "TEXT_FORM_MALFORMED" | "TEXT_OF_ANOTHER_KIND" | "TEXT_FROM_NEWER_FORMAT";
export type ParseFaults = InvalidCall<ParseInvalid>;

// profile parse_lost
export type ParseLostInvalid =
  | "TEXT_FORM_MALFORMED" | "TEXT_OF_ANOTHER_KIND" | "TEXT_FROM_NEWER_FORMAT" | "TEXT_OF_ANOTHER_DEFINITION";
export type ParseLostFaults = InvalidCall<ParseLostInvalid>;

// profile parse_deferred
export type ParseDeferredInvalid =
  | "TEXT_FORM_MALFORMED" | "TEXT_OF_ANOTHER_KIND" | "TEXT_FROM_NEWER_FORMAT" | "CALL_OF_ANOTHER_DATABASE"
  | "CALL_STORAGE_MISMATCH";
export type ParseDeferredFaults = InvalidCall<ParseDeferredInvalid>;

// profile fire_times
export type FireTimesInvalid =
  | "TIME_ZONE_MISSING" | "TIME_BEFORE_MINIMUM" | "TIME_NOT_WHOLE_MICROSECONDS" | "COUNT_OUT_OF_RANGE"
  | "TEXT_FORM_MALFORMED" | "TEXT_OF_ANOTHER_KIND" | "TEXT_FROM_NEWER_FORMAT" | "WINDOW_ENDS_BEFORE_START"
  | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM" | "DURATION_NOT_WHOLE_MICROSECONDS" | "OPTION_KEY_UNKNOWN";
export type FireTimesFaults = InvalidCall<FireTimesInvalid>;

// profile recorded_send
export type RecordedSendInvalid =
  | "INPUT_REFUSED" | "INPUT_NOT_JSON" | "VALUE_TOO_LARGE" | "TIME_ZONE_MISSING" | "TIME_BEFORE_MINIMUM"
  | "TIME_NOT_WHOLE_MICROSECONDS" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM"
  | "DURATION_NOT_WHOLE_MICROSECONDS" | "COUNT_OUT_OF_RANGE" | "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM"
  | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN";
export type RecordedSendFaults = InvalidCall<RecordedSendInvalid>;

// profile recorded_send_keyed
export type RecordedSendKeyedInvalid =
  | "INPUT_REFUSED" | "INPUT_NOT_JSON" | "VALUE_TOO_LARGE" | "TIME_ZONE_MISSING" | "TIME_BEFORE_MINIMUM"
  | "TIME_NOT_WHOLE_MICROSECONDS" | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM"
  | "DURATION_NOT_WHOLE_MICROSECONDS" | "COUNT_OUT_OF_RANGE" | "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM"
  | "TEXT_SIZE_OUT_OF_RANGE" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN";
export type RecordedSendKeyedFaults = InvalidCall<RecordedSendKeyedInvalid>;

// profile recorded_signal
export type RecordedSignalInvalid =
  | "PAYLOAD_REFUSED" | "VALUE_TOO_LARGE" | "SIGNAL_NOT_DECLARED" | "SIGNAL_NAME_RESERVED" | "SIGNAL_MATCH_KEY_MISSING"
  | "SIGNAL_MATCH_KEY_NOT_TAKEN" | "TEXT_SIZE_OUT_OF_RANGE" | "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL"
  | "OPTION_KEY_UNKNOWN";
export type RecordedSignalFaults = InvalidCall<RecordedSignalInvalid>;

// profile recorded_signal_or_start
export type RecordedSignalOrStartInvalid =
  | "INPUT_REFUSED" | "INPUT_NOT_JSON" | "VALUE_TOO_LARGE" | "PAYLOAD_REFUSED" | "SIGNAL_NOT_DECLARED"
  | "SIGNAL_NAME_RESERVED" | "SIGNAL_MATCH_KEY_MISSING" | "SIGNAL_MATCH_KEY_NOT_TAKEN" | "TEXT_SIZE_OUT_OF_RANGE"
  | "DURATION_OUT_OF_RANGE" | "DURATION_OVER_MAXIMUM" | "DURATION_NOT_WHOLE_MICROSECONDS" | "COUNT_OUT_OF_RANGE"
  | "DEADLINE_NOT_AFTER_DUE_TIME" | "DUE_TIME_OVER_MAXIMUM" | "TEXT_NOT_UTF8" | "TIME_ZONE_MISSING"
  | "TIME_BEFORE_MINIMUM" | "TIME_NOT_WHOLE_MICROSECONDS" | "TEXT_HAS_NUL" | "OPTION_KEY_UNKNOWN";
export type RecordedSignalOrStartFaults = InvalidCall<RecordedSignalOrStartInvalid>;

// profile recorded_read
export type RecordedReadInvalid = "NAME_INVALID" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL";
export type RecordedReadFaults = InvalidCall<RecordedReadInvalid>;

// profile recorded_published
export type RecordedPublishedInvalid =
  | "NAME_INVALID" | "PUBLISHED_VALUE_NOT_DECLARED" | "TEXT_NOT_UTF8" | "TEXT_HAS_NUL";
export type RecordedPublishedFaults = InvalidCall<RecordedPublishedInvalid>;

// profile recorded_value
export type RecordedValueInvalid = "VALUE_TOO_LARGE";
export type RecordedValueFaults = InvalidCall<RecordedValueInvalid>;

// profile task_run_end
export type TaskRunEndFailure =
  | "UNHANDLED_EXCEPTION" | "UNHANDLED_FAILED_OUTCOME" | "UNHANDLED_MAYBE_OUTCOME" | "RETURN_TYPE_MISMATCH"
  | "RETURN_NOT_A_TASK_RESULT" | "STORED_INPUT_UNREADABLE" | "TASK_RUN_RECORD_UNREADABLE" | "RESULT_TOO_LARGE"
  | "TASK_TIMEOUT" | "TASK_STUCK" | "INLINE_STEP_STOPPED_BY_WAKE_UP_TIME_LIMIT"
  | "INLINE_STEP_STOPPED_BY_DATABASE_FAILURE" | "STEP_TRANSACTION_ABORTED" | "ATTEMPT_CRASHED_ITS_CHILD_PROCESS"
  | "ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS" | "ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED"
  | "ATTEMPT_LOST_WITH_WORKER" | "ATTEMPT_LOST_AT_WORKER_SHUTDOWN" | "ATTEMPT_LOST_SEAT_LEASE_EXPIRED"
  | "ATTEMPT_LOST_SEAT_DEFECT" | "NEIGHBOUR_BLOCKED_LOOP" | "NEIGHBOUR_STUCK" | "TASK_BLOCKED_EVENT_LOOP"
  | "WORKER_RESOLUTION_ERROR" | "WORKER_SERIALIZATION_ERROR" | "TASK_CANCELLED" | "VALUE_TOO_LARGE_TO_RECORD"
  | "VALUE_TOO_LARGE_TO_PUBLISH";
export type TaskRunEndCancel =
  | "TASK_RUN_CANCELLED_BY_OPERATOR" | "CANCELLED_BY_WORKFLOW_ENDING" | "STOPPED_BY_WORKFLOW_CODE" | "CANCELLED_BY_RUN"
  | "REFUSED_BY_RUN_LIMIT";
export type TaskRunEndDeadline =
  | "DEADLINE_PASSED_BEFORE_ATTEMPT" | "DEADLINE_PASSED_WAITING_FOR_LIMIT_PLACE" | "DEADLINE_PASSED_WHILE_QUEUE_PAUSED";
export type TaskRunEndReason =
  | BuiltInFailure<TaskRunEndFailure> | FailedOutcomeReturned | Cancelled<TaskRunEndCancel>
  | DeadlinePassed<TaskRunEndDeadline>;

// profile step_end
export type StepEndFailure =
  | "UNHANDLED_EXCEPTION" | "UNHANDLED_FAILED_OUTCOME" | "UNHANDLED_MAYBE_OUTCOME" | "RETURN_TYPE_MISMATCH"
  | "RETURN_NOT_A_TASK_RESULT" | "STORED_INPUT_UNREADABLE" | "TASK_RUN_RECORD_UNREADABLE" | "RESULT_TOO_LARGE"
  | "TASK_TIMEOUT" | "TASK_STUCK" | "INLINE_STEP_STOPPED_BY_WAKE_UP_TIME_LIMIT"
  | "INLINE_STEP_STOPPED_BY_DATABASE_FAILURE" | "STEP_TRANSACTION_ABORTED" | "ATTEMPT_CRASHED_ITS_CHILD_PROCESS"
  | "ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS" | "ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED"
  | "ATTEMPT_LOST_WITH_WORKER" | "ATTEMPT_LOST_AT_WORKER_SHUTDOWN" | "ATTEMPT_LOST_SEAT_LEASE_EXPIRED"
  | "ATTEMPT_LOST_SEAT_DEFECT" | "NEIGHBOUR_BLOCKED_LOOP" | "NEIGHBOUR_STUCK" | "TASK_BLOCKED_EVENT_LOOP"
  | "WORKER_RESOLUTION_ERROR" | "WORKER_SERIALIZATION_ERROR" | "TASK_CANCELLED" | "VALUE_TOO_LARGE_TO_RECORD"
  | "VALUE_TOO_LARGE_TO_PUBLISH" | "STEP_INPUT_REFUSED" | "RUN_LIMIT_FULL";
export type StepEndCancel =
  | "TASK_RUN_CANCELLED_BY_OPERATOR" | "CANCELLED_BY_WORKFLOW_ENDING" | "STOPPED_BY_WORKFLOW_CODE" | "CANCELLED_BY_RUN"
  | "REFUSED_BY_RUN_LIMIT";
export type StepEndDeadline =
  | "DEADLINE_PASSED_BEFORE_ATTEMPT" | "DEADLINE_PASSED_WAITING_FOR_LIMIT_PLACE" | "DEADLINE_PASSED_WHILE_QUEUE_PAUSED";
export type StepEndReason =
  | BuiltInFailure<StepEndFailure> | FailedOutcomeReturned | Cancelled<StepEndCancel> | DeadlinePassed<StepEndDeadline>;

// profile workflow_run_end
export type WorkflowRunEndFailure =
  | "RESULT_TOO_LARGE" | "UNHANDLED_FAILED_OUTCOME" | "UNHANDLED_MAYBE_OUTCOME" | "FAILED_BY_OPERATOR" | "FAILED_BY_RUN";
export type WorkflowRunEndCancel =
  | "CANCELLED_BY_OPERATOR" | "CANCELLED_BY_RUN" | "CANCELLED_BY_PARENT" | "END_REQUEST_ACCEPTED_BY_CODE"
  | "END_WINDOW_PASSED" | "END_WINDOW_PASSED_WAITING_FOR_LIMIT_PLACE" | "END_WINDOW_PASSED_WHILE_QUEUE_PAUSED"
  | "REFUSED_BY_RUN_LIMIT";
export type WorkflowRunEndDeadline =
  | "WORKFLOW_RUN_DEADLINE_PASSED" | "WORKFLOW_RUN_DEADLINE_PASSED_WAITING_FOR_LIMIT_PLACE"
  | "WORKFLOW_RUN_DEADLINE_PASSED_WHILE_QUEUE_PAUSED";
export type WorkflowRunEndReason =
  | BuiltInFailure<WorkflowRunEndFailure> | FailedOutcomeReturned | Cancelled<WorkflowRunEndCancel>
  | DeadlinePassed<WorkflowRunEndDeadline>;

// profile child_end
export type ChildEndFailure =
  | "RESULT_TOO_LARGE" | "UNHANDLED_FAILED_OUTCOME" | "UNHANDLED_MAYBE_OUTCOME" | "FAILED_BY_OPERATOR" | "FAILED_BY_RUN"
  | "STEP_INPUT_REFUSED" | "RUN_LIMIT_FULL" | "CHILD_DEPTH_LIMIT_REACHED";
export type ChildEndCancel =
  | "CANCELLED_BY_OPERATOR" | "CANCELLED_BY_RUN" | "CANCELLED_BY_PARENT" | "END_REQUEST_ACCEPTED_BY_CODE"
  | "END_WINDOW_PASSED" | "END_WINDOW_PASSED_WAITING_FOR_LIMIT_PLACE" | "END_WINDOW_PASSED_WHILE_QUEUE_PAUSED"
  | "REFUSED_BY_RUN_LIMIT";
export type ChildEndDeadline =
  | "WORKFLOW_RUN_DEADLINE_PASSED" | "WORKFLOW_RUN_DEADLINE_PASSED_WAITING_FOR_LIMIT_PLACE"
  | "WORKFLOW_RUN_DEADLINE_PASSED_WHILE_QUEUE_PAUSED";
export type ChildEndReason =
  | BuiltInFailure<ChildEndFailure> | FailedOutcomeReturned | Cancelled<ChildEndCancel>
  | DeadlinePassed<ChildEndDeadline>;

// profile node_end
export type NodeEndFailure =
  | "UNHANDLED_EXCEPTION" | "UNHANDLED_FAILED_OUTCOME" | "UNHANDLED_MAYBE_OUTCOME" | "RETURN_TYPE_MISMATCH"
  | "RETURN_NOT_A_TASK_RESULT" | "STORED_INPUT_UNREADABLE" | "TASK_RUN_RECORD_UNREADABLE" | "RESULT_TOO_LARGE"
  | "TASK_TIMEOUT" | "TASK_STUCK" | "INLINE_STEP_STOPPED_BY_WAKE_UP_TIME_LIMIT"
  | "INLINE_STEP_STOPPED_BY_DATABASE_FAILURE" | "STEP_TRANSACTION_ABORTED" | "ATTEMPT_CRASHED_ITS_CHILD_PROCESS"
  | "ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS" | "ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED"
  | "ATTEMPT_LOST_WITH_WORKER" | "ATTEMPT_LOST_AT_WORKER_SHUTDOWN" | "ATTEMPT_LOST_SEAT_LEASE_EXPIRED"
  | "ATTEMPT_LOST_SEAT_DEFECT" | "NEIGHBOUR_BLOCKED_LOOP" | "NEIGHBOUR_STUCK" | "TASK_BLOCKED_EVENT_LOOP"
  | "WORKER_RESOLUTION_ERROR" | "WORKER_SERIALIZATION_ERROR" | "TASK_CANCELLED" | "VALUE_TOO_LARGE_TO_RECORD"
  | "VALUE_TOO_LARGE_TO_PUBLISH" | "FAILED_BY_OPERATOR" | "FAILED_BY_RUN" | "STEP_INPUT_REFUSED" | "RUN_LIMIT_FULL"
  | "CHILD_DEPTH_LIMIT_REACHED" | "SIGNAL_WAIT_TIMED_OUT";
export type NodeEndCancel =
  | "TASK_RUN_CANCELLED_BY_OPERATOR" | "CANCELLED_BY_WORKFLOW_ENDING" | "STOPPED_BY_WORKFLOW_CODE" | "CANCELLED_BY_RUN"
  | "REFUSED_BY_RUN_LIMIT" | "CANCELLED_BY_OPERATOR" | "CANCELLED_BY_PARENT" | "END_REQUEST_ACCEPTED_BY_CODE"
  | "END_WINDOW_PASSED" | "END_WINDOW_PASSED_WAITING_FOR_LIMIT_PLACE" | "END_WINDOW_PASSED_WHILE_QUEUE_PAUSED";
export type NodeEndDeadline =
  | "DEADLINE_PASSED_BEFORE_ATTEMPT" | "DEADLINE_PASSED_WAITING_FOR_LIMIT_PLACE" | "DEADLINE_PASSED_WHILE_QUEUE_PAUSED"
  | "WORKFLOW_RUN_DEADLINE_PASSED" | "WORKFLOW_RUN_DEADLINE_PASSED_WAITING_FOR_LIMIT_PLACE"
  | "WORKFLOW_RUN_DEADLINE_PASSED_WHILE_QUEUE_PAUSED";
export type NodeEndReason =
  | BuiltInFailure<NodeEndFailure> | FailedOutcomeReturned | Cancelled<NodeEndCancel> | DeadlinePassed<NodeEndDeadline>;

// profile signal_wait_end
export type SignalWaitEndFailure = "SIGNAL_WAIT_TIMED_OUT";
export type SignalWaitEndCancel = "CANCELLED_BY_WORKFLOW_ENDING";
export type SignalWaitEndReason = BuiltInFailure<SignalWaitEndFailure> | Cancelled<SignalWaitEndCancel>;

export {};
