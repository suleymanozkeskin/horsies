//! The closed list of check problem codes: the static checks of a
//! definition and a configuration, and the live checks against a database.
//! The list is equal to the v9 `CheckProblemCode` of the three clients,
//! member by member and in the same order.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

/// A problem or a finding that `check`, `create` or `ops.check_live` reports.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, horsies_core_derive::CodeCatalog)]
#[code_catalog(module = "check", values = "equal_text")]
pub enum CheckProblemCode {
    /// The check problem `NODE_ID_REPEATED`.
    NodeIdRepeated,
    /// The check problem `NODE_ID_INVALID`.
    NodeIdInvalid,
    /// A static node input of a graph builder does not decode as the input type of its task or workflow.
    NodeInputTypeMismatch,
    /// The check problem `NODE_VALUE_USED_OUTSIDE_INPUT`.
    NodeValueUsedOutsideInput,
    /// The check problem `NODE_INPUT_NOT_A_DEPENDENCY`.
    NodeInputNotADependency,
    /// A graph node reads the value of a node that its `waits_for` does not require to succeed.
    NodeValueNotRequiredByWaitsFor,
    /// The check problem `NODE_OF_ANOTHER_BUILDER`.
    NodeOfAnotherBuilder,
    /// The check problem `QUORUM_ABOVE_DEPENDENCY_COUNT`.
    QuorumAboveDependencyCount,
    /// A quorum of 0: a quorum must be at least 1.
    QuorumNotAboveZero,
    /// The check problem `GRAPH_TOO_MANY_NODES`.
    GraphTooManyNodes,
    /// The graph blueprint text of a graph is over the bound of the stored blueprint text.
    GraphTooLarge,
    /// A join tree of a graph is nested deeper than the bound of a join tree.
    GraphJoinTreeTooDeep,
    /// A join tree of a graph holds more items than the bound of a join tree.
    GraphJoinTreeTooLarge,
    /// The check problem `GRAPH_BUILDER_READS_CLOCK`.
    GraphBuilderReadsClock,
    /// The check problem `GRAPH_BUILDER_RAISED_ON_CHECK_INPUT`.
    GraphBuilderRaisedOnCheckInput,
    /// A check input of a graph builder does not encode, so the builder cannot run on it.
    GraphCheckInputDoesNotEncode,
    /// The check problem `SINK_NODE_NOT_IN_END_JOIN`.
    SinkNodeNotInEndJoin,
    /// The check problem `OUTPUT_NODE_NOT_REQUIRED_BY_END_JOIN`.
    OutputNodeNotRequiredByEndJoin,
    /// The check problem `RUN_LIMIT_KEY_OF_ANOTHER_INPUT`.
    RunLimitKeyOfAnotherInput,
    /// The check problem `RUN_LIMIT_WAIT_CYCLE`.
    RunLimitWaitCycle,
    /// The check problem `LIMITED_WORKFLOW_WITHOUT_DEADLINE`.
    LimitedWorkflowWithoutDeadline,
    /// The check problem `SIGNAL_NAME_RESERVED`.
    SignalNameReserved,
    /// The check problem `GRAPH_SIGNAL_WAIT_OF_END_REQUEST`.
    GraphSignalWaitOfEndRequest,
    /// The check problem `ERROR_CODE_TEXT_INVALID`.
    ErrorCodeTextInvalid,
    /// The check problem `ERROR_CODE_REPEATED`.
    ErrorCodeRepeated,
    /// The check problem `ERROR_CODE_RESERVED`.
    ErrorCodeReserved,
    /// The check problem `TYPE_CANNOT_CROSS_WIRE`.
    TypeCannotCrossWire,
    /// The check problem `RETRY_CODE_NOT_DECLARED_BY_TASK`.
    RetryCodeNotDeclaredByTask,
    /// The check problem `RETRY_CODE_NAMED_TWICE`.
    RetryCodeNamedTwice,
    /// The check problem `RETRY_ON_UNHANDLED_MAYBE_OUTCOME`: a retry policy
    /// names `UNHANDLED_MAYBE_OUTCOME`.
    RetryOnUnhandledMaybeOutcome,
    /// The check problem `VALUE_OUT_OF_BOUND`.
    ValueOutOfBound,
    /// A duration is not a whole number of microseconds.
    DurationNotWholeMicroseconds,
    /// The check problem `NAME_INVALID`.
    NameInvalid,
    /// The check problem `DEFINITION_REFERENCED_NOT_LISTED`.
    DefinitionReferencedNotListed,
    /// An end hook targets a task that is not a queued task (a database step task).
    EndHookTargetNotQueuedTask,
    /// A schedule targets a task that is not a queued task (a database step task).
    ScheduleTargetNotQueuedTask,
    /// The check problem `DEFINITION_LIST_ABOVE_MAXIMUM`.
    DefinitionListAboveMaximum,
    /// The check problem `DATABASE_URL_MALFORMED`.
    DatabaseUrlMalformed,
    /// The pooler session URL is the same URL as the database URL.
    PoolerSessionUrlEqualsDatabaseUrl,
    /// The check problem `WORKFLOW_POLICY_MISSING`.
    WorkflowPolicyMissing,
    /// The check problem `WORKER_HAS_NO_CHILD_PROCESSES`.
    WorkerHasNoChildProcesses,
    /// The worker of the config serves no queue.
    WorkerServesNoQueue,
    /// The check problem `WAKE_UP_SLICE_AND_LINGER_NOT_BELOW_TIME_LIMIT`.
    WakeUpSliceAndLingerNotBelowTimeLimit,
    /// The check problem `SELF_STOP_NOT_ABOVE_BEAT_INTERVAL`.
    SelfStopNotAboveBeatInterval,
    /// The check problem `CLUSTER_CAP_WITH_PREFETCH`.
    ClusterCapWithPrefetch,
    /// The check problem `TASK_NAME_REPEATED`.
    TaskNameRepeated,
    /// The check problem `WORKFLOW_VERSION_LISTED_TWICE`.
    WorkflowVersionListedTwice,
    /// The check problem `QUEUE_NAME_REPEATED`.
    QueueNameRepeated,
    /// The check problem `SIGNAL_NAME_REPEATED`.
    SignalNameRepeated,
    /// The check problem `SIGNAL_BUFFER_LIMIT_CONFLICT`.
    SignalBufferLimitConflict,
    /// The check problem `PUBLISHED_VALUE_NAME_REPEATED`.
    PublishedValueNameRepeated,
    /// The check problem `RUN_LIMIT_NAME_REPEATED`.
    RunLimitNameRepeated,
    /// The check problem `SCHEDULE_NAME_REPEATED`.
    ScheduleNameRepeated,
    /// Two workflow definitions carry one workflow name.
    WorkflowNameRepeated,
    /// A graph and a durable function carry one workflow name.
    WorkflowFormMismatch,
    /// The check problem `SCHEDULE_INPUT_DOES_NOT_FIT`.
    ScheduleInputDoesNotFit,
    /// The check problem `DURABLE_BODY_READS_CLOCK`.
    DurableBodyReadsClock,
    /// The check problem `DURABLE_BODY_READS_RANDOMNESS`.
    DurableBodyReadsRandomness,
    /// The check problem `DURABLE_BODY_CALLS_NETWORK`.
    DurableBodyCallsNetwork,
    /// The check problem `DURABLE_BODY_CALLS_DATABASE`.
    DurableBodyCallsDatabase,
    /// The check problem `END_HOOK_INPUT_TYPE_MISMATCH`.
    EndHookInputTypeMismatch,
    /// The check problem `END_HOOK_COUNT_ABOVE_MAXIMUM`.
    EndHookCountAboveMaximum,
    /// The check problem `SIGNAL_NOT_DECLARED`.
    SignalNotDeclared,
    /// The check problem `PUBLISHED_VALUE_NOT_DECLARED`.
    PublishedValueNotDeclared,
    /// The check problem `SLEEP_LONGER_THAN_DEADLINE`.
    SleepLongerThanDeadline,
    /// The check problem `EXECUTION_MODE_NOT_SUPPORTED_BY_CLIENT`.
    ExecutionModeNotSupportedByClient,
    /// The check problem `NODE_DEFINITION_NOT_IN_DEFINITIONS`.
    NodeDefinitionNotInDefinitions,
    /// The check problem `GRAPH_NESTS_ITSELF_WITHOUT_WAITS_FOR`.
    GraphNestsItselfWithoutWaitsFor,
    /// The check problem `CHILD_NESTING_CANNOT_END`.
    ChildNestingCannotEnd,
    /// The check problem `RUN_LIMIT_SCOPE_INVALID`.
    RunLimitScopeInvalid,
    /// The check problem `RUN_LIMIT_KEY_IS_NODE_REFERENCE`.
    RunLimitKeyIsNodeReference,
    /// The check problem `NODE_INPUT_TOO_LARGE`.
    NodeInputTooLarge,
    /// The check problem `DURATION_NOT_ABOVE_ZERO`.
    DurationNotAboveZero,
    /// The check problem `EXECUTION_MODE_BODY_KIND_MISMATCH`.
    ExecutionModeBodyKindMismatch,
    /// The check problem `CERTAIN_CRASH_RETRY_WITHOUT_LOSS_CODES`.
    CertainCrashRetryWithoutLossCodes,
    /// The check problem `RETRY_POLICY_HAS_NO_CODES`.
    RetryPolicyHasNoCodes,
    /// The check problem `DEFINITION_NOT_LISTED`.
    DefinitionNotListed,
    /// The check problem `IMPLEMENTATION_NOT_LISTED`.
    ImplementationNotListed,
    /// The check problem `BLOCKING_DURABLE_BODY_NEEDS_PANIC_UNWIND`.
    BlockingDurableBodyNeedsPanicUnwind,
    /// A Rust program is built with the panic strategy `abort`: a panic ends the process instead of failing the task or the call.
    PanicStrategyIsAbort,
    /// The check problem `INLINE_STEP_TIMEOUT_NOT_BELOW_WAKE_UP_TIME_LIMIT`.
    InlineStepTimeoutNotBelowWakeUpTimeLimit,
    /// The check problem `INLINE_STEP_OF_LIMITED_TASK`.
    InlineStepOfLimitedTask,
    /// The check problem `DURABLE_BODY_READS_ENVIRONMENT`.
    DurableBodyReadsEnvironment,
    /// The check problem `DURABLE_BODY_READS_FILE`.
    DurableBodyReadsFile,
    /// The check problem `DURABLE_BODY_UNORDERED_ITERATION`.
    DurableBodyUnorderedIteration,
    /// The check problem `DURABLE_BODY_CONCURRENCY_PRIMITIVE`.
    DurableBodyConcurrencyPrimitive,
    /// The body of a durable function or the builder of a graph has no readable source, so the body scan could not run on it.
    BodySourceNotAvailable,
    /// The scan of a body reached a bound of the scan, so the scan could not finish on it.
    BodyScanBoundReached,
    /// The check problem `DURABLE_BODY_SWALLOWS_SUSPEND`.
    DurableBodySwallowsSuspend,
    /// The check problem `STEP_CALL_NOT_IN_DEFINITIONS`.
    StepCallNotInDefinitions,
    /// The check problem `INLINE_STEP_ISOLATION_REFUSED`.
    InlineStepIsolationRefused,
    /// The check problem `OBSERVED_RUN_NOT_IN_DEFINITIONS`.
    ObservedRunNotInDefinitions,
    /// The check problem `SENT_RUN_NOT_IN_DEFINITIONS`.
    SentRunNotInDefinitions,
    /// The check problem `END_HOOK_CYCLE`.
    EndHookCycle,
    /// The check problem `END_HOOK_TARGET_MAXIMUM_REACHED`.
    EndHookTargetMaximumReached,
    /// The check problem `RUN_LIMIT_KEY_ON_END_HOOK_TARGET`.
    RunLimitKeyOnEndHookTarget,
    /// The check problem `RECORD_FUNCTION_CALLS_HORSIES`.
    RecordFunctionCallsHorsies,
    /// The check problem `RECORD_FUNCTION_DOES_IO`.
    RecordFunctionDoesIo,
    /// The check problem `PATCH_NOT_DECLARED`.
    PatchNotDeclared,
    /// The check problem `NEW_SEGMENT_OF_ANOTHER_WORKFLOW`.
    NewSegmentOfAnotherWorkflow,
    /// The check problem `INLINE_STEP_TASK_PUBLISHES_VALUE`.
    InlineStepTaskPublishesValue,
    /// The check problem `APP_IMPORT_RAISED`.
    AppImportRaised,
    /// The check problem `SCHEDULE_INPUT_TOO_LARGE`.
    ScheduleInputTooLarge,
    /// The check problem `VERSION_DEFINITION_CONFLICT`.
    VersionDefinitionConflict,
    /// The check problem `VERSION_WITH_OPEN_RUNS_REMOVED`.
    VersionWithOpenRunsRemoved,
    /// The check problem `IDLE_TRANSACTION_TIMEOUT_NOT_BELOW_WAKE_UP_TIME_LIMIT`.
    IdleTransactionTimeoutNotBelowWakeUpTimeLimit,
    /// The check problem `STORED_OUTCOME_TYPE_CHANGED`.
    StoredOutcomeTypeChanged,
    /// The check problem `AWAITED_SIGNAL_REMOVED`.
    AwaitedSignalRemoved,
    /// The check problem `REFERENCED_TASK_REMOVED`.
    ReferencedTaskRemoved,
    /// The check problem `BUILDER_WITH_PENDING_CHILD_CHANGED`.
    BuilderWithPendingChildChanged,
    /// The check problem `APP_DATABASE_OUTBOX_MISSING`.
    AppDatabaseOutboxMissing,
    /// The check problem `APP_DATABASE_OUTBOX_SCHEMA_OLD`.
    AppDatabaseOutboxSchemaOld,
    /// The check problem `CONNECTIONS_ABOVE_SERVER_LIMIT`.
    ConnectionsAboveServerLimit,
    /// The check problem `WORKERS_DISAGREE_ON_TASK_MODE`.
    WorkersDisagreeOnTaskMode,
    /// The check problem `WORKERS_DISAGREE_ON_TASK_QUEUE_OR_OPTIONS`.
    WorkersDisagreeOnTaskQueueOrOptions,
    /// The check problem `WAITING_WORK_ON_UNSERVED_ROUTE`.
    WaitingWorkOnUnservedRoute,
    /// The check problem `WORKERS_DISAGREE_ON_CLUSTER_SETTINGS`.
    WorkersDisagreeOnClusterSettings,
    /// The check problem `RUN_LIMIT_DEFINITION_CONFLICT`.
    RunLimitDefinitionConflict,
    /// The check problem `RUN_LIMIT_LIVE_MAX_OPEN_DIFFERS_FROM_INITIAL`.
    RunLimitLiveMaxOpenDiffersFromInitial,
    /// The check problem `TASK_RUN_LIMIT_CONFLICT`.
    TaskRunLimitConflict,
    /// The check problem `SCHEDULE_NAME_OWNED_BY_DATA`.
    ScheduleNameOwnedByData,
    /// The check problem `CHILD_PROCESS_EXIT_NOT_SEEN`.
    ChildProcessExitNotSeen,
    /// The check problem `SYNCHRONOUS_REPLICATION_OFF`.
    SynchronousReplicationOff,
    /// The check problem `IDLE_TRANSACTION_TIMEOUT_OFF`.
    IdleTransactionTimeoutOff,
    /// The check problem `SHARED_LOCK_TABLE_SMALL_FOR_BATCHES`.
    SharedLockTableSmallForBatches,
    /// The check problem `VALUE_CODEC_CANNOT_DECODE`.
    ValueCodecCannotDecode,
    /// The check problem `TASK_RUNS_WITHOUT_LIVE_WORKER`.
    TaskRunsWithoutLiveWorker,
    /// The check problem `AUTOVACUUM_NAPTIME_ABOVE_ONE_SECOND`.
    AutovacuumNaptimeAboveOneSecond,
    /// The check problem `SCHEDULE_STORED_INPUT_DOES_NOT_FIT`.
    ScheduleStoredInputDoesNotFit,
    /// Live check: this build has no graph builder for a workflow version that still has runs whose graph is not built.
    GraphBuilderRemovedWithUnbuiltRuns,
    /// Live check: an `AppDatabase` is the horsies database itself; an app database must be a separate database.
    AppDatabaseIsHorsiesDatabase,
    /// Live check: an `AppDatabase` cannot be read, so its outbox cannot be checked.
    AppDatabaseUnreadable,
    /// Live check: the server's connection limit cannot be read, so `CONNECTIONS_ABOVE_SERVER_LIMIT` cannot be checked.
    ServerConnectionLimitUnreadable,
    /// A finding: a task or a result type of a body drops the outcome of a horsies call without the explicit discard (Python `ignore(...)`). `check` names the line. `create` does not refuse the app.
    OutcomeDiscardedWithoutIgnore,
    /// A declared error class is final, so the copy of a run cannot subclass it (Python).
    DeclaredErrorIsFinal,
    /// A blocking task of the shared mode declares a cancel grace; a thread seat cannot be cancelled.
    CancelGraceOnBlockingSharedTask,
    /// The worker of the config has no seat for the execution mode of a task of the definitions, and no isolated seat that serves it.
    WorkerHasNoSeatForTaskMode,
    /// The time zone of a schedule is not an IANA time zone name in its exact form (1 to 64 bytes, as the tz database spells it).
    TimeZoneUnknown,
    /// The cron expression of a schedule is not a five-field cron expression: a wrong number of fields, an empty term, or a term that is no number, range or step.
    CronExpressionMalformed,
    /// A duration is not a whole number of seconds (the interval of a schedule fires at whole seconds).
    DurationNotWholeSeconds,
    /// A join of a graph has no member: a join node with no `waits_for`, or a join (in a `waits_for`, a nested join or `g.end(completes_when=...)`) with an empty member list.
    GraphJoinWithoutMembers,
    /// One level of a join of a graph (a `waits_for` or `g.end(completes_when=...)`) names the same node twice.
    GraphJoinMemberRepeated,
    /// `g.end(output=...)` names a node that gives no value (a sleep or a join).
    OutputNodeHasNoValue,
    /// A node input reads the value (`node.value()` or `values_of(...)`) of a node that gives no value (a sleep or a join).
    NodeValueOfNodeWithoutValue,
    /// A fixed retry policy lists no wait, or a number of waits that is neither 1 nor its number of retries (its attempts minus 1).
    RetryWaitCountMismatch,
    /// A duration in days is not a whole number of days (a window of the cluster settings).
    DurationNotWholeDays,
    /// A schedule names an option that its target does not take: an option of the target call (a schedule takes none), or a task-only option (`priority`, `deadline_after`) on a workflow target.
    ScheduleOptionNotForTarget,
    /// A text of a check is not valid UTF-8 (a name, a node id, a worker command); the subject names which text.
    TextNotUtf8,
    /// The configuration lists one app database name twice.
    AppDatabaseNameRepeated,
    /// A union of records has two members that a decoder cannot tell apart: one input fits both, and the decoder takes the first member.
    RecordUnionMembersOverlap,
    /// A code schedule whose input lacks its target's `InputField` run limit key field, or holds a value that is not a canonical key text (or is not a strict JSON object).
    ScheduleLimitKeyInvalid,
    /// A durable body has an unnameable step or child call, an unreadable body, or passes its context on, without declaring its possible targets in `waits_on`.
    WaitTargetsNotDeclared,
}
