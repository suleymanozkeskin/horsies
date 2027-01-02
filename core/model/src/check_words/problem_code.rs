//! The closed list of check problem codes: the static checks of a
//! definition and a configuration, and the live checks against a database.
//! A client lists the codes that its declarations can meet: the API model
//! (`catalog_client_only`) names the clients of each other code, and the codes
//! that are a guard of the core only.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

/// A problem or a finding that `check`, `create` or `ops.check_live` reports.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, perennial_core_derive::CodeCatalog)]
#[code_catalog(module = "check", values = "equal_text", remedies = "required")]
pub enum CheckProblemCode {
    /// The check problem `NODE_ID_REPEATED`.
    #[code_catalog(
        remedy = "Give each node of the graph a node id that no other node of the graph uses."
    )]
    NodeIdRepeated,
    /// The check problem `NODE_ID_INVALID`.
    #[code_catalog(remedy = "Give the node an id of 1 to 255 UTF-8 bytes.")]
    NodeIdInvalid,
    /// A static node input of a graph builder does not decode as the input type of its task or workflow.
    #[code_catalog(
        remedy = "Give the static input a value of the input type of the node's task or workflow, or change that input type."
    )]
    NodeInputTypeMismatch,
    /// The check problem `NODE_VALUE_USED_OUTSIDE_INPUT`.
    #[code_catalog(
        remedy = "Place the node in the input of the node that needs its value; never use its value as a plain value in builder code."
    )]
    NodeValueUsedOutsideInput,
    /// The check problem `NODE_INPUT_NOT_A_DEPENDENCY`.
    #[code_catalog(
        remedy = "Add the node whose value this input reads to the node's `waits_for`, or remove the read."
    )]
    NodeInputNotADependency,
    /// A graph node reads the value of a node that its `waits_for` does not require to succeed.
    #[code_catalog(
        remedy = "Make the node's `waits_for` require the source node to complete (`AllOf` with it), or read `outcome()` instead of `value()`."
    )]
    NodeValueNotRequiredByWaitsFor,
    /// The check problem `NODE_OF_ANOTHER_BUILDER`.
    #[code_catalog(
        remedy = "Use only nodes that this builder made; pass data between graphs through run inputs or child nodes."
    )]
    NodeOfAnotherBuilder,
    /// The check problem `QUORUM_ABOVE_DEPENDENCY_COUNT`.
    #[code_catalog(
        remedy = "Lower the quorum to at most the number of nodes it names, or name more nodes."
    )]
    QuorumAboveDependencyCount,
    /// A quorum of 0: a quorum must be at least 1.
    #[code_catalog(remedy = "Set the quorum to 1 or more.")]
    QuorumNotAboveZero,
    /// The check problem `GRAPH_TOO_MANY_NODES`.
    #[code_catalog(
        remedy = "Move a part of the graph into a child graph (`g.child`) so that each graph stays under the node limit."
    )]
    GraphTooManyNodes,
    /// The graph blueprint text of a graph is over the bound of the stored blueprint text.
    #[code_catalog(
        remedy = "Make the stored graph smaller: move large static inputs into the run input, or split the graph into child graphs."
    )]
    GraphTooLarge,
    /// A join tree of a graph is nested deeper than the bound of a join tree.
    #[code_catalog(
        remedy = "Flatten the nested joins, or give a part of them its own join node (`g.join`)."
    )]
    GraphJoinTreeTooDeep,
    /// A join tree of a graph holds more items than the bound of a join tree.
    #[code_catalog(
        remedy = "Name fewer members in one join; group members under join nodes (`g.join`)."
    )]
    GraphJoinTreeTooLarge,
    /// The check problem `GRAPH_BUILDER_READS_CLOCK`.
    #[code_catalog(
        remedy = "Do not read the clock in a graph builder: take the time from the run input, or read it in a task node."
    )]
    GraphBuilderReadsClock,
    /// The check problem `GRAPH_BUILDER_RAISED_ON_CHECK_INPUT`.
    #[code_catalog(
        remedy = "Make the builder build a graph for this check input (the location is the raising line), or correct the check input."
    )]
    GraphBuilderRaisedOnCheckInput,
    /// A check input of a graph builder does not encode, so the builder cannot run on it.
    #[code_catalog(
        remedy = "Give `check_inputs` values that the input type of the workflow accepts and the codec stores."
    )]
    GraphCheckInputDoesNotEncode,
    /// The check problem `SINK_NODE_NOT_IN_END_JOIN`.
    #[code_catalog(
        remedy = "Add the node to `completes_when` of `g.end`, or make another node wait for it."
    )]
    SinkNodeNotInEndJoin,
    /// The check problem `OUTPUT_NODE_NOT_REQUIRED_BY_END_JOIN`.
    #[code_catalog(
        remedy = "Make `completes_when` of `g.end` require the output node to succeed."
    )]
    OutputNodeNotRequiredByEndJoin,
    /// The check problem `RUN_LIMIT_KEY_OF_ANOTHER_INPUT`.
    #[code_catalog(remedy = "Key the run limit by a field of this definition's own input type.")]
    RunLimitKeyOfAnotherInput,
    /// The key field of a run limit has a type that gives no key: no text and no integer, or a field that an input can leave out.
    #[code_catalog(
        remedy = "Key the run limit by a field that each input has and whose type is a text or an integer."
    )]
    RunLimitKeyFieldNotTextOrInteger,
    /// The check problem `RUN_LIMIT_WAIT_CYCLE`.
    #[code_catalog(
        remedy = "Break the cycle: a run that holds a place of one limit must not wait for a run that needs a place of the same limits; drop one limit or one wait."
    )]
    RunLimitWaitCycle,
    /// The check problem `LIMITED_WORKFLOW_WITHOUT_DEADLINE`.
    #[code_catalog(
        remedy = "Give the workflow a run deadline, so that a run that holds a place cannot hold it for ever."
    )]
    LimitedWorkflowWithoutDeadline,
    /// The check problem `SIGNAL_NAME_RESERVED`.
    #[code_catalog(
        remedy = "Rename the signal: the name is reserved for the built-in end request."
    )]
    SignalNameReserved,
    /// The check problem `GRAPH_SIGNAL_WAIT_OF_END_REQUEST`.
    #[code_catalog(
        remedy = "Wait for a declared signal in the graph; accept end requests in a durable function instead."
    )]
    GraphSignalWaitOfEndRequest,
    /// The check problem `SIGNAL_MATCH_KEY_MISSING`.
    #[code_catalog(
        remedy = "Give the signal wait a match key: the declaration of the signal requires one."
    )]
    SignalMatchKeyMissing,
    /// The check problem `SIGNAL_MATCH_KEY_NOT_TAKEN`.
    #[code_catalog(
        remedy = "Remove the match key of the signal wait, or declare that the signal requires a match key."
    )]
    SignalMatchKeyNotTaken,
    /// The check problem `SIGNAL_MATCH_KEY_SIZE_OUT_OF_RANGE`.
    #[code_catalog(
        remedy = "Shorten the match key of the signal wait, or give one that is not empty: a match key has 1 to 255 bytes."
    )]
    SignalMatchKeySizeOutOfRange,
    /// The check problem `ERROR_CODE_TEXT_INVALID`.
    #[code_catalog(
        remedy = "Change the error code to the allowed form; the detail states the rule it breaks."
    )]
    ErrorCodeTextInvalid,
    /// The check problem `ERROR_CODE_REPEATED`.
    #[code_catalog(remedy = "Give each declared error of one definition its own code.")]
    ErrorCodeRepeated,
    /// The check problem `ERROR_CODE_RESERVED`.
    #[code_catalog(remedy = "Rename the error code: the name is a built-in or reserved code.")]
    ErrorCodeReserved,
    /// The check problem `TYPE_CANNOT_CROSS_WIRE`.
    #[code_catalog(
        remedy = "Use a type that the codec stores and reads back (records, primitives, lists, maps with text keys); the detail names the part that does not."
    )]
    TypeCannotCrossWire,
    /// The check problem `RETRY_CODE_NOT_DECLARED_BY_TASK`.
    #[code_catalog(
        remedy = "Retry only on codes that the task declares, or declare the error on the task."
    )]
    RetryCodeNotDeclaredByTask,
    /// The check problem `RETRY_CODE_NAMED_TWICE`.
    #[code_catalog(remedy = "Name each retry code once.")]
    RetryCodeNamedTwice,
    /// The check problem `RETRY_ON_UNHANDLED_MAYBE_OUTCOME`: a retry policy
    /// names `UNHANDLED_MAYBE_OUTCOME`.
    #[code_catalog(
        remedy = "Remove `UNHANDLED_MAYBE_OUTCOME` from the retry codes and handle the Maybe outcome in the body."
    )]
    RetryOnUnhandledMaybeOutcome,
    /// The check problem `VALUE_OUT_OF_BOUND`.
    #[code_catalog(
        remedy = "Correct the value that the detail names: inside the bound of its field, or in the form that the field takes."
    )]
    ValueOutOfBound,
    /// A duration is not a whole number of microseconds.
    #[code_catalog(remedy = "Give the duration as a whole number of microseconds.")]
    DurationNotWholeMicroseconds,
    /// The check problem `NAME_INVALID`.
    #[code_catalog(remedy = "Change the name to 1 to the maximum bytes that the detail states.")]
    NameInvalid,
    /// The check problem `DEFINITION_REFERENCED_NOT_LISTED`.
    #[code_catalog(
        remedy = "Add the named definition to the definitions of the app: a task, workflow, run limit or retention class."
    )]
    DefinitionReferencedNotListed,
    /// An end hook targets a task that is not a queued task (a database step task).
    #[code_catalog(
        remedy = "Make the end hook target a queued task or a workflow; a database step task cannot be a hook target."
    )]
    EndHookTargetNotQueuedTask,
    /// A schedule targets a task that is not a queued task (a database step task).
    #[code_catalog(
        remedy = "Make the schedule target a queued task or a workflow; a database step task cannot be a schedule target."
    )]
    ScheduleTargetNotQueuedTask,
    /// The check problem `DEFINITION_LIST_ABOVE_MAXIMUM`.
    #[code_catalog(
        remedy = "List fewer entries: split the list or the workflow; the detail states the maximum."
    )]
    DefinitionListAboveMaximum,
    /// The check problem `DATABASE_URL_MALFORMED`.
    #[code_catalog(
        remedy = "Correct the URL: it starts with `postgresql://`, and the detail names the part that is wrong."
    )]
    DatabaseUrlMalformed,
    /// The pooler session URL is the same URL as the database URL.
    #[code_catalog(
        remedy = "Set the pooler session URL to the session-mode address of the pooler, or remove it."
    )]
    PoolerSessionUrlEqualsDatabaseUrl,
    /// The check problem `WORKFLOW_POLICY_MISSING`.
    #[code_catalog(
        remedy = "Give the worker a workflow policy with a wake-up crash limit, because the definitions have workflows."
    )]
    WorkflowPolicyMissing,
    /// The check problem `WORKER_HAS_NO_CHILD_PROCESSES`.
    #[code_catalog(remedy = "Give the worker profile at least one group of child processes.")]
    WorkerHasNoChildProcesses,
    /// The worker of the config serves no queue.
    #[code_catalog(remedy = "Make the worker profile serve at least one queue.")]
    WorkerServesNoQueue,
    /// The check problem `WAKE_UP_SLICE_AND_LINGER_NOT_BELOW_TIME_LIMIT`.
    #[code_catalog(
        remedy = "Make the wake-up time slice plus the linger less than the wake-up time limit."
    )]
    WakeUpSliceAndLingerNotBelowTimeLimit,
    /// The check problem `SELF_STOP_NOT_ABOVE_BEAT_INTERVAL`.
    #[code_catalog(remedy = "Set `self_stop_after` above the beat interval.")]
    SelfStopNotAboveBeatInterval,
    /// The check problem `CLUSTER_CAP_WITH_PREFETCH`.
    #[code_catalog(
        remedy = "Set the prefetch buffer to 0 while a cluster cap is set, or remove the cluster cap."
    )]
    ClusterCapWithPrefetch,
    /// The check problem `TASK_NAME_REPEATED`.
    #[code_catalog(remedy = "Give each task its own name.")]
    TaskNameRepeated,
    /// The check problem `WORKFLOW_VERSION_LISTED_TWICE`.
    #[code_catalog(remedy = "List each workflow version once.")]
    WorkflowVersionListedTwice,
    /// The check problem `QUEUE_NAME_REPEATED`.
    #[code_catalog(remedy = "Give each queue its own name.")]
    QueueNameRepeated,
    /// The check problem `SIGNAL_NAME_REPEATED`.
    #[code_catalog(remedy = "Declare each signal name once in the workflow and in the version.")]
    SignalNameRepeated,
    /// The check problem `SIGNAL_BUFFER_LIMIT_CONFLICT`.
    #[code_catalog(
        remedy = "Declare one buffer limit for the signal name in every place that declares it."
    )]
    SignalBufferLimitConflict,
    /// The check problem `SIGNAL_MATCH_KEY_RULE_CONFLICT`.
    #[code_catalog(
        remedy = "Declare one match key rule for the signal name in every place that declares it. For another rule in a new version, give the signal a new name while the old version stays declared."
    )]
    SignalMatchKeyRuleConflict,
    /// The check problem `PUBLISHED_VALUE_NAME_REPEATED`.
    #[code_catalog(remedy = "Give each published value its own name.")]
    PublishedValueNameRepeated,
    /// The check problem `RUN_LIMIT_NAME_REPEATED`.
    #[code_catalog(remedy = "Give each run limit its own name.")]
    RunLimitNameRepeated,
    /// The check problem `SCHEDULE_NAME_REPEATED`.
    #[code_catalog(remedy = "Give each schedule its own name.")]
    ScheduleNameRepeated,
    /// Two workflow definitions carry one workflow name.
    #[code_catalog(
        remedy = "Give each workflow its own name; add a version to the existing workflow instead of a second workflow."
    )]
    WorkflowNameRepeated,
    /// A graph and a durable function carry one workflow name.
    #[code_catalog(
        remedy = "Use one form for a workflow name: all its declarations and versions are graphs or all are durable functions."
    )]
    WorkflowFormMismatch,
    /// The check problem `SCHEDULE_INPUT_DOES_NOT_FIT`.
    #[code_catalog(remedy = "Give the schedule an input of its target's input type.")]
    ScheduleInputDoesNotFit,
    /// The check problem `DURABLE_BODY_READS_CLOCK`.
    #[code_catalog(
        remedy = "Read the time with `ctx.now()`, which the journal records, not with the system clock."
    )]
    DurableBodyReadsClock,
    /// The check problem `DURABLE_BODY_READS_RANDOMNESS`.
    #[code_catalog(
        remedy = "Get ids with `ctx.new_id()` and other random values through `ctx.record(...)`."
    )]
    DurableBodyReadsRandomness,
    /// The check problem `DURABLE_BODY_CALLS_NETWORK`.
    #[code_catalog(
        remedy = "Move the network call into a step (`run_step` or `run_inline_step`)."
    )]
    DurableBodyCallsNetwork,
    /// The check problem `DURABLE_BODY_CALLS_DATABASE`.
    #[code_catalog(
        remedy = "Move the database call into a database step (`run_database_step`) or a task step."
    )]
    DurableBodyCallsDatabase,
    /// The check problem `END_HOOK_INPUT_TYPE_MISMATCH`.
    #[code_catalog(
        remedy = "Give the hook target the end hook input of the subject as its input."
    )]
    EndHookInputTypeMismatch,
    /// The check problem `END_HOOK_COUNT_ABOVE_MAXIMUM`.
    #[code_catalog(
        remedy = "Name fewer end hooks; let one hook start a workflow that does the rest."
    )]
    EndHookCountAboveMaximum,
    /// The check problem `SIGNAL_NOT_DECLARED`.
    #[code_catalog(remedy = "Declare the signal on the workflow (its `signals`).")]
    SignalNotDeclared,
    /// The check problem `PUBLISHED_VALUE_NOT_DECLARED`.
    #[code_catalog(remedy = "Declare the published value on the workflow (its `published`).")]
    PublishedValueNotDeclared,
    /// The check problem `SLEEP_LONGER_THAN_DEADLINE`.
    #[code_catalog(
        remedy = "Make the sleep shorter than the run deadline, or raise the deadline."
    )]
    SleepLongerThanDeadline,
    /// The check problem `EXECUTION_MODE_NOT_SUPPORTED_BY_CLIENT`.
    #[code_catalog(
        remedy = "Choose an execution mode that this client runs; the detail names the mode it does not run."
    )]
    ExecutionModeNotSupportedByClient,
    /// The check problem `NODE_DEFINITION_NOT_IN_DEFINITIONS`.
    #[code_catalog(remedy = "List the task or workflow of the node in `Definitions`.")]
    NodeDefinitionNotInDefinitions,
    /// The check problem `NODE_DEFINITION_NOT_IN_CANDIDATES`.
    #[code_catalog(
        remedy = "Add the task or workflow of the node to `among` of the call, or pick one of its list."
    )]
    NodeDefinitionNotInCandidates,
    /// The check problem `NODE_QUEUE_NOT_IN_DEFINITIONS`.
    #[code_catalog(
        remedy = "Name the queue on a task or a workflow of `Definitions`, or remove it from the node."
    )]
    NodeQueueNotInDefinitions,
    /// The check problem `GRAPH_NESTS_ITSELF_WITHOUT_WAITS_FOR`.
    #[code_catalog(
        remedy = "Make the child node that starts this graph again wait for another node, or change its input, so that the nesting ends."
    )]
    GraphNestsItselfWithoutWaitsFor,
    /// The check problem `CHILD_NESTING_CANNOT_END`.
    #[code_catalog(
        remedy = "Make the child nesting end: let the input decide when to stop, before the depth limit."
    )]
    ChildNestingCannotEnd,
    /// The check problem `RUN_LIMIT_SCOPE_INVALID`.
    #[code_catalog(
        remedy = "Fit the scope to the key: `per_key` with a `field`, `per_creating_run` or an unkeyed limit without one."
    )]
    RunLimitScopeInvalid,
    /// The check problem `RUN_LIMIT_KEY_IS_NODE_REFERENCE`.
    #[code_catalog(remedy = "Key the run limit by a field of the input, not by a node value.")]
    RunLimitKeyIsNodeReference,
    /// The check problem `NODE_INPUT_TOO_LARGE`.
    #[code_catalog(
        remedy = "Make the static node input smaller than the stored value limit; pass large data by reference."
    )]
    NodeInputTooLarge,
    /// The check problem `DURATION_NOT_ABOVE_ZERO`.
    #[code_catalog(remedy = "Set the duration above zero.")]
    DurationNotAboveZero,
    /// The check problem `EXECUTION_MODE_BODY_KIND_MISMATCH`.
    #[code_catalog(
        remedy = "Match the body to its execution mode: an async body for a shared async definition, a blocking body for a shared thread definition."
    )]
    ExecutionModeBodyKindMismatch,
    /// The check problem `CERTAIN_CRASH_RETRY_WITHOUT_LOSS_CODES`.
    #[code_catalog(
        remedy = "Add the process-loss codes to the retry codes, or do not retry a crash."
    )]
    CertainCrashRetryWithoutLossCodes,
    /// The check problem `RETRY_POLICY_HAS_NO_CODES`.
    #[code_catalog(remedy = "Name the codes to retry, or use no retry.")]
    RetryPolicyHasNoCodes,
    /// The check problem `DEFINITION_NOT_LISTED`.
    #[code_catalog(
        remedy = "Add the definition of this body or builder to the definitions of the app."
    )]
    DefinitionNotListed,
    /// The check problem `IMPLEMENTATION_NOT_LISTED`.
    #[code_catalog(
        remedy = "Give the definition its body or builder in the app, or remove the definition."
    )]
    ImplementationNotListed,
    /// The check problem `BLOCKING_DURABLE_BODY_NEEDS_PANIC_UNWIND`.
    #[code_catalog(
        remedy = "Build the program with `panic = \"unwind\"` to run a blocking durable body."
    )]
    BlockingDurableBodyNeedsPanicUnwind,
    /// A Rust program is built with the panic strategy `abort`: a panic ends the process instead of failing the task or the call.
    #[code_catalog(
        remedy = "Set `panic = \"unwind\"` in the Cargo profile that builds the program."
    )]
    PanicStrategyIsAbort,
    /// The check problem `INLINE_STEP_TIMEOUT_NOT_BELOW_WAKE_UP_TIME_LIMIT`.
    #[code_catalog(
        remedy = "Lower the task timeout below the wake-up time limit, or run the task as a queued step."
    )]
    InlineStepTimeoutNotBelowWakeUpTimeLimit,
    /// The check problem `INLINE_STEP_OF_LIMITED_TASK`.
    #[code_catalog(
        remedy = "Run the task as a queued step (`run_step`): an inline step cannot wait for a run limit place."
    )]
    InlineStepOfLimitedTask,
    /// The check problem `DURABLE_BODY_READS_ENVIRONMENT`.
    #[code_catalog(remedy = "Pass the setting in the run input, or read it inside a step.")]
    DurableBodyReadsEnvironment,
    /// The check problem `DURABLE_BODY_READS_FILE`.
    #[code_catalog(remedy = "Move the file access into a step.")]
    DurableBodyReadsFile,
    /// The check problem `DURABLE_BODY_UNORDERED_ITERATION`.
    #[code_catalog(remedy = "Iterate in a fixed order: sort the set first, or use a list.")]
    DurableBodyUnorderedIteration,
    /// The check problem `DURABLE_BODY_CONCURRENCY_PRIMITIVE`.
    #[code_catalog(
        remedy = "Start steps with `start_step` and wait with `wait_all` or `wait_first`, not with threads or language tasks."
    )]
    DurableBodyConcurrencyPrimitive,
    /// The body of a durable function or the builder of a graph has no readable source, so the body scan could not run on it.
    #[code_catalog(
        remedy = "Ship the source of the body with the app, so that the check can scan it."
    )]
    BodySourceNotAvailable,
    /// The scan of a body reached a bound of the scan, so the scan could not finish on it.
    #[code_catalog(
        remedy = "Split the body into smaller functions or steps; the detail names the bound."
    )]
    BodyScanBoundReached,
    /// The check problem `DURABLE_BODY_SWALLOWS_SUSPEND`.
    #[code_catalog(
        remedy = "Catch only the errors that the body handles; a bare `except`, `except BaseException`, or `catch_unwind` catches the suspend."
    )]
    DurableBodySwallowsSuspend,
    /// The check problem `STEP_CALL_NOT_IN_DEFINITIONS`.
    #[code_catalog(remedy = "List the called task or workflow in `Definitions`.")]
    StepCallNotInDefinitions,
    /// The check problem `INLINE_STEP_ISOLATION_REFUSED`.
    #[code_catalog(
        remedy = "Run the task as a queued step: a wake-up of this mode cannot run it inline."
    )]
    InlineStepIsolationRefused,
    /// The check problem `OBSERVED_RUN_NOT_IN_DEFINITIONS`.
    #[code_catalog(remedy = "List the observed task or workflow in `Definitions`.")]
    ObservedRunNotInDefinitions,
    /// The body of a durable function sends or starts a run of a definition that is not listed.
    #[code_catalog(remedy = "List the sent task or the started workflow in `Definitions`.")]
    SentRunNotInDefinitions,
    /// The check problem `END_HOOK_CYCLE`.
    #[code_catalog(
        remedy = "Break the cycle: an end hook of a run or of a graph node must not lead back to its own workflow."
    )]
    EndHookCycle,
    /// The check problem `END_HOOK_TARGET_MAXIMUM_REACHED`.
    #[code_catalog(
        remedy = "Name fewer end hook targets in this build; the detail states how many rows they make."
    )]
    EndHookTargetMaximumReached,
    /// The check problem `RUN_LIMIT_KEY_ON_END_HOOK_TARGET`.
    #[code_catalog(
        remedy = "Use a hook target whose run limit is not keyed by an input field, or remove the hook."
    )]
    RunLimitKeyOnEndHookTarget,
    /// The check problem `RECORD_FUNCTION_CALLS_ENGINE`.
    #[code_catalog(
        remedy = "Do not call Perennial or the context inside a `record` function: record only a computation."
    )]
    RecordFunctionCallsEngine,
    /// The check problem `RECORD_FUNCTION_DOES_IO`.
    #[code_catalog(remedy = "Move the I/O out of the `record` function into a step.")]
    RecordFunctionDoesIo,
    /// The check problem `PATCH_NOT_DECLARED`.
    #[code_catalog(remedy = "List the patch in `patches` of the durable function.")]
    PatchNotDeclared,
    /// The check problem `NEW_SEGMENT_OF_ANOTHER_WORKFLOW`.
    #[code_catalog(
        remedy = "Start a new segment of this same workflow; start another workflow with `ctx.start`."
    )]
    NewSegmentOfAnotherWorkflow,
    /// The check problem `INLINE_STEP_TASK_PUBLISHES_VALUE`.
    #[code_catalog(remedy = "Run the publishing task as a queued step.")]
    InlineStepTaskPublishesValue,
    /// The check problem `APP_IMPORT_RAISED`.
    #[code_catalog(
        remedy = "Fix the error that the import raised; the location is the line that raised."
    )]
    AppImportRaised,
    /// The check problem `SCHEDULE_INPUT_TOO_LARGE`.
    #[code_catalog(remedy = "Make the schedule input smaller than the stored value limit.")]
    ScheduleInputTooLarge,
    /// The check problem `VERSION_DEFINITION_CONFLICT`.
    #[code_catalog(
        remedy = "Give the changed definition a new version number: a registered version keeps its definition."
    )]
    VersionDefinitionConflict,
    /// The check problem `WORKFLOW_FORM_CONFLICT`.
    #[code_catalog(
        remedy = "Give the workflow of the other form a new name: every version of a workflow keeps its form."
    )]
    WorkflowFormConflict,
    /// The check problem `VERSION_WITH_OPEN_RUNS_REMOVED`.
    #[code_catalog(
        remedy = "Keep the version in this build until its open runs end, or move them to another version first (`move_to_version`)."
    )]
    VersionWithOpenRunsRemoved,
    /// The check problem `IDLE_TRANSACTION_TIMEOUT_NOT_BELOW_WAKE_UP_TIME_LIMIT`.
    #[code_catalog(
        remedy = "Set `idle_in_transaction_session_timeout` of the server below the wake-up time limit."
    )]
    IdleTransactionTimeoutNotBelowWakeUpTimeLimit,
    /// The check problem `STORED_OUTCOME_TYPE_CHANGED`.
    #[code_catalog(
        remedy = "Keep the stored output type readable (add new fields with defaults), or let the runs end on the old build first."
    )]
    StoredOutcomeTypeChanged,
    /// The check problem `AWAITED_SIGNAL_REMOVED`.
    #[code_catalog(remedy = "Keep the signal declared until no run awaits it.")]
    AwaitedSignalRemoved,
    /// The check problem `SIGNAL_MATCH_KEY_RULE_CHANGED`.
    #[code_catalog(
        remedy = "Deploy one match key rule of the signal in every service: a signal sent under one rule does not reach a wait of the other. When a deploy changes the rule in every service, this stays until the first new worker registers."
    )]
    SignalMatchKeyRuleChanged,
    /// The check problem `REFERENCED_TASK_REMOVED`.
    #[code_catalog(remedy = "Keep the task in this build until no open run references it.")]
    ReferencedTaskRemoved,
    /// The check problem `BUILDER_WITH_PENDING_CHILD_CHANGED`.
    #[code_catalog(
        remedy = "Keep the graph shape until the runs with pending children end, or make the change a new version."
    )]
    BuilderWithPendingChildChanged,
    /// The check problem `APP_DATABASE_OUTBOX_MISSING`.
    #[code_catalog(
        remedy = "Install the outbox table: call `ops.install_outbox` with the name of this app database."
    )]
    AppDatabaseOutboxMissing,
    /// The check problem `APP_DATABASE_OUTBOX_SCHEMA_OLD`.
    #[code_catalog(
        remedy = "Drain the outbox, drop the old table and call `ops.install_outbox` again."
    )]
    AppDatabaseOutboxSchemaOld,
    /// The check problem `APP_DATABASE_OUTBOX_OF_ANOTHER_INSTALLATION`.
    #[code_catalog(
        remedy = "Give this app a schema of its own for the outbox in this app database, and call `ops.install_outbox` again."
    )]
    AppDatabaseOutboxOfAnotherInstallation,
    /// The check problem `CONNECTIONS_ABOVE_SERVER_LIMIT`.
    #[code_catalog(
        remedy = "Lower the pool sizes of the worker profile, or raise `max_connections` of the server."
    )]
    ConnectionsAboveServerLimit,
    /// The check problem `WORKERS_DISAGREE_ON_TASK_MODE`.
    #[code_catalog(
        remedy = "Deploy one execution mode for the task on every worker: finish the rollout."
    )]
    WorkersDisagreeOnTaskMode,
    /// The check problem `WORKERS_DISAGREE_ON_TASK_QUEUE_OR_OPTIONS`.
    #[code_catalog(remedy = "Deploy the same queue and options for the task on every worker.")]
    WorkersDisagreeOnTaskQueueOrOptions,
    /// The check problem `WAITING_WORK_ON_UNSERVED_ROUTE`.
    #[code_catalog(
        remedy = "Start a worker that serves this queue and mode, or move the work to a served queue."
    )]
    WaitingWorkOnUnservedRoute,
    /// The check problem `WORKERS_DISAGREE_ON_CLUSTER_SETTINGS`.
    #[code_catalog(remedy = "Deploy the same cluster settings on every worker.")]
    WorkersDisagreeOnClusterSettings,
    /// The check problem `WORKERS_DISAGREE_ON_SCHEDULES`.
    #[code_catalog(
        remedy = "Deploy the same schedules in this schedule set on every worker: finish the rollout."
    )]
    WorkersDisagreeOnSchedules,
    /// The check problem `RUN_LIMIT_DEFINITION_CONFLICT`.
    #[code_catalog(
        remedy = "Give the changed run limit a new name, or declare the stored values again."
    )]
    RunLimitDefinitionConflict,
    /// The check problem `RUN_LIMIT_LIVE_MAX_OPEN_DIFFERS_FROM_INITIAL`.
    #[code_catalog(
        remedy = "An operator changed `max_open` at run time: set the definition to the live value, or set the live value back."
    )]
    RunLimitLiveMaxOpenDiffersFromInitial,
    /// The check problem `TASK_RUN_LIMIT_CONFLICT`.
    #[code_catalog(
        remedy = "Give the task the run limit that its stored definition names, or bind it to a new limit name."
    )]
    TaskRunLimitConflict,
    /// The check problem `SCHEDULE_NAME_OWNED_BY_DATA`.
    #[code_catalog(
        remedy = "Rename the code schedule: an operator made a data schedule with this name."
    )]
    ScheduleNameOwnedByData,
    /// The check problem `SCHEDULE_NAME_OWNED_BY_OTHER_SET`.
    #[code_catalog(
        remedy = "Rename the schedule, or deploy its old schedule set without it first: another schedule set owns this name."
    )]
    ScheduleNameOwnedByOtherSet,
    /// The check problem `CHILD_PROCESS_EXIT_NOT_SEEN`.
    #[code_catalog(
        remedy = "Check the worker host: a child process was killed and its exit was not seen; restart the worker when it repeats."
    )]
    ChildProcessExitNotSeen,
    /// The check problem `SYNCHRONOUS_REPLICATION_OFF`.
    #[code_catalog(
        remedy = "Set `synchronous_standby_names` and `synchronous_commit` on the server when commits must survive a failover."
    )]
    SynchronousReplicationOff,
    /// The check problem `STATEMENT_TIMEOUT_OFF`.
    #[code_catalog(
        remedy = "Set `statement_timeout` for the role that Perennial connects with: through a transaction pooler Perennial sets no limit of its own."
    )]
    StatementTimeoutOff,
    /// The check problem `POOLED_SESSION_LACKS_PLANNER_SETTINGS`.
    #[code_catalog(
        remedy = "Give the entry of Perennial in `pgbouncer.ini` the `connect_query` that the detail names, or set the four planner settings for a role that only Perennial uses."
    )]
    PooledSessionLacksPlannerSettings,
    /// The check problem `DATABASE_SERVER_IDENTITY_NOT_VERIFIED`.
    #[code_catalog(
        remedy = "Set `sslmode=verify-full` in the URL: with `sslrootcert=system` for a certificate of a public authority, or with `sslrootcert` and the file of your own authority. Or set `channel_binding=require` when the server offers it."
    )]
    DatabaseServerIdentityNotVerified,
    /// The check problem `SERVER_DEFAULT_ISOLATION_NOT_READ_COMMITTED`.
    #[code_catalog(
        remedy = "Set `default_transaction_isolation` to `read committed` for the server, the database or the role, or begin each transaction that you give to `app.transaction` at READ COMMITTED."
    )]
    ServerDefaultIsolationNotReadCommitted,
    /// The check problem `VALUE_COMPRESSION_WITHOUT_LZ4`.
    #[code_catalog(
        remedy = "Use a PostgreSQL server that is built with lz4. If the server has it, give the columns of the Perennial schema the lz4 setting: a restored schema can lack it."
    )]
    ValueCompressionWithoutLz4,
    /// The check problem `IDLE_TRANSACTION_TIMEOUT_OFF`.
    #[code_catalog(
        remedy = "Set `idle_in_transaction_session_timeout` on the server, below the wake-up time limit."
    )]
    IdleTransactionTimeoutOff,
    /// The check problem `SHARED_LOCK_TABLE_SMALL_FOR_BATCHES`.
    #[code_catalog(
        remedy = "Raise `max_locks_per_transaction` of the server, or lower `batches_at_once` of the cluster settings."
    )]
    SharedLockTableSmallForBatches,
    /// The check problem `VALUE_CODEC_CANNOT_DECODE`.
    #[code_catalog(
        remedy = "Make the value codec of this build read the stored values: give the app its codec, keep each old format and key readable, and check that the key service answers. The detail names what the codec did."
    )]
    ValueCodecCannotDecode,
    /// The check problem `TASK_RUNS_WITHOUT_LIVE_WORKER`.
    #[code_catalog(remedy = "Start a worker that registers the task.")]
    TaskRunsWithoutLiveWorker,
    /// The check problem `TASK_RUNS_ALONE`.
    #[code_catalog(
        remedy = "Repair the task and call `app.tasks.share_again`, or declare it `Execution.ISOLATED`. If its runs wait, add `IsolatedProcesses` to the worker."
    )]
    TaskRunsAlone,
    /// The check problem `SCHEDULE_STORED_INPUT_DOES_NOT_FIT`.
    #[code_catalog(
        remedy = "Change the stored input of the schedule (`schedules.change`) to the target's input type, or keep the old input type."
    )]
    ScheduleStoredInputDoesNotFit,
    /// Live check: this build has no graph builder for a workflow version that still has runs whose graph is not built.
    #[code_catalog(
        remedy = "Keep the graph builder in this build until its unbuilt runs are built, or cancel those runs."
    )]
    GraphBuilderRemovedWithUnbuiltRuns,
    /// Live check: an `AppDatabase` is the Perennial database itself; an app database must be a separate database.
    #[code_catalog(
        remedy = "Point the app database at another database than the Perennial database, or remove it from the configuration."
    )]
    AppDatabaseIsEngineDatabase,
    /// Live check: an `AppDatabase` cannot be read, so its outbox cannot be checked.
    #[code_catalog(
        remedy = "Read the detail: it names what failed. Check that the server answers, that the URL and its settings are right, and that the role may read the outbox. After an outage, run the check again."
    )]
    AppDatabaseUnreadable,
    /// Live check: the relay of an app database on a live worker should listen and has no LISTEN now, so it polls: every call is relayed, only later. A finding.
    #[code_catalog(
        remedy = "Check that the app database answers on its LISTEN URL. The worker tries the LISTEN again by itself; its log has the cause."
    )]
    AppDatabaseRelayWithoutListen,
    /// Live check: the server's connection limit cannot be read, so `CONNECTIONS_ABOVE_SERVER_LIMIT` cannot be checked.
    #[code_catalog(
        remedy = "Read the detail: it names what failed. Every role can read `max_connections`, so check that the server answers, and run the check again."
    )]
    ServerConnectionLimitUnreadable,
    /// A finding: a task or a result type of a body drops the outcome of a Perennial call without the explicit discard (Python `ignore(...)`). `check` names the line. `create` does not refuse the app.
    #[code_catalog(
        remedy = "Handle the outcome, or discard it on purpose with `perennial.ignore(...)`."
    )]
    OutcomeDiscardedWithoutIgnore,
    /// A declared error class is final, so the copy of a run cannot subclass it (Python).
    #[code_catalog(remedy = "Remove `@final` from the declared error class.")]
    DeclaredErrorIsFinal,
    /// A blocking task of the shared mode declares a cancel grace; a thread seat cannot be cancelled.
    #[code_catalog(remedy = "Remove the cancel grace: a thread seat cannot be cancelled.")]
    CancelGraceOnBlockingSharedTask,
    /// The worker of the config has no seat for the execution mode of a task of the definitions, and no isolated seat that serves it.
    #[code_catalog(
        remedy = "Add a child process group of the task's mode, or an isolated group, to the worker profile."
    )]
    WorkerHasNoSeatForTaskMode,
    /// The worker of the config disables database steps for a shared group (`database_step_connections` is 0), and a workflow version of the mode of the group runs one.
    #[code_catalog(
        remedy = "Remove `database_step_connections=0` from the group, or give the group 1 connection or more."
    )]
    WorkerHasNoDatabaseStepConnections,
    /// The definitions list a schedule, and the app has a worker and no scheduler: a finding, because another worker can fire the schedules.
    #[code_catalog(
        remedy = "Pass `scheduler=Scheduler()` to the app if this worker must fire these schedules. If another worker fires them, nothing is wrong."
    )]
    WorkerHasNoScheduler,
    /// The time zone of a schedule is not an IANA time zone name in its exact form (1 to 64 bytes, as the tz database spells it).
    #[code_catalog(
        remedy = "Use an IANA time zone name in its exact form, such as `Europe/Istanbul`."
    )]
    TimeZoneUnknown,
    /// The cron expression of a schedule is not a five-field cron expression: a wrong number of fields, an empty term, or a term that is no number, range or step.
    #[code_catalog(
        remedy = "Correct the cron expression; the detail names the term that is wrong."
    )]
    CronExpressionMalformed,
    /// A duration is not a whole number of seconds (the interval of a schedule fires at whole seconds).
    #[code_catalog(remedy = "Give the duration as a whole number of seconds.")]
    DurationNotWholeSeconds,
    /// A join of a graph has no member: a join node with no `waits_for`, or a join (in a `waits_for`, a nested join or `g.end(completes_when=...)`) with an empty member list.
    #[code_catalog(remedy = "Name at least one node in the join.")]
    GraphJoinWithoutMembers,
    /// One level of a join of a graph (a `waits_for` or `g.end(completes_when=...)`) names the same node twice.
    #[code_catalog(remedy = "Name each node once in the join.")]
    GraphJoinMemberRepeated,
    /// `g.end(output=...)` names a node that gives no value (a sleep or a join).
    #[code_catalog(
        remedy = "Name a node that gives a value as the output, not a sleep or a join node."
    )]
    OutputNodeHasNoValue,
    /// A node input reads the value (`node.value()` or `values_of(...)`) of a node that gives no value (a sleep or a join).
    #[code_catalog(
        remedy = "Read the value of a node that gives one; for a sleep or a join node, wait for it with `ended()` instead."
    )]
    NodeValueOfNodeWithoutValue,
    /// A fixed retry policy lists no wait, or a number of waits that is neither 1 nor its number of retries (its attempts minus 1).
    #[code_catalog(remedy = "List one wait, or one wait for each retry (attempts minus 1).")]
    RetryWaitCountMismatch,
    /// A duration in days is not a whole number of days (a window of the cluster settings).
    #[code_catalog(remedy = "Give the window as a whole number of days.")]
    DurationNotWholeDays,
    /// A schedule names an option that its target does not take: an option of the target call (a schedule takes none), or a task-only option (`priority`, `start_within`) on a workflow target.
    #[code_catalog(remedy = "Remove the option: the target of the schedule does not take it.")]
    ScheduleOptionNotForTarget,
    /// A text of a check is not valid UTF-8 (a name, a node id, a worker command); the subject names which text.
    #[code_catalog(remedy = "Give a text that UTF-8 can encode; remove any lone surrogate.")]
    TextNotUtf8,
    /// The configuration lists one app database name twice.
    #[code_catalog(remedy = "List each app database name once.")]
    AppDatabaseNameRepeated,
    /// The configuration has a key that it does not take.
    #[code_catalog(remedy = "Remove the key, or write the name that the configuration has.")]
    ConfigKeyUnknown,
    /// A union of records has two members that a decoder cannot tell apart: one input fits both, and the decoder takes the first member.
    #[code_catalog(
        remedy = "Give the members of the union a required literal field with a different value in each member, or make their required fields differ."
    )]
    RecordUnionMembersOverlap,
    /// A union has two members with one JSON form: a value of one member reads back as another value, because the wire does not say which member wrote it.
    #[code_catalog(
        remedy = "Keep one of the two members, or wrap each member in a record of its own with a required literal field."
    )]
    UnionMembersShareJsonForm,
    /// A code schedule whose input lacks its target's `InputField` run limit key field, or holds a value that is not a canonical key text (or is not a strict JSON object).
    #[code_catalog(
        remedy = "Give the schedule input the key field of the target's run limit, with a canonical key text."
    )]
    ScheduleLimitKeyInvalid,
    /// A durable body or a graph builder has an unnameable step, child or node target, an unreadable body, or passes its context or its builder on, or a durable body observes another run, without declaring the possible targets in `other_targets`.
    #[code_catalog(
        remedy = "Name each step, child or node target directly at its call site, or list every possible target in `other_targets`. List there also the definition of every run that the body observes."
    )]
    WaitTargetsNotDeclared,
    /// A name has a character, or a first character, that its form does not allow (a worker name, the name of an app database).
    #[code_catalog(
        remedy = "Change the name to the allowed form; the detail states the rule that it breaks."
    )]
    NameTextInvalid,
    /// A shared task names what it does at a stop request (`on_stop_request`): only an isolated task has the choice.
    #[code_catalog(remedy = "Remove `on_stop_request`, or run the task isolated.")]
    OnStopRequestOnSharedTask,
    /// The data of a declared error has a member with a name that every declared error uses: the fact that holds its code (`kind` in the TypeScript client, `code` in the Python client) or the method `passed_up` in the Python client. The member would replace it.
    #[code_catalog(
        remedy = "Rename the member that the detail names: its name belongs to a member that every declared error has."
    )]
    ErrorDataMemberReserved,
    /// A node of a graph waits for the end of another node (`ended()`), and `completes_when` needs that other node to complete: when it does not complete, the run ends and the waiting node never runs.
    #[code_catalog(
        remedy = "Wait for the node itself instead of its `ended()`, or use its `ended()` in `completes_when` too, with an output node that does not need it."
    )]
    EndedNodeRequiredByEndJoin,
    /// A body or a graph builder declares `other_targets` and has a call whose step, child or node target the check cannot name: a finding that names the call, because a missing entry of `other_targets` quarantines the run.
    #[code_catalog(
        remedy = "Name the target directly at its call, or make sure that `other_targets` lists every target that this call can have."
    )]
    WaitTargetNotNamed,
    /// A task leaves a stop request to its body (`LEAVE_TO_BODY`), and the check finds no `stop_request` call in the body: a finding, because such a body runs to its end after a cancel.
    #[code_catalog(
        remedy = "Call `stop_request` of the attempt in the loop of the body and end when it gives a request, or use `KILL_AFTER_GRACE`."
    )]
    StopRequestNotRead,
    /// The check problem `WAIT_MEMBER_NAME_REPEATED`.
    #[code_catalog(remedy = "Give each member of the wait a name of its own.")]
    WaitMemberNameRepeated,
    /// The check problem `WAIT_MEMBER_NAME_NOT_LITERAL`.
    #[code_catalog(remedy = "Write the name of the member as a text in the call.")]
    WaitMemberNameNotLiteral,
    /// The check problem `WAIT_MEMBER_NAME_EMPTY`.
    #[code_catalog(remedy = "Write a text that says which member this is.")]
    WaitMemberNameEmpty,
    /// The check problem `WAIT_MEMBER_NAME_NOT_IDENTIFIER`.
    #[code_catalog(
        remedy = "Write a name of ASCII letters, digits and `_` that does not start with a digit and is not `_` alone."
    )]
    WaitMemberNameNotIdentifier,
    /// The check problem `WAIT_MEMBER_COUNT_ABOVE_MAXIMUM`.
    #[code_catalog(
        remedy = "Wait for at most 8 named members, or pass a list to `wait_first_list`."
    )]
    WaitMemberCountAboveMaximum,
    /// The check problem `WAIT_MEMBER_LIST_NOT_LITERAL`.
    #[code_catalog(
        remedy = "Write each member in the call, or pass the list to `wait_first_list`."
    )]
    WaitMemberListNotLiteral,
    /// The check problem `HELD_CALLS_REFUSED`.
    #[code_catalog(
        remedy = "Read the code of each refusal in the feed (`HeldCallRefusedEvent`) or with the answer of the call; a deploy or invalid call code needs a repair of the deployment or of the call."
    )]
    HeldCallsRefused,
}
