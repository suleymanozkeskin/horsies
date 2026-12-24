// The events of the history of a workflow run. The core test
// `web::page_contract_tests` writes this file from the event contract; do not
// edit it. Run that test with HORSIES_UPDATE_PAGE_CONTRACT=1 to write it again.

export type WorkflowRunNotice =
  | { type: 'Started'; run: string; workflow_name: string; workflow_version: number; origin: OriginNotice }
  | { type: 'SignalAccepted'; run: string; signal: string; delivery: SignalDeliveryNotice }
  | { type: 'EndRequested'; run: string; window_ends_at: string; reason: EndRequestReasonNotice }
  | { type: 'SignalConsumed'; run: string; signal: string; signal_seq: number; step: number }
  | { type: 'WakeUpEnded'; run: string; generation: number; began_at: string; ended_at: string; worker_id: number; steps_recorded: number; ended_how: 'SUSPENDED' | 'RE_ARMED' | 'YIELDED' | 'WORKFLOW_RUN_ENDED' | 'QUARANTINED_WORKFLOW_RUN' | 'NEW_SEGMENT' | 'WORKER_SHUTDOWN_DRAIN_BOUND' | 'CRASHED_ALONE_IN_FRESH_CHILD_PROCESS' | 'TIME_LIMIT_ALONE_IN_OWN_CODE' | 'WORKER_LOST' | 'LOST_WITH_SHARED_CHILD_PROCESS' | 'KILLED_AS_NEIGHBOUR_OF_BLOCKED_LOOP' | 'BLOCKED_SHARED_EVENT_LOOP' | 'STUCK_CHILD_KILLED' | 'END_NOT_RECORDED' | 'LOST_IN_REUSED_CHILD_PROCESS' | 'TIME_LIMIT_ON_SHARED_SEAT' | 'TIME_LIMIT_IN_DATABASE_CALL' | 'KILLED_AS_NEIGHBOUR_OF_STUCK_OCCUPANT' | 'SEAT_OCCUPANT_LEASE_EXPIRED' | 'SEAT_DEFECT' | 'DATABASE_CALL_FAILED'; exit_kind: OptionalExitKind; exit_value: OptionalCount }
  | { type: 'Ended'; run: string; event_seq: number; end: 'COMPLETED' | 'FAILED' | 'CANCELLED' | 'DEADLINE_PASSED'; cause: WorkflowEndCauseNotice; command: CommandNotice; reason: OptionalReason }
  | { type: 'StateChanged'; run: string; event_seq: number; cause: 'PAUSED_BY_OPERATOR' | 'ENDING_BY_END_WINDOW_WHILE_QUEUE_PAUSED' | 'PAUSED_BY_PARENT' | 'RESUMED_BY_OPERATOR' | 'RESUMED_BY_PARENT' | 'UNBLOCKED_BY_RUN' | 'UNBLOCKED_BY_OPERATOR' | 'ENDING_BY_RETURN' | 'ENDING_BY_OPERATOR_FAIL' | 'ENDING_BY_OPERATOR_CANCEL' | 'ENDING_BY_PARENT_CANCEL' | 'RESUMED_BY_RUN' | 'ENDING_BY_DEADLINE' | 'PAUSED_BY_RUN' | 'ENDING_BY_RUN_FAIL' | 'ENDING_BY_RUN_CANCEL' | 'ENDING_BY_DEADLINE_WHILE_QUEUE_PAUSED' | 'ENDED' | 'ENDING_BY_END_WINDOW' | 'ENDING_BY_CODE_AFTER_END_REQUEST' | 'ENDING_BY_DEADLINE_WAITING_FOR_LIMIT_PLACE' | 'ENDING_BY_END_WINDOW_WAITING_FOR_LIMIT_PLACE' | 'REFUSED_BY_RUN_LIMIT' | 'QUARANTINE_LIFTED_BY_OPERATOR_CANCEL' | 'QUARANTINE_LIFTED_BY_RUN_CANCEL'; state: 'ACTIVE' | 'PAUSED' | 'QUARANTINED' | 'QUARANTINED_WHILE_PAUSED' | 'ENDING' | 'QUARANTINED_WHILE_ENDING' | 'ENDED'; command: CommandNotice; reason: OptionalReason }
  | { type: 'Quarantined'; run: string; quarantine_seq: number; reason: 'WORKFLOW_CODE_RAISED' | 'JOURNAL_MISMATCH' | 'STEP_INPUT_CHANGED' | 'WAKE_UP_CRASH_LIMIT_REACHED' | 'STEP_NOT_IN_DEFINITIONS' | 'SENT_RUN_NOT_IN_DEFINITIONS' | 'OBSERVED_RUN_NOT_IN_DEFINITIONS' | 'SEGMENT_FULL' | 'RECORD_UNREADABLE' | 'GRAPH_BUILD_REFUSED' | 'WAKE_UP_END_NOT_RECORDED' | 'END_HOOK_TARGET_NOT_IN_DEFINITIONS' | 'NEW_SEGMENT_VERSION_NOT_REGISTERED' | 'DURABLE_SUSPEND_SWALLOWED' | 'STEP_START_DEPLOYMENT_PROBLEM' | 'DATABASE_STATEMENT_REFUSED' | 'NEW_SEGMENT_DROPS_BUFFERED_SIGNAL' | 'NEW_SEGMENT_CHANGES_RUN_LIMIT'; since: string }
  | { type: 'CommandApplied'; run: string; event_seq: number; action: 'PAUSE' | 'RESUME' | 'UNBLOCK' | 'FAIL' | 'CANCEL' | 'REQUEST_END' | 'MOVE_TO_VERSION'; command: CommandNotice; reason: OptionalReason }
  | { type: 'EndHookNotStarted'; run: string; step: OptionalStep; hook: number; cause: HookNotStartedNotice }
  | { type: 'StepRecorded'; run: string; event_seq: number; step: number; kind: StepKindNotice; state: StepStateNotice }
  | { type: 'ChildStepReleased'; run: string; event_seq: number; step: number; child: string }
  | { type: 'SignalNotConsumedAtEnd'; run: string; event_seq: number; signal: string }
  | { type: 'DuplicateInboxItemDropped'; run: string; item_kind: InboxItemNotice }
  | { type: 'VersionMoved'; run: string; event_seq: number; version: number }
  | { type: 'VersionMoveRefused'; run: string; event_seq: number; version: number; detail: string };

export type CommandNotice =
  | { type: 'NoCommand' }
  | { type: 'Command'; command_id: string; issued_by: CommandIssuerNotice };

export type CommandIssuerNotice =
  | { type: 'Operator' }
  | { type: 'TaskRun'; task_run: string }
  | { type: 'DurableRun'; workflow_run: string; step: number };

export type EndRequestReasonNotice =
  | { type: 'Given'; value: string }
  | { type: 'Erased' };

export type HookNotStartedNotice =
  | 'DEPTH_LIMIT_REACHED'
  | 'RUN_LIMIT_FULL'
  | 'TARGET_IS_NOT_A_QUEUED_TASK';

export type InboxItemNotice =
  | 'STEP_ENDED'
  | 'SIGNAL_ARRIVED'
  | 'CHILD_ENDED'
  | 'COMMAND'
  | 'OTHER_RUN_CHANGED'
  | 'REPLY_ARRIVED';

export type OptionalCount =
  | { type: 'Absent' }
  | { type: 'Present'; value: number };

export type OptionalExitKind =
  | { type: 'Absent' }
  | { type: 'Present'; value: 'OS_SIGNAL' | 'CORE_STOPPED' | 'EXIT_CODE' | 'PROTOCOL_VIOLATION' | 'NOT_SEEN' };

export type OptionalReason =
  | { type: 'Absent' }
  | { type: 'Present'; value: string };

export type OptionalStep =
  | { type: 'Absent' }
  | { type: 'Present'; value: number };

export type OriginNotice =
  | { type: 'SentByCaller' }
  | { type: 'ScheduledFire'; schedule: string; fire_time: string }
  | { type: 'SentByRun'; run: RunRefNotice; step: OptionalStep }
  | { type: 'RerunOf'; source: RunRefNotice }
  | { type: 'EndHookOf'; run: string; step: OptionalStep };

export type RunRefNotice =
  | { type: 'Task'; id: string }
  | { type: 'Workflow'; id: string };

export type SignalDeliveryNotice =
  | 'DELIVERED'
  | 'BUFFERED';

export type StepKindNotice =
  | 'QUEUED_TASK'
  | 'INLINE_TASK'
  | 'DATABASE_TASK'
  | 'CHILD_WORKFLOW'
  | 'SLEEP'
  | 'SIGNAL_WAIT'
  | 'RECORDED_COMMAND'
  | 'PUBLISHED_VALUE'
  | 'RECORDED_VALUE'
  | 'SIGNAL_REPLY'
  | 'RECORDED_READ'
  | 'SIGNAL_OR_START'
  | 'WAIT_FOR_FIRST'
  | 'WAIT_FOR_ALL'
  | 'STOP_STEPS'
  | 'SIGNAL'
  | 'JOIN'
  | 'SEND'
  | 'START';

export type StepStateNotice =
  | 'PENDING'
  | 'READY'
  | 'STARTED'
  | 'SUCCEEDED'
  | 'FAILED'
  | 'SKIPPED'
  | 'CANCELLED'
  | 'RELEASED';

export type WorkflowEndCauseNotice =
  | { type: 'NoCause' }
  | { type: 'BuiltIn'; code: 'UNHANDLED_EXCEPTION' | 'RETURN_TYPE_MISMATCH' | 'RETURN_NOT_A_TASK_RESULT' | 'STORED_INPUT_UNREADABLE' | 'TASK_RUN_RECORD_UNREADABLE' | 'RESULT_TOO_LARGE' | 'TASK_TIMEOUT' | 'TASK_STUCK' | 'INLINE_STEP_STOPPED_BY_WAKE_UP_TIME_LIMIT' | 'INLINE_STEP_STOPPED_BY_DATABASE_FAILURE' | 'STEP_TRANSACTION_ABORTED' | 'ATTEMPT_CRASHED_ITS_CHILD_PROCESS' | 'ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS' | 'ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED' | 'ATTEMPT_LOST_WITH_WORKER' | 'ATTEMPT_LOST_AT_WORKER_SHUTDOWN' | 'ATTEMPT_LOST_SEAT_LEASE_EXPIRED' | 'ATTEMPT_LOST_SEAT_DEFECT' | 'NEIGHBOUR_BLOCKED_LOOP' | 'NEIGHBOUR_STUCK' | 'TASK_BLOCKED_EVENT_LOOP' | 'STEP_INPUT_REFUSED' | 'RUN_LIMIT_FULL' | 'CHILD_DEPTH_LIMIT_REACHED' | 'SIGNAL_WAIT_TIMED_OUT' | 'UNHANDLED_FAILED_OUTCOME' | 'FAILED_OUTCOME_RETURNED' | 'UNHANDLED_MAYBE_OUTCOME' | 'TASK_EXCEPTION' | 'WORKER_CRASHED' | 'DATABASE_ERROR' | 'WORKER_RESOLUTION_ERROR' | 'WORKER_SERIALIZATION_ERROR' | 'RESULT_DESERIALIZATION_ERROR' | 'RUN_ENQUEUE_FAILED' | 'CHILD_GRAPH_LOAD_FAILED' | 'RUN_RECOVERY_LIMIT_REACHED' | 'CHILD_GRAPH_DEPTH_LIMIT_REACHED' | 'TASK_BLOCKED_LOOP' | 'RUN_START_INCOMPLETE' | 'START_REFUSED' | 'GRAPH_CONTEXT_MISSING_ID' | 'NODE_NOT_IN_CONTEXT' | 'NO_TYPE_AVAILABLE' | 'WAIT_TIMEOUT' | 'TASK_NOT_FOUND' | 'RUN_NOT_FOUND' | 'NODE_NOT_FOUND' | 'RESULT_NOT_AVAILABLE' | 'RESULT_NOT_READY' | 'ASYNC_CONTEXT' | 'INVALID_INPUT' | 'WAIT_INSIDE_TASK' | 'UNKNOWN_CUSTOM_CODE' | 'TASK_CANCELLED' | 'TASK_EXPIRED' | 'RUN_EXPIRED' | 'RUN_FAILED' | 'RUN_CANCELLED' | 'CHILD_RUN_FAILED' | 'RUN_SUCCESS_CASE_NOT_MET' | 'RUN_OUTPUT_SKIPPED' | 'VALUE_TOO_LARGE_TO_RECORD' | 'VALUE_TOO_LARGE_TO_PUBLISH' }
  | { type: 'DeclaredError'; code: string }
  | { type: 'WorkflowFailure'; cause: 'FAILED_BY_OPERATOR' | 'FAILED_BY_RUN' | 'END_JOIN_NOT_MET' }
  | { type: 'Cancel'; cause: 'TASK_RUN_CANCELLED_BY_OPERATOR' | 'CANCELLED_BY_WORKFLOW_ENDING' | 'STOPPED_BY_WORKFLOW_CODE' | 'CANCELLED_BY_OPERATOR' | 'CANCELLED_BY_RUN' | 'CANCELLED_BY_PARENT' | 'END_REQUEST_ACCEPTED_BY_CODE' | 'END_WINDOW_PASSED' | 'END_WINDOW_PASSED_WAITING_FOR_LIMIT_PLACE' | 'END_WINDOW_PASSED_WHILE_QUEUE_PAUSED' | 'REFUSED_BY_RUN_LIMIT' }
  | { type: 'Deadline'; cause: 'DEADLINE_PASSED_BEFORE_ATTEMPT' | 'DEADLINE_PASSED_WAITING_FOR_LIMIT_PLACE' | 'DEADLINE_PASSED_WHILE_QUEUE_PAUSED' | 'WORKFLOW_RUN_DEADLINE_PASSED' | 'WORKFLOW_RUN_DEADLINE_PASSED_WAITING_FOR_LIMIT_PLACE' | 'WORKFLOW_RUN_DEADLINE_PASSED_WHILE_QUEUE_PAUSED' };
