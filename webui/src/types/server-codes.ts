// The closed code lists of the web JSON. The core test
// `web::page_contract_tests` writes this file; do not edit it. Run that test
// with HORSIES_UPDATE_PAGE_CONTRACT=1 to write it again.

export const TASK_RUN_STATES = [
  'WAITING',
  'WAITS_FOR_WORKFLOW_RUN',
  'CLAIMED',
  'RUNNING',
  'CANCELLING',
  'ENDED',
] as const;
export type TaskRunState = (typeof TASK_RUN_STATES)[number];

export const TASK_RUN_ORIGINS = [
  'SEND',
  'SCHEDULE_FIRE',
  'RERUN',
  'WORKFLOW_STEP',
  'STEP_HOOK',
  'RUN_HOOK',
  'SENT_BY_DURABLE_FUNCTION',
  'SENT_BY_TASK_RUN',
] as const;
export type TaskRunOrigin = (typeof TASK_RUN_ORIGINS)[number];

export const ATTEMPT_QUEUE_STATES = [
  'WAITING',
  'CLAIMED',
  'BEGUN',
  'PARKED',
  'STOP_REQUESTED',
  'WAITS_FOR_LIMIT_PLACE',
  'ARRIVES_WHEN_DUE',
] as const;
export type AttemptQueueState = (typeof ATTEMPT_QUEUE_STATES)[number];

export const RUN_END_KINDS = [
  'COMPLETED',
  'FAILED',
  'CANCELLED',
  'DEADLINE_PASSED',
] as const;
export type RunEndKind = (typeof RUN_END_KINDS)[number];

export const ATTEMPT_ENDED_BY = [
  'WORKER',
  'RECOVERY',
  'TASK_RUN_CANCEL',
  'WORKFLOW_RUN_ENDING',
  'DEADLINE_EXPIRY',
  'STOPPED_BY_WORKFLOW_CODE',
  'TASK_RUN_CANCEL_BY_RUN',
  'REFUSED_BY_RUN_LIMIT',
  'TASK_RUN_RECORD_UNREADABLE',
] as const;
export type AttemptEndedBy = (typeof ATTEMPT_ENDED_BY)[number];

export const LIMIT_PLACES = [
  'NO_RUN_LIMIT',
  'HOLDS_PLACE',
  'WAITS_FOR_PLACE',
  'ARRIVES_WHEN_DUE',
  'PLACE_RELEASED',
] as const;
export type LimitPlace = (typeof LIMIT_PLACES)[number];

export const WORKFLOW_RUN_STATES = [
  'ACTIVE',
  'PAUSED',
  'QUARANTINED',
  'ENDING',
  'QUARANTINED_WHILE_ENDING',
  'QUARANTINED_WHILE_PAUSED',
  'COMPLETED',
  'FAILED',
  'CANCELLED',
  'EXPIRED',
] as const;
export type WorkflowRunState = (typeof WORKFLOW_RUN_STATES)[number];

export const WORKFLOW_RUN_STATE_CODES = [
  'ACTIVE',
  'PAUSED',
  'QUARANTINED',
  'QUARANTINED_WHILE_PAUSED',
  'ENDING',
  'QUARANTINED_WHILE_ENDING',
  'ENDED',
] as const;
export type WorkflowRunStateCode = (typeof WORKFLOW_RUN_STATE_CODES)[number];

export const WORKFLOW_ORIGINS = [
  'CALLER_START',
  'SCHEDULE_FIRE',
  'CHILD_START',
  'RERUN',
  'DURABLE_START',
  'END_HOOK',
  'STARTED_BY_TASK_RUN',
] as const;
export type WorkflowOrigin = (typeof WORKFLOW_ORIGINS)[number];

export const WORKFLOW_COMMANDS = [
  'PAUSE',
  'RESUME',
  'UNBLOCK',
  'FAIL',
  'CANCEL',
  'REQUEST_END',
  'MOVE_TO_VERSION',
] as const;
export type WorkflowCommand = (typeof WORKFLOW_COMMANDS)[number];

export const PAUSE_REASONS = [
  'OPERATOR',
  'RUN',
  'PARENT',
] as const;
export type PauseReason = (typeof PAUSE_REASONS)[number];

export const QUARANTINE_REASONS = [
  'WORKFLOW_CODE_RAISED',
  'JOURNAL_MISMATCH',
  'STEP_INPUT_CHANGED',
  'WAKE_UP_CRASH_LIMIT_REACHED',
  'STEP_NOT_IN_DEFINITIONS',
  'SENT_RUN_NOT_IN_DEFINITIONS',
  'OBSERVED_RUN_NOT_IN_DEFINITIONS',
  'SEGMENT_FULL',
  'RECORD_UNREADABLE',
  'GRAPH_BUILD_REFUSED',
  'WAKE_UP_END_NOT_RECORDED',
  'END_HOOK_TARGET_NOT_IN_DEFINITIONS',
  'NEW_SEGMENT_VERSION_NOT_REGISTERED',
  'DURABLE_SUSPEND_SWALLOWED',
  'STEP_START_DEPLOYMENT_PROBLEM',
  'DATABASE_STATEMENT_REFUSED',
  'NEW_SEGMENT_DROPS_BUFFERED_SIGNAL',
  'NEW_SEGMENT_CHANGES_RUN_LIMIT',
] as const;
export type QuarantineReason = (typeof QUARANTINE_REASONS)[number];

export const GRAPH_BUILD_STAGES = [
  'BUILT',
  'AWAITING_BUILD',
] as const;
export type GraphBuildStage = (typeof GRAPH_BUILD_STAGES)[number];

export const RUNNING_STEPS = [
  'LET_RUNNING_STEPS_FINISH',
  'STOP_RUNNING_STEPS',
] as const;
export type RunningSteps = (typeof RUNNING_STEPS)[number];

export const STEP_KINDS = [
  'QUEUED_TASK',
  'INLINE_TASK',
  'DATABASE_TASK',
  'CHILD_WORKFLOW',
  'SLEEP',
  'SIGNAL_WAIT',
  'RECORDED_COMMAND',
  'PUBLISHED_VALUE',
  'RECORDED_VALUE',
  'SIGNAL_REPLY',
  'RECORDED_READ',
  'SIGNAL_OR_START',
  'WAIT_FOR_FIRST',
  'WAIT_FOR_ALL',
  'STOP_STEPS',
  'SIGNAL',
  'JOIN',
  'SEND',
  'START',
] as const;
export type StepKind = (typeof STEP_KINDS)[number];

export const STEP_STATES = [
  'PENDING',
  'READY',
  'STARTED',
  'SUCCEEDED',
  'FAILED',
  'SKIPPED',
  'CANCELLED',
  'KEPT_RUNNING',
] as const;
export type StepState = (typeof STEP_STATES)[number];

export const WAKE_UP_QUEUE_STATES = [
  'WAITING',
  'CLAIMED',
  'WAITS_FOR_LIMIT_PLACE',
  'ARRIVES_WHEN_DUE',
] as const;
export type WakeUpQueueState = (typeof WAKE_UP_QUEUE_STATES)[number];

export const WAKE_UP_ENDS = [
  'SUSPENDED',
  'RE_ARMED',
  'YIELDED',
  'WORKFLOW_RUN_ENDED',
  'QUARANTINED_WORKFLOW_RUN',
  'NEW_SEGMENT',
  'WORKER_SHUTDOWN_DRAIN_BOUND',
  'CRASHED_ALONE_IN_FRESH_CHILD_PROCESS',
  'TIME_LIMIT_ALONE_IN_OWN_CODE',
  'WORKER_LOST',
  'LOST_WITH_SHARED_CHILD_PROCESS',
  'KILLED_AS_NEIGHBOUR_OF_BLOCKED_LOOP',
  'BLOCKED_SHARED_EVENT_LOOP',
  'STUCK_CHILD_KILLED',
  'END_NOT_RECORDED',
  'LOST_IN_REUSED_CHILD_PROCESS',
  'TIME_LIMIT_ON_SHARED_SEAT',
  'TIME_LIMIT_IN_DATABASE_CALL',
  'KILLED_AS_NEIGHBOUR_OF_STUCK_OCCUPANT',
  'SEAT_OCCUPANT_LEASE_EXPIRED',
  'SEAT_DEFECT',
  'DATABASE_CALL_FAILED',
] as const;
export type WakeUpEnd = (typeof WAKE_UP_ENDS)[number];

export const SIGNAL_DELIVERIES = [
  'DELIVERED',
  'BUFFERED',
] as const;
export type SignalDelivery = (typeof SIGNAL_DELIVERIES)[number];

export const HOOK_NOT_STARTED_CAUSES = [
  'DEPTH_LIMIT_REACHED',
  'RUN_LIMIT_FULL',
  'TARGET_IS_NOT_A_QUEUED_TASK',
] as const;
export type HookNotStartedCause = (typeof HOOK_NOT_STARTED_CAUSES)[number];

export const BLAMED_WAKE_UP_ENDS = [
  'CRASHED_ALONE_IN_FRESH_CHILD_PROCESS',
  'TIME_LIMIT_ALONE_IN_OWN_CODE',
  'BLOCKED_SHARED_EVENT_LOOP',
  'STUCK_CHILD_KILLED',
] as const;
export type BlamedWakeUpEnd = (typeof BLAMED_WAKE_UP_ENDS)[number];

export const CHILD_EXIT_KINDS = [
  'OS_SIGNAL',
  'CORE_STOPPED',
  'EXIT_CODE',
  'PROTOCOL_VIOLATION',
  'NOT_SEEN',
] as const;
export type ChildExitKind = (typeof CHILD_EXIT_KINDS)[number];

export const EXECUTION_MODES = [
  'ISOLATED',
  'SHARED_ASYNC',
  'SHARED_THREAD',
] as const;
export type ExecutionMode = (typeof EXECUTION_MODES)[number];

export const CHILD_STATES = [
  'SERVING',
  'CLOSING',
  'DRAINING',
  'KILLED',
] as const;
export type ChildState = (typeof CHILD_STATES)[number];

export const TELEMETRY_STATES = [
  'OFF',
  'BINDING',
  'SERVING',
  'DOWN',
] as const;
export type TelemetryState = (typeof TELEMETRY_STATES)[number];

export const LOAD_WINDOWS = [
  'HOUR',
  'DAY',
  'WEEK',
] as const;
export type LoadWindow = (typeof LOAD_WINDOWS)[number];

export const SCHEMA_STATES = [
  'MATCH',
  'ABSENT',
  'LEDGER_EMPTY',
  'NEWER',
  'OLDER',
] as const;
export type SchemaState = (typeof SCHEMA_STATES)[number];

export const ACTION_SWITCHES = [
  'ENABLED',
  'DISABLED',
] as const;
export type ActionSwitch = (typeof ACTION_SWITCHES)[number];

export const ACTIONS_DISABLED_REASONS = [
  'DEPLOYMENT_SWITCH',
  'SCHEMA_INCOMPATIBLE',
] as const;
export type ActionsDisabledReason = (typeof ACTIONS_DISABLED_REASONS)[number];

export const FEED_EVENT_KINDS = [
  'TASK_RUN_SENT',
  'TASK_RUN_ENDED',
  'ATTEMPT_SUPERSEDED',
  'WORKFLOW_RUN_STARTED',
  'SIGNAL_RECEIVED',
  'WAKE_UP_ENDED',
  'WORKFLOW_RUN_EVENT',
  'CHILD_PROCESS_INCIDENT',
  'SCHEDULE_FIRE_REFUSED',
  'HELD_CALL_REFUSED',
] as const;
export type FeedEventKind = (typeof FEED_EVENT_KINDS)[number];

export const API_CODES = [
  'NOT_AUTHORIZED',
  'INTENT_HEADER_MISSING',
  'INVALID_INPUT',
  'QUERY_VALUE_NOT_ACCEPTED',
  'ROUTE_NOT_FOUND',
  'RUN_NOT_FOUND',
  'RUN_DROPPED_BY_RETENTION',
  'RUN_NOT_FOUND_MAY_STILL_COMMIT',
  'RUN_LIMIT_HAS_NO_KEY_FIELD',
  'RUN_LIMIT_NOT_KEYED_BY_CREATING_RUN',
  'WORKER_NOT_FOUND',
  'QUEUE_NOT_REGISTERED',
  'SCHEDULE_NOT_REGISTERED',
  'RUN_LIMIT_NOT_REGISTERED',
  'SCHEDULE_WAS_REMOVED',
  'ID_RANGE_NOT_OPEN',
  'NOT_QUARANTINED',
  'QUARANTINE_NOT_CURRENT',
  'COMMAND_ON_OWN_RUN',
  'VERSION_MOVE_OF_GRAPH_RUN',
  'WORKFLOW_VERSION_NOT_REGISTERED',
  'WAKE_UP_ROUTE_NOT_REGISTERED',
  'VERSION_MOVE_CHANGES_RUN_LIMIT',
  'VERSION_MOVE_DROPS_BUFFERED_SIGNAL',
  'RUN_ALREADY_ENDED',
  'COMMAND_NOT_ALLOWED_IN_STATE',
  'CANCEL_REFUSED_TASK_RUNNING',
  'COMMAND_ID_REUSED',
  'OUTCOME_UNKNOWABLE',
  'TASK_RUN_IS_STEP_OF_WORKFLOW_RUN',
  'DATABASE_SCHEMA_OBJECT_MISSING',
  'DATABASE_SCHEMA_NOT_OWN_CHAIN',
  'DATABASE_SCHEMA_NEWER_THAN_CLIENT',
  'DATABASE_SCHEMA_OLDER_THAN_CLIENT',
  'SCHEMA_MIGRATION_BLOCKED_BY_OLDER_WORKERS',
  'DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT',
  'DATABASE_OF_OTHER_CLIENT_FAMILY',
  'DATABASE_SCHEMA_ROW_UNREADABLE',
  'DATABASE_UNAVAILABLE',
  'LOST_REPLY',
  'READ_FAILED',
  'STORED_ROW_REFUSED',
  'ASSETS_MISSING',
  'REQUEST_BODY_TOO_LARGE',
  'WORKER_ALREADY_DECLARED_DEAD',
  'FEED_POSITION_AHEAD_OF_READER',
  'FEED_GAP',
  'STREAM_LIMIT_REACHED',
  'UNEXPECTED_REFUSAL',
] as const;
export type ApiCode = (typeof API_CODES)[number];
