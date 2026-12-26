// The JSON of the web routes. One type per view of the server (`core/src/web`).
// The closed codes come from `server-codes.ts`, which the core writes, and the
// core also writes one example of each view to `test/server-views.ts`: a field
// or a variant that these types do not hold fails the type check there. Times
// are UTC instants as text. A stored value is a size or an erasure; the one
// value that a view shows is a published value.

import type { WorkflowRunNotice } from './history-events';
import type {
  ActionsDisabledReason,
  ActionSwitch,
  AttemptEndedBy,
  AttemptQueueState,
  ChildExitKind,
  ChildState,
  ExecutionMode,
  FeedEventKind,
  GraphBuildStage,
  HookNotStartedCause,
  ApiCode,
  LimitPlace,
  LoadWindow,
  PauseReason,
  QuarantineReason,
  RunEndKind,
  RunningSteps,
  SchemaState,
  SignalDelivery,
  StepKind,
  StepState,
  TaskRunOrigin,
  TaskRunState,
  TelemetryState,
  WakeUpEnd,
  WakeUpQueueState,
  WorkflowCommand,
  WorkflowOrigin,
  WorkflowRunState,
  WorkflowRunStateCode,
} from '@/types/server-codes';

export type * from '@/types/server-codes';

export type Instant = string;

export interface Meta {
  horsies_version: string;
  base_path: string;
  actions: ActionSwitch;
  can_act: boolean;
  schema: {
    state: SchemaState;
    version: number | null;
    expected_version: number;
  };
  actions_disabled_reason: ActionsDisabledReason | null;
  trace_link_template: string | null;
  /** The commands that the handler serves. */
  commands: string[];
}

export interface Page<T> {
  entries: T[];
  next_cursor: string | null;
  has_more: boolean;
}

export type ValueView = { kind: 'stored'; bytes: number } | { kind: 'erased' };

/** Where a task run is, or how it ended. */
export type RunStatus =
  | 'WAITING'
  | 'WAITS_FOR_PLACE'
  | 'WAITS_FOR_WORKFLOW_RUN'
  | 'CLAIMED'
  | 'RUNNING'
  | 'CANCELLING'
  | 'COMPLETED'
  | 'FAILED'
  | 'CANCELLED'
  | 'DEADLINE_PASSED';

/** `DECLARED`: a code of the app. The others are codes of horsies. */
export type ErrorFamily =
  | 'DECLARED'
  | 'OPERATIONAL'
  | 'CONTRACT'
  | 'OUTCOME'
  | 'OTHER';

export interface StatusCount {
  status: RunStatus;
  count: number;
}

/** The counts of the runs that share a task, a queue or a worker. */
export interface RunGroup {
  name: string;
  counts: StatusCount[];
}

/** The ends in one part of the time of the window. */
export interface EndsPart {
  from: Instant;
  completed: number;
  failed: number;
  cancelled: number;
  deadline_passed: number;
}

/** The runs that a summary is about. */
export type RecentWindow =
  | { kind: 'EMPTY' }
  | {
      kind: 'NEWEST';
      runs: number;
      /** The window holds as many runs as it can: older runs can exist. */
      full: boolean;
      oldest_sent_at: Instant;
      as_of: Instant;
    };

/** The newest task runs. Each group of counts leaves its own filter out. */
export interface RecentTasks {
  window: RecentWindow;
  statuses: StatusCount[];
  errors: { code: string; family: ErrorFamily; count: number }[];
  tasks: RunGroup[];
  queues: RunGroup[];
  workers: RunGroup[];
  ends: EndsPart[];
  /** The runs that every filter takes. */
  matching: number;
  entries: TaskEntry[];
}

/** One part of the fleet reading. A part that fails fails alone. */
export type Part<T> = { kind: 'READ'; value: T } | { kind: 'FAILED' };

/** The unclaimed tasks or wake-ups of one class. */
export interface WaitingCount {
  queue: string;
  execution: ExecutionMode;
  count: number;
  /** Whether more wait than `count`: the read stops there. */
  capped: boolean;
}

export interface OldestWaiting {
  queue: string;
  execution: ExecutionMode;
  age_ms: number;
}

/** Live task runs that no worker can claim now. */
export interface HeldTasks {
  queue: string;
  execution: ExecutionMode;
  state:
    /** They wait for their start time. */
    | 'NOT_CLAIMABLE_YET'
    | 'WAITS_FOR_LIMIT_PLACE'
    | 'WAITS_FOR_WORKFLOW_RUN'
    | 'CLAIMED'
    | 'RUNNING'
    | 'CANCELLING';
  count: number;
}

export interface WakeUpCount {
  queue: string;
  execution: ExecutionMode;
  count: number;
}

/** A cap on the claimed and running work, over all workers. After it was
 *  lowered, more can be in use than its limit. */
export interface CapUse {
  limit: number;
  in_use: number;
}

export type ClassCoverage =
  | { kind: 'served'; workers: number; capacity: number }
  | { kind: 'no_capacity'; workers: number }
  | { kind: 'unserved' };

export interface FleetCoverage {
  checked_at: Instant;
  live_workers: number;
  classes: { queue: string; execution: ExecutionMode; coverage: ClassCoverage }[];
}

/** The due work of the last minutes, that the web server counts at each
 *  interval. A young web server has fewer points than its window. */
export interface DueHistory {
  window_ms: number;
  interval_ms: number;
  /** The oldest first. `due` is `null` for a count that failed. */
  points: { age_ms: number; due: { waits_for_seat: number; waits_for_cap: number; past_limit: boolean } | null }[];
}

/** What the whole cluster does now. */
export interface Fleet {
  /** The age of the reading. The pauses are read with each request. */
  age_ms: number;
  queues: string[];
  /** The tasks that a worker can claim now. */
  waiting_tasks: Part<WaitingCount[]>;
  /** The unclaimed tasks whose due time is ahead: a retry in its backoff, or a
   *  delayed start. */
  later_tasks: Part<WaitingCount[]>;
  held_tasks: Part<HeldTasks[]>;
  oldest_tasks: Part<OldestWaiting[]>;
  wake_ups: Part<{
    waiting: WaitingCount[];
    oldest: OldestWaiting[];
    /** The claimed ones: each has a seat. */
    held: WakeUpCount[];
    waits_for_limit_place: WakeUpCount[];
  }>;
  /** The queues with a cap, and the cap of the cluster. */
  caps: Part<{ queues: { queue: string; cap: CapUse }[]; cluster: CapUse | null }>;
  /** What runs on the seats of the workers, from the moment of the queues. A
   *  worker or a mode with no running work is absent. */
  busy_seats: Part<{ worker_id: number; execution: ExecutionMode; busy: number }[]>;
  open_workflow_runs: Part<{ name: WorkflowRunState; count: number }[]>;
  open_waits: Part<{ name: StepKind; count: number }[]>;
  coverage: Part<FleetCoverage>;
  paused_queues: PausedQueue[];
  due_history: DueHistory;
}

/** The registered names of one kind, in name order. */
export interface NameList {
  names: string[];
  /** Whether more names are registered than the list holds. */
  truncated: boolean;
}

export interface TaskEntry {
  task_run_id: string;
  retention_class_id: number;
  task_name: string;
  /** `null`: the run of a step inside a wake-up, which has no queue. */
  queue_name: string | null;
  /** The current attempt, or the one that ended the run. */
  attempt: number | null;
  worker_id: number | null;
  claimed_at: Instant | null;
  began_at: Instant | null;
  error_code: string | null;
  origin: TaskRunOrigin;
  priority: number;
  max_attempts: number;
  sent_at: Instant;
  due_at: Instant;
  /** The latest time at which an attempt of the run may begin. */
  start_by: Instant | null;
  state: TaskRunState;
  end_outcome: RunEndKind | null;
  ended_at: Instant | null;
  rerun_of_task_run_id: string | null;
}

export interface LiveAttempt {
  kind: 'live';
  state: AttemptQueueState;
  state_code: TaskRunState;
  limit_place: LimitPlace;
  attempt: number;
  claims: number;
  suspect_count: number;
  due_at: Instant;
  arrives_at: Instant | null;
  claimed_at: Instant | null;
  begun_at: Instant | null;
  lease_until: Instant | null;
  stop_requested_at: Instant | null;
  worker_id: number | null;
  claim_generation: number | null;
}

export interface EndedRun {
  kind: 'ended';
  outcome: RunEndKind;
  ended_by: AttemptEndedBy;
  ended_at: Instant;
  final_attempt: number | null;
  claims: number | null;
  worker_id: number | null;
  began_at: Instant | null;
  exit_kind: ChildExitKind | null;
  /** The signal number of an `OS_SIGNAL`, else the exit code. */
  exit_value: number | null;
  error_code: string | null;
  error_message: string | null;
  result: ValueView | null;
  error_data: ValueView | null;
}

/** What started a run. */
export type StartedBy =
  /** A call of the app, outside any run. */
  | { kind: 'APP' }
  | { kind: 'SCHEDULE'; name: string }
  | { kind: 'TASK_RUN'; run_id: string }
  /** `step_seq` is `null` for the end hook of the run itself. */
  | { kind: 'WORKFLOW_RUN'; run_id: string; step_seq: number | null }
  /** A rerun that no durable function made: the record names no starter. */
  | { kind: 'NONE' };

export interface TaskRun {
  task_run_id: string;
  retention_class_id: number;
  task_name: string;
  queue_name: string | null;
  run_limit_id: number | null;
  priority: number;
  max_attempts: number;
  origin: TaskRunOrigin;
  workflow_run_id: string | null;
  step_seq: number | null;
  started_by: StartedBy;
  rerun_of_task_run_id: string | null;
  rerun_root_task_run_id: string | null;
  trace_id: string | null;
  sent_at: Instant;
  due_at: Instant;
  /** The latest time at which an attempt of the run may begin. */
  start_by: Instant | null;
  lifecycle: LiveAttempt | EndedRun;
}

/** Where an attempt stands. An attempt that a drain released goes on: a later
 * entry has the same attempt number. */
export type AttemptStatus =
  | { kind: 'live'; state: AttemptQueueState }
  | { kind: 'released_at_drain' }
  | { kind: 'superseded' }
  | { kind: 'final'; outcome: RunEndKind };

export interface Attempt {
  attempt: number;
  status: AttemptStatus;
  claims: number;
  worker_id: number | null;
  claimed_at: Instant | null;
  began_at: Instant | null;
  ended_at: Instant | null;
  retry_due_at: Instant | null;
  ended_by: AttemptEndedBy | null;
  exit_kind: ChildExitKind | null;
  /** The signal number of an `OS_SIGNAL`, else the exit code. */
  exit_value: number | null;
  error_code: string | null;
  error_message: string | null;
}

/** A published value as the server shows it. */
export type ShownValue =
  /** The JSON text of the value, exact: a parse can round a large number. */
  | { kind: 'shown'; json: string }
  /** `bytes` counts the stored form. */
  | { kind: 'too_large_to_show'; bytes: number }
  | { kind: 'erased' }
  /** The value codec of the app does not read the stored form. */
  | { kind: 'unreadable' };

/** The latest value that a run published under one name. */
export interface PublishedValue {
  name: string;
  publish_count: number;
  published_at: Instant;
  value: ShownValue;
}

/** The live output of one attempt that was cut. */
export interface CutOutput {
  attempt: number;
  /** The number of the last stored chunk; 0 when no chunk was stored. */
  last_chunk: number;
}

/** What the database holds of the live output of a task run. */
export type TaskOutput =
  | { kind: 'stored'; cuts: CutOutput[] }
  /** The partition of the output does not exist; nothing says why. */
  | { kind: 'gone'; partition: string };

export interface TaskDetail {
  run: TaskRun;
  attempts: Attempt[];
  output: TaskOutput;
  published_values: PublishedValue[];
}

/** What a run is: a task run, or a run of a graph or a durable function. */
export type RunKind = 'TASK_RUN' | 'WORKFLOW_RUN';

export type WorkflowForm = 'GRAPH' | 'DURABLE_FUNCTION';

export interface WorkflowEntry {
  workflow_run_id: string;
  retention_class_id: number;
  workflow_name: string;
  version: number;
  form: WorkflowForm;
  origin: WorkflowOrigin;
  depth: number;
  state: WorkflowRunState;
  state_code: WorkflowRunStateCode;
  end_kind: RunEndKind | null;
  limit_place: LimitPlace;
  build_stage: GraphBuildStage | null;
  started_at: Instant;
  due_at: Instant;
  deadline: Instant | null;
  ended_at: Instant | null;
}

/** The wake-up that is queued or runs now. */
export interface WakeUp {
  queue_state: WakeUpQueueState;
  due_at: Instant;
  claimed_at: Instant | null;
  claim_generation: number | null;
  worker_id: number | null;
  priority: number;
}

/** One wake-up that ended: one turn of the code of a durable function, or one
 * turn of the engine for a graph. */
export interface WakeUpTurn {
  generation: number;
  began_at: Instant;
  ended_at: Instant;
  worker_id: number;
  steps_recorded: number;
  ended_how: WakeUpEnd;
  exit_kind: ChildExitKind | null;
  /** The signal number of an `OS_SIGNAL`, else the exit code. */
  exit_value: number | null;
}

/** The fill of a segment that is near its step limit. */
export interface SegmentFillWarning {
  segment: number;
  steps_used: number;
  step_limit: number;
}

export interface WorkflowRun {
  workflow_run_id: string;
  root_workflow_run_id: string;
  parent_workflow_run_id: string | null;
  parent_step_seq: number | null;
  retention_class_id: number;
  workflow_name: string;
  version: number;
  form: WorkflowForm;
  origin: WorkflowOrigin;
  started_by: StartedBy;
  /** The run key. `null` with `idempotency_key_erased` false: the run has none. */
  idempotency_key: string | null;
  idempotency_key_erased: boolean;
  depth: number;
  state: WorkflowRunState;
  state_code: WorkflowRunStateCode;
  allowed_commands: WorkflowCommand[];
  end_kind: RunEndKind | null;
  limit_place: LimitPlace;
  build_stage: GraphBuildStage | null;
  segment: number | null;
  open_steps: number;
  failed_steps: number;
  pause_reason: PauseReason | null;
  quarantine_reason: QuarantineReason | null;
  /** The facts of the quarantine in words; for a journal mismatch, the
   * recorded call and the call of the code. */
  quarantine_detail: string | null;
  /** The step that the quarantine names, when its reason is about one. */
  quarantine_step_seq: number | null;
  /** What the code does now at that step, for `JOURNAL_MISMATCH` and
   * `STEP_INPUT_CHANGED`. `steps` has what the record holds there. */
  quarantine_code_now: CodeAtStep | null;
  /** The id of the current quarantine, which an unblock names. */
  quarantine_id: number | null;
  quarantined_at: Instant | null;
  /** What the run waits on when a quarantined child run holds it. */
  wait_summary: string | null;
  /** Set while a quarantined run holds a place of its run limit. */
  limit_place_warning: string | null;
  segment_fill_warning: SegmentFillWarning | null;
  intended_end: WorkflowRunState | null;
  /** What the ending of the run does to its running steps. `null`: the run did not enter an ending. */
  running_steps: RunningSteps | null;
  pending_version_id: number | null;
  run_limit_id: number | null;
  trace_id: string | null;
  started_at: Instant;
  due_at: Instant;
  ended_at: Instant | null;
  deadline: Instant | null;
  end_window_ends_at: Instant | null;
  wake_up: WakeUp | null;
  wake_up_counters: {
    generation: number | null;
    crash_count: number;
    suspect_count: number;
    worker_id: number | null;
    began_at: Instant | null;
  };
  result: ValueView | null;
  failure: { code: string; message: string | null; data: ValueView | null } | null;
}

/** What the code of a run does now at the step where its record differs. */
export type CodeAtStep =
  | {
      does: 'MAKES_CALL';
      kind: StepKind;
      /** As `Step.name`: the task, the workflow, the value or the patch. */
      name: string | null;
      /** The version of a child run that the code asks for. */
      version: number | null;
      /** The first steps that a stop names, and how many it names. */
      stopped_steps: number[];
      stopped_step_count: number;
    }
  /** The code returned before the step. */
  | { does: 'RETURNED' }
  /** The context call `call` took the step and left no record. */
  | { does: 'LEFT_NO_RECORD'; call: string };

/** The turn of the run that recorded a step. */
export type StepTurn =
  | { kind: 'ENDED'; generation: number }
  /** The turn has not ended. */
  | { kind: 'RUNNING' }
  /** The turn ended before the oldest turn that the detail lists. */
  | { kind: 'OLDER_THAN_LISTED' };

/** The child workflow run of a step. */
export interface ChildRun {
  state: WorkflowRunState;
  open_steps: number;
  ended_steps: number;
  /** The ended steps that failed. */
  failed_steps: number;
}

export interface Step {
  step_seq: number;
  node_id: string | null;
  kind: StepKind;
  state: StepState;
  /** The task of its task run, or the workflow of the run that it started or
   *  signalled. */
  name: string | null;
  /** The name of the value that a publish step published. */
  published_name: string | null;
  /** The segment of a durable function that recorded it. */
  segment: number | null;
  turn: StepTurn;
  /** The steps that a wait waits for. */
  wait_members: number[];
  child: ChildRun | null;
  task_run_id: string | null;
  child_workflow_run_id: string | null;
  /** A sleep: its wake time. A wait: its deadline. */
  due_at: Instant | null;
  started_at: Instant | null;
  ended_at: Instant | null;
  recorded_at: Instant;
  remaining_dependencies: number | null;
  /** The code of the error of a failed step. */
  error_code: string | null;
}

/** One event of a workflow run. */
export interface HistoryEvent {
  at: Instant;
  event: WorkflowRunNotice;
}

/** How an attempt of a step stands. */
export type AttemptEnd =
  | { kind: 'OPEN' }
  /** A later attempt replaced it. */
  | { kind: 'RETRIED'; ended_at: Instant; error_code: string }
  | { kind: 'FINAL'; ended_at: Instant; outcome: RunEndKind; error_code: string | null };

export interface AttemptTimes {
  attempt: number;
  /** The due time of the task run, or the end of the backoff before it. */
  due_at: Instant;
  claimed_at: Instant | null;
  began_at: Instant | null;
  worker_id: number | null;
  end: AttemptEnd;
}

export interface StepTimes {
  step_seq: number;
  attempts: AttemptTimes[];
}

/** The times of the attempts of the steps that have a task run. */
export interface StepTiming {
  steps: StepTimes[];
  /** Whether retried attempts of the first steps are left out. */
  attempts_truncated: boolean;
}

export type GraphNodeKind = 'TASK' | 'CHILD_WORKFLOW' | 'SLEEP' | 'SIGNAL_WAIT' | 'JOIN';

export interface GraphNode {
  step_seq: number;
  node_id: string;
  kind: GraphNodeKind;
  depends_on: { from_step_seq: number; allow_failure: boolean }[];
}

/** One open wait of a run. */
export interface OpenWait {
  step_seq: number;
  kind: OpenWaitKind;
  /** The signals that end the wait. Empty: no signal ends it. */
  signal_names: string[];
  /** When the sleep ends or the wait gives up. */
  due_at: Instant | null;
}

/** The step kinds that a run waits on. */
export type OpenWaitKind = Extract<
  StepKind,
  'SLEEP' | 'SIGNAL_WAIT' | 'WAIT_FOR_FIRST' | 'WAIT_FOR_ALL' | 'STOP_STEPS'
>;

/** One accepted signal. */
export interface Signal {
  name: string;
  arrived_at: Instant;
  delivery: SignalDelivery;
  /** The step whose wait took the signal. */
  consumed_by_step_seq: number | null;
}

/** What one end hook of a run did. */
export type EndHookOutcome =
  | { kind: 'starts_at_the_end' }
  | { kind: 'started'; run_id: string }
  | { kind: 'not_started'; cause: HookNotStartedCause }
  | { kind: 'not_recorded' };

export interface EndHook {
  /** The place of the hook in the list of the version, from 1. */
  hook_index: number;
  run_kind: RunKind;
  target_name: string;
  /** The version that the hook starts; `null` for a task. */
  workflow_version: number | null;
  outcome: EndHookOutcome;
}

export interface WorkflowDetail {
  run: WorkflowRun;
  /** The nodes of a graph, or the steps of the current segment of a durable function. */
  steps: Step[];
  /** Ended segments of the run have older steps, which the list does not hold. */
  steps_truncated: boolean;
  graph: GraphNode[] | null;
  open_waits: OpenWait[];
  /** The newest signals, in the order of their arrival. */
  signals: Signal[];
  /** The run received older signals than the list holds. */
  signals_truncated: boolean;
  published_values: PublishedValue[];
  end_hooks: EndHook[];
  /** The newest wake-ups that ended, in the order of their generation. */
  wake_ups: WakeUpTurn[];
  /** The run had older wake-ups than the list holds. */
  wake_ups_truncated: boolean;
}

export interface Quarantine {
  workflow_run_id: string;
  retention_class_id: number;
  workflow_name: string;
  version: number;
  state: WorkflowRunState;
  reason: QuarantineReason;
  quarantine_id: number;
  since: Instant;
  started_at: Instant;
  detail: string;
}

/** The time for which a place stays closed: from its take (a rate) or from the end of its run (a gap). */
export interface PlaceReuse {
  seconds: number;
  counts_from: 'TAKE' | 'HOLDER_END';
}

export interface RunLimit {
  name: string;
  max_open: number;
  when_full: 'WAIT' | 'REFUSE';
  place_reuse: PlaceReuse | null;
  /** The input field that keys the limit; `null`: no field keys it. */
  key_field: string | null;
  /** The keys that hold, cool or wait. */
  keys_in_use: number;
  /** The keys whose places are all held or cooling. */
  full_keys: number;
  /** The places whose holder may run. */
  held: number;
  /** The places that no run may use yet. */
  cooling: number;
  waiting: number;
  /** Whether the counts stopped before the last key in use. */
  capped: boolean;
}

/** What a key of a run limit is. */
export type LimitKeyText =
  | { kind: 'WHOLE_LIMIT' }
  | { kind: 'SHOWN'; value: string | number }
  /** The key is the run that created the limited runs. */
  | { kind: 'CREATING_RUN' }
  | {
      kind: 'NOT_SHOWN';
      reason: 'NO_RUN_OF_THE_KEY' | 'INPUT_TOO_LARGE' | 'INPUT_NOT_READABLE' | 'VALUE_NOT_IN_INPUT';
    };

export interface BusyKey {
  key_digest: string;
  key: LimitKeyText;
  held: number;
  cooling: number;
  waiting: number;
  waits_since: Instant | null;
}

/** The busiest keys of a limit, the longest wait first. */
export type BusiestKeys =
  | { kind: 'NO_KEY_IN_USE' }
  | { kind: 'KEYS'; max_open: number; as_of: Instant; keys: BusyKey[]; more: boolean };

export interface LimitLoadPoint {
  at: Instant;
  held: number;
  cooling: number;
  waiting: number;
  /** The most places of the keys that held, cooled or waited. */
  ceiling: number;
}

export interface LimitLoad {
  name: string;
  /** Its task runs whose time is drawn. */
  runs: number;
  /** Its workflow runs that were open in the drawn time. */
  workflow_runs: number;
  /** From the due time of a run to its latest claim. */
  wait: { kind: 'NO_CLAIM' } | { kind: 'MEASURED'; p50_ms: number; p99_ms: number };
  points: LimitLoadPoint[];
}

/** The load of every limit over the time of the newest task runs, with the runs
 *  that waited before it. Task runs and workflow runs are both in it. */
export type LimitLoadAnswer =
  | { kind: 'EMPTY' }
  | { kind: 'NEWEST'; runs: number; oldest_sent_at: Instant; as_of: Instant; limits: LimitLoad[] };

export interface DataSchedule {
  name: string;
  owner: 'CODE' | 'DATA';
  firing_state: 'FIRING' | 'PAUSED';
  pattern: string;
  timezone: string;
  catch_up: number;
  retention_class_id: number;
  next_fire_at: Instant;
  /** The coming fire times that the request asked for; none while paused. */
  next_fires: Instant[];
  last_fire_at: Instant | null;
  /** The run that the last fire started. */
  last_fire_subject_id: string | null;
  paused_at: Instant | null;
  fire_count: number;
  skipped_since_fire: number;
}

/** Why a fire time made no run. */
export type FireRefusal =
  | 'ID_RANGE_CLOSED'
  | 'RUN_LIMIT_FULL'
  | 'QUEUE_NOT_SERVED_FOR_TASK_MODE'
  | 'VALUE_OVER_REGISTERED_LIMIT'
  | 'FIRE_TIME_TAKEN_BY_ANOTHER_RUN'
  | 'LIMIT_KEY_INVALID'
  | 'STORED_INPUT_UNREADABLE';

export type FiredRun =
  | { kind: 'OPEN'; state: TaskRunState | WorkflowRunStateCode }
  | { kind: 'ENDED'; end_kind: RunEndKind; ended_at: Instant };

/** One fire time of a schedule. */
export type ScheduleFire =
  | {
      kind: 'FIRED';
      fire_time: Instant;
      run_id: string;
      target_name: string;
      fired_by: 'SCHEDULER' | 'COMMAND';
      run: FiredRun;
      /** The fire times passed over since the fire before this one. */
      skipped_before: number;
    }
  | { kind: 'REFUSED'; fire_time: Instant; cause: FireRefusal; skipped_before: number };

/** The deaths of the child processes of one worker with one exit kind. */
export interface ChildExitGroup {
  worker_id: number;
  exit_kind: ChildExitKind;
  /** The signal number or the exit code of the latest death. */
  latest_exit_value: number | null;
  incidents: number;
  latest_at: Instant;
}

export interface ChildExits {
  groups: ChildExitGroup[];
}

export interface PausedQueue {
  queue_name: string;
  paused_at: Instant;
}

export type WorkerLiveness =
  | { kind: 'live' }
  | { kind: 'draining'; requested_at: Instant }
  | { kind: 'stopped'; stopped_at: Instant }
  | { kind: 'dead'; dead_at: Instant };

/** The drain clock of a child process: it runs while the child drains. */
export type ChildDrain =
  | { kind: 'no_drain_clock' }
  | { kind: 'running'; started_at: Instant; deadline: Instant };

export interface ChildFacts {
  pid: number;
  execution: ExecutionMode;
  state: ChildState;
  occupants: number;
  stuck: number;
  drain: ChildDrain;
}

/** An app database whose relay should listen and has no LISTEN now. */
export interface AppDatabaseWithoutListen {
  name: string;
  /** The start of the worker, or the loss of the connection. */
  since: Instant;
}

export interface WorkerSnapshot {
  snapshot_at: Instant;
  hostname: string;
  pid: number;
  memory_bytes: number | null;
  children_memory_bytes: number | null;
  cpu_millicores: number | null;
  children_cpu_millicores: number | null;
  attempts_running: number;
  attempts_claimed: number;
  wake_ups_running: number;
  seats: {
    isolated: number;
    shared_async: number;
    shared_thread: number;
    down: number;
  };
  telemetry: TelemetryState;
  profile_name: string | null;
  queues: string[];
  child_process_count: number;
  children: ChildFacts[];
  tasks_without_body: string[];
  tasks_without_body_count: number;
  /** The app databases whose relay should listen and has no LISTEN now. */
  app_databases_without_listen: AppDatabaseWithoutListen[];
}

export interface Worker {
  worker_id: number;
  started_at: Instant;
  last_beat_at: Instant;
  liveness: WorkerLiveness;
  start: WorkerStart;
  snapshot: WorkerSnapshot | null;
}

export interface WorkerFactsRead {
  workers: Worker[];
  database_time: Instant;
  /** How long the web server waited for the database. */
  database_round_trip_ms: number;
}

/** The load of a worker in one bucket of a window: the most of each number
 * that a snapshot of the bucket has, and the mean of the busy seats. */
export interface LoadPoint {
  from: Instant;
  seats: number;
  seats_down: number;
  seats_busy: number;
  seats_busy_mean: number;
  /** The attempts that the worker held and that had not begun. */
  attempts_claimed: number;
  /** `null`: no snapshot of the bucket has the value. */
  cpu_millicores: number | null;
  children_cpu_millicores: number | null;
  memory_bytes: number | null;
  children_memory_bytes: number | null;
}

/** The load of one worker in a window, in time order. A bucket with no
 * snapshot has no point. */
export interface WorkerLoad {
  worker_id: number;
  window: LoadWindow;
  from: Instant;
  until: Instant;
  bucket_seconds: number;
  /** Two points further apart than this have a time between them in which the
   * worker wrote no snapshot. */
  gap_after_seconds: number;
  points: LoadPoint[];
}

/** The child processes of one execution mode. */
export interface ChildrenConfiguration {
  children: number;
  seats_per_child: number;
  connections_per_child: number;
  /** `null`: no number of tasks replaces a child. */
  replaced_after_tasks: number | null;
  /** `null`: no size of its memory replaces a child. */
  replaced_above_bytes: number | null;
}

/** The settings of the profile of a worker. A mode is `null` when the profile
 *  starts no child of it. */
export interface ProfileSettings {
  beat_interval_ms: number;
  self_stop_after_ms: number;
  drain_timeout_ms: number;
  claims_past_seats: number;
  connections: number;
  isolated: ChildrenConfiguration | null;
  shared_async: ChildrenConfiguration | null;
  shared_thread: ChildrenConfiguration | null;
  /** `null`: the app of the worker has no workflow. */
  turns: { linger_ms: number; time_slice_ms: number; time_limit_ms: number; crash_limit: number } | null;
}

/** What a worker started with. It never changes. */
export interface WorkerStart {
  death_span_ms: number;
  claim_lease_ms: number;
  /** `null`: a test runtime registered this worker, with no profile. */
  profile: ProfileSettings | null;
}

/** What a worker started with, and the priority of each queue. */
export interface WorkerConfiguration extends WorkerStart {
  worker_id: number;
  /** Every queue of the cluster, the first one claimed first. */
  queues: { queue: string; priority: number }[];
}

/** A query parameter takes one value of a closed set, and the text is none of them. */
export interface QueryValueRefusal {
  code: 'QUERY_VALUE_NOT_ACCEPTED';
  detail: string;
  parameter: string;
  /** The refused text: of several values, the first refused one of the request. */
  value: string;
  accepted: string[];
}

/** The body of every refusal of the web routes. */
export type ErrorBody = QueryValueRefusal | { code: Exclude<ApiCode, 'QUERY_VALUE_NOT_ACCEPTED'>; detail: string };

/** The answer of an operator command. */
export interface CommandAnswer {
  command_id: string;
  outcome: 'APPLIED' | 'ALREADY_APPLIED' | 'ALREADY_IN_TARGET_STATE';
  /** When it committed; `null` for a version move. */
  at: Instant | null;
}

export type HealthCheckName =
  | 'SCHEMA'
  | 'FUTURE_ID_RANGES'
  | 'FEED_READER_LAG'
  | 'TASK_BODY_MISSING'
  | 'FEED_SEQUENCER_LAG'
  | 'PINNED_RANGES'
  | 'ENDING_RUNS'
  | 'UNSERVED_ROUTES'
  | 'APP_DATABASE_RELAYS';

export interface HealthCheck {
  name: HealthCheckName;
  status: 'PASSING' | 'FAILING';
  /** What the check saw, in words: the numbers and the names it decided on. */
  detail: string;
}

/** What a refusal of a held call is about: the state of the runs, the deploy, or a wrong call. */
export type RefusedCallKind = 'REASON' | 'DEPLOY' | 'INVALID_CALL';

export interface RefusedCallCode {
  kind: RefusedCallKind;
  code: string;
  calls: number;
}

/** The held calls that were refused after the commit of their transaction. */
export interface RefusedHeldCalls {
  /** How far back the counts go. */
  window_seconds: number;
  /** Each code that refused a call, the most frequent first. */
  by_code: RefusedCallCode[];
}

export interface Health {
  checks: HealthCheck[];
  /** A fact, never a check: a refusal is a result of the call. */
  refused_held_calls: RefusedHeldCalls;
}

/** The lists that need no run: the run list page chooses among them. */
export type RunList =
  | 'TASK_RUNS'
  | 'WORKFLOW_RUNS'
  | 'QUARANTINED'
  | 'NOT_COMPLETED_WORKFLOW_RUNS'
  | 'LIVE_TASK_RUNS';

/** The lists of the runs that one run is related to: they take that run as `of`. */
export type RelatedRunList = 'CHILDREN_OF' | 'STEPS_OF' | 'RERUNS_OF';

/** One run of a `list_runs` page. */
export interface RunSummary {
  kind: RunKind;
  run_id: string;
  retention_class_id: number;
  name: string;
  workflow_version: number | null;
  /** The public state code of a task run or of a workflow run. */
  state: TaskRunState | WorkflowRunStateCode;
  sent_at: Instant;
  end: RunEndKind | null;
  quarantine: { quarantine_id: number; reason: QuarantineReason; since: Instant } | null;
}

export interface RunPage extends Page<RunSummary> {
  /** The feed position of the snapshot that read the page. */
  position: string;
}

export type LimitStanding =
  | { kind: 'holds_place'; place: number; taken_at: Instant }
  | { kind: 'waits_for_place'; arrival_seq: number };

export interface LimitedRun {
  run: RunSummary;
  key_digest: string;
  standing: LimitStanding;
  /** The warning line of a place that a quarantined run holds. */
  line: string | null;
}

export interface LimitRunsPage extends Page<LimitedRun> {
  position: string;
}

/** One event of a feed group: ids and codes only. */
export interface FeedEvent {
  kind: FeedEventKind;
  subject: string | null;
  other: string | null;
  code: number;
  detail: number;
  number: number;
  at: Instant;
}

export interface FeedGroup {
  position: string;
  sequenced_at: Instant;
  events: FeedEvent[];
}
