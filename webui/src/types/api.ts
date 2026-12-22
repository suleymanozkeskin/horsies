// The JSON of the web routes. One type per view of `core/src/web/view.rs` and
// `core/src/web/worker_facts.rs`. Times are UTC instants as text. A stored
// value is a size or an erasure, never the value.

export type Instant = string;

export type SchemaState = 'MATCH' | 'ABSENT' | 'LEDGER_EMPTY' | 'NEWER' | 'OLDER';

export type ActionsDisabledReason = 'DEPLOYMENT_SWITCH' | 'SCHEMA_INCOMPATIBLE';

export interface Meta {
  horsies_version: string;
  base_path: string;
  actions: 'ENABLED' | 'DISABLED';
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

export type TaskRunState =
  | 'WAITING'
  | 'WAITS_FOR_WORKFLOW_RUN'
  | 'CLAIMED'
  | 'RUNNING'
  | 'CANCELLING'
  | 'ENDED';

export type RunEndKind = 'COMPLETED' | 'FAILED' | 'CANCELLED' | 'DEADLINE_PASSED';

export type LimitPlace =
  | 'NO_RUN_LIMIT'
  | 'HOLDS_PLACE'
  | 'WAITS_FOR_PLACE'
  | 'ARRIVES_WHEN_DUE';

export interface TaskEntry {
  task_run_id: string;
  retention_class_id: number;
  task_name: string;
  origin: string;
  priority: number;
  max_attempts: number;
  sent_at: Instant;
  due_at: Instant;
  deadline: Instant | null;
  state: TaskRunState;
  end_outcome: RunEndKind | null;
  ended_at: Instant | null;
  rerun_of_task_run_id: string | null;
}

export interface LiveAttempt {
  kind: 'live';
  state: string;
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
  ended_by: string;
  ended_at: Instant;
  final_attempt: number | null;
  claims: number | null;
  worker_id: number | null;
  began_at: Instant | null;
  exit_kind: number | null;
  exit_value: number | null;
  error_code: string | null;
  error_message: string | null;
  result: ValueView | null;
  error_data: ValueView | null;
}

export interface TaskRun {
  task_run_id: string;
  retention_class_id: number;
  task_name: string;
  queue_name: string | null;
  run_limit_id: number | null;
  priority: number;
  max_attempts: number;
  origin: string;
  workflow_run_id: string | null;
  step_seq: number | null;
  sent_by_workflow_run_id: string | null;
  rerun_of_task_run_id: string | null;
  rerun_root_task_run_id: string | null;
  trace_id: string | null;
  sent_at: Instant;
  due_at: Instant;
  deadline: Instant | null;
  lifecycle: LiveAttempt | EndedRun;
}

export type AttemptStatus =
  | { kind: 'live'; state: string }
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
  ended_by: string | null;
  exit_kind: number | null;
  exit_value: number | null;
  error_code: string | null;
  error_message: string | null;
}

export interface PublishedValue {
  value_name_id: number;
  publish_count: number;
  attempt: number;
  published_at: Instant;
  value: ValueView;
}

export interface TaskDetail {
  run: TaskRun;
  attempts: Attempt[];
  published_values: PublishedValue[];
}

export type WorkflowRunState =
  | 'ACTIVE'
  | 'PAUSED'
  | 'QUARANTINED'
  | 'ENDING'
  | 'QUARANTINED_WHILE_ENDING'
  | 'QUARANTINED_WHILE_PAUSED'
  | 'COMPLETED'
  | 'FAILED'
  | 'CANCELLED'
  | 'EXPIRED';

export type WorkflowForm = 'GRAPH' | 'DURABLE_FUNCTION';

export interface WorkflowEntry {
  workflow_run_id: string;
  retention_class_id: number;
  workflow_name: string;
  version: number;
  form: WorkflowForm;
  origin: string;
  depth: number;
  state: WorkflowRunState;
  state_code: string;
  end_kind: RunEndKind | null;
  limit_place: LimitPlace;
  build_stage: 'BUILT' | 'AWAITING_BUILD' | null;
  started_at: Instant;
  due_at: Instant;
  deadline: Instant | null;
  ended_at: Instant | null;
}

export interface WakeUp {
  queue_state: 'WAITING' | 'CLAIMED' | 'WAITS_FOR_LIMIT_PLACE' | 'ARRIVES_WHEN_DUE';
  due_at: Instant;
  claimed_at: Instant | null;
  claim_generation: number | null;
  worker_id: number | null;
  priority: number;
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
  origin: string;
  depth: number;
  state: WorkflowRunState;
  state_code: string;
  allowed_commands: string[];
  end_kind: RunEndKind | null;
  limit_place: LimitPlace;
  build_stage: 'BUILT' | 'AWAITING_BUILD' | null;
  segment: number | null;
  open_steps: number;
  failed_steps: number;
  pause_reason: 'OPERATOR' | 'RUN' | 'PARENT' | null;
  quarantine_reason: string | null;
  quarantined_at: Instant | null;
  intended_end: WorkflowRunState | null;
  ending_task_policy: string | null;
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

export interface Step {
  step_seq: number;
  node_id: string | null;
  kind: string;
  state: string;
  task_run_id: string | null;
  child_workflow_run_id: string | null;
  due_at: Instant | null;
  started_at: Instant | null;
  ended_at: Instant | null;
  remaining_dependencies: number | null;
}

export interface GraphNode {
  step_seq: number;
  node_id: string;
  kind: string;
  depends_on: { from_step_seq: number; allow_failure: boolean }[];
}

export interface WorkflowDetail {
  run: WorkflowRun;
  steps: Step[];
  graph: GraphNode[] | null;
}

export interface Quarantine {
  workflow_run_id: string;
  retention_class_id: number;
  workflow_name: string;
  version: number;
  state: WorkflowRunState;
  reason: string;
  quarantine_id: number;
  since: Instant;
  started_at: Instant;
  detail: string;
}

export interface RunLimit {
  name: string;
  max_open: number;
  when_full: 'WAIT' | 'REFUSE';
  place_reuse_after_seconds: number | null;
  holders: number;
  waiters: number;
  active_keys: number;
}

export interface DataSchedule {
  name: string;
  owner: 'CODE' | 'DATA';
  firing_state: 'FIRING' | 'PAUSED';
  pattern: string;
  timezone: string;
  catch_up: number;
  retention_class_id: number;
  next_fire_at: Instant;
  last_fire_at: Instant | null;
  last_fire_subject_id: string | null;
  paused_at: Instant | null;
  fire_count: number;
  skipped_since_fire: number;
}

export interface PausedQueue {
  queue_name: string;
  paused_at: Instant;
}

export type WorkerLiveness =
  | { kind: 'live' }
  | { kind: 'draining'; requested_at: Instant }
  | { kind: 'dead'; dead_at: Instant };

export type ChildState = 'SERVING' | 'DRAINING' | 'KILLED';
export type ChildMode = 'ISOLATED' | 'SHARED_ASYNC' | 'SHARED_THREAD';
export type TelemetryState = 'OFF' | 'BINDING' | 'SERVING' | 'DOWN';

export interface ChildFacts {
  pid: number;
  mode: ChildMode;
  state: ChildState;
  occupants: number;
  stuck: number;
}

export interface WorkerSnapshot {
  snapshot_at: Instant;
  hostname: string;
  pid: number;
  memory_bytes: number | null;
  children_memory_bytes: number | null;
  cpu_millicores: number | null;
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
}

export interface Worker {
  worker_id: number;
  started_at: Instant;
  last_beat_at: Instant;
  liveness: WorkerLiveness;
  snapshot: WorkerSnapshot | null;
}

export interface WorkerFactsRead {
  workers: Worker[];
  database_time: Instant;
}

/** The body of every refusal of the web routes. */
export interface ErrorBody {
  code: string;
  detail: string;
}

/** The answer of an operator command. */
export interface CommandAnswer {
  command_id: string;
  outcome: string;
  at: Instant | null;
  state: WorkflowRunState | null;
}

export type HealthCheckName =
  | 'SCHEMA'
  | 'FUTURE_ID_RANGES'
  | 'FEED_READER_LAG'
  | 'TASK_BODY_MISSING'
  | 'FEED_SEQUENCER_LAG'
  | 'PINNED_RANGES'
  | 'ENDING_RUNS'
  | 'UNSERVED_ROUTES';

export interface HealthCheck {
  name: HealthCheckName;
  status: 'PASSING' | 'FAILING';
  /** What the check saw, in words: the numbers and the names it decided on. */
  detail: string;
}

export interface Health {
  checks: HealthCheck[];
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
  kind: 'TASK_RUN' | 'WORKFLOW_RUN';
  run_id: string;
  retention_class_id: number;
  name: string;
  workflow_version: number | null;
  /** The public state code of a task run or of a workflow run. */
  state: string;
  sent_at: Instant;
  end: RunEndKind | null;
  quarantine: { quarantine_id: number; reason: string; since: Instant } | null;
}

export interface RunPage extends Page<RunSummary> {
  /** The feed position of the snapshot that read the page. */
  position: string;
  /** The bounded scan of a live list stopped before it found a full page. */
  scan_limit_reached: boolean;
}

export type LimitStanding =
  | { kind: 'holds_place'; place: number }
  | { kind: 'waits_for_place'; arrival_seq: number };

export interface LimitedRun {
  run: RunSummary;
  key_digest: string;
  standing: LimitStanding;
}

export interface LimitRunsPage extends Page<LimitedRun> {
  position: string;
}

/** One event of a feed group: ids and codes only. */
export interface FeedEvent {
  kind: string;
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
