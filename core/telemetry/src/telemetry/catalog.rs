//! The metric catalog: every metric of Perennial, once, as data.
//!
//! Each metric has its OpenTelemetry name, its kind, its unit, the process
//! that records it, its help text and its labels. The Prometheus name is
//! derived from the OpenTelemetry name ([`MetricSpec::prometheus_name`]), so
//! a name is written once. Each label has its OpenTelemetry attribute key,
//! its Prometheus label name and its closed value set (`labels`).
//!
//! `catalog_snapshot.txt` holds the text of the catalog. A test compares the
//! catalog with it, so a rename, a new metric or a new label value is a
//! deliberate edit of that file.

use std::time::Duration;

use crate::telemetry::labels::{
    CallResult, ClaimPassResult, ClaimReleaseReason, DeadlineStep, DeclaredSource, EventDropCause,
    FleetQuery, FleetWorkerState, LabelName, LabelValue, LabelValues, ListenerEvent,
    LiveTaskStatus, LiveWorkflowStatus, MemoryProcess, OpenWaitKind, PassFailure, PlacementLabel,
    ProcessFact, ReaperAction, RefusedBeginState, RelayResult, RelaySource, ReplaceReason,
    ResendCause, RunFamily, SignalOutcome, WakeUpUnwrittenCause, CAUSE_CODE_VALUES,
    ERROR_CODE_VALUES,
};
use perennial_core_model::catalog::{QuarantineReason, RunEndKind, SeatEndCode};
use perennial_core_model::core::fire_deferral::FireDeferralCause;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::core::types::status::TaskAttemptOutcome;
use perennial_core_model::events::feed_codes::{
    FeedEventKind, HookNotStartedCause, ScheduleRefusalCause,
};
use perennial_core_model::events::{HeldCallRefusalNotice, HeldCallVerbNotice};

/// The upper bounds of the buckets of the histograms of the durations that
/// run for a task or a wake-up (`perennial.task.run.duration`,
/// `perennial.task.queue.duration`, `perennial.workflow.wake_up.duration`). A
/// duration above the last bound counts only in the `+Inf` bucket. The
/// bounds reach one day; the longest task timeout is about 49.7 days.
pub const DURATION_BUCKET_BOUNDS: [Duration; 21] = [
    Duration::from_millis(5),
    Duration::from_millis(10),
    Duration::from_millis(25),
    Duration::from_millis(50),
    Duration::from_millis(100),
    Duration::from_millis(250),
    Duration::from_millis(500),
    Duration::from_secs(1),
    Duration::from_millis(2_500),
    Duration::from_secs(5),
    Duration::from_secs(10),
    Duration::from_secs(30),
    Duration::from_secs(60),
    Duration::from_secs(120),
    Duration::from_secs(300),
    Duration::from_secs(600),
    Duration::from_secs(1_800),
    Duration::from_secs(3_600),
    Duration::from_secs(7_200),
    Duration::from_secs(21_600),
    Duration::from_secs(86_400),
];

/// The upper bounds of the buckets of the histograms of the short durations
/// of the core and of a call (`perennial.task.slot_wait.duration`,
/// `perennial.task.record.duration`, `perennial.worker.child.boot.duration`,
/// `perennial.task.send.duration`, `perennial.workflow.start.duration`,
/// `perennial.fleet.query.duration`): 11 bounds from 1 ms to 60 s. A series of
/// this set is 14 lines of the exposition; a series of
/// [`DURATION_BUCKET_BOUNDS`] is 24.
pub const COMPACT_BUCKET_BOUNDS: [Duration; 11] = [
    Duration::from_millis(1),
    Duration::from_millis(5),
    Duration::from_millis(10),
    Duration::from_millis(25),
    Duration::from_millis(50),
    Duration::from_millis(100),
    Duration::from_millis(250),
    Duration::from_millis(500),
    Duration::from_secs(1),
    Duration::from_secs(5),
    Duration::from_secs(60),
];

/// The kind of a metric.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetricKind {
    /// A count that only goes up.
    Counter,
    /// A value that is set.
    Gauge,
    /// A distribution of durations over the given bucket upper bounds, in
    /// increasing order.
    Histogram(&'static [Duration]),
}

impl MetricKind {
    /// The name of the kind in the Prometheus `# TYPE` line.
    pub fn prometheus_type(self) -> &'static str {
        match self {
            Self::Counter => "counter",
            Self::Gauge => "gauge",
            Self::Histogram(_) => "histogram",
        }
    }
}

/// The unit of a metric.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetricUnit {
    /// A count of things.
    Count,
    /// Seconds.
    Seconds,
    /// Bytes.
    Bytes,
}

impl MetricUnit {
    /// The OpenTelemetry unit (UCUM).
    pub fn symbol(self) -> &'static str {
        match self {
            Self::Count => "1",
            Self::Seconds => "s",
            Self::Bytes => "By",
        }
    }

    /// The suffix that the unit adds to the Prometheus name.
    pub fn prometheus_suffix(self) -> UnitSuffix {
        match self {
            Self::Count => UnitSuffix::NoSuffix,
            Self::Seconds => UnitSuffix::Suffix("seconds"),
            Self::Bytes => UnitSuffix::Suffix("bytes"),
        }
    }
}

/// The suffix of a unit in a Prometheus name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnitSuffix {
    /// The name gets `_<suffix>`.
    Suffix(&'static str),
    /// The unit adds nothing to the name.
    NoSuffix,
}

/// The process that records a metric.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Recorder {
    /// The core worker, natively.
    Worker,
    /// The client in the producer process, with the user's OpenTelemetry
    /// meter.
    Producer,
    /// The fleet collector, from Postgres.
    FleetCollector,
}

impl Recorder {
    /// The name of the recorder, for the catalog text.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Worker => "worker",
            Self::Producer => "producer",
            Self::FleetCollector => "fleet collector",
        }
    }
}

/// One label of a metric.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LabelSpec {
    pub name: LabelName,
    pub values: LabelValues,
}

/// One metric.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MetricSpec {
    /// The OpenTelemetry name.
    pub name: &'static str,
    pub kind: MetricKind,
    pub unit: MetricUnit,
    pub recorder: Recorder,
    /// One line, in plain words.
    pub help: &'static str,
    /// The labels, in the order of the label values of a series.
    pub labels: &'static [LabelSpec],
}

impl MetricSpec {
    /// The Prometheus name: the OpenTelemetry name with each `.` as `_`,
    /// then the unit suffix unless the name already ends with it, then
    /// `_total` for a counter.
    pub fn prometheus_name(&self) -> String {
        let mut name = self.name.replace('.', "_");
        match self.unit.prometheus_suffix() {
            UnitSuffix::Suffix(suffix) => match name.strip_suffix(suffix) {
                Some(stem) if stem.ends_with('_') => {}
                Some(_) | None => {
                    name.push('_');
                    name.push_str(suffix);
                }
            },
            UnitSuffix::NoSuffix => {}
        }
        match self.kind {
            MetricKind::Counter => name.push_str("_total"),
            MetricKind::Gauge | MetricKind::Histogram(_) => {}
        }
        name
    }
}

/// The text of a duration in seconds, as a bucket bound (`le`) holds it:
/// the whole seconds, then the fraction with no trailing zeros (`0.005`,
/// `2.5`, `60`).
pub fn seconds_text(duration: Duration) -> String {
    let seconds = duration.as_secs();
    let nanos = duration.subsec_nanos();
    if nanos == 0 {
        return seconds.to_string();
    }
    let fraction = format!("{nanos:09}");
    format!("{seconds}.{}", fraction.trim_end_matches('0'))
}

/// One metric of the catalog.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MetricId {
    TaskAttempts,
    TaskAttemptsEndNotKnown,
    TaskRunDuration,
    TaskQueueDuration,
    TaskSlotWaitDuration,
    TaskRecordDuration,
    TaskRetries,
    TaskClaimsReleased,
    TaskBeginsRefused,
    EndPathRetries,
    EndPathHeldBytes,
    EndPathHeldEnds,
    EndPathHeldEndsRefused,
    EndPathSpanEnded,
    RecoveryRows,
    RecoveryPassFailures,
    RecoveryRunsWaitingForPartition,
    TasksNotShared,
    WorkflowWakeUps,
    WorkflowWakeUpsUnwritten,
    WorkflowWakeUpBeginsRefused,
    WorkflowWakeUpDuration,
    WorkflowStepsRecorded,
    ScheduleFiresRefused,
    ScheduleFiresDeferred,
    RelayCommands,
    HeldCallsRefused,
    ChildrenStarted,
    ChildrenReplaced,
    ChildBootDuration,
    Seats,
    SeatsInUse,
    SlotsDown,
    ClaimPasses,
    BeatsFailed,
    ListenerEvents,
    MemoryRss,
    PoolOversizedEvictions,
    FeedEvents,
    FeedSequencerGroups,
    FeedSequencerStalledFor,
    FeedPendingGroups,
    RunsEnded,
    WorkflowQuarantines,
    WorkflowHooksStarted,
    WorkflowHooksNotStarted,
    WorkflowSignals,
    RetentionPinnedRanges,
    RetentionPinnedOldestOpenAge,
    RetentionClockNotCounted,
    EventsDropped,
    SeriesDropped,
    HandlerErrors,
    HandlerDropped,
    WorkerInfo,
    TaskSent,
    TaskSendDuration,
    WorkflowStarted,
    WorkflowStartDuration,
    QueueTasks,
    QueueWaitingMoreThan,
    QueueOldestWaitingAge,
    WorkflowWakeUpsWaiting,
    WorkflowWakeUpsOldestWaitingAge,
    FleetWorkers,
    FleetWorkersTelemetryDown,
    FleetSeats,
    FleetSeatsInUse,
    FleetUnservedClasses,
    Workflows,
    WorkflowOpenWaits,
    ScheduleLastRunAge,
    FleetQueryDuration,
    FleetQueryErrors,
    FleetQueryFailed,
}

impl MetricId {
    /// Every metric, in declaration order.
    pub const ALL: [Self; 75] = [
        Self::TaskAttempts,
        Self::TaskAttemptsEndNotKnown,
        Self::TaskRunDuration,
        Self::TaskQueueDuration,
        Self::TaskSlotWaitDuration,
        Self::TaskRecordDuration,
        Self::TaskRetries,
        Self::TaskClaimsReleased,
        Self::TaskBeginsRefused,
        Self::EndPathRetries,
        Self::EndPathHeldBytes,
        Self::EndPathHeldEnds,
        Self::EndPathHeldEndsRefused,
        Self::EndPathSpanEnded,
        Self::RecoveryRows,
        Self::RecoveryPassFailures,
        Self::RecoveryRunsWaitingForPartition,
        Self::TasksNotShared,
        Self::WorkflowWakeUps,
        Self::WorkflowWakeUpsUnwritten,
        Self::WorkflowWakeUpBeginsRefused,
        Self::WorkflowWakeUpDuration,
        Self::WorkflowStepsRecorded,
        Self::ScheduleFiresRefused,
        Self::ScheduleFiresDeferred,
        Self::RelayCommands,
        Self::HeldCallsRefused,
        Self::ChildrenStarted,
        Self::ChildrenReplaced,
        Self::ChildBootDuration,
        Self::Seats,
        Self::SeatsInUse,
        Self::SlotsDown,
        Self::ClaimPasses,
        Self::BeatsFailed,
        Self::ListenerEvents,
        Self::MemoryRss,
        Self::PoolOversizedEvictions,
        Self::FeedEvents,
        Self::FeedSequencerGroups,
        Self::FeedSequencerStalledFor,
        Self::FeedPendingGroups,
        Self::RunsEnded,
        Self::WorkflowQuarantines,
        Self::WorkflowHooksStarted,
        Self::WorkflowHooksNotStarted,
        Self::WorkflowSignals,
        Self::RetentionPinnedRanges,
        Self::RetentionPinnedOldestOpenAge,
        Self::RetentionClockNotCounted,
        Self::EventsDropped,
        Self::SeriesDropped,
        Self::HandlerErrors,
        Self::HandlerDropped,
        Self::WorkerInfo,
        Self::TaskSent,
        Self::TaskSendDuration,
        Self::WorkflowStarted,
        Self::WorkflowStartDuration,
        Self::QueueTasks,
        Self::QueueWaitingMoreThan,
        Self::QueueOldestWaitingAge,
        Self::WorkflowWakeUpsWaiting,
        Self::WorkflowWakeUpsOldestWaitingAge,
        Self::FleetWorkers,
        Self::FleetWorkersTelemetryDown,
        Self::FleetSeats,
        Self::FleetSeatsInUse,
        Self::FleetUnservedClasses,
        Self::Workflows,
        Self::WorkflowOpenWaits,
        Self::ScheduleLastRunAge,
        Self::FleetQueryDuration,
        Self::FleetQueryErrors,
        Self::FleetQueryFailed,
    ];

    /// The catalog entry of the metric.
    pub fn spec(self) -> &'static MetricSpec {
        match self {
            Self::TaskAttempts => &TASK_ATTEMPTS,
            Self::TaskAttemptsEndNotKnown => &TASK_ATTEMPTS_END_NOT_KNOWN,
            Self::TaskRunDuration => &TASK_RUN_DURATION,
            Self::TaskQueueDuration => &TASK_QUEUE_DURATION,
            Self::TaskSlotWaitDuration => &TASK_SLOT_WAIT_DURATION,
            Self::TaskRecordDuration => &TASK_RECORD_DURATION,
            Self::TaskRetries => &TASK_RETRIES,
            Self::TaskClaimsReleased => &TASK_CLAIMS_RELEASED,
            Self::TaskBeginsRefused => &TASK_BEGINS_REFUSED,
            Self::EndPathRetries => &END_PATH_RETRIES,
            Self::EndPathHeldBytes => &END_PATH_HELD_BYTES,
            Self::EndPathHeldEnds => &END_PATH_HELD_ENDS,
            Self::EndPathHeldEndsRefused => &END_PATH_HELD_ENDS_REFUSED,
            Self::EndPathSpanEnded => &END_PATH_SPAN_ENDED,
            Self::RecoveryRows => &RECOVERY_ROWS,
            Self::RecoveryPassFailures => &RECOVERY_PASS_FAILURES,
            Self::RecoveryRunsWaitingForPartition => &RECOVERY_RUNS_WAITING_FOR_PARTITION,
            Self::TasksNotShared => &TASKS_NOT_SHARED,
            Self::WorkflowWakeUps => &WORKFLOW_WAKE_UPS,
            Self::WorkflowWakeUpsUnwritten => &WORKFLOW_WAKE_UPS_UNWRITTEN,
            Self::WorkflowWakeUpBeginsRefused => &WORKFLOW_WAKE_UP_BEGINS_REFUSED,
            Self::WorkflowWakeUpDuration => &WORKFLOW_WAKE_UP_DURATION,
            Self::WorkflowStepsRecorded => &WORKFLOW_STEPS_RECORDED,
            Self::ScheduleFiresRefused => &SCHEDULE_FIRES_REFUSED,
            Self::ScheduleFiresDeferred => &SCHEDULE_FIRES_DEFERRED,
            Self::RelayCommands => &RELAY_COMMANDS,
            Self::HeldCallsRefused => &HELD_CALLS_REFUSED,
            Self::ChildrenStarted => &CHILDREN_STARTED,
            Self::ChildrenReplaced => &CHILDREN_REPLACED,
            Self::ChildBootDuration => &CHILD_BOOT_DURATION,
            Self::Seats => &SEATS,
            Self::SeatsInUse => &SEATS_IN_USE,
            Self::SlotsDown => &SLOTS_DOWN,
            Self::ClaimPasses => &CLAIM_PASSES,
            Self::BeatsFailed => &BEATS_FAILED,
            Self::ListenerEvents => &LISTENER_EVENTS,
            Self::MemoryRss => &MEMORY_RSS,
            Self::PoolOversizedEvictions => &POOL_OVERSIZED_EVICTIONS,
            Self::FeedEvents => &FEED_EVENTS,
            Self::FeedSequencerGroups => &FEED_SEQUENCER_GROUPS,
            Self::FeedSequencerStalledFor => &FEED_SEQUENCER_STALLED_FOR,
            Self::FeedPendingGroups => &FEED_PENDING_GROUPS,
            Self::RunsEnded => &RUNS_ENDED,
            Self::WorkflowQuarantines => &WORKFLOW_QUARANTINES,
            Self::WorkflowHooksStarted => &WORKFLOW_HOOKS_STARTED,
            Self::WorkflowHooksNotStarted => &WORKFLOW_HOOKS_NOT_STARTED,
            Self::WorkflowSignals => &WORKFLOW_SIGNALS,
            Self::RetentionPinnedRanges => &RETENTION_PINNED_RANGES,
            Self::RetentionPinnedOldestOpenAge => &RETENTION_PINNED_OLDEST_OPEN_AGE,
            Self::RetentionClockNotCounted => &RETENTION_CLOCK_NOT_COUNTED,
            Self::EventsDropped => &EVENTS_DROPPED,
            Self::SeriesDropped => &SERIES_DROPPED,
            Self::HandlerErrors => &HANDLER_ERRORS,
            Self::HandlerDropped => &HANDLER_DROPPED,
            Self::WorkerInfo => &WORKER_INFO,
            Self::TaskSent => &TASK_SENT,
            Self::TaskSendDuration => &TASK_SEND_DURATION,
            Self::WorkflowStarted => &WORKFLOW_STARTED,
            Self::WorkflowStartDuration => &WORKFLOW_START_DURATION,
            Self::QueueTasks => &QUEUE_TASKS,
            Self::QueueWaitingMoreThan => &QUEUE_WAITING_MORE_THAN,
            Self::QueueOldestWaitingAge => &QUEUE_OLDEST_WAITING_AGE,
            Self::WorkflowWakeUpsWaiting => &WORKFLOW_WAKE_UPS_WAITING,
            Self::WorkflowWakeUpsOldestWaitingAge => &WORKFLOW_WAKE_UPS_OLDEST_WAITING_AGE,
            Self::FleetWorkers => &FLEET_WORKERS,
            Self::FleetWorkersTelemetryDown => &FLEET_WORKERS_TELEMETRY_DOWN,
            Self::FleetSeats => &FLEET_SEATS,
            Self::FleetSeatsInUse => &FLEET_SEATS_IN_USE,
            Self::FleetUnservedClasses => &FLEET_UNSERVED_CLASSES,
            Self::Workflows => &WORKFLOWS,
            Self::WorkflowOpenWaits => &WORKFLOW_OPEN_WAITS,
            Self::ScheduleLastRunAge => &SCHEDULE_LAST_RUN_AGE,
            Self::FleetQueryDuration => &FLEET_QUERY_DURATION,
            Self::FleetQueryErrors => &FLEET_QUERY_ERRORS,
            Self::FleetQueryFailed => &FLEET_QUERY_FAILED,
        }
    }
}

// ---------------------------------------------------------------------------
// Labels
// ---------------------------------------------------------------------------

const TASK: LabelSpec = LabelSpec {
    name: LabelName::Task,
    values: LabelValues::Declared(DeclaredSource::TaskNames),
};
const QUEUE: LabelSpec = LabelSpec {
    name: LabelName::Queue,
    values: LabelValues::Declared(DeclaredSource::QueueNames),
};
const WORKFLOW: LabelSpec = LabelSpec {
    name: LabelName::Workflow,
    values: LabelValues::Declared(DeclaredSource::WorkflowNames),
};
const SCHEDULE: LabelSpec = LabelSpec {
    name: LabelName::Schedule,
    values: LabelValues::Declared(DeclaredSource::ScheduleNames),
};
const EXECUTION: LabelSpec = LabelSpec {
    name: LabelName::Execution,
    values: <ExecutionMode as LabelValue>::VALUES,
};
const CHILD_EXECUTION: LabelSpec = LabelSpec {
    name: LabelName::ChildExecution,
    values: <ExecutionMode as LabelValue>::VALUES,
};
const OUTCOME: LabelSpec = LabelSpec {
    name: LabelName::Outcome,
    values: <TaskAttemptOutcome as LabelValue>::VALUES,
};
const ERROR_CODE: LabelSpec = LabelSpec {
    name: LabelName::ErrorCode,
    values: ERROR_CODE_VALUES,
};
/// The `error_code` label of a retry: never the empty text.
const CAUSE_CODE: LabelSpec = LabelSpec {
    name: LabelName::ErrorCode,
    values: CAUSE_CODE_VALUES,
};
const QUERY: LabelSpec = LabelSpec {
    name: LabelName::Query,
    values: <FleetQuery as LabelValue>::VALUES,
};

// ---------------------------------------------------------------------------
// Metrics
// ---------------------------------------------------------------------------

static TASK_ATTEMPTS: MetricSpec = MetricSpec {
    name: "perennial.task.attempts",
    kind: MetricKind::Counter,
    unit: MetricUnit::Count,
    recorder: Recorder::Worker,
    help: "Attempts that ended with a known outcome, by task, execution class, outcome and error code. A stopped attempt (outcome CANCELLED) has no error code.",
    labels: &[TASK, EXECUTION, OUTCOME, ERROR_CODE],
};

static TASK_ATTEMPTS_END_NOT_KNOWN: MetricSpec = MetricSpec {
    name: "perennial.task.attempts.end_not_known",
    kind: MetricKind::Counter,
    unit: MetricUnit::Count,
    recorder: Recorder::Worker,
    help: "Attempts whose child was killed before its exit was seen; recovery decides the row.",
    labels: &[TASK, QUEUE, EXECUTION],
};

static TASK_RUN_DURATION: MetricSpec = MetricSpec {
    name: "perennial.task.run.duration",
    kind: MetricKind::Histogram(&DURATION_BUCKET_BOUNDS),
    unit: MetricUnit::Seconds,
    recorder: Recorder::Worker,
    help: "Time from the placement of an attempt on a child to the end that the worker saw, with the frame transit.",
    labels: &[TASK, EXECUTION, OUTCOME],
};

static TASK_QUEUE_DURATION: MetricSpec = MetricSpec {
    name: "perennial.task.queue.duration",
    kind: MetricKind::Histogram(&DURATION_BUCKET_BOUNDS),
    unit: MetricUnit::Seconds,
    recorder: Recorder::Worker,
    help: "Time from the due time of a task to its claim, both from the database.",
    labels: &[QUEUE, EXECUTION],
};

static TASK_SLOT_WAIT_DURATION: MetricSpec = MetricSpec {
    name: "perennial.task.slot_wait.duration",
    kind: MetricKind::Histogram(&COMPACT_BUCKET_BOUNDS),
    unit: MetricUnit::Seconds,
    recorder: Recorder::Worker,
    help: "Time from the claim result in the worker to the placement of the attempt on a child.",
    labels: &[EXECUTION],
};

static TASK_RECORD_DURATION: MetricSpec = MetricSpec {
    name: "perennial.task.record.duration",
    kind: MetricKind::Histogram(&COMPACT_BUCKET_BOUNDS),
    unit: MetricUnit::Seconds,
    recorder: Recorder::Worker,
    help: "Time from the end that the worker saw to the end of the outcome write.",
    labels: &[EXECUTION],
};

static TASK_RETRIES: MetricSpec = MetricSpec {
    name: "perennial.task.retries",
    kind: MetricKind::Counter,
    unit: MetricUnit::Count,
    recorder: Recorder::Worker,
    help: "Attempts whose outcome write scheduled a retry, by the error code that ended the attempt. A retry always has a code.",
    labels: &[TASK, QUEUE, CAUSE_CODE],
};

static TASK_CLAIMS_RELEASED: MetricSpec = MetricSpec {
    name: "perennial.task.claims.released",
    kind: MetricKind::Counter,
    unit: MetricUnit::Count,
    recorder: Recorder::Worker,
    help: "Claimed tasks that the worker released or dropped before they ran, by reason.",
    labels: &[LabelSpec {
        name: LabelName::Reason,
        values: <ClaimReleaseReason as LabelValue>::VALUES,
    }],
};

static TASK_BEGINS_REFUSED: MetricSpec = MetricSpec {
    name: "perennial.task.begins.refused",
    kind: MetricKind::Counter,
    unit: MetricUnit::Count,
    recorder: Recorder::Worker,
    help: "Begins of claimed attempts that the database refused with nothing counted for their run, by SQLSTATE: the cause is not of the run, or no begin of the same claim pass showed that it is. The attempt waits again after the release delay and uses no attempt, so a count that keeps rising needs an operator.",
    labels: &[LabelSpec {
        name: LabelName::Sqlstate,
        values: <RefusedBeginState as LabelValue>::VALUES,
    }],
};

static END_PATH_RETRIES: MetricSpec = MetricSpec {
    name: "perennial.end_path.retries",
    kind: MetricKind::Counter,
    unit: MetricUnit::Count,
    recorder: Recorder::Worker,
    help: "End writes of attempts and of wake-ups that were sent again, by cause: a send that failed in a way that may clear, a full queue of the end batcher, or a lock that another transaction holds.",
    labels: &[
        LabelSpec {
            name: LabelName::ResendCause,
            values: <ResendCause as LabelValue>::VALUES,
        },
    ],
};

static END_PATH_HELD_BYTES: MetricSpec = MetricSpec {
    name: "perennial.end_path.held_bytes",
    kind: MetricKind::Gauge,
    unit: MetricUnit::Bytes,
    recorder: Recorder::Worker,
    help: "Bytes of attempt ends and wake-up ends that the worker holds while their writes run. The ends among them that wait for a resend take at most the byte bound of its held end store.",
    labels: &[],
};

static END_PATH_HELD_ENDS: MetricSpec = MetricSpec {
    name: "perennial.end_path.held_ends",
    kind: MetricKind::Gauge,
    unit: MetricUnit::Count,
    recorder: Recorder::Worker,
    help: "Attempt ends and wake-up ends that the worker holds while their writes run. The worker claims no more while they are as many as its seats.",
    labels: &[],
};

static END_PATH_HELD_ENDS_REFUSED: MetricSpec = MetricSpec {
    name: "perennial.end_path.held_ends.refused",
    kind: MetricKind::Counter,
    unit: MetricUnit::Count,
    recorder: Recorder::Worker,
    help: "Ends whose send failed and that the held end store did not keep for a resend because the byte bound of the store was reached. The worker stops by the liveness rule and recovery writes the rows.",
    labels: &[],
};

static END_PATH_SPAN_ENDED: MetricSpec = MetricSpec {
    name: "perennial.end_path.span_ended",
    kind: MetricKind::Counter,
    unit: MetricUnit::Count,
    recorder: Recorder::Worker,
    help: "Ends whose end-write span ended before a send applied; stale recovery decides each row.",
    labels: &[],
};

static RECOVERY_ROWS: MetricSpec = MetricSpec {
    name: "perennial.recovery.rows",
    kind: MetricKind::Counter,
    unit: MetricUnit::Count,
    recorder: Recorder::Worker,
    help: "Rows that a reaper pass of the worker changed, by action.",
    labels: &[LabelSpec {
        name: LabelName::Action,
        values: <ReaperAction as LabelValue>::VALUES,
    }],
};

static RECOVERY_PASS_FAILURES: MetricSpec = MetricSpec {
    name: "perennial.recovery.pass.failures",
    kind: MetricKind::Counter,
    unit: MetricUnit::Count,
    recorder: Recorder::Worker,
    help: "Recovery pass steps of the worker that failed, by step",
    labels: &[LabelSpec {
        name: LabelName::Step,
        values: <PassFailure as LabelValue>::VALUES,
    }],
};

static RECOVERY_RUNS_WAITING_FOR_PARTITION: MetricSpec = MetricSpec {
    name: "perennial.recovery.runs.waiting_for_partition",
    kind: MetricKind::Gauge,
    unit: MetricUnit::Count,
    recorder: Recorder::Worker,
    help: "Runs whose timer passed and that the last pass of the worker did not settle, because a \
           partition of the run is missing, by recovery step. Each worker \
           counts the same runs: take the maximum over the workers.",
    labels: &[LabelSpec {
        name: LabelName::Step,
        values: <DeadlineStep as LabelValue>::VALUES,
    }],
};

static TASKS_NOT_SHARED: MetricSpec = MetricSpec {
    name: "perennial.tasks.not_shared",
    kind: MetricKind::Gauge,
    unit: MetricUnit::Count,
    recorder: Recorder::Worker,
    help: "Tasks whose runs do not all share a process, because a shared child process died or \
           an operator set it. The value is 1 for each task and placement, and 0 when it ended. \
           Each worker reports the same tasks: take the maximum over the workers.",
    labels: &[
        TASK,
        LabelSpec {
            name: LabelName::Placement,
            values: <PlacementLabel as LabelValue>::VALUES,
        },
    ],
};

static WORKFLOW_WAKE_UPS: MetricSpec = MetricSpec {
    name: "perennial.workflow.wake_ups",
    kind: MetricKind::Counter,
    unit: MetricUnit::Count,
    recorder: Recorder::Worker,
    help: "Wake-ups of workflow runs whose end this worker saw, by workflow and seat end. The seat end tells if the run waits, ended, or was quarantined. This worker wrote the end, or settled the child exit that owed it.",
    labels: &[
        WORKFLOW,
        LabelSpec {
            name: LabelName::SeatEnd,
            values: <SeatEndCode as LabelValue>::VALUES,
        },
    ],
};

static WORKFLOW_WAKE_UPS_UNWRITTEN: MetricSpec = MetricSpec {
    name: "perennial.workflow.wake_ups.unwritten",
    kind: MetricKind::Counter,
    unit: MetricUnit::Count,
    recorder: Recorder::Worker,
    help: "Wake-ups for which this worker holds no written end; recovery decides each run. By cause: the end is not known, the wake-up was not dispatched, or it was not begun.",
    labels: &[
        LabelSpec {
            name: LabelName::WakeUpCause,
            values: <WakeUpUnwrittenCause as LabelValue>::VALUES,
        },
    ],
};

static WORKFLOW_WAKE_UP_BEGINS_REFUSED: MetricSpec = MetricSpec {
    name: "perennial.workflow.wake_up.begins.refused",
    kind: MetricKind::Counter,
    unit: MetricUnit::Count,
    recorder: Recorder::Worker,
    help: "Begins of claimed wake-ups that the database refused for a cause that stays, by SQLSTATE. The wake-up waits again after a delay that grows. In a pass that began another wake-up the refusal also counts toward the quarantine of its run, so a count that keeps rising needs an operator.",
    labels: &[LabelSpec {
        name: LabelName::Sqlstate,
        values: <RefusedBeginState as LabelValue>::VALUES,
    }],
};

static WORKFLOW_WAKE_UP_DURATION: MetricSpec = MetricSpec {
    name: "perennial.workflow.wake_up.duration",
    kind: MetricKind::Histogram(&DURATION_BUCKET_BOUNDS),
    unit: MetricUnit::Seconds,
    recorder: Recorder::Worker,
    help: "Time from the placement of a wake-up on a child to its end that the worker saw, by workflow and execution class.",
    labels: &[WORKFLOW, EXECUTION],
};

static WORKFLOW_STEPS_RECORDED: MetricSpec = MetricSpec {
    name: "perennial.workflow.steps.recorded",
    kind: MetricKind::Counter,
    unit: MetricUnit::Count,
    recorder: Recorder::Worker,
    help: "Steps that the wake-ups of this worker recorded.",
    labels: &[],
};

static SCHEDULE_FIRES_REFUSED: MetricSpec = MetricSpec {
    name: "perennial.schedule.fires.refused",
    kind: MetricKind::Counter,
    unit: MetricUnit::Count,
    recorder: Recorder::Worker,
    help: "Fire times of schedules that the scheduler of this worker refused, by schedule and cause. A schedule that data owns counts under (data_schedule). The schedule moves on and never fires the slot again.",
    labels: &[
        SCHEDULE,
        LabelSpec {
            name: LabelName::RefusalCause,
            values: <ScheduleRefusalCause as LabelValue>::VALUES,
        },
    ],
};

static SCHEDULE_FIRES_DEFERRED: MetricSpec = MetricSpec {
    name: "perennial.schedule.fires.deferred",
    kind: MetricKind::Counter,
    unit: MetricUnit::Count,
    recorder: Recorder::Worker,
    help: "Times that the scheduler of this worker deferred a due fire time, by schedule and cause. A schedule that data owns counts under (data_schedule). The schedule stays due at that fire time, and each tick that defers it again counts once more.",
    labels: &[
        SCHEDULE,
        LabelSpec {
            name: LabelName::DeferralCause,
            values: <FireDeferralCause as LabelValue>::VALUES,
        },
    ],
};

static RELAY_COMMANDS: MetricSpec = MetricSpec {
    name: "perennial.relay.commands",
    kind: MetricKind::Counter,
    unit: MetricUnit::Count,
    recorder: Recorder::Worker,
    help: "Caller commands that a relay pass of this worker handled, by source database and result. A command that its apply refused counts in perennial.held_calls.refused, not here.",
    labels: &[
        LabelSpec {
            name: LabelName::Source,
            values: <RelaySource as LabelValue>::VALUES,
        },
        LabelSpec {
            name: LabelName::Result,
            values: <RelayResult as LabelValue>::VALUES,
        },
    ],
};

static HELD_CALLS_REFUSED: MetricSpec = MetricSpec {
    name: "perennial.held_calls.refused",
    kind: MetricKind::Counter,
    unit: MetricUnit::Count,
    recorder: Recorder::Worker,
    help: "Calls of tx.after_commit and of an app outbox that a relay pass of this worker refused at their apply, by call and refusal code. The caller transaction committed, and the call never applies. A batch counts once.",
    labels: &[
        LabelSpec {
            name: LabelName::HeldCall,
            values: <HeldCallVerbNotice as LabelValue>::VALUES,
        },
        LabelSpec {
            name: LabelName::RefusalCode,
            values: <HeldCallRefusalNotice as LabelValue>::VALUES,
        },
    ],
};

static CHILDREN_STARTED: MetricSpec = MetricSpec {
    name: "perennial.worker.children.started",
    kind: MetricKind::Counter,
    unit: MetricUnit::Count,
    recorder: Recorder::Worker,
    help: "Child processes that sent their ready frame, by execution class.",
    labels: &[CHILD_EXECUTION],
};

static CHILDREN_REPLACED: MetricSpec = MetricSpec {
    name: "perennial.worker.children.replaced",
    kind: MetricKind::Counter,
    unit: MetricUnit::Count,
    recorder: Recorder::Worker,
    help: "Child processes that ended and were replaced, by execution class and reason.",
    labels: &[
        CHILD_EXECUTION,
        LabelSpec {
            name: LabelName::Reason,
            values: <ReplaceReason as LabelValue>::VALUES,
        },
    ],
};

static CHILD_BOOT_DURATION: MetricSpec = MetricSpec {
    name: "perennial.worker.child.boot.duration",
    kind: MetricKind::Histogram(&COMPACT_BUCKET_BOUNDS),
    unit: MetricUnit::Seconds,
    recorder: Recorder::Worker,
    help: "Time from the start of a child process to its ready frame, by execution class.",
    labels: &[CHILD_EXECUTION],
};

static SEATS: MetricSpec = MetricSpec {
    name: "perennial.worker.seats",
    kind: MetricKind::Gauge,
    unit: MetricUnit::Count,
    recorder: Recorder::Worker,
    help: "Seats that the worker runs, by execution class.",
    labels: &[EXECUTION],
};

static SEATS_IN_USE: MetricSpec = MetricSpec {
    name: "perennial.worker.seats.in_use",
    kind: MetricKind::Gauge,
    unit: MetricUnit::Count,
    recorder: Recorder::Worker,
    help: "Seats that hold a task or a workflow wake-up, by execution class.",
    labels: &[EXECUTION],
};

static SLOTS_DOWN: MetricSpec = MetricSpec {
    name: "perennial.worker.slots.down",
    kind: MetricKind::Gauge,
    unit: MetricUnit::Count,
    recorder: Recorder::Worker,
    help: "Child slots that are down, by execution class.",
    labels: &[CHILD_EXECUTION],
};

static CLAIM_PASSES: MetricSpec = MetricSpec {
    name: "perennial.worker.claim.passes",
    kind: MetricKind::Counter,
    unit: MetricUnit::Count,
    recorder: Recorder::Worker,
    help: "Passes of the claim loop, by result.",
    labels: &[LabelSpec {
        name: LabelName::Result,
        values: <ClaimPassResult as LabelValue>::VALUES,
    }],
};

static BEATS_FAILED: MetricSpec = MetricSpec {
    name: "perennial.worker.beats.failed",
    kind: MetricKind::Counter,
    unit: MetricUnit::Count,
    recorder: Recorder::Worker,
    help: "Beats of this worker that failed to commit. The worker stops itself when no beat commits for its self-stop time.",
    labels: &[],
};

static LISTENER_EVENTS: MetricSpec = MetricSpec {
    name: "perennial.worker.listener.events",
    kind: MetricKind::Counter,
    unit: MetricUnit::Count,
    recorder: Recorder::Worker,
    help: "Events of the notice listener of the claim wakes, by event. After a reconnect, notices may be lost and the claim loop polls until the listener serves again; after a stop, the worker stops.",
    labels: &[
        LabelSpec {
            name: LabelName::Event,
            values: <ListenerEvent as LabelValue>::VALUES,
        },
    ],
};

static MEMORY_RSS: MetricSpec = MetricSpec {
    name: "perennial.worker.memory.rss",
    kind: MetricKind::Gauge,
    unit: MetricUnit::Bytes,
    recorder: Recorder::Worker,
    help: "Resident memory of the worker parent, of the task children together, and of the handler child.",
    labels: &[
        LabelSpec {
            name: LabelName::Process,
            values: <MemoryProcess as LabelValue>::VALUES,
        },
    ],
};

static POOL_OVERSIZED_EVICTIONS: MetricSpec = MetricSpec {
    name: "perennial.db.pool.oversized_evictions",
    kind: MetricKind::Counter,
    unit: MetricUnit::Count,
    recorder: Recorder::Worker,
    help: "Pooled database connections of the worker parent that were closed when they were given back, because a statement on them sent more than 8 MiB of parameters or read a row of more than 8 MiB.",
    labels: &[],
};

static FEED_EVENTS: MetricSpec = MetricSpec {
    name: "perennial.feed.events",
    kind: MetricKind::Counter,
    unit: MetricUnit::Count,
    recorder: Recorder::Worker,
    help: "Feed events that the sequencer of this worker moved into the feed, by kind. Only the sequencer that holds the sequencer lock moves events, so the sum over the workers is each event once.",
    labels: &[
        LabelSpec {
            name: LabelName::Kind,
            values: <FeedEventKind as LabelValue>::VALUES,
        },
    ],
};

static FEED_SEQUENCER_GROUPS: MetricSpec = MetricSpec {
    name: "perennial.feed.sequencer.groups",
    kind: MetricKind::Counter,
    unit: MetricUnit::Count,
    recorder: Recorder::Worker,
    help: "Groups of feed events (one per writing statement) that the sequencer of this worker moved into the feed.",
    labels: &[],
};

static FEED_SEQUENCER_STALLED_FOR: MetricSpec = MetricSpec {
    name: "perennial.feed.sequencer.stalled_for",
    kind: MetricKind::Gauge,
    unit: MetricUnit::Seconds,
    recorder: Recorder::Worker,
    help: "Time that a feed group has waited to be sequenced at least, as the reads of this worker saw it; 0 when none waits.",
    labels: &[],
};

static FEED_PENDING_GROUPS: MetricSpec = MetricSpec {
    name: "perennial.feed.pending.groups",
    kind: MetricKind::Gauge,
    unit: MetricUnit::Count,
    recorder: Recorder::Worker,
    help: "Feed groups that wait to be sequenced at the last read of this worker; the count stops at 100000.",
    labels: &[],
};

static RUNS_ENDED: MetricSpec = MetricSpec {
    name: "perennial.runs.ended",
    kind: MetricKind::Counter,
    unit: MetricUnit::Count,
    recorder: Recorder::Worker,
    help: "Runs that ended, by family and end kind, counted by the worker whose sequencer moved the event. The sum over the workers is each end once.",
    labels: &[
        LabelSpec {
            name: LabelName::Family,
            values: <RunFamily as LabelValue>::VALUES,
        },
        LabelSpec {
            name: LabelName::End,
            values: <RunEndKind as LabelValue>::VALUES,
        },
    ],
};

static WORKFLOW_QUARANTINES: MetricSpec = MetricSpec {
    name: "perennial.workflow.quarantines",
    kind: MetricKind::Counter,
    unit: MetricUnit::Count,
    recorder: Recorder::Worker,
    help: "Workflow runs that were quarantined, by reason, counted by the worker whose sequencer moved the event. The sum over the workers is each quarantine once.",
    labels: &[
        LabelSpec {
            name: LabelName::Reason,
            values: <QuarantineReason as LabelValue>::VALUES,
        },
    ],
};

static WORKFLOW_HOOKS_STARTED: MetricSpec = MetricSpec {
    name: "perennial.workflow.hooks.started",
    kind: MetricKind::Counter,
    unit: MetricUnit::Count,
    recorder: Recorder::Worker,
    help: "End hooks that started a run, by the family of that run, counted by the worker whose sequencer moved the event. The sum over the workers is each hook once.",
    labels: &[
        LabelSpec {
            name: LabelName::Family,
            values: <RunFamily as LabelValue>::VALUES,
        },
    ],
};

static WORKFLOW_HOOKS_NOT_STARTED: MetricSpec = MetricSpec {
    name: "perennial.workflow.hooks.not_started",
    kind: MetricKind::Counter,
    unit: MetricUnit::Count,
    recorder: Recorder::Worker,
    help: "End hooks that started no run, by cause, counted by the worker whose sequencer moved the event. The sum over the workers is each hook once.",
    labels: &[
        LabelSpec {
            name: LabelName::HookCause,
            values: <HookNotStartedCause as LabelValue>::VALUES,
        },
    ],
};

static WORKFLOW_SIGNALS: MetricSpec = MetricSpec {
    name: "perennial.workflow.signals",
    kind: MetricKind::Counter,
    unit: MetricUnit::Count,
    recorder: Recorder::Worker,
    help: "Accepted signals that a wait took, or that no wait had taken when the run ended, by outcome. An end request is a stored signal and counts too. Counted by the worker whose sequencer moved the event. The sum over the workers is each signal once.",
    labels: &[
        LabelSpec {
            name: LabelName::SignalOutcome,
            values: <SignalOutcome as LabelValue>::VALUES,
        },
    ],
};

static RETENTION_PINNED_RANGES: MetricSpec = MetricSpec {
    name: "perennial.retention.pinned.ranges",
    kind: MetricKind::Gauge,
    unit: MetricUnit::Count,
    recorder: Recorder::Worker,
    help: "Id ranges that an open run keeps past the period of their retention class, at the last read of this worker.",
    labels: &[],
};

static RETENTION_PINNED_OLDEST_OPEN_AGE: MetricSpec = MetricSpec {
    name: "perennial.retention.pinned.oldest_open_age",
    kind: MetricKind::Gauge,
    unit: MetricUnit::Seconds,
    recorder: Recorder::Worker,
    help: "Age of the oldest open run that pins a range, from the time in its id; 0 when no range is pinned by an open run.",
    labels: &[],
};

static RETENTION_CLOCK_NOT_COUNTED: MetricSpec = MetricSpec {
    name: "perennial.retention.clock.not_counted",
    kind: MetricKind::Gauge,
    unit: MetricUnit::Seconds,
    recorder: Recorder::Worker,
    help: "Time that retention does not count at the last purge pass: the server clock stepped ahead, or no worker ran. Records live longer by it.",
    labels: &[],
};

static EVENTS_DROPPED: MetricSpec = MetricSpec {
    name: "perennial.telemetry.events.dropped",
    kind: MetricKind::Counter,
    unit: MetricUnit::Count,
    recorder: Recorder::Worker,
    help: "Notices (on_notice) that did not reach the handler child, by cause.",
    labels: &[LabelSpec {
        name: LabelName::Cause,
        values: <EventDropCause as LabelValue>::VALUES,
    }],
};

static SERIES_DROPPED: MetricSpec = MetricSpec {
    name: "perennial.telemetry.series.dropped",
    kind: MetricKind::Counter,
    unit: MetricUnit::Count,
    recorder: Recorder::Worker,
    help: "Samples that were dropped because their metric holds its greatest number of series, by metric.",
    labels: &[
        LabelSpec {
            name: LabelName::Metric,
            values: <MetricId as LabelValue>::VALUES,
        },
    ],
};

static HANDLER_ERRORS: MetricSpec = MetricSpec {
    name: "perennial.telemetry.handler.errors",
    kind: MetricKind::Counter,
    unit: MetricUnit::Count,
    recorder: Recorder::Worker,
    help: "Notices for which an on_notice handler failed.",
    labels: &[],
};

static HANDLER_DROPPED: MetricSpec = MetricSpec {
    name: "perennial.telemetry.handler.dropped",
    kind: MetricKind::Counter,
    unit: MetricUnit::Count,
    recorder: Recorder::Worker,
    help: "Notices that the full queue of an on_notice handler dropped.",
    labels: &[],
};

static WORKER_INFO: MetricSpec = MetricSpec {
    name: "perennial.worker.info",
    kind: MetricKind::Gauge,
    unit: MetricUnit::Count,
    recorder: Recorder::Worker,
    help: "Always 1. version is the Perennial version of the process; profile is the name of the Worker that the process runs.",
    labels: &[
        LabelSpec {
            name: LabelName::Version,
            values: LabelValues::OneProcessValue(ProcessFact::Version),
        },
        LabelSpec {
            name: LabelName::Profile,
            values: LabelValues::OneProcessValue(ProcessFact::Profile),
        },
    ],
};

static TASK_SENT: MetricSpec = MetricSpec {
    name: "perennial.task.sent",
    kind: MetricKind::Counter,
    unit: MetricUnit::Count,
    recorder: Recorder::Producer,
    help: "Send calls from this producer, by task, queue and result. A call counts once, so a batch of tasks adds 1.",
    labels: &[
        TASK,
        QUEUE,
        LabelSpec {
            name: LabelName::Result,
            values: <CallResult as LabelValue>::VALUES,
        },
    ],
};

static TASK_SEND_DURATION: MetricSpec = MetricSpec {
    name: "perennial.task.send.duration",
    kind: MetricKind::Histogram(&COMPACT_BUCKET_BOUNDS),
    unit: MetricUnit::Seconds,
    recorder: Recorder::Producer,
    help: "Time of one send from this producer.",
    labels: &[QUEUE],
};

static WORKFLOW_STARTED: MetricSpec = MetricSpec {
    name: "perennial.workflow.started",
    kind: MetricKind::Counter,
    unit: MetricUnit::Count,
    recorder: Recorder::Producer,
    help: "Starts of workflow runs from this producer, by workflow and result. A call counts once, so a batch of starts adds 1.",
    labels: &[
        WORKFLOW,
        LabelSpec {
            name: LabelName::Result,
            values: <CallResult as LabelValue>::VALUES,
        },
    ],
};

static WORKFLOW_START_DURATION: MetricSpec = MetricSpec {
    name: "perennial.workflow.start.duration",
    kind: MetricKind::Histogram(&COMPACT_BUCKET_BOUNDS),
    unit: MetricUnit::Seconds,
    recorder: Recorder::Producer,
    help: "Time of one start of a workflow run from this producer.",
    labels: &[WORKFLOW],
};

static QUEUE_TASKS: MetricSpec = MetricSpec {
    name: "perennial.queue.tasks",
    kind: MetricKind::Gauge,
    unit: MetricUnit::Count,
    recorder: Recorder::FleetCollector,
    help: "Live task runs, by queue, execution class and state; a WAITING count past the count limit is in perennial.queue.waiting.more_than instead.",
    labels: &[
        QUEUE,
        EXECUTION,
        LabelSpec {
            name: LabelName::Status,
            values: <LiveTaskStatus as LabelValue>::VALUES,
        },
    ],
};

static QUEUE_WAITING_MORE_THAN: MetricSpec = MetricSpec {
    name: "perennial.queue.waiting.more_than",
    kind: MetricKind::Gauge,
    unit: MetricUnit::Count,
    recorder: Recorder::FleetCollector,
    help: "WAITING tasks of a queue and execution class whose count passed the count limit: the count is more than this value.",
    labels: &[QUEUE, EXECUTION],
};

static QUEUE_OLDEST_WAITING_AGE: MetricSpec = MetricSpec {
    name: "perennial.queue.oldest_waiting.age",
    kind: MetricKind::Gauge,
    unit: MetricUnit::Seconds,
    recorder: Recorder::FleetCollector,
    help: "Age of the oldest due WAITING task, by queue and execution class.",
    labels: &[QUEUE, EXECUTION],
};

static WORKFLOW_WAKE_UPS_WAITING: MetricSpec = MetricSpec {
    name: "perennial.workflow.wake_ups.waiting",
    kind: MetricKind::Gauge,
    unit: MetricUnit::Count,
    recorder: Recorder::FleetCollector,
    help: "Due workflow wake-ups that wait to be claimed, by queue and execution class; the count stops at 100000. A run that sleeps has no due wake-up.",
    labels: &[QUEUE, EXECUTION],
};

static WORKFLOW_WAKE_UPS_OLDEST_WAITING_AGE: MetricSpec = MetricSpec {
    name: "perennial.workflow.wake_ups.oldest_waiting.age",
    kind: MetricKind::Gauge,
    unit: MetricUnit::Seconds,
    recorder: Recorder::FleetCollector,
    help: "Age of the oldest due workflow wake-up that waits to be claimed, by queue and execution class.",
    labels: &[QUEUE, EXECUTION],
};

static FLEET_WORKERS: MetricSpec = MetricSpec {
    name: "perennial.fleet.workers",
    kind: MetricKind::Gauge,
    unit: MetricUnit::Count,
    recorder: Recorder::FleetCollector,
    help: "Live workers at the last read, by state; a stopped worker and a worker that the reaper declared dead are not counted. serving: no slot is down, or the worker sent no snapshot yet; degraded: one or more slots are down; draining: a drain was requested. A state with no worker is 0.",
    labels: &[LabelSpec {
        name: LabelName::State,
        values: <FleetWorkerState as LabelValue>::VALUES,
    }],
};

static FLEET_WORKERS_TELEMETRY_DOWN: MetricSpec = MetricSpec {
    name: "perennial.fleet.workers.telemetry_down",
    kind: MetricKind::Gauge,
    unit: MetricUnit::Count,
    recorder: Recorder::FleetCollector,
    help: "Live workers whose metrics endpoint is down.",
    labels: &[],
};

static FLEET_SEATS: MetricSpec = MetricSpec {
    name: "perennial.fleet.seats",
    kind: MetricKind::Gauge,
    unit: MetricUnit::Count,
    recorder: Recorder::FleetCollector,
    help: "Seats of the live workers, by execution class.",
    labels: &[EXECUTION],
};

static FLEET_SEATS_IN_USE: MetricSpec = MetricSpec {
    name: "perennial.fleet.seats.in_use",
    kind: MetricKind::Gauge,
    unit: MetricUnit::Count,
    recorder: Recorder::FleetCollector,
    help: "Seats of the live workers that hold a task or a workflow wake-up, by execution class.",
    labels: &[EXECUTION],
};

static FLEET_UNSERVED_CLASSES: MetricSpec = MetricSpec {
    name: "perennial.fleet.unserved_classes",
    kind: MetricKind::Gauge,
    unit: MetricUnit::Count,
    recorder: Recorder::FleetCollector,
    help: "1 for each queue and execution class with a due WAITING task or a due workflow wake-up that no live worker can claim, 0 when one can. A worker with every seat down or with a drain request claims nothing.",
    labels: &[QUEUE, EXECUTION],
};

static WORKFLOWS: MetricSpec = MetricSpec {
    name: "perennial.workflows",
    kind: MetricKind::Gauge,
    unit: MetricUnit::Count,
    recorder: Recorder::FleetCollector,
    help: "Workflow runs that have not ended, by state.",
    labels: &[LabelSpec {
        name: LabelName::Status,
        values: <LiveWorkflowStatus as LabelValue>::VALUES,
    }],
};

static WORKFLOW_OPEN_WAITS: MetricSpec = MetricSpec {
    name: "perennial.workflow.open_waits",
    kind: MetricKind::Gauge,
    unit: MetricUnit::Count,
    recorder: Recorder::FleetCollector,
    help: "Open waits of the workflow runs, by the kind of the step that waits. A kind with no open wait is 0.",
    labels: &[LabelSpec {
        name: LabelName::WaitKind,
        values: <OpenWaitKind as LabelValue>::VALUES,
    }],
};

static SCHEDULE_LAST_RUN_AGE: MetricSpec = MetricSpec {
    name: "perennial.schedule.last_run.age",
    kind: MetricKind::Gauge,
    unit: MetricUnit::Seconds,
    recorder: Recorder::FleetCollector,
    help: "Time since the last run of a schedule, by schedule. The schedules that data owns count together under (data_schedule), with the age of the newest run among them.",
    labels: &[SCHEDULE],
};

static FLEET_QUERY_DURATION: MetricSpec = MetricSpec {
    name: "perennial.fleet.query.duration",
    kind: MetricKind::Histogram(&COMPACT_BUCKET_BOUNDS),
    unit: MetricUnit::Seconds,
    recorder: Recorder::FleetCollector,
    help: "Time of one database query of the fleet collector, by query. class_coverage runs no query of its own and has no series.",
    labels: &[QUERY],
};

static FLEET_QUERY_ERRORS: MetricSpec = MetricSpec {
    name: "perennial.fleet.query.errors",
    kind: MetricKind::Counter,
    unit: MetricUnit::Count,
    recorder: Recorder::FleetCollector,
    help: "Database queries of the fleet collector that failed or passed their time limit, by query. class_coverage runs no query of its own and stays 0.",
    labels: &[QUERY],
};

static FLEET_QUERY_FAILED: MetricSpec = MetricSpec {
    name: "perennial.fleet.query.failed",
    kind: MetricKind::Gauge,
    unit: MetricUnit::Count,
    recorder: Recorder::FleetCollector,
    help: "1 when the last run of a query of the fleet collector failed or passed its time limit, 0 when it answered, by query. class_coverage is derived from oldest_waiting, wake_up_backlog and workers, and is 1 when one of them failed.",
    labels: &[QUERY],
};

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;
    use crate::telemetry::labels::group_texts;

    /// The committed text of the catalog.
    const CATALOG_SNAPSHOT: &str = include_str!("catalog_snapshot.txt");

    /// The catalog text of the values of one label.
    fn values_text(values: LabelValues) -> String {
        let quoted = |texts: Vec<&'static str>| -> String {
            texts
                .iter()
                .map(|text| format!("{text:?}"))
                .collect::<Vec<String>>()
                .join(" ")
        };
        let declared = |source: DeclaredSource| -> String {
            let closed: Vec<String> = source
                .closed_values_after_fallback()
                .iter()
                .map(|text| format!("{text:?}"))
                .collect();
            let closed_text = match closed.is_empty() {
                true => String::new(),
                false => format!(", then {}", closed.join(" ")),
            };
            format!(
                "declared {}, fallback {:?}{closed_text}",
                source.description(),
                source.fallback()
            )
        };
        match values {
            LabelValues::Fixed(groups) => quoted(group_texts(groups)),
            LabelValues::Declared(source) => declared(source),
            LabelValues::FixedThenDeclared(groups, source) => {
                format!("{} then {}", quoted(group_texts(groups)), declared(source))
            }
            LabelValues::OneProcessValue(fact) => {
                format!("the {} of the process", fact.description())
            }
        }
    }

    /// The text of the catalog: one block per metric, in catalog order.
    fn catalog_text() -> String {
        let mut text = String::new();
        for id in MetricId::ALL {
            let spec = id.spec();
            text.push_str(&format!("{}\n", spec.name));
            text.push_str(&format!("  prometheus: {}\n", spec.prometheus_name()));
            text.push_str(&format!("  kind: {}\n", spec.kind.prometheus_type()));
            text.push_str(&format!("  unit: {}\n", spec.unit.symbol()));
            text.push_str(&format!("  recorder: {}\n", spec.recorder.as_str()));
            text.push_str(&format!("  help: {}\n", spec.help));
            match spec.kind {
                MetricKind::Histogram(bounds) => {
                    let bounds: Vec<String> =
                        bounds.iter().map(|bound| seconds_text(*bound)).collect();
                    text.push_str(&format!("  buckets: {}\n", bounds.join(" ")));
                }
                MetricKind::Counter | MetricKind::Gauge => {}
            }
            for label in spec.labels {
                text.push_str(&format!(
                    "  label {} ({}): {}\n",
                    label.name.prometheus_name(),
                    label.name.attribute_key(),
                    values_text(label.values),
                ));
            }
        }
        text
    }

    /// `PERENNIAL_UPDATE_METRIC_CATALOG=1` writes the snapshot in place of the comparison.
    #[test]
    fn the_catalog_is_its_snapshot() {
        let text = catalog_text();
        if std::env::var_os("PERENNIAL_UPDATE_METRIC_CATALOG").is_some() {
            let path = concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/src/telemetry/catalog_snapshot.txt"
            );
            std::fs::write(path, text).expect("the snapshot file is written");
            return;
        }
        assert!(
            text == CATALOG_SNAPSHOT,
            "the catalog differs from catalog_snapshot.txt (PERENNIAL_UPDATE_METRIC_CATALOG=1 writes it); the catalog text is:\n{text}",
        );
    }

    #[test]
    fn the_workflow_started_help_names_the_batch_fact() {
        assert!(
            WORKFLOW_STARTED
                .help
                .contains("A call counts once, so a batch of starts adds 1."),
            "{}",
            WORKFLOW_STARTED.help
        );
    }

    #[test]
    fn metric_ids_follow_their_declaration_order() {
        for (index, id) in MetricId::ALL.iter().enumerate() {
            assert_eq!(*id as usize, index, "{id:?}");
        }
    }

    /// A Prometheus metric or label name: `[a-zA-Z_][a-zA-Z0-9_]*`.
    fn is_prometheus_name(name: &str) -> bool {
        name.chars()
            .next()
            .is_some_and(|first| first.is_ascii_alphabetic() || first == '_')
            && name
                .chars()
                .all(|character| character.is_ascii_alphanumeric() || character == '_')
    }

    #[test]
    fn names_are_unique_and_prometheus_names_are_valid() {
        let mut names = HashSet::new();
        let mut prometheus_names = HashSet::new();
        for id in MetricId::ALL {
            let spec = id.spec();
            assert!(names.insert(spec.name), "{}", spec.name);
            let prometheus_name = spec.prometheus_name();
            assert!(is_prometheus_name(&prometheus_name), "{prometheus_name}");
            assert!(
                prometheus_names.insert(prometheus_name.clone()),
                "{prometheus_name}"
            );
            assert!(!spec.help.is_empty(), "{}", spec.name);
            assert!(!spec.help.contains('\n'), "{}", spec.name);
        }
    }

    #[test]
    fn labels_are_unique_per_metric_with_unique_fixed_values() {
        for id in MetricId::ALL {
            let spec = id.spec();
            let mut labels = HashSet::new();
            for label in spec.labels {
                assert!(labels.insert(label.name), "{} {:?}", spec.name, label.name);
                assert!(is_prometheus_name(label.name.prometheus_name()));
                assert!(label.name.prometheus_name() != "le", "{}", spec.name);
                let fixed = match label.values {
                    LabelValues::Fixed(groups) | LabelValues::FixedThenDeclared(groups, _) => {
                        group_texts(groups)
                    }
                    LabelValues::Declared(_) | LabelValues::OneProcessValue(_) => Vec::new(),
                };
                let unique: HashSet<&str> = fixed.iter().copied().collect();
                assert_eq!(unique.len(), fixed.len(), "{} {:?}", spec.name, label.name);
            }
        }
    }

    #[test]
    fn task_ids_host_names_and_messages_are_never_labels() {
        for id in MetricId::ALL {
            for label in id.spec().labels {
                let name = label.name.prometheus_name();
                assert!(
                    !matches!(name, "task_id" | "host" | "hostname" | "message" | "error"),
                    "{} {name}",
                    id.spec().name
                );
            }
        }
    }

    #[test]
    fn bucket_bounds_increase_and_print_as_seconds() {
        for bounds in [&DURATION_BUCKET_BOUNDS[..], &COMPACT_BUCKET_BOUNDS[..]] {
            for pair in bounds.windows(2) {
                assert!(pair[0] < pair[1], "{pair:?}");
            }
        }
        assert_eq!(seconds_text(Duration::from_millis(5)), "0.005");
        assert_eq!(seconds_text(Duration::from_millis(2_500)), "2.5");
        assert_eq!(seconds_text(Duration::from_secs(86_400)), "86400");
        assert_eq!(seconds_text(Duration::from_nanos(1)), "0.000000001");
    }

    #[test]
    fn the_prometheus_name_adds_the_unit_and_the_counter_suffix() {
        assert_eq!(
            MetricId::TaskAttempts.spec().prometheus_name(),
            "perennial_task_attempts_total"
        );
        assert_eq!(
            MetricId::TaskRunDuration.spec().prometheus_name(),
            "perennial_task_run_duration_seconds"
        );
        assert_eq!(
            MetricId::MemoryRss.spec().prometheus_name(),
            "perennial_worker_memory_rss_bytes"
        );
        assert_eq!(
            MetricId::Seats.spec().prometheus_name(),
            "perennial_worker_seats"
        );
    }

    /// A name that already ends with its unit gets the unit once.
    #[test]
    fn the_prometheus_name_does_not_repeat_a_unit_that_ends_the_name() {
        assert_eq!(
            MetricId::EndPathHeldBytes.spec().prometheus_name(),
            "perennial_end_path_held_bytes"
        );
        let unit_inside_a_word = MetricSpec {
            name: "perennial.test.megabytes",
            ..*MetricId::EndPathHeldBytes.spec()
        };
        assert_eq!(
            unit_inside_a_word.prometheus_name(),
            "perennial_test_megabytes_bytes"
        );
    }
}
