//! The labels of the metrics: their names, and the closed set of values of
//! each label.
//!
//! A label value is never free text. Each label takes its values from one
//! closed set ([`LabelValues`]):
//! - a set fixed in the core: one value per variant of a closed enum, or one
//!   value per member of a code catalog;
//! - the names that the worker declares at start, and one fallback value
//!   that stands for every name outside them;
//! - fixed values, then declared names (the `error_code` label);
//! - the one value of the process (the labels of `perennial.worker.info`).
//!
//! A task id, a host name and an error message are never label values.
//!
//! A type that implements [`LabelValue`] is the value of one label set. A
//! metric handle takes its label values as these types, so a value outside
//! the set of its label does not type-check.

use crate::broker::schedules::ScheduleRefusalCause;
use crate::catalog::{
    BuiltInCode, CodeCatalog, CodeEnum, QuarantineReason, RunEndKind, SeatEndCode,
};
use crate::events::{HeldCallRefusalNotice, HeldCallVerbNotice};
use crate::feed::packed::FeedEventKind;
use crate::feed::refusal_codes;
use crate::telemetry::catalog::MetricId;
use crate::workflow_engine::hooks::model::HookNotStartedCause;
use crate::{ExecutionMode, TaskAttemptOutcome, UNDECLARED_LABEL};

/// The name of a label.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LabelName {
    Task,
    Queue,
    Execution,
    ChildExecution,
    Outcome,
    ErrorCode,
    Reason,
    Action,
    Step,
    Result,
    Process,
    Cause,
    Metric,
    Version,
    Profile,
    Status,
    State,
    Schedule,
    Query,
    SeatEnd,
    WakeUpCause,
    RefusalCause,
    Source,
    ResendCause,
    Kind,
    Workflow,
    Family,
    End,
    HookCause,
    Event,
    SignalOutcome,
    WaitKind,
    Sqlstate,
    HeldCall,
    RefusalCode,
}

impl LabelName {
    /// The Prometheus label name.
    pub fn prometheus_name(self) -> &'static str {
        match self {
            Self::Task => "task",
            Self::Queue => "queue",
            Self::Execution => "execution",
            Self::ChildExecution => "execution",
            Self::Outcome => "outcome",
            Self::ErrorCode => "error_code",
            Self::Reason => "reason",
            Self::Action => "action",
            Self::Step => "step",
            Self::Result => "result",
            Self::Process => "process",
            Self::Cause => "cause",
            Self::Metric => "metric",
            Self::Version => "version",
            Self::Profile => "profile",
            Self::Status => "status",
            Self::State => "state",
            Self::Schedule => "schedule",
            Self::Query => "query",
            Self::SeatEnd => "seat_end",
            Self::WakeUpCause => "cause",
            Self::RefusalCause => "cause",
            Self::Source => "source",
            Self::ResendCause => "cause",
            Self::Kind => "kind",
            Self::Workflow => "workflow",
            Self::Family => "family",
            Self::End => "end",
            Self::HookCause => "cause",
            Self::Event => "event",
            Self::SignalOutcome => "outcome",
            Self::WaitKind => "kind",
            Self::Sqlstate => "sqlstate",
            Self::HeldCall => "call",
            Self::RefusalCode => "code",
        }
    }

    /// The OpenTelemetry attribute key. The keys that a span also carries
    /// are the span's keys (`perennial.task.name`, `perennial.queue`,
    /// `perennial.task.execution`, `error.type`).
    pub fn attribute_key(self) -> &'static str {
        match self {
            Self::Task => "perennial.task.name",
            Self::Queue => "perennial.queue",
            Self::Execution => "perennial.task.execution",
            Self::ChildExecution => "perennial.child.execution",
            Self::Outcome => "perennial.task.outcome",
            Self::ErrorCode => "error.type",
            Self::Reason => "perennial.reason",
            Self::Action => "perennial.recovery.action",
            Self::Step => "perennial.recovery.step",
            Self::Result => "perennial.result",
            Self::Process => "perennial.process",
            Self::Cause => "perennial.drop.cause",
            Self::Metric => "perennial.metric",
            Self::Version => "perennial.version",
            Self::Profile => "perennial.worker.profile",
            Self::Status => "perennial.status",
            Self::State => "perennial.worker.state",
            Self::Schedule => "perennial.schedule",
            Self::Query => "perennial.collector.query",
            Self::SeatEnd => "perennial.workflow.seat_end",
            Self::WakeUpCause => "perennial.workflow.wake_up.cause",
            Self::RefusalCause => "perennial.schedule.refusal.cause",
            Self::Source => "perennial.relay.source",
            Self::ResendCause => "perennial.end_path.resend_cause",
            Self::Kind => "perennial.feed.kind",
            Self::Workflow => "perennial.workflow.name",
            Self::Family => "perennial.run.family",
            Self::End => "perennial.run.end",
            Self::HookCause => "perennial.workflow.hook.cause",
            Self::Event => "perennial.listener.event",
            Self::SignalOutcome => "perennial.workflow.signal.outcome",
            Self::WaitKind => "perennial.workflow.wait.kind",
            Self::Sqlstate => "db.response.status_code",
            Self::HeldCall => "perennial.held_call",
            Self::RefusalCode => "perennial.held_call.refusal.code",
        }
    }
}

/// One group of fixed label values.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValueGroup {
    /// The listed values, in order.
    Listed(&'static [&'static str]),
    /// The wire values of the members of one code catalog, in member order.
    Codes(CodeCatalog),
    /// The OpenTelemetry names of the metrics of the catalog, in the order
    /// of [`MetricId::ALL`].
    MetricNames,
    /// The wire text of each built-in code of the closed catalog
    /// ([`BuiltInCode`]), in catalog order.
    BuiltInCodes,
    /// The wire text of each seat end code ([`SeatEndCode`]), in catalog
    /// order.
    SeatEnds,
    /// The wire text of each cause of a refused schedule fire
    /// ([`ScheduleRefusalCause`]), in catalog order.
    ScheduleRefusals,
    /// The wire text of each quarantine reason ([`QuarantineReason`]), in
    /// catalog order.
    QuarantineReasons,
    /// The wire text of each run end kind ([`RunEndKind`]), in catalog order.
    RunEnds,
    /// The wire text of each cause that starts no end hook
    /// ([`HookNotStartedCause`]), in code order.
    HookNotStartedCauses,
    /// The public text of each code with which the apply of a held call can
    /// refuse it, in the order of
    /// [`refusal_codes`](crate::feed::refusal_codes).
    HeldCallRefusals,
}

impl ValueGroup {
    /// The values of the group, in order.
    pub fn texts(self) -> Vec<&'static str> {
        match self {
            Self::Listed(values) => values.to_vec(),
            Self::Codes(catalog) => catalog.members.iter().map(|member| member.value).collect(),
            Self::MetricNames => MetricId::ALL.iter().map(|id| id.spec().name).collect(),
            Self::BuiltInCodes => BuiltInCode::ALL.iter().map(|code| code.as_str()).collect(),
            Self::SeatEnds => SeatEndCode::ALL.iter().map(|code| code.as_str()).collect(),
            Self::ScheduleRefusals => ScheduleRefusalCause::ALL
                .iter()
                .map(|cause| cause.as_str())
                .collect(),
            Self::QuarantineReasons => QuarantineReason::ALL
                .iter()
                .map(|reason| reason.as_str())
                .collect(),
            Self::RunEnds => RunEndKind::ALL.iter().map(|end| end.as_str()).collect(),
            Self::HookNotStartedCauses => HookNotStartedCause::ALL
                .iter()
                .map(|cause| cause.as_str())
                .collect(),
            Self::HeldCallRefusals => refusal_codes::all_texts(),
        }
    }
}

/// The values of the groups, in group order.
pub fn group_texts(groups: &[ValueGroup]) -> Vec<&'static str> {
    groups.iter().flat_map(|group| group.texts()).collect()
}

/// A label whose values are names that the worker declares at start.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DeclaredSource {
    /// The names of the tasks of the worker manifest.
    TaskNames,
    /// The names of the queues of the config.
    QueueNames,
    /// The names of the workflows of the worker manifest.
    WorkflowNames,
    /// The custom error codes that the tasks declare
    /// (`DeclaredErrorCodes` of each task); the fallback is
    /// [`UNDECLARED_LABEL`].
    CustomErrorCodes,
    /// The names of the schedules of the config.
    ScheduleNames,
}

/// The value of the `schedule` label for every schedule that data owns
/// (created at run time). The names of data schedules are user data, so they
/// never become label values.
pub const DATA_SCHEDULE_LABEL: &str = "(data_schedule)";

impl DeclaredSource {
    /// The value that stands for every name outside the declared names.
    pub fn fallback(self) -> &'static str {
        match self {
            Self::TaskNames | Self::WorkflowNames => "(unregistered)",
            Self::QueueNames | Self::ScheduleNames => "(unknown)",
            Self::CustomErrorCodes => UNDECLARED_LABEL,
        }
    }

    /// The closed values that follow the fallback, in order. A source with
    /// none gives an empty list.
    pub fn closed_values_after_fallback(self) -> &'static [&'static str] {
        match self {
            Self::ScheduleNames => &[DATA_SCHEDULE_LABEL],
            Self::TaskNames | Self::QueueNames | Self::WorkflowNames | Self::CustomErrorCodes => {
                &[]
            }
        }
    }

    /// What the names are, for the catalog text.
    pub fn description(self) -> &'static str {
        match self {
            Self::TaskNames => "task names",
            Self::QueueNames => "queue names",
            Self::WorkflowNames => "workflow names",
            Self::CustomErrorCodes => "custom error codes",
            Self::ScheduleNames => "schedule names",
        }
    }
}

/// A label whose one value is a fact of the process.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ProcessFact {
    /// The Perennial version of the process.
    Version,
    /// The name of the `Worker` that the process runs (the `profile`
    /// label).
    Profile,
}

impl ProcessFact {
    /// What the fact is, for the catalog text.
    pub fn description(self) -> &'static str {
        match self {
            Self::Version => "version",
            Self::Profile => "Worker name",
        }
    }
}

/// The closed set of values of one label.
///
/// The position of a value is its index in the value list of the label:
/// - [`LabelValues::Fixed`]: the values of the groups, in group order;
/// - [`LabelValues::Declared`]: the declared names in their order, then the
///   fallback;
/// - [`LabelValues::FixedThenDeclared`]: the fixed values, then the declared
///   names, then the fallback;
/// - [`LabelValues::OneProcessValue`]: position 0 only.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LabelValues {
    /// Values fixed in the core.
    Fixed(&'static [ValueGroup]),
    /// Names declared at start, and the fallback of the source.
    Declared(DeclaredSource),
    /// Fixed values, then names declared at start, then the fallback of the
    /// source.
    FixedThenDeclared(&'static [ValueGroup], DeclaredSource),
    /// The one value of the process.
    OneProcessValue(ProcessFact),
}

/// Who decides the values of a label set.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValueSetOwner {
    /// The core: the values are fixed in the core ([`LabelValues::Fixed`]),
    /// or are the one value of the process
    /// ([`LabelValues::OneProcessValue`]). No fallback value stands for
    /// other values, and the core decides the size of the set.
    Core,
    /// The app: the values are names that the app declares
    /// ([`LabelValues::Declared`], [`LabelValues::FixedThenDeclared`]), and
    /// a fallback value stands for every other name. The app decides the
    /// size of the set.
    App,
}

impl LabelValues {
    /// Who decides the values of the set. Pure.
    pub fn owner(self) -> ValueSetOwner {
        match self {
            Self::Fixed(_) | Self::OneProcessValue(_) => ValueSetOwner::Core,
            Self::Declared(_) | Self::FixedThenDeclared(_, _) => ValueSetOwner::App,
        }
    }
}

/// The value of the `error_code` label for an attempt with no error code
/// (a `COMPLETED` attempt). An empty label value is the same as no label in
/// Prometheus.
pub const NO_ERROR_CODE: &str = "";

/// The fixed values of the `error_code` label: no code, then every
/// built-in code of the closed catalog ([`BuiltInCode`]).
pub const ERROR_CODE_FIXED: &[ValueGroup] = &[
    ValueGroup::Listed(&[NO_ERROR_CODE]),
    ValueGroup::BuiltInCodes,
];

/// The values of the `error_code` label: no code, every built-in task code,
/// the custom codes that the tasks declare, and `undeclared`.
pub const ERROR_CODE_VALUES: LabelValues =
    LabelValues::FixedThenDeclared(ERROR_CODE_FIXED, DeclaredSource::CustomErrorCodes);

/// The fixed values of the `error_code` label of a retry: every built-in
/// code of the closed catalog, never the empty text.
pub const CAUSE_CODE_FIXED: &[ValueGroup] = &[ValueGroup::BuiltInCodes];

/// The values of the `error_code` label of a retry: every built-in task
/// code, the custom codes that the tasks declare, and `undeclared`.
pub const CAUSE_CODE_VALUES: LabelValues =
    LabelValues::FixedThenDeclared(CAUSE_CODE_FIXED, DeclaredSource::CustomErrorCodes);

/// What a send or a start returned (the `result` label of
/// `perennial.task.sent` and `perennial.workflow.started`): `ok`, or the name of
/// the refusal of the call.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CallResult {
    /// The run was sent or started.
    Ok,
    /// The key belongs to another call.
    KeyConflict,
    /// The run limit holds its most open runs.
    RunLimitFull,
    /// The reply was lost: the call may or may not have committed.
    LostReply,
    /// The call is invalid.
    InvalidCall,
    /// The database does not fit the app.
    DeployError,
    /// A condition that may clear stopped the call.
    TransientError,
    /// The attempt that made the call no longer held its claim.
    AttemptLostClaim,
}

impl CallResult {
    pub const ALL: [Self; 8] = [
        Self::Ok,
        Self::KeyConflict,
        Self::RunLimitFull,
        Self::LostReply,
        Self::InvalidCall,
        Self::DeployError,
        Self::TransientError,
        Self::AttemptLostClaim,
    ];
}

impl LabelValue for CallResult {
    const VALUES: LabelValues = LabelValues::Fixed(&[ValueGroup::Listed(&[
        "ok",
        "KEY_CONFLICT",
        "RUN_LIMIT_FULL",
        "LOST_REPLY",
        "INVALID_CALL",
        "DEPLOY_ERROR",
        "TRANSIENT_ERROR",
        "ATTEMPT_LOST_CLAIM",
    ])]);

    fn position(self) -> u32 {
        index_in(&Self::ALL, self)
    }
}

/// The value of one label set.
pub trait LabelValue: Copy {
    /// The value set of the label, as the catalog states it.
    const VALUES: LabelValues;

    /// The position of this value in the value list of its label (see
    /// [`LabelValues`]).
    fn position(self) -> u32;
}

/// The index of `value` in `all`, the list of every value of its type.
///
/// Panics when `all` does not hold `value`: the lists are the `ALL` arrays
/// of closed enums, so a missing value is a defect of the list.
fn index_in<T: PartialEq + Copy>(all: &[T], value: T) -> u32 {
    match all.iter().position(|candidate| *candidate == value) {
        Some(index) => u32::try_from(index).unwrap_or_else(|_| {
            panic!("index_in: index {index} of a closed label list is not a u32")
        }),
        None => panic!("a closed label enum lists every one of its values"),
    }
}

/// A closed label enum: one variant per value, each with its text, in
/// order. The position of a variant is its index.
macro_rules! closed_label {
    (
        $(#[$meta:meta])*
        $name:ident, $count:literal {
            $($(#[$variant_meta:meta])* $variant:ident => $text:literal),+ $(,)?
        }
    ) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
        pub enum $name {
            $($(#[$variant_meta])* $variant),+
        }

        impl $name {
            /// Every value, in order.
            pub const ALL: [Self; $count] = [$(Self::$variant),+];

            /// The label text.
            pub const fn as_str(self) -> &'static str {
                match self {
                    $(Self::$variant => $text),+
                }
            }
        }

        impl LabelValue for $name {
            const VALUES: LabelValues =
                LabelValues::Fixed(&[ValueGroup::Listed(&[$($text),+])]);

            fn position(self) -> u32 {
                index_in(&Self::ALL, self)
            }
        }
    };
}

/// The `execution` and the `kind` labels: the execution class of a task, and
/// the kind of a child (one set of values).
impl LabelValue for ExecutionMode {
    const VALUES: LabelValues = LabelValues::Fixed(&[ValueGroup::Listed(&[
        "ISOLATED",
        "SHARED_ASYNC",
        "SHARED_THREAD",
    ])]);

    fn position(self) -> u32 {
        match self {
            Self::Isolated => 0,
            Self::SharedAsync => 1,
            Self::SharedThread => 2,
        }
    }
}

/// The `outcome` label.
impl LabelValue for TaskAttemptOutcome {
    const VALUES: LabelValues =
        LabelValues::Fixed(&[ValueGroup::Codes(<TaskAttemptOutcome as CodeEnum>::CATALOG)]);

    fn position(self) -> u32 {
        match self {
            Self::Completed => 0,
            Self::Failed => 1,
            Self::WorkerFailure => 2,
            Self::Cancelled => 3,
        }
    }
}

closed_label! {
    /// Why a held end was sent again (the `cause` label of
    /// `perennial.finalize.retries`).
    ResendCause, 3 {
        SendFailed => "send_failed",
        QueueFull => "queue_full",
        LockHeld => "lock_held",
    }
}

/// The `metric` label of `perennial.telemetry.series.dropped`.
impl LabelValue for MetricId {
    const VALUES: LabelValues = LabelValues::Fixed(&[ValueGroup::MetricNames]);

    fn position(self) -> u32 {
        self as u32
    }
}

closed_label! {
    /// Why the worker released or dropped a claimed task before it ran (the
    /// `reason` label of `perennial.task.claims.released`).
    ClaimReleaseReason, 16 {
        PoolStopping => "pool_stopping",
        PoolFailed => "pool_failed",
        QueueFull => "queue_full",
        NoChildOfItsKind => "no_child_of_its_kind",
        RunnerBeatsFailedClosed => "runner_beats_failed_closed",
        SourceStateConflict => "source_state_conflict",
        TaskAbsent => "task_absent",
        NoBody => "no_body",
        NoSeat => "no_seat",
        MovedToIsolatedRoute => "moved_to_isolated_route",
        ValueCodecRefused => "value_codec_refused",
        RecordUnreadable => "record_unreadable",
        /// The worker stops, or a statement of the pass failed in a way that
        /// may clear: the pass sent no more statement.
        ClaimPassEndedEarly => "claim_pass_ended_early",
        /// The database refused a statement for this attempt; the pass went on.
        DatabaseRefused => "database_refused",
        /// The begin found that the attempt is not due yet.
        NotDue => "not_due",
        /// The attempt waited for a seat longer than the worker keeps a claim.
        NotBegunInTime => "not_begun_in_time",
    }
}

closed_label! {
    /// Why the database refused the begin of a claimed attempt (the `sqlstate` label of
    /// `perennial.task.begins.refused`). The set is closed, so the metric has a fixed
    /// number of series: a state that it does not list is [`RefusedBeginState::Other`],
    /// and the log line of the pass names it.
    RefusedBeginState, 29 {
        PermissionDenied => "42501",
        TableMissing => "42P01",
        ColumnMissing => "42703",
        FunctionMissing => "42883",
        SchemaMissing => "3F000",
        ReadOnly => "25006",
        StringTooLong => "22001",
        NumberOutOfRange => "22003",
        InvalidTextForm => "22P02",
        NotNullViolation => "23502",
        ForeignKeyViolation => "23503",
        UniqueViolation => "23505",
        CheckViolation => "23514",
        ExclusionViolation => "23P01",
        SerializationFailure => "40001",
        Deadlock => "40P01",
        ResourcesExhausted => "53000",
        DiskFull => "53100",
        OutOfMemory => "53200",
        TooManyConnections => "53300",
        NotInPrerequisiteState => "55000",
        ObjectInUse => "55006",
        LockNotAvailable => "55P03",
        QueryCancelled => "57014",
        StorageFailed => "58030",
        InternalError => "XX000",
        DataCorrupted => "XX001",
        RaisedByFunction => "P0001",
        Other => "other",
    }
}

impl RefusedBeginState {
    /// The listed state `sqlstate`, or [`Self::Other`]. Pure.
    pub fn of(sqlstate: &str) -> Self {
        Self::ALL
            .into_iter()
            .find(|state| state.as_str() == sqlstate)
            .unwrap_or(Self::Other)
    }
}

/// Why the worker released a claimed task before it ran (the `reason` label
/// of the claims-released metric, and the `reason` of a `ClaimReleased`
/// event).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, perennial_core_derive::EventSchema)]
pub enum ReleaseReason {
    /// The worker is stopping.
    PoolStopping,
    /// No child could start.
    PoolFailed,
    /// Too many tasks wait for a slot.
    QueueFull,
    /// The task's route names a child kind that this worker does not run.
    NoChildOfItsKind,
    /// The runner heartbeats failed closed.
    RunnerBeatsFailedClosed,
    /// The worker stopped while the row waited for its queue cap.
    HeldForQueueCap,
    /// The claim pass found the workflow task not runnable.
    WorkflowNotRunnable,
    /// The claim pass returned a row of another class as `ISOLATED`.
    ReturnedAsIsolated,
    /// The claim pass returned a row of a task name that this worker does
    /// not register, while another worker can run it.
    RegisteredElsewhere,
    /// The claim pass returned a row of a task name that no live worker can
    /// run, while the grace of the row runs.
    AwaitingCapableWorker,
}

impl ReleaseReason {
    pub const ALL: [Self; 10] = [
        Self::PoolStopping,
        Self::PoolFailed,
        Self::QueueFull,
        Self::NoChildOfItsKind,
        Self::RunnerBeatsFailedClosed,
        Self::HeldForQueueCap,
        Self::WorkflowNotRunnable,
        Self::ReturnedAsIsolated,
        Self::RegisteredElsewhere,
        Self::AwaitingCapableWorker,
    ];
}

impl LabelValue for ReleaseReason {
    const VALUES: LabelValues = LabelValues::Fixed(&[ValueGroup::Listed(&[
        "pool_stopping",
        "pool_failed",
        "queue_full",
        "no_child_of_its_kind",
        "runner_beats_failed_closed",
        "held_for_queue_cap",
        "workflow_not_runnable",
        "returned_as_isolated",
        "registered_elsewhere",
        "awaiting_capable_worker",
    ])]);

    fn position(self) -> u32 {
        match self {
            Self::PoolStopping => 0,
            Self::PoolFailed => 1,
            Self::QueueFull => 2,
            Self::NoChildOfItsKind => 3,
            Self::RunnerBeatsFailedClosed => 4,
            Self::HeldForQueueCap => 5,
            Self::WorkflowNotRunnable => 6,
            Self::ReturnedAsIsolated => 7,
            Self::RegisteredElsewhere => 8,
            Self::AwaitingCapableWorker => 9,
        }
    }
}

/// Why a child ended and was replaced (the `reason` label of
/// the children-replaced metric): the loss causes of a child, and the
/// reasons why a child retires after a task.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, perennial_core_derive::EventSchema)]
pub enum ReplaceReason {
    /// The child died by itself.
    ChildDied,
    /// The socket closed while the child lived.
    ChannelLost,
    /// The child sent a bad frame.
    ProtocolViolation,
    /// The ready frame named another protocol version.
    ProtocolMismatch,
    /// The worker killed the child.
    KilledByParent,
    /// The slot of the child failed.
    SlotDefect,
    /// The spawner thread ended, so no exit can be seen.
    SpawnerStopped,
    /// The child reached its task limit.
    TaskCount,
    /// The child reached its memory limit.
    MemoryLimit,
    /// A task on the child needed a second cancel.
    SecondCancel,
    /// A task blocked the event loop of the child.
    LoopBlocked,
    /// Work that a task left after its return needed a cancel.
    LeftoverWork,
    /// A run on the child passed its deadline.
    AtDeadline,
    /// The core of the child stopped, and the child ended itself (exit
    /// code 80).
    CoreStopped,
    /// The worker stopped a run on the child whose claim was lost: a thread
    /// child closed for it (a thread cannot be stopped), or an isolated
    /// child whose run did not end by the grace of the stop was killed.
    ClaimLost,
    /// A run needed a child that ran no task, and the slot's child ran
    /// one: the slot retired it for a fresh child.
    FreshChild,
    /// A draining shared child reached the `max_drain_time` of its pool:
    /// the worker killed it with the runs that it still held.
    DrainTimeReached,
    /// A wake-up on the child did not stop within its cancel grace, or sent
    /// no end within the worker's bound of its time limit: the worker
    /// replaced the child.
    WakeUpStuck,
}

impl ReplaceReason {
    pub const ALL: [Self; 18] = [
        Self::ChildDied,
        Self::ChannelLost,
        Self::ProtocolViolation,
        Self::ProtocolMismatch,
        Self::KilledByParent,
        Self::SlotDefect,
        Self::SpawnerStopped,
        Self::TaskCount,
        Self::MemoryLimit,
        Self::SecondCancel,
        Self::LoopBlocked,
        Self::LeftoverWork,
        Self::AtDeadline,
        Self::CoreStopped,
        Self::ClaimLost,
        Self::FreshChild,
        Self::DrainTimeReached,
        Self::WakeUpStuck,
    ];
}

impl LabelValue for ReplaceReason {
    const VALUES: LabelValues = LabelValues::Fixed(&[ValueGroup::Listed(&[
        "child_died",
        "channel_lost",
        "protocol_violation",
        "protocol_mismatch",
        "killed_by_parent",
        "slot_defect",
        "spawner_stopped",
        "task_count",
        "memory_limit",
        "second_cancel",
        "loop_blocked",
        "leftover_work",
        "at_deadline",
        "core_stopped",
        "claim_lost",
        "fresh_child",
        "drain_time_reached",
        "wake_up_stuck",
    ])]);

    fn position(self) -> u32 {
        match self {
            Self::ChildDied => 0,
            Self::ChannelLost => 1,
            Self::ProtocolViolation => 2,
            Self::ProtocolMismatch => 3,
            Self::KilledByParent => 4,
            Self::SlotDefect => 5,
            Self::SpawnerStopped => 6,
            Self::TaskCount => 7,
            Self::MemoryLimit => 8,
            Self::SecondCancel => 9,
            Self::LoopBlocked => 10,
            Self::LeftoverWork => 11,
            Self::AtDeadline => 12,
            Self::CoreStopped => 13,
            Self::ClaimLost => 14,
            Self::FreshChild => 15,
            Self::DrainTimeReached => 16,
            Self::WakeUpStuck => 17,
        }
    }
}

/// What the reaper did to a task row (the `action` of a `TaskRecovered` event).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, perennial_core_derive::EventSchema)]
pub enum RecoveryAction {
    /// A stale RUNNING row failed.
    RunningFailed,
    /// A stale RUNNING row got a retry.
    RunningRetried,
    /// A stale CLAIMED row went back to PENDING.
    ClaimRequeued,
    /// An orphaned workflow task was cancelled.
    OrphanCancelled,
    /// A PENDING row passed its `good_until` and expired.
    PendingExpired,
}

impl RecoveryAction {
    pub const ALL: [Self; 5] = [
        Self::RunningFailed,
        Self::RunningRetried,
        Self::ClaimRequeued,
        Self::OrphanCancelled,
        Self::PendingExpired,
    ];
}

impl LabelValue for RecoveryAction {
    const VALUES: LabelValues = LabelValues::Fixed(&[ValueGroup::Listed(&[
        "running_failed",
        "running_retried",
        "claim_requeued",
        "orphan_cancelled",
        "pending_expired",
    ])]);

    fn position(self) -> u32 {
        match self {
            Self::RunningFailed => 0,
            Self::RunningRetried => 1,
            Self::ClaimRequeued => 2,
            Self::OrphanCancelled => 3,
            Self::PendingExpired => 4,
        }
    }
}

closed_label! {
    /// What a reaper pass changed (the `action` label of
    /// `perennial.recovery.rows`): one value per kind of row that a pass
    /// moves, so each count is exact.
    ReaperAction, 24 {
        WorkerDeclaredDead => "worker_declared_dead",
        WorkerReaped => "worker_reaped",
        DeadWorkerClaimReleased => "dead_worker_claim_released",
        ClaimLeaseExpired => "claim_lease_expired",
        TaskRunExpiredBeforeAttempt => "task_run_expired_before_attempt",
        TaskRunExpiredWhileQueuePaused => "task_run_expired_while_queue_paused",
        TaskRunExpiredWaitingForPlace => "task_run_expired_waiting_for_place",
        WorkflowRunExpiredWaitingForPlace => "workflow_run_expired_waiting_for_place",
        WorkflowRunCancelledByEndWindowWaitingForPlace =>
            "workflow_run_cancelled_by_end_window_waiting_for_place",
        WorkflowRunEndingByEndWindowWhileQueuePaused =>
            "workflow_run_ending_by_end_window_while_queue_paused",
        WorkflowRunEndingByDeadlineWhileQueuePaused =>
            "workflow_run_ending_by_deadline_while_queue_paused",
        ArrivalAdmitted => "arrival_admitted",
        ArrivalQueued => "arrival_queued",
        ArrivalRefused => "arrival_refused",
        WorkflowArrivalAdmitted => "workflow_arrival_admitted",
        WorkflowArrivalQueued => "workflow_arrival_queued",
        WorkflowArrivalRefused => "workflow_arrival_refused",
        LimitWaiterPromoted => "limit_waiter_promoted",
        IdleLimitKeySwept => "idle_limit_key_swept",
        ChangeWaiterWoken => "change_waiter_woken",
        PurgedWorkflowRuns => "purged_workflow_runs",
        PurgedWorkflowOwnedTaskRuns => "purged_workflow_owned_task_runs",
        PurgedPlainTaskRuns => "purged_plain_task_runs",
        PurgedFactRows => "purged_fact_rows",
    }
}

closed_label! {
    /// The step of a reaper pass that failed (the `step` label of
    /// `perennial.recovery.pass.failures`). One value for each
    /// [`crate::worker::recovery::RecoveryStep`], with the name of that step.
    PassFailure, 17 {
        DeclareDead => "declare_dead",
        ReapDeadWorkers => "reap_dead_workers",
        LeaseExpiry => "lease_expiry",
        TaskDeadlines => "task_deadlines",
        WakeUpDeadlines => "wake_up_deadlines",
        TaskArrivals => "task_arrivals",
        WorkflowArrivals => "workflow_arrivals",
        LimitGrow => "limit_grow",
        IdleLimitKeys => "idle_limit_keys",
        PartitionCoverage => "partition_coverage",
        PartitionClose => "partition_close",
        PartitionDrop => "partition_drop",
        PartitionAnalyze => "partition_analyze",
        OperationalSweeps => "operational_sweeps",
        Relay => "relay",
        ChangeWaiters => "change_waiters",
        Purge => "purge",
    }
}

closed_label! {
    /// Why this worker holds no written end of a wake-up (the `cause` label of
    /// `perennial.workflow.wake_ups.unwritten`). Recovery decides each run.
    WakeUpUnwrittenCause, 4 {
        EndUnknown => "end_unknown",
        NotDispatched => "not_dispatched",
        NotBegun => "not_begun",
        WriteFailed => "write_failed",
    }
}

closed_label! {
    /// The database that a relay pass reads (the `source` label of
    /// `perennial.relay.commands`).
    RelaySource, 2 {
        PerennialDatabase => "perennial_database",
        AppDatabase => "app_database",
    }
}

closed_label! {
    /// What a relay pass did with a command (the `result` label of
    /// `perennial.relay.commands`). A refused command counts in
    /// `perennial.held_calls.refused` alone.
    RelayResult, 5 {
        Applied => "applied",
        Replayed => "replayed",
        AlreadyAppliedCleaned => "already_applied_cleaned",
        Deferred => "deferred",
        Failed => "failed",
    }
}

/// The `call` label of `perennial.held_calls.refused`: the verb of the held call.
impl LabelValue for HeldCallVerbNotice {
    const VALUES: LabelValues = LabelValues::Fixed(&[ValueGroup::Listed(&[
        "SEND",
        "SEND_BATCH",
        "START",
        "START_BATCH",
        "SIGNAL",
        "SIGNAL_OR_START",
        "RERUN",
    ])]);

    fn position(self) -> u32 {
        match self {
            Self::Send => 0,
            Self::SendBatch => 1,
            Self::Start => 2,
            Self::StartBatch => 3,
            Self::Signal => 4,
            Self::SignalOrStart => 5,
            Self::Rerun => 6,
        }
    }
}

/// The value of the `code` label for a deploy or invalid call code outside the
/// list of the codes that an apply can store.
pub const UNLISTED_REFUSAL_CODE: &str = "(unlisted)";

/// The `code` label of `perennial.held_calls.refused`: why the apply refused the
/// held call.
impl LabelValue for HeldCallRefusalNotice {
    const VALUES: LabelValues = LabelValues::Fixed(&[
        ValueGroup::HeldCallRefusals,
        ValueGroup::Listed(&[UNLISTED_REFUSAL_CODE]),
    ]);

    fn position(self) -> u32 {
        let text = refusal_codes::code_text(self);
        let texts = refusal_codes::all_texts();
        let index = texts.iter().position(|listed| *listed == text);
        let position = index.unwrap_or(texts.len());
        u32::try_from(position)
            .unwrap_or_else(|_| panic!("the position {position} of a refusal code is not a u32"))
    }
}

/// The `seat_end` label of `perennial.workflow.wake_ups`: the seat end code
/// that the end of the wake-up wrote.
impl LabelValue for SeatEndCode {
    const VALUES: LabelValues = LabelValues::Fixed(&[ValueGroup::SeatEnds]);

    fn position(self) -> u32 {
        index_in(&SeatEndCode::ALL, self)
    }
}

/// The `kind` label of `perennial.feed.events`: the kind of a feed event that the
/// sequencer moved. The texts are the names of the kinds of the feed
/// (design 6.6), in code order.
impl LabelValue for FeedEventKind {
    const VALUES: LabelValues = LabelValues::Fixed(&[ValueGroup::Listed(&[
        "TASK_RUN_SENT",
        "TASK_RUN_ENDED",
        "ATTEMPT_SUPERSEDED",
        "WORKFLOW_RUN_STARTED",
        "SIGNAL_RECEIVED",
        "WAKE_UP_ENDED",
        "WORKFLOW_RUN_EVENT",
        "CHILD_PROCESS_INCIDENT",
        "SCHEDULE_FIRE_REFUSED",
        "HELD_CALL_REFUSED",
    ])]);

    fn position(self) -> u32 {
        index_in(&FeedEventKind::ALL, self)
    }
}

/// The `cause` label of `perennial.schedule.fires.refused`.
impl LabelValue for ScheduleRefusalCause {
    const VALUES: LabelValues = LabelValues::Fixed(&[ValueGroup::ScheduleRefusals]);

    fn position(self) -> u32 {
        index_in(&ScheduleRefusalCause::ALL, self)
    }
}

/// How one pass of the claim loop ended (the `result` label of
/// `perennial.worker.claim.passes`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ClaimPassResult {
    /// The pass claimed one or more rows.
    Claimed,
    /// The pass claimed no row, or gave back each row that it claimed.
    Empty,
    /// The claim statement or a step after it failed.
    Failed,
}

impl ClaimPassResult {
    pub const ALL: [Self; 3] = [Self::Claimed, Self::Empty, Self::Failed];
}

impl LabelValue for ClaimPassResult {
    const VALUES: LabelValues =
        LabelValues::Fixed(&[ValueGroup::Listed(&["claimed", "empty", "failed"])]);

    fn position(self) -> u32 {
        match self {
            Self::Claimed => 0,
            Self::Empty => 1,
            Self::Failed => 2,
        }
    }
}

/// The process of a memory reading (the `process` label of
/// `perennial.worker.memory.rss`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MemoryProcess {
    /// The worker parent.
    Parent,
    /// The task children, summed.
    Children,
    /// The handler child.
    HandlerChild,
}

impl MemoryProcess {
    pub const ALL: [Self; 3] = [Self::Parent, Self::Children, Self::HandlerChild];
}

impl LabelValue for MemoryProcess {
    const VALUES: LabelValues =
        LabelValues::Fixed(&[ValueGroup::Listed(&["parent", "children", "handler_child"])]);

    fn position(self) -> u32 {
        match self {
            Self::Parent => 0,
            Self::Children => 1,
            Self::HandlerChild => 2,
        }
    }
}

/// Why a lifecycle event did not reach the handler child (the `cause` label
/// of `perennial.telemetry.events.dropped`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EventDropCause {
    /// The event queue of the worker was full.
    QueueFull,
    /// The handler child was down.
    ChildDown,
    /// The batch queue of the notice forwarder was full.
    ForwarderQueueFull,
    /// The forwarder could not decode the packed events of a feed group.
    UndecodableGroup,
    /// The forwarder could not read the registry names that a feed group
    /// needs.
    NameReadFailed,
}

impl EventDropCause {
    pub const ALL: [Self; 5] = [
        Self::QueueFull,
        Self::ChildDown,
        Self::ForwarderQueueFull,
        Self::UndecodableGroup,
        Self::NameReadFailed,
    ];
}

impl LabelValue for EventDropCause {
    const VALUES: LabelValues = LabelValues::Fixed(&[ValueGroup::Listed(&[
        "queue_full",
        "child_down",
        "forwarder_queue_full",
        "undecodable_group",
        "name_read_failed",
    ])]);

    fn position(self) -> u32 {
        match self {
            Self::QueueFull => 0,
            Self::ChildDown => 1,
            Self::ForwarderQueueFull => 2,
            Self::UndecodableGroup => 3,
            Self::NameReadFailed => 4,
        }
    }
}

closed_label! {
    /// The status of a live task row (the `status` label of
    /// `perennial.queue.tasks`).
    LiveTaskStatus, 5 {
        Waiting => "WAITING",
        WaitsForWorkflowRun => "WAITS_FOR_WORKFLOW_RUN",
        Claimed => "CLAIMED",
        Running => "RUNNING",
        Cancelling => "CANCELLING",
    }
}

closed_label! {
    /// The state of a workflow run that has not ended (the `status` label
    /// of `perennial.workflows`).
    LiveWorkflowStatus, 6 {
        Active => "ACTIVE",
        Paused => "PAUSED",
        Quarantined => "QUARANTINED",
        QuarantinedWhilePaused => "QUARANTINED_WHILE_PAUSED",
        Ending => "ENDING",
        QuarantinedWhileEnding => "QUARANTINED_WHILE_ENDING",
    }
}

closed_label! {
    /// The state of a live worker (the `state` label of
    /// `perennial.fleet.workers`).
    FleetWorkerState, 3 {
        /// Every slot of the worker serves.
        Serving => "serving",
        /// One or more slots of the worker are down.
        Degraded => "degraded",
        /// The worker has a drain request and stops claiming.
        Draining => "draining",
    }
}

closed_label! {
    /// One query of the fleet collector (the `query` label of
    /// `perennial.fleet.query.duration`, `perennial.fleet.query.errors` and
    /// `perennial.fleet.query.failed`).
    FleetQuery, 8 {
        /// The live task rows by queue, class and status.
        QueueTasks => "queue_tasks",
        /// The oldest due waiting row by queue and class.
        OldestWaiting => "oldest_waiting",
        /// The waiting wake-ups and the oldest due one, by queue and class.
        WakeUpBacklog => "wake_up_backlog",
        /// The latest snapshot of each live worker.
        Workers => "workers",
        /// The class coverage of the queues.
        ClassCoverage => "class_coverage",
        /// The workflow runs that have not ended.
        Workflows => "workflows",
        /// The open waits of the workflow runs.
        OpenWaits => "open_waits",
        /// The schedule states.
        Schedules => "schedules",
    }
}

closed_label! {
    /// What became of an accepted signal (the `outcome` label of
    /// `perennial.workflow.signals`).
    SignalOutcome, 2 {
        /// A wait of the run took the signal.
        Consumed => "CONSUMED",
        /// The run ended and no wait had taken the signal.
        NotConsumedAtEnd => "NOT_CONSUMED_AT_END",
    }
}

closed_label! {
    /// The kind of the step that a workflow run waits on (the `kind` label of
    /// `perennial.workflow.open_waits`).
    OpenWaitKind, 5 {
        Sleep => "SLEEP",
        /// A graph node that waits for a signal.
        SignalWait => "SIGNAL_WAIT",
        WaitForFirst => "WAIT_FOR_FIRST",
        WaitForAll => "WAIT_FOR_ALL",
        StopSteps => "STOP_STEPS",
    }
}

closed_label! {
    /// The family of a run (the `family` label of `perennial.runs.ended` and of
    /// `perennial.workflow.hooks.started`).
    RunFamily, 2 {
        Task => "task",
        Workflow => "workflow",
    }
}

closed_label! {
    /// What the worker saw at its claim wakes (the `event` label of
    /// `perennial.worker.listener.events`). A reconnect of the listener is the
    /// one cause of a gap in the notices.
    ListenerEvent, 2 {
        /// The listener reconnected: notices may have been lost.
        Reconnected => "reconnected",
        /// The listener stopped.
        Stopped => "stopped",
    }
}

/// The `end` label of `perennial.runs.ended`.
impl LabelValue for RunEndKind {
    const VALUES: LabelValues = LabelValues::Fixed(&[ValueGroup::RunEnds]);

    fn position(self) -> u32 {
        index_in(&RunEndKind::ALL, self)
    }
}

/// The `reason` label of `perennial.workflow.quarantines`.
impl LabelValue for QuarantineReason {
    const VALUES: LabelValues = LabelValues::Fixed(&[ValueGroup::QuarantineReasons]);

    fn position(self) -> u32 {
        index_in(&QuarantineReason::ALL, self)
    }
}

/// The `cause` label of `perennial.workflow.hooks.not_started`.
impl LabelValue for HookNotStartedCause {
    const VALUES: LabelValues = LabelValues::Fixed(&[ValueGroup::HookNotStartedCauses]);

    fn position(self) -> u32 {
        index_in(&HookNotStartedCause::ALL, self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The positions of `all` are 0, 1, 2, ... in order, and the label has
    /// one fixed value per variant.
    fn assert_positions<L: LabelValue + std::fmt::Debug>(all: &[L]) {
        for (index, value) in all.iter().enumerate() {
            assert_eq!(value.position() as usize, index, "{value:?}");
        }
        match L::VALUES {
            LabelValues::Fixed(groups) => assert_eq!(group_texts(groups).len(), all.len()),
            other => panic!("a label enum has fixed values, not {other:?}"),
        }
    }

    #[test]
    fn each_label_enum_has_one_value_per_variant_at_its_position() {
        assert_positions(&ExecutionMode::ALL);
        assert_positions(&[
            TaskAttemptOutcome::Completed,
            TaskAttemptOutcome::Failed,
            TaskAttemptOutcome::WorkerFailure,
            TaskAttemptOutcome::Cancelled,
        ]);
        assert_positions(&MetricId::ALL);
        assert_positions(&ClaimReleaseReason::ALL);
        assert_positions(&ReplaceReason::ALL);
        assert_positions(&RecoveryAction::ALL);
        assert_positions(&PassFailure::ALL);
        assert_positions(&ReaperAction::ALL);
        assert_positions(&WakeUpUnwrittenCause::ALL);
        assert_positions(&RelaySource::ALL);
        assert_positions(&RelayResult::ALL);
        assert_positions(&ResendCause::ALL);
        assert_positions(&SeatEndCode::ALL);
        assert_positions(&FeedEventKind::ALL);
        assert_positions(&ScheduleRefusalCause::ALL);
        assert_positions(&ClaimPassResult::ALL);
        assert_positions(&MemoryProcess::ALL);
        assert_positions(&EventDropCause::ALL);
        assert_positions(&CallResult::ALL);
        assert_positions(&RunFamily::ALL);
        assert_positions(&SignalOutcome::ALL);
        assert_positions(&OpenWaitKind::ALL);
        assert_positions(&ListenerEvent::ALL);
        assert_positions(&QuarantineReason::ALL);
        assert_positions(&RunEndKind::ALL);
        assert_positions(&HookNotStartedCause::ALL);
        assert_positions(&LiveTaskStatus::ALL);
        assert_positions(&LiveWorkflowStatus::ALL);
        assert_positions(&FleetWorkerState::ALL);
        assert_positions(&FleetQuery::ALL);
    }

    /// The fixed text at the position of `value`.
    fn text_of<L: LabelValue>(value: L) -> &'static str {
        match L::VALUES {
            LabelValues::Fixed(groups) => group_texts(groups)[value.position() as usize],
            other => panic!("a label enum has fixed values, not {other:?}"),
        }
    }

    #[test]
    fn label_texts_of_core_enums_are_their_own_text_forms() {
        for execution in ExecutionMode::ALL {
            assert_eq!(text_of(execution), execution.as_str());
        }
        for outcome in [
            TaskAttemptOutcome::Completed,
            TaskAttemptOutcome::Failed,
            TaskAttemptOutcome::WorkerFailure,
            TaskAttemptOutcome::Cancelled,
        ] {
            assert_eq!(text_of(outcome), outcome.to_string());
        }
        for id in MetricId::ALL {
            assert_eq!(text_of(id), id.spec().name);
        }
    }

    #[test]
    fn error_code_values_hold_no_code_then_every_built_in_code_once() {
        let texts = group_texts(ERROR_CODE_FIXED);
        assert_eq!(texts.first(), Some(&NO_ERROR_CODE));
        assert_eq!(texts.len(), 1 + BuiltInCode::ALL.len());
        for code in BuiltInCode::ALL {
            assert!(texts.contains(&code.as_str()), "{code:?}");
        }
        let unique: std::collections::HashSet<&str> = texts.iter().copied().collect();
        assert_eq!(unique.len(), texts.len());
        assert!(!texts.contains(&DeclaredSource::CustomErrorCodes.fallback()));
    }

    #[test]
    fn a_fallback_is_no_fixed_value_of_its_label() {
        for source in [
            DeclaredSource::TaskNames,
            DeclaredSource::QueueNames,
            DeclaredSource::WorkflowNames,
            DeclaredSource::CustomErrorCodes,
            DeclaredSource::ScheduleNames,
        ] {
            assert!(!source.fallback().is_empty(), "{source:?}");
            assert!(!group_texts(ERROR_CODE_FIXED).contains(&source.fallback()));
        }
    }

    #[test]
    fn the_send_and_start_results_are_ok_then_one_text_for_each_refusal_of_the_call() {
        let texts = group_texts(match CallResult::VALUES {
            LabelValues::Fixed(groups) => groups,
            other => panic!("the call result label has fixed values, not {other:?}"),
        });
        assert_eq!(texts.first(), Some(&"ok"));
        assert_eq!(texts.len(), CallResult::ALL.len());
    }

    #[test]
    fn the_cause_codes_of_a_retry_are_the_error_codes_without_the_empty_text() {
        let error_codes = group_texts(ERROR_CODE_FIXED);
        let cause_codes = group_texts(CAUSE_CODE_FIXED);
        assert_eq!(error_codes.first(), Some(&NO_ERROR_CODE));
        assert_eq!(cause_codes, error_codes[1..].to_vec());
    }

    #[test]
    fn a_data_schedule_is_a_closed_value_that_follows_the_fallback() {
        assert_eq!(
            DeclaredSource::ScheduleNames.closed_values_after_fallback(),
            &[DATA_SCHEDULE_LABEL]
        );
        assert_eq!(DeclaredSource::ScheduleNames.fallback(), "(unknown)");
        assert!(DeclaredSource::QueueNames
            .closed_values_after_fallback()
            .is_empty());
    }
}
