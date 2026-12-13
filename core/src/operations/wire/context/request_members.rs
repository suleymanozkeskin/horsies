//! The members of the context calls that only a call carries: end hooks,
//! deadlines, retries, statement parameters, the parts of a send and a start,
//! commands, reads and wait members. Each mirrors one core type and converts
//! into it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::registries::{EndHookDeadline, HookTargetSpec, RunLimitScope};
use crate::core::defaults::{
    DEDUP_KEY_PLAIN_MAXIMUM, KEY_TEXT_PLAIN_MAXIMUM, TRACE_CARRIER_MAXIMUM,
};
use crate::core::history::enqueue::{
    DeclaredRunLimit, TaskSendDeadline, TaskSendDue, TaskSendTrace,
};
use crate::core::task::{DeadlineScope, SendOnce};
use crate::host::step_statements::{StepParam, StepValue};
use crate::operations::wire::context::members::{
    EndingTaskPolicyWire, HandleWire, LongText, MatchKeyWire, NameText, RunLocationWire,
    SentSignalWire, TaskLocationWire, TimerWire,
};
use crate::operations::wire::context::scalars::{FloatText, HostText, Int32, Small, TextSlot};
use crate::operations::wire::context::CONTEXT_SLOT_BYTES_MAXIMUM;
use crate::operations::wire::scalars::{Decimal, RawBytes, Span, Text, UserJson};
use crate::operations::wire::shape::JSON_INTEGER_MAXIMUM;
use crate::workflow_engine::change_waiters::{
    SeenToken, TaskRunFact, WatchedFact, WorkflowRunFact,
};
use crate::workflow_engine::durable::recorded_calls::{RecordedReadTarget, RecordedReadWhat};
use crate::workflow_engine::durable::waits::{
    ChangeOfMember, SignalArrival, WaitMember, WaitUntil,
};
use crate::workflow_engine::durable::{RecordComputed, StepRetry};
use crate::workflow_engine::lifecycle::{QuarantineId, WorkflowRunCommandAction};
use crate::workflow_engine::signals::{SignalDedup, SIGNAL_NAME_MAXIMUM};
use crate::workflow_engine::start::{WorkflowStartDeadline, WorkflowStartDue, WorkflowStartTrace};

/// A length of time with no bound of its own: whole microseconds, at most
/// `2^53 - 1` (about 285 years), the widest JSON integer.
pub type DurationMicros = Span<{ JSON_INTEGER_MAXIMUM }>;
/// The name of a signal.
pub type SignalNameText = Text<SIGNAL_NAME_MAXIMUM>;
/// A text that is not user data, in a raw slot.
pub type PlainTextSlot = TextSlot<{ CONTEXT_SLOT_BYTES_MAXIMUM }>;

context_choice! {
    /// When the deadline of a task run applies.
    pub enum DeadlineScopeWire mirrors DeadlineScope {
        BeforeFirstAttempt = "BEFORE_FIRST_ATTEMPT",
        BeforeEveryAttempt = "BEFORE_EVERY_ATTEMPT",
    }
}

context_choice! {
    /// The scope of a run limit that a definition declares.
    pub enum RunLimitScopeWire mirrors RunLimitScope {
        WholeLimit = "WHOLE_LIMIT",
        InputField = "INPUT_FIELD",
        CreatingRun = "CREATING_RUN",
    }
}

context_union! {
    /// The written deadline of a hook task run.
    pub enum HookDeadlineWire, tag "kind" {
        AfterEnd = "after_end" { length: DurationMicros },
        NoDeadline = "no_deadline" {},
    }
}

context_union! {
    /// One end hook target of a step.
    pub enum HookTargetWire, tag "kind" {
        Task = "task" { task_name: NameText, deadline: HookDeadlineWire },
        WorkflowVersion = "workflow_version" { workflow_name: NameText, version: Small },
    }
}

impl From<HookTargetWire> for HookTargetSpec {
    fn from(wire: HookTargetWire) -> Self {
        match wire {
            HookTargetWire::Task {
                task_name,
                deadline,
            } => Self::Task {
                task_name: task_name.0,
                deadline: match deadline {
                    HookDeadlineWire::AfterEnd { length } => EndHookDeadline::AfterEnd(length.0),
                    HookDeadlineWire::NoDeadline {} => EndHookDeadline::NoDeadline,
                },
            },
            HookTargetWire::WorkflowVersion {
                workflow_name,
                version,
            } => Self::WorkflowVersion {
                workflow_name: workflow_name.0,
                version: version.0,
            },
        }
    }
}

context_union! {
    /// The deadline of a task run: an instant, or a length after its due time.
    pub enum TaskDeadlineWire, tag "kind" {
        At = "at" { instant: DateTime<Utc>, scope: DeadlineScopeWire },
        AfterDue = "after_due" { duration: DurationMicros, scope: DeadlineScopeWire },
    }
}

impl From<TaskDeadlineWire> for TaskSendDeadline {
    fn from(wire: TaskDeadlineWire) -> Self {
        match wire {
            TaskDeadlineWire::At { instant, scope } => Self::At {
                instant,
                scope: scope.into(),
            },
            TaskDeadlineWire::AfterDue { duration, scope } => Self::AfterDue {
                duration: duration.0,
                scope: scope.into(),
            },
        }
    }
}

context_union! {
    /// Whether a failed attempt of an inline or database step starts another:
    /// never, or by the retry policy in the stored options of the step's task
    /// (options that hold no readable policy retry never, the rule of a queued
    /// attempt).
    pub enum RetryWire, tag "kind" {
        NoRetry = "no_retry" {},
        ByTaskOptions = "by_task_options" { options: PlainTextSlot },
    }
}

impl From<RetryWire> for StepRetry {
    fn from(wire: RetryWire) -> Self {
        match wire {
            RetryWire::NoRetry {} => Self::NoRetry,
            RetryWire::ByTaskOptions { options } => Self::from_stored_options(options.0.as_bytes()),
        }
    }
}

context_union! {
    /// One parameter of a database step statement, or one value of a row that
    /// it answers. Texts, JSON and bytes cross in raw slots and are never
    /// parsed; an `int64` crosses as decimal text.
    pub enum StepDatumWire, tag "kind" {
        Null = "null" {},
        Text = "text" { value: PlainTextSlot },
        Bytes = "bytes" { value: RawBytes<{ CONTEXT_SLOT_BYTES_MAXIMUM }> },
        Int64 = "int64" { value: LongText },
        Float64 = "float64" { value: FloatText },
        Bool = "bool" { value: bool },
        Json = "json" { value: PlainTextSlot },
        Timestamp = "timestamp" { value: DateTime<Utc> },
        Uuid = "uuid" { value: Uuid },
    }
}

impl From<StepDatumWire> for StepParam {
    fn from(wire: StepDatumWire) -> Self {
        match wire {
            StepDatumWire::Null {} => Self::Null,
            StepDatumWire::Text { value } => Self::Text(value.0),
            StepDatumWire::Bytes { value } => Self::Bytes(value.0),
            StepDatumWire::Int64 { value } => Self::Int64(value.0),
            StepDatumWire::Float64 { value } => Self::Float64(value.0),
            StepDatumWire::Bool { value } => Self::Bool(value),
            StepDatumWire::Json { value } => Self::Json(value.0),
            StepDatumWire::Timestamp { value } => Self::Timestamp(value),
            StepDatumWire::Uuid { value } => Self::Uuid(value),
        }
    }
}

impl From<StepValue> for StepDatumWire {
    fn from(value: StepValue) -> Self {
        match value {
            StepValue::Null => Self::Null {},
            StepValue::Text(text) => Self::Text {
                value: TextSlot(text),
            },
            StepValue::Bytes(bytes) => Self::Bytes {
                value: RawBytes(bytes),
            },
            StepValue::Int64(number) => Self::Int64 {
                value: Decimal(number),
            },
            StepValue::Float64(number) => Self::Float64 {
                value: FloatText(number),
            },
            StepValue::Bool(flag) => Self::Bool { value: flag },
            StepValue::Json(text) => Self::Json {
                value: TextSlot(text),
            },
            StepValue::Timestamp(instant) => Self::Timestamp { value: instant },
            StepValue::Uuid(id) => Self::Uuid { value: id },
        }
    }
}

context_union! {
    /// What the host's compute function of a recorded value did: its plain
    /// value, or the error that it raised (texts cut to their bound).
    pub enum ComputedWire, tag "kind" {
        Value = "value" { value: UserJson },
        Raised = "raised" { error_type: HostText, message: HostText },
    }
}

impl From<ComputedWire> for RecordComputed {
    fn from(wire: ComputedWire) -> Self {
        match wire {
            ComputedWire::Value { value } => Self::Value(value.0),
            ComputedWire::Raised {
                error_type,
                message,
            } => Self::Raised {
                error_type: error_type.0,
                message: message.0,
            },
        }
    }
}

context_union! {
    /// When a sent task run or a started workflow run becomes due.
    pub enum DueWire, tag "kind" {
        Immediate = "immediate" {},
        At = "at" { instant: DateTime<Utc> },
        AfterDelay = "after_delay" { delay: DurationMicros },
    }
}

impl From<DueWire> for TaskSendDue {
    fn from(wire: DueWire) -> Self {
        match wire {
            DueWire::Immediate {} => Self::Immediate,
            DueWire::At { instant } => Self::At(instant),
            DueWire::AfterDelay { delay } => Self::AfterDelay(delay.0),
        }
    }
}

impl From<DueWire> for WorkflowStartDue {
    fn from(wire: DueWire) -> Self {
        match wire {
            DueWire::Immediate {} => Self::Immediate,
            DueWire::At { instant } => Self::At(instant),
            DueWire::AfterDelay { delay } => Self::AfterDelay(delay.0),
        }
    }
}

context_union! {
    /// The deadline of a started workflow run.
    pub enum StartDeadlineWire, tag "kind" {
        OfVersion = "of_version" {},
        At = "at" { instant: DateTime<Utc> },
        AfterDue = "after_due" { duration: DurationMicros },
    }
}

impl From<StartDeadlineWire> for WorkflowStartDeadline {
    fn from(wire: StartDeadlineWire) -> Self {
        match wire {
            StartDeadlineWire::OfVersion {} => Self::OfVersion,
            StartDeadlineWire::At { instant } => Self::At(instant),
            StartDeadlineWire::AfterDue { duration } => Self::AfterDue(duration.0),
        }
    }
}

context_union! {
    /// How long an idempotency key stays after its run ends: forever, or a
    /// number of whole seconds (the unit of the core field, whose range passes
    /// the JSON integer range, so it crosses as decimal text).
    pub enum KeepWire, tag "kind" {
        Forever = "forever" {},
        AfterEnd = "after_end" { seconds: Decimal<0, { i64::MAX }> },
    }
}

context_record! {
    /// The idempotency key of a send or a start.
    pub struct OnceWire {
        key: Text<KEY_TEXT_PLAIN_MAXIMUM>,
        keep: KeepWire,
    }
}

impl From<OnceWire> for SendOnce {
    fn from(wire: OnceWire) -> Self {
        Self {
            key: wire.key.0,
            keep_secs: match wire.keep {
                KeepWire::Forever {} => None,
                KeepWire::AfterEnd { seconds } => Some(seconds.0.unsigned_abs()),
            },
        }
    }
}

context_record! {
    /// The run limit that the definition of a sent or started run declares.
    pub struct DeclaredLimitWire {
        limit_name: NameText,
        scope: RunLimitScopeWire,
        limit_key_digest: Uuid,
    }
}

impl From<DeclaredLimitWire> for DeclaredRunLimit {
    fn from(wire: DeclaredLimitWire) -> Self {
        Self {
            limit_name: wire.limit_name.0,
            scope: wire.scope.into(),
            limit_key_digest: wire.limit_key_digest,
        }
    }
}

context_record! {
    /// The trace context of a producer.
    pub struct TraceWire {
        trace_id: Uuid,
        trace_carrier: Text<TRACE_CARRIER_MAXIMUM>,
    }
}

impl From<TraceWire> for TaskSendTrace {
    fn from(wire: TraceWire) -> Self {
        Self {
            trace_id: wire.trace_id,
            trace_carrier: wire.trace_carrier.0,
        }
    }
}

impl From<TraceWire> for WorkflowStartTrace {
    fn from(wire: TraceWire) -> Self {
        Self {
            trace_id: wire.trace_id,
            trace_carrier: wire.trace_carrier.0,
        }
    }
}

context_union! {
    /// What makes the dedup digest of a signal: the request id, or a key.
    pub enum DedupWire, tag "kind" {
        ByRequestId = "by_request_id" {},
        ByKey = "by_key" { key: Text<DEDUP_KEY_PLAIN_MAXIMUM> },
    }
}

impl From<DedupWire> for SignalDedup {
    fn from(wire: DedupWire) -> Self {
        match wire {
            DedupWire::ByRequestId {} => Self::ByRequestId,
            DedupWire::ByKey { key } => Self::ByKey(key.0),
        }
    }
}

context_union! {
    /// What a recorded command does to another workflow run.
    pub enum CommandActionWire, tag "kind" {
        Pause = "pause" {},
        Resume = "resume" {},
        Unblock = "unblock" { quarantine: LongText },
        Fail = "fail" { running_steps: EndingTaskPolicyWire },
        Cancel = "cancel" { running_steps: EndingTaskPolicyWire },
        MoveToVersion = "move_to_version" { version: Small },
    }
}

impl From<CommandActionWire> for WorkflowRunCommandAction {
    fn from(wire: CommandActionWire) -> Self {
        match wire {
            CommandActionWire::Pause {} => Self::Pause,
            CommandActionWire::Resume {} => Self::Resume,
            CommandActionWire::Unblock { quarantine } => Self::Unblock {
                quarantine: QuarantineId::from_event_seq(quarantine.0),
            },
            CommandActionWire::Fail { running_steps } => Self::Fail {
                running_steps: running_steps.into(),
            },
            CommandActionWire::Cancel { running_steps } => Self::Cancel {
                running_steps: running_steps.into(),
            },
            CommandActionWire::MoveToVersion { version } => {
                Self::MoveToVersion { version: version.0 }
            }
        }
    }
}

context_union! {
    /// The other run that a recorded read names, with the definition that the
    /// caller's typed ref expects.
    pub enum ReadTargetWire, tag "kind" {
        WorkflowRun = "workflow_run" { run: RunLocationWire, workflow_name: NameText },
        TaskRun = "task_run" { run: TaskLocationWire, task_name: NameText },
    }
}

impl From<ReadTargetWire> for RecordedReadTarget {
    fn from(wire: ReadTargetWire) -> Self {
        match wire {
            ReadTargetWire::WorkflowRun { run, workflow_name } => Self::WorkflowRun {
                run: run.into(),
                workflow_name: workflow_name.0,
            },
            ReadTargetWire::TaskRun { run, task_name } => Self::TaskRun {
                run: run.into(),
                task_name: task_name.0,
            },
        }
    }
}

context_union! {
    /// What a recorded read reads: the state, or one published value.
    pub enum ReadWhatWire, tag "kind" {
        State = "state" {},
        PublishedValue = "published_value" { value_name_id: Int32 },
    }
}

impl From<ReadWhatWire> for RecordedReadWhat {
    fn from(wire: ReadWhatWire) -> Self {
        match wire {
            ReadWhatWire::State {} => Self::State,
            ReadWhatWire::PublishedValue { value_name_id } => Self::PublishedValue {
                value_name_id: value_name_id.0,
            },
        }
    }
}

context_union! {
    /// A signal arrival member: a declared signal with its match key, or the
    /// run's end request.
    pub enum SignalArrivalWire, tag "kind" {
        Declared = "declared" { name: SignalNameText, match_key: MatchKeyWire },
        EndRequest = "end_request" {},
    }
}

impl From<SignalArrivalWire> for SignalArrival {
    fn from(wire: SignalArrivalWire) -> Self {
        match wire {
            SignalArrivalWire::Declared { name, match_key } => Self::Declared {
                name: name.0,
                match_key: match_key.into(),
            },
            SignalArrivalWire::EndRequest {} => Self::EndRequest,
        }
    }
}

context_union! {
    /// The fact of a workflow run that a member waits on.
    pub enum WorkflowFactWire, tag "kind" {
        End = "end" {},
        State = "state" {},
        PublishedValue = "published_value" { value_name_id: Int32 },
    }
}

context_union! {
    /// The fact of a task run that a member waits on.
    pub enum TaskFactWire, tag "kind" {
        End = "end" {},
        PublishedValue = "published_value" { value_name_id: Int32 },
    }
}

context_union! {
    /// One fact of one other run that a member waits on.
    pub enum WatchedFactWire, tag "kind" {
        WorkflowRun = "workflow_run" { run: RunLocationWire, fact: WorkflowFactWire },
        TaskRun = "task_run" { run: TaskLocationWire, fact: TaskFactWire },
    }
}

impl From<WatchedFactWire> for WatchedFact {
    fn from(wire: WatchedFactWire) -> Self {
        match wire {
            WatchedFactWire::WorkflowRun { run, fact } => Self::WorkflowRun {
                run: run.into(),
                fact: match fact {
                    WorkflowFactWire::End {} => WorkflowRunFact::End,
                    WorkflowFactWire::State {} => WorkflowRunFact::State,
                    WorkflowFactWire::PublishedValue { value_name_id } => {
                        WorkflowRunFact::PublishedValue {
                            value_name_id: value_name_id.0,
                        }
                    }
                },
            },
            WatchedFactWire::TaskRun { run, fact } => Self::TaskRun {
                run: run.into(),
                fact: match fact {
                    TaskFactWire::End {} => TaskRunFact::End,
                    TaskFactWire::PublishedValue { value_name_id } => TaskRunFact::PublishedValue {
                        value_name_id: value_name_id.0,
                    },
                },
            },
        }
    }
}

context_union! {
    /// What a member saw last: its token.
    pub enum SeenTokenWire, tag "kind" {
        NotSeenYet = "not_seen_yet" {},
        StateChangeSeq = "state_change_seq" { seq: Int32 },
        PublishCount = "publish_count" { count: Int32 },
    }
}

impl From<SeenTokenWire> for SeenToken {
    fn from(wire: SeenTokenWire) -> Self {
        match wire {
            SeenTokenWire::NotSeenYet {} => Self::NotSeenYet,
            SeenTokenWire::StateChangeSeq { seq } => Self::StateChangeSeq(seq.0),
            SeenTokenWire::PublishCount { count } => Self::PublishCount(count.0),
        }
    }
}

context_union! {
    /// An other-run member: a fact after a token, or the reply to a sent signal.
    pub enum ChangeOfWire, tag "kind" {
        Observe = "observe" { watched: WatchedFactWire, after: SeenTokenWire },
        Reply = "reply" { sent: SentSignalWire },
    }
}

impl From<ChangeOfWire> for ChangeOfMember {
    fn from(wire: ChangeOfWire) -> Self {
        match wire {
            ChangeOfWire::Observe { watched, after } => Self::Observe {
                watched: watched.into(),
                after: after.into(),
            },
            ChangeOfWire::Reply { sent } => Self::Reply(sent.into()),
        }
    }
}

context_union! {
    /// One member of a durable wait.
    pub enum WaitMemberWire, tag "kind" {
        Step = "step" { handle: HandleWire },
        Signal = "signal" { arrival: SignalArrivalWire },
        Change = "change" { member: ChangeOfWire },
    }
}

impl From<WaitMemberWire> for WaitMember {
    fn from(wire: WaitMemberWire) -> Self {
        match wire {
            WaitMemberWire::Step { handle } => Self::Step(handle.into()),
            WaitMemberWire::Signal { arrival } => Self::Signal(arrival.into()),
            WaitMemberWire::Change { member } => Self::Change(member.into()),
        }
    }
}

context_union! {
    /// The time bound of a wait.
    pub enum WaitUntilWire, tag "kind" {
        NoTimeBound = "no_time_bound" {},
        Bound = "bound" { target: TimerWire },
    }
}

impl From<WaitUntilWire> for WaitUntil {
    fn from(wire: WaitUntilWire) -> Self {
        match wire {
            WaitUntilWire::NoTimeBound {} => Self::NoTimeBound,
            WaitUntilWire::Bound { target } => Self::Bound(target.into()),
        }
    }
}
