//! The definitions of an app as a client declares them: the input of the
//! check. Every number is wide ([`DeclaredNumber`]) and every task option is
//! as given, so a value outside its bound reaches the check, which refuses it
//! with its code and text and only then builds the narrow
//! [`AppDefinitions`](crate::core::declarations::AppDefinitions) that
//! registration reads.
//!
//! The bridges fill these types from the declarations of their client and
//! check nothing; the check is the one owner of every bound.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::fmt;
use std::time::Duration;

use crate::check_words::inputs::RetryCodeDeclaration;
use crate::check_words::problem::DefinitionSite;
use crate::core::config::schedule::SchedulePattern;
use crate::core::declarations::{
    wait_edges_of, EndHookDeadline, HookTargetSpec, PlaceReuseStart, RetentionFamily,
    RunLimitBinding, RunLimitScope, RunLimitWhenFull, SuspectedTasks, TaskKind, WaitEdgeSpec,
    WaitTarget, WorkflowForm,
};
use crate::core::keys::MatchKeyRule;
use crate::core::task::declared_options::{
    check_declared_options, DeclaredMaxDelay, DeclaredMicroseconds, DeclaredRetry,
    DeclaredTaskOptions, RetryCodeScope,
};
use crate::core::task::{ExecutionMode, TaskOutputLimit};

/// A whole number as a client declares it, before the check reads it against
/// the bound of its field. Each client reads its own number into one of the
/// variants; the check refuses a number outside the bound of its field with
/// `VALUE_OUT_OF_BOUND`, whatever its variant.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum DeclaredSign {
    /// The number is below zero.
    Negative,
    /// The number is above zero.
    Positive,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum DeclaredNumber {
    /// A whole number of the signed 64-bit range.
    Whole(i64),
    /// A whole number outside the signed 64-bit range (a Python `int`, or a
    /// TypeScript number that is whole), as the client writes it, with its
    /// sign as a typed field.
    WholeOutside64Bits { sign: DeclaredSign, text: String },
    /// A number that is not whole (a TypeScript number with a fraction), as
    /// the client writes it.
    NotWhole { text: String },
}

impl DeclaredNumber {
    /// The number when it is whole and inside the signed 64-bit range. Pure.
    pub const fn whole(&self) -> Option<i64> {
        match self {
            Self::Whole(value) => Some(*value),
            Self::WholeOutside64Bits { .. } | Self::NotWhole { .. } => None,
        }
    }

    /// `true` when the number is the whole number `value`. Pure.
    pub const fn is(&self, value: i64) -> bool {
        match self {
            Self::Whole(whole) => *whole == value,
            Self::WholeOutside64Bits { .. } | Self::NotWhole { .. } => false,
        }
    }
}

impl DeclaredNumber {
    /// The microseconds of `duration` as a declared number: whole when the
    /// duration is a whole number of microseconds that fits 64 bits, and
    /// otherwise the text of its microseconds (with the fraction of a
    /// microsecond as three more digits). A client whose durations hold
    /// nanoseconds builds its declared durations with it. Pure.
    pub fn microseconds_of(duration: Duration) -> Self {
        let micros = duration.as_micros();
        let nanos_below_a_micro = duration.subsec_nanos() % 1_000;
        match (nanos_below_a_micro, i64::try_from(micros)) {
            (0, Ok(whole)) => Self::Whole(whole),
            (0, Err(_)) => Self::WholeOutside64Bits {
                sign: DeclaredSign::Positive,
                text: micros.to_string(),
            },
            (fraction, Ok(_) | Err(_)) => Self::NotWhole {
                text: format!("{micros}.{fraction:03}"),
            },
        }
    }
}

impl fmt::Display for DeclaredNumber {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Whole(value) => write!(formatter, "{value}"),
            Self::WholeOutside64Bits { text, .. } | Self::NotWhole { text } => {
                formatter.write_str(text)
            }
        }
    }
}

impl From<i64> for DeclaredNumber {
    fn from(value: i64) -> Self {
        Self::Whole(value)
    }
}

impl From<i32> for DeclaredNumber {
    fn from(value: i32) -> Self {
        Self::Whole(i64::from(value))
    }
}

impl From<i16> for DeclaredNumber {
    fn from(value: i16) -> Self {
        Self::Whole(i64::from(value))
    }
}

impl From<u32> for DeclaredNumber {
    fn from(value: u32) -> Self {
        Self::Whole(i64::from(value))
    }
}

impl From<u8> for DeclaredNumber {
    fn from(value: u8) -> Self {
        Self::Whole(i64::from(value))
    }
}

/// A queue that a task or a workflow names, with its priority and its cap.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeclaredQueue {
    pub name: String,
    /// 1 to 100 (1 is the highest).
    pub priority: DeclaredNumber,
    /// The cap of the queue's running tasks; none for no cap.
    pub cap: DeclaredQueueCap,
    /// The site of the queue declaration.
    pub site: DefinitionSite,
}

/// A published value as a client declares it: its name and its declaration site.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeclaredPublishedValue {
    pub name: String,
    pub site: DefinitionSite,
}

/// An error code as a client declares it: its code text and its declaration site.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeclaredErrorCode {
    pub code: String,
    pub site: DefinitionSite,
}

/// The cap of a queue's running tasks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeclaredQueueCap {
    /// No cap.
    Unlimited,
    /// At most `limit` running tasks (1 to 2,147,483,647), in a permit pool
    /// of `stripes` stripes, or of the default stripes.
    AtMost {
        limit: DeclaredNumber,
        stripes: DeclaredStripes,
    },
}

/// The stripes of a permit pool.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeclaredStripes {
    /// The default: `min(64, limit)`.
    Default,
    /// This many stripes: 1 to `min(64, limit)`.
    Count(DeclaredNumber),
}

/// How long the records of a run are kept.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeclaredRetention {
    /// A number of whole days: 1 to 18,250.
    Days(DeclaredNumber),
    /// For ever.
    Forever,
}

/// One retention class that the definitions use.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeclaredRetentionClass {
    pub family: RetentionFamily,
    pub retention: DeclaredRetention,
    /// The site of the retention class declaration.
    pub site: DefinitionSite,
}

/// The reuse delay of a run limit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeclaredPlaceReuse {
    /// Above 0, at most `DEADLINE_LENGTH_MAXIMUM`.
    pub delay_micros: DeclaredNumber,
    pub counts_from: PlaceReuseStart,
}

/// A run limit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeclaredRunLimit {
    pub name: String,
    /// The open places of a new limit: 1 to `RUN_LIMIT_MAXIMUM`.
    pub initial_max_open: DeclaredNumber,
    /// The delay before a place is taken again; none: at once after its holder's end.
    pub place_reuse: Option<DeclaredPlaceReuse>,
    pub when_full: RunLimitWhenFull,
    /// The top-level input field that keys the limit; `Some` exactly when
    /// `scope` is [`RunLimitScope::InputField`].
    pub key_field: Option<String>,
    pub scope: RunLimitScope,
    /// The site of the run limit declaration.
    pub site: DefinitionSite,
}

/// What an isolated task does on a stop request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeclaredOnStopRequest {
    /// Not set by the user: the core applies `KillAfterGrace` for an isolated
    /// task (with the default cancel grace when `cancel_grace` is also not set).
    NotSet,
    KillAfterGrace,
    LeaveToBody,
}

/// Where a task runs, by its kind.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeclaredTaskPlacement {
    /// A task that a worker claims from a queue.
    Queued {
        /// None when the user named no queue: the core uses `DEFAULT_QUEUE_NAME`.
        queue_name: Option<String>,
        execution_mode: ExecutionMode,
        run_limit: Option<RunLimitBinding>,
        cancel_grace: DeclaredCancelGrace,
        /// Stop policy for isolated tasks; `NotSet` means the core default.
        on_stop_request: DeclaredOnStopRequest,
        output_limit: DeclaredOutputLimit,
        /// None when the user named no retention: the core uses `default_retention`.
        retention: Option<DeclaredRetention>,
    },
    /// A task that runs inside the transaction of its workflow's wake-up.
    DatabaseStep,
}

/// The cancel grace of a queued task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeclaredCancelGrace {
    /// The task names none: the execution mode decides.
    NotSet,
    /// This many microseconds.
    Microseconds(DeclaredNumber),
}

/// How much live output one attempt of a queued task may store, as the task declares it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeclaredOutputLimit {
    /// The task names none: the core uses `DEFAULT_OUTPUT_LIMIT_BYTES`.
    NotSet,
    AtMost(DeclaredNumber),
    Unlimited,
}

/// The waits of a retry policy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeclaredBackoff {
    /// One wait per retry, or one wait for every retry, in microseconds:
    /// each at least 1 second.
    Fixed {
        intervals_micros: Vec<DeclaredNumber>,
    },
    /// A base wait in microseconds (at least 1 second) that doubles with each
    /// retry, up to a cap.
    Exponential {
        base_micros: DeclaredNumber,
        max_delay: DeclaredMaxDelayMicros,
    },
}

/// The longest wait of an exponential policy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeclaredMaxDelayMicros {
    /// No cap: the wait doubles with each retry.
    NoCap,
    /// At most this many microseconds (above 0).
    AtMost(DeclaredNumber),
}

/// The retry policy of a task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeclaredTaskRetry {
    /// Not set by the user: the core applies `NoRetry` and lists `retry` as a
    /// used default.
    NotSet,
    /// The first failed attempt ends the run.
    NoRetry,
    /// These failures start a new attempt, up to `max_attempts` attempts.
    RetryOn {
        /// The codes that retry the task, as the client names them.
        codes: Vec<RetryCodeDeclaration>,
        /// The first attempt and its retries: 2 to 32,767.
        max_attempts: DeclaredNumber,
        /// 0 to 100.
        jitter_percent: DeclaredNumber,
        backoff: DeclaredBackoff,
    },
}

/// The stored `task_options` text that the core writes from a declared retry
/// policy and timeout, for the inline and database steps of a task; none for
/// no retry policy and for a declaration that the core refuses. Pure.
pub fn stored_step_options_text(
    retry: &DeclaredTaskRetry,
    timeout_micros: Option<&DeclaredNumber>,
) -> Option<String> {
    let DeclaredTaskRetry::RetryOn {
        codes,
        max_attempts,
        jitter_percent,
        backoff,
    } = retry
    else {
        return None;
    };
    let duration_of = |number: &DeclaredNumber| -> Option<std::time::Duration> {
        u64::try_from(number.whole()?)
            .ok()
            .map(std::time::Duration::from_micros)
    };
    let retry_for: Vec<String> = codes
        .iter()
        .map(|code| match code {
            RetryCodeDeclaration::BuiltIn(built_in) => built_in.as_str().to_owned(),
            RetryCodeDeclaration::Declared(text) => text.clone(),
        })
        .collect();
    let declared_retry = match backoff {
        DeclaredBackoff::Fixed { intervals_micros } => DeclaredRetry::Fixed {
            intervals: intervals_micros
                .iter()
                .map(duration_of)
                .collect::<Option<Vec<_>>>()?,
            max_attempts: max_attempts.whole()?,
            jitter_percent: u8::try_from(jitter_percent.whole()?).ok()?,
            retry_for,
        },
        DeclaredBackoff::Exponential {
            base_micros,
            max_delay,
        } => DeclaredRetry::Exponential {
            base: duration_of(base_micros)?,
            max_attempts: max_attempts.whole()?,
            jitter_percent: u8::try_from(jitter_percent.whole()?).ok()?,
            max_delay: match max_delay {
                DeclaredMaxDelayMicros::NoCap => DeclaredMaxDelay::NoCap,
                DeclaredMaxDelayMicros::AtMost(micros) => {
                    DeclaredMaxDelay::Duration(duration_of(micros)?)
                }
            },
            retry_for,
        },
    };
    let timeout = match timeout_micros {
        None => DeclaredMicroseconds::NotSet,
        Some(number) => DeclaredMicroseconds::Set(u64::try_from(number.whole()?).ok()?),
    };
    let options = check_declared_options(DeclaredTaskOptions {
        task_name: "step".to_owned(),
        queue: "default".to_owned(),
        execution: crate::core::task::ExecutionMode::Isolated,
        timeout_micros: timeout,
        cancel_grace_micros: DeclaredMicroseconds::NotSet,
        output_limit: TaskOutputLimit::NotDeclared,
        retry: declared_retry,
        retry_codes: RetryCodeScope::AnyCustomCode,
    })
    .ok()?;
    Some(crate::core::task::options::stored_step_options_text(
        options.retry_policy.as_ref(),
        options.retry_for.as_deref(),
        options.timeout_micros,
    ))
}

/// One task as a client declares it: where it runs, its options as given,
/// and the error codes that it declares.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeclaredTask {
    pub name: String,
    pub placement: DeclaredTaskPlacement,
    /// The timeout in microseconds: 1 second to about 49.7 days.
    pub timeout_micros: DeclaredNumber,
    pub retry: DeclaredTaskRetry,
    /// The error codes that the task declares.
    pub declared_error_codes: Vec<DeclaredErrorCode>,
    pub published_values: Vec<DeclaredPublishedValue>,
    /// The site of the task declaration.
    pub site: DefinitionSite,
}

impl DeclaredTask {
    /// The texts of the error codes that the task declares. Pure.
    pub fn declared_error_code_texts(&self) -> Vec<String> {
        self.declared_error_codes
            .iter()
            .map(|code| code.code.clone())
            .collect()
    }

    /// Whether the task declares the error code `text`. Pure.
    pub fn declares_error_code(&self, text: &str) -> bool {
        self.declared_error_codes
            .iter()
            .any(|code| code.code == text)
    }

    /// The names of the published values of the task. Pure.
    pub fn published_value_names(&self) -> Vec<&str> {
        self.published_values
            .iter()
            .map(|value| value.name.as_str())
            .collect()
    }
}

impl DeclaredTask {
    /// The kind of the task.
    pub const fn kind(&self) -> TaskKind {
        match self.placement {
            DeclaredTaskPlacement::Queued { .. } => TaskKind::Queued,
            DeclaredTaskPlacement::DatabaseStep => TaskKind::DatabaseStep,
        }
    }

    /// The queue of a queued task; none for a database step task.
    pub fn queue_name(&self) -> Option<&str> {
        match &self.placement {
            DeclaredTaskPlacement::Queued { queue_name, .. } => Some(
                queue_name
                    .as_deref()
                    .unwrap_or(crate::core::config::queue::DEFAULT_QUEUE_NAME),
            ),
            DeclaredTaskPlacement::DatabaseStep => None,
        }
    }

    /// The execution mode of a queued task; none for a database step task.
    pub const fn execution_mode(&self) -> Option<ExecutionMode> {
        match &self.placement {
            DeclaredTaskPlacement::Queued { execution_mode, .. } => Some(*execution_mode),
            DeclaredTaskPlacement::DatabaseStep => None,
        }
    }

    /// The run limit binding of a queued task; none for a task with no limit
    /// and for a database step task.
    pub const fn run_limit(&self) -> Option<&RunLimitBinding> {
        match &self.placement {
            DeclaredTaskPlacement::Queued { run_limit, .. } => run_limit.as_ref(),
            DeclaredTaskPlacement::DatabaseStep => None,
        }
    }
}

/// A signal that a workflow declares.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeclaredSignal {
    pub name: String,
    /// The most buffered signals of a run: 1 to `MAX_SIGNAL_BUFFER_LIMIT`.
    pub buffer_limit: DeclaredNumber,
    /// Whether each send and each wait of the signal gives a match key.
    pub match_key_rule: MatchKeyRule,
    /// The site of the signal declaration.
    pub site: DefinitionSite,
}

/// A workflow, by its name, with its form, signals and published values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeclaredWorkflow {
    pub name: String,
    pub form: WorkflowForm,
    pub signals: Vec<DeclaredSignal>,
    pub published_values: Vec<DeclaredPublishedValue>,
    /// The site of the workflow declaration.
    pub site: DefinitionSite,
}

impl DeclaredWorkflow {
    /// The names of the published values of the workflow. Pure.
    pub fn published_value_names(&self) -> Vec<&str> {
        self.published_values
            .iter()
            .map(|value| value.name.as_str())
            .collect()
    }
}

/// The form of a workflow version, with what only that form carries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeclaredVersionBody {
    /// A graph version: it has no segments.
    Graph {
        /// The number of its check inputs: 1 to
        /// [`GRAPH_CHECK_INPUT_MAXIMUM`](perennial_core::check::GRAPH_CHECK_INPUT_MAXIMUM).
        check_input_count: usize,
    },
    /// A durable function version.
    DurableFunction {
        /// The most steps of one segment: 1 to `MAX_STEPS_PER_SEGMENT_MAXIMUM`.
        segment_limit: DeclaredNumber,
        /// The runs that the version waits on by reference.
        observed_definitions: Vec<WaitTarget>,
        /// The runs that the version starts and does not wait on.
        sent_definitions: Vec<WaitTarget>,
    },
}

impl DeclaredVersionBody {
    /// The form of the version.
    pub const fn form(&self) -> WorkflowForm {
        match self {
            Self::Graph { .. } => WorkflowForm::Graph,
            Self::DurableFunction { .. } => WorkflowForm::DurableFunction,
        }
    }
}

/// The deadline of the run of an end hook's task.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum DeclaredHookDeadline {
    /// The end time of the subject plus this many microseconds: above 0, at
    /// most `DEADLINE_LENGTH_MAXIMUM`.
    AfterEndMicros(DeclaredNumber),
    /// The run has no deadline.
    NoDeadline,
}

impl From<EndHookDeadline> for DeclaredHookDeadline {
    /// The declared form of a narrow deadline (a hook of a graph node).
    fn from(deadline: EndHookDeadline) -> Self {
        match deadline {
            EndHookDeadline::AfterEnd(length) => {
                Self::AfterEndMicros(DeclaredNumber::microseconds_of(length))
            }
            EndHookDeadline::NoDeadline => Self::NoDeadline,
        }
    }
}

/// The deadline of a run of a workflow version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeclaredRunDeadline {
    /// The due time of the run plus this many microseconds: above 0, at most
    /// `DEADLINE_LENGTH_MAXIMUM`.
    AfterDueMicros(DeclaredNumber),
    /// The run has no deadline.
    NoDeadline,
}

/// The target of one end hook of a workflow version.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum DeclaredHookTarget {
    /// A queued task with the deadline of its run.
    Task {
        task_name: String,
        deadline: DeclaredHookDeadline,
    },
    /// A workflow version.
    WorkflowVersion {
        workflow_name: String,
        version: DeclaredNumber,
    },
}

impl From<&HookTargetSpec> for DeclaredHookTarget {
    /// The declared form of a hook target that a graph node names: its
    /// version is a number inside its bound.
    fn from(hook: &HookTargetSpec) -> Self {
        match hook {
            HookTargetSpec::Task {
                task_name,
                deadline,
            } => Self::Task {
                task_name: task_name.clone(),
                deadline: DeclaredHookDeadline::from(*deadline),
            },
            HookTargetSpec::WorkflowVersion {
                workflow_name,
                version,
            } => Self::WorkflowVersion {
                workflow_name: workflow_name.clone(),
                version: DeclaredNumber::from(*version),
            },
        }
    }
}

/// One version of a workflow.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeclaredWorkflowVersion {
    pub workflow_name: String,
    /// 1 to 32,767.
    pub version: DeclaredNumber,
    /// None when the user named no queue: the core uses `DEFAULT_QUEUE_NAME`.
    pub wake_up_queue: Option<String>,
    /// 1 to 100. None when the user named no queue: the core uses `DEFAULT_QUEUE_PRIORITY`.
    pub wake_up_priority: Option<DeclaredNumber>,
    pub execution_mode: ExecutionMode,
    pub run_limit: Option<RunLimitBinding>,
    /// None when the user named no retention: the core uses `default_retention`.
    pub retention: Option<DeclaredRetention>,
    pub run_deadline: DeclaredRunDeadline,
    pub body: DeclaredVersionBody,
    pub run_hooks: Vec<DeclaredHookTarget>,
    pub step_definitions: Vec<WaitTarget>,
    /// The names of the signals that this version accepts.
    pub signals: Vec<String>,
    /// The site of the workflow version declaration.
    pub site: DefinitionSite,
}

impl DeclaredWorkflowVersion {
    /// The wake-up queue name, defaulting to `DEFAULT_QUEUE_NAME` when not set.
    pub fn resolved_wake_up_queue(&self) -> &str {
        self.wake_up_queue
            .as_deref()
            .unwrap_or(crate::core::config::queue::DEFAULT_QUEUE_NAME)
    }

    /// The runs that the version waits on by reference; none for a graph.
    pub fn observed_definitions(&self) -> &[WaitTarget] {
        match &self.body {
            DeclaredVersionBody::Graph { .. } => &[],
            DeclaredVersionBody::DurableFunction {
                observed_definitions,
                ..
            } => observed_definitions,
        }
    }

    /// The runs that the version starts and does not wait on; none for a
    /// graph.
    pub fn sent_definitions(&self) -> &[WaitTarget] {
        match &self.body {
            DeclaredVersionBody::Graph { .. } => &[],
            DeclaredVersionBody::DurableFunction {
                sent_definitions, ..
            } => sent_definitions,
        }
    }

    /// The deduplicated static wait edges of the version: its steps and the
    /// runs that it observes. The runs that it sends make no wait edge.
    pub fn wait_edges(&self) -> Vec<WaitEdgeSpec> {
        wait_edges_of(&self.step_definitions, self.observed_definitions())
    }
}

/// The retention of a schedule target as the client could resolve it: the
/// retention that the schedule declares, or the default retention of a target
/// that the definitions list. The default of a target that the definitions do
/// not list is unknown: the references rule reports the unlisted target.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeclaredTargetRetention {
    /// The retention of the runs that the schedule fires.
    Resolved(DeclaredRetention),
    /// The target is not listed and the schedule names no retention.
    TargetNotListed,
}

/// The target of a code schedule, with the retention of the runs it fires.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeclaredScheduleTarget {
    Task {
        task_name: String,
        /// 1 to 100; none for the priority of the task's queue.
        priority: Option<DeclaredNumber>,
        /// The deadline of each fired run after its fire time, in
        /// microseconds: above 0, at most `DEADLINE_LENGTH_MAXIMUM`; none:
        /// no deadline.
        deadline_after_micros: Option<DeclaredNumber>,
        retention: DeclaredTargetRetention,
    },
    Workflow {
        workflow_name: String,
        /// The version that every fire starts: 1 to 32,767.
        version: DeclaredNumber,
        retention: DeclaredTargetRetention,
    },
}

impl DeclaredScheduleTarget {
    /// The retention class of the runs that the schedule fires: the
    /// retention of the target, in the family of the target; none when the
    /// target is not listed and the schedule names no retention.
    pub fn retention_class(&self) -> Option<DeclaredRetentionClass> {
        match self {
            Self::Task {
                retention: DeclaredTargetRetention::Resolved(retention),
                ..
            } => Some(DeclaredRetentionClass {
                family: RetentionFamily::Task,
                retention: retention.clone(),
                site: DefinitionSite::NotCaptured,
            }),
            Self::Workflow {
                retention: DeclaredTargetRetention::Resolved(retention),
                ..
            } => Some(DeclaredRetentionClass {
                family: RetentionFamily::Workflow,
                retention: retention.clone(),
                site: DefinitionSite::NotCaptured,
            }),
            Self::Task {
                retention: DeclaredTargetRetention::TargetNotListed,
                ..
            }
            | Self::Workflow {
                retention: DeclaredTargetRetention::TargetNotListed,
                ..
            } => None,
        }
    }
}

/// A schedule that the code of the app declares.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeclaredCodeSchedule {
    pub name: String,
    pub target: DeclaredScheduleTarget,
    /// The declared pattern text: the canonical JSON of a pattern or a five-field cron text, as the client declares
    /// it. The parse of the check reads it and refuses a text the core cannot parse with its code.
    pub pattern_text: String,
    pub time_zone: String,
    /// The most missed fires that one pass fires: 1 to 2,147,483,647.
    pub catch_up: DeclaredNumber,
    /// Plain input bytes (UTF-8 JSON).
    pub input: Vec<u8>,
    /// The site of the schedule declaration.
    pub site: DefinitionSite,
}

/// The code schedules that the app owns, under the name of their set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeclaredScheduleSet {
    pub name: String,
    pub schedules: Vec<DeclaredCodeSchedule>,
    /// The site of the set declaration.
    pub site: DefinitionSite,
}

/// The code schedules of an app, as its client declares them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeclaredCodeSchedules {
    /// The app declares no schedule set.
    NoSet,
    Set(DeclaredScheduleSet),
}

impl DeclaredCodeSchedules {
    /// The schedules of the set; none without a set. Pure.
    pub fn listed(&self) -> &[DeclaredCodeSchedule] {
        match self {
            Self::NoSet => &[],
            Self::Set(set) => &set.schedules,
        }
    }

    /// The schedules of the set `test-set`.
    #[cfg(any(test, feature = "test-support"))]
    pub fn test_set(schedules: Vec<DeclaredCodeSchedule>) -> Self {
        Self::Set(DeclaredScheduleSet {
            name: "test-set".to_owned(),
            schedules,
            site: DefinitionSite::NotCaptured,
        })
    }

    /// The schedules of the set, to change them; it makes the empty set
    /// `test-set` when there is no set.
    #[cfg(any(test, feature = "test-support"))]
    pub fn listed_mut(&mut self) -> &mut Vec<DeclaredCodeSchedule> {
        if *self == Self::NoSet {
            *self = Self::test_set(Vec::new());
        }
        match self {
            Self::Set(set) => &mut set.schedules,
            Self::NoSet => panic!("the set is made above"),
        }
    }
}

/// The cap of the running tasks of the whole cluster.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeclaredClusterCap {
    /// No cap.
    Unlimited,
    /// At most `limit` running tasks (1 to 2,147,483,647) in a permit pool of
    /// `stripes` stripes, or of the default stripes.
    AtMost {
        limit: DeclaredNumber,
        stripes: DeclaredStripes,
    },
}

/// The size limit of one stored value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeclaredStoredValueLimit {
    /// At most this many bytes (`STORED_VALUE_MIN_BYTES..=STORED_VALUE_MAXIMUM`).
    AtMostBytes(DeclaredNumber),
    /// The largest value that storage can carry.
    LargestStorable,
}

/// The settings of the whole cluster.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeclaredClusterSettings {
    pub stored_value_limit: DeclaredStoredValueLimit,
    pub cluster_cap: DeclaredClusterCap,
    /// 1 to `MAX_CLUSTER_WINDOW_DAYS`.
    pub worker_snapshot_days: DeclaredNumber,
    /// 1 to `MAX_CLUSTER_WINDOW_DAYS`.
    pub incident_record_days: DeclaredNumber,
    /// 1 to `MAX_CLUSTER_WINDOW_DAYS`.
    pub request_record_days: DeclaredNumber,
    /// 0 to `BATCHES_AT_ONCE_MAXIMUM`.
    pub batches_at_once: DeclaredNumber,
    pub suspected_tasks: SuspectedTasks,
    /// The shared lock table entries that the live check keeps free for the
    /// applications of the server that are not Perennial apps.
    pub lock_entries_for_other_apps: DeclaredNumber,
    /// The site of the cluster settings declaration.
    pub site: DefinitionSite,
}

/// Every definition of an app as its client declares them: the input of the
/// check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeclaredDefinitions {
    /// The queues that the tasks and the workflows of the app name.
    pub queues: Vec<DeclaredQueue>,
    pub retention_classes: Vec<DeclaredRetentionClass>,
    /// The retention of a definition that names none. `None` means the core
    /// default (`DEFAULT_DEFINITION_RETENTION_DAYS`, 7 days).
    pub default_retention: Option<DeclaredRetention>,
    pub error_codes: Vec<DeclaredErrorCode>,
    pub run_limits: Vec<DeclaredRunLimit>,
    pub tasks: Vec<DeclaredTask>,
    pub workflows: Vec<DeclaredWorkflow>,
    pub workflow_versions: Vec<DeclaredWorkflowVersion>,
    pub code_schedules: DeclaredCodeSchedules,
    pub cluster_settings: DeclaredClusterSettings,
    /// The site of the call that builds the definitions list.
    pub site: DefinitionSite,
}

impl DeclaredDefinitions {
    /// The task named `name`, when the definitions list it. Pure.
    pub fn task(&self, name: &str) -> Option<&DeclaredTask> {
        self.tasks.iter().find(|task| task.name == name)
    }

    /// The workflow named `name`, when the definitions list it. Pure.
    pub fn workflow(&self, name: &str) -> Option<&DeclaredWorkflow> {
        self.workflows.iter().find(|workflow| workflow.name == name)
    }

    /// The workflow version `name` at `version`, when the definitions list
    /// it. Pure.
    pub fn workflow_version(
        &self,
        name: &str,
        version: &DeclaredNumber,
    ) -> Option<&DeclaredWorkflowVersion> {
        self.workflow_versions
            .iter()
            .find(|candidate| candidate.workflow_name == name && candidate.version == *version)
    }

    /// The run limit named `name`, when the definitions list it. Pure.
    pub fn run_limit(&self, name: &str) -> Option<&DeclaredRunLimit> {
        self.run_limits.iter().find(|limit| limit.name == name)
    }

    /// The code schedule named `name`, when the definitions list it. Pure.
    pub fn code_schedule(&self, name: &str) -> Option<&DeclaredCodeSchedule> {
        self.code_schedules
            .listed()
            .iter()
            .find(|schedule| schedule.name == name)
    }
}

#[cfg(any(test, feature = "test-support"))]
mod widened_for_tests {
    use super::*;
    use crate::core::declarations::{
        AppDefinitions, ClusterCapDeclaration, RetentionKind, ScheduleTargetSpec,
        StoredValueLimitDeclaration, TaskPlacement, WorkflowVersionBody,
    };

    /// The timeout of a widened task: 30 seconds, below the wake-up time
    /// limit of the test workers, so an inline step of it is allowed.
    const WIDENED_TIMEOUT_MICROS: i64 = 30_000_000;

    /// The retention that a widened fixture names for the runs of `family`:
    /// the retention of the first class of that family that the app declares
    /// (the check refuses a retention that no class lists), and 7 days, the
    /// default of the definitions, for an app that declares none.
    fn widened_retention(defs: &AppDefinitions, family: RetentionFamily) -> DeclaredRetention {
        defs.retention_classes
            .iter()
            .find(|class| class.family == family)
            .map_or(DeclaredRetention::Days(7.into()), |class| {
                retention_of(class.kind)
            })
    }

    fn retention_of(kind: RetentionKind) -> DeclaredRetention {
        match kind {
            RetentionKind::Period { days } => DeclaredRetention::Days(days.into()),
            RetentionKind::Forever => DeclaredRetention::Forever,
        }
    }

    fn cap_of(limit: Option<i32>, stripes: Option<i16>) -> DeclaredClusterCap {
        match limit {
            None => DeclaredClusterCap::Unlimited,
            Some(limit) => DeclaredClusterCap::AtMost {
                limit: limit.into(),
                stripes: stripes.map_or(DeclaredStripes::Default, |count| {
                    DeclaredStripes::Count(count.into())
                }),
            },
        }
    }

    fn queue_cap_of(limit: Option<i32>, stripes: Option<i16>) -> DeclaredQueueCap {
        match cap_of(limit, stripes) {
            DeclaredClusterCap::Unlimited => DeclaredQueueCap::Unlimited,
            DeclaredClusterCap::AtMost { limit, stripes } => {
                DeclaredQueueCap::AtMost { limit, stripes }
            }
        }
    }

    fn task_of(
        default_retention: &DeclaredRetention,
        task: &crate::core::declarations::TaskDeclaration,
    ) -> DeclaredTask {
        let placement = match &task.placement {
            TaskPlacement::Queued {
                queue_name,
                execution_mode,
                run_limit,
                retention,
            } => DeclaredTaskPlacement::Queued {
                queue_name: Some(queue_name.clone()),
                execution_mode: *execution_mode,
                run_limit: run_limit.clone(),
                cancel_grace: DeclaredCancelGrace::NotSet,
                on_stop_request: DeclaredOnStopRequest::NotSet,
                output_limit: DeclaredOutputLimit::NotSet,
                retention: Some(
                    (*retention)
                        .map(retention_of)
                        .unwrap_or_else(|| default_retention.clone()),
                ),
            },
            TaskPlacement::DatabaseStep => DeclaredTaskPlacement::DatabaseStep,
        };
        DeclaredTask {
            name: task.name.clone(),
            placement,
            timeout_micros: DeclaredNumber::Whole(WIDENED_TIMEOUT_MICROS),
            retry: DeclaredTaskRetry::NoRetry,
            declared_error_codes: Vec::new(),
            published_values: task
                .published_value_names
                .iter()
                .map(|name| DeclaredPublishedValue {
                    name: name.clone(),
                    site: DefinitionSite::NotCaptured,
                })
                .collect(),
            site: DefinitionSite::NotCaptured,
        }
    }

    fn version_of(
        default_retention: &DeclaredRetention,
        version: &crate::core::declarations::WorkflowVersionDeclaration,
    ) -> DeclaredWorkflowVersion {
        let body = match &version.body {
            WorkflowVersionBody::Graph => DeclaredVersionBody::Graph {
                check_input_count: 1,
            },
            WorkflowVersionBody::DurableFunction {
                segment_limit,
                observed_definitions,
                sent_definitions,
            } => DeclaredVersionBody::DurableFunction {
                segment_limit: segment_limit.get().into(),
                observed_definitions: observed_definitions.clone(),
                sent_definitions: sent_definitions.clone(),
            },
        };
        DeclaredWorkflowVersion {
            workflow_name: version.workflow_name.clone(),
            version: version.version.into(),
            wake_up_queue: Some(version.wake_up_queue.clone()),
            wake_up_priority: Some(version.wake_up_priority.into()),
            execution_mode: version.execution_mode,
            run_limit: version.run_limit.clone(),
            retention: Some(
                version
                    .retention
                    .map(retention_of)
                    .unwrap_or_else(|| default_retention.clone()),
            ),
            run_deadline: match version.run_deadline {
                crate::core::declarations::WorkflowRunDeadline::AfterDue(length) => {
                    DeclaredRunDeadline::AfterDueMicros(DeclaredNumber::microseconds_of(length))
                }
                crate::core::declarations::WorkflowRunDeadline::NoDeadline => {
                    DeclaredRunDeadline::NoDeadline
                }
            },
            body,
            run_hooks: version
                .run_hooks
                .iter()
                .map(DeclaredHookTarget::from)
                .collect(),
            step_definitions: version.step_definitions.clone(),
            signals: version.signals.clone(),
            site: DefinitionSite::NotCaptured,
        }
    }

    fn schedule_of(
        schedule: &crate::core::declarations::CodeScheduleDeclaration,
    ) -> DeclaredCodeSchedule {
        let target = match &schedule.target {
            ScheduleTargetSpec::Task {
                task_name,
                priority,
                deadline_after,
                retention,
            } => DeclaredScheduleTarget::Task {
                task_name: task_name.clone(),
                priority: priority.map(DeclaredNumber::from),
                deadline_after_micros: deadline_after.map(DeclaredNumber::microseconds_of),
                retention: DeclaredTargetRetention::Resolved(retention_of(*retention)),
            },
            ScheduleTargetSpec::Workflow {
                workflow_name,
                version,
                retention,
            } => DeclaredScheduleTarget::Workflow {
                workflow_name: workflow_name.clone(),
                version: (*version).into(),
                retention: DeclaredTargetRetention::Resolved(retention_of(*retention)),
            },
        };
        DeclaredCodeSchedule {
            name: schedule.name.clone(),
            target,
            pattern_text: serde_json::to_string(&schedule.pattern)
                .expect("the pattern of a narrow schedule declaration encodes to JSON"),
            time_zone: schedule.time_zone.clone(),
            catch_up: schedule.catch_up.into(),
            input: schedule.input.clone(),
            site: DefinitionSite::NotCaptured,
        }
    }

    fn workflow_of(workflow: &crate::core::declarations::WorkflowDeclaration) -> DeclaredWorkflow {
        DeclaredWorkflow {
            name: workflow.name.clone(),
            form: workflow.form,
            signals: workflow
                .signals
                .iter()
                .map(|signal| DeclaredSignal {
                    name: signal.name.clone(),
                    buffer_limit: signal.buffer_limit.into(),
                    match_key_rule: signal.match_key_rule,
                    site: DefinitionSite::NotCaptured,
                })
                .collect(),
            published_values: workflow
                .published_value_names
                .iter()
                .map(|name| DeclaredPublishedValue {
                    name: name.clone(),
                    site: DefinitionSite::NotCaptured,
                })
                .collect(),
            site: DefinitionSite::NotCaptured,
        }
    }

    impl DeclaredDefinitions {
        /// The declared form of `defs` for a test that builds the narrow
        /// definitions. Every number and name is the same; a task declares
        /// a timeout of 30 seconds, no retry, no cancel grace and no error code
        /// (the narrow form holds only the stored text of its options).
        pub fn widened_for_test(defs: &AppDefinitions) -> Self {
            let task_retention = widened_retention(defs, RetentionFamily::Task);
            let workflow_retention = widened_retention(defs, RetentionFamily::Workflow);
            Self {
                queues: defs.queues.iter().map(widened_queue).collect(),
                retention_classes: defs
                    .retention_classes
                    .iter()
                    .map(widened_retention_class)
                    .collect(),
                default_retention: Some(task_retention.clone()),
                error_codes: defs
                    .error_codes
                    .iter()
                    .map(String::as_str)
                    .map(widened_error_code)
                    .collect(),
                run_limits: defs.run_limits.iter().map(widened_run_limit).collect(),
                tasks: defs
                    .tasks
                    .iter()
                    .map(|task| task_of(&task_retention, task))
                    .collect(),
                workflows: defs.workflows.iter().map(workflow_of).collect(),
                workflow_versions: defs
                    .workflow_versions
                    .iter()
                    .map(|version| version_of(&workflow_retention, version))
                    .collect(),
                code_schedules: match &defs.code_schedules {
                    crate::core::declarations::CodeSchedules::NoSet => DeclaredCodeSchedules::NoSet,
                    crate::core::declarations::CodeSchedules::Set(set) => {
                        DeclaredCodeSchedules::Set(DeclaredScheduleSet {
                            name: set.name.clone(),
                            schedules: set.schedules.iter().map(schedule_of).collect(),
                            site: DefinitionSite::NotCaptured,
                        })
                    }
                },
                cluster_settings: widened_cluster_settings(&defs.cluster_settings),
                site: DefinitionSite::NotCaptured,
            }
        }
    }

    fn widened_queue(queue: &crate::core::declarations::QueueDeclaration) -> DeclaredQueue {
        DeclaredQueue {
            name: queue.name.clone(),
            priority: queue.priority.into(),
            cap: queue_cap_of(queue.permit_limit, queue.stripe_count),
            site: DefinitionSite::NotCaptured,
        }
    }

    fn widened_retention_class(
        class: &crate::core::declarations::RetentionClassDeclaration,
    ) -> DeclaredRetentionClass {
        DeclaredRetentionClass {
            family: class.family,
            retention: retention_of(class.kind),
            site: DefinitionSite::NotCaptured,
        }
    }

    fn widened_error_code(code: &str) -> DeclaredErrorCode {
        DeclaredErrorCode {
            code: code.to_owned(),
            site: DefinitionSite::NotCaptured,
        }
    }

    fn widened_run_limit(
        limit: &crate::core::declarations::RunLimitDeclaration,
    ) -> DeclaredRunLimit {
        DeclaredRunLimit {
            name: limit.name.clone(),
            initial_max_open: limit.initial_max_open.into(),
            place_reuse: limit.place_reuse.map(|reuse| DeclaredPlaceReuse {
                delay_micros: DeclaredNumber::microseconds_of(reuse.delay),
                counts_from: reuse.counts_from,
            }),
            when_full: limit.when_full,
            key_field: limit.key_field.clone(),
            scope: limit.scope,
            site: DefinitionSite::NotCaptured,
        }
    }

    fn widened_cluster_settings(
        cluster: &crate::core::declarations::ClusterSettingsDeclaration,
    ) -> DeclaredClusterSettings {
        let (cap_limit, cap_stripes) = match cluster.cluster_cap {
            Some(ClusterCapDeclaration { limit, stripes }) => (Some(limit), stripes),
            None => (None, None),
        };
        DeclaredClusterSettings {
            stored_value_limit: match cluster.stored_value_limit {
                StoredValueLimitDeclaration::AtMostBytes(bytes) => {
                    DeclaredStoredValueLimit::AtMostBytes(bytes.into())
                }
                StoredValueLimitDeclaration::LargestStorable => {
                    DeclaredStoredValueLimit::LargestStorable
                }
            },
            cluster_cap: cap_of(cap_limit, cap_stripes),
            worker_snapshot_days: cluster.worker_snapshot_days.into(),
            incident_record_days: cluster.incident_record_days.into(),
            request_record_days: cluster.request_record_days.into(),
            batches_at_once: cluster.batches_at_once.into(),
            suspected_tasks: cluster.suspected_tasks,
            lock_entries_for_other_apps: cluster.lock_entries_for_other_apps.into(),
            site: DefinitionSite::NotCaptured,
        }
    }
}
