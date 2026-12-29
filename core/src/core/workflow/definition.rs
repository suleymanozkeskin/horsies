//! Core 0.9.0 workflow declarations, validated policy/timing bounds, and
//! registry-declaration bridges for graph and durable-function workflows.

use std::collections::BTreeSet;
use std::time::Duration;

use crate::catalog::{GraphBuildStage, InvalidCallCode};
use crate::core::declarations::{
    HookTargetSpec, RetentionClassDeclaration, RetentionFamily, RetentionKind, RunLimitBinding,
    SegmentStepLimit, SignalDeclaration, WaitTarget, WorkflowDeclaration, WorkflowForm,
    WorkflowRunDeadline, WorkflowVersionBody, WorkflowVersionDeclaration,
    RESERVED_END_REQUEST_SIGNAL,
};
use crate::core::defaults::{
    DEFAULT_WAKE_UP_LINGER_MICROS, DEFAULT_WAKE_UP_TIME_LIMIT_MICROS,
    DEFAULT_WAKE_UP_TIME_SLICE_MICROS, DEFINITION_NAME_MAX_BYTES, HOOKS_PER_SUBJECT_MAXIMUM,
    MAX_STEPS_PER_SEGMENT_MAXIMUM, QUEUE_NAME_MAX_BYTES, SIGNAL_BUFFER_LIMIT_MAXIMUM,
    WORKFLOW_DEFINITION_LIST_MAXIMUM,
};
use crate::core::task::ExecutionMode;

/// Minimum allowed workflow version number.
pub const MIN_WORKFLOW_VERSION: i16 = 1;

/// Maximum allowed workflow version number (`smallint` storage ceiling).
pub const MAX_WORKFLOW_VERSION: i16 = i16::MAX;

/// Minimum allowed wake-up priority (`1..=100`).
pub const MIN_WAKE_UP_PRIORITY: i16 = 1;

/// Maximum allowed wake-up priority (`1..=100`).
pub const MAX_WAKE_UP_PRIORITY: i16 = 100;

/// Structural kind of a 0.9.0 workflow (`Graph` or `DurableFunction`).
pub type WorkflowKind = WorkflowForm;

/// Validated workflow version number (`1..=32,767`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WorkflowVersionNumber(i16);

impl WorkflowVersionNumber {
    pub fn new(version: i16) -> Result<Self, WorkflowDefinitionError> {
        if !(MIN_WORKFLOW_VERSION..=MAX_WORKFLOW_VERSION).contains(&version) {
            return Err(WorkflowDefinitionError::VersionOutOfRange { version });
        }
        Ok(Self(version))
    }

    pub const fn get(self) -> i16 {
        self.0
    }
}

/// Validated positive duration for a workflow end window (`> 0`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WorkflowEndWindow(Duration);

impl WorkflowEndWindow {
    pub fn new(duration: Duration) -> Result<Self, WorkflowDefinitionError> {
        if duration.is_zero() {
            return Err(WorkflowDefinitionError::NonPositiveDuration {
                field: "end_window",
            });
        }
        Ok(Self(duration))
    }

    pub const fn duration(self) -> Duration {
        self.0
    }
}

/// Validated positive duration for a workflow cancel grace window (`> 0`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WorkflowCancelGrace(Duration);

impl WorkflowCancelGrace {
    pub fn new(duration: Duration) -> Result<Self, WorkflowDefinitionError> {
        if duration.is_zero() {
            return Err(WorkflowDefinitionError::NonPositiveDuration {
                field: "cancel_grace",
            });
        }
        Ok(Self(duration))
    }

    pub const fn duration(self) -> Duration {
        self.0
    }
}

/// Validated positive duration for a workflow end-hook deadline (`> 0`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WorkflowHookDeadline(Duration);

impl WorkflowHookDeadline {
    pub fn new(duration: Duration) -> Result<Self, WorkflowDefinitionError> {
        if duration.is_zero() {
            return Err(WorkflowDefinitionError::NonPositiveDuration {
                field: "hook_deadline",
            });
        }
        Ok(Self(duration))
    }

    pub const fn duration(self) -> Duration {
        self.0
    }
}

/// Validated positive duration for a workflow timer (`> 0`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WorkflowTimerDuration(Duration);

impl WorkflowTimerDuration {
    pub fn new(duration: Duration) -> Result<Self, WorkflowDefinitionError> {
        if duration.is_zero() {
            return Err(WorkflowDefinitionError::NonPositiveDuration { field: "timer" });
        }
        Ok(Self(duration))
    }

    pub const fn duration(self) -> Duration {
        self.0
    }
}

/// Wake-up crash and timing budgets for a workflow version.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkflowWakeUpPolicy {
    /// The crash count at which a run is quarantined (`1..=32,767`): blamed
    /// wake-ups, refused statements and unreadable records since the last wake-up
    /// that ran well.
    pub wake_up_crash_limit: i16,
    /// Total time limit of one wake-up (must exceed `time_slice + linger`).
    pub wake_up_time_limit: Duration,
    /// Active turn budget before yielding (must be `> 0`).
    pub wake_up_time_slice: Duration,
    /// Linger grace window after the slice (`>= 0`).
    pub wake_up_linger: Duration,
}

impl WorkflowWakeUpPolicy {
    /// The policy with the caller's crash limit, which has no built-in
    /// value, and the documented engine timings (time limit, time slice,
    /// linger). Pure; [`Self::validate`] checks the bounds.
    pub const fn new(wake_up_crash_limit: i16) -> Self {
        Self {
            wake_up_crash_limit,
            wake_up_time_limit: Duration::from_micros(DEFAULT_WAKE_UP_TIME_LIMIT_MICROS),
            wake_up_time_slice: Duration::from_micros(DEFAULT_WAKE_UP_TIME_SLICE_MICROS),
            wake_up_linger: Duration::from_micros(DEFAULT_WAKE_UP_LINGER_MICROS),
        }
    }

    pub fn validate(&self) -> Result<(), WorkflowDefinitionError> {
        if self.wake_up_crash_limit < 1 {
            return Err(WorkflowDefinitionError::WakeUpCrashLimitOutOfRange {
                value: self.wake_up_crash_limit,
            });
        }
        if self.wake_up_time_slice.is_zero() {
            return Err(WorkflowDefinitionError::NonPositiveDuration {
                field: "wake_up_time_slice",
            });
        }
        let slice_plus_linger = self
            .wake_up_time_slice
            .checked_add(self.wake_up_linger)
            .ok_or(WorkflowDefinitionError::WakeUpBudgetOverflow)?;
        if self.wake_up_time_limit <= slice_plus_linger {
            return Err(WorkflowDefinitionError::WakeUpTimeLimitTooShort {
                time_limit: self.wake_up_time_limit,
                slice_plus_linger,
            });
        }
        Ok(())
    }
}

/// Declarative specification of one 0.9.0 workflow version, bridging domain
/// validation cleanly into `broker::registries` registration structs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkflowDefinitionDecl {
    pub name: String,
    pub version: WorkflowVersionNumber,
    pub kind: WorkflowKind,
    pub execution_mode: ExecutionMode,
    pub wake_up_queue: String,
    pub wake_up_priority: i16,
    pub retention: RetentionClassDeclaration,
    pub run_limit: Option<RunLimitBinding>,
    /// The run deadline of the definition (required; no default).
    pub run_deadline: WorkflowRunDeadline,
    pub wake_up_policy: WorkflowWakeUpPolicy,
    /// Durable function segment step ceiling (`1..=10,000`; required, with no
    /// core default); must be `None` for graph workflows.
    pub max_steps_per_segment: Option<u32>,
    /// Run-level end hooks (`0..=8`).
    pub end_hooks: Vec<HookTargetSpec>,
    /// Declared published value slot names on this workflow.
    pub published_value_names: Vec<String>,
    /// Declared user signal names and buffer limits (durable functions only).
    pub signal_names: Vec<SignalDeclaration>,
    /// Child task/workflow definitions invoked as steps (`edge_kind = 1`).
    pub step_definitions: Vec<WaitTarget>,
    /// External task/workflow definitions waited on (`edge_kind = 2`).
    pub observed_definitions: Vec<WaitTarget>,
    /// External task/workflow definitions started fire-and-forget (no wait edge).
    pub sent_definitions: Vec<WaitTarget>,
}

impl WorkflowDefinitionDecl {
    /// Construct a graph workflow version declaration (`build_stage = 2` on start).
    pub fn graph(
        name: impl Into<String>,
        version: WorkflowVersionNumber,
        execution_mode: ExecutionMode,
        wake_up_queue: impl Into<String>,
        retention: RetentionClassDeclaration,
        run_deadline: WorkflowRunDeadline,
        wake_up_policy: WorkflowWakeUpPolicy,
    ) -> Self {
        Self {
            name: name.into(),
            version,
            kind: WorkflowKind::Graph,
            execution_mode,
            wake_up_queue: wake_up_queue.into(),
            wake_up_priority: 50,
            retention,
            run_limit: None,
            run_deadline,
            wake_up_policy,
            max_steps_per_segment: None,
            end_hooks: Vec::new(),
            published_value_names: Vec::new(),
            signal_names: Vec::new(),
            step_definitions: Vec::new(),
            observed_definitions: Vec::new(),
            sent_definitions: Vec::new(),
        }
    }

    /// Construct a durable function workflow version declaration.
    pub fn durable_function(
        name: impl Into<String>,
        version: WorkflowVersionNumber,
        execution_mode: ExecutionMode,
        wake_up_queue: impl Into<String>,
        retention: RetentionClassDeclaration,
        run_deadline: WorkflowRunDeadline,
        wake_up_policy: WorkflowWakeUpPolicy,
        max_steps_per_segment: u32,
    ) -> Self {
        Self {
            name: name.into(),
            version,
            kind: WorkflowKind::DurableFunction,
            execution_mode,
            wake_up_queue: wake_up_queue.into(),
            wake_up_priority: 50,
            retention,
            run_limit: None,
            run_deadline,
            wake_up_policy,
            max_steps_per_segment: Some(max_steps_per_segment),
            end_hooks: Vec::new(),
            published_value_names: Vec::new(),
            signal_names: Vec::new(),
            step_definitions: Vec::new(),
            observed_definitions: Vec::new(),
            sent_definitions: Vec::new(),
        }
    }

    /// Initial `build_stage` stored on a freshly started run of this workflow.
    ///
    /// Graph runs always start deferred at `GraphBuildStage::AwaitingBuild` (`2`);
    /// durable function runs have no build stage (`None`).
    pub const fn initial_build_stage(&self) -> Option<GraphBuildStage> {
        match self.kind {
            WorkflowKind::Graph => Some(GraphBuildStage::AwaitingBuild),
            WorkflowKind::DurableFunction => None,
        }
    }

    /// Validate all structural, naming, and bound invariants.
    pub fn validate(&self) -> Result<(), WorkflowDefinitionError> {
        if self.name.is_empty() || self.name.len() > DEFINITION_NAME_MAX_BYTES {
            return Err(WorkflowDefinitionError::InvalidName {
                field: "name",
                actual_bytes: self.name.len(),
                max_bytes: DEFINITION_NAME_MAX_BYTES,
            });
        }
        if self.wake_up_queue.is_empty() || self.wake_up_queue.len() > QUEUE_NAME_MAX_BYTES {
            return Err(WorkflowDefinitionError::InvalidName {
                field: "wake_up_queue",
                actual_bytes: self.wake_up_queue.len(),
                max_bytes: QUEUE_NAME_MAX_BYTES,
            });
        }
        if !(MIN_WAKE_UP_PRIORITY..=MAX_WAKE_UP_PRIORITY).contains(&self.wake_up_priority) {
            return Err(WorkflowDefinitionError::PriorityOutOfRange {
                priority: self.wake_up_priority,
            });
        }
        if self.retention.family != RetentionFamily::Workflow {
            return Err(WorkflowDefinitionError::WrongRetentionFamily);
        }
        self.wake_up_policy.validate()?;

        let _ = self.version_body()?;
        match self.kind {
            WorkflowKind::Graph => {
                if !self.signal_names.is_empty() {
                    return Err(WorkflowDefinitionError::SignalOnGraphWorkflow);
                }
            }
            WorkflowKind::DurableFunction => {}
        }

        if self.end_hooks.len() > HOOKS_PER_SUBJECT_MAXIMUM {
            return Err(WorkflowDefinitionError::TooManyEndHooks {
                count: self.end_hooks.len(),
            });
        }

        let mut seen_signals = BTreeSet::new();
        for sig in &self.signal_names {
            if sig.name.is_empty() || sig.name.len() > DEFINITION_NAME_MAX_BYTES {
                return Err(WorkflowDefinitionError::InvalidName {
                    field: "signal_name",
                    actual_bytes: sig.name.len(),
                    max_bytes: DEFINITION_NAME_MAX_BYTES,
                });
            }
            if sig.name == RESERVED_END_REQUEST_SIGNAL {
                return Err(WorkflowDefinitionError::ReservedSignalName);
            }
            if sig.buffer_limit < 1 || sig.buffer_limit > SIGNAL_BUFFER_LIMIT_MAXIMUM as i32 {
                return Err(WorkflowDefinitionError::SignalBufferLimitOutOfRange {
                    buffer_limit: sig.buffer_limit,
                });
            }
            if !seen_signals.insert(sig.name.as_str()) {
                return Err(WorkflowDefinitionError::DuplicateDeclaredName {
                    field: "signal_names",
                });
            }
        }

        let mut seen_values = BTreeSet::new();
        for val_name in &self.published_value_names {
            if val_name.is_empty() || val_name.len() > DEFINITION_NAME_MAX_BYTES {
                return Err(WorkflowDefinitionError::InvalidName {
                    field: "published_value_name",
                    actual_bytes: val_name.len(),
                    max_bytes: DEFINITION_NAME_MAX_BYTES,
                });
            }
            if !seen_values.insert(val_name.as_str()) {
                return Err(WorkflowDefinitionError::DuplicateDeclaredName {
                    field: "published_value_names",
                });
            }
        }

        for (field, len) in [
            ("step_definitions", self.step_definitions.len()),
            ("observed_definitions", self.observed_definitions.len()),
            ("sent_definitions", self.sent_definitions.len()),
        ] {
            if len > WORKFLOW_DEFINITION_LIST_MAXIMUM {
                return Err(WorkflowDefinitionError::DefinitionListTooLarge { field, count: len });
            }
        }

        Ok(())
    }

    /// The form of this declaration with what only that form carries: the
    /// step limit and the observed and sent runs of a durable function; a
    /// graph carries none of them.
    ///
    /// Errors: [`WorkflowDefinitionError::MaxStepsOnGraphWorkflow`] for a
    /// graph that declares a step limit;
    /// [`WorkflowDefinitionError::RunListsOnGraphWorkflow`] for a graph that
    /// lists observed or sent runs;
    /// [`WorkflowDefinitionError::MaxStepsPerSegmentMissing`] for a durable
    /// function that declares no step limit;
    /// [`WorkflowDefinitionError::MaxStepsPerSegmentOutOfRange`] outside
    /// `1..=10,000`.
    fn version_body(&self) -> Result<WorkflowVersionBody, WorkflowDefinitionError> {
        match (self.kind, self.max_steps_per_segment) {
            (WorkflowKind::Graph, None) => {
                match self.observed_definitions.is_empty() && self.sent_definitions.is_empty() {
                    true => Ok(WorkflowVersionBody::Graph),
                    false => Err(WorkflowDefinitionError::RunListsOnGraphWorkflow),
                }
            }
            (WorkflowKind::Graph, Some(_)) => Err(WorkflowDefinitionError::MaxStepsOnGraphWorkflow),
            (WorkflowKind::DurableFunction, None) => {
                Err(WorkflowDefinitionError::MaxStepsPerSegmentMissing)
            }
            (WorkflowKind::DurableFunction, Some(limit)) => SegmentStepLimit::new(limit)
                .map(|segment_limit| WorkflowVersionBody::DurableFunction {
                    segment_limit,
                    observed_definitions: self.observed_definitions.clone(),
                    sent_definitions: self.sent_definitions.clone(),
                })
                .map_err(
                    |refused| WorkflowDefinitionError::MaxStepsPerSegmentOutOfRange {
                        limit: refused.limit,
                    },
                ),
        }
    }

    /// Convert into `broker::registries::WorkflowDeclaration` after validation.
    pub fn to_workflow_declaration(&self) -> Result<WorkflowDeclaration, WorkflowDefinitionError> {
        self.validate()?;
        Ok(WorkflowDeclaration {
            name: self.name.clone(),
            form: self.kind,
            signals: self.signal_names.clone(),
            published_value_names: self.published_value_names.clone(),
        })
    }

    /// Convert into `broker::registries::WorkflowVersionDeclaration` after validation.
    pub fn to_workflow_version_declaration(
        &self,
    ) -> Result<WorkflowVersionDeclaration, WorkflowDefinitionError> {
        self.validate()?;
        Ok(WorkflowVersionDeclaration {
            workflow_name: self.name.clone(),
            version: self.version.get(),
            wake_up_queue: self.wake_up_queue.clone(),
            wake_up_priority: self.wake_up_priority,
            execution_mode: self.execution_mode,
            run_limit: self.run_limit.clone(),
            run_deadline: self.run_deadline,
            body: self.version_body()?,
            run_hooks: self.end_hooks.clone(),
            step_definitions: self.step_definitions.clone(),
            signals: self
                .signal_names
                .iter()
                .map(|signal| signal.name.clone())
                .collect(),
            retention: Some(self.retention.kind),
        })
    }
}

/// Validation refusal for a 0.9.0 workflow declaration or policy value.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum WorkflowDefinitionError {
    #[error(
        "workflow version {version} is outside {MIN_WORKFLOW_VERSION}..={MAX_WORKFLOW_VERSION}"
    )]
    VersionOutOfRange { version: i16 },
    #[error("{field} duration must be strictly greater than zero")]
    NonPositiveDuration { field: &'static str },
    #[error("wake_up_crash_limit {value} must be at least 1")]
    WakeUpCrashLimitOutOfRange { value: i16 },
    #[error("wake_up_time_slice + wake_up_linger overflows Duration")]
    WakeUpBudgetOverflow,
    #[error(
        "wake_up_time_limit ({time_limit:?}) must exceed wake_up_time_slice + wake_up_linger ({slice_plus_linger:?})"
    )]
    WakeUpTimeLimitTooShort {
        time_limit: Duration,
        slice_plus_linger: Duration,
    },
    #[error("{field} byte length {actual_bytes} is outside 1..={max_bytes}")]
    InvalidName {
        field: &'static str,
        actual_bytes: usize,
        max_bytes: usize,
    },
    #[error(
        "wake_up_priority {priority} is outside {MIN_WAKE_UP_PRIORITY}..={MAX_WAKE_UP_PRIORITY}"
    )]
    PriorityOutOfRange { priority: i16 },
    #[error("workflow retention class must belong to RetentionFamily::Workflow")]
    WrongRetentionFamily,
    #[error("max_steps_per_segment applies only to durable function workflows")]
    MaxStepsOnGraphWorkflow,
    #[error("graph workflows cannot list observed or sent runs")]
    RunListsOnGraphWorkflow,
    #[error("graph workflows cannot declare user signals")]
    SignalOnGraphWorkflow,
    #[error("a durable function workflow declares no max_steps_per_segment")]
    MaxStepsPerSegmentMissing,
    #[error("max_steps_per_segment {limit} is outside 1..={MAX_STEPS_PER_SEGMENT_MAXIMUM}")]
    MaxStepsPerSegmentOutOfRange { limit: u32 },
    #[error("end_hooks count {count} exceeds maximum of {HOOKS_PER_SUBJECT_MAXIMUM}")]
    TooManyEndHooks { count: usize },
    #[error("signal name `{RESERVED_END_REQUEST_SIGNAL}` is reserved by Perennial")]
    ReservedSignalName,
    #[error("signal buffer_limit {buffer_limit} is outside 1..={SIGNAL_BUFFER_LIMIT_MAXIMUM}")]
    SignalBufferLimitOutOfRange { buffer_limit: i32 },
    #[error("duplicate entry declared in {field}")]
    DuplicateDeclaredName { field: &'static str },
    #[error("{field} count {count} exceeds maximum of {WORKFLOW_DEFINITION_LIST_MAXIMUM}")]
    DefinitionListTooLarge { field: &'static str, count: usize },
}

impl WorkflowDefinitionError {
    pub const fn invalid_call_code(&self) -> InvalidCallCode {
        match self {
            Self::VersionOutOfRange { .. }
            | Self::WakeUpCrashLimitOutOfRange { .. }
            | Self::PriorityOutOfRange { .. }
            | Self::MaxStepsPerSegmentOutOfRange { .. }
            | Self::TooManyEndHooks { .. }
            | Self::SignalBufferLimitOutOfRange { .. }
            | Self::DefinitionListTooLarge { .. } => InvalidCallCode::CountOutOfRange,
            Self::NonPositiveDuration { .. }
            | Self::WakeUpBudgetOverflow
            | Self::WakeUpTimeLimitTooShort { .. } => InvalidCallCode::DurationOutOfRange,
            Self::InvalidName { .. } => InvalidCallCode::TextSizeOutOfRange,
            Self::ReservedSignalName | Self::DuplicateDeclaredName { .. } => {
                InvalidCallCode::NameInvalid
            }
            Self::WrongRetentionFamily
            | Self::MaxStepsOnGraphWorkflow
            | Self::MaxStepsPerSegmentMissing
            | Self::RunListsOnGraphWorkflow
            | Self::SignalOnGraphWorkflow => InvalidCallCode::InputRefused,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::defaults::DEFAULT_MAX_STEPS_PER_SEGMENT;

    /// A test value of the crash limit, which has no production default.
    const TEST_WAKE_UP_CRASH_LIMIT: i16 = 3;

    fn workflow_retention() -> RetentionClassDeclaration {
        RetentionClassDeclaration {
            family: RetentionFamily::Workflow,
            kind: RetentionKind::Period { days: 30 },
        }
    }

    #[test]
    fn bounds_reject_zero_and_out_of_range_values() {
        assert!(WorkflowVersionNumber::new(0).is_err());
        assert!(WorkflowVersionNumber::new(-1).is_err());
        assert_eq!(WorkflowVersionNumber::new(1).unwrap().get(), 1);
        assert_eq!(
            WorkflowVersionNumber::new(i16::MAX).unwrap().get(),
            i16::MAX
        );

        assert!(WorkflowEndWindow::new(Duration::ZERO).is_err());
        assert!(WorkflowEndWindow::new(Duration::from_secs(365 * 86_400)).is_ok());

        assert!(WorkflowCancelGrace::new(Duration::ZERO).is_err());
        assert!(WorkflowCancelGrace::new(Duration::from_millis(1)).is_ok());

        assert!(WorkflowHookDeadline::new(Duration::ZERO).is_err());
        assert!(WorkflowHookDeadline::new(Duration::from_secs(600)).is_ok());

        assert!(WorkflowTimerDuration::new(Duration::ZERO).is_err());
        assert!(WorkflowTimerDuration::new(Duration::from_secs(86_400 * 365)).is_ok());

        let mut pol = WorkflowWakeUpPolicy::new(TEST_WAKE_UP_CRASH_LIMIT);
        assert!(pol.validate().is_ok());
        pol.wake_up_crash_limit = 0;
        assert!(matches!(
            pol.validate(),
            Err(WorkflowDefinitionError::WakeUpCrashLimitOutOfRange { value: 0 })
        ));
        pol.wake_up_crash_limit = 1;
        pol.wake_up_time_limit = pol.wake_up_time_slice + pol.wake_up_linger;
        assert!(matches!(
            pol.validate(),
            Err(WorkflowDefinitionError::WakeUpTimeLimitTooShort { .. })
        ));
    }

    /// The crash limit has no built-in value: a policy holds the caller's
    /// limit with the documented engine timings, and a declaration keeps the
    /// policy that its caller gives.
    #[test]
    fn a_declaration_keeps_the_crash_limit_that_its_caller_gives() {
        let policy = WorkflowWakeUpPolicy::new(7);
        assert_eq!(policy.wake_up_crash_limit, 7);
        assert_eq!(
            policy.wake_up_time_limit,
            Duration::from_micros(DEFAULT_WAKE_UP_TIME_LIMIT_MICROS)
        );
        let durable = WorkflowDefinitionDecl::durable_function(
            "orders.durable",
            WorkflowVersionNumber::new(1).unwrap(),
            ExecutionMode::SharedAsync,
            "default",
            workflow_retention(),
            crate::core::declarations::WorkflowRunDeadline::NoDeadline,
            policy,
            DEFAULT_MAX_STEPS_PER_SEGMENT,
        );
        assert_eq!(durable.wake_up_policy, policy);
        assert!(durable.validate().is_ok());
    }

    #[test]
    fn graph_and_durable_declarations_validate_and_bridge_to_registry() {
        let graph = WorkflowDefinitionDecl::graph(
            "orders.graph",
            WorkflowVersionNumber::new(1).unwrap(),
            ExecutionMode::SharedAsync,
            "default",
            workflow_retention(),
            crate::core::declarations::WorkflowRunDeadline::NoDeadline,
            WorkflowWakeUpPolicy::new(TEST_WAKE_UP_CRASH_LIMIT),
        );
        assert_eq!(
            graph.initial_build_stage(),
            Some(GraphBuildStage::AwaitingBuild)
        );
        let wf_decl = graph.to_workflow_declaration().unwrap();
        let wv_decl = graph.to_workflow_version_declaration().unwrap();
        assert_eq!(wf_decl.form, WorkflowForm::Graph);
        assert_eq!(wv_decl.version, 1);

        let mut bad_graph = graph.clone();
        bad_graph.signal_names.push(SignalDeclaration {
            name: "sig".to_owned(),
            buffer_limit: 10,
            match_key_rule: crate::workflow_engine::signals::MatchKeyRule::NotTaken,
        });
        assert_eq!(
            bad_graph.validate(),
            Err(WorkflowDefinitionError::SignalOnGraphWorkflow)
        );

        let mut durable = WorkflowDefinitionDecl::durable_function(
            "orders.durable",
            WorkflowVersionNumber::new(2).unwrap(),
            ExecutionMode::SharedAsync,
            "default",
            workflow_retention(),
            crate::core::declarations::WorkflowRunDeadline::NoDeadline,
            WorkflowWakeUpPolicy::new(TEST_WAKE_UP_CRASH_LIMIT),
            DEFAULT_MAX_STEPS_PER_SEGMENT,
        );
        assert_eq!(durable.initial_build_stage(), None);
        durable.signal_names.push(SignalDeclaration {
            name: "approved".to_owned(),
            buffer_limit: 16,
            match_key_rule: crate::workflow_engine::signals::MatchKeyRule::NotTaken,
        });
        durable.published_value_names.push("progress".to_owned());
        assert!(durable.validate().is_ok());

        let mut reserved = durable.clone();
        reserved.signal_names.push(SignalDeclaration {
            name: RESERVED_END_REQUEST_SIGNAL.to_owned(),
            buffer_limit: 1,
            match_key_rule: crate::workflow_engine::signals::MatchKeyRule::NotTaken,
        });
        assert_eq!(
            reserved.validate(),
            Err(WorkflowDefinitionError::ReservedSignalName)
        );

        let mut wrong_family = durable.clone();
        wrong_family.retention = RetentionClassDeclaration {
            family: RetentionFamily::Task,
            kind: RetentionKind::Period { days: 7 },
        };
        assert_eq!(
            wrong_family.validate(),
            Err(WorkflowDefinitionError::WrongRetentionFamily)
        );
    }

    /// A graph version has no observed and no sent runs: a definition that
    /// lists them is refused where it becomes a declaration, so the registry
    /// never meets that state. A durable function keeps its lists.
    #[test]
    fn a_graph_that_lists_observed_or_sent_runs_is_refused_and_a_durable_function_keeps_them() {
        let graph = || {
            WorkflowDefinitionDecl::graph(
                "orders.graph",
                WorkflowVersionNumber::new(1).unwrap(),
                ExecutionMode::SharedAsync,
                "default",
                workflow_retention(),
                crate::core::declarations::WorkflowRunDeadline::NoDeadline,
                WorkflowWakeUpPolicy::new(TEST_WAKE_UP_CRASH_LIMIT),
            )
        };
        let mut observing = graph();
        observing
            .observed_definitions
            .push(WaitTarget::Task("t".to_owned()));
        assert_eq!(
            observing.validate(),
            Err(WorkflowDefinitionError::RunListsOnGraphWorkflow)
        );
        let mut sending = graph();
        sending
            .sent_definitions
            .push(WaitTarget::Workflow("w".to_owned()));
        assert_eq!(
            sending.to_workflow_version_declaration(),
            Err(WorkflowDefinitionError::RunListsOnGraphWorkflow)
        );
        assert_eq!(graph().validate(), Ok(()));

        let mut durable = WorkflowDefinitionDecl::durable_function(
            "orders.durable",
            WorkflowVersionNumber::new(1).unwrap(),
            ExecutionMode::SharedAsync,
            "default",
            workflow_retention(),
            crate::core::declarations::WorkflowRunDeadline::NoDeadline,
            WorkflowWakeUpPolicy::new(TEST_WAKE_UP_CRASH_LIMIT),
            7,
        );
        durable
            .observed_definitions
            .push(WaitTarget::Task("t".to_owned()));
        let declared = durable.to_workflow_version_declaration().unwrap();
        assert_eq!(
            declared.observed_definitions(),
            [WaitTarget::Task("t".to_owned())]
        );
    }

    /// The core has no segment limit of its own: a durable function
    /// declaration without one is refused, a limit outside `1..=10,000` is
    /// refused, and the declaration keeps the limit that its caller gives.
    #[test]
    fn a_durable_declaration_needs_a_segment_limit_from_one_to_ten_thousand() {
        let durable = WorkflowDefinitionDecl::durable_function(
            "orders.durable",
            WorkflowVersionNumber::new(1).unwrap(),
            ExecutionMode::SharedAsync,
            "default",
            workflow_retention(),
            crate::core::declarations::WorkflowRunDeadline::NoDeadline,
            WorkflowWakeUpPolicy::new(TEST_WAKE_UP_CRASH_LIMIT),
            7,
        );
        let declared = durable.to_workflow_version_declaration().unwrap();
        assert_eq!(
            declared.body,
            WorkflowVersionBody::DurableFunction {
                segment_limit: SegmentStepLimit::new(7).unwrap(),
                observed_definitions: Vec::new(),
                sent_definitions: Vec::new(),
            }
        );
        for (given, expected) in [
            (None, WorkflowDefinitionError::MaxStepsPerSegmentMissing),
            (
                Some(0),
                WorkflowDefinitionError::MaxStepsPerSegmentOutOfRange { limit: 0 },
            ),
            (
                Some(MAX_STEPS_PER_SEGMENT_MAXIMUM + 1),
                WorkflowDefinitionError::MaxStepsPerSegmentOutOfRange {
                    limit: MAX_STEPS_PER_SEGMENT_MAXIMUM + 1,
                },
            ),
        ] {
            let mut refused = durable.clone();
            refused.max_steps_per_segment = given;
            assert_eq!(refused.validate(), Err(expected));
        }
        let mut edge = durable.clone();
        edge.max_steps_per_segment = Some(MAX_STEPS_PER_SEGMENT_MAXIMUM);
        assert_eq!(edge.validate(), Ok(()));
    }
}
