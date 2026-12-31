//! The workflows of an app, their versions and their signals.

use super::{
    wait_edges_of, EndHookDeadline, RetentionKind, RunLimitBinding, UnknownStoredCode,
    WaitEdgeSpec, WaitTarget, WorkflowRunDeadline,
};
use crate::core::defaults::MAX_STEPS_PER_SEGMENT_MAXIMUM;
use crate::core::keys::MatchKeyRule;
use crate::core::task::ExecutionMode;

/// Reserved signal name automatically registered for every durable function
/// workflow (`buffer_limit = 1`) and forbidden on graph workflows.
pub const RESERVED_END_REQUEST_SIGNAL: &str = "perennial.end_request";

/// Upper bound on `perennial_signal_names.buffer_limit`.
pub const MAX_SIGNAL_BUFFER_LIMIT: i32 = 10_000;

/// Structural form of a registered workflow (`perennial_workflows.form`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(i16)]
pub enum WorkflowForm {
    Graph = 1,
    DurableFunction = 2,
}

impl WorkflowForm {
    pub const ALL: [Self; 2] = [Self::Graph, Self::DurableFunction];

    pub const fn as_i16(self) -> i16 {
        self as i16
    }

    pub fn from_i16(code: i16) -> Result<Self, UnknownStoredCode> {
        match code {
            1 => Ok(Self::Graph),
            2 => Ok(Self::DurableFunction),
            other => Err(UnknownStoredCode {
                column: "workflow form",
                code: other,
            }),
        }
    }
}

/// The identity of one end hook target (`perennial_hook_targets`): what a hook
/// declaration names. Registration writes the targets of run hooks; the first
/// step that declares an end hook writes its target.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum HookTargetSpec {
    /// A queued task with its written deadline (`kind` 1).
    Task {
        task_name: String,
        deadline: EndHookDeadline,
    },
    /// A workflow version (`kind` 2).
    WorkflowVersion { workflow_name: String, version: i16 },
}

/// The most steps that one segment of a durable function version records
/// before the run is quarantined `SEGMENT_FULL`: `1` to
/// [`MAX_STEPS_PER_SEGMENT_MAXIMUM`]. Only [`SegmentStepLimit::new`] makes one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SegmentStepLimit(u32);

/// A segment step limit outside `1..=MAX_STEPS_PER_SEGMENT_MAXIMUM`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("max_steps_per_segment {limit} is outside 1..={MAX_STEPS_PER_SEGMENT_MAXIMUM}")]
pub struct SegmentStepLimitOutOfRange {
    pub limit: u32,
}

impl SegmentStepLimit {
    /// The limit `limit`.
    ///
    /// Errors: [`SegmentStepLimitOutOfRange`] when it is 0 or above
    /// [`MAX_STEPS_PER_SEGMENT_MAXIMUM`].
    pub const fn new(limit: u32) -> Result<Self, SegmentStepLimitOutOfRange> {
        match limit != 0 && limit <= MAX_STEPS_PER_SEGMENT_MAXIMUM {
            true => Ok(Self(limit)),
            false => Err(SegmentStepLimitOutOfRange { limit }),
        }
    }

    /// The number of steps.
    pub const fn get(self) -> u32 {
        self.0
    }

    /// The number of steps as the `integer` of the durable engine's options.
    /// Never wraps: the limit is at most [`MAX_STEPS_PER_SEGMENT_MAXIMUM`].
    pub const fn as_engine_limit(self) -> i32 {
        self.0 as i32
    }
}

/// The form of a workflow version declaration, with what only that form
/// carries. The core has no default segment limit: the client gives the limit
/// of every durable function version. A graph version has no segments and no
/// observed or sent runs, so a graph with a segment limit, a durable function
/// with none, and a graph with observed or sent runs cannot be written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkflowVersionBody {
    /// A graph version: it has no segments.
    Graph,
    /// A durable function version.
    DurableFunction {
        /// The step limit of one segment. Not stored: the worker's child
        /// reads it from its own declaration of the version.
        segment_limit: SegmentStepLimit,
        /// The runs that the version waits on by reference
        /// (`WaitEdgeKind::Observed`).
        observed_definitions: Vec<WaitTarget>,
        /// The runs that the version starts and does not wait on (no wait
        /// edge).
        sent_definitions: Vec<WaitTarget>,
    },
}

impl WorkflowVersionBody {
    /// The form of the version.
    pub const fn form(&self) -> WorkflowForm {
        match self {
            Self::Graph => WorkflowForm::Graph,
            Self::DurableFunction { .. } => WorkflowForm::DurableFunction,
        }
    }
}

/// The step limit that the tests of the core give a durable function version.
#[cfg(any(test, feature = "test-support"))]
pub const TEST_DURABLE_SEGMENT_STEPS: SegmentStepLimit =
    SegmentStepLimit(crate::core::defaults::DEFAULT_MAX_STEPS_PER_SEGMENT);

/// The body that the tests of the core give a durable function version.
#[cfg(any(test, feature = "test-support"))]
pub fn test_durable_body() -> WorkflowVersionBody {
    WorkflowVersionBody::DurableFunction {
        segment_limit: TEST_DURABLE_SEGMENT_STEPS,
        observed_definitions: Vec::new(),
        sent_definitions: Vec::new(),
    }
}

/// Declared user signal on a workflow (`perennial_signal_names`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignalDeclaration {
    pub name: String,
    pub buffer_limit: i32,
    /// Whether each send and each wait of the signal gives a match key.
    pub match_key_rule: MatchKeyRule,
}

/// Workflow identity declaration for `perennial_workflows`, `perennial_signal_names`,
/// and `perennial_value_names`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkflowDeclaration {
    pub name: String,
    pub form: WorkflowForm,
    pub signals: Vec<SignalDeclaration>,
    pub published_value_names: Vec<String>,
}

/// Workflow version declaration for `perennial_workflow_versions`,
/// `perennial_hook_targets`, `perennial_workflow_version_waits`,
/// `perennial_claim_routes`, `perennial_route_priorities`, and
/// `perennial_worker_workflow_versions`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkflowVersionDeclaration {
    pub workflow_name: String,
    pub version: i16,
    pub wake_up_queue: String,
    pub wake_up_priority: i16,
    pub execution_mode: ExecutionMode,
    pub run_limit: Option<RunLimitBinding>,
    /// The run deadline of the definition; part of the version's definition.
    pub run_deadline: WorkflowRunDeadline,
    /// The form of the version and what only that form carries.
    pub body: WorkflowVersionBody,
    pub run_hooks: Vec<HookTargetSpec>,
    pub step_definitions: Vec<WaitTarget>,
    /// The names of the signals that this version accepts (its workflow
    /// declares each). A durable function version also accepts the built-in
    /// end request, which the registration adds. Stored once with the
    /// version as `signal_name_ids`; a move of a run to a version that does
    /// not accept a signal that the run buffers is refused.
    pub signals: Vec<String>,
    /// The version's resolved retention (its own value, or the app's
    /// `default_retention` as checked), or `None` when not set.
    pub retention: Option<RetentionKind>,
}

#[cfg(any(test, feature = "test-support"))]
impl WorkflowVersionDeclaration {
    /// The runs that the version waits on by reference, to change. Panics for
    /// a graph, which has none: a test that asks for it has a bug.
    pub fn observed_definitions_mut(&mut self) -> &mut Vec<WaitTarget> {
        match &mut self.body {
            WorkflowVersionBody::DurableFunction {
                observed_definitions,
                ..
            } => observed_definitions,
            WorkflowVersionBody::Graph => panic!("a graph version has no observed runs"),
        }
    }

    /// The runs that the version starts and does not wait on, to change.
    /// Panics for a graph.
    pub fn sent_definitions_mut(&mut self) -> &mut Vec<WaitTarget> {
        match &mut self.body {
            WorkflowVersionBody::DurableFunction {
                sent_definitions, ..
            } => sent_definitions,
            WorkflowVersionBody::Graph => panic!("a graph version has no sent runs"),
        }
    }
}

impl WorkflowVersionDeclaration {
    /// The runs that the version waits on by reference; none for a graph.
    pub fn observed_definitions(&self) -> &[WaitTarget] {
        match &self.body {
            WorkflowVersionBody::Graph => &[],
            WorkflowVersionBody::DurableFunction {
                observed_definitions,
                ..
            } => observed_definitions,
        }
    }

    /// The runs that the version starts and does not wait on; none for a
    /// graph.
    pub fn sent_definitions(&self) -> &[WaitTarget] {
        match &self.body {
            WorkflowVersionBody::Graph => &[],
            WorkflowVersionBody::DurableFunction {
                sent_definitions, ..
            } => sent_definitions,
        }
    }

    /// Returns the deduplicated static wait edges derived from `step_definitions`
    /// (`WaitEdgeKind::Step`) and `observed_definitions` (`WaitEdgeKind::Observed`).
    /// `sent_definitions` produce no wait edges.
    pub fn wait_edges(&self) -> Vec<WaitEdgeSpec> {
        wait_edges_of(&self.step_definitions, self.observed_definitions())
    }
}
