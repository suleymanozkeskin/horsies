//! What `Definitions` holds: the declarations of the app as plain data, with the typed adapters (bodies, key
//! functions, type checks) behind erased handles. `compile` turns it into the core's definitions and code.

use std::any::Any;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use chrono_tz::Tz;
use horsies_core::check::DefinitionSite;
use horsies_core::host::{
    DatabaseStepBody, DurableBody, GraphBuilder, RegisteredTask, StoredValueTypeCheck,
};

use crate::client::Cluster;
use crate::definitions::BuiltInCode;
use crate::definitions::{
    ExecutionKind, OnStopRequest, PlaceReuseDelay, Queue, Retention, WhenFull,
};
use crate::graph_build::{BuildStopped, BuiltGraph};
use crate::input_shape::InputShape;
use crate::reasons::{CallName, InvalidCall, InvalidCallCode};

/// A time bound as the call gave it: a length after now (or after the due time) or an instant.
#[derive(Debug, Clone, Copy)]
pub enum Bound {
    After(Duration),
    At(DateTime<Utc>),
}

/// The key of a keyed run limit, computed from the typed input of a call.
#[derive(Clone)]
pub(crate) enum KeyFn {
    Text(Arc<dyn Fn(&dyn Any) -> Option<String> + Send + Sync>),
    Int(Arc<dyn Fn(&dyn Any) -> Option<i64> + Send + Sync>),
}

/// What a run limit counts.
#[derive(Clone)]
pub(crate) enum ScopeData {
    WholeLimit,
    InputField { field: &'static str, key: KeyFn },
    CreatingRun,
}

/// A run limit of a definition.
#[derive(Clone)]
pub struct RunLimitData {
    pub(crate) name: &'static str,
    pub(crate) initial_max_open: u32,
    pub(crate) when_full: WhenFull,
    pub(crate) place_reuse_delay: Option<PlaceReuseDelay>,
    pub(crate) scope: ScopeData,
}

impl std::fmt::Debug for RunLimitData {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RunLimitData")
            .field("name", &self.name)
            .finish()
    }
}

/// The retry rule of a task.
#[derive(Debug, Clone)]
pub(crate) enum RetryPolicy {
    NoRetry,
    Fixed {
        max_attempts: u32,
        delay: Duration,
        jitter_pct: u32,
    },
    Exponential {
        max_attempts: u32,
        base: Duration,
        max_delay: Duration,
        jitter_pct: u32,
    },
}

/// The retry rule and the failures that it retries.
#[derive(Debug, Clone)]
pub(crate) struct RetryData {
    pub(crate) policy: RetryPolicy,
    pub(crate) on_errors: Vec<&'static str>,
    pub(crate) on_built_in: Vec<BuiltInCode>,
}

impl RetryData {
    /// Attempts a run of the task may make, the first one included.
    pub(crate) fn max_attempts(&self) -> u32 {
        match &self.policy {
            RetryPolicy::NoRetry => 1,
            RetryPolicy::Fixed { max_attempts, .. }
            | RetryPolicy::Exponential { max_attempts, .. } => *max_attempts,
        }
    }
}

/// Where and how a task runs.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ExecutionData {
    pub(crate) queue: Queue,
    pub(crate) queue_set: bool,
    pub(crate) kind: ExecutionKind,
    pub(crate) cancel_grace: Option<Duration>,
    pub(crate) cancel_grace_set: bool,
    pub(crate) on_stop_request: OnStopRequest,
    pub(crate) on_stop_request_set: bool,
}

/// Where and how a workflow runs.
#[derive(Debug, Clone, Copy)]
pub(crate) struct WorkflowExecutionData {
    pub(crate) queue: Queue,
    pub(crate) queue_set: bool,
    pub(crate) kind: ExecutionKind,
}

/// Retention of a definition: either explicitly set by the user, or filled from `Definitions::default_retention`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DeclaredRetention {
    Default(Retention),
    Set(Retention),
}

impl DeclaredRetention {
    /// The retention explicitly set by the user, if any.
    pub(crate) fn explicit(self) -> Option<Retention> {
        match self {
            DeclaredRetention::Default(_) => None,
            DeclaredRetention::Set(retention) => Some(retention),
        }
    }

    /// The effective retention (explicit choice or resolved default).
    pub(crate) fn resolved(self) -> Retention {
        match self {
            DeclaredRetention::Default(retention) | DeclaredRetention::Set(retention) => retention,
        }
    }
}

/// The spec of a queued task.
#[derive(Debug, Clone)]
pub(crate) struct TaskSpecData {
    pub(crate) execution: ExecutionData,
    pub(crate) timeout: Duration,
    pub(crate) retry: RetryData,
    pub(crate) retry_set: bool,
    pub(crate) retention: DeclaredRetention,
    pub(crate) published: Vec<&'static str>,
    pub(crate) run_limit: Option<RunLimitData>,
}

/// The spec of a database step task.
#[derive(Debug, Clone)]
pub(crate) struct DatabaseStepSpecData {
    pub(crate) timeout: Duration,
    pub(crate) retry: Option<RetryData>,
}

/// One declared end hook target.
#[derive(Debug, Clone)]
pub(crate) enum EndHookTargetData {
    Task {
        name: &'static str,
        deadline: Option<Duration>,
    },
    Workflow {
        name: &'static str,
        version: u16,
    },
}

/// One declared signal of a workflow version.
#[derive(Debug, Clone, Copy)]
pub(crate) struct SignalSpecData {
    pub(crate) name: &'static str,
    pub(crate) buffer_limit: u32,
}

/// One declared wait target of a workflow version (`.other_target`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WaitTargetData {
    Task(&'static str),
    Workflow(&'static str),
}

/// The spec of a durable function version.
#[derive(Debug, Clone)]
pub(crate) struct DurableFunctionSpecData {
    pub(crate) execution: WorkflowExecutionData,
    pub(crate) deadline: Option<Duration>,
    pub(crate) retention: DeclaredRetention,
    pub(crate) signals: Vec<SignalSpecData>,
    pub(crate) published: Vec<&'static str>,
    pub(crate) end_hooks: Vec<EndHookTargetData>,
    pub(crate) run_limit: Option<RunLimitData>,
    pub(crate) patches: Vec<&'static str>,
    pub(crate) max_steps_per_segment: u32,
    pub(crate) other_targets: Vec<WaitTargetData>,
    /// The patches that the body reads (`BodyFacts`), written by `#[horsies::workflow]`.
    pub(crate) body_patches: Vec<&'static str>,
    /// The step and child targets that the scan of the body read (`BodyFacts`), written by `#[horsies::workflow]`.
    pub(crate) scanned_targets: crate::definitions::ScannedTargets,
    /// The named tasks of `scanned_targets` that the body runs as inline steps.
    pub(crate) body_inline_tasks: Vec<&'static str>,
    /// The tasks and workflows of the runs that the body starts outside itself.
    pub(crate) body_sent_targets: Vec<WaitTargetData>,
    /// The definitions of the runs that the body reads or waits on, where the call writes them.
    pub(crate) body_observed_targets: Vec<WaitTargetData>,
    /// Whether the body reads another run, or waits for its change, with a call that does not write its definition.
    pub(crate) body_unnamed_observed: crate::definitions::UnnamedTargets,
    /// How far the scan of the body read it.
    pub(crate) body_read: crate::definitions::BodyRead,
}

impl DurableFunctionSpecData {
    /// Takes what `#[horsies::workflow]` recorded about the body.
    pub(crate) fn take_body_facts(&mut self, facts: &crate::definitions::BodyFacts) {
        self.body_patches = facts
            .patches()
            .iter()
            .map(crate::definitions::Patch::name)
            .collect();
        self.scanned_targets = facts.scanned_targets();
        self.body_inline_tasks = facts.inline_targets().to_vec();
        self.body_sent_targets = facts.sent_targets();
        self.body_observed_targets = facts.observed_targets();
        self.body_unnamed_observed = facts.unnamed_observed_runs();
        self.body_read = facts.read();
    }
}

/// The spec of a graph version.
#[derive(Debug, Clone)]
pub(crate) struct GraphSpecData {
    pub(crate) execution: WorkflowExecutionData,
    pub(crate) deadline: Option<Duration>,
    pub(crate) retention: DeclaredRetention,
    pub(crate) signals: Vec<SignalSpecData>,
    pub(crate) published: Vec<&'static str>,
    pub(crate) end_hooks: Vec<EndHookTargetData>,
    pub(crate) run_limit: Option<RunLimitData>,
    pub(crate) other_targets: Vec<WaitTargetData>,
    /// The node targets that the scan of the builder read (`BodyFacts`), written by `#[horsies::workflow]`.
    pub(crate) scanned_targets: crate::definitions::ScannedTargets,
    /// How far the scan of the builder read it.
    pub(crate) body_read: crate::definitions::BodyRead,
    pub(crate) check_inputs: Vec<Result<Vec<u8>, String>>,
}

/// A queued task of the app.
pub(crate) struct TaskEntry {
    pub(crate) name: &'static str,
    pub(crate) blocking: bool,
    pub(crate) spec: TaskSpecData,
    pub(crate) error_codes: &'static [&'static str],
    pub(crate) site: DefinitionSite,
    /// The registered body, made once for each registry that is built from this entry.
    pub(crate) body: Arc<dyn Fn(Arc<CallSpecs>) -> RegisteredTask + Send + Sync>,
    /// What the scan of the body saw of the stop request, written by `#[horsies::task]`.
    pub(crate) stop_request: crate::definitions::StopRequestUse,
    pub(crate) input_shape: InputShape,
    pub(crate) input_type_check: Arc<dyn StoredValueTypeCheck>,
    pub(crate) outcome_type_check: Arc<dyn StoredValueTypeCheck>,
}

/// A database step task of the app.
pub(crate) struct DatabaseStepEntry {
    pub(crate) name: &'static str,
    pub(crate) blocking: bool,
    pub(crate) spec: DatabaseStepSpecData,
    pub(crate) error_codes: &'static [&'static str],
    pub(crate) site: DefinitionSite,
    pub(crate) body: Arc<dyn Fn(Arc<CallSpecs>) -> Arc<dyn DatabaseStepBody> + Send + Sync>,
    pub(crate) input_type_check: Arc<dyn StoredValueTypeCheck>,
    pub(crate) outcome_type_check: Arc<dyn StoredValueTypeCheck>,
}

/// The form-specific payload of a workflow version entry.
pub(crate) enum WorkflowKindEntry {
    Durable {
        blocking: bool,
        spec: DurableFunctionSpecData,
        error_codes: &'static [&'static str],
        body: Arc<
            dyn Fn(
                    Arc<CallSpecs>,
                    Arc<dyn horsies_core::values::ValueCodec>,
                ) -> Arc<dyn DurableBody>
                + Send
                + Sync,
        >,
    },
    Graph {
        spec: GraphSpecData,
        builder: Arc<dyn Fn(Arc<CallSpecs>) -> Arc<dyn GraphBuilder> + Send + Sync>,
        build_check: Arc<
            dyn Fn(
                    &Arc<CallSpecs>,
                    &horsies_core::host::GraphBuildContext,
                ) -> Result<BuiltGraph, BuildStopped>
                + Send
                + Sync,
        >,
    },
}

/// A workflow version (durable function or graph) of the app.
pub(crate) struct WorkflowEntry {
    pub(crate) name: &'static str,
    pub(crate) version: u16,
    pub(crate) kind: WorkflowKindEntry,
    pub(crate) input_shape: InputShape,
    pub(crate) input_type_check: Arc<dyn StoredValueTypeCheck>,
    pub(crate) outcome_type_check: Arc<dyn StoredValueTypeCheck>,
    pub(crate) site: DefinitionSite,
}

impl WorkflowEntry {
    pub(crate) fn execution(&self) -> WorkflowExecutionData {
        match &self.kind {
            WorkflowKindEntry::Durable { spec, .. } => spec.execution,
            WorkflowKindEntry::Graph { spec, .. } => spec.execution,
        }
    }

    /// Replaces the retention of the entry.
    pub(crate) fn set_retention(&mut self, retention: DeclaredRetention) {
        match &mut self.kind {
            WorkflowKindEntry::Durable { spec, .. } => spec.retention = retention,
            WorkflowKindEntry::Graph { spec, .. } => spec.retention = retention,
        }
    }

    pub(crate) fn declared_retention(&self) -> DeclaredRetention {
        match &self.kind {
            WorkflowKindEntry::Durable { spec, .. } => spec.retention,
            WorkflowKindEntry::Graph { spec, .. } => spec.retention,
        }
    }

    pub(crate) fn retention(&self) -> Retention {
        self.declared_retention().resolved()
    }

    pub(crate) fn run_limit(&self) -> Option<&RunLimitData> {
        match &self.kind {
            WorkflowKindEntry::Durable { spec, .. } => spec.run_limit.as_ref(),
            WorkflowKindEntry::Graph { spec, .. } => spec.run_limit.as_ref(),
        }
    }

    pub(crate) fn deadline(&self) -> Option<Duration> {
        match &self.kind {
            WorkflowKindEntry::Durable { spec, .. } => spec.deadline,
            WorkflowKindEntry::Graph { spec, .. } => spec.deadline,
        }
    }

    pub(crate) fn signals(&self) -> &[SignalSpecData] {
        match &self.kind {
            WorkflowKindEntry::Durable { spec, .. } => &spec.signals,
            WorkflowKindEntry::Graph { spec, .. } => &spec.signals,
        }
    }

    pub(crate) fn published(&self) -> &[&'static str] {
        match &self.kind {
            WorkflowKindEntry::Durable { spec, .. } => &spec.published,
            WorkflowKindEntry::Graph { spec, .. } => &spec.published,
        }
    }

    pub(crate) fn end_hooks(&self) -> &[EndHookTargetData] {
        match &self.kind {
            WorkflowKindEntry::Durable { spec, .. } => &spec.end_hooks,
            WorkflowKindEntry::Graph { spec, .. } => &spec.end_hooks,
        }
    }

    /// The step and child targets that the scan of a durable body read, or the node targets of a graph builder.
    pub(crate) fn scanned_targets(&self) -> &crate::definitions::ScannedTargets {
        match &self.kind {
            WorkflowKindEntry::Durable { spec, .. } => &spec.scanned_targets,
            WorkflowKindEntry::Graph { spec, .. } => &spec.scanned_targets,
        }
    }

    /// How far the scan of the body (a durable function) or of the builder (a graph) read it.
    pub(crate) fn body_read(&self) -> crate::definitions::BodyRead {
        match &self.kind {
            WorkflowKindEntry::Durable { spec, .. } => spec.body_read,
            WorkflowKindEntry::Graph { spec, .. } => spec.body_read,
        }
    }

    /// The definitions of the runs that the body of a durable function observes, where the call writes them; none for a
    /// graph.
    pub(crate) fn body_observed_targets(&self) -> &[WaitTargetData] {
        match &self.kind {
            WorkflowKindEntry::Durable { spec, .. } => &spec.body_observed_targets,
            WorkflowKindEntry::Graph { .. } => &[],
        }
    }

    /// Whether the body of a durable function observes a run whose definition the call does not write; never for a graph.
    pub(crate) fn body_unnamed_observed(&self) -> crate::definitions::UnnamedTargets {
        match &self.kind {
            WorkflowKindEntry::Durable { spec, .. } => spec.body_unnamed_observed,
            WorkflowKindEntry::Graph { .. } => crate::definitions::UnnamedTargets::None,
        }
    }

    pub(crate) fn other_targets(&self) -> &[WaitTargetData] {
        match &self.kind {
            WorkflowKindEntry::Durable { spec, .. } => &spec.other_targets,
            WorkflowKindEntry::Graph { spec, .. } => &spec.other_targets,
        }
    }
}

/// A code-owned schedule of the app.
#[derive(Debug, Clone)]
pub(crate) struct CodeScheduleEntry {
    pub(crate) name: String,
    pub(crate) target: ScheduleTargetData,
    pub(crate) pattern: PatternData,
    pub(crate) timezone: Tz,
    pub(crate) catch_up: u32,
    pub(crate) retention: Option<Retention>,
    pub(crate) deadline_after: Option<Duration>,
    pub(crate) priority: Option<u8>,
    pub(crate) site: DefinitionSite,
}

/// The code schedules of the app.
#[derive(Debug, Clone)]
pub(crate) enum ScheduleSetEntry {
    /// The definitions have no schedule set.
    NoSet,
    Set {
        name: String,
        schedules: Vec<CodeScheduleEntry>,
        site: DefinitionSite,
    },
}

impl ScheduleSetEntry {
    /// The schedules of the set; none without a set. Pure.
    pub(crate) fn listed(&self) -> &[CodeScheduleEntry] {
        match self {
            Self::NoSet => &[],
            Self::Set { schedules, .. } => schedules,
        }
    }
}

/// The definitions of the app, by kind.
pub(crate) struct Registry {
    pub(crate) tasks: Vec<TaskEntry>,
    pub(crate) database_steps: Vec<DatabaseStepEntry>,
    pub(crate) workflows: Vec<WorkflowEntry>,
    pub(crate) schedules: ScheduleSetEntry,
    /// The settings of the whole database.
    pub(crate) cluster: Cluster,
    /// The retention of a definition that names none.
    pub(crate) default_retention: DeclaredRetention,
}

/// Lightweight, body-free call metadata for a task (shared with `Client`, `NoWaitApp`, and `WorkflowContext`).
#[derive(Debug, Clone)]
pub(crate) struct TaskCallSpec {
    pub(crate) name: &'static str,
    pub(crate) run_limit: Option<RunLimitData>,
    pub(crate) timeout: Duration,
    pub(crate) stored_options: Option<String>,
    /// The name of the queue of the task.
    pub(crate) queue_name: &'static str,
}

/// Lightweight, body-free call metadata for a database step task.
#[derive(Debug, Clone)]
pub(crate) struct DatabaseStepCallSpec {
    pub(crate) name: &'static str,
    pub(crate) timeout: Duration,
    pub(crate) stored_options: Option<String>,
}

/// Lightweight, body-free call metadata for a workflow version.
#[derive(Debug, Clone)]
pub(crate) struct WorkflowCallSpec {
    pub(crate) name: &'static str,
    pub(crate) version: u16,
    /// The deadline of the version (`None`: the version has no deadline).
    pub(crate) deadline: Option<Duration>,
    pub(crate) run_limit: Option<RunLimitData>,
}

/// The stored value limit of the cluster as the bodies of an app and the graph builders read it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StoredValueLimit {
    /// The declared limit, in bytes.
    Bytes(usize),
    /// The declared limit does not fit `usize` on this target, so it is above `STORED_VALUE_MAXIMUM`: the check
    /// refuses it, and no body of the app runs.
    AboveUsize { declared_bytes: u64 },
    /// A graph builder runs on a check input. The check of the core judges the size of each static node input
    /// (`NODE_INPUT_TOO_LARGE`), so the builder hands on an input above the declared limit and refuses only one above
    /// the core's stored value ceiling.
    JudgedByTheCheck,
}

impl StoredValueLimit {
    /// The limit that a body passes to the core on a run. A body runs only after the check accepted the limit and
    /// never on a check input, so another limit here is a defect of this client.
    pub(crate) fn of_a_run(self) -> usize {
        match self {
            StoredValueLimit::Bytes(bytes) => bytes,
            StoredValueLimit::AboveUsize { declared_bytes } => crate::link::defect(
                "stored value limit".to_owned(),
                format!(
                    "a body runs with the stored value limit {declared_bytes}, which the check refuses (it does not \
                     fit usize)"
                ),
            ),
            StoredValueLimit::JudgedByTheCheck => crate::link::defect(
                "stored value limit".to_owned(),
                "a body runs with the specs of a graph builder that runs on a check input"
                    .to_owned(),
            ),
        }
    }
}

/// Whether a body can stop the encode of its output early, at the stored value limit of a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OutputTextLimit {
    /// The app has no value codec: the limit counts the JSON text and the header of a stored value.
    OfTheStoredValue,
    /// The limit counts the bytes that the value codec of the app gives, and a codec can make a text shorter. The core
    /// alone judges the size.
    NoneBesideAValueCodec,
}

impl CallSpecs {
    /// The most bytes of the JSON text of an output; none: a body cannot know it. Pure.
    pub(crate) fn output_text_limit(&self) -> Option<usize> {
        match self.output_text_limit {
            OutputTextLimit::OfTheStoredValue => Some(
                self.stored_value_limit
                    .of_a_run()
                    .saturating_sub(horsies_core::values::VALUE_CODEC_HEADER_LENGTH),
            ),
            OutputTextLimit::NoneBesideAValueCodec => None,
        }
    }
}

/// Lightweight, body-free lookup table for building task sends, workflow starts, and graph nodes.
#[derive(Debug, Clone)]
pub struct CallSpecs {
    pub(crate) tasks: Vec<TaskCallSpec>,
    pub(crate) database_steps: Vec<DatabaseStepCallSpec>,
    pub(crate) workflows: Vec<WorkflowCallSpec>,
    pub(crate) stored_value_limit: StoredValueLimit,
    pub(crate) output_text_limit: OutputTextLimit,
}

impl CallSpecs {
    /// These specs for a graph builder that runs on a check input ([`StoredValueLimit::JudgedByTheCheck`]). Pure.
    pub(crate) fn for_check_inputs(&self) -> CallSpecs {
        CallSpecs {
            stored_value_limit: StoredValueLimit::JudgedByTheCheck,
            ..self.clone()
        }
    }

    pub(crate) fn task(&self, name: &str) -> Option<&TaskCallSpec> {
        self.tasks.iter().find(|entry| entry.name == name)
    }

    pub(crate) fn database_step(&self, name: &str) -> Option<&DatabaseStepCallSpec> {
        self.database_steps.iter().find(|entry| entry.name == name)
    }

    pub(crate) fn workflow(&self, name: &str, version: u16) -> Option<&WorkflowCallSpec> {
        self.workflows
            .iter()
            .find(|entry| entry.name == name && entry.version == version)
    }
}

/// The options that a task call sets.
#[derive(Debug, Clone, Default)]
pub(crate) struct TaskCallOptions {
    pub(crate) deadline: Option<crate::definitions::Deadline>,
    pub(crate) delay: Option<Bound>,
    pub(crate) priority: Option<u8>,
    pub(crate) queue: Option<Queue>,
    pub(crate) retention: Option<Retention>,
    /// The names that `among` gave.
    pub(crate) candidates: Option<Vec<&'static str>>,
}

/// The distinct retention periods of the definitions, in whole days.
pub(crate) struct RetentionPeriods(Vec<u32>);

impl RetentionPeriods {
    pub(crate) fn days(&self) -> &[u32] {
        &self.0
    }
}

impl Registry {
    pub(crate) fn new() -> Registry {
        Registry {
            tasks: Vec::new(),
            database_steps: Vec::new(),
            workflows: Vec::new(),
            schedules: ScheduleSetEntry::NoSet,
            cluster: Cluster::new(),
            default_retention: DeclaredRetention::Default(Retention::days(
                crate::generated_defaults::DEFAULT_RETENTION_DAYS,
            )),
        }
    }

    pub(crate) fn retention_periods(&self) -> RetentionPeriods {
        let mut days: Vec<u32> = self
            .tasks
            .iter()
            .filter_map(|entry| entry.spec.retention.resolved().period_days())
            .chain(
                self.workflows
                    .iter()
                    .filter_map(|entry| entry.retention().period_days()),
            )
            .chain(
                self.schedules
                    .listed()
                    .iter()
                    .filter_map(|entry| entry.retention.and_then(|r| r.period_days())),
            )
            .collect();
        days.sort_unstable();
        days.dedup();
        RetentionPeriods(days)
    }

    pub(crate) fn task(&self, name: &str) -> Option<&TaskEntry> {
        self.tasks.iter().find(|entry| entry.name == name)
    }

    pub(crate) fn database_step(&self, name: &str) -> Option<&DatabaseStepEntry> {
        self.database_steps.iter().find(|entry| entry.name == name)
    }

    pub(crate) fn workflow(&self, name: &str, version: u16) -> Option<&WorkflowEntry> {
        self.workflows
            .iter()
            .find(|entry| entry.name == name && entry.version == version)
    }

    pub(crate) fn latest_workflow(&self, name: &str) -> Option<&WorkflowEntry> {
        self.workflows
            .iter()
            .filter(|entry| entry.name == name)
            .max_by_key(|entry| entry.version)
    }

    /// The declared step limit of each durable function version of the app.
    pub(crate) fn segment_limits(&self) -> std::collections::BTreeMap<(String, i16), u32> {
        let mut limits = std::collections::BTreeMap::new();
        for entry in &self.workflows {
            match &entry.kind {
                WorkflowKindEntry::Durable { spec, .. } => {
                    let version = i16::try_from(entry.version).unwrap_or_else(|_| {
                        crate::link::defect(
                            "segment_limits".to_owned(),
                            format!(
                                "the workflow version {} of {} is outside 1 to 32767",
                                entry.version, entry.name
                            ),
                        )
                    });
                    let _previous =
                        limits.insert((entry.name.to_owned(), version), spec.max_steps_per_segment);
                }
                WorkflowKindEntry::Graph { .. } => {}
            }
        }
        limits
    }

    /// Lightweight, body-free call metadata for building sends, starts, and graph nodes, under the stored value limit
    /// `stored_value_limit` of the cluster; no stored options of the steps.
    pub(crate) fn call_specs(&self, stored_value_limit: StoredValueLimit) -> Arc<CallSpecs> {
        Arc::new(self.call_specs_with(
            &std::collections::HashMap::new(),
            &std::collections::HashMap::new(),
            stored_value_limit,
        ))
    }

    /// Call metadata enriched with compiled stored options and cluster stored-value limit.
    pub(crate) fn call_specs_with(
        &self,
        task_options: &std::collections::HashMap<&'static str, String>,
        db_step_options: &std::collections::HashMap<&'static str, String>,
        stored_value_limit: StoredValueLimit,
    ) -> CallSpecs {
        let tasks = self
            .tasks
            .iter()
            .map(|entry| TaskCallSpec {
                name: entry.name,
                run_limit: entry.spec.run_limit.clone(),
                timeout: entry.spec.timeout,
                stored_options: task_options.get(entry.name).cloned(),
                queue_name: entry.spec.execution.queue.name(),
            })
            .collect();
        let database_steps = self
            .database_steps
            .iter()
            .map(|entry| DatabaseStepCallSpec {
                name: entry.name,
                timeout: entry.spec.timeout,
                stored_options: db_step_options.get(entry.name).cloned(),
            })
            .collect();
        let workflows = self
            .workflows
            .iter()
            .map(|entry| WorkflowCallSpec {
                name: entry.name,
                version: entry.version,
                deadline: entry.deadline(),
                run_limit: entry.run_limit().cloned(),
            })
            .collect();
        CallSpecs {
            tasks,
            database_steps,
            workflows,
            stored_value_limit,
            output_text_limit: OutputTextLimit::NoneBesideAValueCodec,
        }
    }
}

/// The options that a workflow call sets.
#[derive(Debug, Clone, Default)]
pub struct WorkflowCallOptions {
    pub(crate) deadline: Option<crate::definitions::RunDeadline>,
    pub(crate) delay: Option<Bound>,
    pub(crate) priority: Option<u8>,
    pub(crate) retention: Option<Retention>,
    /// The names that `among` gave.
    pub(crate) candidates: Option<Vec<&'static str>>,
}

/// What a schedule fires, as a schedule target call gives it.
#[derive(Debug, Clone)]
pub struct ScheduleTargetData {
    pub(crate) kind: ScheduleTargetKind,
    pub(crate) name: &'static str,
    pub(crate) workflow_version: Option<u16>,
    /// The input as the JSON the core stores, or the reason it does not encode.
    pub(crate) input: Result<Vec<u8>, String>,
    pub(crate) forbidden_options: Vec<&'static str>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ScheduleTargetKind {
    Task,
    Workflow,
}

/// A schedule pattern as the core reads it: its document, or the reason that its values make no pattern.
#[derive(Debug, Clone)]
pub(crate) enum PatternData {
    /// A JSON document of the core's pattern, or a five-field cron text.
    Document(String),
    /// A pattern whose values the constructor could not place (an hour above 23, an empty list of days).
    Invalid(String),
}

fn time_of_day(hour: u8, minute: u8) -> Result<chrono::NaiveTime, String> {
    chrono::NaiveTime::from_hms_opt(u32::from(hour), u32::from(minute), 0)
        .ok_or_else(|| format!("the time of day {hour}:{minute} does not exist"))
}

impl PatternData {
    fn document(
        pattern: Result<horsies_core::definitions::SchedulePattern, String>,
    ) -> PatternData {
        match pattern
            .and_then(|pattern| serde_json::to_string(&pattern).map_err(|cause| cause.to_string()))
        {
            Ok(text) => PatternData::Document(text),
            Err(reason) => PatternData::Invalid(reason),
        }
    }

    pub(crate) fn daily(hour: u8, minute: u8) -> PatternData {
        PatternData::document(time_of_day(hour, minute).map(|time| {
            horsies_core::definitions::SchedulePattern::Daily(
                horsies_core::definitions::DailySchedule { time },
            )
        }))
    }

    pub(crate) fn interval(every: Duration) -> PatternData {
        PatternData::document(Ok(horsies_core::definitions::SchedulePattern::Interval(
            horsies_core::definitions::IntervalSchedule { every },
        )))
    }

    pub(crate) fn hourly(minute: u8, second: u8) -> PatternData {
        PatternData::document(Ok(horsies_core::definitions::SchedulePattern::Hourly(
            horsies_core::definitions::HourlySchedule {
                minute: u32::from(minute),
                second: u32::from(second),
            },
        )))
    }

    pub(crate) fn weekly(
        days: &[crate::definitions::Weekday],
        hour: u8,
        minute: u8,
    ) -> PatternData {
        use crate::definitions::Weekday as ClientWeekday;
        use horsies_core::definitions::Weekday as Core;
        let weekdays = days
            .iter()
            .map(|day| match day {
                ClientWeekday::Monday => Core::Monday,
                ClientWeekday::Tuesday => Core::Tuesday,
                ClientWeekday::Wednesday => Core::Wednesday,
                ClientWeekday::Thursday => Core::Thursday,
                ClientWeekday::Friday => Core::Friday,
                ClientWeekday::Saturday => Core::Saturday,
                ClientWeekday::Sunday => Core::Sunday,
            })
            .collect();
        PatternData::document(time_of_day(hour, minute).map(|time| {
            horsies_core::definitions::SchedulePattern::Weekly(
                horsies_core::definitions::WeeklySchedule { weekdays, time },
            )
        }))
    }

    pub(crate) fn monthly(day: u8, hour: u8, minute: u8) -> PatternData {
        PatternData::document(time_of_day(hour, minute).map(|time| {
            horsies_core::definitions::SchedulePattern::Monthly(
                horsies_core::definitions::MonthlySchedule {
                    day_of_month: u32::from(day),
                    time,
                },
            )
        }))
    }

    /// Parses this pattern through the core's schedule pattern parser (handling both canonical JSON and five-field cron).
    pub(crate) fn parse_core(
        &self,
        call: CallName,
    ) -> Result<horsies_core::definitions::SchedulePattern, InvalidCall> {
        let text = match self {
            PatternData::Document(text) => text,
            PatternData::Invalid(reason) => {
                return Err(crate::wire::invalid_call(
                    call,
                    InvalidCallCode::TextFormMalformed,
                    "pattern",
                    reason.clone(),
                ));
            }
        };
        let args = crate::wire::Args::new()
            .plain("name", serde_json::json!("p"))
            .plain("target", serde_json::json!({"kind": "task", "name": "t"}))
            .user_value("input", b"{}")
            .plain("pattern", serde_json::Value::String(text.clone()))
            .plain("timezone", serde_json::json!("UTC"))
            .plain("catch_up", serde_json::json!(1))
            .plain("retention", serde_json::json!({"kind": "forever"}))
            .plain("reason", serde_json::json!("r"))
            .read::<horsies_core::operations::wire::families::commands::DefinitionArgs>(call)?;
        Ok(args.pattern.0)
    }
}
