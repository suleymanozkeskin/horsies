//! Live PostgreSQL 18.2 test harness driving the 0.9.0 graph wake-up engine
//! strictly through production broker, claim, terminalization, and read APIs.
//!
//! The harness gives its calls as boxed futures. A debug build keeps a slot for
//! each future in the frame of the function that awaits it, so a long test over
//! unboxed calls would fill the stack of its thread.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;
use uuid::Uuid;

use crate::broker::claims::{
    begin_attempt_batch, claim_attempts, claim_wake_ups, read_task_run_inputs, BeginAttemptItem,
    BeginAttemptOutcome, ClaimAttemptsRequest, ClaimRouteInput, ClaimWakeUpsRequest,
    ClaimedAttempt, SkippedTaskNameIds, TaskRunInputKey, WakeUpClaimRouteInput,
};
use crate::broker::core_rows::{checkout_batch, StatementLog};
use crate::broker::enqueue_task::NoticeDrain;
use crate::broker::partition_maintenance::ensure_partition_coverage;
use crate::broker::pools::core_pool_for_test_url;
use crate::broker::registries::{
    register_retention_classes_alone, register_worker, ClusterCapDeclaration,
    ClusterSettingsDeclaration, ExecutionMode, HookTargetSpec, QueueDeclaration, RegisteredIds,
    RegistrationError, RegistrationRequest, RetentionClassDeclaration, RetentionFamily,
    RetentionKind, RunLimitBinding, RunLimitDeclaration, SignalDeclaration, TaskDeclaration,
    TaskKind, TaskOptionsSpec, TaskPlacement, WaitTarget, WorkerIdentity, WorkflowDeclaration,
    WorkflowForm, WorkflowVersionBody, WorkflowVersionDeclaration, TEST_CLAIM_LEASE,
    TEST_DEATH_SPAN, TEST_DURABLE_SEGMENT_STEPS, TEST_SETTLE_SPAN,
};
use crate::broker::terminalization::{
    end_task_run_batch, EndBatchOptions, EndTaskRunItem, EndTaskRunKind, EndTaskRunRetry,
};
use crate::broker::workflow_reads::{
    read_graph_shape, read_workflow_run, read_workflow_run_events, read_workflow_step,
    read_workflow_steps, GraphShapeReadOutcome, StepSelector, WorkflowReadOutcome,
    WorkflowRunDetail, WorkflowRunEventRecord, WorkflowRunLocation, WorkflowStepReadOutcome,
    WorkflowStepsReadOutcome,
};
use crate::broker::workflow_start::{
    prepare_workflow_start, start_workflow, PrepareWorkflowStartConfig, StartMode,
    StartWorkflowItemOutcome, WorkflowStartItem,
};
use crate::catalog::{AttemptEndedBy, BuiltInCode, CancelCause, DeadlineCause, SeatEndCode};
use crate::core::history::commands::CoverageOptions;
use crate::core::lifecycle::attempt::AttemptFence;
use crate::core::value_codec::{
    decode_stored_bytes, CodecContext, CodecRole, CodecRoot, ValueCodec, ValueCodecError,
    CODEC_HEADER_PLAIN,
};
use crate::db::CorePool;
use crate::test_support::{PreparedDatabase, TestDatabase};
use crate::workflow_engine::child_cascade::{
    deliver_child_cascades, ChildCascades, ChildCommand, ParentRun,
};
use crate::workflow_engine::durable::{
    run_durable_wake_up, DurableBodyError, DurableBodyResult, DurableContext, DurableRunOptions,
    DurableWakeUpReport,
};
use crate::workflow_engine::engine_clock::READ_ENGINE_CLOCK;
use crate::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphBuildContext, GraphBuildFuture, GraphBuildUserError, GraphBuilder,
    GraphBuilderRegistry,
};
use crate::workflow_engine::lifecycle::{
    run_workflow_run_command, CommandAnswer, CommandError, CommandIssuer, WorkflowRunCommand,
    WorkflowRunCommandAction,
};
use crate::workflow_engine::steps::{
    execute_graph_wake_up, GraphWakeUpOptions, GraphWakeUpOutcome,
};
use crate::workflow_engine::wake_up::{
    begin_wake_up, BeginWakeUpOutcome, BeginWakeUpRequest, BegunWakeUp,
};

/// The future of a durable function body in a test.
pub(crate) type DurableBodyFuture<'a> = std::pin::Pin<
    Box<dyn std::future::Future<Output = Result<DurableBodyResult, DurableBodyError>> + Send + 'a>,
>;

/// A codec that seals each value with its role and the root of its tree, as an
/// authenticated cipher does with its associated data: the stored bytes do not
/// show the plain text, and a value opens only under the role and the root that
/// sealed it. It raises for every other value.
#[derive(Debug, Clone, Copy)]
pub(crate) struct SealingCodec;

impl SealingCodec {
    const KEY: u8 = 0x5A;

    fn seal_of(context: &CodecContext) -> String {
        format!("{}/{}:", context.role.as_str(), context.root.to_text())
    }
}

impl ValueCodec for SealingCodec {
    fn encode(&self, data: &[u8], context: &CodecContext) -> Vec<u8> {
        let mut sealed = Self::seal_of(context).into_bytes();
        sealed.extend(data.iter().map(|byte| byte ^ Self::KEY));
        sealed
    }

    fn decode(&self, data: &[u8], context: &CodecContext) -> Option<Vec<u8>> {
        let seal = Self::seal_of(context);
        let Some(sealed) = data.strip_prefix(seal.as_bytes()) else {
            panic!("the value has no seal {seal}");
        };
        Some(sealed.iter().map(|byte| byte ^ Self::KEY).collect())
    }
}

/// Closure-backed [`GraphBuilder`] for concise test fixtures.
pub(crate) struct FnGraphBuilder<F>(pub(crate) F)
where
    F: Fn(&GraphBuildContext) -> Result<GraphBlueprint, GraphBuildUserError> + Send + Sync;

impl<F> GraphBuilder for FnGraphBuilder<F>
where
    F: Fn(&GraphBuildContext) -> Result<GraphBlueprint, GraphBuildUserError> + Send + Sync,
{
    fn build<'a>(&'a self, ctx: &'a GraphBuildContext) -> GraphBuildFuture<'a> {
        Box::pin(std::future::ready((self.0)(ctx).map_err(Into::into)))
    }
}

/// Context passed into a registered test task handler.
#[derive(Debug, Clone)]
pub(crate) struct TaskExecContext {
    pub(crate) task_run_id: Uuid,
    pub(crate) task_name: String,
    pub(crate) workflow_run_id: Option<Uuid>,
    /// The codec root of the task run's tree, as the claim read gives it
    /// ([`crate::core::value_codec::value_tree_root`]).
    pub(crate) tree_root: CodecRoot,
    pub(crate) attempt: i16,
    /// Raw stored `horsies_task_runs.input` bytes exactly as written by the engine.
    pub(crate) raw_input: Vec<u8>,
}

impl TaskExecContext {
    /// Decodes a plain-framed (`0x00`) JSON input payload.
    pub(crate) fn plain_json(&self) -> Value {
        assert_eq!(
            self.raw_input.first().copied(),
            Some(CODEC_HEADER_PLAIN),
            "expected plain-framed 0x00 input bytes, got len={}",
            self.raw_input.len()
        );
        serde_json::from_slice(&self.raw_input[1..]).expect("valid UTF-8 JSON input")
    }

    /// Returns the raw UTF-8 JSON string after the `0x00` plain header byte.
    pub(crate) fn plain_text(&self) -> String {
        assert_eq!(
            self.raw_input.first().copied(),
            Some(CODEC_HEADER_PLAIN),
            "expected plain-framed 0x00 input bytes"
        );
        String::from_utf8(self.raw_input[1..].to_vec()).expect("valid UTF-8 input")
    }

    /// The input that the claim of the attempt gives to the body: the stored
    /// input decoded with `codec` for the input role of the tree of the run.
    ///
    /// Errors: the refusal of the codec boundary; the claim then gives the
    /// attempt back and the body never runs.
    pub(crate) fn claimed_text(&self, codec: &dyn ValueCodec) -> Result<String, ValueCodecError> {
        let context = CodecContext::new(CodecRole::Input, self.tree_root);
        decode_stored_bytes(Some(codec), &self.raw_input, &context)
            .map(|plain| String::from_utf8_lossy(&plain).into_owned())
    }
}

/// Result returned by a test task handler.
#[derive(Debug, Clone)]
pub(crate) enum TaskHandlerOutcome {
    Completed(Vec<u8>),
    Failed {
        code: String,
        message: Option<String>,
        data: Option<Vec<u8>>,
        retry_delay: Option<Duration>,
    },
    /// Leaves the attempt in `state = 3` (Running) so the caller can inspect
    /// ending drain / pause / cancel while the task is still in flight.
    LeaveRunning,
}

impl TaskHandlerOutcome {
    pub(crate) fn ok_json(val: &Value) -> Self {
        Self::Completed(serde_json::to_vec(val).unwrap())
    }

    pub(crate) fn ok_bytes(bytes: impl Into<Vec<u8>>) -> Self {
        Self::Completed(bytes.into())
    }

    pub(crate) fn fail(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::Failed {
            code: code.into(),
            message: Some(message.into()),
            data: None,
            retry_delay: None,
        }
    }

    pub(crate) fn fail_with_data(
        code: impl Into<String>,
        message: impl Into<String>,
        data: Vec<u8>,
    ) -> Self {
        Self::Failed {
            code: code.into(),
            message: Some(message.into()),
            data: Some(data),
            retry_delay: None,
        }
    }

    pub(crate) fn fail_retry(
        code: impl Into<String>,
        message: impl Into<String>,
        delay: Duration,
    ) -> Self {
        Self::Failed {
            code: code.into(),
            message: Some(message.into()),
            data: None,
            retry_delay: Some(delay),
        }
    }
}

pub(crate) type TaskHandlerFn = Arc<dyn Fn(&TaskExecContext) -> TaskHandlerOutcome + Send + Sync>;

/// Running attempt held open by `TaskHandlerOutcome::LeaveRunning` or
/// [`GraphTestHarness::claim_and_begin_one_task`].
#[derive(Debug, Clone)]
pub(crate) struct RunningTestAttempt {
    pub(crate) claimed: ClaimedAttempt,
    pub(crate) ctx: TaskExecContext,
}

/// Configuration builder for [`GraphTestHarness`].
pub(crate) struct HarnessConfig {
    pub(crate) tasks: Vec<(String, Option<RunLimitBinding>)>,
    /// The stored task options text of each task that sets none: `{}`.
    pub(crate) task_options: HashMap<String, Vec<u8>>,
    /// Database step tasks (kind 2: no queue, no mode, no run limit).
    pub(crate) database_step_tasks: Vec<String>,
    pub(crate) workflows: Vec<WorkflowSpecConfig>,
    pub(crate) run_limits: Vec<RunLimitDeclaration>,
    pub(crate) error_codes: Vec<String>,
    /// Workflow retention classes that register before the class of the
    /// harness, so their ids are lower than `workflow_class_id`.
    pub(crate) workflow_classes_below: Vec<RetentionKind>,
    /// The queues beside `default`, each with its permit limit.
    pub(crate) capped_queues: Vec<(String, i32)>,
    /// The cap of the cluster and the stripes of its permit pool. `None`: no cap.
    pub(crate) cluster_cap: Option<(i32, i16)>,
}

pub(crate) struct WorkflowSpecConfig {
    pub(crate) name: String,
    pub(crate) version: i16,
    pub(crate) form: WorkflowForm,
    pub(crate) run_limit: Option<RunLimitBinding>,
    pub(crate) signals: Vec<SignalDeclaration>,
    pub(crate) published_value_names: Vec<String>,
    pub(crate) run_hooks: Vec<HookTargetSpec>,
    pub(crate) observed_definitions: Vec<WaitTarget>,
    pub(crate) step_definitions: StepDefinitionList,
    pub(crate) run_deadline: crate::broker::registries::WorkflowRunDeadline,
    /// The queue of the version's wake-ups.
    pub(crate) wake_up_queue: String,
    pub(crate) wake_up_priority: i16,
}

/// The `step_definitions` that the harness registers for a workflow version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum StepDefinitionList {
    /// For a durable function: every task and database step task of the
    /// configuration, every graph, and every durable function with no run
    /// limit other than the function itself. For a graph with no run limit:
    /// every task, every graph and every durable function with no run limit.
    /// For a graph with a run limit: every task. A workflow of the harness may
    /// run any of them as a step, no limited durable function is a step
    /// target, and a limited graph runs no child, so the lists never close a
    /// run limit cycle.
    EveryOtherDefinition,
    /// Exactly these definitions.
    Only(Vec<WaitTarget>),
}

impl WorkflowSpecConfig {
    pub(crate) fn graph(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            version: 1,
            form: WorkflowForm::Graph,
            run_limit: None,
            signals: Vec::new(),
            published_value_names: Vec::new(),
            run_hooks: Vec::new(),
            observed_definitions: Vec::new(),
            step_definitions: StepDefinitionList::EveryOtherDefinition,
            run_deadline: crate::broker::registries::WorkflowRunDeadline::NoDeadline,
            wake_up_queue: "default".to_owned(),
            wake_up_priority: 50,
        }
    }

    /// Declares the queue and the priority of the version's wake-ups.
    pub(crate) fn with_wake_ups_on(mut self, queue: impl Into<String>, priority: i16) -> Self {
        self.wake_up_queue = queue.into();
        self.wake_up_priority = priority;
        self
    }

    /// Registers exactly `targets` as the version's `step_definitions`.
    pub(crate) fn with_step_definitions(mut self, targets: Vec<WaitTarget>) -> Self {
        self.step_definitions = StepDefinitionList::Only(targets);
        self
    }

    /// Declares the version's run deadline.
    pub(crate) fn with_run_deadline(
        mut self,
        run_deadline: crate::broker::registries::WorkflowRunDeadline,
    ) -> Self {
        self.run_deadline = run_deadline;
        self
    }

    /// Lists a definition in the version's `observed_definitions`.
    pub(crate) fn with_observed(mut self, target: WaitTarget) -> Self {
        self.observed_definitions.push(target);
        self
    }

    pub(crate) fn with_run_hook(mut self, hook: HookTargetSpec) -> Self {
        self.run_hooks.push(hook);
        self
    }

    pub(crate) fn with_run_limit(mut self, binding: RunLimitBinding) -> Self {
        self.run_limit = Some(binding);
        self
    }

    pub(crate) fn with_signal(mut self, name: impl Into<String>, buffer_limit: i32) -> Self {
        self.signals.push(SignalDeclaration {
            name: name.into(),
            buffer_limit,
            match_key_rule: crate::workflow_engine::signals::MatchKeyRule::NotTaken,
        });
        self
    }

    pub(crate) fn with_published_value(mut self, name: impl Into<String>) -> Self {
        self.published_value_names.push(name.into());
        self
    }
}

impl Default for HarnessConfig {
    fn default() -> Self {
        Self {
            task_options: HashMap::new(),
            tasks: vec![
                ("t.echo".to_owned(), None),
                ("t.a".to_owned(), None),
                ("t.b".to_owned(), None),
                ("t.c".to_owned(), None),
                ("t.d".to_owned(), None),
                ("t.e".to_owned(), None),
                ("t.slow".to_owned(), None),
                ("t.fail".to_owned(), None),
            ],
            database_step_tasks: Vec::new(),
            workflows: vec![
                WorkflowSpecConfig::graph("wf.main"),
                WorkflowSpecConfig::graph("wf.child"),
                WorkflowSpecConfig::graph("wf.grandchild"),
            ],
            run_limits: Vec::new(),
            error_codes: vec![
                "USER_ERR".to_owned(),
                "CHILD_ERR".to_owned(),
                "BOOM".to_owned(),
                "TEMP_ERR".to_owned(),
                "TASK_CANCELLED".to_owned(),
                "END_JOIN_NOT_MET".to_owned(),
            ],
            workflow_classes_below: Vec::new(),
            capped_queues: Vec::new(),
            cluster_cap: None,
        }
    }
}

impl HarnessConfig {
    /// Registers a workflow retention class of `kind` before the class of the
    /// harness: the class of the harness then has a higher id.
    pub(crate) fn with_workflow_class_below(mut self, kind: RetentionKind) -> Self {
        self.workflow_classes_below.push(kind);
        self
    }

    pub(crate) fn with_task(
        mut self,
        name: impl Into<String>,
        lim: Option<RunLimitBinding>,
    ) -> Self {
        self.tasks.push((name.into(), lim));
        self
    }

    /// Sets the stored options text of the task `name`.
    pub(crate) fn with_task_options(
        mut self,
        name: impl Into<String>,
        options: impl Into<Vec<u8>>,
    ) -> Self {
        let _earlier = self.task_options.insert(name.into(), options.into());
        self
    }

    /// Registers a database step task.
    pub(crate) fn with_database_step_task(mut self, name: impl Into<String>) -> Self {
        self.database_step_tasks.push(name.into());
        self
    }

    pub(crate) fn with_workflow(mut self, wf: WorkflowSpecConfig) -> Self {
        self.workflows.push(wf);
        self
    }

    pub(crate) fn with_run_limit(mut self, lim: RunLimitDeclaration) -> Self {
        self.run_limits.push(lim);
        self
    }

    /// Declares a queue that runs at most `permit_limit` attempts and
    /// wake-ups at once.
    pub(crate) fn with_capped_queue(mut self, name: impl Into<String>, permit_limit: i32) -> Self {
        self.capped_queues.push((name.into(), permit_limit));
        self
    }

    /// Declares the cap of the cluster: at most `permit_limit` attempts and
    /// wake-ups at once, in `stripes` stripes of its permit pool.
    pub(crate) fn with_cluster_cap(mut self, permit_limit: i32, stripes: i16) -> Self {
        self.cluster_cap = Some((permit_limit, stripes));
        self
    }

    /// Lists every task and workflow of the configuration in the
    /// `observed_definitions` of each durable function of the configuration.
    pub(crate) fn observing_all_definitions(mut self) -> Self {
        let mut every: Vec<WaitTarget> = self
            .tasks
            .iter()
            .map(|(name, _)| WaitTarget::Task(name.clone()))
            .collect();
        every.extend(
            self.workflows
                .iter()
                .map(|wf| WaitTarget::Workflow(wf.name.clone())),
        );
        for wf in &mut self.workflows {
            if wf.form == WorkflowForm::DurableFunction {
                wf.observed_definitions.clone_from(&every);
            }
        }
        self
    }
}

/// The stored task options of a task that retries the codes `retry_for`
/// with `max_attempts` total attempts, a fixed 1 s delay and no timeout.
pub(crate) fn retrying_task_options(max_attempts: u32, retry_for: &[&str]) -> Vec<u8> {
    let max_retries = max_attempts.saturating_sub(1);
    let intervals: Vec<u64> = vec![1_000_000; usize::try_from(max_retries).unwrap_or(0)];
    serde_json::json!({
        "retry_policy": {
            "max_retries": max_retries,
            "intervals_micros": intervals,
            "backoff_strategy": "fixed",
            "jitter_percent": 0,
            "max_delay_micros": null,
            "retry_for": retry_for,
        },
        "good_until": null,
        "timeout_micros": null,
        "execution": "SHARED_ASYNC",
        "cancel_grace_micros": 1_000_000,
    })
    .to_string()
    .into_bytes()
}

/// Summary returned by [`GraphTestHarness::drive_until_quiescent`].
#[derive(Debug, Default)]
pub(crate) struct DriveReport {
    pub(crate) wake_ups_executed: usize,
    pub(crate) tasks_executed: usize,
    pub(crate) running_attempts: Vec<RunningTestAttempt>,
    pub(crate) wake_up_outcomes: Vec<(Uuid, GraphWakeUpOutcome)>,
}

/// Self-contained live PostgreSQL graph engine test harness.
pub(crate) struct GraphTestHarness {
    pub(crate) db: TestDatabase,
    pub(crate) pool: Arc<CorePool>,
    pub(crate) ids: RegisteredIds,
    pub(crate) workflow_class_id: i16,
    pub(crate) task_class_id: i16,
    pub(crate) builders: GraphBuilderRegistry,
    pub(crate) task_handlers: HashMap<String, TaskHandlerFn>,
    pub(crate) wake_up_options: GraphWakeUpOptions,
}

/// The queue `default`, with no permit limit, and the queues of
/// `capped_queues`, each with its permit limit in one stripe.
fn registered_queues(capped_queues: Vec<(String, i32)>) -> Vec<QueueDeclaration> {
    let mut queues = vec![QueueDeclaration {
        name: "default".to_owned(),
        priority: 50,
        permit_limit: None,
        stripe_count: None,
    }];
    queues.extend(
        capped_queues
            .into_iter()
            .map(|(name, permit_limit)| QueueDeclaration {
                name,
                priority: 50,
                permit_limit: Some(permit_limit),
                stripe_count: Some(1),
            }),
    );
    queues
}

/// The retention classes of the harness.
const WORKFLOW_RETENTION: RetentionClassDeclaration = RetentionClassDeclaration {
    family: RetentionFamily::Workflow,
    kind: RetentionKind::Period { days: 14 },
};
const TASK_RETENTION: RetentionClassDeclaration = RetentionClassDeclaration {
    family: RetentionFamily::Task,
    kind: RetentionKind::Period { days: 14 },
};

/// A database with the two retention classes of the harness and their partitions, and
/// with no worker and no definition: each test registers its own.
static PREPARED_CLASSES_DATABASE: PreparedDatabase<()> = PreparedDatabase::new();

async fn set_up_classes_database(url: String) {
    let mut client = crate::test_support::connect(&url).await;
    register_retention_classes_alone(&mut client, &[WORKFLOW_RETENTION, TASK_RETENTION])
        .await
        .expect("register the retention classes of the harness");
    let pool = core_pool_for_test_url(&url);
    ensure_partition_coverage(&pool, StatementLog::Off, &CoverageOptions::default())
        .await
        .expect("make the partitions of the retention classes");
    pool.close();
}

/// The database of one harness. A configuration that registers classes before those
/// of the harness starts from the template with no class: their ids are lower.
async fn database_of(cfg: &HarnessConfig) -> TestDatabase {
    if !cfg.workflow_classes_below.is_empty() {
        return TestDatabase::create().await;
    }
    let (database, ()) = PREPARED_CLASSES_DATABASE
        .copy(set_up_classes_database)
        .await;
    database
}

/// The registration request of a harness configuration, with its workflow
/// and task retention classes.
fn registration_request(
    cfg: HarnessConfig,
) -> (
    RegistrationRequest,
    RetentionClassDeclaration,
    RetentionClassDeclaration,
) {
    let (wf_rc, task_rc) = (WORKFLOW_RETENTION, TASK_RETENTION);

    let workflow_classes_below = cfg.workflow_classes_below.clone();
    let mut error_codes: Vec<String> = BuiltInCode::ALL
        .iter()
        .map(|c| c.as_str().to_owned())
        .collect();
    let causes = CancelCause::ALL
        .iter()
        .map(|cause| cause.as_str())
        .chain(DeadlineCause::ALL.iter().map(|cause| cause.as_str()));
    for cause in causes {
        let s = cause.to_owned();
        if !error_codes.contains(&s) {
            error_codes.push(s);
        }
    }
    for c in cfg.error_codes {
        if !error_codes.contains(&c) {
            error_codes.push(c);
        }
    }

    let task_options = cfg.task_options;
    let mut tasks: Vec<TaskDeclaration> = cfg
        .tasks
        .into_iter()
        .map(|(name, run_limit)| {
            let options = task_options
                .get(&name)
                .cloned()
                .unwrap_or_else(|| b"{}".to_vec());
            TaskDeclaration {
                name,
                placement: TaskPlacement::Queued {
                    queue_name: "default".to_owned(),
                    execution_mode: ExecutionMode::SharedAsync,
                    run_limit,
                    retention: Some(RetentionKind::Period { days: 14 }),
                },
                options: TaskOptionsSpec::from_encoded(options),
                published_value_names: Vec::new(),
            }
        })
        .collect();
    tasks.extend(
        cfg.database_step_tasks
            .into_iter()
            .map(|name| TaskDeclaration {
                name,
                placement: TaskPlacement::DatabaseStep,
                options: TaskOptionsSpec::from_encoded(b"{}".to_vec()),
                published_value_names: Vec::new(),
            }),
    );

    // Deduplicate WorkflowDeclaration by name while collecting versions.
    let mut wf_decls: Vec<WorkflowDeclaration> = Vec::new();
    let mut seen_wf: HashMap<String, usize> = HashMap::new();
    let mut ver_decls: Vec<WorkflowVersionDeclaration> = Vec::new();
    let every_task: Vec<WaitTarget> = tasks
        .iter()
        .map(|task| WaitTarget::Task(task.name.clone()))
        .collect();
    let every_workflow: Vec<String> = cfg
        .workflows
        .iter()
        .filter(|wf| wf.form == WorkflowForm::Graph || wf.run_limit.is_none())
        .map(|wf| wf.name.clone())
        .collect();
    for wf in cfg.workflows {
        let step_definitions = match (&wf.form, &wf.step_definitions) {
            (
                WorkflowForm::Graph | WorkflowForm::DurableFunction,
                StepDefinitionList::Only(targets),
            ) => targets.clone(),
            (WorkflowForm::Graph, StepDefinitionList::EveryOtherDefinition) => {
                let mut every = every_task.clone();
                if wf.run_limit.is_none() {
                    let mut seen = std::collections::BTreeSet::new();
                    for name in &every_workflow {
                        if seen.insert(name.clone()) {
                            every.push(WaitTarget::Workflow(name.clone()));
                        }
                    }
                }
                every
            }
            (WorkflowForm::DurableFunction, StepDefinitionList::EveryOtherDefinition) => {
                let mut every = every_task.clone();
                let mut seen = std::collections::BTreeSet::new();
                for name in every_workflow.iter().filter(|name| **name != wf.name) {
                    if seen.insert(name.clone()) {
                        every.push(WaitTarget::Workflow(name.clone()));
                    }
                }
                every
            }
        };
        let version_signals: Vec<String> = wf.signals.iter().map(|s| s.name.clone()).collect();
        if let Some(&idx) = seen_wf.get(&wf.name) {
            for s in wf.signals {
                if !wf_decls[idx].signals.iter().any(|x| x.name == s.name) {
                    wf_decls[idx].signals.push(s);
                }
            }
            for p in wf.published_value_names {
                if !wf_decls[idx].published_value_names.contains(&p) {
                    wf_decls[idx].published_value_names.push(p);
                }
            }
        } else {
            seen_wf.insert(wf.name.clone(), wf_decls.len());
            wf_decls.push(WorkflowDeclaration {
                name: wf.name.clone(),
                form: wf.form,
                signals: wf.signals,
                published_value_names: wf.published_value_names,
            });
        }
        ver_decls.push(WorkflowVersionDeclaration {
            workflow_name: wf.name,
            body: match wf.form {
                WorkflowForm::Graph => WorkflowVersionBody::Graph,
                WorkflowForm::DurableFunction => WorkflowVersionBody::DurableFunction {
                    segment_limit: TEST_DURABLE_SEGMENT_STEPS,
                    observed_definitions: wf.observed_definitions,
                    sent_definitions: Vec::new(),
                },
            },
            version: wf.version,
            wake_up_queue: wf.wake_up_queue,
            wake_up_priority: wf.wake_up_priority,
            execution_mode: ExecutionMode::SharedAsync,
            run_limit: wf.run_limit,
            run_deadline: wf.run_deadline,
            run_hooks: wf.run_hooks,
            step_definitions,
            signals: version_signals,
            retention: Some(RetentionKind::Period { days: 14 }),
        });
    }

    let req = RegistrationRequest {
        worker: WorkerIdentity {
            pid: 4242,
            hostname: "graph-port-host".to_owned(),
            process_name: "graph-port-worker".to_owned(),
            capabilities: vec![1],
            death_span: TEST_DEATH_SPAN,
            settle_span: TEST_SETTLE_SPAN,
            claim_lease: TEST_CLAIM_LEASE,
            configuration: crate::broker::registries::StartedConfiguration::NoProfile,
        },
        prefetch_buffer: 0,
        retention_classes: workflow_classes_below
            .into_iter()
            .map(|kind| RetentionClassDeclaration {
                family: RetentionFamily::Workflow,
                kind,
            })
            .chain([wf_rc, task_rc])
            .collect(),
        error_codes,
        queues: registered_queues(cfg.capped_queues),
        run_limits: cfg.run_limits,
        tasks,
        workflows: wf_decls,
        workflow_versions: ver_decls,
        code_schedules: crate::CodeSchedules::NoSet,
        cluster_settings: ClusterSettingsDeclaration {
            stored_value_limit: 8_388_608,
            cluster_cap: cfg
                .cluster_cap
                .map(|(limit, stripes)| ClusterCapDeclaration {
                    limit,
                    stripes: Some(stripes),
                }),
            worker_snapshot_days: 7,
            incident_record_days: 30,
            request_record_days: 1,
            batches_at_once: 4,
            lock_entries_for_other_apps: crate::core::defaults::DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
        },
    };
    (req, wf_rc, task_rc)
}

/// The most wake-ups of one drive. Engine tuning of the tests: far above the
/// wake-ups of the largest test graph, and passed within a minute.
const MOST_WAKE_UPS_OF_A_DRIVE: usize = 2_000;

impl GraphTestHarness {
    /// Delivers `command` to the run `run` as a wake-up of its parent does. The
    /// delivery takes one fact from the parent: the leaf, which holds a whole tree of
    /// runs.
    pub(crate) async fn deliver_from_a_parent(&self, run: Uuid, command: ChildCommand) {
        let mut cascades = ChildCascades::default();
        cascades.send(run, command);
        let run_leaf: String = self
            .db
            .client()
            .query_one(
                "SELECT horsies.horsies_workflow_fact_leaf_name('horsies_workflow_runs', $1, $2)",
                &[&self.workflow_class_id, &run],
            )
            .await
            .expect("the leaf of the run")
            .get(0);
        let deadline = self.pool.worker_parent_work_deadline();
        let mut connection = checkout_batch(&self.pool, &READ_ENGINE_CLOCK, deadline)
            .await
            .expect("a connection");
        let parent = ParentRun {
            run: WorkflowRunLocation {
                workflow_run_id: run,
                retention_class_id: self.workflow_class_id,
            },
            run_leaf: &run_leaf,
        };
        deliver_child_cascades(
            &self.pool,
            &mut connection,
            StatementLog::Off,
            parent,
            &cascades,
        )
        .await
        .expect("the delivery");
    }

    pub(crate) async fn new(cfg: HarnessConfig) -> Self {
        let db = database_of(&cfg).await;
        let mut reg_client = crate::test_support::connect(db.url()).await;
        let (req, wf_rc, task_rc) = registration_request(cfg);
        let ids = register_worker(&mut reg_client, &req)
            .await
            .expect("register_worker failed");
        let workflow_class_id = *ids
            .retention_classes
            .get(&wf_rc)
            .expect("workflow retention class missing");
        let task_class_id = *ids
            .retention_classes
            .get(&task_rc)
            .expect("task retention class missing");

        let pool = Arc::new(core_pool_for_test_url(db.url()));
        // It finds the partitions of the prepared database, and makes those that miss.
        ensure_partition_coverage(&pool, StatementLog::Off, &CoverageOptions::default())
            .await
            .expect("ensure_partition_coverage failed");

        let mut task_handlers: HashMap<String, TaskHandlerFn> = HashMap::new();
        // Default handler for `t.echo`: echoes plain JSON input back unchanged.
        task_handlers.insert(
            "t.echo".to_owned(),
            Arc::new(|ctx: &TaskExecContext| {
                if ctx.raw_input.first().copied() == Some(CODEC_HEADER_PLAIN) {
                    TaskHandlerOutcome::Completed(ctx.raw_input[1..].to_vec())
                } else {
                    TaskHandlerOutcome::Completed(b"\"opaque\"".to_vec())
                }
            }),
        );

        Self {
            db,
            pool,
            ids,
            workflow_class_id,
            task_class_id,
            builders: GraphBuilderRegistry::new(),
            task_handlers,
            wake_up_options: GraphWakeUpOptions::default(),
        }
    }

    /// The name of the leaf of `horsies_workflow_runs` that holds the row of
    /// `run`, read from the row. The leaves of the other tables of the run
    /// differ from it only in the name of their table.
    pub(crate) async fn run_leaf_of(&self, run: Uuid) -> String {
        self.db
            .client()
            .query_one(
                "SELECT c.relname::text FROM horsies.horsies_workflow_runs r \
                 JOIN pg_class c ON c.oid = r.tableoid WHERE r.id = $1",
                &[&run],
            )
            .await
            .expect("the leaf of the run")
            .get(0)
    }

    /// Registers one more worker with the definitions of `cfg` on this
    /// harness's database.
    pub(crate) async fn register(
        &self,
        cfg: HarnessConfig,
    ) -> Result<RegisteredIds, RegistrationError> {
        let mut client = crate::test_support::connect(self.db.url()).await;
        let (req, _, _) = registration_request(cfg);
        register_worker(&mut client, &req).await
    }

    pub(crate) async fn default_harness() -> Self {
        Self::new(HarnessConfig::default()).await
    }

    pub(crate) fn register_builder<F>(&mut self, workflow_name: &str, version: i16, f: F)
    where
        F: Fn(&GraphBuildContext) -> Result<GraphBlueprint, GraphBuildUserError>
            + Send
            + Sync
            + 'static,
    {
        self.builders
            .register(workflow_name, version, Arc::new(FnGraphBuilder(f)));
    }

    pub(crate) fn on_task<F>(&mut self, task_name: &str, f: F)
    where
        F: Fn(&TaskExecContext) -> TaskHandlerOutcome + Send + Sync + 'static,
    {
        self.task_handlers.insert(task_name.to_owned(), Arc::new(f));
    }

    pub(crate) fn default_queue_id(&self) -> i16 {
        *self.ids.queues.get("default").expect("default queue")
    }

    pub(crate) fn all_wake_up_routes(&self) -> Vec<WakeUpClaimRouteInput> {
        let mut out = Vec::new();
        for (&(queue_id, workflow_version_id, execution_mode), &route_id) in
            &self.ids.wake_up_routes
        {
            out.push(WakeUpClaimRouteInput {
                route_id,
                workflow_version_id,
                queue_id,
                queue_priority: 50,
                execution_mode,
            });
        }
        out.sort_by_key(|r| r.route_id);
        out
    }

    pub(crate) fn all_attempt_routes(&self) -> Vec<ClaimRouteInput> {
        let mut out = Vec::new();
        for (&(queue_id, execution_mode), &route_id) in &self.ids.attempt_routes {
            out.push(ClaimRouteInput {
                route_id,
                queue_id,
                queue_priority: 50,
                execution_mode,
            });
        }
        out.sort_by_key(|r| r.route_id);
        out
    }

    pub(crate) fn start_graph<'a>(
        &'a self,
        workflow_name: &'a str,
        version: i16,
        plain_input: &'a [u8],
    ) -> Pin<Box<impl Future<Output = Uuid> + 'a>> {
        Box::pin(self.start_graph_unboxed(workflow_name, version, plain_input))
    }

    async fn start_graph_unboxed(
        &self,
        workflow_name: &str,
        version: i16,
        plain_input: &[u8],
    ) -> Uuid {
        self.start_graph_with_codec(workflow_name, version, plain_input, None)
            .await
    }

    pub(crate) fn start_graph_with_codec<'a>(
        &'a self,
        workflow_name: &'a str,
        version: i16,
        plain_input: &'a [u8],
        codec: Option<&'a dyn ValueCodec>,
    ) -> Pin<Box<impl Future<Output = Uuid> + 'a>> {
        Box::pin(self.start_graph_with_codec_unboxed(workflow_name, version, plain_input, codec))
    }

    async fn start_graph_with_codec_unboxed(
        &self,
        workflow_name: &str,
        version: i16,
        plain_input: &[u8],
        codec: Option<&dyn ValueCodec>,
    ) -> Uuid {
        let item = WorkflowStartItem::new(
            workflow_name,
            Some(version),
            self.workflow_class_id,
            plain_input.to_vec(),
        );
        let cfg = PrepareWorkflowStartConfig {
            codec,
            ..PrepareWorkflowStartConfig::default()
        };
        let prepared = prepare_workflow_start(&item, &cfg).expect("prepare_workflow_start");
        match start_workflow(
            &self.pool,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prepared,
            StartMode::Fresh,
        )
        .await
        .expect("start_workflow")
        .item
        {
            StartWorkflowItemOutcome::Started {
                workflow_run_id, ..
            } => workflow_run_id,
            other => panic!("expected Started workflow, got {other:?}"),
        }
    }

    /// Claims, begins, and executes at most one pending graph wake-up.
    pub(crate) fn pump_one_wake_up<'a>(
        &'a self,
        codec: Option<&'a dyn ValueCodec>,
    ) -> Pin<Box<impl Future<Output = Option<(Uuid, GraphWakeUpOutcome)>> + 'a>> {
        Box::pin(self.pump_one_wake_up_unboxed(codec))
    }

    async fn pump_one_wake_up_unboxed(
        &self,
        codec: Option<&dyn ValueCodec>,
    ) -> Option<(Uuid, GraphWakeUpOutcome)> {
        self.pump_one_wake_up_under(codec, None).await
    }

    /// Claims and begins the next due wake-up of a run of `workflow` (any of
    /// its versions); panics when none is due or the begin runs no wake-up.
    pub(crate) fn begin_next_wake_up_of<'a>(
        &'a self,
        workflow: &'a str,
    ) -> Pin<Box<impl Future<Output = BegunWakeUp> + 'a>> {
        Box::pin(self.begin_next_wake_up_of_unboxed(workflow))
    }

    async fn begin_next_wake_up_of_unboxed(&self, workflow: &str) -> BegunWakeUp {
        let versions: Vec<i32> = self
            .ids
            .workflow_versions
            .iter()
            .filter(|((name, _), _)| name == workflow)
            .map(|(_, id)| *id)
            .collect();
        let routes = self
            .all_wake_up_routes()
            .into_iter()
            .filter(|route| versions.contains(&route.workflow_version_id))
            .collect();
        let claim_req = ClaimWakeUpsRequest {
            worker_id: self.ids.worker_id,
            routes,
            limit: crate::broker::claims::ClaimLimit::from_constant(1),
            runs_held_by_worker: Vec::new(),
        };
        let entry = claim_wake_ups(&self.pool, StatementLog::Off, &claim_req)
            .await
            .expect("claim_wake_ups")
            .claimed
            .into_iter()
            .next()
            .unwrap_or_else(|| panic!("no wake-up of {workflow} is due"));
        let begin_req = BeginWakeUpRequest {
            workflow_run_id: entry.workflow_run_id,
            retention_class_id: entry.retention_class_id,
            worker_id: self.ids.worker_id,
            claim_generation: entry.claim_generation,
            served_version_ids: None,
            crash_limit: None,
        };
        match begin_wake_up(&self.pool, StatementLog::Off, &begin_req)
            .await
            .expect("begin_wake_up")
        {
            BeginWakeUpOutcome::Begun(begun) | BeginWakeUpOutcome::AlreadyBegun(begun) => begun,
            other @ (BeginWakeUpOutcome::EndedOwedE2 { .. }
            | BeginWakeUpOutcome::StoppedNoWakeUp { .. }
            | BeginWakeUpOutcome::QuarantinedAtCrashLimit { .. }
            | BeginWakeUpOutcome::ReleasedToVersionRoute { .. }
            | BeginWakeUpOutcome::LostClaim
            | BeginWakeUpOutcome::RunAbsent
            | BeginWakeUpOutcome::Defect) => panic!("unexpected begin {other:?}"),
        }
    }

    /// Runs the next due wake-up of a durable function run of `workflow` with
    /// `body` as its code.
    pub(crate) async fn durable_turn_of<F>(&self, workflow: &str, body: F) -> DurableWakeUpReport
    where
        F: for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> + Send,
    {
        let begun = self.begin_next_wake_up_of(workflow).await;
        run_durable_wake_up(
            Arc::clone(&self.pool),
            StatementLog::Off,
            &begun,
            &DurableRunOptions::for_test_url(self.db.url()),
            body,
        )
        .await
        .expect("durable wake-up")
    }

    /// Runs the wake-up `begun` of a durable function until its code recorded
    /// two values, and drops it there, as the death of its process does: the
    /// two steps are committed, and nothing writes the end of the wake-up.
    pub(crate) async fn record_two_values_and_die(&self, begun: &BegunWakeUp) {
        let (recorded, both) = tokio::sync::oneshot::channel::<()>();
        let options = DurableRunOptions::for_test_url(self.db.url());
        let turn = run_durable_wake_up(
            Arc::clone(&self.pool),
            StatementLog::Off,
            begun,
            &options,
            move |ctx| {
                Box::pin(async move {
                    let _one = ctx.record(|| b"1".to_vec()).await?;
                    let _two = ctx.record(|| b"2".to_vec()).await?;
                    recorded.send(()).expect("the harness waits for the values");
                    std::future::pending::<()>().await;
                    Ok(DurableBodyResult::Yield)
                })
            },
        );
        tokio::select! {
            ended = turn => panic!("the code waits for ever, and the wake-up ended: {ended:?}"),
            seen = both => seen.expect("the code recorded two values"),
        }
    }

    /// Claims the one due wake-up and begins it under `crash_limit`; `None`
    /// when no wake-up is due.
    pub(crate) fn claim_and_begin_wake_up<'a>(
        &'a self,
        crash_limit: Option<i16>,
    ) -> Pin<Box<impl Future<Output = Option<BeginWakeUpOutcome>> + 'a>> {
        Box::pin(self.claim_and_begin_wake_up_unboxed(crash_limit))
    }

    async fn claim_and_begin_wake_up_unboxed(
        &self,
        crash_limit: Option<i16>,
    ) -> Option<BeginWakeUpOutcome> {
        let claim_req = ClaimWakeUpsRequest {
            worker_id: self.ids.worker_id,
            routes: self.all_wake_up_routes(),
            limit: crate::broker::claims::ClaimLimit::from_constant(1),
            runs_held_by_worker: Vec::new(),
        };
        let claimed = claim_wake_ups(&self.pool, StatementLog::Off, &claim_req)
            .await
            .expect("claim_wake_ups");
        let entry = claimed.claimed.into_iter().next()?;
        let begin_req = BeginWakeUpRequest {
            workflow_run_id: entry.workflow_run_id,
            retention_class_id: entry.retention_class_id,
            worker_id: self.ids.worker_id,
            claim_generation: entry.claim_generation,
            served_version_ids: None,
            crash_limit,
        };
        Some(
            begin_wake_up(&self.pool, StatementLog::Off, &begin_req)
                .await
                .expect("begin_wake_up"),
        )
    }

    /// As [`Self::pump_one_wake_up`], with the begin under `crash_limit`.
    pub(crate) fn pump_one_wake_up_under<'a>(
        &'a self,
        codec: Option<&'a dyn ValueCodec>,
        crash_limit: Option<i16>,
    ) -> Pin<Box<impl Future<Output = Option<(Uuid, GraphWakeUpOutcome)>> + 'a>> {
        Box::pin(self.pump_one_wake_up_under_unboxed(codec, crash_limit))
    }

    async fn pump_one_wake_up_under_unboxed(
        &self,
        codec: Option<&dyn ValueCodec>,
        crash_limit: Option<i16>,
    ) -> Option<(Uuid, GraphWakeUpOutcome)> {
        let claim_req = ClaimWakeUpsRequest {
            worker_id: self.ids.worker_id,
            routes: self.all_wake_up_routes(),
            limit: crate::broker::claims::ClaimLimit::from_constant(1),
            runs_held_by_worker: Vec::new(),
        };
        let claimed = claim_wake_ups(&self.pool, StatementLog::Off, &claim_req)
            .await
            .expect("claim_wake_ups");
        let entry = claimed.claimed.into_iter().next()?;
        let begin_req = BeginWakeUpRequest {
            workflow_run_id: entry.workflow_run_id,
            retention_class_id: entry.retention_class_id,
            worker_id: self.ids.worker_id,
            claim_generation: entry.claim_generation,
            served_version_ids: None,
            crash_limit,
        };
        let begun = match begin_wake_up(&self.pool, StatementLog::Off, &begin_req)
            .await
            .expect("begin_wake_up")
        {
            BeginWakeUpOutcome::Begun(b) | BeginWakeUpOutcome::AlreadyBegun(b) => b,
            other => panic!("unexpected begin_wake_up outcome: {other:?}"),
        };
        // Boxed: the future of a wake-up is large, and a debug build keeps a stack slot
        // for it in this frame.
        let outcome = Box::pin(execute_graph_wake_up(
            &self.pool,
            StatementLog::Off,
            codec,
            &begun,
            &self.builders,
            self.wake_up_options.clone(),
            None,
        ))
        .await
        .expect("execute_graph_wake_up");
        Some((entry.workflow_run_id, outcome))
    }

    /// Claims and begins one task attempt without finishing it yet.
    pub(crate) fn claim_and_begin_one_task<'a>(
        &'a self,
    ) -> Pin<Box<impl Future<Output = Option<RunningTestAttempt>> + 'a>> {
        Box::pin(self.claim_and_begin_one_task_unboxed())
    }

    async fn claim_and_begin_one_task_unboxed(&self) -> Option<RunningTestAttempt> {
        let req = ClaimAttemptsRequest {
            worker_id: self.ids.worker_id,
            routes: self.all_attempt_routes(),
            limit: crate::broker::claims::ClaimLimit::from_constant(1),
            lease: Duration::from_secs(60),
            skipped_task_name_ids: SkippedTaskNameIds::none(),
            runs_held_by_worker: Vec::new(),
        };
        let claimed = claim_attempts(&self.pool, StatementLog::Off, &req)
            .await
            .expect("claim_attempts");
        let attempt = claimed.claimed.into_iter().next()?;

        let input_res = read_task_run_inputs(
            &self.pool,
            StatementLog::Off,
            &[TaskRunInputKey::of_claimed(&attempt)],
        )
        .await
        .expect("read_task_run_inputs");
        let input_row = input_res
            .found
            .get(&attempt.task_run_id)
            .expect("claimed attempt missing horsies_task_runs row");

        let begin_item = BeginAttemptItem::from_claimed(&attempt, input_row.deadline_scope);
        let begin_res = begin_attempt_batch(
            &self.pool,
            StatementLog::Off,
            self.ids.worker_id,
            &[begin_item],
            NoticeDrain::LeaveInOutbox,
        )
        .await
        .expect("begin_attempt_batch");
        match begin_res.outcomes.get(&attempt.task_run_id) {
            Some(BeginAttemptOutcome::Begun { .. }) => {}
            other => panic!("unexpected begin_attempt_batch outcome: {other:?}"),
        }

        let ctx = TaskExecContext {
            task_run_id: attempt.task_run_id,
            task_name: attempt.task_name.clone(),
            workflow_run_id: attempt.workflow_run_id,
            tree_root: input_row.tree_root,
            attempt: attempt.attempt,
            raw_input: input_row.input.clone(),
        };
        Some(RunningTestAttempt {
            claimed: attempt,
            ctx,
        })
    }

    /// Finishes an already-begun running attempt through `end_task_run_batch`.
    pub(crate) fn finish_running_attempt<'a>(
        &'a self,
        running: &'a RunningTestAttempt,
        outcome: TaskHandlerOutcome,
        codec: Option<&'a dyn ValueCodec>,
    ) -> Pin<Box<impl Future<Output = ()> + 'a>> {
        Box::pin(self.finish_running_attempt_unboxed(running, outcome, codec))
    }

    async fn finish_running_attempt_unboxed(
        &self,
        running: &RunningTestAttempt,
        outcome: TaskHandlerOutcome,
        codec: Option<&dyn ValueCodec>,
    ) {
        let fence = AttemptFence {
            task_run_id: running.claimed.task_run_id,
            claim_generation: running.claimed.claim_generation,
            worker_id: self.ids.worker_id,
            attempt: running.claimed.attempt,
        };
        let kind = match outcome {
            TaskHandlerOutcome::Completed(bytes) => EndTaskRunKind::Completed {
                result: Some(crate::core::value_codec::PlainStoredValue::of_plain(&bytes)),
            },
            TaskHandlerOutcome::Failed {
                code,
                message,
                data,
                retry_delay,
            } => EndTaskRunKind::Failed {
                error_code: code,
                error_message: message,
                error_data: data,
                retry: retry_delay.map(|delay| EndTaskRunRetry {
                    delay,
                    retry_route_id: None,
                    next_suspect_count: None,
                }),
            },
            TaskHandlerOutcome::LeaveRunning => return,
        };
        let item = EndTaskRunItem {
            task_run_id: running.claimed.task_run_id,
            retention_class_id: running.claimed.retention_class_id,
            ended_by: AttemptEndedBy::Worker,
            fence: Some(fence),
            seat_end: Some(SeatEndCode::BodyEnded),
            exit_facts: None,
            key: crate::broker::terminalization::RunKey::NoKey,
            codec_root: Some(running.ctx.tree_root),
            kind,
        };
        end_task_run_batch(
            &self.pool,
            StatementLog::Off,
            codec,
            &[item],
            EndBatchOptions::default(),
            None,
        )
        .await
        .expect("end_task_run_batch");
    }

    /// Alternates wake-ups and task executions until neither has work ready.
    ///
    /// # Panics
    ///
    /// When the runs take more than [`MOST_WAKE_UPS_OF_A_DRIVE`] wake-ups: a run is
    /// due again at once each time.
    pub(crate) fn drive_until_quiescent<'a>(
        &'a self,
        codec: Option<&'a dyn ValueCodec>,
        max_iterations: usize,
    ) -> Pin<Box<impl Future<Output = DriveReport> + 'a>> {
        Box::pin(self.drive_until_quiescent_unboxed(codec, max_iterations))
    }

    async fn drive_until_quiescent_unboxed(
        &self,
        codec: Option<&dyn ValueCodec>,
        max_iterations: usize,
    ) -> DriveReport {
        let mut report = DriveReport::default();
        for _ in 0..max_iterations {
            let mut progressed = false;

            while let Some((run_id, outcome)) = self.pump_one_wake_up(codec).await {
                report.wake_ups_executed += 1;
                assert!(
                    report.wake_ups_executed <= MOST_WAKE_UPS_OF_A_DRIVE,
                    "run {run_id} never rests; its last wake-up ended {outcome:?}"
                );
                report.wake_up_outcomes.push((run_id, outcome));
                progressed = true;
            }

            while let Some(running) = self.claim_and_begin_one_task().await {
                report.tasks_executed += 1;
                progressed = true;
                let handler = self
                    .task_handlers
                    .get(&running.ctx.task_name)
                    .cloned()
                    .unwrap_or_else(|| {
                        Arc::new(|ctx: &TaskExecContext| {
                            if ctx.raw_input.first().copied() == Some(CODEC_HEADER_PLAIN) {
                                TaskHandlerOutcome::Completed(ctx.raw_input[1..].to_vec())
                            } else {
                                TaskHandlerOutcome::Completed(b"null".to_vec())
                            }
                        })
                    });
                let outcome = handler(&running.ctx);
                if matches!(outcome, TaskHandlerOutcome::LeaveRunning) {
                    report.running_attempts.push(running);
                } else {
                    self.finish_running_attempt(&running, outcome, codec).await;
                }
            }

            if !progressed {
                break;
            }
        }
        report
    }

    pub(crate) fn read_run<'a>(
        &'a self,
        run_id: Uuid,
        codec: Option<&'a dyn ValueCodec>,
    ) -> Pin<Box<impl Future<Output = WorkflowRunDetail> + 'a>> {
        Box::pin(self.read_run_unboxed(run_id, codec))
    }

    async fn read_run_unboxed(
        &self,
        run_id: Uuid,
        codec: Option<&dyn ValueCodec>,
    ) -> WorkflowRunDetail {
        match read_workflow_run(
            &self.pool,
            StatementLog::Off,
            run_id,
            Some(self.workflow_class_id),
            codec,
        )
        .await
        .expect("read_workflow_run")
        {
            WorkflowReadOutcome::Found(detail) => detail,
            other => panic!("expected Found workflow run {run_id}, got {other:?}"),
        }
    }

    pub(crate) fn read_step<'a>(
        &'a self,
        run_id: Uuid,
        selector: &'a StepSelector,
        codec: Option<&'a dyn ValueCodec>,
    ) -> Pin<Box<impl Future<Output = WorkflowStepReadOutcome> + 'a>> {
        Box::pin(self.read_step_unboxed(run_id, selector, codec))
    }

    async fn read_step_unboxed(
        &self,
        run_id: Uuid,
        selector: &StepSelector,
        codec: Option<&dyn ValueCodec>,
    ) -> WorkflowStepReadOutcome {
        read_workflow_step(
            &self.pool,
            StatementLog::Off,
            run_id,
            selector,
            Some(self.workflow_class_id),
            codec,
        )
        .await
        .expect("read_workflow_step")
    }

    pub(crate) async fn read_steps(
        &self,
        run_id: Uuid,
        codec: Option<&dyn ValueCodec>,
    ) -> WorkflowStepsReadOutcome {
        read_workflow_steps(
            &self.pool,
            StatementLog::Off,
            run_id,
            Some(self.workflow_class_id),
            codec,
        )
        .await
        .expect("read_workflow_steps")
    }

    pub(crate) async fn read_shape(&self, run_id: Uuid) -> GraphShapeReadOutcome {
        read_graph_shape(
            &self.pool,
            StatementLog::Off,
            run_id,
            Some(self.workflow_class_id),
        )
        .await
        .expect("read_graph_shape")
    }

    pub(crate) fn read_events<'a>(
        &'a self,
        run_id: Uuid,
    ) -> Pin<Box<impl Future<Output = Vec<WorkflowRunEventRecord>> + 'a>> {
        Box::pin(self.read_events_unboxed(run_id))
    }

    async fn read_events_unboxed(&self, run_id: Uuid) -> Vec<WorkflowRunEventRecord> {
        match read_workflow_run_events(
            &self.pool,
            StatementLog::Off,
            run_id,
            Some(self.workflow_class_id),
        )
        .await
        .expect("read_workflow_run_events")
        {
            WorkflowReadOutcome::Found(ev) => ev,
            other => panic!("expected Found events for {run_id}, got {other:?}"),
        }
    }

    /// Runs one operator command on a run of the workflow class, with a fresh
    /// command id.
    pub(crate) fn command<'a>(
        &'a self,
        run_id: Uuid,
        action: WorkflowRunCommandAction,
    ) -> Pin<Box<impl Future<Output = Result<CommandAnswer, CommandError>> + 'a>> {
        Box::pin(self.command_unboxed(run_id, action))
    }

    async fn command_unboxed(
        &self,
        run_id: Uuid,
        action: WorkflowRunCommandAction,
    ) -> Result<CommandAnswer, CommandError> {
        let command = WorkflowRunCommand {
            target: crate::broker::workflow_reads::WorkflowRunLocation {
                workflow_run_id: run_id,
                retention_class_id: self.workflow_class_id,
            },
            command_id: crate::core::history::identity::uuid7::mint_workflow_id()
                .expect("command id"),
            operator_reason: "operator test".to_owned(),
            issuer: CommandIssuer::Operator,
            action,
        };
        // Boxed: the future of a command is large, and a debug build keeps a stack slot
        // for it in this frame.
        Box::pin(run_workflow_run_command(
            &self.pool,
            StatementLog::Off,
            None,
            &command,
        ))
        .await
    }

    /// Runs one operator command that must apply.
    pub(crate) fn command_applies<'a>(
        &'a self,
        run_id: Uuid,
        action: WorkflowRunCommandAction,
    ) -> Pin<Box<impl Future<Output = ()> + 'a>> {
        Box::pin(self.command_applies_unboxed(run_id, action))
    }

    async fn command_applies_unboxed(&self, run_id: Uuid, action: WorkflowRunCommandAction) {
        match self.command(run_id, action).await {
            Ok(CommandAnswer::Applied { .. }) => {}
            other => panic!("command {action:?} on run {run_id}: expected Applied, got {other:?}"),
        }
    }

    pub(crate) async fn teardown(self) {
        self.pool.close();
        self.db.drop().await;
    }

    /// Installs the test clock: `horsies_now()` becomes the server clock
    /// plus an offset that [`Self::advance_clock`] moves forward. Call it
    /// before the run starts.
    pub(crate) async fn install_test_clock(&self) {
        self.db
            .client()
            .batch_execute(crate::test_support::task_send_fixture::INSTALL_TEST_CLOCK_SQL)
            .await
            .expect("install the test clock");
    }

    /// Moves the test clock forward by `seconds`.
    pub(crate) async fn advance_clock(&self, seconds: i64) {
        self.db
            .client()
            .query_one(
                "SELECT horsies.horsies_test_clock_advance(make_interval(secs => $1::float8))",
                &[&(seconds as f64)],
            )
            .await
            .expect("advance the test clock");
    }

    /// Whether the wake-up entry of `run` waits for the due time of its open
    /// wait at `step_seq`: the suspend armed the entry at its least timer.
    pub(crate) async fn wake_up_waits_for_open_wait(&self, run: Uuid, step_seq: i32) -> bool {
        self.db
            .client()
            .query_one(
                "SELECT q.state = 1 AND q.due_at = w.due_at \
                 FROM horsies.horsies_wake_up_queue q \
                 JOIN horsies.horsies_workflow_run_open_waits w ON w.workflow_run_id = q.workflow_run_id \
                 WHERE q.workflow_run_id = $1 AND w.step_seq = $2",
                &[&run, &step_seq],
            )
            .await
            .expect("read the wake-up entry and the open wait")
            .get(0)
    }
}

/// Encodes plain JSON bytes with the `0x00` plain framing header for static step input.
pub(crate) fn plain_stored(json_bytes: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(1 + json_bytes.len());
    out.push(CODEC_HEADER_PLAIN);
    out.extend_from_slice(json_bytes);
    out
}
