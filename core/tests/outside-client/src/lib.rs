//! An app built from outside `horsies-core`, through its public paths only.
//!
//! It defines what a client defines: a task body, a durable body and a
//! graph builder in the host code registry; the definitions of the app; the
//! codec; the config of a client with a worker; and the app of the child
//! program of that worker. `tests/life.rs` drives one complete life of a
//! client with it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use horsies_core::client::{
    AppDatabasesManifest, AppDatabasesRefused, ClientConfigData, DatabaseSettings, LogFormat,
    MetricsPort, OtlpEndpoint, SendsAndStarts, TelemetrySettings, WorkerChoice,
};
use horsies_core::definitions::{
    AppDefinitions, ClusterSettingsDeclaration, DeclaredMilliseconds, DeclaredOptionRefusal,
    DeclaredRetry, DeclaredTaskOptions, Execution, ExecutionMode, RetentionClassDeclaration,
    RetentionFamily, RetentionKind, RetryCodeScope, SegmentStepLimit, SegmentStepLimitOutOfRange,
    TaskDeclaration, TaskOptionsSpec, TaskPlacement, WaitTarget, WorkflowDeclaration, WorkflowForm,
    WorkflowRunDeadline, WorkflowVersionBody, WorkflowVersionDeclaration,
};
use horsies_core::host::{
    AppCode, AppCodeParts, AppCodec, AsyncTaskFn, BodyScope, ChildApp, ChildCommand,
    ChildHostFacts, ChildLogSetup, ChildStartHook, CodeRegistrationRefused, DurableBody,
    DurableBodyFuture, DurableBodyResult, DurableContextHandle, DurableStepOutcome,
    DurableTaskRequest, EndedSpanScope, EventHandlerSet, EventLoopWatch, GraphBlueprint,
    GraphBuildContext, GraphBuildUserError, GraphEdge, GraphEndRule, GraphNodeSpec,
    GraphTaskNodeSpec, HandlerChildApp, HostCoreWatch, RawTaskResult, RegisteredTask, ResultBlocks,
    TaskMetadata, TaskRegistrationRefused, TaskRegistry, WorkflowCode, WorkflowCodeKey,
    WorkflowDefinitionError, WorkflowVersionNumber,
};
use horsies_core::manifest::core_database_url;
use horsies_core::process_exit::ProcessExit;
use horsies_core::refusal::{RegisteredName, RegisteredNameRefused};
use horsies_core::worker_manifest::{parse_worker_manifest, SchedulerChoice, WorkerManifest};
use serde_json::{json, Value};

/// The task of the app: it returns its input.
pub const ECHO_TASK: &str = "outside.tasks.echo";
/// The durable function of the app: it runs [`ECHO_TASK`] as a step with
/// its own input and completes with the step's output.
pub const ECHO_FLOW: &str = "outside.flows.echo_step";
/// The graph of the app: one [`ECHO_TASK`] node, whose output is the
/// output of the run.
pub const ECHO_GRAPH: &str = "outside.graphs.one_echo";
/// The queue of the task and of the wake-ups.
pub const QUEUE: &str = "default";
/// The days of the retention class of each family.
pub const RETENTION_DAYS: i16 = 14;
/// The error code of a durable run whose step did not succeed.
pub const STEP_FAILED: &str = "STEP_FAILED";
/// The step limit of a segment of the durable function.
const SEGMENT_STEPS: u32 = 1_000;
/// The wake-up priority of the workflow versions.
const WAKE_UP_PRIORITY: i16 = 50;
/// The stored value limit of the cluster settings, in bytes.
const STORED_VALUE_LIMIT: i64 = 1_048_576;
/// The lock table entries that the app leaves to other apps.
const LOCK_ENTRIES_FOR_OTHER_APPS: u32 = 1_000;

/// Why the app could not be built. Each variant is the refusal of a public
/// constructor of the core.
#[derive(Debug, thiserror::Error)]
pub enum OutsideAppRefused {
    #[error("a name is refused: {0}")]
    Name(#[from] RegisteredNameRefused),
    #[error("a workflow version is refused: {0}")]
    Version(#[from] WorkflowDefinitionError),
    #[error("the segment step limit is refused: {0}")]
    SegmentLimit(#[from] SegmentStepLimitOutOfRange),
    #[error("a task body is refused: {0}")]
    TaskBody(#[from] TaskRegistrationRefused),
    #[error("a workflow body is refused: {0}")]
    WorkflowBody(#[from] CodeRegistrationRefused),
    #[error("the options of a task are refused: {0:?}")]
    TaskOptions(Vec<DeclaredOptionRefusal>),
    #[error("the app databases are refused: {0}")]
    AppDatabases(#[from] AppDatabasesRefused),
    #[error("the worker manifest is refused: {0}")]
    WorkerManifest(String),
}

/// The echo task: its output is its input.
struct Echo;

impl AsyncTaskFn for Echo {
    fn execute(&self, args: &[u8]) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        let output = args.to_vec();
        Box::pin(async move { RawTaskResult::Ok(ResultBlocks::from_vec(output)) })
    }
}

/// The durable function: one task step with the run's input, then the end.
fn echo_flow() -> Arc<dyn DurableBody> {
    Arc::new(|ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            let input = ctx.facts().input.clone();
            let outcome = ctx
                .run_step(DurableTaskRequest::new(ECHO_TASK, input))
                .await?;
            Ok(match outcome {
                DurableStepOutcome::Succeeded(output) => DurableBodyResult::Completed(output),
                DurableStepOutcome::Failed { .. }
                | DurableStepOutcome::Cancelled
                | DurableStepOutcome::Released => DurableBodyResult::Failed {
                    error_code: STEP_FAILED.to_owned(),
                    error_message: Some(format!("the echo step ended as {outcome:?}")),
                    error_data: None,
                },
            })
        })
    })
}

/// The graph: one echo node; the run completes with its output.
fn one_echo_graph(_ctx: &GraphBuildContext) -> Result<GraphBlueprint, GraphBuildUserError> {
    Ok(GraphBlueprint {
        nodes: vec![GraphNodeSpec::task(
            0,
            "echo",
            GraphTaskNodeSpec::new(ECHO_TASK),
            Vec::new(),
        )],
        end: GraphEndRule::all_of(Some(0), vec![GraphEdge::succeeded(0)]),
    })
}

/// The key of version 1 of the workflow `name`.
fn version_one(name: &str) -> Result<WorkflowCodeKey, OutsideAppRefused> {
    Ok(WorkflowCodeKey {
        name: RegisteredName::new(name.to_owned())?,
        version: WorkflowVersionNumber::new(1)?,
    })
}

/// The code of the app: the echo task, the durable function and the graph,
/// plain values and no start hook.
///
/// Errors: the refusal of a registration.
pub fn app_code_parts() -> Result<AppCodeParts, OutsideAppRefused> {
    let mut tasks = TaskRegistry::new();
    tasks.register(
        ECHO_TASK,
        RegisteredTask::Async {
            task: Arc::new(Echo),
            metadata: TaskMetadata::in_module(module_path!()),
        },
    )?;
    let mut workflows = WorkflowCode::new();
    workflows.register_durable(
        version_one(ECHO_FLOW)?,
        SegmentStepLimit::new(SEGMENT_STEPS)?,
        echo_flow(),
    )?;
    workflows.register_graph(&version_one(ECHO_GRAPH)?, Arc::new(one_echo_graph))?;
    Ok(AppCodeParts {
        tasks,
        database_steps: BTreeMap::new(),
        workflows,
        value_types: BTreeMap::new(),
        child_start: ChildStartHook::NoHook,
        codec: AppCodec::PlainValues,
    })
}

/// The stored options of the echo task: isolated, no timeout, no retry.
fn echo_options() -> Result<TaskOptionsSpec, OutsideAppRefused> {
    TaskOptionsSpec::of_declared(DeclaredTaskOptions {
        task_name: ECHO_TASK.to_owned(),
        queue: QUEUE.to_owned(),
        execution: Execution::Isolated,
        timeout_ms: DeclaredMilliseconds::NotSet,
        cancel_grace_ms: DeclaredMilliseconds::NotSet,
        retry: DeclaredRetry::NoRetry,
        retry_codes: RetryCodeScope::AnyCustomCode,
    })
    .map_err(OutsideAppRefused::TaskOptions)
}

/// Version 1 of the workflow `name` with `body`; its steps run the echo
/// task.
fn version_declaration(name: &str, body: WorkflowVersionBody) -> WorkflowVersionDeclaration {
    WorkflowVersionDeclaration {
        workflow_name: name.to_owned(),
        version: 1,
        wake_up_queue: QUEUE.to_owned(),
        wake_up_priority: WAKE_UP_PRIORITY,
        execution_mode: ExecutionMode::Isolated,
        run_limit: None,
        run_deadline: WorkflowRunDeadline::NoDeadline,
        body,
        run_hooks: Vec::new(),
        step_definitions: vec![WaitTarget::Task(ECHO_TASK.to_owned())],
        signals: Vec::new(),
    }
}

/// The declaration of the workflow `name` of `form`.
fn workflow_declaration(name: &str, form: WorkflowForm) -> WorkflowDeclaration {
    WorkflowDeclaration {
        name: name.to_owned(),
        form,
        signals: Vec::new(),
        published_value_names: Vec::new(),
    }
}

/// The definitions of the app.
///
/// Errors: the refusal of the task options or of the segment limit.
pub fn definitions() -> Result<AppDefinitions, OutsideAppRefused> {
    let retention = |family| RetentionClassDeclaration {
        family,
        kind: RetentionKind::Period {
            days: RETENTION_DAYS,
        },
    };
    Ok(AppDefinitions {
        retention_classes: vec![
            retention(RetentionFamily::Task),
            retention(RetentionFamily::Workflow),
        ],
        error_codes: vec![STEP_FAILED.to_owned()],
        run_limits: Vec::new(),
        tasks: vec![TaskDeclaration {
            name: ECHO_TASK.to_owned(),
            placement: TaskPlacement::Queued {
                queue_name: QUEUE.to_owned(),
                execution_mode: ExecutionMode::Isolated,
                run_limit: None,
            },
            options: echo_options()?,
            published_value_names: Vec::new(),
        }],
        workflows: vec![
            workflow_declaration(ECHO_FLOW, WorkflowForm::DurableFunction),
            workflow_declaration(ECHO_GRAPH, WorkflowForm::Graph),
        ],
        workflow_versions: vec![
            version_declaration(
                ECHO_FLOW,
                WorkflowVersionBody::DurableFunction {
                    segment_limit: SegmentStepLimit::new(SEGMENT_STEPS)?,
                    observed_definitions: Vec::new(),
                    sent_definitions: Vec::new(),
                },
            ),
            version_declaration(ECHO_GRAPH, WorkflowVersionBody::Graph),
        ],
        code_schedules: Vec::new(),
        cluster_settings: ClusterSettingsDeclaration {
            stored_value_limit: STORED_VALUE_LIMIT,
            cluster_cap: None,
            worker_snapshot_days: 7,
            incident_record_days: 30,
            request_record_days: 7,
            batches_at_once: 4,
            lock_entries_for_other_apps: LOCK_ENTRIES_FOR_OTHER_APPS,
        },
    })
}

/// The worker manifest document of a worker on `url` with one isolated child
/// of the program `child`.
fn worker_document(url: &str, child: &ChildCommand) -> Value {
    json!({
        "manifest_version": 1,
        "database": {
            "database_url": url,
            "session_database": {"kind": "SAME_AS_DATABASE_URL"},
            "pool_pre_ping": true,
            "worker_pool_pre_ping": false,
            "pool_timeout_seconds": 10,
            "pool_recycle": {"kind": "AFTER_SECONDS", "seconds": 1800},
            "echo": false,
            "tcp_keepalives": {"kind": "ON", "idle_seconds": 30, "interval_seconds": 10, "probes": 3},
            "tcp_user_timeout": {"kind": "AFTER", "milliseconds": 30000}
        },
        "send": {"retain_rerun_input_default": false},
        "profiles": {"one_isolated": one_isolated_child()},
        "profile": {"kind": "NAMED", "name": "one_isolated"},
        "metrics_endpoint": {"kind": "NO_METRICS_ENDPOINT"},
        "claim": {
            "queues": {"kind": "DEFAULT"},
            "prefetch_buffer": 0,
            "claim_lease": {"kind": "WORKER_DEFAULT"},
            "max_claim_renew_age_ms": 180_000,
            "cluster_wide_cap": {"kind": "NO_LIMIT"}
        },
        "recovery": {
            "beat_interval_ms": 20_000,
            "self_stop_after_ms": 120_000,
            "liveness_margin_ms": 30_000,
            "claim_lease_ms": 60_000,
            "shutdown_wait_limit_ms": 300_000,
            "wake_up_crash_limit": {"kind": "LIMIT", "limit": 5},
            "wake_up_time_limit_ms": 60_000,
            "wake_up_time_slice_ms": 10_000,
            "wake_up_linger_ms": 2_000,
            "check_interval_ms": 30_000,
            "worker_state_snapshot_interval_ms": 15_000
        },
        "retention": {
            "worker_snapshot_days": 7,
            "incident_record_days": 30,
            "request_record_days": 7,
            "retention_periods": [RETENTION_DAYS],
            "queue_retention": {},
            "partition_maintenance_interval_seconds": 900,
            "retention_sweep_interval_seconds": 300,
            "retention_delete_batch_size": 500
        },
        "payload": {
            "warn_bytes": {"kind": "BYTES", "bytes": 1_048_576},
            "reject_bytes": {"kind": "NO_LIMIT"}
        },
        "idempotency_key_horizon": 86_400_000_000_u64,
        "handlers": {"kind": "NO_HANDLERS"},
        "worker_ended_spans": "NO_SPANS",
        "child_launch": {
            "command": {
                "program": child.program.to_string_lossy(),
                "args": child.args.iter().map(|arg| arg.to_string_lossy()).collect::<Vec<_>>(),
            },
            "preload": {"kind": "NO_PRELOAD_PROGRAM"},
            "program": {"kind": "HOST"},
            "log_level": "INFO",
            "start_hook": {"kind": "NO_START_HOOK"}
        },
        "app_databases": {},
        "scheduler": {"kind": "NO_SCHEDULER"}
    })
}

/// The profile of one isolated child that runs one task at a time.
fn one_isolated_child() -> Value {
    json!({
        "isolated": {
            "kind": "CHILDREN",
            "count": 1,
            "recycle": {"after": {"kind": "NO_LIMIT"}, "above": {"kind": "NO_LIMIT"}},
            "pool": {"min_size": 0, "max_size": 1, "pre_ping": false}
        },
        "shared_async": {"kind": "NO_CHILDREN"},
        "shared_thread": {"kind": "NO_CHILDREN"},
        "pool": {"max_size": {"kind": "FROM_SEATS"}},
        "claim": {
            "per_queue_per_pass": {"kind": "TASKS", "tasks": 1},
            "claimed_per_worker": {"kind": "NO_LIMIT"}
        },
        "drain_timeout_ms": 5000,
        "preload": "NO_PRELOAD",
        "parent_cpu": "SHARED"
    })
}

/// The worker manifest of a worker on `url` whose child program is `child`.
///
/// Errors: [`OutsideAppRefused::WorkerManifest`] with the refusal of the
/// parser.
pub fn worker_manifest(
    url: &str,
    child: &ChildCommand,
) -> Result<WorkerManifest, OutsideAppRefused> {
    parse_worker_manifest(&worker_document(url, child).to_string())
        .map_err(|refused| OutsideAppRefused::WorkerManifest(refused.to_string()))
}

/// The config of a client on `url` with `worker`: the v9 defaults of the
/// database, no app database, no scheduler, text logs and plain values.
///
/// Errors: the refusal of the empty set of app databases.
pub fn client_config(
    url: &str,
    worker: WorkerChoice,
) -> Result<ClientConfigData, OutsideAppRefused> {
    Ok(ClientConfigData {
        database: DatabaseSettings::with_defaults(core_database_url(url)),
        app_databases: AppDatabasesManifest::try_from(BTreeMap::new())?,
        worker,
        scheduler: SchedulerChoice::NoScheduler,
        telemetry: TelemetrySettings {
            logs: LogFormat::Text,
            metrics: MetricsPort::Off,
            otlp_trace: OtlpEndpoint::Off,
        },
        codec: AppCodec::PlainValues,
        sends_and_starts: SendsAndStarts::Allowed,
    })
}

/// The app of the child program: the code of the app, and the facts of a
/// Rust binary (no log setup, no body span, no handler, the Rust runtime's
/// loop only, the standard exit, no host core).
///
/// Errors: the refusal of a registration.
pub fn child_app() -> Result<ChildApp, OutsideAppRefused> {
    Ok(ChildApp {
        code: AppCode::new(app_code_parts()?),
        host: ChildHostFacts {
            hostname: "outside-client-child".to_owned(),
            log_setup: ChildLogSetup::NoSetup,
            body_scope: BodyScope::NoScope,
            handler_child: HandlerChildApp {
                handlers: EventHandlerSet::new(),
                start_hook: ChildStartHook::NoHook,
                ended_spans: EndedSpanScope::NoSpans,
            },
            event_loop: EventLoopWatch::RuntimeOnly,
            exit: ProcessExit::Standard,
            host_core: HostCoreWatch::NoHostCore,
        },
    })
}
