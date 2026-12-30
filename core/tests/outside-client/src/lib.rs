//! An app built from outside `perennial-core`, through its public paths only.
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

use perennial_core::check::{
    DeclaredCancelGrace, DeclaredClusterCap, DeclaredClusterSettings, DeclaredDefinitions,
    DeclaredOnStopRequest, DeclaredOutputLimit, DeclaredQueue, DeclaredQueueCap, DeclaredRetention,
    DeclaredRetentionClass, DeclaredRunDeadline, DeclaredStoredValueLimit, DeclaredTask,
    DeclaredTaskPlacement, DeclaredTaskRetry, DeclaredVersionBody, DeclaredWorkflow,
    DeclaredWorkflowVersion,
};
use perennial_core::client::{
    ChildLaunchSettings, ClientConfigData, DatabaseSettings, IsolatedProcessesSettings, LogFormat,
    MetricsEndpoint, OtlpEndpoint, PreloadSettings, RecycleSettings, SchedulerSettings,
    SendsAndStarts, TelemetrySettings, WorkerChoice, WorkerSettings, WorkflowPolicySettings,
};
use perennial_core::definitions::{ExecutionMode, RetentionFamily, WaitTarget, WorkflowForm};
use perennial_core::host::{
    AppCode, AppCodeParts, AppCodec, AsyncTaskFn, BodyScopeSource, ChildApp, ChildCommand,
    ChildHostFacts, ChildLogSetup, ChildStartHook, CodeRegistrationRefused, DatabaseStepBody,
    DatabaseStepBodyError, DatabaseStepCall, DatabaseStepConfig, DatabaseStepFuture,
    DatabaseStepTx, DurableBody, DurableBodyFuture, DurableBodyResult, DurableContextHandle,
    DurableStepOutcome, DurableTaskRequest, EventHandlerSet, EventLoopWatch, GraphBlueprint,
    GraphBuildContext, GraphBuildUserError, GraphEdge, GraphEndRule, GraphNodeSpec,
    GraphTaskNodeSpec, HandlerChildApp, HandlerSpanSource, HostCoreWatch, RawTaskResult,
    RegisteredTask, ResultBlocks, ServedApp, TaskMetadata, TaskRegistrationRefused, TaskRegistry,
    WorkflowCode, WorkflowCodeKey, WorkflowDefinitionError, WorkflowVersionNumber,
};
use perennial_core::manifest::core_database_url;
use perennial_core::operations::caller::task_send::{CallerSendAnswer, SendTaskInCaller};
use perennial_core::operations::caller::CallerSendOutcome;
use perennial_core::operations::sends::task_send::SendItemOutcome;
use perennial_core::operations::wire::families::caller::database::CallerDatabaseWire;
use perennial_core::operations::wire::families::caller::InCaller;
use perennial_core::operations::wire::families::sends::requests::{
    SendTaskRequest, TaskItem, TaskTarget,
};
use perennial_core::operations::wire::families::sends::values::{
    DueWire, RetentionWire, TaskSendDue,
};
use perennial_core::operations::wire::scalars::{Int, SmallInt, UserJson};
use perennial_core::process_exit::ProcessExit;
use perennial_core::refusal::{RegisteredName, RegisteredNameRefused};
use perennial_core::worker_manifest::{ChildProgram, WorkerLogLevel};

/// The task of the app: it returns its input.
pub const ECHO_TASK: &str = "outside.tasks.echo";
/// The database step task of the app: it sends [`ECHO_TASK`] inside its
/// transaction and either commits or rolls back according to its input.
pub const DB_SEND_STEP: &str = "outside.steps.db_send";
/// The durable function of the app: it runs [`ECHO_TASK`] as a step with
/// its own input and completes with the step's output.
pub const ECHO_FLOW: &str = "outside.flows.echo_step";
/// The durable function that runs [`DB_SEND_STEP`] and returns the sent task
/// run id and whether the step committed.
pub const DB_SEND_FLOW: &str = "outside.flows.db_send";
/// The payload that [`DB_SEND_STEP`] sends to [`ECHO_TASK`].
pub const DB_SEND_PAYLOAD: &str = r#"{"from":"database_step"}"#;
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
    #[error("a task body is refused: {0}")]
    TaskBody(#[from] TaskRegistrationRefused),
    #[error("a workflow body is refused: {0}")]
    WorkflowBody(#[from] CodeRegistrationRefused),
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
                | DurableStepOutcome::Cancelled { .. }
                | DurableStepOutcome::KeptRunning { .. } => DurableBodyResult::Failed {
                    error_code: STEP_FAILED.to_owned(),
                    error_message: Some(format!("the echo step ended as {outcome:?}")),
                    error_data: None,
                },
            })
        })
    })
}

/// The database step body: sends [`ECHO_TASK`] inside `tx` via
/// `DatabaseStepTx::run_caller`, then either commits (returning the sent task
/// run id as JSON) or fails with [`STEP_FAILED`] (rolling back the send while
/// carrying the minted task run id in the error message).
struct DbSendStep;

impl DatabaseStepBody for DbSendStep {
    fn run<'a, 'tx>(
        &self,
        mut tx: DatabaseStepTx<'a, 'tx>,
        input: Vec<u8>,
    ) -> DatabaseStepFuture<'a> {
        Box::pin(async move {
            let commit = serde_json::from_slice::<serde_json::Value>(&input)
                .ok()
                .and_then(|v| v.get("commit").and_then(serde_json::Value::as_bool))
                .unwrap_or(false);
            let request = InCaller {
                database: CallerDatabaseWire::Engine,
                call: SendTaskRequest {
                    task: TaskTarget {
                        name: RegisteredName::new(ECHO_TASK.to_owned())
                            .map_err(|e| DatabaseStepBodyError::Unhandled(e.to_string()))?,
                    },
                    trace: None,
                    item: TaskItem {
                        input: UserJson::new(DB_SEND_PAYLOAD.to_owned())
                            .map_err(|e| DatabaseStepBodyError::Unhandled(e.to_string()))?,
                        priority: Some(
                            Int::new(50)
                                .map_err(|e| DatabaseStepBodyError::Unhandled(e.to_string()))?,
                        ),
                        queue: None,
                        retention: Some(RetentionWire::Days(
                            SmallInt::new(RETENTION_DAYS)
                                .map_err(|e| DatabaseStepBodyError::Unhandled(e.to_string()))?,
                        )),
                        due: DueWire(TaskSendDue::Immediate),
                        deadline: None,
                        key: None,
                        run_limit: None,
                        sent_at: None,
                        run: None,
                    },
                },
            };
            let answer = tx
                .run_caller::<SendTaskInCaller>(request)
                .await
                .map_err(|r| DatabaseStepBodyError::Unhandled(format!("{r:?}")))?;
            let CallerSendAnswer::Engine(CallerSendOutcome::Written {
                outcome: SendItemOutcome::Sent { task_run_id, .. },
                ..
            }) = answer
            else {
                return Err(DatabaseStepBodyError::Unhandled(format!(
                    "unexpected caller send answer: {answer:?}"
                )));
            };
            let id_text = task_run_id.to_string();
            match commit {
                true => Ok(format!("\"{id_text}\"").into_bytes()),
                false => Err(DatabaseStepBodyError::Declared {
                    error_code: STEP_FAILED.to_owned(),
                    error_message: Some(id_text),
                    error_data: None,
                }),
            }
        })
    }
}

fn db_send_step() -> Arc<dyn DatabaseStepBody> {
    Arc::new(DbSendStep)
}

/// Durable function running [`DB_SEND_STEP`] and completing with
/// `{"committed": bool, "task_run_id": "..."}` so the caller can check whether
/// the sent task committed or rolled back.
fn db_send_flow() -> Arc<dyn DurableBody> {
    Arc::new(|ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            let input = ctx.facts().input.clone();
            let outcome = ctx
                .run_database_step(DatabaseStepCall {
                    task_name: DB_SEND_STEP.to_owned(),
                    plain_input: input.into(),
                    config: DatabaseStepConfig::default(),
                    end_hooks: Vec::new(),
                })
                .await?;
            match outcome {
                DurableStepOutcome::Succeeded(output) => {
                    let id: String = serde_json::from_slice(&output).unwrap_or_default();
                    let body = serde_json::json!({ "committed": true, "task_run_id": id });
                    Ok(DurableBodyResult::Completed(
                        serde_json::to_vec(&body).unwrap_or_default(),
                    ))
                }
                DurableStepOutcome::Failed { error_message, .. } => {
                    let id = error_message.unwrap_or_default();
                    let body = serde_json::json!({ "committed": false, "task_run_id": id });
                    Ok(DurableBodyResult::Completed(
                        serde_json::to_vec(&body).unwrap_or_default(),
                    ))
                }
                DurableStepOutcome::Cancelled { .. } | DurableStepOutcome::KeptRunning { .. } => {
                    Ok(DurableBodyResult::Failed {
                        error_code: STEP_FAILED.to_owned(),
                        error_message: Some(format!("the db send step ended as {outcome:?}")),
                        error_data: None,
                    })
                }
            }
        })
    })
}

/// The graph: one echo node; the run completes with its output.
fn one_echo_graph(_ctx: &GraphBuildContext) -> Result<GraphBlueprint, GraphBuildUserError> {
    Ok(GraphBlueprint {
        nodes: vec![GraphNodeSpec::task(
            1,
            "echo",
            GraphTaskNodeSpec::new(ECHO_TASK),
            Vec::new(),
        )],
        end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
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
    workflows.register_durable(version_one(ECHO_FLOW)?, echo_flow())?;
    workflows.register_durable(version_one(DB_SEND_FLOW)?, db_send_flow())?;
    workflows.register_graph(&version_one(ECHO_GRAPH)?, Arc::new(one_echo_graph))?;
    let mut database_steps = BTreeMap::new();
    database_steps.insert(
        RegisteredName::new(DB_SEND_STEP.to_owned())?,
        db_send_step(),
    );
    Ok(AppCodeParts {
        tasks,
        database_steps,
        workflows,
        value_types: BTreeMap::new(),
        child_start: ChildStartHook::NoHook,
        codec: AppCodec::PlainValues,
    })
}

/// The timeout of the echo task: one minute, in microseconds.
const ECHO_TIMEOUT_MICROS: i64 = 60_000_000;

/// The timeout of the database step task: ten seconds, in microseconds.
const DB_SEND_STEP_TIMEOUT_MICROS: i64 = 10_000_000;

/// Version 1 of the workflow `name` with `body`; its steps run `step_task`.
fn version_declaration(
    name: &str,
    step_task: &str,
    body: DeclaredVersionBody,
) -> DeclaredWorkflowVersion {
    DeclaredWorkflowVersion {
        workflow_name: name.to_owned(),
        version: 1.into(),
        wake_up_queue: Some(QUEUE.to_owned()),
        wake_up_priority: Some(WAKE_UP_PRIORITY.into()),
        execution_mode: ExecutionMode::Isolated,
        run_limit: None,
        retention: Some(DeclaredRetention::Days(RETENTION_DAYS.into())),
        run_deadline: DeclaredRunDeadline::NoDeadline,
        body,
        run_hooks: Vec::new(),
        step_definitions: vec![WaitTarget::Task(step_task.to_owned())],
        signals: Vec::new(),
        site: perennial_core::check::DefinitionSite::NotCaptured,
    }
}

/// The declaration of the workflow `name` of `form`.
fn workflow_declaration(name: &str, form: WorkflowForm) -> DeclaredWorkflow {
    DeclaredWorkflow {
        name: name.to_owned(),
        form,
        signals: Vec::new(),
        published_values: Vec::new(),
        site: perennial_core::check::DefinitionSite::NotCaptured,
    }
}

/// The body of a durable function version of the app.
fn durable_body() -> DeclaredVersionBody {
    DeclaredVersionBody::DurableFunction {
        segment_limit: SEGMENT_STEPS.into(),
        observed_definitions: Vec::new(),
        sent_definitions: Vec::new(),
    }
}

/// The retention class of `family` for the number of days of the app.
fn retention_class(family: RetentionFamily) -> DeclaredRetentionClass {
    DeclaredRetentionClass {
        family,
        retention: DeclaredRetention::Days(RETENTION_DAYS.into()),
        site: perennial_core::check::DefinitionSite::NotCaptured,
    }
}

/// The echo task: isolated, one minute, no retry.
fn echo_task() -> DeclaredTask {
    DeclaredTask {
        name: ECHO_TASK.to_owned(),
        placement: DeclaredTaskPlacement::Queued {
            queue_name: Some(QUEUE.to_owned()),
            execution_mode: ExecutionMode::Isolated,
            run_limit: None,
            cancel_grace: DeclaredCancelGrace::NotSet,
            on_stop_request: DeclaredOnStopRequest::NotSet,
            output_limit: DeclaredOutputLimit::NotSet,
            retention: Some(DeclaredRetention::Days(RETENTION_DAYS.into())),
        },
        timeout_micros: ECHO_TIMEOUT_MICROS.into(),
        retry: DeclaredTaskRetry::NoRetry,
        declared_error_codes: Vec::new(),
        published_values: Vec::new(),
        site: perennial_core::check::DefinitionSite::NotCaptured,
    }
}

/// The database step task: ten seconds, no retry.
fn db_send_step_task() -> DeclaredTask {
    DeclaredTask {
        name: DB_SEND_STEP.to_owned(),
        placement: DeclaredTaskPlacement::DatabaseStep,
        timeout_micros: DB_SEND_STEP_TIMEOUT_MICROS.into(),
        retry: DeclaredTaskRetry::NoRetry,
        declared_error_codes: Vec::new(),
        published_values: Vec::new(),
        site: perennial_core::check::DefinitionSite::NotCaptured,
    }
}

/// The cluster settings of the app.
fn app_cluster_settings() -> DeclaredClusterSettings {
    DeclaredClusterSettings {
        stored_value_limit: DeclaredStoredValueLimit::AtMostBytes(STORED_VALUE_LIMIT.into()),
        cluster_cap: DeclaredClusterCap::Unlimited,
        worker_snapshot_days: 7.into(),
        incident_record_days: 30.into(),
        request_record_days: 7.into(),
        batches_at_once: 4.into(),
        suspected_tasks: perennial_core::definitions::SuspectedTasks::TestAlone,
        lock_entries_for_other_apps: LOCK_ENTRIES_FOR_OTHER_APPS.into(),
        site: perennial_core::check::DefinitionSite::NotCaptured,
    }
}

/// The definitions of the app, as a client declares them: the echo task
/// (isolated, one minute, no retry), the database step task (ten seconds, no
/// retry), two durable functions and a graph.
pub fn definitions() -> DeclaredDefinitions {
    DeclaredDefinitions {
        queues: vec![DeclaredQueue {
            name: QUEUE.to_owned(),
            priority: QUEUE_PRIORITY.into(),
            cap: DeclaredQueueCap::Unlimited,
            site: perennial_core::check::DefinitionSite::NotCaptured,
        }],
        retention_classes: vec![
            retention_class(RetentionFamily::Task),
            retention_class(RetentionFamily::Workflow),
        ],
        default_retention: Some(DeclaredRetention::Days(RETENTION_DAYS.into())),
        error_codes: vec![perennial_core::check::DeclaredErrorCode {
            code: STEP_FAILED.to_owned(),
            site: perennial_core::check::DefinitionSite::NotCaptured,
        }],
        run_limits: Vec::new(),
        tasks: vec![echo_task(), db_send_step_task()],
        workflows: vec![
            workflow_declaration(ECHO_FLOW, WorkflowForm::DurableFunction),
            workflow_declaration(DB_SEND_FLOW, WorkflowForm::DurableFunction),
            workflow_declaration(ECHO_GRAPH, WorkflowForm::Graph),
        ],
        workflow_versions: vec![
            version_declaration(ECHO_FLOW, ECHO_TASK, durable_body()),
            version_declaration(DB_SEND_FLOW, DB_SEND_STEP, durable_body()),
            version_declaration(
                ECHO_GRAPH,
                ECHO_TASK,
                DeclaredVersionBody::Graph {
                    check_input_count: 1,
                },
            ),
        ],
        code_schedules: perennial_core::check::DeclaredCodeSchedules::NoSet,
        cluster_settings: app_cluster_settings(),
        site: perennial_core::check::DefinitionSite::NotCaptured,
    }
}

/// The wake-up crash limit of the workflow policy of the worker.
const WAKE_UP_CRASH_LIMIT: u32 = 5;
/// The claim priority of the queue of the app: 1 is claimed first, 100 last.
const QUEUE_PRIORITY: u32 = 100;

/// The v9 worker settings of one isolated child process of the program
/// `child`, with a workflow policy; it serves the queue of the app. The
/// core builds the worker manifest of them; this client writes no manifest
/// text.
pub fn worker_settings(child: &ChildCommand) -> WorkerSettings {
    let launch = ChildLaunchSettings {
        command: child.clone(),
        program: ChildProgram::Host,
        preload: PreloadSettings::NoPreload,
        log_level: WorkerLogLevel::Info,
    };
    WorkerSettings {
        isolated: IsolatedProcessesSettings::Processes {
            count: 1,
            recycle: RecycleSettings::NO_RECYCLE,
        },
        workflows: WorkflowPolicySettings::with_defaults(WAKE_UP_CRASH_LIMIT),
        ..WorkerSettings::with_defaults("one_isolated".to_owned(), launch)
    }
}

/// The config of a client on `url` with `worker`: the v9 defaults of the
/// database, no app database, no scheduler, text logs and plain values.
pub fn client_config(url: &str, worker: WorkerChoice) -> ClientConfigData {
    ClientConfigData {
        database: DatabaseSettings::with_defaults(core_database_url(url)),
        app_databases: BTreeMap::new(),
        worker,
        scheduler: SchedulerSettings::NoScheduler,
        telemetry: TelemetrySettings {
            logs: LogFormat::Text,
            metrics: MetricsEndpoint::NoMetricsEndpoint,
            otlp_trace: OtlpEndpoint::Off,
        },
        codec: AppCodec::PlainValues,
        sends_and_starts: SendsAndStarts::Allowed,
        process_exit: ProcessExit::Standard,
        give_up_after: perennial_core::client::GiveUpAfter::default(),
        sites: perennial_core::client::ConfigSites::not_captured(),
    }
}

/// The app of the child program: the code of the app, and the facts of a
/// Rust binary (no log setup, the body spans of the worker's setting, no handler, the Rust runtime's
/// loop only, the standard exit, no host core). `served_app` is the app that the client of this program
/// serves: the child compares it with the app of its worker.
///
/// Errors: the refusal of a registration.
pub fn child_app(served_app: ServedApp) -> Result<ChildApp, OutsideAppRefused> {
    Ok(ChildApp {
        code: AppCode::new(app_code_parts()?),
        host: ChildHostFacts {
            hostname: "outside-client-child".to_owned(),
            log_setup: ChildLogSetup::NoSetup,
            lease_end_log: perennial_core::host::LeaseEndLog::TracingEvent,
            body_scope: BodyScopeSource::WorkerSetting,
            handler_child: HandlerChildApp {
                handlers: EventHandlerSet::new(),
                start_hook: ChildStartHook::NoHook,
                ended_spans: HandlerSpanSource::WorkerSetting,
            },
            event_loop: EventLoopWatch::RuntimeOnly,
            exit: ProcessExit::Standard,
            host_core: HostCoreWatch::NoHostCore,
            served_app,
        },
    })
}
