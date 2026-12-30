//! Tests of the test runtime: the guard, the clock, the stepping, the
//! stand-in bodies, the lost reply and the lost worker, on PostgreSQL.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, PoisonError};
use std::time::Duration;

use serde_json::{json, Value};
use uuid::Uuid;

use super::*;
use crate::check::{DeclaredCancelGrace, DeclaredNumber, DeclaredTask, DeclaredTaskPlacement};
use crate::client::operation_tests::wire_sends_test_support::{
    key, run_of, task as task_json, task_item, whole, workflow_item,
};
use crate::client::operation_tests::wire_support::{answered, refused};
use perennial_core_durable::durable::database_step::DatabaseStepConfig;
use perennial_core_durable::durable::{
    DurableBodyError, DurableBodyResult, DurableChildRequest, DurableContext, DurableSleepRequest,
    DurableStepOutcome, DurableTaskRequest, InlineStepConfig,
};
use perennial_core_durable::host::{
    AppCodeParts, ContextAnswer, ContextCall, ContextReply, DatabaseStepBody, DatabaseStepCall,
    DurableBody, DurableContextHandle, InlineStepCall,
};
use perennial_core_model::catalog::WorkflowRunState;
use perennial_core_model::core::child_start::ChildStartHook;
use perennial_core_model::core::declarations::AppCodec;
use perennial_core_model::core::declarations::{
    ClusterSettingsDeclaration, EndHookDeadline, HookTargetSpec, RetentionClassDeclaration,
    RetentionFamily, RetentionKind, RunLimitDeclaration, RunLimitScope, RunLimitWhenFull,
    SignalDeclaration, TaskDeclaration, TaskOptionsSpec, TaskPlacement, WaitTarget,
    WorkflowDeclaration, WorkflowRunDeadline, WorkflowVersionBody, WorkflowVersionDeclaration,
    TEST_DURABLE_SEGMENT_STEPS,
};
use perennial_core_model::core::registry::task::TaskRegistry;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::core::task::fn_trait::{AsyncTaskFn, BlockingTaskFn, TaskMetadata};
use perennial_core_model::core::task::{RawTaskResult, RegisteredTask, ResultBlocks};
use perennial_core_operations::operations::wire::{WireCall, WireReply};
use perennial_core_store::broker::task_run_cancel::CancelScope;
use perennial_core_store::test_support::TestDatabase;
use perennial_core_store::workflow_engine::change_waiters::TaskRunLocation;
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphBuildContext, GraphBuildUserError, GraphEdge, GraphEndRule, GraphNodeSpec,
    GraphTaskNodeSpec,
};
use perennial_core_store::workflow_engine::join_tree::{GraphJoinMember, GraphJoinTree};
use std::collections::BTreeMap;

pub(super) const ECHO: &str = "t.echo";
pub(super) const BLOCKING: &str = "t.blocking";
pub(super) const FAIL_TASK: &str = "t.fail";
pub(super) const FAIL_FLOW: &str = "wf.fail";
pub(super) const APPROVAL: &str = "approval";
pub(super) const LIMIT: &str = "limit.one";
pub(super) const PUBLISHED_VALUE: &str = "progress";
pub(super) const WRITE_STEP: &str = "t.write";
pub(super) const TASK_FLOW: &str = "wf.task";
pub(super) const PARENT_FLOW: &str = "wf.parent";
pub(super) const SLEEP_FLOW: &str = "wf.sleep";
pub(super) const WRITE_FLOW: &str = "wf.write";
pub(super) const INLINE_FLOW: &str = "wf.inline";
pub(super) const FOREIGN_WRITE_FLOW: &str = "wf.foreign_write";
pub(super) const RECORDED_CALL_FLOW: &str = "wf.recorded_call";
pub(super) const STOP_FLOW: &str = "wf.stop";
pub(super) const PANIC_FLOW: &str = "wf.panic";
/// Starts a task step and breaks before it waits for it.
const PANIC_BESIDE_A_STEP_FLOW: &str = "wf.panic_beside_a_step";
pub(super) const GRAPH_FLOW: &str = "wf.graph";
pub(super) const NESTED_GRAPH_FLOW: &str = "wf.nested_graph";
pub(super) const HOOK_TASK: &str = "t.hook";
pub(super) const HOOKED_FLOW: &str = "wf.hooked";
pub(super) const HOOK_FLOW: &str = "wf.hook_body";
pub(super) const REPLAY_FLOW: &str = "wf.replay";
pub(super) const REPLAY_FLOW_TWO: &str = "wf.replay_two";
pub(super) const SEGMENT_FLOW: &str = "wf.segments";
pub(super) const FLOW_OUTPUT: &[u8] = br#"{"done":true}"#;
pub(super) const SLEEP_LENGTH: Duration = Duration::from_secs(3_600);
const STEPS: u32 = 200;

fn task(name: &str, kind: TaskKind) -> TaskDeclaration {
    let placement = match kind {
        TaskKind::Queued => TaskPlacement::Queued {
            queue_name: "default".to_owned(),
            execution_mode: ExecutionMode::SharedAsync,
            run_limit: None,
            retention: Some(RetentionKind::Period { days: 14 }),
        },
        TaskKind::DatabaseStep => TaskPlacement::DatabaseStep,
    };
    TaskDeclaration {
        name: name.to_owned(),
        placement,
        options: TaskOptionsSpec::from_encoded(b"{}".to_vec()),
        published_value_names: Vec::new(),
    }
}

/// The blocking task: it runs on a thread of the blocking pool.
fn blocking_task() -> TaskDeclaration {
    TaskDeclaration {
        placement: TaskPlacement::Queued {
            queue_name: "default".to_owned(),
            execution_mode: ExecutionMode::SharedThread,
            run_limit: None,
            retention: Some(RetentionKind::Period { days: 14 }),
        },
        ..task(BLOCKING, TaskKind::Queued)
    }
}

fn version(name: &str, form_steps: Vec<WaitTarget>) -> WorkflowVersionDeclaration {
    WorkflowVersionDeclaration {
        workflow_name: name.to_owned(),
        body: WorkflowVersionBody::DurableFunction {
            segment_limit: TEST_DURABLE_SEGMENT_STEPS,
            observed_definitions: Vec::new(),
            sent_definitions: Vec::new(),
        },
        version: 1,
        wake_up_queue: "default".to_owned(),
        wake_up_priority: 50,
        execution_mode: ExecutionMode::SharedAsync,
        run_limit: None,
        run_deadline: WorkflowRunDeadline::NoDeadline,
        run_hooks: Vec::new(),
        step_definitions: form_steps,
        signals: Vec::new(),
        retention: Some(RetentionKind::Period { days: 14 }),
    }
}

const DURABLE_FLOWS: [&str; 15] = [
    PARENT_FLOW,
    FAIL_FLOW,
    SEGMENT_FLOW,
    TASK_FLOW,
    SLEEP_FLOW,
    WRITE_FLOW,
    INLINE_FLOW,
    FOREIGN_WRITE_FLOW,
    RECORDED_CALL_FLOW,
    STOP_FLOW,
    PANIC_FLOW,
    PANIC_BESIDE_A_STEP_FLOW,
    REPLAY_FLOW,
    REPLAY_FLOW_TWO,
    HOOK_FLOW,
];

fn workflow_declaration(name: &str, form: WorkflowForm) -> WorkflowDeclaration {
    let is_sleep = name == SLEEP_FLOW;
    WorkflowDeclaration {
        name: name.to_owned(),
        form,
        signals: match is_sleep {
            true => vec![SignalDeclaration {
                name: APPROVAL.to_owned(),
                buffer_limit: 4,
                match_key_rule: perennial_core_model::core::keys::MatchKeyRule::NotTaken,
            }],
            false => Vec::new(),
        },
        published_value_names: match is_sleep {
            true => vec![PUBLISHED_VALUE.to_owned()],
            false => Vec::new(),
        },
    }
}

fn workflow_declarations() -> Vec<WorkflowDeclaration> {
    let mut workflows: Vec<_> = DURABLE_FLOWS
        .iter()
        .map(|name| workflow_declaration(name, WorkflowForm::DurableFunction))
        .collect();
    workflows.push(workflow_declaration(
        HOOKED_FLOW,
        WorkflowForm::DurableFunction,
    ));
    workflows.push(workflow_declaration(GRAPH_FLOW, WorkflowForm::Graph));
    workflows.push(workflow_declaration(NESTED_GRAPH_FLOW, WorkflowForm::Graph));
    workflows
}

fn version_declarations() -> Vec<WorkflowVersionDeclaration> {
    let every_step = vec![
        WaitTarget::Task(ECHO.to_owned()),
        WaitTarget::Task(WRITE_STEP.to_owned()),
    ];
    let mut versions: Vec<_> = DURABLE_FLOWS
        .iter()
        .map(|name| version(name, every_step.clone()))
        .collect();
    for declared in &mut versions {
        if declared.workflow_name == SLEEP_FLOW {
            declared.signals = vec![APPROVAL.to_owned()];
        }
    }
    for declared in &mut versions {
        if declared.workflow_name == PARENT_FLOW {
            declared
                .step_definitions
                .push(WaitTarget::Workflow(TASK_FLOW.to_owned()));
        }
    }
    let mut second_sleep = version(SLEEP_FLOW, every_step.clone());
    second_sleep.version = 2;
    second_sleep.signals = vec![APPROVAL.to_owned()];
    versions.push(second_sleep);
    let mut hooked = version(HOOKED_FLOW, Vec::new());
    hooked.run_hooks = vec![
        HookTargetSpec::Task {
            task_name: HOOK_TASK.to_owned(),
            deadline: EndHookDeadline::NoDeadline,
        },
        HookTargetSpec::WorkflowVersion {
            workflow_name: HOOK_FLOW.to_owned(),
            version: 1,
        },
    ];
    versions.push(hooked);
    let mut graph = version(GRAPH_FLOW, every_step.clone());
    graph.body = WorkflowVersionBody::Graph;
    versions.push(graph);
    let mut nested_graph = version(NESTED_GRAPH_FLOW, every_step);
    nested_graph.body = WorkflowVersionBody::Graph;
    versions.push(nested_graph);
    versions
}

fn app() -> AppDefinitions {
    AppDefinitions {
        queues: Vec::new(),
        retention_classes: vec![task_class(), workflow_class()],
        error_codes: vec!["FAKE".to_owned()],
        run_limits: vec![RunLimitDeclaration {
            name: LIMIT.to_owned(),
            initial_max_open: 5,
            place_reuse: None,
            when_full: RunLimitWhenFull::Wait,
            key_field: None,
            scope: RunLimitScope::WholeLimit,
        }],
        tasks: vec![
            TaskDeclaration {
                published_value_names: vec![PUBLISHED_VALUE.to_owned()],
                ..task(ECHO, TaskKind::Queued)
            },
            task(FAIL_TASK, TaskKind::Queued),
            blocking_task(),
            task(HOOK_TASK, TaskKind::Queued),
            task(WRITE_STEP, TaskKind::DatabaseStep),
        ],
        workflows: workflow_declarations(),
        workflow_versions: version_declarations(),
        code_schedules: perennial_core_model::core::declarations::CodeSchedules::NoSet,
        cluster_settings: ClusterSettingsDeclaration {
            stored_value_limit:
                perennial_core_model::core::declarations::StoredValueLimitDeclaration::AtMostBytes(
                    1_048_576,
                ),
            cluster_cap: None,
            worker_snapshot_days: 7,
            incident_record_days: 30,
            request_record_days: 7,
            batches_at_once: 4,
            lock_entries_for_other_apps:
                perennial_core_model::core::defaults::DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
            suspected_tasks: perennial_core_model::core::declarations::SuspectedTasks::TestAlone,
        },
    }
}

pub(super) fn task_class() -> RetentionClassDeclaration {
    RetentionClassDeclaration {
        family: RetentionFamily::Task,
        kind: RetentionKind::Period { days: 14 },
    }
}

pub(super) fn workflow_class() -> RetentionClassDeclaration {
    RetentionClassDeclaration {
        family: RetentionFamily::Workflow,
        kind: RetentionKind::Period { days: 14 },
    }
}

/// The future of a durable body of the fixture, over its context.
pub(super) type ContextFuture<'a> =
    Pin<Box<dyn Future<Output = Result<DurableBodyResult, DurableBodyError>> + Send + 'a>>;

/// The future of a durable body of the host contract.
type HostBodyFuture =
    Pin<Box<dyn Future<Output = Result<DurableBodyResult, DurableBodyError>> + Send>>;

/// A durable body that drives the context of the wake-up directly.
pub(super) fn durable(
    body: impl for<'a> Fn(&'a mut DurableContext) -> ContextFuture<'a> + Send + Sync + 'static,
) -> Arc<dyn DurableBody> {
    let body = Arc::new(body);
    Arc::new(move |handle: DurableContextHandle| -> HostBodyFuture {
        let body = Arc::clone(&body);
        Box::pin(async move {
            let mut context = handle.context().lock().await;
            body(&mut context).await
        })
    })
}

fn task_flow() -> Arc<dyn DurableBody> {
    durable(|ctx| {
        Box::pin(async move {
            let input = ctx.input().to_vec();
            let step = ctx.run_task(DurableTaskRequest::new(ECHO, input)).await?;
            match step {
                DurableStepOutcome::Succeeded(_) => {
                    Ok(DurableBodyResult::Completed(FLOW_OUTPUT.to_vec()))
                }
                other @ (DurableStepOutcome::Failed { .. }
                | DurableStepOutcome::Cancelled { .. }
                | DurableStepOutcome::KeptRunning { .. }) => {
                    panic!("the echo step did not succeed: {other:?}")
                }
            }
        })
    })
}

/// A durable function that runs [`TASK_FLOW`] as a child workflow: its task
/// step is in the run tree of this flow, one workflow level below it.
fn parent_flow() -> Arc<dyn DurableBody> {
    durable(|ctx| {
        Box::pin(async move {
            let input = ctx.input().to_vec();
            let child = ctx
                .run_child(DurableChildRequest::new(TASK_FLOW, input))
                .await?;
            match child {
                DurableStepOutcome::Succeeded(_) => {
                    Ok(DurableBodyResult::Completed(FLOW_OUTPUT.to_vec()))
                }
                other @ (DurableStepOutcome::Failed { .. }
                | DurableStepOutcome::Cancelled { .. }
                | DurableStepOutcome::KeptRunning { .. }) => {
                    panic!("the child workflow did not succeed: {other:?}")
                }
            }
        })
    })
}

/// Two segments: the first runs an echo step on its input and carries the
/// text `2` into the second, which runs the same step and completes.
fn segment_flow() -> Arc<dyn DurableBody> {
    durable(|ctx| {
        Box::pin(async move {
            let input = ctx.input().to_vec();
            let step = ctx
                .run_task(DurableTaskRequest::new(ECHO, input.clone()))
                .await?;
            match (step, input.as_slice()) {
                (DurableStepOutcome::Succeeded(_), b"1") => ctx.new_segment(b"2".to_vec(), None),
                (DurableStepOutcome::Succeeded(_), _) => {
                    Ok(DurableBodyResult::Completed(FLOW_OUTPUT.to_vec()))
                }
                (
                    other @ (DurableStepOutcome::Failed { .. }
                    | DurableStepOutcome::Cancelled { .. }
                    | DurableStepOutcome::KeptRunning { .. }),
                    _,
                ) => panic!("the echo step did not succeed: {other:?}"),
            }
        })
    })
}

/// A durable function that cancels a task run that does not exist: the refusal
/// is the recorded answer of the call. Then it completes.
fn recorded_call_flow() -> Arc<dyn DurableBody> {
    durable(|ctx| {
        Box::pin(async move {
            let absent = TaskRunLocation {
                task_run_id: Uuid::from_u128(0x0190_0000_0000_7000_8000_0000_0000_0001),
                retention_class_id: 1,
            };
            let _recorded = ctx
                .cancel_task_run(absent, CancelScope::StopIfRunning, "the test cancels it")
                .await?;
            Ok(DurableBodyResult::Completed(FLOW_OUTPUT.to_vec()))
        })
    })
}

fn sleep_flow() -> Arc<dyn DurableBody> {
    durable(|ctx| {
        Box::pin(async move {
            ctx.sleep(DurableSleepRequest::after(SLEEP_LENGTH)).await?;
            Ok(DurableBodyResult::Completed(FLOW_OUTPUT.to_vec()))
        })
    })
}

/// A durable function that runs the database step of the app and completes.
fn write_flow() -> Arc<dyn DurableBody> {
    Arc::new(|handle: DurableContextHandle| -> HostBodyFuture {
        Box::pin(async move {
            let reply = handle
                .dispatch_wire(ContextCall::RunDatabaseStep(DatabaseStepCall {
                    task_name: WRITE_STEP.to_owned(),
                    plain_input: b"1".to_vec().into(),
                    config: DatabaseStepConfig::default(),
                    end_hooks: Vec::new(),
                }))
                .await;
            match reply {
                ContextReply::Answer(ContextAnswer::StepOutcome(_)) => {
                    Ok(DurableBodyResult::Completed(FLOW_OUTPUT.to_vec()))
                }
                other @ (ContextReply::Answer(_)
                | ContextReply::Suspended
                | ContextReply::Stopped
                | ContextReply::Failed(_)
                | ContextReply::Defect(_)) => {
                    panic!("the database step did not answer its outcome: {other:?}")
                }
            }
        })
    })
}

/// A durable function that runs the echo task as an inline step and completes
/// with the output of the step.
fn inline_flow() -> Arc<dyn DurableBody> {
    Arc::new(|handle: DurableContextHandle| -> HostBodyFuture {
        Box::pin(async move {
            let outcome = handle
                .run_inline_step(InlineStepCall {
                    task_name: ECHO.to_owned(),
                    plain_input: b"1".to_vec().into(),
                    config: InlineStepConfig::default(),
                    end_hooks: Vec::new(),
                })
                .await?;
            match outcome {
                DurableStepOutcome::Succeeded(output) => Ok(DurableBodyResult::Completed(output)),
                other @ (DurableStepOutcome::Failed { .. }
                | DurableStepOutcome::Cancelled { .. }
                | DurableStepOutcome::KeptRunning { .. }) => {
                    panic!("the inline step did not succeed: {other:?}")
                }
            }
        })
    })
}

/// [`write_flow`] whose call runs on a task that the body starts: the shape
/// of a body of a foreign client, whose calls come from a thread of its own
/// that carries no crash plan, and whose bridge turns the unwind of a call
/// into an error that the body ignores.
fn foreign_write_flow() -> Arc<dyn DurableBody> {
    Arc::new(|handle: DurableContextHandle| -> HostBodyFuture {
        Box::pin(async move {
            let call = tokio::spawn(async move {
                handle
                    .dispatch_wire(ContextCall::RunDatabaseStep(DatabaseStepCall {
                        task_name: WRITE_STEP.to_owned(),
                        plain_input: b"1".to_vec().into(),
                        config: DatabaseStepConfig::default(),
                        end_hooks: Vec::new(),
                    }))
                    .await
            });
            let _ignored = call.await;
            Ok(DurableBodyResult::Completed(FLOW_OUTPUT.to_vec()))
        })
    })
}

/// The gates of [`stop_flow`]: the body tells the test that its first step is
/// recorded, and waits for the test to go on.
pub(super) static STOP_FLOW_FIRST_STEP_RECORDED: tokio::sync::Notify =
    tokio::sync::Notify::const_new();
pub(super) static STOP_FLOW_GO_ON: tokio::sync::Notify = tokio::sync::Notify::const_new();

/// A durable function that records a sleep that is due, waits at a gate
/// inside its wake-up, then makes a second recorded call and returns.
fn stop_flow() -> Arc<dyn DurableBody> {
    durable(|ctx| {
        Box::pin(async move {
            let past = || DurableSleepRequest::until(chrono::DateTime::<chrono::Utc>::UNIX_EPOCH);
            ctx.sleep(past()).await?;
            STOP_FLOW_FIRST_STEP_RECORDED.notify_one();
            STOP_FLOW_GO_ON.notified().await;
            ctx.sleep(past()).await?;
            Ok(DurableBodyResult::Completed(FLOW_OUTPUT.to_vec()))
        })
    })
}

/// A durable function that fails with the code `FAKE`.
fn fail_flow() -> Arc<dyn DurableBody> {
    durable(|_ctx| {
        Box::pin(async {
            Ok(DurableBodyResult::Failed {
                error_code: "FAKE".to_owned(),
                error_message: None,
                error_data: None,
            })
        })
    })
}

fn panic_flow() -> Arc<dyn DurableBody> {
    durable(|_ctx| Box::pin(async move { panic!("the body of the flow breaks") }))
}

fn panic_beside_a_step_flow() -> Arc<dyn DurableBody> {
    durable(|ctx| {
        Box::pin(async move {
            let request = DurableTaskRequest::new(ECHO, ctx.input().to_vec());
            let _open_step = ctx.start_task(request).await?;
            panic!("the body of the flow breaks beside its open step")
        })
    })
}

/// How a replay flow orders its calls: the recorded code, or a deploy that
/// changes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ReplayVariant {
    /// A task step, then a sleep.
    Recorded,
    /// The sleep first: the second call of the journal is another kind.
    Reordered,
    /// The same calls with another input of the task step.
    InputChanged,
    /// The body raises before its first call.
    Raises,
}

pub(super) fn replay_flow(variant: ReplayVariant) -> Arc<dyn DurableBody> {
    durable(move |ctx| {
        Box::pin(async move {
            if variant == ReplayVariant::Raises {
                panic!("the new code breaks");
            }
            if variant == ReplayVariant::Reordered {
                ctx.sleep(DurableSleepRequest::after(SLEEP_LENGTH)).await?;
            }
            let input = match variant {
                ReplayVariant::InputChanged => b"changed".to_vec(),
                ReplayVariant::Recorded | ReplayVariant::Reordered | ReplayVariant::Raises => {
                    ctx.input().to_vec()
                }
            };
            let _step = ctx.run_task(DurableTaskRequest::new(ECHO, input)).await?;
            if variant != ReplayVariant::Reordered {
                ctx.sleep(DurableSleepRequest::after(SLEEP_LENGTH)).await?;
            }
            Ok(DurableBodyResult::Completed(FLOW_OUTPUT.to_vec()))
        })
    })
}

/// The end hook input texts that the hook bodies of a runtime received.
pub(super) type HookTexts = Arc<std::sync::Mutex<Vec<String>>>;

fn hooked_flow() -> Arc<dyn DurableBody> {
    durable(|_ctx| Box::pin(async { Ok(DurableBodyResult::Completed(FLOW_OUTPUT.to_vec())) }))
}

fn hook_flow(texts: HookTexts) -> Arc<dyn DurableBody> {
    durable(move |ctx| {
        let texts = Arc::clone(&texts);
        Box::pin(async move {
            let text = String::from_utf8_lossy(ctx.input()).into_owned();
            texts
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(text);
            Ok(DurableBodyResult::Completed(FLOW_OUTPUT.to_vec()))
        })
    })
}

/// The workflow code of the fixture, with the variants of the two replay flows.
pub(super) fn code_with(first: ReplayVariant, second: ReplayVariant) -> WorkflowCode {
    code_with_hooks(first, second, HookTexts::default())
}

fn register(code: &mut WorkflowCode, name: &str, body: Arc<dyn DurableBody>) {
    register_version(code, name, 1, body);
}

fn register_version(code: &mut WorkflowCode, name: &str, version: i16, body: Arc<dyn DurableBody>) {
    let key = WorkflowCodeKey {
        name: RegisteredName::new(name.to_owned()).expect("a name"),
        version: perennial_core_model::core::workflow::WorkflowVersionNumber::new(version)
            .expect("a version"),
    };
    code.register_durable(key, body)
        .expect("the durable function registers");
}

/// The workflow code of the durable function `name` alone, with the body `body`.
pub(super) fn code_of(name: &str, body: Arc<dyn DurableBody>) -> WorkflowCode {
    let mut code = WorkflowCode::new();
    register(&mut code, name, body);
    code
}

pub(super) fn code_with_hooks(
    first: ReplayVariant,
    second: ReplayVariant,
    texts: HookTexts,
) -> WorkflowCode {
    let mut code = WorkflowCode::new();
    register(&mut code, HOOKED_FLOW, hooked_flow());
    register(&mut code, HOOK_FLOW, hook_flow(texts));
    register(&mut code, TASK_FLOW, task_flow());
    register(&mut code, PARENT_FLOW, parent_flow());
    register(&mut code, SEGMENT_FLOW, segment_flow());
    register(&mut code, SLEEP_FLOW, sleep_flow());
    register_version(&mut code, SLEEP_FLOW, 2, sleep_flow());
    register(&mut code, WRITE_FLOW, write_flow());
    register(&mut code, INLINE_FLOW, inline_flow());
    register(&mut code, FOREIGN_WRITE_FLOW, foreign_write_flow());
    register(&mut code, RECORDED_CALL_FLOW, recorded_call_flow());
    register(&mut code, STOP_FLOW, stop_flow());
    register(&mut code, PANIC_FLOW, panic_flow());
    register(
        &mut code,
        PANIC_BESIDE_A_STEP_FLOW,
        panic_beside_a_step_flow(),
    );
    register(&mut code, FAIL_FLOW, fail_flow());
    register(&mut code, REPLAY_FLOW, replay_flow(first));
    register(&mut code, REPLAY_FLOW_TWO, replay_flow(second));
    let graph = WorkflowCodeKey {
        name: RegisteredName::new(GRAPH_FLOW.to_owned()).expect("a name"),
        version: perennial_core_model::core::workflow::WorkflowVersionNumber::new(1)
            .expect("a version"),
    };
    code.register_graph(&graph, Arc::new(single_node_graph))
        .expect("the graph registers");
    let nested = WorkflowCodeKey {
        name: RegisteredName::new(NESTED_GRAPH_FLOW.to_owned()).expect("a name"),
        version: perennial_core_model::core::workflow::WorkflowVersionNumber::new(1)
            .expect("a version"),
    };
    code.register_graph(&nested, Arc::new(nested_join_graph))
        .expect("the nested graph registers");
    code
}

/// Four echo tasks, a Join node over three levels of nested joins, and a last echo task that
/// waits for a join of that node and of the tasks: the graph whose wake-up is the deepest call
/// path of an engine.
fn nested_join_graph(_ctx: &GraphBuildContext) -> Result<GraphBlueprint, GraphBuildUserError> {
    let echo = |seq: i32, id: &str, waits_for: Option<GraphJoinTree>| {
        let node = GraphNodeSpec::task(seq, id, GraphTaskNodeSpec::new(ECHO), vec![]);
        match waits_for {
            Some(tree) => node.with_waits_for(tree),
            None => node,
        }
    };
    let all = |steps: &[i32]| {
        GraphJoinTree::all_of(
            steps
                .iter()
                .map(|step| GraphEdge::succeeded(*step))
                .collect(),
        )
    };
    let three_levels = GraphJoinTree::all_of_members(vec![
        GraphJoinMember::join(GraphJoinTree::any_of_members(vec![
            GraphJoinMember::join(all(&[1, 2])),
            GraphJoinMember::succeeded(3),
        ])),
        GraphJoinMember::join(GraphJoinTree::quorum_of_members(
            1,
            vec![
                GraphJoinMember::succeeded(4),
                GraphJoinMember::join(all(&[1, 4])),
            ],
        )),
    ]);
    let last = GraphJoinTree::any_of_members(vec![
        GraphJoinMember::succeeded(5),
        GraphJoinMember::join(all(&[3, 4])),
    ]);
    Ok(GraphBlueprint {
        nodes: vec![
            echo(1, "a", None),
            echo(2, "b", None),
            echo(3, "c", None),
            echo(4, "d", None),
            GraphNodeSpec::join_tree(5, "joined", three_levels),
            echo(6, "last", Some(last)),
        ],
        end: GraphEndRule::all_of(Some(6), vec![GraphEdge::succeeded(6)]),
    })
}

fn single_node_graph(_ctx: &GraphBuildContext) -> Result<GraphBlueprint, GraphBuildUserError> {
    Ok(GraphBlueprint {
        nodes: vec![GraphNodeSpec::task(
            1,
            "only",
            GraphTaskNodeSpec::new(ECHO),
            vec![],
        )],
        end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
    })
}

/// The place that the body of each run saw, by the id of the task run. The
/// echo tasks write it; a test reads the entry of its own run.
static SEEN_PLACES: std::sync::Mutex<Vec<(Uuid, perennial_core_model::core::task::AttemptPlace)>> =
    std::sync::Mutex::new(Vec::new());

fn note_place() {
    let attempt = perennial_core_durable::host::running_body::run_work::run_task_attempt()
        .expect("the body runs in the scope of its test run");
    SEEN_PLACES
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push((attempt.task_id(), attempt.place()));
}

/// The place that the body of the task run `run` saw.
fn place_seen_by(run: Uuid) -> Option<perennial_core_model::core::task::AttemptPlace> {
    SEEN_PLACES
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .find(|(seen, _)| *seen == run)
        .map(|(_, place)| *place)
}

/// The echo task: its output is its input.
struct EchoTask;

impl AsyncTaskFn for EchoTask {
    fn execute(&self, args: &[u8]) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        let input = args.to_vec();
        Box::pin(async move {
            note_place();
            RawTaskResult::Ok(ResultBlocks::from_vec(input))
        })
    }
}

/// The blocking echo task.
struct BlockingEchoTask;

impl BlockingTaskFn for BlockingEchoTask {
    fn execute(&self, args: &[u8]) -> RawTaskResult {
        note_place();
        RawTaskResult::Ok(ResultBlocks::from_vec(args.to_vec()))
    }
}

/// The task that always fails.
struct FailTask;

impl AsyncTaskFn for FailTask {
    fn execute(&self, _args: &[u8]) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        Box::pin(async {
            RawTaskResult::Err(perennial_core_model::core::task::TaskError::built_in(
                perennial_core_model::core::OperationalCode::UnhandledException,
                "the task always fails",
            ))
        })
    }
}

/// The hook task: it keeps the text that it got and echoes it.
struct HookTask {
    texts: HookTexts,
}

impl AsyncTaskFn for HookTask {
    fn execute(&self, args: &[u8]) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        let input = args.to_vec();
        let texts = Arc::clone(&self.texts);
        Box::pin(async move {
            texts
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(String::from_utf8_lossy(&input).into_owned());
            RawTaskResult::Ok(ResultBlocks::from_vec(input))
        })
    }
}

pub(super) fn registered_async(task: impl AsyncTaskFn) -> RegisteredTask {
    RegisteredTask::Async {
        task: Arc::new(task),
        metadata: TaskMetadata::default(),
    }
}

/// The tasks of the fixture, with their own bodies.
fn registry_with(texts: HookTexts) -> TaskRegistry {
    let mut registry = TaskRegistry::new();
    registry
        .register(ECHO, registered_async(EchoTask))
        .expect("the echo task registers");
    registry
        .register(FAIL_TASK, registered_async(FailTask))
        .expect("the failing task registers");
    registry
        .register(
            BLOCKING,
            RegisteredTask::Blocking {
                task: Arc::new(BlockingEchoTask),
                metadata: TaskMetadata::default(),
            },
        )
        .expect("the blocking task registers");
    registry
        .register(HOOK_TASK, registered_async(HookTask { texts }))
        .expect("the hook task registers");
    registry
}

/// The body of the database step of the fixture: it answers its input.
fn echo_step<'a, 'tx>(
    _tx: perennial_core_durable::durable::database_step::DatabaseStepTx<'a, 'tx>,
    input: Vec<u8>,
) -> perennial_core_durable::host::DatabaseStepFuture<'a> {
    Box::pin(async move { Ok(input) })
}

fn write_body() -> Arc<dyn DatabaseStepBody> {
    Arc::new(echo_step)
}

pub(super) fn definitions() -> TestRuntimeInputs {
    definitions_with_hooks(HookTexts::default())
}

pub(super) fn definitions_with_hooks(texts: HookTexts) -> TestRuntimeInputs {
    let mut database_steps = BTreeMap::new();
    database_steps.insert(
        RegisteredName::new(WRITE_STEP.to_owned()).expect("a name"),
        write_body(),
    );
    let code = AppCodeParts {
        tasks: registry_with(Arc::clone(&texts)),
        database_steps,
        workflows: code_with_hooks(ReplayVariant::Recorded, ReplayVariant::Recorded, texts),
        value_types: BTreeMap::new(),
        child_start: ChildStartHook::NoHook,
        codec: AppCodec::PlainValues,
    };
    TestRuntimeInputs::new(
        ClientFamily::Rust,
        crate::check::DeclaredDefinitions::widened_for_test(&app()),
        code,
    )
}

/// How long the body of a task runs at most, and how long it has to stop.
#[derive(Debug, Clone, Copy)]
pub(super) struct BodyLimits {
    pub(super) timeout: Duration,
    pub(super) cancel_grace: Duration,
}

/// The definitions of the fixture with the task [`ECHO`] on a child of `mode`,
/// with the limits `limits` and the body `body`. A thread seat takes no cancel
/// grace.
pub(super) fn definitions_with_echo(
    mode: ExecutionMode,
    limits: BodyLimits,
    body: RegisteredTask,
) -> TestRuntimeInputs {
    let mut inputs = definitions();
    for task in &mut inputs.definitions.tasks {
        if task.name == ECHO {
            limit_task(task, mode, limits);
        }
    }
    let _own_body = inputs.code.tasks.unregister(ECHO);
    inputs
        .code
        .tasks
        .register(ECHO, body)
        .expect("the echo task has no other body");
    inputs
}

/// Puts the queued task `task` on a child of `mode` with the limits `limits`.
fn limit_task(task: &mut DeclaredTask, mode: ExecutionMode, limits: BodyLimits) {
    let DeclaredTaskPlacement::Queued {
        execution_mode,
        cancel_grace,
        ..
    } = &mut task.placement
    else {
        panic!("the task {} is a queued task", task.name);
    };
    *execution_mode = mode;
    *cancel_grace = match mode {
        ExecutionMode::Isolated | ExecutionMode::SharedAsync => {
            DeclaredCancelGrace::Microseconds(DeclaredNumber::microseconds_of(limits.cancel_grace))
        }
        ExecutionMode::SharedThread => DeclaredCancelGrace::NotSet,
    };
    task.timeout_micros = DeclaredNumber::microseconds_of(limits.timeout);
}

/// A runtime on a fresh empty database.
pub(super) async fn runtime_on(database: &TestDatabase) -> TestRuntime {
    runtime_with(definitions(), database).await
}

pub(super) async fn runtime_with(
    definitions: TestRuntimeInputs,
    database: &TestDatabase,
) -> TestRuntime {
    match TestRuntime::create(definitions, database.url()).await {
        Ok(runtime) => runtime,
        Err(refused) => panic!("the test runtime was refused: {refused}: {refused:?}"),
    }
}

pub(super) async fn class_of(runtime: &TestRuntime, family: RetentionFamily) -> i16 {
    let declaration = match family {
        RetentionFamily::Task => task_class(),
        RetentionFamily::Workflow => workflow_class(),
    };
    let ids = runtime.registered_ids().await;
    match ids.retention_classes.get(&declaration) {
        Some(id) => *id,
        None => panic!("the class {declaration:?} is not registered"),
    }
}

/// The bound of a call that loses every reply until it gives up.
pub(super) const SHORT_GIVE_UP_MICROS: u64 = 300_000;

/// The reply of the call `op` of the app of `runtime`.
pub(super) async fn app_call(
    runtime: &TestRuntime,
    op: &str,
    args: Value,
    values: &[u8],
) -> WireReply {
    app_call_within(runtime, op, args, values, None).await
}

/// The reply of the call `op` of the app of `runtime`, with the bound
/// `give_up_after_micros` that the call names for itself (`None`: the bound
/// of the app).
pub(super) async fn app_call_within(
    runtime: &TestRuntime,
    op: &str,
    args: Value,
    values: &[u8],
    give_up_after_micros: Option<u64>,
) -> WireReply {
    let mut meta_value = json!({ "op": op, "args": args });
    if let Some(micros) = give_up_after_micros {
        meta_value["give_up_after"] = json!(micros);
    }
    let meta = serde_json::to_vec(&meta_value).expect("the metadata writes");
    let call = WireCall {
        meta,
        values: values.to_vec(),
    };
    runtime.app().run_wire(call, CallForm::Async).await
}

/// The arguments of a send of `task_name` with `input`, optionally keyed.
pub(super) fn send_args(task_name: &str, input: &[u8], once_key: Option<&str>) -> Value {
    let mut item = task_item(whole(input));
    if let Some(once) = once_key {
        item["key"] = key(once);
    }
    json!({ "task": task_json(task_name), "item": item })
}

/// The arguments of a start of version 1 of `name` with the input `{}`.
pub(super) fn start_args(name: &str, once_key: Option<&str>) -> Value {
    let mut item = workflow_item(whole(b"{}"));
    if let Some(once) = once_key {
        item["key"] = key(once);
    }
    json!({ "workflow": { "name": name, "version": 1, "form": { "kind": "graph" } }, "item": item })
}

/// The id of the run that a send of `task_name` made.
pub(super) async fn send_named(runtime: &TestRuntime, task_name: &str, input: &[u8]) -> Uuid {
    let reply = app_call(
        runtime,
        "send_task",
        send_args(task_name, input, None),
        input,
    )
    .await;
    let (answer, _) = answered(reply);
    run_of(&answer["item"])
}

pub(super) async fn send_echo(runtime: &TestRuntime, input: &[u8]) -> Uuid {
    send_named(runtime, ECHO, input).await
}

pub(super) async fn start_flow(runtime: &TestRuntime, name: &str) -> Uuid {
    let reply = app_call(runtime, "start_workflow", start_args(name, None), b"{}").await;
    let (answer, _) = answered(reply);
    assert_eq!(answer["answer"]["item"]["kind"], "started", "{answer}");
    run_of(&answer["answer"]["item"])
}

/// The outcome code of the end row of a task run, if it ended.
pub(super) async fn end_outcome(database: &TestDatabase, id: Uuid) -> Option<i16> {
    database
        .client()
        .query_opt(
            "SELECT outcome FROM perennial.perennial_task_run_ends WHERE task_run_id = $1",
            &[&id],
        )
        .await
        .expect("read the end row")
        .map(|row| row.get(0))
}

pub(super) async fn workflow_state(database: &TestDatabase, id: Uuid) -> WorkflowRunState {
    let code: i16 = database
        .client()
        .query_one(
            "SELECT state FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&id],
        )
        .await
        .expect("read the run")
        .get(0);
    match WorkflowRunState::from_db_code(code) {
        Some(state) => state,
        None => panic!("the stored state {code} is no run state"),
    }
}

pub(super) async fn idle(runtime: &TestRuntime) -> u32 {
    match runtime.run_until_idle(STEPS).await {
        Ok(steps) => steps,
        Err(error) => panic!("the runtime did not go idle: {error}"),
    }
}

async fn schema_exists(database: &TestDatabase) -> bool {
    database
        .client()
        .query_one("SELECT to_regnamespace('perennial') IS NOT NULL", &[])
        .await
        .expect("read the catalog")
        .get(0)
}

/// A runtime installs a marked schema with the clock; `close` drops it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_runtime_installs_a_marked_schema_and_close_drops_it() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_on(&database).await;
    let marker: bool = database
        .client()
        .query_one(
            "SELECT obj_description('perennial'::regnamespace, 'pg_namespace') = 'Perennial test runtime schema'",
            &[],
        )
        .await
        .expect("read the catalog")
        .get(0);
    assert!(
        marker,
        "the schema carries the marker comment of a test schema"
    );
    runtime.close().await.expect("close drops the schema");
    assert!(
        !schema_exists(&database).await,
        "the database is left clean"
    );
    let again = runtime_on(&database).await;
    again.close().await.expect("close the second runtime");
}

/// A second live runtime on one database is refused; the first goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_second_runtime_on_one_database_is_refused_as_in_use() {
    let database = TestDatabase::create_empty().await;
    let first = runtime_on(&database).await;
    let refused = TestRuntime::create(definitions(), database.url()).await;
    assert!(matches!(
        refused,
        Err(TestRuntimeError::DatabaseInUse(GuardRefusal::InUse))
    ));
    assert_eq!(idle(&first).await, 0, "the first runtime still runs");
    first.close().await.expect("close");
}

/// A schema with no marker is production; it is refused and left as it was.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_production_schema_is_refused_and_left_unchanged() {
    let database = perennial_core_store::test_support::installed_database().await;
    let relations =
        "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
                     WHERE n.nspname = 'perennial'";
    let before: i64 = database
        .client()
        .query_one(relations, &[])
        .await
        .expect("count")
        .get(0);
    let refused = TestRuntime::create(definitions(), database.url()).await;
    assert!(matches!(
        refused,
        Err(TestRuntimeError::DatabaseIsProduction(
            GuardRefusal::IsProduction
        ))
    ));
    let after: i64 = database
        .client()
        .query_one(relations, &[])
        .await
        .expect("count")
        .get(0);
    assert_eq!(before, after);
    assert!(before > 0);
}

/// A process that died after the install and before the clock leaves a
/// schema with relations and the marker comment (and no clock table): the
/// next runtime finds a leftover test schema, never a production schema.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_marked_schema_without_a_clock_is_a_leftover_and_not_a_production_schema() {
    let database = TestDatabase::create_empty().await;
    database
        .client()
        .batch_execute(
            "CREATE SCHEMA perennial; \
             COMMENT ON SCHEMA perennial IS 'Perennial test runtime schema'; \
             CREATE TABLE perennial.perennial_half_installed (only_column integer)",
        )
        .await
        .expect("make the half installed schema");
    let runtime = runtime_on(&database).await;
    let leftover: bool = database
        .client()
        .query_one(
            "SELECT to_regclass('perennial.perennial_half_installed') IS NOT NULL",
            &[],
        )
        .await
        .expect("read the catalog")
        .get(0);
    assert!(!leftover, "the half installed schema was dropped");
    runtime.close().await.expect("close");
}

/// A marked schema that no runtime holds is a leftover: dropped, installed again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_leftover_test_schema_that_no_runtime_holds_is_replaced() {
    let database = TestDatabase::create_empty().await;
    let first = runtime_on(&database).await;
    let _id = send_echo(&first, b"1").await;
    drop(first);
    let second = runtime_on(&database).await;
    let rows: i64 = database
        .client()
        .query_one(
            "SELECT count(*) FROM perennial.perennial_attempt_queue",
            &[],
        )
        .await
        .expect("count")
        .get(0);
    assert_eq!(rows, 0, "the leftover schema was dropped with its rows");
    second.close().await.expect("close");
}

/// A send through the runtime runs through the engine to its end.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sent_task_runs_through_the_engine_and_the_runtime_goes_idle() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_on(&database).await;
    let id = send_echo(&runtime, b"{\"n\":1}").await;
    assert!(
        idle(&runtime).await >= 1,
        "the due attempt is at least one step"
    );
    assert_eq!(end_outcome(&database, id).await, Some(1), "completed");
    assert!(!runtime.step().await.expect("a step"), "nothing is due now");
    assert_eq!(idle(&runtime).await, 0);
    runtime.close().await.expect("close");
}

/// The bounds of run_until_idle.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn run_until_idle_refuses_a_bound_out_of_range_and_reports_the_step_limit() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_on(&database).await;
    for refused in [0, RUN_UNTIL_IDLE_ITEMS_MAXIMUM + 1] {
        assert!(matches!(
            runtime.run_until_idle(refused).await,
            Err(RunUntilIdleError::MaxItemsOutOfRange { .. })
        ));
    }
    let (first, second) = (
        send_echo(&runtime, b"1").await,
        send_echo(&runtime, b"2").await,
    );
    assert!(matches!(
        runtime.run_until_idle(1).await,
        Err(RunUntilIdleError::ItemLimitReached { max_items: 1 })
    ));
    assert!(idle(&runtime).await >= 1, "a step was left");
    assert_eq!(end_outcome(&database, first).await, Some(1));
    assert_eq!(end_outcome(&database, second).await, Some(1));
    runtime.close().await.expect("close");
}

/// The clock moves only by `advance`; a due timer fires at the next step.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sleep_fires_when_the_test_clock_passes_its_due_time() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_on(&database).await;
    let run = start_flow(&runtime, SLEEP_FLOW).await;
    idle(&runtime).await;
    assert_eq!(
        workflow_state(&database, run).await,
        WorkflowRunState::Active
    );
    let before = runtime.clock().now().await.expect("now");
    let after = runtime
        .clock()
        .advance(SLEEP_LENGTH + Duration::from_secs(1))
        .await
        .expect("advance");
    assert!(after >= before + chrono::Duration::seconds(3_600));
    idle(&runtime).await;
    assert_eq!(
        workflow_state(&database, run).await,
        WorkflowRunState::Completed
    );
    assert!(matches!(
        runtime.clock().advance(Duration::ZERO).await,
        Err(ClockError::NoAdvance)
    ));
    runtime.close().await.expect("close");
}

/// The clock keeps whole microseconds: an advance with a smaller part is
/// refused and the clock stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_clock_refuses_an_advance_with_a_part_below_one_microsecond() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_on(&database).await;
    let before = runtime.clock().now().await.expect("now");
    assert!(matches!(
        runtime.clock().advance(Duration::from_nanos(500)).await,
        Err(ClockError::AdvanceHasPartBelowMicrosecond { .. })
    ));
    assert!(matches!(
        runtime.clock().advance(Duration::from_nanos(1_500)).await,
        Err(ClockError::AdvanceHasPartBelowMicrosecond { .. })
    ));
    let after = runtime.clock().now().await.expect("now");
    assert!(after - before < chrono::Duration::seconds(5));
    runtime.close().await.expect("close");
}

/// An async stand-in that fails with `FAKE`.
pub(super) fn failing_stand_in() -> AsyncStandIn {
    Arc::new(|_handle, _view| {
        Box::pin(async {
            StandInResult::Failed(StandInFailure {
                error_code: "FAKE".to_owned(),
                error_message: None,
                error_data: None,
            })
        })
    })
}

/// A task with no stand-in runs its own body; a stand-in replaces it; a
/// later stand-in replaces the earlier one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_task_runs_its_own_body_until_a_stand_in_replaces_it() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_on(&database).await;
    let own = send_echo(&runtime, b"1").await;
    idle(&runtime).await;
    assert_eq!(
        end_outcome(&database, own).await,
        Some(1),
        "its own body completed"
    );
    runtime
        .with_body(ECHO, failing_stand_in())
        .expect("the echo task is declared");
    let failed = send_echo(&runtime, b"1").await;
    idle(&runtime).await;
    assert_eq!(
        end_outcome(&database, failed).await,
        Some(2),
        "the stand-in failed it"
    );
    runtime
        .with_body(
            ECHO,
            Arc::new(|_handle, view| Box::pin(async move { StandInResult::Completed(view.input) })),
        )
        .expect("the echo task is declared");
    let again = send_echo(&runtime, b"1").await;
    idle(&runtime).await;
    assert_eq!(
        end_outcome(&database, again).await,
        Some(1),
        "a later stand-in replaces it"
    );
    assert_eq!(
        runtime.with_body("t.unknown", failing_stand_in()),
        Err(StandInRefused::NoQueuedTask {
            task_name: "t.unknown".to_owned()
        })
    );
    runtime.close().await.expect("close");
}

/// A blocking task and a database step run their own bodies; a stand-in of
/// a database step replaces the body of the app.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn blocking_tasks_and_database_steps_run_their_own_bodies_and_take_stand_ins() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_on(&database).await;
    let sent = send_named(&runtime, BLOCKING, b"2").await;
    idle(&runtime).await;
    assert_eq!(end_outcome(&database, sent).await, Some(1));
    let run = start_flow(&runtime, WRITE_FLOW).await;
    idle(&runtime).await;
    assert_eq!(
        workflow_state(&database, run).await,
        WorkflowRunState::Completed
    );
    let stood_in = Arc::new(StepStandInProbe::default());
    runtime
        .with_database_step_body(WRITE_STEP, Arc::clone(&stood_in) as _)
        .expect("the database step is declared");
    let second = start_flow(&runtime, WRITE_FLOW).await;
    idle(&runtime).await;
    assert_eq!(
        workflow_state(&database, second).await,
        WorkflowRunState::Completed
    );
    assert_eq!(
        stood_in.runs(),
        1,
        "the stand-in ran in place of the body of the app"
    );
    assert_eq!(
        runtime.with_database_step_body(ECHO, stood_in as _),
        Err(StandInRefused::NoDatabaseStepTask {
            task_name: ECHO.to_owned()
        })
    );
    runtime.close().await.expect("close");
}

/// A stand-in replaces the body of its task on every path: also where a
/// workflow runs the task as an inline step.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_stand_in_of_a_task_runs_where_a_workflow_runs_the_task_inline() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_on(&database).await;
    let views = Arc::new(std::sync::Mutex::new(Vec::new()));
    let seen = Arc::clone(&views);
    runtime
        .with_body(
            ECHO,
            Arc::new(move |_handle, view| {
                seen.lock().unwrap_or_else(PoisonError::into_inner).push((
                    view.workflow_run_id,
                    view.attempt,
                    view.input,
                ));
                Box::pin(async { StandInResult::Completed(b"2".to_vec()) })
            }),
        )
        .expect("the echo task is declared");
    let run = start_flow(&runtime, INLINE_FLOW).await;
    idle(&runtime).await;
    assert_eq!(
        workflow_state(&database, run).await,
        WorkflowRunState::Completed
    );
    assert_eq!(
        *views.lock().unwrap_or_else(PoisonError::into_inner),
        vec![(Some(run), 1, b"1".to_vec())],
        "the stand-in ran once, for the first attempt of the step of this run"
    );
    runtime.close().await.expect("close");
}

/// A database step stand-in that counts its runs.
#[derive(Default)]
struct StepStandInProbe {
    runs: std::sync::atomic::AtomicUsize,
}

impl StepStandInProbe {
    fn runs(&self) -> usize {
        self.runs.load(std::sync::atomic::Ordering::SeqCst)
    }
}

impl DatabaseStepBody for StepStandInProbe {
    fn run<'a, 'tx>(
        &self,
        _tx: perennial_core_durable::durable::database_step::DatabaseStepTx<'a, 'tx>,
        plain_input: Vec<u8>,
    ) -> perennial_core_durable::host::DatabaseStepFuture<'a> {
        let _before = self.runs.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Box::pin(async move { Ok(plain_input) })
    }
}

/// A database step stand-in that sends the task `ECHO` in the step's
/// transaction through the caller wire, and keeps the reply.
#[derive(Default)]
struct CallerSendStepStandIn {
    reply: Arc<std::sync::Mutex<Option<WireReply>>>,
}

impl DatabaseStepBody for CallerSendStepStandIn {
    fn run<'a, 'tx>(
        &self,
        mut tx: perennial_core_durable::durable::database_step::DatabaseStepTx<'a, 'tx>,
        plain_input: Vec<u8>,
    ) -> perennial_core_durable::host::DatabaseStepFuture<'a> {
        let args = json!({"database": {"kind": "engine"}, "call": send_args(ECHO, b"2", None)});
        let call = WireCall {
            meta: serde_json::to_vec(&json!({"op": "send_task_in_caller", "args": args}))
                .expect("the meta of the call"),
            values: b"2".to_vec(),
        };
        let slot = Arc::clone(&self.reply);
        Box::pin(async move {
            let reply = tx.run_caller_wire(call, ClientFamily::Rust).await;
            *slot.lock().unwrap_or_else(PoisonError::into_inner) = Some(reply);
            Ok(plain_input)
        })
    }
}

/// A send in the caller transaction of a database step mints its run id at
/// the clock of the runtime: after the clock runs more than the clock skew
/// bound (300 s) ahead of the wall clock, the send still answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_send_in_a_database_step_uses_the_clock_of_the_test_runtime() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_on(&database).await;
    let stand_in = Arc::new(CallerSendStepStandIn::default());
    runtime
        .with_database_step_body(WRITE_STEP, Arc::clone(&stand_in) as _)
        .expect("the database step is declared");
    runtime
        .clock()
        .advance(Duration::from_secs(3_600))
        .await
        .expect("the clock advances");
    let run = start_flow(&runtime, WRITE_FLOW).await;
    idle(&runtime).await;
    assert_eq!(
        workflow_state(&database, run).await,
        WorkflowRunState::Completed
    );
    let reply = stand_in
        .reply
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .take()
        .expect("the step body ran its send");
    let (answer, _) = answered(reply);
    assert!(
        answer.is_object(),
        "the send answers its outcome, not a clock skew refusal: {answer}"
    );
    runtime.close().await.expect("close");
}

/// A graph and a durable function with a task step run through the workers' engines.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_graph_and_a_durable_function_with_a_task_step_complete() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_on(&database).await;
    let graph = start_flow(&runtime, GRAPH_FLOW).await;
    let durable = start_flow(&runtime, TASK_FLOW).await;
    idle(&runtime).await;
    for run in [graph, durable] {
        assert_eq!(
            workflow_state(&database, run).await,
            WorkflowRunState::Completed
        );
    }
    runtime.close().await.expect("close");
}

/// A quarantine leaves the open steps of its run in the queue, due at once.
/// The claim of such a step parks it and runs nothing: the runtime goes on to
/// the work that is due after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_runtime_is_not_idle_after_it_parked_the_open_step_of_a_quarantined_run() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_on(&database).await;
    let quarantined = start_flow(&runtime, PANIC_BESIDE_A_STEP_FLOW).await;
    let healthy = start_flow(&runtime, TASK_FLOW).await;
    idle(&runtime).await;
    assert_eq!(
        workflow_state(&database, quarantined).await,
        WorkflowRunState::Quarantined
    );
    assert_eq!(
        workflow_state(&database, healthy).await,
        WorkflowRunState::Completed
    );
    runtime.close().await.expect("close");
}

/// The wake-up of a graph with three levels of nested joins, in a debug build, runs on threads of half
/// the stack bound of the process runtime.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_graph_with_nested_joins_completes_on_threads_of_half_the_runtime_stack() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_on(&database).await;
    let run = start_flow(&runtime, NESTED_GRAPH_FLOW).await;
    let steps = perennial_core_db::db_test_support::stack::block_on_with_stack(
        perennial_core_db::db_test_support::stack::HALF_RUNTIME_STACK_BYTES,
        idle(&runtime),
    );
    assert!(steps > 0, "the graph took steps");
    assert_eq!(
        workflow_state(&database, run).await,
        WorkflowRunState::Completed
    );
    runtime.close().await.expect("close");
}

/// The reply of a committed send is lost; a repeat finds it applied.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lost_reply_leaves_the_send_committed_and_a_repeat_finds_it_applied() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_on(&database).await;
    let args = send_args(ECHO, b"1", Some("order-1"));
    runtime.lose_reply_until_give_up(CallName::Send);
    let lost = refused(
        app_call_within(
            &runtime,
            "send_task",
            args,
            b"1",
            Some(SHORT_GIVE_UP_MICROS),
        )
        .await,
    );
    assert_eq!(lost["class"], "OutcomeUnknown", "{lost}");
    assert_eq!(
        runtime.lost_reply_armed(),
        None,
        "the arm ended with the call"
    );
    let text = lost["lost_call"]["text"]
        .as_str()
        .expect("the text")
        .to_owned();
    let repeat_args = json!({ "lost": whole(text.as_bytes()) });
    let (repaired, _) = answered(app_call(&runtime, "repeat", repeat_args, text.as_bytes()).await);
    assert_eq!(repaired["first_call_committed"], true, "{repaired}");
    let id = run_of(&repaired["repaired"]["answer"]["item"]);
    idle(&runtime).await;
    assert_eq!(
        end_outcome(&database, id).await,
        Some(1),
        "one run, ended once"
    );
    runtime.close().await.expect("close");
}

/// The reply of a keyed send is lost once: the in-call repair runs the same
/// keyed call again and the app sees the success, with one run.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reply_lost_once_is_repaired_inside_the_call_and_the_app_sees_the_success() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_on(&database).await;
    let args = send_args(ECHO, b"1", Some("order-once"));
    runtime.lose_next_reply(CallName::Send);
    let (sent, _) = answered(app_call(&runtime, "send_task", args, b"1").await);
    assert_eq!(runtime.lost_reply_armed(), None, "the lost reply fired");
    let id = run_of(&sent["item"]);
    idle(&runtime).await;
    assert_eq!(
        end_outcome(&database, id).await,
        Some(1),
        "one run, ended once"
    );
    let runs: i64 = database
        .client()
        .query_one("SELECT count(*) FROM perennial.perennial_task_runs", &[])
        .await
        .expect("count the runs")
        .get(0);
    assert_eq!(runs, 1, "the repair did not create a second run");
    runtime.close().await.expect("close");
}

/// An arm until the call gives up ends with the call: the next call of the
/// same name answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reply_lost_until_give_up_ends_with_the_call() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_on(&database).await;
    runtime.lose_reply_until_give_up(CallName::Send);
    let lost = refused(
        app_call_within(
            &runtime,
            "send_task",
            send_args(ECHO, b"1", Some("order-until-1")),
            b"1",
            Some(SHORT_GIVE_UP_MICROS),
        )
        .await,
    );
    assert_eq!(lost["class"], "OutcomeUnknown", "{lost}");
    assert_eq!(runtime.lost_reply_armed(), None);
    let _next = answered(
        app_call(
            &runtime,
            "send_task",
            send_args(ECHO, b"2", Some("order-until-2")),
            b"2",
        )
        .await,
    );
    runtime.close().await.expect("close");
}

/// A lost worker is declared dead and reaped; the runtime goes on with a new worker.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lost_worker_is_declared_dead_and_reaped_and_the_runtime_goes_on() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_on(&database).await;
    let old = runtime.registered_ids().await.worker_id;
    runtime.lose_worker().await.expect("lose the worker");
    let row = database
        .client()
        .query_one(
            "SELECT dead_at IS NOT NULL, reaped_at IS NOT NULL FROM perennial.perennial_workers \
             WHERE worker_id = $1",
            &[&old],
        )
        .await
        .expect("read the worker");
    assert!(
        row.get::<_, bool>(0) && row.get::<_, bool>(1),
        "dead and reaped"
    );
    assert_ne!(runtime.registered_ids().await.worker_id, old);
    let id = send_echo(&runtime, b"1").await;
    idle(&runtime).await;
    assert_eq!(end_outcome(&database, id).await, Some(1));
    runtime.close().await.expect("close");
}

/// The clock, a crash and a lost reply, on the production engine.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_engine_clock_crash_lost_reply() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_on(&database).await;
    let args = send_args(ECHO, b"1", Some("k"));
    runtime.lose_reply_until_give_up(CallName::Send);
    let lost = refused(
        app_call_within(
            &runtime,
            "send_task",
            args.clone(),
            b"1",
            Some(SHORT_GIVE_UP_MICROS),
        )
        .await,
    );
    assert_eq!(lost["class"], "OutcomeUnknown", "{lost}");
    runtime.crash_at(CrashPoint::AfterBeginCommit);
    assert!(runtime.step().await.expect("the crashed step"));
    let (repeated, _) = answered(app_call(&runtime, "send_task", args, b"1").await);
    assert_eq!(repeated["item"]["kind"], "replayed", "{repeated}");
    let flow = start_flow(&runtime, SLEEP_FLOW).await;
    idle(&runtime).await;
    runtime
        .clock()
        .advance(SLEEP_LENGTH + Duration::from_secs(1))
        .await
        .expect("advance");
    idle(&runtime).await;
    assert_eq!(
        workflow_state(&database, flow).await,
        WorkflowRunState::Completed
    );
    runtime.close().await.expect("close");
}

/// A task hook body and a workflow hook body read the end hook input text version 2.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hook_bodies_of_a_run_end_read_the_end_hook_input_text_version_two() {
    let database = TestDatabase::create_empty().await;
    let texts = HookTexts::default();
    let runtime = runtime_with(definitions_with_hooks(Arc::clone(&texts)), &database).await;
    let run = start_flow(&runtime, HOOKED_FLOW).await;
    idle(&runtime).await;
    assert_eq!(
        workflow_state(&database, run).await,
        WorkflowRunState::Completed
    );
    let received = texts.lock().unwrap_or_else(PoisonError::into_inner).clone();
    assert_eq!(received.len(), 2, "one task hook and one workflow hook ran");
    for text in &received {
        let json: serde_json::Value = serde_json::from_str(text).expect("the text is JSON");
        assert_eq!(json["end_hook_input"], 2);
        assert_eq!(json["subject"], "RUN_END");
        assert_eq!(json["run_id"], run.to_string());
        assert_eq!(json["end_kind"], "COMPLETED");
    }
    runtime.close().await.expect("close");
}

/// After a move of days, a send finds its partition open.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_send_after_the_clock_moved_by_days_finds_its_partition_open() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_on(&database).await;
    runtime
        .clock()
        .advance(Duration::from_secs(40 * 86_400))
        .await
        .expect("advance by 40 days");
    let sent = send_echo(&runtime, b"1").await;
    idle(&runtime).await;
    assert_eq!(end_outcome(&database, sent).await, Some(1));
    runtime.close().await.expect("close");
}

/// A body on the test runtime reads the retention class of its run in its
/// attempt facts, as the body of a claimed run does: an async body and a
/// blocking body.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_attempt_of_a_test_run_carries_the_retention_class_of_its_run() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_on(&database).await;
    let class = class_of(&runtime, RetentionFamily::Task).await;
    let async_run = send_named(&runtime, ECHO, b"1").await;
    let blocking_run = send_named(&runtime, BLOCKING, b"2").await;
    idle(&runtime).await;
    let expected = Some(perennial_core_model::core::task::AttemptPlace::TestRun(
        perennial_core_model::core::task::TestRunPlace::OfRuntimeRun {
            retention_class_id: class,
        },
    ));
    assert_eq!(place_seen_by(async_run), expected, "the async body");
    assert_eq!(place_seen_by(blocking_run), expected, "the blocking body");
    runtime.close().await.expect("close");
}
