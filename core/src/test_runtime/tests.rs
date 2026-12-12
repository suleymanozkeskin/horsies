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

use std::sync::{Arc, PoisonError};
use std::time::Duration;

use uuid::Uuid;

use super::bodies::{DurableBody, DurableBodyFuture};
use super::*;
use crate::broker::registries::{
    ClusterSettingsDeclaration, EndHookDeadline, ExecutionMode, HookTargetSpec,
    RetentionClassDeclaration, RetentionFamily, RetentionKind, SegmentLimit, TaskDeclaration,
    TaskOptionsSpec, WaitTarget, WorkflowDeclaration, WorkflowRunDeadline,
    WorkflowVersionDeclaration, TEST_DURABLE_SEGMENT_LIMIT,
};
use crate::catalog::WorkflowRunState;
use crate::core::task::SendOnce;
use crate::test_support::TestDatabase;
use crate::workflow_engine::durable::{
    DurableBodyResult, DurableContext, DurableSleepRequest, DurableStepOutcome, DurableTaskRequest,
};
use crate::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphBuildContext, GraphBuildUserError, GraphEdge, GraphEndRule, GraphNodeSpec,
    GraphTaskNodeSpec,
};

pub(super) const ECHO: &str = "t.echo";
pub(super) const BLOCKING: &str = "t.blocking";
pub(super) const WRITE_STEP: &str = "t.write";
pub(super) const TASK_FLOW: &str = "wf.task";
pub(super) const SLEEP_FLOW: &str = "wf.sleep";
pub(super) const WRITE_FLOW: &str = "wf.write";
pub(super) const PANIC_FLOW: &str = "wf.panic";
pub(super) const GRAPH_FLOW: &str = "wf.graph";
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
    let queued = kind == TaskKind::Queued;
    TaskDeclaration {
        name: name.to_owned(),
        kind,
        queue_name: queued.then(|| "default".to_owned()),
        execution_mode: queued.then_some(ExecutionMode::SharedAsync),
        options: TaskOptionsSpec::from_encoded(b"{}".to_vec()),
        run_limit: None,
        published_value_names: Vec::new(),
    }
}

fn version(name: &str, form_steps: Vec<WaitTarget>) -> WorkflowVersionDeclaration {
    WorkflowVersionDeclaration {
        workflow_name: name.to_owned(),
        segment_limit: TEST_DURABLE_SEGMENT_LIMIT,
        version: 1,
        wake_up_queue: "default".to_owned(),
        wake_up_priority: 50,
        execution_mode: ExecutionMode::SharedAsync,
        run_limit: None,
        run_deadline: WorkflowRunDeadline::NoDeadline,
        run_hooks: Vec::new(),
        step_definitions: form_steps,
        observed_definitions: Vec::new(),
        sent_definitions: Vec::new(),
        signals: Vec::new(),
    }
}

const DURABLE_FLOWS: [&str; 8] = [
    SEGMENT_FLOW,
    TASK_FLOW,
    SLEEP_FLOW,
    WRITE_FLOW,
    PANIC_FLOW,
    REPLAY_FLOW,
    REPLAY_FLOW_TWO,
    HOOK_FLOW,
];

fn workflow_declaration(name: &str, form: WorkflowForm) -> WorkflowDeclaration {
    WorkflowDeclaration {
        name: name.to_owned(),
        form,
        signals: Vec::new(),
        published_value_names: Vec::new(),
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
    let mut graph = version(GRAPH_FLOW, every_step);
    graph.segment_limit = SegmentLimit::NoSegments;
    versions.push(graph);
    versions
}

fn app() -> AppDefinitions {
    AppDefinitions {
        retention_classes: vec![task_class(), workflow_class()],
        error_codes: vec!["FAKE".to_owned()],
        run_limits: Vec::new(),
        tasks: vec![
            task(ECHO, TaskKind::Queued),
            task(BLOCKING, TaskKind::Queued),
            task(HOOK_TASK, TaskKind::Queued),
            task(WRITE_STEP, TaskKind::DatabaseStep),
        ],
        workflows: workflow_declarations(),
        workflow_versions: version_declarations(),
        code_schedules: Vec::new(),
        cluster_settings: ClusterSettingsDeclaration {
            stored_value_limit: 1_048_576,
            cluster_cap: None,
            cluster_cap_stripes: None,
            worker_snapshot_days: 7,
            incident_record_days: 30,
            request_record_days: 7,
            batches_at_once: 4,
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

fn durable(
    body: impl for<'a> Fn(&'a mut DurableContext, RuntimeEnvironment) -> DurableBodyFuture<'a>
        + Send
        + Sync
        + 'static,
) -> DurableBody {
    Arc::new(body)
}

fn task_flow() -> DurableBody {
    durable(|ctx, _environment| {
        Box::pin(async move {
            let input = ctx.input().to_vec();
            let step = ctx.run_task(DurableTaskRequest::new(ECHO, input)).await?;
            match step {
                DurableStepOutcome::Succeeded(_) => {
                    Ok(DurableBodyResult::Completed(FLOW_OUTPUT.to_vec()))
                }
                other @ (DurableStepOutcome::Failed { .. }
                | DurableStepOutcome::Cancelled
                | DurableStepOutcome::Released) => {
                    panic!("the echo step did not succeed: {other:?}")
                }
            }
        })
    })
}

/// Two segments: the first runs an echo step on its input and carries the
/// text `2` into the second, which runs the same step and completes.
fn segment_flow() -> DurableBody {
    durable(|ctx, _environment| {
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
                    | DurableStepOutcome::Cancelled
                    | DurableStepOutcome::Released),
                    _,
                ) => panic!("the echo step did not succeed: {other:?}"),
            }
        })
    })
}

fn sleep_flow() -> DurableBody {
    durable(|ctx, _environment| {
        Box::pin(async move {
            ctx.sleep(DurableSleepRequest::after(SLEEP_LENGTH)).await?;
            Ok(DurableBodyResult::Completed(FLOW_OUTPUT.to_vec()))
        })
    })
}

fn write_flow() -> DurableBody {
    durable(|ctx, environment| {
        Box::pin(async move {
            let config = Default::default();
            let _step = environment
                .database_step(ctx, WRITE_STEP, b"1".to_vec(), config)
                .await?;
            Ok(DurableBodyResult::Completed(FLOW_OUTPUT.to_vec()))
        })
    })
}

fn panic_flow() -> DurableBody {
    durable(|_ctx, _environment| Box::pin(async move { panic!("the body of the flow breaks") }))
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

pub(super) fn replay_flow(variant: ReplayVariant) -> DurableBody {
    durable(move |ctx, _environment| {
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

fn hooked_flow() -> DurableBody {
    durable(|_ctx, _environment| {
        Box::pin(async { Ok(DurableBodyResult::Completed(FLOW_OUTPUT.to_vec())) })
    })
}

fn hook_flow(texts: HookTexts) -> DurableBody {
    durable(move |ctx, _environment| {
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

pub(super) fn code_with_hooks(
    first: ReplayVariant,
    second: ReplayVariant,
    texts: HookTexts,
) -> WorkflowCode {
    WorkflowCode::new()
        .durable(HOOKED_FLOW, 1, hooked_flow())
        .durable(HOOK_FLOW, 1, hook_flow(texts))
        .durable(TASK_FLOW, 1, task_flow())
        .durable(SEGMENT_FLOW, 1, segment_flow())
        .durable(SLEEP_FLOW, 1, sleep_flow())
        .durable(WRITE_FLOW, 1, write_flow())
        .durable(PANIC_FLOW, 1, panic_flow())
        .durable(REPLAY_FLOW, 1, replay_flow(first))
        .durable(REPLAY_FLOW_TWO, 1, replay_flow(second))
        .graph(GRAPH_FLOW, 1, Arc::new(single_node_graph))
}

fn single_node_graph(_ctx: &GraphBuildContext) -> Result<GraphBlueprint, GraphBuildUserError> {
    Ok(GraphBlueprint {
        nodes: vec![GraphNodeSpec::task(
            0,
            "only",
            GraphTaskNodeSpec::new(ECHO),
            vec![],
        )],
        end: GraphEndRule::all_of(Some(0), vec![GraphEdge::succeeded(0)]),
    })
}

fn echo_stand_in() -> AsyncStandIn {
    Arc::new(|view| Box::pin(async move { StandInResult::Completed(view.input) }))
}

fn blocking_stand_in() -> BlockingStandIn {
    Arc::new(|view| StandInResult::Completed(view.input))
}

fn write_stand_in() -> DatabaseStepStandIn {
    Arc::new(|_tx, input| Box::pin(async move { Ok(input) }))
}

pub(super) fn definitions() -> TestDefinitions {
    definitions_with_hooks(HookTexts::default())
}

pub(super) fn definitions_with_hooks(texts: HookTexts) -> TestDefinitions {
    let stand_ins = StandIns::new();
    let hook_texts = Arc::clone(&texts);
    stand_ins.set_async(
        HOOK_TASK,
        Arc::new(move |view| {
            let texts = Arc::clone(&hook_texts);
            Box::pin(async move {
                let text = String::from_utf8_lossy(&view.input).into_owned();
                texts
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push(text);
                StandInResult::Completed(view.input)
            })
        }),
    );
    stand_ins.set_async(ECHO, echo_stand_in());
    stand_ins.set_blocking(BLOCKING, blocking_stand_in());
    stand_ins.set_database_step(WRITE_STEP, write_stand_in());
    let code = code_with_hooks(ReplayVariant::Recorded, ReplayVariant::Recorded, texts);
    TestDefinitions {
        app: app(),
        queues: Vec::new(),
        stand_ins,
        code,
    }
}

/// A runtime on a fresh empty database.
pub(super) async fn runtime_on(database: &TestDatabase) -> TestRuntime {
    runtime_with(definitions(), database).await
}

pub(super) async fn runtime_with(
    definitions: TestDefinitions,
    database: &TestDatabase,
) -> TestRuntime {
    match TestRuntime::create(definitions, database.url()).await {
        Ok(runtime) => runtime,
        Err(refused) => panic!("the test runtime was refused: {refused}"),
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

pub(super) async fn send_echo(runtime: &TestRuntime, input: &[u8]) -> Uuid {
    let class = class_of(runtime, RetentionFamily::Task).await;
    let item = TaskSendItem::new(ECHO, class, input.to_vec());
    match runtime.send_task(&item, SendMode::Fresh).await {
        Ok(answer) => sent_id(&answer.item),
        Err(refused) => panic!("the send failed: {refused}"),
    }
}

pub(super) fn sent_id(outcome: &SendItemOutcome) -> Uuid {
    match outcome {
        SendItemOutcome::Sent { task_run_id, .. }
        | SendItemOutcome::Replayed { task_run_id, .. } => *task_run_id,
    }
}

pub(super) async fn start_flow(runtime: &TestRuntime, name: &str) -> Uuid {
    let class = class_of(runtime, RetentionFamily::Workflow).await;
    let item = WorkflowStartItem::new(name, Some(1), class, b"{}".to_vec());
    match runtime.start_workflow(&item, StartMode::Fresh).await {
        Ok(answer) => match answer.item {
            crate::broker::workflow_start::StartWorkflowItemOutcome::Started {
                workflow_run_id,
                ..
            } => workflow_run_id,
            other => panic!("the start did not start a run: {other:?}"),
        },
        Err(refused) => panic!("the start failed: {refused}"),
    }
}

/// The outcome code of the end row of a task run, if it ended.
pub(super) async fn end_outcome(database: &TestDatabase, id: Uuid) -> Option<i16> {
    database
        .client()
        .query_opt(
            "SELECT outcome FROM horsies.horsies_task_run_ends WHERE task_run_id = $1",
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
            "SELECT state FROM horsies.horsies_workflow_runs WHERE id = $1",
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
        .query_one("SELECT to_regnamespace('horsies') IS NOT NULL", &[])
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
            "SELECT obj_description('horsies'::regnamespace, 'pg_namespace') = 'horsies test runtime schema'",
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
    let database = TestDatabase::create().await;
    let relations =
        "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
                     WHERE n.nspname = 'horsies'";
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
            "CREATE SCHEMA horsies; \
             COMMENT ON SCHEMA horsies IS 'horsies test runtime schema'; \
             CREATE TABLE horsies.horsies_half_installed (only_column integer)",
        )
        .await
        .expect("make the half installed schema");
    let runtime = runtime_on(&database).await;
    let leftover: bool = database
        .client()
        .query_one(
            "SELECT to_regclass('horsies.horsies_half_installed') IS NOT NULL",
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
        .query_one("SELECT count(*) FROM horsies.horsies_attempt_queue", &[])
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
    for refused in [0, RUN_UNTIL_IDLE_STEPS_MAXIMUM + 1] {
        assert!(matches!(
            runtime.run_until_idle(refused).await,
            Err(RunUntilIdleError::MaxStepsOutOfRange { .. })
        ));
    }
    let (first, second) = (
        send_echo(&runtime, b"1").await,
        send_echo(&runtime, b"2").await,
    );
    assert!(matches!(
        runtime.run_until_idle(1).await,
        Err(RunUntilIdleError::StepLimitReached { max_steps: 1 })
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

/// Async, blocking and database step stand-ins run in place of the bodies.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stand_in_bodies_of_every_kind_run_and_a_later_one_replaces_the_first() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_on(&database).await;
    runtime
        .with_body(
            ECHO,
            Arc::new(|_view| {
                Box::pin(async {
                    StandInResult::Failed(StandInFailure {
                        error_code: "FAKE".to_owned(),
                        error_message: None,
                        error_data: None,
                    })
                })
            }),
        )
        .expect("the echo task is declared");
    let failed = send_echo(&runtime, b"1").await;
    idle(&runtime).await;
    assert_eq!(end_outcome(&database, failed).await, Some(2), "failed");
    let class = class_of(&runtime, RetentionFamily::Task).await;
    let item = TaskSendItem::new(BLOCKING, class, b"2".to_vec());
    let sent = runtime
        .send_task(&item, SendMode::Fresh)
        .await
        .expect("send");
    idle(&runtime).await;
    assert_eq!(end_outcome(&database, sent_id(&sent.item)).await, Some(1));
    let run = start_flow(&runtime, WRITE_FLOW).await;
    idle(&runtime).await;
    assert_eq!(
        workflow_state(&database, run).await,
        WorkflowRunState::Completed
    );
    assert_eq!(
        runtime.with_body("t.unknown", echo_stand_in()),
        Err(StandInRefused::NoQueuedTask {
            task_name: "t.unknown".to_owned()
        })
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

/// The reply of a committed send is lost; a repeat finds it applied.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lost_reply_leaves_the_send_committed_and_a_repeat_finds_it_applied() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_on(&database).await;
    let class = class_of(&runtime, RetentionFamily::Task).await;
    let mut item = TaskSendItem::new(ECHO, class, b"1".to_vec());
    item.once = Some(SendOnce::new("order-1", 60).expect("key"));
    runtime.lose_next_reply(CallName::Send).expect("armed");
    let lost = runtime.send_task(&item, SendMode::Fresh).await;
    assert!(matches!(
        lost,
        Err(CallError::OutcomeUnknown {
            call: CallName::Send
        })
    ));
    let repeated = runtime
        .send_task(&item, SendMode::Repeat)
        .await
        .expect("repeat");
    let id = match repeated.item {
        SendItemOutcome::Replayed { task_run_id, .. } => task_run_id,
        SendItemOutcome::Sent { .. } => panic!("the repeat sent a second run"),
    };
    idle(&runtime).await;
    assert_eq!(
        end_outcome(&database, id).await,
        Some(1),
        "one run, ended once"
    );
    assert_eq!(
        runtime.lose_next_reply(CallName::SendBatch),
        Err(LoseReplyRefused::CallNotServed {
            call: CallName::SendBatch
        })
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
            "SELECT dead_at IS NOT NULL, reaped_at IS NOT NULL FROM horsies.horsies_workers \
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
    let class = class_of(&runtime, RetentionFamily::Task).await;
    let mut item = TaskSendItem::new(ECHO, class, b"1".to_vec());
    item.once = Some(SendOnce::new("k", 60).expect("key"));
    runtime.lose_next_reply(CallName::Send).expect("armed");
    assert!(matches!(
        runtime.send_task(&item, SendMode::Fresh).await,
        Err(CallError::OutcomeUnknown { .. })
    ));
    runtime.crash_at(CrashPoint::AfterBeginCommit);
    assert!(runtime.step().await.expect("the crashed step"));
    let repeated = runtime
        .send_task(&item, SendMode::Repeat)
        .await
        .expect("repeat");
    assert!(matches!(repeated.item, SendItemOutcome::Replayed { .. }));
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
    let class = class_of(&runtime, RetentionFamily::Task).await;
    let item = TaskSendItem::new(ECHO, class, b"1".to_vec());
    let sent = runtime
        .send_task(&item, SendMode::Fresh)
        .await
        .expect("the send");
    idle(&runtime).await;
    assert_eq!(end_outcome(&database, sent_id(&sent.item)).await, Some(1));
    runtime.close().await.expect("close");
}
