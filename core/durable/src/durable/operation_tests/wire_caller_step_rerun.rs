//! The reruns that a database step makes. The wake-up and its step run on a
//! pool with one connection, and the step holds it, as in an isolated child
//! process: a read of the source on another connection waits for the whole
//! checkout bound, and the call is then refused.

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
use std::sync::{Arc, Mutex};

use serde_json::{json, Value};
use uuid::Uuid;

use crate::durable::{
    database_step_app_database, run_durable_wake_up, DatabaseStepBodyError, DatabaseStepConfig,
    DatabaseStepTarget, DatabaseStepTx, DurableBodyResult, DurableContext, DurableRunOptions,
    DurableStepOutcome, DurableTurnOutcome,
};
use crate::durable_test_support::graph_harness::{
    plain_stored, DurableBodyFuture, GraphTestHarness, HarnessConfig, RunningTestAttempt,
    TaskHandlerOutcome, WorkflowSpecConfig,
};
use perennial_core_model::catalog::TransientCode;
use perennial_core_model::core::client_family::ClientFamily;
use perennial_core_model::core::declarations::{EndHookDeadline, HookTargetSpec, WorkflowForm};
use perennial_core_model::core::fault_seam::IdClock;
use perennial_core_model::core::task::SendOnce;
use perennial_core_model::core::value_codec::CODEC_HEADER_PLAIN;
use perennial_core_model::refusal::{
    CallerStatementCause, NameKind, NamedTarget, Refusal, RefusalKind, RegisteredName, TaskRunId,
    WorkflowRunId,
};
use perennial_core_model::wire::scalars::Int;
use perennial_core_operations::operations::caller::task_send::{
    CallerRerunAnswer, RerunTaskRunInCaller,
};
use perennial_core_operations::operations::caller::workflow_start::RerunWorkflowRunInCaller;
use perennial_core_operations::operations::commands::OperatorReason;
use perennial_core_operations::operations::wire::families::caller::database::CallerDatabaseWire;
use perennial_core_operations::operations::wire::families::caller::InCaller;
use perennial_core_operations::operations::wire::families::sends::requests::{
    RerunTaskRunRequest, RerunWorkflowRunRequest, WorkflowTarget,
};
use perennial_core_operations::operations::wire::families::sends::values::OnceWire;
use perennial_core_operations::operations::wire::{WireCall, WireReply};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::{
    send_task, NoticeDrain, SendItemOutcome, SendMode,
};
use perennial_core_store::broker::pools::session_core_pool_for_test_url_with_timeout;
use perennial_core_store::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use perennial_core_store::history::identity::uuid7::{mint_task_id, mint_workflow_id};
use perennial_core_store::history::rerun::{CallerRerunOutcome, CallerWorkflowRerunOutcome};
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};

/// The durable function whose one step makes the reruns.
const STEP_FLOW: &str = "dur.step";
/// A durable function whose runs fail.
const SOURCE_FLOW: &str = "dur.source";
/// A graph whose end starts a run of `HOOK_TASK` and a run of `SOURCE_FLOW`.
const HOOKED_GRAPH: &str = "wf.hooked";
const HOOK_TASK: &str = "t.hook";
/// A task whose runs fail.
const SOURCE_TASK: &str = "t.fail";
/// The database step of `STEP_FLOW`.
const STEP: &str = "t.step";
/// The checkout bound of the pool with one connection: a call that asks for a
/// second connection is refused after it.
const CHECKOUT_BOUND_SECONDS: u32 = 3;

fn durable(name: &str) -> WorkflowSpecConfig {
    WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph(name)
    }
}

async fn harness() -> GraphTestHarness {
    let hooked = WorkflowSpecConfig::graph(HOOKED_GRAPH)
        .with_run_hook(HookTargetSpec::Task {
            task_name: HOOK_TASK.to_owned(),
            deadline: EndHookDeadline::NoDeadline,
        })
        .with_run_hook(HookTargetSpec::WorkflowVersion {
            workflow_name: SOURCE_FLOW.to_owned(),
            version: 1,
        });
    let config = HarnessConfig::default()
        .with_task(HOOK_TASK, None)
        .with_database_step_task(STEP)
        .with_workflow(durable(SOURCE_FLOW))
        .with_workflow(durable(STEP_FLOW))
        .with_workflow(hooked);
    let mut h = GraphTestHarness::new(config).await;
    h.register_builder(HOOKED_GRAPH, 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                1,
                "only",
                GraphTaskNodeSpec::new("t.a"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    h
}

fn fails(_ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        Ok(DurableBodyResult::Failed {
            error_code: "USER_ERR".to_owned(),
            error_message: None,
            error_data: None,
        })
    })
}

async fn fail_the_attempt(h: &GraphTestHarness, running: &RunningTestAttempt) {
    let failure = TaskHandlerOutcome::fail("BOOM", "the attempt of the test fails");
    h.finish_running_attempt(running, failure, None).await;
}

/// A failed run of `SOURCE_TASK` with the input `{"n":1}`.
async fn failed_task_run(h: &GraphTestHarness) -> Uuid {
    let item = TaskSendItem::new(SOURCE_TASK, h.task_class_id, b"{\"n\":1}".to_vec());
    let prepared = prepare_task_send(&item, &PrepareSendConfig::default()).expect("a valid send");
    let sent = send_task(
        &h.pool,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .expect("the send");
    let SendItemOutcome::Sent { task_run_id, .. } = sent.item else {
        panic!("the send answered {:?}", sent.item);
    };
    let running = h.claim_and_begin_one_task().await.expect("the sent run");
    assert_eq!(running.claimed.task_run_id, task_run_id);
    fail_the_attempt(h, &running).await;
    task_run_id
}

/// A failed run of `SOURCE_FLOW` with the input `{"n":7}`.
async fn failed_workflow_run(h: &GraphTestHarness) -> Uuid {
    let run = h.start_graph(SOURCE_FLOW, 1, b"{\"n\":7}").await;
    let report = h.durable_turn_of(SOURCE_FLOW, fails).await;
    assert!(matches!(report.outcome, DurableTurnOutcome::Failed { .. }));
    run
}

/// A completed run of `HOOKED_GRAPH` and the failed runs of its two end hooks.
struct FailedHookRuns {
    subject: Uuid,
    task: Uuid,
    workflow: Uuid,
}

async fn failed_hook_runs(h: &GraphTestHarness) -> FailedHookRuns {
    let subject = h.start_graph(HOOKED_GRAPH, 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("the build wake-up");
    let step = h.claim_and_begin_one_task().await.expect("the step task");
    let completed = TaskHandlerOutcome::Completed(b"7".to_vec());
    h.finish_running_attempt(&step, completed, None).await;
    let _ended = h.pump_one_wake_up(None).await.expect("the end wake-up");
    let hook = h.claim_and_begin_one_task().await.expect("the hook task");
    assert_eq!(hook.claimed.origin, 6, "the task run of a run hook");
    fail_the_attempt(h, &hook).await;
    let report = h.durable_turn_of(SOURCE_FLOW, fails).await;
    assert!(matches!(report.outcome, DurableTurnOutcome::Failed { .. }));
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let workflow = client
        .query_one(
            "SELECT id FROM perennial.perennial_workflow_runs WHERE hook_of_workflow_run_id = $1",
            &[&subject],
        )
        .await
        .expect("the workflow run of the hook")
        .get(0);
    FailedHookRuns {
        subject,
        task: hook.claimed.task_run_id,
        workflow,
    }
}

/// One rerun that the body of the step makes.
#[derive(Debug, Clone)]
enum StepRerun {
    Task(RerunTaskRunRequest),
    Workflow(RerunWorkflowRunRequest),
    /// The rerun of this task run through the wire entry of the step.
    TaskByWire(Uuid),
}

/// What the core answered to one rerun of the body.
#[derive(Debug)]
enum StepAnswer {
    Task(Result<CallerRerunAnswer, Refusal>),
    Workflow(Result<CallerWorkflowRerunOutcome, Refusal>),
    TaskByWire(WireReply),
}

/// How the body of the step ends after its reruns.
#[derive(Debug, Clone, Copy)]
enum StepEnd {
    Returns,
    Declares,
}

/// A task rerun by a ref made from an id.
fn of_task(source: Uuid) -> RerunTaskRunRequest {
    RerunTaskRunRequest {
        source: TaskRunId::new(source),
        reason: OperatorReason::new("again".to_owned()).expect("a reason"),
        key: None,
        trace: None,
        run: None,
        task: None,
    }
}

/// A workflow rerun by a ref of a durable function run made from an id.
fn of_durable_run(source: Uuid) -> RerunWorkflowRunRequest {
    RerunWorkflowRunRequest {
        source: WorkflowRunId::new(source),
        reason: OperatorReason::new("again".to_owned()).expect("a reason"),
        key: None,
        trace: None,
        run: None,
        workflow: None,
        form: Some(WorkflowForm::DurableFunction),
    }
}

fn key(text: &str) -> Option<OnceWire> {
    Some(OnceWire(SendOnce::new(text, 3_600).expect("a valid key")))
}

async fn answer_of(tx: &mut DatabaseStepTx<'_, '_>, rerun: StepRerun) -> StepAnswer {
    let database = CallerDatabaseWire::Engine;
    match rerun {
        StepRerun::Task(call) => {
            let request = InCaller { database, call };
            StepAnswer::Task(tx.run_caller::<RerunTaskRunInCaller>(request).await)
        }
        StepRerun::Workflow(call) => {
            let request = InCaller { database, call };
            StepAnswer::Workflow(tx.run_caller::<RerunWorkflowRunInCaller>(request).await)
        }
        StepRerun::TaskByWire(source) => {
            let args = json!({
                "database": { "kind": "engine" },
                "call": { "source": source.to_string(), "reason": "again" },
            });
            let call = WireCall {
                meta: json!({ "op": "rerun_task_run_in_caller", "args": args })
                    .to_string()
                    .into_bytes(),
                values: Vec::new(),
            };
            StepAnswer::TaskByWire(tx.run_caller_wire(call, ClientFamily::Rust).await)
        }
    }
}

type StepBodyFuture<'a> =
    Pin<Box<dyn Future<Output = Result<Vec<u8>, DatabaseStepBodyError>> + Send + 'a>>;

/// A body that makes `reruns`, keeps each answer in `answers`, and ends as
/// `end`.
fn step_body(
    reruns: Vec<StepRerun>,
    answers: Arc<Mutex<Vec<StepAnswer>>>,
    end: StepEnd,
) -> impl for<'a, 'tx> FnMut(DatabaseStepTx<'a, 'tx>) -> StepBodyFuture<'a> + Send + 'static {
    move |mut tx| {
        let reruns = reruns.clone();
        let answers = Arc::clone(&answers);
        Box::pin(async move {
            for rerun in reruns {
                let answer = answer_of(&mut tx, rerun).await;
                answers.lock().expect("the answers").push(answer);
            }
            match end {
                StepEnd::Returns => Ok(b"\"done\"".to_vec()),
                StepEnd::Declares => Err(DatabaseStepBodyError::Declared {
                    error_code: "USER_ERR".to_owned(),
                    error_message: None,
                    error_data: None,
                }),
            }
        })
    }
}

fn result_of_run(step: DurableStepOutcome) -> DurableBodyResult {
    match step {
        DurableStepOutcome::Succeeded(output) => DurableBodyResult::Completed(output),
        DurableStepOutcome::Failed { error_code, .. } => DurableBodyResult::Failed {
            error_code,
            error_message: None,
            error_data: None,
        },
        other @ (DurableStepOutcome::Cancelled { .. } | DurableStepOutcome::KeptRunning { .. }) => {
            panic!("the database step ended as {other:?}")
        }
    }
}

/// Runs one wake-up of a new run of `STEP_FLOW` on a pool with one connection.
/// Its database step makes `reruns` and ends as `end`.
async fn step_turn(
    h: &GraphTestHarness,
    reruns: Vec<StepRerun>,
    end: StepEnd,
) -> (DurableTurnOutcome, Vec<StepAnswer>) {
    let _step_run = h.start_graph(STEP_FLOW, 1, b"{}").await;
    let begun = h.begin_next_wake_up_of(STEP_FLOW).await;
    let one_connection = Arc::new(session_core_pool_for_test_url_with_timeout(
        h.db.url(),
        1,
        CHECKOUT_BOUND_SECONDS,
    ));
    let target = DatabaseStepTarget {
        pool: Arc::clone(&one_connection),
        app_database: database_step_app_database(),
        ids: IdClock::Wall,
    };
    let answers = Arc::new(Mutex::new(Vec::new()));
    let body = step_body(reruns, Arc::clone(&answers), end);
    let report = run_durable_wake_up(
        Arc::clone(&one_connection),
        StatementLog::Off,
        &begun,
        &DurableRunOptions::for_test_url(h.db.url()),
        move |ctx| {
            Box::pin(async move {
                let config = DatabaseStepConfig::default();
                let step = ctx
                    .database_step(&target, STEP, b"{}".to_vec(), config, &[], body)
                    .await?;
                Ok(result_of_run(step))
            })
        },
    )
    .await
    .expect("the wake-up runs");
    one_connection.close();
    let given = std::mem::take(&mut *answers.lock().expect("the answers"));
    (report.outcome, given)
}

/// The refusal of the one rerun `rerun` of a step.
async fn refusal_in_a_step(h: &GraphTestHarness, rerun: StepRerun) -> RefusalKind {
    let (outcome, answers) = step_turn(h, vec![rerun], StepEnd::Declares).await;
    assert!(matches!(outcome, DurableTurnOutcome::Failed { .. }));
    match answers.into_iter().next() {
        Some(StepAnswer::Task(Err(refusal)) | StepAnswer::Workflow(Err(refusal))) => refusal.kind,
        other @ (None
        | Some(
            StepAnswer::Task(Ok(_)) | StepAnswer::Workflow(Ok(_)) | StepAnswer::TaskByWire(_),
        )) => {
            panic!("the rerun was not refused: {other:?}")
        }
    }
}

/// What a rerun stored for its new run.
#[derive(Debug, PartialEq, Eq)]
struct RerunRow {
    origin: i16,
    source: Option<Uuid>,
    chain_root: Option<Uuid>,
    class: i16,
    input: Vec<u8>,
}

async fn rerun_row(h: &GraphTestHarness, sql: &str, run: Uuid) -> RerunRow {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let row = client.query_one(sql, &[&run]).await.expect("the new run");
    RerunRow {
        origin: row.get(0),
        source: row.get(1),
        chain_root: row.get(2),
        class: row.get(3),
        input: row.get(4),
    }
}

const TASK_RUN: &str = "SELECT origin, rerun_of_task_run_id, rerun_root_task_run_id, \
                               retention_class_id, input \
                        FROM perennial.perennial_task_runs WHERE id = $1";
const WORKFLOW_RUN: &str = "SELECT origin, rerun_of_workflow_run_id, rerun_root_workflow_run_id, \
                                   retention_class_id, input \
                            FROM perennial.perennial_workflow_runs WHERE id = $1";

/// The committed task runs and workflow runs of reruns, and the held reruns.
async fn committed_reruns(h: &GraphTestHarness) -> (i64, i64, i64) {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let row = client
        .query_one(
            "SELECT (SELECT count(*) FROM perennial.perennial_task_runs WHERE origin = 3), \
                    (SELECT count(*) FROM perennial.perennial_workflow_runs WHERE origin = 4), \
                    (SELECT count(*) FROM perennial.perennial_caller_commands WHERE kind IN (4, 8))",
            &[],
        )
        .await
        .expect("the counts");
    (row.get(0), row.get(1), row.get(2))
}

/// The run that an inline task rerun wrote.
fn written_task_run(answer: &StepAnswer) -> Uuid {
    let StepAnswer::Task(Ok(CallerRerunAnswer::Engine(CallerRerunOutcome::Written {
        outcome: SendItemOutcome::Sent { task_run_id, .. },
        ..
    }))) = answer
    else {
        panic!("expected a written task rerun, got {answer:?}");
    };
    *task_run_id
}

/// The run that an inline workflow rerun wrote.
fn written_workflow_run(answer: &StepAnswer) -> Uuid {
    let StepAnswer::Workflow(Ok(CallerWorkflowRerunOutcome::Written {
        workflow_run_id, ..
    })) = answer
    else {
        panic!("expected a written workflow rerun, got {answer:?}");
    };
    *workflow_run_id
}

/// Checks the answers of a step that reran the task run `task` and the
/// workflow run `workflow`, first with no key and then with a key: the first
/// two wrote their run with the facts of the source, the last two are held.
async fn each_call_wrote_or_held_its_rerun(
    h: &GraphTestHarness,
    (task, workflow): (Uuid, Uuid),
    answers: &[StepAnswer],
) {
    assert_eq!(
        rerun_row(h, TASK_RUN, written_task_run(&answers[0])).await,
        RerunRow {
            origin: 3,
            source: Some(task),
            chain_root: Some(task),
            class: h.task_class_id,
            input: plain_stored(b"{\"n\":1}"),
        }
    );
    assert_eq!(
        rerun_row(h, WORKFLOW_RUN, written_workflow_run(&answers[1])).await,
        RerunRow {
            origin: 4,
            source: Some(workflow),
            chain_root: Some(workflow),
            class: h.workflow_class_id,
            input: plain_stored(b"{\"n\":7}"),
        }
    );
    assert!(
        matches!(
            &answers[2],
            StepAnswer::Task(Ok(CallerRerunAnswer::Engine(
                CallerRerunOutcome::Deferred { .. }
            )))
        ),
        "{:?}",
        answers[2]
    );
    assert!(
        matches!(
            &answers[3],
            StepAnswer::Workflow(Ok(CallerWorkflowRerunOutcome::Held { .. }))
        ),
        "{:?}",
        answers[3]
    );
}

#[tokio::test]
async fn a_database_step_with_one_connection_reruns_a_task_run_and_a_workflow_run() {
    let h = harness().await;
    let task = failed_task_run(&h).await;
    let workflow = failed_workflow_run(&h).await;
    let keyed_task = RerunTaskRunRequest {
        key: key("task-once"),
        ..of_task(task)
    };
    let keyed_workflow = RerunWorkflowRunRequest {
        key: key("workflow-once"),
        ..of_durable_run(workflow)
    };
    let reruns = vec![
        StepRerun::Task(of_task(task)),
        StepRerun::Workflow(of_durable_run(workflow)),
        StepRerun::Task(keyed_task),
        StepRerun::Workflow(keyed_workflow),
    ];
    let (failed, answers) = step_turn(&h, reruns.clone(), StepEnd::Declares).await;
    assert!(
        matches!(failed, DurableTurnOutcome::Failed { .. }),
        "{failed:?}"
    );
    let _written = written_task_run(&answers[0]);
    assert_eq!(
        committed_reruns(&h).await,
        (0, 0, 0),
        "a step that fails keeps no rerun"
    );

    let (completed, answers) = step_turn(&h, reruns, StepEnd::Returns).await;
    assert!(
        matches!(completed, DurableTurnOutcome::Completed { .. }),
        "{completed:?}: {answers:?}"
    );
    each_call_wrote_or_held_its_rerun(&h, (task, workflow), &answers).await;
    assert_eq!(
        committed_reruns(&h).await,
        (1, 1, 2),
        "a run of each kind, and the two keyed calls held"
    );
    h.teardown().await;
}

/// The subject and the run id of the end hook input text in the plain stored
/// value `stored`.
fn subject_of_input(stored: &[u8]) -> (Value, Value) {
    let text = stored
        .strip_prefix(&[CODEC_HEADER_PLAIN])
        .expect("a plain stored value");
    let input: Value = serde_json::from_slice(text).expect("the JSON of the input");
    (input["subject"].clone(), input["run_id"].clone())
}

/// The stored input of a hook run is a reference to the end of its subject,
/// and the step resolves it on its own transaction. The new task run has no
/// workflow run, so it is in the class of its task.
#[tokio::test]
async fn a_database_step_with_one_connection_reruns_the_runs_of_two_end_hooks() {
    let h = harness().await;
    let hooks = failed_hook_runs(&h).await;
    let reruns = vec![
        StepRerun::Task(of_task(hooks.task)),
        StepRerun::Workflow(of_durable_run(hooks.workflow)),
    ];
    let (completed, answers) = step_turn(&h, reruns, StepEnd::Returns).await;
    assert!(
        matches!(completed, DurableTurnOutcome::Completed { .. }),
        "{completed:?}: {answers:?}"
    );
    let task = rerun_row(&h, TASK_RUN, written_task_run(&answers[0])).await;
    let workflow = rerun_row(&h, WORKFLOW_RUN, written_workflow_run(&answers[1])).await;
    assert_eq!(
        (task.source, task.class),
        (Some(hooks.task), h.task_class_id)
    );
    assert_eq!(
        (workflow.source, workflow.class),
        (Some(hooks.workflow), h.workflow_class_id)
    );
    let subject = (json!("RUN_END"), json!(hooks.subject.to_string()));
    assert_eq!(subject_of_input(&task.input), subject);
    assert_eq!(subject_of_input(&workflow.input), subject);
    h.teardown().await;
}

fn name(text: &str) -> RegisteredName {
    RegisteredName::new(text.to_owned()).expect("a valid name")
}

/// The refusal of a run of the definition `found`.
fn run_of(kind: NameKind, found: &str) -> RefusalKind {
    RefusalKind::RunOfAnotherDefinition {
        found: NamedTarget {
            kind,
            name: name(found),
        },
    }
}

#[tokio::test]
async fn a_rerun_in_a_database_step_is_refused_for_a_source_that_its_ref_does_not_name() {
    let h = harness().await;
    let task = failed_task_run(&h).await;
    let workflow = failed_workflow_run(&h).await;
    let by_another_task = RerunTaskRunRequest {
        task: Some(name("t.a")),
        ..of_task(task)
    };
    let by_another_workflow = RerunWorkflowRunRequest {
        workflow: Some(WorkflowTarget {
            name: name(STEP_FLOW),
            version: Int(1),
            form: WorkflowForm::DurableFunction,
        }),
        ..of_durable_run(workflow)
    };
    let by_a_graph_ref = RerunWorkflowRunRequest {
        form: Some(WorkflowForm::Graph),
        ..of_durable_run(workflow)
    };
    let absent_task = mint_task_id().expect("an id");
    let absent_workflow = mint_workflow_id().expect("an id");
    let cases = [
        (
            StepRerun::Task(by_another_task),
            run_of(NameKind::Task, SOURCE_TASK),
        ),
        (
            StepRerun::Workflow(by_another_workflow),
            run_of(NameKind::Workflow, SOURCE_FLOW),
        ),
        (
            StepRerun::Workflow(by_a_graph_ref),
            run_of(NameKind::Workflow, SOURCE_FLOW),
        ),
        (
            StepRerun::Task(of_task(absent_task)),
            RefusalKind::RunNotFoundMayStillCommit,
        ),
        (
            StepRerun::Workflow(of_durable_run(absent_workflow)),
            RefusalKind::RunNotFoundMayStillCommit,
        ),
    ];
    for (rerun, refusal) in cases {
        assert_eq!(
            refusal_in_a_step(&h, rerun.clone()).await,
            refusal,
            "{rerun:?}"
        );
    }
    assert_eq!(committed_reruns(&h).await, (0, 0, 0));
    h.teardown().await;
}

/// Closes every open id range of the retention class `class`.
async fn close_id_ranges(h: &GraphTestHarness, class: i16) {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let closed = client
        .execute(
            "UPDATE perennial.perennial_partition_ranges \
             SET state = 2, closed_at = perennial.perennial_now() \
             WHERE retention_class_id = $1 AND state = 1",
            &[&class],
        )
        .await
        .expect("close the ranges");
    assert!(closed > 0, "the class has open ranges");
}

/// A fault of the Perennial database leaves the transaction of the step able
/// only to roll back, so the same call again is no answer: the refusal is a
/// failed caller transaction with the code of the fault as its cause, for a
/// typed call and for a wire call.
#[tokio::test]
async fn a_database_fault_in_a_call_of_a_database_step_is_a_failed_caller_transaction() {
    let h = harness().await;
    let task = failed_task_run(&h).await;
    close_id_ranges(&h, h.task_class_id).await;
    assert_eq!(
        refusal_in_a_step(&h, StepRerun::Task(of_task(task))).await,
        RefusalKind::CallerTransactionFailed {
            cause: CallerStatementCause::Transient(TransientCode::IdRangeNotOpen),
        }
    );
    let by_wire = vec![StepRerun::TaskByWire(task)];
    let (outcome, answers) = step_turn(&h, by_wire, StepEnd::Declares).await;
    assert!(matches!(outcome, DurableTurnOutcome::Failed { .. }));
    let [StepAnswer::TaskByWire(WireReply::Refused { meta })] = answers.as_slice() else {
        panic!("the wire call was not refused: {answers:?}");
    };
    let record: Value = serde_json::from_slice(meta).expect("the refusal record");
    assert_eq!(record["class"], "CallerTransactionFailed", "{record}");
    h.teardown().await;
}
