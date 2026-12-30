//! The wake-ups of a worker built from a manifest, on PostgreSQL 18.2 with
//! the core test child (the test binary started again in child mode, real
//! processes): a durable function runs end to end through the worker and
//! its children, and a child that dies during a wake-up is settled by the
//! one child exit path and the run goes on in its next wake-up. Each
//! graceful stop leaves no child process and no connection of the worker.
#![cfg_attr(
    not(test),
    allow(
        clippy::unwrap_used,
        clippy::wildcard_enum_match_arm,
        clippy::large_futures,
        clippy::large_stack_frames,
        unused_macros,
        reason = "test helpers, open to the tests of another crate"
    )
)]
#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::path::Path;

use serde_json::json;
use uuid::Uuid;

use super::serve_tests::{assert_stopped_clean, RunningWorker};
use super::test_child::{
    core_test_child_command, recorded_child_pids, CRASH_ONCE_FLOW, DURABLE_FLOW, ECHO_TASK,
    FLOW_OUTPUT,
};
use super::tests::{
    definitions, ended_run, other_connections, task_class, until, worker_document_on, BOOT_WAIT,
    CONNECTIONS_GONE_WAIT, END_WAIT, POLL,
};
use super::*;
use crate::worker::executor::slots::scripted::process_ended;
use perennial_core_db::db::CorePool;
use perennial_core_model::catalog::{RunEndKind, SeatEndCode, WorkflowRunState};
use perennial_core_model::core::child_command::ChildCommand;
use perennial_core_model::core::declarations::{
    RetentionClassDeclaration, RetentionFamily, RetentionKind, WaitTarget, WorkflowDeclaration,
    WorkflowForm, WorkflowRunDeadline, WorkflowVersionBody, WorkflowVersionDeclaration,
    TEST_DURABLE_SEGMENT_STEPS,
};
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::model_test_support::test_dir::TestDir;
use perennial_core_model::model_test_support::worker_manifests::parsed;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::NoticeDrain;
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::broker::workflow_reads::{
    read_workflow_run, WorkflowReadOutcome, WorkflowRunDetail,
};
use perennial_core_store::history::reads::detail::DecodedValue;
use perennial_core_store::test_support::TestDatabase;
use perennial_core_store::workflow_engine::start::{prepare_workflow_start, WorkflowStartItem};
use perennial_core_store::workflow_engine::start_statement::{
    start_workflow, StartMode, StartWorkflowError, StartWorkflowItemOutcome,
};

/// The step kinds of the durable flow, in step order: a queued task step,
/// a sleep, a recorded value.
const FLOW_STEP_KINDS: [i16; 3] = [1, 5, 9];
/// The stored state of a step that succeeded.
pub(crate) const STEP_SUCCEEDED: i16 = 4;

/// The version 1 of the durable function `name`: its wake-ups run on the
/// default queue in the isolated mode, and its steps may run the echo task.
pub(super) fn durable_version(name: &str) -> WorkflowVersionDeclaration {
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
        execution_mode: ExecutionMode::Isolated,
        run_limit: None,
        run_deadline: WorkflowRunDeadline::NoDeadline,
        run_hooks: Vec::new(),
        step_definitions: vec![WaitTarget::Task(ECHO_TASK.to_owned())],
        signals: Vec::new(),
        retention: Some(RetentionKind::Period { days: 14 }),
    }
}

/// The definitions of [`definitions`] with the two durable functions of the
/// core test child and the workflow class.
pub(super) fn durable_definitions() -> AppDefinitions {
    let mut definitions = definitions();
    definitions.retention_classes = vec![
        task_class(),
        RetentionClassDeclaration {
            family: RetentionFamily::Workflow,
            kind: RetentionKind::Period { days: 14 },
        },
    ];
    definitions.workflows = [DURABLE_FLOW, CRASH_ONCE_FLOW]
        .into_iter()
        .map(|name| WorkflowDeclaration {
            name: name.to_owned(),
            form: WorkflowForm::DurableFunction,
            signals: Vec::new(),
            published_value_names: Vec::new(),
        })
        .collect();
    definitions.workflow_versions = vec![
        durable_version(DURABLE_FLOW),
        durable_version(CRASH_ONCE_FLOW),
    ];
    definitions
}

/// The id of the registered workflow class, once the worker registered it.
pub(super) async fn workflow_class(database: &TestDatabase) -> i16 {
    tokio::time::timeout(BOOT_WAIT, async {
        loop {
            let row = database
                .client()
                .query_opt(
                    "SELECT retention_class_id FROM perennial.perennial_retention_classes \
                     WHERE family = $1 AND EXISTS (SELECT 1 FROM perennial.perennial_workers)",
                    &[&RetentionFamily::Workflow.as_i16()],
                )
                .await;
            match row {
                Ok(Some(row)) => break row.get::<_, i16>(0),
                Ok(None) | Err(_) => tokio::time::sleep(POLL).await,
            }
        }
    })
    .await
    .expect("the worker registers its definitions within the boot wait")
}

/// Starts one run of version 1 of `workflow` with `input` once the
/// partitions of its class are open.
pub(crate) async fn start_when_open(
    pool: &CorePool,
    workflow: &str,
    class: i16,
    input: &[u8],
) -> Uuid {
    let item = WorkflowStartItem::new(workflow, Some(1), class, input.to_vec());
    let prepared = prepare_workflow_start(&item, &Default::default()).expect("prepare");
    let started = tokio::time::timeout(BOOT_WAIT, async {
        loop {
            match start_workflow(
                pool,
                StatementLog::Off,
                NoticeDrain::LeaveInOutbox,
                &prepared,
                StartMode::Fresh,
            )
            .await
            {
                Err(StartWorkflowError::IdRangeNotOpen { .. }) => tokio::time::sleep(POLL).await,
                other => break other.expect("the start writes"),
            }
        }
    })
    .await
    .expect("the partitions open within the boot wait");
    match started.item {
        StartWorkflowItemOutcome::Started {
            workflow_run_id, ..
        } => workflow_run_id,
        other => panic!("expected Started, got {other:?}"),
    }
}

/// The run `run` once it ended.
pub(crate) async fn ended_workflow_run(pool: &CorePool, run: Uuid) -> WorkflowRunDetail {
    tokio::time::timeout(END_WAIT, async {
        loop {
            let read = read_workflow_run(pool, StatementLog::Off, run, None, None)
                .await
                .expect("read the run");
            match read {
                WorkflowReadOutcome::Found(detail) if detail.run.end_kind.is_some() => {
                    break detail
                }
                WorkflowReadOutcome::Found(_) | WorkflowReadOutcome::Absent(_) => {
                    tokio::time::sleep(POLL).await;
                }
            }
        }
    })
    .await
    .expect("the workflow run ends within the end wait")
}

/// The kind, the state and the task run of each step of `run`, in step
/// order.
pub(crate) async fn steps_of(database: &TestDatabase, run: Uuid) -> Vec<(i16, i16, Option<Uuid>)> {
    database
        .client()
        .query(
            "SELECT kind, state, task_run_id FROM perennial.perennial_workflow_run_steps \
             WHERE workflow_run_id = $1 ORDER BY step_seq",
            &[&run],
        )
        .await
        .expect("read the steps")
        .into_iter()
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .collect()
}

/// The seat end code and the exit kind of each wake-up record of `run`, in
/// generation order.
pub(super) async fn wake_up_records(
    database: &TestDatabase,
    run: Uuid,
) -> Vec<(SeatEndCode, Option<i16>)> {
    database
        .client()
        .query(
            "SELECT ended_how, exit_kind FROM perennial.perennial_workflow_run_wake_ups \
             WHERE workflow_run_id = $1 ORDER BY wake_up_generation",
            &[&run],
        )
        .await
        .expect("read the wake-up records")
        .into_iter()
        .map(|row| {
            let code: i16 = row.get(0);
            let ended_how = SeatEndCode::from_db_code(code).expect("a seat end code");
            (ended_how, row.get(1))
        })
        .collect()
}

/// Every child of `pid_directory` ended, and no connection of the worker is
/// left on `database`. Returns how many children ran.
pub(super) async fn assert_nothing_left(pid_directory: &Path, database: &TestDatabase) -> usize {
    let pids = recorded_child_pids(pid_directory);
    for pid in &pids {
        assert!(process_ended(*pid), "the child {pid} ended");
    }
    until(
        "the worker's connections are gone",
        CONNECTIONS_GONE_WAIT,
        || async move { other_connections(database).await == 0 },
    )
    .await;
    pids.len()
}

/// A worker built from a manifest and definitions runs a durable function
/// end to end in real child processes: its first wake-up starts the echo
/// task as a step and suspends; the task runs in a task child; the next
/// wake-up sleeps one second; the last records a value and returns. The run
/// ends completed with its output, its steps and wake-ups are in its
/// history, and the graceful stop leaves no child and no connection.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_durable_function_runs_end_to_end_through_a_worker_and_its_children() {
    let database = TestDatabase::create_empty().await;
    let pid_directory = TestDir::new();
    let command = core_test_child_command(pid_directory.path());
    let manifest = parsed(&worker_document_on(database.url(), &command));
    let worker = RunningWorker::start(manifest, durable_definitions());
    let class = workflow_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let run = start_when_open(&pool, DURABLE_FLOW, class, b"{}").await;

    let detail = ended_workflow_run(&pool, run).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    assert_eq!(
        detail.result_or_error,
        Some(DecodedValue::Decoded(FLOW_OUTPUT.to_vec()))
    );
    let steps = steps_of(&database, run).await;
    let kinds: Vec<i16> = steps.iter().map(|(kind, _, _)| *kind).collect();
    assert_eq!(kinds, FLOW_STEP_KINDS);
    assert!(steps.iter().all(|(_, state, _)| *state == STEP_SUCCEEDED));
    let Some((_, _, Some(task_run_id))) = steps.first() else {
        panic!("the first step has its task run: {steps:?}");
    };
    // The step's outcome row holds the task's output; the body returns only
    // when that output is its input.
    let task_end = ended_run(&pool, *task_run_id).await;
    assert_eq!(task_end.outcome, RunEndKind::Completed);
    let records = wake_up_records(&database, run).await;
    assert!(
        records.len() >= 3,
        "a wake-up per step and the end: {records:?}"
    );
    let (last, earlier) = records.split_last().expect("records");
    assert_eq!(last.0, SeatEndCode::WorkflowRunEnded);
    assert!(earlier
        .iter()
        .all(|(ended_how, _)| matches!(ended_how, SeatEndCode::Suspended | SeatEndCode::ReArmed)));
    pool.close();

    let stopped = worker.stop().await;
    assert_stopped_clean(&stopped);
    assert_eq!(stopped.wake_ups, UnhostedWakeUps::default());
    assert!(assert_nothing_left(pid_directory.path(), &database).await >= 1);
    database.drop().await;
}

/// A child that dies during a wake-up (its body ends the process) is an
/// exit of a fresh child with the wake-up as its one occupant: the one
/// child exit path records the wake-up crashed alone in a fresh child
/// (code 8, blamed, with the exit), moves the run to the isolated placement
/// for life and writes no incident (an incident needs two suspects of a
/// shared child). The entry is claimed again, the next wake-up runs in a new
/// child, and the run ends completed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_child_that_dies_during_a_wake_up_is_settled_once_and_the_next_wake_up_ends_the_run() {
    let database = TestDatabase::create_empty().await;
    let pid_directory = TestDir::new();
    let flags = TestDir::new();
    let flag = flags.file("crash-once");
    std::fs::write(&flag, b"").expect("write the crash flag");
    let command = core_test_child_command(pid_directory.path());
    let manifest = parsed(&worker_document_on(database.url(), &command));
    let worker = RunningWorker::start(manifest, durable_definitions());
    let class = workflow_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let input = json!({ "crash_flag": flag }).to_string();
    let run = start_when_open(&pool, CRASH_ONCE_FLOW, class, input.as_bytes()).await;

    let detail = ended_workflow_run(&pool, run).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    assert!(
        !Path::new(&flag).exists(),
        "the first wake-up took the flag"
    );
    let records = wake_up_records(&database, run).await;
    let first = records.first().expect("the record of the crashed wake-up");
    assert_eq!(
        *first,
        (SeatEndCode::CrashedAloneInFreshChildProcess, Some(1))
    );
    assert_eq!(
        records.last().map(|(ended_how, _)| *ended_how),
        Some(SeatEndCode::WorkflowRunEnded)
    );
    let placement: i16 = database
        .client()
        .query_one(
            "SELECT wake_up_placement FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("read the placement")
        .get(0);
    assert_eq!(placement, 2, "a blamed wake-up runs isolated for life");
    let incidents: i64 = database
        .client()
        .query_one(
            "SELECT count(*) FROM perennial.perennial_child_process_incidents",
            &[],
        )
        .await
        .expect("count the incidents")
        .get(0);
    assert_eq!(incidents, 0);
    pool.close();

    let stopped = worker.stop().await;
    assert_stopped_clean(&stopped);
    assert!(
        assert_nothing_left(pid_directory.path(), &database).await >= 2,
        "the dead child was replaced"
    );
    database.drop().await;
}

/// The durable function that the definitions of the worker have and that the
/// core test child has no body of: what a child sees that starts after a deploy
/// in place took a version away.
const FLOW_WITH_NO_CODE: &str = "app.flows.not_in_the_child";

/// A wake-up of a version whose code the child does not have goes back one time
/// and blames nobody: the worker takes no more wake-ups of the version, writes no
/// record, keeps the child, and runs its other workflows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wake_up_of_a_version_with_no_code_in_the_child_goes_back_and_blames_nobody() {
    let database = TestDatabase::create_empty().await;
    let pid_directory = TestDir::new();
    let command = core_test_child_command(pid_directory.path());
    let manifest = parsed(&worker_document_on(database.url(), &command));
    let mut definitions = durable_definitions();
    definitions.workflows.push(WorkflowDeclaration {
        name: FLOW_WITH_NO_CODE.to_owned(),
        form: WorkflowForm::DurableFunction,
        signals: Vec::new(),
        published_value_names: Vec::new(),
    });
    definitions
        .workflow_versions
        .push(durable_version(FLOW_WITH_NO_CODE));
    let worker = RunningWorker::start(manifest, definitions);
    let class = workflow_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);

    let left = start_when_open(&pool, FLOW_WITH_NO_CODE, class, b"{}").await;
    // The worker takes the older wake-up first; its counts at the end say what became of it.
    let other = start_when_open(&pool, DURABLE_FLOW, class, b"{}").await;
    let ended = ended_workflow_run(&pool, other).await;

    assert_eq!(ended.run.state, WorkflowRunState::Completed);
    assert_eq!(wake_up_records(&database, left).await, Vec::new());
    let read = read_workflow_run(&pool, StatementLog::Off, left, None, None)
        .await
        .expect("read the run");
    let WorkflowReadOutcome::Found(detail) = read else {
        panic!("the run is kept: {read:?}");
    };
    assert_eq!(detail.run.end_kind, None);
    pool.close();

    let stopped = worker.stop().await;
    assert_stopped_clean(&stopped);
    let released_once = UnhostedWakeUps {
        release_applied: 1,
        ..UnhostedWakeUps::default()
    };
    assert_eq!(stopped.wake_ups, released_once, "the worker took it once");
    let _children = assert_nothing_left(pid_directory.path(), &database).await;
    database.drop().await;
}

/// The trigger of the test below: the first insert of a wake-up record of a run
/// that ended (seat end code 4) raises, every later one passes. A sequence
/// counts across the rolled-back transaction. The test objects are in `public`,
/// named with it: the insert runs in a baseline function, whose search path is
/// the schema `perennial`.
const REFUSE_FIRST_RUN_END: &str = "\
    CREATE SEQUENCE public.test_run_end_inserts; \
    CREATE FUNCTION public.test_refuse_first_run_end() RETURNS trigger LANGUAGE plpgsql AS $$ \
    BEGIN \
        IF NEW.ended_how = 4 AND nextval('public.test_run_end_inserts') = 1 THEN \
            RAISE EXCEPTION 'the test refuses the first end of a run'; \
        END IF; \
        RETURN NEW; \
    END $$; \
    CREATE TRIGGER test_refuse_first_run_end BEFORE INSERT ON perennial.perennial_workflow_run_wake_ups \
        FOR EACH ROW EXECUTE FUNCTION public.test_refuse_first_run_end();";

/// The server refuses the end write of a wake-up one time, for a cause that
/// stays. The wake-up ends with the refused statement, below the crash limit. The
/// next wake-up, in the same child, ends the run.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_end_write_is_tried_again_in_the_same_child() {
    let database = TestDatabase::create_empty().await;
    let pid_directory = TestDir::new();
    let flags = TestDir::new();
    let command = core_test_child_command(pid_directory.path());
    let manifest = parsed(&worker_document_on(database.url(), &command));
    let worker = RunningWorker::start(manifest, durable_definitions());
    let class = workflow_class(&database).await;
    database
        .client()
        .batch_execute(REFUSE_FIRST_RUN_END)
        .await
        .expect("install the trigger that refuses the first run end");
    let pool = session_core_pool_for_test_url(database.url(), 2);
    // No flag file: the flow records its value and returns at once.
    let input = json!({ "crash_flag": flags.file("never-written") }).to_string();
    let run = start_when_open(&pool, CRASH_ONCE_FLOW, class, input.as_bytes()).await;

    let detail = ended_workflow_run(&pool, run).await;

    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    assert_eq!(
        wake_up_records(&database, run).await,
        vec![
            (SeatEndCode::DatabaseStatementRefused, None),
            (SeatEndCode::WorkflowRunEnded, None),
        ]
    );
    pool.close();
    let stopped = worker.stop().await;
    assert_stopped_clean(&stopped);
    assert_eq!(
        assert_nothing_left(pid_directory.path(), &database).await,
        1,
        "the refused write ended no child"
    );
    database.drop().await;
}

/// A worker whose definitions declare a workflow version needs the wake-up
/// crash limit of the recovery settings: with none, the start is refused
/// before any I/O. Pure.
#[test]
fn a_worker_of_workflows_without_a_wake_up_crash_limit_is_refused() {
    let command = ChildCommand {
        program: "/bin/true".into(),
        args: Vec::new(),
    };
    let url = "postgresql://perennial@127.0.0.1:1/perennial";
    let mut document = worker_document_on(url, &command);
    document["recovery"]["wake_up_crash_limit"] = json!({"kind": "NOT_SET"});
    let refused = super::boot::plan_of(
        &parsed(&document),
        &durable_definitions(),
        &ServedApp::NoClient,
    )
    .err()
    .expect("the plan is refused");
    assert!(
        matches!(
            refused,
            WorkerStartRefused::WakeUpPolicy(WakeUpPolicyRefused::CrashLimitNotSet { versions: 2 })
        ),
        "{refused}"
    );
    assert!(super::boot::plan_of(&parsed(&document), &definitions(), &ServedApp::NoClient).is_ok());
}
