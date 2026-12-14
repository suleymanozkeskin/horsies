//! The attempt relay end to end, on PostgreSQL, with real children: a task
//! body in a child of each kind writes output chunks, publishes a value and
//! reads it back, and the worker parent runs each call with the fence that it
//! holds for the run. The child opens no database connection.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde_json::{json, Value};
use uuid::Uuid;

use super::loss_tests::send_attempts_when_open;
use super::test_child::app_relay_bodies::{APP_RELAY_BLOCKING_TASK, APP_RELAY_TASK};
use super::test_child::relay_bodies::{
    FIRST_CHUNK, PUBLISHED, RELAY_BLOCKING_TASK, RELAY_TASK, SECOND_CHUNK,
};
use super::test_child::LEAF_FLOW;
use super::tests::{ended_run, registered_class};
use super::wake_up_seat_tests::{app_definitions, Children, TestWorker, Workflow};
use super::AppDefinitions;
use crate::broker::core_rows::StatementLog;
use crate::broker::output_chunks::{
    read_output_chunks, OutputChunkData, ReadOutputChunksRequest, ReadOutputOutcome,
};
use crate::broker::registries::{ExecutionMode, WorkflowForm};
use crate::catalog::RunEndKind;
use crate::client::config::CheckedWorker;
use crate::client::{ClientCore, SendsAndStarts};
use crate::core::history::reads::detail::DecodedValue;

/// The name of the value that the relay tasks publish.
const VALUE_NAME: &str = "progress";

/// The children of one kind: one child, and the mode of the tasks that it
/// serves.
struct Kind {
    children: Children,
    mode: ExecutionMode,
    task: &'static str,
}

fn isolated(task: &'static str) -> Kind {
    Kind {
        children: Children {
            isolated: 1,
            shared_async: 0,
            shared_thread: 0,
        },
        mode: ExecutionMode::Isolated,
        task,
    }
}

fn shared_async() -> Kind {
    Kind {
        children: Children {
            isolated: 0,
            shared_async: 1,
            shared_thread: 0,
        },
        mode: ExecutionMode::SharedAsync,
        task: RELAY_TASK,
    }
}

fn shared_thread() -> Kind {
    Kind {
        children: Children {
            isolated: 0,
            shared_async: 0,
            shared_thread: 1,
        },
        mode: ExecutionMode::SharedThread,
        task: RELAY_BLOCKING_TASK,
    }
}

/// What the body of a relay task saw.
struct Seen {
    report: Value,
    run: Uuid,
    class: i16,
    worker: TestWorker,
}

/// Runs one relay task in a child of `kind` and reads what it reported.
async fn run_in(kind: Kind) -> Seen {
    let tasks = [(kind.task, kind.mode)];
    let mut definitions = app_definitions(&tasks, Vec::new());
    definitions.tasks[0].published_value_names = vec![VALUE_NAME.to_owned()];
    let worker = TestWorker::start_with(&kind.children, &tasks, definitions).await;
    let class = registered_class(&worker.database).await;
    let input = json!({"class": class, "name": VALUE_NAME}).to_string();
    let run = send_attempts_when_open(&worker.pool, kind.task, class, input.as_bytes(), 1).await;
    let record = ended_run(&worker.pool, run).await;
    assert_eq!(record.outcome, RunEndKind::Completed, "{record:?}");
    let Some(DecodedValue::Decoded(bytes)) = record.result else {
        panic!("the task returned a value");
    };
    let report: Value = serde_json::from_slice(&bytes).expect("the report is JSON");
    Seen {
        report,
        run,
        class,
        worker,
    }
}

async fn stored_chunks(seen: &Seen) -> Vec<(i32, Vec<u8>)> {
    let request = ReadOutputChunksRequest::new(seen.run, seen.class, 1, 0);
    let outcome = read_output_chunks(&seen.worker.pool, StatementLog::Off, &request, None)
        .await
        .expect("the chunks read");
    let ReadOutputOutcome::Chunks { chunks, .. } = outcome else {
        panic!("the leaf of the run exists");
    };
    chunks
        .into_iter()
        .map(|row| match row.data {
            OutputChunkData::Decoded(bytes) => (row.seq, bytes),
            OutputChunkData::EndMarker | OutputChunkData::Erased(_) => (row.seq, Vec::new()),
        })
        .collect()
}

/// The three attempt operations ran in the parent for the body, the values
/// are in the database, and the child opened no connection.
async fn assert_relayed(seen: Seen) {
    assert_eq!(
        stored_chunks(&seen).await,
        vec![(1, FIRST_CHUNK.to_vec()), (2, SECOND_CHUNK.to_vec())]
    );
    assert_eq!(
        seen.report["read"],
        String::from_utf8_lossy(PUBLISHED).as_ref(),
        "the body read back the value that it published: {}",
        seen.report
    );
    assert_eq!(
        seen.report["connections_opened"], 0,
        "the child opened no database connection: {}",
        seen.report
    );
    assert_ne!(
        seen.report["pid"].as_u64(),
        Some(u64::from(std::process::id())),
        "the body ran in a child process"
    );
    let published: i64 = seen
        .worker
        .database
        .client()
        .query_one(
            "SELECT count(*) FROM horsies.horsies_task_run_published_values \
             WHERE task_run_id = $1",
            &[&seen.run],
        )
        .await
        .expect("count the published values")
        .get(0);
    assert_eq!(published, 1);
    let (_stopped, _children) = seen.worker.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_attempt_operation_works_from_an_isolated_child_with_an_async_body() {
    assert_relayed(run_in(isolated(RELAY_TASK)).await).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_attempt_operation_works_from_an_isolated_child_with_a_blocking_body() {
    assert_relayed(run_in(isolated(RELAY_BLOCKING_TASK)).await).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_attempt_operation_works_from_a_shared_async_child() {
    assert_relayed(run_in(shared_async()).await).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_attempt_operation_works_from_a_shared_thread_child() {
    assert_relayed(run_in(shared_thread()).await).await;
}

/// The bytes of a frame whose metadata is `meta` and whose body is empty.
fn frame_bytes(meta: &str) -> Vec<u8> {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(
        &u32::try_from(meta.len())
            .expect("a short meta")
            .to_be_bytes(),
    );
    bytes.extend_from_slice(&0_u64.to_be_bytes());
    bytes.extend_from_slice(meta.as_bytes());
    bytes
}

/// The version handshake: a child that gets an init frame of protocol 12, the
/// version before the relay, ends with exit code 78 and serves nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_child_of_protocol_thirteen_that_gets_an_init_frame_of_protocol_twelve_exits_with_78() {
    use crate::worker::executor::supervisor::{
        ChildChannel, ChildExit, FrameWait, MailboxBound, ReapedExit, Spawner, CHILD_KILL_WAIT,
    };
    use std::num::NonZeroUsize;
    use std::time::Duration;

    let pid_directory = crate::worker::executor::slots::scripted::TestDir::new();
    let command = super::test_child::core_test_child_command(pid_directory.path());
    let spawner = Spawner::start().expect("the spawner starts");
    let spawned = spawner
        .handle()
        .spawn(command)
        .await
        .expect("the child starts");
    let mut channel = ChildChannel::attach(
        spawned,
        spawner.handle(),
        MailboxBound::for_seats(NonZeroUsize::MIN),
        CHILD_KILL_WAIT,
    )
    .expect("the socket joins the runtime");

    channel
        .send_raw(&frame_bytes(r#"{"kind":"init","protocol":12}"#))
        .await
        .expect("the init frame is written");
    let waited = channel.await_frame(Some(Duration::from_secs(60))).await;

    let FrameWait::Lost(lost) = waited else {
        panic!("the child answers no frame: {waited:?}");
    };
    assert_eq!(
        lost.exit,
        ChildExit::Reaped(ReapedExit::ExitedWith(78)),
        "{lost}"
    );
    let _exit = channel.dispose().await;
}

/// The kinds of child that `attempt.app` is called from, with the task of
/// each: a body of each kind in a child of its own, and one isolated child
/// for the wake-ups of the workflow that the body starts.
fn app_kinds() -> [Kind; 4] {
    let with_isolated = |kind: Kind, task: &'static str| Kind {
        children: Children {
            isolated: 1,
            ..kind.children
        },
        task,
        ..kind
    };
    [
        with_isolated(isolated(APP_RELAY_TASK), APP_RELAY_TASK),
        with_isolated(isolated(APP_RELAY_BLOCKING_TASK), APP_RELAY_BLOCKING_TASK),
        with_isolated(shared_async(), APP_RELAY_TASK),
        with_isolated(shared_thread(), APP_RELAY_BLOCKING_TASK),
    ]
}

/// A client that registers `definitions` and serves the worker of the test:
/// its connection settings are never used, because the calls of an attempt run
/// on the pools of the worker.
fn client_of_the_worker(definitions: &AppDefinitions) -> ClientCore {
    use crate::client::client_core::tests::{checked_with_definitions, small_config};
    ClientCore::create(checked_with_definitions(
        small_config("postgresql://postgres@127.0.0.1:55433/never_connected"),
        SendsAndStarts::Allowed,
        CheckedWorker::NoWorker,
        definitions.clone(),
    ))
}

/// Runs the `attempt.app` script in a child of `kind` and reads what it
/// reported.
async fn run_app_in(kind: Kind) -> Seen {
    let tasks = [(kind.task, kind.mode)];
    let workflows = vec![Workflow {
        name: LEAF_FLOW,
        form: WorkflowForm::DurableFunction,
        mode: ExecutionMode::Isolated,
        steps: Vec::new(),
    }];
    let definitions = app_definitions(&tasks, workflows);
    let client = client_of_the_worker(&definitions);
    let worker =
        TestWorker::start_serving_app(&kind.children, &tasks, definitions, client.attempt_app())
            .await;
    let class = registered_class(&worker.database).await;
    let input = json!({"target": kind.task}).to_string();
    let run = send_attempts_when_open(&worker.pool, kind.task, class, input.as_bytes(), 1).await;
    let record = ended_run(&worker.pool, run).await;
    assert_eq!(record.outcome, RunEndKind::Completed, "{record:?}");
    let Some(DecodedValue::Decoded(bytes)) = record.result else {
        panic!("the task returned a value");
    };
    let report: Value = serde_json::from_slice(&bytes).expect("the report is JSON");
    Seen {
        report,
        run,
        class,
        worker,
    }
}

/// The count of the rows that `statement` selects with `parameter`.
async fn count_of(worker: &TestWorker, statement: &str, parameter: &Uuid) -> i64 {
    worker
        .database
        .client()
        .query_one(statement, &[parameter])
        .await
        .expect("count the rows")
        .get(0)
}

/// The rows that the `attempt.app` calls of the body left: the send and the
/// start committed once, and the command on the sent run is stored with the
/// run that issued it.
async fn assert_app_rows(seen: &Seen) {
    let report = &seen.report;
    let sent: Uuid = report["sent_run"]
        .as_str()
        .expect("the send answered a run")
        .parse()
        .expect("a run id");
    assert_eq!(
        count_of(
            &seen.worker,
            "SELECT count(*) FROM horsies.horsies_task_runs WHERE id = $1",
            &sent
        )
        .await,
        1,
        "the send committed once"
    );
    let workflow_runs: i64 = seen
        .worker
        .database
        .client()
        .query_one("SELECT count(*) FROM horsies.horsies_workflow_runs", &[])
        .await
        .expect("count the workflow runs")
        .get(0);
    assert_eq!(workflow_runs, 1, "the start committed once");
    assert_eq!(
        count_of(
            &seen.worker,
            "SELECT count(*) FROM horsies.horsies_operator_commands \
             WHERE subject_id = $1 AND kind = 9 AND issued_by_run_id IS NOT NULL",
            &sent
        )
        .await,
        1,
        "the command on the sent run is stored once"
    );
    let issued_by: Uuid = seen
        .worker
        .database
        .client()
        .query_one(
            "SELECT issued_by_run_id FROM horsies.horsies_operator_commands WHERE subject_id = $1",
            &[&sent],
        )
        .await
        .expect("read the issuer")
        .get(0);
    assert_eq!(
        issued_by, seen.run,
        "the command names the run that issued it"
    );
    assert_eq!(
        count_of(
            &seen.worker,
            "SELECT count(*) FROM horsies.horsies_operator_commands WHERE subject_id = $1",
            &seen.run
        )
        .await,
        0,
        "the refused command on the own run is stored nowhere"
    );
}

/// Each `attempt.app` call of a body ran in the parent: the send and the start
/// committed once, the state read answered, a command on the own run was
/// refused, a command on the sent run was stored with the issuing run, and
/// the child opened no database connection.
async fn assert_app_relayed(seen: Seen) {
    let report = &seen.report;
    for call in ["send", "start", "state", "sent_cancel"] {
        assert_eq!(report[call]["Ok"], "answered", "{call}: {report}");
    }
    let own_cancel = report["own_cancel"]["Err"].as_str().unwrap_or("answered");
    assert!(
        own_cancel.starts_with("CommandOnOwnRun:COMMAND_ON_OWN_RUN"),
        "a command on the own run is refused: {report}"
    );
    assert_eq!(report["connections_opened"], 0, "{report}");
    assert_ne!(
        report["pid"].as_u64(),
        Some(u64::from(std::process::id())),
        "the body ran in a child process"
    );
    assert_app_rows(&seen).await;
    let (_stopped, _children) = seen.worker.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn attempt_app_calls_work_from_an_isolated_child_with_an_async_body() {
    let [kind, ..] = app_kinds();
    assert_app_relayed(run_app_in(kind).await).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn attempt_app_calls_work_from_an_isolated_child_with_a_blocking_body() {
    let [_, kind, ..] = app_kinds();
    assert_app_relayed(run_app_in(kind).await).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn attempt_app_calls_work_from_a_shared_async_child() {
    let [_, _, kind, _] = app_kinds();
    assert_app_relayed(run_app_in(kind).await).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn attempt_app_calls_work_from_a_shared_thread_child() {
    let [_, _, _, kind] = app_kinds();
    assert_app_relayed(run_app_in(kind).await).await;
}
