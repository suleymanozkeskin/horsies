//! The attempt relay end to end, on PostgreSQL, with real children: a task
//! body in a child of each kind writes output chunks, publishes a value and
//! reads it back, and the worker parent runs each call with the fence that it
//! holds for the run. The child opens no database connection.
//!
//! An inline step uses no relay: its child runs the calls of `attempt.app` on
//! its own pool, also when that pool is one connection.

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

use crate::client::ClientCore;
use perennial_core_model::catalog::{RunEndKind, WorkflowRunState};
use perennial_core_model::client_settings::app_settings::SendsAndStarts;
use perennial_core_model::core::declarations::AppDefinitions;
use perennial_core_model::core::declarations::{TaskOptionsSpec, WaitTarget, WorkflowForm};
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_operations::client_calls::config::CheckedWorker;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::output_chunks::{
    read_output_chunks, OutputChunkData, ReadOutputChunksRequest, ReadOutputOutcome,
};
use perennial_core_store::history::reads::detail::DecodedValue;
use perennial_core_worker::worker::from_manifest::loss_tests::send_attempts_when_open;
use perennial_core_worker::worker::from_manifest::test_child::app_relay_bodies::{
    APP_RELAY_BLOCKING_TASK, APP_RELAY_FLOW, APP_RELAY_TASK,
};
use perennial_core_worker::worker::from_manifest::test_child::relay_bodies::{
    FIRST_CHUNK, PUBLISHED, RELAY_BLOCKING_TASK, RELAY_TASK, SECOND_CHUNK,
};
use perennial_core_worker::worker::from_manifest::test_child::LEAF_FLOW;
use perennial_core_worker::worker::from_manifest::tests::{ended_run, registered_class};
use perennial_core_worker::worker::from_manifest::wake_up_seat_tests::{
    app_definitions, Children, TestWorker, Workflow,
};
use perennial_core_worker::worker::from_manifest::wake_up_tests::{
    ended_workflow_run, start_when_open, steps_of, STEP_SUCCEEDED,
};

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
    run_with_output_limit(kind, None).await
}

/// As [`run_in`], for a task that declares the output limit `output_limit` in its stored options.
async fn run_with_output_limit(kind: Kind, output_limit: Option<u64>) -> Seen {
    let tasks = [(kind.task, kind.mode)];
    let mut definitions = app_definitions(&tasks, Vec::new());
    definitions.tasks[0].published_value_names = vec![VALUE_NAME.to_owned()];
    if let Some(bytes) = output_limit {
        let declared = &mut definitions.tasks[0].options;
        let mut options: Value =
            serde_json::from_slice(&declared.encoded).expect("the stored options are JSON");
        options["output_limit"] = json!(bytes);
        *declared = TaskOptionsSpec::from_encoded(options.to_string().into_bytes());
    }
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
            "SELECT count(*) FROM perennial.perennial_task_run_published_values \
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

/// The worker holds the output limit that the task declared, for a child of each kind: the second
/// chunk of the body would pass it, so the end marker takes its place, and the body goes on to its
/// end. The body sees nothing of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_task_that_passes_its_output_limit_is_cut_there_and_goes_on() {
    // the first chunk with its header byte and its row takes 124 bytes, both chunks take 241
    const LIMIT: u64 = 200;
    for kind in [isolated(RELAY_TASK), shared_async(), shared_thread()] {
        let mode = kind.mode;
        let seen = run_with_output_limit(kind, Some(LIMIT)).await;
        assert_eq!(
            seen.report["read"],
            String::from_utf8_lossy(PUBLISHED).as_ref(),
            "{mode:?}: the body went on after the cut: {}",
            seen.report
        );
        let request = ReadOutputChunksRequest::new(seen.run, seen.class, 1, 0);
        let read = read_output_chunks(&seen.worker.pool, StatementLog::Off, &request, None).await;
        let ReadOutputOutcome::Chunks { chunks, .. } = read.expect("the chunks read") else {
            panic!("{mode:?}: the leaf of the run exists");
        };
        let rows: Vec<_> = chunks.into_iter().map(|row| (row.seq, row.data)).collect();
        assert_eq!(
            rows,
            [
                (1, OutputChunkData::Decoded(FIRST_CHUNK.to_vec())),
                (2, OutputChunkData::EndMarker),
            ],
            "{mode:?}"
        );
        let (_stopped, _children) = seen.worker.stop().await;
    }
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
    use perennial_core_worker::worker::executor::supervisor::{
        ChildChannel, ChildExit, FrameWait, MailboxBound, ReapedExit, Spawner, CHILD_KILL_WAIT,
    };
    use std::num::NonZeroUsize;
    use std::time::Duration;

    let pid_directory = perennial_core_model::model_test_support::test_dir::TestDir::new();
    let command = perennial_core_worker::worker::from_manifest::test_child::core_test_child_command(
        pid_directory.path(),
    );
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

/// A client that registers `definitions` and serves the worker of the test,
/// with the setting `sends`: its connection settings are never used, because
/// the calls of an attempt run on the pools of the worker or of its child.
pub(super) fn client_of_the_worker(
    definitions: &AppDefinitions,
    sends: SendsAndStarts,
) -> ClientCore {
    use crate::client::client_core::tests::{checked_with_definitions, small_config};
    ClientCore::create(checked_with_definitions(
        small_config("postgresql://postgres@127.0.0.1:55433/never_connected"),
        sends,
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
    let client = client_of_the_worker(&definitions, SendsAndStarts::Allowed);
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

/// The kind of an inline step in `perennial_workflow_run_steps`.
const INLINE_STEP_KIND: i16 = 2;

/// An inline step that runs the `attempt.app` script: the mode of the wake-ups
/// that run it, its task with the mode that the task declares, and the children
/// of the worker.
struct InlineKind {
    wake_ups: ExecutionMode,
    task: &'static str,
    task_mode: ExecutionMode,
    children: Children,
}

/// An inline step in an isolated child, whose pool is one connection. A shared
/// child serves the queued runs of the task.
fn inline_in_isolated(task: &'static str, task_mode: ExecutionMode) -> InlineKind {
    InlineKind {
        wake_ups: ExecutionMode::Isolated,
        task,
        task_mode,
        children: Children {
            isolated: 1,
            shared_async: u32::from(task_mode == ExecutionMode::SharedAsync),
            shared_thread: u32::from(task_mode == ExecutionMode::SharedThread),
        },
    }
}

/// An inline step in a shared child of the mode `mode`.
fn inline_in_shared(task: &'static str, mode: ExecutionMode) -> InlineKind {
    InlineKind {
        wake_ups: mode,
        children: Children {
            isolated: 0,
            ..inline_in_isolated(task, mode).children
        },
        ..inline_in_isolated(task, mode)
    }
}

/// Runs the `attempt.app` script as an inline step of a durable function, on a
/// worker that a client with the setting `sends` serves, and reads what the
/// step reported. The run is the task run of the step.
async fn run_app_in_an_inline_step(kind: InlineKind, sends: SendsAndStarts) -> Seen {
    let tasks = [(kind.task, kind.task_mode)];
    let flow = |name: &'static str, steps: Vec<WaitTarget>| Workflow {
        name,
        form: WorkflowForm::DurableFunction,
        mode: kind.wake_ups,
        steps,
    };
    let workflows = vec![
        flow(APP_RELAY_FLOW, vec![WaitTarget::Task(kind.task.to_owned())]),
        flow(LEAF_FLOW, Vec::new()),
    ];
    let definitions = app_definitions(&tasks, workflows);
    let client = client_of_the_worker(&definitions, sends);
    let worker =
        TestWorker::start_serving_app(&kind.children, &tasks, definitions, client.attempt_app())
            .await;
    let class = registered_class(&worker.database).await;
    let input = json!({"step": kind.task, "target": kind.task}).to_string();
    let flow_run =
        start_when_open(&worker.pool, APP_RELAY_FLOW, worker.class, input.as_bytes()).await;
    let detail = ended_workflow_run(&worker.pool, flow_run).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed, "{detail:?}");
    let Some(DecodedValue::Decoded(bytes)) = detail.result_or_error else {
        panic!("the durable function returned the report of its step");
    };
    let report: Value = serde_json::from_slice(&bytes).expect("the report is JSON");
    let steps = steps_of(&worker.database, flow_run).await;
    let [(INLINE_STEP_KIND, STEP_SUCCEEDED, Some(step_run))] = steps.as_slice() else {
        panic!("the durable function has one inline step, got {steps:?}");
    };
    Seen {
        report,
        run: *step_run,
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

/// The workflow runs of a database.
async fn workflow_runs_of(worker: &TestWorker) -> i64 {
    worker
        .database
        .client()
        .query_one(
            "SELECT count(*) FROM perennial.perennial_workflow_runs",
            &[],
        )
        .await
        .expect("count the workflow runs")
        .get(0)
}

/// The rows that the `attempt.app` calls of the body left: the send committed
/// once, and the command on the sent run is stored with the run that issued
/// it.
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
            "SELECT count(*) FROM perennial.perennial_task_runs WHERE id = $1",
            &sent
        )
        .await,
        1,
        "the send committed once"
    );
    assert_eq!(
        count_of(
            &seen.worker,
            "SELECT count(*) FROM perennial.perennial_operator_commands \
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
            "SELECT issued_by_run_id FROM perennial.perennial_operator_commands WHERE subject_id = $1",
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
            "SELECT count(*) FROM perennial.perennial_operator_commands WHERE subject_id = $1",
            &seen.run
        )
        .await,
        0,
        "the refused command on the own run is stored nowhere"
    );
}

/// Each `attempt.app` call of a body in a child process ran: the send and the
/// start committed once, the state read answered, a command on the own run was
/// refused, and a command on the sent run was stored with the issuing run.
async fn assert_app_calls_ran(seen: &Seen) {
    let report = &seen.report;
    for call in ["send", "start", "state", "sent_cancel"] {
        assert_eq!(report[call]["Ok"], "answered", "{call}: {report}");
    }
    let own_cancel = report["own_cancel"]["Err"].as_str().unwrap_or("answered");
    assert!(
        own_cancel.starts_with("CommandOnOwnRun:COMMAND_ON_OWN_RUN"),
        "a command on the own run is refused: {report}"
    );
    assert_ne!(
        report["pid"].as_u64(),
        Some(u64::from(std::process::id())),
        "the body ran in a child process"
    );
    assert_app_rows(seen).await;
}

/// The parent ran the calls of a queued attempt: the child opened no database
/// connection.
async fn assert_app_relayed(seen: Seen) {
    assert_app_calls_ran(&seen).await;
    assert_eq!(seen.report["connections_opened"], 0, "{}", seen.report);
    assert_eq!(
        workflow_runs_of(&seen.worker).await,
        1,
        "the start committed once"
    );
    let (_stopped, _children) = seen.worker.stop().await;
}

/// The child ran the calls of an inline step on its own pool. Gives the count
/// of the connections that the child opened.
async fn assert_app_ran_in_the_child(seen: Seen) -> u64 {
    assert_app_calls_ran(&seen).await;
    assert_eq!(
        workflow_runs_of(&seen.worker).await,
        2,
        "the durable function, and the start, which committed once"
    );
    let opened = seen.report["connections_opened"]
        .as_u64()
        .expect("the body counts the connections of its process");
    let (_stopped, _children) = seen.worker.stop().await;
    opened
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

/// An inline step of an isolated child calls `attempt.app` on the one
/// connection of the child. The wake-up holds no connection while the body
/// runs: a call that found it taken would wait for the checkout and be
/// refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn attempt_app_calls_work_from_an_async_inline_step_on_the_one_connection_of_its_child() {
    let kind = inline_in_isolated(APP_RELAY_TASK, ExecutionMode::SharedAsync);
    let seen = run_app_in_an_inline_step(kind, SendsAndStarts::Allowed).await;
    assert_eq!(assert_app_ran_in_the_child(seen).await, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn attempt_app_calls_work_from_a_blocking_inline_step_on_the_one_connection_of_its_child() {
    let kind = inline_in_isolated(APP_RELAY_BLOCKING_TASK, ExecutionMode::SharedThread);
    let seen = run_app_in_an_inline_step(kind, SendsAndStarts::Allowed).await;
    assert_eq!(assert_app_ran_in_the_child(seen).await, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn attempt_app_calls_work_from_an_inline_step_in_a_shared_async_child() {
    let kind = inline_in_shared(APP_RELAY_TASK, ExecutionMode::SharedAsync);
    let seen = run_app_in_an_inline_step(kind, SendsAndStarts::Allowed).await;
    let _opened = assert_app_ran_in_the_child(seen).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn attempt_app_calls_work_from_an_inline_step_in_a_shared_thread_child() {
    let kind = inline_in_shared(APP_RELAY_BLOCKING_TASK, ExecutionMode::SharedThread);
    let seen = run_app_in_an_inline_step(kind, SendsAndStarts::Allowed).await;
    let _opened = assert_app_ran_in_the_child(seen).await;
}

/// The child of a wake-up refuses by the setting of the client that serves its
/// worker, which the init frame carries: the send and the start of an inline
/// step are refused and make no run, and a read is answered.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_inline_step_in_a_child_makes_no_run_when_the_client_turned_the_sends_off() {
    let kind = inline_in_isolated(APP_RELAY_TASK, ExecutionMode::SharedAsync);
    let seen = run_app_in_an_inline_step(kind, SendsAndStarts::TurnedOff).await;
    let report = &seen.report;
    for call in ["send", "start"] {
        let refused = report[call]["Err"].as_str().unwrap_or("answered");
        assert!(
            refused.contains("SENDS_AND_STARTS_TURNED_OFF"),
            "{call}: {report}"
        );
    }
    assert_eq!(report["state"]["Ok"], "answered", "{report}");
    assert_eq!(
        workflow_runs_of(&seen.worker).await,
        1,
        "the durable function only"
    );
    let (_stopped, _children) = seen.worker.stop().await;
}
