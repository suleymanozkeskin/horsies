//! The LISTEN connection of a worker built from a manifest, on PostgreSQL
//! 18.2 with scripted children (real processes). Each owed notice is sent
//! as the pump of the handle that wrote it sends it, and each claim or
//! relay time is read on the database clock against the safety poll:
//!
//! - a send is claimed at its doorbell, well before the safety poll;
//! - a send to a paused queue waits while another queue claims, and the
//!   resume claims it at its notice;
//! - a held send of a caller's transaction is relayed at its relay notice,
//!   well before the safety pass of the relay loop: the notice that the test
//!   drains, the notice that the commit watch of a client's dispatch sends,
//!   and, with no watch, the notice that the next claim turn drains; a held send whose
//!   notice went out while no worker listened is relayed by the pass at the
//!   start of the next worker's relay loop, and one whose notice was lost by
//!   the safety pass of that loop;
//! - a limited send of a caller's transaction arrives at its limit and is
//!   claimed at the notice of its arrival, and a delayed limited run within
//!   one poll after its due time;
//! - the runs that wait for the changes of other runs are woken at the notice
//!   of the changes, also when one pass does not take all of them;
//! - the stop of a running task reaches its child by its notice; with the
//!   notice lost by a cut of the listener's connection, by the stop poll at
//!   the reconnect; with the notice never sent, by the stop poll after the
//!   next beat.
//!
//! Each graceful stop leaves no child process and no connection of the
//! worker.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::path::Path;
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde_json::{json, Value};
use uuid::Uuid;

use super::serve_tests::{
    assert_nothing_left, assert_stopped_clean, lines_of, operator_cancel, send_owed_notices,
    RunningWorker, ANSWER,
};
use super::tests::{
    definitions, ended_run, registered_class, send_item_when_open, send_named_when_open,
    send_when_open, until, worker_document_on, END_WAIT, TASK_NAME,
};
use super::*;
use crate::worker::cancel_router::StopRoutes;
use crate::worker::executor::slots::scripted::{
    child_answering_every_run, child_ending_its_run_at_a_cancel, taken_runs_log,
};
use crate::worker::relay::RELAY_LISTEN_SAFETY_PASS_EVERY;
use perennial_core_db::db::{CorePool, IsolationLevel, TypedStatement};
use perennial_core_model::catalog::RunEndKind;
use perennial_core_model::core::child_command::ChildCommand;
use perennial_core_model::core::config::app_databases::AppDatabaseName;
use perennial_core_model::core::declarations::{
    RetentionKind, RunLimitBinding, RunLimitDeclaration, RunLimitScope, RunLimitWhenFull,
    TaskDeclaration, TaskKind, TaskOptionsSpec, TaskPlacement,
};
use perennial_core_model::core::defaults::{CHANGE_NOTICE_BATCH, RELAY_NOTICE_CHANNEL};
use perennial_core_model::core::fault_seam::FaultSeam;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::core::task::SendOnce;
use perennial_core_model::core::worker_bounds::CLAIM_POLL_INTERVAL;
use perennial_core_model::model_test_support::test_dir::TestDir;
use perennial_core_model::model_test_support::worker_manifests::parsed;
use perennial_core_operations::operations::caller::task_send::{
    CallerSendAnswer, SendTaskInCaller,
};
use perennial_core_operations::operations::caller::test_adapter::TestCallerTransaction;
use perennial_core_operations::operations::dispatch_caller;
use perennial_core_operations::operations::sends::task_send::SendTask;
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::core_rows::{checkout_batch, StatementLog};
use perennial_core_store::broker::enqueue_task::SendMode;
use perennial_core_store::broker::outbox::{send_in_caller_tx, CallerSendOutcome};
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::broker::process_listener::CANCEL_CHANNEL;
use perennial_core_store::broker::queue_pauses::{
    pause_queue, resume_queue, QueuePauseOutcome, QueuePauseRequest, QueueResumeOutcome,
    QueueResumeRequest,
};
use perennial_core_store::broker::task_run_cancel::{cancel_task_run, CancelTaskRunOutcome};
use perennial_core_store::history::enqueue::{
    prepare_task_send, DeclaredRunLimitBinding, PrepareSendConfig, TaskSendDue, TaskSendItem,
};
use perennial_core_store::history::identity::uuid7::{mint_task_id, mint_workflow_id};
use perennial_core_store::test_support::fault_proxy::TaskFaultProxy;
use perennial_core_store::test_support::TestDatabase;

static TEST_CHECKOUT: TypedStatement =
    TypedStatement::new("from_manifest_notice_tests_checkout", "SELECT 1", &[]);

/// A beat interval past the length of a test: no stop poll after a beat
/// runs while a task is held (the first beat runs before any claim).
const BEAT_PAST_THE_TEST_MICROS: u32 = 60_000_000;
/// The shortest beat interval of a manifest.
const SHORTEST_BEAT_MICROS: u32 = 1_000_000;
/// The queue that a test pauses, claimed first.
const PAUSED_QUEUE: &str = "paused";
/// The queue that a test leaves open, claimed second.
const OPEN_QUEUE: &str = "open";
const PAUSED_QUEUE_TASK: &str = "app.tasks.on_paused";
const OPEN_QUEUE_TASK: &str = "app.tasks.on_open";
/// The task of [`definitions_with_a_limited_task`] that takes a place of the
/// run limit [`LIMIT`].
const LIMITED_TASK: &str = "app.tasks.limited";
const LIMIT: &str = "app.limits.shared";

/// The longest delay from a notice to the claim or the relay that it
/// wakes: a quarter of the safety poll, so a claim at the safety poll fails
/// it.
fn notice_bound() -> Duration {
    CLAIM_POLL_INTERVAL / 4
}

/// The time of the database clock.
async fn database_now(database: &TestDatabase) -> DateTime<Utc> {
    database
        .client()
        .query_one("SELECT perennial.perennial_now()", &[])
        .await
        .expect("read the database clock")
        .get(0)
}

/// The time of the claim of the final attempt of the ended `task_run_id`.
async fn claimed_at(database: &TestDatabase, task_run_id: Uuid) -> DateTime<Utc> {
    database
        .client()
        .query_one(
            "SELECT claimed_at FROM perennial.perennial_task_run_ends WHERE task_run_id = $1",
            &[&task_run_id],
        )
        .await
        .expect("read the claim time")
        .get(0)
}

/// The time from `from` to the claim of the final attempt of the ended
/// `task_run_id`, on the database clock.
async fn claim_delay(database: &TestDatabase, task_run_id: Uuid, from: DateTime<Utc>) -> Duration {
    (claimed_at(database, task_run_id).await - from)
        .to_std()
        .expect("the claim follows the send")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_send_is_claimed_at_its_doorbell_well_before_the_safety_poll() {
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let pid_file = dir.file("child.pid");
    let command = child_answering_every_run(Path::new(&pid_file), ANSWER);
    let manifest = parsed(&worker_document_on(database.url(), &command));
    let worker = RunningWorker::start(manifest, definitions());
    let class = registered_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let first = send_when_open(&pool, class, br#"{"n":1}"#).await;
    send_owed_notices(&database).await;
    let _first = ended_run(&pool, first).await;

    // The end of the first run freed its seat: the claim loop claimed once,
    // found nothing, and waits for its safety poll from about now.
    let sent_from = database_now(&database).await;
    let second = send_when_open(&pool, class, br#"{"n":2}"#).await;
    send_owed_notices(&database).await;
    let record = ended_run(&pool, second).await;
    pool.close();
    assert_eq!(record.outcome, RunEndKind::Completed);
    let delay = claim_delay(&database, second, sent_from).await;
    assert!(
        delay < notice_bound(),
        "claimed {delay:?} after the send; the safety poll is {CLAIM_POLL_INTERVAL:?}"
    );

    let stopped = worker.stop().await;
    assert_stopped_clean(&stopped);
    assert_eq!(stopped.stop_routes, StopRoutes::default());
    assert_nothing_left(Path::new(&pid_file), &[&database]).await;
    database.drop().await;
}

/// The declaration of the isolated task `name` on `queue`.
fn task_on(name: &str, queue: &str) -> TaskDeclaration {
    TaskDeclaration {
        name: name.to_owned(),
        placement: TaskPlacement::Queued {
            queue_name: queue.to_owned(),
            execution_mode: ExecutionMode::Isolated,
            run_limit: None,
            retention: Some(RetentionKind::Period { days: 14 }),
        },
        options: TaskOptionsSpec::from_encoded(b"{}".to_vec()),
        published_value_names: Vec::new(),
    }
}

/// The manifest of a worker on `url` whose children run `command` and that
/// serves [`PAUSED_QUEUE`] (claimed first) and [`OPEN_QUEUE`].
fn two_queue_document(url: &str, command: &ChildCommand) -> Value {
    let mut document = worker_document_on(url, command);
    let queue = |name: &str, priority: u32| json!({"name": name, "priority": priority, "max_concurrency": {"kind": "NO_LIMIT"}});
    document["claim"]["queues"] = json!({
        "kind": "CUSTOM",
        "queues": [queue(PAUSED_QUEUE, 1), queue(OPEN_QUEUE, 2)],
    });
    document
}

/// The state and the claim time of the attempt entry of `task_run_id`.
async fn attempt_entry(database: &TestDatabase, task_run_id: Uuid) -> (i16, Option<DateTime<Utc>>) {
    let row = database
        .client()
        .query_one(
            "SELECT state, claimed_at FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
            &[&task_run_id],
        )
        .await
        .expect("read the attempt entry");
    (row.get(0), row.get(1))
}

/// Pauses [`PAUSED_QUEUE`] with its notice owed, then sends it.
async fn pause_the_queue(pool: &CorePool, database: &TestDatabase) {
    let request = QueuePauseRequest {
        queue_name: PAUSED_QUEUE.to_owned(),
        command_id: mint_task_id().expect("a command id"),
        operator_reason: "a pause of the claims".to_owned(),
    };
    let paused = pause_queue(pool, StatementLog::Off, &request, None)
        .await
        .expect("the pause");
    assert!(
        matches!(paused, QueuePauseOutcome::Applied { .. }),
        "{paused:?}"
    );
    send_owed_notices(database).await;
}

/// Resumes [`PAUSED_QUEUE`] with its notices owed, then sends them.
async fn resume_the_queue(pool: &CorePool, database: &TestDatabase) {
    let request = QueueResumeRequest {
        queue_name: PAUSED_QUEUE.to_owned(),
        command_id: mint_task_id().expect("a command id"),
        operator_reason: "a resume of the claims".to_owned(),
    };
    let resumed = resume_queue(pool, StatementLog::Off, &request, None)
        .await
        .expect("the resume");
    assert!(
        matches!(resumed, QueueResumeOutcome::Applied { .. }),
        "{resumed:?}"
    );
    send_owed_notices(database).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_send_to_a_paused_queue_waits_while_another_queue_claims_and_its_resume_claims_it() {
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let pid_file = dir.file("child.pid");
    let command = child_answering_every_run(Path::new(&pid_file), ANSWER);
    let mut two_queue_definitions = definitions();
    two_queue_definitions.tasks = vec![
        task_on(PAUSED_QUEUE_TASK, PAUSED_QUEUE),
        task_on(OPEN_QUEUE_TASK, OPEN_QUEUE),
    ];
    let manifest = parsed(&two_queue_document(database.url(), &command));
    let worker = RunningWorker::start(manifest, two_queue_definitions);
    let class = registered_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    pause_the_queue(&pool, &database).await;

    let waiting = send_named_when_open(&pool, PAUSED_QUEUE_TASK, class, br#"{"n":1}"#).await;
    send_owed_notices(&database).await;
    let passing = send_named_when_open(&pool, OPEN_QUEUE_TASK, class, br#"{"n":2}"#).await;
    send_owed_notices(&database).await;
    assert_eq!(
        ended_run(&pool, passing).await.outcome,
        RunEndKind::Completed
    );
    assert_eq!(
        attempt_entry(&database, waiting).await,
        (1, None),
        "the claim of the later send of the open queue passed over the paused queue"
    );

    let resumed_from = database_now(&database).await;
    resume_the_queue(&pool, &database).await;
    let record = ended_run(&pool, waiting).await;
    pool.close();
    assert_eq!(record.outcome, RunEndKind::Completed);
    let delay = claim_delay(&database, waiting, resumed_from).await;
    assert!(
        delay < notice_bound(),
        "claimed {delay:?} after the resume; the safety poll is {CLAIM_POLL_INTERVAL:?}"
    );

    let stopped = worker.stop().await;
    assert_stopped_clean(&stopped);
    assert_nothing_left(Path::new(&pid_file), &[&database]).await;
    database.drop().await;
}

/// Sends `item` in a caller's transaction on the Perennial database and commits
/// it; returns its task run and what the call did.
async fn commit_send_in_caller_tx(
    pool: &CorePool,
    item: &TaskSendItem,
) -> (Uuid, CallerSendOutcome) {
    let prepared = prepare_task_send(item, &PrepareSendConfig::default()).expect("prepare");
    let deadline = pool.caller_work_deadline();
    let mut connection = checkout_batch(pool, &TEST_CHECKOUT, deadline)
        .await
        .expect("checkout");
    let mut transaction = connection
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let outcome = send_in_caller_tx(
        &mut transaction,
        StatementLog::Off,
        AppDatabaseName::parse("main").expect("a name"),
        &prepared,
        SendMode::Fresh,
        deadline,
    )
    .await
    .expect("the send in the caller's transaction");
    transaction.commit(deadline).await.expect("commit");
    (prepared.task_run_id, outcome)
}

/// Holds one keyed send of [`TASK_NAME`] in a caller's transaction on the
/// Perennial database and commits it; returns its task run.
async fn commit_held_send(pool: &CorePool, class: i16) -> Uuid {
    let mut item = TaskSendItem::new(TASK_NAME, class, br#"{"held":1}"#.to_vec());
    item.once = Some(SendOnce::forever("a-held-send").expect("a key"));
    let (task_run_id, held) = commit_send_in_caller_tx(pool, &item).await;
    assert!(
        matches!(held, CallerSendOutcome::Deferred { .. }),
        "a keyed send is held"
    );
    task_run_id
}

/// The apply time of the held command `command_id`.
async fn applied_at(database: &TestDatabase, command_id: Uuid) -> DateTime<Utc> {
    database
        .client()
        .query_one(
            "SELECT applied_at FROM perennial.perennial_caller_commands WHERE command_id = $1",
            &[&command_id],
        )
        .await
        .expect("read the held command")
        .get(0)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_send_is_relayed_at_its_relay_notice_well_before_the_recovery_turn() {
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let pid_file = dir.file("child.pid");
    let command = child_answering_every_run(Path::new(&pid_file), ANSWER);
    let manifest = parsed(&worker_document_on(database.url(), &command));
    let worker = RunningWorker::start(manifest, definitions());
    let class = registered_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let opened = send_when_open(&pool, class, br#"{"n":1}"#).await;
    send_owed_notices(&database).await;
    let _opened = ended_run(&pool, opened).await;

    let held_from = database_now(&database).await;
    let task_run_id = commit_held_send(&pool, class).await;
    send_owed_notices(&database).await;
    let record = ended_run(&pool, task_run_id).await;
    pool.close();
    assert_eq!(record.outcome, RunEndKind::Completed);
    let relayed_after = (applied_at(&database, task_run_id).await - held_from)
        .to_std()
        .expect("the relay follows the hold");
    assert!(
        relayed_after < notice_bound(),
        "relayed {relayed_after:?} after the hold; the safety pass of the relay loop comes \
         every {RELAY_LISTEN_SAFETY_PASS_EVERY:?}"
    );

    let stopped = worker.stop().await;
    assert_stopped_clean(&stopped);
    assert_nothing_left(Path::new(&pid_file), &[&database]).await;
    database.drop().await;
}

/// Holds one keyed send of [`TASK_NAME`] through a client's dispatch in a
/// caller's transaction on its own connection (as a driver adapter runs it)
/// and commits it; returns its task run and the client, whose watch of the
/// commit runs on.
async fn commit_held_send_of_a_client(url: &str, class: i16) -> (Uuid, Connected) {
    let on = Connected::for_test_url(url).await;
    let mut item = TaskSendItem::new(TASK_NAME, class, br#"{"held":2}"#.to_vec());
    item.once = Some(SendOnce::forever("a-held-send-of-a-client").expect("a key"));
    let prepared = prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepare");
    let task_run_id = prepared.task_run_id;
    let op = SendTaskInCaller::new(
        SendTask::of_prepared(prepared).expect("a send"),
        AppDatabaseName::parse("main").expect("a name"),
    );
    let mut caller = TestCallerTransaction::begin(url).await;
    let answer = dispatch_caller(&on, op, &mut caller, &FaultSeam::Production)
        .await
        .expect("the held send");
    assert!(
        matches!(
            answer,
            CallerSendAnswer::Engine(CallerSendOutcome::Deferred { .. })
        ),
        "a keyed send is held: {answer:?}"
    );
    caller.commit().await;
    (task_run_id, on)
}

/// Waits until no write of the worker is left from the run before: no
/// pending feed group (the feed sequencer moved them, and its drain ran) and
/// no owed notice. After it, a notice that a later commit owes is drained
/// only by the mechanism that the test pins, not by a write of that run.
async fn until_quiet(database: &TestDatabase) {
    until(
        "the worker moved the feed groups and drained the notices of the run before",
        END_WAIT,
        || async {
            let left: i64 = database
                .client()
                .query_one(
                    "SELECT (SELECT count(*) FROM perennial.perennial_feed_pending) \
                          + (SELECT count(*) FROM perennial.perennial_notice_outbox)",
                    &[],
                )
                .await
                .expect("read the pending feed groups and the owed notices")
                .get(0);
            left == 0
        },
    )
    .await;
}

/// A worker that served one send and waits for work, with nothing of that
/// send left to write: its pid file, the class of its task and a pool of the
/// test.
async fn idle_worker(
    database: &TestDatabase,
    dir: &TestDir,
) -> (RunningWorker, String, i16, CorePool) {
    idle_worker_of(definitions(), database, dir).await
}

/// As [`idle_worker`], for an app with the definitions `definitions`, one of
/// them the task [`TASK_NAME`].
async fn idle_worker_of(
    definitions: AppDefinitions,
    database: &TestDatabase,
    dir: &TestDir,
) -> (RunningWorker, String, i16, CorePool) {
    let pid_file = dir.file("child.pid");
    let command = child_answering_every_run(Path::new(&pid_file), ANSWER);
    let manifest = parsed(&worker_document_on(database.url(), &command));
    let worker = RunningWorker::start(manifest, definitions);
    let class = registered_class(database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let opened = send_when_open(&pool, class, br#"{"n":1}"#).await;
    send_owed_notices(database).await;
    let _opened = ended_run(&pool, opened).await;
    until_quiet(database).await;
    (worker, pid_file, class, pool)
}

/// The time from `held_from` to the apply of the held command of
/// `task_run_id`, after its run ended.
async fn relay_delay(
    database: &TestDatabase,
    pool: &CorePool,
    task_run_id: Uuid,
    held_from: DateTime<Utc>,
) -> Duration {
    let record = ended_run(pool, task_run_id).await;
    assert_eq!(record.outcome, RunEndKind::Completed);
    (applied_at(database, task_run_id).await - held_from)
        .to_std()
        .expect("the relay follows the hold")
}

/// The relay notice of a held call is owed in the caller's transaction; the
/// client's dispatch watches that transaction, and its commit drains the
/// notice. No drain of the test runs: the worker relays the call at that
/// notice, well before its safety poll.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_call_of_a_clients_transaction_is_relayed_at_the_notice_that_its_commit_sends() {
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let (worker, pid_file, class, pool) = idle_worker(&database, &dir).await;

    let held_from = database_now(&database).await;
    let (task_run_id, client) = commit_held_send_of_a_client(database.url(), class).await;
    let relayed_after = relay_delay(&database, &pool, task_run_id, held_from).await;
    pool.close();
    let _closed = client.close_own_pools().await;
    assert!(
        relayed_after < notice_bound(),
        "relayed {relayed_after:?} after the hold; the claim poll is {CLAIM_POLL_INTERVAL:?} and \
         the safety pass of the relay loop comes every {RELAY_LISTEN_SAFETY_PASS_EVERY:?}"
    );

    let stopped = worker.stop().await;
    assert_stopped_clean(&stopped);
    assert_nothing_left(Path::new(&pid_file), &[&database]).await;
    database.drop().await;
}

/// A held call whose commit no watch saw (here: held on the core's own
/// transaction, which no client dispatch watches) keeps its relay notice
/// owed. Each claim turn of the worker drains the owed notices of every
/// process, so the worker relays the call at its next claim turn: within
/// one claim poll.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_call_whose_commit_no_watch_saw_is_relayed_after_the_next_claim_turn() {
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let (worker, pid_file, class, pool) = idle_worker(&database, &dir).await;

    let held_from = database_now(&database).await;
    let task_run_id = commit_held_send(&pool, class).await;
    let relayed_after = relay_delay(&database, &pool, task_run_id, held_from).await;
    pool.close();
    let bound = CLAIM_POLL_INTERVAL + notice_bound();
    assert!(
        relayed_after < bound,
        "relayed {relayed_after:?} after the hold; a claim turn drains the owed notices within \
         {bound:?}"
    );

    let stopped = worker.stop().await;
    assert_stopped_clean(&stopped);
    assert_nothing_left(Path::new(&pid_file), &[&database]).await;
    database.drop().await;
}

/// Waits until every owed notice is sent: the drain that the commit watch of
/// a client pokes took them out of the outbox.
async fn until_owed_notices_sent(database: &TestDatabase) {
    until("the owed notices are sent", END_WAIT, || async {
        let owed: i64 = database
            .client()
            .query_one(
                "SELECT count(*) FROM perennial.perennial_notice_outbox",
                &[],
            )
            .await
            .expect("read the owed notices")
            .get(0);
        owed == 0
    })
    .await;
}

/// Whether the held command `command_id` is still queued.
async fn is_queued(database: &TestDatabase, command_id: Uuid) -> bool {
    database
        .client()
        .query_one(
            "SELECT applied_at IS NULL FROM perennial.perennial_caller_commands WHERE command_id = $1",
            &[&command_id],
        )
        .await
        .expect("read the held command")
        .get(0)
}

/// A caller commits a held call while no worker runs: the commit watch of
/// its client sends the relay notice, and no listener hears it. The next
/// worker LISTENs the relay channel at its boot, after that notice, so no
/// notice wakes its relay loop for this call. The loop passes once when it
/// starts: the worker relays the call when it claims its first task, before
/// the first safety pass of the loop.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_call_whose_notice_went_out_before_the_worker_listened_is_relayed_when_its_relay_loop_starts(
) {
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let (first, first_pid_file, class, pool) = idle_worker(&database, &dir).await;
    let first_stopped = first.stop().await;
    assert_stopped_clean(&first_stopped);

    let waiting = send_when_open(&pool, class, br#"{"n":2}"#).await;
    let (task_run_id, client) = commit_held_send_of_a_client(database.url(), class).await;
    until_owed_notices_sent(&database).await;
    let _closed = client.close_own_pools().await;
    assert!(
        is_queued(&database, task_run_id).await,
        "no worker runs, so the held send stays queued"
    );

    let second_pid_file = dir.file("second.pid");
    let command = child_answering_every_run(Path::new(&second_pid_file), ANSWER);
    let manifest = parsed(&worker_document_on(database.url(), &command));
    let second = RunningWorker::start(manifest, definitions());
    for run in [waiting, task_run_id] {
        assert_eq!(ended_run(&pool, run).await.outcome, RunEndKind::Completed);
    }
    pool.close();
    let first_claim = claimed_at(&database, waiting).await;
    let relayed_after = applied_at(&database, task_run_id).await - first_claim;
    let bound = chrono::Duration::from_std(notice_bound()).expect("a bound");
    assert!(
        relayed_after < bound,
        "relayed {relayed_after} after the first claim of the worker; the first safety pass of \
         its relay loop comes {RELAY_LISTEN_SAFETY_PASS_EVERY:?} after the pass at the start"
    );

    let second_stopped = second.stop().await;
    assert_stopped_clean(&second_stopped);
    assert_nothing_left(Path::new(&first_pid_file), &[]).await;
    assert_nothing_left(Path::new(&second_pid_file), &[&database]).await;
    database.drop().await;
}

/// The relay notice of a held call is lost: the database records no owed
/// notice of the relay channel, so no process ever sends one. The safety pass
/// of the relay loop relays the call.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_call_with_no_relay_notice_is_relayed_at_the_safety_pass_of_the_relay_loop() {
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let (worker, pid_file, class, pool) = idle_worker(&database, &dir).await;

    block_the_notices_of(&database, RELAY_NOTICE_CHANNEL).await;
    let held_from = database_now(&database).await;
    let task_run_id = commit_held_send(&pool, class).await;
    let relayed_after = relay_delay(&database, &pool, task_run_id, held_from).await;
    pool.close();
    let bound = RELAY_LISTEN_SAFETY_PASS_EVERY + notice_bound();
    assert!(
        relayed_after < bound,
        "relayed {relayed_after:?} after the hold; the safety pass comes within {bound:?}"
    );

    let stopped = worker.stop().await;
    assert_stopped_clean(&stopped);
    assert_nothing_left(Path::new(&pid_file), &[&database]).await;
    database.drop().await;
}

/// The definitions of [`definitions`], with a second task that takes a place
/// of a run limit with room for every run of a test.
fn definitions_with_a_limited_task() -> AppDefinitions {
    let mut limited = task_on(LIMITED_TASK, "default");
    limited.placement = TaskPlacement::Queued {
        queue_name: "default".to_owned(),
        execution_mode: ExecutionMode::Isolated,
        run_limit: Some(RunLimitBinding {
            limit_name: LIMIT.to_owned(),
            scope: RunLimitScope::WholeLimit,
        }),
        retention: Some(RetentionKind::Period { days: 14 }),
    };
    let mut app = definitions();
    app.tasks.push(limited);
    app.run_limits = vec![RunLimitDeclaration {
        name: LIMIT.to_owned(),
        initial_max_open: 8,
        place_reuse: None,
        when_full: RunLimitWhenFull::Wait,
        key_field: None,
        scope: RunLimitScope::WholeLimit,
    }];
    app
}

/// A send of [`LIMITED_TASK`].
fn limited_send(class: i16) -> TaskSendItem {
    let mut item = TaskSendItem::new(LIMITED_TASK, class, br#"{"limited":1}"#.to_vec());
    item.declared_run_limit = Some(DeclaredRunLimitBinding::whole(LIMIT));
    item
}

/// A limited run takes no place of its limit in a caller's transaction: a
/// worker arrives it at the limit after the commit. The transaction owes the
/// notice of that arrival, and the worker claims the run at it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_limited_send_of_a_callers_transaction_is_claimed_at_the_notice_of_its_arrival() {
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let app = definitions_with_a_limited_task();
    let (worker, pid_file, class, pool) = idle_worker_of(app, &database, &dir).await;

    let sent_from = database_now(&database).await;
    let (task_run_id, sent) = commit_send_in_caller_tx(&pool, &limited_send(class)).await;
    assert!(
        matches!(sent, CallerSendOutcome::Written { .. }),
        "an unkeyed send is written: {sent:?}"
    );
    send_owed_notices(&database).await;
    let record = ended_run(&pool, task_run_id).await;
    pool.close();
    assert_eq!(record.outcome, RunEndKind::Completed);
    let delay = claim_delay(&database, task_run_id, sent_from).await;
    assert!(
        delay < notice_bound(),
        "claimed {delay:?} after the send; the claim poll is {CLAIM_POLL_INTERVAL:?} and the \
         recovery turn arrives the due runs every 30 s"
    );

    let stopped = worker.stop().await;
    assert_stopped_clean(&stopped);
    assert_nothing_left(Path::new(&pid_file), &[&database]).await;
    database.drop().await;
}

/// Sends `item`, due after one second, to a worker of `app` that has nothing
/// else to do, and asserts that the worker claims it at its due time. No notice
/// comes at a due time: the notice of the send goes out at once.
async fn assert_claimed_at_its_due_time(
    app: AppDefinitions,
    item: impl FnOnce(i16) -> TaskSendItem,
) {
    const DELAY: Duration = Duration::from_secs(1);
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let (worker, pid_file, class, pool) = idle_worker_of(app, &database, &dir).await;

    let mut item = item(class);
    item.due = TaskSendDue::AfterDelay(DELAY);
    let sent_from = database_now(&database).await;
    let task_run_id = send_item_when_open(&pool, &item).await;
    send_owed_notices(&database).await;
    let record = ended_run(&pool, task_run_id).await;
    pool.close();
    assert_eq!(record.outcome, RunEndKind::Completed);
    let delay = claim_delay(&database, task_run_id, sent_from).await;
    let bound = DELAY + notice_bound();
    assert!(
        (DELAY..bound).contains(&delay),
        "claimed {delay:?} after the send, due after {DELAY:?}; the safety poll is \
         {CLAIM_POLL_INTERVAL:?}"
    );

    let stopped = worker.stop().await;
    assert_stopped_clean(&stopped);
    assert_nothing_left(Path::new(&pid_file), &[&database]).await;
    database.drop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delayed_run_is_claimed_at_its_due_time_by_a_worker_with_nothing_else_to_do() {
    let send = |class| TaskSendItem::new(TASK_NAME, class, br#"{"n":1}"#.to_vec());
    assert_claimed_at_its_due_time(definitions(), send).await;
}

/// A worker arrives the run at its run limit when it is due, then claims it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delayed_limited_run_is_claimed_at_its_due_time_by_a_worker_with_nothing_else_to_do() {
    assert_claimed_at_its_due_time(definitions_with_a_limited_task(), limited_send).await;
}

/// Writes, in one transaction, the end notice of `count` made-up workflow runs
/// with one made-up waiter each, and owes the notice of each change as the
/// writer of a change does. The retention class `class` of the waiters is not
/// read: no waiter has a run.
async fn commit_changes_with_waiters(database: &TestDatabase, class: i16, count: usize) {
    let ids = |count: usize| -> Vec<Uuid> {
        (0..count)
            .map(|_| mint_workflow_id().expect("a run id"))
            .collect()
    };
    let (targets, waiters) = (ids(count), ids(count));
    let mut client = database.connect().await;
    let transaction = client.transaction().await.expect("begin");
    let _registered = transaction
        .execute(
            "INSERT INTO perennial.perennial_run_change_waiters ( \
                 target_id, waiter_run_id, waiter_step_seq, value_name_id, seen_state_change_seq, \
                 seen_publish_count, waiter_retention_class_id, target_kind, fact_kind \
             ) \
             SELECT c.target, c.waiter, 1, 0, NULL, NULL, $3, 2, 1 \
             FROM unnest($1::uuid[], $2::uuid[]) AS c(target, waiter)",
            &[&targets, &waiters, &class],
        )
        .await
        .expect("the waiter rows");
    let _noticed = transaction
        .execute(
            "INSERT INTO perennial.perennial_run_change_notices ( \
                 target_id, noticed_at, value_name_id, target_kind, fact_kind \
             ) \
             SELECT target, now(), 0, 2, 1 FROM unnest($1::uuid[]) AS target",
            &[&targets],
        )
        .await
        .expect("the change notices");
    let _owed = transaction
        .execute(
            "SELECT perennial.perennial_owe_run_change(target) FROM unnest($1::uuid[]) AS target",
            &[&targets],
        )
        .await
        .expect("the owed notices");
    transaction.commit().await.expect("commit");
}

/// Many runs change at once, and a run waits for each change: more changes
/// than one pass takes. The worker delivers all of them at the notice of the
/// changes, pass after pass, well before its poll.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_waiters_of_more_changes_than_one_pass_takes_are_woken_at_the_notice_of_the_changes() {
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let (worker, pid_file, class, pool) = idle_worker(&database, &dir).await;
    pool.close();

    let changes = 3 * CHANGE_NOTICE_BATCH;
    commit_changes_with_waiters(&database, class, changes).await;
    send_owed_notices(&database).await;
    until(
        "the worker delivers every change at the notice",
        notice_bound(),
        || async {
            let left: i64 = database
                .client()
                .query_one(
                    "SELECT (SELECT count(*) FROM perennial.perennial_run_change_waiters) \
                          + (SELECT count(*) FROM perennial.perennial_run_change_notices)",
                    &[],
                )
                .await
                .expect("read the waiters and the change notices")
                .get(0);
            left == 0
        },
    )
    .await;

    let stopped = worker.stop().await;
    assert_stopped_clean(&stopped);
    assert_nothing_left(Path::new(&pid_file), &[&database]).await;
    database.drop().await;
}

/// The manifest of a worker on `url` whose child (pid in `pid_file`) holds
/// each run until its cancel, with beats every `beat_micros`.
fn cancel_ending_document(url: &str, pid_file: &str, beat_micros: u32) -> Value {
    let command = child_ending_its_run_at_a_cancel(Path::new(pid_file));
    let mut document = worker_document_on(url, &command);
    document["recovery"]["beat_interval_micros"] = json!(beat_micros);
    document
}

/// Sends one task with its doorbell and waits until the child of the
/// worker (pid in `pid_file`) took its run.
async fn send_until_taken(
    database: &TestDatabase,
    pool: &CorePool,
    class: i16,
    pid_file: &str,
) -> Uuid {
    let task_run_id = send_when_open(pool, class, br#"{"n":1}"#).await;
    send_owed_notices(database).await;
    let runs = taken_runs_log(Path::new(pid_file));
    until("the child takes the run", END_WAIT, || {
        let taken = lines_of(&runs).contains(&task_run_id.to_string());
        async move { taken }
    })
    .await;
    task_run_id
}

/// Requests the stop of the running `task_run_id`; its stop notice is owed,
/// not sent.
async fn request_stop(pool: &CorePool, class: i16, task_run_id: Uuid) {
    let cancelled = cancel_task_run(
        pool,
        StatementLog::Off,
        &operator_cancel(task_run_id, class),
        None,
    )
    .await
    .expect("the cancel");
    assert!(
        matches!(cancelled, CancelTaskRunOutcome::CancelRequested { .. }),
        "{cancelled:?}"
    );
}

/// What the stop request of a test does with the notice of the stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StopNotice {
    /// The stop request owes its notice, and the worker (its pump, which the
    /// feed loop and the claim loop poke) or the test sends it.
    Owed,
    /// The database refuses to record the owed notice of the stop: no process
    /// ever sends it, whichever drain runs. Only the stop poll finds the stop.
    NeverOwed,
}

/// The name of the trigger that refuses the owed notices of a channel.
const BLOCK_NOTICES_TRIGGER: &str = "perennial_test_block_notices";

/// Installs on `database` a trigger that drops each owed notice of `channel`
/// before it is recorded in the outbox, so that no drain ever sends a notice
/// of that channel. Every other owed notice is recorded as before.
async fn block_the_notices_of(database: &TestDatabase, channel: &str) {
    let client = database.connect().await;
    client
        .batch_execute(&format!(
            "CREATE FUNCTION perennial.{BLOCK_NOTICES_TRIGGER}() RETURNS trigger \
                 LANGUAGE plpgsql AS $$ \
             BEGIN \
                 IF NEW.channel = '{channel}' THEN RETURN NULL; END IF; \
                 RETURN NEW; \
             END $$; \
             CREATE TRIGGER {BLOCK_NOTICES_TRIGGER} BEFORE INSERT \
                 ON perennial.perennial_notice_outbox \
                 FOR EACH ROW EXECUTE FUNCTION perennial.{BLOCK_NOTICES_TRIGGER}();"
        ))
        .await
        .unwrap_or_else(|error| panic!("refuse the owed notices of {channel}: {error}"));
}

/// The owed notices of the stop channel that the outbox holds.
async fn owed_stop_notices(database: &TestDatabase) -> i64 {
    database
        .connect()
        .await
        .query_one(
            "SELECT count(*) FROM perennial.perennial_notice_outbox WHERE channel = $1",
            &[&CANCEL_CHANNEL],
        )
        .await
        .expect("count the owed notices of the stop channel")
        .get(0)
}

/// The stop of the run held by the worker of `document` on `database`
/// (its child's pid in `pid_file`): `notice` says whether the notice of the
/// stop can be sent, and `between` runs after the stop request and before
/// the wait for the end. The run ends cancelled; returns what the stop
/// notice router routed.
async fn stop_a_held_run<F, Fut>(
    database: &TestDatabase,
    document: &Value,
    pid_file: &str,
    notice: StopNotice,
    between: F,
) -> StopRoutes
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    let worker = RunningWorker::start(parsed(document), definitions());
    let class = registered_class(database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let task_run_id = send_until_taken(database, &pool, class, pid_file).await;
    match notice {
        StopNotice::Owed => {}
        StopNotice::NeverOwed => block_the_notices_of(database, CANCEL_CHANNEL).await,
    }
    request_stop(&pool, class, task_run_id).await;
    between().await;
    let record = ended_run(&pool, task_run_id).await;
    pool.close();
    assert_eq!(record.outcome, RunEndKind::Cancelled);
    if notice == StopNotice::NeverOwed {
        assert_eq!(
            owed_stop_notices(database).await,
            0,
            "the outbox never held the notice of the stop"
        );
    }
    let stopped = worker.stop().await;
    assert_stopped_clean(&stopped);
    assert_nothing_left(Path::new(pid_file), &[database]).await;
    stopped.stop_routes
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_stop_of_a_running_task_reaches_its_child_by_its_notice() {
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let pid_file = dir.file("child.pid");
    let document = cancel_ending_document(database.url(), &pid_file, BEAT_PAST_THE_TEST_MICROS);
    let routes = stop_a_held_run(&database, &document, &pid_file, StopNotice::Owed, || {
        send_owed_notices(&database)
    })
    .await;
    assert_eq!(
        routes,
        StopRoutes {
            by_notice: 1,
            ..StopRoutes::default()
        }
    );
    database.drop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_whose_notice_the_listener_lost_is_found_by_the_stop_poll_at_the_reconnect() {
    let database = TestDatabase::create_empty().await;
    let proxy = TaskFaultProxy::start_for_url(database.url()).await;
    let dir = TestDir::new();
    let pid_file = dir.file("child.pid");
    let mut document = cancel_ending_document(database.url(), &pid_file, BEAT_PAST_THE_TEST_MICROS);
    document["database"]["session_database"] =
        json!({"kind": "SEPARATE", "url": proxy.proxy_url_for(database.url())});
    let routes = stop_a_held_run(
        &database,
        &document,
        &pid_file,
        StopNotice::Owed,
        || async {
            proxy.cut_connections();
            send_owed_notices(&database).await;
            until(
                "the listener lost its connection and connects again",
                END_WAIT,
                || {
                    let refused = proxy.refused_connections();
                    async move { refused >= 1 }
                },
            )
            .await;
            proxy.restore_connections();
        },
    )
    .await;
    assert_eq!(
        routes,
        StopRoutes {
            at_reconnect: 1,
            ..StopRoutes::default()
        }
    );
    drop(proxy);
    database.drop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_whose_notice_is_never_sent_is_found_by_the_stop_poll_after_the_next_beat() {
    let database = TestDatabase::create_empty().await;
    let dir = TestDir::new();
    let pid_file = dir.file("child.pid");
    let document = cancel_ending_document(database.url(), &pid_file, SHORTEST_BEAT_MICROS);
    let routes = stop_a_held_run(
        &database,
        &document,
        &pid_file,
        StopNotice::NeverOwed,
        || async {},
    )
    .await;
    assert_eq!(
        routes,
        StopRoutes {
            after_beat: 1,
            ..StopRoutes::default()
        }
    );
    database.drop().await;
}
