//! How many claims a served worker sends for one task at a time, and that no task waits
//! for the claims that it no longer sends.
//!
//! The tests run in a process of their own: the count holds every worker of the process.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::path::Path;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde_json::json;
use tokio::sync::Mutex;
use tokio::time::Instant;
use uuid::Uuid;

use super::loss_tests::{send_attempts_when_open, until_begun};
use super::serve_tests::{
    assert_nothing_left, assert_stopped_clean, send_owed_notices, RunningWorker,
};
use super::test_child::loss_bodies::BLOCKING_TASK;
use super::test_child::{core_test_child_command, ECHO_TASK, PAUSE_TASK};
use super::tests::{
    definitions, ended_run, registered_class, send_when_open, worker_document_on, TASK_NAME,
};
use super::wake_up_seat_tests::{app_definitions, manifest_document_of, Children};
use crate::worker::executor::slots::scripted::{
    child_answering_every_run, child_answering_every_run_after,
};
use crate::worker::worker::ClaimedModes;
use perennial_core_db::db::statement_sites::{SiteWatch, WatchWork};
use perennial_core_db::db::CorePool;
use perennial_core_db::db_test_support::own_process::OwnProcess;
use perennial_core_model::catalog::RunEndKind;
use perennial_core_model::core::declarations::{ClusterCapDeclaration, TaskPlacement};
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::core::worker_bounds::CLAIM_POLL_INTERVAL;
use perennial_core_model::model_test_support::test_dir::TestDir;
use perennial_core_model::model_test_support::worker_manifests::parsed;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::{
    NoticeDrain, SendItemOutcome, SendMode, SEND_DOORBELL_PAYLOAD,
};
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::broker::send_in_one_statement::{
    send_in_one_statement, OneStatementRequest, OneStatementSend, StatementForm,
    RING_DOORBELL_STATEMENT,
};
use perennial_core_store::history::enqueue::{
    prepare_task_send_batch, PrepareSendConfig, TaskSendBatch, TaskSendItem,
};
use perennial_core_store::test_support::registry_reads::defaults_of;
use perennial_core_store::test_support::route_doorbells::RouteDoorbells;
use perennial_core_store::test_support::{connect, TestDatabase};

const OWN_PROCESS: OwnProcess =
    OwnProcess::of_module("worker::from_manifest::claim_count_tests", "cc_");

/// The task claims that the workers of this process sent.
static CLAIMS: AtomicU32 = AtomicU32::new(0);
/// One worker at a time counts.
static ONE_WORKER: Mutex<()> = Mutex::const_new(());

const TASKS: u32 = 10;
/// The attempts that a worker with a buffer claims ahead of its seat.
const BUFFER: u32 = 3;
/// Below the one seat and the buffer together.
const QUEUE_CAP: u32 = 2;
const CAPPED_QUEUE: &str = "capped";
/// Far above every step that a claimed run still causes, far below the poll.
const QUIET: Duration = Duration::from_millis(300);

/// What the claim loops of this process did since the last [`take_notes`], each with its time:
/// why a step began, and which claim it sent. A failed count prints it.
static NOTES: std::sync::Mutex<Vec<(Instant, String)>> = std::sync::Mutex::new(Vec::new());

/// A panic of another test leaves the notes whole: each change adds one.
fn notes() -> std::sync::MutexGuard<'static, Vec<(Instant, String)>> {
    NOTES
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Takes the notes since the last call, each with its milliseconds after `began`.
fn take_notes(began: Instant) -> Vec<String> {
    std::mem::take(&mut *notes())
        .into_iter()
        .map(|(at, what)| format!("{:>5} ms {what}", at.duration_since(began).as_millis()))
        .collect()
}

/// Counts one task claim of the claim loop over the routes of `modes`.
pub(super) fn claim_sent(modes: ClaimedModes<'_>) {
    let _before = CLAIMS.fetch_add(1, Ordering::Relaxed);
    notes().push((Instant::now(), format!("  claims {modes:?}")));
}

/// Notes that a claim step begins because of `woke`.
pub(super) fn step_begins(woke: &impl std::fmt::Debug) {
    notes().push((Instant::now(), format!("step: {woke:?}")));
}

/// A worker of one isolated child on a database of its own.
struct OneSeat {
    database: TestDatabase,
    dir: TestDir,
    worker: RunningWorker,
    pool: CorePool,
    class: i16,
}

impl OneSeat {
    /// `held_for`: how many seconds the child takes for each run.
    async fn serve(buffer: u32, held_for: u32) -> Self {
        Self::serve_under(buffer, held_for, None).await
    }

    /// `queue_cap`: the most attempts of the queue that are claimed at once.
    async fn serve_under(buffer: u32, held_for: u32, queue_cap: Option<u32>) -> Self {
        let database = TestDatabase::create_empty().await;
        let dir = TestDir::new();
        let pid_file = dir.file("child.pid");
        let command = match held_for {
            0 => child_answering_every_run(Path::new(&pid_file), 7),
            seconds => child_answering_every_run_after(Path::new(&pid_file), 7, seconds),
        };
        let mut document = worker_document_on(database.url(), &command);
        document["claim"]["prefetch_buffer"] = json!(buffer);
        let mut definitions = definitions();
        if let Some(tasks) = queue_cap {
            document["claim"]["queues"] = json!({
                "kind": "CUSTOM",
                "queues": [{
                    "name": CAPPED_QUEUE,
                    "priority": 1,
                    "max_concurrency": {"kind": "TASKS", "tasks": tasks},
                }],
            });
            for task in &mut definitions.tasks {
                let TaskPlacement::Queued { queue_name, .. } = &mut task.placement else {
                    panic!("the task of the test app is queued");
                };
                *queue_name = CAPPED_QUEUE.to_owned();
            }
        }
        let worker = RunningWorker::start(parsed(&document), definitions);
        let class = registered_class(&database).await;
        let pool = session_core_pool_for_test_url(database.url(), 2);
        let served = Self {
            database,
            dir,
            worker,
            pool,
            class,
        };
        let _first = served.run_to_its_end().await;
        tokio::time::sleep(QUIET).await;
        served
    }

    async fn send(&self) -> Uuid {
        let sent = send_when_open(&self.pool, self.class, b"{}").await;
        send_owed_notices(&self.database).await;
        sent
    }

    async fn run_to_its_end(&self) -> Uuid {
        let sent = self.send().await;
        let record = ended_run(&self.pool, sent).await;
        assert_eq!(record.outcome, RunEndKind::Completed);
        sent
    }

    /// The time from the send of `run` to its claim, on the clock of the database.
    async fn claim_delay(&self, run: Uuid) -> Duration {
        let (sent, claimed): (DateTime<Utc>, DateTime<Utc>) = self
            .database
            .client()
            .query_one(
                "SELECT r.sent_at, e.claimed_at FROM perennial.perennial_task_runs r \
                 JOIN perennial.perennial_task_run_ends e ON e.task_run_id = r.id WHERE r.id = $1",
                &[&run],
            )
            .await
            .map(|row| (row.get(0), row.get(1)))
            .expect("read the claim time");
        (claimed - sent).to_std().unwrap_or_default()
    }

    async fn stop(self) {
        self.pool.close();
        assert_stopped_clean(&self.worker.stop().await);
        let pid_file = self.dir.file("child.pid");
        assert_nothing_left(Path::new(&pid_file), &[&self.database]).await;
        self.database.drop().await;
    }
}

/// The claims for [`TASKS`] tasks, one at a time, less the most that the poll sent.
async fn claims_of_one_task_at_a_time(buffer: u32) -> u32 {
    let served = OneSeat::serve(buffer, 0).await;
    let (before, began) = (CLAIMS.load(Ordering::Relaxed), Instant::now());
    for _ in 0..TASKS {
        let _run = served.run_to_its_end().await;
        tokio::time::sleep(QUIET).await;
    }
    let claims = CLAIMS.load(Ordering::Relaxed) - before;
    let polls = began.elapsed().as_secs() / CLAIM_POLL_INTERVAL.as_secs() + 1;
    eprintln!("CLAIMS of {TASKS} tasks, buffer {buffer}: {claims}, polls at most {polls}");
    served.stop().await;
    claims.saturating_sub(u32::try_from(polls).expect("a short test"))
}

#[test]
fn the_counts_run_in_a_process_of_their_own() {
    OWN_PROCESS.run_module();
}

/// The claim that finds the task has room for more, so it sees that none waits.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_worker_with_a_buffer_sends_one_claim_for_one_task() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let _alone = ONE_WORKER.lock().await;
    for buffer in [BUFFER, 1] {
        let claims = claims_of_one_task_at_a_time(buffer).await;
        assert!(
            claims <= TASKS,
            "{claims} claims for {TASKS} tasks, buffer {buffer}"
        );
    }
}

/// A worker with shared children only: it has a budget for the isolated child that it starts
/// on demand too, and nothing is claimed ahead for that one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_worker_of_shared_seats_with_a_buffer_sends_one_claim_for_one_task() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let _alone = ONE_WORKER.lock().await;
    let tasks = [(ECHO_TASK, ExecutionMode::SharedAsync)];
    let children = Children {
        isolated: 0,
        shared_async: 1,
        shared_thread: 0,
    };
    let database = TestDatabase::create_empty().await;
    let pid_directory = TestDir::new();
    let command = core_test_child_command(pid_directory.path());
    let mut document = manifest_document_of(database.url(), &command, &children, &tasks);
    document["claim"]["prefetch_buffer"] = json!(BUFFER);
    let worker = RunningWorker::start(parsed(&document), app_definitions(&tasks, Vec::new()));
    let class = registered_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let mut counted = (0, Instant::now());
    for number in 0..=TASKS {
        let sent = send_when_open(&pool, class, b"{}").await;
        send_owed_notices(&database).await;
        let record = ended_run(&pool, sent).await;
        assert_eq!(record.outcome, RunEndKind::Completed);
        tokio::time::sleep(QUIET).await;
        if number == 0 {
            counted = (CLAIMS.load(Ordering::Relaxed), Instant::now());
        }
    }
    let (before, began) = counted;
    let claims = CLAIMS.load(Ordering::Relaxed) - before;
    let polls = began.elapsed().as_secs() / CLAIM_POLL_INTERVAL.as_secs() + 1;
    eprintln!("CLAIMS of {TASKS} tasks, shared seats, buffer {BUFFER}: {claims}, polls {polls}");
    pool.close();
    assert_stopped_clean(&worker.stop().await);
    database.drop().await;
    let polls = u32::try_from(polls).expect("a short test");
    assert!(
        claims <= TASKS + polls,
        "{claims} claims for {TASKS} tasks and {polls} polls"
    );
}

/// The claim that finds the task fills its room, so the freed seat asks once more.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_worker_with_no_buffer_sends_two_claims_for_one_task() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let _alone = ONE_WORKER.lock().await;
    let claims = claims_of_one_task_at_a_time(0).await;
    assert!(claims <= 2 * TASKS, "{claims} claims for {TASKS} tasks");
}

/// The claims before it saw an empty queue, and the seat is busy: the doorbell alone
/// makes the worker claim the second task into its buffer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_task_that_arrives_after_an_empty_claim_is_claimed_at_its_doorbell() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let _alone = ONE_WORKER.lock().await;
    let served = OneSeat::serve(BUFFER, 1).await;
    let first = served.send().await;
    tokio::time::sleep(QUIET).await;
    let second = served.send().await;
    for run in [first, second] {
        let _record = ended_run(&served.pool, run).await;
        let delay = served.claim_delay(run).await;
        assert!(delay < CLAIM_POLL_INTERVAL / 4, "claimed after {delay:?}");
    }
    served.stop().await;
}

/// The cap of the queue is below the seat and the buffer together: the one claim takes no
/// more attempts than the queue has permits. A cluster cap refuses a buffer at the boot.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_claim_for_the_seat_and_the_buffer_keeps_the_cap_of_the_queue() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let _alone = ONE_WORKER.lock().await;
    let served = OneSeat::serve_under(BUFFER, 1, Some(QUEUE_CAP)).await;
    let mut sent = Vec::new();
    for _ in 0..5 {
        sent.push(served.send().await);
    }
    let mut most_claimed = 0;
    let mut waiting = i64::MAX;
    while waiting > 0 {
        let row = served
            .database
            .client()
            .query_one(
                "SELECT count(*) FILTER (WHERE state IN (2, 3)), count(*) \
                 FROM perennial.perennial_attempt_queue WHERE task_run_id = ANY($1)",
                &[&sent],
            )
            .await
            .expect("count the claimed attempts");
        most_claimed = most_claimed.max(row.get::<_, i64>(0));
        waiting = row.get(1);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(most_claimed, i64::from(QUEUE_CAP));
    for run in sent {
        let record = ended_run(&served.pool, run).await;
        assert_eq!(record.outcome, RunEndKind::Completed);
    }
    served.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_task_whose_doorbell_is_lost_is_claimed_at_the_poll() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let _alone = ONE_WORKER.lock().await;
    let served = OneSeat::serve(BUFFER, 0).await;
    let sent = send_when_open(&served.pool, served.class, b"{}").await;
    let lost = served
        .database
        .client()
        .execute("DELETE FROM perennial.perennial_notice_outbox", &[])
        .await
        .expect("lose the notice");
    let record = ended_run(&served.pool, sent).await;
    assert_eq!(record.outcome, RunEndKind::Completed);
    let delay = served.claim_delay(sent).await;
    assert!(lost > 0, "the notice was still owed");
    assert!(delay < 2 * CLAIM_POLL_INTERVAL, "claimed after {delay:?}");
    served.stop().await;
}

/// The rings while the one permit of the cluster is taken.
const RINGS: u32 = 5;

/// The time between two rings: above a claim step, and all rings together end before a poll.
const BETWEEN_RINGS: Duration = Duration::from_millis(200);

/// One worker with two kinds of children under a cluster limit of one. A ring while the permit is
/// taken starts a step whose first turn sees that; the turns after it send no claim.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_ring_at_a_full_cluster_limit_sends_one_task_claim_and_not_one_for_each_kind_of_child() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let _alone = ONE_WORKER.lock().await;
    let tasks = [
        (PAUSE_TASK, ExecutionMode::SharedAsync),
        (BLOCKING_TASK, ExecutionMode::SharedThread),
    ];
    let children = Children {
        isolated: 0,
        shared_async: 1,
        shared_thread: 1,
    };
    let database = TestDatabase::create_empty().await;
    let pid_directory = TestDir::new();
    let command = core_test_child_command(pid_directory.path());
    let mut document = manifest_document_of(database.url(), &command, &children, &tasks);
    document["claim"]["cluster_wide_cap"] = json!({"kind": "TASKS", "tasks": 1});
    let mut definitions = app_definitions(&tasks, Vec::new());
    definitions.cluster_settings.cluster_cap = Some(ClusterCapDeclaration {
        limit: 1,
        stripes: None,
    });
    let worker = RunningWorker::start(parsed(&document), definitions);
    let class = registered_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let holds_the_permit = BETWEEN_RINGS * (RINGS + 5);
    let micros = u64::try_from(holds_the_permit.as_micros()).expect("a short hold");
    let input = json!({ "micros": micros }).to_string();
    let send = |task: &'static str, input: String| {
        let (pool, database) = (&pool, &database);
        async move {
            let run = send_attempts_when_open(pool, task, class, input.as_bytes(), 1).await;
            send_owed_notices(database).await;
            run
        }
    };
    let holder = send(PAUSE_TASK, input).await;
    until_begun(&database, holder).await;
    tokio::time::sleep(QUIET).await;

    let (before, began) = (CLAIMS.load(Ordering::Relaxed), Instant::now());
    let _before_the_rings = take_notes(began);
    let mut waiting = Vec::new();
    for _ in 0..RINGS {
        waiting.push(send(BLOCKING_TASK, "{}".to_owned()).await);
        tokio::time::sleep(BETWEEN_RINGS).await;
    }
    let claims = CLAIMS.load(Ordering::Relaxed) - before;
    let polls = u32::try_from(began.elapsed().as_secs() / CLAIM_POLL_INTERVAL.as_secs() + 1)
        .expect("a short test");
    let done = take_notes(began);
    eprintln!("CLAIMS of {RINGS} rings at a full cluster limit: {claims}, polls at most {polls}");
    for run in std::iter::once(holder).chain(waiting) {
        let record = ended_run(&pool, run).await;
        assert_eq!(
            record.outcome,
            RunEndKind::Completed,
            "{record:?}; {done:#?}"
        );
    }
    pool.close();
    assert_stopped_clean(&worker.stop().await);
    database.drop().await;
    assert!(
        claims <= RINGS + polls,
        "{claims} claims for {RINGS} rings and {polls} polls: {done:#?}"
    );
}

impl OneSeat {
    /// Sends one task with the statement for one item, as a client does for a usual send.
    async fn send_with_the_statement_for_one_item(&self) -> Uuid {
        let item = TaskSendItem::new(TASK_NAME, self.class, b"{}".to_vec());
        let batch = prepare_task_send_batch(
            &TaskSendBatch::new(vec![item]),
            &PrepareSendConfig::default(),
        )
        .expect("prepare the send");
        let client = connect(self.database.url()).await;
        let read = defaults_of(&client, TASK_NAME).await;
        let request = OneStatementRequest {
            items: &batch.items,
            made_with: &read,
            lineage: None,
            mode: SendMode::Fresh,
            form: StatementForm::ByCount,
        };
        let drain = NoticeDrain::LeaveInOutbox;
        let answer = send_in_one_statement(&self.pool, StatementLog::Off, drain, request)
            .await
            .expect("the statement answers");
        let items = match answer {
            OneStatementSend::Sent(answer) => answer.items,
            OneStatementSend::NotWritten(why) => {
                panic!("the statement writes a usual send: {why:?}")
            }
        };
        match items.as_slice() {
            [SendItemOutcome::Sent { task_run_id, .. }] => *task_run_id,
            other => panic!("one item is sent, got {other:?}"),
        }
    }

    /// Sends two tasks and waits for their ends. The first send leaves the statement of its
    /// doorbell prepared with the connection. The second one shows it: its two statements
    /// go in one round trip. The pool gives the connection that came back last, so the next
    /// send has the same one.
    async fn warm_the_doorbell_statement(&self) {
        let first = self.send_with_the_statement_for_one_item().await;
        let _first_end = ended_run(&self.pool, first).await;
        let before = self.pool.statements_sent();
        let second = self.send_with_the_statement_for_one_item().await;
        let round_trips = self.pool.statements_sent() - before;
        assert_eq!(round_trips, 1, "the connection holds the doorbell prepared");
        let _second_end = ended_run(&self.pool, second).await;
    }

    /// The notices that the outbox holds for the doorbell of a send.
    async fn owed_doorbells_of_sends(&self) -> i64 {
        self.database
            .client()
            .query_one(
                "SELECT count(*) FROM perennial.perennial_notice_outbox WHERE payload = $1",
                &[&SEND_DOORBELL_PAYLOAD],
            )
            .await
            .expect("count the owed doorbells")
            .get(0)
    }
}

/// A send of one item rings the doorbell of its route with its second statement, and owes
/// nothing (`broker::send_equivalence_tests` holds that with no worker). Here the server
/// refuses that statement beside a live worker: the send answers as before, no doorbell
/// rings, nothing is owed that a drain could send, and the worker claims the task at its
/// poll. The connection of the refused statement holds it prepared, as in a client that
/// sent before.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_send_of_one_item_whose_doorbell_is_not_rung_is_claimed_at_the_poll() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let _alone = ONE_WORKER.lock().await;
    let served = OneSeat::serve(BUFFER, 0).await;
    served.warm_the_doorbell_statement().await;
    let mut doorbells = RouteDoorbells::listen(served.database.url()).await;
    let of_a_send = SEND_DOORBELL_PAYLOAD;

    let watch = SiteWatch::install(
        served.database.name(),
        WatchWork::RefuseEach {
            statement: RING_DOORBELL_STATEMENT.to_owned(),
        },
    );
    watch.count_from_now();
    let not_rung = served.send_with_the_statement_for_one_item().await;
    watch.stop_counting();
    assert!(watch.acted(), "the server refused the second statement");
    drop(watch);
    assert_eq!(served.owed_doorbells_of_sends().await, 0);
    let record = ended_run(&served.pool, not_rung).await;
    assert_eq!(record.outcome, RunEndKind::Completed);
    assert_eq!(doorbells.rung_with(of_a_send).await, 0, "no doorbell rang");
    let delay = served.claim_delay(not_rung).await;
    assert!(delay < 2 * CLAIM_POLL_INTERVAL, "claimed after {delay:?}");
    // The stop checks that no session is left on the database: the listener ends first.
    drop(doorbells);
    served.stop().await;
}
