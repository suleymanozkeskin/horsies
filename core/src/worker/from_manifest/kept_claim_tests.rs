//! Tests of a served worker that keeps a claimed wake-up whose give-back failed,
//! on PostgreSQL 18.2 with the core test child (real processes). The claim loop
//! gives the claim back at the start of a claim step: also while no seat is free,
//! and while the claim gate is closed.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use serde_json::json;
use uuid::Uuid;

use super::test_child::{LEAF_FLOW, PAUSE_TASK};
use super::tests::{ended_run, registered_class, send_named_when_open, until, END_WAIT};
use super::wake_up_seat_tests::{Children, TestWorker, Workflow};
use super::wake_up_tests::{ended_workflow_run, start_when_open};
use perennial_core_model::catalog::{RunEndKind, WorkflowRunState};
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::core::worker_bounds::CLAIM_POLL_INTERVAL;
use perennial_core_model::model_test_support::test_dir::TestDir;
use perennial_core_store::test_support::TestDatabase;

/// The state codes of the two claim queues that these tests read.
const WAITING: i16 = 1;
const CLAIMED: i16 = 2;
const BEGUN: i16 = 3;

/// The longest pause of the task that holds the seat. The test ends the pause
/// with a file long before.
const LONGEST_PAUSE: Duration = Duration::from_secs(300);

/// Refuses each begin and each give-back of a wake-up with `55P03`, the answer to
/// a lock wait that ended, until [`allow_wake_ups`]. The sequence
/// `public.refused_give_backs` counts the refused give-backs.
async fn refuse_wake_ups(database: &TestDatabase) {
    database
        .client()
        .batch_execute(
            "CREATE TABLE public.wake_ups_refused AS SELECT 1 AS refused; \
             CREATE SEQUENCE public.refused_begins; \
             CREATE SEQUENCE public.refused_give_backs; \
             CREATE FUNCTION public.refuse_a_wake_up() RETURNS trigger LANGUAGE plpgsql AS $body$ \
             BEGIN \
                 IF EXISTS (SELECT 1 FROM public.wake_ups_refused) THEN \
                     PERFORM nextval(TG_ARGV[0]::regclass); \
                     RAISE EXCEPTION 'a test refuses the wake-up' USING ERRCODE = '55P03'; \
                 END IF; \
                 RETURN NEW; \
             END $body$; \
             CREATE TRIGGER refuse_a_begin BEFORE UPDATE ON perennial.perennial_workflow_runs \
                 FOR EACH ROW \
                 WHEN (OLD.wake_up_state IS DISTINCT FROM 2 AND NEW.wake_up_state = 2) \
                 EXECUTE FUNCTION public.refuse_a_wake_up('public.refused_begins'); \
             CREATE TRIGGER refuse_a_give_back BEFORE UPDATE ON perennial.perennial_wake_up_queue \
                 FOR EACH ROW WHEN (OLD.state = 2 AND NEW.state = 1) \
                 EXECUTE FUNCTION public.refuse_a_wake_up('public.refused_give_backs')",
        )
        .await
        .expect("install the refusals");
}

/// Ends the refusals of [`refuse_wake_ups`].
async fn allow_wake_ups(database: &TestDatabase) {
    database
        .client()
        .batch_execute("DELETE FROM public.wake_ups_refused")
        .await
        .expect("end the refusals");
}

async fn a_give_back_was_refused(database: &TestDatabase) -> bool {
    database
        .client()
        .query_one("SELECT is_called FROM public.refused_give_backs", &[])
        .await
        .expect("read the refused give-backs")
        .get(0)
}

/// The state of the queue entry of the wake-up of `run`.
async fn wake_up_entry(database: &TestDatabase, run: Uuid) -> i16 {
    database
        .client()
        .query_one(
            "SELECT state FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("the entry of the run")
        .get(0)
}

/// The state of the queue entry of the task run `task`; `None` when it has none.
async fn attempt_entry(database: &TestDatabase, task: Uuid) -> Option<i16> {
    database
        .client()
        .query_opt(
            "SELECT state FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
            &[&task],
        )
        .await
        .expect("read the entry of the task")
        .map(|row| row.get(0))
}

/// The sessions that wait for a lock in the write of an end.
async fn end_writes_that_wait(database: &TestDatabase) -> i64 {
    database
        .client()
        .query_one(
            "SELECT count(*) FROM pg_stat_activity \
             WHERE datname = current_database() AND wait_event_type = 'Lock' \
               AND position('perennial_end_task_run' IN query) > 0",
            &[],
        )
        .await
        .expect("read the waiting sessions")
        .get(0)
}

/// A worker of one isolated seat that keeps the claim of the wake-up of a run:
/// the begin and the first give-back were refused. The refusals go on. Returns the
/// worker and the run.
async fn worker_that_keeps_a_claim() -> (TestWorker, Uuid) {
    let children = Children {
        isolated: 1,
        shared_async: 0,
        shared_thread: 0,
    };
    let workflows = vec![Workflow {
        name: LEAF_FLOW,
        form: WorkflowForm::DurableFunction,
        mode: ExecutionMode::Isolated,
        steps: Vec::new(),
    }];
    let tasks = [(PAUSE_TASK, ExecutionMode::Isolated)];
    let served = TestWorker::start(&children, &tasks, workflows).await;
    refuse_wake_ups(&served.database).await;
    let run = start_when_open(&served.pool, LEAF_FLOW, served.class, b"{}").await;
    until("a give-back is refused", END_WAIT, || async {
        a_give_back_was_refused(&served.database).await
    })
    .await;
    assert_eq!(wake_up_entry(&served.database, run).await, CLAIMED);
    (served, run)
}

/// The run `run` ends completed: its wake-up came back.
async fn assert_the_run_completes(served: &TestWorker, run: Uuid) {
    let detail = ended_workflow_run(&served.pool, run).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
}

/// A task holds the one seat of the worker. Each give-back is refused until that
/// task has begun, so the give-back that works comes at a claim step with no free
/// seat.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_served_worker_gives_a_kept_claim_back_while_no_seat_is_free() {
    let (served, run) = worker_that_keeps_a_claim().await;
    let class = registered_class(&served.database).await;
    let files = TestDir::new();
    let end_of_the_pause = files.file("end-of-the-pause");
    let input = json!({
        "micros": u64::try_from(LONGEST_PAUSE.as_micros()).expect("a short pause"),
        "until_file": end_of_the_pause,
    })
    .to_string();
    let task = send_named_when_open(&served.pool, PAUSE_TASK, class, input.as_bytes()).await;
    until("the task holds the seat", END_WAIT, || async {
        attempt_entry(&served.database, task).await == Some(BEGUN)
    })
    .await;
    allow_wake_ups(&served.database).await;

    until("the claim is given back", END_WAIT, || async {
        wake_up_entry(&served.database, run).await == WAITING
    })
    .await;

    assert_eq!(
        attempt_entry(&served.database, task).await,
        Some(BEGUN),
        "the task still holds the seat"
    );
    std::fs::write(&end_of_the_pause, b"").expect("end the pause");
    assert_eq!(
        ended_run(&served.pool, task).await.outcome,
        RunEndKind::Completed
    );
    assert_the_run_completes(&served, run).await;
    let _stopped = served.stop().await;
}

/// The end of a task waits for a lock on the table of the ends. The claim budget
/// of the worker is one, so this held end closes its claim gate: a second task
/// waits unclaimed. The kept claim goes back meanwhile.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_served_worker_gives_a_kept_claim_back_while_its_claim_gate_is_closed() {
    let (served, run) = worker_that_keeps_a_claim().await;
    let class = registered_class(&served.database).await;
    let holder = served.database.connect().await;
    holder
        .batch_execute("BEGIN; LOCK TABLE perennial.perennial_task_run_ends IN SHARE MODE")
        .await
        .expect("lock the table of the ends");
    let first = send_named_when_open(&served.pool, PAUSE_TASK, class, b"{}").await;
    until("the end of the first task waits", END_WAIT, || async {
        end_writes_that_wait(&served.database).await > 0
    })
    .await;
    let second = send_named_when_open(&served.pool, PAUSE_TASK, class, b"{}").await;
    allow_wake_ups(&served.database).await;

    until("the claim is given back", END_WAIT, || async {
        wake_up_entry(&served.database, run).await == WAITING
    })
    .await;

    // A claim step comes at least once in each poll interval, and none claims.
    tokio::time::sleep(CLAIM_POLL_INTERVAL + Duration::from_secs(1)).await;
    assert_eq!(
        attempt_entry(&served.database, second).await,
        Some(WAITING),
        "the claim gate is closed"
    );
    holder.batch_execute("ROLLBACK").await.expect("unlock");
    // The stop checks that no session of the worker is left: this one must be gone too.
    drop(holder);
    for task in [first, second] {
        assert_eq!(
            ended_run(&served.pool, task).await.outcome,
            RunEndKind::Completed
        );
    }
    assert_the_run_completes(&served, run).await;
    let _stopped = served.stop().await;
}
