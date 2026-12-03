//! The return of claims of task names that the claiming worker does not
//! register (`horsies_release_unregistered_claims`, migrations 1020 and
//! 1033), the drain flag (`horsies_mark_worker_draining`) and the sweep of
//! ended workers that keeps a worker in its grace, run against the test
//! database.
//!
//! One case per outcome: a live worker that can run the row (`RELEASED`,
//! then that worker claims it), no such worker with no grace
//! (`NO_CAPABLE_WORKER`), only a draining one, one of another queue or
//! class, a free lock within and past the regain bound, and a lost claim
//! (`NOT_HELD`). Then the grace of a row that no worker can run
//! (`AWAITING_CAPABLE_WORKER`, its mark and its growing wait, the end of the
//! grace, the clear of the mark by a capable worker and by the start). Then
//! the claim of a worker that skips a task name, and the sweep that marks an
//! ended worker before it deletes its row.
//!
//! The cases on the shared database use task names and queues of their own,
//! so the liveness rows of other tests never fit their rows. The cases with
//! a free lock run on a database of their own: the sweep of ended workers of
//! another test would delete their liveness row.

use std::sync::Arc;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use super::support::*;
use crate::broker::claims::{
    claim_pass, release_unregistered_claims, start_attempt, ClaimTake, ReleaseBatch,
    ReturnUnregistered, SkippedTaskNames, StartAttempt, StartOutcome, UnregisteredReturn,
};
use crate::broker::core_rows::StatementLog;
use crate::broker::pools::core_pool_for_test_url;
use crate::broker::release_line::RELEASE_LINE;
use crate::broker::stale_recovery::{mark_worker_draining, DrainMark};
use crate::broker::PostgresBroker;
use crate::core::config::recovery::NoCapableWorkerGraceMs;
use crate::test_support::sql::{self, TestConnection, TestPool};
use crate::test_support::TestDatabase;
use crate::worker::claim_pass::{BrokerClaimSteps, ClaimPassSteps};
use crate::worker::recovery::forget_ended_workers;

/// The regain bound that each test worker records, in milliseconds.
const REGAIN_BOUND_MS: i64 = 60_000;

/// The take of a test worker. Parameters: worker id, release line, task
/// names, queues, classes.
const TAKE_SQL: &str = "SELECT outcome FROM horsies_take_worker_liveness(
    $1, $2, 60000, 0, 400000, $3, $4, $5)";

/// What a test worker can run.
struct Capability<'a> {
    task_names: &'a [&'a str],
    queues: &'a [&'a str],
    classes: &'a [&'a str],
}

fn texts(values: &[&str]) -> Vec<String> {
    values.iter().map(|value| (*value).to_owned()).collect()
}

/// A task name that no other test registers.
fn own_task_name() -> String {
    format!("unregistered.test.{}", Uuid::new_v4().simple())
}

/// Take the liveness lock of `worker_id` with `capability` on a session of
/// its own, and keep the session: the lock stays held until it is closed.
async fn live_worker(url: &str, worker_id: &str, capability: &Capability<'_>) -> TestConnection {
    let mut session = TestConnection::connect(url)
        .await
        .expect("open the session of a test worker");
    let outcome: String = sql::query_scalar(TAKE_SQL)
        .bind(worker_id)
        .bind(RELEASE_LINE.as_sql())
        .bind(texts(capability.task_names))
        .bind(texts(capability.queues))
        .bind(texts(capability.classes))
        .fetch_one(&mut session)
        .await
        .expect("take the liveness lock of a test worker");
    assert_eq!(outcome, "TAKEN");
    session
}

/// A row of `task_name` on `queue` in `execution`, CLAIMED by `WORKER` at
/// `generation()`.
async fn claimed_row(
    pool: &TestPool,
    queue: &'static str,
    task_name: &str,
    execution: &'static str,
) -> Uuid {
    let task_id = seed_task(
        pool,
        &TaskSeed {
            queue_name: queue,
            execution,
            ..TaskSeed::claimed()
        },
    )
    .await;
    let _renamed = sql::query("UPDATE horsies_tasks SET task_name = $2 WHERE id = $1")
        .bind(task_id)
        .bind(task_name)
        .execute(pool)
        .await
        .expect("name the task");
    task_id
}

/// No grace: a row that no worker can run keeps its claim at its first
/// return, as before migration 1033.
const NO_GRACE: NoCapableWorkerGraceMs = NoCapableWorkerGraceMs::SMALLEST;

/// The grace of the cases of a row that waits for a capable worker: one
/// minute, so the cap of the wait (30 s) is inside it.
const ONE_MINUTE_GRACE: NoCapableWorkerGraceMs = NoCapableWorkerGraceMs::from_constant(60_000);

/// The answer of the return of `task_id` at `generation()` for `WORKER`,
/// with `delay_s` before its next claim and no grace.
async fn returned(pool: &TestPool, task_id: Uuid, delay_s: f64) -> UnregisteredReturn {
    returned_in_grace(pool, task_id, delay_s, NO_GRACE).await
}

/// The answer of the return of `task_id` at `generation()` for `WORKER`,
/// with `delay_s` before its next claim and `grace`.
async fn returned_in_grace(
    pool: &TestPool,
    task_id: Uuid,
    delay_s: f64,
    grace: NoCapableWorkerGraceMs,
) -> UnregisteredReturn {
    let command = ReturnUnregistered {
        worker_id: WORKER.to_owned(),
        batch: ReleaseBatch::new(&[(task_id, generation())]).expect("one claim"),
        reclaim_delays_s: vec![delay_s],
        no_capable_worker_grace: grace,
    };
    let answers = release_unregistered_claims(
        &core_pool_for_test_url(pool.url()),
        StatementLog::Off,
        &command,
    )
    .await
    .expect("return the unregistered claim");
    assert_eq!(answers.len(), 1);
    answers[0].1
}

/// Status, owner, and the seconds from now to `next_retry_at` of `task_id`.
async fn row_state(pool: &TestPool, task_id: Uuid) -> (String, Option<String>, Option<f64>) {
    sql::query_as(
        "SELECT status, claimed_by_worker_id,
                EXTRACT(EPOCH FROM next_retry_at - clock_timestamp())::float8
         FROM horsies_tasks WHERE id = $1",
    )
    .bind(task_id)
    .fetch_one(pool)
    .await
    .expect("read the task row")
}

/// The `no_capable_worker_since` of `task_id`: `None` when the row is in no
/// wait for a capable worker.
async fn awaiting_mark(pool: &TestPool, task_id: Uuid) -> Option<DateTime<Utc>> {
    sql::query_scalar("SELECT no_capable_worker_since FROM horsies_tasks WHERE id = $1")
        .bind(task_id)
        .fetch_one(pool)
        .await
        .expect("read the mark of the task row")
}

/// Move the mark of `task_id` to `seconds` before now.
async fn age_awaiting_mark(pool: &TestPool, task_id: Uuid, seconds: f64) -> DateTime<Utc> {
    sql::query_scalar(
        "UPDATE horsies_tasks
         SET no_capable_worker_since = clock_timestamp() - make_interval(secs => $2::float8)
         WHERE id = $1
         RETURNING no_capable_worker_since",
    )
    .bind(task_id)
    .bind(seconds)
    .fetch_one(pool)
    .await
    .expect("age the mark of the task row")
}

/// Claim the PENDING row `task_id` again for `WORKER` at `generation()`, as
/// a claim pass of that worker would.
async fn claim_again(pool: &TestPool, task_id: Uuid) {
    let _claimed_again = sql::query(
        "UPDATE horsies_tasks
         SET status = 'CLAIMED', claimed_by_worker_id = $2, claimed_at = $3,
             claim_expires_at = NOW() + interval '5 minutes', next_retry_at = NULL
         WHERE id = $1 AND status = 'PENDING'",
    )
    .bind(task_id)
    .bind(WORKER)
    .bind(generation())
    .execute(pool)
    .await
    .expect("claim the row again");
    assert_eq!(row_state(pool, task_id).await.0, "CLAIMED");
}

/// Whether the liveness row of `worker_id` holds a free-lock mark.
async fn marked(pool: &TestPool, worker_id: &str) -> Option<bool> {
    sql::query_scalar(
        "SELECT lock_free_seen_at IS NOT NULL FROM horsies_worker_liveness WHERE worker_id = $1",
    )
    .bind(worker_id)
    .fetch_optional(pool)
    .await
    .expect("read the liveness row")
}

/// A pool on a database of its own, a copy of the installed schema.
async fn own_database() -> (TestDatabase, TestPool) {
    let database = TestDatabase::create().await;
    let pool = single_session_pool(database.url()).await;
    (database, pool)
}

/// A row that a live, not draining worker can run goes back to the queue:
/// PENDING, no owner, its wait set, no attempt charged. That worker's next
/// claim pass over the queue takes it.
#[tokio::test]
async fn a_row_that_a_live_worker_can_run_goes_back_and_that_worker_claims_it() {
    const QUEUE: &str = "unregistered_claims_live";
    let pool = pool().await;
    let name = own_task_name();
    let capable = format!("capable-{}", Uuid::new_v4());
    let session = live_worker(
        pool.url(),
        &capable,
        &Capability {
            task_names: &[&name],
            queues: &[QUEUE],
            classes: &["ISOLATED"],
        },
    )
    .await;
    let task_id = claimed_row(&pool, QUEUE, &name, "ISOLATED").await;

    assert_eq!(
        returned(&pool, task_id, 0.0).await,
        UnregisteredReturn::Released
    );
    let (status, owner, wait) = row_state(&pool, task_id).await;
    assert_eq!((status.as_str(), owner), ("PENDING", None));
    assert!(wait.is_some_and(|seconds| seconds <= 0.0), "{wait:?}");
    let attempts: i64 =
        sql::query_scalar("SELECT count(*) FROM horsies_task_attempts WHERE task_id = $1")
            .bind(task_id)
            .fetch_one(&pool)
            .await
            .expect("count the attempts");
    assert_eq!(attempts, 0);

    let request = crate::broker::claims::ClaimPassRequest {
        worker_id: capable.clone(),
        ..claim_request(QUEUE)
    };
    let pass = claim_pass(
        &core_pool_for_test_url(pool.url()),
        StatementLog::Off,
        &request,
    )
    .await
    .expect("the capable worker's claim pass");
    assert!(pass.claimed.iter().any(|row| row.id == task_id));
    assert_eq!(row_state(&pool, task_id).await.1, Some(capable.clone()));
    session.close().await;
    cleanup_tasks(&pool, &[task_id]).await;
}

/// A returned row is not claimed before its wait.
#[tokio::test]
async fn a_returned_row_is_not_claimed_before_its_wait() {
    const QUEUE: &str = "unregistered_claims_wait";
    let pool = pool().await;
    let name = own_task_name();
    let capable = format!("capable-{}", Uuid::new_v4());
    let session = live_worker(
        pool.url(),
        &capable,
        &Capability {
            task_names: &[&name],
            queues: &[QUEUE],
            classes: &["ISOLATED", "SHARED_ASYNC", "SHARED_THREAD"],
        },
    )
    .await;
    let task_id = claimed_row(&pool, QUEUE, &name, "ISOLATED").await;

    assert_eq!(
        returned(&pool, task_id, 30.0).await,
        UnregisteredReturn::Released
    );
    let wait = row_state(&pool, task_id).await.2.expect("a wait is set");
    assert!((25.0..=30.0).contains(&wait), "{wait}");
    let pass = claim_pass(
        &core_pool_for_test_url(pool.url()),
        StatementLog::Off,
        &claim_request(QUEUE),
    )
    .await
    .expect("a claim pass during the wait");
    assert!(pass.claimed.iter().all(|row| row.id != task_id));
    session.close().await;
    cleanup_tasks(&pool, &[task_id]).await;
}

/// With no worker that registers the name and a grace of 0, the claim
/// stays at the first return: the caller dispatches the row and the child
/// fails it as before. The row gets no mark.
#[tokio::test]
async fn with_no_worker_that_registers_the_name_and_no_grace_the_claim_stays() {
    const QUEUE: &str = "unregistered_claims_none";
    let pool = pool().await;
    let task_id = claimed_row(&pool, QUEUE, &own_task_name(), "ISOLATED").await;

    assert_eq!(
        returned(&pool, task_id, 0.0).await,
        UnregisteredReturn::NoCapableWorker
    );
    let (status, owner, wait) = row_state(&pool, task_id).await;
    assert_eq!(
        (status.as_str(), owner.as_deref(), wait),
        ("CLAIMED", Some(WORKER), None)
    );
    assert_eq!(awaiting_mark(&pool, task_id).await, None);
    cleanup_tasks(&pool, &[task_id]).await;
}

/// In its grace, a row that no worker can run goes back to its queue:
/// PENDING, no owner, no attempt charged, its mark set at the first return
/// and answered. A later return keeps the mark, and the wait grows with the
/// time waited, up to the cap of 30 s.
#[tokio::test]
async fn in_its_grace_a_row_that_no_worker_can_run_waits_with_a_growing_wait() {
    const QUEUE: &str = "unregistered_claims_awaiting";
    let pool = pool().await;
    let task_id = claimed_row(&pool, QUEUE, &own_task_name(), "ISOLATED").await;
    let before: (i32, Option<i32>) =
        sql::query_as("SELECT retry_count, attempt_claims FROM horsies_tasks WHERE id = $1")
            .bind(task_id)
            .fetch_one(&pool)
            .await
            .expect("read the counts of the row");

    let first = returned_in_grace(&pool, task_id, 1.0, ONE_MINUTE_GRACE).await;
    let mark = awaiting_mark(&pool, task_id)
        .await
        .expect("the first return sets the mark");
    assert_eq!(
        first,
        UnregisteredReturn::AwaitingCapableWorker { since: mark }
    );
    let (status, owner, wait) = row_state(&pool, task_id).await;
    assert_eq!((status.as_str(), owner), ("PENDING", None));
    assert!(
        wait.is_some_and(|seconds| (0.0..=1.0).contains(&seconds)),
        "{wait:?}"
    );
    let after: (i32, Option<i32>) =
        sql::query_as("SELECT retry_count, attempt_claims FROM horsies_tasks WHERE id = $1")
            .bind(task_id)
            .fetch_one(&pool)
            .await
            .expect("read the counts of the row");
    assert_eq!(after, before);
    let attempts: i64 =
        sql::query_scalar("SELECT count(*) FROM horsies_task_attempts WHERE task_id = $1")
            .bind(task_id)
            .fetch_one(&pool)
            .await
            .expect("count the attempts");
    assert_eq!(attempts, 0);

    for (waited_s, lowest_wait_s, highest_wait_s) in [(10.0, 9.0, 10.5), (50.0, 29.0, 30.0)] {
        let aged = age_awaiting_mark(&pool, task_id, waited_s).await;
        claim_again(&pool, task_id).await;
        assert_eq!(
            returned_in_grace(&pool, task_id, 1.0, ONE_MINUTE_GRACE).await,
            UnregisteredReturn::AwaitingCapableWorker { since: aged },
            "{waited_s} s waited"
        );
        assert_eq!(awaiting_mark(&pool, task_id).await, Some(aged));
        let wait = row_state(&pool, task_id).await.2.expect("a wait is set");
        assert!(
            (lowest_wait_s..=highest_wait_s).contains(&wait),
            "{waited_s} s waited: {wait}"
        );
    }
    cleanup_tasks(&pool, &[task_id]).await;
}

/// After its grace, a row that no worker can run keeps its claim, as with no
/// grace: the caller dispatches it and the child fails it.
#[tokio::test]
async fn after_its_grace_a_row_that_no_worker_can_run_keeps_its_claim() {
    const QUEUE: &str = "unregistered_claims_grace_end";
    let pool = pool().await;
    let task_id = claimed_row(&pool, QUEUE, &own_task_name(), "ISOLATED").await;
    assert!(matches!(
        returned_in_grace(&pool, task_id, 1.0, ONE_MINUTE_GRACE).await,
        UnregisteredReturn::AwaitingCapableWorker { .. }
    ));
    let aged = age_awaiting_mark(&pool, task_id, 61.0).await;
    claim_again(&pool, task_id).await;

    assert_eq!(
        returned_in_grace(&pool, task_id, 1.0, ONE_MINUTE_GRACE).await,
        UnregisteredReturn::NoCapableWorker
    );
    let (status, owner, wait) = row_state(&pool, task_id).await;
    assert_eq!(
        (status.as_str(), owner.as_deref(), wait),
        ("CLAIMED", Some(WORKER), None)
    );
    assert_eq!(awaiting_mark(&pool, task_id).await, Some(aged));
    cleanup_tasks(&pool, &[task_id]).await;
}

/// A return that finds a capable worker for a row that waits ends the wait:
/// `RELEASED`, and the mark is cleared.
#[tokio::test]
async fn a_capable_worker_ends_the_wait_and_clears_the_mark() {
    const QUEUE: &str = "unregistered_claims_wait_ends";
    let pool = pool().await;
    let name = own_task_name();
    let task_id = claimed_row(&pool, QUEUE, &name, "ISOLATED").await;
    assert!(matches!(
        returned_in_grace(&pool, task_id, 0.0, ONE_MINUTE_GRACE).await,
        UnregisteredReturn::AwaitingCapableWorker { .. }
    ));
    let capable = format!("capable-{}", Uuid::new_v4());
    let session = live_worker(
        pool.url(),
        &capable,
        &Capability {
            task_names: &[&name],
            queues: &[QUEUE],
            classes: &["ISOLATED"],
        },
    )
    .await;
    claim_again(&pool, task_id).await;

    assert_eq!(
        returned_in_grace(&pool, task_id, 0.0, ONE_MINUTE_GRACE).await,
        UnregisteredReturn::Released
    );
    assert_eq!(row_state(&pool, task_id).await.0, "PENDING");
    assert_eq!(awaiting_mark(&pool, task_id).await, None);
    session.close().await;
    cleanup_tasks(&pool, &[task_id]).await;
}

/// The claim steps of a worker send the grace that they were built with: a
/// row that no worker can run waits with a grace of one minute and keeps its
/// claim with a grace of 0.
#[tokio::test]
async fn the_claim_steps_send_their_grace() {
    const QUEUE: &str = "unregistered_claims_steps";
    let pool = pool().await;
    let app_config = crate::AppConfig::from_database_url(
        pool.url().to_owned(),
        crate::OutageTolerance::none(),
        crate::test_support::TEST_KEY_HORIZON,
    );
    let broker = Arc::new(
        PostgresBroker::connect_worker_with(&app_config.database, crate::ClientFamily::Rust)
            .await
            .expect("connect the worker broker to the test server"),
    );
    for (grace, waits) in [(ONE_MINUTE_GRACE, true), (NO_GRACE, false)] {
        let task_id = claimed_row(&pool, QUEUE, &own_task_name(), "ISOLATED").await;
        let steps = BrokerClaimSteps::new(Arc::clone(&broker), WORKER.to_owned(), grace);

        let outcomes = steps
            .return_unregistered(&[(task_id, generation())])
            .await
            .expect("return the unregistered claim through the claim steps");

        assert_eq!(outcomes.len(), 1);
        assert_eq!(outcomes[0].0, task_id);
        match (outcomes[0].1, waits) {
            (UnregisteredReturn::AwaitingCapableWorker { .. }, true)
            | (UnregisteredReturn::NoCapableWorker, false) => {}
            (other, _) => panic!("grace {} ms answered {other:?}", grace.get()),
        }
        cleanup_tasks(&pool, &[task_id]).await;
    }
}

/// The start of a row that waited clears its mark: a later wait of the row
/// (a retry) gets a full grace.
#[tokio::test]
async fn the_start_clears_the_mark() {
    const QUEUE: &str = "unregistered_claims_start";
    let pool = pool().await;
    ensure_recent_heartbeat_leaves(&pool).await;
    let task_id = claimed_row(&pool, QUEUE, &own_task_name(), "ISOLATED").await;
    assert!(matches!(
        returned_in_grace(&pool, task_id, 0.0, ONE_MINUTE_GRACE).await,
        UnregisteredReturn::AwaitingCapableWorker { .. }
    ));
    claim_again(&pool, task_id).await;

    let outcome = start_attempt(
        &core_pool_for_test_url(pool.url()),
        StatementLog::Off,
        &StartAttempt {
            task_id,
            fence: owned_claim(),
            worker_pid: 4242,
            worker_hostname: "lifecycle-host".to_owned(),
            worker_process_name: "lifecycle-process".to_owned(),
        },
        crate::db::WorkDeadline::start_attempt(),
    )
    .await
    .expect("start");

    assert!(
        matches!(outcome, StartOutcome::Started { .. }),
        "{outcome:?}"
    );
    assert_eq!(row_state(&pool, task_id).await.0, "RUNNING");
    assert_eq!(awaiting_mark(&pool, task_id).await, None);
    cleanup_tasks(&pool, &[task_id]).await;
}

/// A worker whose stop began does not count: the drain flag is written on
/// its row, and the claim stays.
#[tokio::test]
async fn a_draining_worker_does_not_count() {
    const QUEUE: &str = "unregistered_claims_draining";
    let pool = pool().await;
    let name = own_task_name();
    let draining = format!("draining-{}", Uuid::new_v4());
    let session = live_worker(
        pool.url(),
        &draining,
        &Capability {
            task_names: &[&name],
            queues: &[QUEUE],
            classes: &["ISOLATED"],
        },
    )
    .await;
    let core = core_pool_for_test_url(pool.url());
    assert_eq!(
        mark_worker_draining(&core, StatementLog::Off, &draining)
            .await
            .expect("mark the worker draining"),
        DrainMark::Draining
    );
    assert_eq!(
        mark_worker_draining(
            &core,
            StatementLog::Off,
            &format!("absent-{}", Uuid::new_v4())
        )
        .await
        .expect("mark an absent worker draining"),
        DrainMark::NoLivenessRow
    );
    let task_id = claimed_row(&pool, QUEUE, &name, "ISOLATED").await;

    assert_eq!(
        returned(&pool, task_id, 0.0).await,
        UnregisteredReturn::NoCapableWorker
    );
    session.close().await;
    cleanup_tasks(&pool, &[task_id]).await;
}

/// A live worker that registers the name counts only when it also claims
/// the row's queue and serves the row's class.
#[tokio::test]
async fn a_worker_of_another_queue_or_class_does_not_count() {
    const QUEUE: &str = "unregistered_claims_fit";
    let pool = pool().await;
    let name = own_task_name();
    let other_queue = live_worker(
        pool.url(),
        &format!("other-queue-{}", Uuid::new_v4()),
        &Capability {
            task_names: &[&name],
            queues: &["unregistered_claims_elsewhere"],
            classes: &["ISOLATED"],
        },
    )
    .await;
    let other_class = live_worker(
        pool.url(),
        &format!("other-class-{}", Uuid::new_v4()),
        &Capability {
            task_names: &[&name],
            queues: &[QUEUE],
            classes: &["SHARED_ASYNC"],
        },
    )
    .await;
    let task_id = claimed_row(&pool, QUEUE, &name, "ISOLATED").await;

    assert_eq!(
        returned(&pool, task_id, 0.0).await,
        UnregisteredReturn::NoCapableWorker
    );
    other_queue.close().await;
    other_class.close().await;
    cleanup_tasks(&pool, &[task_id]).await;
}

/// A claim that is not held at the given generation is not touched.
#[tokio::test]
async fn a_claim_held_at_another_generation_is_not_held() {
    const QUEUE: &str = "unregistered_claims_not_held";
    let pool = pool().await;
    let task_id = claimed_row(&pool, QUEUE, &own_task_name(), "ISOLATED").await;
    let _moved = sql::query(
        "UPDATE horsies_tasks SET claimed_at = claimed_at + interval '1 second' WHERE id = $1",
    )
    .bind(task_id)
    .execute(&pool)
    .await
    .expect("move the claim generation");

    assert_eq!(
        returned(&pool, task_id, 0.0).await,
        UnregisteredReturn::NotHeld
    );
    assert_eq!(row_state(&pool, task_id).await.0, "CLAIMED");
    cleanup_tasks(&pool, &[task_id]).await;
}

/// The sole worker that can run the row lost its lock: within its regain
/// bound the row waits for it, and the first return marks the free lock;
/// the sweep of ended workers keeps that row. Past the bound the claim
/// stays, and the sweep deletes the row.
#[tokio::test]
async fn a_brief_lock_loss_within_the_regain_bound_waits_and_past_it_the_claim_stays() {
    const QUEUE: &str = "unregistered_claims_grace";
    let (database, pool) = own_database().await;
    let name = own_task_name();
    let lost = format!("lost-{}", Uuid::new_v4());
    live_worker(
        database.url(),
        &lost,
        &Capability {
            task_names: &[&name],
            queues: &[QUEUE],
            classes: &["ISOLATED"],
        },
    )
    .await
    .close()
    .await;
    let task_id = claimed_row(&pool, QUEUE, &name, "ISOLATED").await;
    assert_eq!(marked(&pool, &lost).await, Some(false));

    assert_eq!(
        returned(&pool, task_id, 0.0).await,
        UnregisteredReturn::Released
    );
    assert_eq!(marked(&pool, &lost).await, Some(true));
    let core = core_pool_for_test_url(pool.url());
    let _swept = forget_ended_workers(&core, StatementLog::Off)
        .await
        .expect("sweep within the grace");
    assert_eq!(marked(&pool, &lost).await, Some(true));

    let _aged = sql::query(
        "UPDATE horsies_worker_liveness
         SET lock_free_seen_at = clock_timestamp() - make_interval(secs => $2::float8)
         WHERE worker_id = $1",
    )
    .bind(&lost)
    .bind((REGAIN_BOUND_MS as f64) / 1000.0 + 1.0)
    .execute(&pool)
    .await
    .expect("age the free-lock mark past the regain bound");
    let _claimed_again = sql::query(
        "UPDATE horsies_tasks
         SET status = 'CLAIMED', claimed_by_worker_id = $2, claimed_at = $3,
             claim_expires_at = NOW() + interval '5 minutes', next_retry_at = NULL
         WHERE id = $1",
    )
    .bind(task_id)
    .bind(WORKER)
    .bind(generation())
    .execute(&pool)
    .await
    .expect("claim the row again");
    assert_eq!(
        returned(&pool, task_id, 0.0).await,
        UnregisteredReturn::NoCapableWorker
    );
    cleanup_tasks(&pool, &[task_id]).await;
    let _swept = forget_ended_workers(&core, StatementLog::Off)
        .await
        .expect("sweep past the grace");
    assert_eq!(marked(&pool, &lost).await, None);
    database.drop().await;
}

/// A take after a lost session clears the free-lock mark and keeps the
/// drain flag: a worker that takes its lock again during its stop stays
/// draining.
#[tokio::test]
async fn a_take_again_clears_the_mark_and_keeps_the_drain_flag() {
    let (database, pool) = own_database().await;
    let worker_id = format!("again-{}", Uuid::new_v4());
    let capability = Capability {
        task_names: &["unregistered.test.again"],
        queues: &["unregistered_claims_again"],
        classes: &["ISOLATED"],
    };
    live_worker(database.url(), &worker_id, &capability)
        .await
        .close()
        .await;
    let _marked = sql::query(
        "UPDATE horsies_worker_liveness
         SET lock_free_seen_at = clock_timestamp(), draining = true WHERE worker_id = $1",
    )
    .bind(&worker_id)
    .execute(&pool)
    .await
    .expect("mark the row free and draining");

    let session = live_worker(database.url(), &worker_id, &capability).await;

    let state: (bool, bool) = sql::query_as(
        "SELECT lock_free_seen_at IS NULL, draining FROM horsies_worker_liveness WHERE worker_id = $1",
    )
    .bind(&worker_id)
    .fetch_one(&pool)
    .await
    .expect("read the liveness row");
    assert_eq!(state, (true, true));
    session.close().await;
    database.drop().await;
}

/// The return refuses (22023) a delay that is negative, infinite or NaN,
/// arrays of different lengths, a grace outside 0 to one day, a cap of the
/// wait outside 1 ms to one day and a NULL argument, and changes nothing.
#[tokio::test]
async fn the_return_refuses_a_bad_delay_and_arrays_of_different_lengths() {
    const QUEUE: &str = "unregistered_claims_refused";
    let pool = pool().await;
    let task_id = claimed_row(&pool, QUEUE, &own_task_name(), "ISOLATED").await;
    let cases: [(&str, &str); 12] = [
        ("a negative delay", "ARRAY[-1.0]::float8[], 60000, 30000"),
        (
            "an infinite delay",
            "ARRAY['Infinity']::float8[], 60000, 30000",
        ),
        ("a NaN delay", "ARRAY['NaN']::float8[], 60000, 30000"),
        ("no delay for the row", "ARRAY[]::float8[], 60000, 30000"),
        ("a negative grace", "ARRAY[1.0]::float8[], -1, 30000"),
        (
            "a grace above one day",
            "ARRAY[1.0]::float8[], 86400001, 30000",
        ),
        ("a NULL grace", "ARRAY[1.0]::float8[], NULL, 30000"),
        ("a cap of 0", "ARRAY[1.0]::float8[], 60000, 0"),
        ("a negative cap", "ARRAY[1.0]::float8[], 60000, -1"),
        (
            "a cap above one day",
            "ARRAY[1.0]::float8[], 60000, 86400001",
        ),
        ("a NULL cap", "ARRAY[1.0]::float8[], 60000, NULL"),
        ("a NULL delay array", "NULL, 60000, 30000"),
    ];
    for (name, delays) in cases {
        let statement = format!(
            "SELECT outcome FROM horsies_release_unregistered_claims(
                ARRAY[$1]::uuid[], ARRAY[$2]::timestamptz[], $3, {delays})"
        );
        let refused = sql::query_scalar::<String>(&statement)
            .bind(task_id)
            .bind(generation())
            .bind(WORKER)
            .fetch_one(&pool)
            .await
            .expect_err(name);
        assert_eq!(refused.sqlstate(), Some("22023"), "{name}: {refused:?}");
    }
    let no_worker = sql::query_scalar::<String>(
        "SELECT outcome FROM horsies_release_unregistered_claims(
            ARRAY[$1]::uuid[], ARRAY[$2]::timestamptz[], NULL, ARRAY[1.0]::float8[], 60000, 30000)",
    )
    .bind(task_id)
    .bind(generation())
    .fetch_one(&pool)
    .await
    .expect_err("a NULL worker id");
    assert_eq!(no_worker.sqlstate(), Some("22023"), "{no_worker:?}");
    assert_eq!(row_state(&pool, task_id).await.0, "CLAIMED");
    assert_eq!(awaiting_mark(&pool, task_id).await, None);
    cleanup_tasks(&pool, &[task_id]).await;
}

/// A PENDING row of `task_name` on `queue` with `priority`.
async fn pending_row(pool: &TestPool, queue: &'static str, task_name: &str, priority: i32) -> Uuid {
    let task_id = seed_task(
        pool,
        &TaskSeed {
            queue_name: queue,
            ..TaskSeed::pending()
        },
    )
    .await;
    let _named = sql::query("UPDATE horsies_tasks SET task_name = $2, priority = $3 WHERE id = $1")
        .bind(task_id)
        .bind(task_name)
        .bind(priority)
        .execute(pool)
        .await
        .expect("name the task and set its priority");
    task_id
}

/// A worker that learned that another worker runs a task name skips it: its
/// claim pass of up to two rows neither plans nor takes the row of that name
/// at the head of the queue, and takes the row behind it in full (one row
/// planned, one taken: no short take). The next pass of a worker that skips
/// nothing (a capable one) takes the skipped row.
#[tokio::test]
async fn a_pass_that_skips_a_name_leaves_its_rows_to_a_capable_worker() {
    const QUEUE: &str = "unregistered_claims_skip";
    let pool = pool().await;
    let skipped = own_task_name();
    let head = pending_row(&pool, QUEUE, &skipped, 1).await;
    let behind = pending_row(&pool, QUEUE, &own_task_name(), 100).await;
    let core = core_pool_for_test_url(pool.url());

    let incapable = crate::broker::claims::ClaimPassRequest {
        worker_id: format!("incapable-{}", Uuid::new_v4()),
        max_claim_batch: 2,
        skipped_task_names: SkippedTaskNames::of_names([skipped.clone()])
            .expect("one skipped name"),
        ..claim_request(QUEUE)
    };
    let pass = claim_pass(&core, StatementLog::Off, &incapable)
        .await
        .expect("the claim pass of the incapable worker");
    assert_eq!(
        pass.claimed.iter().map(|row| row.id).collect::<Vec<_>>(),
        vec![behind]
    );
    assert_eq!(pass.take, ClaimTake::Full);
    assert_eq!(row_state(&pool, head).await.0, "PENDING");

    let capable = crate::broker::claims::ClaimPassRequest {
        worker_id: format!("capable-{}", Uuid::new_v4()),
        ..claim_request(QUEUE)
    };
    let pass = claim_pass(&core, StatementLog::Off, &capable)
        .await
        .expect("the claim pass of the capable worker");
    assert_eq!(
        pass.claimed.iter().map(|row| row.id).collect::<Vec<_>>(),
        vec![head]
    );
    cleanup_tasks(&pool, &[head, behind]).await;
}

/// The sweep of ended workers marks an ended worker at its first sweep and
/// keeps its row with its drain flag; a sweep within the regain bound keeps
/// it; a sweep after the mark is the regain bound old deletes it.
#[tokio::test]
async fn the_sweep_marks_an_ended_worker_first_and_deletes_it_after_the_regain_bound() {
    let (database, pool) = own_database().await;
    let ended = format!("ended-{}", Uuid::new_v4());
    live_worker(
        database.url(),
        &ended,
        &Capability {
            task_names: &["unregistered.test.sweep"],
            queues: &["unregistered_claims_sweep"],
            classes: &["ISOLATED"],
        },
    )
    .await
    .close()
    .await;
    let _draining =
        sql::query("UPDATE horsies_worker_liveness SET draining = true WHERE worker_id = $1")
            .bind(&ended)
            .execute(&pool)
            .await
            .expect("mark the worker draining");
    let core = core_pool_for_test_url(pool.url());

    let first = forget_ended_workers(&core, StatementLog::Off)
        .await
        .expect("the first sweep");
    assert_eq!(first, 0);
    assert_eq!(marked(&pool, &ended).await, Some(true));
    let draining: bool =
        sql::query_scalar("SELECT draining FROM horsies_worker_liveness WHERE worker_id = $1")
            .bind(&ended)
            .fetch_one(&pool)
            .await
            .expect("read the drain flag");
    assert!(draining);
    let within = forget_ended_workers(&core, StatementLog::Off)
        .await
        .expect("a sweep within the grace");
    assert_eq!(within, 0);
    assert_eq!(marked(&pool, &ended).await, Some(true));

    let _aged = sql::query(
        "UPDATE horsies_worker_liveness
         SET lock_free_seen_at = clock_timestamp() - make_interval(secs => $2::float8)
         WHERE worker_id = $1",
    )
    .bind(&ended)
    .bind((REGAIN_BOUND_MS as f64) / 1000.0 + 1.0)
    .execute(&pool)
    .await
    .expect("age the free-lock mark past the regain bound");
    let past = forget_ended_workers(&core, StatementLog::Off)
        .await
        .expect("a sweep past the grace");
    assert_eq!(past, 1);
    assert_eq!(marked(&pool, &ended).await, None);
    database.drop().await;
}
