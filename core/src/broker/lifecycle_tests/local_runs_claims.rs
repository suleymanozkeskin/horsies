//! The claim pass with the runs of the claiming worker (migration 1026),
//! run against the test database: the use of a budget is the greater of
//! the worker's rows in flight and the slots that its own runs take, and
//! the pass takes no row of a task that a run of the worker still holds.
//!
//! Each case seeds the rows as stale recovery leaves them while the
//! worker's children still run: the recovered task is gone from the live
//! table or back in `PENDING` for its next attempt, and the worker holds
//! no row in flight. The local runs say what the children still hold.
//! Each case uses a queue and worker ids of its own.

use uuid::Uuid;

use super::support::*;
use crate::broker::claims::{
    claim_pass, ClaimPass, ClaimPassRequest, ClaimTake, LocalRuns, LocalTaken,
};
use crate::broker::core_rows::StatementLog;
use crate::broker::pools::core_pool_for_test_url;
use crate::test_support::sql::{self, TestPool};

/// The runs of a worker whose isolated children take `isolated` slots and
/// hold `live`.
fn isolated_runs(isolated: u32, live: &[Uuid]) -> LocalRuns {
    LocalRuns::of_runs(
        LocalTaken {
            isolated,
            shared_async: 0,
            shared_thread: 0,
        },
        live.iter().copied(),
    )
    .expect("a few live tasks")
}

/// One pass of `worker_id` over `queue` with an `ISOLATED` budget of
/// `slots` that every class routes to, hard cap mode, and `local_runs`.
fn request(queue: &str, worker_id: &str, slots: u32, local_runs: LocalRuns) -> ClaimPassRequest {
    use crate::core::task::Execution;
    ClaimPassRequest {
        worker_id: worker_id.to_owned(),
        classes: crate::broker::claims::ClaimClasses::new(
            std::collections::HashMap::from([(Execution::Isolated, slots)]),
            std::collections::HashMap::from([
                (Execution::Isolated, Execution::Isolated),
                (Execution::SharedAsync, Execution::Isolated),
                (Execution::SharedThread, Execution::Isolated),
            ]),
        )
        .expect("every route names the ISOLATED budget"),
        local_runs,
        ..claim_request(queue)
    }
}

async fn pass(pool: &TestPool, request: &ClaimPassRequest) -> ClaimPass {
    claim_pass(
        &core_pool_for_test_url(pool.url()),
        StatementLog::Off,
        request,
    )
    .await
    .expect("one claim pass")
}

fn ids(pass: &ClaimPass) -> Vec<Uuid> {
    pass.claimed.iter().map(|row| row.id).collect()
}

/// A due row on `queue` with `priority` and `retry_count` retries used: a
/// row that recovery sent back for its next attempt has one.
async fn due_row(pool: &TestPool, queue: &'static str, priority: i32, retry_count: i32) -> Uuid {
    let task_id = seed_task(
        pool,
        &TaskSeed {
            queue_name: queue,
            retry_count,
            max_retries: 3,
            ..TaskSeed::pending()
        },
    )
    .await;
    let _prioritized = sql::query("UPDATE horsies_tasks SET priority = $2 WHERE id = $1")
        .bind(task_id)
        .bind(priority)
        .execute(pool)
        .await
        .expect("set the priority of the row");
    task_id
}

/// The status and the owner of the live row of `task_id`.
async fn row_state(pool: &TestPool, task_id: Uuid) -> (String, Option<String>) {
    sql::query_as("SELECT status, claimed_by_worker_id FROM horsies_tasks WHERE id = $1")
        .bind(task_id)
        .fetch_one(pool)
        .await
        .expect("read the task row")
}

/// The scenario of two isolated slots that run A and B while a peer's
/// recovery ends A and sends B back for its next attempt: the worker holds
/// no row in flight, but its children still take both slots. Its pass
/// claims nothing, and both due rows (B's next attempt, and C) stay for an
/// idle peer, whose pass takes them. Before the runs counted, the pass took
/// both rows into slots that no child could take.
#[tokio::test]
async fn after_a_recovery_the_slots_of_runs_that_go_on_stay_taken() {
    const QUEUE: &str = "local_runs_recovered_slots";
    let pool = pool().await;
    let recovered = Uuid::new_v4();
    let next_attempt = due_row(&pool, QUEUE, 1, 1).await;
    let behind = due_row(&pool, QUEUE, 100, 0).await;
    let worker = format!("local-runs-owner-{}", Uuid::new_v4());

    let owner = pass(
        &pool,
        &request(
            QUEUE,
            &worker,
            2,
            isolated_runs(2, &[recovered, next_attempt]),
        ),
    )
    .await;
    assert!(ids(&owner).is_empty(), "{owner:?}");
    assert_eq!(owner.take, ClaimTake::Full);
    assert_eq!(
        row_state(&pool, next_attempt).await,
        ("PENDING".to_owned(), None)
    );
    assert_eq!(row_state(&pool, behind).await, ("PENDING".to_owned(), None));

    let peer = format!("local-runs-peer-{}", Uuid::new_v4());
    let peer_pass = pass(&pool, &request(QUEUE, &peer, 2, LocalRuns::none())).await;
    assert_eq!(ids(&peer_pass), vec![next_attempt, behind]);
    cleanup_tasks(&pool, &[next_attempt, behind]).await;
}

/// The next attempt of a task never starts on the worker while an earlier
/// attempt of it is live there. B's first attempt ends its stop on one of
/// three slots after recovery sent B back; the worker's pass takes C, the
/// row behind B, and leaves B, with no short take. Once the run of the first
/// attempt ended, the next pass takes B with its retry count.
#[tokio::test]
async fn a_next_attempt_waits_until_the_earlier_attempt_left_the_worker() {
    const QUEUE: &str = "local_runs_next_attempt";
    let pool = pool().await;
    let next_attempt = due_row(&pool, QUEUE, 1, 1).await;
    let behind = due_row(&pool, QUEUE, 100, 0).await;
    let worker = format!("local-runs-worker-{}", Uuid::new_v4());

    let during = pass(
        &pool,
        &request(QUEUE, &worker, 3, isolated_runs(1, &[next_attempt])),
    )
    .await;
    assert_eq!(ids(&during), vec![behind]);
    assert_eq!(during.take, ClaimTake::Full);
    assert_eq!(
        row_state(&pool, next_attempt).await,
        ("PENDING".to_owned(), None)
    );

    let after = pass(
        &pool,
        &request(QUEUE, &worker, 3, isolated_runs(1, &[behind])),
    )
    .await;
    assert_eq!(ids(&after), vec![next_attempt]);
    assert_eq!(after.claimed[0].retry_count, 1);
    assert_eq!(
        row_state(&pool, next_attempt).await,
        ("CLAIMED".to_owned(), Some(worker.clone()))
    );
    cleanup_tasks(&pool, &[next_attempt, behind]).await;
}
