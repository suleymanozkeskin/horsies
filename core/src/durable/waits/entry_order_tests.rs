//! Live PostgreSQL tests of the attempt entries that a wait on task runs holds: a wait
//! for ends is no obstacle for a begin, and a wait on several runs takes the entries in
//! the order of the ids, as every writer of several entries does. Either rule broken
//! lets a wait and a batch of begins or ends wait for each other.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use tokio_postgres::Client;
use uuid::Uuid;

use super::many_runs_tests::{all_of, end_of, harness, send_tasks, suspends, SeenAll, WAITER};
use perennial_core_store::test_support::connect;

/// The longest time that a test waits for another session: far above the time of the
/// few statements of a wake-up.
const SESSION_WAIT_LIMIT: Duration = Duration::from_secs(20);

/// The time between two looks at the sessions of the server.
const LOOK_AGAIN_AFTER: Duration = Duration::from_millis(20);

/// Returns when a session of the server waits for a lock of the session `holder`.
async fn until_one_waits_for(observer: &Client, holder: i32) {
    let looks = async {
        loop {
            let waits: bool = observer
                .query_one(
                    "SELECT EXISTS (SELECT FROM pg_stat_activity a \
                                    WHERE $1 = ANY(pg_blocking_pids(a.pid)))",
                    &[&holder],
                )
                .await
                .expect("read the sessions")
                .get(0);
            if waits {
                return;
            }
            tokio::time::sleep(LOOK_AGAIN_AFTER).await;
        }
    };
    tokio::time::timeout(SESSION_WAIT_LIMIT, looks)
        .await
        .expect("the wait waits for the entry that the test holds");
}

/// Whether another session can lock the entry of `task_run` for its end now.
async fn is_free_for_its_end(observer: &Client, task_run: Uuid) -> bool {
    let free: i64 = observer
        .query_one(
            "SELECT count(*) FROM ( \
                 SELECT 1 FROM perennial.perennial_attempt_queue WHERE task_run_id = $1 \
                 FOR UPDATE SKIP LOCKED) entry",
            &[&task_run],
        )
        .await
        .expect("try the entry")
        .get(0);
    free == 1
}

/// A begin changes the entry and does not delete it. The wait for the end of that run
/// goes on beside it.
#[tokio::test]
async fn a_wait_for_ends_does_not_wait_for_an_open_begin_of_one_of_its_runs() {
    let h = harness().await;
    let runs = send_tasks(&h, "t.a", 2).await;
    let mut begins = connect(h.db.url()).await;
    let begin = begins.transaction().await.expect("begin");
    let changed = begin
        .execute(
            "UPDATE perennial.perennial_attempt_queue SET due_at = due_at WHERE task_run_id = $1",
            &[&runs[1].task_run_id],
        )
        .await
        .expect("change the entry as a begin does");
    assert_eq!(changed, 1);

    let _waiter = h.start_graph(WAITER, 1, b"{}").await;
    let members: Vec<_> = runs.into_iter().map(end_of).collect();
    let waits = suspends(&h, all_of(&members, &SeenAll::default()));
    tokio::time::timeout(SESSION_WAIT_LIMIT, waits)
        .await
        .expect("the wait is recorded while the begin is open");

    begin.rollback().await.expect("end the begin");
    h.teardown().await;
}

/// The members name the run with the higher id first. While the wait waits for the entry
/// of the lower one, it holds no entry: a batch of ends that has the lower entry gets the
/// higher one too.
#[tokio::test]
async fn a_wait_on_task_runs_holds_no_entry_while_it_waits_for_a_lower_one() {
    let h = harness().await;
    let mut runs = send_tasks(&h, "t.a", 2).await;
    runs.sort_by_key(|run| std::cmp::Reverse(run.task_run_id));
    let (higher, lower) = (runs[0].task_run_id, runs[1].task_run_id);
    let observer = connect(h.db.url()).await;
    let mut ends = connect(h.db.url()).await;
    let end = ends.transaction().await.expect("begin");
    let holder: i32 = end
        .query_one(
            "SELECT pg_backend_pid() FROM perennial.perennial_attempt_queue \
             WHERE task_run_id = $1 FOR UPDATE",
            &[&lower],
        )
        .await
        .expect("lock the lower entry as a batch of ends does")
        .get(0);

    let _waiter = h.start_graph(WAITER, 1, b"{}").await;
    let members: Vec<_> = runs.into_iter().map(end_of).collect();
    let seen = SeenAll::default();
    let ends_the_hold = async {
        until_one_waits_for(&observer, holder).await;
        let free = is_free_for_its_end(&observer, higher).await;
        end.rollback().await.expect("free the lower entry");
        free
    };
    let ((), higher_was_free) = tokio::join!(suspends(&h, all_of(&members, &seen)), ends_the_hold);

    assert!(
        higher_was_free,
        "the wait held the entry of {higher} while it waited for the entry of {lower}"
    );
    h.teardown().await;
}
