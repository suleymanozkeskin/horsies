//! The order of a keyed send's two shared writes: its route pair first, then
//! its key row. An end batch writes them in the same order (its route pairs,
//! then the key rows of the task runs that end), so a send that waits for a
//! route pair holds no key row, and the end of the key's run never waits for
//! that send.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::harness::{count, finishes_without_waiting, wait_until_blocked_by, Holder, LockWait};
use super::task_support::{end_row, plain_item, sent, take_entry};
use perennial_core_model::core::task::SendOnce;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::{send_task, NoticeDrain, SendMode, SendTaskError};
use perennial_core_store::broker::terminalization::{
    end_task_run, EndBatchOptions, EndTaskRunItem,
};
use perennial_core_store::history::enqueue::{prepare_task_send, OptionSource, PrepareSendConfig};
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

/// The key of both sends.
const KEY: &str = "one-order";
/// How long the key answers for its ended run.
const KEEP_SECONDS: u64 = 3_600;
/// The priority of the second send: a route pair that no send wrote yet.
const NEW_PAIR_PRIORITY: i16 = 77;

/// A session whose open transaction wrote the route pair of the second send, so that the send waits for it.
async fn holder_of_the_new_pair(fx: &TaskSendFixture, route: i32) -> Holder {
    let pair = Holder::connect(fx.pool.url()).await;
    pair.begin().await;
    let inserted = pair
        .execute(
            "INSERT INTO perennial.perennial_route_priorities (route_id, priority) VALUES ($1, $2)",
            &[&route, &NEW_PAIR_PRIORITY],
        )
        .await;
    assert_eq!(inserted, 1);
    pair
}

#[tokio::test]
async fn a_keyed_send_that_waits_for_its_route_pair_holds_no_key_row_and_the_end_of_the_keys_run_does_not_wait(
) {
    let fx = TaskSendFixture::new().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let mut first = plain_item(&fx, "keyed");
    first.once = Some(SendOnce::new(KEY, KEEP_SECONDS).expect("a key"));
    let (first_run, _unlimited) = sent(&fx, &first).await;
    let fence = take_entry(&fx, &observer, first_run, 3).await;
    let route: i32 = observer
        .query_one(
            "SELECT route_id FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
            &[&first_run],
        )
        .await
        .expect("read the route")
        .get(0);
    let pair = holder_of_the_new_pair(&fx, route).await;
    let mut second = first.clone();
    second.priority = NEW_PAIR_PRIORITY;
    second.priority_source = OptionSource::Caller;
    let second = prepare_task_send(&second, &PrepareSendConfig::default()).expect("a valid send");
    let end = EndTaskRunItem::worker_completed(fence, fx.period_14d_class, Some(b"{}".to_vec()));
    let drain = NoticeDrain::LeaveInOutbox;
    let (answer, ()) = tokio::join!(
        send_task(&fx.core, StatementLog::Off, drain, &second, SendMode::Fresh),
        async {
            let _send_waits = wait_until_blocked_by(&observer, pair.pid(), LockWait::Row).await;
            let ended = finishes_without_waiting(
                "the end of the key's run",
                end_task_run(
                    &fx.core,
                    StatementLog::Off,
                    None,
                    &end,
                    EndBatchOptions::default(),
                    None,
                ),
            )
            .await
            .expect("the end of the key's run");
            assert!(ended.is_applied_or_already(), "got {ended:?}");
            pair.rollback().await;
        }
    );
    assert!(
        matches!(
            answer,
            Err(SendTaskError::KeyConflict {
                existing_end_kind:
                    perennial_core_store::broker::enqueue_task::ReplayedRunEnd::Ended(
                        perennial_core_model::catalog::RunEndKind::Completed
                    ),
                ..
            })
        ),
        "the send reads the key after the end committed: another request of an ended key \
         inside its keep window: {answer:?}"
    );
    assert_eq!(end_row(&observer, first_run).await.outcome, 1);
    let key_ended = count(
        &observer,
        "SELECT count(*) FROM perennial.perennial_idempotency_keys WHERE subject_id = $1 AND state = 2",
        &[&first_run],
    )
    .await;
    assert_eq!(key_ended, 1);
}
