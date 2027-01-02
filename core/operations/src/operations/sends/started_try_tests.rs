//! What `give_up_after` does not cut: a try that has started. The bound decides
//! whether another try begins; the waits inside a try end by the limits of the
//! pool (`acquire_timeout` for the connection, the bound of a caller's work for the
//! statements).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use tokio::time::Instant;

use crate::client_calls::give_up::GiveUpAfter;
use crate::client_calls::give_up::RepairCounts;
use crate::operations::repair::{dispatch_within_bound, CallBound};
use crate::operations::sends::task_send::SendTask;
use crate::operations::CallMode;
use perennial_core_db::db::CheckoutClass;
use perennial_core_db::db_test_support::lock_waits::wait_for_a_lock_wait_on;
use perennial_core_model::core::fault_seam::FaultSeam;
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::enqueue_task::SendItemOutcome;
use perennial_core_store::history::enqueue::{PrepareSendConfig, TaskSendItem};
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

/// The bound of the call of each test.
const BOUND: GiveUpAfter = GiveUpAfter::from_micros(200_000);

/// How long the wait inside the first try lasts: well above [`BOUND`].
const WAIT_OF_THE_TRY: Duration = Duration::from_millis(1_500);

/// Sends one task within [`BOUND`]. Gives how long the call took, after it checked
/// that the call sent the task in its one try.
async fn sent_in_one_try(fixture: &TaskSendFixture, on: &Connected) -> Duration {
    let item = TaskSendItem::new("plain_task", fixture.period_14d_class, b"{}".to_vec());
    let send = SendTask::prepare(&item, &PrepareSendConfig::default()).expect("a valid send");
    let run = send.task_run_id().uuid();
    let counts = RepairCounts::default();
    let started = Instant::now();
    let within = CallBound {
        bound: BOUND,
        started,
        counts: &counts,
    };

    let answer = dispatch_within_bound(
        on,
        send,
        CallMode::FIRST_FROM_APP,
        &FaultSeam::Production,
        &within,
    )
    .await
    .expect("the task is sent");

    let took = started.elapsed();
    assert!(
        matches!(answer.item, SendItemOutcome::Sent { task_run_id, .. } if task_run_id == run),
        "{answer:?}"
    );
    assert_eq!(counts.snapshot(), RepairCounts::default().snapshot());
    took
}

#[tokio::test]
async fn a_try_that_waits_for_a_connection_goes_on_after_the_bound_of_its_call() {
    let fixture = TaskSendFixture::new().await;
    let on = Connected::for_test_url(fixture.pool.url()).await;
    let pools = on.open_pools().expect("the client is connected");
    let mut held = Vec::new();
    for _ in 0..pools.main().sizing().size() {
        held.push(
            pools
                .main()
                .checkout(CheckoutClass::Batch)
                .await
                .expect("a free connection"),
        );
    }

    let free_them = async {
        tokio::time::sleep(WAIT_OF_THE_TRY).await;
        drop(held);
    };
    let (took, ()) = tokio::join!(sent_in_one_try(&fixture, &on), free_them);

    assert!(took >= WAIT_OF_THE_TRY, "{took:?}");
}

#[tokio::test]
async fn a_try_whose_statement_waits_goes_on_after_the_bound_of_its_call() {
    let fixture = TaskSendFixture::new().await;
    let on = Connected::for_test_url(fixture.pool.url()).await;
    let holder = perennial_core_store::test_support::connect(fixture.pool.url()).await;
    holder
        .batch_execute(
            "BEGIN; LOCK TABLE perennial.perennial_attempt_queue IN ACCESS EXCLUSIVE MODE",
        )
        .await
        .expect("take the lock");
    let watcher = perennial_core_store::test_support::connect(fixture.pool.url()).await;

    let give_it_back = async {
        wait_for_a_lock_wait_on(&watcher, "perennial_attempt_queue").await;
        tokio::time::sleep(WAIT_OF_THE_TRY).await;
        holder
            .batch_execute("ROLLBACK")
            .await
            .expect("give it back");
    };
    let (took, ()) = tokio::join!(sent_in_one_try(&fixture, &on), give_it_back);

    assert!(took >= WAIT_OF_THE_TRY, "{took:?}");
}
