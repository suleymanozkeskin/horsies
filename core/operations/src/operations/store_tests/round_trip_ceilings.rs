//! The tests of `broker::round_trip_ceilings` that use the layer operations.

use crate::operations::reads::target::ExpectedDefinition;
use crate::operations::reads::task_wait::WaitTaskRun;
use crate::operations_test_support::round_trip_ceilings::{
    connect_plain, counted_call, named, FIRST_READ_ONLY,
};
use perennial_core_model::refusal::TaskRunId;
use perennial_core_store::broker::owed_notices::PumpPool;
use perennial_core_store::broker::round_trip_ceilings::{TYPED_WAIT_ENDED, TYPED_WAIT_LIVE};
use perennial_core_store::history::enqueue::TaskSendItem;
use perennial_core_store::test_support::round_trip_ceilings::{send_item, within};
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;
use std::future::Future;

fn typed_task_wait(run: TaskRunId, definition: &str) -> WaitTaskRun {
    WaitTaskRun {
        run,
        expected: ExpectedDefinition::Named(named(definition)),
        max_wait: crate::operations::wire::families::reads::MaxWait::new(FIRST_READ_ONLY)
            .expect("the first read-only wait is inside the wait bound"),
    }
}

#[tokio::test]
async fn a_typed_wait_on_a_live_run_stays_within_its_ceiling() {
    let fx = TaskSendFixture::new().await;
    let on = connect_plain(fx.pool.url()).await;
    let item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
    let warm = TaskRunId::new(send_item(&fx, &item).await);
    let _warm = counted_call(&on, typed_task_wait(warm, "plain_task")).await;
    let run = TaskRunId::new(send_item(&fx, &item).await);
    let (count, _) = counted_call(&on, typed_task_wait(run, "plain_task")).await;
    within("typed wait, live run", count, TYPED_WAIT_LIVE);
}

/// The count does not grow with the classes: a wait looks first in the class of the last
/// ended run of the task.
#[tokio::test]
async fn a_typed_wait_on_an_ended_run_stays_within_its_ceiling_in_every_class() {
    let fx = TaskSendFixture::new().await;
    for class in [fx.period_14d_class, fx.period_30d_class, fx.forever_class] {
        let on = connect_plain(fx.pool.url()).await;
        let item = TaskSendItem::new("plain_task", class, b"{}".to_vec());
        let warm = send_item(&fx, &item).await;
        let _ = fx.end_task_run_completed(warm, class).await;
        let _warm = counted_call(&on, typed_task_wait(TaskRunId::new(warm), "plain_task")).await;
        let run = send_item(&fx, &item).await;
        let _ = fx.end_task_run_completed(run, class).await;
        let wait = typed_task_wait(TaskRunId::new(run), "plain_task");
        let (count, _) = counted_call(&on, wait).await;
        within("typed wait, ended run", count, TYPED_WAIT_ENDED);
    }
}
