//! The tests of `workflow_engine::hooks::end_promise_tests` that use the layer worker.

use crate::worker::recovery::owner_gone::{reap_unreaped_workers, ReapWorkersOptions};
use crate::worker::recovery::TaskEndDeadWorkerReleaser;
use perennial_core_durable::durable_test_support::graph_harness::GraphTestHarness;
use perennial_core_durable::durable_test_support::hooks::{
    begin_durable, harness, run_one_task_graph, run_state_and_reason,
};
use perennial_core_durable::durable_test_support::hooks_end_promise::{one_id, scalar};
use perennial_core_store::broker::core_rows::StatementLog;

#[tokio::test]
async fn a_hook_task_run_whose_worker_dies_ends_by_the_crash_rules_of_a_plain_task_run_and_leaves_its_subject_as_it_ended(
) {
    let h = harness().await;
    let run = h.start_graph("wf.with_hooks", 1, b"{}").await;
    run_one_task_graph(&h).await;
    let running = h
        .claim_and_begin_one_task()
        .await
        .expect("the hook task run");
    assert_eq!(running.claimed.origin, 6);
    mark_the_worker_dead(&h).await;
    let report = reap_unreaped_workers(
        &h.pool,
        StatementLog::Off,
        ReapWorkersOptions::default(),
        Some(&TaskEndDeadWorkerReleaser::new(
            perennial_core_store::broker::pools::open_pools_with_held_pump_for_test_url(h.db.url()),
        )),
    )
    .await
    .expect("reap");
    assert_eq!(report.workers[0].begun_attempts_handled, 1);
    let hook = running.claimed.task_run_id;
    assert_eq!(
        scalar(
            &h,
            "SELECT (outcome * 10 + ended_by)::int8 FROM perennial.perennial_task_run_ends \
             WHERE task_run_id = $1",
            hook,
        )
        .await,
        22,
        "failed (2) by recovery (2): one attempt and no retry policy, as a plain task run"
    );
    assert_eq!(run_state_and_reason(&h, run).await, (7, None));
    h.teardown().await;
}

async fn mark_the_worker_dead(h: &GraphTestHarness) {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let _marked = client
        .execute(
            "UPDATE perennial.perennial_workers SET dead_at = greatest(perennial.perennial_now(), alive_at) \
             WHERE worker_id = $1",
            &[&h.ids.worker_id],
        )
        .await
        .expect("mark the worker dead");
}

#[tokio::test]
async fn a_hook_workflow_run_whose_worker_dies_in_its_wake_up_is_released_by_the_plain_wake_up_rules_and_its_subject_stays_ended(
) {
    let h = harness().await;
    let run = h.start_graph("wf.with_hooks", 1, b"{}").await;
    run_one_task_graph(&h).await;
    let hook_run = one_id(
        &h,
        "SELECT id FROM perennial.perennial_workflow_runs WHERE hook_of_workflow_run_id = $1",
        run,
    )
    .await;
    let begun = begin_durable(&h).await;
    assert_eq!(begun.workflow_run_id, hook_run);
    mark_the_worker_dead(&h).await;
    let report = reap_unreaped_workers(
        &h.pool,
        StatementLog::Off,
        ReapWorkersOptions::default(),
        Some(&TaskEndDeadWorkerReleaser::new(
            perennial_core_store::broker::pools::open_pools_with_held_pump_for_test_url(h.db.url()),
        )),
    )
    .await
    .expect("reap");
    assert_eq!(report.workers[0].claimed_wake_ups_released, 1);
    let entry_state =
        "SELECT state::int8 FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1";
    assert_eq!(scalar(&h, entry_state, hook_run).await, 1, "due again");
    let lost = "SELECT count(*) FROM perennial.perennial_workflow_run_wake_ups \
                WHERE workflow_run_id = $1 AND ended_how = 10";
    assert_eq!(
        scalar(&h, lost, hook_run).await,
        1,
        "one wake-up lost with its worker"
    );
    assert_eq!(run_state_and_reason(&h, hook_run).await, (1, None));
    assert_eq!(run_state_and_reason(&h, run).await, (7, None));
    h.teardown().await;
}
