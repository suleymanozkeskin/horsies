//! Live PostgreSQL tests of the wake-up of a durable function run that meets a
//! stored row of the run that breaks its contract: the engine stops the wake-up
//! with an error that names the row and what is wrong with it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::atomic::AtomicUsize;
use std::sync::Arc;

use super::tests::{flaky_attempts, flaky_retry_options, DurableFixture};
use super::{
    DatabaseStepConfig, DatabaseStepTarget, DurableBodyResult, DurableChildRequest,
    DurableRunOptions, DurableTaskRequest, DurableTurnOutcome, StepRetry,
};
use crate::durable_test_support::step_attempts::turn_of;
use perennial_core_model::catalog::WorkflowOrigin;
use perennial_core_model::core::config::app_databases::AppDatabaseName;
use perennial_core_store::test_support::broken_rows::{breach_text, change_one_row, lift_checks};
use perennial_core_store::workflow_engine::unbegun_wake_up::BegunWakeUp;

/// The breach that stops the next wake-up of the parent run.
async fn refused_turn(fx: &DurableFixture) -> String {
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    refused_turn_of(fx, &begun).await
}

/// The breach that stops the begun wake-up `begun`.
async fn refused_turn_of(fx: &DurableFixture, begun: &BegunWakeUp) -> String {
    let options = DurableRunOptions::for_test_url(fx.db.url());
    let turn = turn_of(fx, begun, &options, |_ctx| {
        Box::pin(async move { Ok(DurableBodyResult::Completed(b"1".to_vec())) })
    })
    .await;
    breach_text(&turn.expect_err("a broken row stops the wake-up"))
}

/// The row breaks after the begin, so the engine is the first that reads it.
#[tokio::test]
async fn a_run_row_with_a_code_of_no_build_stops_the_wake_up_with_the_run() {
    let fx = DurableFixture::new().await;
    let client = fx.db.client();
    lift_checks(
        client,
        "perennial_workflow_runs",
        &[
            "perennial_workflow_runs_origin_shape",
            "perennial_workflow_runs_state_known",
        ],
    )
    .await;
    for (column, change) in [
        (
            "origin",
            "UPDATE perennial.perennial_workflow_runs SET origin = 99 WHERE id = $1",
        ),
        (
            "state",
            "UPDATE perennial.perennial_workflow_runs SET state = 99 WHERE id = $1",
        ),
    ] {
        let run = fx.start_parent(b"{}").await;
        let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
        change_one_row(client, change, &[&run]).await;

        assert_eq!(
            refused_turn_of(&fx, &begun).await,
            format!("workflow run {run} has the {column} 99, outside its CHECK")
        );
    }
}

#[tokio::test]
async fn a_rerun_that_names_no_source_stops_its_wake_up_with_the_run() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let client = fx.db.client();
    lift_checks(
        client,
        "perennial_workflow_runs",
        &["perennial_workflow_runs_origin_shape"],
    )
    .await;
    let rerun = WorkflowOrigin::Rerun;
    change_one_row(
        client,
        "UPDATE perennial.perennial_workflow_runs SET origin = $2 WHERE id = $1",
        &[&run, &rerun.to_db_code()],
    )
    .await;

    assert_eq!(
        refused_turn(&fx).await,
        format!(
            "workflow run {run} of origin {} has no rerun_of_workflow_run_id",
            rerun.as_str()
        )
    );
}

#[tokio::test]
async fn an_ended_step_with_a_broken_hook_list_stops_the_wake_up_with_the_step() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let options = DurableRunOptions::for_test_url(fx.db.url());
    let waits = turn_of(&fx, &begun, &options, |ctx| {
        Box::pin(async move {
            let request = DurableTaskRequest::new("work.echo", b"1".to_vec());
            let _outcome = ctx.run_task(request).await?;
            Ok(DurableBodyResult::Completed(b"1".to_vec()))
        })
    })
    .await;
    assert!(
        matches!(waits, Ok(DurableTurnOutcome::Suspend { .. })),
        "{waits:?}"
    );
    let _task = fx.complete_one_queued_task(b"1").await;
    change_one_row(
        fx.db.client(),
        "UPDATE perennial.perennial_workflow_run_steps SET hook_target_ids = ARRAY[0] \
         WHERE workflow_run_id = $1 AND step_seq = 1",
        &[&run],
    )
    .await;

    assert_eq!(
        refused_turn(&fx).await,
        format!(
            "the end hook list of step 1 of workflow run {run} does not decode: hook target id 0 \
             is not a registered id (ids start at 1)"
        )
    );
}

/// The call that starts a child run reads the run deadline of the version of the
/// child.
#[tokio::test]
async fn a_child_version_with_a_broken_run_deadline_stops_the_wake_up_that_starts_the_child() {
    let fx = DurableFixture::new().await;
    let version = fx.child_vid;
    let client = fx.db.client();
    lift_checks(
        client,
        "perennial_workflow_versions",
        &["perennial_workflow_versions_run_deadline_shape"],
    )
    .await;
    change_one_row(
        client,
        "UPDATE perennial.perennial_workflow_versions SET run_deadline_kind = 9 \
         WHERE workflow_version_id = $1",
        &[&version],
    )
    .await;
    let _run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let options = DurableRunOptions::for_test_url(fx.db.url());

    let turn = turn_of(&fx, &begun, &options, |ctx| {
        Box::pin(async move {
            let child = DurableChildRequest::new("dur.child", b"1".to_vec());
            let _started = ctx.start_child(child).await?;
            Ok(DurableBodyResult::Completed(b"1".to_vec()))
        })
    })
    .await;

    assert_eq!(
        breach_text(&turn.expect_err("the version of the child is broken")),
        format!(
            "the run deadline of workflow version {version} does not decode: stored deadline kind \
             9 with length None µs"
        )
    );
}

/// The call that starts a task step reads the queue of the task, and the name of
/// a task names a queue that has its row.
#[tokio::test]
async fn a_task_whose_queue_has_no_row_stops_the_wake_up_that_starts_its_step() {
    let fx = DurableFixture::new().await;
    let client = fx.db.client();
    lift_checks(
        client,
        "perennial_task_names",
        &["perennial_task_names_queue_fkey"],
    )
    .await;
    change_one_row(
        client,
        "UPDATE perennial.perennial_task_names SET queue_id = 99 WHERE name = $1",
        &[&"work.echo"],
    )
    .await;
    let _run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let options = DurableRunOptions::for_test_url(fx.db.url());

    let turn = turn_of(&fx, &begun, &options, |ctx| {
        Box::pin(async move {
            let request = DurableTaskRequest::new("work.echo", b"1".to_vec());
            let _step = ctx.start_task(request).await?;
            Ok(DurableBodyResult::Completed(b"1".to_vec()))
        })
    })
    .await;

    assert_eq!(
        breach_text(&turn.expect_err("the queue has no row")),
        "the queue 99 of the task \"work.echo\" has no row in perennial_queues"
    );
}

/// The first attempt of a database step failed and left its step started. The row
/// of the step is gone before the retry, so the retry commits nothing.
#[tokio::test]
async fn a_retried_database_step_with_no_step_row_stops_its_wake_up_with_the_step() {
    let fx = DurableFixture::new().await;
    let client = fx.db.client();
    client
        .batch_execute("CREATE TABLE app_ledger (id integer PRIMARY KEY, label text NOT NULL)")
        .await
        .expect("the ledger of the app");
    let target = DatabaseStepTarget {
        pool: Arc::clone(&fx.pool),
        app_database: AppDatabaseName::parse("main_db").expect("a database name"),
        ids: perennial_core_model::core::fault_seam::IdClock::Wall,
    };
    let run = fx.start_parent(b"{}").await;
    let options = DurableRunOptions::for_test_url(fx.db.url());
    let tries = Arc::new(AtomicUsize::new(0));
    let mut turns = Vec::new();
    for loses_its_row in [false, true] {
        if loses_its_row {
            change_one_row(
                client,
                "DELETE FROM perennial.perennial_workflow_run_steps WHERE workflow_run_id = $1",
                &[&run],
            )
            .await;
            client
                .batch_execute(
                    "SELECT perennial.perennial_test_clock_advance(interval '31 seconds')",
                )
                .await
                .expect("the retry is due");
        }
        let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
        let (target, tries) = (target.clone(), Arc::clone(&tries));
        let config = DatabaseStepConfig {
            retry: StepRetry::from_stored_options(&flaky_retry_options(1, 1)),
            ..DatabaseStepConfig::default()
        };
        let turn = turn_of(&fx, &begun, &options, move |ctx| {
            Box::pin(async move {
                let _outcome = flaky_attempts(ctx, &target, config, 100, 2, tries).await?;
                Ok(DurableBodyResult::Completed(b"1".to_vec()))
            })
        });
        turns.push(turn.await);
    }

    let [Ok(_waits_for_its_retry), Err(refused)] = turns.as_slice() else {
        panic!("the second attempt has no step row: {turns:?}");
    };
    assert_eq!(
        breach_text(refused),
        format!(
            "database step 1 of workflow run {run} breaks its contract: the end of its retried \
             attempt found 0 started step rows"
        )
    );
}
