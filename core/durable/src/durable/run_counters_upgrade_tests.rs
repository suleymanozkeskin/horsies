//! The upgrade of a database of schema version 1 whose worker was killed in an inline step.
//!
//! Version 1 counts a step with a live inline attempt in the stored open steps of its run, and
//! this build does not ([`perennial_core_store::broker::run_counters`]). The migration takes such a step out of
//! the count. Each test makes the runs on the schema of version 1, stores the count as version 1
//! did, upgrades with the install of this build, and goes on with the engine of this build.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use super::lost_inline_end_tests::{leave_the_attempt, Cause};
use super::run_counters_tests::stored_and_now;
use super::step_attempt_tests::retry_attempts_left_by_a_database_failure;
use super::tests::{flaky_retry_options, DurableFixture};
use super::*;
use crate::durable_test_support::step_attempts::{
    flaky_inline_failure, long_wake_up, pass_a_minute, turn,
};
use perennial_core_model::catalog::WorkflowRunState;
use perennial_core_store::broker::client_family::ClientFamily;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::migrations::{install_schema_on, InstallLockPlan};
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::test_support::{install_version_1, TestDatabase};

/// The delay of a retry that no test waits for.
const LONG_RETRY_SECONDS: u32 = 3_600;

/// The fixture on the schema of version 1: the baseline and no later migration.
async fn fixture_of_version_1() -> DurableFixture {
    let db = TestDatabase::create_empty().await;
    let pool = session_core_pool_for_test_url(db.url(), 1);
    install_version_1(&pool).await;
    pool.close();
    DurableFixture::on(db).await
}

/// The latest schema version of the database.
async fn schema_version(fx: &DurableFixture) -> i64 {
    fx.db
        .client()
        .query_one(
            "SELECT max(version) FROM perennial.perennial_migrations",
            &[],
        )
        .await
        .expect("read the schema version")
        .get(0)
}

/// Upgrades the database with the install of this build.
async fn upgrade(fx: &DurableFixture) {
    assert_eq!(
        schema_version(fx).await,
        1,
        "the database before the upgrade"
    );
    let _ran = install_schema_on(
        &fx.pool,
        ClientFamily::Rust,
        InstallLockPlan::fleet(),
        StatementLog::Off,
    )
    .await
    .expect("upgrade the schema");
    assert_eq!(
        schema_version(fx).await,
        2,
        "the database after the upgrade"
    );
}

/// Starts a run whose inline step failed and waits an hour for its retry.
async fn run_that_waits_for_its_retry(fx: &DurableFixture) -> Uuid {
    let run = fx.start_parent(b"{}").await;
    let waits = turn(fx, &long_wake_up(fx), |ctx| {
        Box::pin(async move {
            let config = InlineStepConfig {
                retry: StepRetry::from_stored_options(&flaky_retry_options(1, LONG_RETRY_SECONDS)),
                ..InlineStepConfig::default()
            };
            let _step = ctx
                .inline_step("work.inline", b"{}".to_vec(), config, &[], |_input| async {
                    Err(flaky_inline_failure())
                })
                .await?;
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    })
    .await;
    assert!(
        matches!(waits, Ok(DurableTurnOutcome::Suspend { .. })),
        "{waits:?}"
    );
    run
}

/// Starts a run that waits for its queued step.
async fn run_that_waits_for_a_queued_step(fx: &DurableFixture) -> Uuid {
    let run = fx.start_parent(b"{}").await;
    let waits = turn(fx, &long_wake_up(fx), |ctx| {
        Box::pin(async move {
            let queued = DurableTaskRequest::new("work.echo", b"\"q\"".to_vec());
            let handle = ctx.start_task(queued).await?;
            let _ended = ctx.await_step(handle)?;
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    })
    .await;
    assert!(
        matches!(waits, Ok(DurableTurnOutcome::Suspend { .. })),
        "{waits:?}"
    );
    run
}

/// Starts a run whose worker is lost in the body of its inline step, and stores the count of its
/// open steps as version 1 did: the begin of the step had added it.
async fn run_killed_in_its_inline_step(fx: &DurableFixture, retry: StepRetry) -> Uuid {
    let run = fx.start_parent(b"{}").await;
    Box::pin(leave_the_attempt(fx, retry, Cause::FailedDatabaseCall)).await;
    let stored: i32 = fx
        .db
        .client()
        .query_one(
            "UPDATE perennial.perennial_workflow_runs SET open_steps = open_steps + 1 \
             WHERE id = $1 RETURNING open_steps",
            &[&run],
        )
        .await
        .expect("store the count of version 1")
        .get(0);
    assert_eq!(stored, 1, "version 1 counts the step whose attempt is live");
    run
}

/// Runs the due wake-up of the killed run. An attempt that starts in it succeeds, and the
/// function returns also after a step that failed.
async fn next_wake_up(fx: &DurableFixture, retry: StepRetry) -> DurableTurnOutcome {
    turn(fx, &long_wake_up(fx), move |ctx| {
        Box::pin(async move {
            let config = InlineStepConfig {
                retry,
                ..InlineStepConfig::default()
            };
            let _step = ctx
                .inline_step("work.inline", b"{}".to_vec(), config, &[], |_input| async {
                    Ok(b"\"again\"".to_vec())
                })
                .await?;
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    })
    .await
    .expect("the wake-up runs")
}

/// Checks that `run` completed, with no open step and the rank after its one step.
async fn assert_completed(fx: &DurableFixture, run: Uuid, outcome: &DurableTurnOutcome) {
    assert!(
        matches!(outcome, DurableTurnOutcome::Completed { .. }),
        "{outcome:?}"
    );
    let state: i16 = fx
        .db
        .client()
        .query_one(
            "SELECT state FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("read the state of the run")
        .get(0);
    assert_eq!(state, WorkflowRunState::Completed.to_db_code());
    let (_stored, now) = stored_and_now(fx.db.client(), run).await;
    assert_eq!(now, (0, 2));
}

/// The upgrade changes the count of the killed run only. Its step has no retry, so the next
/// wake-up ends the step, and the run ends.
#[tokio::test]
async fn a_run_killed_in_an_inline_step_with_no_retry_ends_after_the_upgrade() {
    let fx = fixture_of_version_1().await;
    let retries = run_that_waits_for_its_retry(&fx).await;
    let queued = run_that_waits_for_a_queued_step(&fx).await;
    let killed = run_killed_in_its_inline_step(&fx, StepRetry::NoRetry).await;

    upgrade(&fx).await;

    for (run, counters, what) in [
        (retries, ((1, 1), (1, 1)), "a step that waits for its retry"),
        (queued, ((1, 1), (1, 1)), "a queued step"),
        (killed, ((0, 1), (1, 1)), "a step whose attempt was lost"),
    ] {
        assert_eq!(
            stored_and_now(fx.db.client(), run).await,
            counters,
            "{what}"
        );
    }
    let outcome = next_wake_up(&fx, StepRetry::NoRetry).await;
    assert_completed(&fx, killed, &outcome).await;
}

/// The step of the killed run has a retry: the next wake-up leaves it open for that retry, with
/// the step in the stored count, and the attempt after it ends the step and the run.
#[tokio::test]
async fn a_run_killed_in_an_inline_step_with_a_retry_runs_it_again_after_the_upgrade() {
    let fx = fixture_of_version_1().await;
    let retry = retry_attempts_left_by_a_database_failure(&fx).await;
    let killed = run_killed_in_its_inline_step(&fx, retry.clone()).await;

    upgrade(&fx).await;

    let client = fx.db.client();
    assert_eq!(stored_and_now(client, killed).await, ((0, 1), (1, 1)));
    let waits = next_wake_up(&fx, retry.clone()).await;
    assert!(
        matches!(waits, DurableTurnOutcome::Suspend { .. }),
        "{waits:?}"
    );
    assert_eq!(stored_and_now(client, killed).await, ((1, 1), (1, 1)));
    pass_a_minute(&fx).await;
    let outcome = next_wake_up(&fx, retry).await;
    assert_completed(&fx, killed, &outcome).await;
}
