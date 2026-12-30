//! The round trips of one database step: on its own connection, and on the pool of its
//! wake-up. PostgreSQL runs the engine.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;
use std::num::NonZeroU32;
use std::sync::Arc;

use super::claim_fence_tests::database_target;
use super::tests::DurableFixture;
use super::*;
use crate::durable_test_support::step_attempts::long_wake_up;
use perennial_core_db::db::CorePool;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::pools::{
    handle_for_test_url, transaction_mode_core_pool_for_test_url,
};

/// The most round trips of a step whose body sends one statement, on a connection that prepared
/// the statements of the engine. The settings for the body and those for the end of the step go
/// with the scripts that open and close the scope of the body, so they add none; the limits of the
/// body are one statement. The look for an accepted stop of the run is a column of the read of the
/// run, so it adds none.
const DATABASE_STEP_OF_ONE_STATEMENT: u64 = 22;

/// The read of the run when a step opens. It has the look for an accepted stop.
const READ_OF_THE_RUN: &str = "durable_db_step_read_run";

/// The look of the watch for the stop of the run. It is by the clock, one second after the begin of
/// a body, so a slow host can send it.
const WATCH_FOR_THE_STOP: &str = "durable_inline_read_run_stop";

/// The connections of the pool of the wake-up through a transaction pooler.
const WAKE_UP_CONNECTIONS: u32 = 4;

/// What one step sent.
#[derive(Debug)]
struct SentByAStep {
    /// The round trips on the pool of the step.
    round_trips: u64,
    /// The statements on the pool of the step, each with its count.
    on_its_pool: BTreeMap<&'static str, u64>,
    /// The statements on the pool of the wake-up, each with its count.
    on_the_pool_of_the_wake_up: BTreeMap<&'static str, u64>,
}

/// Runs two steps with the same body in one wake-up on `wake_up_pool`, on the pool `steps`, and
/// gives what each of them sent.
async fn two_steps(
    fx: &DurableFixture,
    wake_up_pool: &Arc<CorePool>,
    steps: &Arc<CorePool>,
) -> [SentByAStep; 2] {
    let _run = fx.start_parent(b"{}").await;
    let target = DatabaseStepTarget {
        pool: Arc::clone(steps),
        ..database_target(fx)
    };
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let (tell, mut told) = tokio::sync::mpsc::unbounded_channel::<SentByAStep>();
    let options = long_wake_up(fx);
    let (of_the_wake_up, of_the_steps) = (Arc::clone(wake_up_pool), Arc::clone(steps));
    let ended = run_durable_wake_up(
        Arc::clone(wake_up_pool),
        StatementLog::Off,
        &begun,
        &options,
        move |ctx| {
            Box::pin(async move {
                for _of_two in 0..2 {
                    let round_trips = of_the_steps.statements_sent();
                    let on_its_pool = of_the_steps.sent_by_name().so_far();
                    let on_the_other = of_the_wake_up.sent_by_name().so_far();
                    let config = DatabaseStepConfig::default();
                    let _step = ctx
                        .database_step(&target, "work.db", b"{}".to_vec(), config, &[], |mut tx| {
                            Box::pin(async move {
                                let _rows = tx.query_sql("read_one", "SELECT 1", &[], &[]).await?;
                                Ok(b"\"done\"".to_vec())
                            })
                        })
                        .await?;
                    let mut on_the_pool_of_the_wake_up =
                        of_the_wake_up.sent_by_name().since(&on_the_other);
                    let _by_the_clock = on_the_pool_of_the_wake_up.remove(WATCH_FOR_THE_STOP);
                    tell.send(SentByAStep {
                        round_trips: of_the_steps.statements_sent() - round_trips,
                        on_its_pool: of_the_steps.sent_by_name().since(&on_its_pool),
                        on_the_pool_of_the_wake_up,
                    })
                    .expect("the test reads");
                }
                Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
            })
        },
    )
    .await;
    assert!(ended.is_ok(), "{ended:?}");
    let first = told.try_recv().expect("the count of the first step");
    let second = told.try_recv().expect("the count of the second step");
    eprintln!("ROUND_TRIPS database step: first {first:?}, second {second:?}");
    [first, second]
}

/// That the step whose facts the wake-up knows sent nothing on the pool of its wake-up, and read
/// its run once on its own connection.
fn assert_all_on_its_own_connection(step: &SentByAStep) {
    assert_eq!(
        step.on_the_pool_of_the_wake_up,
        BTreeMap::new(),
        "the step takes no connection of the wake-up: {step:?}"
    );
    assert_eq!(
        step.on_its_pool.get(READ_OF_THE_RUN),
        Some(&1),
        "one read gives the claim, the stop and the state of the run: {step:?}"
    );
}

/// Two steps with the same body run on one connection; the second one is counted.
#[tokio::test]
async fn a_database_step_sends_its_settings_with_its_other_statements() {
    let fx = DurableFixture::new().await;
    let steps = Arc::new(
        handle_for_test_url(fx.db.url())
            .database_step_pool(NonZeroU32::MIN, false)
            .expect("the settings of a test database are accepted"),
    );

    let [_first, second] = two_steps(&fx, &fx.pool, &steps).await;

    assert!(
        second.round_trips <= DATABASE_STEP_OF_ONE_STATEMENT,
        "a database step of one statement took {} round trips; its ceiling is \
         {DATABASE_STEP_OF_ONE_STATEMENT}; {second:?}",
        second.round_trips
    );
    assert_all_on_its_own_connection(&second);
}

/// Through a transaction pooler the look for a stop is no statement and no round trip of its own
/// either.
#[tokio::test]
async fn a_database_step_through_a_transaction_pooler_looks_for_a_stop_with_its_read_of_the_run() {
    let fx = DurableFixture::new().await;
    let url = fx.db.url();
    let wake_up_pool = Arc::new(transaction_mode_core_pool_for_test_url(
        url,
        WAKE_UP_CONNECTIONS,
    ));
    let steps = Arc::new(transaction_mode_core_pool_for_test_url(url, 1));

    let [_first, second] = two_steps(&fx, &wake_up_pool, &steps).await;

    assert_all_on_its_own_connection(&second);
    wake_up_pool.close();
    steps.close();
}
