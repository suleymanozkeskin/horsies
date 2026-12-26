//! The round trips of one database step on its own connection. PostgreSQL runs
//! the engine.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::num::NonZeroU32;
use std::sync::Arc;

use super::claim_fence_tests::database_target;
use super::step_attempt_tests::long_wake_up;
use super::tests::DurableFixture;
use super::*;
use crate::broker::core_rows::StatementLog;
use crate::broker::pools::handle_for_test_url;

/// The most round trips of a step whose body sends one statement, on a connection that prepared
/// the statements of the engine. The settings for the body and those for the end of the step go
/// with the scripts that open and close the scope of the body, so they add none; the limits of the
/// body are one statement.
const DATABASE_STEP_OF_ONE_STATEMENT: u64 = 22;

/// Two steps with the same body run on one connection; the second one is counted.
#[tokio::test]
async fn a_database_step_sends_its_settings_with_its_other_statements() {
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    let steps = Arc::new(
        handle_for_test_url(fx.db.url())
            .database_step_pool(NonZeroU32::MIN, false)
            .expect("the settings of a test database are accepted"),
    );
    let target = DatabaseStepTarget {
        pool: Arc::clone(&steps),
        ..database_target(&fx)
    };
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let (tell, mut told) = tokio::sync::mpsc::unbounded_channel::<(u64, String)>();
    let options = long_wake_up(&fx);
    let ended = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &begun,
        &options,
        move |ctx| {
            Box::pin(async move {
                for _of_two in 0..2 {
                    let before = steps.statements_sent();
                    let names_before = steps.sent_by_name().so_far();
                    let config = DatabaseStepConfig::default();
                    let _step = ctx
                        .database_step(&target, "work.db", b"{}".to_vec(), config, &[], |mut tx| {
                            Box::pin(async move {
                                let _rows = tx.query_sql("read_one", "SELECT 1", &[], &[]).await?;
                                Ok(b"\"done\"".to_vec())
                            })
                        })
                        .await?;
                    let names = steps.sent_by_name().since(&names_before);
                    tell.send((steps.statements_sent() - before, format!("{names:?}")))
                        .expect("the test reads");
                }
                Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
            })
        },
    )
    .await;
    assert!(ended.is_ok(), "{ended:?}");
    let (first, _names) = told.try_recv().expect("the count of the first step");
    let (second, names) = told.try_recv().expect("the count of the second step");
    eprintln!("ROUND_TRIPS database step: first {first}, second {second}");
    assert!(
        second <= DATABASE_STEP_OF_ONE_STATEMENT,
        "a database step of one statement took {second} round trips; its ceiling is {DATABASE_STEP_OF_ONE_STATEMENT}; {names}"
    );
}
