//! A step call of a run whose leaf is gone.
//!
//! The look for an accepted stop and the lock statement of a begin name the
//! leaf of the run. A run with no leaf has no row: the look then reads the
//! inbox alone, the begin rolls back the transaction that its failed lock
//! statement left, and the call answers that the run is absent, as it does for
//! every run with no row.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::{Arc, Mutex};

use tokio_postgres::Client;
use uuid::Uuid;

use super::step_attempt_tests::{long_wake_up, turn};
use super::tests::DurableFixture;
use super::*;

/// The leaf of `horsies_workflow_runs` that holds the row of `run`.
async fn leaf_of(client: &Client, run: Uuid) -> String {
    client
        .query_one(
            "SELECT c.relname::text FROM horsies.horsies_workflow_runs r \
             JOIN pg_class c ON c.oid = r.tableoid WHERE r.id = $1",
            &[&run],
        )
        .await
        .expect("the leaf of the run")
        .get(0)
}

/// A wake-up reads its run, and then the leaf of the run is dropped. An
/// inline step call after that starts nothing and answers that the run is
/// absent: the look for an accepted stop does not fail the call, and the begin
/// does not commit the transaction of its failed lock statement.
#[tokio::test]
async fn an_inline_step_call_of_a_run_whose_leaf_is_gone_answers_that_the_run_is_absent() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let dropper = Arc::new(fx.db.connect().await);
    let leaf = leaf_of(&dropper, run).await;
    let answer_of_the_call = Arc::new(Mutex::new(None));
    let answered = Arc::clone(&answer_of_the_call);

    // The wake-up cannot write its end to a run with no row, so its own
    // outcome is not the subject of this test.
    let _turn = turn(&fx, &long_wake_up(&fx), move |ctx| {
        Box::pin(async move {
            dropper
                .batch_execute(&format!("DROP TABLE horsies.{leaf} CASCADE"))
                .await
                .expect("drop the leaf of the run");
            let config = InlineStepConfig::default();
            let called = ctx
                .inline_step(
                    "work.inline",
                    b"1".to_vec(),
                    config,
                    &[],
                    |input| async move { Ok(input) },
                )
                .await;
            *answered.lock().expect("the answer") = Some(called.map(|_ended| ()));
            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    })
    .await;

    let answer = answer_of_the_call.lock().expect("the answer").take();
    assert!(
        matches!(answer, Some(Err(DurableBodyError::RunAbsent))),
        "the call of a run with no leaf: {answer:?}"
    );
}
