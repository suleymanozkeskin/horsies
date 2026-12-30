//! The statements and the round trips of phase 1 of the first wake-up of a run, on a warm
//! connection and through a transaction pooler.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::{Arc, Mutex};

use super::step_attempt_tests::long_wake_up;
use super::tests::DurableFixture;
use super::*;
use crate::broker::core_rows::StatementLog;
use crate::broker::pools::transaction_mode_core_pool_for_test_url;
use crate::broker::round_trip_ceilings::PHASE_ONE_OF_A_FIRST_WAKE_UP;
use crate::db::CorePool;
use crate::test_support::LogCapture;

/// The named statements of phase 1 of a first wake-up, in their order: the reads up to the
/// lock of the run, the lock with the reads behind it, and the write of the step limit.
const PHASE_ONE_STATEMENTS: [&str; 16] = [
    "durable_frontier_read_wake_up_claimed_at",
    "durable_load_run_row",
    "durable_waits_load_open_wait",
    "signals_run_lock_keys",
    "signals_lock_key_exclusive",
    "durable_waits_load_open_wait",
    "engine_read_clock_and_stored_value_limit",
    "durable_frontier_load_version_meta",
    "durable_load_active_segment_steps",
    "workflow_reads_hold_leaf",
    "end_hooks_read_run_facts",
    "end_hooks_read_version_hooks",
    "durable_frontier_load_inbox",
    "durable_waits_load_open_wait",
    "durable_frontier_load_open_waits",
    "durable_phase1_store_segment_step_limit",
];

/// `BEGIN` and `COMMIT` of phase 1, which the statement log does not name.
const BRACKETS: usize = 2;

/// What a wake-up sent before its body ran.
struct BeforeTheBody {
    sent: u64,
    names: Vec<String>,
}

/// Runs the first wake-up of a new parent run on `pool`, whose body ends at once.
async fn first_wake_up(fx: &DurableFixture, pool: &Arc<CorePool>) -> BeforeTheBody {
    let _run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let capture = LogCapture::new();
    let _installed = capture.set_default();
    let at_the_body = Arc::new(Mutex::new(None));
    let (in_body, counted, seen) = (Arc::clone(&at_the_body), Arc::clone(pool), capture.clone());
    let sent_before = pool.statements_sent();

    let turn = run_durable_wake_up(
        Arc::clone(pool),
        StatementLog::Info,
        &begun,
        &long_wake_up(fx),
        move |_ctx| {
            Box::pin(async move {
                let names = seen
                    .events()
                    .iter()
                    .filter(|event| event.target == "perennial.sql")
                    .filter_map(|event| event.field("statement").map(str::to_owned))
                    .collect();
                *in_body.lock().expect("the counts") = Some(BeforeTheBody {
                    sent: counted.statements_sent() - sent_before,
                    names,
                });
                Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
            })
        },
    )
    .await
    .expect("the wake-up runs");

    assert!(
        matches!(turn.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?}",
        turn.outcome
    );
    let counts = at_the_body.lock().expect("the counts").take();
    counts.expect("the body ran")
}

/// The round trips of phase 1 in `before`: what was sent less the named statements outside
/// phase 1, each of which is one round trip. Checks the statements of phase 1.
fn phase_one_round_trips(before: &BeforeTheBody) -> u64 {
    eprintln!("STATEMENTS {} sent, {:?}", before.sent, before.names);
    let begins_at = before
        .names
        .iter()
        .position(|name| name == PHASE_ONE_STATEMENTS[0])
        .expect("phase 1 reads the claim of the wake-up");
    let phase_one = before
        .names
        .get(begins_at..begins_at + PHASE_ONE_STATEMENTS.len())
        .expect("phase 1 has all its statements");
    assert_eq!(phase_one, PHASE_ONE_STATEMENTS);
    let outside = before.names.len() - PHASE_ONE_STATEMENTS.len();
    before.sent - u64::try_from(outside).expect("the count of the names fits u64")
}

/// On a connection that holds the statements of the leaves, the reads of phase 1 go in two
/// groups. The first wake-up here prepares the statements.
#[tokio::test]
async fn phase_one_of_a_first_wake_up_sends_its_reads_in_two_round_trips() {
    let fx = DurableFixture::new().await;
    let _warms_the_connection = first_wake_up(&fx, &fx.pool).await;

    let before = first_wake_up(&fx, &fx.pool).await;

    assert_eq!(phase_one_round_trips(&before), PHASE_ONE_OF_A_FIRST_WAKE_UP);
}

/// Through a transaction pooler phase 1 sends the same statements in the same order, each in a
/// round trip of its own.
#[tokio::test]
async fn phase_one_through_a_transaction_pooler_sends_the_same_statements_one_by_one() {
    let fx = DurableFixture::new().await;
    let pooled = Arc::new(transaction_mode_core_pool_for_test_url(fx.db.url(), 4));

    let before = first_wake_up(&fx, &pooled).await;

    let each_by_itself = u64::try_from(PHASE_ONE_STATEMENTS.len() + BRACKETS)
        .expect("the statements of phase 1 fit u64");
    assert_eq!(phase_one_round_trips(&before), each_by_itself);
    pooled.close();
}
