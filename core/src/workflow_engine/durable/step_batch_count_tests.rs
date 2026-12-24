//! The exact number of statements of a batch start ([`DurableContext::start_tasks`]).
//!
//! The tests run in a process of their own: a test of the telemetry installs a span sink
//! in its process, and with a sink each transaction reads the facts of its spans too.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use uuid::Uuid;

use super::step_batch_tests::{batch, item, numbered, turn, WIDE_SEGMENT};
use super::tests::DurableFixture;
use super::{DurableBodyResult, DurableTaskBatch, DurableTurnOutcome};
use crate::test_support::own_process::OwnProcess;

const OWN_PROCESS: OwnProcess =
    OwnProcess::of_module("workflow_engine::durable::step_batch_count_tests", "sb_");

/// The statements of one warm transaction, `BEGIN` and `COMMIT` included, for steps with
/// no run limit and no end hook. Measured: a change of it is a change of the cost.
const STATEMENTS_OF_ONE_TRANSACTION: u64 = 15;

#[test]
fn the_counts_run_in_a_process_of_their_own() {
    OWN_PROCESS.run_module();
}

/// The statements of three warm calls: 1 item, 1,000 items, and 1,001 items in the two
/// calls that a client makes of them; and of two items that pass the byte bound together.
#[tokio::test]
async fn the_statements_of_a_batch_do_not_depend_on_its_items() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let counts = Arc::new(Mutex::new(Vec::new()));
    let (seen, pool) = (Arc::clone(&counts), Arc::clone(&fx.pool));
    let wide = || item(format!("\"{}\"", "w".repeat(5_000_000)).as_bytes());
    let calls: Vec<Vec<DurableTaskBatch>> = vec![
        vec![batch(numbered(1), 0)],
        vec![batch(numbered(1), 0)],
        vec![batch(numbered(1_000), 0)],
        vec![batch(numbered(1_000), 1), batch(numbered(1), 0)],
        vec![batch(vec![wide(), wide()], 0)],
    ];
    let outcome = turn(&fx, &begun, WIDE_SEGMENT, move |ctx| {
        Box::pin(async move {
            for list in calls {
                let before = pool.statements_sent();
                for call in list {
                    let asked = call.items.len();
                    let handles = ctx.start_tasks(call).await?;
                    let runs: BTreeSet<Uuid> =
                        handles.iter().filter_map(|step| step.task_run_id).collect();
                    assert_eq!((handles.len(), runs.len()), (asked, asked));
                }
                let sent = pool.statements_sent() - before;
                seen.lock().expect("the counts").push(sent);
            }
            Ok(DurableBodyResult::Yield)
        })
    })
    .await;
    assert!(
        matches!(outcome, DurableTurnOutcome::Yield { .. }),
        "{outcome:?}"
    );
    let counts = counts.lock().expect("the counts").clone();
    eprintln!("STATEMENTS of a warm-up, 1, 1,000, 1,001 and two wide items: {counts:?}");
    let one = counts[1];
    assert_eq!(counts[2], one, "1,000 items take the statements of one");
    assert_eq!(counts[3], 2 * one, "1,001 items take two transactions");
    assert_eq!(counts[4], 2 * one, "two wide items take two transactions");
    assert_eq!(one, STATEMENTS_OF_ONE_TRANSACTION);
}
