//! The exact number of statements of a batch start ([`DurableContext::start_tasks`]),
//! and the prepares and the kept plans of its statements that name a leaf.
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
use super::{
    run_durable_wake_up, DurableBodyResult, DurableRunOptions, DurableTaskBatch, DurableTurnOutcome,
};
use crate::broker::core_rows::StatementLog;
use crate::test_support::own_process::OwnProcess;
use crate::test_support::queue_plans::{
    assert_no_whole_read_of_a_leaf_of_the_run, logged_texts_of,
};
use crate::test_support::LogCapture;

const OWN_PROCESS: OwnProcess =
    OwnProcess::of_module("workflow_engine::durable::step_batch_count_tests", "sb_");

/// The statements of one warm transaction, `BEGIN` and `COMMIT` included, for steps with
/// no run limit and no end hook. Measured: a change of it is a change of the cost.
const STATEMENTS_OF_ONE_TRANSACTION: u64 = 15;

/// The look for an accepted stop of the run, under the lock of the run.
const STOP_LOOK: &str = "durable_frontier_read_stop_accepted";

/// The insert of the task runs of a batch start.
const INSERT_TASK_RUNS: &str = "durable_batch_insert_step_task_runs_with_feed";

/// The insert of the steps of a batch start.
const INSERT_STEPS: &str = "durable_batch_insert_steps";

/// The count of the steps of a batch start on the row of the run.
const COUNT_STEPS: &str = "durable_batch_count_steps";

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

/// One wake-up makes more batch starts than its pool has connections. They prepare
/// each statement that names a leaf at least once, and at most once for each
/// connection: not once for each batch start.
#[tokio::test]
async fn the_statements_of_many_batch_starts_are_prepared_once_for_a_connection() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let connections = fx.pool.status().max_size;
    let starts = connections + 1;

    let outcome = turn(&fx, &begun, WIDE_SEGMENT, move |ctx| {
        Box::pin(async move {
            for _start in 0..starts {
                let handles = ctx.start_tasks(batch(numbered(2), 0)).await?;
                assert_eq!(handles.len(), 2);
            }
            Ok(DurableBodyResult::Yield)
        })
    })
    .await;

    assert!(
        matches!(outcome, DurableTurnOutcome::Yield { .. }),
        "{outcome:?}"
    );
    let most = u64::try_from(connections).expect("the size of the pool fits u64");
    for statement in [STOP_LOOK, INSERT_TASK_RUNS, INSERT_STEPS, COUNT_STEPS] {
        let prepared = fx.pool.leaf_statements_prepared_of(statement);
        assert!(
            (1..=most).contains(&prepared),
            "{statement}: {prepared} prepares for {starts} batch starts on at most \
             {connections} connections"
        );
    }
}

/// `sql`, the text of [`INSERT_STEPS`], with the types that the core declares for the
/// parameters in its two `CASE` expressions. `EXPLAIN` declares no types, and the
/// server reads an untyped parameter in a `CASE` as text.
fn with_the_types_of_its_cases(sql: &str) -> String {
    let mut typed = sql.to_owned();
    for (untyped, with_types) in [
        ("THEN $3 END", "THEN $3::timestamptz END"),
        ("THEN $6 ELSE $7 END", "THEN $6::int2 ELSE $7::int2 END"),
    ] {
        assert_eq!(sql.matches(untyped).count(), 1, "{untyped}: {sql}");
        typed = typed.replace(untyped, with_types);
    }
    typed
}

/// A connection keeps the plan that the server made at the first use of a held
/// statement: perhaps for leaves with no row. The plan for any values of each held
/// statement of a batch start reads no leaf of the run as a whole.
#[tokio::test]
async fn the_kept_plans_of_the_statements_of_a_batch_start_read_no_leaf_as_a_whole() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let capture = LogCapture::new();
    let _installed = capture.set_default();

    let report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Info,
        &begun,
        &DurableRunOptions::for_test_url(fx.db.url()),
        |ctx| {
            Box::pin(async move {
                let handles = ctx.start_tasks(batch(numbered(2), 0)).await?;
                assert_eq!(handles.len(), 2);
                Ok(DurableBodyResult::Yield)
            })
        },
    )
    .await
    .expect("the turn runs");

    assert!(
        matches!(report.outcome, DurableTurnOutcome::Yield { .. }),
        "{:?}",
        report.outcome
    );
    let mut texts: Vec<(String, String)> = logged_texts_of(&capture, &[INSERT_STEPS])
        .into_iter()
        .map(|(name, sql)| (name, with_the_types_of_its_cases(&sql)))
        .collect();
    texts.extend(logged_texts_of(
        &capture,
        &[STOP_LOOK, INSERT_TASK_RUNS, COUNT_STEPS],
    ));
    let client = fx.db.connect().await;
    assert_no_whole_read_of_a_leaf_of_the_run(&client, run, &texts).await;
}
