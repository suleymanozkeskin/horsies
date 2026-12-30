//! Exact column and byte counts of the run-row lock read in durable frontier
//! calls: a frontier fence reads only the small control columns of the run row,
//! never `input`, `result_or_error`, `trace_carrier` or `schedule_name`.
//!
//! The tests run in a process of their own so telemetry span sinks installed by
//! other tests do not alter the captured SQL log.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::{Arc, Mutex};

use chrono::{DateTime, Utc};
use uuid::Uuid;

use super::tests::DurableFixture;
use super::waits::{WaitMember, WaitUntil};
use super::*;
use crate::durable_test_support::step_attempts::long_wake_up;
use perennial_core_db::db_test_support::own_process::OwnProcess;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::test_support::LogCapture;

const OWN_PROCESS: OwnProcess = OwnProcess::of_module("durable::frontier_row_read_tests", "fr_");

/// The input size for column and row-byte checks: large enough to expose any
/// read of `input` by two orders of magnitude while fast in tests.
const LARGE_INPUT_BYTES: usize = 512 * 1024;

/// A JSON string input just under the 8 MiB `PAYLOAD_LIMIT` (after adding the
/// 1-byte plain codec header): reading `input` plus 34 other columns pushes
/// `row.raw_size_bytes()` over `PAYLOAD_LIMIT` and evicts the connection.
const NEAR_LIMIT_INPUT_CHARS: usize = 8_388_500;

/// The most columns a frontier fence query may select from the run leaf:
/// `state`, `wake_up_state`, `wake_up_worker_id`, `wake_up_generation`,
/// `open_steps` and `next_ended_rank`.
const FENCE_COLUMN_MAXIMUM: usize = 6;

/// The most raw wire bytes a frontier fence row may carry regardless of the
/// size of the run's `input`.
const FENCE_ROW_BYTES_MAXIMUM: usize = 256;

/// Column or table names that a frontier fence query must not read.
const FORBIDDEN_SQL_PARTS: [&str; 4] = [
    "input",
    "result_or_error",
    "trace_carrier",
    "perennial_schedule_names",
];

/// The logged SQL texts of one frontier call that lock the run row.
#[derive(Debug)]
struct CallFenceReads {
    call: &'static str,
    sqls: Vec<(String, String)>,
}

/// Builds a valid JSON string payload of `inner_chars + 2` bytes.
fn large_json_string(inner_chars: usize) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(inner_chars + 2);
    bytes.push(b'"');
    bytes.resize(inner_chars + 1, b'a');
    bytes.push(b'"');
    bytes
}

/// Extracts every logged `perennial.sql` statement after `before` that locks a
/// row of a `perennial_workflow_runs` leaf (`FOR UPDATE`).
fn run_row_locks_since(capture: &LogCapture, before: usize) -> Vec<(String, String)> {
    capture
        .events()
        .into_iter()
        .skip(before)
        .filter(|event| event.target == "perennial.sql")
        .filter_map(|event| {
            let name = event.field("statement")?.to_owned();
            let sql = event.message;
            match sql.contains("perennial_workflow_runs") && sql.contains("FOR UPDATE") {
                true => Some((name, sql)),
                false => None,
            }
        })
        .collect()
}

/// Runs each frontier call in `body` and verifies that every logged run-row
/// lock statement reads at most [`FENCE_COLUMN_MAXIMUM`] columns and at most
/// [`FENCE_ROW_BYTES_MAXIMUM`] wire bytes.
async fn assert_fence_reads_are_slim(fx: &DurableFixture, run_id: Uuid, reads: &[CallFenceReads]) {
    let client = fx.db.connect().await;
    for entry in reads {
        assert!(
            !entry.sqls.is_empty(),
            "{}: expected at least one run-row FOR UPDATE statement",
            entry.call
        );
        for (name, sql) in &entry.sqls {
            for forbidden in FORBIDDEN_SQL_PARTS {
                assert!(
                    !sql.contains(forbidden),
                    "{} ({name}): frontier fence SQL must not reference `{forbidden}`: {sql}",
                    entry.call
                );
            }
            let row = client
                .query_one(sql, &[&run_id, &fx.wf_rc_id])
                .await
                .unwrap_or_else(|err| {
                    panic!(
                        "{} ({name}): replay of logged fence SQL failed: {err}",
                        entry.call
                    )
                });
            assert!(
                row.len() <= FENCE_COLUMN_MAXIMUM,
                "{} ({name}): read {} columns (limit {FENCE_COLUMN_MAXIMUM})",
                entry.call,
                row.len()
            );
            assert!(
                row.raw_size_bytes() <= FENCE_ROW_BYTES_MAXIMUM,
                "{} ({name}): fetched {} bytes (limit {FENCE_ROW_BYTES_MAXIMUM})",
                entry.call,
                row.raw_size_bytes()
            );
        }
    }
}

/// Records the run-row locks of one frontier call into `recorded`.
fn record_call_locks(
    call: &'static str,
    capture: &LogCapture,
    before: usize,
    recorded: &Mutex<Vec<CallFenceReads>>,
) {
    let sqls = run_row_locks_since(capture, before);
    recorded
        .lock()
        .expect("the recorded fence reads")
        .push(CallFenceReads { call, sqls });
}

/// Runs the value-recording and timer frontier calls (`record`, `patch`, `now`,
/// `new_id`, `publish`, `sleep`).
async fn run_value_frontier_calls(
    ctx: &mut DurableContext,
    capture: &LogCapture,
    recorded: &Mutex<Vec<CallFenceReads>>,
) -> Result<(), DurableBodyError> {
    let before = capture.events().len();
    let _ = ctx.record(|| b"1".to_vec()).await?;
    record_call_locks("record", capture, before, recorded);

    let before = capture.events().len();
    let _ = ctx.patch("p").await?;
    record_call_locks("patch", capture, before, recorded);

    let before = capture.events().len();
    let _ = ctx.now().await?;
    record_call_locks("now", capture, before, recorded);

    let before = capture.events().len();
    let _ = ctx.new_id().await?;
    record_call_locks("new_id", capture, before, recorded);

    let before = capture.events().len();
    ctx.publish("status", b"\"ok\"").await?;
    record_call_locks("publish", capture, before, recorded);

    let before = capture.events().len();
    ctx.sleep(DurableSleepRequest::until(DateTime::<Utc>::UNIX_EPOCH))
        .await?;
    record_call_locks("sleep", capture, before, recorded);
    Ok(())
}

/// Runs a sequence of durable frontier calls and records every run-row lock
/// statement each call executes.
async fn run_frontier_calls(
    ctx: &mut DurableContext,
    capture: &LogCapture,
    recorded: &Mutex<Vec<CallFenceReads>>,
) -> Result<DurableBodyResult, DurableBodyError> {
    run_value_frontier_calls(ctx, capture, recorded).await?;

    let before = capture.events().len();
    let task = ctx
        .start_task(DurableTaskRequest::new("work.echo", b"1".to_vec()))
        .await?;
    record_call_locks("start_task", capture, before, recorded);

    let before = capture.events().len();
    let child = ctx
        .start_child(DurableChildRequest::new("dur.child", b"{}".to_vec()))
        .await?;
    record_call_locks("start_child", capture, before, recorded);

    let before = capture.events().len();
    ctx.stop_steps(&[task]).await?;
    record_call_locks("stop_steps", capture, before, recorded);

    let before = capture.events().len();
    let wait_result = ctx
        .wait_all(&[WaitMember::Step(child)], &[], WaitUntil::NoTimeBound)
        .await;
    record_call_locks("wait_all", capture, before, recorded);
    let _ = wait_result?;
    Ok(DurableBodyResult::Yield)
}

#[test]
fn the_frontier_row_read_tests_run_in_a_process_of_their_own() {
    OWN_PROCESS.run_module();
}

/// Every frontier call reads at most 6 control columns of the run row and
/// fetches none of the run's input bytes.
#[tokio::test]
async fn frontier_calls_read_only_the_fence_columns_of_the_run_row() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let fx = DurableFixture::new().await;
    let run_id = fx.start_parent(&large_json_string(LARGE_INPUT_BYTES)).await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;

    let capture = LogCapture::new();
    let _installed = capture.set_default();
    let recorded = Arc::new(Mutex::new(Vec::new()));
    let (in_body, log) = (Arc::clone(&recorded), capture.clone());

    let report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Info,
        &begun,
        &long_wake_up(&fx),
        move |ctx| Box::pin(async move { run_frontier_calls(ctx, &log, &in_body).await }),
    )
    .await
    .expect("the wake-up runs");
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Suspend { .. }),
        "expected suspension at wait_all, got {:?}",
        report.outcome
    );

    let reads = std::mem::take(&mut *recorded.lock().expect("the recorded fence reads"));
    assert_eq!(reads.len(), 10, "all ten frontier calls ran");
    assert_fence_reads_are_slim(&fx, run_id, &reads).await;
}

/// The terminal return fence (`return_meets_in`) reads only the fence columns
/// of the run row, not the run's `input`.
#[tokio::test]
async fn terminal_return_fence_reads_only_the_fence_columns_of_the_run_row() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let fx = DurableFixture::new().await;
    let run_id = fx.start_parent(&large_json_string(LARGE_INPUT_BYTES)).await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;

    let capture = LogCapture::new();
    let _installed = capture.set_default();
    let body_end_event = Arc::new(Mutex::new(0usize));
    let (mark, log) = (Arc::clone(&body_end_event), capture.clone());

    let report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Info,
        &begun,
        &long_wake_up(&fx),
        move |_ctx| {
            Box::pin(async move {
                *mark.lock().expect("mark") = log.events().len();
                Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
            })
        },
    )
    .await
    .expect("the wake-up completes");
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?}",
        report.outcome
    );

    let after_body = *body_end_event.lock().expect("mark");
    let sqls = run_row_locks_since(&capture, after_body);
    assert_fence_reads_are_slim(
        &fx,
        run_id,
        &[CallFenceReads {
            call: "terminal_return",
            sqls,
        }],
    )
    .await;
}

/// Frontier calls on a run whose input is near the 8 MiB payload limit fetch
/// no input bytes and evict zero pooled connections.
#[tokio::test]
async fn frontier_calls_on_a_run_near_the_payload_limit_evict_no_connection() {
    if !OWN_PROCESS.runs_here() {
        return;
    }
    let fx = DurableFixture::new().await;
    let _run_id = fx
        .start_parent(&large_json_string(NEAR_LIMIT_INPUT_CHARS))
        .await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let pool = Arc::new(session_core_pool_for_test_url(fx.db.url(), 4));
    let counted = Arc::clone(&pool);
    let evicted = Arc::new(Mutex::new(None::<u64>));
    let in_body = Arc::clone(&evicted);

    let report = run_durable_wake_up(
        Arc::clone(&pool),
        StatementLog::Off,
        &begun,
        &long_wake_up(&fx),
        move |ctx| {
            Box::pin(async move {
                let before = counted.oversized_evictions();
                let _ = ctx.record(|| b"1".to_vec()).await?;
                let _ = ctx.now().await?;
                let _ = ctx.patch("p").await?;
                let delta = counted.oversized_evictions() - before;
                *in_body.lock().expect("evictions") = Some(delta);
                Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
            })
        },
    )
    .await
    .expect("the wake-up completes");
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?}",
        report.outcome
    );
    assert_eq!(
        *evicted.lock().expect("evictions"),
        Some(0),
        "frontier calls must not fetch the run's input or evict pooled connections"
    );
    pool.close();
}
