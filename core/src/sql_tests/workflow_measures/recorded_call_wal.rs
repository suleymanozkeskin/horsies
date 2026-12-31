//! The WAL of the frontier of a recorded call: the frontier locks the run row
//! in its top transaction, and the call's apply runs under a savepoint. The
//! savepoint closes before the step, its outcome and the run counters are
//! written, so the run row update belongs to the top transaction too and the
//! row gets no MultiXact (a lock of one transaction and an update of another).
//!
//! Not a measure: the test asserts that the window writes no MultiXact record
//! and runs in the regression set (`pg_walinspect`, as the measures).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::{Arc, Mutex, PoisonError};

use tokio_postgres::Client;

use super::support::{install_window_reads, wal_parts, wal_position};
use perennial_core_durable::durable::recorded_calls::{
    RecordedRunRefusal, RecordedSend, RecordedSignal, RecordedStart,
};
use perennial_core_durable::durable::{
    run_durable_wake_up, DurableBodyResult, DurableContext, DurableRunOptions, DurableTurnOutcome,
};
use perennial_core_durable::durable_test_support::graph_harness::{
    DurableBodyFuture, GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::task::send_types::SendOnce;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::history::enqueue::TaskSendItem;
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::workflow_engine::signals::{
    SignalDedup, SignalMatchKey, SignalSendRequest,
};
use perennial_core_store::workflow_engine::start::WorkflowStartItem;

/// The durable function that records the calls.
const CALLER: &str = "dur.wal.caller";
/// The durable function that the caller starts, then signals.
const STARTED: &str = "dur.wal.started";
/// The signal of [`STARTED`] and its buffer limit.
const SIGNAL: &str = "ask";
const SIGNAL_BUFFER: i32 = 4;
/// The task that the caller sends.
const SENT_TASK: &str = "t.echo";
/// The business key of both starts: the second start is a key conflict.
const START_KEY: &str = "wal-start";
/// The keep time of the start key, in seconds.
const START_KEY_KEEP_SECONDS: u64 = 3_600;
/// The calls of the window: a send, a start, a refused start, a signal.
const CALLS: i64 = 4;

fn durable(name: &str) -> WorkflowSpecConfig {
    WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph(name)
    }
}

/// What the body recorded between the two edges of its window.
#[derive(Debug, Clone)]
struct CallWindow {
    first: String,
    last: String,
    sent: RecordedSend,
    started: RecordedStart,
    refused: RecordedStart,
    signalled: RecordedSignal,
}

fn keyed_start(h: &GraphTestHarness, input: &[u8]) -> WorkflowStartItem {
    let mut item = WorkflowStartItem::new(STARTED, Some(1), h.workflow_class_id, input.to_vec());
    item.once = Some(SendOnce::new(START_KEY, START_KEY_KEEP_SECONDS).expect("a start key"));
    item
}

/// The signal [`SIGNAL`] to the run `target`.
fn signal_to(target: WorkflowRunLocation) -> SignalSendRequest {
    SignalSendRequest {
        target,
        expected: perennial_core_store::workflow_engine::expected_run::ExpectedWorkflowRun::named(
            STARTED.to_owned(),
        ),
        signal_name: SIGNAL.to_owned(),
        payload: b"1".to_vec(),
        match_key: SignalMatchKey::NoKey,
        dedup: SignalDedup::ByRequestId,
        request_id: mint_workflow_id().expect("a request id"),
    }
}

/// A body that records a send, a start, a start of the same key with
/// another input, and a signal to the started run, between two WAL
/// positions.
fn calls(
    h: &GraphTestHarness,
    observer: Arc<Client>,
    window: Arc<Mutex<Option<CallWindow>>>,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> + Send + 'static {
    let send = TaskSendItem::new(SENT_TASK, h.task_class_id, b"\"sent\"".to_vec());
    let (start, conflict) = (keyed_start(h, b"{}"), keyed_start(h, b"{\"other\":1}"));
    let class = h.workflow_class_id;
    move |ctx| {
        Box::pin(async move {
            let first = wal_position(&observer).await;
            let sent = ctx.send(send).await?;
            let started = ctx.start(start).await?;
            let refused = ctx.start(conflict).await?;
            let RecordedStart::Started {
                workflow_run_id, ..
            } = started
            else {
                panic!("the first start starts its run: {started:?}");
            };
            let target = WorkflowRunLocation {
                workflow_run_id,
                retention_class_id: class,
            };
            let signalled = ctx.signal(signal_to(target)).await?;
            let last = wal_position(&observer).await;
            *window.lock().unwrap_or_else(PoisonError::into_inner) = Some(CallWindow {
                first,
                last,
                sent,
                started,
                refused,
                signalled,
            });
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    }
}

/// The records of `part` (a table or index and a record type) in `parts`.
fn records_of(parts: &serde_json::Value, part: &str) -> i64 {
    parts
        .as_array()
        .expect("the parts of the window")
        .iter()
        .filter(|entry| entry[0].as_str() == Some(part))
        .map(|entry| entry[1].as_i64().expect("a record count"))
        .sum()
}

#[tokio::test]
async fn a_recorded_send_start_refused_start_and_signal_update_the_run_row_with_no_multixact_record(
) {
    let cfg = HarnessConfig::default()
        .with_workflow(durable(CALLER))
        .with_workflow(durable(STARTED).with_signal(SIGNAL, SIGNAL_BUFFER))
        .observing_all_definitions();
    let h = GraphTestHarness::new(cfg).await;
    let observer = Arc::new(h.db.connect().await);
    install_window_reads(&observer).await;
    let _caller = h.start_graph(CALLER, 1, b"{}").await;
    let begun = h.begin_next_wake_up_of(CALLER).await;
    let window = Arc::new(Mutex::new(None));
    let body = calls(&h, Arc::clone(&observer), Arc::clone(&window));
    let options = DurableRunOptions::for_test_url(h.db.url());
    let report = run_durable_wake_up(
        Arc::clone(&h.pool),
        StatementLog::Off,
        &begun,
        &options,
        body,
    )
    .await
    .expect("the durable wake-up");
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?}",
        report.outcome
    );
    let window = window
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone()
        .expect("the body ran its calls");
    assert!(
        matches!(window.sent, RecordedSend::Sent { .. }),
        "{window:?}"
    );
    assert!(
        matches!(window.started, RecordedStart::Started { .. }),
        "{window:?}"
    );
    assert!(
        matches!(
            window.refused,
            RecordedStart::Refused(RecordedRunRefusal::KeyConflict { .. })
        ),
        "{window:?}"
    );
    assert!(
        matches!(window.signalled, RecordedSignal::Accepted { .. }),
        "{window:?}"
    );
    let parts = wal_parts(&observer, &window.first, &window.last).await;
    let multixact: Vec<&serde_json::Value> = parts
        .as_array()
        .expect("the parts of the window")
        .iter()
        .filter(|entry| {
            entry[0]
                .as_str()
                .is_some_and(|part| part.starts_with("MultiXact"))
        })
        .collect();
    assert!(multixact.is_empty(), "MultiXact records: {multixact:?}");
    assert_eq!(records_of(&parts, "Transaction COMMIT"), CALLS, "{parts}");
    assert!(
        records_of(&parts, "perennial_workflow_runs HOT_UPDATE") >= CALLS,
        "each call updates the caller's run row: {parts}"
    );
    h.teardown().await;
}
