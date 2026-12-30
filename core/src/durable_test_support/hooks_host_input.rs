//! Helpers of the tests of `workflow_engine::hooks::host_input_tests`.

use crate::durable::frontier::{run_durable_wake_up, DurableContext, DurableRunOptions};
use crate::durable::{DurableBodyResult, DurableTurnOutcome};
use crate::durable_test_support::graph_harness::GraphTestHarness;
use crate::durable_test_support::hooks::{begin_durable, BodyFuture};
use perennial_core_store::broker::core_rows::StatementLog;
use std::sync::{Arc, Mutex};
use uuid::Uuid;

pub(crate) type Inputs = Arc<Mutex<Vec<Vec<u8>>>>;

pub(crate) fn parsed(text: &[u8]) -> serde_json::Value {
    serde_json::from_slice(text).expect("the input is one JSON text")
}

/// A code that records its input and completes with `result`.
pub(crate) fn completes_recording(
    sink: Inputs,
    result: &'static [u8],
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> BodyFuture<'a> {
    move |ctx: &mut DurableContext| -> BodyFuture<'_> {
        Box::pin(async move {
            sink.lock().expect("inputs").push(ctx.input().to_vec());
            Ok(DurableBodyResult::Completed(result.to_vec()))
        })
    }
}

/// Runs the next due wake-up with a code that records its input and
/// completes with `result`: the run's id.
pub(crate) async fn complete_recording(
    h: &GraphTestHarness,
    sink: &Inputs,
    result: &'static [u8],
) -> Uuid {
    let begun = begin_durable(h).await;
    let body = completes_recording(Arc::clone(sink), result);
    let report = run_durable_wake_up(
        Arc::clone(&h.pool),
        StatementLog::Off,
        &begun,
        &DurableRunOptions::for_test_url(h.db.url()),
        body,
    )
    .await
    .expect("wake-up");
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Completed { .. }),
        "{report:?}"
    );
    begun.workflow_run_id
}
