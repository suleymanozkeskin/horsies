//! Exact encode counts for terminal returns of durable workflow runs: a
//! completed return encodes its output once, a failed return encodes its error
//! data once, and a value above `stored_value_limit` is refused after one
//! encode pass.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use super::tests::DurableFixture;
use super::*;
use crate::durable_test_support::step_attempts::turn;
use perennial_core_model::catalog::{BuiltInCode, WorkflowRunState};
use perennial_core_model::core::value_codec::{CodecContext, CodecRole, ValueCodec};
use perennial_core_store::workflow_engine::args_merge::decode_step_error_envelope;

/// Payload size large enough to distinguish value bytes from empty fields.
const PAYLOAD_BYTES: usize = 64 * 1024;

/// A value codec that counts every encode call and input byte by role.
#[derive(Default)]
struct CountingCodec {
    output_calls: AtomicUsize,
    output_bytes: AtomicUsize,
    error_data_calls: AtomicUsize,
    error_data_bytes: AtomicUsize,
}

impl CountingCodec {
    fn output_calls(&self) -> usize {
        self.output_calls.load(Ordering::SeqCst)
    }

    fn output_bytes(&self) -> usize {
        self.output_bytes.load(Ordering::SeqCst)
    }

    fn error_data_calls(&self) -> usize {
        self.error_data_calls.load(Ordering::SeqCst)
    }

    fn error_data_bytes(&self) -> usize {
        self.error_data_bytes.load(Ordering::SeqCst)
    }
}

impl ValueCodec for CountingCodec {
    fn encode(&self, data: &[u8], ctx: &CodecContext) -> Vec<u8> {
        match ctx.role {
            CodecRole::Output => {
                self.output_calls.fetch_add(1, Ordering::SeqCst);
                self.output_bytes.fetch_add(data.len(), Ordering::SeqCst);
            }
            CodecRole::ErrorData => {
                self.error_data_calls.fetch_add(1, Ordering::SeqCst);
                self.error_data_bytes
                    .fetch_add(data.len(), Ordering::SeqCst);
            }
            CodecRole::Input
            | CodecRole::RecordedValue
            | CodecRole::PublishedValue
            | CodecRole::SignalPayload
            | CodecRole::Reply
            | CodecRole::OutputChunk
            | CodecRole::StoredScheduleInput
            | CodecRole::KeyText
            | CodecRole::MatchKeyText => {}
        }
        data.to_vec()
    }

    fn decode(&self, data: &[u8], _ctx: &CodecContext) -> Option<Vec<u8>> {
        Some(data.to_vec())
    }
}

fn json_string_of_len(inner_len: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(inner_len + 2);
    out.push(b'"');
    out.resize(inner_len + 1, b'a');
    out.push(b'"');
    out
}

fn options_with_codec(fx: &DurableFixture, codec: &Arc<CountingCodec>) -> DurableRunOptions {
    DurableRunOptions {
        codec: Arc::clone(codec) as Arc<dyn ValueCodec>,
        ..DurableRunOptions::for_test_url(fx.db.url())
    }
}

async fn read_run_end(fx: &DurableFixture, run: uuid::Uuid) -> (i16, Option<Vec<u8>>) {
    let row = fx
        .db
        .client()
        .query_one(
            "SELECT state, result_or_error FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("read workflow run end");
    (row.get(0), row.get(1))
}

#[tokio::test]
async fn completed_return_encodes_its_output_once() {
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    let codec = Arc::new(CountingCodec::default());
    let output = json_string_of_len(PAYLOAD_BYTES);
    let expected_bytes = output.len();

    let outcome = turn(&fx, &options_with_codec(&fx, &codec), move |_ctx| {
        Box::pin(async move { Ok(DurableBodyResult::Completed(output)) })
    })
    .await
    .expect("completed turn runs");

    assert!(
        matches!(outcome, DurableTurnOutcome::Completed { .. }),
        "expected Completed, got {outcome:?}"
    );
    assert_eq!(codec.output_calls(), 1);
    assert_eq!(codec.output_bytes(), expected_bytes);
    assert_eq!(codec.error_data_calls(), 0);
}

#[tokio::test]
async fn failed_return_with_error_data_encodes_its_error_data_once() {
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    let codec = Arc::new(CountingCodec::default());
    let error_data = json_string_of_len(PAYLOAD_BYTES);
    let expected_bytes = error_data.len();

    let outcome = turn(&fx, &options_with_codec(&fx, &codec), move |_ctx| {
        Box::pin(async move {
            Ok(DurableBodyResult::Failed {
                error_code: "DOMAIN_ERR".to_owned(),
                error_message: Some("failed with data".to_owned()),
                error_data: Some(error_data),
            })
        })
    })
    .await
    .expect("failed turn runs");

    assert!(
        matches!(outcome, DurableTurnOutcome::Failed { .. }),
        "expected Failed, got {outcome:?}"
    );
    assert_eq!(codec.error_data_calls(), 1);
    assert_eq!(codec.error_data_bytes(), expected_bytes);
    assert_eq!(codec.output_calls(), 0);
}

#[tokio::test]
async fn oversized_completed_return_encodes_once_and_fails_as_result_too_large() {
    let fx = DurableFixture::new().await;
    fx.db
        .client()
        .batch_execute("UPDATE perennial.perennial_cluster_settings SET stored_value_limit = 1024")
        .await
        .expect("lower stored_value_limit");
    let run = fx.start_parent(b"{}").await;
    let codec = Arc::new(CountingCodec::default());
    let output = json_string_of_len(2048);

    let outcome = turn(&fx, &options_with_codec(&fx, &codec), move |_ctx| {
        Box::pin(async move { Ok(DurableBodyResult::Completed(output)) })
    })
    .await
    .expect("oversized completed turn runs");

    assert!(
        matches!(outcome, DurableTurnOutcome::Failed { .. }),
        "expected Failed, got {outcome:?}"
    );
    assert_eq!(codec.output_calls(), 1);
    let (state, stored) = read_run_end(&fx, run).await;
    assert_eq!(state, WorkflowRunState::Failed.to_db_code());
    let envelope = decode_step_error_envelope(stored.as_deref().expect("stored error envelope"))
        .expect("hste");
    assert_eq!(envelope.code, BuiltInCode::ResultTooLarge.as_str());
}

#[tokio::test]
async fn oversized_failed_error_data_encodes_once_and_fails_as_result_too_large() {
    let fx = DurableFixture::new().await;
    fx.db
        .client()
        .batch_execute("UPDATE perennial.perennial_cluster_settings SET stored_value_limit = 1024")
        .await
        .expect("lower stored_value_limit");
    let run = fx.start_parent(b"{}").await;
    let codec = Arc::new(CountingCodec::default());
    let error_data = json_string_of_len(2048);

    let outcome = turn(&fx, &options_with_codec(&fx, &codec), move |_ctx| {
        Box::pin(async move {
            Ok(DurableBodyResult::Failed {
                error_code: "DOMAIN_ERR".to_owned(),
                error_message: Some("too big".to_owned()),
                error_data: Some(error_data),
            })
        })
    })
    .await
    .expect("oversized failed turn runs");

    assert!(
        matches!(outcome, DurableTurnOutcome::Failed { .. }),
        "expected Failed, got {outcome:?}"
    );
    assert_eq!(codec.error_data_calls(), 1);
    let (state, stored) = read_run_end(&fx, run).await;
    assert_eq!(state, WorkflowRunState::Failed.to_db_code());
    let envelope = decode_step_error_envelope(stored.as_deref().expect("stored error envelope"))
        .expect("hste");
    assert_eq!(envelope.code, BuiltInCode::ResultTooLarge.as_str());
}
