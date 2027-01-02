//! The codec root of the attempt writes: a publish and an output chunk are
//! encoded under the tree root that the attempt carries, and the call reads no
//! statement to find it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use uuid::Uuid;

use super::support::{started_attempt, StartedAttempt};
use crate::client_calls::attempt::AttemptHandle;
use crate::operations::attempts::{
    OutputChunk, PublishFromAttempt, PublishedBytes, PublishedRead, PublishedValueName,
    ReadPublishedFromAttempt, WriteOutput,
};
use crate::operations::{CallOrigin, QueuedAttempt};
use perennial_core_model::core::fault_seam::FaultSeam;
use perennial_core_model::core::value_codec::{CodecContext, CodecRoot, ValueCodec};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::connected::ConnectedScope;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::output_chunks::{
    read_output_chunks, OutputChunkData, ReadOutputChunksRequest, ReadOutputOutcome,
};
use perennial_core_store::broker::pools::open_pools_for_test_url;
use perennial_core_store::broker::published_values::{
    read_published_value, PublishedValueData, ReadPublishedValueOutcome,
};
use perennial_core_store::broker::value_tree_root::{
    TASK_RUN_TREE_FACTS_STATEMENT, WORKFLOW_RUN_ROOT_STATEMENT,
};
use perennial_core_store::test_support::LogCapture;

const WRONG_ROOT_MARKER: &[u8] = b"decoded-with-another-root";

/// Frames a value with its root: a value read under another root decodes to
/// a marker.
struct RootFramedCodec;

impl ValueCodec for RootFramedCodec {
    fn encode(&self, data: &[u8], context: &CodecContext) -> Vec<u8> {
        let mut framed = format!("{}|", context.root.to_text()).into_bytes();
        framed.extend_from_slice(data);
        framed
    }

    fn decode(&self, data: &[u8], context: &CodecContext) -> Option<Vec<u8>> {
        let prefix = format!("{}|", context.root.to_text());
        match data.strip_prefix(prefix.as_bytes()) {
            Some(plain) => Some(plain.to_vec()),
            None => Some(WRONG_ROOT_MARKER.to_vec()),
        }
    }
}

/// The tree root of the attempts of these tests: not the id of their run, so
/// a write that took the run id as its root is a failed test.
fn tree_root() -> CodecRoot {
    CodecRoot::task_run(Uuid::from_u128(0x7ee))
}

/// An attempt of a run in a tree of root [`tree_root`], with the statements
/// of its connection logged.
async fn attempt_in_a_tree() -> (StartedAttempt, AttemptHandle) {
    let attempt = started_attempt("tree-root", Arc::new(RootFramedCodec)).await;
    let connected = Arc::new(Connected::new(
        ConnectedScope::WakeUpChild {
            pools: open_pools_for_test_url(attempt.fixture.pool.url()),
            log: StatementLog::Info,
        },
        Arc::new(RootFramedCodec),
    ));
    let handle = AttemptHandle::direct(
        CallOrigin::Attempt(QueuedAttempt {
            fence: attempt.fence,
            tree_root: tree_root(),
            output_limit: perennial_core_model::core::task::OutputLimit::Unlimited,
            step: perennial_core_model::core::logged_step::LoggedStep::NotAStep,
        }),
        connected,
        FaultSeam::Production,
    );
    (attempt, handle)
}

fn root_reads(capture: &LogCapture) -> usize {
    capture
        .events()
        .iter()
        .filter(|event| event.target == "perennial.sql")
        .filter_map(|event| event.field("statement").map(str::to_owned))
        .filter(|name| name == TASK_RUN_TREE_FACTS_STATEMENT || name == WORKFLOW_RUN_ROOT_STATEMENT)
        .count()
}

#[tokio::test]
async fn a_publish_is_encoded_under_the_tree_root_of_the_attempt_and_runs_no_root_read() {
    let (attempt, handle) = attempt_in_a_tree().await;
    let value_name_id = attempt.declare_value("progress").await;
    let capture = LogCapture::new();
    {
        let _capturing = capture.set_default();
        handle
            .run(PublishFromAttempt {
                run: attempt.run,
                name: PublishedValueName::new("progress".to_owned()).expect("a name"),
                value: PublishedBytes::new(br#"{"pct":5}"#.to_vec()).expect("a value"),
            })
            .await
            .expect("the publish");
    }

    assert_eq!(root_reads(&capture), 0, "the publish reads no root");
    for (root, expected) in [
        (tree_root(), br#"{"pct":5}"#.to_vec()),
        (
            CodecRoot::task_run(attempt.fence.task_run_id),
            WRONG_ROOT_MARKER.to_vec(),
        ),
    ] {
        let read = read_published_value(
            &attempt.fixture.core,
            StatementLog::Off,
            attempt.fence.task_run_id,
            attempt.run.retention_class.get(),
            value_name_id,
            Some(&RootFramedCodec),
            Some(root),
        )
        .await
        .expect("the value reads");
        let ReadPublishedValueOutcome::Found(row) = read else {
            panic!("a value was published");
        };
        assert_eq!(row.value, PublishedValueData::Decoded(expected));
    }
}

#[tokio::test]
async fn an_output_chunk_is_encoded_under_the_tree_root_of_the_attempt_and_runs_no_root_read() {
    let (attempt, handle) = attempt_in_a_tree().await;
    let capture = LogCapture::new();
    {
        let _capturing = capture.set_default();
        handle
            .run(WriteOutput {
                run: attempt.run,
                chunk: OutputChunk::new(b"chunk".to_vec()).expect("a chunk"),
            })
            .await
            .expect("the write");
    }

    assert_eq!(root_reads(&capture), 0, "the write reads no root");
    let mut request = ReadOutputChunksRequest::new(
        attempt.fence.task_run_id,
        attempt.run.retention_class.get(),
        1,
        0,
    );
    for (root, expected) in [
        (tree_root(), b"chunk".to_vec()),
        (
            CodecRoot::task_run(attempt.fence.task_run_id),
            WRONG_ROOT_MARKER.to_vec(),
        ),
    ] {
        request.codec_root = Some(root);
        let read = read_output_chunks(
            &attempt.fixture.core,
            StatementLog::Off,
            &request,
            Some(&RootFramedCodec),
        )
        .await
        .expect("the chunks read");
        let ReadOutputOutcome::Chunks { chunks, .. } = read else {
            panic!("the leaf of the run exists");
        };
        assert_eq!(chunks.len(), 1);
        assert_eq!(chunks[0].data, OutputChunkData::Decoded(expected));
    }
}

#[test]
fn an_attempt_of_a_run_that_is_its_own_root_carries_its_own_id_as_the_root() {
    let fence =
        perennial_core_model::core::lifecycle::AttemptFence::new(Uuid::from_u128(5), 1, 1, 1)
            .expect("a fence");
    assert_eq!(
        QueuedAttempt::of_own_root(fence).tree_root,
        CodecRoot::task_run(Uuid::from_u128(5))
    );
}

#[tokio::test]
async fn a_published_read_decodes_under_the_tree_root_of_the_attempt_and_runs_no_root_read() {
    let (attempt, handle) = attempt_in_a_tree().await;
    let _value_name_id = attempt.declare_value("progress").await;
    let name = PublishedValueName::new("progress".to_owned()).expect("a name");
    handle
        .run(PublishFromAttempt {
            run: attempt.run,
            name: name.clone(),
            value: PublishedBytes::new(br#"{"pct":5}"#.to_vec()).expect("a value"),
        })
        .await
        .expect("the publish");
    let capture = LogCapture::new();
    let read = {
        let _capturing = capture.set_default();
        handle
            .run(ReadPublishedFromAttempt {
                run: attempt.run,
                name,
            })
            .await
            .expect("the read")
    };

    assert_eq!(root_reads(&capture), 0, "the read reads no root");
    let PublishedRead::Value(value) = read else {
        panic!("a value was published");
    };
    assert_eq!(
        value.as_bytes(),
        br#"{"pct":5}"#,
        "the value decodes under the tree root of the attempt, not under the run id"
    );
}
