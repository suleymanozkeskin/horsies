//! Tests of `WriteOutput` through `AttemptHandle::run` with the `Direct`
//! transport.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use super::support::{
    plain_codec, raised_defect, started_attempt, DoublingCodec, LostReplies, StartedAttempt,
    XorCodec,
};
use crate::broker::attempt_writes::write_attempt_output_end;
use crate::broker::core_rows::StatementLog;
use crate::broker::output_chunks::{
    read_output_chunks, AppendOutputEndRequest, OutputChunkData, OutputChunkKind,
    ReadOutputChunksRequest, ReadOutputOutcome,
};
use crate::broker::pools::open_pools_for_test_url;
use crate::catalog::{InvalidCallCode, TransientCode};
use crate::client::{AttemptHandle, Connected, ConnectedScope, FaultSeam};
use crate::core::value_codec::NoValueCodec;
use crate::operations::attempts::{
    AttemptRun, OutputChunk, OutputSeq, RetentionClassId, WriteOutput,
    OUTPUT_CHUNK_PLAIN_BYTES_MAXIMUM,
};
use crate::operations::{CallName, CallOrigin};
use crate::refusal::{
    CallField, ContractDefect, DefectCause, DefectSubject, RefusalCode, RefusalKind, SubjectTarget,
    TaskRunId,
};

fn write(attempt: &StartedAttempt, seq: i32, bytes: &[u8]) -> WriteOutput {
    WriteOutput {
        run: attempt.run,
        seq: OutputSeq::new(seq).expect("a chunk number"),
        chunk: OutputChunk::new(bytes.to_vec()).expect("a chunk"),
    }
}

/// The decoded chunks of the first attempt, with the plain codec.
async fn stored_chunks(attempt: &StartedAttempt) -> Vec<(i32, Vec<u8>)> {
    let request = ReadOutputChunksRequest::new(
        attempt.fence.task_run_id,
        attempt.run.retention_class.get(),
        1,
        0,
    );
    let outcome = read_output_chunks(
        &attempt.fixture.core,
        StatementLog::Off,
        &request,
        Some(attempt.connected.codec().as_ref()),
    )
    .await
    .expect("the chunks read");
    let ReadOutputOutcome::Chunks { chunks, .. } = outcome else {
        panic!("the leaf of the run exists");
    };
    chunks
        .into_iter()
        .map(|row| match row.data {
            OutputChunkData::Decoded(bytes) => (row.seq, bytes),
            OutputChunkData::EndMarker | OutputChunkData::Erased(_) => (row.seq, Vec::new()),
        })
        .collect()
}

#[tokio::test]
async fn a_chunk_that_a_queued_attempt_writes_is_stored_under_its_number() {
    let attempt = started_attempt("out-stores", plain_codec()).await;
    let answer = attempt.handle().run(write(&attempt, 1, b"first")).await;
    assert_eq!(answer, Ok(()));
    attempt
        .handle()
        .run(write(&attempt, 2, b"second"))
        .await
        .expect("the second chunk");
    assert_eq!(
        stored_chunks(&attempt).await,
        vec![(1, b"first".to_vec()), (2, b"second".to_vec())]
    );
}

#[tokio::test]
async fn a_chunk_of_exactly_65536_bytes_that_are_not_json_passes() {
    assert_eq!(OUTPUT_CHUNK_PLAIN_BYTES_MAXIMUM, 65_536);
    let attempt = started_attempt("out-maximum", plain_codec()).await;
    let bytes: Vec<u8> = (0..OUTPUT_CHUNK_PLAIN_BYTES_MAXIMUM)
        .map(|index| u8::try_from(index % 251).expect("a byte") | 0x80)
        .collect();
    attempt
        .handle()
        .run(write(&attempt, 1, &bytes))
        .await
        .expect("the largest chunk passes");
    assert_eq!(stored_chunks(&attempt).await, vec![(1, bytes)]);
}

#[test]
fn a_chunk_of_65537_bytes_is_refused_with_its_expected_code_before_any_call() {
    use crate::operations::{CallSite, LostReplyRepair, StatementAccess};
    use crate::refusal::RefusalOf;
    let refused = OutputChunk::new(vec![0x80; 65_537]).expect_err("one byte too many");
    let site = CallSite {
        call: CallName::WriteOutput,
        access: StatementAccess::Writes,
        lost_reply: LostReplyRepair::CallAgain,
    };
    let failure = refused.failure(&site);
    assert_eq!(
        failure,
        crate::refusal::Failure::refused(
            RefusalKind::InvalidCall {
                code: InvalidCallCode::ByteSizeOutOfRange,
                field: CallField::Chunk,
            },
            &refused.to_string()
        )
    );
}

#[tokio::test]
async fn a_chunk_that_a_codec_stores_above_the_stored_bound_is_refused_as_a_byte_size() {
    let attempt = started_attempt("out-codec-size", Arc::new(DoublingCodec)).await;
    let refusal = attempt
        .handle()
        .run(write(
            &attempt,
            1,
            &vec![7; OUTPUT_CHUNK_PLAIN_BYTES_MAXIMUM / 2 + 1],
        ))
        .await
        .expect_err("the stored form is too large");
    assert_eq!(
        refusal.kind,
        RefusalKind::InvalidCall {
            code: InvalidCallCode::ByteSizeOutOfRange,
            field: CallField::Chunk,
        }
    );
    assert_eq!(refusal.subject.call, CallName::WriteOutput);
    assert_eq!(
        refusal.subject.target,
        SubjectTarget::Run(crate::refusal::RunId::Task(attempt.run.run))
    );
}

#[tokio::test]
async fn the_chunks_pass_through_the_codec_of_the_app() {
    let codec = Arc::new(XorCodec {
        key: 0x5A,
        erased_root: None,
    });
    let attempt = started_attempt("out-codec", codec).await;
    attempt
        .handle()
        .run(write(&attempt, 1, b"hello"))
        .await
        .expect("the chunk");
    assert_eq!(stored_chunks(&attempt).await, vec![(1, b"hello".to_vec())]);
}

#[tokio::test]
async fn the_same_chunk_number_again_answers_success_and_keeps_one_chunk() {
    let attempt = started_attempt("out-repeat", plain_codec()).await;
    for _ in 0..2 {
        attempt
            .handle()
            .run(write(&attempt, 1, b"once"))
            .await
            .expect("the chunk");
    }
    assert_eq!(stored_chunks(&attempt).await, vec![(1, b"once".to_vec())]);
}

#[tokio::test]
async fn a_lost_reply_is_recorded_and_the_write_answers_success_and_the_same_call_again_keeps_one_chunk(
) {
    let attempt = started_attempt("out-lost-reply", plain_codec()).await;
    let hooks = Arc::new(LostReplies::default());
    hooks.arm(CallName::WriteOutput);
    let handle = attempt.handle_with(&hooks);
    handle
        .run(write(&attempt, 1, b"lost"))
        .await
        .expect("a lost reply of a progress write answers success");
    assert!(hooks.fired());
    handle
        .run(write(&attempt, 1, b"lost"))
        .await
        .expect("the same call again");
    assert_eq!(stored_chunks(&attempt).await, vec![(1, b"lost".to_vec())]);
}

#[tokio::test]
async fn a_write_after_a_newer_claim_is_recorded_and_answers_success_and_stores_nothing() {
    let attempt = started_attempt("out-lost-claim", plain_codec()).await;
    attempt.give_newer_claim().await;
    let capture = crate::test_support::LogCapture::new();
    {
        let _capturing = capture.set_default();
        attempt
            .handle()
            .run(write(&attempt, 1, b"stale"))
            .await
            .expect("a failed progress write answers success");
    }
    let recorded: Vec<_> = capture
        .events()
        .into_iter()
        .filter(|event| event.target == "horsies_core::operations::dispatch")
        .collect();
    assert_eq!(recorded.len(), 1, "one record of the failed write");
    assert_eq!(recorded[0].field("cause"), Some("ATTEMPT_LOST_CLAIM"));
    assert_eq!(recorded[0].field("call"), Some("WRITE_OUTPUT"));
    assert!(stored_chunks(&attempt).await.is_empty());
}

#[tokio::test]
async fn a_write_after_the_end_marker_is_recorded_and_answers_success() {
    let attempt = started_attempt("out-after-limit", plain_codec()).await;
    attempt
        .handle()
        .run(write(&attempt, 1, b"last"))
        .await
        .expect("the chunk");
    write_attempt_output_end(
        &attempt.fixture.core,
        StatementLog::Off,
        &AppendOutputEndRequest {
            fence: attempt.fence,
            retention_class_id: attempt.run.retention_class.get(),
            seq: 2,
        },
    )
    .await
    .expect("the end marker");
    attempt
        .handle()
        .run(write(&attempt, 3, b"too late"))
        .await
        .expect("a write after the end marker is recorded and answers success");
}

#[tokio::test]
async fn a_chunk_number_that_holds_the_end_marker_is_recorded_and_answers_success() {
    let attempt = started_attempt("out-marker-slot", plain_codec()).await;
    attempt
        .handle()
        .run(write(&attempt, 1, b"last"))
        .await
        .expect("the chunk");
    write_attempt_output_end(
        &attempt.fixture.core,
        StatementLog::Off,
        &AppendOutputEndRequest {
            fence: attempt.fence,
            retention_class_id: attempt.run.retention_class.get(),
            seq: 2,
        },
    )
    .await
    .expect("the end marker");
    attempt
        .handle()
        .run(write(&attempt, 2, b"in the marker slot"))
        .await
        .expect("a write into the marker slot is recorded and answers success");
    let kinds: Vec<OutputChunkKind> = {
        let request = ReadOutputChunksRequest::new(
            attempt.fence.task_run_id,
            attempt.run.retention_class.get(),
            1,
            0,
        );
        match read_output_chunks(&attempt.fixture.core, StatementLog::Off, &request, None)
            .await
            .expect("read")
        {
            ReadOutputOutcome::Chunks { chunks, .. } => chunks.iter().map(|row| row.kind).collect(),
            ReadOutputOutcome::MissingLeaf { .. } => panic!("the leaf exists"),
        }
    };
    assert_eq!(
        kinds,
        vec![OutputChunkKind::Chunk, OutputChunkKind::EndMarker]
    );
}

#[tokio::test]
async fn a_gap_in_the_chunk_numbers_raises_the_defect_of_the_gap() {
    let attempt = started_attempt("out-gap", plain_codec()).await;
    let handle = attempt.handle();
    let defect = raised_defect(handle.run(write(&attempt, 3, b"skipped"))).await;
    assert_eq!(defect.subject, DefectSubject::Call(CallName::WriteOutput));
    assert_eq!(
        defect.cause,
        DefectCause::ContractBroken {
            what: ContractDefect::OutputSequenceGap
        }
    );
}

#[tokio::test]
async fn an_inline_step_that_writes_output_is_recorded_and_answers_success() {
    let attempt = started_attempt("out-inline", plain_codec()).await;
    let handle = attempt.inline_step_handle();
    handle
        .run(write(&attempt, 1, b"no stream"))
        .await
        .expect("an inline step has no output: the write is recorded and answers success");
    assert!(stored_chunks(&attempt).await.is_empty());
}

#[tokio::test]
async fn the_app_cannot_write_output_because_no_attempt_makes_the_call() {
    let attempt = started_attempt("out-app", plain_codec()).await;
    let handle = attempt.app_handle();
    let defect = raised_defect(handle.run(write(&attempt, 1, b"no attempt"))).await;
    assert_eq!(
        defect.cause,
        DefectCause::ContractBroken {
            what: ContractDefect::AttemptCallOutsideAttempt
        }
    );
}

#[tokio::test]
async fn a_write_that_names_another_run_than_the_run_of_the_attempt_raises_a_defect() {
    let attempt = started_attempt("out-other-run", plain_codec()).await;
    let other = WriteOutput {
        run: AttemptRun {
            run: TaskRunId::new(uuid::Uuid::from_u128(11)),
            retention_class: RetentionClassId::new(1).expect("a class id"),
        },
        seq: OutputSeq::new(1).expect("one"),
        chunk: OutputChunk::new(b"x".to_vec()).expect("a chunk"),
    };
    let defect = raised_defect(attempt.handle().run(other)).await;
    assert_eq!(
        defect.cause,
        DefectCause::ContractBroken {
            what: ContractDefect::AttemptCallOfAnotherRun
        }
    );
}

#[tokio::test]
async fn an_unreachable_database_is_recorded_and_the_write_answers_success_and_nothing_is_written()
{
    let attempt = started_attempt("out-unreachable", plain_codec()).await;
    let unreachable = Arc::new(Connected::new(
        ConnectedScope::WakeUpChild {
            pools: open_pools_for_test_url(
                "postgresql://postgres@127.0.0.1:1/horsies_p4_c2d_unused",
            ),
            log: StatementLog::Off,
        },
        Arc::new(NoValueCodec),
        4,
    ));
    let handle = AttemptHandle::direct(
        CallOrigin::Attempt(crate::operations::QueuedAttempt::of_own_root(attempt.fence)),
        unreachable,
        FaultSeam::Production,
    );
    handle
        .run(write(&attempt, 1, b"never sent"))
        .await
        .expect("an unreachable database is recorded and the write answers success");
    assert!(stored_chunks(&attempt).await.is_empty());
}
