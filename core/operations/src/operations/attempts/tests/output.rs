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
use crate::client_calls::attempt::AttemptHandle;
use crate::operations::attempts::{
    AttemptRun, OutputChunk, RetentionClassId, WriteOutput, OUTPUT_CHUNK_PLAIN_BYTES_MAXIMUM,
};
use crate::operations::{CallName, CallOrigin};
use perennial_core_model::catalog::{InvalidCallCode, TransientCode};
use perennial_core_model::core::fault_seam::FaultSeam;
use perennial_core_model::core::value_codec::NoValueCodec;
use perennial_core_model::refusal::{
    CallField, ContractDefect, DefectCause, RefusalCode, RefusalKind, SubjectTarget, TaskRunId,
};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::connected::ConnectedScope;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::output_chunks::cut_output_for_test;
use perennial_core_store::broker::output_chunks::{
    read_output_chunks, OutputChunkData, OutputChunkKind, ReadOutputChunksRequest,
    ReadOutputOutcome,
};
use perennial_core_store::broker::pools::open_pools_for_test_url;

fn write(attempt: &StartedAttempt, bytes: &[u8]) -> WriteOutput {
    WriteOutput {
        run: attempt.run,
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
async fn the_chunks_of_a_queued_attempt_are_stored_with_the_numbers_1_and_2() {
    let attempt = started_attempt("out-stores", plain_codec()).await;
    let answer = attempt.handle().run(write(&attempt, b"first")).await;
    assert_eq!(answer, Ok(()));
    attempt
        .handle()
        .run(write(&attempt, b"second"))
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
        .run(write(&attempt, &bytes))
        .await
        .expect("the largest chunk passes");
    assert_eq!(stored_chunks(&attempt).await, vec![(1, bytes)]);
}

#[test]
fn a_chunk_of_65537_bytes_is_refused_with_its_expected_code_before_any_call() {
    use crate::client_calls::refusal_of::RefusalOf;
    use crate::operations::{CallSite, LostReplyRepair, StatementAccess};
    let refused = OutputChunk::new(vec![0x80; 65_537]).expect_err("one byte too many");
    let site = CallSite {
        call: CallName::WriteOutput,
        access: StatementAccess::Writes,
        lost_reply: LostReplyRepair::CallAgain,
    };
    let failure = refused.failure(&site);
    assert_eq!(
        failure,
        perennial_core_model::refusal::Failure::refused(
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
        SubjectTarget::Run(perennial_core_model::refusal::RunId::Task(attempt.run.run))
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
        .run(write(&attempt, b"hello"))
        .await
        .expect("the chunk");
    assert_eq!(stored_chunks(&attempt).await, vec![(1, b"hello".to_vec())]);
}

/// The chunks that are stored for the first attempt, as text.
async fn stored_texts(attempt: &StartedAttempt) -> Vec<(i32, String)> {
    stored_chunks(attempt)
        .await
        .into_iter()
        .map(|(seq, bytes)| (seq, String::from_utf8(bytes).expect("text")))
        .collect()
}

#[tokio::test]
async fn two_writes_at_once_are_both_stored() {
    let attempt = started_attempt("out-at-once", plain_codec()).await;
    let handle = attempt.handle();
    let (first, second) = tokio::join!(
        handle.run(write(&attempt, b"stdout")),
        handle.run(write(&attempt, b"stderr"))
    );
    assert_eq!((first, second), (Ok(()), Ok(())));
    let mut stored = stored_texts(&attempt).await;
    assert_eq!((stored[0].0, stored[1].0), (1, 2));
    stored.sort_by(|left, right| left.1.cmp(&right.1));
    assert_eq!((&*stored[0].1, &*stored[1].1), ("stderr", "stdout"));
}

/// A drain gives a begun attempt back, and its next claim runs the body again
/// with the same attempt number: the new chunks follow the old ones.
#[tokio::test]
async fn the_chunks_of_a_later_claim_of_the_attempt_follow_the_chunks_of_the_claim_before_it() {
    let mut attempt = started_attempt("out-next-claim", plain_codec()).await;
    attempt
        .handle()
        .run(write(&attempt, b"old"))
        .await
        .expect("the chunk of the first claim");
    attempt.take_newer_claim().await;
    attempt
        .handle()
        .run(write(&attempt, b"new"))
        .await
        .expect("the chunk of the second claim");
    assert_eq!(
        stored_texts(&attempt).await,
        vec![(1, "old".to_owned()), (2, "new".to_owned())]
    );
}

#[tokio::test]
async fn a_lost_reply_is_recorded_and_answers_success_and_the_next_chunk_follows_the_stored_one() {
    let attempt = started_attempt("out-lost-reply", plain_codec()).await;
    let hooks = Arc::new(LostReplies::default());
    hooks.arm(CallName::WriteOutput);
    let handle = attempt.handle_with(&hooks);
    handle
        .run(write(&attempt, b"lost"))
        .await
        .expect("a lost reply of a progress write answers success");
    assert!(hooks.fired());
    handle
        .run(write(&attempt, b"next"))
        .await
        .expect("the next chunk");
    assert_eq!(
        stored_texts(&attempt).await,
        vec![(1, "lost".to_owned()), (2, "next".to_owned())]
    );
}

#[tokio::test]
async fn a_write_after_a_newer_claim_is_recorded_and_answers_success_and_stores_nothing() {
    let attempt = started_attempt("out-lost-claim", plain_codec()).await;
    attempt.give_newer_claim().await;
    let capture = perennial_core_store::test_support::LogCapture::new();
    {
        let _capturing = capture.set_default();
        attempt
            .handle()
            .run(write(&attempt, b"stale"))
            .await
            .expect("a failed progress write answers success");
    }
    let recorded: Vec<_> = capture
        .events()
        .into_iter()
        .filter(|event| event.target == "perennial_core_operations::operations::dispatch")
        .collect();
    assert_eq!(recorded.len(), 1, "one record of the failed write");
    assert_eq!(recorded[0].field("cause"), Some("ATTEMPT_LOST_CLAIM"));
    assert_eq!(recorded[0].field("call"), Some("WRITE_OUTPUT"));
    assert!(stored_chunks(&attempt).await.is_empty());
}

#[tokio::test]
async fn a_write_after_the_end_marker_is_recorded_and_answers_success_and_stores_nothing() {
    let attempt = started_attempt("out-after-limit", plain_codec()).await;
    attempt
        .handle()
        .run(write(&attempt, b"last"))
        .await
        .expect("the chunk");
    cut_output_for_test(
        &attempt.fixture.core,
        attempt.fence,
        attempt.run.retention_class.get(),
    )
    .await
    .expect("the end marker");
    attempt
        .handle()
        .run(write(&attempt, b"too late"))
        .await
        .expect("a write after the end marker is recorded and answers success");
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
async fn an_inline_step_that_writes_output_is_recorded_and_answers_success() {
    let attempt = started_attempt("out-inline", plain_codec()).await;
    let handle = attempt.inline_step_handle();
    handle
        .run(write(&attempt, b"no stream"))
        .await
        .expect("an inline step has no output: the write is recorded and answers success");
    assert!(stored_chunks(&attempt).await.is_empty());
}

#[tokio::test]
async fn the_app_cannot_write_output_because_no_attempt_makes_the_call() {
    let attempt = started_attempt("out-app", plain_codec()).await;
    let handle = attempt.app_handle();
    let defect = raised_defect(handle.run(write(&attempt, b"no attempt"))).await;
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
async fn a_write_on_an_unreachable_database_is_recorded_and_the_next_write_is_stored() {
    let attempt = started_attempt("out-unreachable", plain_codec()).await;
    let unreachable = Arc::new(Connected::new(
        ConnectedScope::WakeUpChild {
            pools: open_pools_for_test_url(
                "postgresql://postgres@127.0.0.1:1/perennial_p4_c2d_unused",
            ),
            log: StatementLog::Off,
        },
        Arc::new(NoValueCodec),
    ));
    let handle = AttemptHandle::direct(
        CallOrigin::Attempt(crate::operations::QueuedAttempt::of_own_root(attempt.fence)),
        unreachable,
        FaultSeam::Production,
    );
    handle
        .run(write(&attempt, b"never sent"))
        .await
        .expect("an unreachable database is recorded and the write answers success");
    assert!(stored_chunks(&attempt).await.is_empty());
    attempt
        .handle()
        .run(write(&attempt, b"after the outage"))
        .await
        .expect("the write after a failed write");
    assert_eq!(
        stored_texts(&attempt).await,
        vec![(1, "after the outage".to_owned())],
        "a failed write leaves no gap"
    );
}

/// The first write after the cut reads the end marker and is recorded; the writes after it send no
/// statement and record nothing.
#[tokio::test]
async fn a_write_after_a_known_cut_asks_no_database_and_records_nothing() {
    let attempt = started_attempt("out-known-cut", plain_codec()).await;
    let _cut = cut_output_for_test(
        &attempt.fixture.core,
        attempt.fence,
        attempt.run.retention_class.get(),
    )
    .await
    .expect("the end marker");
    let sent = || {
        let pools = attempt.connected.open_pools().expect("the pools are open");
        pools.main().statements_sent()
    };
    let write_again = || async {
        let answer = attempt.handle().run(write(&attempt, b"too late")).await;
        answer.expect("a refused progress write answers success");
    };

    let capture = perennial_core_store::test_support::LogCapture::new();
    let _capturing = capture.set_default();
    let before = sent();
    write_again().await;
    let after_the_first = sent();
    assert!(after_the_first > before, "the first write reads the marker");
    write_again().await;
    write_again().await;
    assert_eq!(sent(), after_the_first);
    let events = capture.events();
    let recorded = events
        .iter()
        .filter(|event| event.target == "perennial_core_operations::operations::dispatch");
    assert_eq!(recorded.count(), 1, "one record for the cut");
    assert_eq!(stored_chunks(&attempt).await.len(), 1, "the marker alone");
}

/// PostgreSQL adds no block to a full table (`54000`). A trigger on the output table gives that
/// error here. The body gets no defect and goes on, one error names the table and the step of the
/// attempt, and the next write asks no database.
#[tokio::test]
async fn a_write_to_a_full_table_ends_the_output_of_the_attempt_and_the_body_goes_on() {
    let attempt = started_attempt("out-full-table", plain_codec()).await;
    let client = perennial_core_store::test_support::connect(attempt.fixture.pool.url()).await;
    client
        .batch_execute(
            "CREATE FUNCTION public.table_is_full() RETURNS trigger LANGUAGE plpgsql AS $f$ \
             BEGIN RAISE EXCEPTION 'cannot extend the file' USING ERRCODE = '54000'; END $f$; \
             CREATE TRIGGER table_is_full BEFORE INSERT ON perennial.perennial_task_run_output \
             FOR EACH ROW EXECUTE FUNCTION public.table_is_full()",
        )
        .await
        .expect("the table refuses each insert");
    let sent = || {
        let pools = attempt.connected.open_pools().expect("the pools are open");
        pools.main().statements_sent()
    };
    let workflow_run_id = uuid::Uuid::from_u128(7);
    let mut origin = crate::operations::QueuedAttempt::of_own_root(attempt.fence);
    origin.step = perennial_core_model::core::logged_step::LoggedStep::Step {
        workflow_run_id,
        step_seq: 4,
    };
    let handle = AttemptHandle::direct(
        CallOrigin::Attempt(origin),
        Arc::clone(&attempt.connected),
        FaultSeam::Production,
    );
    let capture = perennial_core_store::test_support::LogCapture::new();
    let _capturing = capture.set_default();

    for (bytes, asks_the_database) in [(b"first".as_slice(), true), (b"second".as_slice(), false)] {
        let before = sent();
        let answer = handle.run(write(&attempt, bytes)).await;
        answer.expect("the body goes on");
        assert_eq!(sent() > before, asks_the_database, "{bytes:?}");
    }

    let events = capture.events();
    let errors: Vec<_> = events
        .iter()
        .filter(|event| event.field("cause") == Some("54000"))
        .collect();
    assert_eq!(errors.len(), 1, "one error for the attempt");
    assert_eq!(
        errors[0].field("workflow_run_id"),
        Some(workflow_run_id.to_string().as_str())
    );
    assert_eq!(errors[0].field("step_seq"), Some("4"));
    assert!(stored_chunks(&attempt).await.is_empty());
}
