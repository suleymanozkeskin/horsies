//! Tests of `ReadPublishedFromAttempt` through `AttemptHandle::run` with the
//! `Direct` transport.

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

use super::support::{raised_defect, started_attempt, LostReplies, StartedAttempt, XorCodec};
use crate::operations::attempts::{
    AttemptRun, PublishFromAttempt, PublishedBytes, PublishedRead, PublishedValueName,
    ReadPublishedFromAttempt, RetentionClassId,
};
use crate::operations::CallName;
use perennial_core_model::catalog::{InvalidCallCode, TransientCode};
use perennial_core_model::refusal::{
    CallField, ContractDefect, DefectCause, RefusalKind, TaskRunId,
};

fn read(attempt: &StartedAttempt, name: &str) -> ReadPublishedFromAttempt {
    ReadPublishedFromAttempt {
        run: attempt.run,
        name: PublishedValueName::new(name.to_owned()).expect("a name"),
    }
}

fn publish(attempt: &StartedAttempt, name: &str, value: &[u8]) -> PublishFromAttempt {
    PublishFromAttempt {
        run: attempt.run,
        name: PublishedValueName::new(name.to_owned()).expect("a name"),
        value: PublishedBytes::new(value.to_vec()).expect("a value"),
    }
}

fn plain_xor() -> Arc<XorCodec> {
    Arc::new(XorCodec {
        key: 0x21,
        erased_root: None,
    })
}

#[tokio::test]
async fn a_read_before_any_publish_answers_not_published_yet() {
    let attempt = started_attempt("read-empty", plain_xor()).await;
    attempt.declare_value("progress").await;
    let answer = attempt.handle().run(read(&attempt, "progress")).await;
    assert_eq!(answer, Ok(PublishedRead::NotPublishedYet));
}

#[tokio::test]
async fn a_read_answers_the_latest_value_that_the_attempt_published_through_the_codec() {
    let attempt = started_attempt("read-value", plain_xor()).await;
    attempt.declare_value("progress").await;
    let handle = attempt.handle();
    handle
        .run(publish(&attempt, "progress", b"first"))
        .await
        .expect("publish");
    handle
        .run(publish(&attempt, "progress", b"second"))
        .await
        .expect("publish");
    let answer = handle.run(read(&attempt, "progress")).await;
    assert_eq!(
        answer,
        Ok(PublishedRead::Value(
            PublishedBytes::new(b"second".to_vec()).expect("a value")
        ))
    );
}

#[tokio::test]
async fn a_value_whose_codec_key_was_erased_is_refused_as_erased() {
    let attempt = started_attempt("read-erased", plain_xor()).await;
    attempt.declare_value("progress").await;
    attempt
        .handle()
        .run(publish(&attempt, "progress", b"secret"))
        .await
        .expect("publish");
    let erased = super::support::connected_with(
        attempt.fixture.pool.url(),
        Arc::new(XorCodec {
            key: 0x21,
            erased_root: Some(
                perennial_core_model::core::value_codec::CodecRoot::task_run(
                    attempt.fence.task_run_id,
                ),
            ),
        }),
    );
    let handle = crate::client_calls::attempt::AttemptHandle::direct(
        crate::operations::CallOrigin::Attempt(crate::operations::QueuedAttempt::of_own_root(
            attempt.fence,
        )),
        erased,
        perennial_core_model::core::fault_seam::FaultSeam::Production,
    );
    let refusal = handle
        .run(read(&attempt, "progress"))
        .await
        .expect_err("the value is erased");
    assert_eq!(refusal.kind, RefusalKind::ValueErased);
    assert_eq!(refusal.subject.call, CallName::ReadPublished);
}

#[tokio::test]
async fn a_name_that_the_task_does_not_declare_is_refused_as_a_value_not_declared() {
    let attempt = started_attempt("read-undeclared", plain_xor()).await;
    let refusal = attempt
        .handle()
        .run(read(&attempt, "nothing"))
        .await
        .expect_err("not declared");
    assert_eq!(
        refusal.kind,
        RefusalKind::InvalidCall {
            code: InvalidCallCode::PublishedValueNotDeclared,
            field: CallField::Published,
        }
    );
}

#[tokio::test]
async fn an_inline_step_reads_the_values_of_its_own_task_run() {
    let attempt = started_attempt("read-inline", plain_xor()).await;
    attempt.declare_value("progress").await;
    let answer = attempt
        .inline_step_handle()
        .run(read(&attempt, "progress"))
        .await;
    assert_eq!(answer, Ok(PublishedRead::NotPublishedYet));
}

#[tokio::test]
async fn a_read_of_another_run_than_the_run_of_the_attempt_raises_a_defect() {
    let attempt = started_attempt("read-other-run", plain_xor()).await;
    let other = ReadPublishedFromAttempt {
        run: AttemptRun {
            run: TaskRunId::new(Uuid::from_u128(11)),
            retention_class: RetentionClassId::new(1).expect("a class id"),
        },
        name: PublishedValueName::new("progress".to_owned()).expect("a name"),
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
async fn the_app_cannot_read_through_an_attempt_because_no_attempt_makes_the_call() {
    let attempt = started_attempt("read-app", plain_xor()).await;
    let defect = raised_defect(attempt.app_handle().run(read(&attempt, "progress"))).await;
    assert_eq!(
        defect.cause,
        DefectCause::ContractBroken {
            what: ContractDefect::AttemptCallOutsideAttempt
        }
    );
}

#[tokio::test]
async fn a_lost_reply_of_a_read_answers_a_lost_connection() {
    let attempt = started_attempt("read-lost-reply", plain_xor()).await;
    attempt.declare_value("progress").await;
    let hooks = Arc::new(LostReplies::default());
    hooks.arm(CallName::ReadPublished);
    let refusal = attempt
        .handle_with(&hooks)
        .run(read(&attempt, "progress"))
        .await
        .expect_err("the reply is lost");
    assert_eq!(
        refusal.kind,
        RefusalKind::Transient(TransientCode::DatabaseConnectionLost)
    );
}
