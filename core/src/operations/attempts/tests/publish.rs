//! Tests of `PublishFromAttempt` through `AttemptHandle::run` with the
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

use super::support::{plain_codec, raised_defect, started_attempt, LostReplies, StartedAttempt};
use crate::operations::attempts::{PublishFromAttempt, PublishedBytes, PublishedValueName};
use crate::operations::CallName;
use perennial_core_model::catalog::{DeployCode, InvalidCallCode};
use perennial_core_model::refusal::{CallField, ContractDefect, DefectCause, RefusalKind};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::published_values::{
    read_published_value, PublishedValueData, ReadPublishedValueOutcome,
};
use perennial_core_store::test_support::sql;

fn publish(attempt: &StartedAttempt, name: &str, value: &[u8]) -> PublishFromAttempt {
    PublishFromAttempt {
        run: attempt.run,
        name: PublishedValueName::new(name.to_owned()).expect("a name"),
        value: PublishedBytes::new(value.to_vec()).expect("a value"),
    }
}

/// The stored value and its count, read back from the database.
async fn stored_value(attempt: &StartedAttempt, value_name_id: i32) -> (Vec<u8>, i32) {
    let outcome = read_published_value(
        &attempt.fixture.core,
        StatementLog::Off,
        attempt.fence.task_run_id,
        attempt.run.retention_class.get(),
        value_name_id,
        Some(attempt.connected.codec().as_ref()),
        None,
    )
    .await
    .expect("the value reads");
    let ReadPublishedValueOutcome::Found(row) = outcome else {
        panic!("a value was published");
    };
    let PublishedValueData::Decoded(bytes) = row.value else {
        panic!("the value is not erased");
    };
    (bytes, row.publish_count)
}

#[tokio::test]
async fn a_value_that_a_queued_attempt_publishes_is_stored_and_each_publish_counts() {
    let attempt = started_attempt("pub-stores", plain_codec()).await;
    let value_name_id = attempt.declare_value("progress").await;
    let answer = attempt
        .handle()
        .run(publish(&attempt, "progress", br#"{"pct":30}"#))
        .await;
    assert_eq!(answer, Ok(()));
    assert_eq!(
        stored_value(&attempt, value_name_id).await,
        (br#"{"pct":30}"#.to_vec(), 1)
    );
    attempt
        .handle()
        .run(publish(&attempt, "progress", br#"{"pct":60}"#))
        .await
        .expect("the second publish");
    assert_eq!(
        stored_value(&attempt, value_name_id).await,
        (br#"{"pct":60}"#.to_vec(), 2)
    );
}

#[tokio::test]
async fn a_name_that_the_task_does_not_declare_is_refused_as_a_value_not_declared() {
    let attempt = started_attempt("pub-undeclared", plain_codec()).await;
    let refusal = attempt
        .handle()
        .run(publish(&attempt, "progress", b"1"))
        .await
        .expect_err("the name is not declared");
    assert_eq!(
        refusal.kind,
        RefusalKind::InvalidCall {
            code: InvalidCallCode::PublishedValueNotDeclared,
            field: CallField::Published,
        }
    );
    assert_eq!(refusal.subject.call, CallName::Publish);
}

#[tokio::test]
async fn a_name_that_the_task_does_not_declare_is_still_refused_under_the_test_runtime_seam() {
    let attempt = started_attempt("pub-undeclared-seam", plain_codec()).await;
    let hooks = Arc::new(LostReplies::default());
    let refusal = attempt
        .handle_with(&hooks)
        .run(publish(&attempt, "progress", b"1"))
        .await
        .expect_err("the name is not declared: a code defect is not a recorded failure");
    assert_eq!(
        refusal.kind,
        RefusalKind::InvalidCall {
            code: InvalidCallCode::PublishedValueNotDeclared,
            field: CallField::Published,
        }
    );
}

#[tokio::test]
async fn a_publish_after_a_newer_claim_is_recorded_and_answers_success_and_stores_nothing() {
    let attempt = started_attempt("pub-lost-claim", plain_codec()).await;
    let value_name_id = attempt.declare_value("progress").await;
    attempt.give_newer_claim().await;
    attempt
        .handle()
        .run(publish(&attempt, "progress", b"1"))
        .await
        .expect("a failed progress write answers success");
    let read = read_published_value(
        &attempt.fixture.core,
        StatementLog::Off,
        attempt.fence.task_run_id,
        attempt.run.retention_class.get(),
        value_name_id,
        None,
        None,
    )
    .await
    .expect("the read");
    assert_eq!(read, ReadPublishedValueOutcome::NotPublishedYet);
}

#[tokio::test]
async fn a_value_above_the_registered_limit_of_the_cluster_is_refused_as_a_deploy_error() {
    let attempt = started_attempt("pub-over-limit", plain_codec()).await;
    attempt.declare_value("big").await;
    let changed: i64 = sql::query_scalar(
        "WITH changed AS (UPDATE perennial.perennial_cluster_settings          SET stored_value_limit = 1024 RETURNING 1) SELECT count(*) FROM changed",
    )
    .fetch_one(&attempt.fixture.pool)
    .await
    .expect("the limit changes");
    assert_eq!(changed, 1);
    let refusal = attempt
        .handle()
        .run(publish(&attempt, "big", &[b'1'; 2_000]))
        .await
        .expect_err("the value is over the limit");
    assert_eq!(
        refusal.kind,
        RefusalKind::Deploy(DeployCode::ValueOverRegisteredLimit)
    );
}

/// A publish with no cluster settings row cannot check the registered limit
/// and is a contract defect, not a publish that skips the limit.
#[tokio::test]
async fn a_publish_with_no_cluster_settings_row_is_a_contract_defect() {
    let attempt = started_attempt("pub-no-settings", plain_codec()).await;
    attempt.declare_value("progress").await;
    sql::query("DELETE FROM perennial.perennial_cluster_settings")
        .execute(&attempt.fixture.pool)
        .await
        .expect("remove the cluster settings row");
    let defect = raised_defect(attempt.handle().run(publish(&attempt, "progress", b"1"))).await;
    assert_eq!(
        defect.cause,
        DefectCause::ContractBroken {
            what: ContractDefect::HistoryReadContract
        }
    );
}

#[tokio::test]
async fn a_lost_reply_is_recorded_and_the_publish_answers_success_and_the_same_call_again_sets_the_value(
) {
    let attempt = started_attempt("pub-lost-reply", plain_codec()).await;
    let value_name_id = attempt.declare_value("progress").await;
    let hooks = Arc::new(LostReplies::default());
    hooks.arm(CallName::Publish);
    let handle = attempt.handle_with(&hooks);
    handle
        .run(publish(&attempt, "progress", b"7"))
        .await
        .expect("a lost reply of a progress write answers success");
    handle
        .run(publish(&attempt, "progress", b"7"))
        .await
        .expect("the same call again");
    assert_eq!(stored_value(&attempt, value_name_id).await.0, b"7".to_vec());
}

#[tokio::test]
async fn an_inline_step_that_publishes_raises_the_inline_step_defect() {
    let attempt = started_attempt("pub-inline", plain_codec()).await;
    attempt.declare_value("progress").await;
    let handle = attempt.inline_step_handle();
    let defect = raised_defect(handle.run(publish(&attempt, "progress", b"1"))).await;
    assert_eq!(defect.cause, DefectCause::AttemptPublishInInlineStep);
}

#[tokio::test]
async fn the_app_cannot_publish_because_no_attempt_makes_the_call() {
    let attempt = started_attempt("pub-app", plain_codec()).await;
    attempt.declare_value("progress").await;
    let handle = attempt.app_handle();
    let defect = raised_defect(handle.run(publish(&attempt, "progress", b"1"))).await;
    assert_eq!(
        defect.cause,
        DefectCause::ContractBroken {
            what: ContractDefect::AttemptCallOutsideAttempt
        }
    );
}
