//! The reads of a task run on a database.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;
use std::time::Duration;

use super::support::{
    begin_attempt, connect_app, connect_plain, refusal_of, run, send_task_run, send_task_run_with,
    ErasableCodec, NO_RUN,
};
use perennial_core_model::catalog::{RunEndKind, TaskRunStateCode};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::partition_maintenance::{
    close_eligible_ranges, drop_expired_ranges,
};
use perennial_core_store::history::commands::{CloseOptions, DropOptions};

use crate::operations::reads::*;
use perennial_core_model::core::value_codec::ValueCodec;
use perennial_core_model::refusal::{NameKind, RefusalKind, RegisteredName, TaskRunId};
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

fn named(text: &str) -> ExpectedDefinition {
    ExpectedDefinition::Named(RegisteredName::new(text.to_owned()).expect("a name"))
}

fn state_of(run: TaskRunId) -> ReadTaskState {
    ReadTaskState {
        run,
        expected: ExpectedDefinition::Any,
    }
}

#[tokio::test]
async fn a_state_read_of_a_waiting_task_run_answers_its_detail_with_the_live_state() {
    let fx = TaskSendFixture::new().await;
    let on = connect_plain(fx.pool.url()).await;
    let id = send_task_run(&fx, "plain_task").await;
    let detail = run(&on, state_of(id)).await.expect("the state");
    assert_eq!(detail.run.task_name, "plain_task");
    assert_eq!(detail.run.task_run_id, id.uuid());
    match detail.state {
        PublicTaskRunLifecycle::Live(live) => {
            assert_eq!(live.state_code, TaskRunStateCode::Waiting);
        }
        PublicTaskRunLifecycle::Ended(_) => panic!("a sent run is open"),
    }
}

#[tokio::test]
async fn a_state_read_of_an_ended_task_run_answers_its_end_record() {
    let fx = TaskSendFixture::new().await;
    let on = connect_plain(fx.pool.url()).await;
    let id = send_task_run(&fx, "plain_task").await;
    fx.end_task_run_completed(id.uuid(), fx.period_14d_class)
        .await;
    let detail = run(&on, state_of(id)).await.expect("the state");
    match detail.state {
        PublicTaskRunLifecycle::Ended(end) => assert_eq!(end.outcome, RunEndKind::Completed),
        PublicTaskRunLifecycle::Live(_) => panic!("the run ended"),
    }
}

#[tokio::test]
async fn a_state_read_of_an_id_that_no_run_has_is_run_not_found() {
    let fx = TaskSendFixture::new().await;
    let on = connect_plain(fx.pool.url()).await;
    let kind = refusal_of(&on, state_of(TaskRunId::new(NO_RUN))).await;
    assert_eq!(kind, RefusalKind::RunNotFound);
}

#[tokio::test]
async fn a_state_read_of_an_id_in_an_open_range_is_run_not_found_may_still_commit() {
    let fx = TaskSendFixture::new().await;
    let on = connect_plain(fx.pool.url()).await;
    let id = TaskRunId::new(fx.mint_id_at_db_now().await);
    let kind = refusal_of(&on, state_of(id)).await;
    assert_eq!(kind, RefusalKind::RunNotFoundMayStillCommit);
}

#[tokio::test]
async fn a_state_read_after_retention_dropped_the_range_is_run_dropped_by_retention() {
    let fx = TaskSendFixture::new().await;
    let on = connect_plain(fx.pool.url()).await;
    let id = send_task_run(&fx, "plain_task").await;
    fx.end_task_run_completed(id.uuid(), fx.period_14d_class)
        .await;
    fx.advance_clock(Duration::from_secs(2 * 86_400)).await;
    close_eligible_ranges(&fx.core, StatementLog::Off, &CloseOptions::default())
        .await
        .expect("close the ranges");
    fx.advance_clock(Duration::from_secs(16 * 86_400)).await;
    drop_expired_ranges(&fx.core, StatementLog::Off, &DropOptions::default())
        .await
        .expect("drop the ranges");
    let kind = refusal_of(&on, state_of(id)).await;
    assert_eq!(kind, RefusalKind::RunDroppedByRetention);
}

#[tokio::test]
async fn a_state_read_of_an_absent_id_born_before_the_kept_history_is_run_not_found_and_one_born_in_it_may_still_commit(
) {
    let fx = TaskSendFixture::new().await;
    let on = connect_plain(fx.pool.url()).await;
    let sent = send_task_run(&fx, "plain_task").await;
    fx.end_task_run_completed(sent.uuid(), fx.period_14d_class)
        .await;
    fx.advance_clock(Duration::from_secs(2 * 86_400)).await;
    close_eligible_ranges(&fx.core, StatementLog::Off, &CloseOptions::default())
        .await
        .expect("close the ranges");
    fx.advance_clock(Duration::from_secs(16 * 86_400)).await;
    drop_expired_ranges(&fx.core, StatementLog::Off, &DropOptions::default())
        .await
        .expect("drop the ranges");
    fx.ensure_coverage_now().await;
    let now = fx.db_now().await;
    let before_all_history = perennial_core_store::history::identity::uuid7::mint_task_id_at(
        (now - chrono::Duration::days(400)).timestamp_millis(),
    )
    .expect("an id of a time long before the history");
    let in_the_open_range = TaskRunId::new(fx.mint_id_at_db_now().await);

    assert_eq!(
        refusal_of(&on, state_of(TaskRunId::new(before_all_history))).await,
        RefusalKind::RunNotFound
    );
    assert_eq!(
        refusal_of(&on, state_of(in_the_open_range)).await,
        RefusalKind::RunNotFoundMayStillCommit
    );
}

#[tokio::test]
async fn a_state_read_of_a_run_of_another_definition_names_the_definition_found() {
    let fx = TaskSendFixture::new().await;
    let on = connect_plain(fx.pool.url()).await;
    let id = send_task_run(&fx, "plain_task").await;
    let wrong = ReadTaskState {
        run: id,
        expected: named("shared_task"),
    };
    let kind = refusal_of(&on, wrong).await;
    let RefusalKind::RunOfAnotherDefinition { found } = kind else {
        panic!("expected RunOfAnotherDefinition, got {kind:?}");
    };
    assert_eq!(found.kind, NameKind::Task);
    assert_eq!(found.name.as_str(), "plain_task");
    let right = ReadTaskState {
        run: id,
        expected: named("plain_task"),
    };
    assert!(run(&on, right).await.is_ok());
}

#[tokio::test]
async fn an_input_read_answers_the_plain_bytes_of_the_input() {
    let fx = TaskSendFixture::new().await;
    let on = connect_plain(fx.pool.url()).await;
    let id = send_task_run_with(&fx, "plain_task", b"{\"n\":7}", None).await;
    let input = ReadTaskInput {
        run: id,
        expected: ExpectedDefinition::Any,
    };
    let plain = run(&on, input).await.expect("the input");
    assert_eq!(plain.as_bytes(), b"{\"n\":7}");
}

#[tokio::test]
async fn an_input_read_of_a_value_whose_key_is_erased_is_value_erased() {
    let fx = TaskSendFixture::new().await;
    let codec = ErasableCodec::new();
    let id = send_task_run_with(&fx, "plain_task", b"{\"n\":7}", Some(codec.as_ref())).await;
    let on = connect_app(fx.pool.url(), Arc::clone(&codec) as Arc<dyn ValueCodec>).await;
    let input = || ReadTaskInput {
        run: id,
        expected: ExpectedDefinition::Any,
    };
    assert_eq!(
        run(&on, input()).await.expect("the input").as_bytes(),
        b"{\"n\":7}"
    );
    codec.erase();
    assert_eq!(refusal_of(&on, input()).await, RefusalKind::ValueErased);
}

#[tokio::test]
async fn an_input_read_of_an_unknown_run_is_run_not_found() {
    let fx = TaskSendFixture::new().await;
    let on = connect_plain(fx.pool.url()).await;
    let input = ReadTaskInput {
        run: TaskRunId::new(NO_RUN),
        expected: ExpectedDefinition::Any,
    };
    assert_eq!(refusal_of(&on, input).await, RefusalKind::RunNotFound);
}

#[tokio::test]
async fn an_attempts_read_answers_the_attempts_in_order_and_refuses_an_unknown_run() {
    let fx = TaskSendFixture::new().await;
    let on = connect_plain(fx.pool.url()).await;
    let id = send_task_run(&fx, "plain_task").await;
    begin_attempt(&fx, id).await;
    let attempts = ReadAttempts {
        run: id,
        expected: ExpectedDefinition::Any,
    };
    let read = run(&on, attempts).await.expect("the attempts");
    assert_eq!(read.task_run_id, id.uuid());
    assert_eq!(read.attempts.len(), 1);
    let unknown = ReadAttempts {
        run: TaskRunId::new(NO_RUN),
        expected: ExpectedDefinition::Any,
    };
    assert_eq!(refusal_of(&on, unknown).await, RefusalKind::RunNotFound);
}

#[tokio::test]
async fn a_published_read_names_the_value_that_a_run_published_or_has_not_yet() {
    let fx = TaskSendFixture::new().await;
    let on = connect_plain(fx.pool.url()).await;
    let id = send_task_run(&fx, "plain_task").await;
    super::task_values::register_progress(&fx).await;
    let read = || ReadTaskPublished {
        run: id,
        expected: ExpectedDefinition::Any,
        value: RegisteredName::new("progress".to_owned()).expect("a name"),
    };
    assert_eq!(
        run(&on, read()).await.expect("the read"),
        PublishedRead::NotPublishedYet
    );
    super::task_values::publish_progress(&fx, id, b"{\"pct\":50}").await;
    match run(&on, read()).await.expect("the read") {
        PublishedRead::Published(fact) => {
            assert_eq!(fact.value.as_bytes(), b"{\"pct\":50}");
            assert_eq!(fact.publish_count, 1);
        }
        PublishedRead::NotPublishedYet => panic!("the value is published"),
    }
}

#[tokio::test]
async fn a_published_read_of_a_name_the_task_does_not_declare_is_published_value_not_declared() {
    let fx = TaskSendFixture::new().await;
    let on = connect_plain(fx.pool.url()).await;
    let id = send_task_run(&fx, "plain_task").await;
    let read = ReadTaskPublished {
        run: id,
        expected: ExpectedDefinition::Any,
        value: RegisteredName::new("nothing".to_owned()).expect("a name"),
    };
    assert_eq!(
        refusal_of(&on, read).await,
        RefusalKind::InvalidCall {
            code: perennial_core_model::catalog::InvalidCallCode::PublishedValueNotDeclared,
            field: perennial_core_model::refusal::CallField::Published,
        }
    );
}
