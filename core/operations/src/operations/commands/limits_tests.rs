//! Tests of the run limit operations.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use super::limits::*;
use super::test_kit::{
    app_on, refusal_of, repeat_failure, run_first, run_repeat, run_under, seam_of,
    sweep_operator_commands, LostReplyHooks,
};
use super::types::{CommandEffect, CommandId, MaxOpen, OperatorReason};
use crate::operations::{CallName, CoreOperation};
use perennial_core_model::catalog::{DeployCode, InvalidCallCode};
use perennial_core_model::core::declarations::RunLimitWhenFull;
use perennial_core_model::refusal::{
    CallField, Failure, RefusalCode, RefusalKind, RegisteredName, RunsToReconcile,
};
use perennial_core_store::broker::ops::limits::{LimitKeyFilter, LimitKeyValue, LimitRunsRequest};
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

fn limit(name: &str) -> RegisteredName {
    RegisteredName::new(name.to_owned()).expect("a limit name")
}

fn set(name: &str, bound: u32) -> SetMaxOpen {
    SetMaxOpen {
        limit: limit(name),
        max_open: MaxOpen::new(bound).expect("a bound"),
        command_id: CommandId::mint().expect("an id"),
        reason: OperatorReason::new("a limit test".to_owned()).expect("a reason"),
    }
}

#[tokio::test]
async fn the_state_of_a_limit_is_its_live_bound_and_what_it_does_when_full() {
    let fx = TaskSendFixture::new().await;
    let on = app_on(fx.pool.url()).await;
    let state = run_first(
        &on,
        ReadLimitState {
            limit: limit("wait_whole"),
        },
    )
    .await
    .expect("the state reads");
    assert_eq!(state.max_open.get(), 2);
    assert_eq!(state.initial_max_open.get(), 2);
    assert_eq!(state.when_full, RunLimitWhenFull::Wait);
    let refuse = run_first(
        &on,
        ReadLimitState {
            limit: limit("refuse_whole"),
        },
    )
    .await
    .expect("the state reads");
    assert_eq!(refuse.when_full, RunLimitWhenFull::Refuse);
}

#[tokio::test]
async fn a_new_bound_applies_once_answers_its_repeat_and_the_same_bound_again_changes_nothing() {
    let fx = TaskSendFixture::new().await;
    let on = app_on(fx.pool.url()).await;
    let op = set("wait_whole", 5);
    let first = run_first(&on, op.clone()).await.expect("applies");
    assert_eq!(first.effect, CommandEffect::Applied);
    assert_eq!((first.max_open.get(), first.holders_above), (5, 0));
    let repeated = run_repeat(&on, op).await.expect("the repeat answers");
    assert_eq!(repeated.effect, CommandEffect::AlreadyApplied);
    assert_eq!(repeated.max_open.get(), 5);
    let same = run_first(&on, set("wait_whole", 5))
        .await
        .expect("in the state");
    assert_eq!(same.effect, CommandEffect::AlreadyInTargetState);
    let state = run_first(
        &on,
        ReadLimitState {
            limit: limit("wait_whole"),
        },
    )
    .await
    .expect("the state reads");
    assert_eq!(state.max_open.get(), 5);
    assert_eq!(
        state.initial_max_open.get(),
        2,
        "the seed of the limit does not follow its bound"
    );
}

#[tokio::test]
async fn a_limit_that_is_not_registered_is_refused_by_the_set_the_state_and_the_list() {
    let fx = TaskSendFixture::new().await;
    let on = app_on(fx.pool.url()).await;
    let expected = RefusalKind::Deploy(DeployCode::RunLimitNotRegistered);
    assert_eq!(
        refusal_of(run_first(&on, set("nowhere", 3)).await).kind,
        expected
    );
    assert_eq!(
        refusal_of(
            run_first(
                &on,
                ReadLimitState {
                    limit: limit("nowhere")
                }
            )
            .await
        )
        .kind,
        expected
    );
    let request = LimitRunsRequest::new("nowhere", LimitKeyFilter::EveryKey, None, 10, None)
        .expect("a request");
    assert_eq!(
        refusal_of(run_first(&on, ListLimitRuns { request }).await).kind,
        expected
    );
}

#[tokio::test]
async fn a_key_that_the_scope_of_the_limit_does_not_have_is_refused_with_its_own_code() {
    let fx = TaskSendFixture::new().await;
    let on = app_on(fx.pool.url()).await;
    let by_value = LimitRunsRequest::new(
        "wait_whole",
        LimitKeyFilter::InputValue(LimitKeyValue::Text("tenant".to_owned())),
        None,
        10,
        None,
    )
    .expect("a request");
    assert_eq!(
        refusal_of(run_first(&on, ListLimitRuns { request: by_value }).await).kind,
        RefusalKind::InvalidCall {
            code: InvalidCallCode::RunLimitHasNoKeyField,
            field: CallField::Key
        }
    );
    let by_run =
        LimitRunsRequest::new("wait_whole", LimitKeyFilter::CreatedByNoRun, None, 10, None)
            .expect("a request");
    assert_eq!(
        refusal_of(run_first(&on, ListLimitRuns { request: by_run }).await).kind,
        RefusalKind::InvalidCall {
            code: InvalidCallCode::RunLimitNotKeyedByCreatingRun,
            field: CallField::Key
        }
    );
}

#[tokio::test]
async fn the_runs_under_a_limit_with_no_run_are_an_empty_page() {
    let fx = TaskSendFixture::new().await;
    let on = app_on(fx.pool.url()).await;
    let request = LimitRunsRequest::new("wait_whole", LimitKeyFilter::EveryKey, None, 10, None)
        .expect("a request");
    let page = run_first(&on, ListLimitRuns { request })
        .await
        .expect("the page reads");
    assert!(page.runs.is_empty());
    assert!(page.next.is_none());
}

#[tokio::test]
async fn a_lost_reply_of_a_set_names_the_same_call_and_the_same_command_answers_the_stored_answer()
{
    let fx = TaskSendFixture::new().await;
    let on = app_on(fx.pool.url()).await;
    let op = set("wait_whole", 7);
    let hooks = Arc::new(LostReplyHooks::default());
    hooks.arm(CallName::SetMaxOpen);
    let lost = refusal_of(run_under(&on, op.clone(), &seam_of(&hooks)).await);
    assert_eq!(lost.kind, RefusalKind::OutcomeUnknownReadsTheState);
    let repaired = run_repeat(&on, op).await.expect("the repeat answers");
    assert_eq!(repaired.effect, CommandEffect::AlreadyApplied);
    assert_eq!(repaired.max_open.get(), 7);
}

#[test]
fn the_refusals_of_the_limit_operations_hold_a_lost_reply_for_the_set_only() {
    assert!(SetMaxOpen::REFUSALS.contains(&RefusalCode::OutcomeUnknownReadsTheState));
    assert!(!ReadLimitState::REFUSALS.contains(&RefusalCode::OutcomeUnknownReadsTheState));
    assert!(!ListLimitRuns::REFUSALS.contains(&RefusalCode::OutcomeUnknownReadsTheState));
    assert!(ListLimitRuns::REFUSALS.contains(&RefusalCode::RunLimitHasNoKeyField));
}

#[tokio::test]
async fn a_repeat_of_a_limit_command_whose_record_retention_swept_is_unknowable_with_no_run() {
    let fx = TaskSendFixture::new().await;
    let on = app_on(fx.pool.url()).await;
    sweep_operator_commands(fx.pool.url()).await;
    let failure = repeat_failure(&on, set("wait_whole", 5)).await;
    let Failure::Refused { kind, .. } = failure else {
        panic!("a swept record is a refusal, not a defect");
    };
    assert_eq!(
        kind,
        RefusalKind::OutcomeUnknowable {
            run_ids: RunsToReconcile::NoRunExists
        }
    );
}

#[test]
fn a_negative_count_of_holders_is_a_defect_and_never_zero_holders() {
    assert_eq!(holders_over_of(0).ok(), Some(0));
    assert_eq!(holders_over_of(9).ok(), Some(9));
    assert!(matches!(
        holders_over_of(-1),
        Err(perennial_core_model::refusal::Failure::Defect(_))
    ));
}

#[test]
fn a_count_of_holders_above_32_bits_is_a_defect_and_never_a_clamp() {
    assert_eq!(holders_above_of(7).ok(), Some(7));
    assert_eq!(holders_above_of(u64::from(u32::MAX)).ok(), Some(u32::MAX));
    assert!(matches!(
        holders_above_of(u64::from(u32::MAX) + 1),
        Err(perennial_core_model::refusal::Failure::Defect(_))
    ));
}
