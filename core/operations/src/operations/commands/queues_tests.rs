//! Tests of the queue operations: each refusal code, the repeat of a lost
//! pause, and the state of a queue.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use super::queues::*;
use super::test_kit::{
    app_on, refusal_of, repeat_failure, run_first, run_repeat, run_under, seam_of,
    sweep_operator_commands, LostReplyHooks,
};
use super::types::{CommandEffect, CommandId, OperatorReason};
use crate::operations::{CallName, CoreOperation};
use perennial_core_model::catalog::DeployCode;
use perennial_core_model::refusal::{
    Failure, NameKind, NamedTarget, RefusalCode, RefusalKind, RegisteredName, RunsToReconcile,
    SubjectTarget,
};
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

fn queue(name: &str) -> RegisteredName {
    RegisteredName::new(name.to_owned()).expect("a queue name")
}

fn reason() -> OperatorReason {
    OperatorReason::new("a queue test".to_owned()).expect("a reason")
}

fn pause(name: &str) -> PauseQueue {
    PauseQueue {
        queue: queue(name),
        command_id: CommandId::mint().expect("an id"),
        reason: reason(),
    }
}

fn resume(name: &str) -> ResumeQueue {
    ResumeQueue {
        queue: queue(name),
        command_id: CommandId::mint().expect("an id"),
        reason: reason(),
    }
}

#[tokio::test]
async fn a_queue_that_is_not_paused_claims_and_a_paused_queue_says_when() {
    let fx = TaskSendFixture::new().await;
    let on = app_on(fx.pool.url()).await;
    let state = run_first(
        &on,
        ReadQueueState {
            queue: queue("default"),
        },
    )
    .await
    .expect("the state reads");
    assert_eq!(state.claiming, QueueClaiming::Claiming);
    assert_eq!((state.waiting, state.claimed), (0, 0));
    let paused = run_first(&on, pause("default"))
        .await
        .expect("the pause applies");
    let state = run_first(
        &on,
        ReadQueueState {
            queue: queue("default"),
        },
    )
    .await
    .expect("the state reads");
    assert_eq!(
        state.claiming,
        QueueClaiming::Paused {
            paused_at: paused.applied_at().expect("the pause committed")
        }
    );
}

#[tokio::test]
async fn the_state_of_a_queue_counts_the_attempts_that_wait_and_the_attempts_a_worker_holds() {
    use perennial_core_store::feed::support::send_plain;
    let fx = TaskSendFixture::new().await;
    let on = app_on(fx.pool.url()).await;
    let first = send_plain(&fx, "counted-one").await;
    let _second = send_plain(&fx, "counted-two").await;
    let waiting = run_first(
        &on,
        ReadQueueState {
            queue: queue("default"),
        },
    )
    .await
    .expect("the state reads");
    assert_eq!((waiting.waiting, waiting.claimed), (2, 0));
    let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
    client
        .execute(
            "UPDATE perennial.perennial_attempt_queue \
             SET state = 3, worker_id = $2, \
                 claim_generation = nextval('perennial.perennial_claim_generation'), \
                 claimed_at = perennial.perennial_now(), begun_at = perennial.perennial_now(), \
                 lease_until = perennial.perennial_now() + interval '60 seconds', claims = 1 \
             WHERE task_run_id = $1",
            &[&first, &fx.ids.worker_id],
        )
        .await
        .expect("a worker holds the attempt");
    let held = run_first(
        &on,
        ReadQueueState {
            queue: queue("default"),
        },
    )
    .await
    .expect("the state reads");
    assert_eq!((held.waiting, held.claimed), (1, 1));
    let other = run_first(
        &on,
        ReadQueueState {
            queue: queue("secondary"),
        },
    )
    .await
    .expect("the state reads");
    assert_eq!((other.waiting, other.claimed), (0, 0));
}

#[tokio::test]
async fn a_pause_applies_once_answers_its_repeat_and_a_second_pause_changes_nothing() {
    let fx = TaskSendFixture::new().await;
    let on = app_on(fx.pool.url()).await;
    let op = pause("secondary");
    let first = run_first(&on, op.clone()).await.expect("applies");
    assert_eq!(first.effect(), CommandEffect::Applied);
    let repeated = run_repeat(&on, op).await.expect("the repeat answers");
    assert_eq!(repeated.effect(), CommandEffect::AlreadyApplied);
    assert_eq!(repeated.applied_at(), first.applied_at());
    let again = run_first(&on, pause("secondary"))
        .await
        .expect("paused already");
    assert_eq!(again.effect(), CommandEffect::AlreadyInTargetState);
    assert_eq!(again.applied_at(), None);
}

#[tokio::test]
async fn a_resume_applies_after_a_pause_and_changes_nothing_on_a_claiming_queue() {
    let fx = TaskSendFixture::new().await;
    let on = app_on(fx.pool.url()).await;
    let idle = run_first(&on, resume("capped"))
        .await
        .expect("claiming already");
    assert_eq!(idle.effect(), CommandEffect::AlreadyInTargetState);
    run_first(&on, pause("capped"))
        .await
        .expect("the pause applies");
    let op = resume("capped");
    let resumed = run_first(&on, op.clone())
        .await
        .expect("the resume applies");
    assert_eq!(resumed.effect(), CommandEffect::Applied);
    let repeated = run_repeat(&on, op).await.expect("the repeat answers");
    assert_eq!(repeated.effect(), CommandEffect::AlreadyApplied);
}

#[tokio::test]
async fn a_queue_that_is_not_registered_is_refused_by_the_state_the_pause_and_the_resume() {
    let fx = TaskSendFixture::new().await;
    let on = app_on(fx.pool.url()).await;
    let expected = RefusalKind::Deploy(DeployCode::QueueNotRegistered);
    let state = refusal_of(
        run_first(
            &on,
            ReadQueueState {
                queue: queue("nowhere"),
            },
        )
        .await,
    );
    assert_eq!(state.kind, expected);
    assert_eq!(state.subject.call, CallName::QueueState);
    assert_eq!(
        state.subject.target,
        SubjectTarget::Named(NamedTarget {
            kind: NameKind::Queue,
            name: queue("nowhere")
        })
    );
    assert_eq!(
        refusal_of(run_first(&on, pause("nowhere")).await).kind,
        expected
    );
    assert_eq!(
        refusal_of(run_first(&on, resume("nowhere")).await).kind,
        expected
    );
}

#[tokio::test]
async fn a_lost_reply_of_a_pause_names_the_same_call_and_the_same_command_answers_the_stored_answer(
) {
    let fx = TaskSendFixture::new().await;
    let on = app_on(fx.pool.url()).await;
    let op = pause("default");
    let hooks = Arc::new(LostReplyHooks::default());
    hooks.arm(CallName::PauseQueue);
    let lost = refusal_of(run_under(&on, op.clone(), &seam_of(&hooks)).await);
    assert_eq!(lost.kind, RefusalKind::OutcomeUnknownReadsTheState);
    let repaired = run_repeat(&on, op).await.expect("the repeat answers");
    assert_eq!(repaired.effect(), CommandEffect::AlreadyApplied);
}

#[test]
fn the_refusals_of_the_queue_operations_are_the_three_kinds_and_a_lost_reply_for_the_commands() {
    assert!(!ReadQueueState::REFUSALS.contains(&RefusalCode::OutcomeUnknownReadsTheState));
    assert!(PauseQueue::REFUSALS.contains(&RefusalCode::OutcomeUnknownReadsTheState));
    assert!(ResumeQueue::REFUSALS.contains(&RefusalCode::OutcomeUnknownReadsTheState));
    assert!(ReadQueueState::REFUSALS.contains(&RefusalCode::QueueNotRegistered));
}

#[tokio::test]
async fn a_repeat_of_a_queue_command_whose_record_retention_swept_is_unknowable_with_no_run() {
    let fx = TaskSendFixture::new().await;
    let on = app_on(fx.pool.url()).await;
    sweep_operator_commands(fx.pool.url()).await;
    let failure = repeat_failure(&on, pause("default")).await;
    let Failure::Refused { kind, .. } = failure else {
        panic!("a swept record is a refusal, not a defect");
    };
    assert_eq!(
        kind,
        RefusalKind::OutcomeUnknowable {
            run_ids: RunsToReconcile::NoRunExists
        }
    );
    assert!(RunsToReconcile::NoRunExists.ids().is_empty());
}
