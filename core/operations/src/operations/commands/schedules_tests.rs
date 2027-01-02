//! Tests of the schedule operations: each refusal code, the repeat of a lost
//! command, the state and the fire history of a schedule.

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

use chrono::{DateTime, Utc};
use uuid::Uuid;

use super::schedules::*;
use super::test_kit::{
    app_on, refusal_of, run_first, run_repeat, run_under, seam_of, LostReplyHooks,
};
use super::types::{AppliedByRepeat, CommandEffect, CommandId, OperatorReason};
use crate::client_calls::refusal_of::RefusalOf;
use crate::operations::{CallName, CallSite, CoreOperation, LostReplyRepair, StatementAccess};
use perennial_core_model::catalog::{DeployCode, InvalidCallCode, RetryCondition, TransientCode};
use perennial_core_model::core::config::{IntervalSchedule, SchedulePattern};
use perennial_core_model::core::declarations::CodeScheduleDeclaration;
use perennial_core_model::refusal::{
    CallField, Failure, PerennialDefect, RefusalCode, RefusalKind, RegisteredName, RunId,
};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::registries::code_schedules::declare_code_schedules;
use perennial_core_store::broker::schedules::{
    FiredRun, ScheduleError, ScheduleFiresPageRequest, ScheduleFiringState, ScheduleOwner,
    ScheduleTarget,
};
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

fn name(text: &str) -> RegisteredName {
    RegisteredName::new(text.to_owned()).expect("a schedule name")
}

fn reason() -> OperatorReason {
    OperatorReason::new("a schedule test".to_owned()).expect("a reason")
}

fn interval(seconds: u64) -> SchedulePattern {
    SchedulePattern::Interval(IntervalSchedule {
        every: Duration::from_secs(seconds),
    })
}

fn definition(fx: &TaskSendFixture, seconds: u64) -> ScheduleDefinition {
    ScheduleDefinition {
        pattern: interval(seconds),
        timezone: "UTC".to_owned(),
        target: ScheduleTarget::Task {
            task_name: "plain_task".to_owned(),
            priority: None,
            deadline_after: None,
        },
        plain_input: br#"{"k":"v"}"#.to_vec(),
        retention_class_id: fx.period_14d_class,
        catch_up: 3,
    }
}

fn create(fx: &TaskSendFixture, schedule: &str) -> CreateSchedule {
    CreateSchedule {
        name: name(schedule),
        definition: definition(fx, 3_600),
        command_id: CommandId::mint().expect("an id"),
        reason: reason(),
    }
}

/// The schedule that a create made.
fn made(answer: ScheduleCreateAnswer) -> ScheduleCreated {
    let ScheduleCreateAnswer::Created(created) = answer else {
        panic!("expected a schedule that this create made, met {answer:?}")
    };
    created
}

fn pause(schedule: &str) -> PauseSchedule {
    PauseSchedule {
        name: name(schedule),
        command_id: CommandId::mint().expect("an id"),
        reason: reason(),
    }
}

fn resume(schedule: &str) -> ResumeSchedule {
    ResumeSchedule {
        name: name(schedule),
        command_id: CommandId::mint().expect("an id"),
        reason: reason(),
    }
}

fn remove(schedule: &str) -> RemoveSchedule {
    RemoveSchedule {
        name: name(schedule),
        command_id: CommandId::mint().expect("an id"),
        reason: reason(),
    }
}

fn change(fx: &TaskSendFixture, schedule: &str) -> ChangeSchedule {
    ChangeSchedule {
        name: name(schedule),
        definition: definition(fx, 7_200),
        command_id: CommandId::mint().expect("an id"),
        reason: reason(),
    }
}

#[tokio::test]
async fn a_schedule_is_created_once_its_repeat_answers_and_its_name_is_taken_after() {
    let fx = TaskSendFixture::new().await;
    let on = app_on(fx.pool.url()).await;
    let op = create(&fx, "data.hourly");
    let first = run_first(&on, op.clone())
        .await
        .expect("the create applies");
    assert_eq!(made(first).effect, CommandEffect::Applied);
    let repeated = made(run_repeat(&on, op).await.expect("the repeat answers"));
    assert_eq!(repeated.effect, CommandEffect::AlreadyApplied);
    assert!(repeated.first_fire_at > Utc::now() - chrono::Duration::days(1));
    let mut other = create(&fx, "data.hourly");
    other.definition = definition(&fx, 7_200);
    let taken = refusal_of(run_first(&on, other).await);
    assert_eq!(taken.kind, RefusalKind::ScheduleNameTaken);
}

#[tokio::test]
async fn a_reused_command_id_is_refused_with_command_id_reused() {
    let fx = TaskSendFixture::new().await;
    let on = app_on(fx.pool.url()).await;
    let first = create(&fx, "data.first");
    let reused_id = first.command_id;
    run_first(&on, first)
        .await
        .expect("the first schedule is created");
    let mut second = create(&fx, "data.second");
    second.command_id = reused_id;
    let refused = refusal_of(run_first(&on, second).await);
    assert_eq!(refused.kind, RefusalKind::CommandIdReused);
}

#[tokio::test]
async fn the_state_of_a_schedule_follows_its_pause_and_its_resume() {
    let fx = TaskSendFixture::new().await;
    let on = app_on(fx.pool.url()).await;
    let first = run_first(&on, create(&fx, "data.state"))
        .await
        .expect("created");
    let state = run_first(
        &on,
        ReadScheduleState {
            name: name("data.state"),
        },
    )
    .await
    .expect("the state reads");
    assert_eq!(state.firing, ScheduleFiringState::Firing);
    assert_eq!(state.owner, ScheduleOwner::Data);
    assert_eq!(state.target, "plain_task");
    assert_eq!(state.next_fire_at, Some(made(first).first_fire_at));
    let paused = run_first(&on, pause("data.state")).await.expect("paused");
    assert_eq!(paused.effect(), CommandEffect::Applied);
    let state = run_first(
        &on,
        ReadScheduleState {
            name: name("data.state"),
        },
    )
    .await
    .expect("the state reads");
    assert_eq!(
        (state.firing, state.next_fire_at),
        (ScheduleFiringState::Paused, None)
    );
    let again = run_first(&on, pause("data.state"))
        .await
        .expect("paused already");
    assert_eq!(again.effect(), CommandEffect::AlreadyInTargetState);
    let resumed = run_first(&on, resume("data.state")).await.expect("resumed");
    assert_eq!(resumed.effect(), CommandEffect::Applied);
    let idle = run_first(&on, resume("data.state"))
        .await
        .expect("firing already");
    assert_eq!(idle.effect(), CommandEffect::AlreadyInTargetState);
}

#[tokio::test]
async fn a_change_applies_and_a_repeat_of_it_answers_the_stored_time() {
    let fx = TaskSendFixture::new().await;
    let on = app_on(fx.pool.url()).await;
    run_first(&on, create(&fx, "data.change"))
        .await
        .expect("created");
    let op = change(&fx, "data.change");
    let first = run_first(&on, op.clone())
        .await
        .expect("the change applies");
    assert_eq!(first.repeat, AppliedByRepeat::ThisCall);
    let repeated = run_repeat(&on, op).await.expect("the repeat answers");
    assert_eq!(repeated.repeat, AppliedByRepeat::FirstCopyFound);
    assert_eq!(repeated.applied_at, first.applied_at);
}

#[tokio::test]
async fn a_removed_schedule_refuses_every_later_command_and_read_with_schedule_was_removed() {
    let fx = TaskSendFixture::new().await;
    let on = app_on(fx.pool.url()).await;
    run_first(&on, create(&fx, "data.gone"))
        .await
        .expect("created");
    let removed = run_first(&on, remove("data.gone")).await.expect("removed");
    assert_eq!(removed.repeat, AppliedByRepeat::ThisCall);
    let gone = RefusalKind::ScheduleWasRemoved;
    assert_eq!(
        refusal_of(run_first(&on, pause("data.gone")).await).kind,
        gone
    );
    assert_eq!(
        refusal_of(run_first(&on, resume("data.gone")).await).kind,
        gone
    );
    assert_eq!(
        refusal_of(run_first(&on, change(&fx, "data.gone")).await).kind,
        gone
    );
    assert_eq!(
        refusal_of(run_first(&on, remove("data.gone")).await).kind,
        gone
    );
    assert_eq!(
        refusal_of(
            run_first(
                &on,
                ReadScheduleState {
                    name: name("data.gone")
                }
            )
            .await
        )
        .kind,
        gone
    );
}

#[tokio::test]
async fn a_schedule_that_never_existed_is_refused_as_not_registered() {
    let fx = TaskSendFixture::new().await;
    let on = app_on(fx.pool.url()).await;
    let expected = RefusalKind::Deploy(DeployCode::ScheduleNotRegistered);
    assert_eq!(
        refusal_of(run_first(&on, pause("nowhere")).await).kind,
        expected
    );
    assert_eq!(
        refusal_of(
            run_first(
                &on,
                ReadScheduleState {
                    name: name("nowhere")
                }
            )
            .await
        )
        .kind,
        expected
    );
}

#[tokio::test]
async fn a_schedule_of_the_code_refuses_a_change_and_a_remove_but_takes_a_pause() {
    let fx = TaskSendFixture::new().await;
    let on = app_on(fx.pool.url()).await;
    let input = CodeScheduleDeclaration::test_of_task("code.owned", "plain_task", interval(3_600));
    let _ids = declare_code_schedules(fx.pool.url(), fx.ids.worker_id, vec![input])
        .await
        .expect("the code schedule registers");
    assert_eq!(
        refusal_of(run_first(&on, change(&fx, "code.owned")).await).kind,
        RefusalKind::ScheduleOwnedByCode
    );
    assert_eq!(
        refusal_of(run_first(&on, remove("code.owned")).await).kind,
        RefusalKind::ScheduleOwnedByCode
    );
    let paused = run_first(&on, pause("code.owned"))
        .await
        .expect("a pause applies");
    assert_eq!(paused.effect(), CommandEffect::Applied);
}

#[tokio::test]
async fn a_fire_makes_a_run_once_its_repeat_answers_and_a_time_off_the_pattern_is_refused() {
    let fx = TaskSendFixture::new().await;
    let on = app_on(fx.pool.url()).await;
    let created = run_first(&on, create(&fx, "data.fire"))
        .await
        .expect("created");
    let op = FireSchedule {
        name: name("data.fire"),
        fire_time: perennial_core_store::broker::schedules::ScheduleFireTime::new(
            made(created).first_fire_at,
        )
        .expect("a fire time in whole microseconds"),
        command_id: CommandId::mint().expect("an id"),
        reason: reason(),
    };
    let fired = run_first(&on, op.clone()).await.expect("the fire applies");
    assert_eq!(fired.effect, CommandEffect::Applied);
    assert!(matches!(fired.run, RunId::Task(_)));
    assert_eq!(
        fired.target,
        perennial_core_store::broker::schedules::FiredRunTarget::Task {
            task_name: "plain_task".to_owned()
        }
    );
    assert!(!fired.already_fired);
    let repeated = run_repeat(&on, op.clone())
        .await
        .expect("the repeat answers");
    assert_eq!(repeated.effect, CommandEffect::AlreadyApplied);
    assert_eq!(repeated.run, fired.run);
    assert_eq!(repeated.target, fired.target);
    let other = FireSchedule {
        command_id: CommandId::mint().expect("an id"),
        ..op.clone()
    };
    let matched = run_first(&on, other).await.expect("the slot fired already");
    assert!(matched.already_fired);
    assert_eq!(matched.run, fired.run);
    assert_eq!(matched.target, fired.target);
    let off = FireSchedule {
        fire_time: perennial_core_store::broker::schedules::ScheduleFireTime::new(
            made(created).first_fire_at + chrono::Duration::seconds(1),
        )
        .expect("a fire time in whole microseconds"),
        command_id: CommandId::mint().expect("an id"),
        ..op
    };
    assert_eq!(
        refusal_of(run_first(&on, off).await).kind,
        RefusalKind::InvalidCall {
            code: InvalidCallCode::NotAFireTimeOfPattern,
            field: CallField::FireTime
        }
    );
}

#[tokio::test]
async fn the_fires_of_a_schedule_list_its_fired_run() {
    let fx = TaskSendFixture::new().await;
    let on = app_on(fx.pool.url()).await;
    let created = run_first(&on, create(&fx, "data.history"))
        .await
        .expect("created");
    let empty = run_first(
        &on,
        ListScheduleFires {
            request: ScheduleFiresPageRequest::first("data.history", 10).expect("a request"),
        },
    )
    .await
    .expect("the list reads");
    assert!(empty.entries.is_empty());
    run_first(
        &on,
        FireSchedule {
            name: name("data.history"),
            fire_time: perennial_core_store::broker::schedules::ScheduleFireTime::new(
                made(created).first_fire_at,
            )
            .expect("a fire time in whole microseconds"),
            command_id: CommandId::mint().expect("an id"),
            reason: reason(),
        },
    )
    .await
    .expect("the fire applies");
    let page = run_first(
        &on,
        ListScheduleFires {
            request: ScheduleFiresPageRequest::first("data.history", 10).expect("a request"),
        },
    )
    .await
    .expect("the list reads");
    assert_eq!(page.entries.len(), 1);
    assert_eq!(page.entries[0].fire_time, made(created).first_fire_at);
    let gone = refusal_of(
        run_first(
            &on,
            ListScheduleFires {
                request: ScheduleFiresPageRequest::first("nowhere", 10).expect("a request"),
            },
        )
        .await,
    );
    assert_eq!(
        gone.kind,
        RefusalKind::Deploy(DeployCode::ScheduleNotRegistered)
    );
}

#[tokio::test]
async fn a_lost_reply_of_a_create_names_the_same_call_and_the_same_command_answers_the_stored_answer(
) {
    let fx = TaskSendFixture::new().await;
    let on = app_on(fx.pool.url()).await;
    let op = create(&fx, "data.lost");
    let hooks = Arc::new(LostReplyHooks::default());
    hooks.arm(CallName::CreateSchedule);
    let lost = refusal_of(run_under(&on, op.clone(), &seam_of(&hooks)).await);
    assert_eq!(lost.kind, RefusalKind::OutcomeUnknownReadsTheState);
    let repaired = run_repeat(&on, op).await.expect("the repeat answers");
    assert_eq!(made(repaired).effect, CommandEffect::AlreadyApplied);
}

#[tokio::test]
async fn the_same_create_after_a_lost_reply_finds_the_schedule_of_the_first() {
    let fx = TaskSendFixture::new().await;
    let on = app_on(fx.pool.url()).await;
    let hooks = Arc::new(LostReplyHooks::default());
    hooks.arm(CallName::CreateSchedule);
    let lost = refusal_of(run_under(&on, create(&fx, "data.again"), &seam_of(&hooks)).await);
    assert_eq!(lost.retry(), RetryCondition::SameCallReadsTheState);

    let again = run_first(&on, create(&fx, "data.again"))
        .await
        .expect("the same create answers");

    let state = run_first(
        &on,
        ReadScheduleState {
            name: name("data.again"),
        },
    )
    .await
    .expect("the state reads");
    assert!(state.next_fire_at.is_some(), "{state:?}");
    assert_eq!(
        again,
        ScheduleCreateAnswer::AlreadyCreated {
            next_fire_at: state.next_fire_at
        }
    );
}

#[tokio::test]
async fn a_create_with_the_name_of_a_code_schedule_is_refused_as_taken() {
    let fx = TaskSendFixture::new().await;
    let on = app_on(fx.pool.url()).await;
    let input = CodeScheduleDeclaration::test_of_task("code.named", "plain_task", interval(3_600));
    let _ids = declare_code_schedules(fx.pool.url(), fx.ids.worker_id, vec![input])
        .await
        .expect("the code schedule registers");
    let taken = refusal_of(run_first(&on, create(&fx, "code.named")).await);
    assert_eq!(taken.kind, RefusalKind::ScheduleNameTaken);
}

fn site() -> CallSite {
    CallSite {
        call: CallName::FireSchedule,
        access: StatementAccess::Writes,
        lost_reply: LostReplyRepair::CallAgain,
    }
}

fn kind_of(failure: Failure) -> RefusalKind {
    match failure {
        Failure::Refused { kind, .. } => kind,
        Failure::Defect(PerennialDefect { cause, .. }) => {
            panic!("expected a refusal, met {cause:?}")
        }
    }
}

#[test]
fn the_refusals_that_a_fire_meets_but_a_database_state_does_not_reach_cheaply_have_their_class() {
    let fire_time = DateTime::<Utc>::UNIX_EPOCH;
    let name_text = "data.fire".to_owned();
    let existing = FiredRun::Task {
        task_run_id: Uuid::nil(),
    };
    assert!(matches!(
        kind_of(
            ScheduleError::FireTimeTakenByAnotherRun {
                name: name_text.clone(),
                fire_time,
                existing_run: existing
            }
            .failure(&site())
        ),
        RefusalKind::FireTimeTakenByAnotherRun { .. }
    ));
    assert_eq!(
        kind_of(
            ScheduleError::IdRangeClosed {
                name: name_text.clone(),
                fire_time,
                retention_class_id: 1,
            }
            .failure(&site())
        ),
        RefusalKind::IdRangeClosed
    );
    assert_eq!(
        kind_of(
            ScheduleError::IdRangeNotOpen {
                name: name_text.clone(),
                fire_time
            }
            .failure(&site())
        ),
        RefusalKind::Transient(TransientCode::IdRangeNotOpen)
    );
    let RefusalKind::RunLimitFull { limit, max_open } = kind_of(
        ScheduleError::RunLimitFull {
            name: name_text.clone(),
            fire_time,
            limit_name: "wait_whole".to_owned(),
            max_open: 4,
        }
        .failure(&site()),
    ) else {
        panic!("expected RunLimitFull")
    };
    assert_eq!((limit.as_str(), max_open), ("wait_whole", 4));
    assert_eq!(
        kind_of(
            ScheduleError::QueueNotServedForTaskMode {
                name: name_text,
                fire_time
            }
            .failure(&site())
        ),
        RefusalKind::Deploy(DeployCode::QueueNotServedForTaskMode)
    );
}

#[test]
fn the_refusals_of_the_schedule_operations_are_the_expected_sets() {
    assert!(CreateSchedule::REFUSALS.contains(&RefusalCode::ScheduleNameTaken));
    assert!(!CreateSchedule::REFUSALS.contains(&RefusalCode::ScheduleWasRemoved));
    assert!(ChangeSchedule::REFUSALS.contains(&RefusalCode::ScheduleOwnedByCode));
    assert!(RemoveSchedule::REFUSALS.contains(&RefusalCode::ScheduleOwnedByCode));
    assert!(!PauseSchedule::REFUSALS.contains(&RefusalCode::ScheduleOwnedByCode));
    assert!(FireSchedule::REFUSALS.contains(&RefusalCode::FireTimeTakenByAnotherRun));
    assert!(FireSchedule::REFUSALS.contains(&RefusalCode::RunLimitFull));
    assert!(FireSchedule::REFUSALS.contains(&RefusalCode::IdRangeClosed));
    assert!(FireSchedule::REFUSALS.contains(&RefusalCode::IdRangeNotOpen));
    assert!(!ReadScheduleState::REFUSALS.contains(&RefusalCode::OutcomeUnknownReadsTheState));
    assert!(ListScheduleFires::REFUSALS.contains(&RefusalCode::ScheduleWasRemoved));
}
