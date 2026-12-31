//! Tests of the start of many queued steps in one call ([`DurableContext::start_tasks`])
//! on PostgreSQL: it writes the rows of a loop of single starts with a fixed number of
//! statements, and a batch and a loop replay each other.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use perennial_core_store::test_support::step_values::step_values;
use std::sync::Arc;
use std::time::Duration;

use chrono::{TimeDelta, Utc};
use uuid::Uuid;

use super::host_contract_tests::journal;
use super::tests::DurableFixture;
use super::waits::{WaitMember, WaitUntil};
use super::{
    run_durable_wake_up, DurableBodyError, DurableBodyResult, DurableContext, DurableHandle,
    DurableRunOptions, DurableTaskBatch, DurableTaskBatchItem, DurableTaskRequest,
    DurableTurnOutcome,
};
use crate::durable_test_support::graph_harness::DurableBodyFuture;
use perennial_core_model::catalog::QuarantineReason;
use perennial_core_model::core::crash_points::{run_with_plan, CrashPlan, CrashPoint, CrashUnwind};
use perennial_core_model::core::declarations::{EndHookDeadline, HookTargetSpec};
use perennial_core_model::core::task::DeadlineScope;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::history::enqueue::TaskSendDeadline;
use perennial_core_store::workflow_engine::unbegun_wake_up::BegunWakeUp;

const TASK: &str = "work.echo";
/// One byte above the stored value limit of the fixture.
const ABOVE_THE_STORED_LIMIT: usize = 8_388_609;
/// A segment with room for every step of a counted run.
pub(super) const WIDE_SEGMENT: i32 = 3_000;

pub(super) fn item(input: &[u8]) -> DurableTaskBatchItem {
    DurableTaskBatchItem {
        plain_input: input.to_vec().into(),
        priority_override: None,
        limit_key_json: None,
        end_hooks: Vec::new(),
        deadline: None,
    }
}

pub(super) fn batch(items: Vec<DurableTaskBatchItem>, items_after: usize) -> DurableTaskBatch {
    DurableTaskBatch {
        task_name: TASK.to_owned(),
        items,
        items_after,
        candidates:
            perennial_core_store::workflow_engine::call_candidates::CallCandidates::NotDeclared,
    }
}

/// `count` items with the inputs 0, 1, 2 and so on.
pub(super) fn numbered(count: usize) -> Vec<DurableTaskBatchItem> {
    (0..count)
        .map(|number| item(number.to_string().as_bytes()))
        .collect()
}

/// How a body starts its list of steps.
#[derive(Debug, Clone, Copy)]
enum Form {
    OneCall,
    Loop,
}

impl Form {
    async fn start(
        self,
        ctx: &mut DurableContext,
        items: Vec<DurableTaskBatchItem>,
    ) -> Result<Vec<DurableHandle>, DurableBodyError> {
        match self {
            Self::OneCall => ctx.start_tasks(batch(items, 0)).await,
            Self::Loop => {
                let mut handles = Vec::with_capacity(items.len());
                for item in items {
                    let request = DurableTaskRequest {
                        priority_override: item.priority_override,
                        limit_key_json: item.limit_key_json,
                        end_hooks: item.end_hooks,
                        deadline: item.deadline,
                        ..DurableTaskRequest::new(TASK, item.plain_input)
                    };
                    handles.push(ctx.start_task(request).await?);
                }
                Ok(handles)
            }
        }
    }
}

pub(super) async fn turn<F>(
    fx: &DurableFixture,
    begun: &BegunWakeUp,
    max_steps_per_segment: i32,
    body: F,
) -> DurableTurnOutcome
where
    F: for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> + Send,
{
    let options = DurableRunOptions {
        max_steps_per_segment,
        ..DurableRunOptions::for_test_url(fx.db.url())
    };
    run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        begun,
        &options,
        body,
    )
    .await
    .expect("the turn runs")
    .outcome
}

/// Claims the due run and gives it one turn: it starts `items` in the form `form`, and
/// then waits for each step in order.
async fn starts_and_waits(
    fx: &DurableFixture,
    form: Form,
    items: Vec<DurableTaskBatchItem>,
) -> DurableTurnOutcome {
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    turn(fx, &begun, WIDE_SEGMENT, move |ctx| {
        Box::pin(async move {
            for handle in form.start(ctx, items).await? {
                let _ended = ctx.await_step(handle)?;
            }
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    })
    .await
}

/// Items that differ in each member that an item can have. One has a deadline that
/// passed, and the last one an input above the stored value limit.
fn items_with_every_member() -> Vec<DurableTaskBatchItem> {
    let hook = HookTargetSpec::Task {
        task_name: "work.retry".to_owned(),
        deadline: EndHookDeadline::NoDeadline,
    };
    vec![
        item(b"1"),
        DurableTaskBatchItem {
            priority_override: Some(7),
            ..item(b"2")
        },
        DurableTaskBatchItem {
            end_hooks: vec![hook.clone(), hook.clone()],
            ..item(b"3")
        },
        DurableTaskBatchItem {
            deadline: Some(TaskSendDeadline::AfterDue {
                duration: Duration::from_secs(30),
                scope: DeadlineScope::BeforeEveryAttempt,
            }),
            ..item(b"4")
        },
        DurableTaskBatchItem {
            deadline: Some(TaskSendDeadline::At {
                instant: Utc::now() - TimeDelta::hours(1),
                scope: DeadlineScope::BeforeFirstAttempt,
            }),
            end_hooks: vec![hook.clone()],
            ..item(b"5")
        },
        DurableTaskBatchItem {
            end_hooks: vec![hook],
            ..item(&vec![b'6'; ABOVE_THE_STORED_LIMIT])
        },
    ]
}

/// The rows that the starts of `run` left, as text. Ids and times are left out; the
/// relations between them are in it. The input of a hook run holds the id of the run and
/// the time of the end, so only its length is in it.
async fn rows_of(fx: &DurableFixture, run: Uuid) -> String {
    fx.db
        .client()
        .query_one(
            concat!(
                "SELECT jsonb_pretty(jsonb_build_object( \
                'steps', (SELECT jsonb_agg( \
                        to_jsonb(s) - '{workflow_run_id,task_run_id,started_at,ended_at,recorded_at,span_id,wake_up_span_id}'::text[] \
                        || jsonb_build_object( \
                            'has_run', s.task_run_id IS NOT NULL, \
                            'recorded_at_start', s.recorded_at = s.started_at, \
                            'ended_at_start', s.ended_at = s.started_at, \
                            'own_span', s.span_id = perennial.perennial_step_span_id(s.workflow_run_id, s.step_seq), \
                            'in_wake_up', s.wake_up_span_id IS NOT NULL) \
                        ORDER BY s.step_seq) \
                    FROM perennial.perennial_workflow_run_steps s WHERE s.workflow_run_id = w.id), \
                'task_runs', (SELECT jsonb_agg( \
                        to_jsonb(t) - '{id,workflow_run_id,trace_id,trace_carrier,sent_at,due_at,deadline}'::text[] \
                        || jsonb_build_object( \
                            'input', CASE WHEN t.hook_index IS NULL THEN t.input::text \
                                          ELSE octet_length(t.input)::text END, \
                            'trace_of_run', t.trace_id = w.run_trace_id, \
                            'carrier', t.trace_carrier = perennial.perennial_span_carrier( \
                                w.run_trace_id, perennial.perennial_step_span_id(w.id, t.step_seq)), \
                            'due_after', t.due_at - t.sent_at, \
                            'deadline_after', t.deadline - t.sent_at) \
                        ORDER BY t.step_seq) \
                    FROM perennial.perennial_task_runs t WHERE t.workflow_run_id = w.id), \
                'entries', (SELECT jsonb_agg( \
                        to_jsonb(q) - '{task_run_id,workflow_run_id,due_at,deadline}'::text[] \
                        || jsonb_build_object( \
                            'due_as_run', q.due_at = t.due_at, \
                            'step_as_run', q.step_seq IS NOT DISTINCT FROM \
                                CASE WHEN t.origin = 4 THEN t.step_seq END, \
                            'deadline_as_run', q.deadline IS NOT DISTINCT FROM t.deadline) \
                        ORDER BY t.step_seq) \
                    FROM perennial.perennial_attempt_queue q \
                    JOIN perennial.perennial_task_runs t ON t.id = q.task_run_id \
                    WHERE t.workflow_run_id = w.id), \
                'outcomes', (SELECT jsonb_agg( \
                        to_jsonb(o) - '{workflow_run_id}'::text[] ORDER BY o.step_seq) FROM ",
                step_values!(),
                " o WHERE o.workflow_run_id = w.id), \
                'counters', jsonb_build_array(w.open_steps, w.failed_steps, w.next_ended_rank))) \
             FROM perennial.perennial_workflow_runs w WHERE w.id = $1"
            ),
            &[&run],
        )
        .await
        .expect("read the rows")
        .get(0)
}

/// The feed events and the hook runs that the database holds.
async fn events_and_hook_runs(fx: &DurableFixture) -> (i64, i64) {
    let row = fx
        .db
        .client()
        .query_one(
            "SELECT (SELECT coalesce(sum(event_count), 0)::int8 FROM perennial.perennial_feed_pending), \
                    (SELECT count(*) FROM perennial.perennial_task_runs WHERE hook_index IS NOT NULL)",
            &[],
        )
        .await
        .expect("count the events");
    (row.get(0), row.get(1))
}

#[tokio::test]
async fn a_batch_writes_the_rows_of_a_loop_of_single_starts() {
    let fx = DurableFixture::new().await;
    let items = items_with_every_member();
    let mut rows = Vec::new();
    let mut written = Vec::new();
    for form in [Form::Loop, Form::OneCall] {
        let (events, hook_runs) = events_and_hook_runs(&fx).await;
        let run = fx.start_parent(b"{}").await;
        let outcome = starts_and_waits(&fx, form, items.clone()).await;
        assert!(
            matches!(outcome, DurableTurnOutcome::Suspend { .. }),
            "{form:?}: {outcome:?}"
        );
        let (events_after, hook_runs_after) = events_and_hook_runs(&fx).await;
        written.push((events_after - events, hook_runs_after - hook_runs));
        rows.push(rows_of(&fx, run).await);
    }
    assert_eq!(rows[0], rows[1], "the rows of the loop and of the batch");
    assert!(rows[0].contains(r#""step_as_run": true"#), "{}", rows[0]);
    assert!(!rows[0].contains(r#""step_as_run": false"#), "{}", rows[0]);
    assert_eq!(written[0], written[1], "the feed events and the hook runs");
    assert_eq!(
        written[0].1, 2,
        "the passed deadline and the refused input each started their hook"
    );
}

#[tokio::test]
async fn a_batch_and_a_loop_replay_each_other() {
    for (first, then) in [(Form::OneCall, Form::Loop), (Form::Loop, Form::OneCall)] {
        let fx = DurableFixture::new().await;
        let run = fx.start_parent(b"{}").await;
        let started = starts_and_waits(&fx, first, numbered(3)).await;
        assert!(
            matches!(started, DurableTurnOutcome::Suspend { .. }),
            "{first:?}: {started:?}"
        );
        for _step in 0..3 {
            let _ended = fx.complete_one_queued_task(b"1").await;
        }
        let ended = starts_and_waits(&fx, then, numbered(3)).await;
        assert!(
            matches!(ended, DurableTurnOutcome::Completed { .. }),
            "{first:?}, then {then:?}: {ended:?}"
        );
        assert_eq!(journal(&fx, run).await.len(), 3);
    }
}

#[tokio::test]
async fn a_longer_list_starts_its_new_items_and_a_changed_item_quarantines_the_run() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let _started = starts_and_waits(&fx, Form::OneCall, numbered(2)).await;
    for _step in 0..2 {
        let _ended = fx.complete_one_queued_task(b"1").await;
    }
    let longer = starts_and_waits(&fx, Form::OneCall, numbered(4)).await;
    assert!(
        matches!(longer, DurableTurnOutcome::Suspend { .. }),
        "{longer:?}"
    );
    assert_eq!(journal(&fx, run).await.len(), 4, "two steps are new");
    for _step in 0..2 {
        let _ended = fx.complete_one_queued_task(b"1").await;
    }
    let mut changed = numbered(4);
    changed[2] = item(b"\"another\"");
    let refused = starts_and_waits(&fx, Form::OneCall, changed).await;
    assert!(
        matches!(refused, DurableTurnOutcome::Quarantined { .. }),
        "{refused:?}"
    );
    assert_eq!(journal(&fx, run).await.len(), 4);
}

#[tokio::test]
async fn a_list_that_the_segment_has_no_room_for_writes_nothing() {
    for (items_after, steps_written) in [(2, 3), (3, 0)] {
        let fx = DurableFixture::new().await;
        let run = fx.start_parent(b"{}").await;
        let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
        let outcome = turn(&fx, &begun, 5, move |ctx| {
            Box::pin(async move {
                let _steps = ctx.start_tasks(batch(numbered(3), items_after)).await?;
                Ok(DurableBodyResult::Yield)
            })
        })
        .await;
        let is_full = matches!(
            outcome,
            DurableTurnOutcome::Quarantined {
                reason: QuarantineReason::SegmentFull,
                ..
            }
        );
        assert_eq!(is_full, steps_written == 0, "{items_after}: {outcome:?}");
        assert_eq!(journal(&fx, run).await.len(), steps_written);
    }
}

/// The turn of a body that starts a list of four items in two calls, and waits for the
/// first step.
async fn starts_a_list_in_two_calls(
    fx: &DurableFixture,
    begun: &BegunWakeUp,
) -> DurableTurnOutcome {
    turn(fx, begun, WIDE_SEGMENT, |ctx| {
        Box::pin(async move {
            let mut items = numbered(4);
            let later = items.split_off(2);
            let steps = ctx.start_tasks(batch(items, 2)).await?;
            let _later = ctx.start_tasks(batch(later, 0)).await?;
            let _ended = ctx.await_step(steps[0])?;
            Ok(DurableBodyResult::Yield)
        })
    })
    .await
}

#[tokio::test]
async fn a_crash_between_two_groups_keeps_the_first_and_the_replay_starts_the_rest() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let plan = CrashPlan::new();
    plan.arm(CrashPoint::AfterFrontierCommit);
    let died = run_with_plan(plan.clone(), starts_a_list_in_two_calls(&fx, &begun)).await;
    assert_eq!(
        died,
        Err(CrashUnwind {
            point: CrashPoint::AfterFrontierCommit
        }),
        "the process died"
    );
    assert!(plan.not_met().is_empty(), "the crash point was met");
    assert_eq!(journal(&fx, run).await.len(), 2, "the first group is kept");

    let outcome = starts_a_list_in_two_calls(&fx, &begun).await;
    assert!(
        matches!(outcome, DurableTurnOutcome::Suspend { .. }),
        "{outcome:?}"
    );
    let steps = journal(&fx, run).await;
    let numbers: Vec<i32> = steps.iter().map(|(step_seq, _, _)| *step_seq).collect();
    assert_eq!(numbers, [1, 2, 3, 4], "each item has one step");
}

/// The body of a run that starts a list of `count` items in calls of 1,000, and waits for
/// all of them.
async fn starts_and_waits_for_all(
    ctx: &mut DurableContext,
    count: usize,
) -> Result<DurableBodyResult, DurableBodyError> {
    let mut left = numbered(count);
    let mut members = Vec::with_capacity(count);
    while !left.is_empty() {
        let later = left.split_off(left.len().min(1_000));
        let steps = ctx.start_tasks(batch(left, later.len())).await?;
        members.extend(steps.into_iter().map(WaitMember::Step));
        left = later;
    }
    let _ended = ctx.wait_all(&members, &[], WaitUntil::NoTimeBound).await?;
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

/// The wait is a step too, so a segment of 10,000 steps has room for a list of 9,999 with
/// its wait. After a list of 10,000 the wait has no room.
#[tokio::test]
async fn the_widest_segment_holds_a_list_of_9_999_steps_with_its_wait() {
    for (count, has_room) in [(9_999, true), (10_000, false)] {
        let fx = DurableFixture::new().await;
        let run = fx.start_parent(b"{}").await;
        let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
        let outcome = turn(&fx, &begun, 10_000, move |ctx| {
            Box::pin(starts_and_waits_for_all(ctx, count))
        })
        .await;
        let suspends = matches!(outcome, DurableTurnOutcome::Suspend { .. });
        let is_full = matches!(
            outcome,
            DurableTurnOutcome::Quarantined {
                reason: QuarantineReason::SegmentFull,
                ..
            }
        );
        assert_eq!((suspends, is_full), (has_room, !has_room), "{outcome:?}");
        assert_eq!(journal(&fx, run).await.len(), 10_000, "{count} items");
    }
}
