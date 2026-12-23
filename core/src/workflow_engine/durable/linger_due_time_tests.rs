//! Tests of the next due time that a lingering wake-up reads: the earliest
//! of the `until` bound of its wait, the deadline of the run and its end
//! window. A linger commits nothing, so one wake-up runs its body again for
//! each case, as the host does after a wake.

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

use uuid::Uuid;

use super::tests::DurableFixture;
use super::waits::{WaitMember, WaitUntil};
use super::*;
use crate::broker::claims::{has_due_unclaimed_wake_up, WakeUpClaimRouteInput};
use crate::broker::core_rows::StatementLog;
use crate::broker::registries::ExecutionMode;
use crate::workflow_engine::graph_runtime::GraphTimerTarget;
use crate::workflow_engine::wake_up::BegunWakeUp;

/// The most time between the write of a due time and the statement that
/// reads it. It is far below the distance between two due times of a case,
/// so it never hides which of them the statement gave.
const READ_DELAY: Duration = Duration::from_secs(60);

/// The body of the tests: one queued step, which is open and in flight, and
/// a wait for it with the bound `until`.
async fn wait_for_a_step(
    ctx: &mut DurableContext,
    until: WaitUntil,
) -> Result<DurableBodyResult, DurableBodyError> {
    let step = ctx
        .start_task(DurableTaskRequest::new("work.echo", b"1".to_vec()))
        .await?;
    let _answer = ctx.wait_all(&[WaitMember::Step(step)], &[], until).await?;
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

/// Runs the body of `begun` up to its linger, and returns the next due time
/// that the linger statement read.
async fn next_due_of_linger(fx: &DurableFixture, begun: &BegunWakeUp, until: WaitUntil) -> NextDue {
    let options = DurableRunOptions {
        linger: LingerWindow::open_for(READ_DELAY),
        ..DurableRunOptions::for_test_url(fx.db.url())
    };
    let report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        begun,
        &options,
        move |ctx| Box::pin(wait_for_a_step(ctx, until)),
    )
    .await
    .expect("the body runs up to its wait");
    let DurableTurnOutcome::Lingering {
        wait: LingerWait::AwaitedInFlight { next_due },
        ..
    } = report.outcome
    else {
        panic!("the wake-up did not linger: {:?}", report.outcome);
    };
    next_due
}

/// Sets the deadline and the end window of `run`, in seconds from now;
/// `None` clears one.
async fn set_run_timers(
    fx: &DurableFixture,
    run: Uuid,
    deadline: Option<f64>,
    end_window: Option<f64>,
) {
    let changed = fx
        .db
        .client()
        .execute(
            "UPDATE horsies.horsies_workflow_runs \
             SET deadline = horsies.horsies_now() + $2::float8 * interval '1 second', \
                 end_window_ends_at = horsies.horsies_now() + $3::float8 * interval '1 second' \
             WHERE id = $1",
            &[&run, &deadline, &end_window],
        )
        .await
        .expect("set the timers of the run");
    assert_eq!(changed, 1, "the run has one row");
}

/// Each of the three times is the next due time when it is the earliest.
#[tokio::test]
async fn a_linger_reads_the_earliest_of_the_wait_bound_the_deadline_and_the_end_window() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let wait_bound = Duration::from_secs(3_600);
    let until = WaitUntil::Bound(GraphTimerTarget::after_duration(wait_bound));
    // The deadline and the end window in seconds, and the earliest time.
    for (deadline, end_window, earliest) in [
        (None, None, wait_bound),
        (Some(1_800.0), None, Duration::from_secs(1_800)),
        (Some(1_800.0), Some(900.0), Duration::from_secs(900)),
        (Some(7_200.0), Some(7_200.0), wait_bound),
    ] {
        set_run_timers(&fx, run, deadline, end_window).await;
        let next_due = next_due_of_linger(&fx, &begun, until).await;
        assert!(
            matches!(next_due, NextDue::DueIn(left) if left <= earliest && left + READ_DELAY > earliest),
            "deadline {deadline:?}, end window {end_window:?}: {next_due:?}, not {earliest:?}"
        );
    }
}

/// A wait with no bound, in a run with no deadline and no end window, has no
/// due time.
#[tokio::test]
async fn a_linger_of_a_run_with_no_bound_and_no_timer_reads_no_due_time() {
    let fx = DurableFixture::new().await;
    let _run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let next_due = next_due_of_linger(&fx, &begun, WaitUntil::NoTimeBound).await;
    assert_eq!(next_due, NextDue::NoDueTime);
}

/// Runs a child run and waits for it.
async fn wait_for_a_child(ctx: &mut DurableContext) -> Result<DurableBodyResult, DurableBodyError> {
    let child = DurableChildRequest::new("dur.child", b"1".to_vec());
    let _outcome = ctx.run_child(child).await?;
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

/// A wake-up lingers for a child run whose wake-up is due, and suspends for one that
/// is due only later: its end cannot come within the linger time.
#[tokio::test]
async fn a_wake_up_lingers_only_for_a_child_run_that_can_run_now() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let turn = || async {
        let options = DurableRunOptions {
            linger: LingerWindow::open_for(READ_DELAY),
            ..DurableRunOptions::for_test_url(fx.db.url())
        };
        let pool = Arc::clone(&fx.pool);
        run_durable_wake_up(pool, StatementLog::Off, &begun, &options, |ctx| {
            Box::pin(wait_for_a_child(ctx))
        })
        .await
        .expect("the body runs up to its wait")
        .outcome
    };
    let now = turn().await;
    assert!(
        matches!(now, DurableTurnOutcome::Lingering { .. }),
        "{now:?}"
    );
    let moved = fx
        .db
        .client()
        .execute(
            "UPDATE horsies.horsies_wake_up_queue SET due_at = due_at + interval '1 hour' \
             WHERE workflow_run_id <> $1",
            &[&run],
        )
        .await
        .expect("move the child run to a later time");
    assert_eq!(moved, 1, "the child run has one entry");
    let later = turn().await;
    assert!(
        matches!(later, DurableTurnOutcome::Suspend { .. }),
        "{later:?}"
    );
}

/// The check that asks a lingering wake-up for its seat: a waiting due run counts,
/// a run that the worker holds and a claimed run do not.
#[tokio::test]
async fn a_due_run_is_unclaimed_until_a_worker_holds_or_claims_it() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let routes = [WakeUpClaimRouteInput {
        route_id: fx.parent_route_id,
        workflow_version_id: fx.parent_vid,
        queue_id: fx.queue_id,
        queue_priority: 50,
        execution_mode: ExecutionMode::Isolated,
    }];
    let is_due = |held: Vec<Uuid>| {
        let (pool, routes) = (Arc::clone(&fx.pool), &routes);
        async move {
            has_due_unclaimed_wake_up(&pool, StatementLog::Off, routes, &held)
                .await
                .expect("the due check")
        }
    };
    assert!(is_due(Vec::new()).await);
    assert!(!is_due(vec![run]).await, "the claim skips a held run");
    let _begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    assert!(!is_due(Vec::new()).await, "a claimed run is not unclaimed");
}
