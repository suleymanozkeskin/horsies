//! The worker side of shared tasks: the route of a shared row, the capacity
//! of a worker with shared children, and the write of each end of a run
//! (`OutcomeWriter::settle`) on the 0.9.0 rows: one test per outcome of the
//! settle (completed, retried at the placement of its end, failed with its
//! code, released, refused by the fence).

use std::collections::HashMap;
use std::sync::Arc;

use super::outcome_tests::{make_claimed_task, seed_codes};
use super::scripted::timeout_ms;
use super::*;
use crate::broker::core_rows::StatementLog;
use crate::catalog::RunEndKind;
use crate::core::config::payload::PayloadPolicy;
use crate::core::task::error::TaskError;
use crate::core::task::result::TaskResult;
use crate::events::AttemptStart;
use crate::test_support::sql;
use crate::test_support::task_send_fixture::TaskSendFixture;
use crate::worker::executor::protocol::{
    CancelGraceMs, FailureDetail, IsolatedWork, ResultEnvelopeText, SharedWork,
    StoredOptionsRefusal,
};
use crate::worker::retry::read_stored_options;

// ---------------------------------------------------------------------------
// Routes
// ---------------------------------------------------------------------------

/// A `SHARED_ASYNC` row that the worker cannot run, and the refusal it gets.
struct Unusable {
    options: &'static str,
    refusal: fn(&StoredOptionsRefusal) -> bool,
}

fn unusable_shared_async_rows() -> Vec<Unusable> {
    vec![
        Unusable {
            options: r#"{"cancel_grace_ms": 700}"#,
            refusal: |refusal: &StoredOptionsRefusal| {
                matches!(refusal, StoredOptionsRefusal::TimeoutValueInvalid(reason)
                    if reason.as_str() == "stored timeout_ms is absent for execution SHARED_ASYNC")
            },
        },
        Unusable {
            options: "{not json",
            refusal: |refusal: &StoredOptionsRefusal| {
                matches!(refusal, StoredOptionsRefusal::OptionsUnreadable(_))
            },
        },
        Unusable {
            options: r#"{"timeout_ms": 5, "cancel_grace_ms": 700}"#,
            refusal: |refusal: &StoredOptionsRefusal| {
                matches!(refusal, StoredOptionsRefusal::TimeoutValueInvalid(reason)
                    if reason.as_str() == "stored timeout_ms is below 1000 ms")
            },
        },
        Unusable {
            options: r#"{"timeout_ms": 2000, "cancel_grace_ms": 1}"#,
            refusal: |refusal: &StoredOptionsRefusal| {
                matches!(refusal, StoredOptionsRefusal::CancelGraceInvalid(reason)
                    if reason.as_str() == "stored cancel_grace_ms is below 100 ms")
            },
        },
        Unusable {
            options: r#"{"timeout_ms": 2000, "cancel_grace_ms": "5"}"#,
            refusal: |refusal: &StoredOptionsRefusal| {
                matches!(refusal, StoredOptionsRefusal::CancelGraceInvalid(reason)
                    if reason.as_str() == "stored cancel_grace_ms is a JSON str, not an int")
            },
        },
        Unusable {
            options: r#"{"timeout_ms": 2000}"#,
            refusal: |refusal: &StoredOptionsRefusal| {
                matches!(refusal, StoredOptionsRefusal::CancelGraceInvalid(reason)
                    if reason.as_str() == "stored cancel_grace_ms is absent for execution SHARED_ASYNC")
            },
        },
    ]
}

/// A shared row with no usable timeout or grace, on both plans: the refusal
/// runs on a seat, never on an isolated
/// child and never back to the queue.
#[test]
fn every_unusable_shared_async_row_is_refused_on_a_seat_on_either_plan() {
    for plan in [
        ClaimPlan::for_children(1, 1, 0),
        ClaimPlan::for_children(0, 1, 0),
    ] {
        for row in unusable_shared_async_rows() {
            match dispatch_route(
                ExecutionClass::SharedAsync,
                plan,
                &read_stored_options(Some(row.options)),
            ) {
                Ok(DispatchRoute::SharedAsync(SharedWork::Refusal(refusal))) => {
                    assert!((row.refusal)(&refusal), "{}: {refusal:?}", row.options);
                }
                other => panic!(
                    "{}: expected a refusal on a seat, got {other:?}",
                    row.options
                ),
            }
        }
    }
}

/// A worker with no shared children refuses a shared row in an isolated
/// child.
#[test]
fn a_worker_with_only_isolated_children_refuses_an_unusable_shared_row_in_an_isolated_child() {
    let plan = ClaimPlan::for_children(1, 0, 0);
    for row in unusable_shared_async_rows() {
        match dispatch_route(
            ExecutionClass::SharedAsync,
            plan,
            &read_stored_options(Some(row.options)),
        ) {
            Ok(DispatchRoute::Isolated {
                work: IsolatedWork::Refusal(refusal),
                deadline: IsolatedDeadline::NoDeadline,
                cancel_stop: IsolatedCancelStop::CooperativeOnly,
            }) => assert!((row.refusal)(&refusal), "{}: {refusal:?}", row.options),
            other => panic!(
                "{}: expected a refusal in an isolated child, got {other:?}",
                row.options
            ),
        }
    }
}

/// A worker with only shared children has one budget per kind, and its
/// seats are its capacity.
#[test]
fn a_worker_with_only_shared_children_has_their_seats_as_its_capacity() {
    let shared = |service, seats| SharedSlotService { service, seats };
    for (shared_async, shared_thread, budget) in [
        (2, 0, ExecutionClass::SharedAsync),
        (0, 2, ExecutionClass::SharedThread),
    ] {
        let slots = vec![shared(SlotService::InService, 5); 2];
        let pool = PoolService {
            isolated: Vec::new(),
            shared_async: match shared_async {
                0 => Vec::new(),
                _ => slots.clone(),
            },
            shared_thread: match shared_thread {
                0 => Vec::new(),
                _ => slots,
            },
        };
        assert_eq!(pool.plan().budgets(), vec![budget]);
        assert_eq!(
            pool.capacities(),
            vec![BudgetCapacity {
                budget,
                in_service: 10
            }]
        );
        assert_eq!(pool.total_capacity(), 10);
        assert_eq!(
            ClaimPlan::for_children(0, shared_async, shared_thread).route(ExecutionClass::Isolated),
            ClaimRoute::NotServed
        );
    }
}

/// The work of a shared async run with its stored timeout and grace, as
/// the route reads it (Python `TestRoute::test_a_row_of_the_shared_async_budget_runs_on_a_seat`
/// with the grace of `SHARED_OPTIONS`).
#[test]
fn a_shared_async_row_runs_on_a_seat_with_its_stored_grace() {
    assert_eq!(
        dispatch_route(
            ExecutionClass::SharedAsync,
            ClaimPlan::for_children(1, 1, 0),
            &read_stored_options(Some(r#"{"timeout_ms": 2000, "cancel_grace_ms": 700}"#)),
        ),
        Ok(DispatchRoute::SharedAsync(SharedWork::AsyncTask {
            timeout_ms: timeout_ms(2_000),
            cancel_grace_ms: CancelGraceMs::new(700).unwrap(),
        }))
    );
}

/// A row of the thread budget runs on a thread seat; one with no usable
/// timeout is refused on a seat; a worker with no thread children runs it
/// isolated; thread children alone do not serve an isolated row.
#[test]
fn a_shared_thread_row_runs_on_a_thread_seat_or_is_refused_there() {
    let with_threads = ClaimPlan::for_children(1, 0, 1);
    let timed = read_stored_options(Some(r#"{"timeout_ms": 2000}"#));
    assert_eq!(
        dispatch_route(ExecutionClass::SharedThread, with_threads, &timed),
        Ok(DispatchRoute::SharedThread(SharedWork::ThreadTask {
            timeout_ms: timeout_ms(2_000),
        }))
    );
    for plan in [with_threads, ClaimPlan::for_children(0, 0, 1)] {
        match dispatch_route(
            ExecutionClass::SharedThread,
            plan,
            &read_stored_options(Some("{}")),
        ) {
            Ok(DispatchRoute::SharedThread(SharedWork::Refusal(
                StoredOptionsRefusal::TimeoutValueInvalid(reason),
            ))) => assert_eq!(
                reason.as_str(),
                "stored timeout_ms is absent for execution SHARED_THREAD"
            ),
            other => panic!("expected a refusal on a thread seat, got {other:?}"),
        }
    }
    assert_eq!(
        dispatch_route(
            ExecutionClass::SharedThread,
            ClaimPlan::for_children(1, 0, 0),
            &timed
        ),
        Ok(DispatchRoute::Isolated {
            work: IsolatedWork::Run,
            deadline: IsolatedDeadline::After(timeout_ms(2_000)),
            cancel_stop: IsolatedCancelStop::CooperativeOnly,
        })
    );
    assert_eq!(
        dispatch_route(
            ExecutionClass::Isolated,
            ClaimPlan::for_children(0, 0, 1),
            &timed
        ),
        Err(UnservedClass {
            class: ExecutionClass::Isolated
        })
    );
}

/// The bound is in the type of the timeout, so a run cannot carry one out
/// of bounds.
#[test]
fn a_seat_timeout_out_of_its_bounds_cannot_be_built() {
    assert!(crate::worker::executor::protocol::TaskTimeoutMs::new(999).is_none());
    assert!(crate::worker::executor::protocol::TaskTimeoutMs::new(1_000).is_some());
    assert!(
        crate::worker::executor::protocol::TaskTimeoutMs::new(u64::from(u32::MAX) + 1).is_none()
    );
}

// ---------------------------------------------------------------------------
// The write of each end
// ---------------------------------------------------------------------------

/// The `ISOLATED` route of the `default` queue of the fixture.
async fn isolated_route(fx: &TaskSendFixture) -> i32 {
    sql::query_scalar(
        "SELECT route_id FROM horsies_claim_routes WHERE queue_id = $1 AND execution_mode = 1",
    )
    .bind(fx.ids.queues["default"])
    .fetch_one(&fx.pool)
    .await
    .expect("the default queue has an isolated route")
}

/// The outcome writer of the fixture's worker, with the isolated route of
/// the `default` queue for a retry placed in an isolated child.
async fn writer(fx: &TaskSendFixture) -> OutcomeWriter {
    let mut routes = HashMap::new();
    routes.insert("default".to_owned(), isolated_route(fx).await);
    OutcomeWriter::new(
        Arc::new(crate::broker::pools::session_core_pool_for_test_url(
            fx.pool.url(),
            4,
        )),
        StatementLog::Off,
        fx.ids.worker_id,
        PayloadPolicy::default(),
        None,
        crate::worker::held_ends::test_held_ends(),
    )
    .with_codec_and_routes(None, routes)
}

/// The outcome and the error code of the end row of a task run.
async fn end_row(fx: &TaskSendFixture, task_id: uuid::Uuid) -> (i16, Option<String>) {
    sql::query_as(
        "SELECT e.outcome, c.code FROM horsies_task_run_ends e \
         LEFT JOIN horsies_error_codes c ON c.error_code_id = e.error_code_id \
         WHERE e.task_run_id = $1",
    )
    .bind(task_id)
    .fetch_one(&fx.pool)
    .await
    .expect("the task run has its end row")
}

/// The queue entry of a task run: state, attempt and route.
async fn queue_entry(fx: &TaskSendFixture, task_id: uuid::Uuid) -> Option<(i16, i16, i32)> {
    sql::query_as(
        "SELECT state, attempt, route_id FROM horsies_attempt_queue WHERE task_run_id = $1",
    )
    .bind(task_id)
    .fetch_optional(&fx.pool)
    .await
    .expect("read the queue entry")
}

/// The superseded attempts of a task run: attempt and error code.
async fn superseded(fx: &TaskSendFixture, task_id: uuid::Uuid) -> Vec<(i16, String)> {
    sql::query_as(
        "SELECT s.attempt, c.code FROM horsies_task_run_superseded_attempts s \
         JOIN horsies_error_codes c ON c.error_code_id = s.error_code_id \
         WHERE s.task_run_id = $1 ORDER BY s.attempt",
    )
    .bind(task_id)
    .fetch_all(&fx.pool)
    .await
    .expect("read the superseded attempts")
}

fn reported(envelope: ResultEnvelopeText) -> AttemptEnd {
    AttemptEnd::Result {
        envelope,
        start: AttemptStart::Reported {
            started_at: chrono::DateTime::<chrono::Utc>::UNIX_EPOCH,
        },
    }
}

/// The stored options of a task whose policy retries `code` twice.
fn retrying(code: &str) -> String {
    format!(
        r#"{{"timeout_ms": 1000, "cancel_grace_ms": 500, "retry_policy": {{
    "max_retries": 2, "intervals_seconds": [5, 5], "backoff_strategy": "fixed", "jitter": false,
    "max_delay_seconds": null, "retry_for": ["{code}"]}}}}"#
    )
}

/// What one settle of a begun row must leave.
#[derive(Debug)]
enum Left {
    /// The task run waits for attempt 2 on the isolated route, or on the
    /// route it had; attempt 1 is superseded with `code`.
    Retried { isolated: bool, code: &'static str },
    /// The task run ended with `outcome` and `code`.
    Ended {
        outcome: RunEndKind,
        code: Option<&'static str>,
    },
}

/// Seed a begun row whose policy retries `retried_code` (no retry when
/// `None`), settle `end` on it, and check what it left.
async fn settle_a_begun_run(
    fx: &TaskSendFixture,
    retried_code: Option<&str>,
    end: AttemptEnd,
    left: &Left,
) {
    let options = retried_code.map(retrying);
    let max_attempts = match retried_code {
        Some(_) => 3,
        None => 1,
    };
    let claimed = make_claimed_task(fx, 3, max_attempts, options.as_deref()).await;
    let (_, _, route_before) = queue_entry(fx, claimed.task_id)
        .await
        .expect("a begun row has its entry");

    let settled = writer(fx).await.settle(&claimed, end).await;

    match left {
        Left::Retried { isolated, code } => {
            assert!(
                matches!(
                    settled,
                    Settlement::Written(WrittenEnd::RetryScheduled { retry_count: 1, .. })
                ),
                "{left:?}: {settled:?}"
            );
            let route = match isolated {
                true => isolated_route(fx).await,
                false => route_before,
            };
            assert_eq!(
                queue_entry(fx, claimed.task_id).await,
                Some((1, 2, route)),
                "{left:?}"
            );
            assert_eq!(
                superseded(fx, claimed.task_id).await,
                vec![(1, (*code).to_owned())],
                "{left:?}"
            );
        }
        Left::Ended { outcome, code } => {
            let terminal = match outcome {
                RunEndKind::Completed => TerminalState::Completed,
                RunEndKind::Failed | RunEndKind::Cancelled | RunEndKind::DeadlinePassed => {
                    TerminalState::Failed
                }
            };
            assert_eq!(
                settled,
                Settlement::Written(WrittenEnd::Terminal(terminal)),
                "{left:?}"
            );
            assert_eq!(
                end_row(fx, claimed.task_id).await,
                (outcome.to_db_code(), code.map(str::to_owned)),
                "{left:?}"
            );
            assert_eq!(queue_entry(fx, claimed.task_id).await, None, "{left:?}");
        }
    }
}

fn loop_kill(code: LoopKillCode, retry: RetryPlacement) -> AttemptEnd {
    AttemptEnd::KilledForLoop {
        code,
        retry,
        reason: FailureDetail::cut("app.py:3 in fetch"),
    }
}

fn timed_out(retry: RetryPlacement, cancel: TimeoutCancel) -> AttemptEnd {
    AttemptEnd::TimedOut {
        timeout: timeout_ms(1_000),
        retry,
        cancel,
        seen: TimeoutSeen::AtKill,
    }
}

/// A reported result of a run completes the task run with no error code.
#[tokio::test]
async fn a_reported_result_completes_the_task_run() {
    let fx = TaskSendFixture::new().await;
    seed_codes(&fx).await;
    settle_a_begun_run(
        &fx,
        None,
        reported(super::scripted::ok_envelope(7)),
        &Left::Ended {
            outcome: RunEndKind::Completed,
            code: None,
        },
    )
    .await;
}

/// A timeout retries by the policy at the placement of its end: an isolated
/// placement moves the next attempt to the isolated route, the same class
/// keeps its route; attempt 1 records `TASK_TIMEOUT`.
#[tokio::test]
async fn a_timeout_retries_the_task_run_at_the_placement_of_its_end() {
    let fx = TaskSendFixture::new().await;
    seed_codes(&fx).await;
    for (placement, cancel, isolated) in [
        (
            RetryPlacement::Isolated,
            TimeoutCancel::Ended(CancelEnd::DroppedAfterGrace),
            true,
        ),
        (
            RetryPlacement::SameClass,
            TimeoutCancel::Ended(CancelEnd::ReturnedAfterSignal),
            false,
        ),
    ] {
        settle_a_begun_run(
            &fx,
            Some("TASK_TIMEOUT"),
            timed_out(placement, cancel),
            &Left::Retried {
                isolated,
                code: "TASK_TIMEOUT",
            },
        )
        .await;
    }
}

/// A timeout with no retry fails the task run with `TASK_TIMEOUT`.
#[tokio::test]
async fn a_timeout_with_no_retry_fails_the_task_run_with_task_timeout() {
    let fx = TaskSendFixture::new().await;
    seed_codes(&fx).await;
    settle_a_begun_run(
        &fx,
        None,
        timed_out(RetryPlacement::SameClass, TimeoutCancel::NoSignal),
        &Left::Ended {
            outcome: RunEndKind::Failed,
            code: Some("TASK_TIMEOUT"),
        },
    )
    .await;
}

/// The runs of a child killed for a blocked loop end by their own code: the
/// run that blocked the loop retries in an isolated child when its policy
/// names `TASK_BLOCKED_EVENT_LOOP`; a neighbour fails with
/// `NEIGHBOUR_BLOCKED_LOOP` when its policy retries timeouts only, and
/// retries in its class when its policy names its code.
#[tokio::test]
async fn the_runs_of_a_child_killed_for_a_blocked_loop_end_by_their_own_code() {
    let fx = TaskSendFixture::new().await;
    seed_codes(&fx).await;
    for (retried_code, end, left) in [
        (
            Some("TASK_BLOCKED_EVENT_LOOP"),
            loop_kill(LoopKillCode::TaskBlockedLoop, RetryPlacement::Isolated),
            Left::Retried {
                isolated: true,
                code: "TASK_BLOCKED_EVENT_LOOP",
            },
        ),
        (
            Some("TASK_TIMEOUT"),
            loop_kill(
                LoopKillCode::NeighbourBlockedLoop,
                RetryPlacement::SameClass,
            ),
            Left::Ended {
                outcome: RunEndKind::Failed,
                code: Some("NEIGHBOUR_BLOCKED_LOOP"),
            },
        ),
        (
            Some("NEIGHBOUR_BLOCKED_LOOP"),
            loop_kill(
                LoopKillCode::NeighbourBlockedLoop,
                RetryPlacement::SameClass,
            ),
            Left::Retried {
                isolated: false,
                code: "NEIGHBOUR_BLOCKED_LOOP",
            },
        ),
    ] {
        settle_a_begun_run(&fx, retried_code, end, &left).await;
    }
}

/// A run that returned an error of its own code writes what it returned: a
/// policy that retries timeouts only fails it with its code; a policy that
/// names the code retries it in its class.
#[tokio::test]
async fn a_run_that_returned_an_error_writes_what_it_returned() {
    let fx = TaskSendFixture::new().await;
    seed_codes(&fx).await;
    let error = TaskError::custom("CUSTOM_ERR", "upstream down").expect("a code of the task's own");
    let returned = || {
        reported(ResultEnvelopeText::new(
            serde_json::to_string(&TaskResult::<serde_json::Value>::Err(error.clone()))
                .expect("the error envelope encodes"),
        ))
    };
    for (retried_code, left) in [
        (
            "TASK_TIMEOUT",
            Left::Ended {
                outcome: RunEndKind::Failed,
                code: Some("CUSTOM_ERR"),
            },
        ),
        (
            "CUSTOM_ERR",
            Left::Retried {
                isolated: false,
                code: "CUSTOM_ERR",
            },
        ),
    ] {
        settle_a_begun_run(&fx, Some(retried_code), returned(), &left).await;
    }
}

/// A lost child fails its begun task run as crashed, with no retry left.
#[tokio::test]
async fn a_lost_child_fails_its_task_run_as_crashed() {
    let fx = TaskSendFixture::new().await;
    seed_codes(&fx).await;
    settle_a_begun_run(
        &fx,
        None,
        AttemptEnd::Crashed {
            reason: FailureDetail::cut("child died: signal 9 (SIGKILL)"),
        },
        &Left::Ended {
            outcome: RunEndKind::Failed,
            code: Some("ATTEMPT_CRASHED_ITS_CHILD_PROCESS"),
        },
    )
    .await;
}

/// A task that reached no child goes back to the queue: its claimed entry
/// is waiting again with no worker.
#[tokio::test]
async fn a_task_that_reached_no_child_goes_back_to_the_queue() {
    let fx = TaskSendFixture::new().await;
    seed_codes(&fx).await;
    let claimed = make_claimed_task(&fx, 2, 1, None).await;

    let settled = writer(&fx)
        .await
        .settle(
            &claimed,
            AttemptEnd::NotDispatched(NotRunCause::PoolStopping),
        )
        .await;

    assert_eq!(settled, Settlement::Written(WrittenEnd::ClaimReleased));
    let (state, worker): (i16, Option<i32>) =
        sql::query_as("SELECT state, worker_id FROM horsies_attempt_queue WHERE task_run_id = $1")
            .bind(claimed.task_id)
            .fetch_one(&fx.pool)
            .await
            .expect("the entry stays");
    assert_eq!((state, worker), (1, None));
}

/// A task that reached no child, on an entry that another claim generation
/// holds now: the release writes nothing and the entry is as it was.
#[tokio::test]
async fn a_task_that_reached_no_child_leaves_an_entry_of_another_claim_alone() {
    let fx = TaskSendFixture::new().await;
    seed_codes(&fx).await;
    let mut earlier_claim = make_claimed_task(&fx, 2, 1, None).await;
    earlier_claim.claim_generation -= 1;
    let before = queue_entry(&fx, earlier_claim.task_id).await;

    let settled = writer(&fx)
        .await
        .settle(
            &earlier_claim,
            AttemptEnd::NotDispatched(NotRunCause::QueueFull),
        )
        .await;

    assert_eq!(settled, Settlement::NotHeld);
    assert_eq!(queue_entry(&fx, earlier_claim.task_id).await, before);
}

/// A result of a run whose claim moved on is refused by the fence: nothing
/// is written, and the end is not held.
#[tokio::test]
async fn a_result_of_a_run_whose_claim_moved_on_is_refused_by_the_fence() {
    let fx = TaskSendFixture::new().await;
    seed_codes(&fx).await;
    let mut stale = make_claimed_task(&fx, 3, 1, None).await;
    stale.claim_generation += 999;

    let settled = writer(&fx)
        .await
        .settle(&stale, reported(super::scripted::ok_envelope(1)))
        .await;

    assert_eq!(settled, Settlement::NotHeld);
    let ends: i64 =
        sql::query_scalar("SELECT count(*) FROM horsies_task_run_ends WHERE task_run_id = $1")
            .bind(stale.task_id)
            .fetch_one(&fx.pool)
            .await
            .expect("count the end rows");
    assert_eq!(ends, 0);
}
