//! The worker side of shared tasks: the route of a shared row, the capacity
//! of a worker with shared children, and the write of each end of a run
//! (`OutcomeWriter::settle`) on the 0.9.0 rows: one test per outcome of the
//! settle (completed, retried at the placement of its end, failed with its
//! code, released, refused by the fence).

use std::collections::HashMap;
use std::sync::Arc;

use super::outcome_tests::{make_claimed_task, seed_codes};
use super::scripted::timeout_micros;
use super::*;
use crate::worker::executor::protocol::{
    CancelGraceMicros, IsolatedWork, ReportedResult, SharedWork, StoredOptionsRefusal,
};
use perennial_core_model::catalog::RunEndKind;
use perennial_core_model::core::config::payload::PayloadPolicy;
use perennial_core_model::core::task::error::TaskError;
use perennial_core_model::core::task::result::TaskResult;
use perennial_core_model::core::task::retry::read_stored_options;
use perennial_core_model::events::AttemptStart;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::history_reads::read_task_run_attempts;
use perennial_core_store::history::reads::{TaskAttemptEntryStatus, TaskReadOutcome};
use perennial_core_store::test_support::sql;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_store::test_support::LogCapture;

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
            options: r#"{"cancel_grace_micros": 700000}"#,
            refusal: |refusal: &StoredOptionsRefusal| {
                matches!(refusal, StoredOptionsRefusal::TimeoutValueInvalid(reason)
                    if reason.as_str() == "stored timeout_micros is absent for execution SHARED_ASYNC")
            },
        },
        Unusable {
            options: "{not json",
            refusal: |refusal: &StoredOptionsRefusal| {
                matches!(refusal, StoredOptionsRefusal::OptionsUnreadable(_))
            },
        },
        Unusable {
            options: r#"{"timeout_micros": 5000, "cancel_grace_micros": 700000}"#,
            refusal: |refusal: &StoredOptionsRefusal| {
                matches!(refusal, StoredOptionsRefusal::TimeoutValueInvalid(reason)
                    if reason.as_str() == "stored timeout_micros is below 1000000 microseconds")
            },
        },
        Unusable {
            options: r#"{"timeout_micros": 2000000, "cancel_grace_micros": 0}"#,
            refusal: |refusal: &StoredOptionsRefusal| {
                matches!(refusal, StoredOptionsRefusal::CancelGraceInvalid(reason)
                    if reason.as_str() == "stored cancel_grace_micros is below 1 microseconds")
            },
        },
        Unusable {
            options: r#"{"timeout_micros": 2000000, "cancel_grace_micros": "5"}"#,
            refusal: |refusal: &StoredOptionsRefusal| {
                matches!(refusal, StoredOptionsRefusal::CancelGraceInvalid(reason)
                    if reason.as_str() == "stored cancel_grace_micros is a JSON str, not an int")
            },
        },
        Unusable {
            options: r#"{"timeout_micros": 2000000}"#,
            refusal: |refusal: &StoredOptionsRefusal| {
                matches!(refusal, StoredOptionsRefusal::CancelGraceInvalid(reason)
                    if reason.as_str() == "stored cancel_grace_micros is absent for execution SHARED_ASYNC")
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
                ExecutionMode::SharedAsync,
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
            ExecutionMode::SharedAsync,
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
    let shared = |service, seats| SharedSlotService {
        service,
        seats,
        draining: DrainingSeats::NoDrainingChild,
    };
    for (shared_async, shared_thread, budget) in [
        (2, 0, ExecutionMode::SharedAsync),
        (0, 2, ExecutionMode::SharedThread),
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
            ClaimPlan::for_children(0, shared_async, shared_thread).route(ExecutionMode::Isolated),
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
            ExecutionMode::SharedAsync,
            ClaimPlan::for_children(1, 1, 0),
            &read_stored_options(Some(
                r#"{"timeout_micros": 2000000, "cancel_grace_micros": 700000}"#
            )),
        ),
        Ok(DispatchRoute::SharedAsync(SharedWork::AsyncTask {
            timeout_micros: timeout_micros(2_000_000),
            cancel_grace_micros: CancelGraceMicros::new(700_000).unwrap(),
        }))
    );
}

/// A row of the thread budget runs on a thread seat; one with no usable
/// timeout is refused on a seat; a worker with no thread children runs it
/// isolated; thread children alone do not serve an isolated row.
#[test]
fn a_shared_thread_row_runs_on_a_thread_seat_or_is_refused_there() {
    let with_threads = ClaimPlan::for_children(1, 0, 1);
    let timed = read_stored_options(Some(r#"{"timeout_micros": 2000000}"#));
    assert_eq!(
        dispatch_route(ExecutionMode::SharedThread, with_threads, &timed),
        Ok(DispatchRoute::SharedThread(SharedWork::ThreadTask {
            timeout_micros: timeout_micros(2_000_000),
        }))
    );
    for plan in [with_threads, ClaimPlan::for_children(0, 0, 1)] {
        match dispatch_route(
            ExecutionMode::SharedThread,
            plan,
            &read_stored_options(Some("{}")),
        ) {
            Ok(DispatchRoute::SharedThread(SharedWork::Refusal(
                StoredOptionsRefusal::TimeoutValueInvalid(reason),
            ))) => assert_eq!(
                reason.as_str(),
                "stored timeout_micros is absent for execution SHARED_THREAD"
            ),
            other => panic!("expected a refusal on a thread seat, got {other:?}"),
        }
    }
    assert_eq!(
        dispatch_route(
            ExecutionMode::SharedThread,
            ClaimPlan::for_children(1, 0, 0),
            &timed
        ),
        Ok(DispatchRoute::Isolated {
            work: IsolatedWork::Run {
                cancel_grace_micros: crate::worker::executor::protocol::CancelGraceMicros::new(
                    perennial_core_model::core::task::DEFAULT_CANCEL_GRACE_MICROS
                )
                .expect("default grace")
            },
            deadline: IsolatedDeadline::After(timeout_micros(2_000_000)),
            cancel_stop: IsolatedCancelStop::CooperativeOnly,
        })
    );
    assert_eq!(
        dispatch_route(
            ExecutionMode::Isolated,
            ClaimPlan::for_children(0, 0, 1),
            &timed
        ),
        Err(UnservedClass {
            class: ExecutionMode::Isolated
        })
    );
}

/// The bound is in the type of the timeout, so a run cannot carry one out
/// of bounds.
#[test]
fn a_seat_timeout_out_of_its_bounds_cannot_be_built() {
    assert!(crate::worker::executor::protocol::TaskTimeoutMicros::new(999_999).is_none());
    assert!(crate::worker::executor::protocol::TaskTimeoutMicros::new(1_000_000).is_some());
    assert!(crate::worker::executor::protocol::TaskTimeoutMicros::new(
        perennial_core_model::core::task::retry::MAX_TASK_TIMEOUT_MICROS + 1
    )
    .is_none());
}

// ---------------------------------------------------------------------------
// The write of each end
// ---------------------------------------------------------------------------

/// The `ISOLATED` route of the `default` queue of the fixture.
async fn isolated_route(fx: &TaskSendFixture) -> i32 {
    sql::query_scalar(
        "SELECT route_id FROM perennial.perennial_claim_routes WHERE queue_id = $1 AND execution_mode = 1",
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
        Arc::new(
            perennial_core_store::broker::pools::session_core_pool_for_test_url(fx.pool.url(), 4),
        ),
        StatementLog::Off,
        fx.ids.worker_id,
        PayloadPolicy::default(),
        perennial_core_store::broker::pools::open_pools_for_test_url(fx.pool.url()),
        crate::worker::held_ends::test_held_ends(),
    )
    .with_codec_and_routes(None, routes)
}

/// The outcome and the error code of the end row of a task run.
async fn end_row(fx: &TaskSendFixture, task_id: uuid::Uuid) -> (i16, Option<String>) {
    sql::query_as(
        "SELECT e.outcome, c.code FROM perennial.perennial_task_run_ends e \
         LEFT JOIN perennial.perennial_error_codes c ON c.error_code_id = e.error_code_id \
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
        "SELECT state, attempt, route_id FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
    )
    .bind(task_id)
    .fetch_optional(&fx.pool)
    .await
    .expect("read the queue entry")
}

/// The superseded attempts of a task run: attempt and error code.
async fn superseded(fx: &TaskSendFixture, task_id: uuid::Uuid) -> Vec<(i16, String)> {
    sql::query_as(
        "SELECT s.attempt, c.code FROM perennial.perennial_task_run_superseded_attempts s \
         JOIN perennial.perennial_error_codes c ON c.error_code_id = s.error_code_id \
         WHERE s.task_run_id = $1 ORDER BY s.attempt",
    )
    .bind(task_id)
    .fetch_all(&fx.pool)
    .await
    .expect("read the superseded attempts")
}

fn reported(envelope: ReportedResult) -> AttemptEnd {
    AttemptEnd::Result {
        result: envelope,
        start: AttemptStart::Reported {
            started_at: chrono::DateTime::<chrono::Utc>::UNIX_EPOCH,
        },
    }
}

/// The stored options of a task whose policy retries `code` twice.
fn retrying(code: &str) -> String {
    format!(
        r#"{{"timeout_micros": 1000000, "cancel_grace_micros": 500000, "retry_policy": {{
    "max_retries": 2, "intervals_micros": [5000000, 5000000], "backoff_strategy": "fixed", "jitter_percent": 0,
    "max_delay_micros": null, "retry_for": ["{code}"]}}}}"#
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

fn timed_out(retry: RetryPlacement, cancel: TimeoutCancel) -> AttemptEnd {
    AttemptEnd::TimedOut {
        timeout: timeout_micros(1_000_000),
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

/// A run that returned an error of its own code writes what it returned: a
/// policy that retries timeouts only fails it with its code; a policy that
/// names the code retries it in its class.
#[tokio::test]
async fn a_run_that_returned_an_error_writes_what_it_returned() {
    let fx = TaskSendFixture::new().await;
    seed_codes(&fx).await;
    let error = TaskError::custom("CUSTOM_ERR", "upstream down").expect("a code of the task's own");
    let returned = || {
        reported(ReportedResult::of_envelope_text(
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

/// What a release leaves of the queue entry of a task run: its state, its
/// attempt number, its worker, its claim generation, whether it has a begin
/// time, and its deadline.
type ReleasedEntry = (
    i16,
    i16,
    Option<i32>,
    Option<i64>,
    bool,
    Option<chrono::DateTime<chrono::Utc>>,
);

async fn released_entry(fx: &TaskSendFixture, task_id: uuid::Uuid) -> ReleasedEntry {
    sql::query_as(
        "SELECT state, attempt, worker_id, claim_generation, begun_at IS NOT NULL, deadline \
         FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
    )
    .bind(task_id)
    .fetch_one(&fx.pool)
    .await
    .expect("the entry stays")
}

/// A task that reached no child goes back to the queue, whether its entry is
/// claimed or its worker had begun it before it looked for a child: the entry
/// waits again as the same attempt with no worker, and no row and no read says
/// that an attempt began.
#[tokio::test]
async fn a_task_that_reached_no_child_goes_back_to_the_queue() {
    const CLAIMED: i16 = 2;
    const BEGUN: i16 = 3;
    let fx = TaskSendFixture::new().await;
    seed_codes(&fx).await;
    for state in [CLAIMED, BEGUN] {
        let claimed = make_claimed_task(&fx, state, 1, None).await;

        let settled = writer(&fx)
            .await
            .settle(
                &claimed,
                AttemptEnd::NotDispatched(NotRunCause::PoolStopping),
            )
            .await;

        assert_eq!(
            released_entry(&fx, claimed.task_id).await,
            (1, 1, None, None, false, None),
            "the entry in state {state} waits again"
        );
        assert_eq!(
            settled,
            Settlement::Written(WrittenEnd::ClaimReleased),
            "state {state}"
        );
        let attempt_rows: i64 = sql::query_scalar(
            "SELECT (SELECT count(*) FROM perennial.perennial_task_run_ends WHERE task_run_id = $1) \
                  + (SELECT count(*) FROM perennial.perennial_task_run_superseded_attempts \
                     WHERE task_run_id = $1) \
                  + (SELECT count(*) FROM perennial.perennial_attempt_drain_releases \
                     WHERE task_run_id = $1)",
        )
        .bind(claimed.task_id)
        .fetch_one(&fx.pool)
        .await
        .expect("count the rows of the attempt");
        assert_eq!(attempt_rows, 0, "state {state}: no attempt row");
        let TaskReadOutcome::Found(read) = read_task_run_attempts(
            &fx.core,
            StatementLog::Off,
            claimed.task_id,
            None,
            None,
            None,
        )
        .await
        .expect("read the attempts") else {
            panic!("the task run exists");
        };
        assert!(
            read.attempts
                .iter()
                .all(|entry| entry.status != TaskAttemptEntryStatus::ReleasedAtDrain),
            "state {state}: the read shows no attempt that began: {:?}",
            read.attempts
        );
    }
}

/// The deadline before the first attempt applies again to a begun first
/// attempt that reached no child: its begin cleared the deadline of the entry,
/// and no body started.
#[tokio::test]
async fn a_begun_first_attempt_that_reached_no_child_has_its_start_deadline_again() {
    let fx = TaskSendFixture::new().await;
    seed_codes(&fx).await;
    let claimed = make_claimed_task(&fx, 3, 1, None).await;
    let start_deadline: chrono::DateTime<chrono::Utc> = sql::query_scalar(
        "UPDATE perennial.perennial_task_runs \
         SET deadline = perennial.perennial_now() + interval '1 hour', deadline_scope = 1 \
         WHERE id = $1 RETURNING deadline",
    )
    .bind(claimed.task_id)
    .fetch_one(&fx.pool)
    .await
    .expect("give the task run a deadline before its first attempt");

    let settled = writer(&fx)
        .await
        .settle(&claimed, AttemptEnd::NotDispatched(NotRunCause::QueueFull))
        .await;

    assert_eq!(
        released_entry(&fx, claimed.task_id).await,
        (1, 1, None, None, false, Some(start_deadline))
    );
    assert_eq!(settled, Settlement::Written(WrittenEnd::ClaimReleased));
}

/// A stop request reached the begun attempt while it waited for a child: it
/// is not released, and the run ends as the stop.
#[tokio::test]
async fn a_begun_task_that_a_stop_request_reached_before_a_child_ends_cancelled() {
    let fx = TaskSendFixture::new().await;
    seed_codes(&fx).await;
    let claimed = make_claimed_task(&fx, 3, 3, Some(&retrying("TASK_CANCELLED"))).await;
    let stop_requested = sql::query(
        "UPDATE perennial.perennial_attempt_queue \
         SET state = 5, stop_cause = 3, \
             stop_requested_at = greatest(perennial.perennial_clock_timestamp(), begun_at) \
         WHERE task_run_id = $1",
    )
    .bind(claimed.task_id)
    .execute(&fx.pool)
    .await
    .expect("request the stop")
    .rows_affected();
    assert_eq!(stop_requested, 1);
    let capture = LogCapture::new();
    let _default = capture.set_default();

    let settled = writer(&fx)
        .await
        .settle(
            &claimed,
            AttemptEnd::NotDispatched(NotRunCause::PoolStopping),
        )
        .await;

    assert_eq!(queue_entry(&fx, claimed.task_id).await, None);
    assert_eq!(settled, Settlement::RecordedByCancel);
    let logged = capture.lines_starting(
        tracing::Level::INFO,
        &format!(
            "a stop request holds task run {}, so its claim is not released; the worker wrote its \
             end",
            claimed.task_id
        ),
    );
    assert_eq!(logged.len(), 1, "{:?}", capture.events());
    assert_eq!(
        end_row(&fx, claimed.task_id).await,
        (
            RunEndKind::Cancelled.to_db_code(),
            Some("TASK_CANCELLED".to_owned())
        )
    );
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

/// Refuses the release of the attempt of `run` with `42501`, an error that no
/// resend can clear.
async fn refuse_the_release_of(fx: &TaskSendFixture, run: uuid::Uuid) {
    perennial_core_store::test_support::connect(fx.pool.url())
        .await
        .batch_execute(&format!(
            "CREATE FUNCTION public.refuse_the_release() RETURNS trigger LANGUAGE plpgsql AS \
             $$ BEGIN RAISE EXCEPTION 'the release is refused' USING ERRCODE = '42501'; END $$; \
             CREATE TRIGGER refuse_one_release BEFORE UPDATE ON perennial.perennial_attempt_queue \
             FOR EACH ROW WHEN (NEW.state = 1 AND NEW.task_run_id = '{run}') \
             EXECUTE FUNCTION public.refuse_the_release()"
        ))
        .await
        .expect("refuse the release of one attempt");
}

/// The log says what each release came to by the answer of the database: only
/// a claim that is released is called released.
#[tokio::test]
async fn the_log_of_each_release_of_a_claim_says_what_the_database_answered() {
    let fx = TaskSendFixture::new().await;
    seed_codes(&fx).await;
    let writer = writer(&fx).await;
    let waiting = make_claimed_task(&fx, 3, 1, None).await;
    let mut lost = make_claimed_task(&fx, 2, 1, None).await;
    lost.claim_generation -= 1;
    let gone = make_claimed_task(&fx, 3, 1, None).await;
    let _ended = writer
        .settle(&gone, reported(super::scripted::ok_envelope(1)))
        .await;
    let refused = make_claimed_task(&fx, 3, 1, None).await;
    refuse_the_release_of(&fx, refused.task_id).await;
    let capture = LogCapture::new();
    let _default = capture.set_default();

    for task in [&waiting, &lost, &gone, &refused] {
        let _settled = writer
            .settle(task, AttemptEnd::NotDispatched(NotRunCause::PoolStopping))
            .await;
    }

    let lines: Vec<String> = capture
        .events()
        .into_iter()
        .filter(|event| event.target.ends_with("worker::claim_release"))
        .map(|event| event.message)
        .collect();
    assert_eq!(lines.len(), 4, "{lines:?}");
    assert_eq!(
        lines[..3],
        [
            format!("the claim of task run {} is released", waiting.task_id),
            format!(
                "the claim of task run {} was lost already, so nothing was released",
                lost.task_id
            ),
            format!("task run {} is gone, so nothing was released", gone.task_id),
        ]
    );
    assert!(
        lines[3].starts_with(&format!(
            "the release of the claim of task run {} was not written (",
            refused.task_id
        )) && lines[3].contains("the release is refused")
            && lines[3].ends_with("no send can clear it"),
        "{}",
        lines[3]
    );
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
    let ends: i64 = sql::query_scalar(
        "SELECT count(*) FROM perennial.perennial_task_run_ends WHERE task_run_id = $1",
    )
    .bind(stale.task_id)
    .fetch_one(&fx.pool)
    .await
    .expect("count the end rows");
    assert_eq!(ends, 0);
}
