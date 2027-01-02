//! Races of a queue's pause against the claims and the deadline pass of its
//! attempts. The pause row is read by each claim statement and by the
//! deadline pass statement in their own snapshot, with no lock, and the
//! pause locks no attempt entry:
//!
//! - a claim beside a pause in flight does not wait and claims; a claim after
//!   the pause commit claims nothing; a lease that expires during the pause
//!   returns its attempt to waiting, and the resume claims the oldest first;
//! - a deadline pass statement whose snapshot is older than the pause commit
//!   ends with the code of an unpaused queue; a later one with the code of a
//!   paused queue.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use tokio_postgres::Client;
use uuid::Uuid;

use super::harness::{finishes_without_waiting, wait_until_blocked_by, Holder, LockWait};
use super::task_support::{end_row, plain_item, register_built_in_codes, sent};
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::core::task::DeadlineScope;
use perennial_core_store::broker::claims::{
    claim_attempts, ClaimAttemptsRequest, ClaimRouteInput, SkippedTaskNameIds,
};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::expiry_and_orphans::{run_deadline_pass, run_lease_expiry_pass};
use perennial_core_store::broker::queue_pauses::{
    pause_queue, resume_queue, QueuePauseOutcome, QueuePauseRequest, QueueResumeOutcome,
    QueueResumeRequest,
};
use perennial_core_store::history::enqueue::TaskSendDeadline;
use perennial_core_store::test_support::registries::registration_of;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

/// The queue of the plain task of the fixture.
const QUEUE: &str = "default";
/// The attempts that wait on the queue before a race.
const WAITING: usize = 4;
/// The lease of a claim whose lease expires during a pause.
const SHORT_LEASE: Duration = Duration::from_secs(1);
/// The lease of every other claim.
const LEASE: Duration = Duration::from_secs(60);
/// The clock step past [`SHORT_LEASE`].
const PAST_SHORT_LEASE: Duration = Duration::from_secs(5);
/// The deadline of a task run after its due time, and the clock step past it.
const DEADLINE_AFTER_DUE: Duration = Duration::from_secs(10);
const PAST_DEADLINE: Duration = Duration::from_secs(15);
/// The batch of one pass in these races.
const PASS_BATCH: i32 = 64;

/// The claim route of the plain task on [`QUEUE`].
async fn route(fx: &TaskSendFixture, observer: &Client) -> ClaimRouteInput {
    let queue_id = fx.ids.queues[QUEUE];
    let route_id: i32 = observer
        .query_one(
            "SELECT route_id FROM perennial.perennial_claim_routes \
             WHERE kind = 1 AND queue_id = $1 AND execution_mode = $2",
            &[&queue_id, &ExecutionMode::Isolated.to_db_code()],
        )
        .await
        .expect("the claim route")
        .get(0);
    ClaimRouteInput {
        route_id,
        queue_id,
        queue_priority: 50,
        execution_mode: ExecutionMode::Isolated,
    }
}

/// Claims at most `limit` attempts of `route` with `lease`; returns their ids
/// in claim order.
async fn claim(
    fx: &TaskSendFixture,
    route: &ClaimRouteInput,
    limit: usize,
    lease: Duration,
) -> Vec<Uuid> {
    let request = ClaimAttemptsRequest {
        registration: registration_of(&fx.core, fx.ids.worker_id).await,
        routes: vec![*route],
        limit: perennial_core_model::core::config::bounded::ClaimLimit::try_from(limit)
            .expect("positive claim limit"),
        lease,
        skipped_task_name_ids: SkippedTaskNameIds::none(),
        runs_held_by_worker: Vec::new(),
    };
    claim_attempts(&fx.core, StatementLog::Off, &request)
        .await
        .expect("the claim")
        .claimed
        .iter()
        .map(|claimed| claimed.task_run_id)
        .collect()
}

/// Sends `count` plain task runs; returns them in send order.
async fn waiting(fx: &TaskSendFixture, count: usize) -> Vec<Uuid> {
    let mut sent_runs = Vec::with_capacity(count);
    for index in 0..count {
        let (task_run, _limit) = sent(fx, &plain_item(fx, &format!("waiting-{index}"))).await;
        sent_runs.push(task_run);
    }
    sent_runs
}

async fn pause_request(fx: &TaskSendFixture) -> QueuePauseRequest {
    QueuePauseRequest {
        queue_name: QUEUE.to_owned(),
        command_id: fx.mint_id_at_db_now().await,
        operator_reason: "a race test".to_owned(),
    }
}

async fn paused(fx: &TaskSendFixture) {
    let outcome = pause_queue(&fx.core, StatementLog::Off, &pause_request(fx).await, None)
        .await
        .expect("the pause");
    assert!(
        matches!(outcome, QueuePauseOutcome::Applied { .. }),
        "got {outcome:?}"
    );
}

async fn resumed(fx: &TaskSendFixture) {
    let request = QueueResumeRequest {
        queue_name: QUEUE.to_owned(),
        command_id: fx.mint_id_at_db_now().await,
        operator_reason: "a race test".to_owned(),
    };
    let outcome = resume_queue(&fx.core, StatementLog::Off, &request, None)
        .await
        .expect("the resume");
    assert!(
        matches!(outcome, QueueResumeOutcome::Applied { .. }),
        "got {outcome:?}"
    );
}

/// A session that holds an uncommitted operator command row with the pause's
/// command id: the pause waits for it after its pause row is written.
async fn gate_on_command_row(fx: &TaskSendFixture, pause: &QueuePauseRequest) -> Holder {
    let gate = Holder::connect(fx.pool.url()).await;
    gate.begin().await;
    let queue_id = i32::from(fx.ids.queues[QUEUE]);
    let written = gate
        .execute(
            "INSERT INTO perennial.perennial_operator_commands (command_id, subject_id, issued_by_run_id, \
             applied_at, subject_number, issued_by_step_seq, kind, answer, answer_detail, \
             operator_reason) \
             VALUES ($1, NULL, NULL, perennial.perennial_now(), $2, NULL, 17, 1, NULL, 'a gate')",
            &[&pause.command_id, &queue_id],
        )
        .await;
    assert_eq!(written, 1);
    gate
}

#[tokio::test]
async fn a_claim_beside_a_pause_in_flight_claims_without_waiting_and_a_claim_after_its_commit_claims_none(
) {
    let fx = TaskSendFixture::new().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let route = route(&fx, &observer).await;
    let before = waiting(&fx, WAITING).await;
    let pause = pause_request(&fx).await;
    let gate = gate_on_command_row(&fx, &pause).await;
    let (outcome, claimed) = tokio::join!(
        pause_queue(&fx.core, StatementLog::Off, &pause, None),
        async {
            let _pause_row_written =
                wait_until_blocked_by(&observer, gate.pid(), LockWait::Row).await;
            let claimed = finishes_without_waiting(
                "a claim beside the pause",
                claim(&fx, &route, WAITING, LEASE),
            )
            .await;
            gate.rollback().await;
            claimed
        }
    );
    assert!(
        matches!(outcome, Ok(QueuePauseOutcome::Applied { .. })),
        "got {outcome:?}"
    );
    assert_eq!(claimed, before, "the claim's snapshot holds no pause");
    let _after = waiting(&fx, WAITING).await;
    let late = finishes_without_waiting(
        "a claim after the pause",
        claim(&fx, &route, WAITING, LEASE),
    )
    .await;
    assert_eq!(late, Vec::<Uuid>::new());
}

#[tokio::test]
async fn a_lease_that_expires_during_a_pause_returns_its_attempt_and_the_resume_claims_the_oldest_first(
) {
    let fx = TaskSendFixture::new().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let route = route(&fx, &observer).await;
    let runs = waiting(&fx, WAITING).await;
    let leased = claim(&fx, &route, 2, SHORT_LEASE).await;
    assert_eq!(leased, runs[..2].to_vec());
    paused(&fx).await;
    let _now = fx.advance_clock(PAST_SHORT_LEASE).await;
    let returned = run_lease_expiry_pass(
        &fx.core,
        StatementLog::Off,
        perennial_core_model::core::config::bounded::PassBatchSize::try_from(PASS_BATCH)
            .expect("positive batch"),
    )
    .await
    .expect("the lease expiry pass");
    assert_eq!(returned, 2, "a pause does not stop the lease expiry");
    assert_eq!(claim(&fx, &route, WAITING, LEASE).await, Vec::<Uuid>::new());
    resumed(&fx).await;
    assert_eq!(
        claim(&fx, &route, 2, LEASE).await,
        runs[..2].to_vec(),
        "the returned attempts are the oldest waiting ones"
    );
}

/// Sends one plain task run whose deadline is
/// [`DEADLINE_AFTER_DUE`] after its due time, and moves the clock past it.
async fn expired(fx: &TaskSendFixture, tag: &str) -> Uuid {
    let mut item = plain_item(fx, tag);
    item.deadline = Some(TaskSendDeadline::AfterDue {
        duration: DEADLINE_AFTER_DUE,
        scope: DeadlineScope::BeforeFirstAttempt,
    });
    let (task_run, _limit) = sent(fx, &item).await;
    let _now = fx.advance_clock(PAST_DEADLINE).await;
    task_run
}

#[tokio::test]
async fn a_deadline_pass_whose_snapshot_is_older_than_a_pause_commit_ends_with_the_unpaused_code_and_a_later_pass_with_the_paused_one(
) {
    let fx = TaskSendFixture::new().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    register_built_in_codes(&observer).await;
    let first = expired(&fx, "first").await;
    let gate = Holder::connect(fx.pool.url()).await;
    gate.begin().await;
    let _held = gate
        .query(
            "SELECT 1 FROM perennial.perennial_attempt_queue WHERE task_run_id = $1 FOR KEY SHARE",
            &[&first],
        )
        .await;
    let (report, ()) = tokio::join!(
        run_deadline_pass(
            &fx.core,
            StatementLog::Off,
            perennial_core_model::core::config::bounded::PassBatchSize::try_from(PASS_BATCH)
                .expect("positive batch"),
        ),
        async {
            let _pass_waits = wait_until_blocked_by(&observer, gate.pid(), LockWait::Row).await;
            finishes_without_waiting("the pause", paused(&fx)).await;
            gate.rollback().await;
        }
    );
    assert_eq!(report.expect("the pass").expired_before_attempt, 1);
    assert_eq!(
        end_row(&observer, first).await.error_code.as_deref(),
        Some("DEADLINE_PASSED_BEFORE_ATTEMPT"),
        "the stated edge: the pass statement's snapshot holds no pause"
    );
    let second = expired(&fx, "second").await;
    let report = run_deadline_pass(
        &fx.core,
        StatementLog::Off,
        perennial_core_model::core::config::bounded::PassBatchSize::try_from(PASS_BATCH)
            .expect("positive batch"),
    )
    .await
    .expect("the second pass");
    assert_eq!(report.expired_while_queue_paused, 1);
    assert_eq!(
        end_row(&observer, second).await.error_code.as_deref(),
        Some("DEADLINE_PASSED_WHILE_QUEUE_PAUSED")
    );
}
