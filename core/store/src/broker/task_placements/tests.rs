//! Tests of the attempts that a claim sends alone because of their task: the send
//! and its race, the settlement in the transaction of the end, whoever writes that
//! end, and the commands of an operator.

use std::time::Duration;

use uuid::Uuid;

use super::{
    place_task, read_task_placement, AloneCause, FoundBy, OperatorPlacement, PlaceTaskOutcome,
    PlaceTaskRequest, TaskPlacement, TaskPlacementError,
};
use crate::broker::claims::{
    claim_attempts, send_attempt_alone, ClaimAttemptsRequest, ClaimRouteInput, ClaimedAttempt,
    ClaimedPlacement, ReleaseAttemptOutcome, SendAloneOutcome, SentAlone, SkippedTaskNameIds,
};
use crate::broker::core_rows::StatementLog;
use crate::broker::enqueue_task::NoticeDrain;
use crate::history::enqueue::TaskSendItem;
use crate::test_support::round_trip_ceilings::send_item;
use crate::test_support::sql;
use crate::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_model::catalog::SeatEndCode;
use perennial_core_model::core::config::bounded::ClaimLimit;
use perennial_core_model::core::task::execution::ExecutionMode;

const LOG: StatementLog = StatementLog::Off;
const TASK: &str = "plain_task";

/// The fixture, with [`TASK`] declared shared async and the shared route of its queue.
struct Shared {
    fx: TaskSendFixture,
    route: ClaimRouteInput,
    alone: ClaimRouteInput,
}

impl Shared {
    async fn new() -> Self {
        let fx = TaskSendFixture::new().await;
        let queue_id = fx.ids.queues["default"];
        let client = crate::test_support::connect(fx.pool.url()).await;
        let route_of = |mode: i16| {
            let client = &client;
            async move {
                client
                    .query_one(
                        "SELECT route_id FROM perennial.perennial_claim_routes \
                         WHERE kind = 1 AND queue_id = $1 AND execution_mode = $2",
                        &[&queue_id, &mode],
                    )
                    .await
                    .expect("a route of the queue")
                    .get::<_, i32>(0)
            }
        };
        client
            .batch_execute(&format!(
                "INSERT INTO perennial.perennial_claim_routes (route_id, queue_id, kind, execution_mode) \
                 SELECT max(route_id) + 1, {queue_id}, 1, 2 FROM perennial.perennial_claim_routes; \
                 UPDATE perennial.perennial_task_names SET execution_mode = 2 WHERE name = '{TASK}'"
            ))
            .await
            .expect("a shared task and its route");
        let route = |route_id: i32, execution_mode: ExecutionMode| ClaimRouteInput {
            route_id,
            queue_id,
            queue_priority: 50,
            execution_mode,
        };
        Self {
            route: route(route_of(2).await, ExecutionMode::SharedAsync),
            alone: route(route_of(1).await, ExecutionMode::Isolated),
            fx,
        }
    }

    async fn execute(&self, statement: &str) {
        let _done = sql::query(statement)
            .execute(&self.fx.pool)
            .await
            .expect(statement);
    }

    /// `count` runs of [`TASK`] that wait on the shared route.
    async fn send(&self, count: usize) {
        for _ in 0..count {
            let item = TaskSendItem::new(TASK, self.fx.period_14d_class, b"{}".to_vec());
            let _sent = send_item(&self.fx, &item).await;
        }
    }

    async fn claim(&self, route: ClaimRouteInput, limit: u32) -> Vec<ClaimedAttempt> {
        let request = ClaimAttemptsRequest {
            worker_id: self.fx.ids.worker_id,
            routes: vec![route],
            limit: ClaimLimit::from_constant(limit),
            lease: Duration::from_secs(60),
            skipped_task_name_ids: SkippedTaskNameIds::none(),
            runs_held_by_worker: Vec::new(),
        };
        claim_attempts(&self.fx.core, LOG, &request)
            .await
            .expect("claim")
            .claimed
    }

    /// The task stood in an incident.
    async fn incident(&self) {
        self.execute(&format!(
            "SELECT perennial.perennial_suspect_tasks(ARRAY[task_name_id]) \
             FROM perennial.perennial_task_names WHERE name = '{TASK}'"
        ))
        .await;
    }

    async fn send_alone(&self, claimed: &ClaimedAttempt) -> SendAloneOutcome {
        send_attempt_alone(
            &self.fx.core,
            LOG,
            claimed.task_run_id,
            self.fx.ids.worker_id,
            claimed.claim_generation,
            NoticeDrain::LeaveInOutbox,
        )
        .await
        .expect("a send alone")
    }

    /// One run of the task is moved to the isolated route and claimed there.
    async fn one_attempt_alone(&self) -> ClaimedAttempt {
        self.send(1).await;
        let claimed = self.claim(self.route, 1).await.remove(0);
        assert_eq!(claimed.placement, ClaimedPlacement::RunsAlone);
        assert_eq!(
            self.send_alone(&claimed).await,
            SendAloneOutcome::Ended(ReleaseAttemptOutcome::Released)
        );
        self.claim(self.alone, 1).await.remove(0)
    }

    /// Begins `claimed` and ends it with `seat_end`, by `ended_by` (1 a worker, 2 the
    /// recovery of another worker).
    async fn end(&self, claimed: &ClaimedAttempt, seat_end: SeatEndCode, ended_by: i16) {
        let outcome: i16 = match seat_end {
            SeatEndCode::BodyEnded => 1,
            _ => 2,
        };
        self.execute(&format!(
            "UPDATE perennial.perennial_attempt_queue SET state = 3, begun_at = claimed_at \
             WHERE task_run_id = '{}'",
            claimed.task_run_id
        ))
        .await;
        let status: String = sql::query_scalar(
            "SELECT write_status FROM perennial.perennial_end_task_run( \
                 p_task_run_id => $1, p_retention_class_id => $2, p_ended_by => $3, \
                 p_outcome => $4, p_worker_id => $5, p_claim_generation => $6, \
                 p_attempt => 1::smallint, p_ended_how => $7, p_exit_kind => $8, \
                 p_exit_value => $9, p_error_code => $10)",
        )
        .bind(claimed.task_run_id)
        .bind(claimed.retention_class_id)
        .bind(ended_by)
        .bind(outcome)
        .bind(self.fx.ids.worker_id)
        .bind(claimed.claim_generation)
        .bind(seat_end.to_db_code())
        .bind(match seat_end {
            SeatEndCode::CrashedAloneInFreshChildProcess => Some(1_i16),
            _ => None,
        })
        .bind(match seat_end {
            SeatEndCode::CrashedAloneInFreshChildProcess => Some(9_i32),
            _ => None,
        })
        .bind(match seat_end {
            SeatEndCode::BodyEnded => None,
            SeatEndCode::CrashedAloneInFreshChildProcess => {
                Some("ATTEMPT_CRASHED_ITS_CHILD_PROCESS".to_owned())
            }
            _ => Some("ATTEMPT_LOST_WITH_WORKER".to_owned()),
        })
        .fetch_one(&self.fx.pool)
        .await
        .expect("an end");
        assert_eq!(status, "APPLIED");
    }

    async fn placement(&self) -> TaskPlacement {
        read_task_placement(&self.fx.core, LOG, TASK)
            .await
            .expect("the placement")
    }

    async fn runs_left(&self) -> Option<u32> {
        match self.placement().await {
            TaskPlacement::OnTest { runs_left, .. } => Some(runs_left),
            TaskPlacement::SharesProcess | TaskPlacement::RunsAlone { .. } => None,
        }
    }

    async fn command(
        &self,
        placement: OperatorPlacement,
        command_id: Uuid,
    ) -> Result<PlaceTaskOutcome, TaskPlacementError> {
        let request = PlaceTaskRequest {
            task_name: TASK.to_owned(),
            placement,
            command_id,
            operator_reason: "a reason".to_owned(),
        };
        place_task(&self.fx.core, LOG, &request).await
    }
}

#[tokio::test]
async fn a_task_with_nothing_against_it_shares_a_process() {
    let shared = Shared::new().await;
    shared.send(1).await;
    let claimed = shared.claim(shared.route, 1).await.remove(0);
    assert_eq!(claimed.placement, ClaimedPlacement::SharesProcess);
    assert_eq!(claimed.sent_alone, SentAlone::NotSent);
    assert_eq!(shared.placement().await, TaskPlacement::SharesProcess);
}

/// A task has one open test. Two claims that both read "a test is owed" race for it: one
/// attempt goes alone, and the other begins where it is and keeps its claim.
#[tokio::test]
async fn two_claims_of_a_suspected_task_send_one_attempt_alone() {
    let shared = Shared::new().await;
    shared.incident().await;
    shared.incident().await;
    assert_eq!(shared.runs_left().await, Some(2));
    shared.send(2).await;
    let claimed = shared.claim(shared.route, 2).await;
    assert!(claimed
        .iter()
        .all(|attempt| attempt.placement == ClaimedPlacement::RunsAlone));
    assert_eq!(
        shared.send_alone(&claimed[0]).await,
        SendAloneOutcome::Ended(ReleaseAttemptOutcome::Released)
    );
    assert_eq!(
        shared.send_alone(&claimed[1]).await,
        SendAloneOutcome::Shares
    );
    shared.end(&claimed[1], SeatEndCode::BodyEnded, 1).await;
    assert_eq!(
        shared.runs_left().await,
        Some(2),
        "a shared run pays no test"
    );

    let alone = shared.claim(shared.alone, 1).await.remove(0);
    assert_eq!(alone.sent_alone, SentAlone::Test);
    assert!(alone.sent_alone.needs_fresh_process());
}

#[tokio::test]
async fn a_test_that_ends_without_a_crash_is_paid_and_the_last_one_ends_the_test() {
    let shared = Shared::new().await;
    shared.incident().await;
    let alone = shared.one_attempt_alone().await;
    shared.end(&alone, SeatEndCode::BodyEnded, 1).await;
    assert_eq!(shared.placement().await, TaskPlacement::SharesProcess);
}

#[tokio::test]
async fn a_crash_alone_proves_the_task_and_its_next_attempts_run_alone() {
    let shared = Shared::new().await;
    shared.incident().await;
    let alone = shared.one_attempt_alone().await;
    let crash = SeatEndCode::CrashedAloneInFreshChildProcess;
    shared.end(&alone, crash, 1).await;
    match shared.placement().await {
        TaskPlacement::RunsAlone {
            cause:
                AloneCause::Found {
                    by,
                    task_run_id,
                    runs_without_crash,
                },
            ..
        } => {
            assert_eq!(by, FoundBy::CrashedAlone);
            assert_eq!(task_run_id, alone.task_run_id);
            assert_eq!(runs_without_crash, 0);
        }
        other => panic!("the task runs alone: {other:?}"),
    }
    let counted = shared.one_attempt_alone().await;
    assert_eq!(counted.sent_alone, SentAlone::Counted);
}

/// The worker of a test dies. Its recovery ends the run through the same statement as every
/// end, so the test is settled there: it proved nothing, and the task owes it again.
#[tokio::test]
async fn a_test_whose_worker_died_is_owed_again() {
    let shared = Shared::new().await;
    shared.incident().await;
    let lost = shared.one_attempt_alone().await;
    shared.end(&lost, SeatEndCode::WorkerLost, 2).await;
    assert_eq!(shared.runs_left().await, Some(1));

    let again = shared.one_attempt_alone().await;
    shared.end(&again, SeatEndCode::BodyEnded, 1).await;
    assert_eq!(shared.placement().await, TaskPlacement::SharesProcess);
}

/// A waiting test that is cancelled never began. The one statement that deletes queue entries
/// settles it too.
#[tokio::test]
async fn a_test_that_is_cancelled_before_it_begins_is_owed_again() {
    let shared = Shared::new().await;
    shared.incident().await;
    shared.send(1).await;
    let claimed = shared.claim(shared.route, 1).await.remove(0);
    let _sent = shared.send_alone(&claimed).await;
    let status: String = sql::query_scalar(
        "SELECT write_status FROM perennial.perennial_end_task_run( \
             p_task_run_id => $1, p_retention_class_id => $2, p_ended_by => 3::smallint, \
             p_outcome => 3::smallint, p_error_code => 'TASK_CANCELLED')",
    )
    .bind(claimed.task_run_id)
    .bind(claimed.retention_class_id)
    .fetch_one(&shared.fx.pool)
    .await
    .expect("a cancel");
    assert_eq!(status, "APPLIED");
    assert_eq!(shared.runs_left().await, Some(1));
}

#[tokio::test]
async fn an_operator_sets_a_task_alone_and_shares_it_again() {
    let shared = Shared::new().await;
    let set = shared.fx.mint_id_at_db_now().await;
    assert!(matches!(
        shared.command(OperatorPlacement::RunAlone, set).await,
        Ok(PlaceTaskOutcome::Applied { .. })
    ));
    assert!(matches!(
        shared.command(OperatorPlacement::RunAlone, set).await,
        Ok(PlaceTaskOutcome::AlreadyApplied { .. })
    ));
    let alone = shared.one_attempt_alone().await;
    assert_eq!(alone.sent_alone, SentAlone::NotSent, "nothing is counted");
    shared.end(&alone, SeatEndCode::BodyEnded, 1).await;
    shared.incident().await;
    assert!(matches!(
        shared.placement().await,
        TaskPlacement::RunsAlone {
            cause: AloneCause::SetByOperator { .. },
            ..
        }
    ));

    assert!(matches!(
        shared.command(OperatorPlacement::ShareAgain, set).await,
        Err(TaskPlacementError::CommandIdReused { .. })
    ));
    let share = shared.fx.mint_id_at_db_now().await;
    assert!(matches!(
        shared.command(OperatorPlacement::ShareAgain, share).await,
        Ok(PlaceTaskOutcome::Applied { .. })
    ));
    assert_eq!(shared.placement().await, TaskPlacement::SharesProcess);
}

#[tokio::test]
async fn a_name_that_no_queued_task_has_is_refused() {
    let shared = Shared::new().await;
    for name in ["nobody", "db_step_task"] {
        assert!(matches!(
            read_task_placement(&shared.fx.core, LOG, name).await,
            Err(TaskPlacementError::TaskNotRegistered { .. })
        ));
    }
}
