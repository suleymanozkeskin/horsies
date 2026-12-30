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
    claim_attempts, send_attempts_alone, ClaimAttemptsRequest, ClaimRouteInput, ClaimToSendAlone,
    ClaimedAttempt, ClaimedPlacement, ReleaseAttemptOutcome, SendAloneOutcome, SentAlone,
    SkippedTaskNameIds,
};
use crate::broker::core_rows::StatementLog;
use crate::broker::enqueue_task::NoticeDrain;
use crate::broker::registries::register_worker;
use crate::history::enqueue::TaskSendItem;
use crate::test_support::isolation::until_a_session_waits_for_a_lock;
use crate::test_support::registries::{empty_request, queued_task, uncapped_queue};
use crate::test_support::round_trip_ceilings::send_item;
use crate::test_support::sql;
use crate::test_support::task_send_fixture::{TaskSendFixture, RETRYING_TASK};
use perennial_core_model::catalog::SeatEndCode;
use perennial_core_model::core::config::bounded::ClaimLimit;
use perennial_core_model::core::declarations::SuspectedTasks;
use perennial_core_model::core::task::execution::ExecutionMode;

const LOG: StatementLog = StatementLog::Off;
const TASK: &str = "plain_task";

/// The fixture, with [`TASK`] declared shared async and the shared route of its queue.
struct Shared {
    fx: TaskSendFixture,
    route: ClaimRouteInput,
    alone: ClaimRouteInput,
}

/// How an attempt of a test ends.
#[derive(Clone, Copy)]
enum End {
    Body,
    CrashAlone,
    TimeLimit,
    /// The recovery of another worker writes the end.
    WorkerLost,
}

/// The values that `perennial_end_task_run` takes for an [`End`].
struct EndFacts {
    ended_by: i16,
    outcome: i16,
    seat_end: SeatEndCode,
    exit_kind: Option<i16>,
    exit_value: Option<i32>,
    error_code: Option<&'static str>,
}

impl End {
    fn facts(self) -> EndFacts {
        let failed = |ended_by, seat_end, error_code| EndFacts {
            ended_by,
            outcome: 2,
            seat_end,
            exit_kind: None,
            exit_value: None,
            error_code: Some(error_code),
        };
        match self {
            Self::Body => EndFacts {
                ended_by: 1,
                outcome: 1,
                seat_end: SeatEndCode::BodyEnded,
                exit_kind: None,
                exit_value: None,
                error_code: None,
            },
            Self::CrashAlone => EndFacts {
                exit_kind: Some(1),
                exit_value: Some(9),
                ..failed(
                    1,
                    SeatEndCode::CrashedAloneInFreshChildProcess,
                    "ATTEMPT_CRASHED_ITS_CHILD_PROCESS",
                )
            },
            Self::TimeLimit => failed(1, SeatEndCode::TimeLimitAloneInOwnCode, "TASK_TIMEOUT"),
            Self::WorkerLost => failed(2, SeatEndCode::WorkerLost, "ATTEMPT_LOST_WITH_WORKER"),
        }
    }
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
                "UPDATE perennial.perennial_task_names SET execution_mode = 2 WHERE name = '{TASK}'"
            ))
            .await
            .expect("a shared task");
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
        self.incident_of(&[self.fx.ids.task_names[TASK]]).await;
    }

    /// The tasks `task_name_ids` stood in an incident.
    async fn incident_of(&self, task_name_ids: &[i32]) {
        self.execute(&format!(
            "SELECT perennial.perennial_suspect_tasks(ARRAY{task_name_ids:?}::integer[])"
        ))
        .await;
    }

    async fn send_alone(&self, claimed: &ClaimedAttempt) -> SendAloneOutcome {
        self.send_all_alone(std::slice::from_ref(claimed)).await[0]
    }

    /// The outcome of each of `claimed`, which go in one call.
    async fn send_all_alone(&self, claimed: &[ClaimedAttempt]) -> Vec<SendAloneOutcome> {
        let held: Vec<ClaimToSendAlone> = claimed
            .iter()
            .map(|attempt| ClaimToSendAlone {
                task_run_id: attempt.task_run_id,
                claim_generation: attempt.claim_generation,
            })
            .collect();
        let worker_id = self.fx.ids.worker_id;
        let drain = NoticeDrain::LeaveInOutbox;
        let outcomes = send_attempts_alone(&self.fx.core, LOG, worker_id, &held, drain)
            .await
            .expect("a send alone");
        held.iter()
            .map(|claim| outcomes[&claim.task_run_id])
            .collect()
    }

    /// Whether another session can lock the row of the task name `name` now.
    async fn is_free(&self, name: &str) -> bool {
        sql::query_scalar::<i64>(
            "SELECT count(*) FROM ( \
                 SELECT 1 FROM perennial.perennial_task_names WHERE name = $1 \
                 FOR NO KEY UPDATE SKIP LOCKED) free",
        )
        .bind(name)
        .fetch_one(&self.fx.pool)
        .await
        .expect("a probe of the row")
            == 1
    }

    /// Waits until a session of this database waits for a lock.
    async fn until_one_waits(&self) {
        let observer = crate::test_support::connect(self.fx.pool.url()).await;
        until_a_session_waits_for_a_lock(&observer).await;
    }

    /// One run of the task is moved to the isolated route and claimed there.
    async fn one_attempt_alone(&self) -> ClaimedAttempt {
        self.send(1).await;
        let claimed = self.claim(self.route, 1).await.remove(0);
        assert!(claimed.placement.leaves_shared_route());
        assert_eq!(
            self.send_alone(&claimed).await,
            SendAloneOutcome::Ended(ReleaseAttemptOutcome::Released)
        );
        self.claim(self.alone, 1).await.remove(0)
    }

    /// Begins `claimed` and ends it as `end` says.
    async fn end(&self, claimed: &ClaimedAttempt, end: End) {
        self.execute(&format!(
            "UPDATE perennial.perennial_attempt_queue SET state = 3, begun_at = claimed_at \
             WHERE task_run_id = '{}'",
            claimed.task_run_id
        ))
        .await;
        let facts = end.facts();
        let status: String = sql::query_scalar(
            "SELECT write_status FROM perennial.perennial_end_task_run( \
                 p_task_run_id => $1, p_retention_class_id => $2, p_ended_by => $3, \
                 p_outcome => $4, p_worker_id => $5, p_claim_generation => $6, \
                 p_attempt => 1::smallint, p_ended_how => $7, p_exit_kind => $8, \
                 p_exit_value => $9, p_error_code => $10)",
        )
        .bind(claimed.task_run_id)
        .bind(claimed.retention_class_id)
        .bind(facts.ended_by)
        .bind(facts.outcome)
        .bind(self.fx.ids.worker_id)
        .bind(claimed.claim_generation)
        .bind(facts.seat_end.to_db_code())
        .bind(facts.exit_kind)
        .bind(facts.exit_value)
        .bind(facts.error_code)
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

/// A task has as many open tests as it had incidents in sequence. Four claims that all read
/// "a test is owed" race for three tests: three attempts go alone, and the fourth begins where it
/// is and keeps its claim.
#[tokio::test]
async fn claims_of_a_suspected_task_send_as_many_attempts_alone_as_it_had_incidents() {
    let shared = Shared::new().await;
    shared.incident().await;
    shared.incident().await;
    assert_eq!(shared.runs_left().await, Some(2));
    shared.incident().await;
    shared.incident_of(&[]).await;
    assert_eq!(shared.runs_left().await, Some(4));
    shared.send(4).await;
    let claimed = shared.claim(shared.route, 4).await;
    assert!(claimed
        .iter()
        .all(|attempt| attempt.placement == ClaimedPlacement::OwesTest));
    let outcomes = shared.send_all_alone(&claimed).await;
    let shares: Vec<&ClaimedAttempt> = claimed
        .iter()
        .zip(&outcomes)
        .filter(|(_, outcome)| **outcome == SendAloneOutcome::Shares)
        .map(|(attempt, _)| attempt)
        .collect();
    assert_eq!(shares.len(), 1, "three incidents, three open tests");
    shared.end(shares[0], End::Body).await;
    assert_eq!(
        shared.runs_left().await,
        Some(4),
        "a shared run pays no test"
    );
    shared.send(1).await;
    let beside = shared.claim(shared.route, 1).await.remove(0);
    assert_eq!(beside.placement, ClaimedPlacement::BesideItsTests);

    let alone = shared.claim(shared.alone, 1).await.remove(0);
    assert_eq!(alone.sent_alone, SentAlone::Test);
    assert!(alone.sent_alone.needs_fresh_process());
    assert!(
        alone.placement.needs_proof_of_a_crash(),
        "also a retry on this route starts in a fresh process"
    );
}

#[tokio::test]
async fn a_test_that_ends_without_a_crash_is_paid_and_the_last_one_ends_the_test() {
    let shared = Shared::new().await;
    shared.incident().await;
    let alone = shared.one_attempt_alone().await;
    shared.end(&alone, End::Body).await;
    assert_eq!(shared.placement().await, TaskPlacement::SharesProcess);
}

#[tokio::test]
async fn a_crash_alone_proves_the_task_and_its_next_attempts_run_alone() {
    let shared = Shared::new().await;
    shared.incident().await;
    let alone = shared.one_attempt_alone().await;
    shared.end(&alone, End::CrashAlone).await;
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
        other @ (TaskPlacement::SharesProcess
        | TaskPlacement::OnTest { .. }
        | TaskPlacement::RunsAlone {
            cause: AloneCause::SetByOperator { .. },
            ..
        }) => panic!("the task runs alone: {other:?}"),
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
    shared.end(&lost, End::WorkerLost).await;
    assert_eq!(shared.runs_left().await, Some(1));

    let again = shared.one_attempt_alone().await;
    shared.end(&again, End::Body).await;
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
    shared.end(&alone, End::Body).await;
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

/// An incident says nothing about a task that did not stand in it: another task can have
/// caused it on another worker. The suspected task still owes its test.
#[tokio::test]
async fn an_incident_without_the_task_leaves_the_test_that_it_owes() {
    let shared = Shared::new().await;
    shared.incident().await;
    shared.incident_of(&[]).await;
    assert_eq!(shared.runs_left().await, Some(1), "wake-ups alone");
    let other = shared.fx.ids.task_names[RETRYING_TASK];
    shared.incident_of(&[other]).await;
    assert_eq!(shared.runs_left().await, Some(1), "another task");

    let alone = shared.one_attempt_alone().await;
    shared.end(&alone, End::CrashAlone).await;
    assert!(matches!(
        shared.placement().await,
        TaskPlacement::RunsAlone { .. }
    ));
}

/// A run that reached its time limit alone did not end its process: the test is passed. So a
/// task that always reaches its limit does not stay on test without end.
#[tokio::test]
async fn a_test_that_reached_its_time_limit_is_passed() {
    let shared = Shared::new().await;
    shared.incident().await;
    let alone = shared.one_attempt_alone().await;
    shared.end(&alone, End::TimeLimit).await;
    assert_eq!(shared.placement().await, TaskPlacement::SharesProcess);
}

/// A step attempt of a paused workflow run can wait for days. It gives its test back when it
/// is parked, and another attempt of the task makes the test.
#[tokio::test]
async fn a_parked_attempt_gives_its_test_back() {
    let shared = Shared::new().await;
    shared.incident().await;
    shared.send(1).await;
    let claimed = shared.claim(shared.route, 1).await.remove(0);
    let _sent = shared.send_alone(&claimed).await;
    let workflow_run = Uuid::from_u128(7);
    shared
        .execute(&format!(
            "UPDATE perennial.perennial_attempt_queue \
             SET origin = 4, step_seq = 1, workflow_run_id = '{workflow_run}' \
             WHERE task_run_id = '{}'",
            claimed.task_run_id
        ))
        .await;
    let parked: i32 = sql::query_scalar(
        "SELECT perennial.perennial_park_waiting_step_tasks($1, perennial.perennial_now())",
    )
    .bind(workflow_run)
    .fetch_one(&shared.fx.pool)
    .await
    .expect("a park");
    assert_eq!(parked, 1);

    let other = shared.one_attempt_alone().await;
    assert_eq!(other.sent_alone, SentAlone::Test);
    shared.end(&other, End::Body).await;
    assert_eq!(shared.placement().await, TaskPlacement::SharesProcess);
}

/// All claims of a pass go in one call. Each attempt of a task that runs alone moves; a claim
/// that the worker does not hold any more changes nothing.
#[tokio::test]
async fn one_call_sends_every_claim_of_a_task_that_runs_alone() {
    let shared = Shared::new().await;
    let set = shared.fx.mint_id_at_db_now().await;
    let _alone = shared.command(OperatorPlacement::RunAlone, set).await;
    shared.send(3).await;
    let mut claimed = shared.claim(shared.route, 3).await;
    claimed[2].claim_generation += 1;
    assert_eq!(
        shared.send_all_alone(&claimed).await,
        [
            SendAloneOutcome::Ended(ReleaseAttemptOutcome::Released),
            SendAloneOutcome::Ended(ReleaseAttemptOutcome::Released),
            SendAloneOutcome::Ended(ReleaseAttemptOutcome::LostClaim),
        ]
    );
    assert_eq!(shared.claim(shared.alone, 3).await.len(), 2);
}

/// A task that passed its test shares a process, and its count of incidents in sequence
/// stays. The command of the operator forgets it: the next incident asks for one test.
#[tokio::test]
async fn share_again_forgets_the_incidents_of_a_task_that_shares_a_process() {
    let shared = Shared::new().await;
    shared.incident().await;
    let alone = shared.one_attempt_alone().await;
    shared.end(&alone, End::Body).await;
    let share = shared.fx.mint_id_at_db_now().await;
    assert!(matches!(
        shared.command(OperatorPlacement::ShareAgain, share).await,
        Ok(PlaceTaskOutcome::Applied { .. })
    ));
    let again = shared.fx.mint_id_at_db_now().await;
    assert!(matches!(
        shared.command(OperatorPlacement::ShareAgain, again).await,
        Ok(PlaceTaskOutcome::AlreadyInTargetState { .. })
    ));
    shared.incident().await;
    assert_eq!(shared.runs_left().await, Some(1));
}

/// One command id for two tasks at the same time: the second call waits for the first, and
/// is refused by the name of its fault.
#[tokio::test]
async fn one_command_id_for_two_tasks_at_once_is_refused_for_the_second() {
    let shared = Shared::new().await;
    let id = shared.fx.mint_id_at_db_now().await;
    let mut first = crate::test_support::connect(shared.fx.pool.url()).await;
    let first = first.transaction().await.expect("a transaction");
    let row = first
        .query_one(
            "SELECT outcome FROM perennial.perennial_place_task( \
                 $1, $2, 21::smallint, 'a reason', interval '1 minute')",
            &[&id, &RETRYING_TASK],
        )
        .await
        .expect("the first command");
    assert_eq!(row.get::<_, String>(0), "APPLIED");

    let (second, ()) = tokio::join!(shared.command(OperatorPlacement::RunAlone, id), async {
        shared.until_one_waits().await;
        first.commit().await.expect("the commit of the first");
    });
    assert!(matches!(
        second,
        Err(TaskPlacementError::CommandIdReused { .. })
    ));
    assert_eq!(shared.placement().await, TaskPlacement::SharesProcess);
}

/// An incident that waits while a registration turns the tests off puts no task on test.
#[tokio::test]
async fn an_incident_beside_a_registration_that_turns_the_tests_off_suspects_nobody() {
    let shared = Shared::new().await;
    let mut registration = crate::test_support::connect(shared.fx.pool.url()).await;
    let registration = registration.transaction().await.expect("a transaction");
    registration
        .batch_execute(
            "SELECT 1 FROM perennial.perennial_task_names ORDER BY task_name_id FOR NO KEY UPDATE; \
             UPDATE perennial.perennial_cluster_settings SET suspected_tasks = 2;",
        )
        .await
        .expect("the writes of the registration");
    tokio::join!(shared.incident(), async {
        shared.until_one_waits().await;
        registration.commit().await.expect("the commit");
    });
    assert_eq!(shared.placement().await, TaskPlacement::SharesProcess);
}

/// Registers the two tasks of the lock order tests, in the order `names`.
async fn register_two(shared: &Shared, names: [&str; 2], suspected_tasks: SuspectedTasks) {
    let mut request = empty_request("lock-order");
    request.queues = vec![uncapped_queue("default", 50)];
    request.tasks = names
        .iter()
        .map(|name| queued_task(name, "default", ExecutionMode::SharedAsync))
        .collect();
    request.cluster_settings.suspected_tasks = suspected_tasks;
    let mut client = crate::test_support::connect(shared.fx.pool.url()).await;
    let _ids = register_worker(&mut client, &request)
        .await
        .expect("a registration");
}

/// A registration with `KEEP_SHARED` forgets what the engine suspects and found. A task that
/// an operator set alone stays alone, and a later incident suspects nobody.
#[tokio::test]
async fn a_registration_that_keeps_tasks_shared_forgets_all_but_the_placement_of_an_operator() {
    let shared = Shared::new().await;
    register_two(&shared, ["first", "second"], SuspectedTasks::TestAlone).await;
    let set = shared.fx.mint_id_at_db_now().await;
    let _alone = shared.command(OperatorPlacement::RunAlone, set).await;
    shared
        .execute(
            "UPDATE perennial.perennial_task_names \
             SET placement = 3, incident_streak = 6, runs_without_crash = 5, found_by = 1, \
                 found_in_task_run_id = '00000000-0000-0000-0000-000000000007', \
                 placed_at = perennial.perennial_now() \
             WHERE name = 'first'",
        )
        .await;
    register_two(&shared, ["first", "second"], SuspectedTasks::KeepShared).await;
    let found = read_task_placement(&shared.fx.core, LOG, "first").await;
    assert_eq!(found.expect("a placement"), TaskPlacement::SharesProcess);
    assert!(matches!(
        shared.placement().await,
        TaskPlacement::RunsAlone { .. }
    ));

    shared
        .execute(
            "SELECT perennial.perennial_suspect_tasks(array_agg(task_name_id)) \
             FROM perennial.perennial_task_names WHERE name IN ('first', 'second')",
        )
        .await;
    let later = read_task_placement(&shared.fx.core, LOG, "first").await;
    assert_eq!(later.expect("a placement"), TaskPlacement::SharesProcess);
}

/// Each writer of the task names locks the rows in the order of their ids. So a writer that
/// waits for the first row holds no later one, and two writers cannot wait for each other.
#[tokio::test]
async fn an_incident_and_a_registration_lock_the_task_names_in_the_order_of_their_ids() {
    let shared = Shared::new().await;
    register_two(&shared, ["first", "second"], SuspectedTasks::TestAlone).await;
    let ids: Vec<i32> = sql::query_scalar(
        "SELECT array_agg(task_name_id ORDER BY name) FROM perennial.perennial_task_names \
         WHERE name IN ('first', 'second')",
    )
    .fetch_one(&shared.fx.pool)
    .await
    .expect("the ids");
    let (low, high) = match ids[0] < ids[1] {
        true => ("first", "second"),
        false => ("second", "first"),
    };
    for suspected_tasks in [SuspectedTasks::TestAlone, SuspectedTasks::KeepShared] {
        let mut holder = crate::test_support::connect(shared.fx.pool.url()).await;
        let holder = holder.transaction().await.expect("a transaction");
        let _held = holder
            .execute(
                "SELECT 1 FROM perennial.perennial_task_names WHERE name = $1 FOR NO KEY UPDATE",
                &[&low],
            )
            .await
            .expect("the first row");
        tokio::join!(register_two(&shared, [high, low], suspected_tasks), async {
            shared.until_one_waits().await;
            assert!(
                shared.is_free(high).await,
                "a registration holds a later row"
            );
            holder.commit().await.expect("the release of the first row");
        });
    }
    register_two(&shared, [low, high], SuspectedTasks::TestAlone).await;

    let mut holder = crate::test_support::connect(shared.fx.pool.url()).await;
    let holder = holder.transaction().await.expect("a transaction");
    let _held = holder
        .execute(
            "SELECT 1 FROM perennial.perennial_task_names WHERE name = $1 FOR NO KEY UPDATE",
            &[&low],
        )
        .await
        .expect("the first row");
    let mut reversed = ids.clone();
    reversed.sort_unstable_by(|left, right| right.cmp(left));
    tokio::join!(shared.incident_of(&reversed), async {
        shared.until_one_waits().await;
        assert!(shared.is_free(high).await, "an incident holds a later row");
        holder.commit().await.expect("the release of the first row");
    });
}
