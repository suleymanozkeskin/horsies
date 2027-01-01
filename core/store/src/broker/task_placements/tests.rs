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
    begin_attempt_batch, claim_attempts, send_attempts_alone, BeginAttemptItem,
    BeginAttemptOutcome, ClaimAttemptsRequest, ClaimRouteInput, ClaimToSendAlone, ClaimedAttempt,
    ClaimedPlacement, ReleaseAttemptOutcome, SendAloneOutcome, SentAlone, SkippedTaskNameIds,
};
use crate::broker::core_rows::StatementLog;
use crate::broker::enqueue_task::NoticeDrain;
use crate::broker::pools::{core_pool_for_test_url, transaction_mode_core_pool_for_test_url};
use crate::broker::registries::register_worker;
use crate::broker::terminalization::{end_task_runs_in_tx, EndBatchOptions, EndTaskRunItem};
use crate::feed::packed::decode_group;
use crate::history::enqueue::TaskSendItem;
use crate::test_support::isolation::{until_a_session_waits_for_a_lock, until_sessions_wait};
use crate::test_support::registries::registration_of;
use crate::test_support::registries::{empty_request, queued_task, uncapped_queue};
use crate::test_support::round_trip_ceilings::send_item;
use crate::test_support::sql;
use crate::test_support::task_send_fixture::{TaskSendFixture, RETRYING_TASK};
use perennial_core_db::db::{CheckoutClass, IsolationLevel};

use perennial_core_model::catalog::{AttemptEndedBy, SeatEndCode};
use perennial_core_model::core::config::bounded::ClaimLimit;
use perennial_core_model::core::declarations::{QueueDeclaration, SuspectedTasks};
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::events::feed_codes::FeedEventKind;

const LOG: StatementLog = StatementLog::Off;
const TASK: &str = "plain_task";

/// The fixture, with [`TASK`] declared shared async and the shared route of its queue.
struct Shared {
    fx: TaskSendFixture,
    route: ClaimRouteInput,
    alone: ClaimRouteInput,
}

/// The id of the server process of `client`.
async fn pid_of(client: &tokio_postgres::Client) -> i32 {
    client
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .expect("the process of the session")
        .get(0)
}

/// How an attempt of a test ends.
#[derive(Clone, Copy)]
enum End {
    Body,
    CrashAlone,
    /// Alone in a fresh child process that passed its memory limit (exit 81).
    MemoryLimitAlone,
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
            Self::MemoryLimitAlone => EndFacts {
                exit_kind: Some(3),
                exit_value: Some(81),
                ..failed(
                    1,
                    SeatEndCode::MemoryLimitAloneInFreshChildProcess,
                    "ATTEMPT_PASSED_CHILD_MEMORY_LIMIT",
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
            registration: registration_of(&self.fx.core, self.fx.ids.worker_id).await,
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

    /// Whether no other session holds the entry of `claimed`.
    async fn is_entry_free(&self, claimed: &ClaimedAttempt) -> bool {
        sql::query_scalar::<i64>(
            "SELECT count(*) FROM ( \
                 SELECT 1 FROM perennial.perennial_attempt_queue WHERE task_run_id = $1 \
                 FOR UPDATE SKIP LOCKED) free",
        )
        .bind(claimed.task_run_id)
        .fetch_one(&self.fx.pool)
        .await
        .expect("a probe of the entry")
            == 1
    }

    /// Writes the entry of `moved` again until its row stands behind the one of `other` in the
    /// table. Each write puts the new row at another free place of the page.
    async fn move_behind(&self, moved: &ClaimedAttempt, other: &ClaimedAttempt) {
        for _write in 0..16 {
            let is_behind: bool = sql::query_scalar(
                "SELECT (SELECT ctid FROM perennial.perennial_attempt_queue WHERE task_run_id = $1) \
                      > (SELECT ctid FROM perennial.perennial_attempt_queue WHERE task_run_id = $2)",
            )
            .bind(moved.task_run_id)
            .bind(other.task_run_id)
            .fetch_one(&self.fx.pool)
            .await
            .expect("the places of the two rows");
            if is_behind {
                return;
            }
            self.execute(&format!(
                "UPDATE perennial.perennial_attempt_queue SET claims = claims \
                 WHERE task_run_id = '{}'",
                moved.task_run_id
            ))
            .await;
        }
        panic!("the row did not move behind the other one");
    }

    /// Waits until a session of this database waits for a lock.
    async fn until_one_waits(&self) {
        let observer = crate::test_support::connect(self.fx.pool.url()).await;
        until_a_session_waits_for_a_lock(&observer).await;
    }

    /// Waits until a client of this database waits for a lock of the session `pid` with a statement
    /// that names `table`. Another session can wait for the same lock: the server analyzes tables
    /// by itself.
    async fn until_one_waits_for(&self, pid: i32, table: &str) {
        let started = tokio::time::Instant::now();
        loop {
            let is_waited_for: bool = sql::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity \
                     WHERE datname = current_database() AND backend_type = 'client backend' \
                       AND wait_event_type = 'Lock' AND strpos(query, $2) > 0 \
                       AND $1 = ANY(pg_blocking_pids(pid)))",
            )
            .bind(pid)
            .bind(table)
            .fetch_one(&self.fx.pool)
            .await
            .expect("read the sessions that wait");
            if is_waited_for {
                return;
            }
            assert!(
                started.elapsed() < Duration::from_secs(30),
                "no session waited for the session {pid} within 30 s"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Waits until `count` sessions of this database wait for a lock.
    async fn until_waiting(&self, count: i64) {
        let observer = crate::test_support::connect(self.fx.pool.url()).await;
        until_sessions_wait(&observer, count).await;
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
        self.end_begun(claimed, end).await;
    }

    /// Ends the begun attempt `claimed` as `end` says.
    async fn end_begun(&self, claimed: &ClaimedAttempt, end: End) {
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

/// A test alone whose child process passed its memory limit proves the task, as a crash does,
/// and names its own cause (found_by 4). Before, the end was a crash, and the cause was
/// `CRASHED_ALONE`.
#[tokio::test]
async fn a_memory_limit_alone_proves_the_task_with_its_own_cause() {
    let shared = Shared::new().await;
    shared.incident().await;
    let alone = shared.one_attempt_alone().await;
    shared.end(&alone, End::MemoryLimitAlone).await;
    match shared.placement().await {
        TaskPlacement::RunsAlone {
            cause: AloneCause::Found {
                by, task_run_id, ..
            },
            ..
        } => {
            assert_eq!(by, FoundBy::PassedMemoryLimitAlone);
            assert_eq!(task_run_id, alone.task_run_id);
        }
        other @ (TaskPlacement::SharesProcess
        | TaskPlacement::OnTest { .. }
        | TaskPlacement::RunsAlone {
            cause: AloneCause::SetByOperator { .. },
            ..
        }) => panic!("the task runs alone: {other:?}"),
    }
    let groups: Vec<(Vec<u8>, i16)> =
        sql::query_as("SELECT events, event_count FROM perennial.perennial_feed_pending")
            .fetch_all(&shared.fx.pool)
            .await
            .expect("the pending feed groups");
    let placements: Vec<(i16, i16, Option<Uuid>)> = groups
        .iter()
        .flat_map(|(events, count)| decode_group(events, *count).expect("a group decodes"))
        .filter(|event| event.kind == FeedEventKind::TaskPlacementChanged)
        .map(|event| (event.code, event.detail, event.subject))
        .collect();
    assert_eq!(
        placements,
        [(3, 7, Some(alone.task_run_id))],
        "the feed names the memory limit with its own cause, 7"
    );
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
/// caused it on another worker. The suspected task keeps the tests that it owes and its count
/// of incidents, and the incident does not wait for its row.
#[tokio::test]
async fn an_incident_without_the_task_changes_nothing_of_it_and_does_not_lock_it() {
    let shared = Shared::new().await;
    shared.incident().await;
    shared.incident().await;
    let mut holder = crate::test_support::connect(shared.fx.pool.url()).await;
    let holder = holder.transaction().await.expect("a transaction");
    let _held = holder
        .execute(
            "SELECT 1 FROM perennial.perennial_task_names WHERE name = $1 FOR NO KEY UPDATE",
            &[&TASK],
        )
        .await
        .expect("the row of the task");
    let other = shared.fx.ids.task_names[RETRYING_TASK];
    let unrelated = async {
        shared.incident_of(&[]).await;
        shared.incident_of(&[other]).await;
    };
    tokio::time::timeout(Duration::from_secs(20), unrelated)
        .await
        .expect("an incident waits for no row of another task");
    holder.commit().await.expect("the release of the row");
    assert_eq!(shared.runs_left().await, Some(2));

    shared.incident().await;
    assert_eq!(shared.runs_left().await, Some(4), "the third incident");
}

/// The count of incidents falls when the task passes the 32 tests of the highest level. The
/// next incident asks for one test again. Below that level the count stays.
#[tokio::test]
async fn a_task_that_passes_its_32_tests_starts_again_at_one() {
    let shared = Shared::new().await;
    for (streak, next_incident_asks) in [(3, 8), (6, 1)] {
        shared
            .execute(&format!(
                "UPDATE perennial.perennial_task_names \
                 SET placement = 2, tests_owed = 1, incident_streak = {streak}, \
                     placed_at = perennial.perennial_now() \
                 WHERE name = '{TASK}'"
            ))
            .await;
        let last = shared.one_attempt_alone().await;
        shared.end(&last, End::Body).await;
        assert_eq!(shared.placement().await, TaskPlacement::SharesProcess);
        shared.incident().await;
        assert_eq!(shared.runs_left().await, Some(next_incident_asks));
    }
}

/// The hundredth run in sequence without a crash ends the placement, and the one before does
/// not.
#[tokio::test]
async fn the_hundredth_run_alone_without_a_crash_lets_the_task_share_again() {
    let shared = Shared::new().await;
    shared
        .execute(&format!(
            "UPDATE perennial.perennial_task_names \
             SET placement = 3, incident_streak = 6, runs_without_crash = 98, found_by = 1, \
                 found_in_task_run_id = '00000000-0000-0000-0000-000000000007', \
                 placed_at = perennial.perennial_now() \
             WHERE name = '{TASK}'"
        ))
        .await;
    let run_99 = shared.one_attempt_alone().await;
    shared.end(&run_99, End::Body).await;
    assert!(matches!(
        shared.placement().await,
        TaskPlacement::RunsAlone {
            cause: AloneCause::Found {
                runs_without_crash: 99,
                ..
            },
            ..
        }
    ));
    let run_100 = shared.one_attempt_alone().await;
    shared.end(&run_100, End::Body).await;
    assert_eq!(shared.placement().await, TaskPlacement::SharesProcess);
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

/// Two shared tasks of one queue, and the order of the ids of their names.
struct TwoTasks {
    low: &'static str,
    high: &'static str,
}

/// Registers two tasks and sends `count` runs of the one with the higher id, then one run of
/// the other. Every entry has the mark of a test. So the order of the runs is not the order
/// of the task names.
async fn marked_runs_against_the_order_of_the_names(shared: &Shared, count: usize) -> TwoTasks {
    register_two(shared, ["first", "second"], SuspectedTasks::TestAlone).await;
    let first_is_low: bool = sql::query_scalar(
        "SELECT (SELECT task_name_id FROM perennial.perennial_task_names WHERE name = 'first') \
              < (SELECT task_name_id FROM perennial.perennial_task_names WHERE name = 'second')",
    )
    .fetch_one(&shared.fx.pool)
    .await
    .expect("the ids");
    let two = match first_is_low {
        true => TwoTasks {
            low: "first",
            high: "second",
        },
        false => TwoTasks {
            low: "second",
            high: "first",
        },
    };
    for name in std::iter::repeat_n(two.high, count).chain([two.low]) {
        let item = TaskSendItem::new(name, shared.fx.period_14d_class, b"{}".to_vec());
        let _sent = send_item(&shared.fx, &item).await;
    }
    shared
        .execute("UPDATE perennial.perennial_attempt_queue SET sent_alone = 1")
        .await;
    shared
        .execute(&format!(
            "UPDATE perennial.perennial_task_names \
             SET placement = 2, incident_streak = 1, placed_at = perennial.perennial_now(), \
                 tests_open = CASE name WHEN '{}' THEN {count} ELSE 1 END \
             WHERE name IN ('first', 'second')",
            two.high
        ))
        .await;
    two
}

/// Holds the row of the lower task name while `writer` runs, and checks that the writer waits
/// for it before it holds the row of the higher one.
async fn waits_for_the_lower_name_first<T>(
    shared: &Shared,
    two: &TwoTasks,
    writer: impl std::future::Future<Output = T>,
) -> T {
    let mut holder = crate::test_support::connect(shared.fx.pool.url()).await;
    let holder = holder.transaction().await.expect("a transaction");
    let _held = holder
        .execute(
            "SELECT 1 FROM perennial.perennial_task_names WHERE name = $1 FOR NO KEY UPDATE",
            &[&two.low],
        )
        .await
        .expect("the lower row");
    let (answer, ()) = tokio::join!(writer, async {
        shared.until_one_waits().await;
        let is_free = shared.is_free(two.high).await;
        holder.commit().await.expect("the release of the lower row");
        assert!(is_free, "the writer holds a later row");
    });
    answer
}

/// A run stop with more than one end batch takes the rows of all its task names before the
/// first batch, in one order.
#[tokio::test]
async fn several_end_batches_lock_the_task_names_in_the_order_of_their_ids() {
    let shared = Shared::new().await;
    let two = marked_runs_against_the_order_of_the_names(&shared, 64).await;
    let ids: Vec<Uuid> = sql::query_scalar(
        "SELECT array_agg(task_run_id ORDER BY task_run_id) \
         FROM perennial.perennial_attempt_queue",
    )
    .fetch_one(&shared.fx.pool)
    .await
    .expect("the runs");
    let class = shared.fx.period_14d_class;
    let items: Vec<EndTaskRunItem> = ids
        .iter()
        .map(|&id| {
            EndTaskRunItem::cancelled(id, class, AttemptEndedBy::TaskRunCancel, "TASK_CANCELLED")
        })
        .collect();
    let deadline = shared.fx.core.worker_parent_work_deadline();
    let mut connection = shared
        .fx
        .core
        .checkout_before(CheckoutClass::Batch, deadline)
        .await
        .expect("a connection");
    let ended = waits_for_the_lower_name_first(&shared, &two, async {
        let mut tx = connection
            .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
            .await
            .expect("a transaction");
        let options = EndBatchOptions::default();
        let ended = end_task_runs_in_tx(&mut tx, LOG, None, &items, options, deadline)
            .await
            .expect("the ends");
        tx.commit(deadline).await.expect("the commit");
        ended
    })
    .await;
    assert_eq!(ended.results.len(), 65);
    let open: i64 =
        sql::query_scalar("SELECT sum(tests_open)::bigint FROM perennial.perennial_task_names")
            .fetch_one(&shared.fx.pool)
            .await
            .expect("the open tests");
    assert_eq!(open, 0);
}

/// The item of a begin batch for `attempt`, a run of a caller with no limit. Pure.
fn begin_item(attempt: &ClaimedAttempt) -> BeginAttemptItem {
    BeginAttemptItem {
        task_run_id: attempt.task_run_id,
        claim_generation: attempt.claim_generation,
        retention_class_id: attempt.retention_class_id,
        origin: 1,
        attempt: 1,
        deadline: None,
        deadline_scope: None,
        workflow_run_id: None,
        run_limit_id: None,
        limit_key_digest: None,
    }
}

/// A begin batch settles each attempt whose deadline passed with a statement of its own. It
/// takes the rows of their task names before the first one, in one order.
#[tokio::test]
async fn the_ends_of_a_begin_batch_lock_the_task_names_in_the_order_of_their_ids() {
    let shared = Shared::new().await;
    let two = marked_runs_against_the_order_of_the_names(&shared, 1).await;
    let claimed = shared.claim(shared.route, 2).await;
    assert_eq!(claimed.len(), 2);
    shared
        .execute(
            "UPDATE perennial.perennial_attempt_queue \
             SET deadline = perennial.perennial_now() - interval '1 minute'",
        )
        .await;
    let items: Vec<BeginAttemptItem> = claimed.iter().map(begin_item).collect();
    let worker_id = shared.fx.ids.worker_id;
    let drain = NoticeDrain::LeaveInOutbox;
    let begun = waits_for_the_lower_name_first(
        &shared,
        &two,
        begin_attempt_batch(&shared.fx.core, LOG, worker_id, &items, drain),
    )
    .await
    .expect("the begin");
    assert_eq!(begun.outcomes.len(), 2);
    let left: i64 = sql::query_scalar("SELECT count(*) FROM perennial.perennial_attempt_queue")
        .fetch_one(&shared.fx.pool)
        .await
        .expect("the entries");
    assert_eq!(left, 0, "both ended");
}

/// A begin batch settles two attempts, and only the first one was sent alone. Its update has
/// committed, and another writer takes the entry of the second attempt before the transaction
/// that settles them. That transaction waits for the entry before it holds the task name: a
/// writer that has the entry can lock the name next.
#[tokio::test]
async fn a_begin_batch_locks_its_entries_before_the_task_name_of_one_attempt() {
    let shared = Shared::new().await;
    shared.send(2).await;
    let mut claimed = shared.claim(shared.route, 2).await;
    claimed.sort_by_key(|attempt| attempt.task_run_id);
    let [alone, plain] = claimed.as_slice() else {
        panic!("two claims, not {}", claimed.len())
    };
    shared
        .execute(&format!(
            "UPDATE perennial.perennial_attempt_queue \
             SET deadline = perennial.perennial_now() - interval '1 minute', \
                 sent_alone = CASE WHEN task_run_id = '{}' THEN 1::smallint END",
            alone.task_run_id
        ))
        .await;
    shared
        .execute(
            "UPDATE perennial.perennial_task_names \
             SET placement = 2, incident_streak = 1, tests_open = 1, \
                 placed_at = perennial.perennial_now() \
             WHERE name = 'plain_task'",
        )
        .await;
    // A pool that has read no retention class yet: the transaction that settles the attempts
    // reads them first, so it stops at the gate before it reads or locks an entry.
    let pool = core_pool_for_test_url(shared.fx.pool.url());
    let mut gate = crate::test_support::connect(shared.fx.pool.url()).await;
    let gate_pid = pid_of(&gate).await;
    let gate = gate.transaction().await.expect("a transaction");
    gate.batch_execute("LOCK TABLE perennial.perennial_retention_classes IN ACCESS EXCLUSIVE MODE")
        .await
        .expect("the gate");
    let mut holder = crate::test_support::connect(shared.fx.pool.url()).await;
    let holder_pid = pid_of(&holder).await;
    let holder = holder.transaction().await.expect("a transaction");
    let items = [begin_item(alone), begin_item(plain)];
    let worker_id = shared.fx.ids.worker_id;
    let drain = NoticeDrain::LeaveInOutbox;
    let (begun, ()) = tokio::join!(
        begin_attempt_batch(&pool, LOG, worker_id, &items, drain),
        async {
            shared
                .until_one_waits_for(gate_pid, "perennial_retention_classes")
                .await;
            let _taken_after_the_update = holder
                .execute(
                    "SELECT 1 FROM perennial.perennial_attempt_queue WHERE task_run_id = $1 \
                     FOR UPDATE NOWAIT",
                    &[&plain.task_run_id],
                )
                .await
                .expect("the update of the begin has committed, so its entries are free");
            gate.commit().await.expect("the release of the gate");
            shared
                .until_one_waits_for(holder_pid, "perennial_attempt_queue")
                .await;
            let is_free = shared.is_free(TASK).await;
            holder.commit().await.expect("the release of the entry");
            assert!(
                is_free,
                "the begin holds the task name and waits for an entry"
            );
        }
    );
    assert_eq!(begun.expect("the begin").outcomes.len(), 2);
}

/// A begin in one transaction begins the attempt with the higher id and settles the one with
/// the lower id. Another writer holds the lower entry. The begin waits for it before it holds
/// the higher one: the renewal of the leases locks both in the order of their ids.
#[tokio::test]
async fn a_begin_in_one_transaction_locks_its_entries_in_the_order_of_their_ids() {
    let shared = Shared::new().await;
    shared.send(2).await;
    let mut claimed = shared.claim(shared.route, 2).await;
    claimed.sort_by_key(|attempt| attempt.task_run_id);
    let [passed, begins] = claimed.as_slice() else {
        panic!("two claims, not {}", claimed.len())
    };
    shared
        .execute(&format!(
            "UPDATE perennial.perennial_attempt_queue \
             SET deadline = perennial.perennial_now() - interval '1 minute' \
             WHERE task_run_id = '{}'",
            passed.task_run_id
        ))
        .await;
    let mut holder = crate::test_support::connect(shared.fx.pool.url()).await;
    let holder = holder.transaction().await.expect("a transaction");
    let _held = holder
        .execute(
            "SELECT 1 FROM perennial.perennial_attempt_queue WHERE task_run_id = $1 FOR UPDATE",
            &[&passed.task_run_id],
        )
        .await
        .expect("the entry");
    // A limited item with a deadline makes the begin one transaction.
    let limited = BeginAttemptItem {
        deadline: Some(chrono::Utc::now()),
        run_limit_id: Some(1),
        limit_key_digest: Some(Uuid::nil()),
        ..begin_item(passed)
    };
    let items = [limited, begin_item(begins)];
    let worker_id = shared.fx.ids.worker_id;
    let drain = NoticeDrain::LeaveInOutbox;
    let (begun, ()) = tokio::join!(
        begin_attempt_batch(&shared.fx.core, LOG, worker_id, &items, drain),
        async {
            shared.until_one_waits().await;
            let is_free = shared.is_entry_free(begins).await;
            holder.commit().await.expect("the release of the entry");
            assert!(is_free, "the begin holds the higher entry");
        }
    );
    let begun = begun.expect("the begin").outcomes;
    assert!(
        matches!(
            begun.get(&begins.task_run_id),
            Some(BeginAttemptOutcome::Begun { .. })
        ),
        "{begun:?}"
    );
    assert!(
        matches!(
            begun.get(&passed.task_run_id),
            Some(BeginAttemptOutcome::DeadlinePassed { .. })
        ),
        "{begun:?}"
    );
}

/// As the test above, for the begin in autocommit on a session with no planner settings of the
/// core, as behind PgBouncer. The table has the higher entry first, and the server reads it as
/// a whole: an update alone would lock in the order of the table.
#[tokio::test]
async fn a_begin_behind_a_pooler_locks_its_entries_in_the_order_of_their_ids() {
    let shared = Shared::new().await;
    shared.send(2).await;
    let mut claimed = shared.claim(shared.route, 2).await;
    claimed.sort_by_key(|attempt| attempt.task_run_id);
    let [low, high] = claimed.as_slice() else {
        panic!("two claims, not {}", claimed.len())
    };
    shared.move_behind(low, high).await;
    shared
        .execute(
            "DO $$ BEGIN \
                 EXECUTE format('ALTER DATABASE %I SET enable_indexscan = off', current_database()); \
                 EXECUTE format('ALTER DATABASE %I SET enable_bitmapscan = off', current_database()); \
             END $$",
        )
        .await;
    let pooled = transaction_mode_core_pool_for_test_url(shared.fx.pool.url(), 2);
    let mut holder = crate::test_support::connect(shared.fx.pool.url()).await;
    let holder = holder.transaction().await.expect("a transaction");
    let _held = holder
        .execute(
            "SELECT 1 FROM perennial.perennial_attempt_queue WHERE task_run_id = $1 FOR UPDATE",
            &[&low.task_run_id],
        )
        .await
        .expect("the entry");
    let items = [begin_item(high), begin_item(low)];
    let worker_id = shared.fx.ids.worker_id;
    let drain = NoticeDrain::LeaveInOutbox;
    let (begun, ()) = tokio::join!(
        begin_attempt_batch(&pooled, LOG, worker_id, &items, drain),
        async {
            shared.until_one_waits().await;
            let is_free = shared.is_entry_free(high).await;
            holder.commit().await.expect("the release of the entry");
            assert!(is_free, "the begin holds the higher entry");
        }
    );
    let begun = begun.expect("the begin").outcomes;
    assert_eq!(begun.len(), 2);
    assert!(
        begun
            .values()
            .all(|outcome| matches!(outcome, BeginAttemptOutcome::Begun { .. })),
        "{begun:?}"
    );
}

/// A deploy adds a cap to a queue while an attempt of it that was sent alone ends. The end
/// deletes the entry of the attempt and then locks the task name. A registration that locked
/// the task names before the running entries would hold the name and wait for the entry: a
/// deadlock.
#[tokio::test]
async fn a_registration_that_makes_a_pool_waits_for_no_task_name_that_an_end_needs() {
    let shared = Shared::new().await;
    shared.incident().await;
    let alone = shared.one_attempt_alone().await;
    let mut request = empty_request("a-new-cap");
    request.queues.push(QueueDeclaration {
        permit_limit: Some(4),
        ..uncapped_queue("default", 50)
    });
    request.cluster_settings.suspected_tasks = SuspectedTasks::KeepShared;
    let mut holder = crate::test_support::connect(shared.fx.pool.url()).await;
    let holder = holder.transaction().await.expect("a transaction");
    let _held = holder
        .execute(
            "SELECT 1 FROM perennial.perennial_task_names WHERE name = $1 FOR NO KEY UPDATE",
            &[&TASK],
        )
        .await
        .expect("the task name");
    // The first statement of the end does not wait: the attempt begins.
    shared
        .execute(&format!(
            "UPDATE perennial.perennial_attempt_queue SET state = 3, begun_at = claimed_at \
             WHERE task_run_id = '{}'",
            alone.task_run_id
        ))
        .await;

    let registration = async {
        let mut client = crate::test_support::connect(shared.fx.pool.url()).await;
        register_worker(&mut client, &request).await
    };
    let end = async {
        shared.until_waiting(1).await;
        shared.end_begun(&alone, End::Body).await;
    };
    let release = async {
        shared.until_waiting(2).await;
        holder.commit().await.expect("the release");
    };
    let (registered, (), ()) = tokio::join!(registration, end, release);

    let registered = registered.expect("the registration");
    assert_eq!(registered.queue_permit_pools.len(), 1);
}
