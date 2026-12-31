//! The world of the task table: a database with one queue and the two workers of
//! the walk, the send of a run in each way, and the settling of a run.
//!
//! `task_calls` sends the events, and `task_rows` reads the states.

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

use futures::future::BoxFuture;
use uuid::Uuid;

use super::attempt_worker::{
    options_with_one_retry, AttemptWorker, ClaimsOfTheWorker, A_DELAY, FINAL_CODE, RETRIED_CODE,
};
use super::task_table::{
    task_events, task_table, Attempt, Canceller, Deadline, EndOfBody, LimitOfTask, OtherRun, Place,
    Row, Stop, TaskAnswer, TaskAt, TaskEvent, TaskState,
};
use super::walk::Machine;
use perennial_core_db::db::CorePool;
use perennial_core_model::catalog::engine_written_error_codes;
use perennial_core_model::core::declarations::{
    ClusterSettingsDeclaration, QueueDeclaration, RetentionClassDeclaration, RetentionFamily,
    RetentionKind, RunLimitBinding, RunLimitDeclaration, RunLimitScope, RunLimitWhenFull,
    TaskDeclaration, TaskOptionsSpec, TaskPlacement,
};
use perennial_core_model::core::defaults::DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::core::task::{DeadlineScope, SendOnce};
use perennial_core_store::broker::claims::{BeginAttemptItem, ClaimRouteInput, SkippedTaskNameIds};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::{
    send_task, NoticeDrain, SendItemOutcome, SendMode,
};
use perennial_core_store::broker::partition_maintenance::ensure_partition_coverage;
use perennial_core_store::broker::pools::{
    core_pool_for_test_url, open_pools_with_held_pump_for_test_url,
};
use perennial_core_store::broker::registries::{
    register_worker, RegisteredIds, RegistrationRequest, WorkerIdentity, TEST_CLAIM_LEASE,
    TEST_DEATH_SPAN, TEST_SETTLE_SPAN,
};
use perennial_core_store::broker::test_clock::INSTALL_TEST_CLOCK_SQL;
use perennial_core_store::history::commands::CoverageOptions;
use perennial_core_store::history::enqueue::{
    prepare_task_send, DeclaredRunLimitBinding, PrepareSendConfig, TaskSendDeadline, TaskSendDue,
    TaskSendItem,
};
use perennial_core_store::history::identity::uuid7::mint_task_id;
use perennial_core_store::test_support::TestDatabase;
use perennial_core_worker::worker::recovery::TaskEndDeadWorkerReleaser;

const QUEUE: &str = "walk";
const QUEUE_PRIORITY: i16 = 50;
/// The queue has a cap, so each claim takes a permit, and a permit that does
/// not come back shows. Test tuning: at most two attempts hold one at a time,
/// so no claim of the walk waits for a permit.
const QUEUE_CAP: i32 = 4;
const PLAIN_TASK: &str = "walk.plain";
const LIMITED_TASK: &str = "walk.limited";
const ONE_PLACE_LIMIT: &str = "walk.one_place";
const RETENTION: RetentionClassDeclaration = RetentionClassDeclaration {
    family: RetentionFamily::Task,
    kind: RetentionKind::Period { days: 14 },
};

/// A run has its first attempt and the one retry of its task's policy.
const MAX_ATTEMPTS: i16 = 2;
/// The lease of a claim: shorter than [`TaskEvent::TwoMinutesPass`].
const LEASE: Duration = Duration::from_secs(60);
/// The time from the due time of a send to its deadline: longer than every chain
/// of the walk without [`TaskEvent::ADayPasses`], and shorter than that day.
const TIME_TO_THE_DEADLINE: Duration = Duration::from_secs(22 * 3_600);
/// How long the idempotency key of a run stays after its end. No run of the
/// walk sends a key again, so the length decides nothing.
const KEY_STAYS_SECONDS: u64 = 3_600;

const WORKER_PID: i32 = 1;
const OTHER_WORKER_PID: i32 = 2;
/// Test tuning: a run of the walk settles in far fewer events.
const SETTLE_EVENTS: usize = 20;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SentDue {
    Now,
    /// After [`A_DELAY`].
    Later,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SentDeadline {
    WithNone,
    BeforeTheFirstAttempt,
}

/// How a run of the walk is sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct TaskStart {
    due: SentDue,
    deadline: SentDeadline,
    other: OtherRun,
}

impl TaskStart {
    /// The state of the run after its send. R08p: a run that is due takes a free
    /// place of its limit or joins the wait line. A later one comes to its limit
    /// at its due time.
    fn state(self) -> TaskState {
        let place = match (self.due, self.other) {
            (SentDue::Now, OtherRun::NoLimit | OtherRun::HasEnded) => Place::Due,
            (SentDue::Now, OtherRun::HoldsThePlace) => Place::InLine,
            (SentDue::Later, OtherRun::NoLimit) => Place::DueLater,
            (SentDue::Later, OtherRun::HoldsThePlace | OtherRun::HasEnded) => Place::ArrivesLater,
        };
        let deadline = match self.deadline {
            SentDeadline::WithNone => Deadline::NotSet,
            SentDeadline::BeforeTheFirstAttempt => Deadline::Ahead,
        };
        TaskState {
            at: TaskAt::Waits { place, deadline },
            attempt: Attempt::First,
            other: self.other,
        }
    }
}

/// Each way in which a run of a task with `limit` is sent, with its state after
/// the send. Pure.
pub(super) fn task_starts(limit: LimitOfTask) -> Vec<(TaskStart, TaskState)> {
    let others: &[OtherRun] = match limit {
        LimitOfTask::NoLimit => &[OtherRun::NoLimit],
        LimitOfTask::OnePlace => &[OtherRun::HoldsThePlace, OtherRun::HasEnded],
    };
    let mut starts = Vec::new();
    for &other in others {
        for due in [SentDue::Now, SentDue::Later] {
            for deadline in [SentDeadline::WithNone, SentDeadline::BeforeTheFirstAttempt] {
                let start = TaskStart {
                    due,
                    deadline,
                    other,
                };
                starts.push((start, start.state()));
            }
        }
    }
    starts
}

/// One run of the walk.
pub(super) struct TaskSubject {
    pub(super) run: Uuid,
    pub(super) claims: ClaimsOfTheWorker,
    /// Whether the worker was told to stop the attempt that it runs.
    pub(super) told_to_stop: Stop,
    /// Who cancelled the run first.
    pub(super) canceller: Option<Canceller>,
    /// The claim of the other run of the limit, for a task with a limit.
    pub(super) other: Option<BeginAttemptItem>,
}

pub(super) struct TaskWorld {
    pub(super) database: TestDatabase,
    pub(super) pool: Arc<CorePool>,
    pub(super) releaser: TaskEndDeadWorkerReleaser,
    /// The worker of each run that the walk looks at.
    pub(super) worker: AttemptWorker,
    /// The worker of the other run of the limit. It never dies.
    pub(super) other_worker: AttemptWorker,
    pub(super) isolated_route_id: i32,
    pub(super) retention_class_id: i16,
    limit: LimitOfTask,
}

impl TaskWorld {
    pub(super) async fn new(limit: LimitOfTask) -> Self {
        let database = perennial_core_store::test_support::installed_database().await;
        database
            .client()
            .batch_execute(INSTALL_TEST_CLOCK_SQL)
            .await
            .expect("install the test clock");
        let ids = register(&database, WORKER_PID).await;
        let ids_of_the_other = register(&database, OTHER_WORKER_PID).await;
        let pool = Arc::new(core_pool_for_test_url(database.url()));
        let _report =
            ensure_partition_coverage(&pool, StatementLog::Off, &CoverageOptions::default())
                .await
                .expect("the partitions of the walk");
        let releaser =
            TaskEndDeadWorkerReleaser::new(open_pools_with_held_pump_for_test_url(database.url()));
        let queue_id = ids.queues[QUEUE];
        let route = |execution_mode| ClaimRouteInput {
            route_id: ids.attempt_routes[&(queue_id, execution_mode)],
            queue_id,
            queue_priority: QUEUE_PRIORITY,
            execution_mode,
        };
        // The runs are sent on the shared route.
        let (shared, isolated) = (
            route(ExecutionMode::SharedAsync),
            route(ExecutionMode::Isolated),
        );
        let worker = |id| AttemptWorker {
            pool: Arc::clone(&pool),
            id,
            routes: vec![shared, isolated],
            lease: LEASE,
            skipped_tasks: SkippedTaskNameIds::none(),
        };
        Self {
            worker: worker(ids.worker_id),
            other_worker: worker(ids_of_the_other.worker_id),
            isolated_route_id: isolated.route_id,
            retention_class_id: ids.retention_classes[&RETENTION],
            releaser,
            limit,
            pool,
            database,
        }
    }

    pub(super) async fn teardown(self) {
        self.database.drop().await;
    }

    /// Runs one statement of the test on the connection of the test.
    pub(super) async fn execute(&self, sql: &str) {
        self.database
            .client()
            .batch_execute(sql)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    }

    fn item(&self, due: SentDue, deadline: SentDeadline) -> TaskSendItem {
        let (task, limit) = match self.limit {
            LimitOfTask::NoLimit => (PLAIN_TASK, None),
            LimitOfTask::OnePlace => (
                LIMITED_TASK,
                Some(DeclaredRunLimitBinding::whole(ONE_PLACE_LIMIT)),
            ),
        };
        let key = mint_task_id().expect("a key").to_string();
        let mut item = TaskSendItem::new(task, self.retention_class_id, b"1".to_vec());
        item.max_attempts = MAX_ATTEMPTS;
        item.once = Some(SendOnce::new(key, KEY_STAYS_SECONDS).expect("a valid key"));
        item.declared_run_limit = limit;
        item.due = match due {
            SentDue::Now => TaskSendDue::Immediate,
            SentDue::Later => TaskSendDue::AfterDelay(A_DELAY),
        };
        item.deadline = match deadline {
            SentDeadline::WithNone => None,
            SentDeadline::BeforeTheFirstAttempt => Some(TaskSendDeadline::AfterDue {
                duration: TIME_TO_THE_DEADLINE,
                scope: DeadlineScope::BeforeFirstAttempt,
            }),
        };
        item
    }

    async fn send_run(&self, item: &TaskSendItem) -> Uuid {
        let prepared =
            prepare_task_send(item, &PrepareSendConfig::default()).expect("a valid send");
        let sent = Box::pin(send_task(
            &self.pool,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prepared,
            SendMode::Fresh,
        ))
        .await
        .expect("the send");
        match sent.item {
            SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
            replayed @ SendItemOutcome::Replayed { .. } => {
                panic!("the send of a new key gives {replayed:?}")
            }
        }
    }

    /// Sends another run of the limited task. Its worker begins it, so it holds
    /// the place.
    async fn start_the_other_run(&self) -> BeginAttemptItem {
        let run = self
            .send_run(&self.item(SentDue::Now, SentDeadline::WithNone))
            .await;
        let claim = self
            .other_worker
            .claim_next()
            .await
            .expect("the other run is due");
        assert_eq!(claim.task_run_id, run, "the only open run");
        let begun = self.other_worker.begins(&claim).await;
        assert_eq!(begun, TaskAnswer::Begun, "the begin of the other run");
        claim
    }

    async fn start_task(&self, start: TaskStart) -> TaskSubject {
        // No open run is left, so the clock can go back to the server's.
        self.execute("UPDATE perennial.perennial_test_clock SET offset_by = interval '0'")
            .await;
        let other = match start.other {
            OtherRun::NoLimit => None,
            OtherRun::HoldsThePlace => Some(self.start_the_other_run().await),
            OtherRun::HasEnded => {
                let claim = self.start_the_other_run().await;
                let ended = self
                    .other_worker
                    .ends(&claim, EndOfBody::Completes, Stop::NotRequested)
                    .await;
                assert_eq!(ended, TaskAnswer::Applied, "the end of the other run");
                Some(claim)
            }
        };
        let run = self.send_run(&self.item(start.due, start.deadline)).await;
        TaskSubject {
            run,
            claims: ClaimsOfTheWorker::none_of(run, None, self.retention_class_id),
            told_to_stop: Stop::NotRequested,
            canceller: None,
            other,
        }
    }

    async fn settle_task(&self, mut subject: TaskSubject) -> Vec<String> {
        for _ in 0..SETTLE_EVENTS {
            let state = match self.read_task(&subject).await {
                Ok(state) => state,
                Err(unknown) => return vec![unknown],
            };
            let Some(event) = next_work(state) else {
                return self.left_behind().await;
            };
            let _answer = self.send_event(&mut subject, event).await;
        }
        vec![format!("the run does not end in {SETTLE_EVENTS} events")]
    }
}

/// The event that brings a run nearer to its end. `None`: the run has ended,
/// and so has the other run of its limit. Pure.
fn next_work(state: TaskState) -> Option<TaskEvent> {
    match (state.at, state.other) {
        (TaskAt::Waits { place, deadline }, _) => Some(match (place, deadline) {
            (Place::Due, Deadline::NotSet | Deadline::Ahead | Deadline::Cleared) => {
                TaskEvent::Claim
            }
            (Place::Due, Deadline::Passed) => TaskEvent::DeadlinePass,
            (Place::DueLater | Place::ArrivesLater, _) => TaskEvent::TwentyMinutesPass,
            (Place::Claimed, _) => TaskEvent::Begin,
            (Place::ClaimExpired, _) => TaskEvent::LeasePass,
            (Place::InLine, _) => TaskEvent::OtherRunEnds,
            (Place::Arrives, _) => TaskEvent::ArrivalPass,
        }),
        (TaskAt::Runs { .. }, _) => Some(TaskEvent::End(EndOfBody::Completes)),
        (TaskAt::Ended(_), OtherRun::HoldsThePlace) => Some(TaskEvent::OtherRunEnds),
        (TaskAt::Ended(_), OtherRun::NoLimit | OtherRun::HasEnded) => None,
    }
}

async fn register(database: &TestDatabase, pid: i32) -> RegisteredIds {
    let mut client = database.connect().await;
    Box::pin(register_worker(&mut client, &registration(pid)))
        .await
        .expect("register a worker of the walk")
}

fn registration(pid: i32) -> RegistrationRequest {
    let one_place = RunLimitBinding {
        limit_name: ONE_PLACE_LIMIT.to_owned(),
        scope: RunLimitScope::WholeLimit,
    };
    RegistrationRequest {
        worker: WorkerIdentity {
            pid,
            hostname: "walk-host".to_owned(),
            process_name: "walk-worker".to_owned(),
            capabilities: vec![1],
            death_span: TEST_DEATH_SPAN,
            settle_span: TEST_SETTLE_SPAN,
            claim_lease: TEST_CLAIM_LEASE,
            configuration:
                perennial_core_store::broker::registries::StartedConfiguration::NoProfile,
        },
        prefetch_buffer: 0,
        retention_classes: vec![RETENTION],
        error_codes: engine_written_error_codes()
            .into_iter()
            .chain([RETRIED_CODE, FINAL_CODE])
            .map(str::to_owned)
            .collect(),
        queues: vec![QueueDeclaration {
            name: QUEUE.to_owned(),
            priority: QUEUE_PRIORITY,
            permit_limit: Some(QUEUE_CAP),
            stripe_count: None,
        }],
        run_limits: vec![one_place_limit(ONE_PLACE_LIMIT)],
        tasks: vec![task(PLAIN_TASK, None), task(LIMITED_TASK, Some(one_place))],
        workflows: Vec::new(),
        workflow_versions: Vec::new(),
        code_schedules: perennial_core_model::core::declarations::CodeSchedules::NoSet,
        cluster_settings: ClusterSettingsDeclaration {
            stored_value_limit:
                perennial_core_model::core::declarations::StoredValueLimitDeclaration::AtMostBytes(
                    1_048_576,
                ),
            cluster_cap: None,
            worker_snapshot_days: 7,
            incident_record_days: 30,
            request_record_days: 7,
            batches_at_once: 4,
            lock_entries_for_other_apps: DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
            suspected_tasks: perennial_core_model::core::declarations::SuspectedTasks::TestAlone,
        },
    }
}

/// A run limit of one place for all its runs. A run that finds the place taken
/// waits, and the place is free at once when its holder ends.
pub(super) fn one_place_limit(name: &str) -> RunLimitDeclaration {
    RunLimitDeclaration {
        name: name.to_owned(),
        initial_max_open: 1,
        place_reuse: None,
        when_full: RunLimitWhenFull::Wait,
        key_field: None,
        scope: RunLimitScope::WholeLimit,
    }
}

fn task(name: &str, run_limit: Option<RunLimitBinding>) -> TaskDeclaration {
    TaskDeclaration {
        name: name.to_owned(),
        placement: TaskPlacement::Queued {
            queue_name: QUEUE.to_owned(),
            execution_mode: ExecutionMode::SharedAsync,
            run_limit,
            retention: Some(RETENTION.kind),
        },
        options: TaskOptionsSpec::from_encoded(options_with_one_retry()),
        published_value_names: Vec::new(),
    }
}

impl Machine for TaskWorld {
    type Start = TaskStart;
    type State = TaskState;
    type Event = TaskEvent;
    type Answer = TaskAnswer;
    type Subject = TaskSubject;

    fn starts(&self) -> Vec<(TaskStart, TaskState)> {
        task_starts(self.limit)
    }

    fn events(&self) -> Vec<TaskEvent> {
        task_events(self.limit)
    }

    fn table(&self, state: TaskState, event: TaskEvent) -> Row {
        task_table(state, event)
    }

    fn start(&self, start: TaskStart) -> BoxFuture<'_, TaskSubject> {
        Box::pin(self.start_task(start))
    }

    fn send<'a>(
        &'a self,
        subject: &'a mut TaskSubject,
        event: TaskEvent,
    ) -> BoxFuture<'a, TaskAnswer> {
        Box::pin(self.send_event(subject, event))
    }

    fn state<'a>(&'a self, subject: &'a TaskSubject) -> BoxFuture<'a, Result<TaskState, String>> {
        Box::pin(self.read_task(subject))
    }

    fn settle(&self, subject: TaskSubject) -> BoxFuture<'_, Vec<String>> {
        Box::pin(self.settle_task(subject))
    }

    fn clear(&self) -> BoxFuture<'_, ()> {
        Box::pin(self.delete_open_work())
    }
}
