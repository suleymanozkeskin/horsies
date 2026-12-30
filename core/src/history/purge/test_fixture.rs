//! The fixture of the purge tests: a range pinned by an open run, with ended
//! trees around it, over real workflow trees that the graph engine writes (a
//! parent with a task step and a child workflow with one task step: two
//! workflow runs and two task runs, with their steps, outcomes, events and
//! ends).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use serde_json::json;
use tokio_postgres::Client;
use uuid::Uuid;

use super::leaf_upkeep::{ensure_leaf_indexes, LeafIndexes};
use super::range::{list_purge_ranges, RangeLeaves};
use super::seal::{seal_range, SealStep};
use super::{run_purge_pass, PurgeEnd, PurgeOptions, PurgePlaces, PurgedCounts, RangePurgeOutcome};
use crate::broker::core_rows::StatementLog;
use crate::broker::enqueue_task::NoticeDrain;
use crate::broker::partition_maintenance::{close_eligible_ranges, ensure_partition_coverage};
use crate::broker::pools::session_core_pool_for_test_url;
use crate::broker::workflow_reads::{
    read_workflow_run, WorkflowAbsenceReason, WorkflowReadOutcome,
};
use crate::history::commands::{CloseOptions, CoverageOptions};
use crate::history::errors::HistoryError;
use crate::history::identity::uuid7::mint_task_id_at;
use crate::history::names::{ALL_FACT_TABLES, TASK_FACT_TABLES};
use crate::workflow_engine::graph_runtime::{
    ChildAtParentEnd, GraphBlueprint, GraphChildNodeSpec, GraphEdge, GraphEndRule, GraphNodeSpec,
    GraphTaskNodeSpec,
};
use crate::workflow_engine::port_tests::support::{
    GraphTestHarness, HarnessConfig, RunningTestAttempt, TaskHandlerOutcome, WorkflowSpecConfig,
};
use crate::workflow_engine::start::{
    prepare_workflow_start, PrepareWorkflowStartConfig, WorkflowStartItem,
};
use crate::workflow_engine::start_statement::{start_workflow, StartMode};
use perennial_core_db::db::CorePool;
use perennial_core_model::catalog::WorkflowRunState;

/// A parent with a task step, then a child workflow.
pub(crate) const MAIN: &str = "wf.main";
/// A child with one task step.
pub(crate) const CHILD: &str = "wf.child";
/// A workflow whose one task step stays running: the run that pins the range.
pub(crate) const HOLD: &str = "wf.hold";
/// A parent that ends while the child that it released is still open.
pub(crate) const KEEP: &str = "wf.keep";
/// The most passes that a test runs until the purge has no work left.
pub(crate) const PASS_LIMIT: usize = 20;
/// A day, in seconds, on the test clock.
pub(crate) const DAY_SECONDS: i64 = 86_400;
/// Past the 14 day period of the harness classes.
pub(crate) const PAST_PERIOD_DAYS: i64 = 15;

/// The rows of one tree: the ids of its workflow runs and of the task runs
/// that they own.
#[derive(Debug, Clone)]
pub(crate) struct Members {
    pub(crate) workflow_runs: Vec<Uuid>,
    pub(crate) task_runs: Vec<Uuid>,
}

/// A harness with one range pinned by an open run, ended trees around it,
/// and a tree that ended inside its period.
pub(crate) struct PinnedLeaf {
    pub(crate) h: GraphTestHarness,
    pub(crate) pool: CorePool,
    pub(crate) ended: Vec<Uuid>,
    pub(crate) pinning: Uuid,
    pub(crate) fresh: Uuid,
    pub(crate) running: Vec<RunningTestAttempt>,
}

pub(crate) fn single_task(task: &'static str) -> GraphBlueprint {
    GraphBlueprint {
        nodes: vec![GraphNodeSpec::task(
            1,
            "only",
            GraphTaskNodeSpec::new(task),
            vec![],
        )],
        end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
    }
}

pub(crate) fn parent_with_child() -> GraphBlueprint {
    GraphBlueprint {
        nodes: vec![
            GraphNodeSpec::task(1, "first", GraphTaskNodeSpec::new("t.a"), vec![]),
            GraphNodeSpec::child(
                2,
                "kid",
                GraphChildNodeSpec::new(CHILD),
                vec![GraphEdge::succeeded(1)],
            ),
        ],
        end: GraphEndRule::all_of(Some(2), vec![GraphEdge::succeeded(2)]),
    }
}

/// A parent of one node: a child ([`HOLD`], which stays open) that runs on
/// after the parent ended. The parent ends when an operator cancels it, and
/// the cancel releases the child.
pub(crate) fn parent_releasing_child() -> GraphBlueprint {
    GraphBlueprint {
        nodes: vec![GraphNodeSpec::child(
            1,
            "released",
            GraphChildNodeSpec {
                when_parent_ends: ChildAtParentEnd::KeepRunning,
                ..GraphChildNodeSpec::new(HOLD)
            },
            vec![],
        )],
        end: GraphEndRule::all_of(None, vec![GraphEdge::ended(1)]),
    }
}

pub(crate) async fn harness() -> GraphTestHarness {
    let cfg = HarnessConfig::default()
        .with_workflow(WorkflowSpecConfig::graph(HOLD))
        .with_workflow(WorkflowSpecConfig::graph(KEEP));
    let mut h = GraphTestHarness::new(cfg).await;
    h.register_builder(MAIN, 1, |_| Ok(parent_with_child()));
    h.register_builder(CHILD, 1, |_| Ok(single_task("t.b")));
    h.register_builder(HOLD, 1, |_| Ok(single_task("t.slow")));
    h.register_builder(KEEP, 1, |_| Ok(parent_releasing_child()));
    h.on_task("t.slow", |_| TaskHandlerOutcome::LeaveRunning);
    h.install_test_clock().await;
    h
}

pub(crate) async fn move_clock_past_the_period(h: &GraphTestHarness) {
    h.advance_clock(PAST_PERIOD_DAYS * DAY_SECONDS).await;
}

/// The seconds from `now` to one hour after the end of its day (UTC). Pure.
pub(crate) fn seconds_past_the_day(now: DateTime<Utc>) -> i64 {
    DAY_SECONDS - now.timestamp().rem_euclid(DAY_SECONDS) + 3_600
}

/// Moves the clock to one hour after the end of the current day: the range of the day has
/// ended, and the close pass closes it. A move by a fixed time depends on the hour of the
/// start: 25 hours from 23:03 end three minutes after the end of the next day too, and the
/// close pass leaves a range open for the first five minutes after its end
/// ([`CloseOptions::max_id_skew`]).
pub(crate) async fn move_clock_past_the_day(h: &GraphTestHarness) {
    let now: DateTime<Utc> =
        h.db.client()
            .query_one("SELECT perennial.perennial_now()", &[])
            .await
            .expect("read the database clock")
            .get(0);
    h.advance_clock(seconds_past_the_day(now)).await;
}

impl PinnedLeaf {
    /// `ended_trees` trees of [`MAIN`] that end, one run of [`HOLD`] that
    /// stays open, and one more tree of [`MAIN`] that ends only after the
    /// clock moved past the period.
    pub(crate) async fn new(ended_trees: usize) -> PinnedLeaf {
        let h = harness().await;
        let mut ended = Vec::new();
        for _ in 0..ended_trees {
            ended.push(h.start_graph(MAIN, 1, br#"{}"#).await);
        }
        let pinning = h.start_graph(HOLD, 1, br#"{}"#).await;
        let report = h.drive_until_quiescent(None, 80).await;
        assert_eq!(report.running_attempts.len(), 1, "the pinning attempt runs");
        for root in &ended {
            assert_eq!(
                h.read_run(*root, None).await.run.state,
                WorkflowRunState::Completed
            );
        }

        let fresh = h.start_graph(MAIN, 1, br#"{}"#).await;
        move_clock_past_the_period(&h).await;
        let _ = h.drive_until_quiescent(None, 80).await;
        assert_eq!(
            h.read_run(fresh, None).await.run.state,
            WorkflowRunState::Completed
        );

        let pool = session_core_pool_for_test_url(h.db.url(), 4);
        PinnedLeaf {
            running: report.running_attempts,
            h,
            pool,
            ended,
            pinning,
            fresh,
        }
    }

    pub(crate) fn client(&self) -> &Client {
        self.h.db.client()
    }

    pub(crate) async fn purge(&self, options: &PurgeOptions) -> Vec<RangePurgeOutcome> {
        purge_until_idle(&self.pool, options).await
    }

    /// Opens the leaves of the current day and the days ahead (the coverage
    /// pass of a worker), then starts one run of [`MAIN`] whose id is born at
    /// the database clock: it lands in the current range, not in the pinned
    /// one.
    pub(crate) async fn start_in_the_current_range(&self) -> Uuid {
        ensure_partition_coverage(&self.pool, StatementLog::Off, &CoverageOptions::default())
            .await
            .expect("a coverage pass");
        let now: DateTime<Utc> = self
            .client()
            .query_one("SELECT perennial.perennial_now()", &[])
            .await
            .expect("read the database clock")
            .get(0);
        let id = mint_task_id_at(now.timestamp_millis()).expect("an id at the database clock");
        let mut item = WorkflowStartItem::new(MAIN, None, self.h.workflow_class_id, b"{}".to_vec());
        item.workflow_run_id = Some(id);
        let prepared =
            prepare_workflow_start(&item, &PrepareWorkflowStartConfig::default()).expect("a start");
        let _started = start_workflow(
            &self.h.pool,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prepared,
            StartMode::Fresh,
        )
        .await
        .expect("a start in the current range");
        id
    }

    /// Seals every range that qualifies and builds its indexes, and deletes
    /// nothing: the setup of a test that holds a transaction open before the
    /// first purge pass (an index build waits for older transactions). A range
    /// that the seal closes (no live work) is sealed again as a range that
    /// closed late.
    pub(crate) async fn seal_and_index(&self) {
        let options = PurgeOptions::default();
        for _round in 0..4 {
            let ranges = list_purge_ranges(&self.pool, StatementLog::Off)
                .await
                .expect("the candidate ranges");
            let mut closed_a_range = false;
            for range in &ranges {
                let leaves = RangeLeaves::of(range).expect("the leaves of the range");
                let step = seal_range(&self.pool, StatementLog::Off, range, &leaves)
                    .await
                    .expect("the seal");
                match step {
                    SealStep::Ready(_) => {
                        let indexes = ensure_leaf_indexes(
                            &self.pool,
                            StatementLog::Off,
                            range,
                            &leaves,
                            &options,
                        )
                        .await
                        .expect("the indexes");
                        assert!(matches!(indexes, LeafIndexes::Ready { .. }), "{indexes:?}");
                    }
                    SealStep::Closed => closed_a_range = true,
                    SealStep::LockHeldByAnotherSession | SealStep::NoLongerEligible => {
                        panic!("the seal of range {} did not run: {step:?}", range.range_id);
                    }
                }
            }
            if !closed_a_range {
                return;
            }
        }
        panic!("the ranges were still closing after four rounds");
    }

    /// Ends the pinning run: its task finishes and the run completes.
    pub(crate) async fn end_the_pinning_run(&self) {
        for running in &self.running {
            let one = TaskHandlerOutcome::ok_json(&json!(1));
            self.h.finish_running_attempt(running, one, None).await;
        }
        let _ = self.h.drive_until_quiescent(None, 40).await;
        assert_eq!(
            self.h.read_run(self.pinning, None).await.run.state,
            WorkflowRunState::Completed
        );
    }
}

/// Whether the next pass can have work in the range of `outcome`: this pass
/// changed the range, or it spent its bound before the last candidate.
fn has_more_work(outcome: &RangePurgeOutcome) -> bool {
    let bound_spent = matches!(
        outcome,
        RangePurgeOutcome::Purged(purged) if purged.end == PurgeEnd::BoundSpent
    );
    outcome.did_work() || bound_spent
}

/// Runs the passes of one worker until one does no work. Returns every range
/// outcome, or the error of the first range or run that a pass could not
/// purge.
pub(crate) async fn try_purge_until_idle(
    pool: &CorePool,
    options: &PurgeOptions,
) -> Result<Vec<RangePurgeOutcome>, HistoryError> {
    let mut places = PurgePlaces::default();
    let mut outcomes = Vec::new();
    for _ in 0..PASS_LIMIT {
        let report = run_purge_pass(pool, StatementLog::Off, options, &mut places).await?;
        if let Some(failure) = report.failures.into_iter().next() {
            return Err(failure.error);
        }
        let worked = report.ranges.iter().any(has_more_work);
        outcomes.extend(report.ranges);
        if !worked {
            return Ok(outcomes);
        }
    }
    panic!("the purge still had work after {PASS_LIMIT} passes: {outcomes:?}");
}

/// Runs passes until one does no work. Returns every range outcome.
pub(crate) async fn purge_until_idle(
    pool: &CorePool,
    options: &PurgeOptions,
) -> Vec<RangePurgeOutcome> {
    try_purge_until_idle(pool, options)
        .await
        .expect("a purge pass")
}

/// The retention class of the range that a pass purged, when it purged one.
pub(crate) fn purged_class_of(outcome: &RangePurgeOutcome) -> Option<i16> {
    match outcome {
        RangePurgeOutcome::Purged(purged) => Some(purged.retention_class_id),
        RangePurgeOutcome::SealLockHeldByAnotherSession { .. }
        | RangePurgeOutcome::ClosedWithoutLiveWork { .. }
        | RangePurgeOutcome::NoLongerEligible { .. }
        | RangePurgeOutcome::LeafNotAttached { .. }
        | RangePurgeOutcome::IndexBuildWaitedForOlderTransactions { .. }
        | RangePurgeOutcome::IndexWorkHeldByAnotherWorker { .. } => None,
    }
}

pub(crate) fn purged_counts(outcomes: &[RangePurgeOutcome]) -> PurgedCounts {
    outcomes
        .iter()
        .fold(PurgedCounts::default(), |total, outcome| match outcome {
            RangePurgeOutcome::Purged(purged) => total.plus(purged.counts),
            RangePurgeOutcome::SealLockHeldByAnotherSession { .. }
            | RangePurgeOutcome::ClosedWithoutLiveWork { .. }
            | RangePurgeOutcome::NoLongerEligible { .. }
            | RangePurgeOutcome::LeafNotAttached { .. }
            | RangePurgeOutcome::IndexBuildWaitedForOlderTransactions { .. }
            | RangePurgeOutcome::IndexWorkHeldByAnotherWorker { .. } => total,
        })
}

pub(crate) async fn members_of(client: &Client, root: Uuid) -> Members {
    let workflow_runs: Vec<Uuid> = client
        .query(
            "SELECT id FROM perennial.perennial_workflow_runs WHERE root_workflow_run_id = $1 ORDER BY id",
            &[&root],
        )
        .await
        .expect("read the workflow runs of a tree")
        .iter()
        .map(|row| row.get(0))
        .collect();
    let task_runs: Vec<Uuid> = client
        .query(
            "SELECT id FROM perennial.perennial_task_runs WHERE workflow_run_id = ANY($1) ORDER BY id",
            &[&workflow_runs],
        )
        .await
        .expect("read the task runs of a tree")
        .iter()
        .map(|row| row.get(0))
        .collect();
    Members {
        workflow_runs,
        task_runs,
    }
}

/// The rows of `members` over the 14 fact tables.
pub(crate) async fn rows_of(client: &Client, members: &Members) -> i64 {
    let mut total = 0_i64;
    for spec in ALL_FACT_TABLES {
        let is_task_table = TASK_FACT_TABLES
            .iter()
            .any(|task| task.table_name == spec.table_name);
        let ids = match is_task_table {
            true => &members.task_runs,
            false => &members.workflow_runs,
        };
        let sql = format!(
            "SELECT count(*) FROM perennial.{} WHERE {} = ANY($1)",
            spec.table_name, spec.id_column
        );
        let count: i64 = client
            .query_one(&sql, &[ids])
            .await
            .expect("count the rows of a tree")
            .get(0);
        total += count;
    }
    total
}

/// The state and the `purged_at` flag of the range that holds `run`.
pub(crate) async fn range_of(client: &Client, run: Uuid, class: i16) -> (i16, bool) {
    let row = client
        .query_one(
            "SELECT state, purged_at IS NOT NULL FROM perennial.perennial_partition_ranges \
             WHERE retention_class_id = $2 AND lower_id <= $1 AND upper_id > $1",
            &[&run, &class],
        )
        .await
        .expect("read the range of a run");
    (row.get(0), row.get(1))
}

/// The valid purge indexes on the leaves of class `class`.
/// The id of the range of `class` that holds `run`.
pub(crate) async fn range_id_of(client: &Client, run: Uuid, class: i16) -> i32 {
    client
        .query_one(
            "SELECT range_id FROM perennial.perennial_partition_ranges \
             WHERE retention_class_id = $2 AND lower_id <= $1 AND upper_id > $1",
            &[&run, &class],
        )
        .await
        .expect("read the range id of a run")
        .get(0)
}

/// The valid purge indexes on the leaves of class `class`.
pub(crate) async fn valid_purge_indexes(client: &Client, class: i16) -> i64 {
    client
        .query_one(
            "SELECT count(*) FROM pg_index i \
             JOIN pg_class c ON c.oid = i.indexrelid \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = 'perennial' AND c.relname LIKE $1 AND i.indisvalid",
            &[&format!("%\\_c{class}\\_%\\_purge\\_%")],
        )
        .await
        .expect("count the purge indexes")
        .get(0)
}

pub(crate) async fn absence_of(pool: &CorePool, class: i16, run: Uuid) -> WorkflowAbsenceReason {
    match read_workflow_run(pool, StatementLog::Off, run, Some(class), None)
        .await
        .expect("read a workflow run")
    {
        WorkflowReadOutcome::Absent(reason) => reason,
        WorkflowReadOutcome::Found(_) => panic!("run {run} is present"),
    }
}

/// The longest time that a step that must not wait for a held lock may take.
pub(crate) const NO_WAIT_LIMIT: Duration = Duration::from_secs(10);
/// The longest time that a test waits to see a backend blocked.
const BLOCKED_WAIT_LIMIT: Duration = Duration::from_secs(20);
/// The pause between two reads of `pg_stat_activity`.
const POLL: Duration = Duration::from_millis(10);

/// Runs `step` and fails the test when it takes longer than [`NO_WAIT_LIMIT`].
pub(crate) async fn finishes_without_waiting<T>(
    what: &str,
    step: impl std::future::Future<Output = T>,
) -> T {
    let started = Instant::now();
    let value = step.await;
    assert!(
        started.elapsed() < NO_WAIT_LIMIT,
        "{what} took {:?}: it waited for a held lock",
        started.elapsed()
    );
    value
}

pub(crate) async fn backend_pid(client: &Client) -> i32 {
    client
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .expect("read the backend pid")
        .get(0)
}

/// The backend that waits for a lock of the session `holder_pid`, once one
/// does.
async fn backend_blocked_by(observer: &Client, holder_pid: i32) -> i32 {
    let started = Instant::now();
    loop {
        let rows = observer
            .query(
                "SELECT pid FROM pg_stat_activity \
                 WHERE datname = current_database() AND $1 = ANY(pg_blocking_pids(pid))",
                &[&holder_pid],
            )
            .await
            .expect("read the blocked backends");
        if let Some(row) = rows.first() {
            return row.get(0);
        }
        assert!(
            started.elapsed() < BLOCKED_WAIT_LIMIT,
            "no backend waited for session {holder_pid} within {BLOCKED_WAIT_LIMIT:?}"
        );
        tokio::time::sleep(POLL).await;
    }
}

/// A purge that hangs in the middle of its delete batch: another session
/// holds the row of a task run of one ended tree, so the batch, which holds
/// its row locks, its run locks and the id range lock, waits for the delete
/// of that row.
pub(crate) struct BlockedPurge {
    holder: Client,
    observer: Client,
    purge: tokio::task::JoinHandle<Result<Vec<RangePurgeOutcome>, HistoryError>>,
    /// The server backend of the hanging batch.
    pub(crate) batch_backend: i32,
}

impl BlockedPurge {
    /// Starts the purge on its own pool and waits until its batch hangs.
    pub(crate) async fn start(leaf: &PinnedLeaf) -> BlockedPurge {
        leaf.seal_and_index().await;
        let victim = members_of(leaf.client(), leaf.ended[0]).await.task_runs[0];
        let holder = crate::test_support::connect(leaf.h.db.url()).await;
        let observer = crate::test_support::connect(leaf.h.db.url()).await;
        holder.batch_execute("BEGIN").await.expect("begin");
        holder
            .query(
                "SELECT id FROM perennial.perennial_task_runs WHERE id = $1 FOR UPDATE",
                &[&victim],
            )
            .await
            .expect("hold the row of a task run of an ended tree");
        let pool: Arc<CorePool> = Arc::new(session_core_pool_for_test_url(leaf.h.db.url(), 4));
        // Keep the intentionally blocked delete batch waiting while the test
        // checks every other path under heavy host load.
        let options = PurgeOptions {
            batch_statement_timeout: Duration::from_secs(60),
            ..PurgeOptions::default()
        };
        let purge = tokio::spawn(async move { try_purge_until_idle(&pool, &options).await });
        let batch_backend = backend_blocked_by(&observer, backend_pid(&holder).await).await;
        BlockedPurge {
            holder,
            observer,
            purge,
            batch_backend,
        }
    }

    /// Terminates the server backend of the hanging batch.
    pub(crate) async fn terminate_the_batch(&self) {
        let terminated: bool = self
            .observer
            .query_one("SELECT pg_terminate_backend($1)", &[&self.batch_backend])
            .await
            .expect("terminate the backend of the batch")
            .get(0);
        assert!(terminated, "the backend of the batch was gone");
    }

    /// Releases the row and returns the end of the purge task.
    pub(crate) async fn release(self) -> Result<Vec<RangePurgeOutcome>, HistoryError> {
        self.holder
            .batch_execute("ROLLBACK")
            .await
            .expect("release the row");
        self.purge.await.expect("the purge task")
    }
}

/// Runs `step` and fails if any PostgreSQL backend waits on a lock held by
/// `blocker_pid` while `step` executes. Unlike a wall-clock ceiling, this
/// checks the real lock graph and does not fail on a slow unblocked query
/// under heavy CPU load.
///
/// `step` is boxed before the returned future takes it. A step drives the
/// engine, and a debug build that keeps it inline in an `async fn` overruns
/// the 2 MiB stack of a test thread.
fn finishes_not_blocked_by<'a, T: 'a>(
    observer: &'a Client,
    blocker_pid: i32,
    what: &'a str,
    step: impl std::future::Future<Output = T> + 'a,
) -> impl std::future::Future<Output = T> + 'a {
    let mut step = Box::pin(step);
    async move {
        let mut tick = tokio::time::interval(POLL);
        loop {
            tokio::select! {
                value = &mut step => return value,
                _ = tick.tick() => {
                    let waiting: Vec<i32> = observer
                        .query(
                            "SELECT pid FROM pg_stat_activity \
                             WHERE datname = current_database() AND $1 = ANY(pg_blocking_pids(pid))",
                            &[&blocker_pid],
                        )
                        .await
                        .expect("read pg_blocking_pids")
                        .into_iter()
                        .map(|row| row.get(0))
                        .collect();
                    assert!(
                        waiting.is_empty(),
                        "{what} waited on lock held by backend {blocker_pid}: blocked pids {waiting:?}"
                    );
                }
            }
        }
    }
}

/// Every other path of the engine goes on beside a hanging batch: a close
/// pass answers busy at once, a second purge pass answers that another
/// session holds the lock, reads of the trees answer found, a new run starts
/// in the current range, and the run that pins the range ends.
pub(crate) async fn assert_other_paths_go_on(leaf: &PinnedLeaf, blocked: &BlockedPurge) {
    let class = leaf.h.workflow_class_id;
    let range_id = range_id_of(leaf.client(), leaf.pinning, class).await;
    let observer = &blocked.observer;
    let batch_backend = blocked.batch_backend;

    let close = finishes_not_blocked_by(observer, batch_backend, "the close pass", async {
        close_eligible_ranges(&leaf.pool, StatementLog::Off, &CloseOptions::default())
            .await
            .expect("a close pass")
    })
    .await;
    assert!(close.busy_count() >= 1, "{close:?}");

    let second = finishes_not_blocked_by(observer, batch_backend, "the second purge pass", async {
        run_purge_pass(
            &leaf.pool,
            StatementLog::Off,
            &PurgeOptions::default(),
            &mut PurgePlaces::default(),
        )
        .await
        .expect("a second pass")
    })
    .await;
    assert!(
        second.ranges.iter().any(|outcome| matches!(
            outcome,
            RangePurgeOutcome::Purged(purged)
                if purged.range_id == range_id
                    && purged.end == PurgeEnd::RangeLockHeldByAnotherSession
        )),
        "{second:?}"
    );

    for root in &leaf.ended {
        assert!(matches!(
            read_workflow_run(&leaf.h.pool, StatementLog::Off, *root, Some(class), None)
                .await
                .expect("a read"),
            WorkflowReadOutcome::Found(_)
        ));
    }
    let _started = finishes_not_blocked_by(
        observer,
        batch_backend,
        "a start in the current range",
        Box::pin(leaf.start_in_the_current_range()),
    )
    .await;
    finishes_not_blocked_by(
        observer,
        batch_backend,
        "the end of the pinning run",
        Box::pin(leaf.end_the_pinning_run()),
    )
    .await;
}
