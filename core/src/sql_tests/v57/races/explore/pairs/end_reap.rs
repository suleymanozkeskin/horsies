//! A worker's end batch of two begun attempts against the reaper of that
//! worker. The setup sends two plain task runs, moves each to a begun first
//! attempt of the fixture's worker, gives the second a retry rule that lists
//! `ATTEMPT_LOST_WITH_WORKER`, and declares the worker dead. Session `worker`
//! ends both attempts completed in one end batch; session `reaper` reaps the
//! dead worker with the task-end releaser, which ends or retries its begun
//! attempts. The attempt rows fence the two.
//!
//! Checks after each order: each task run has at most one end, and exactly
//! one of an end or a live attempt entry; the worker's items are applied or
//! lost to the reaper; a reaper that returned marked the worker reaped.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use futures::future::BoxFuture;
use tokio_postgres::Client;
use uuid::Uuid;

use super::super::super::task_support::{
    plain_item, register_built_in_codes, retry_on_worker_loss, sent, take_entry,
};
use super::super::database::{IdleTransactionTimeout, WalkTemplate};
use super::super::walk::{FreezeMoves, WalkBounds};
use super::super::walk_pair::{walk_pair, WalkEnd};
use super::super::{Pair, Release, SessionEnd};
use super::{database_of, error_summary, walk_plan};
use perennial_core_db::db::step_gate::SessionIndex;
use perennial_core_model::core::lifecycle::AttemptFence;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::pools::{
    core_pool_for_test_url, open_pools_with_held_pump_for_test_url,
};
use perennial_core_store::broker::terminalization::{
    end_task_run_batch, EndBatchOptions, EndTaskRunItem, EndTaskRunItemOutcome,
    TerminalizationError,
};
use perennial_core_store::test_support::connect;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_worker::worker::recovery::{
    reap_unreaped_workers, ReapWorkersOptions, ReapWorkersReport, TaskEndDeadWorkerReleaser,
};

const SESSIONS: &[&str] = &["worker", "reaper"];
const WORKER_SESSION: SessionIndex = SessionIndex(0);
const REAPER_SESSION: SessionIndex = SessionIndex(1);

/// The attempts of the task runs of the pair: the first attempt leaves
/// attempts for a retry.
const MAX_ATTEMPTS: i16 = 3;

/// The most orders of the walk. Engine tuning: the walk of this pair runs
/// far fewer orders within its preemption bound; the limit only stops a
/// walk whose paths grew, and the report then says the walk was cut.
const ORDER_LIMIT: u64 = 3_000;

/// What one session returned.
#[derive(Debug)]
enum Outcome {
    /// The outcome of each item of the end batch, in item order.
    Worker(Result<Vec<EndTaskRunItemOutcome>, TerminalizationError>),
    Reaper(Result<ReapWorkersReport, perennial_core_store::broker::error::BrokerError>),
}

/// The facts of the setup that the sessions and the checks use.
struct EndReap {
    attempts: [AttemptFence; 2],
    class: i16,
    worker_id: i32,
}

impl Pair for EndReap {
    type Outcome = Outcome;

    fn session_names(&self) -> &'static [&'static str] {
        SESSIONS
    }

    fn run_session(&self, session: SessionIndex, url: &str) -> BoxFuture<'static, Outcome> {
        let url = url.to_owned();
        match session {
            WORKER_SESSION => {
                let items: Vec<EndTaskRunItem> = self
                    .attempts
                    .iter()
                    .map(|fence| {
                        EndTaskRunItem::worker_completed(*fence, self.class, Some(b"{}".to_vec()))
                    })
                    .collect();
                Box::pin(async move {
                    let pool = core_pool_for_test_url(&url);
                    let ended = end_task_run_batch(
                        &pool,
                        StatementLog::Off,
                        None,
                        &items,
                        EndBatchOptions::default(),
                        None,
                    )
                    .await;
                    Outcome::Worker(ended.map(|batch| {
                        batch
                            .results
                            .into_iter()
                            .map(|(_, outcome)| outcome)
                            .collect()
                    }))
                })
            }
            REAPER_SESSION => Box::pin(async move {
                let pool = core_pool_for_test_url(&url);
                let releaser =
                    TaskEndDeadWorkerReleaser::new(open_pools_with_held_pump_for_test_url(&url));
                let reaped = reap_unreaped_workers(
                    &pool,
                    StatementLog::Off,
                    ReapWorkersOptions::default(),
                    Some(&releaser),
                )
                .await;
                Outcome::Reaper(reaped)
            }),
            SessionIndex(other) => panic!("the pair has two sessions, not session {other}"),
        }
    }

    fn check<'a>(
        &'a self,
        observer: &'a Client,
        ends: &'a [SessionEnd<Outcome>],
        _releases: &'a [Release],
    ) -> BoxFuture<'a, Vec<String>> {
        Box::pin(async move {
            let mut failed = worker_failures(&ends[WORKER_SESSION.0]);
            let reaped = match &ends[REAPER_SESSION.0] {
                SessionEnd::Returned(Outcome::Reaper(Ok(report))) => {
                    let failure = report.failed_releases.first();
                    failed.extend(
                        failure
                            .map(|release| format!("reaper: a release failed: {}", release.cause)),
                    );
                    failure.is_none()
                }
                SessionEnd::Returned(Outcome::Reaper(Err(error))) => {
                    failed.push(format!("reaper: the reap failed: {}", error_summary(error)));
                    false
                }
                other @ (SessionEnd::Returned(_)
                | SessionEnd::Panicked(_)
                | SessionEnd::Stopped(_)
                | SessionEnd::NotRun) => {
                    failed.push(format!("reaper: the session ended as {other:?}"));
                    false
                }
            };
            for fence in &self.attempts {
                failed.extend(task_run_failures(observer, fence.task_run_id).await);
            }
            failed.extend(reaped_failures(observer, self.worker_id, reaped).await);
            failed
        })
    }
}

/// Each item of the worker's batch applied its end or lost its claim to the
/// reaper.
fn worker_failures(end: &SessionEnd<Outcome>) -> Vec<String> {
    let outcomes = match end {
        SessionEnd::Returned(Outcome::Worker(Ok(outcomes))) => outcomes,
        other @ (SessionEnd::Returned(_)
        | SessionEnd::Panicked(_)
        | SessionEnd::Stopped(_)
        | SessionEnd::NotRun) => return vec![format!("worker: the end batch ended as {other:?}")],
    };
    outcomes
        .iter()
        .enumerate()
        .filter_map(|(index, outcome)| match outcome {
            EndTaskRunItemOutcome::Applied { .. } | EndTaskRunItemOutcome::LostClaim { .. } => None,
            EndTaskRunItemOutcome::AlreadyApplied { .. }
            | EndTaskRunItemOutcome::SourceStateConflict { .. }
            | EndTaskRunItemOutcome::TaskAbsent
            | EndTaskRunItemOutcome::LeafNotMade { .. }
            | EndTaskRunItemOutcome::LeafGone { .. } => {
                Some(format!("worker: item {index} answered {outcome:?}"))
            }
        })
        .collect()
}

/// The task run has at most one end, and exactly one of an end or a live
/// attempt entry.
async fn task_run_failures(observer: &Client, task_run: Uuid) -> Vec<String> {
    let row = observer
        .query_one(
            "SELECT (SELECT count(*) FROM perennial.perennial_task_run_ends WHERE task_run_id = $1), \
                    (SELECT count(*) FROM perennial.perennial_attempt_queue WHERE task_run_id = $1)",
            &[&task_run],
        )
        .await
        .expect("read the end and the entries of a task run");
    let (end_rows, entries): (i64, i64) = (row.get(0), row.get(1));
    match (end_rows, entries) {
        (1, 0) | (0, 1) => Vec::new(),
        other => vec![format!(
            "task run {task_run}: (end rows, attempt entries) = {other:?}, not one of the two"
        )],
    }
}

async fn reaped_failures(observer: &Client, worker_id: i32, reaper_returned: bool) -> Vec<String> {
    let reaped: bool = observer
        .query_one(
            "SELECT reaped_at IS NOT NULL FROM perennial.perennial_workers WHERE worker_id = $1",
            &[&worker_id],
        )
        .await
        .expect("read the dead worker")
        .get(0);
    match (reaper_returned, reaped) {
        (true, false) => vec![format!(
            "the reaper returned and worker {worker_id} is not reaped"
        )],
        (true, true) | (false, true | false) => Vec::new(),
    }
}

/// A begun first attempt of a new plain task run of the fixture's worker.
async fn begun_attempt(fx: &TaskSendFixture, observer: &Client, tag: &str) -> AttemptFence {
    let mut item = plain_item(fx, tag);
    item.max_attempts = MAX_ATTEMPTS;
    let (task_run, _limit) = sent(fx, &item).await;
    take_entry(fx, observer, task_run, 3).await
}

/// A worker's end of its begun attempts and the reap of that dead worker,
/// in every order with at most two preemptions, end each task run once or
/// retry it once.
#[tokio::test]
async fn a_task_end_batch_and_the_reap_of_its_dead_worker_end_each_task_run_once() {
    if !super::OWN_PROCESS.runs_here() {
        return;
    }
    let fx = TaskSendFixture::new().await;
    let observer = connect(fx.pool.url()).await;
    register_built_in_codes(&observer).await;
    let completed = begun_attempt(&fx, &observer, "end-reap-ended").await;
    let retried = begun_attempt(&fx, &observer, "end-reap-retried").await;
    retry_on_worker_loss(&observer, retried.task_run_id).await;
    let declared = observer
        .execute(
            "UPDATE perennial.perennial_workers SET dead_at = greatest(perennial.perennial_now(), alive_at) \
             WHERE worker_id = $1 AND dead_at IS NULL",
            &[&fx.ids.worker_id],
        )
        .await
        .expect("declare the worker dead");
    assert_eq!(declared, 1);
    let pair = EndReap {
        attempts: [completed, retried],
        class: fx.period_14d_class,
        worker_id: fx.ids.worker_id,
    };
    let bounds = WalkBounds {
        preemptions: 2,
        freezes: FreezeMoves::Off,
    };
    let url = fx.pool.url().to_owned();
    let plan = walk_plan(
        &observer,
        &url,
        bounds,
        IdleTransactionTimeout::ServerValue,
        ORDER_LIMIT,
        WalkEnd::AllOrders,
    )
    .await;
    fx.core.close();
    drop(observer);
    let template = WalkTemplate::seal(database_of(&url)).await;
    let report = walk_pair("task end batch x dead-worker reap", &pair, &template, plan).await;
    println!("{}", report.text());
    assert!(report.orders > 1, "{}", report.text());
    assert!(report.findings.is_empty(), "{}", report.text());
}
