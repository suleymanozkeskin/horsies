//! A worker's turn of a begun wake-up, which ends with the release of the
//! wake-up, against the reaper of that worker. The setup claims and begins
//! the wake-up for the worker and then declares the worker dead, as another
//! worker does once the heartbeat of a frozen worker stops. Session `worker`
//! runs the turn; session `reaper` reaps the dead worker
//! (`reap_unreaped_workers`), which releases the same wake-up with the same
//! server function (`perennial_release_wake_up`). Both take the run's lock X.
//!
//! - With no freeze, both end in every order and the wake-up is released.
//! - With one session frozen inside its transaction (a stopped process
//!   that holds its locks), the other still ends when the server ends idle
//!   transactions: the precondition that `check --live` reports
//!   (`idle_in_transaction_session_timeout` above 0). With the server's
//!   value 0, the reaper waits behind the frozen release without end.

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
use tokio_postgres::Client;
use uuid::Uuid;

use super::super::super::commands::{fixture, BOSS};
use super::super::database::{IdleTransactionTimeout, WalkTemplate};
use super::super::report::{FindingKind, PairReport};
use super::super::walk::{FreezeMoves, WalkBounds};
use super::super::walk_pair::{walk_pair, WalkEnd};
use super::super::{Pair, Release, SessionEnd};
use super::{error_summary, walk_plan};
use perennial_core_db::db::step_gate::SessionIndex;
use perennial_core_durable::durable::{
    run_durable_wake_up, DurableBodyResult, DurableRunOptions, DurableTurnOutcome,
};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::pools::core_pool_for_test_url;
use perennial_core_store::workflow_engine::unbegun_wake_up::BegunWakeUp;
use perennial_core_worker::worker::recovery::{
    reap_unreaped_workers, ReapWorkersOptions, ReapWorkersReport,
};

const SESSIONS: &[&str] = &["worker", "reaper"];
const WORKER_SESSION: SessionIndex = SessionIndex(0);
const REAPER_SESSION: SessionIndex = SessionIndex(1);

/// The idle-in-transaction timeout of the copies of the walks that keep the
/// product's precondition. Below the wake-up time limit of the test wake-ups
/// (`DurableRunOptions::for_test_url`, 30 s), as `check --live` requires,
/// and below the explorer's blocked bound. A session that waits at its gate
/// inside a transaction while the explorer moves another one waits for
/// milliseconds, far below it.
const IDLE_TRANSACTION_TIMEOUT: Duration = Duration::from_secs(2);

/// The most orders of a walk. Engine tuning: the walks of this pair run far
/// fewer orders within their bounds; the limit only stops a walk whose paths
/// grew, and the report then says the walk was cut.
const ORDER_LIMIT: u64 = 3_000;

/// What one session returned.
#[derive(Debug)]
enum Outcome {
    Worker(Result<DurableTurnOutcome, BrokerError>),
    Reaper(Result<ReapWorkersReport, BrokerError>),
}

/// The facts of the setup that the sessions and the checks use.
struct ReleaseReap {
    begun: BegunWakeUp,
    worker_id: i32,
}

impl Pair for ReleaseReap {
    type Outcome = Outcome;

    fn session_names(&self) -> &'static [&'static str] {
        SESSIONS
    }

    fn run_session(&self, session: SessionIndex, url: &str) -> BoxFuture<'static, Outcome> {
        let url = url.to_owned();
        match session {
            WORKER_SESSION => {
                let begun = self.begun.clone();
                Box::pin(async move {
                    let pool = Arc::new(core_pool_for_test_url(&url));
                    let options = DurableRunOptions::for_test_url(&url);
                    let turn =
                        run_durable_wake_up(pool, StatementLog::Off, &begun, &options, |_ctx| {
                            Box::pin(async { Ok(DurableBodyResult::Yield) })
                        })
                        .await;
                    Outcome::Worker(turn.map(|report| report.outcome))
                })
            }
            REAPER_SESSION => Box::pin(async move {
                let pool = core_pool_for_test_url(&url);
                let reaped = reap_unreaped_workers(
                    &pool,
                    StatementLog::Off,
                    ReapWorkersOptions::default(),
                    None,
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
            let mut failed = Vec::new();
            match &ends[WORKER_SESSION.0] {
                SessionEnd::Returned(Outcome::Worker(Ok(_))) | SessionEnd::Stopped(_) => {}
                SessionEnd::Returned(Outcome::Worker(Err(error))) => {
                    failed.push(format!("worker: the turn failed: {}", error_summary(error)));
                }
                other
                @ (SessionEnd::Returned(_) | SessionEnd::Panicked(_) | SessionEnd::NotRun) => {
                    failed.push(format!("worker: the session ended as {other:?}"));
                }
            }
            let reaped = match &ends[REAPER_SESSION.0] {
                SessionEnd::Returned(Outcome::Reaper(Ok(report))) => {
                    let failure = report.failed_releases.first();
                    failed.extend(
                        failure
                            .map(|release| format!("reaper: a release failed: {}", release.cause)),
                    );
                    failure.is_none()
                }
                SessionEnd::Stopped(_) => false,
                SessionEnd::Returned(Outcome::Reaper(Err(error))) => {
                    failed.push(format!("reaper: the reap failed: {}", error_summary(error)));
                    false
                }
                other
                @ (SessionEnd::Returned(_) | SessionEnd::Panicked(_) | SessionEnd::NotRun) => {
                    failed.push(format!("reaper: the session ended as {other:?}"));
                    false
                }
            };
            let run = self.begun.workflow_run_id;
            failed.extend(wake_up_failures(observer, run, self.worker_id, reaped).await);
            failed
        })
    }
}

/// The wake-up of `run` is released (due, held by no worker), and a reaper
/// that returned marked the dead worker reaped.
async fn wake_up_failures(
    observer: &Client,
    run: Uuid,
    worker_id: i32,
    reaped: bool,
) -> Vec<String> {
    let mut failed = Vec::new();
    let row = observer
        .query_one(
            "SELECT state, worker_id FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("read the wake-up entry of the run");
    let (state, holder): (i16, Option<i32>) = (row.get(0), row.get(1));
    if (state, holder) != (1, None) {
        failed.push(format!(
            "the wake-up of run {run} is in state {state} held by {holder:?}, not released"
        ));
    }
    let worker_reaped: bool = observer
        .query_one(
            "SELECT reaped_at IS NOT NULL FROM perennial.perennial_workers WHERE worker_id = $1",
            &[&worker_id],
        )
        .await
        .expect("read the dead worker")
        .get(0);
    if reaped && !worker_reaped {
        failed.push(format!(
            "the reaper returned and worker {worker_id} is not reaped"
        ));
    }
    failed
}

/// The template: a run of the commanding durable function whose wake-up the
/// harness worker claimed and began, with that worker declared dead.
async fn set_up() -> (
    ReleaseReap,
    perennial_core_durable::durable_test_support::graph_harness::GraphTestHarness,
) {
    let h = fixture().await;
    let _run = h.start_graph(BOSS, 1, b"{}").await;
    let begun = h.begin_next_wake_up_of(BOSS).await;
    let declared = h
        .db
        .client()
        .execute(
            "UPDATE perennial.perennial_workers SET dead_at = greatest(perennial.perennial_now(), alive_at) \
             WHERE worker_id = $1 AND dead_at IS NULL",
            &[&h.ids.worker_id],
        )
        .await
        .expect("declare the worker dead");
    assert_eq!(declared, 1);
    let pair = ReleaseReap {
        begun,
        worker_id: h.ids.worker_id,
    };
    (pair, h)
}

/// Walks the pair from a fresh template with `bounds`, `timeout` and `end`.
async fn walk(
    name: &'static str,
    bounds: WalkBounds,
    timeout: IdleTransactionTimeout,
    end: WalkEnd,
) -> PairReport {
    let (pair, h) = set_up().await;
    let plan = walk_plan(h.db.client(), h.db.url(), bounds, timeout, ORDER_LIMIT, end).await;
    h.pool.close();
    let template = WalkTemplate::seal(h.db.name()).await;
    let report = walk_pair(name, &pair, &template, plan).await;
    println!("{}", report.text());
    h.teardown().await;
    report
}

/// The release of a wake-up by its dead worker and the reap of that worker,
/// in every order with at most two preemptions, both end and release the
/// wake-up once.
#[tokio::test]
async fn a_wake_up_release_and_the_reap_of_its_dead_worker_end_in_every_order() {
    if !super::OWN_PROCESS.runs_here() {
        return;
    }
    let bounds = WalkBounds {
        preemptions: 2,
        freezes: FreezeMoves::Off,
    };
    let report = walk(
        "wake-up release x dead-worker reap",
        bounds,
        IdleTransactionTimeout::ServerValue,
        WalkEnd::AllOrders,
    )
    .await;
    assert!(report.orders > 1, "{}", report.text());
    assert!(report.findings.is_empty(), "{}", report.text());
}

/// With the server's idle-in-transaction timeout set (the product's
/// precondition), a session frozen inside any of its transactions never
/// stops the other one: the server ends the frozen session and frees its
/// locks.
#[tokio::test]
async fn a_frozen_release_or_reap_does_not_stop_the_other_when_the_server_ends_idle_transactions() {
    if !super::OWN_PROCESS.runs_here() {
        return;
    }
    let bounds = WalkBounds {
        preemptions: 0,
        freezes: FreezeMoves::AtMostOnePerOrder,
    };
    let report = walk(
        "frozen session, idle timeout set: wake-up release x dead-worker reap",
        bounds,
        IdleTransactionTimeout::SetOnCopy(IDLE_TRANSACTION_TIMEOUT),
        WalkEnd::AllOrders,
    )
    .await;
    assert!(report.orders > 1, "{}", report.text());
    assert!(report.findings.is_empty(), "{}", report.text());
}

/// Without the idle-in-transaction timeout (the server's value 0), a worker
/// frozen inside its release transaction holds the run's lock X, and the
/// reaper waits behind it without end: the explorer reports the reaper
/// stuck behind the frozen worker.
#[tokio::test]
async fn without_the_idle_transaction_timeout_the_reaper_waits_behind_a_frozen_release() {
    if !super::OWN_PROCESS.runs_here() {
        return;
    }
    let bounds = WalkBounds {
        preemptions: 0,
        freezes: FreezeMoves::AtMostOnePerOrder,
    };
    let report = walk(
        "frozen session, no idle timeout: wake-up release x dead-worker reap",
        bounds,
        IdleTransactionTimeout::ServerValue,
        WalkEnd::FirstFinding,
    )
    .await;
    let stuck_behind_worker = report.findings.iter().any(|finding| match &finding.kind {
        FindingKind::Stuck(waiters) => waiters
            .iter()
            .any(|waiter| waiter.session == "reaper" && waiter.behind_sessions == ["worker"]),
        FindingKind::WaitCycle(_)
        | FindingKind::StepBoundPassed { .. }
        | FindingKind::SessionPanicked { .. }
        | FindingKind::CheckFailed(_)
        | FindingKind::AloneDidNotEnd { .. }
        | FindingKind::ReplayDiverged { .. } => false,
    });
    assert!(stuck_behind_worker, "{}", report.text());
}
