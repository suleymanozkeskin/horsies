//! Three sessions on one claimed attempt whose lease passed: the worker's
//! begin of that claim, the lease expiry pass, and a new claim pass of the
//! worker. The setup claims the attempt with a lease and then moves the test
//! clock past it. The begin finds the lease passed and returns the attempt
//! to waiting itself, or finds the claim lost; the pass returns an expired
//! claim to waiting; the claim takes a waiting attempt with a new claim
//! generation.
//!
//! Checks after each order: the begin never begins the expired claim; the
//! expired claim returns to waiting once (by the begin or by the pass); the
//! attempt ends waiting with no holder, or claimed by the new claim with a
//! newer generation.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use futures::future::BoxFuture;
use tokio_postgres::Client;
use uuid::Uuid;

use super::super::super::task_support::{plain_item, sent};
use super::super::database::{IdleTransactionTimeout, WalkTemplate};
use super::super::walk::{FreezeMoves, WalkBounds};
use super::super::walk_pair::{walk_pair, WalkEnd};
use super::super::{Pair, Release, SessionEnd};
use super::{database_of, error_summary, walk_plan};
use perennial_core_db::db::step_gate::SessionIndex;
use perennial_core_model::core::config::bounded::ClaimLimit;
use perennial_core_model::core::config::bounded::PassBatchSize;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_store::broker::claims::{
    begin_attempt_batch, claim_attempts, BeginAttemptItem, BeginAttemptOutcome,
    ClaimAttemptsRequest, ClaimRouteInput, SkippedTaskNameIds,
};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::NoticeDrain;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::expiry_and_orphans::run_lease_expiry_pass;
use perennial_core_store::broker::pools::core_pool_for_test_url;
use perennial_core_store::test_support::connect;
use perennial_core_store::test_support::registries::registration_of;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

const SESSIONS: &[&str] = &["begin", "lease_pass", "claim"];
const BEGIN_SESSION: SessionIndex = SessionIndex(0);
const PASS_SESSION: SessionIndex = SessionIndex(1);
const CLAIM_SESSION: SessionIndex = SessionIndex(2);

/// The lease of both claims: the claim pass's default.
const CLAIM_LEASE: Duration = Duration::from_secs(60);

/// How far the setup moves the test clock: one second past the lease.
const CLOCK_ADVANCE_SECONDS: f64 = 61.0;

/// The batch of the lease expiry pass: the one attempt of the setup fits.
const PASS_BATCH: PassBatchSize = PassBatchSize::from_constant(10);

/// The most orders of the walk. Engine tuning: the walk of these three short
/// paths runs far fewer orders; the limit only stops a walk whose paths
/// grew, and the report then says the walk was cut.
const ORDER_LIMIT: u64 = 3_000;

/// What one session returned.
#[derive(Debug)]
enum Outcome {
    Begin(Result<Option<BeginAttemptOutcome>, BrokerError>),
    LeasePass(Result<usize, BrokerError>),
    /// The claim generations that the new claim took.
    Claim(Result<Vec<i64>, BrokerError>),
}

/// The facts of the setup that the sessions and the checks use.
struct ClaimLease {
    begin: BeginAttemptItem,
    claim: ClaimAttemptsRequest,
    worker_id: i32,
}

impl Pair for ClaimLease {
    type Outcome = Outcome;

    fn session_names(&self) -> &'static [&'static str] {
        SESSIONS
    }

    fn run_session(&self, session: SessionIndex, url: &str) -> BoxFuture<'static, Outcome> {
        let url = url.to_owned();
        match session {
            BEGIN_SESSION => {
                let (worker_id, item) = (self.worker_id, self.begin.clone());
                Box::pin(async move {
                    let pool = core_pool_for_test_url(&url);
                    let items = [item];
                    let begun = begin_attempt_batch(
                        &pool,
                        StatementLog::Off,
                        worker_id,
                        &items,
                        NoticeDrain::LeaveInOutbox,
                    )
                    .await;
                    let [item] = items;
                    Outcome::Begin(begun.map(|mut batch| batch.outcomes.remove(&item.task_run_id)))
                })
            }
            PASS_SESSION => Box::pin(async move {
                let pool = core_pool_for_test_url(&url);
                Outcome::LeasePass(
                    run_lease_expiry_pass(&pool, StatementLog::Off, PASS_BATCH).await,
                )
            }),
            CLAIM_SESSION => {
                let request = self.claim.clone();
                Box::pin(async move {
                    let pool = core_pool_for_test_url(&url);
                    let claimed = claim_attempts(&pool, StatementLog::Off, &request).await;
                    Outcome::Claim(claimed.map(|outcome| {
                        outcome
                            .claimed
                            .iter()
                            .map(|attempt| attempt.claim_generation)
                            .collect()
                    }))
                })
            }
            SessionIndex(other) => panic!("the triple has three sessions, not session {other}"),
        }
    }

    fn check<'a>(
        &'a self,
        observer: &'a Client,
        ends: &'a [SessionEnd<Outcome>],
        _releases: &'a [Release],
    ) -> BoxFuture<'a, Vec<String>> {
        Box::pin(async move {
            let returned = match returns(ends) {
                Ok(returned) => returned,
                Err(failure) => return vec![failure],
            };
            let mut failed = Vec::new();
            if returned.by_begin + returned.by_pass != 1 {
                failed.push(format!(
                    "the expired claim returned to waiting {} times by the begin and {} by the \
                     pass, not once",
                    returned.by_begin, returned.by_pass
                ));
            }
            failed.extend(
                entry_failures(observer, &self.begin, self.worker_id, &returned.new_claims).await,
            );
            failed
        })
    }
}

/// How the sessions answered.
struct Returns {
    by_begin: usize,
    by_pass: usize,
    new_claims: Vec<i64>,
}

/// The answers of the three sessions, or the first one that no order may
/// give.
fn returns(ends: &[SessionEnd<Outcome>]) -> Result<Returns, String> {
    let by_begin = match &ends[BEGIN_SESSION.0] {
        SessionEnd::Returned(Outcome::Begin(Ok(Some(BeginAttemptOutcome::LeaseExpired)))) => 1,
        SessionEnd::Returned(Outcome::Begin(Ok(Some(BeginAttemptOutcome::LostClaim)))) => 0,
        SessionEnd::Returned(Outcome::Begin(Err(error))) => {
            return Err(format!("begin: failed: {}", error_summary(error)))
        }
        other @ (SessionEnd::Returned(_)
        | SessionEnd::Panicked(_)
        | SessionEnd::Stopped(_)
        | SessionEnd::NotRun) => return Err(format!("begin: ended as {other:?}")),
    };
    let by_pass = match &ends[PASS_SESSION.0] {
        SessionEnd::Returned(Outcome::LeasePass(Ok(returned))) => *returned,
        SessionEnd::Returned(Outcome::LeasePass(Err(error))) => {
            return Err(format!("lease_pass: failed: {}", error_summary(error)))
        }
        other @ (SessionEnd::Returned(_)
        | SessionEnd::Panicked(_)
        | SessionEnd::Stopped(_)
        | SessionEnd::NotRun) => return Err(format!("lease_pass: ended as {other:?}")),
    };
    let new_claims = match &ends[CLAIM_SESSION.0] {
        SessionEnd::Returned(Outcome::Claim(Ok(generations))) => generations.clone(),
        SessionEnd::Returned(Outcome::Claim(Err(error))) => {
            return Err(format!("claim: failed: {}", error_summary(error)))
        }
        other @ (SessionEnd::Returned(_)
        | SessionEnd::Panicked(_)
        | SessionEnd::Stopped(_)
        | SessionEnd::NotRun) => return Err(format!("claim: ended as {other:?}")),
    };
    Ok(Returns {
        by_begin,
        by_pass,
        new_claims,
    })
}

/// The attempt is waiting with no holder, or held by the new claim with a
/// newer generation than the expired claim.
async fn entry_failures(
    observer: &Client,
    expired: &BeginAttemptItem,
    worker_id: i32,
    new_claims: &[i64],
) -> Vec<String> {
    let task_run: Uuid = expired.task_run_id;
    let rows = observer
        .query(
            "SELECT state, worker_id, claim_generation FROM perennial.perennial_attempt_queue \
             WHERE task_run_id = $1",
            &[&task_run],
        )
        .await
        .expect("read the attempt entry");
    let entries: Vec<(i16, Option<i32>, Option<i64>)> = rows
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .collect();
    let expected = match new_claims {
        [] => (1, None, None),
        [generation] if *generation > expired.claim_generation => {
            (2, Some(worker_id), Some(*generation))
        }
        other => {
            return vec![format!(
                "claim: took generations {other:?} after the expired generation {}",
                expired.claim_generation
            )]
        }
    };
    match entries.as_slice() {
        [entry] if *entry == expected => Vec::new(),
        other => vec![format!(
            "task run {task_run}: attempt entries {other:?}, expected [{expected:?}]"
        )],
    }
}

/// The triple's facts from the setup: one plain task run, claimed with a
/// lease, then the test clock moved past the lease.
async fn set_up(fx: &TaskSendFixture, observer: &Client) -> ClaimLease {
    let (task_run, _limit) = sent(fx, &plain_item(fx, "claim-lease")).await;
    let queue_id = fx.ids.queues["default"];
    let route_id: i32 = observer
        .query_one(
            "SELECT route_id FROM perennial.perennial_claim_routes \
             WHERE kind = 1 AND queue_id = $1 AND execution_mode = $2",
            &[&queue_id, &ExecutionMode::Isolated.to_db_code()],
        )
        .await
        .expect("read the claim route")
        .get(0);
    let claim = ClaimAttemptsRequest {
        registration: registration_of(&fx.core, fx.ids.worker_id).await,
        routes: vec![ClaimRouteInput {
            route_id,
            queue_id,
            queue_priority: 50,
            execution_mode: ExecutionMode::Isolated,
        }],
        limit: ClaimLimit::from_constant(1),
        lease: CLAIM_LEASE,
        skipped_task_name_ids: SkippedTaskNameIds::none(),
        runs_held_by_worker: Vec::new(),
    };
    let claimed = claim_attempts(&fx.core, StatementLog::Off, &claim)
        .await
        .expect("the claim of the setup")
        .claimed;
    let [expired] = claimed.as_slice() else {
        panic!("the setup claims its one attempt, got {claimed:?}");
    };
    assert_eq!(expired.task_run_id, task_run);
    let _advanced = observer
        .query_one(
            "SELECT perennial.perennial_test_clock_advance(make_interval(secs => $1::float8))",
            &[&CLOCK_ADVANCE_SECONDS],
        )
        .await
        .expect("move the test clock past the lease");
    ClaimLease {
        begin: BeginAttemptItem::from_claimed(expired, None),
        claim,
        worker_id: fx.ids.worker_id,
    }
}

/// The begin of an expired claim, the lease expiry pass and a new claim, in
/// every order, return the expired claim to waiting once and never begin it.
#[tokio::test]
async fn the_begin_of_an_expired_claim_the_lease_pass_and_a_new_claim_return_it_once() {
    if !super::OWN_PROCESS.runs_here() {
        return;
    }
    let fx = TaskSendFixture::new().await;
    let observer = connect(fx.pool.url()).await;
    let triple = set_up(&fx, &observer).await;
    let bounds = WalkBounds {
        preemptions: 3,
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
    let name = "expired claim: begin x lease pass x claim";
    let report = walk_pair(name, &triple, &template, plan).await;
    println!("{}", report.text());
    assert!(report.orders > 1, "{}", report.text());
    assert!(report.findings.is_empty(), "{}", report.text());
}
