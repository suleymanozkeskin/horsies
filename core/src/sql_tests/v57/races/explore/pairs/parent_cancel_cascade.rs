//! A parent's cancel cascade against a child durable function's new work.
//! The setup starts a parent durable function whose body starts a child
//! durable function with `Cancel` at the parent's end and then sleeps, and
//! cancels the parent. Session `parent` runs the parent's wake-up, whose
//! ending drain cancels the open sleep step and delivers a cancel command to
//! the child's inbox. Session `child` runs the child's wake-up, whose body
//! calls `start_child` for a grandchild.
//!
//! Checks after each order: both wake-ups ended with no failed statement; the
//! child inserts no grandchild run after the cascade of the parent's cancel
//! commits. The child's inbox holds the cancel command once that commit
//! happened, so a start after it creates new work after a stop was accepted.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::future::BoxFuture;
use tokio_postgres::Client;
use uuid::Uuid;

use super::super::super::support::durable;
use super::super::database::{IdleTransactionTimeout, WalkTemplate};
use super::super::walk::{FreezeMoves, WalkBounds};
use super::super::walk_pair::{walk_pair, WalkEnd};
use super::super::{Pair, Release, SessionEnd};
use super::{database_of, error_summary, walk_plan};
use perennial_core_db::db::step_gate::SessionIndex;
use perennial_core_durable::durable::wake_up::{
    begin_wake_up, BeginWakeUpOutcome, BeginWakeUpRequest,
};
use perennial_core_durable::durable::{
    run_durable_wake_up, DurableBodyResult, DurableChildRequest, DurableContext, DurableRunOptions,
    DurableSleepRequest, DurableTurnOutcome,
};
use perennial_core_durable::durable_test_support::graph_harness::{
    DurableBodyFuture, GraphTestHarness, HarnessConfig,
};
use perennial_core_model::catalog::EndingTaskPolicy;
use perennial_core_model::core::config::bounded::ClaimLimit;
use perennial_core_model::core::declarations::WaitTarget;
use perennial_core_store::broker::claims::{
    claim_wake_ups, ClaimWakeUpsRequest, WakeUpClaimRouteInput,
};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::pools::core_pool_for_test_url;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::test_support::registries::registration_of;
use perennial_core_store::workflow_engine::lifecycle::{
    run_workflow_run_command, CommandAnswer, CommandIssuer, WorkflowRunCommand,
    WorkflowRunCommandAction,
};

const SESSIONS: &[&str] = &["parent", "child"];
const PARENT_SESSION: SessionIndex = SessionIndex(0);
const CHILD_SESSION: SessionIndex = SessionIndex(1);

const PARENT: &str = "dur.parent";
const CHILD: &str = "dur.child";
const GRANDCHILD: &str = "dur.grandchild";

/// The sleep of the parent's body: long enough that no order sees it pass.
const SLEEP: Duration = Duration::from_secs(3_600);

/// The most orders of the walk. Engine tuning: the walk of this pair runs
/// far fewer orders within its preemption bound; the limit only stops a
/// walk whose paths grew, and the report then says the walk was cut.
const ORDER_LIMIT: u64 = 3_000;

/// What one session's wake-up did.
#[derive(Debug)]
enum WakeUpResult {
    Turned(Result<DurableTurnOutcome, BrokerError>),
    /// The claim found no due wake-up of the session's run.
    NothingDue,
    /// The begin answered without beginning the wake-up.
    NotBegun(BeginWakeUpOutcome),
    ClaimFailed(BrokerError),
    BeginFailed(BrokerError),
}

/// What one session returned.
#[derive(Debug)]
enum Outcome {
    Parent(WakeUpResult),
    Child(WakeUpResult),
}

/// The facts of the setup that the sessions and the checks use.
struct ParentCancelCascade {
    worker_id: i32,
    parent_routes: Vec<WakeUpClaimRouteInput>,
    child_routes: Vec<WakeUpClaimRouteInput>,
}

impl Pair for ParentCancelCascade {
    type Outcome = Outcome;

    fn session_names(&self) -> &'static [&'static str] {
        SESSIONS
    }

    fn run_session(&self, session: SessionIndex, url: &str) -> BoxFuture<'static, Outcome> {
        let url = url.to_owned();
        match session {
            PARENT_SESSION => {
                let worker_id = self.worker_id;
                let routes = self.parent_routes.clone();
                Box::pin(async move {
                    Outcome::Parent(
                        run_wake_up(&url, worker_id, routes, |_ctx| {
                            Box::pin(async { Ok(DurableBodyResult::Yield) })
                        })
                        .await,
                    )
                })
            }
            CHILD_SESSION => {
                let worker_id = self.worker_id;
                let routes = self.child_routes.clone();
                Box::pin(async move {
                    let run = run_wake_up(&url, worker_id, routes, |ctx| {
                        Box::pin(async move {
                            let _grandchild = ctx
                                .start_child(DurableChildRequest::new(GRANDCHILD, b"{}".to_vec()))
                                .await?;
                            Ok(DurableBodyResult::Yield)
                        })
                    })
                    .await;
                    Outcome::Child(run)
                })
            }
            SessionIndex(other) => panic!("the pair has two sessions, not session {other}"),
        }
    }

    fn check<'a>(
        &'a self,
        _observer: &'a Client,
        ends: &'a [SessionEnd<Outcome>],
        releases: &'a [Release],
    ) -> BoxFuture<'a, Vec<String>> {
        Box::pin(async move {
            let mut failed = Vec::new();
            match &ends[PARENT_SESSION.0] {
                SessionEnd::Returned(Outcome::Parent(WakeUpResult::Turned(Ok(_)))) => {}
                SessionEnd::Returned(Outcome::Parent(WakeUpResult::Turned(Err(error)))) => {
                    failed.push(format!(
                        "parent: the wake-up failed: {}",
                        error_summary(error)
                    ));
                }
                other @ (SessionEnd::Returned(_)
                | SessionEnd::Panicked(_)
                | SessionEnd::Stopped(_)
                | SessionEnd::NotRun) => {
                    failed.push(format!("parent: the wake-up ended as {other:?}"));
                }
            }
            match &ends[CHILD_SESSION.0] {
                SessionEnd::Returned(Outcome::Child(
                    WakeUpResult::Turned(Ok(_)) | WakeUpResult::NothingDue,
                )) => {}
                SessionEnd::Returned(Outcome::Child(WakeUpResult::Turned(Err(error)))) => {
                    failed.push(format!(
                        "child: the wake-up failed: {}",
                        error_summary(error)
                    ));
                }
                other @ (SessionEnd::Returned(_)
                | SessionEnd::Panicked(_)
                | SessionEnd::Stopped(_)
                | SessionEnd::NotRun) => {
                    failed.push(format!("child: the wake-up ended as {other:?}"));
                }
            }
            let cascade_commit = cascade_commit_release(releases);
            let started_grandchild = grandchild_start_release(releases);
            match (cascade_commit, started_grandchild) {
                (Some(commit), Some(insert)) if insert > commit => failed.push(format!(
                    "the child started a grandchild after the cascade of its cancel committed: \
                     the insert is release {insert}, the cascade's commit release {commit}"
                )),
                (None, Some(_)) => failed.push(
                    "the child started a grandchild and the parent's cancel cascade did not commit"
                        .to_owned(),
                ),
                (Some(_), None) | (Some(_), Some(_)) | (None, None) => {}
            }
            failed
        })
    }
}

/// Claims and begins the one due wake-up of the session's run, then runs its
/// turn with `body`.
async fn run_wake_up<F>(
    url: &str,
    worker_id: i32,
    routes: Vec<WakeUpClaimRouteInput>,
    body: F,
) -> WakeUpResult
where
    F: for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> + Send,
{
    let pool = Arc::new(core_pool_for_test_url(url));
    let request = ClaimWakeUpsRequest {
        registration: registration_of(&pool, worker_id).await,
        routes,
        limit: ClaimLimit::from_constant(1),
        runs_held_by_worker: Vec::new(),
    };
    let claimed = match claim_wake_ups(&pool, StatementLog::Off, &request).await {
        Ok(claimed) => claimed,
        Err(error) => return WakeUpResult::ClaimFailed(error),
    };
    let Some(entry) = claimed.claimed.into_iter().next() else {
        return WakeUpResult::NothingDue;
    };
    let begin = BeginWakeUpRequest {
        workflow_run_id: entry.workflow_run_id,
        retention_class_id: entry.retention_class_id,
        worker_id,
        claim_generation: entry.claim_generation,
        served_version_ids: None,
        crash_limit: None,
    };
    let begun = match begin_wake_up(&pool, StatementLog::Off, &begin).await {
        Ok(BeginWakeUpOutcome::Begun(begun) | BeginWakeUpOutcome::AlreadyBegun(begun)) => begun,
        Ok(other) => return WakeUpResult::NotBegun(other),
        Err(error) => return WakeUpResult::BeginFailed(error),
    };
    let options = DurableRunOptions::for_test_url(url);
    match run_durable_wake_up(Arc::clone(&pool), StatementLog::Off, &begun, &options, body).await {
        Ok(report) => WakeUpResult::Turned(Ok(report.outcome)),
        Err(error) => WakeUpResult::Turned(Err(error)),
    }
}

/// The release index (counted from 1) of the parent's commit of the cancel
/// cascade to the child: the parent's first `commit` after its
/// `child_cascade_insert_commands`. Pure.
fn cascade_commit_release(releases: &[Release]) -> Option<usize> {
    let mut inserted = false;
    for (index, release) in releases.iter().enumerate() {
        if release.session != PARENT_SESSION {
            continue;
        }
        match release.statement {
            "child_cascade_insert_commands" => inserted = true,
            "commit" if inserted => return Some(index + 1),
            _other => {}
        }
    }
    None
}

/// The release index (counted from 1) of the child's insert of the grandchild
/// run, or none when the child started no grandchild. Pure.
fn grandchild_start_release(releases: &[Release]) -> Option<usize> {
    releases
        .iter()
        .position(|release| {
            release.session == CHILD_SESSION
                && release.statement == "durable_frontier_insert_child_workflow_run_with_feed"
        })
        .map(|index| index + 1)
}

/// The routes of the wake-ups of `workflow` on `h`.
fn routes_of(h: &GraphTestHarness, workflow: &str) -> Vec<WakeUpClaimRouteInput> {
    let versions: Vec<i32> = h
        .ids
        .workflow_versions
        .iter()
        .filter(|((name, _), _)| name == workflow)
        .map(|(_, id)| *id)
        .collect();
    h.all_wake_up_routes()
        .into_iter()
        .filter(|route| versions.contains(&route.workflow_version_id))
        .collect()
}

/// The template: a parent durable function with an open cancel child step
/// and an open sleep step, cancelled; the child's start wake-up is due and
/// the parent's ending wake-up is due.
async fn set_up() -> (ParentCancelCascade, GraphTestHarness) {
    let parent =
        durable(PARENT).with_step_definitions(vec![WaitTarget::Workflow(CHILD.to_owned())]);
    let child =
        durable(CHILD).with_step_definitions(vec![WaitTarget::Workflow(GRANDCHILD.to_owned())]);
    let grandchild = durable(GRANDCHILD).with_step_definitions(vec![]);
    let cfg = HarnessConfig::default()
        .with_workflow(parent)
        .with_workflow(child)
        .with_workflow(grandchild);
    let h = GraphTestHarness::new(cfg).await;
    let parent_run = h.start_graph(PARENT, 1, b"{}").await;
    let child_slot: Arc<Mutex<Option<Uuid>>> = Arc::new(Mutex::new(None));
    let slot = Arc::clone(&child_slot);
    let started = h
        .durable_turn_of(PARENT, move |ctx| {
            Box::pin(async move {
                let child = ctx
                    .start_child(DurableChildRequest::new(CHILD, b"{}".to_vec()))
                    .await?;
                let child_run_id = child
                    .child_workflow_run_id
                    .expect("a started child handles its run id");
                *slot.lock().expect("the child run id") = Some(child_run_id);
                ctx.sleep(DurableSleepRequest::after(SLEEP)).await?;
                Ok(DurableBodyResult::Completed(b"null".to_vec()))
            })
        })
        .await;
    assert!(
        matches!(started.outcome, DurableTurnOutcome::Suspend { .. }),
        "expected the parent to wait on its sleep, got {:?}",
        started.outcome
    );
    let _child_run = child_slot
        .lock()
        .expect("the child run id")
        .expect("the parent started the child");
    let cancel = WorkflowRunCommand {
        target: WorkflowRunLocation {
            workflow_run_id: parent_run,
            retention_class_id: h.workflow_class_id,
        },
        command_id: mint_workflow_id().expect("a command id"),
        operator_reason: "a race test".to_owned(),
        issuer: CommandIssuer::Operator,
        action: WorkflowRunCommandAction::Cancel {
            running_steps: EndingTaskPolicy::IncludeRunning,
        },
    };
    let answer = run_workflow_run_command(&h.pool, StatementLog::Off, None, &cancel)
        .await
        .expect("the cancel of the setup");
    assert!(
        matches!(answer, CommandAnswer::Applied { .. }),
        "expected the cancel to apply, got {answer:?}"
    );
    let pair = ParentCancelCascade {
        worker_id: h.ids.worker_id,
        parent_routes: routes_of(&h, PARENT),
        child_routes: routes_of(&h, CHILD),
    };
    (pair, h)
}

/// A child durable function's start of a grandchild run against its parent's
/// cancel cascade, in every order with at most one preemption, starts no
/// grandchild after the cascade committed.
#[tokio::test]
async fn a_child_starts_no_new_work_after_the_cascade_of_its_parents_cancel_committed() {
    if !super::OWN_PROCESS.runs_here() {
        return;
    }
    let (pair, h) = set_up().await;
    let bounds = WalkBounds {
        preemptions: 1,
        freezes: FreezeMoves::Off,
    };
    let plan = walk_plan(
        h.db.client(),
        h.db.url(),
        bounds,
        IdleTransactionTimeout::ServerValue,
        ORDER_LIMIT,
        WalkEnd::AllOrders,
    )
    .await;
    h.pool.close();
    let template = WalkTemplate::seal(h.db.name()).await;
    let report = walk_pair(
        "parent cancel cascade x child new work",
        &pair,
        &template,
        plan,
    )
    .await;
    println!("{}", report.text());
    h.teardown().await;
    assert!(report.orders > 1, "{}", report.text());
    assert!(report.findings.is_empty(), "{}", report.text());
}
