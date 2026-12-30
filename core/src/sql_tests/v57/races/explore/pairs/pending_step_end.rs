//! A later turn of a lingering wake-up, which starts the next queued step and writes
//! the end of the step before in the same transaction, against what can reach the run
//! at that time: a pause, a cancel or a signal.
//!
//! The setup runs the first turn of a durable function that awaits two queued steps in
//! a row, and ends the first step. Session `turn` runs the next turn in the same
//! wake-up: it reads the end, writes nothing, lets the body run on it, and starts the
//! second step. Session `other` pauses the run, cancels it, or sends it a signal.
//!
//! Checks after each order: no statement failed, and the record is one that a turn
//! which writes the end first could leave: the end of the first step is either written,
//! once and with rank 1, or waits in the inbox; the second step exists only beside the
//! written end; the counters of the run fit its steps.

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

use super::super::super::support::durable;
use super::super::database::{IdleTransactionTimeout, WalkTemplate};
use super::super::walk::{FreezeMoves, WalkBounds};
use super::super::walk_pair::{walk_pair, WalkEnd};
use super::super::{Pair, Release, SessionEnd};
use super::{error_summary, walk_plan};
use perennial_core_db::db::step_gate::SessionIndex;
use perennial_core_durable::durable::{
    run_durable_wake_up, DurableBodyResult, DurableRunOptions, DurableTaskRequest,
    DurableTurnOutcome, LingerWindow,
};
use perennial_core_durable::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, TaskHandlerOutcome,
};
use perennial_core_model::catalog::EndingTaskPolicy;
use perennial_core_model::core::declarations::WaitTarget;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::pools::core_pool_for_test_url;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::workflow_engine::lifecycle::{
    run_workflow_run_command, CommandAnswer, CommandIssuer, WorkflowRunCommand,
    WorkflowRunCommandAction,
};
use perennial_core_store::workflow_engine::signals::{
    prepare_signal, send_signal, SignalDedup, SignalMatchKey, SignalSendRequest, SignalSender,
};
use perennial_core_store::workflow_engine::unbegun_wake_up::BegunWakeUp;

const SESSIONS: &[&str] = &["turn", "other"];
const TURN_SESSION: SessionIndex = SessionIndex(0);
const OTHER_SESSION: SessionIndex = SessionIndex(1);

const FLOW: &str = "dur.two_steps";
const TASK: &str = "t.echo";
const SIGNAL: &str = "go";

/// The linger time of the turns: no order takes as long.
const LINGER: Duration = Duration::from_secs(3_600);

/// The most orders of one walk. Engine tuning: the walks run far fewer within their
/// preemption bound; a report says when a walk was cut.
const ORDER_LIMIT: u64 = 3_000;

/// What session `other` does to the run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Other {
    Pause,
    Cancel,
    Signal,
}

#[derive(Debug)]
pub(super) enum Outcome {
    Turn(Result<DurableTurnOutcome, BrokerError>),
    Command(Result<CommandAnswer, String>),
    Signal(Result<(), String>),
}

struct PendingStepEndPair {
    begun: BegunWakeUp,
    other: Other,
}

/// One turn of the wake-up `begun` over a body of two queued steps in a row.
async fn turn(
    url: &str,
    begun: &BegunWakeUp,
    steps_recorded_before: i32,
) -> Result<DurableTurnOutcome, BrokerError> {
    let options = DurableRunOptions {
        linger: LingerWindow::open_for(LINGER),
        steps_recorded_before,
        ..DurableRunOptions::for_test_url(url)
    };
    let pool = Arc::new(core_pool_for_test_url(url));
    let report = run_durable_wake_up(pool, StatementLog::Off, begun, &options, |ctx| {
        Box::pin(async move {
            for _ in 0..2 {
                let request = DurableTaskRequest::new(TASK, b"1".to_vec());
                let _output = ctx.run_task(request).await?;
            }
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    })
    .await?;
    Ok(report.outcome)
}

pub(super) async fn command(
    url: &str,
    begun: &BegunWakeUp,
    action: WorkflowRunCommandAction,
) -> Outcome {
    let request = WorkflowRunCommand {
        target: location(begun),
        command_id: mint_workflow_id().expect("a command id"),
        operator_reason: "a race test".to_owned(),
        issuer: CommandIssuer::Operator,
        action,
    };
    let pool = core_pool_for_test_url(url);
    let answer = Box::pin(run_workflow_run_command(
        &pool,
        StatementLog::Off,
        None,
        &request,
    ));
    Outcome::Command(answer.await.map_err(|error| format!("{error:?}")))
}

async fn signal(url: &str, begun: &BegunWakeUp) -> Outcome {
    let request = SignalSendRequest {
        target: location(begun),
        expected: perennial_core_store::workflow_engine::expected_run::ExpectedWorkflowRun::named(
            FLOW.to_owned(),
        ),
        signal_name: SIGNAL.to_owned(),
        payload: b"1".to_vec(),
        match_key: SignalMatchKey::NoKey,
        dedup: SignalDedup::ByRequestId,
        request_id: mint_workflow_id().expect("a request id"),
    };
    let pool = core_pool_for_test_url(url);
    let prepared = prepare_signal(request, SignalSender::Caller).expect("a valid signal");
    let sent = send_signal(&pool, StatementLog::Off, None, None, &prepared).await;
    Outcome::Signal(sent.map(|_answer| ()).map_err(|error| format!("{error:?}")))
}

fn location(begun: &BegunWakeUp) -> WorkflowRunLocation {
    WorkflowRunLocation {
        workflow_run_id: begun.workflow_run_id,
        retention_class_id: begun.retention_class_id,
    }
}

impl Pair for PendingStepEndPair {
    type Outcome = Outcome;

    fn session_names(&self) -> &'static [&'static str] {
        SESSIONS
    }

    fn run_session(&self, session: SessionIndex, url: &str) -> BoxFuture<'static, Outcome> {
        let (url, begun, other) = (url.to_owned(), self.begun.clone(), self.other);
        match session {
            TURN_SESSION => Box::pin(async move { Outcome::Turn(turn(&url, &begun, 1).await) }),
            OTHER_SESSION => Box::pin(async move {
                match other {
                    Other::Pause => command(&url, &begun, WorkflowRunCommandAction::Pause).await,
                    Other::Cancel => {
                        let cancel = WorkflowRunCommandAction::Cancel {
                            running_steps: EndingTaskPolicy::IncludeRunning,
                        };
                        command(&url, &begun, cancel).await
                    }
                    Other::Signal => signal(&url, &begun).await,
                }
            }),
            SessionIndex(unknown) => panic!("the pair has two sessions, not session {unknown}"),
        }
    }

    fn check<'a>(
        &'a self,
        observer: &'a Client,
        ends: &'a [SessionEnd<Outcome>],
        _releases: &'a [Release],
    ) -> BoxFuture<'a, Vec<String>> {
        Box::pin(async move {
            let mut failed: Vec<String> = ends.iter().filter_map(failure_of).collect();
            failed.extend(record_failures(observer, self.begun.workflow_run_id).await);
            failed
        })
    }
}

/// What is wrong with the end of a session; none when its path ran to its answer.
pub(super) fn failure_of(end: &SessionEnd<Outcome>) -> Option<String> {
    match end {
        SessionEnd::Returned(
            Outcome::Turn(Ok(_))
            | Outcome::Command(Ok(CommandAnswer::Applied { .. }))
            | Outcome::Signal(Ok(())),
        )
        | SessionEnd::NotRun => None,
        SessionEnd::Returned(Outcome::Turn(Err(error))) => {
            Some(format!("turn: {}", error_summary(error)))
        }
        other @ (SessionEnd::Returned(Outcome::Command(_) | Outcome::Signal(Err(_)))
        | SessionEnd::Panicked(_)
        | SessionEnd::Stopped(_)) => Some(format!("a session ended as {other:?}")),
    }
}

/// The rules of the record that the order broke.
async fn record_failures(observer: &Client, run: Uuid) -> Vec<String> {
    let row = observer
        .query_one(
            "SELECT s1.state IS NOT NULL AND s1.state >= 4 AS first_ended, \
                    s1.ended_rank AS first_rank, \
                    s2.state IS NOT NULL AS second_exists, \
                    (SELECT count(*) FROM perennial.perennial_workflow_run_inbox i \
                     WHERE i.workflow_run_id = r.id AND i.kind = 1) AS ends_in_the_inbox, \
                    (SELECT count(*)::int4 FROM perennial.perennial_workflow_run_steps o \
                     WHERE o.workflow_run_id = r.id AND o.state = 3) AS open_rows, \
                    (SELECT coalesce(max(o.ended_rank), 0) FROM perennial.perennial_workflow_run_steps o \
                     WHERE o.workflow_run_id = r.id) AS last_rank, \
                    r.open_steps, r.next_ended_rank \
             FROM perennial.perennial_workflow_runs r \
             LEFT JOIN perennial.perennial_workflow_run_steps s1 \
               ON s1.workflow_run_id = r.id AND s1.step_seq = 1 \
             LEFT JOIN perennial.perennial_workflow_run_steps s2 \
               ON s2.workflow_run_id = r.id AND s2.step_seq = 2 \
             WHERE r.id = $1",
            &[&run],
        )
        .await
        .expect("read the record");
    let first_ended: bool = row.get("first_ended");
    let first_rank: Option<i32> = row.get("first_rank");
    let second_exists: bool = row.get("second_exists");
    let ends_in_the_inbox: i64 = row.get("ends_in_the_inbox");
    let (open_rows, open_steps): (i32, i32) = (row.get("open_rows"), row.get("open_steps"));
    let (last_rank, next_rank): (i32, i32) = (row.get("last_rank"), row.get("next_ended_rank"));
    let rules = [
        (
            (first_ended, ends_in_the_inbox) == (true, 0)
                || (first_ended, ends_in_the_inbox) == (false, 1),
            "the end of the first step is written once or waits in the inbox",
        ),
        (
            !first_ended || first_rank == Some(1),
            "the first end has the first rank",
        ),
        (
            !second_exists || first_ended,
            "the second step stands beside the written end",
        ),
        (open_rows == open_steps, "the run counts its open steps"),
        (last_rank + 1 == next_rank, "the run counts its ended steps"),
    ];
    rules
        .into_iter()
        .filter(|(holds, _)| !holds)
        .map(|(_, rule)| format!("broken: {rule}"))
        .collect()
}

/// The template: the wake-up of the first turn holds the run, and its first step ended.
async fn set_up(other: Other) -> (PendingStepEndPair, GraphTestHarness) {
    let flow = durable(FLOW)
        .with_step_definitions(vec![WaitTarget::Task(TASK.to_owned())])
        .with_signal(SIGNAL, 8);
    let h = GraphTestHarness::new(HarnessConfig::default().with_workflow(flow)).await;
    let _run = h.start_graph(FLOW, 1, b"{}").await;
    let begun = h.begin_next_wake_up_of(FLOW).await;
    let first = turn(h.db.url(), &begun, 0).await.expect("the first turn");
    assert!(
        matches!(first, DurableTurnOutcome::Lingering { .. }),
        "{first:?}"
    );
    let attempt = h.claim_and_begin_one_task().await.expect("the first step");
    let done = TaskHandlerOutcome::Completed(b"1".to_vec());
    h.finish_running_attempt(&attempt, done, None).await;
    (PendingStepEndPair { begun, other }, h)
}

async fn every_order_keeps_the_record(name: &'static str, other: Other) {
    if !super::OWN_PROCESS.runs_here() {
        return;
    }
    let (pair, h) = set_up(other).await;
    let bounds = WalkBounds {
        preemptions: 1,
        freezes: FreezeMoves::Off,
    };
    let timeout = IdleTransactionTimeout::ServerValue;
    let (client, url) = (h.db.client(), h.db.url());
    let plan = walk_plan(
        client,
        url,
        bounds,
        timeout,
        ORDER_LIMIT,
        WalkEnd::AllOrders,
    )
    .await;
    h.pool.close();
    let template = WalkTemplate::seal(h.db.name()).await;
    let report = walk_pair(name, &pair, &template, plan).await;
    println!("{}", report.text());
    h.teardown().await;
    assert!(report.orders > 1, "{}", report.text());
    assert!(report.findings.is_empty(), "{}", report.text());
}

#[tokio::test]
async fn a_pause_beside_a_pending_step_end_leaves_a_whole_record() {
    every_order_keeps_the_record("pending step end x pause", Other::Pause).await;
}

#[tokio::test]
async fn a_cancel_beside_a_pending_step_end_leaves_a_whole_record() {
    every_order_keeps_the_record("pending step end x cancel", Other::Cancel).await;
}

#[tokio::test]
async fn a_signal_beside_a_pending_step_end_leaves_a_whole_record() {
    every_order_keeps_the_record("pending step end x signal", Other::Signal).await;
}
