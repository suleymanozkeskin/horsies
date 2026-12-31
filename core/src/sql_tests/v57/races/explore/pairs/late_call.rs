//! A call that an attempt makes through `attempt.app` against the end of that
//! attempt, for each lock shape of such a call:
//!
//! - a send with no run limit: no advisory lock but the shared id range;
//! - a send of the run limit whose place the attempt holds: the limit key lock,
//!   which the end takes too;
//! - a cancel of a task run that ends in the same end batch: the entry of that
//!   run, which the end batch deletes;
//! - a signal and a pause of the workflow run that the attempt is a step of: the
//!   exclusive lock of that run, which the end takes shared;
//! - a start: the root start id lock.
//!
//! Session `end` ends the attempt (and the neighbour of the cancel) in one
//! batch. Session `call` makes the call under the claim of the attempt.
//!
//! Checks after each order: the end applied; the call wrote its row and its
//! commit came before the commit of the end, or the call lost its claim (or had
//! nothing left to cancel) and wrote no row. A deadlock is a finding of the
//! explorer.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::fmt::Display;

use futures::future::BoxFuture;
use tokio_postgres::Client;
use uuid::Uuid;

use super::super::super::step_ends::step_end;
use super::super::super::support::{at, caller_signal};
use super::super::super::task_support::{
    limited_item, plain_item, register_built_in_codes, sent, take_entry,
};
use super::super::database::{IdleTransactionTimeout, WalkTemplate};
use super::super::walk::{FreezeMoves, WalkBounds};
use super::super::walk_pair::{walk_pair, WalkEnd, WalkPlan};
use super::super::{Pair, Release, SessionEnd};
use super::{database_of, error_summary, walk_plan};
use perennial_core_db::db::claim_of_call::{
    is_claim_of_call_lost, with_claim_of_call, ClaimOfCall,
};
use perennial_core_db::db::step_gate::SessionIndex;
use perennial_core_db::db::{CorePool, COMMIT_STATEMENT_NAME};
use perennial_core_durable::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use perennial_core_model::core::lifecycle::AttemptFence;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::{
    send_task, NoticeDrain, SendItemOutcome, SendMode, SendTaskError,
};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::pools::core_pool_for_test_url;
use perennial_core_store::broker::task_run_cancel::test_cancels::cancel_of;
use perennial_core_store::broker::task_run_cancel::{
    cancel_task_run, CancelScope, CancelTaskRunCause, CancelTaskRunError, CancelTaskRunOutcome,
    TaskRunCancel,
};
use perennial_core_store::broker::terminalization::{
    end_task_run_batch, EndBatchOptions, EndTaskRunItem, EndTaskRunItemOutcome,
    TerminalizationError,
};
use perennial_core_store::history::enqueue::{
    prepare_task_send, PrepareSendConfig, PreparedTaskSend, TaskSendItem,
};
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::test_support::connect;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use perennial_core_store::workflow_engine::lifecycle::{
    run_workflow_run_command, CommandAnswer, CommandError, CommandIssuer, WorkflowRunCommand,
    WorkflowRunCommandAction,
};
use perennial_core_store::workflow_engine::signals::{
    send_signal, PreparedSignal, SignalDedup, SignalSendAnswer, SignalSendError,
};
use perennial_core_store::workflow_engine::start::PreparedWorkflowStart;
use perennial_core_store::workflow_engine::start::{
    prepare_workflow_start, PrepareWorkflowStartConfig, WorkflowStartItem,
};
use perennial_core_store::workflow_engine::start_statement::{
    start_workflow, StartMode, StartWorkflowError, StartWorkflowItemOutcome,
};

const SESSIONS: &[&str] = &["end", "call"];
const END_SESSION: SessionIndex = SessionIndex(0);
const CALL_SESSION: SessionIndex = SessionIndex(1);

/// The most orders of a walk. Engine tuning: the walks of these pairs run far
/// fewer orders within their preemption bound; the limit only stops a walk whose
/// paths grew, and the report then says the walk was cut.
const ORDER_LIMIT: u64 = 3_000;

/// The graph whose first step makes the calls on workflow runs.
const STEPS: &str = "wf.late_call_steps";
/// The signal that a run of [`STEPS`] takes.
const NUDGE: &str = "nudge";

/// The call that the attempt makes, with every id made in the setup.
#[derive(Debug, Clone)]
enum Call {
    Send(Box<PreparedTaskSend>),
    CancelTask(TaskRunCancel),
    Signal(Box<PreparedSignal>),
    Command(WorkflowRunCommand),
    Start(Box<PreparedWorkflowStart>),
}

/// How a call ended.
#[derive(Debug, Clone, PartialEq, Eq)]
enum CallEnd {
    /// It committed what it writes.
    Written,
    /// The run to cancel had ended: there was nothing to write.
    NothingToWrite,
    /// The attempt no longer held its claim.
    ClaimLost,
    /// No order may end a call this way.
    Failed(String),
}

/// The end of a call that a failure of the database ended.
fn failed_in_the_database(error: &BrokerError) -> CallEnd {
    if let BrokerError::Statement(failure) = error {
        if is_claim_of_call_lost(failure) {
            return CallEnd::ClaimLost;
        }
    }
    CallEnd::Failed(error_summary(error))
}

fn failed(error: &impl Display) -> CallEnd {
    CallEnd::Failed(error.to_string())
}

impl Call {
    /// Makes the call on `pool`.
    async fn make(&self, pool: &CorePool) -> CallEnd {
        match self {
            Self::Send(item) => make_send(pool, item).await,
            Self::CancelTask(cancel) => make_cancel(pool, cancel).await,
            Self::Signal(signal) => make_signal(pool, signal).await,
            Self::Command(command) => make_command(pool, command).await,
            Self::Start(start) => make_start(pool, start).await,
        }
    }

    /// The statement that counts the row that the call writes, and the id that
    /// it counts by.
    fn written_row(&self) -> (&'static str, Uuid) {
        const COMMAND_ROW: &str =
            "SELECT count(*) FROM perennial.perennial_operator_commands WHERE command_id = $1";
        match self {
            Self::Send(item) => (
                "SELECT count(*) FROM perennial.perennial_task_runs WHERE id = $1",
                item.task_run_id,
            ),
            Self::CancelTask(cancel) => (COMMAND_ROW, cancel.command_id),
            Self::Signal(signal) => (
                "SELECT count(*) FROM perennial.perennial_workflow_run_signals \
                 WHERE workflow_run_id = $1",
                signal.target.workflow_run_id,
            ),
            Self::Command(command) => (COMMAND_ROW, command.command_id),
            Self::Start(start) => (
                "SELECT count(*) FROM perennial.perennial_workflow_runs WHERE id = $1",
                start.workflow_run_id,
            ),
        }
    }
}

async fn make_send(pool: &CorePool, item: &PreparedTaskSend) -> CallEnd {
    let drain = NoticeDrain::LeaveInOutbox;
    match send_task(pool, StatementLog::Off, drain, item, SendMode::Fresh).await {
        Ok(answer) => match answer.item {
            SendItemOutcome::Sent { .. } => CallEnd::Written,
            replayed @ SendItemOutcome::Replayed { .. } => CallEnd::Failed(format!("{replayed:?}")),
        },
        Err(SendTaskError::Broker(error)) => failed_in_the_database(&error),
        Err(error) => failed(&error),
    }
}

async fn make_cancel(pool: &CorePool, cancel: &TaskRunCancel) -> CallEnd {
    match cancel_task_run(pool, StatementLog::Off, cancel, None).await {
        Ok(CancelTaskRunOutcome::CancelRequested { .. }) => CallEnd::Written,
        Ok(CancelTaskRunOutcome::AlreadyEnded { .. }) => CallEnd::NothingToWrite,
        Ok(outcome) => CallEnd::Failed(format!("{outcome:?}")),
        Err(CancelTaskRunError::Broker(error)) => failed_in_the_database(&error),
        Err(error) => failed(&error),
    }
}

async fn make_signal(pool: &CorePool, signal: &PreparedSignal) -> CallEnd {
    match send_signal(pool, StatementLog::Off, None, None, signal).await {
        Ok(SignalSendAnswer::Accepted { .. }) => CallEnd::Written,
        Ok(answer) => CallEnd::Failed(format!("{answer:?}")),
        Err(SignalSendError::Broker(error)) => failed_in_the_database(&error),
        Err(error) => failed(&error),
    }
}

async fn make_command(pool: &CorePool, command: &WorkflowRunCommand) -> CallEnd {
    match run_workflow_run_command(pool, StatementLog::Off, None, command).await {
        Ok(CommandAnswer::Applied { .. }) => CallEnd::Written,
        Ok(answer) => CallEnd::Failed(format!("{answer:?}")),
        Err(CommandError::Broker(error)) => failed_in_the_database(&error),
        Err(error) => failed(&error),
    }
}

async fn make_start(pool: &CorePool, start: &PreparedWorkflowStart) -> CallEnd {
    let drain = NoticeDrain::LeaveInOutbox;
    match start_workflow(pool, StatementLog::Off, drain, start, StartMode::Fresh).await {
        Ok(answer) => match answer.item {
            StartWorkflowItemOutcome::Started { .. } => CallEnd::Written,
            replayed @ StartWorkflowItemOutcome::Replayed { .. } => {
                CallEnd::Failed(format!("{replayed:?}"))
            }
        },
        Err(StartWorkflowError::Broker(error)) => failed_in_the_database(&error),
        Err(error) => failed(&error),
    }
}

/// What one session returned.
#[derive(Debug)]
enum Outcome {
    /// The outcome of each item of the end batch.
    End(Result<Vec<EndTaskRunItemOutcome>, TerminalizationError>),
    Call(CallEnd),
}

/// The facts of the setup that the sessions and the checks use.
struct LateCall {
    /// The attempt that makes the call.
    attempt: AttemptFence,
    /// The items of the end batch: the end of the attempt is one of them.
    ends: Vec<EndTaskRunItem>,
    call: Call,
}

impl Pair for LateCall {
    type Outcome = Outcome;

    fn session_names(&self) -> &'static [&'static str] {
        SESSIONS
    }

    fn run_session(&self, session: SessionIndex, url: &str) -> BoxFuture<'static, Outcome> {
        let url = url.to_owned();
        match session {
            END_SESSION => {
                let items = self.ends.clone();
                Box::pin(async move {
                    let pool = core_pool_for_test_url(&url);
                    let options = EndBatchOptions::default();
                    let ended =
                        end_task_run_batch(&pool, StatementLog::Off, None, &items, options, None)
                            .await;
                    Outcome::End(ended.map(|batch| {
                        let outcomes = batch.results.into_iter().map(|(_, outcome)| outcome);
                        outcomes.collect()
                    }))
                })
            }
            CALL_SESSION => {
                let (claim, call) = (ClaimOfCall::Attempt(self.attempt), self.call.clone());
                Box::pin(async move {
                    let pool = core_pool_for_test_url(&url);
                    Outcome::Call(with_claim_of_call(claim, call.make(&pool)).await)
                })
            }
            SessionIndex(other) => panic!("the pair has two sessions, not session {other}"),
        }
    }

    fn check<'a>(
        &'a self,
        observer: &'a Client,
        ends: &'a [SessionEnd<Outcome>],
        releases: &'a [Release],
    ) -> BoxFuture<'a, Vec<String>> {
        Box::pin(async move {
            let mut failures = end_failures(&ends[END_SESSION.0]);
            let call_end = match &ends[CALL_SESSION.0] {
                SessionEnd::Returned(Outcome::Call(call_end)) => call_end,
                other @ (SessionEnd::Returned(_)
                | SessionEnd::Panicked(_)
                | SessionEnd::Stopped(_)
                | SessionEnd::NotRun) => {
                    failures.push(format!("call: the session ended as {other:?}"));
                    return failures;
                }
            };
            let (sql, id) = self.call.written_row();
            let rows: i64 = observer
                .query_one(sql, &[&id])
                .await
                .expect("count the row of the call")
                .get(0);
            failures.extend(call_failure(call_end, rows, releases));
            failures
        })
    }
}

/// Each item of the end batch applied.
fn end_failures(end: &SessionEnd<Outcome>) -> Vec<String> {
    match end {
        SessionEnd::Returned(Outcome::End(Ok(outcomes))) => outcomes
            .iter()
            .filter(|outcome| !matches!(outcome, EndTaskRunItemOutcome::Applied { .. }))
            .map(|outcome| format!("end: an item answered {outcome:?}"))
            .collect(),
        other @ (SessionEnd::Returned(_)
        | SessionEnd::Panicked(_)
        | SessionEnd::Stopped(_)
        | SessionEnd::NotRun) => vec![format!("end: the batch ended as {other:?}")],
    }
}

/// The call wrote its one row wholly before the end, or it wrote nothing.
fn call_failure(end: &CallEnd, rows: i64, releases: &[Release]) -> Option<String> {
    match (end, rows) {
        (CallEnd::Written, 1) => match commits_first(CALL_SESSION, releases) {
            true => None,
            false => Some("call: it committed after the end of its attempt".to_owned()),
        },
        (CallEnd::ClaimLost | CallEnd::NothingToWrite, 0) => None,
        (CallEnd::Failed(cause), _) => Some(format!("call: failed: {cause}")),
        (other, rows) => Some(format!("call: ended as {other:?} with {rows} rows")),
    }
}

/// Whether the first commit that the order released is one of `session`.
fn commits_first(session: SessionIndex, releases: &[Release]) -> bool {
    releases
        .iter()
        .find(|release| release.statement == COMMIT_STATEMENT_NAME)
        .is_some_and(|release| release.session == session)
}

fn walk_bounds() -> WalkBounds {
    WalkBounds {
        preemptions: 2,
        freezes: FreezeMoves::Off,
    }
}

async fn plan_on(server: &Client, url: &str) -> WalkPlan {
    walk_plan(
        server,
        url,
        walk_bounds(),
        IdleTransactionTimeout::ServerValue,
        ORDER_LIMIT,
        WalkEnd::AllOrders,
    )
    .await
}

/// Walks `pair` from the database `database`, which has no session left, and
/// asserts that no order has a finding.
async fn walks_clean(name: &'static str, pair: &LateCall, database: &str, plan: WalkPlan) {
    let template = WalkTemplate::seal(database).await;
    let report = walk_pair(name, pair, &template, plan).await;
    println!("{}", report.text());
    assert!(report.orders > 1, "{}", report.text());
    assert!(report.findings.is_empty(), "{}", report.text());
}

// ---------------------------------------------------------------------------
// The calls on task runs
// ---------------------------------------------------------------------------

/// The call of a plain or a limited attempt on task runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TaskCall {
    /// A send with no run limit.
    Send,
    /// A send of the run limit whose place the attempt holds.
    SendOfTheSameLimit,
    /// A cancel of a running task run that ends in the batch of the attempt.
    CancelOfANeighbour,
}

/// A begun first attempt of `item` and its end.
async fn begun(
    fx: &TaskSendFixture,
    observer: &Client,
    item: &TaskSendItem,
) -> (AttemptFence, EndTaskRunItem) {
    let (task_run, _limit) = sent(fx, item).await;
    let fence = take_entry(fx, observer, task_run, 3).await;
    let end = EndTaskRunItem::worker_completed(fence, fx.period_14d_class, Some(b"{}".to_vec()));
    (fence, end)
}

async fn set_up_tasks(fx: &TaskSendFixture, observer: &Client, call: TaskCall) -> LateCall {
    register_built_in_codes(observer).await;
    let item_of_call = |tag: &str| match call {
        TaskCall::Send | TaskCall::CancelOfANeighbour => plain_item(fx, tag),
        TaskCall::SendOfTheSameLimit => limited_item(fx, tag),
    };
    // The neighbour is sent first: its entry comes before the one of the
    // attempt in the id order of the end batch.
    let neighbour = match call {
        TaskCall::CancelOfANeighbour => {
            Some(begun(fx, observer, &plain_item(fx, "neighbour")).await)
        }
        TaskCall::Send | TaskCall::SendOfTheSameLimit => None,
    };
    let (attempt, end) = begun(fx, observer, &item_of_call("late-call")).await;
    let call = match &neighbour {
        Some((neighbour, _)) => Call::CancelTask(cancel_of(
            neighbour.task_run_id,
            Some(fx.period_14d_class),
            CancelTaskRunCause::ByRun,
            CancelScope::StopIfRunning,
        )),
        None => {
            let item = item_of_call("late-call-sent");
            let prepared =
                prepare_task_send(&item, &PrepareSendConfig::default()).expect("a valid send");
            Call::Send(Box::new(prepared))
        }
    };
    let ends = neighbour
        .into_iter()
        .map(|(_, end)| end)
        .chain([end])
        .collect();
    LateCall {
        attempt,
        ends,
        call,
    }
}

async fn walk_task_call(call: TaskCall, name: &'static str) {
    let fx = TaskSendFixture::new().await;
    let observer = connect(fx.pool.url()).await;
    let pair = set_up_tasks(&fx, &observer, call).await;
    let url = fx.pool.url().to_owned();
    let plan = plan_on(&observer, &url).await;
    fx.core.close();
    drop(observer);
    walks_clean(name, &pair, database_of(&url), plan).await;
}

/// A send of an attempt and the end of that attempt, in every order with at
/// most two preemptions: the send commits before the end, or it writes nothing.
#[tokio::test]
async fn a_send_of_an_attempt_commits_before_the_end_of_the_attempt_or_not_at_all() {
    if !super::OWN_PROCESS.runs_here() {
        return;
    }
    walk_task_call(TaskCall::Send, "end x late send").await;
}

/// As the walk of a plain send, for a send that needs the lock of the limit key
/// that the end of the attempt takes.
#[tokio::test]
async fn a_send_of_the_run_limit_of_its_attempt_never_waits_with_the_end_in_a_cycle() {
    if !super::OWN_PROCESS.runs_here() {
        return;
    }
    walk_task_call(
        TaskCall::SendOfTheSameLimit,
        "end x late send of the same limit",
    )
    .await;
}

/// The end batch deletes the entries of the attempt and of its neighbour, and
/// the cancel locks the entry of the neighbour before the claim of the attempt.
#[tokio::test]
async fn a_cancel_of_a_run_that_ends_in_the_batch_of_the_attempt_never_waits_in_a_cycle() {
    if !super::OWN_PROCESS.runs_here() {
        return;
    }
    walk_task_call(
        TaskCall::CancelOfANeighbour,
        "end batch x late cancel of a neighbour",
    )
    .await;
}

// ---------------------------------------------------------------------------
// The calls on workflow runs
// ---------------------------------------------------------------------------

/// The call of a step attempt on workflow runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RunCall {
    /// A signal to the run that owns the step.
    SignalOfItsRun,
    /// A pause of the run that owns the step.
    PauseOfItsRun,
    /// The start of another run.
    Start,
}

/// The graph [`STEPS`]: two task steps with no edge between them.
async fn steps_fixture() -> GraphTestHarness {
    let cfg = HarnessConfig::default()
        .with_workflow(WorkflowSpecConfig::graph(STEPS).with_signal(NUDGE, 8));
    let mut h = GraphTestHarness::new(cfg).await;
    h.register_builder(STEPS, 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(1, "a", GraphTaskNodeSpec::new("t.a"), vec![]),
                GraphNodeSpec::task(2, "b", GraphTaskNodeSpec::new("t.b"), vec![]),
            ],
            end: GraphEndRule::all_of(
                Some(2),
                vec![GraphEdge::succeeded(1), GraphEdge::succeeded(2)],
            ),
        })
    });
    h
}

/// The call `call` of a step of `run`.
fn call_on_runs(h: &GraphTestHarness, run: Uuid, call: RunCall) -> Call {
    match call {
        RunCall::SignalOfItsRun => {
            let signal = caller_signal(h, run, STEPS, NUDGE, SignalDedup::ByRequestId);
            Call::Signal(Box::new(signal))
        }
        RunCall::PauseOfItsRun => Call::Command(WorkflowRunCommand {
            target: at(h, run),
            command_id: mint_workflow_id().expect("a command id"),
            operator_reason: "a late call".to_owned(),
            issuer: CommandIssuer::Operator,
            action: WorkflowRunCommandAction::Pause,
        }),
        RunCall::Start => {
            let item = WorkflowStartItem::new(STEPS, Some(1), h.workflow_class_id, b"{}".to_vec());
            let prepared = prepare_workflow_start(&item, &PrepareWorkflowStartConfig::default())
                .expect("a valid start");
            Call::Start(Box::new(prepared))
        }
    }
}

async fn walk_run_call(call: RunCall, name: &'static str) {
    let h = steps_fixture().await;
    let run = h.start_graph(STEPS, 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("the build wake-up");
    let step = h.claim_and_begin_one_task().await.expect("a step runs");
    let end = step_end(&h, &step);
    let pair = LateCall {
        attempt: end.fence.expect("the end of a begun step has a fence"),
        ends: vec![end],
        call: call_on_runs(&h, run, call),
    };
    let plan = plan_on(h.db.client(), h.db.url()).await;
    h.pool.close();
    walks_clean(name, &pair, h.db.name(), plan).await;
    h.teardown().await;
}

/// The end of a step takes the shared lock of its run, and the signal of that
/// step takes the exclusive one.
#[tokio::test]
async fn a_signal_of_a_step_to_its_own_run_never_waits_with_the_end_of_the_step_in_a_cycle() {
    if !super::OWN_PROCESS.runs_here() {
        return;
    }
    walk_run_call(RunCall::SignalOfItsRun, "end of a step x late signal").await;
}

/// The pause takes the row and the exclusive lock of the run.
#[tokio::test]
async fn a_pause_of_the_run_of_a_step_never_waits_with_the_end_of_the_step_in_a_cycle() {
    if !super::OWN_PROCESS.runs_here() {
        return;
    }
    walk_run_call(RunCall::PauseOfItsRun, "end of a step x late pause").await;
}

/// The start takes the root start id lock and writes a run of its own.
#[tokio::test]
async fn a_start_of_a_step_commits_before_the_end_of_the_step_or_not_at_all() {
    if !super::OWN_PROCESS.runs_here() {
        return;
    }
    walk_run_call(RunCall::Start, "end of a step x late start").await;
}
