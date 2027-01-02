//! A recorded call of a durable function that commands another run against
//! an operator command on that target run. Session `boss` claims and begins
//! the wake-up of the commanding run and runs its turn, whose code makes one
//! recorded call on the target: a recorded cancel, a recorded end request,
//! or a recorded signal ([`RecordedCall`]). Session `operator` sends one
//! operator command on the target: a cancel, a pause, or an end request
//! ([`OperatorCall`]). Each takes the target's run row and its lock X: in
//! every order the two must serialize, never wait for each other in a cycle.
//!
//! Checks after each order: both answered or were refused by the target,
//! with no failed statement; the target ends in the state that the two
//! commands leave in either order ([`expected_state`]); for two cancels, one
//! applied the cancel, the other found the run ending, and one command row
//! exists for the target.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::{Arc, Mutex, PoisonError};

use futures::future::BoxFuture;
use tokio_postgres::Client;
use uuid::Uuid;

use super::super::super::commands::{fixture, ASK, BOSS, PEER};
use super::super::database::{IdleTransactionTimeout, WalkTemplate};
use super::super::report::PairReport;
use super::super::walk::{FreezeMoves, WalkBounds};
use super::super::walk_pair::{walk_pair, WalkEnd};
use super::super::{Pair, Release, SessionEnd};
use super::{error_summary, walk_plan};
use perennial_core_db::db::step_gate::SessionIndex;
use perennial_core_durable::durable::recorded_calls::{
    RecordedEndRequest, RecordedSignal, RecordedWorkflowCommand,
};
use perennial_core_durable::durable::wake_up::{
    begin_wake_up, BeginWakeUpOutcome, BeginWakeUpRequest,
};
use perennial_core_durable::durable::{
    run_durable_wake_up, DurableBodyResult, DurableContext, DurableRunOptions, DurableTurnOutcome,
};
use perennial_core_durable::durable_test_support::graph_harness::DurableBodyFuture;
use perennial_core_model::catalog::{EndingTaskPolicy, WorkflowRunState};
use perennial_core_model::core::config::bounded::ClaimLimit;
use perennial_core_store::broker::claims::{
    claim_wake_ups, ClaimWakeUpsRequest, WakeUpClaimRouteInput,
};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::pools::core_pool_for_test_url;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::test_support::registries::registration_of;
use perennial_core_store::workflow_engine::lifecycle::CommandIssuer as EndRequestIssuer;
use perennial_core_store::workflow_engine::lifecycle::{
    run_workflow_run_command, CommandAnswer, CommandError, CommandIssuer, WorkflowRunCommand,
    WorkflowRunCommandAction,
};
use perennial_core_store::workflow_engine::signals::{
    request_end, EndRequestAnswer, EndRequestCommand, EndRequestError, SignalDedup, SignalMatchKey,
    SignalSendRequest,
};

/// The sessions of the pair.
const SESSIONS: &[&str] = &["boss", "operator"];
const BOSS_SESSION: SessionIndex = SessionIndex(0);
const OPERATOR_SESSION: SessionIndex = SessionIndex(1);

/// The cancel policy of both commands: equal, so the later one finds the run
/// ending with the policy it asks for.
const POLICY: EndingTaskPolicy = EndingTaskPolicy::WaitingOrClaimedOnly;

/// The end window of the recorded end request: long enough that no order
/// sees it pass.
const END_WINDOW: std::time::Duration = std::time::Duration::from_secs(3_600);

/// The recorded call that the commanding run's code makes on the target.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RecordedCall {
    /// `command_workflow_run` with a cancel.
    Cancel,
    /// `request_end` with [`END_WINDOW`].
    EndRequest,
    /// `signal` of [`ASK`], with the request id of the setup.
    Signal,
}

/// The operator command on the target.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OperatorCall {
    /// `run_workflow_run_command` with a cancel of [`POLICY`].
    Cancel,
    /// `run_workflow_run_command` with a pause.
    Pause,
    /// `request_end` with [`END_WINDOW`].
    EndRequest,
}

/// The state that the target ends in after the two commands, in either
/// order. With a cancel among them it ends ENDING: a cancel applies to an
/// active or a paused run, and a later pause or end request does not leave
/// ENDING. With a pause and no cancel it ends PAUSED. End requests and
/// signals change no state. Pure.
const fn expected_state(call: RecordedCall, operator: OperatorCall) -> WorkflowRunState {
    match (call, operator) {
        (
            RecordedCall::Cancel,
            OperatorCall::Cancel | OperatorCall::Pause | OperatorCall::EndRequest,
        )
        | (RecordedCall::EndRequest | RecordedCall::Signal, OperatorCall::Cancel) => {
            WorkflowRunState::Ending
        }
        (RecordedCall::EndRequest | RecordedCall::Signal, OperatorCall::Pause) => {
            WorkflowRunState::Paused
        }
        (RecordedCall::EndRequest | RecordedCall::Signal, OperatorCall::EndRequest) => {
            WorkflowRunState::Active
        }
    }
}

/// What the operator's command answered.
#[derive(Debug)]
enum OperatorAnswer {
    Workflow(Result<CommandAnswer, CommandError>),
    EndRequest(Result<EndRequestAnswer, EndRequestError>),
}

/// The answer that the commanding run's code read from its recorded call.
#[derive(Debug, Clone, PartialEq, Eq)]
enum RecordedAnswer {
    Cancel(RecordedWorkflowCommand),
    EndRequest(RecordedEndRequest),
    Signal(RecordedSignal),
}

/// The most orders of the walk. Engine tuning: the walk of this pair runs
/// far fewer orders within its preemption bound; the limit only stops a
/// walk whose paths grew, and the report then says the walk was cut.
const ORDER_LIMIT: u64 = 3_000;

/// What one session returned.
#[derive(Debug)]
enum Outcome {
    Boss(BossOutcome),
    Operator(OperatorAnswer),
}

/// What the boss session's wake-up did.
#[derive(Debug)]
enum BossOutcome {
    /// The turn ran: its outcome and the answers that the code read.
    Turned {
        outcome: DurableTurnOutcome,
        answers: Vec<RecordedAnswer>,
    },
    ClaimFailed(BrokerError),
    /// The claim found no due wake-up of the commanding run.
    NothingDue,
    /// The begin answered without beginning the wake-up.
    NotBegun(BeginWakeUpOutcome),
    BeginFailed(BrokerError),
    TurnFailed(BrokerError),
}

/// The facts of the setup that the sessions and the checks use.
struct CommandLockOrder {
    call: RecordedCall,
    operator: OperatorCall,
    /// The request id of the recorded signal: one value for every order.
    signal_request_id: Uuid,
    /// The command id of the operator's command: one value for every order.
    operator_command_id: Uuid,
    worker_id: i32,
    boss_routes: Vec<WakeUpClaimRouteInput>,
    target: WorkflowRunLocation,
}

impl Pair for CommandLockOrder {
    type Outcome = Outcome;

    fn session_names(&self) -> &'static [&'static str] {
        SESSIONS
    }

    fn run_session(&self, session: SessionIndex, url: &str) -> BoxFuture<'static, Outcome> {
        let url = url.to_owned();
        match session {
            BOSS_SESSION => {
                let (worker_id, routes) = (self.worker_id, self.boss_routes.clone());
                let call = (self.call, self.target, self.signal_request_id);
                Box::pin(
                    async move { Outcome::Boss(boss_turn(&url, worker_id, routes, call).await) },
                )
            }
            OPERATOR_SESSION => {
                let command = (self.operator, self.operator_command_id, self.target);
                Box::pin(async move { Outcome::Operator(operator_command(&url, command).await) })
            }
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
            let two_cancels = matches!(
                (self.call, self.operator),
                (RecordedCall::Cancel, OperatorCall::Cancel)
            );
            let mut failed = match two_cancels {
                true => two_cancel_failures(ends),
                false => answer_failures(ends),
            };
            let expected = expected_state(self.call, self.operator);
            let target = self.target.workflow_run_id;
            failed.extend(target_failures(observer, target, expected, two_cancels).await);
            failed
        })
    }
}

/// Sends the operator's command on `target` with its command id.
async fn operator_command(
    url: &str,
    (operator, command_id, target): (OperatorCall, Uuid, WorkflowRunLocation),
) -> OperatorAnswer {
    let pool = core_pool_for_test_url(url);
    let operator_reason = "an operator command of the explorer".to_owned();
    let workflow = |action| WorkflowRunCommand {
        target,
        command_id,
        operator_reason: operator_reason.clone(),
        issuer: CommandIssuer::Operator,
        action,
    };
    match operator {
        OperatorCall::Cancel => {
            let cancel = workflow(WorkflowRunCommandAction::Cancel {
                running_steps: POLICY,
            });
            let answer = run_workflow_run_command(&pool, StatementLog::Off, None, &cancel).await;
            OperatorAnswer::Workflow(answer)
        }
        OperatorCall::Pause => {
            let pause = workflow(WorkflowRunCommandAction::Pause);
            let answer = run_workflow_run_command(&pool, StatementLog::Off, None, &pause).await;
            OperatorAnswer::Workflow(answer)
        }
        OperatorCall::EndRequest => {
            let end = EndRequestCommand {
                target,
                window: END_WINDOW,
                command_id,
                operator_reason,
                issuer: EndRequestIssuer::Operator,
            };
            let answer = request_end(&pool, StatementLog::Off, None, None, &end).await;
            OperatorAnswer::EndRequest(answer)
        }
    }
}

/// The recorded call of the commanding run's code: the call, its target, and
/// the request id of a signal.
type CallOnTarget = (RecordedCall, WorkflowRunLocation, Uuid);

/// Claims and begins the commanding run's wake-up, then runs its turn, whose
/// code makes its recorded call.
async fn boss_turn(
    url: &str,
    worker_id: i32,
    routes: Vec<WakeUpClaimRouteInput>,
    call: CallOnTarget,
) -> BossOutcome {
    let pool = Arc::new(core_pool_for_test_url(url));
    let request = ClaimWakeUpsRequest {
        registration: registration_of(&pool, worker_id).await,
        routes,
        limit: ClaimLimit::from_constant(1),
        runs_held_by_worker: Vec::new(),
    };
    let claimed = match claim_wake_ups(&pool, StatementLog::Off, &request).await {
        Ok(claimed) => claimed,
        Err(error) => return BossOutcome::ClaimFailed(error),
    };
    let Some(entry) = claimed.claimed.into_iter().next() else {
        return BossOutcome::NothingDue;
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
        Ok(other) => return BossOutcome::NotBegun(other),
        Err(error) => return BossOutcome::BeginFailed(error),
    };
    let answers = Arc::new(Mutex::new(Vec::new()));
    let options = DurableRunOptions::for_test_url(url);
    let body = commands(call, &answers);
    match run_durable_wake_up(Arc::clone(&pool), StatementLog::Off, &begun, &options, body).await {
        Ok(report) => BossOutcome::Turned {
            outcome: report.outcome,
            answers: answers
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone(),
        },
        Err(error) => BossOutcome::TurnFailed(error),
    }
}

type Answers = Arc<Mutex<Vec<RecordedAnswer>>>;

/// The commanding run's code: its one recorded call, then a yield.
fn commands(
    (call, target, request_id): CallOnTarget,
    answers: &Answers,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> {
    let answers = Arc::clone(answers);
    move |ctx| {
        Box::pin(async move {
            let answer = match call {
                RecordedCall::Cancel => {
                    let cancel = WorkflowRunCommandAction::Cancel {
                        running_steps: POLICY,
                    };
                    let reason = "a recorded cancel of the explorer";
                    RecordedAnswer::Cancel(ctx.command_workflow_run(target, cancel, reason).await?)
                }
                RecordedCall::EndRequest => {
                    let reason = "a recorded end request of the explorer";
                    RecordedAnswer::EndRequest(ctx.request_end(target, END_WINDOW, reason).await?)
                }
                RecordedCall::Signal => {
                    let request = SignalSendRequest {
                        target,
                        expected: perennial_core_store::workflow_engine::expected_run::ExpectedWorkflowRun::named(
                            PEER.to_owned(),
                        ),
                        signal_name: ASK.to_owned(),
                        payload: b"1".to_vec(),
                        match_key: SignalMatchKey::NoKey,
                        dedup: SignalDedup::ByRequestId,
                        request_id,
                    };
                    RecordedAnswer::Signal(ctx.signal(request).await?)
                }
            };
            answers
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(answer);
            Ok(DurableBodyResult::Yield)
        })
    }
}

/// Whether a command answer applied the cancel (`Some(true)`), found the run
/// ending (`Some(false)`), or is no legal answer of this pair (`None`).
fn applied(answer: &CommandAnswer) -> Option<bool> {
    match answer {
        CommandAnswer::Applied { .. } => Some(true),
        CommandAnswer::AlreadyInTargetState {
            state: WorkflowRunState::Ending,
        } => Some(false),
        CommandAnswer::AlreadyInTargetState { .. }
        | CommandAnswer::AlreadyApplied { .. }
        | CommandAnswer::VersionMoveRecorded { .. } => None,
    }
}

/// The answers of two cancels: each is legal, and exactly one applied.
fn two_cancel_failures(ends: &[SessionEnd<Outcome>]) -> Vec<String> {
    let boss = match &ends[BOSS_SESSION.0] {
        SessionEnd::Returned(Outcome::Boss(BossOutcome::Turned {
            outcome: DurableTurnOutcome::Yield { .. },
            answers,
        })) => match answers.as_slice() {
            [RecordedAnswer::Cancel(RecordedWorkflowCommand::Answered(answer))] => applied(answer),
            other => return vec![format!("boss: the recorded cancel answered {other:?}")],
        },
        SessionEnd::Returned(Outcome::Boss(BossOutcome::TurnFailed(error))) => {
            return vec![format!("boss: the turn failed: {}", error_summary(error))]
        }
        other @ (SessionEnd::Returned(_)
        | SessionEnd::Panicked(_)
        | SessionEnd::Stopped(_)
        | SessionEnd::NotRun) => return vec![format!("boss: the wake-up ended as {other:?}")],
    };
    let operator = match &ends[OPERATOR_SESSION.0] {
        SessionEnd::Returned(Outcome::Operator(OperatorAnswer::Workflow(Ok(answer)))) => {
            applied(answer)
        }
        SessionEnd::Returned(Outcome::Operator(OperatorAnswer::Workflow(Err(
            CommandError::Broker(error),
        )))) => {
            return vec![format!(
                "operator: the cancel failed: {}",
                error_summary(error)
            )]
        }
        other @ (SessionEnd::Returned(_)
        | SessionEnd::Panicked(_)
        | SessionEnd::Stopped(_)
        | SessionEnd::NotRun) => return vec![format!("operator: the cancel ended as {other:?}")],
    };
    match (boss, operator) {
        (Some(true), Some(false)) | (Some(false), Some(true)) => Vec::new(),
        other => vec![format!(
            "the two cancels did not apply once between them (boss applied, operator applied): {other:?}"
        )],
    }
}

/// The answers of any other two commands: the recorded call is answered or
/// refused by the target, and the operator's command is answered or refused,
/// never a failed statement.
fn answer_failures(ends: &[SessionEnd<Outcome>]) -> Vec<String> {
    let mut failed = Vec::new();
    match &ends[BOSS_SESSION.0] {
        SessionEnd::Returned(Outcome::Boss(BossOutcome::Turned {
            outcome: DurableTurnOutcome::Yield { .. },
            answers,
        })) => match answers.as_slice() {
            [RecordedAnswer::Cancel(
                RecordedWorkflowCommand::Answered(_) | RecordedWorkflowCommand::Refused(_),
            )
            | RecordedAnswer::EndRequest(
                RecordedEndRequest::Answered(_) | RecordedEndRequest::Refused(_),
            )
            | RecordedAnswer::Signal(
                RecordedSignal::Accepted { .. } | RecordedSignal::Refused(_),
            )] => {}
            other => failed.push(format!("boss: the recorded call answered {other:?}")),
        },
        SessionEnd::Returned(Outcome::Boss(BossOutcome::TurnFailed(error))) => {
            failed.push(format!("boss: the turn failed: {}", error_summary(error)));
        }
        other @ (SessionEnd::Returned(_)
        | SessionEnd::Panicked(_)
        | SessionEnd::Stopped(_)
        | SessionEnd::NotRun) => failed.push(format!("boss: the wake-up ended as {other:?}")),
    }
    match &ends[OPERATOR_SESSION.0] {
        SessionEnd::Returned(Outcome::Operator(
            OperatorAnswer::Workflow(Ok(_) | Err(CommandError::Refused(_)))
            | OperatorAnswer::EndRequest(Ok(_) | Err(EndRequestError::Refused(_))),
        )) => {}
        SessionEnd::Returned(Outcome::Operator(
            OperatorAnswer::Workflow(Err(CommandError::Broker(error)))
            | OperatorAnswer::EndRequest(Err(EndRequestError::Broker(error))),
        )) => {
            failed.push(format!(
                "operator: the command failed: {}",
                error_summary(error)
            ));
        }
        other @ (SessionEnd::Returned(_)
        | SessionEnd::Panicked(_)
        | SessionEnd::Stopped(_)
        | SessionEnd::NotRun) => failed.push(format!("operator: the command ended as {other:?}")),
    }
    failed
}

/// The target's facts: it is in `expected`, and after two cancels one
/// command row names it.
async fn target_failures(
    observer: &Client,
    target: Uuid,
    expected: WorkflowRunState,
    two_cancels: bool,
) -> Vec<String> {
    let mut failed = Vec::new();
    let state: i16 = observer
        .query_one(
            "SELECT state FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&target],
        )
        .await
        .expect("read the target's state")
        .get(0);
    if WorkflowRunState::from_db_code(state) != Some(expected) {
        failed.push(format!(
            "target {target}: state code {state}, not {expected:?}"
        ));
    }
    let commands: i64 = observer
        .query_one(
            "SELECT count(*) FROM perennial.perennial_operator_commands WHERE subject_id = $1",
            &[&target],
        )
        .await
        .expect("read the command rows of the target")
        .get(0);
    if two_cancels && commands != 1 {
        failed.push(format!("target {target}: {commands} command rows, not 1"));
    }
    failed
}

/// Walks `call` against `operator` from a fresh template, in every order
/// with at most two preemptions.
async fn walk_recorded_call(
    call: RecordedCall,
    operator: OperatorCall,
    name: &'static str,
) -> PairReport {
    let h = fixture().await;
    let target = h.start_graph(PEER, 1, b"{}").await;
    let _boss = h.start_graph(BOSS, 1, b"{}").await;
    let boss_versions: Vec<i32> = h
        .ids
        .workflow_versions
        .iter()
        .filter(|((name, _), _)| name == BOSS)
        .map(|(_, id)| *id)
        .collect();
    let target = WorkflowRunLocation {
        workflow_run_id: target,
        retention_class_id: h.workflow_class_id,
    };
    let pair = CommandLockOrder {
        call,
        operator,
        signal_request_id: mint_workflow_id().expect("a signal request id"),
        operator_command_id: mint_workflow_id().expect("an operator command id"),
        worker_id: h.ids.worker_id,
        boss_routes: h
            .all_wake_up_routes()
            .into_iter()
            .filter(|route| boss_versions.contains(&route.workflow_version_id))
            .collect(),
        target,
    };
    let bounds = WalkBounds {
        preemptions: 2,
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
    let report = walk_pair(name, &pair, &template, plan).await;
    println!("{}", report.text());
    h.teardown().await;
    report
}

/// Walks one pair and asserts that it found nothing.
async fn walks_clean(call: RecordedCall, operator: OperatorCall, name: &'static str) {
    let report = walk_recorded_call(call, operator, name).await;
    assert!(report.orders > 1, "{}", report.text());
    assert!(report.findings.is_empty(), "{}", report.text());
}

/// A recorded cancel or a recorded signal against an operator command.
/// The walks of this module are the longest of the explorer, so it has a process of
/// its own: a test run can give each of the two modules a machine.
mod recorded_cancel_and_signal {
    use super::{walks_clean, OperatorCall, RecordedCall};
    use perennial_core_db::db_test_support::own_process::OwnProcess;

    const OWN_PROCESS: OwnProcess = OwnProcess::of_module(
        "sql_tests::v57::races::explore::pairs::command_lock_order::recorded_cancel_and_signal",
        "xc_",
    );

    #[test]
    fn the_walks_run_in_a_process_of_their_own() {
        OWN_PROCESS.run_module();
    }

    /// A recorded cancel of a durable function and an operator cancel of the
    /// same run, in every order with at most two preemptions, never wait for
    /// each other in a cycle, and the cancel applies once.
    #[tokio::test]
    async fn a_recorded_cancel_and_an_operator_cancel_of_one_run_serialize_in_every_order() {
        if !OWN_PROCESS.runs_here() {
            return;
        }
        let name = "recorded cancel x operator cancel";
        walks_clean(RecordedCall::Cancel, OperatorCall::Cancel, name).await;
    }

    /// A recorded signal of a durable function and an operator cancel of the
    /// same run, in every order with at most two preemptions, never wait for
    /// each other in a cycle.
    #[tokio::test]
    async fn a_recorded_signal_and_an_operator_cancel_of_one_run_serialize_in_every_order() {
        if !OWN_PROCESS.runs_here() {
            return;
        }
        let name = "recorded signal x operator cancel";
        walks_clean(RecordedCall::Signal, OperatorCall::Cancel, name).await;
    }

    /// A recorded cancel and an operator pause of the same run serialize in
    /// every order with at most two preemptions.
    #[tokio::test]
    async fn a_recorded_cancel_and_an_operator_pause_of_one_run_serialize_in_every_order() {
        if !OWN_PROCESS.runs_here() {
            return;
        }
        let name = "recorded cancel x operator pause";
        walks_clean(RecordedCall::Cancel, OperatorCall::Pause, name).await;
    }

    /// A recorded cancel and an operator end request of the same run serialize
    /// in every order with at most two preemptions.
    #[tokio::test]
    async fn a_recorded_cancel_and_an_operator_end_request_of_one_run_serialize_in_every_order() {
        if !OWN_PROCESS.runs_here() {
            return;
        }
        let name = "recorded cancel x operator end request";
        walks_clean(RecordedCall::Cancel, OperatorCall::EndRequest, name).await;
    }
}

/// A recorded end request against an operator command.
/// The walks of this module are the longest of the explorer, so it has a process of
/// its own: a test run can give each of the two modules a machine.
mod recorded_end_request {
    use super::{walks_clean, OperatorCall, RecordedCall};
    use perennial_core_db::db_test_support::own_process::OwnProcess;

    const OWN_PROCESS: OwnProcess = OwnProcess::of_module(
        "sql_tests::v57::races::explore::pairs::command_lock_order::recorded_end_request",
        "xe_",
    );

    #[test]
    fn the_walks_run_in_a_process_of_their_own() {
        OWN_PROCESS.run_module();
    }

    /// A recorded end request of a durable function and an operator cancel of
    /// the same run, in every order with at most two preemptions, never wait for
    /// each other in a cycle.
    #[tokio::test]
    async fn a_recorded_end_request_and_an_operator_cancel_of_one_run_serialize_in_every_order() {
        if !OWN_PROCESS.runs_here() {
            return;
        }
        let name = "recorded end request x operator cancel";
        walks_clean(RecordedCall::EndRequest, OperatorCall::Cancel, name).await;
    }

    /// A recorded end request and an operator pause of the same run serialize
    /// in every order with at most two preemptions.
    #[tokio::test]
    async fn a_recorded_end_request_and_an_operator_pause_of_one_run_serialize_in_every_order() {
        if !OWN_PROCESS.runs_here() {
            return;
        }
        let name = "recorded end request x operator pause";
        walks_clean(RecordedCall::EndRequest, OperatorCall::Pause, name).await;
    }

    /// A recorded end request and an operator end request of the same run
    /// serialize in every order with at most two preemptions.
    #[tokio::test]
    async fn a_recorded_end_request_and_an_operator_end_request_of_one_run_serialize_in_every_order(
    ) {
        if !OWN_PROCESS.runs_here() {
            return;
        }
        let name = "recorded end request x operator end request";
        walks_clean(RecordedCall::EndRequest, OperatorCall::EndRequest, name).await;
    }
}
