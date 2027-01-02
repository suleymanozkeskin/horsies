//! The workflows, runs and production transactions that the workflow race
//! tests share.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use tokio::sync::oneshot;
use tokio_postgres::Client;
use uuid::Uuid;

use perennial_core_db::db::{Transaction, TypedStatement, WorkDeadline};
use perennial_core_durable::durable::waits::{SignalArrival, WaitMember, WaitUntil};
use perennial_core_durable::durable::{DurableBodyResult, DurableTurnOutcome};
use perennial_core_durable::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_store::broker::core_rows::{query_in, StatementLog};
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphSignalWaitNodeSpec,
    GraphTimerTarget,
};
use perennial_core_store::workflow_engine::lifecycle::CommandIssuer as EndRequestIssuer;
use perennial_core_store::workflow_engine::signals::{
    prepare_signal, EndRequestCommand, PreparedSignal, SignalDedup, SignalMatchKey,
    SignalSendRequest, SignalSender,
};

/// A graph workflow whose one node waits for the signal [`APPROVAL`].
pub(super) const GRAPH: &str = "wf.sig";
/// A durable function with the signals [`APPROVAL`] and [`GO`].
pub(super) const DURABLE: &str = "dur.sig";
/// A signal of [`GRAPH`] and [`DURABLE`].
pub(super) const APPROVAL: &str = "approval";
/// A signal of [`DURABLE`].
pub(super) const GO: &str = "go";

static PID_IN_TX: TypedStatement =
    TypedStatement::new("races_backend_pid", "SELECT pg_backend_pid() AS pid", &[]);

pub(super) fn durable(name: &str) -> WorkflowSpecConfig {
    WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph(name)
    }
}

/// [`GRAPH`] and [`DURABLE`], each signal with a buffer of 8.
pub(super) async fn signals_fixture() -> GraphTestHarness {
    let cfg = HarnessConfig::default()
        .with_workflow(WorkflowSpecConfig::graph(GRAPH).with_signal(APPROVAL, 8))
        .with_workflow(durable(DURABLE).with_signal(APPROVAL, 8).with_signal(GO, 8))
        .observing_all_definitions();
    let mut h = GraphTestHarness::new(cfg).await;
    h.register_builder(GRAPH, 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::signal_wait(
                1,
                "wait_approval",
                GraphSignalWaitNodeSpec {
                    signal_name: APPROVAL.to_owned(),
                    match_key_rule: perennial_core_model::core::keys::MatchKeyRule::NotTaken,
                    match_key:
                        perennial_core_store::workflow_engine::signals::WaitMatchKey::NotGiven,
                    until: GraphTimerTarget::after_duration(Duration::from_secs(3_600)),
                    publish_as: None,
                },
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    h
}

pub(super) const fn at(h: &GraphTestHarness, run: Uuid) -> WorkflowRunLocation {
    WorkflowRunLocation {
        workflow_run_id: run,
        retention_class_id: h.workflow_class_id,
    }
}

pub(super) fn until_hour() -> WaitUntil {
    WaitUntil::Bound(GraphTimerTarget::after_duration(Duration::from_secs(3_600)))
}

pub(super) fn declared(name: &str) -> WaitMember {
    WaitMember::Signal(SignalArrival::Declared {
        name: name.to_owned(),
        match_key: SignalMatchKey::NoKey,
    })
}

/// A caller's signal `name` to `run` of `workflow`, with its own request id.
pub(super) fn caller_signal(
    h: &GraphTestHarness,
    run: Uuid,
    workflow: &str,
    name: &str,
    dedup: SignalDedup,
) -> PreparedSignal {
    prepare_signal(
        SignalSendRequest {
            target: at(h, run),
            expected:
                perennial_core_store::workflow_engine::expected_run::ExpectedWorkflowRun::named(
                    workflow.to_owned(),
                ),
            signal_name: name.to_owned(),
            payload: b"1".to_vec(),
            match_key: SignalMatchKey::NoKey,
            dedup,
            request_id: mint_workflow_id().expect("a request id"),
        },
        SignalSender::Caller,
    )
    .expect("a valid signal")
}

/// An operator's end request of `run` with a window of one hour.
pub(super) fn end_command(h: &GraphTestHarness, run: Uuid) -> EndRequestCommand {
    EndRequestCommand {
        target: at(h, run),
        window: Duration::from_secs(3_600),
        command_id: mint_workflow_id().expect("a command id"),
        operator_reason: "a race test".to_owned(),
        issuer: EndRequestIssuer::Operator,
    }
}

/// Starts a run of [`DURABLE`] and runs its first wake-up to a wait for
/// first on `members`: the run keeps that open wait.
pub(super) async fn durable_run_waiting_on(h: &GraphTestHarness, members: Vec<WaitMember>) -> Uuid {
    let run = h.start_graph(DURABLE, 1, b"{}").await;
    let report = h
        .durable_turn_of(DURABLE, move |ctx| {
            Box::pin(async move {
                ctx.wait_first(&members, until_hour()).await?;
                Ok(DurableBodyResult::Completed(b"null".to_vec()))
            })
        })
        .await;
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Suspend { .. }),
        "expected an open wait, got {:?}",
        report.outcome
    );
    run
}

/// The backend pid of a production transaction.
pub(super) async fn pid_in(tx: &mut Transaction<'_>, deadline: WorkDeadline) -> i32 {
    let rows = query_in(tx, StatementLog::Off, &PID_IN_TX.bind().finish(), deadline)
        .await
        .expect("read the backend pid");
    rows.first().map(|row| row.get("pid")).expect("one pid row")
}

/// The statement that a race test checks out its production connection with.
pub(super) const fn checkout_statement() -> &'static TypedStatement {
    &PID_IN_TX
}

/// The first answers of the signals of `run` in arrival order: 1 delivered,
/// 2 buffered.
pub(super) async fn accept_answers(observer: &Client, run: Uuid) -> Vec<i16> {
    observer
        .query(
            "SELECT accept_answer FROM perennial.perennial_workflow_run_signals \
             WHERE workflow_run_id = $1 ORDER BY signal_seq",
            &[&run],
        )
        .await
        .expect("read the signals")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

/// The point in the code of a wake-up where the test takes its locks: after
/// the wake-up's first phase (which takes lock X of the run) and before the
/// next frontier of the code.
pub(super) struct HandOff {
    ready: oneshot::Sender<()>,
    go: oneshot::Receiver<()>,
}

impl HandOff {
    /// Tells the test that the code is at the hand-off and waits for its go.
    pub(super) async fn meet(self) {
        self.ready
            .send(())
            .expect("the test waits for the hand-off");
        self.go.await.expect("the test lets the code go on");
    }
}

/// A [`HandOff`] for the code, with the test's ends: the receiver that the
/// code's arrival completes, and the sender of the go.
pub(super) fn hand_off() -> (HandOff, oneshot::Receiver<()>, oneshot::Sender<()>) {
    let (ready, ready_seen) = oneshot::channel();
    let (go_sent, go) = oneshot::channel();
    (HandOff { ready, go }, ready_seen, go_sent)
}
