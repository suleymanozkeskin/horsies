//! Helpers of the tests of `workflow_engine::signals`.

use crate::durable::frontier::{
    run_durable_wake_up, DurableContext, DurableRunOptions, DurableWakeUpReport,
};
use crate::durable::waits::{SignalArrival, WaitMember, WaitUntil};
use crate::durable::wake_up::{begin_wake_up, BeginWakeUpOutcome, BeginWakeUpRequest};
use crate::durable::{DurableBodyError, DurableBodyResult};
use crate::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use perennial_core_model::catalog::WorkflowRunState;
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_store::broker::claims::{claim_wake_ups, ClaimWakeUpsRequest};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::test_support::registries::registration_of;
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphSignalWaitNodeSpec,
    GraphTimerTarget,
};
use perennial_core_store::workflow_engine::lifecycle::CommandIssuer as EndRequestIssuer;
use perennial_core_store::workflow_engine::signals::{
    prepare_signal, send_signal, EndRequestCommand, SignalDedup, SignalMatchKey, SignalSendAnswer,
    SignalSendError, SignalSendRequest, SignalSender,
};
use perennial_core_store::workflow_engine::unbegun_wake_up::BegunWakeUp;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;
use uuid::Uuid;

pub type BodyFuture<'a> =
    Pin<Box<dyn Future<Output = Result<DurableBodyResult, DurableBodyError>> + Send + 'a>>;

pub fn durable(name: &str) -> WorkflowSpecConfig {
    WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph(name)
    }
}

pub async fn fixture() -> GraphTestHarness {
    let cfg = HarnessConfig::default()
        .with_workflow(WorkflowSpecConfig::graph("wf.sig").with_signal("approval", 2))
        .with_workflow(
            durable("dur.sig")
                .with_signal("approval", 2)
                .with_signal("ask", 4),
        )
        .with_workflow(durable("dur.peer").with_signal("ask", 4))
        .observing_all_definitions();
    let mut h = GraphTestHarness::new(cfg).await;
    h.register_builder("wf.sig", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::signal_wait(
                1,
                "wait_approval",
                GraphSignalWaitNodeSpec {
                    signal_name: "approval".to_owned(),
                    match_key_rule: perennial_core_model::core::keys::MatchKeyRule::NotTaken,
                    match_key:
                        perennial_core_store::workflow_engine::signals::WaitMatchKey::NotGiven,
                    until: GraphTimerTarget::after_duration(Duration::from_secs(3600)),
                    publish_as: None,
                },
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    h
}

pub fn at(h: &GraphTestHarness, run: Uuid) -> WorkflowRunLocation {
    WorkflowRunLocation {
        workflow_run_id: run,
        retention_class_id: h.workflow_class_id,
    }
}

pub fn request(
    h: &GraphTestHarness,
    run: Uuid,
    workflow: &str,
    name: &str,
    payload: &[u8],
) -> SignalSendRequest {
    SignalSendRequest {
        target: at(h, run),
        expected: perennial_core_store::workflow_engine::expected_run::ExpectedWorkflowRun::named(
            workflow.to_owned(),
        ),
        signal_name: name.to_owned(),
        payload: payload.to_vec(),
        match_key: SignalMatchKey::NoKey,
        dedup: SignalDedup::ByRequestId,
        request_id: mint_workflow_id().expect("request id"),
    }
}

pub async fn send(
    h: &GraphTestHarness,
    req: SignalSendRequest,
) -> Result<SignalSendAnswer, SignalSendError> {
    let prepared = prepare_signal(req, SignalSender::Caller).expect("valid signal");
    send_signal(&h.pool, StatementLog::Off, None, None, &prepared).await
}

pub(crate) async fn begin_next(h: &GraphTestHarness) -> Option<BegunWakeUp> {
    let request = ClaimWakeUpsRequest {
        registration: registration_of(&h.pool, h.ids.worker_id).await,
        routes: h.all_wake_up_routes(),
        limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(1),
        runs_held_by_worker: Vec::new(),
    };
    let entry = claim_wake_ups(&h.pool, StatementLog::Off, &request)
        .await
        .expect("claim")
        .claimed
        .into_iter()
        .next()?;
    let begin = BeginWakeUpRequest {
        workflow_run_id: entry.workflow_run_id,
        retention_class_id: entry.retention_class_id,
        worker_id: h.ids.worker_id,
        claim_generation: entry.claim_generation,
        served_version_ids: None,
        crash_limit: None,
    };
    match begin_wake_up(&h.pool, StatementLog::Off, &begin)
        .await
        .expect("begin")
    {
        BeginWakeUpOutcome::Begun(begun) | BeginWakeUpOutcome::AlreadyBegun(begun) => Some(begun),
        other @ (BeginWakeUpOutcome::EndedOwedE2 { .. }
        | BeginWakeUpOutcome::StoppedNoWakeUp { .. }
        | BeginWakeUpOutcome::QuarantinedAtCrashLimit { .. }
        | BeginWakeUpOutcome::ReleasedToVersionRoute { .. }
        | BeginWakeUpOutcome::LostClaim
        | BeginWakeUpOutcome::RunAbsent
        | BeginWakeUpOutcome::Defect) => panic!("unexpected begin {other:?}"),
    }
}

pub async fn turn<F>(h: &GraphTestHarness, body: F) -> DurableWakeUpReport
where
    F: for<'a> FnOnce(&'a mut DurableContext) -> BodyFuture<'a> + Send,
{
    let begun = begin_next(h).await.expect("a wake-up is due");
    run_durable_wake_up(
        Arc::clone(&h.pool),
        StatementLog::Off,
        &begun,
        &DurableRunOptions::for_test_url(h.db.url()),
        body,
    )
    .await
    .expect("durable wake-up")
}

pub async fn state_of(h: &GraphTestHarness, run: Uuid) -> WorkflowRunState {
    h.read_run(run, None).await.run.state
}

pub fn until_hour() -> WaitUntil {
    WaitUntil::Bound(GraphTimerTarget::after_duration(Duration::from_secs(3600)))
}

pub fn approval() -> WaitMember {
    WaitMember::Signal(SignalArrival::Declared {
        name: "approval".to_owned(),
        match_key: SignalMatchKey::NoKey,
    })
}

pub async fn count(h: &GraphTestHarness, sql: &str, run: Uuid) -> i64 {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    client.query_one(sql, &[&run]).await.expect("count").get(0)
}

pub(crate) fn end_command(h: &GraphTestHarness, run: Uuid, window: Duration) -> EndRequestCommand {
    EndRequestCommand {
        target: at(h, run),
        window,
        command_id: mint_workflow_id().expect("command id"),
        operator_reason: "release the slot".to_owned(),
        issuer: EndRequestIssuer::Operator,
    }
}

pub async fn finish_step_tasks(h: &GraphTestHarness, count: usize) {
    for _task in 0..count {
        let running = h
            .claim_and_begin_one_task()
            .await
            .expect("a step task is due");
        let echoed = running.ctx.raw_input[1..].to_vec();
        let outcome =
            crate::durable_test_support::graph_harness::TaskHandlerOutcome::Completed(echoed);
        h.finish_running_attempt(&running, outcome, None).await;
    }
}

pub(crate) async fn waits_for_ask(
    ctx: &mut DurableContext,
) -> Result<DurableBodyResult, DurableBodyError> {
    let ask = WaitMember::Signal(SignalArrival::Declared {
        name: "ask".to_owned(),
        match_key: SignalMatchKey::NoKey,
    });
    ctx.wait_first(&[ask], until_hour()).await?;
    Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
}
