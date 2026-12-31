//! The fixtures of the wire tests of the commands: a client on the database
//! of a workflow harness, the arguments that the tests repeat, and a run that
//! a wake-up quarantined.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde_json::{json, Value};
use uuid::Uuid;

use crate::client::client_core::tests::{checked_on, small_config};
use crate::client::ClientCore;
use perennial_core_db::db::IsolationLevel;
use perennial_core_durable::durable::wake_up::{
    begin_wake_up, BeginWakeUpOutcome, BeginWakeUpRequest,
};
use perennial_core_durable::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, TaskHandlerOutcome, WorkflowSpecConfig,
};
use perennial_core_model::client_settings::app_settings::SendsAndStarts;
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::fault_seam::{FaultSeam, IdClock};
use perennial_core_model::core::id_texts::QuarantineId;
use perennial_core_model::core::wake_up_fence::WakeUpFence;
use perennial_core_model::refusal::{defect_of_panic, CoreComponent, DefectCause, DefectSubject};
use perennial_core_operations::client_calls::call_form::CallForm;
use perennial_core_operations::client_calls::config::CheckedWorker;
use perennial_core_operations::operations::wire::{WireCall, WireReply};
use perennial_core_store::broker::claims::{claim_wake_ups, ClaimWakeUpsRequest};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::test_support::registries::registration_of;
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use perennial_core_store::workflow_engine::quarantine::{
    quarantine_run_in, CodePlace, QuarantineDetail, QuarantineRequest, QuarantineWrite,
};
use perennial_core_store::workflow_engine::unbegun_wake_up::BegunWakeUp;

/// The reason that the commands of the tests give.
pub(crate) const REASON: &str = "a wire test";

/// A client of the app on the database at `url`, with run ids and command
/// ids from `ids`.
pub(crate) fn client_on(url: &str, ids: IdClock) -> ClientCore {
    let checked = checked_on(
        small_config(url),
        SendsAndStarts::Allowed,
        CheckedWorker::NoWorker,
    );
    ClientCore::create_with(checked, FaultSeam::Production, ids)
}

/// A client of the app on the database at `url` under the fault seam
/// `faults`, with the wall clock for ids.
pub(crate) fn client_under(url: &str, faults: FaultSeam) -> ClientCore {
    let checked = checked_on(
        small_config(url),
        SendsAndStarts::Allowed,
        CheckedWorker::NoWorker,
    );
    ClientCore::create_with(checked, faults, IdClock::Wall)
}

/// The reply of the call `op` with `args` and the value bytes `values`.
pub(crate) async fn call(client: &ClientCore, op: &str, args: Value, values: &[u8]) -> WireReply {
    let meta = serde_json::to_vec(&json!({ "op": op, "args": args })).expect("the metadata writes");
    let call = WireCall {
        meta,
        values: values.to_vec(),
    };
    client.run_wire(call, CallForm::Async).await
}

/// The path of the defect `CallShapeRefused` that the call `op` with `args`
/// raises.
pub(crate) async fn shape_refused_path(client: &ClientCore, op: &str, args: Value) -> String {
    let raised =
        futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(call(client, op, args, &[])))
            .await;
    let payload = raised.expect_err("a shape error is a defect");
    let defect = defect_of_panic(payload, DefectSubject::Component(CoreComponent::Dispatch));
    let DefectCause::CallShapeRefused { path } = &defect.cause else {
        panic!("expected CallShapeRefused, got {:?}", defect.cause)
    };
    path.as_str().to_owned()
}

/// The code and the argument of an `InvalidCall` refusal record.
pub(crate) fn invalid_call_of(record: &Value) -> (&str, &str) {
    assert_eq!(record["class"], "InvalidCall", "{record}");
    (
        record["code"].as_str().expect("a code"),
        record["field"].as_str().expect("a field"),
    )
}

/// A durable function definition `name` of `version`.
fn durable(name: &str, version: i16) -> WorkflowSpecConfig {
    WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        version,
        ..WorkflowSpecConfig::graph(name)
    }
}

/// A harness with the graph `wf.main` (one task) and the durable function
/// `dur.wire` in versions 1 and 2.
pub(crate) async fn workflow_harness() -> GraphTestHarness {
    let config = HarnessConfig::default()
        .with_workflow(durable("dur.wire", 1))
        .with_workflow(durable("dur.wire", 2));
    let mut harness = GraphTestHarness::new(config).await;
    harness.on_task("t.a", |_| TaskHandlerOutcome::ok_json(&json!("done")));
    harness.register_builder("wf.main", 1, |_| Ok(one_task_graph()));
    harness
}

fn one_task_graph() -> GraphBlueprint {
    GraphBlueprint {
        nodes: vec![GraphNodeSpec::task(
            1,
            "only",
            GraphTaskNodeSpec::new("t.a"),
            vec![],
        )],
        end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
    }
}

/// Claims and begins the one due wake-up, which must be of `run`.
async fn begin_wake_up_of(harness: &GraphTestHarness, run: Uuid) -> BegunWakeUp {
    let request = ClaimWakeUpsRequest {
        registration: registration_of(&harness.pool, harness.ids.worker_id).await,
        routes: harness.all_wake_up_routes(),
        limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(1),
        runs_held_by_worker: Vec::new(),
    };
    let entry = claim_wake_ups(&harness.pool, StatementLog::Off, &request)
        .await
        .expect("claim")
        .claimed
        .into_iter()
        .next()
        .expect("a wake-up is due");
    assert_eq!(
        entry.workflow_run_id, run,
        "the due wake-up is of another run"
    );
    let begin = BeginWakeUpRequest {
        workflow_run_id: entry.workflow_run_id,
        retention_class_id: entry.retention_class_id,
        worker_id: harness.ids.worker_id,
        claim_generation: entry.claim_generation,
        served_version_ids: None,
        crash_limit: None,
    };
    match begin_wake_up(&harness.pool, StatementLog::Off, &begin)
        .await
        .expect("begin")
    {
        BeginWakeUpOutcome::Begun(begun) | BeginWakeUpOutcome::AlreadyBegun(begun) => begun,
        other @ (BeginWakeUpOutcome::EndedOwedE2 { .. }
        | BeginWakeUpOutcome::StoppedNoWakeUp { .. }
        | BeginWakeUpOutcome::QuarantinedAtCrashLimit { .. }
        | BeginWakeUpOutcome::ReleasedToVersionRoute { .. }
        | BeginWakeUpOutcome::LostClaim
        | BeginWakeUpOutcome::RunAbsent
        | BeginWakeUpOutcome::Defect) => panic!("unexpected begin {other:?}"),
    }
}

/// Quarantines `run` from its begun wake-up and gives the id of the
/// quarantine.
pub(crate) async fn quarantine(harness: &GraphTestHarness, run: Uuid) -> QuarantineId {
    let begun = begin_wake_up_of(harness, run).await;
    let detail = QuarantineDetail::code_raised(CodePlace::GraphBuilder, "a wire test");
    let request = QuarantineRequest {
        run: WorkflowRunLocation {
            workflow_run_id: run,
            retention_class_id: harness.workflow_class_id,
        },
        detail: &detail,
        fence: WakeUpFence {
            worker_id: begun.worker_id,
            claim_generation: begun.claim_generation,
        },
        steps_recorded:
            perennial_core_store::workflow_engine::unbegun_wake_up::StepsRecorded::Known(0),
    };
    let deadline = harness.pool.caller_work_deadline();
    let mut connection = harness
        .pool
        .checkout_before(perennial_core_db::db::CheckoutClass::Batch, deadline)
        .await
        .expect("checkout");
    let mut transaction = connection
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let written = quarantine_run_in(&mut transaction, StatementLog::Off, &request, deadline)
        .await
        .expect("quarantine");
    transaction.commit(deadline).await.expect("commit");
    match written {
        QuarantineWrite::Quarantined(current) => current.quarantine,
        other @ (QuarantineWrite::AlreadyQuarantined(_)
        | QuarantineWrite::AlreadyEnded(_)
        | QuarantineWrite::StateKept(_)
        | QuarantineWrite::LostClaim
        | QuarantineWrite::RunAbsent) => panic!("expected Quarantined, got {other:?}"),
    }
}
