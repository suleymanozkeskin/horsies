//! Live PostgreSQL tests of a new segment that names another version, against
//! the rules of a move command.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::durable::DurableTurnOutcome;
use crate::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use perennial_core_model::catalog::QuarantineReason;
use perennial_core_model::core::declarations::{
    RunLimitBinding, RunLimitDeclaration, RunLimitScope, RunLimitWhenFull, WaitTarget, WorkflowForm,
};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::workflow_engine::signals::{
    prepare_signal, send_signal, SignalDedup, SignalMatchKey, SignalSendRequest, SignalSender,
};

const WORKFLOW: &str = "dur.seam";
const SIGNAL: &str = "approve";
const LIMIT: &str = "seam.limit";

fn durable(version: i16) -> WorkflowSpecConfig {
    WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        version,
        ..WorkflowSpecConfig::graph(WORKFLOW)
    }
}

/// `dur.seam` version 1 accepts the signal `approve`, version 2 does not, and
/// version 3 has a run limit.
async fn fixture() -> GraphTestHarness {
    let config = HarnessConfig::default()
        .with_run_limit(RunLimitDeclaration {
            name: LIMIT.to_owned(),
            initial_max_open: 1,
            place_reuse: None,
            when_full: RunLimitWhenFull::Wait,
            key_field: None,
            scope: RunLimitScope::WholeLimit,
        })
        .with_workflow(durable(1).with_signal(SIGNAL, 4))
        .with_workflow(durable(2))
        .with_workflow(
            durable(3)
                .with_run_limit(RunLimitBinding {
                    limit_name: LIMIT.to_owned(),
                    scope: RunLimitScope::WholeLimit,
                })
                .with_step_definitions(vec![WaitTarget::Task("t.a".to_owned())]),
        );
    GraphTestHarness::new(config).await
}

/// The outcome of a wake-up whose body starts a new segment on `version`.
async fn start_a_segment_on(h: &GraphTestHarness, version: i16) -> DurableTurnOutcome {
    h.durable_turn_of(WORKFLOW, move |ctx| {
        Box::pin(async move { ctx.new_segment(b"{}".to_vec(), Some(version)) })
    })
    .await
    .outcome
}

fn version_id(h: &GraphTestHarness, version: i16) -> i32 {
    h.ids.workflow_versions[&(WORKFLOW.to_owned(), version)]
}

/// Version 2 has no wait for the signal that the run buffers. The run stops, and
/// its signal stays in its buffer.
#[tokio::test]
async fn a_new_segment_does_not_move_a_run_to_a_version_that_drops_its_buffered_signal() {
    let h = fixture().await;
    let run = h.start_graph(WORKFLOW, 1, b"{}").await;
    let request = SignalSendRequest {
        target: WorkflowRunLocation {
            workflow_run_id: run,
            retention_class_id: h.workflow_class_id,
        },
        expected: perennial_core_store::workflow_engine::expected_run::ExpectedWorkflowRun::named(
            WORKFLOW.to_owned(),
        ),
        signal_name: SIGNAL.to_owned(),
        payload: b"{}".to_vec(),
        match_key: SignalMatchKey::NoKey,
        dedup: SignalDedup::ByRequestId,
        request_id: mint_workflow_id().expect("a request id"),
    };
    let prepared = prepare_signal(request, SignalSender::Caller).expect("a valid signal");
    let _accepted = send_signal(&h.pool, StatementLog::Off, None, None, &prepared)
        .await
        .expect("the signal is accepted");

    let ended = start_a_segment_on(&h, 2).await;

    assert!(
        matches!(
            ended,
            DurableTurnOutcome::Quarantined {
                reason: QuarantineReason::NewSegmentDropsBufferedSignal,
                ..
            }
        ),
        "{ended:?}"
    );
    assert_eq!(
        h.read_run(run, None).await.run.workflow_version_id,
        version_id(&h, 1),
        "the run stays on the version that accepts its signal"
    );
    h.teardown().await;
}

/// Version 3 has a run limit, and the run holds no place in it.
#[tokio::test]
async fn a_new_segment_does_not_move_a_run_into_a_run_limit_without_a_place() {
    let h = fixture().await;
    let run = h.start_graph(WORKFLOW, 1, b"{}").await;

    let ended = start_a_segment_on(&h, 3).await;

    assert!(
        matches!(
            ended,
            DurableTurnOutcome::Quarantined {
                reason: QuarantineReason::NewSegmentChangesRunLimit,
                ..
            }
        ),
        "{ended:?}"
    );
    assert_eq!(
        h.read_run(run, None).await.run.workflow_version_id,
        version_id(&h, 1)
    );
    h.teardown().await;
}
