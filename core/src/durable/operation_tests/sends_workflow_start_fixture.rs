//! The database and the values that the tests of the workflow start and rerun
//! operations share.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use crate::durable::{DurableBodyResult, DurableContext, DurableTurnOutcome};
use crate::durable_test_support::graph_harness::{
    DurableBodyFuture, GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::task::SendOnce;
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::history::rerun::{RerunKey, WorkflowRerunRequest};
use perennial_core_store::workflow_engine::start::{
    prepare_workflow_start, PrepareWorkflowStartConfig, PreparedWorkflowStart, WorkflowStartItem,
};

/// A graph workflow that tests start.
pub(crate) const GRAPH: &str = "wf.start.graph";
/// A durable function that tests start, fail and rerun.
pub(crate) const DURABLE: &str = "dur.start.rerun";

/// A database with both workflows registered.
pub(crate) async fn harness() -> GraphTestHarness {
    let durable = WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph(DURABLE)
    };
    GraphTestHarness::new(
        HarnessConfig::default()
            .with_workflow(WorkflowSpecConfig::graph(GRAPH))
            .with_workflow(durable),
    )
    .await
}

/// A connected scope on the database of `h`, with plain values.
pub(crate) async fn connected(h: &GraphTestHarness) -> Connected {
    Connected::for_test_url(h.db.url()).await
}

/// The prepared start of the graph workflow with the JSON input `input`.
pub(crate) fn prepared_start(h: &GraphTestHarness, input: &str) -> PreparedWorkflowStart {
    let item = WorkflowStartItem::new(
        GRAPH,
        Some(1),
        h.workflow_class_id,
        input.as_bytes().to_vec(),
    );
    prepare_workflow_start(&item, &PrepareWorkflowStartConfig::default()).expect("a valid start")
}

/// The prepared start of the graph workflow with the key `key` kept for an hour.
pub(crate) fn prepared_keyed_start(
    h: &GraphTestHarness,
    input: &str,
    key: &str,
) -> PreparedWorkflowStart {
    let mut item = WorkflowStartItem::new(
        GRAPH,
        Some(1),
        h.workflow_class_id,
        input.as_bytes().to_vec(),
    );
    item.once = Some(SendOnce::new(key, 3600).expect("a valid key"));
    prepare_workflow_start(&item, &PrepareWorkflowStartConfig::default()).expect("a valid start")
}

fn fails(_ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        Ok(DurableBodyResult::Failed {
            error_code: "USER_ERR".to_owned(),
            error_message: None,
            error_data: None,
        })
    })
}

/// A durable run that started and failed: a source that a rerun accepts.
pub(crate) async fn failed_run(h: &GraphTestHarness) -> Uuid {
    let run = h.start_graph(DURABLE, 1, b"{\"n\":3}").await;
    let report = h.durable_turn_of(DURABLE, fails).await;
    assert!(matches!(report.outcome, DurableTurnOutcome::Failed { .. }));
    run
}

/// A rerun request of the run `source`, with a fresh command id.
pub(crate) fn rerun_request(
    h: &GraphTestHarness,
    source: Uuid,
    key: RerunKey,
) -> WorkflowRerunRequest {
    WorkflowRerunRequest {
        command_id: mint_workflow_id().expect("a command id"),
        source: WorkflowRunLocation {
            workflow_run_id: source,
            retention_class_id: h.workflow_class_id,
        },
        operator_reason: "rerun for the test".to_owned(),
        key,
        trace: None,
    }
}

/// A key of a rerun.
pub(crate) fn rerun_key() -> RerunKey {
    RerunKey::Keyed(SendOnce::new("rerun-once", 3600).expect("a valid key"))
}

/// The origin, rerun source and chain root of the run `run`; `None` with no
/// run row.
pub(crate) async fn lineage(
    h: &GraphTestHarness,
    run: Uuid,
) -> Option<(i16, Option<Uuid>, Option<Uuid>)> {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    client
        .query_opt(
            "SELECT origin, rerun_of_workflow_run_id, rerun_root_workflow_run_id \
             FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("the lineage read")
        .map(|row| (row.get(0), row.get(1), row.get(2)))
}

/// The count of rows of the table `table` of the schema `perennial`.
pub(crate) async fn row_count(h: &GraphTestHarness, table: &str) -> i64 {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    client
        .query_one(&format!("SELECT count(*) FROM perennial.{table}"), &[])
        .await
        .expect("the count")
        .get(0)
}
