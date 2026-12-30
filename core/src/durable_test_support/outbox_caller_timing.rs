//! Helpers of the tests of `broker::outbox::caller_timing_tests`.

use crate::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use chrono::{DateTime, Utc};
use perennial_core_db::db::{Transaction, TypedStatement, WorkDeadline};
use perennial_core_model::core::config::app_databases::AppDatabaseName;
use perennial_core_model::core::declarations::WorkflowRunDeadline;
use perennial_core_model::core::task::send_types::SendOnce;
use perennial_core_store::broker::caller_transaction::runner::CallerRun;
use perennial_core_store::broker::outbox::{
    encode_start_payload, hold_starts_owned_in_caller, CallerCommandKind, DeferredVerb,
    HeldCallOrigin, Keying,
};
use perennial_core_store::history::enqueue::{
    prepare_task_send, PrepareSendConfig, PreparedTaskSend, TaskSendItem,
};
use perennial_core_store::history::rerun::caller::OwnTransaction;
use perennial_core_store::workflow_engine::start::{
    prepare_workflow_start, PreparedWorkflowStart, WorkflowStartItem,
};
use uuid::Uuid;

pub(crate) static TEST_CHECKOUT: TypedStatement =
    TypedStatement::new("caller_timing_tests_checkout", "SELECT 1", &[]);

/// The workflow of these tests, and its signal.
pub(crate) const WORKFLOW: &str = "wf.sig";

pub(crate) const SIGNAL: &str = "ask";

/// A workflow whose version ends its runs [`AFTER_THE_CALL`] after they are due.
pub(crate) const TIMED_WORKFLOW: &str = "wf.timed";

/// The delay, or the relative deadline, of a call.
pub(crate) const AFTER_THE_CALL: std::time::Duration = std::time::Duration::from_secs(30 * 60);

pub(crate) async fn harness() -> GraphTestHarness {
    let timed = WorkflowSpecConfig::graph(TIMED_WORKFLOW)
        .with_run_deadline(WorkflowRunDeadline::AfterDue(AFTER_THE_CALL));
    let cfg = HarnessConfig::default()
        .with_workflow(WorkflowSpecConfig::graph(WORKFLOW).with_signal(SIGNAL, 4))
        .with_workflow(timed);
    GraphTestHarness::new(cfg).await
}

pub(crate) fn main_database() -> AppDatabaseName {
    AppDatabaseName::parse("main").expect("a database name")
}

pub(crate) fn key() -> SendOnce {
    SendOnce::new("order-7", 3_600).expect("a key")
}

pub(crate) fn send_of(h: &GraphTestHarness, id: Uuid, once: Option<SendOnce>) -> PreparedTaskSend {
    let mut item = TaskSendItem::new("t.echo", h.task_class_id, b"{}".to_vec());
    item.task_run_id = Some(id);
    item.once = once;
    prepare_task_send(&item, &PrepareSendConfig::default()).expect("a valid send")
}

pub(crate) fn start_of(
    h: &GraphTestHarness,
    id: Uuid,
    once: Option<SendOnce>,
) -> PreparedWorkflowStart {
    let mut item = WorkflowStartItem::new(WORKFLOW, Some(1), h.workflow_class_id, b"{}".to_vec());
    item.workflow_run_id = Some(id);
    item.once = once;
    prepare_workflow_start(&item, &Default::default()).expect("a valid start")
}

pub(crate) async fn hold_start(
    tx: &mut Transaction<'_>,
    start: &PreparedWorkflowStart,
    deadline: WorkDeadline,
) -> Result<(), String> {
    let starts = std::slice::from_ref(start);
    let payload = encode_start_payload(start, HeldCallOrigin::Caller).expect("a payload");
    let verb = DeferredVerb::of(CallerCommandKind::WorkflowStart, Keying::Keyed);
    let mut own = OwnTransaction::new(tx, deadline);
    let mut run = CallerRun::new(&mut own);
    match hold_starts_owned_in_caller(&mut run, start.workflow_run_id, verb, payload, starts).await
    {
        Ok(_caller_transaction) => Ok(()),
        Err(error) => Err(format!("{error:?}")),
    }
}

pub(crate) async fn database_time(h: &GraphTestHarness) -> DateTime<Utc> {
    h.db.client()
        .query_one("SELECT clock_timestamp()", &[])
        .await
        .expect("read the clock of the database")
        .get(0)
}
