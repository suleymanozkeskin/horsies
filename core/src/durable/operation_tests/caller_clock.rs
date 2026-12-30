//! Tests of the installation check of a call in the caller's transaction. Two
//! databases with the same registrations stand for two Perennial installations:
//! one is the client's, and the caller's connection is on the other.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::durable::operation_tests::sends_workflow_start_fixture::{
    connected, failed_run, harness, prepared_keyed_start, prepared_start, rerun_request, DURABLE,
};
use crate::durable_test_support::graph_harness::GraphTestHarness;
use perennial_core_model::catalog::DeployCode;
use perennial_core_model::core::config::app_databases::AppDatabaseName;
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::fault_seam::FaultSeam;
use perennial_core_model::core::sql_state::SqlStateOf;
use perennial_core_model::core::SendOnce;
use perennial_core_model::refusal::RefusalKind;
use perennial_core_operations::operations::caller::database::CallerDatabase;
use perennial_core_operations::operations::caller::signals::{
    SignalOrStartWorkflowInCaller, SignalWorkflowInCaller,
};
use perennial_core_operations::operations::caller::task_send::SendTaskInCaller;
use perennial_core_operations::operations::caller::test_adapter::{
    TestCallerTransaction, TestDriverError,
};
use perennial_core_operations::operations::caller::workflow_start::{
    RerunWorkflowRunInCaller, StartWorkflowInCaller,
};
use perennial_core_operations::operations::sends::task_send::SendTask;
use perennial_core_operations::operations::{dispatch_caller, CallerOperation};
use perennial_core_store::broker::connected::CallerInstallation;
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::installation::{
    read_installation_on, reset_installation_on, InstallationId, InstallationReset,
    RecordedInstallation,
};
use perennial_core_store::broker::outbox::{test_definition_of, RunDefinition};
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::history::enqueue::{PrepareSendConfig, TaskSendItem};
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::history::rerun::{
    CallerResult, CallerStatement, CallerTransaction, RerunKey,
};
use perennial_core_store::workflow_engine::signals::{
    SignalDedup, SignalMatchKey, SignalOrStartRequest, SignalSendRequest, SignalTargetKnowledge,
};
use perennial_core_store::workflow_engine::start::{
    prepare_workflow_start, PrepareWorkflowStartConfig, WorkflowStartItem,
};

fn main_database() -> AppDatabaseName {
    AppDatabaseName::parse("main").expect("a database name")
}

fn key() -> SendOnce {
    SendOnce::new("order-1", 3_600).expect("a key")
}

fn send(h: &GraphTestHarness, once: Option<SendOnce>) -> SendTaskInCaller {
    let mut item = TaskSendItem::new("t.echo", h.task_class_id, b"{}".to_vec());
    item.once = once;
    let send = SendTask::prepare(&item, &PrepareSendConfig::default()).expect("a valid send");
    SendTaskInCaller::new(send, main_database())
}

fn start(h: &GraphTestHarness) -> StartWorkflowInCaller {
    let prepared = prepared_start(h, "{}");
    let definition = test_definition_of(std::slice::from_ref(&prepared));
    StartWorkflowInCaller::new(prepared, definition, main_database())
}

fn keyed_start(h: &GraphTestHarness) -> StartWorkflowInCaller {
    let prepared = prepared_keyed_start(h, "{}", "order-1");
    let definition = test_definition_of(std::slice::from_ref(&prepared));
    StartWorkflowInCaller::new(prepared, definition, main_database())
}

async fn rerun(h: &GraphTestHarness) -> RerunWorkflowRunInCaller {
    let source = failed_run(h).await;
    let request = rerun_request(h, source, RerunKey::Unkeyed);
    RerunWorkflowRunInCaller::new(request, CallerDatabase::Engine, main_database())
}

fn signal(h: &GraphTestHarness) -> SignalWorkflowInCaller {
    let request = SignalSendRequest {
        target: WorkflowRunLocation {
            workflow_run_id: mint_workflow_id().expect("a run id"),
            retention_class_id: h.workflow_class_id,
        },
        expected: perennial_core_store::workflow_engine::expected_run::ExpectedWorkflowRun::named(
            DURABLE.to_owned(),
        ),
        signal_name: "approval".to_owned(),
        payload: b"1".to_vec(),
        match_key: SignalMatchKey::NoKey,
        dedup: SignalDedup::ByRequestId,
        request_id: mint_workflow_id().expect("a request id"),
    };
    SignalWorkflowInCaller::on_perennial(request, SignalTargetKnowledge::Located, main_database())
        .expect("a valid signal")
}

fn signal_or_start(h: &GraphTestHarness) -> SignalOrStartWorkflowInCaller {
    let mut item = WorkflowStartItem::new(DURABLE, Some(1), h.workflow_class_id, b"{}".to_vec());
    item.once = Some(key());
    let request = SignalOrStartRequest {
        start: prepare_workflow_start(&item, &PrepareWorkflowStartConfig::default())
            .expect("a valid start"),
        signal_name: "approval".to_owned(),
        payload: b"1".to_vec(),
        match_key: SignalMatchKey::NoKey,
        dedup: SignalDedup::ByRequestId,
    };
    let definition = RunDefinition::Workflow {
        workflow_name: DURABLE.to_owned(),
        version: 1,
        form: WorkflowForm::DurableFunction,
    };
    SignalOrStartWorkflowInCaller::on_perennial(request, definition, main_database())
        .expect("a valid call")
}

/// Gives the database of `h` an installation id of its own. The test databases
/// are copies of one template, so they share the id, as a restored copy does.
async fn reset_installation(h: &GraphTestHarness) -> InstallationId {
    let stored = read_installation_on(&h.pool).await.expect("read the id");
    let RecordedInstallation::Recorded(stored) = stored else {
        panic!("a test database records its installation, got {stored:?}");
    };
    let reset = reset_installation_on(&h.pool, stored)
        .await
        .expect("reset the id");
    let InstallationReset::Reset { current, .. } = reset else {
        panic!("the stored id is the current one, got {reset:?}");
    };
    current
}

/// Runs `op` as a call of the client `on`, in a transaction on the database of
/// `other`: it is refused, and that database holds no row of it.
async fn assert_refused_on<O: CallerOperation>(
    other: &GraphTestHarness,
    on: &Connected,
    op: O,
    call: &str,
) {
    let mut caller = TestCallerTransaction::begin(other.db.url()).await;
    let answer = dispatch_caller(on, op, &mut caller, &FaultSeam::Production)
        .await
        .map(drop);
    assert_eq!(
        answer.as_ref().map_err(|refusal| &refusal.kind),
        Err(&RefusalKind::Deploy(
            DeployCode::CallerConnectionOtherDatabase
        )),
        "{call}"
    );
    let rows: i64 = caller
        .client()
        .query_one(
            "SELECT (SELECT count(*) FROM perennial.perennial_task_runs) \
                  + (SELECT count(*) FROM perennial.perennial_workflow_runs) \
                  + (SELECT count(*) FROM perennial.perennial_caller_commands)",
            &[],
        )
        .await
        .expect("count the rows of the other database")
        .get(0);
    assert_eq!(rows, 0, "{call} wrote into the other database");
    caller.rollback().await;
}

#[tokio::test]
async fn each_call_on_a_connection_of_another_installation_is_refused_and_writes_nothing() {
    let own = harness().await;
    let other = harness().await;
    let _other_id = reset_installation(&other).await;
    let on = connected(&own).await;

    assert_refused_on(&other, &on, send(&own, None), "a send").await;
    assert_refused_on(&other, &on, send(&own, Some(key())), "a keyed send").await;
    assert_refused_on(&other, &on, start(&own), "a start").await;
    assert_refused_on(&other, &on, rerun(&own).await, "a workflow rerun").await;
    assert_refused_on(&other, &on, signal(&own), "a signal").await;
    assert_refused_on(&other, &on, signal_or_start(&own), "a signal or start").await;
    own.teardown().await;
    other.teardown().await;
}

#[tokio::test]
async fn a_database_that_records_no_installation_is_not_the_one_of_the_client() {
    let own = harness().await;
    let other = harness().await;
    let on = connected(&own).await;
    let _deleted = other
        .db
        .client()
        .execute("DELETE FROM perennial.perennial_installation", &[])
        .await
        .expect("delete the row");

    assert_refused_on(&other, &on, start(&own), "a start").await;
    own.teardown().await;
    other.teardown().await;
}

#[tokio::test]
async fn the_refusal_names_the_installation_of_the_callers_connection() {
    let own = harness().await;
    let other = harness().await;
    let other_id = reset_installation(&other).await;
    let on = connected(&own).await;
    let mut caller = TestCallerTransaction::begin(other.db.url()).await;

    let refusal = dispatch_caller(&on, start(&own), &mut caller, &FaultSeam::Production)
        .await
        .expect_err("the caller is on another installation");

    let detail = refusal.detail.as_str();
    assert!(detail.contains(&other_id.to_string()), "{detail}");
    caller.rollback().await;
    own.teardown().await;
    other.teardown().await;
}

/// The client read the old id at its connect. It reads the id of its own
/// database once more, and keeps the new one.
#[tokio::test]
async fn a_client_goes_on_after_its_own_database_got_a_new_installation_id() {
    let h = harness().await;
    let on = connected(&h).await;
    let new_id = RecordedInstallation::Recorded(reset_installation(&h).await);
    let pools = on.open_pools().expect("the pools of the client");

    let first = on.caller_installation(new_id).await.expect("an answer");
    let before = pools.main().sent_by_name().so_far();
    let second = on.caller_installation(new_id).await.expect("an answer");

    assert_eq!(
        (first, second),
        (CallerInstallation::Own, CallerInstallation::Own)
    );
    let sent = pools.main().sent_by_name().since(&before);
    assert!(sent.is_empty(), "the id is kept: {sent:?}");
    let mut caller = TestCallerTransaction::begin(h.db.url()).await;
    let answer = dispatch_caller(&on, start(&h), &mut caller, &FaultSeam::Production).await;
    assert!(answer.is_ok(), "{answer:?}");
    caller.rollback().await;
    h.teardown().await;
}

#[tokio::test]
async fn a_client_that_cannot_read_its_own_installation_again_fails_the_callers_transaction() {
    let own = harness().await;
    let other = harness().await;
    let _other_id = reset_installation(&other).await;
    let on = connected(&own).await;
    let call = start(&own);
    own.teardown().await;
    let mut caller = TestCallerTransaction::begin(other.db.url()).await;

    let refusal = dispatch_caller(&on, call, &mut caller, &FaultSeam::Production)
        .await
        .expect_err("the database of the client is gone");

    assert!(
        matches!(refusal.kind, RefusalKind::CallerTransactionFailed { .. }),
        "{refusal:?}"
    );
    caller.rollback().await;
    other.teardown().await;
}

/// A caller transaction that records the name of each statement.
struct Recording {
    inner: TestCallerTransaction,
    ran: Vec<&'static str>,
}

impl CallerTransaction for Recording {
    type Error = TestDriverError;

    async fn run(&mut self, statement: &CallerStatement) -> Result<CallerResult, TestDriverError> {
        self.ran.push(statement.name());
        self.inner.run(statement).await
    }

    fn sql_state(error: &TestDriverError) -> SqlStateOf {
        TestCallerTransaction::sql_state(error)
    }
}

#[tokio::test]
async fn the_check_of_a_right_call_sends_no_statement_of_its_own() {
    let h = harness().await;
    let on = connected(&h).await;
    let mut caller = Recording {
        inner: TestCallerTransaction::begin(h.db.url()).await,
        ran: Vec::new(),
    };
    let pools = on.open_pools().expect("the pools of the client");
    let before = pools.main().sent_by_name().so_far();

    let answer = dispatch_caller(&on, keyed_start(&h), &mut caller, &FaultSeam::Production).await;

    // The held call starts the watch of the caller's commit. Its reads are no part of the
    // check, and the first one can come before or after this line.
    let mut sent = pools.main().sent_by_name().since(&before);
    let _reads_of_the_watch = sent.remove("caller_transaction_status");
    assert!(sent.is_empty(), "on the client's pool: {sent:?}");
    assert!(answer.is_ok(), "{answer:?}");
    assert_eq!(
        caller.ran,
        [
            "caller_read_clock",
            "outbox_held_start_resolve_ranges",
            "outbox_held_caller_command_insert"
        ]
    );
    caller.inner.rollback().await;
    h.teardown().await;
}
