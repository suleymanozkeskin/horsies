//! Tests of the workflow start, start batch and rerun in the caller's
//! transaction: each operation through a driver adapter on a connection of its
//! own and through the core's own transaction, with the same rows; the held
//! keyed start; the outbox; the refusals; a statement that conflicts; and a prelude
//! that cannot reach the database.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use perennial_core_store::broker::outbox::test_definition_of;
use std::sync::Arc;

use uuid::Uuid;

use crate::worker::relay::{relay_app_outbox, relay_same_db_commands};
use perennial_core_db::db::{IsolationLevel, TypedStatement};
use perennial_core_durable::durable::operation_tests::sends_workflow_start_fixture::{
    connected, failed_run, harness, lineage, prepared_keyed_start, prepared_start, rerun_key,
    rerun_request, row_count,
};
use perennial_core_durable::durable_test_support::graph_harness::GraphTestHarness;
use perennial_core_model::catalog::TransientCode;
use perennial_core_model::core::config::app_databases::AppDatabaseName;
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::defaults::RELAY_BATCH;
use perennial_core_model::core::fault_seam::FaultSeam;
use perennial_core_model::core::sql_state::{SqlStateCode, SqlStateOf};
use perennial_core_model::core::task::SendOnce;
use perennial_core_model::core::value_codec::NoValueCodec;
use perennial_core_model::refusal::{CallerStatementCause, Refusal, RefusalCode, RefusalKind};
use perennial_core_operations::operations::caller::database::CallerDatabase;
use perennial_core_operations::operations::caller::test_adapter::TestCallerTransaction;
use perennial_core_operations::operations::caller::workflow_start::answer::HeldCallAnswer;
use perennial_core_operations::operations::caller::workflow_start::answer::{
    CallerStartAnswer, CallerStartBatchAnswer,
};
use perennial_core_operations::operations::caller::workflow_start::rerun::RerunWorkflowRunInCaller;
use perennial_core_operations::operations::caller::workflow_start::start::{
    StartWorkflowBatchInCaller, StartWorkflowInCaller,
};
use perennial_core_operations::operations::{dispatch_caller, CallerOperation};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::connected::ConnectedScope;
use perennial_core_store::broker::core_rows::{checkout_batch, roll_back, StatementLog};
use perennial_core_store::broker::outbox::call_names::{decode_outbox_start, OutboxRetention};
use perennial_core_store::broker::outbox::{
    call_answer_outbox, call_answer_perennial, decode_held_workflow_payload,
    ensure_app_outbox_schema, outbox_start_row, AppOutbox, AppliedCommandOutcome,
    CallAnswerOutcome, HeldCallOrigin, HeldWorkflowKind, OutboxError, OutcomeUnknowableReason,
};
use perennial_core_store::broker::pools::{
    open_pools_for_test_url, session_core_pool_for_test_url,
};
use perennial_core_store::history::rerun::caller::OwnTransaction;
use perennial_core_store::history::rerun::{
    CallerResult, CallerStatement, CallerTransaction, CallerWorkflowRerunOutcome, RerunKey,
};
use perennial_core_store::test_support::broken_rows::{breach_text, change_one_row, lift_checks};
use perennial_core_store::test_support::TestDatabase;
use perennial_core_store::workflow_engine::start::{
    prepare_workflow_start_batch, PrepareWorkflowStartConfig, PreparedWorkflowStartBatch,
    WorkflowStartBatch, WorkflowStartItem,
};
use perennial_core_store::workflow_engine::start_statement::OWE_START_NOTICES;

static CHECKOUT: TypedStatement =
    TypedStatement::new("workflow_start_in_caller_test_checkout", "SELECT 1", &[]);

pub(super) fn main_database() -> AppDatabaseName {
    AppDatabaseName::parse("main").expect("a database name")
}

/// Runs `op` on a driver adapter with its own connection, then commits or
/// rolls back as the caller does.
pub(super) async fn run_driver<O: CallerOperation>(
    h: &GraphTestHarness,
    on: &Connected,
    op: O,
    commit: bool,
) -> Result<O::Answer, Refusal> {
    let mut caller = TestCallerTransaction::begin(h.db.url()).await;
    let answer = dispatch_caller(on, op, &mut caller, &FaultSeam::Production).await;
    match commit {
        true => caller.commit().await,
        false => caller.rollback().await,
    }
    answer
}

/// Runs `op` on the core's own transaction, then commits or rolls back.
async fn run_own<O: CallerOperation>(
    h: &GraphTestHarness,
    on: &Connected,
    op: O,
    commit: bool,
) -> Result<O::Answer, Refusal> {
    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, &CHECKOUT, deadline)
        .await
        .expect("checkout");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let answer = {
        let mut own = OwnTransaction::new(&mut tx, deadline);
        dispatch_caller(on, op, &mut own, &FaultSeam::Production).await
    };
    match commit {
        true => tx.commit(deadline).await.expect("commit"),
        false => roll_back(tx, deadline).await.expect("roll back"),
    }
    answer
}

fn call_of(
    outcome: &CallerWorkflowRerunOutcome,
) -> &perennial_core_store::broker::outbox::DeferredCallRecord {
    match outcome {
        CallerWorkflowRerunOutcome::Written { call, .. }
        | CallerWorkflowRerunOutcome::Held { call, .. }
        | CallerWorkflowRerunOutcome::Deferred { call } => call,
    }
}

fn rerun_op(h: &GraphTestHarness, source: Uuid, key: RerunKey) -> (RerunWorkflowRunInCaller, Uuid) {
    let request = rerun_request(h, source, key);
    let run = request.command_id;
    (
        RerunWorkflowRunInCaller::new(request, CallerDatabase::Engine, main_database()),
        run,
    )
}

/// The facts of the new run and its wake-up entry, with no id.
async fn rows_of_run(h: &GraphTestHarness, run: Uuid) -> Option<(i16, i16, i16)> {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    client
        .query_opt(
            "SELECT w.origin, w.form, q.state \
             FROM perennial.perennial_workflow_runs w \
             JOIN perennial.perennial_wake_up_queue q ON q.workflow_run_id = w.id \
             WHERE w.id = $1",
            &[&run],
        )
        .await
        .expect("the run rows")
        .map(|row| (row.get(0), row.get(1), row.get(2)))
}

#[tokio::test]
async fn a_workflow_rerun_in_a_database_step_carries_its_parent_run_and_step() {
    let h = harness().await;
    let on = connected(&h).await;
    let source = failed_run(&h).await;
    let parent = Uuid::from_u128(0x0190_0000_0000_7000_8000_0000_0000_0abc);
    let (op, run) = rerun_op(&h, source, RerunKey::Unkeyed);
    let op = op.with_origin(HeldCallOrigin::database_step(parent, 7));
    let outcome = run_driver(&h, &on, op, true).await.expect("written");
    assert!(matches!(
        outcome,
        CallerWorkflowRerunOutcome::Written { workflow_run_id, .. } if workflow_run_id == run
    ));
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let row = client
        .query_one(
            "SELECT origin, started_by_workflow_run_id, started_by_step_seq \
             FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("read the rerun lineage");
    let origin: i16 = row.get(0);
    let started_by: Option<Uuid> = row.get(1);
    let step: Option<i32> = row.get(2);
    assert_eq!((origin, started_by, step), (4, Some(parent), Some(7)));
    h.teardown().await;
}

#[tokio::test]
async fn an_unkeyed_rerun_writes_its_run_inline_and_commits_or_rolls_back_with_the_caller() {
    let h = harness().await;
    let on = connected(&h).await;
    let source = failed_run(&h).await;
    let (rolled_op, rolled_run) = rerun_op(&h, source, RerunKey::Unkeyed);
    let rolled = run_driver(&h, &on, rolled_op, false)
        .await
        .expect("written");
    assert!(matches!(
        rolled,
        CallerWorkflowRerunOutcome::Written { workflow_run_id, .. } if workflow_run_id == rolled_run
    ));
    assert_eq!(lineage(&h, rolled_run).await, None);
    let answer = call_answer_perennial(
        &h.pool,
        StatementLog::Off,
        &main_database(),
        call_of(&rolled),
    )
    .await
    .expect("answer");
    assert_eq!(answer, CallAnswerOutcome::NotCommittedYet);

    let (op, run) = rerun_op(&h, source, RerunKey::Unkeyed);
    let committed = run_driver(&h, &on, op, true).await.expect("written");
    assert_eq!(
        lineage(&h, run).await,
        Some((4, Some(source), Some(source)))
    );
    let answer = call_answer_perennial(
        &h.pool,
        StatementLog::Off,
        &main_database(),
        call_of(&committed),
    )
    .await
    .expect("answer");
    assert_eq!(
        answer,
        CallAnswerOutcome::Applied(AppliedCommandOutcome::WorkflowRerunApplied {
            workflow_run_id: run,
            rerun_of_workflow_run_id: source,
            rerun_root_workflow_run_id: source,
            form: WorkflowForm::DurableFunction,
        })
    );
    assert_eq!(row_count(&h, "perennial_caller_commands").await, 0);
    assert_eq!(row_count(&h, "perennial_operator_commands").await, 0);
    h.teardown().await;
}

/// The run row of a rerun that its caller wrote is the record of the call. When something
/// other than retention dropped its partition, the call has no answer.
#[tokio::test]
async fn an_inline_rerun_has_no_answer_when_the_partition_of_its_run_is_lost() {
    let h = harness().await;
    let on = connected(&h).await;
    let source = failed_run(&h).await;
    let (op, run) = rerun_op(&h, source, RerunKey::Unkeyed);
    let committed = run_driver(&h, &on, op, true).await.expect("written");
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let row = client
        .query_one(
            "SELECT tableoid::regclass::text AS leaf \
             FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("the partition of the run");
    let leaf: String = row.get("leaf");
    client
        .batch_execute(&format!("DROP TABLE {leaf}"))
        .await
        .expect("drop the partition");

    let answer = call_answer_perennial(
        &h.pool,
        StatementLog::Off,
        &main_database(),
        call_of(&committed),
    )
    .await
    .expect("answer");
    assert!(
        matches!(
            answer,
            CallAnswerOutcome::OutcomeUnknowable(OutcomeUnknowableReason::PartitionRangeLost {
                state: 1,
                ..
            })
        ),
        "{answer:?}"
    );
    h.teardown().await;
}

/// The run of an inline rerun stores no lineage, which its CHECK does not allow.
/// The answer of its call is an error that names the run.
#[tokio::test]
async fn the_answer_of_an_inline_rerun_whose_run_has_no_lineage_is_an_error_that_names_the_run() {
    let h = harness().await;
    let on = connected(&h).await;
    let source = failed_run(&h).await;
    let (op, run) = rerun_op(&h, source, RerunKey::Unkeyed);
    let written = run_driver(&h, &on, op, true).await.expect("written");
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let checks = ["perennial_workflow_runs_origin_shape"];
    lift_checks(&client, "perennial_workflow_runs", &checks).await;
    change_one_row(
        &client,
        "UPDATE perennial.perennial_workflow_runs \
         SET rerun_of_workflow_run_id = NULL, rerun_root_workflow_run_id = NULL WHERE id = $1",
        &[&run],
    )
    .await;

    let refused = call_answer_perennial(
        &h.pool,
        StatementLog::Off,
        &main_database(),
        call_of(&written),
    )
    .await
    .expect_err("a rerun with no lineage has no answer");

    let OutboxError::Broker(refused) = &refused else {
        panic!("expected a broken row, got {refused:?}");
    };
    assert_eq!(
        breach_text(refused),
        format!("the run of the inline workflow rerun {run} has no rerun lineage")
    );
    h.teardown().await;
}

#[tokio::test]
async fn the_driver_adapter_and_the_core_transaction_write_the_same_rows_for_a_rerun() {
    let h = harness().await;
    let on = connected(&h).await;
    let source = failed_run(&h).await;
    let (driver_op, driver_run) = rerun_op(&h, source, RerunKey::Unkeyed);
    run_driver(&h, &on, driver_op, true).await.expect("driver");
    let (own_op, own_run) = rerun_op(&h, source, RerunKey::Unkeyed);
    run_own(&h, &on, own_op, true).await.expect("own");
    let driver_rows = rows_of_run(&h, driver_run).await;
    assert!(driver_rows.is_some());
    assert_eq!(driver_rows, rows_of_run(&h, own_run).await);
    assert_eq!(lineage(&h, driver_run).await, lineage(&h, own_run).await);
    h.teardown().await;
}

#[tokio::test]
async fn a_keyed_rerun_is_held_and_the_relay_applies_it_once_under_its_key() {
    let h = harness().await;
    let on = connected(&h).await;
    let source = failed_run(&h).await;
    let (first_op, run) = rerun_op(&h, source, rerun_key());
    let first = run_driver(&h, &on, first_op, true).await.expect("held");
    assert!(matches!(first, CallerWorkflowRerunOutcome::Held { .. }));
    assert_eq!(lineage(&h, run).await, None, "held, not written");
    let answer = call_answer_perennial(
        &h.pool,
        StatementLog::Off,
        &main_database(),
        call_of(&first),
    )
    .await
    .expect("answer");
    assert_eq!(answer, CallAnswerOutcome::NotYetApplied);

    let (second_op, _second_run) = rerun_op(&h, source, rerun_key());
    let second = run_own(&h, &on, second_op, true).await.expect("held");
    let report = relay_same_db_commands(&h.pool, StatementLog::Off, None, None, RELAY_BATCH)
        .await
        .expect("relay");
    assert_eq!(
        (report.applied, report.replayed, report.refused.len()),
        (1, 1, 0)
    );
    assert_eq!(
        lineage(&h, run).await,
        Some((4, Some(source), Some(source)))
    );
    let second_answer = call_answer_perennial(
        &h.pool,
        StatementLog::Off,
        &main_database(),
        call_of(&second),
    )
    .await
    .expect("answer");
    assert!(matches!(
        second_answer,
        CallAnswerOutcome::Applied(AppliedCommandOutcome::WorkflowRerunKeyReplayed {
            workflow_run_id,
            form: WorkflowForm::DurableFunction,
            ..
        }) if workflow_run_id == run
    ));
    h.teardown().await;
}

#[tokio::test]
async fn a_rerun_on_a_separate_app_database_is_deferred_relayed_and_answered() {
    let h = harness().await;
    let on = connected(&h).await;
    let source = failed_run(&h).await;
    let app_db = TestDatabase::create_empty().await;
    let app_pool = session_core_pool_for_test_url(app_db.url(), 2);
    let outbox = AppOutbox::in_public_schema_without_notice(
        AppDatabaseName::parse("orders_app").expect("a name"),
    );
    ensure_app_outbox_schema(&app_pool, &outbox, StatementLog::Off)
        .await
        .expect("install the outbox");
    let request = rerun_request(&h, source, RerunKey::Unkeyed);
    let run = request.command_id;
    let op = RerunWorkflowRunInCaller::new(
        request,
        CallerDatabase::App(outbox.clone()),
        main_database(),
    );
    let mut caller = TestCallerTransaction::begin(app_db.url()).await;
    let outcome = dispatch_caller(&on, op, &mut caller, &FaultSeam::Production)
        .await
        .expect("deferred");
    caller.commit().await;
    let CallerWorkflowRerunOutcome::Deferred { call } = outcome else {
        panic!("an app database defers its calls");
    };
    let answer = call_answer_outbox(&h.pool, &app_pool, StatementLog::Off, &outbox, &call)
        .await
        .expect("answer");
    assert_eq!(answer, CallAnswerOutcome::NotYetApplied);
    let report = relay_app_outbox(
        &h.pool,
        &app_pool,
        &outbox,
        StatementLog::Off,
        None,
        None,
        RELAY_BATCH,
    )
    .await
    .expect("relay");
    assert_eq!((report.applied, report.refused.len()), (1, 0));
    assert_eq!(
        lineage(&h, run).await,
        Some((4, Some(source), Some(source)))
    );
    app_pool.close();
    app_db.drop().await;
    h.teardown().await;
}

/// A driver adapter that fails the statement named `failing` with the
/// SQLSTATE `40001` before it sends it, and runs every other statement.
struct ConflictingDriver {
    inner: TestCallerTransaction,
    failing: &'static str,
}

#[derive(Debug, thiserror::Error)]
#[error("injected serialization failure")]
struct Conflict;

#[derive(Debug, thiserror::Error)]
enum ConflictError {
    #[error(transparent)]
    Injected(#[from] Conflict),
    #[error("{0}")]
    Inner(String),
}

impl CallerTransaction for ConflictingDriver {
    type Error = ConflictError;

    async fn run(&mut self, statement: &CallerStatement) -> Result<CallerResult, ConflictError> {
        if statement.name() == self.failing {
            return Err(Conflict.into());
        }
        self.inner
            .run(statement)
            .await
            .map_err(|error| ConflictError::Inner(error.to_string()))
    }

    fn sql_state(error: &ConflictError) -> SqlStateOf {
        match error {
            ConflictError::Injected(_) => {
                SqlStateOf::Database(SqlStateCode::parse("40001").expect("a SQLSTATE"))
            }
            ConflictError::Inner(_) => SqlStateOf::NotADatabaseError,
        }
    }
}

#[tokio::test]
async fn a_statement_that_conflicts_answers_the_transaction_failure_and_the_core_does_not_end_the_transaction(
) {
    let h = harness().await;
    let on = connected(&h).await;
    let source = failed_run(&h).await;
    let (op, run) = rerun_op(&h, source, RerunKey::Unkeyed);
    let mut driver = ConflictingDriver {
        inner: TestCallerTransaction::begin(h.db.url()).await,
        failing: OWE_START_NOTICES.name(),
    };
    let refusal = dispatch_caller(&on, op, &mut driver, &FaultSeam::Production)
        .await
        .expect_err("the statement after the insert conflicts");
    assert_eq!(
        refusal.kind,
        RefusalKind::CallerTransactionFailed {
            cause: CallerStatementCause::Transient(TransientCode::DatabaseTransactionConflict)
        }
    );
    let inside: i64 = driver
        .inner
        .client()
        .query_one(
            "SELECT count(*) FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("the transaction is still open")
        .get(0);
    assert_eq!(
        inside, 1,
        "the core did not roll back the caller's transaction"
    );
    assert_eq!(lineage(&h, run).await, None, "the core did not commit it");
    driver.inner.rollback().await;
    h.teardown().await;
}

#[tokio::test]
async fn a_prelude_that_cannot_reach_the_database_answers_caller_transaction_failed_and_leaves_the_transaction_alone(
) {
    let h = harness().await;
    let source = failed_run(&h).await;
    let unreachable = Connected::new(
        ConnectedScope::WakeUpChild {
            pools: open_pools_for_test_url(
                "postgresql://postgres@127.0.0.1:1/perennial_p4_c2a_unused",
            ),
            log: StatementLog::Off,
        },
        Arc::new(NoValueCodec),
    );
    let (op, run) = rerun_op(&h, source, RerunKey::Unkeyed);
    let refusal = run_driver(&h, &unreachable, op, true)
        .await
        .expect_err("the own pool is not reachable");
    assert!(
        matches!(
            refusal.kind,
            RefusalKind::CallerTransactionFailed {
                cause: CallerStatementCause::Transient(
                    TransientCode::DatabaseUnreachable | TransientCode::DatabasePoolWaitTimedOut
                )
            }
        ),
        "{refusal:?}"
    );
    assert_eq!(lineage(&h, run).await, None);
    h.teardown().await;
}

#[tokio::test]
async fn a_keyed_start_is_held_on_the_caller_transaction_and_the_relay_starts_the_run() {
    let h = harness().await;
    let on = connected(&h).await;
    let prepared = prepared_keyed_start(&h, "{\"held\":1}", "k-held");
    let run = prepared.workflow_run_id;
    let op = StartWorkflowInCaller::new(
        prepared.clone(),
        test_definition_of(std::slice::from_ref(&prepared)),
        main_database(),
    );
    let answer = run_driver(&h, &on, op, true).await.expect("held");
    let CallerStartAnswer::Held(HeldCallAnswer::SameDatabase { call, .. }) = answer else {
        panic!("the Perennial database holds the row");
    };
    assert_eq!(lineage(&h, run).await, None);
    assert_eq!(row_count(&h, "perennial_caller_commands").await, 1);
    let state = call_answer_perennial(&h.pool, StatementLog::Off, &main_database(), &call)
        .await
        .expect("answer");
    assert_eq!(state, CallAnswerOutcome::NotYetApplied);
    let report = relay_same_db_commands(&h.pool, StatementLog::Off, None, None, RELAY_BATCH)
        .await
        .expect("relay");
    assert_eq!((report.applied, report.refused.len()), (1, 0));
    assert_eq!(lineage(&h, run).await.map(|facts| facts.0), Some(1));
    h.teardown().await;
}

#[tokio::test]
async fn a_keyed_start_writes_the_same_row_through_the_adapter_and_through_the_core_transaction() {
    let h = harness().await;
    let on = connected(&h).await;
    for (commit_through, input) in [(true, "{\"x\":1}"), (false, "{\"x\":2}")] {
        let keyed =
            prepared_keyed_start(&h, input, if commit_through { "k-driver" } else { "k-own" });
        let op = StartWorkflowInCaller::new(
            keyed.clone(),
            test_definition_of(std::slice::from_ref(&keyed)),
            main_database(),
        );
        let answer = match commit_through {
            true => run_driver(&h, &on, op, true).await,
            false => run_own(&h, &on, op, true).await,
        };
        assert!(matches!(
            answer,
            Ok(CallerStartAnswer::Held(HeldCallAnswer::SameDatabase { .. }))
        ));
    }
    assert_eq!(row_count(&h, "perennial_caller_commands").await, 2);
    h.teardown().await;
}

#[tokio::test]
async fn a_batch_of_a_thousand_keyed_starts_is_held_as_one_row_and_the_relay_starts_every_run() {
    let h = harness().await;
    let on = connected(&h).await;
    let items: Vec<WorkflowStartItem> = (0..1000)
        .map(|n| {
            let mut item = WorkflowStartItem::new(
                perennial_core_durable::durable::operation_tests::sends_workflow_start_fixture::GRAPH,
                Some(1),
                h.workflow_class_id,
                format!("{{\"n\":{n}}}").into_bytes(),
            );
            item.once = Some(SendOnce::new(format!("k-{n}"), 3_600).expect("a key"));
            item
        })
        .collect();
    let prepared: PreparedWorkflowStartBatch = prepare_workflow_start_batch(
        &WorkflowStartBatch::new(items),
        &PrepareWorkflowStartConfig::default(),
    )
    .expect("a batch of 1,000");
    let op = StartWorkflowBatchInCaller::new(
        prepared.clone(),
        test_definition_of(&prepared.items),
        main_database(),
    );
    let answer = run_driver(&h, &on, op, true).await.expect("held");
    assert!(matches!(
        answer,
        CallerStartBatchAnswer::Held(HeldCallAnswer::SameDatabase { .. })
    ));
    assert_eq!(row_count(&h, "perennial_caller_commands").await, 1);
    let before = row_count(&h, "perennial_workflow_runs").await;
    let report = relay_same_db_commands(&h.pool, StatementLog::Off, None, None, RELAY_BATCH)
        .await
        .expect("relay");
    assert_eq!((report.applied, report.refused.len()), (1, 0));
    assert_eq!(
        row_count(&h, "perennial_workflow_runs").await - before,
        1000
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_start_on_a_separate_app_database_is_deferred_into_its_outbox() {
    let h = harness().await;
    let on = connected(&h).await;
    let app_db = TestDatabase::create_empty().await;
    let app_pool = session_core_pool_for_test_url(app_db.url(), 2);
    let outbox = AppOutbox::in_public_schema_without_notice(
        AppDatabaseName::parse("orders_app").expect("a name"),
    );
    ensure_app_outbox_schema(&app_pool, &outbox, StatementLog::Off)
        .await
        .expect("install the outbox");
    let prepared = prepared_start(&h, "{\"outbox\":1}");
    let run = prepared.workflow_run_id;
    let row = outbox_start_row(&outbox, &prepared, OutboxRetention::Days(14)).expect("a row");
    let op = StartWorkflowInCaller::new_outbox(row);
    let mut caller = TestCallerTransaction::begin(app_db.url()).await;
    let answer = dispatch_caller(&on, op, &mut caller, &FaultSeam::Production)
        .await
        .expect("deferred");
    caller.commit().await;
    let stored: Vec<u8> = perennial_core_store::test_support::connect(app_db.url())
        .await
        .query_one(
            "SELECT payload FROM perennial_app_outbox WHERE command_id = $1",
            &[&run],
        )
        .await
        .expect("the stored row")
        .get(0);
    assert_eq!(
        decode_outbox_start(&stored)
            .expect("the names decoder reads the row")
            .workflow_run_id,
        run
    );
    assert!(
        decode_held_workflow_payload(HeldWorkflowKind::Start, &stored).is_err(),
        "the held decoder refuses an outbox row"
    );
    let CallerStartAnswer::Held(HeldCallAnswer::AppOutbox { call }) = answer else {
        panic!("an app database defers its calls");
    };
    let state = call_answer_outbox(&h.pool, &app_pool, StatementLog::Off, &outbox, &call)
        .await
        .expect("answer");
    assert_eq!(state, CallAnswerOutcome::NotYetApplied);
    let report = relay_app_outbox(
        &h.pool,
        &app_pool,
        &outbox,
        StatementLog::Off,
        None,
        None,
        RELAY_BATCH,
    )
    .await
    .expect("relay");
    assert_eq!((report.applied, report.refused.len()), (1, 0));
    assert!(lineage(&h, run).await.is_some());
    app_pool.close();
    app_db.drop().await;
    h.teardown().await;
}

#[tokio::test]
async fn a_start_with_an_old_run_id_is_refused_for_its_clock_skew_and_writes_nothing() {
    let h = harness().await;
    let on = connected(&h).await;
    let mut prepared = prepared_start(&h, "{\"skew\":1}");
    let long_ago = chrono::Utc::now() - chrono::TimeDelta::hours(2);
    let mut generator =
        perennial_core_store::history::identity::uuid7::MonotonicUuid7Generator::new(
            move || long_ago.timestamp_millis(),
            || 42,
        );
    prepared.workflow_run_id = generator.mint().expect("an old id");
    let op = StartWorkflowInCaller::new(
        prepared.clone(),
        test_definition_of(std::slice::from_ref(&prepared)),
        main_database(),
    );
    let refusal = run_driver(&h, &on, op, true).await.expect_err("too old");
    assert_eq!(refusal.code(), RefusalCode::ClientClockSkewTooLarge);
    assert_eq!(
        refusal.subject.call,
        perennial_core_operations::operations::CallName::Start
    );
    assert_eq!(row_count(&h, "perennial_workflow_runs").await, 0);
    h.teardown().await;
}

#[tokio::test]
async fn a_start_of_a_class_that_is_not_a_workflow_class_is_refused() {
    let h = harness().await;
    let on = connected(&h).await;
    let mut prepared = prepared_start(&h, "{\"class\":1}");
    prepared.retention_class_id = h.task_class_id;
    let op = StartWorkflowInCaller::new(
        prepared.clone(),
        test_definition_of(std::slice::from_ref(&prepared)),
        main_database(),
    );
    let refusal = run_driver(&h, &on, op, true)
        .await
        .expect_err("a task class");
    assert_eq!(refusal.code(), RefusalCode::RetentionClassNotRegistered);
    h.teardown().await;
}

#[tokio::test]
async fn a_rerun_of_a_run_that_is_not_over_is_refused_before_the_callers_statements() {
    let h = harness().await;
    let on = connected(&h).await;
    let open = h
        .start_graph(
            perennial_core_durable::durable::operation_tests::sends_workflow_start_fixture::GRAPH,
            1,
            b"{}",
        )
        .await;
    let (op, _run) = rerun_op(&h, open, RerunKey::Unkeyed);
    let refusal = run_driver(&h, &on, op, true).await.expect_err("not ended");
    assert_eq!(refusal.code(), RefusalCode::RerunRefusedSourceNotEnded);
    h.teardown().await;
}

#[test]
fn the_refusal_sets_are_the_expected_caller_unions_with_the_transient_class() {
    let sets: [(&[RefusalCode], &[RefusalCode]); 3] = [
        (
            StartWorkflowInCaller::REFUSALS,
            &[RefusalCode::CallerTransactionFailed],
        ),
        (
            StartWorkflowBatchInCaller::REFUSALS,
            &[
                RefusalCode::CallerTransactionFailed,
                RefusalCode::BatchItemRefused,
            ],
        ),
        (
            RerunWorkflowRunInCaller::REFUSALS,
            &[
                RefusalCode::CallerTransactionFailed,
                RefusalCode::RerunRefusedSourceCompleted,
                RefusalCode::RerunRefusedSourceNotEnded,
                RefusalCode::RerunSourceIsChild,
                RefusalCode::RunNotFound,
            ],
        ),
    ];
    for (refusals, required) in sets {
        for code in required {
            assert!(refusals.contains(code), "{code:?}");
        }
        assert!(refusals.contains(&RefusalCode::DatabaseUnreachable));
        assert!(refusals.contains(&RefusalCode::DatabasePoolWaitTimedOut));
        assert!(refusals.contains(&RefusalCode::SendsAndStartsTurnedOff));
        assert!(!refusals.contains(&RefusalCode::OutcomeUnknown));
        assert!(!refusals.contains(&RefusalCode::KeyConflict));
        assert!(!refusals.contains(&RefusalCode::RunLimitFull));
    }
}
