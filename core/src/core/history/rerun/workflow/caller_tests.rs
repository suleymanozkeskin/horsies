//! Live PostgreSQL tests of the workflow rerun in a caller's transaction:
//! the inline unkeyed form that commits or rolls back with the caller, the
//! held keyed form (caller command kind 8) that the relay applies under its
//! key, and the outbox form of a separate app database.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use super::*;
use crate::broker::core_rows::checkout_batch;
use crate::broker::outbox::{
    call_answer_horsies, call_answer_outbox, ensure_app_outbox_schema, AppOutbox,
    AppliedCommandOutcome, CallAnswerOutcome, DeferredCallRecord, DeferredCallStorage,
};
use crate::broker::pools::session_core_pool_for_test_url;
use crate::broker::registries::WorkflowForm;
use crate::core::config::app_databases::AppDatabaseName;
use crate::core::defaults::RELAY_BATCH;
use crate::core::history::identity::uuid7::mint_workflow_id;
use crate::db::{IsolationLevel, TypedStatement};
use crate::test_support::TestDatabase;
use crate::worker::relay::{relay_app_outbox, relay_same_db_commands};
use crate::workflow_engine::durable::{DurableBodyResult, DurableContext, DurableTurnOutcome};
use crate::workflow_engine::port_tests::support::{
    DurableBodyFuture, GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};

static TEST_CHECKOUT: TypedStatement =
    TypedStatement::new("workflow_rerun_in_test_checkout", "SELECT 1", &[]);

fn durable(name: &str) -> WorkflowSpecConfig {
    WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph(name)
    }
}

async fn fixture() -> GraphTestHarness {
    GraphTestHarness::new(HarnessConfig::default().with_workflow(durable("dur.rin"))).await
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

async fn failed_run(h: &GraphTestHarness) -> Uuid {
    let run = h.start_graph("dur.rin", 1, b"{\"n\":3}").await;
    let report = h.durable_turn_of("dur.rin", fails).await;
    assert!(matches!(report.outcome, DurableTurnOutcome::Failed { .. }));
    run
}

fn request(h: &GraphTestHarness, source: Uuid, key: RerunKey) -> WorkflowRerunRequest {
    WorkflowRerunRequest {
        command_id: mint_workflow_id().expect("command id"),
        source: WorkflowRunLocation {
            workflow_run_id: source,
            retention_class_id: h.workflow_class_id,
        },
        operator_reason: "rerun in the caller's transaction".to_owned(),
        key,
        trace: None,
    }
}

fn keyed() -> RerunKey {
    RerunKey::Keyed(SendOnce {
        key: "rerun-in-once".to_owned(),
        keep_secs: Some(3600),
    })
}

fn main_database() -> AppDatabaseName {
    AppDatabaseName::parse("main").expect("name")
}

/// The run's origin, rerun source and chain root; `None` with no run row.
async fn lineage(h: &GraphTestHarness, run: Uuid) -> Option<(i16, Option<Uuid>, Option<Uuid>)> {
    let client = crate::test_support::connect(h.db.url()).await;
    client
        .query_opt(
            "SELECT origin, rerun_of_workflow_run_id, rerun_root_workflow_run_id \
             FROM horsies.horsies_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("lineage")
        .map(|row| (row.get(0), row.get(1), row.get(2)))
}

async fn rerun_in(
    h: &GraphTestHarness,
    request: &WorkflowRerunRequest,
    commit: bool,
) -> CallerWorkflowRerunOutcome {
    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, &TEST_CHECKOUT, deadline)
        .await
        .expect("checkout");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let outcome = rerun_workflow_in_caller_tx(
        &h.pool,
        &mut tx,
        StatementLog::Off,
        main_database(),
        None,
        request,
        deadline,
    )
    .await
    .expect("the rerun in the caller's transaction");
    if commit {
        tx.commit(deadline).await.expect("commit");
    } else {
        crate::broker::core_rows::roll_back(tx, deadline)
            .await
            .expect("rollback");
    }
    outcome
}

fn call_of(outcome: &CallerWorkflowRerunOutcome) -> &DeferredCallRecord {
    match outcome {
        CallerWorkflowRerunOutcome::Written { call, .. }
        | CallerWorkflowRerunOutcome::Held { call, .. } => call,
    }
}

#[tokio::test]
async fn an_unkeyed_rerun_in_a_callers_transaction_writes_its_run_inline_and_commits_or_rolls_back_with_it(
) {
    let h = fixture().await;
    let source = failed_run(&h).await;
    let rolled_request = request(&h, source, RerunKey::Unkeyed);
    let rolled = rerun_in(&h, &rolled_request, false).await;
    assert!(matches!(
        rolled,
        CallerWorkflowRerunOutcome::Written { workflow_run_id, .. }
            if workflow_run_id == rolled_request.command_id
    ));
    assert_eq!(lineage(&h, rolled_request.command_id).await, None);
    let answer = call_answer_horsies(
        &h.pool,
        StatementLog::Off,
        &main_database(),
        call_of(&rolled),
    )
    .await
    .expect("answer");
    assert_eq!(answer, CallAnswerOutcome::NotCommittedYet);

    let committed_request = request(&h, source, RerunKey::Unkeyed);
    let committed = rerun_in(&h, &committed_request, true).await;
    let run = committed_request.command_id;
    assert_eq!(
        call_of(&committed).storage,
        DeferredCallStorage::SameDbInline
    );
    assert_eq!(
        lineage(&h, run).await,
        Some((4, Some(source), Some(source)))
    );
    let answer = call_answer_horsies(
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
        })
    );
    let commands: i64 = crate::test_support::connect(h.db.url())
        .await
        .query_one(
            "SELECT (SELECT count(*) FROM horsies.horsies_caller_commands) \
                  + (SELECT count(*) FROM horsies.horsies_operator_commands)",
            &[],
        )
        .await
        .expect("commands")
        .get(0);
    assert_eq!(commands, 0, "an inline rerun writes no command row");
    h.teardown().await;
}

#[tokio::test]
async fn a_keyed_rerun_in_a_callers_transaction_is_held_and_the_relay_applies_it_once_under_its_key(
) {
    let h = fixture().await;
    let source = failed_run(&h).await;
    let first_request = request(&h, source, keyed());
    let first = rerun_in(&h, &first_request, true).await;
    assert!(matches!(first, CallerWorkflowRerunOutcome::Held { .. }));
    assert_eq!(
        lineage(&h, first_request.command_id).await,
        None,
        "held, not written"
    );
    let database = main_database();
    let answer = call_answer_horsies(&h.pool, StatementLog::Off, &database, call_of(&first))
        .await
        .expect("answer");
    assert_eq!(answer, CallAnswerOutcome::NotYetApplied);

    let second = rerun_in(&h, &request(&h, source, keyed()), true).await;
    let report = relay_same_db_commands(&h.pool, StatementLog::Off, None, None, RELAY_BATCH)
        .await
        .expect("relay");
    assert_eq!((report.applied, report.replayed, report.refused), (1, 1, 0));
    let run = first_request.command_id;
    assert_eq!(
        lineage(&h, run).await,
        Some((4, Some(source), Some(source)))
    );
    let first_answer = call_answer_horsies(&h.pool, StatementLog::Off, &database, call_of(&first))
        .await
        .expect("answer");
    assert_eq!(
        first_answer,
        CallAnswerOutcome::Applied(AppliedCommandOutcome::WorkflowRerunApplied {
            workflow_run_id: run,
            rerun_of_workflow_run_id: source,
            rerun_root_workflow_run_id: source,
        })
    );
    let second_answer =
        call_answer_horsies(&h.pool, StatementLog::Off, &database, call_of(&second))
            .await
            .expect("answer");
    assert!(
        matches!(
            second_answer,
            CallAnswerOutcome::Applied(AppliedCommandOutcome::WorkflowKeyReplayed {
                workflow_run_id,
                ..
            }) if workflow_run_id == run
        ),
        "the second rerun of the key answers the first run: {second_answer:?}"
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_rerun_written_in_a_separate_app_databases_outbox_is_relayed_and_answered() {
    let h = fixture().await;
    let source = failed_run(&h).await;
    let app_db = TestDatabase::create_empty().await;
    let app_pool = session_core_pool_for_test_url(app_db.url(), 2);
    let outbox = AppOutbox::in_public_schema_without_notice(
        AppDatabaseName::parse("orders_app").expect("name"),
    );
    ensure_app_outbox_schema(&app_pool, &outbox, StatementLog::Off)
        .await
        .expect("install the outbox");
    let rerun_request = request(&h, source, RerunKey::Unkeyed);
    let deadline = app_pool.caller_work_deadline();
    let mut conn = checkout_batch(&app_pool, &TEST_CHECKOUT, deadline)
        .await
        .expect("checkout");
    let mut app_tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let call = outbox_rerun_workflow_in_tx(
        &h.pool,
        &mut app_tx,
        StatementLog::Off,
        &outbox,
        None,
        &rerun_request,
        deadline,
    )
    .await
    .expect("the outbox rerun");
    app_tx.commit(deadline).await.expect("commit");
    drop(conn);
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
    assert_eq!((report.applied, report.refused), (1, 0));
    let run = rerun_request.command_id;
    assert_eq!(
        lineage(&h, run).await,
        Some((4, Some(source), Some(source)))
    );
    let answer = call_answer_outbox(&h.pool, &app_pool, StatementLog::Off, &outbox, &call)
        .await
        .expect("answer");
    assert_eq!(
        answer,
        CallAnswerOutcome::Applied(AppliedCommandOutcome::WorkflowRerunApplied {
            workflow_run_id: run,
            rerun_of_workflow_run_id: source,
            rerun_root_workflow_run_id: source,
        })
    );
    app_pool.close();
    app_db.drop().await;
    h.teardown().await;
}
