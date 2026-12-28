//! Tests of `SignalWorkflowInCaller`: the held write and the outbox write
//! through a driver adapter on its own connection and through the core's own
//! transaction, the failed statement, and the conversions.

use uuid::Uuid;

use super::*;
use crate::broker::core_rows::{checkout_batch, roll_back, StatementLog};
use crate::broker::outbox::{
    decode_held_signal_payload, ensure_app_outbox_schema, HeldCallOrigin, HeldSignalCommand,
    HeldSignalKind, APP_OUTBOX_TABLE,
};
use crate::broker::registries::WorkflowForm;
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::catalog::{DeployCode, TransientCode};
use crate::client::{Connected, FaultSeam};
use crate::core::history::identity::uuid7::mint_workflow_id;
use crate::core::history::rerun::caller::OwnTransaction;
use crate::core::history::rerun::{
    CallerResult, CallerStatement, CallerTransaction, SqlStateCode, SqlStateOf,
};
use crate::db::{IsolationLevel, ParameterType, TypedStatement};
use crate::operations::caller::signals::{SignalInCallerAnswer, SignalWorkflowInCaller};
use crate::operations::caller::test_adapter::{TestCallerTransaction, TestDriverError};
use crate::operations::{dispatch_caller, CallName, CallerOperation};
use crate::refusal::{CallerStatementCause, RefusalCode, RefusalKind};
use crate::workflow_engine::port_tests::support::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use crate::workflow_engine::signals::{
    SignalDedup, SignalMatchKey, SignalSendRequest, SignalTargetKnowledge,
};

static CHECKOUT: TypedStatement =
    TypedStatement::new("held_signal_tests_checkout", "SELECT 1", &[]);

async fn fixture() -> GraphTestHarness {
    let durable = WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph("dur.sig")
    };
    let cfg = HarnessConfig::default()
        .with_workflow(durable.with_signal("approval", 4))
        .observing_all_definitions();
    GraphTestHarness::new(cfg).await
}

fn request(h: &GraphTestHarness, run: Uuid, class: Option<i16>) -> SignalSendRequest {
    SignalSendRequest {
        target: WorkflowRunLocation {
            workflow_run_id: run,
            retention_class_id: class.unwrap_or(h.workflow_class_id),
        },
        expected: crate::workflow_engine::durable::expected_run::ExpectedWorkflowRun::named(
            "dur.sig".to_owned(),
        ),
        signal_name: "approval".to_owned(),
        payload: b"\"yes\"".to_vec(),
        match_key: SignalMatchKey::Key("eu".to_owned()),
        dedup: SignalDedup::ByKey("order-1".to_owned()),
        request_id: mint_workflow_id().expect("request id"),
    }
}

fn app_name() -> AppDatabaseName {
    AppDatabaseName::parse("main").expect("name")
}

async fn payload_of(h: &GraphTestHarness, command_id: Uuid) -> Option<Vec<u8>> {
    let client = crate::test_support::connect(h.db.url()).await;
    client
        .query_opt(
            "SELECT payload FROM perennial.perennial_caller_commands WHERE command_id = $1 AND kind = 2 AND state = 1",
            &[&command_id],
        )
        .await
        .expect("read")
        .map(|row| row.get(0))
}

#[tokio::test]
async fn a_signal_is_held_through_a_driver_adapter_and_survives_only_its_commit() {
    let h = fixture().await;
    let on = Connected::for_test_url(h.db.url(), 4).await;
    let run_id = h.start_graph("dur.sig", 1, b"{}").await;
    let op = SignalWorkflowInCaller::on_perennial(
        request(&h, run_id, None),
        SignalTargetKnowledge::Located,
        app_name(),
    )
    .expect("op");
    let mut caller = TestCallerTransaction::begin(h.db.url()).await;
    let answer = dispatch_caller(&on, op, &mut caller, &FaultSeam::Production)
        .await
        .expect("held");
    let SignalInCallerAnswer::Held(held) = answer else {
        panic!("a signal on the Perennial database is held");
    };
    assert_eq!(held.call.verb, DeferredVerb::Signal);
    assert_eq!(held.call.storage, DeferredCallStorage::SameDbHeld);
    let command_id = held.call.command_id;
    assert!(
        payload_of(&h, command_id).await.is_none(),
        "not committed yet"
    );
    caller.rollback().await;
    assert!(
        payload_of(&h, command_id).await.is_none(),
        "rolled back by the caller"
    );

    let again = SignalWorkflowInCaller::on_perennial(
        request(&h, run_id, None),
        SignalTargetKnowledge::Located,
        app_name(),
    )
    .expect("op");
    let mut caller = TestCallerTransaction::begin(h.db.url()).await;
    let SignalInCallerAnswer::Held(held) =
        dispatch_caller(&on, again, &mut caller, &FaultSeam::Production)
            .await
            .expect("held")
    else {
        panic!("held");
    };
    caller.commit().await;
    let stored = payload_of(&h, held.call.command_id)
        .await
        .expect("committed row");
    let decoded = decode_held_signal_payload(HeldSignalKind::Signal, &stored).expect("payload");
    assert!(matches!(decoded.0, HeldSignalCommand::Signal { .. }));
    h.teardown().await;
}

#[tokio::test]
async fn the_core_own_transaction_writes_the_same_row_as_a_driver_adapter() {
    let h = fixture().await;
    let on = Connected::for_test_url(h.db.url(), 4).await;
    let run_id = h.start_graph("dur.sig", 1, b"{}").await;
    let req = request(&h, run_id, None);
    let command_id = req.request_id;
    let make = || {
        SignalWorkflowInCaller::on_perennial(
            req.clone(),
            SignalTargetKnowledge::Located,
            app_name(),
        )
        .expect("op")
    };

    let mut caller = TestCallerTransaction::begin(h.db.url()).await;
    dispatch_caller(&on, make(), &mut caller, &FaultSeam::Production)
        .await
        .expect("adapter");
    let via_adapter = caller
        .client()
        .query_one(
            "SELECT payload, kind, state FROM perennial.perennial_caller_commands WHERE command_id = $1",
            &[&command_id],
        )
        .await
        .expect("row");
    caller.rollback().await;

    let deadline = h.pool.caller_work_deadline();
    let mut conn = checkout_batch(&h.pool, &CHECKOUT, deadline)
        .await
        .expect("checkout");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    {
        let mut own = OwnTransaction::new(&mut tx, deadline);
        dispatch_caller(&on, make(), &mut own, &FaultSeam::Production)
            .await
            .expect("own");
    }
    let rows = crate::broker::core_rows::query_unnamed_in(
        &mut tx,
        StatementLog::Off,
        "held_signal_tests_read",
        "SELECT payload, kind, state FROM perennial.perennial_caller_commands WHERE command_id = $1",
        &[ParameterType::Uuid],
        &[&command_id],
        deadline,
    )
    .await
    .expect("read");
    roll_back(tx, deadline).await.expect("rollback");
    let row = rows.first().expect("the held row");
    let own_payload: Vec<u8> = row.get(0);
    let own_kind: i16 = row.get(1);
    let own_state: i16 = row.get(2);
    assert_eq!(own_payload, via_adapter.get::<_, Vec<u8>>(0));
    assert_eq!(
        (own_kind, own_state),
        (via_adapter.get::<_, i16>(1), via_adapter.get::<_, i16>(2))
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_signal_is_outboxed_on_the_app_database_through_the_caller_transaction() {
    let h = fixture().await;
    let on = Connected::for_test_url(h.db.url(), 4).await;
    let run_id = h.start_graph("dur.sig", 1, b"{}").await;
    let outbox =
        AppOutbox::in_public_schema_without_notice(AppDatabaseName::parse("orders").expect("name"));
    ensure_app_outbox_schema(&h.pool, &outbox, StatementLog::Off)
        .await
        .expect("outbox table");
    let req = request(&h, run_id, None);
    let command_id = req.request_id;
    let op =
        SignalWorkflowInCaller::on_outbox(req, SignalTargetKnowledge::Located, outbox).expect("op");
    let mut caller = TestCallerTransaction::begin(h.db.url()).await;
    let SignalInCallerAnswer::Outboxed { call } =
        dispatch_caller(&on, op, &mut caller, &FaultSeam::Production)
            .await
            .expect("outboxed")
    else {
        panic!("outboxed");
    };
    assert_eq!(call.storage, DeferredCallStorage::SeparateAppOutbox);
    assert_eq!(
        call.run_entries,
        vec![DeferredRunEntry::in_class(command_id, h.workflow_class_id)],
        "a run that the call found is named with its class"
    );
    let sql = format!("SELECT count(*) FROM public.{APP_OUTBOX_TABLE} WHERE command_id = $1");
    let inside: i64 = caller
        .client()
        .query_one(&sql, &[&command_id])
        .await
        .expect("count")
        .get(0);
    assert_eq!(inside, 1);
    let payload_sql =
        format!("SELECT payload FROM public.{APP_OUTBOX_TABLE} WHERE command_id = $1");
    let payload: Vec<u8> = caller
        .client()
        .query_one(&payload_sql, &[&command_id])
        .await
        .expect("the outbox payload")
        .get(0);
    let (command, origin) = crate::broker::outbox::decode_outbox_signal_payload(&payload)
        .expect("the outbox signal row has the one form that the relay reads");
    assert_eq!(origin, HeldCallOrigin::Caller);
    assert!(
        matches!(
            command,
            HeldSignalCommand::Signal {
                target_knowledge: SignalTargetKnowledge::Located,
                ..
            }
        ),
        "the prepared call found its run: {command:?}"
    );
    caller.rollback().await;
    let after: i64 = crate::test_support::connect(h.db.url())
        .await
        .query_one(&sql, &[&command_id])
        .await
        .expect("count")
        .get(0);
    assert_eq!(after, 0, "the core never commits the caller's transaction");
    h.teardown().await;
}

#[tokio::test]
async fn an_outboxed_signal_to_a_run_that_the_call_did_not_find_names_a_target_not_yet_found() {
    let h = fixture().await;
    let on = Connected::for_test_url(h.db.url(), 4).await;
    let outbox =
        AppOutbox::in_public_schema_without_notice(AppDatabaseName::parse("orders").expect("name"));
    ensure_app_outbox_schema(&h.pool, &outbox, StatementLog::Off)
        .await
        .expect("outbox table");
    let req = request(&h, mint_workflow_id().expect("a run id"), None);
    let command_id = req.request_id;
    let op = SignalWorkflowInCaller::on_outbox(req, SignalTargetKnowledge::NotYetLocated, outbox)
        .expect("op");
    let mut caller = TestCallerTransaction::begin(h.db.url()).await;
    let SignalInCallerAnswer::Outboxed { call } =
        dispatch_caller(&on, op, &mut caller, &FaultSeam::Production)
            .await
            .expect("outboxed")
    else {
        panic!("outboxed");
    };
    caller.rollback().await;
    assert_eq!(
        call.run_entries,
        vec![DeferredRunEntry::NotYetFound {
            call_id: command_id
        }],
        "the call names no class for a target that it did not find"
    );
    let text = call.to_text().expect("the text form writes");
    assert_eq!(DeferredCallRecord::parse(&text).expect("parses"), call);
    h.teardown().await;
}

/// A driver that fails the statement `fail_on` with a SQLSTATE the way a server
/// does, and runs the others on its inner connection.
struct FailingCaller {
    inner: TestCallerTransaction,
    fail_on: &'static str,
    state: &'static str,
}

#[derive(Debug, thiserror::Error)]
enum FailingError {
    #[error("injected failure")]
    Injected(&'static str),
    #[error(transparent)]
    Inner(#[from] TestDriverError),
}

impl CallerTransaction for FailingCaller {
    type Error = FailingError;

    async fn run(&mut self, statement: &CallerStatement) -> Result<CallerResult, FailingError> {
        if statement.name() == self.fail_on {
            return Err(FailingError::Injected(self.state));
        }
        Ok(self.inner.run(statement).await?)
    }

    fn sql_state(error: &FailingError) -> SqlStateOf {
        match error {
            FailingError::Injected(state) => {
                SqlStateOf::Database(SqlStateCode::parse(state).expect("a SQLSTATE"))
            }
            FailingError::Inner(inner) => TestCallerTransaction::sql_state(inner),
        }
    }
}

#[tokio::test]
async fn a_statement_that_fails_with_a_conflict_answers_caller_transaction_failed_and_leaves_the_transaction(
) {
    let h = fixture().await;
    let on = Connected::for_test_url(h.db.url(), 4).await;
    let run_id = h.start_graph("dur.sig", 1, b"{}").await;
    let inner = TestCallerTransaction::begin(h.db.url()).await;
    inner
        .client()
        .batch_execute("CREATE TEMP TABLE caller_marker (x int) ON COMMIT DROP; INSERT INTO caller_marker VALUES (1)")
        .await
        .expect("a write of the caller");
    let mut caller = FailingCaller {
        inner,
        fail_on: "outbox_held_caller_command_insert",
        state: "40001",
    };
    let op = SignalWorkflowInCaller::on_perennial(
        request(&h, run_id, None),
        SignalTargetKnowledge::Located,
        app_name(),
    )
    .expect("op");
    let refused = dispatch_caller(&on, op, &mut caller, &FaultSeam::Production)
        .await
        .expect_err("the statement failed");
    assert_eq!(
        refused.kind,
        RefusalKind::CallerTransactionFailed {
            cause: CallerStatementCause::Transient(TransientCode::DatabaseTransactionConflict)
        }
    );
    assert_eq!(refused.subject.call, CallName::Signal);
    let marker: i64 = caller
        .inner
        .client()
        .query_one("SELECT count(*) FROM caller_marker", &[])
        .await
        .expect("still open")
        .get(0);
    assert_eq!(
        marker, 1,
        "the core neither committed nor rolled back the caller's transaction"
    );
    caller.inner.rollback().await;
    h.teardown().await;
}

#[tokio::test]
async fn a_class_that_is_not_a_workflow_class_is_a_deploy_refusal_inside_the_caller_transaction() {
    let h = fixture().await;
    let on = Connected::for_test_url(h.db.url(), 4).await;
    let run_id = h.start_graph("dur.sig", 1, b"{}").await;
    let op = SignalWorkflowInCaller::on_perennial(
        request(&h, run_id, Some(h.task_class_id)),
        SignalTargetKnowledge::Located,
        app_name(),
    )
    .expect("op");
    let mut caller = TestCallerTransaction::begin(h.db.url()).await;
    let refused = dispatch_caller(&on, op, &mut caller, &FaultSeam::Production)
        .await
        .expect_err("refused");
    assert_eq!(
        refused.kind,
        RefusalKind::Deploy(DeployCode::RetentionClassNotRegistered)
    );
    caller.rollback().await;
    h.teardown().await;
}

#[test]
fn the_caller_union_holds_the_transaction_failure_and_the_transient_codes_of_the_lazy_connect() {
    let codes = SignalWorkflowInCaller::REFUSALS;
    assert!(codes.contains(&RefusalCode::CallerTransactionFailed));
    assert!(codes.contains(&RefusalCode::DatabaseUnreachable));
    assert!(codes.contains(&RefusalCode::DatabasePoolWaitTimedOut));
    assert!(!codes.contains(&RefusalCode::SignalBufferFull));
    assert_eq!(SignalWorkflowInCaller::CALL, CallName::Signal);
}

#[test]
fn the_failures_of_a_held_write_convert_to_their_classes() {
    use crate::operations::{CallSite, LostReplyRepair, StatementAccess};
    use crate::refusal::{Failure, RefusalOf};
    let site = CallSite {
        call: CallName::Signal,
        access: StatementAccess::CallerTransaction,
        lost_reply: LostReplyRepair::ReadOnly,
    };
    let too_large = SignalCallerError::PayloadTooLarge(HeldPayloadTooLarge {
        actual_bytes: 2,
        limit_bytes: 1,
    })
    .failure(&site);
    assert!(matches!(
        too_large,
        Failure::Refused {
            kind: RefusalKind::InvalidCall { .. },
            ..
        }
    ));
    let unreadable = SignalCallerError::RangeListUnreadable {
        text: "x".to_owned(),
    }
    .failure(&site);
    assert!(matches!(unreadable, Failure::Defect(_)));
    let missing = SignalCallerError::RangeListMissing.failure(&site);
    assert!(matches!(missing, Failure::Defect(_)));
}

/// The first refused range of a held signal insert is read from the list;
/// an empty list and a text that is not a range id are refused, never read
/// as "no range".
#[test]
fn the_first_refused_range_of_a_held_signal_insert_needs_a_readable_list() {
    assert_eq!(first_refused_range(" 4,9").expect("a list"), 4);
    for text in ["", " , ", "x,4"] {
        let err = first_refused_range(text).expect_err("unreadable list is refused");
        assert!(
            matches!(err, SignalCallerError::RangeListUnreadable { .. }),
            "{text:?}: {err:?}"
        );
        let msg = err.to_string();
        if text == "x,4" {
            assert!(msg.contains("not a range id"), "{text:?}: {msg}");
        } else {
            assert!(msg.contains("no range id"), "{text:?}: {msg}");
        }
    }
}
