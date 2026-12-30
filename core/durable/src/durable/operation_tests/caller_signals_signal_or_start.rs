//! Tests of `SignalOrStartWorkflowInCaller`: the held write and the outbox
//! write through a driver adapter on its own connection and through the core's
//! own transaction, the failed statement, and the conversions.

use crate::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use perennial_core_db::db::{IsolationLevel, TypedStatement};
use perennial_core_model::catalog::{DeployCode, TransientCode};
use perennial_core_model::core::config::app_databases::AppDatabaseName;
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::defaults::RELAY_NOTICE_CHANNEL;
use perennial_core_model::core::fault_seam::FaultSeam;
use perennial_core_model::core::sql_state::{SqlStateCode, SqlStateOf};
use perennial_core_model::core::task::send_types::SendOnce;
use perennial_core_model::refusal::{CallerStatementCause, DefectCause, RefusalKind};
use perennial_core_model::refusal::{Failure, RefusalCode};
use perennial_core_operations::operations::caller::signals::signal_or_start::{
    signal_or_start_failure, SignalOrStartWorkflowInCaller,
};
use perennial_core_operations::operations::caller::test_adapter::{
    TestCallerTransaction, TestDriverError,
};
use perennial_core_operations::operations::caller::CallerOperation;
use perennial_core_operations::operations::sends::signals::signal_or_start::SignalOrStartWorkflow;
use perennial_core_operations::operations::{dispatch_caller, LostReplyRepair, StatementAccess};
use perennial_core_operations::operations::{CallName, CallSite};
use perennial_core_store::broker::caller_transaction::held_call::HeldCallAnswer;
use perennial_core_store::broker::caller_transaction::held_signal::SignalCallerError;
use perennial_core_store::broker::caller_transaction::held_signal_or_start::SignalOrStartHeldError;
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::core_rows::{checkout_batch, roll_back, StatementLog};
use perennial_core_store::broker::outbox::call_names::{
    decode_outbox_signal_or_start, OutboxRetention,
};
use perennial_core_store::broker::outbox::{
    decode_held_signal_payload, encode_held_values, encode_signal_or_start_payload,
    ensure_app_outbox_schema, outbox_retention_of_class, outbox_signal_or_start_row, AppOutbox,
    DeferredCallStorage, DeferredVerb, HeldPayloadTooLarge, HeldSignalCommand, HeldSignalKind,
    PayloadBound, APP_OUTBOX_TABLE,
};
use perennial_core_store::broker::outbox::{HeldCallOrigin, RunDefinition};
use perennial_core_store::broker::owed_notices::COMMIT_WATCH_SPAN;
use perennial_core_store::history::rerun::caller::OwnTransaction;
use perennial_core_store::history::rerun::{CallerResult, CallerStatement, CallerTransaction};
use perennial_core_store::workflow_engine::signals::signal_or_start::{
    PreparedSignalOrStart, SignalOrStartRequest,
};
use perennial_core_store::workflow_engine::signals::{SignalDedup, SignalMatchKey};
use perennial_core_store::workflow_engine::start::{prepare_workflow_start, WorkflowStartItem};
use uuid::Uuid;

static CHECKOUT: TypedStatement = TypedStatement::new("held_sos_tests_checkout", "SELECT 1", &[]);

async fn fixture() -> GraphTestHarness {
    let durable = WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph("dur.sig")
    };
    let cfg = HarnessConfig::default()
        .with_workflow(durable.with_signal("ask", 4))
        .observing_all_definitions();
    GraphTestHarness::new(cfg).await
}

/// The definition that the tests of this file declare: their durable function.
fn definition() -> RunDefinition {
    RunDefinition::Workflow {
        workflow_name: "dur.sig".to_owned(),
        version: 1,
        form: WorkflowForm::DurableFunction,
    }
}

fn request(h: &GraphTestHarness, key: &str, class: Option<i16>) -> SignalOrStartRequest {
    let mut item = WorkflowStartItem::new(
        "dur.sig",
        Some(1),
        class.unwrap_or(h.workflow_class_id),
        b"{}".to_vec(),
    );
    item.once = Some(SendOnce::new(key, 3_600).expect("a key"));
    SignalOrStartRequest {
        start: prepare_workflow_start(&item, &Default::default()).expect("a start"),
        signal_name: "ask".to_owned(),
        payload: b"\"yes\"".to_vec(),
        match_key: SignalMatchKey::Key("eu".to_owned()),
        dedup: SignalDedup::ByRequestId,
    }
}

fn app_name() -> AppDatabaseName {
    AppDatabaseName::parse("main").expect("name")
}

async fn payload_of(h: &GraphTestHarness, command_id: Uuid) -> Option<Vec<u8>> {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    client
        .query_opt(
            "SELECT payload FROM perennial.perennial_caller_commands WHERE command_id = $1 AND kind = 5 AND state = 1",
            &[&command_id],
        )
        .await
        .expect("read")
        .map(|row| row.get(0))
}

#[tokio::test]
async fn a_signal_or_start_is_held_through_a_driver_adapter_and_survives_only_its_commit() {
    let h = fixture().await;
    let on = Connected::for_test_url(h.db.url()).await;
    let op = SignalOrStartWorkflowInCaller::on_perennial(
        request(&h, "k-1", None),
        definition(),
        app_name(),
    )
    .expect("op");
    let mut caller = TestCallerTransaction::begin(h.db.url()).await;
    let answer = dispatch_caller(&on, op, &mut caller, &FaultSeam::Production)
        .await
        .expect("held");
    let HeldCallAnswer::SameDatabase { call, .. } = answer else {
        panic!("a call on the Perennial database is held");
    };
    assert_eq!(call.verb, DeferredVerb::SignalOrStart);
    assert_eq!(call.storage, DeferredCallStorage::SameDbHeld);
    assert!(
        payload_of(&h, call.command_id).await.is_none(),
        "not committed yet"
    );
    caller.rollback().await;
    assert!(
        payload_of(&h, call.command_id).await.is_none(),
        "rolled back by the caller"
    );

    let again = SignalOrStartWorkflowInCaller::on_perennial(
        request(&h, "k-2", None),
        definition(),
        app_name(),
    )
    .expect("op");
    let mut caller = TestCallerTransaction::begin(h.db.url()).await;
    let HeldCallAnswer::SameDatabase { call, .. } =
        dispatch_caller(&on, again, &mut caller, &FaultSeam::Production)
            .await
            .expect("held")
    else {
        panic!("held");
    };
    caller.commit().await;
    let stored = payload_of(&h, call.command_id)
        .await
        .expect("committed row");
    let decoded =
        decode_held_signal_payload(HeldSignalKind::SignalOrStart, &stored).expect("payload");
    assert!(matches!(decoded.0, HeldSignalCommand::SignalOrStart { .. }));
    h.teardown().await;
}

/// The pause between two reads of the owed relay notices: short against the
/// span of the watch.
const OWED_NOTICE_POLL: std::time::Duration = std::time::Duration::from_millis(10);

/// The relay notices that committed transactions owe and no drain sent yet.
async fn owed_relay_notices(h: &GraphTestHarness) -> i64 {
    h.db.client()
        .query_one(
            "SELECT count(*) FROM perennial.perennial_notice_outbox WHERE channel = $1",
            &[&RELAY_NOTICE_CHANNEL],
        )
        .await
        .expect("read the owed relay notices")
        .get(0)
}

/// A held call owes the relay notice of its command in the caller's
/// transaction, which the core does not commit. The dispatch watches that
/// transaction: its commit drains the notice within the span of the watch,
/// with no other write in the process to drain it.
#[tokio::test]
async fn the_commit_of_a_held_call_sends_its_relay_notice_with_no_other_drain() {
    let h = fixture().await;
    let on = Connected::for_test_url(h.db.url()).await;
    let op = SignalOrStartWorkflowInCaller::on_perennial(
        request(&h, "k-watch", None),
        definition(),
        app_name(),
    )
    .expect("op");
    let mut caller = TestCallerTransaction::begin(h.db.url()).await;
    let answer = dispatch_caller(&on, op, &mut caller, &FaultSeam::Production)
        .await
        .expect("held");
    assert!(
        matches!(answer, HeldCallAnswer::SameDatabase { .. }),
        "a call on the Perennial database is held: {answer:?}"
    );
    caller.commit().await;

    let committed_at = std::time::Instant::now();
    loop {
        let owed = owed_relay_notices(&h).await;
        if owed == 0 {
            break;
        }
        assert!(
            committed_at.elapsed() < COMMIT_WATCH_SPAN,
            "{owed} relay notice(s) still owed {:?} after the commit; the watch of the caller's \
             commit drains them within {COMMIT_WATCH_SPAN:?}",
            committed_at.elapsed()
        );
        tokio::time::sleep(OWED_NOTICE_POLL).await;
    }
    h.teardown().await;
}

#[tokio::test]
async fn the_core_own_transaction_writes_the_same_row_as_a_driver_adapter() {
    let h = fixture().await;
    let on = Connected::for_test_url(h.db.url()).await;
    let req = request(&h, "k-3", None);
    let command_id = req.start.workflow_run_id;
    let make = || {
        SignalOrStartWorkflowInCaller::on_perennial(req.clone(), definition(), app_name())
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
    let rows = perennial_core_store::broker::core_rows::query_unnamed_in(
        &mut tx,
        StatementLog::Off,
        "held_sos_tests_read",
        "SELECT payload, kind, state FROM perennial.perennial_caller_commands WHERE command_id = $1",
        &[perennial_core_db::db::ParameterType::Uuid],
        &[&command_id],
        deadline,
    )
    .await
    .expect("read");
    roll_back(tx, deadline).await.expect("rollback");
    let row = rows.first().expect("the held row");
    assert_eq!(row.get::<_, Vec<u8>>(0), via_adapter.get::<_, Vec<u8>>(0));
    assert_eq!(row.get::<_, i16>(1), via_adapter.get::<_, i16>(1));
    assert_eq!(row.get::<_, i16>(2), via_adapter.get::<_, i16>(2));
    h.teardown().await;
}

/// An outbox signal-or-start written in the caller's transaction is the one
/// outbox row form: the names form that the relay resolves. Its decoder reads
/// it, and the decoder of a held row refuses it. The core never commits the
/// caller's transaction.
#[tokio::test]
async fn a_signal_or_start_is_outboxed_on_the_app_database_in_the_names_form_and_never_committed_by_the_core(
) {
    let h = fixture().await;
    let on = Connected::for_test_url(h.db.url()).await;
    let outbox =
        AppOutbox::in_public_schema_without_notice(AppDatabaseName::parse("orders").expect("name"));
    ensure_app_outbox_schema(&h.pool, &outbox, StatementLog::Off)
        .await
        .expect("outbox table");
    let req = request(&h, "k-4", None);
    let command_id = req.start.workflow_run_id;
    let prepared = SignalOrStartWorkflow::prepared_of(req).expect("prepared");
    let retention = outbox_retention_of_class(h.db.url(), h.workflow_class_id).await;
    let row = outbox_signal_or_start_row(&outbox, Some(on.codec().as_ref()), &prepared, retention)
        .expect("the outbox row");
    let op = SignalOrStartWorkflowInCaller::outbox(row, definition(), command_id);
    let mut caller = TestCallerTransaction::begin(h.db.url()).await;
    let HeldCallAnswer::AppOutbox { call } =
        dispatch_caller(&on, op, &mut caller, &FaultSeam::Production)
            .await
            .expect("outboxed")
    else {
        panic!("outboxed");
    };
    assert_eq!(call.storage, DeferredCallStorage::SeparateAppOutbox);
    assert_eq!(call.verb, DeferredVerb::SignalOrStart);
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
    let decoded = decode_outbox_signal_or_start(&payload)
        .expect("the outbox signal-or-start row has the names form that the relay reads");
    assert_eq!(decoded.start.workflow_run_id, command_id);
    assert!(
        decode_held_signal_payload(HeldSignalKind::SignalOrStart, &payload).is_err(),
        "the decoder of a held row refuses an outbox row"
    );
    caller.rollback().await;
    let after: i64 = perennial_core_store::test_support::connect(h.db.url())
        .await
        .query_one(&sql, &[&command_id])
        .await
        .expect("count")
        .get(0);
    assert_eq!(after, 0, "the core never commits the caller's transaction");
    h.teardown().await;
}

/// The two forms of a signal-or-start row: the held row of the Perennial
/// database and the outbox row of a separate app database.
#[derive(Clone, Copy, Debug)]
enum SignalOrStartForm {
    Held,
    Outbox,
}

const SIGNAL_OR_START_FORMS: [SignalOrStartForm; 2] =
    [SignalOrStartForm::Held, SignalOrStartForm::Outbox];

/// The prepared signal-or-start of the form tests, on the retention class
/// `class`. Pure.
fn prepared_with_class(class: i16) -> PreparedSignalOrStart {
    let mut item = WorkflowStartItem::new("dur.sig", Some(1), class, b"{}".to_vec());
    item.once = Some(SendOnce::new("k-forms", 3_600).expect("a key"));
    SignalOrStartWorkflow::prepared_of(SignalOrStartRequest {
        start: prepare_workflow_start(&item, &Default::default()).expect("a start"),
        signal_name: "ask".to_owned(),
        payload: b"\"yes\"".to_vec(),
        match_key: SignalMatchKey::Key("eu".to_owned()),
        dedup: SignalDedup::ByRequestId,
    })
    .expect("prepared")
}

/// The bytes that the writer of `form` makes for `prepared`.
fn written(form: SignalOrStartForm, prepared: &PreparedSignalOrStart) -> Vec<u8> {
    match form {
        SignalOrStartForm::Held => {
            let values = encode_held_values(
                None,
                &prepared.signal,
                prepared.start.workflow_run_id,
                PayloadBound::StoredMaximum,
            )
            .expect("values");
            encode_signal_or_start_payload(&prepared.start, &values, HeldCallOrigin::Caller)
                .expect("the held payload")
        }
        SignalOrStartForm::Outbox => {
            let outbox = AppOutbox::in_public_schema_without_notice(
                AppDatabaseName::parse("orders").expect("name"),
            );
            outbox_signal_or_start_row(&outbox, None, prepared, OutboxRetention::Forever)
                .expect("the outbox row")
                .payload
        }
    }
}

/// Whether the decoder of `form` reads `bytes` as the call of `prepared`;
/// `Err` with its refusal when it does not read them.
fn read_by(
    form: SignalOrStartForm,
    bytes: &[u8],
    prepared: &PreparedSignalOrStart,
) -> Result<bool, perennial_core_store::broker::outbox::OutboxError> {
    let run = prepared.start.workflow_run_id;
    match form {
        SignalOrStartForm::Held => {
            let (command, origin) =
                decode_held_signal_payload(HeldSignalKind::SignalOrStart, bytes)?;
            Ok(origin == HeldCallOrigin::Caller
                && matches!(
                    command,
                    HeldSignalCommand::SignalOrStart { start, .. } if *start == prepared.start
                ))
        }
        SignalOrStartForm::Outbox => {
            let decoded = decode_outbox_signal_or_start(bytes)?;
            Ok(decoded.start.workflow_run_id == run
                && decoded.start.workflow_name == prepared.start.workflow_name)
        }
    }
}

/// Every writer of a signal-or-start row is read by the decoder of its form,
/// as the call it wrote, and refused by the decoder of the other form.
#[test]
fn each_signal_or_start_writer_is_read_by_the_decoder_of_its_form_and_refused_by_the_other() {
    let prepared = prepared_with_class(3);
    for form in SIGNAL_OR_START_FORMS {
        let other = match form {
            SignalOrStartForm::Held => SignalOrStartForm::Outbox,
            SignalOrStartForm::Outbox => SignalOrStartForm::Held,
        };
        let bytes = written(form, &prepared);
        assert_eq!(
            read_by(form, &bytes, &prepared).ok(),
            Some(true),
            "{form:?} reads its own row as the call it wrote"
        );
        assert!(
            read_by(other, &bytes, &prepared).is_err(),
            "{other:?} refuses a {form:?} row"
        );
    }
}

/// A driver that fails the statement `fail_on` with a SQLSTATE the way a
/// server does, and runs the others on its inner connection.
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
    let on = Connected::for_test_url(h.db.url()).await;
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
    let op = SignalOrStartWorkflowInCaller::on_perennial(
        request(&h, "k-5", None),
        definition(),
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
    assert_eq!(refused.subject.call, CallName::SignalOrStart);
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
async fn a_start_in_a_class_that_is_not_a_workflow_class_is_a_deploy_refusal_in_the_transaction() {
    let h = fixture().await;
    let on = Connected::for_test_url(h.db.url()).await;
    let op = SignalOrStartWorkflowInCaller::on_perennial(
        request(&h, "k-6", Some(h.task_class_id)),
        definition(),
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
    let codes = SignalOrStartWorkflowInCaller::REFUSALS;
    assert!(codes.contains(&RefusalCode::CallerTransactionFailed));
    assert!(codes.contains(&RefusalCode::DatabaseUnreachable));
    assert!(codes.contains(&RefusalCode::DatabasePoolWaitTimedOut));
    assert!(codes.contains(&RefusalCode::SendsAndStartsTurnedOff));
    assert!(!codes.contains(&RefusalCode::SignalBufferFull));
    assert_eq!(SignalOrStartWorkflowInCaller::CALL, CallName::SignalOrStart);
}

#[test]
fn the_failures_of_a_held_write_convert_to_their_classes() {
    let site = CallSite {
        call: CallName::SignalOrStart,
        access: StatementAccess::CallerTransaction,
        lost_reply: LostReplyRepair::ReadOnly,
    };
    let too_large = signal_or_start_failure(
        SignalOrStartHeldError::from(HeldPayloadTooLarge {
            actual_bytes: 2,
            limit_bytes: 1,
        }),
        &site,
    );
    assert!(matches!(
        too_large,
        Failure::Refused {
            kind: RefusalKind::InvalidCall { .. },
            ..
        }
    ));
    let unreadable = signal_or_start_failure(
        SignalOrStartHeldError::Signal(SignalCallerError::RangeListUnreadable {
            text: "x".to_owned(),
        }),
        &site,
    );
    let Failure::Defect(defect) = unreadable else {
        panic!("a defect");
    };
    assert!(matches!(
        defect.cause,
        DefectCause::StoredValueCorrupt { .. }
    ));
}
