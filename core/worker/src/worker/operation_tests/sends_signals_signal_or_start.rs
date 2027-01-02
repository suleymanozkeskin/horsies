//! Tests of `SignalOrStartWorkflow`: its answers, its repeat, its refusals and
//! the conversions of its errors.

use uuid::Uuid;

use perennial_core_db::db::{
    CancelRequestOutcome, CheckoutClass, StatementFailure, UnknownOutcomeCause,
};
use perennial_core_durable::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use perennial_core_model::catalog::{
    DeployCode, EndingTaskPolicy, TransientCode, WorkflowRunState,
};
use perennial_core_model::core::declarations::{
    RunLimitBinding, RunLimitDeclaration, RunLimitScope, RunLimitWhenFull, WorkflowForm,
};
use perennial_core_model::core::fault_seam::FaultSeam;
use perennial_core_model::core::task::send_types::SendOnce;
use perennial_core_model::refusal::WhyUnknown;
use perennial_core_model::refusal::{
    BoundedRunIds, Refusal, RefusalCode, RefusalKind, RunId, SubjectTarget, WorkflowRunId,
};
use perennial_core_model::refusal::{ContractDefect, DefectCause, Failure};
use perennial_core_operations::client_calls::refusal_of::RefusalOf;
use perennial_core_operations::operations::sends::signals::SignalOrStartWorkflow;
use perennial_core_operations::operations::{dispatch, CallMode, CallOrigin};
use perennial_core_operations::operations::{
    CallCopy, CallName, CallSite, CoreOperation, LostCallRecord, LostCallText, LostReplyRepair,
    StatementAccess,
};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::NoticeDrain;
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::broker::repeat_signal::{repeat_signal_or_start, SignalOrStartRepaired};
use perennial_core_store::history::enqueue::DeclaredRunLimitBinding;
use perennial_core_store::test_support::fault_proxy::{TaskFaultProxy, WireFaultRule};
use perennial_core_store::text_forms::signal_or_start::OutcomeUnknownSignalOrStart;
use perennial_core_store::workflow_engine::lifecycle::WorkflowRunCommandAction;
use perennial_core_store::workflow_engine::signals::{
    signal_or_start, SignalDedup, SignalDelivery, SignalMatchKey, SignalOrStartError,
    SignalOrStartRefusal, SignalRefusal, SignalSendAnswer, SignalSendError, SignalValidationError,
};
use perennial_core_store::workflow_engine::signals::{SignalOrStartAnswer, SignalOrStartRequest};
use perennial_core_store::workflow_engine::start::{prepare_workflow_start, WorkflowStartItem};
use perennial_core_store::workflow_engine::start_statement::{start_workflow, StartMode};

fn durable(name: &str) -> WorkflowSpecConfig {
    WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph(name)
    }
}

/// `dur.sig` (signal `ask`, buffer 4) and `dur.limited` (signal `ask`, one
/// place of the REFUSE limit `sos.refuse`).
async fn fixture() -> GraphTestHarness {
    let refuse = RunLimitBinding {
        limit_name: "sos.refuse".to_owned(),
        scope: RunLimitScope::WholeLimit,
    };
    let cfg = HarnessConfig::default()
        .with_workflow(durable("dur.sig").with_signal("ask", 4))
        .observing_all_definitions()
        .with_workflow(
            durable("dur.limited")
                .with_signal("ask", 4)
                .with_run_limit(refuse),
        )
        .with_run_limit(RunLimitDeclaration {
            name: "sos.refuse".to_owned(),
            initial_max_open: 1,
            place_reuse: None,
            when_full: RunLimitWhenFull::Refuse,
            key_field: None,
            scope: RunLimitScope::WholeLimit,
        });
    GraphTestHarness::new(cfg).await
}

fn keyed_item(h: &GraphTestHarness, workflow: &str, key: &str) -> WorkflowStartItem {
    let mut item = WorkflowStartItem::new(workflow, Some(1), h.workflow_class_id, b"{}".to_vec());
    item.once = Some(SendOnce::new(key, 3_600).expect("a key"));
    item
}

fn request(item: &WorkflowStartItem, payload: &[u8]) -> SignalOrStartRequest {
    SignalOrStartRequest {
        start: prepare_workflow_start(item, &Default::default()).expect("a valid start"),
        signal_name: "ask".to_owned(),
        payload: payload.to_vec(),
        match_key: SignalMatchKey::NoKey,
        dedup: SignalDedup::ByRequestId,
    }
}

fn operation(item: &WorkflowStartItem, payload: &[u8]) -> SignalOrStartWorkflow {
    SignalOrStartWorkflow::prepare(request(item, payload), WorkflowForm::Graph)
        .expect("a valid call")
}

async fn run(
    on: &Connected,
    op: SignalOrStartWorkflow,
    copy: CallCopy,
) -> Result<SignalOrStartAnswer, Refusal> {
    let mode = CallMode {
        origin: CallOrigin::App,
        copy,
    };
    dispatch(on, op, mode, &FaultSeam::Production).await
}

fn write_site() -> CallSite {
    CallSite {
        call: CallName::SignalOrStart,
        access: StatementAccess::Writes,
        lost_reply: LostReplyRepair::ReadOnly,
    }
}

fn kind_of(failure: Failure) -> RefusalKind {
    match failure {
        Failure::Refused { kind, .. } => kind,
        Failure::Defect(defect) => panic!("a refusal was expected, not {defect:?}"),
    }
}

#[test]
fn the_refusals_of_the_call_are_the_expected_signal_or_start_union() {
    let codes = SignalOrStartWorkflow::REFUSALS;
    for code in [
        RefusalCode::KeyRunEnding,
        RefusalCode::KeyRunEndedInsideWindow,
        RefusalCode::KeyRunEndedKeyKeptForever,
        RefusalCode::RunLimitFull,
        RefusalCode::SignalBufferFull,
        RefusalCode::SignalDedupKeyConflict,
        RefusalCode::OutcomeUnknown,
        RefusalCode::NameInvalid,
        RefusalCode::DatabaseUnreachable,
        RefusalCode::SendsAndStartsTurnedOff,
    ] {
        assert!(codes.contains(&code), "{code:?} is in the union");
    }
    assert!(!codes.contains(&RefusalCode::KeyConflict));
    assert!(!codes.contains(&RefusalCode::RunNotFound));
    assert!(!codes.contains(&RefusalCode::RunAlreadyEnded));
}

#[tokio::test]
async fn a_call_with_a_free_key_starts_a_run_and_its_repeat_finds_the_first_copy() {
    let h = fixture().await;
    let on = Connected::for_test_url(h.db.url()).await;
    let item = keyed_item(&h, "dur.sig", "sos-1");
    let op = operation(&item, b"1");
    let new_run = op.prepared().new_run_id();
    let first = run(&on, op.clone(), CallCopy::First).await;
    let Ok(SignalOrStartAnswer::StartedWithSignal {
        workflow_run_id, ..
    }) = first
    else {
        panic!("expected StartedWithSignal, got {first:?}");
    };
    assert_eq!(workflow_run_id, new_run);
    let repeat = run(&on, op.clone(), CallCopy::Repeat).await;
    let Ok(SignalOrStartAnswer::StartedByEarlierCopy {
        workflow_run_id,
        delivery,
        ..
    }) = repeat
    else {
        panic!("expected the first copy, got {repeat:?}");
    };
    assert_eq!(workflow_run_id, new_run);
    assert_eq!(delivery, SignalDelivery::Buffered);
    let pools = on.open_pools().expect("pools");
    let probe = repeat_signal_or_start(pools.main(), StatementLog::Off, None, None, op.prepared())
        .await
        .expect("the probe");
    assert!(probe.first_call_committed);
    h.teardown().await;
}

#[tokio::test]
async fn a_repeat_of_a_call_that_never_committed_applies_it_now() {
    let h = fixture().await;
    let on = Connected::for_test_url(h.db.url()).await;
    let op = operation(&keyed_item(&h, "dur.sig", "sos-2"), b"1");
    let pools = on.open_pools().expect("pools");
    let repaired =
        repeat_signal_or_start(pools.main(), StatementLog::Off, None, None, op.prepared())
            .await
            .expect("the probe");
    assert!(!repaired.first_call_committed);
    assert!(matches!(
        repaired.answer,
        SignalOrStartAnswer::StartedWithSignal { .. }
    ));
    h.teardown().await;
}

/// The id of the new run is 10 minutes old, twice the bound of 300 s on the clock skew of a
/// client. A first copy with such an id is refused. A repeat is not: the call made its id
/// when it began, and its first copy can have waited this long.
#[tokio::test]
async fn a_repeat_starts_its_run_with_an_id_that_a_first_copy_is_refused_for() {
    let h = fixture().await;
    h.install_test_clock().await;
    let on = Connected::for_test_url(h.db.url()).await;
    let op = operation(&keyed_item(&h, "dur.sig", "sos-old-id"), b"1");
    h.advance_clock(600).await;

    let refused = run(&on, op.clone(), CallCopy::First)
        .await
        .expect_err("a first copy with an old id");
    assert_eq!(
        refused.kind,
        RefusalKind::Deploy(DeployCode::ClientClockSkewTooLarge)
    );

    let repeated = run(&on, op.clone(), CallCopy::Repeat).await;
    let Ok(SignalOrStartAnswer::StartedWithSignal {
        workflow_run_id, ..
    }) = repeated
    else {
        panic!("the repeat starts the run: {repeated:?}");
    };
    assert_eq!(workflow_run_id, op.prepared().new_run_id());
    h.teardown().await;
}

// ---- A repeat after the run of its first copy changed ----

/// What the first copy of a call did before its reply was lost.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FirstCopy {
    /// The key was free: the copy started its new run with the signal.
    StartedItsRun,
    /// The copy signaled the open run that another call started.
    SignaledTheOpenRun,
}

/// A call whose first copy committed, and the run that holds its signal.
struct CommittedCall {
    op: SignalOrStartWorkflow,
    run: Uuid,
}

/// Runs a call of `op` that must answer; returns the run of the answer.
async fn applied(h: &GraphTestHarness, op: &SignalOrStartWorkflow) -> Uuid {
    match signal_or_start(&h.pool, StatementLog::Off, None, None, op.prepared())
        .await
        .expect("the call answers")
    {
        SignalOrStartAnswer::StartedWithSignal {
            workflow_run_id, ..
        }
        | SignalOrStartAnswer::SignaledOpenRun {
            workflow_run_id, ..
        } => workflow_run_id,
        copy @ SignalOrStartAnswer::StartedByEarlierCopy { .. } => {
            panic!("the first copy of a call found an earlier one: {copy:?}")
        }
    }
}

/// Commits the first copy of a call with the key `key`, whose window is
/// `keep_seconds` after the end of its run.
async fn committed_call(
    h: &GraphTestHarness,
    first: FirstCopy,
    key: &str,
    keep_seconds: u64,
) -> CommittedCall {
    let mut item = keyed_item(h, "dur.sig", key);
    item.once = Some(SendOnce::new(key, keep_seconds).expect("a key"));
    let op = operation(&item, b"2");
    let expected = match first {
        FirstCopy::StartedItsRun => op.new_run_id(),
        FirstCopy::SignaledTheOpenRun => applied(h, &operation(&item, b"1")).await,
    };
    let run = applied(h, &op).await;
    assert_eq!(run, expected, "{first:?}");
    CommittedCall { op, run }
}

/// Ends a run as completed, as the last write of its wake-up does.
async fn end_run(h: &GraphTestHarness, run: Uuid) {
    let status: String = h
        .db
        .client()
        .query_one(
            "SELECT write_status FROM perennial.perennial_end_workflow_run($1, $2, 7::smallint)",
            &[&run, &h.workflow_class_id],
        )
        .await
        .expect("end the run")
        .get(0);
    assert_eq!(status, "ENDED", "the end of {run}");
}

async fn count_of(h: &GraphTestHarness, sql: &str) -> i64 {
    h.db.client()
        .query_one(sql, &[])
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .get(0)
}

/// Repeats the call and asserts that the repeat answers its first copy and
/// writes no run and no signal.
async fn assert_repeat_answers_the_first_copy(h: &GraphTestHarness, call: &CommittedCall) {
    let runs = "SELECT count(*) FROM perennial.perennial_workflow_runs";
    let signals = "SELECT count(*) FROM perennial.perennial_workflow_run_signals";
    let before = (count_of(h, runs).await, count_of(h, signals).await);
    let repeat =
        repeat_signal_or_start(&h.pool, StatementLog::Off, None, None, call.op.prepared()).await;
    let started_by_the_first_copy = call.run == call.op.new_run_id();
    let answers_the_first_copy = match &repeat {
        Ok(SignalOrStartRepaired {
            first_call_committed: true,
            answer:
                SignalOrStartAnswer::StartedByEarlierCopy {
                    workflow_run_id, ..
                },
        }) => started_by_the_first_copy && *workflow_run_id == call.run,
        Ok(SignalOrStartRepaired {
            first_call_committed: true,
            answer:
                SignalOrStartAnswer::SignaledOpenRun {
                    workflow_run_id,
                    signal: SignalSendAnswer::AlreadyApplied { .. },
                    ..
                },
        }) => !started_by_the_first_copy && *workflow_run_id == call.run,
        Ok(_) | Err(_) => false,
    };
    assert!(
        answers_the_first_copy,
        "the first copy wrote its signal to {}, and its repeat answered {repeat:?}",
        call.run
    );
    let after = (count_of(h, runs).await, count_of(h, signals).await);
    assert_eq!(before, after, "the runs and the signals");
}

#[tokio::test]
async fn a_repeat_answers_its_first_copy_when_the_run_that_the_copy_signaled_ended_and_its_window_passed(
) {
    let h = fixture().await;
    let call = committed_call(&h, FirstCopy::SignaledTheOpenRun, "sos-passed", 0).await;
    end_run(&h, call.run).await;
    assert_repeat_answers_the_first_copy(&h, &call).await;
    h.teardown().await;
}

#[tokio::test]
async fn a_repeat_answers_its_first_copy_when_the_run_that_the_copy_started_ended_and_its_window_passed(
) {
    let h = fixture().await;
    let call = committed_call(&h, FirstCopy::StartedItsRun, "sos-own-passed", 0).await;
    end_run(&h, call.run).await;
    assert_repeat_answers_the_first_copy(&h, &call).await;
    h.teardown().await;
}

#[tokio::test]
async fn a_repeat_answers_its_first_copy_when_the_run_of_the_copy_ended_inside_its_window() {
    let h = fixture().await;
    for (first, key) in [
        (FirstCopy::SignaledTheOpenRun, "sos-inside"),
        (FirstCopy::StartedItsRun, "sos-own-inside"),
    ] {
        let call = committed_call(&h, first, key, 3_600).await;
        end_run(&h, call.run).await;
        assert_repeat_answers_the_first_copy(&h, &call).await;
    }
    h.teardown().await;
}

#[tokio::test]
async fn a_repeat_answers_its_first_copy_while_the_run_of_the_copy_is_ending() {
    let h = fixture().await;
    for (first, key) in [
        (FirstCopy::SignaledTheOpenRun, "sos-ending"),
        (FirstCopy::StartedItsRun, "sos-own-ending"),
    ] {
        let call = committed_call(&h, first, key, 0).await;
        let cancel = WorkflowRunCommandAction::Cancel {
            running_steps: EndingTaskPolicy::WaitingOrClaimedOnly,
        };
        h.command_applies(call.run, cancel).await;
        assert_eq!(
            h.read_run(call.run, None).await.run.state,
            WorkflowRunState::Ending
        );
        assert_repeat_answers_the_first_copy(&h, &call).await;
    }
    h.teardown().await;
}

#[tokio::test]
async fn a_repeat_answers_its_first_copy_when_the_key_names_a_later_run_than_the_one_it_started() {
    let h = fixture().await;
    let call = committed_call(&h, FirstCopy::StartedItsRun, "sos-later", 0).await;
    end_run(&h, call.run).await;
    let later = committed_call(&h, FirstCopy::StartedItsRun, "sos-later", 0).await;
    assert_ne!(later.run, call.run, "the key names a later run");
    assert_repeat_answers_the_first_copy(&h, &call).await;
    end_run(&h, later.run).await;
    assert_repeat_answers_the_first_copy(&h, &call).await;
    h.teardown().await;
}

/// The first copy signaled a run, the run ended, and the key names a later run:
/// no stored fact names the run that holds the signal of the first copy.
#[tokio::test]
async fn a_repeat_answers_its_first_copy_when_the_key_names_a_later_run_than_the_one_it_signaled() {
    let h = fixture().await;
    let call = committed_call(&h, FirstCopy::SignaledTheOpenRun, "sos-later-signaled", 0).await;
    end_run(&h, call.run).await;
    let later = committed_call(&h, FirstCopy::StartedItsRun, "sos-later-signaled", 0).await;
    assert_ne!(later.run, call.run, "the key names a later run");
    assert_repeat_answers_the_first_copy(&h, &call).await;
    h.teardown().await;
}

/// Runs the first copy of a call that signals the open run of `key`, over a
/// connection that breaks at its commit as `rule` says: its outcome is unknown.
async fn call_with_a_lost_commit(
    h: &GraphTestHarness,
    key: &str,
    rule: WireFaultRule,
) -> CommittedCall {
    let mut item = keyed_item(h, "dur.sig", key);
    item.once = Some(SendOnce::new(key, 0).expect("a key"));
    let run = applied(h, &operation(&item, b"1")).await;
    let op = operation(&item, b"2");
    let proxy = TaskFaultProxy::start_for_url(h.db.url()).await;
    let pool = session_core_pool_for_test_url(&proxy.plaintext_url_for(h.db.url()), 1);
    // The first checkout of a pool commits a check of its own.
    let checked = pool.checkout(CheckoutClass::Batch).await;
    drop(checked.expect("open the connection of the call"));
    proxy.arm(rule);
    let lost = signal_or_start(&pool, StatementLog::Off, None, None, op.prepared()).await;
    assert!(
        matches!(
            lost,
            Err(SignalOrStartError::Signal(
                SignalSendError::OutcomeUnknown { .. }
            ))
        ),
        "got {lost:?}"
    );
    pool.close();
    CommittedCall { op, run }
}

#[tokio::test]
async fn a_repeat_after_a_lost_commit_reply_finds_its_signal_in_the_run_that_the_key_left() {
    let h = fixture().await;
    let key = "sos-lost-reply";
    let call = call_with_a_lost_commit(&h, key, WireFaultRule::ResetOnNextCommitReply).await;
    end_run(&h, call.run).await;
    let later = committed_call(&h, FirstCopy::StartedItsRun, key, 0).await;
    assert_ne!(later.run, call.run, "the key names a later run");
    assert_repeat_answers_the_first_copy(&h, &call).await;
    h.teardown().await;
}

#[tokio::test]
async fn a_repeat_after_a_commit_that_never_arrived_signals_the_run_that_the_key_names() {
    let h = fixture().await;
    let key = "sos-lost-commit";
    let call = call_with_a_lost_commit(&h, key, WireFaultRule::ResetBeforeNextCommitSend).await;
    end_run(&h, call.run).await;
    let later = committed_call(&h, FirstCopy::StartedItsRun, key, 0).await;
    let repeat =
        repeat_signal_or_start(&h.pool, StatementLog::Off, None, None, call.op.prepared()).await;
    assert!(
        matches!(
            repeat,
            Ok(SignalOrStartRepaired {
                first_call_committed: false,
                answer: SignalOrStartAnswer::SignaledOpenRun {
                    workflow_run_id,
                    signal: SignalSendAnswer::Accepted { .. },
                    ..
                },
            }) if workflow_run_id == later.run
        ),
        "the first copy wrote nothing, and its repeat answered {repeat:?}"
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_repeat_that_finds_no_first_copy_in_the_ended_run_of_the_key_starts_a_run_now() {
    let h = fixture().await;
    let ended = committed_call(&h, FirstCopy::StartedItsRun, "sos-none", 0).await;
    end_run(&h, ended.run).await;
    let mut item = keyed_item(&h, "dur.sig", "sos-none");
    item.once = Some(SendOnce::new("sos-none", 0).expect("a key"));
    let op = operation(&item, b"2");
    let repeat =
        repeat_signal_or_start(&h.pool, StatementLog::Off, None, None, op.prepared()).await;
    assert!(
        matches!(
            repeat,
            Ok(SignalOrStartRepaired {
                first_call_committed: false,
                answer: SignalOrStartAnswer::StartedWithSignal { workflow_run_id, .. },
            }) if workflow_run_id == op.new_run_id()
        ),
        "got {repeat:?}"
    );
    h.teardown().await;
}

#[tokio::test]
async fn another_request_with_the_key_of_an_open_run_signals_that_run() {
    let h = fixture().await;
    let on = Connected::for_test_url(h.db.url()).await;
    let first = operation(&keyed_item(&h, "dur.sig", "sos-3"), b"1");
    let started = run(&on, first, CallCopy::First).await.expect("started");
    let SignalOrStartAnswer::StartedWithSignal {
        workflow_run_id, ..
    } = started
    else {
        panic!("the free key starts the run");
    };
    let second = operation(&keyed_item(&h, "dur.sig", "sos-3"), b"2");
    let answer = run(&on, second, CallCopy::First).await.expect("signaled");
    assert!(matches!(
        answer,
        SignalOrStartAnswer::SignaledOpenRun {
            workflow_run_id: run_id,
            signal: SignalSendAnswer::Accepted { .. },
            ..
        } if run_id == workflow_run_id
    ));
    h.teardown().await;
}

#[tokio::test]
async fn a_full_run_limit_refuses_the_start_with_the_limit_and_its_capacity() {
    let h = fixture().await;
    let on = Connected::for_test_url(h.db.url()).await;
    let mut holder =
        WorkflowStartItem::new("dur.limited", Some(1), h.workflow_class_id, b"{}".to_vec());
    holder.declared_run_limit = Some(DeclaredRunLimitBinding::whole("sos.refuse"));
    let holder = prepare_workflow_start(&holder, &Default::default()).expect("holder");
    let _held = start_workflow(
        &h.pool,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &holder,
        StartMode::Fresh,
    )
    .await
    .expect("the holder takes the place");
    let mut limited = keyed_item(&h, "dur.limited", "sos-4");
    limited.declared_run_limit = Some(DeclaredRunLimitBinding::whole("sos.refuse"));
    let refusal = run(&on, operation(&limited, b"1"), CallCopy::First)
        .await
        .expect_err("the limit is full");
    let RefusalKind::RunLimitFull { limit, max_open } = refusal.kind else {
        panic!("expected RunLimitFull, got {:?}", refusal.kind);
    };
    assert_eq!((limit.as_str(), max_open), ("sos.refuse", 1));
    assert_eq!(refusal.subject.call, CallName::SignalOrStart);
    h.teardown().await;
}

#[tokio::test]
async fn a_signal_to_an_unregistered_name_is_refused_as_an_invalid_call_at_the_call() {
    let h = fixture().await;
    let on = Connected::for_test_url(h.db.url()).await;
    let mut bad = request(&keyed_item(&h, "dur.sig", "sos-5"), b"1");
    bad.signal_name = "nobody-declared-this".to_owned();
    let op = SignalOrStartWorkflow::prepare(bad, WorkflowForm::Graph)
        .expect("the name is checked by the call");
    let refusal = run(&on, op, CallCopy::First)
        .await
        .expect_err("the signal is not declared");
    assert_eq!(refusal.code(), RefusalCode::SignalNotDeclared);
    h.teardown().await;
}

#[tokio::test]
async fn the_bounds_of_a_call_refuse_it_at_prepare_with_the_subject_of_the_call() {
    let h = fixture().await;
    let mut bad = request(&keyed_item(&h, "dur.sig", "sos-6"), b"1");
    bad.signal_name = String::new();
    let new_run = bad.start.workflow_run_id;
    let refusal =
        SignalOrStartWorkflow::prepare(bad, WorkflowForm::Graph).expect_err("an empty signal name");
    assert_eq!(refusal.code(), RefusalCode::NameInvalid);
    assert_eq!(refusal.subject.call, CallName::SignalOrStart);
    let SubjectTarget::Run(RunId::Workflow(run)) = refusal.subject.target else {
        panic!("the subject is the new run");
    };
    assert_eq!(run.uuid(), new_run);
    h.teardown().await;
}

#[tokio::test]
async fn a_start_without_a_key_is_refused_at_prepare() {
    let h = fixture().await;
    let item = WorkflowStartItem::new("dur.sig", Some(1), h.workflow_class_id, b"{}".to_vec());
    let refusal = SignalOrStartWorkflow::prepare(request(&item, b"1"), WorkflowForm::Graph)
        .expect_err("a signal-or-start needs a key");
    assert_eq!(refusal.code(), RefusalCode::TextSizeOutOfRange);
    h.teardown().await;
}

#[tokio::test]
async fn the_lost_reply_is_a_repeat_record_with_the_new_run_and_the_text_of_the_call() {
    let h = fixture().await;
    let op = operation(&keyed_item(&h, "dur.sig", "sos-7"), b"1");
    let LostReplyRepair::Repeat(record) = op.lost_reply() else {
        panic!("a signal-or-start repairs by repeat");
    };
    assert_eq!(record.call(), CallName::SignalOrStart);
    assert_eq!(record.new_runs().ids().len(), 1);
    let parsed = OutcomeUnknownSignalOrStart::parse(record.text().as_str()).expect("the text");
    assert_eq!(parsed.start, op.prepared().start);
    assert_eq!(parsed.signal, op.prepared().signal);
    h.teardown().await;
}

#[test]
fn each_refusal_of_the_key_and_of_the_signal_converts_to_its_class() {
    let id = uuid::Uuid::from_u128(5);
    let at = chrono::DateTime::<chrono::Utc>::UNIX_EPOCH;
    let site = write_site();
    let convert = |error: SignalOrStartError| kind_of(error.failure(&site));
    assert_eq!(
        convert(SignalOrStartError::Refused(
            SignalOrStartRefusal::KeyRunEnding {
                workflow_run_id: id
            }
        )),
        RefusalKind::KeyRunEnding {
            run: WorkflowRunId::new(id)
        }
    );
    assert_eq!(
        convert(SignalOrStartError::Refused(
            SignalOrStartRefusal::KeyRunEndedInsideWindow {
                workflow_run_id: id,
                window_ends_at: Some(at),
            }
        )),
        RefusalKind::KeyRunEndedInsideWindow {
            ended_run: WorkflowRunId::new(id),
            window_ends_at: at,
        }
    );
    let signal = |refusal| {
        convert(SignalOrStartError::Refused(SignalOrStartRefusal::Signal {
            workflow_run_id: id,
            refusal,
        }))
    };
    assert_eq!(
        signal(SignalRefusal::BufferFull { buffer_limit: 4 }),
        RefusalKind::SignalBufferFull { buffer_limit: 4 }
    );
    assert_eq!(
        signal(SignalRefusal::DedupKeyConflict { first_sent_at: at }),
        RefusalKind::SignalDedupKeyConflict { first_sent_at: at }
    );
    assert_eq!(
        convert(SignalOrStartError::KeyMovedDuringCall { tries: 8 }),
        RefusalKind::Transient(TransientCode::KeyMovedDuringCall)
    );
    assert_eq!(
        convert(SignalOrStartError::Validation(
            SignalValidationError::SignalNameReserved
        ))
        .code(),
        RefusalCode::SignalNameReserved
    );
}

#[test]
fn a_forever_key_of_an_ended_run_is_refused_by_its_own_code_with_the_ended_run() {
    let id = uuid::Uuid::from_u128(6);
    let forever = SignalOrStartError::Refused(SignalOrStartRefusal::KeyRunEndedInsideWindow {
        workflow_run_id: id,
        window_ends_at: None,
    });
    assert_eq!(
        kind_of(forever.failure(&write_site())),
        RefusalKind::KeyRunEndedKeyKeptForever {
            ended_run: WorkflowRunId::new(id)
        }
    );
}

#[test]
fn a_failure_that_the_key_row_makes_is_a_defect() {
    let id = uuid::Uuid::from_u128(6);
    let site = write_site();
    let no_row = SignalOrStartError::KeyRunHasNoRow {
        workflow_run_id: id,
    };
    let facts = SignalOrStartError::Refused(SignalOrStartRefusal::Signal {
        workflow_run_id: id,
        refusal: SignalRefusal::RunEnded {
            end: perennial_core_model::catalog::RunEndKind::Completed,
            ended_at: chrono::DateTime::from_timestamp_micros(1).expect("time"),
        },
    });
    for error in [no_row, facts] {
        assert!(matches!(error.failure(&site), Failure::Defect(_)));
    }
    let Failure::Defect(defect) = SignalOrStartError::Refused(SignalOrStartRefusal::Signal {
        workflow_run_id: id,
        refusal: SignalRefusal::RunEnded {
            end: perennial_core_model::catalog::RunEndKind::Completed,
            ended_at: chrono::DateTime::from_timestamp_micros(1).expect("time"),
        },
    })
    .failure(&site) else {
        panic!("a defect");
    };
    assert_eq!(
        defect.cause,
        DefectCause::ContractBroken {
            what: ContractDefect::RefusalFactsNotRead
        }
    );
}

#[test]
fn a_lost_commit_reply_answers_outcome_unknown_with_the_record_of_the_call() {
    let record = LostCallRecord::new(
        CallName::SignalOrStart,
        BoundedRunIds::new(Vec::new()).expect("no ids"),
        LostCallText::new("ou_x".to_owned()).expect("text"),
        perennial_core_operations::operations::LostCallKeying::Unkeyed,
    );
    let site = CallSite {
        call: CallName::SignalOrStart,
        access: StatementAccess::Writes,
        lost_reply: LostReplyRepair::Repeat(record.clone()),
    };
    let lost = StatementFailure::OutcomeUnknown {
        statement: "commit",
        cause: UnknownOutcomeCause::NoReplyWithinBound {
            bound: std::time::Duration::from_secs(1),
            grace: std::time::Duration::from_secs(1),
            cancel: CancelRequestOutcome::Sent,
        },
    };
    let error = SignalOrStartError::Signal(SignalSendError::OutcomeUnknown {
        statement: "commit",
        source: lost,
    });
    assert_eq!(
        kind_of(error.failure(&site)),
        RefusalKind::OutcomeUnknown {
            why: WhyUnknown::ReplyLost,
            lost_call: record
        }
    );
}

#[test]
fn a_payload_over_the_registered_limit_is_a_deploy_refusal() {
    let site = write_site();
    let error = SignalOrStartError::Signal(SignalSendError::ClusterSettingsNotRegistered);
    assert_eq!(
        kind_of(error.failure(&site)),
        RefusalKind::Deploy(DeployCode::ClusterSettingsNotRegistered)
    );
}
