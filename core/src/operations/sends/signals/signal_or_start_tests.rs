//! Tests of `SignalOrStartWorkflow`: its answers, its repeat, its refusals and
//! the conversions of its errors.

use super::SignalOrStartWorkflow;
use crate::broker::core_rows::StatementLog;
use crate::broker::enqueue_task::NoticeDrain;
use crate::broker::registries::{
    RunLimitBinding, RunLimitDeclaration, RunLimitScope, RunLimitWhenFull, WorkflowForm,
};
use crate::broker::repeat_signal::repeat_signal_or_start;
use crate::catalog::{DeployCode, TransientCode};
use crate::client::{Connected, FaultSeam};
use crate::core::history::enqueue::DeclaredRunLimitBinding;
use crate::core::task::send_types::SendOnce;
use crate::db::{CancelRequestOutcome, StatementFailure, UnknownOutcomeCause};
use crate::operations::{dispatch, CallMode, CallOrigin};
use crate::operations::{
    CallCopy, CallName, CallSite, CoreOperation, LostCallRecord, LostCallText, LostReplyRepair,
    StatementAccess,
};
use crate::refusal::{
    BoundedRunIds, Refusal, RefusalCode, RefusalKind, RefusalOf, RunId, SubjectTarget,
    WorkflowRunId,
};
use crate::refusal::{ContractDefect, DefectCause, Failure};
use crate::text_forms::signal_or_start::OutcomeUnknownSignalOrStart;
use crate::workflow_engine::port_tests::support::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use crate::workflow_engine::signals::{
    SignalDedup, SignalDelivery, SignalMatchKey, SignalOrStartError, SignalOrStartRefusal,
    SignalRefusal, SignalSendAnswer, SignalSendError, SignalValidationError,
};
use crate::workflow_engine::signals::{SignalOrStartAnswer, SignalOrStartRequest};
use crate::workflow_engine::start::{prepare_workflow_start, WorkflowStartItem};
use crate::workflow_engine::start_statement::{start_workflow, StartMode};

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
            place_reuse_after: None,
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
        RefusalCode::KeyConflict,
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
    assert!(!codes.contains(&RefusalCode::RunNotFound));
    assert!(!codes.contains(&RefusalCode::RunAlreadyEnded));
}

#[tokio::test]
async fn a_call_with_a_free_key_starts_a_run_and_its_repeat_finds_the_first_copy() {
    let h = fixture().await;
    let on = Connected::for_test_url(h.db.url(), 4).await;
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
    let Ok(SignalOrStartAnswer::SignaledOpenRun {
        workflow_run_id,
        signal: SignalSendAnswer::AlreadyApplied { delivery, .. },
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
    let on = Connected::for_test_url(h.db.url(), 4).await;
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

#[tokio::test]
async fn another_request_with_the_key_of_an_open_run_signals_that_run() {
    let h = fixture().await;
    let on = Connected::for_test_url(h.db.url(), 4).await;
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
    let on = Connected::for_test_url(h.db.url(), 4).await;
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
    let on = Connected::for_test_url(h.db.url(), 4).await;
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
            end: crate::catalog::RunEndKind::Completed,
            ended_at: chrono::DateTime::from_timestamp_micros(1).expect("time"),
        },
    });
    for error in [no_row, facts] {
        assert!(matches!(error.failure(&site), Failure::Defect(_)));
    }
    let Failure::Defect(defect) = SignalOrStartError::Refused(SignalOrStartRefusal::Signal {
        workflow_run_id: id,
        refusal: SignalRefusal::RunEnded {
            end: crate::catalog::RunEndKind::Completed,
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
        crate::operations::LostCallKeying::Unkeyed,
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
        RefusalKind::OutcomeUnknown { lost_call: record }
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
