//! Tests of `SignalWorkflow`: the answers, each refusal, the repeat and the
//! conversions of the family.

use std::time::Duration;

use uuid::Uuid;

use crate::durable::{DurableBodyResult, DurableContext, DurableTurnOutcome};
use crate::durable_test_support::graph_harness::{
    DurableBodyFuture, GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use perennial_core_db::db::{CancelRequestOutcome, StatementFailure, UnknownOutcomeCause};
use perennial_core_model::catalog::{
    DeployCode, EndingTaskPolicy, InvalidCallCode, RetryCondition, RunEndKind, TransientCode,
};
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::fault_seam::FaultSeam;
use perennial_core_model::core::value_codec::ValueCodecError;
use perennial_core_model::refusal::WhyUnknown;
use perennial_core_model::refusal::{
    CallField, ContractDefect, DefectCause, Failure, NameKind, NonEmptyRunIds, Refusal,
    RefusalCode, RefusalKind, RunId, RunsToReconcile, StoredWhat, WorkflowRunId,
};
use perennial_core_operations::client_calls::refusal_of::RefusalOf;
use perennial_core_operations::operations::repeat::Repeat;
use perennial_core_operations::operations::sends::signals::convert::{
    signal_refusal_kind_of_stored, stored_answer_site, SignalWorkflowError,
};
use perennial_core_operations::operations::sends::signals::refused_run::read_refused_run_facts;
use perennial_core_operations::operations::sends::signals::signal_workflow::SignalWorkflow;
use perennial_core_operations::operations::{
    dispatch, CallCopy, CallMode, CallName, CallOrigin, CallSite, CoreOperation, LostReplyRepair,
    StatementAccess,
};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::outbox::{
    DeferredRunEntry, HeldSignalCallError, SignalRefusedAtApply,
};
use perennial_core_store::broker::repeat_signal::repeat_signal;
use perennial_core_store::broker::workflow_reads::{WorkflowAbsenceReason, WorkflowRunLocation};
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::workflow_engine::lifecycle::WorkflowRunCommandAction;
use perennial_core_store::workflow_engine::signals::{
    SignalDedup, SignalDelivery, SignalMatchKey, SignalRefusal, SignalSendAnswer, SignalSendError,
    SignalSendRequest, SignalValidationError,
};

fn durable(name: &str) -> WorkflowSpecConfig {
    WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph(name)
    }
}

async fn fixture() -> GraphTestHarness {
    let cfg = HarnessConfig::default()
        .with_workflow(
            durable("dur.sig")
                .with_signal("approval", 2)
                .with_signal("ask", 4),
        )
        .with_workflow(durable("dur.peer").with_signal("ask", 4))
        .observing_all_definitions();
    GraphTestHarness::new(cfg).await
}

fn location(h: &GraphTestHarness, run: Uuid) -> WorkflowRunLocation {
    WorkflowRunLocation {
        workflow_run_id: run,
        retention_class_id: h.workflow_class_id,
    }
}

fn request(
    h: &GraphTestHarness,
    run: Uuid,
    workflow: &str,
    name: &str,
    payload: &[u8],
) -> SignalSendRequest {
    SignalSendRequest {
        target: location(h, run),
        expected: perennial_core_store::workflow_engine::expected_run::ExpectedWorkflowRun::named(
            workflow.to_owned(),
        ),
        signal_name: name.to_owned(),
        payload: payload.to_vec(),
        match_key: SignalMatchKey::NoKey,
        dedup: SignalDedup::ByRequestId,
        request_id: mint_workflow_id().expect("request id"),
    }
}

async fn connected(h: &GraphTestHarness) -> Connected {
    Connected::for_test_url(h.db.url()).await
}

async fn run(
    on: &Connected,
    op: SignalWorkflow,
    copy: CallCopy,
) -> Result<SignalSendAnswer, Refusal> {
    let mode = CallMode {
        origin: CallOrigin::App,
        copy,
    };
    dispatch(on, op, mode, &FaultSeam::Production).await
}

fn prepared(request: SignalSendRequest) -> SignalWorkflow {
    SignalWorkflow::prepare(request).expect("a valid signal")
}

fn refusal_code(result: Result<SignalSendAnswer, Refusal>) -> RefusalCode {
    result.expect_err("the call is refused").code()
}

#[tokio::test]
async fn a_signal_is_accepted_and_its_repeat_finds_the_first_copy() {
    let h = fixture().await;
    let on = connected(&h).await;
    let run_id = h.start_graph("dur.sig", 1, b"{}").await;
    let req = request(&h, run_id, "dur.sig", "approval", b"\"yes\"");
    let first = run(&on, prepared(req.clone()), CallCopy::First).await;
    let Ok(SignalSendAnswer::Accepted {
        signal_seq,
        delivery,
        sent,
        ..
    }) = first
    else {
        panic!("expected Accepted, got {first:?}");
    };
    assert_eq!(delivery, SignalDelivery::Buffered);
    let repeat = run(&on, prepared(req), CallCopy::Repeat).await;
    assert_eq!(
        repeat,
        Ok(SignalSendAnswer::AlreadyApplied {
            signal_seq,
            delivery,
            buffered: Some(1),
            sent,
        })
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_repeat_of_a_buffered_signal_answers_its_stored_buffered_count() {
    let h = fixture().await;
    let on = connected(&h).await;
    let run_id = h.start_graph("dur.sig", 1, b"{}").await;
    let first_req = request(&h, run_id, "dur.sig", "approval", b"1");
    let second_req = request(&h, run_id, "dur.sig", "approval", b"2");
    let first = run(&on, prepared(first_req), CallCopy::First)
        .await
        .expect("first signal");
    assert!(matches!(
        first,
        SignalSendAnswer::Accepted {
            delivery: SignalDelivery::Buffered,
            buffered: 1,
            ..
        }
    ));
    let second = run(&on, prepared(second_req.clone()), CallCopy::First)
        .await
        .expect("second signal");
    let SignalSendAnswer::Accepted {
        signal_seq,
        delivery: SignalDelivery::Buffered,
        buffered: 2,
        sent,
    } = second
    else {
        panic!("expected second signal buffered=2, got {second:?}");
    };
    let repeated = run(&on, prepared(second_req), CallCopy::Repeat)
        .await
        .expect("repeat second signal");
    assert_eq!(
        repeated,
        SignalSendAnswer::AlreadyApplied {
            signal_seq,
            delivery: SignalDelivery::Buffered,
            buffered: Some(2),
            sent,
        }
    );
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let stored_count: Option<i16> = client
        .query_one(
            "SELECT buffered_count FROM perennial.perennial_workflow_run_signals \
             WHERE workflow_run_id = $1 AND signal_seq = $2",
            &[&run_id, &signal_seq],
        )
        .await
        .expect("read buffered_count")
        .get(0);
    assert_eq!(stored_count, Some(2));
    let (code, bytes) =
        perennial_core_store::broker::outbox::encode_signal_sent_answer(sent.receiver, &repeated)
            .expect("encode held signal answer");
    let decoded = perennial_core_store::broker::outbox::decode_command_answer(
        perennial_core_store::broker::outbox::CallerCommandKind::Signal,
        code.to_db_code(),
        Some(&bytes),
    )
    .expect("decode held signal answer");
    assert_eq!(
        decoded,
        perennial_core_store::broker::outbox::CallAnswerOutcome::Applied(
            perennial_core_store::broker::outbox::AppliedCommandOutcome::SignalSent {
                receiver: sent.receiver,
                answer: repeated,
            }
        )
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_repeat_of_a_signal_that_never_committed_applies_it_now() {
    let h = fixture().await;
    let on = connected(&h).await;
    let run_id = h.start_graph("dur.sig", 1, b"{}").await;
    let op = prepared(request(&h, run_id, "dur.sig", "approval", b"1"));
    let pools = on.open_pools().expect("pools");
    let repaired = repeat_signal(pools.main(), StatementLog::Off, None, None, op.prepared())
        .await
        .expect("repeat");
    assert!(!repaired.first_call_committed);
    assert!(matches!(repaired.answer, SignalSendAnswer::Accepted { .. }));
    let again = repeat_signal(pools.main(), StatementLog::Off, None, None, op.prepared())
        .await
        .expect("repeat again");
    assert!(again.first_call_committed);
    h.teardown().await;
}

/// The run that took the lost signal ended, and retention dropped it with its
/// signals.
#[tokio::test]
async fn a_repeat_of_a_signal_to_a_run_that_retention_dropped_answers_that_its_outcome_cannot_be_known(
) {
    let h = fixture().await;
    let on = connected(&h).await;
    let run_id = mint_workflow_id().expect("a run id");
    let dropped = perennial_core_store::test_support::connect(h.db.url())
        .await
        .execute(
            "UPDATE perennial.perennial_partition_ranges \
             SET state = 4, closed_at = now(), dropped_at = now() \
             WHERE retention_class_id = $1 AND lower_id <= $2 AND upper_id > $2",
            &[&h.workflow_class_id, &run_id],
        )
        .await
        .expect("drop the range");
    assert_eq!(dropped, 1);
    assert_a_repeat_cannot_know(&h, &on, run_id, RefusalCode::RunDroppedByRetention).await;
    h.teardown().await;
}

/// The partition of the run that took the lost signal was dropped by hand, with its
/// signals.
#[tokio::test]
async fn a_repeat_of_a_signal_to_a_run_that_was_lost_outside_retention_cannot_be_known_either() {
    let h = fixture().await;
    let on = connected(&h).await;
    let run_id = h.start_graph("dur.sig", 1, b"{}").await;
    let leaf = h.run_leaf_of(run_id).await;
    perennial_core_store::test_support::connect(h.db.url())
        .await
        .batch_execute(&format!("DROP TABLE perennial.\"{leaf}\""))
        .await
        .expect("a person drops the partition");
    assert_a_repeat_cannot_know(&h, &on, run_id, RefusalCode::RunDroppedOutsideRetention).await;
    h.teardown().await;
}

/// The first copy of a signal to `run_id` is refused with `refusal`. Its repeat cannot know
/// whether an earlier copy was taken, so it does not give that refusal.
async fn assert_a_repeat_cannot_know(
    h: &GraphTestHarness,
    on: &Connected,
    run_id: Uuid,
    refusal: RefusalCode,
) {
    let signal = prepared(request(h, run_id, "dur.sig", "approval", b"\"yes\""));
    let LostReplyRepair::Repeat(lost) = signal.lost_reply() else {
        panic!("a signal is repaired by its record");
    };
    let first = run(on, signal, CallCopy::First).await;
    assert_eq!(refusal_code(first), refusal);
    let repeat = Repeat::of_text(lost.text().as_str()).expect("the text of the lost call");
    let mode = CallMode::FIRST_FROM_APP;
    let repeated = dispatch(on, repeat, mode, &FaultSeam::Production).await;
    let receiver = RunId::Workflow(WorkflowRunId::new(run_id));
    assert_eq!(
        repeated.map(drop).map_err(|refusal| refusal.kind),
        Err(RefusalKind::OutcomeUnknowable {
            run_ids: RunsToReconcile::Runs(
                NonEmptyRunIds::new(vec![receiver]).expect("one run id")
            )
        })
    );
}

#[tokio::test]
async fn the_subject_of_a_refusal_names_the_signal_call_and_the_run() {
    let h = fixture().await;
    let on = connected(&h).await;
    let run_id = h.start_graph("dur.sig", 1, b"{}").await;
    let op = prepared(request(&h, run_id, "dur.sig", "nope", b"1"));
    let refused = run(&on, op, CallCopy::First).await.expect_err("refused");
    assert_eq!(refused.subject.call, CallName::Signal);
    assert_eq!(
        refused.kind,
        RefusalKind::InvalidCall {
            code: InvalidCallCode::SignalNotDeclared,
            field: CallField::Payload
        }
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_run_of_another_definition_names_the_workflow_that_it_belongs_to() {
    let h = fixture().await;
    let on = connected(&h).await;
    let run_id = h.start_graph("dur.sig", 1, b"{}").await;
    let op = prepared(request(&h, run_id, "dur.peer", "ask", b"1"));
    let refused = run(&on, op, CallCopy::First).await.expect_err("refused");
    let RefusalKind::RunOfAnotherDefinition { found } = refused.kind else {
        panic!("expected RunOfAnotherDefinition, got {:?}", refused.kind);
    };
    assert_eq!(found.kind, NameKind::Workflow);
    assert_eq!(found.name.as_str(), "dur.sig");
    h.teardown().await;
}

#[tokio::test]
async fn a_signal_to_a_cancelled_run_that_is_still_ending_is_refused_as_ending() {
    let h = fixture().await;
    let on = connected(&h).await;
    let run_id = h.start_graph("dur.sig", 1, b"{}").await;
    h.command_applies(
        run_id,
        WorkflowRunCommandAction::Cancel {
            running_steps: EndingTaskPolicy::WaitingOrClaimedOnly,
        },
    )
    .await;
    let op = prepared(request(&h, run_id, "dur.sig", "approval", b"1"));
    let refused = run(&on, op, CallCopy::First).await.expect_err("refused");
    assert_eq!(refused.kind, RefusalKind::SignalRefusedWorkflowRunEnding);
    h.teardown().await;
}

fn completes(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        let _now = ctx.now().await?;
        Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
    })
}

/// Starts a run of `dur.sig` and lets its code complete it.
async fn completed_run(h: &GraphTestHarness) -> Uuid {
    let run_id = h.start_graph("dur.sig", 1, b"{}").await;
    let ended = h.durable_turn_of("dur.sig", completes).await;
    assert!(matches!(
        ended.outcome,
        DurableTurnOutcome::Completed { .. }
    ));
    run_id
}

#[tokio::test]
async fn the_facts_of_a_live_run_name_its_workflow_and_no_end() {
    let h = fixture().await;
    let run_id = h.start_graph("dur.sig", 1, b"{}").await;
    let facts = read_refused_run_facts(&h.pool, StatementLog::Off, location(&h, run_id))
        .await
        .expect("facts");
    assert_eq!(facts.workflow_name, "dur.sig");
    assert_eq!(facts.run_end(), None);
    h.teardown().await;
}

#[tokio::test]
async fn the_facts_of_an_ended_run_name_how_and_when_it_ended() {
    let h = fixture().await;
    let run_id = completed_run(&h).await;
    let facts = read_refused_run_facts(&h.pool, StatementLog::Off, location(&h, run_id))
        .await
        .expect("facts");
    let Some((end, _ended_at)) = facts.run_end() else {
        panic!("the run ended: {facts:?}");
    };
    assert_eq!(end, RunEndKind::Completed);
    h.teardown().await;
}

#[tokio::test]
async fn a_signal_to_an_ended_run_is_refused_as_already_ended_with_its_end() {
    let h = fixture().await;
    let on = connected(&h).await;
    let run_id = completed_run(&h).await;
    let facts = read_refused_run_facts(&h.pool, StatementLog::Off, location(&h, run_id))
        .await
        .expect("facts");
    let op = prepared(request(&h, run_id, "dur.sig", "approval", b"1"));
    let refused = run(&on, op, CallCopy::First).await.expect_err("refused");
    let Some((end, ended_at)) = facts.run_end() else {
        panic!("the run ended: {facts:?}");
    };
    assert_eq!(refused.kind, RefusalKind::RunAlreadyEnded { end, ended_at });
    assert_eq!(end, RunEndKind::Completed);
    h.teardown().await;
}

#[tokio::test]
async fn a_signal_to_a_run_that_does_not_exist_is_refused_as_absent() {
    let h = fixture().await;
    let on = connected(&h).await;
    let missing = mint_workflow_id().expect("id");
    let op = prepared(request(&h, missing, "dur.sig", "approval", b"1"));
    let code = refusal_code(run(&on, op, CallCopy::First).await);
    assert!(
        matches!(
            code,
            RefusalCode::RunNotFound | RefusalCode::RunNotFoundMayStillCommit
        ),
        "{code:?}"
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_dedup_key_conflict_and_a_full_buffer_are_refused_with_their_facts() {
    let h = fixture().await;
    let on = connected(&h).await;
    let run_id = h.start_graph("dur.sig", 1, b"{}").await;
    let mut first = request(&h, run_id, "dur.sig", "approval", b"1");
    first.dedup = SignalDedup::ByKey("order-1".to_owned());
    run(&on, prepared(first), CallCopy::First)
        .await
        .expect("first");
    let mut other = request(&h, run_id, "dur.sig", "approval", b"2");
    other.dedup = SignalDedup::ByKey("order-1".to_owned());
    let conflict = run(&on, prepared(other), CallCopy::First).await;
    assert_eq!(refusal_code(conflict), RefusalCode::SignalDedupKeyConflict);
    run(
        &on,
        prepared(request(&h, run_id, "dur.sig", "approval", b"3")),
        CallCopy::First,
    )
    .await
    .expect("second buffered");
    let full = run(
        &on,
        prepared(request(&h, run_id, "dur.sig", "approval", b"4")),
        CallCopy::First,
    )
    .await
    .expect_err("over the buffer");
    assert_eq!(full.kind, RefusalKind::SignalBufferFull { buffer_limit: 2 });
    h.teardown().await;
}

#[test]
fn the_bounds_of_a_signal_request_refuse_it_at_prepare_with_the_subject_of_the_call() {
    let location = WorkflowRunLocation {
        workflow_run_id: Uuid::from_u128(1),
        retention_class_id: 1,
    };
    let base = SignalSendRequest {
        target: location,
        expected: perennial_core_store::workflow_engine::expected_run::ExpectedWorkflowRun::named(
            "dur.sig".to_owned(),
        ),
        signal_name: "approval".to_owned(),
        payload: b"1".to_vec(),
        match_key: SignalMatchKey::NoKey,
        dedup: SignalDedup::ByRequestId,
        request_id: mint_workflow_id().expect("id"),
    };
    let mut reserved = base.clone();
    reserved.signal_name = "perennial.end_request".to_owned();
    let mut long_key = base.clone();
    long_key.match_key = SignalMatchKey::Key("k".repeat(100_000));
    let mut bad_id = base;
    bad_id.request_id = Uuid::from_u128(5);
    let kinds: Vec<RefusalKind> = [reserved, long_key, bad_id]
        .into_iter()
        .map(|request| SignalWorkflow::prepare(request).expect_err("refused").kind)
        .collect();
    assert_eq!(
        kinds,
        vec![
            RefusalKind::InvalidCall {
                code: InvalidCallCode::SignalNameReserved,
                field: CallField::Payload
            },
            RefusalKind::InvalidCall {
                code: InvalidCallCode::TextSizeOutOfRange,
                field: CallField::MatchKey
            },
            RefusalKind::InvalidCall {
                code: InvalidCallCode::TextFormMalformed,
                field: CallField::Run
            },
        ]
    );
}

#[test]
fn the_lost_reply_of_a_signal_with_a_dedup_key_repeats_the_same_call_and_without_one_only_as_a_repeat(
) {
    let retry_of = |dedup: SignalDedup| {
        let request = SignalSendRequest {
            target: WorkflowRunLocation {
                workflow_run_id: Uuid::from_u128(1),
                retention_class_id: 1,
            },
            expected:
                perennial_core_store::workflow_engine::expected_run::ExpectedWorkflowRun::named(
                    "dur.sig".to_owned(),
                ),
            signal_name: "approval".to_owned(),
            payload: b"1".to_vec(),
            match_key: SignalMatchKey::NoKey,
            dedup,
            request_id: mint_workflow_id().expect("id"),
        };
        let op = SignalWorkflow::prepare(request).expect("valid");
        let LostReplyRepair::Repeat(record) = op.lost_reply() else {
            panic!("a signal repairs by repeat");
        };
        RefusalKind::OutcomeUnknown {
            why: WhyUnknown::ReplyLost,
            lost_call: record,
        }
        .retry()
    };
    assert_eq!(
        retry_of(SignalDedup::ByKey("once".to_owned())),
        RetryCondition::SameCallAgain
    );
    assert_eq!(
        retry_of(SignalDedup::ByRequestId),
        RetryCondition::OnlyAsRepeat
    );
}

#[test]
fn the_lost_reply_of_a_signal_is_a_repeat_record_with_no_new_run_and_its_text_form() {
    let location = WorkflowRunLocation {
        workflow_run_id: Uuid::from_u128(1),
        retention_class_id: 1,
    };
    let request = SignalSendRequest {
        target: location,
        expected: perennial_core_store::workflow_engine::expected_run::ExpectedWorkflowRun::named(
            "dur.sig".to_owned(),
        ),
        signal_name: "approval".to_owned(),
        payload: b"1".to_vec(),
        match_key: SignalMatchKey::Key("eu".to_owned()),
        dedup: SignalDedup::ByRequestId,
        request_id: mint_workflow_id().expect("id"),
    };
    let op = SignalWorkflow::prepare(request).expect("valid");
    let LostReplyRepair::Repeat(record) = op.lost_reply() else {
        panic!("a signal repairs by repeat");
    };
    assert_eq!(record.call(), CallName::Signal);
    assert!(record.new_runs().ids().is_empty());
    let parsed = perennial_core_store::text_forms::signal::OutcomeUnknownSignal::parse(
        record.text().as_str(),
    )
    .expect("text");
    assert_eq!(&parsed.signal, op.prepared());
}

#[test]
fn the_refusals_of_the_call_are_the_expected_signal_union() {
    let codes = SignalWorkflow::REFUSALS;
    for code in [
        RefusalCode::RunNotFound,
        RefusalCode::RunDroppedByRetention,
        RefusalCode::RunDroppedOutsideRetention,
        RefusalCode::RunNotFoundMayStillCommit,
        RefusalCode::RunOfAnotherDefinition,
        RefusalCode::SignalRefusedWorkflowRunEnding,
        RefusalCode::RunAlreadyEnded,
        RefusalCode::SignalBufferFull,
        RefusalCode::SignalDedupKeyConflict,
        RefusalCode::OutcomeUnknown,
        RefusalCode::SignalNotDeclared,
        RefusalCode::SendsAndStartsTurnedOff,
        RefusalCode::DatabaseUnreachable,
    ] {
        assert!(codes.contains(&code), "{code:?} is in the union");
    }
    assert!(!codes.contains(&RefusalCode::KeyConflict));
    assert!(!codes.contains(&RefusalCode::CallerTransactionFailed));
}

fn write_site() -> CallSite {
    let record = perennial_core_operations::operations::LostCallRecord::new(
        CallName::Signal,
        perennial_core_model::refusal::BoundedRunIds::new(Vec::new()).expect("none"),
        perennial_core_operations::operations::LostCallText::new("text".to_owned()).expect("short"),
        perennial_core_operations::operations::LostCallKeying::Unkeyed,
    );
    CallSite {
        call: CallName::Signal,
        access: StatementAccess::Writes,
        lost_reply: LostReplyRepair::Repeat(record),
    }
}

fn kind_of(failure: Failure) -> RefusalKind {
    match failure {
        Failure::Refused { kind, .. } => kind,
        Failure::Defect(defect) => panic!("expected a refusal, got {defect:?}"),
    }
}

#[test]
fn each_refusal_and_failure_of_a_signal_send_converts_to_its_class() {
    let site = write_site();
    let now = chrono::DateTime::<chrono::Utc>::UNIX_EPOCH;
    let cases: Vec<(SignalSendError, RefusalKind)> = vec![
        (
            SignalSendError::Refused(SignalRefusal::RunEnding),
            RefusalKind::SignalRefusedWorkflowRunEnding,
        ),
        (
            SignalSendError::Refused(SignalRefusal::BufferFull { buffer_limit: 3 }),
            RefusalKind::SignalBufferFull { buffer_limit: 3 },
        ),
        (
            SignalSendError::Refused(SignalRefusal::DedupKeyConflict { first_sent_at: now }),
            RefusalKind::SignalDedupKeyConflict { first_sent_at: now },
        ),
        (
            SignalSendError::Refused(SignalRefusal::NotDeclared),
            RefusalKind::InvalidCall {
                code: InvalidCallCode::SignalNotDeclared,
                field: CallField::Payload,
            },
        ),
        (
            SignalSendError::Refused(SignalRefusal::PayloadOverLimit {
                stored_bytes: 2,
                limit_bytes: 1,
            }),
            RefusalKind::Deploy(DeployCode::ValueOverRegisteredLimit),
        ),
        (
            SignalSendError::Absent(WorkflowAbsenceReason::RunNotFound),
            RefusalKind::RunNotFound,
        ),
        (
            SignalSendError::Absent(WorkflowAbsenceReason::RunDroppedByRetention),
            RefusalKind::RunDroppedByRetention,
        ),
        (
            SignalSendError::Absent(WorkflowAbsenceReason::RunDroppedOutsideRetention),
            RefusalKind::RunDroppedOutsideRetention,
        ),
        (
            SignalSendError::Absent(WorkflowAbsenceReason::RunNotFoundMayStillCommit),
            RefusalKind::RunNotFoundMayStillCommit,
        ),
        (
            SignalSendError::ClusterSettingsNotRegistered,
            RefusalKind::Deploy(DeployCode::ClusterSettingsNotRegistered),
        ),
    ];
    for (error, expected) in cases {
        assert_eq!(
            kind_of(SignalWorkflowError::Send(error).failure(&site)),
            expected
        );
    }
}

#[test]
fn a_payload_that_the_codec_refused_is_a_deploy_refusal_by_why() {
    let site = write_site();
    let over = ValueCodecError::StoredSizeExceeded {
        role: perennial_core_model::core::value_codec::CodecRole::SignalPayload,
        actual: 2,
        limit: 1,
    };
    let panicked = ValueCodecError::MalformedHeader { header: None };
    let kinds: Vec<RefusalKind> = [over, panicked]
        .into_iter()
        .map(|cause| {
            kind_of(SignalWorkflowError::Send(SignalSendError::NotEncodable(cause)).failure(&site))
        })
        .collect();
    assert_eq!(
        kinds,
        vec![
            RefusalKind::Deploy(DeployCode::ValueOverRegisteredLimit),
            RefusalKind::Deploy(DeployCode::ValueCodecRefused)
        ]
    );
}

#[test]
fn a_lost_commit_reply_of_a_signal_answers_outcome_unknown_with_its_record() {
    let site = write_site();
    let source = StatementFailure::OutcomeUnknown {
        statement: "test_statement",
        cause: UnknownOutcomeCause::NoReplyWithinBound {
            bound: Duration::from_secs(1),
            grace: Duration::from_secs(1),
            cancel: CancelRequestOutcome::Sent,
        },
    };
    let failure = SignalWorkflowError::Send(SignalSendError::OutcomeUnknown {
        statement: "test_statement",
        source,
    })
    .failure(&site);
    let RefusalKind::OutcomeUnknown { lost_call, .. } = kind_of(failure) else {
        panic!("expected OutcomeUnknown");
    };
    assert_eq!(lost_call.call(), CallName::Signal);
}

#[test]
fn the_validation_and_the_held_errors_convert_to_their_codes() {
    let site = write_site();
    let validation = kind_of(SignalValidationError::SignalNameReserved.failure(&site));
    assert_eq!(
        validation,
        RefusalKind::InvalidCall {
            code: InvalidCallCode::SignalNameReserved,
            field: CallField::Payload
        }
    );
    let name_length = kind_of(SignalValidationError::SignalNameLength { bytes: 0 }.failure(&site));
    assert_eq!(
        name_length,
        RefusalKind::InvalidCall {
            code: InvalidCallCode::NameInvalid,
            field: CallField::Payload
        }
    );
    let range = kind_of(
        HeldSignalCallError::IdRangeNotOpen {
            command_id: Uuid::from_u128(1),
            retention_class_id: 1,
            range_id: None,
        }
        .failure(&site),
    );
    assert_eq!(range, RefusalKind::Transient(TransientCode::IdRangeNotOpen));
    let big = kind_of(
        HeldSignalCallError::PayloadOverStoredMaximum {
            stored_bytes: 2,
            limit_bytes: 1,
        }
        .failure(&site),
    );
    assert_eq!(
        big,
        RefusalKind::InvalidCall {
            code: InvalidCallCode::ValueTooLarge,
            field: CallField::Payload
        }
    );
}

#[test]
fn a_refusal_that_needs_the_facts_of_the_run_and_has_none_is_a_defect() {
    let failure = SignalWorkflowError::Send(SignalSendError::Refused(SignalRefusal::RunEnded {
        end: RunEndKind::Completed,
        ended_at: chrono::DateTime::from_timestamp_micros(1).expect("time"),
    }))
    .failure(&write_site());
    let Failure::Defect(defect) = failure else {
        panic!("expected a defect");
    };
    assert_eq!(
        defect.cause,
        DefectCause::ContractBroken {
            what: ContractDefect::RefusalFactsNotRead
        }
    );
    let _ = StoredWhat::RowShape;
}

#[tokio::test]
async fn the_stored_refusals_of_a_held_signal_convert_to_their_classes() {
    let h = fixture().await;
    let run_id = completed_run(&h).await;
    let site = stored_answer_site();
    let receiving = DeferredRunEntry::in_class(run_id, h.workflow_class_id);
    let pool = &*h.pool;
    let stored = |refusal: SignalRefusedAtApply| {
        let site = &site;
        async move {
            signal_refusal_kind_of_stored(pool, StatementLog::Off, &refusal, &receiving, site).await
        }
    };
    let ending = stored(SignalRefusedAtApply::RunEnding {
        workflow_run_id: run_id,
    })
    .await;
    assert_eq!(ending, Ok(RefusalKind::SignalRefusedWorkflowRunEnding));
    let ended = stored(SignalRefusedAtApply::RunEnded {
        workflow_run_id: run_id,
    })
    .await;
    assert!(
        matches!(
            ended,
            Ok(RefusalKind::RunAlreadyEnded {
                end: RunEndKind::Completed,
                ..
            })
        ),
        "{ended:?}"
    );
    let forever = stored(SignalRefusedAtApply::KeyRunEndedInsideWindow {
        workflow_run_id: run_id,
        window_ends_at: None,
    })
    .await;
    assert_eq!(
        forever,
        Ok(RefusalKind::KeyRunEndedKeyKeptForever {
            ended_run: WorkflowRunId::new(run_id)
        })
    );
    h.teardown().await;
}

#[tokio::test]
async fn the_stored_refusal_of_a_signal_to_a_target_not_yet_found_locates_the_run_by_its_id() {
    let h = fixture().await;
    let run_id = completed_run(&h).await;
    let site = stored_answer_site();
    let receiving = DeferredRunEntry::NotYetFound {
        call_id: Uuid::from_u128(7),
    };
    let ended = signal_refusal_kind_of_stored(
        &h.pool,
        StatementLog::Off,
        &SignalRefusedAtApply::RunEnded {
            workflow_run_id: run_id,
        },
        &receiving,
        &site,
    )
    .await;
    assert!(
        matches!(
            ended,
            Ok(RefusalKind::RunAlreadyEnded {
                end: RunEndKind::Completed,
                ..
            })
        ),
        "{ended:?}"
    );
    let no_run = signal_refusal_kind_of_stored(
        &h.pool,
        StatementLog::Off,
        &SignalRefusedAtApply::RunEnded {
            workflow_run_id: Uuid::from_u128(5),
        },
        &receiving,
        &site,
    )
    .await;
    assert!(
        matches!(
            no_run,
            Err(Failure::Refused {
                kind: RefusalKind::RunNotFound,
                ..
            })
        ),
        "no id range covers the id, so no run has it: {no_run:?}"
    );
    h.teardown().await;
}
