//! Tests of the workflow start and rerun operations on the client's own pool:
//! the conversion of each error to its refusal code, the refusal sets, the
//! answers, the lost reply and its repeat, and the text forms.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use uuid::Uuid;

use perennial_core_store::history::identity::uuid7::Uuid7Error;

use crate::durable::operation_tests::sends_workflow_start_fixture::{
    connected, failed_run, harness, lineage, prepared_keyed_start, prepared_start, rerun_key,
    rerun_request, GRAPH,
};
use perennial_core_model::catalog::{RetryCondition, WorkflowRunState};
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::fault_seam::FaultSeam;
use perennial_core_model::core::value_codec::{CodecRole, CodecRoot, ValueErased};
use perennial_core_model::refusal::WhyUnknown;
use perennial_core_model::refusal::{Failure, RefusalCode, RefusalKind, WorkflowRunId};
use perennial_core_operations::client_calls::refusal_of::RefusalOf;
use perennial_core_operations::operations::dispatch::dispatch;
use perennial_core_operations::operations::sends::workflow_start::answered::CopyOutcome;
use perennial_core_operations::operations::sends::workflow_start::rerun::RerunWorkflowRun;
use perennial_core_operations::operations::sends::workflow_start::start::{
    StartWorkflow, StartWorkflowBatch,
};
use perennial_core_operations::operations::sends::workflow_start::{rerun, start};
use perennial_core_operations::operations::{
    CallCopy, CallMode, CallName, CallOrigin, CallSite, CoreOperation, LostReplyRepair,
    StatementAccess,
};
use perennial_core_store::broker::repeat::{
    LeftOutOptions, OutcomeUnknownWorkflowStart, OutcomeUnknownWorkflowStartBatch,
};
use perennial_core_store::broker::workflow_reads::WorkflowAbsenceReason;
use perennial_core_store::history::rerun::{
    RerunKey, WorkflowRerunAnswer, WorkflowRerunError, WorkflowRerunRefusal,
};
use perennial_core_store::text_forms::workflow_rerun::LostWorkflowRerun;
use perennial_core_store::workflow_engine::start::{
    PrepareWorkflowStartConfig, WorkflowStartBatch, WorkflowStartItem, WorkflowStartValidationError,
};
use perennial_core_store::workflow_engine::start_statement::{
    StartWorkflowError, StartWorkflowItemOutcome,
};

const REPEAT: CallMode = CallMode {
    origin: CallOrigin::App,
    copy: CallCopy::Repeat,
};

#[tokio::test]
async fn a_task_attempt_start_records_sender_task_run_and_decodes_sent_by_task_run() {
    let h = harness().await;
    let on = connected(&h).await;
    let sender_id = Uuid::from_u128(0x0190_0000_0000_7000_8000_0000_0000_0099);
    let fence = perennial_core_model::core::lifecycle::AttemptFence {
        task_run_id: sender_id,
        attempt: 1,
        worker_id: 1,
        claim_generation: 1,
    };
    let attempt_mode = CallMode {
        origin: CallOrigin::Attempt(
            perennial_core_operations::operations::QueuedAttempt::of_own_root(fence),
        ),
        copy: CallCopy::First,
    };
    let op = StartWorkflow::of_prepared(prepared_start(&h, "{}"), WorkflowForm::Graph)
        .expect("start op");
    let id = op.prepared().workflow_run_id;
    let answer = dispatch(&on, op, attempt_mode, &FaultSeam::Production)
        .await
        .expect("the attempt start answers");
    assert!(matches!(
        answer.answer.item,
        StartWorkflowItemOutcome::Started { workflow_run_id, .. } if workflow_run_id == id
    ));
    let state = dispatch(
        &on,
        perennial_core_operations::operations::reads::ReadWorkflowState {
            run: perennial_core_model::refusal::WorkflowRunId::new(id),
            expected: perennial_core_operations::operations::reads::ExpectedDefinition::Any,
            form: perennial_core_operations::operations::reads::ExpectedForm::Any,
        },
        CallMode::FIRST_FROM_APP,
        &FaultSeam::Production,
    )
    .await
    .expect("read workflow state");
    assert_eq!(
        state.run.origin,
        perennial_core_operations::operations::reads::PublicRunOrigin::SentByRun {
            run: perennial_core_model::refusal::RunId::Task(
                perennial_core_model::refusal::TaskRunId::new(sender_id)
            ),
            step: None,
        }
    );
    let events = perennial_core_store::feed::support::assert_pending_events_known(h.db.url()).await;
    assert!(
        events.iter().any(|event| matches!(
            event,
            perennial_core_store::feed::event::FeedEvent::WorkflowRun(
                perennial_core_store::feed::event::WorkflowRunEvent::Started {
                    run,
                    origin: perennial_core_store::feed::event::RunOrigin::SentByRun {
                        run: perennial_core_model::refusal::RunId::Task(sender),
                        step: None,
                    },
                    ..
                }
            ) if *run == id && sender.uuid() == sender_id
        )),
        "expected workflow started event with SentByRun(Task({sender_id}), None): {events:?}"
    );
    h.teardown().await;
}

fn site(call: CallName) -> CallSite {
    CallSite {
        call,
        access: StatementAccess::Writes,
        lost_reply: LostReplyRepair::ReadOnly,
    }
}

fn code_of(failure: Failure) -> RefusalCode {
    match failure {
        Failure::Refused { kind, .. } => kind.code(),
        Failure::Defect(defect) => panic!("a defect, not a refusal: {defect:?}"),
    }
}

fn limit_full(item_index: usize) -> StartWorkflowError {
    StartWorkflowError::RunLimitFull {
        item_index,
        run_limit_id: 1,
        limit_name: "limit.one".to_owned(),
        limit_key_digest: Uuid::nil(),
        max_open: 3,
    }
}

fn key_conflict(item_index: usize) -> StartWorkflowError {
    StartWorkflowError::KeyConflict {
        item_index,
        key_digest: Uuid::nil(),
        existing_workflow_run_id: Uuid::from_u128(5),
        existing_end_kind: perennial_core_store::broker::enqueue_task::ReplayedRunEnd::NotEnded,
        kept_until: None,
    }
}

#[test]
fn each_start_error_answers_the_refusal_code_of_its_expected_class() {
    let at = DateTime::<Utc>::UNIX_EPOCH;
    let cases: Vec<(StartWorkflowError, RefusalCode)> = vec![
        (
            StartWorkflowError::ClusterSettingsNotRegistered,
            RefusalCode::ClusterSettingsNotRegistered,
        ),
        (
            StartWorkflowError::ValueOverRegisteredLimit {
                item_index: 0,
                actual_bytes: 2,
                limit_bytes: 1,
            },
            RefusalCode::ValueOverRegisteredLimit,
        ),
        (
            StartWorkflowError::BatchTooLarge {
                total_bytes: 2,
                limit_bytes: 1,
            },
            RefusalCode::BatchTooLarge,
        ),
        (
            StartWorkflowError::ClientClockSkewTooLarge {
                item_index: 0,
                workflow_run_id: Uuid::nil(),
                id_time: at,
                db_now: at,
            },
            RefusalCode::ClientClockSkewTooLarge,
        ),
        (
            StartWorkflowError::DeadlineNotAfterDueTime {
                item_index: 0,
                due_at: at,
                deadline: at,
            },
            RefusalCode::DeadlineNotAfterDueTime,
        ),
    ];
    for (error, expected) in cases {
        let shown = format!("{error:?}");
        assert_eq!(
            code_of(error.failure(&site(CallName::Start))),
            expected,
            "{shown}"
        );
    }
}

#[test]
fn each_start_error_of_the_registrations_and_the_keys_answers_the_code_of_its_expected_class() {
    let cases: Vec<(StartWorkflowError, RefusalCode)> = vec![
        (
            StartWorkflowError::RetentionClassNotRegistered {
                item_index: 0,
                retention_class_id: 9,
            },
            RefusalCode::RetentionClassNotRegistered,
        ),
        (
            StartWorkflowError::IdRangeNotOpen {
                item_index: 0,
                retention_class_id: 9,
                range_id: None,
            },
            RefusalCode::IdRangeNotOpen,
        ),
        (
            StartWorkflowError::WorkflowVersionNotRegistered {
                item_index: 0,
                workflow_name: "w".to_owned(),
                version: None,
            },
            RefusalCode::WorkflowVersionNotRegistered,
        ),
        (
            StartWorkflowError::WakeUpRouteNotRegistered {
                item_index: 0,
                workflow_name: "w".to_owned(),
                version: 1,
            },
            RefusalCode::WakeUpRouteNotRegistered,
        ),
        (
            StartWorkflowError::RunLimitOfDefinitionDiffers {
                item_index: 0,
                workflow_name: "w".to_owned(),
                version: 1,
            },
            RefusalCode::RunLimitOfDefinitionDiffers,
        ),
        (
            StartWorkflowError::OptionsOfDefinitionDiffer {
                workflow_name: "w".to_owned(),
                version: Some(1),
            },
            RefusalCode::OptionsOfDefinitionDiffer,
        ),
        (key_conflict(0), RefusalCode::KeyConflict),
        (limit_full(0), RefusalCode::RunLimitFull),
    ];
    for (error, expected) in cases {
        let shown = format!("{error:?}");
        assert_eq!(
            code_of(error.failure(&site(CallName::Start))),
            expected,
            "{shown}"
        );
    }
}

#[test]
fn a_batch_names_the_item_that_a_key_or_a_limit_or_a_deadline_refused() {
    let batch = site(CallName::StartBatch);
    assert_eq!(
        code_of(key_conflict(2).failure(&batch)),
        RefusalCode::BatchItemKeyConflict
    );
    assert_eq!(
        code_of(limit_full(2).failure(&batch)),
        RefusalCode::BatchItemRunLimitFull
    );
    let deadline = StartWorkflowError::DeadlineNotAfterDueTime {
        item_index: 2,
        due_at: DateTime::<Utc>::UNIX_EPOCH,
        deadline: DateTime::<Utc>::UNIX_EPOCH,
    };
    assert_eq!(
        code_of(deadline.failure(&batch)),
        RefusalCode::BatchItemRefused
    );
}

#[test]
fn a_full_limit_answers_its_name_and_its_size() {
    let Failure::Refused { kind, .. } = limit_full(0).failure(&site(CallName::Start)) else {
        panic!("a refusal");
    };
    let RefusalKind::RunLimitFull { limit, max_open } = kind else {
        panic!("not a full limit: {kind:?}");
    };
    assert_eq!(limit.as_str(), "limit.one");
    assert_eq!(max_open, 3);
}

#[test]
fn a_run_id_that_exists_already_is_a_defect() {
    let failure = StartWorkflowError::WorkflowRunIdConflict {
        workflow_run_id: Uuid::nil(),
    }
    .failure(&site(CallName::Start));
    assert!(matches!(failure, Failure::Defect(_)));
}

#[test]
fn each_validation_error_answers_the_code_of_its_class() {
    let cases: Vec<(WorkflowStartValidationError, RefusalCode)> = vec![
        (
            WorkflowStartValidationError::SendsAndStartsTurnedOff,
            RefusalCode::SendsAndStartsTurnedOff,
        ),
        (
            WorkflowStartValidationError::InvalidWorkflowName {
                name: String::new(),
            },
            RefusalCode::NameInvalid,
        ),
        (
            WorkflowStartValidationError::VersionOutOfRange { version: 0 },
            RefusalCode::CountOutOfRange,
        ),
        (
            WorkflowStartValidationError::PriorityOutOfRange { priority: 0 },
            RefusalCode::CountOutOfRange,
        ),
        (
            WorkflowStartValidationError::InvalidRetentionClassId {
                retention_class_id: 0,
            },
            RefusalCode::CountOutOfRange,
        ),
        (
            WorkflowStartValidationError::InvalidWorkflowRunId { id: Uuid::nil() },
            RefusalCode::TextFormMalformed,
        ),
        (
            WorkflowStartValidationError::BatchEmpty,
            RefusalCode::BatchEmpty,
        ),
        (
            WorkflowStartValidationError::IdGenerationFailed(Uuid7Error::ClockOutOfRange),
            RefusalCode::IdGenerationFailed,
        ),
        (
            WorkflowStartValidationError::BatchOverMaximum {
                count: 1001,
                maximum: 1000,
            },
            RefusalCode::CountOutOfRange,
        ),
    ];
    for (error, expected) in cases {
        let shown = format!("{error:?}");
        assert_eq!(
            code_of(error.failure(&site(CallName::Start))),
            expected,
            "{shown}"
        );
    }
}

#[test]
fn each_validation_error_of_a_key_a_time_or_a_size_answers_the_code_of_its_class() {
    let cases: Vec<(WorkflowStartValidationError, RefusalCode)> = vec![
        (
            WorkflowStartValidationError::KeyRepeatedInBatch {
                first_index: 0,
                second_index: 1,
                key_digest: Uuid::nil(),
            },
            RefusalCode::KeyRepeatedInBatch,
        ),
        (
            WorkflowStartValidationError::InvalidKey { actual_bytes: 0 },
            RefusalCode::TextSizeOutOfRange,
        ),
        (
            WorkflowStartValidationError::KeyWindowOutOfRange { keep_micros: 0 },
            RefusalCode::DurationOutOfRange,
        ),
        (
            WorkflowStartValidationError::DueTimeOverMaximum { delay_secs: 0 },
            RefusalCode::DueTimeOverMaximum,
        ),
        (
            WorkflowStartValidationError::DeadlineNotAfterDueTime,
            RefusalCode::DeadlineNotAfterDueTime,
        ),
        (
            WorkflowStartValidationError::TraceCarrierTooLarge {
                actual_bytes: 5000,
                limit_bytes: 4096,
            },
            RefusalCode::TextSizeOutOfRange,
        ),
        (
            WorkflowStartValidationError::ValueOverRegisteredLimit {
                item_index: 0,
                actual_bytes: 2,
                limit_bytes: 1,
            },
            RefusalCode::ValueOverRegisteredLimit,
        ),
        (
            WorkflowStartValidationError::BatchTooLarge {
                total_bytes: 2,
                limit_bytes: 1,
            },
            RefusalCode::BatchTooLarge,
        ),
    ];
    for (error, expected) in cases {
        let shown = format!("{error:?}");
        assert_eq!(
            code_of(error.failure(&site(CallName::Start))),
            expected,
            "{shown}"
        );
    }
}

fn rerun_site(lost: LostReplyRepair) -> CallSite {
    CallSite {
        call: CallName::Rerun,
        access: StatementAccess::Writes,
        lost_reply: lost,
    }
}

/// The refusals of a rerun whose source is absent, each with its code.
fn refusals_of_an_absent_source() -> [(WorkflowRerunRefusal, RefusalCode); 4] {
    [
        (
            WorkflowRerunRefusal::SourceAbsent(WorkflowAbsenceReason::RunNotFound),
            RefusalCode::RunNotFound,
        ),
        (
            WorkflowRerunRefusal::SourceAbsent(WorkflowAbsenceReason::RunDroppedByRetention),
            RefusalCode::RunDroppedByRetention,
        ),
        (
            WorkflowRerunRefusal::SourceAbsent(WorkflowAbsenceReason::RunDroppedOutsideRetention),
            RefusalCode::RunDroppedOutsideRetention,
        ),
        (
            WorkflowRerunRefusal::SourceAbsent(WorkflowAbsenceReason::RunNotFoundMayStillCommit),
            RefusalCode::RunNotFoundMayStillCommit,
        ),
    ]
}

#[test]
fn each_rerun_refusal_answers_the_refusal_code_of_its_expected_class() {
    let cases: Vec<(WorkflowRerunRefusal, RefusalCode)> = vec![
        (
            WorkflowRerunRefusal::SourceIsChild {
                root_workflow_run_id: Uuid::from_u128(3),
            },
            RefusalCode::RerunSourceIsChild,
        ),
        (
            WorkflowRerunRefusal::SourceNotEnded {
                state: WorkflowRunState::Active,
            },
            RefusalCode::RerunRefusedSourceNotEnded,
        ),
        (
            WorkflowRerunRefusal::SourceCompleted,
            RefusalCode::RerunRefusedSourceCompleted,
        ),
        (
            WorkflowRerunRefusal::SourceInputErased(ValueErased {
                role: CodecRole::Input,
                root: CodecRoot::workflow_run(Uuid::nil()),
            }),
            RefusalCode::RunValueUnreadable,
        ),
        (
            WorkflowRerunRefusal::KeyConflict {
                key_digest: Uuid::nil(),
                existing_workflow_run_id: Uuid::from_u128(4),
                existing_end_kind:
                    perennial_core_store::broker::enqueue_task::ReplayedRunEnd::NotEnded,
                kept_until: None,
            },
            RefusalCode::KeyConflict,
        ),
        (
            WorkflowRerunRefusal::RunLimitFull {
                run_limit_id: 1,
                limit_name: "limit.one".to_owned(),
                limit_key_digest: Uuid::nil(),
                max_open: 2,
            },
            RefusalCode::RunLimitFull,
        ),
        (
            WorkflowRerunRefusal::IdRangeClosed {
                retention_class_id: 1,
                range_id: None,
            },
            RefusalCode::IdRangeNotOpen,
        ),
    ];
    for (refusal, expected) in cases.into_iter().chain(refusals_of_an_absent_source()) {
        let shown = format!("{refusal:?}");
        let error = WorkflowRerunError::Refused(refusal);
        let failure = error.failure(&rerun_site(LostReplyRepair::ReadOnly));
        assert_eq!(code_of(failure), expected, "{shown}");
    }
}

#[test]
fn a_rerun_whose_record_is_lost_to_retention_names_the_new_run() {
    let run = Uuid::from_u128(77);
    let request = rerun_request_for_unit(run);
    let record = rerun::lost_record(&request, rerun_definition()).expect("a record");
    let error = WorkflowRerunError::Refused(WorkflowRerunRefusal::RequestRecordLostToRetention {
        deleted_below: DateTime::<Utc>::UNIX_EPOCH,
    });
    let failure = error.failure(&rerun_site(LostReplyRepair::Repeat(record)));
    let Failure::Refused { kind, .. } = failure else {
        panic!("a refusal");
    };
    let RefusalKind::OutcomeUnknowable { run_ids } = kind else {
        panic!("not unknowable: {kind:?}");
    };
    assert_eq!(run_ids.ids().len(), 1);
}

fn rerun_request_for_unit(
    command: Uuid,
) -> perennial_core_store::history::rerun::WorkflowRerunRequest {
    perennial_core_store::history::rerun::WorkflowRerunRequest {
        command_id: command,
        source: perennial_core_store::broker::workflow_reads::WorkflowRunLocation {
            workflow_run_id: Uuid::from_u128(9),
            retention_class_id: 1,
        },
        operator_reason: "why".to_owned(),
        key: RerunKey::Unkeyed,
        trace: None,
    }
}

#[test]
fn the_other_rerun_errors_answer_the_code_of_their_class() {
    let site = rerun_site(LostReplyRepair::ReadOnly);
    let cases: Vec<(WorkflowRerunError, RefusalCode)> = vec![
        (
            WorkflowRerunError::ReasonLength { bytes: 0 },
            RefusalCode::TextSizeOutOfRange,
        ),
        (
            WorkflowRerunError::CommandIdNotUuid7 {
                command_id: Uuid::nil(),
            },
            RefusalCode::TextFormMalformed,
        ),
        (
            WorkflowRerunError::SourceInputNotDecoded {
                source_run: Uuid::nil(),
                cause: "no codec".to_owned(),
            },
            RefusalCode::RunValueUnreadable,
        ),
        (
            WorkflowRerunError::Prepare(WorkflowStartValidationError::BatchEmpty),
            RefusalCode::BatchEmpty,
        ),
        (
            WorkflowRerunError::Start(StartWorkflowError::ClusterSettingsNotRegistered),
            RefusalCode::ClusterSettingsNotRegistered,
        ),
    ];
    for (error, expected) in cases {
        let shown = format!("{error:?}");
        assert_eq!(code_of(error.failure(&site)), expected, "{shown}");
    }
}

#[test]
fn the_refusal_sets_are_the_expected_unions_of_the_calls() {
    for refusals in [
        StartWorkflow::REFUSALS,
        StartWorkflowBatch::REFUSALS,
        RerunWorkflowRun::REFUSALS,
    ] {
        assert!(refusals.contains(&RefusalCode::SendsAndStartsTurnedOff));
        assert!(refusals.contains(&RefusalCode::DatabaseUnreachable));
        assert!(refusals.contains(&RefusalCode::NameInvalid));
        assert!(refusals.contains(&RefusalCode::OutcomeUnknown));
        assert!(!refusals.contains(&RefusalCode::CallerTransactionFailed));
        assert!(!refusals.contains(&RefusalCode::RepeatRefusedFirstCallNotCommitted));
    }
    assert!(StartWorkflow::REFUSALS.contains(&RefusalCode::KeyConflict));
    assert!(!StartWorkflow::REFUSALS.contains(&RefusalCode::BatchItemRefused));
    assert!(StartWorkflowBatch::REFUSALS.contains(&RefusalCode::BatchItemRunLimitFull));
    assert!(!StartWorkflowBatch::REFUSALS.contains(&RefusalCode::KeyConflict));
    assert!(RerunWorkflowRun::REFUSALS.contains(&RefusalCode::RerunSourceIsChild));
    assert!(!RerunWorkflowRun::REFUSALS.contains(&RefusalCode::SignalBufferFull));
}

#[test]
fn a_start_that_fails_its_boundary_check_is_refused_with_the_call_as_subject() {
    let item = WorkflowStartItem::new("", Some(1), 1, b"{}".to_vec());
    let refusal = StartWorkflow::prepare(
        &item,
        &PrepareWorkflowStartConfig::default(),
        WorkflowForm::Graph,
    )
    .expect_err("an empty name is refused");
    assert_eq!(refusal.code(), RefusalCode::NameInvalid);
    assert_eq!(refusal.subject.call, CallName::Start);
    let empty = WorkflowStartBatch::new(Vec::new());
    let refusal = StartWorkflowBatch::prepare(
        &empty,
        &PrepareWorkflowStartConfig::default(),
        WorkflowForm::Graph,
    )
    .expect_err("an empty batch is refused");
    assert_eq!(refusal.code(), RefusalCode::BatchEmpty);
    assert_eq!(refusal.subject.call, CallName::StartBatch);
}

#[test]
fn the_lost_reply_of_a_keyed_start_repeats_the_same_call_and_of_an_unkeyed_start_only_as_a_repeat()
{
    let config = PrepareWorkflowStartConfig::default();
    let unkeyed = WorkflowStartItem::new(GRAPH, Some(1), 1, b"{}".to_vec());
    let mut keyed = WorkflowStartItem::new(GRAPH, Some(1), 1, b"{}".to_vec());
    keyed.once = Some(perennial_core_model::core::SendOnce::new("start-retry", 60).expect("a key"));
    let retry_of = |item: &WorkflowStartItem| {
        let start = StartWorkflow::prepare(item, &config, WorkflowForm::Graph).expect("a start");
        let LostReplyRepair::Repeat(record) = start.lost_reply() else {
            panic!("a start is repaired by a repeat");
        };
        RefusalKind::OutcomeUnknown {
            why: WhyUnknown::ReplyLost,
            lost_call: record,
        }
        .retry()
    };
    assert_eq!(retry_of(&keyed), RetryCondition::SameCallAgain);
    assert_eq!(retry_of(&unkeyed), RetryCondition::OnlyAsRepeat);
}

#[test]
fn the_lost_reply_of_a_keyed_workflow_rerun_repeats_the_same_call_and_of_an_unkeyed_one_only_as_a_repeat(
) {
    let retry_of = |key: RerunKey| {
        let command =
            perennial_core_store::history::identity::uuid7::mint_workflow_id().expect("an id");
        let mut request = rerun_request_for_unit(command);
        request.key = key;
        let rerun = RerunWorkflowRun::new(request, rerun_definition()).expect("a rerun");
        let LostReplyRepair::Repeat(record) = rerun.lost_reply() else {
            panic!("a rerun is repaired by a repeat");
        };
        RefusalKind::OutcomeUnknown {
            why: WhyUnknown::ReplyLost,
            lost_call: record,
        }
        .retry()
    };
    assert_eq!(retry_of(rerun_key()), RetryCondition::SameCallAgain);
    assert_eq!(retry_of(RerunKey::Unkeyed), RetryCondition::OnlyAsRepeat);
}

#[test]
fn the_text_of_a_lost_start_and_a_lost_start_batch_round_trips() {
    let item = WorkflowStartItem::new(GRAPH, Some(1), 1, b"{}".to_vec());
    let config = PrepareWorkflowStartConfig::default();
    let start = StartWorkflow::prepare(&item, &config, WorkflowForm::Graph).expect("a start");
    let LostReplyRepair::Repeat(record) = start.lost_reply() else {
        panic!("a start is repaired by a repeat");
    };
    let parsed = OutcomeUnknownWorkflowStart::parse(record.text().as_str()).expect("parses");
    assert_eq!(&parsed.start, start.prepared());
    let batch = StartWorkflowBatch::prepare(
        &WorkflowStartBatch::new(vec![item]),
        &config,
        WorkflowForm::Graph,
    )
    .expect("a batch");
    let LostReplyRepair::Repeat(record) = batch.lost_reply() else {
        panic!("a batch is repaired by a repeat");
    };
    let parsed = OutcomeUnknownWorkflowStartBatch::parse(record.text().as_str()).expect("parses");
    assert_eq!(&parsed.batch, batch.prepared());
}

#[test]
fn the_text_of_a_lost_rerun_round_trips_and_a_text_over_its_cap_is_refused_before_decode() {
    use perennial_core_model::core::id_texts::{encode_text_form, TextFormError, TextFormKind};
    for key in [RerunKey::Unkeyed, rerun_key()] {
        let mut request = rerun_request_for_unit(Uuid::from_u128(1));
        request.key = key;
        let text = LostWorkflowRerun {
            request: request.clone(),
            definition: perennial_core_store::broker::outbox::WorkflowDefinition {
                workflow_name: "wf.rerun".to_owned(),
                version: 1,
                form: perennial_core_model::core::declarations::WorkflowForm::Graph,
            },
        }
        .to_text()
        .expect("a text");
        assert_eq!(
            LostWorkflowRerun::parse(&text).expect("parses").request,
            request
        );
    }
    let kind = TextFormKind::OutcomeUnknown;
    let mut over = encode_text_form(kind, &[]).expect("encodes");
    over.extend(std::iter::repeat_n('A', kind.max_bytes()));
    assert!(matches!(
        LostWorkflowRerun::parse(&over),
        Err(TextFormError::TooLarge { .. })
    ));
    let task_text = OutcomeUnknownWorkflowStart {
        start: prepared_for_text(),
        form: perennial_core_model::core::declarations::WorkflowForm::Graph,
        class: LeftOutOptions::AsTheCallReadThem,
    }
    .to_text()
    .expect("a start text");
    assert!(LostWorkflowRerun::parse(&task_text).is_err());
}

fn prepared_for_text() -> perennial_core_store::workflow_engine::start::PreparedWorkflowStart {
    let item = WorkflowStartItem::new(GRAPH, Some(1), 1, b"{}".to_vec());
    perennial_core_store::workflow_engine::start::prepare_workflow_start(
        &item,
        &PrepareWorkflowStartConfig::default(),
    )
    .expect("a start")
}

#[tokio::test]
async fn a_start_answers_its_run_and_a_repeat_after_a_lost_reply_finds_the_first_copy() {
    let h = harness().await;
    let on = connected(&h).await;
    let start = StartWorkflow::prepare(
        &WorkflowStartItem::new(GRAPH, Some(1), h.workflow_class_id, b"{\"a\":1}".to_vec()),
        &PrepareWorkflowStartConfig::default(),
        WorkflowForm::Graph,
    )
    .expect("a start");
    let run = start.prepared().workflow_run_id;
    let first = dispatch(
        &on,
        start.clone(),
        CallMode::FIRST_FROM_APP,
        &FaultSeam::Production,
    )
    .await
    .expect("the first call");
    assert_eq!(first.copy, CopyOutcome::FirstCopy);
    assert!(matches!(
        first.answer.item,
        StartWorkflowItemOutcome::Started { workflow_run_id, .. } if workflow_run_id == run
    ));
    let repeated = dispatch(&on, start, REPEAT, &FaultSeam::Production)
        .await
        .expect("the repeat");
    assert_eq!(repeated.copy, CopyOutcome::FirstCallHadCommitted);
    assert!(matches!(
        repeated.answer.item,
        StartWorkflowItemOutcome::Started { workflow_run_id, .. } if workflow_run_id == run
    ));
    h.teardown().await;
}

#[tokio::test]
async fn a_repeat_of_a_call_that_did_not_commit_commits_it_now() {
    let h = harness().await;
    let on = connected(&h).await;
    let start = StartWorkflow::of_prepared(prepared_start(&h, "{\"b\":1}"), WorkflowForm::Graph)
        .expect("a start");
    let repeated = dispatch(&on, start, REPEAT, &FaultSeam::Production)
        .await
        .expect("the repeat");
    assert_eq!(repeated.copy, CopyOutcome::RepeatCommittedIt);
    h.teardown().await;
}

/// Asserts that a second start with the pre-assigned run id `run` and the key
/// of the first start is the same call: it answers `Started` of `run`.
async fn assert_same_call_by_run_id_is_started(
    h: &crate::durable_test_support::graph_harness::GraphTestHarness,
    on: &perennial_core_store::broker::connected::Connected,
    run: Uuid,
) {
    let mut same_call_item = WorkflowStartItem::new(
        GRAPH,
        Some(1),
        h.workflow_class_id,
        b"{\"same\":1}".to_vec(),
    );
    same_call_item.workflow_run_id = Some(run);
    same_call_item.once =
        Some(perennial_core_model::core::SendOnce::new("k-same-start", 60).expect("a key"));
    let same_call = StartWorkflow::of_prepared(
        perennial_core_store::workflow_engine::start::prepare_workflow_start(
            &same_call_item,
            &PrepareWorkflowStartConfig::default(),
        )
        .expect("a start"),
        WorkflowForm::Graph,
    )
    .expect("a start");
    let same = dispatch(
        on,
        same_call,
        CallMode::FIRST_FROM_APP,
        &FaultSeam::Production,
    )
    .await
    .expect("the same call by its run id");
    assert!(
        matches!(
            same.answer.item,
            StartWorkflowItemOutcome::Started { workflow_run_id, .. } if workflow_run_id == run
        ),
        "the same pre-assigned run id is the same call by definition: {:?}",
        same.answer.item
    );
}

#[tokio::test]
async fn the_same_keyed_start_again_answers_started_and_another_request_with_the_key_answers_replayed(
) {
    let h = harness().await;
    let on = connected(&h).await;
    let make_start = |key: &str| {
        let mut item = WorkflowStartItem::new(
            GRAPH,
            Some(1),
            h.workflow_class_id,
            b"{\"same\":1}".to_vec(),
        );
        item.once = Some(perennial_core_model::core::SendOnce::new(key, 60).expect("a key"));
        StartWorkflow::of_prepared(
            perennial_core_store::workflow_engine::start::prepare_workflow_start(
                &item,
                &PrepareWorkflowStartConfig::default(),
            )
            .expect("a start"),
            WorkflowForm::Graph,
        )
        .expect("a start")
    };
    let first = make_start("k-same-start");
    let run = first.prepared().workflow_run_id;
    let started = dispatch(
        &on,
        first.clone(),
        CallMode::FIRST_FROM_APP,
        &FaultSeam::Production,
    )
    .await
    .expect("the first start");
    assert!(matches!(
        started.answer.item,
        StartWorkflowItemOutcome::Started { workflow_run_id, .. } if workflow_run_id == run
    ));
    let again = dispatch(&on, first, CallMode::FIRST_FROM_APP, &FaultSeam::Production)
        .await
        .expect("the same call again");
    assert!(
        matches!(
            again.answer.item,
            StartWorkflowItemOutcome::Started { workflow_run_id, .. } if workflow_run_id == run
        ),
        "a lost-reply repair of this call answers Started: {:?}",
        again.answer.item
    );
    let other = make_start("k-same-start");
    let replayed = dispatch(&on, other, CallMode::FIRST_FROM_APP, &FaultSeam::Production)
        .await
        .expect("another request with the key");
    assert!(
        matches!(
            replayed.answer.item,
            StartWorkflowItemOutcome::Replayed { workflow_run_id, .. } if workflow_run_id == run
        ),
        "another request with the key answers Replayed: {:?}",
        replayed.answer.item
    );

    assert_same_call_by_run_id_is_started(&h, &on, run).await;
    h.teardown().await;
}

#[tokio::test]
async fn a_second_start_with_the_key_of_another_request_is_refused_with_the_key_conflict() {
    let h = harness().await;
    let on = connected(&h).await;
    let first = StartWorkflow::of_prepared(
        prepared_keyed_start(&h, "{\"c\":1}", "k-start"),
        WorkflowForm::Graph,
    )
    .expect("a start");
    dispatch(&on, first, CallMode::FIRST_FROM_APP, &FaultSeam::Production)
        .await
        .expect("the first start");
    let second = StartWorkflow::of_prepared(
        prepared_keyed_start(&h, "{\"c\":2}", "k-start"),
        WorkflowForm::Graph,
    )
    .expect("a start");
    let refusal = dispatch(
        &on,
        second,
        CallMode::FIRST_FROM_APP,
        &FaultSeam::Production,
    )
    .await
    .expect_err("the key names another request");
    assert_eq!(refusal.code(), RefusalCode::KeyConflict);
    assert_eq!(refusal.subject.call, CallName::Start);
    h.teardown().await;
}

#[tokio::test]
async fn a_batch_with_a_key_conflict_names_the_item_and_writes_nothing() {
    let h = harness().await;
    let on = connected(&h).await;
    let first = StartWorkflow::of_prepared(
        prepared_keyed_start(&h, "{\"d\":1}", "k-batch"),
        WorkflowForm::Graph,
    )
    .expect("a start");
    dispatch(&on, first, CallMode::FIRST_FROM_APP, &FaultSeam::Production)
        .await
        .expect("the first start");
    let runs_before = crate::durable::operation_tests::sends_workflow_start_fixture::row_count(
        &h,
        "perennial_workflow_runs",
    )
    .await;
    let batch = perennial_core_store::workflow_engine::start::PreparedWorkflowStartBatch {
        total_stored_bytes: 0,
        items: vec![
            prepared_start(&h, "{\"d\":2}"),
            prepared_keyed_start(&h, "{\"d\":3}", "k-batch"),
        ],
    };
    let op = StartWorkflowBatch::of_prepared(batch, WorkflowForm::Graph).expect("a batch");
    let refusal = dispatch(&on, op, CallMode::FIRST_FROM_APP, &FaultSeam::Production)
        .await
        .expect_err("item 1 names another request");
    assert_eq!(refusal.code(), RefusalCode::BatchItemKeyConflict);
    assert_eq!(
        crate::durable::operation_tests::sends_workflow_start_fixture::row_count(
            &h,
            "perennial_workflow_runs"
        )
        .await,
        runs_before
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_repeat_after_the_id_window_closed_answers_first_call_not_committed_then_unknowable() {
    let h = harness().await;
    let on = connected(&h).await;
    let start = StartWorkflow::of_prepared(prepared_start(&h, "{\"e\":1}"), WorkflowForm::Graph)
        .expect("a start");
    let run = start.prepared().workflow_run_id;
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    client
        .execute(
            "UPDATE perennial.perennial_partition_ranges \
             SET state = 2, closed_at = perennial.perennial_now() \
             WHERE retention_class_id = $1 AND lower_id <= $2 AND upper_id > $2",
            &[&h.workflow_class_id, &run],
        )
        .await
        .expect("close the range");
    let closed = start.clone().apply(&on, REPEAT).await.expect_err("closed");
    assert_eq!(
        code_of(closed),
        RefusalCode::RepeatRefusedFirstCallNotCommitted
    );
    client
        .execute(
            "UPDATE perennial.perennial_partition_ranges SET purged_at = perennial.perennial_now() \
             WHERE retention_class_id = $1 AND lower_id <= $2 AND upper_id > $2",
            &[&h.workflow_class_id, &run],
        )
        .await
        .expect("purge the range");
    let purged = start.apply(&on, REPEAT).await.expect_err("purged");
    assert_eq!(code_of(purged), RefusalCode::OutcomeUnknowable);
    h.teardown().await;
}

/// The range closes only when no copy of the call is open, and the repeat
/// finds no command: the first call did not commit, and no copy can commit any
/// more. The first copy meets the same range before it can know that.
#[tokio::test]
async fn a_repeat_of_a_rerun_whose_id_window_closed_answers_first_call_not_committed() {
    let h = harness().await;
    let on = connected(&h).await;
    let source = failed_run(&h).await;
    let request = rerun_request(&h, source, RerunKey::Unkeyed);
    let closed = perennial_core_store::test_support::connect(h.db.url())
        .await
        .execute(
            "UPDATE perennial.perennial_partition_ranges \
             SET state = 2, closed_at = perennial.perennial_now() \
             WHERE retention_class_id = $1 AND lower_id <= $2 AND upper_id > $2",
            &[&h.workflow_class_id, &request.command_id],
        )
        .await
        .expect("close the range");
    assert_eq!(closed, 1);
    let rerun = RerunWorkflowRun::new(request, rerun_definition()).expect("a rerun");
    let first = rerun.clone().apply(&on, CallMode::FIRST_FROM_APP).await;
    assert_eq!(
        code_of(first.expect_err("closed")),
        RefusalCode::IdRangeNotOpen
    );
    let repeat = rerun.apply(&on, REPEAT).await.expect_err("closed");
    assert_eq!(
        code_of(repeat),
        RefusalCode::RepeatRefusedFirstCallNotCommitted
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_rerun_starts_the_new_run_and_its_repeat_finds_the_first_copy() {
    let h = harness().await;
    let on = connected(&h).await;
    let source = failed_run(&h).await;
    let request = rerun_request(&h, source, RerunKey::Unkeyed);
    let run = request.command_id;
    let op = RerunWorkflowRun::new(request, rerun_definition()).expect("a rerun");
    let first = dispatch(
        &on,
        op.clone(),
        CallMode::FIRST_FROM_APP,
        &FaultSeam::Production,
    )
    .await
    .expect("the rerun");
    assert!(
        matches!(first.answer, WorkflowRerunAnswer::Started { workflow_run_id, .. } if workflow_run_id == run)
    );
    assert_eq!(
        lineage(&h, run).await,
        Some((4, Some(source), Some(source)))
    );
    let repeated = dispatch(&on, op, REPEAT, &FaultSeam::Production)
        .await
        .expect("the repeat");
    assert_eq!(repeated.copy, CopyOutcome::FirstCallHadCommitted);
    assert!(matches!(
        repeated.answer,
        WorkflowRerunAnswer::AlreadyApplied { workflow_run_id, .. } if workflow_run_id == run
    ));
    h.teardown().await;
}

#[tokio::test]
async fn a_rerun_of_a_run_that_is_not_over_or_not_there_is_refused() {
    let h = harness().await;
    let on = connected(&h).await;
    let open = h.start_graph(GRAPH, 1, b"{}").await;
    let open_op = RerunWorkflowRun::new(
        rerun_request(&h, open, RerunKey::Unkeyed),
        rerun_definition(),
    )
    .expect("a rerun");
    let refusal = dispatch(
        &on,
        open_op,
        CallMode::FIRST_FROM_APP,
        &FaultSeam::Production,
    )
    .await
    .expect_err("the source has not ended");
    assert_eq!(refusal.code(), RefusalCode::RerunRefusedSourceNotEnded);
    assert_eq!(refusal.subject.call, CallName::Rerun);
    let missing =
        perennial_core_store::history::identity::uuid7::mint_workflow_id().expect("an id");
    let missing_op = RerunWorkflowRun::new(
        rerun_request(&h, missing, RerunKey::Unkeyed),
        rerun_definition(),
    )
    .expect("a rerun");
    let refusal = dispatch(
        &on,
        missing_op,
        CallMode::FIRST_FROM_APP,
        &FaultSeam::Production,
    )
    .await
    .expect_err("no such run");
    assert!(
        matches!(
            refusal.code(),
            RefusalCode::RunNotFound | RefusalCode::RunNotFoundMayStillCommit
        ),
        "{refusal:?}"
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_rerun_with_a_bad_reason_is_refused_before_dispatch() {
    let h = harness().await;
    let mut request = rerun_request(&h, Uuid::from_u128(1), RerunKey::Unkeyed);
    request.operator_reason = String::new();
    let refusal = RerunWorkflowRun::new(request, rerun_definition()).expect_err("an empty reason");
    assert_eq!(refusal.code(), RefusalCode::TextSizeOutOfRange);
    assert_eq!(refusal.subject.call, CallName::Rerun);
    h.teardown().await;
}

/// The definition of the workflow that the rerun tests rerun.
fn rerun_definition() -> perennial_core_store::broker::outbox::WorkflowDefinition {
    perennial_core_store::broker::outbox::WorkflowDefinition {
        workflow_name: "wf.rerun".to_owned(),
        version: 1,
        form: WorkflowForm::Graph,
    }
}

#[tokio::test]
async fn the_definition_of_a_rerun_source_is_its_workflow_version_and_form() {
    let h = harness().await;
    let on = connected(&h).await;
    let source = failed_run(&h).await;
    let pools = on.open_pools().expect("the pools are open");
    let definition =
        perennial_core_operations::operations::wire::families::sends::resolve::workflow_definition(
            pools.main(),
            on.statement_log(),
            CallName::Rerun,
            rerun_request(&h, source, RerunKey::Unkeyed).source,
        )
        .await
        .expect("the source is read");
    assert_eq!(
        definition.workflow_name,
        crate::durable::operation_tests::sends_workflow_start_fixture::DURABLE
    );
    assert_eq!(definition.version, 1);
    assert_eq!(definition.form, WorkflowForm::DurableFunction);
}
