//! Tests of the refusal types: the catalogs against the v9 lists, the code
//! and the retry condition of every class, the bounded texts, the ids, the
//! fields and the defects.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::any::Any;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use super::*;
use crate::catalog::{
    CodeEnum, DeployCode, InvalidCallCode, RetryCondition, RunEndKind, TaskRunStateCode,
    TransientCode,
};
use crate::check_words::problem_code::CheckProblemCode;
use crate::core::call_name::CallName;
use crate::core::call_site::{LostCallRecord, LostCallText};
use crate::core::client_family::ClientFamily;
use crate::core::id_texts::FeedPositionText;
use crate::core::task::{SendOnce, SendOnceError};
use crate::operations::commands::types::OperatorReason;
use crate::refusal::expected_lists::{
    EXPECTED_CALL_NAMES, EXPECTED_CHECK_PROBLEM_CODES, EXPECTED_DEPLOY_CODES,
    EXPECTED_DOMAIN_CLASSES, EXPECTED_INVALID_CALL_CODES, EXPECTED_REFUSAL_CODES,
    EXPECTED_RETRY_CONDITIONS, EXPECTED_TRANSIENT_CODES,
};
use crate::refusal::AbortNotConfirmed;
use crate::refusal::WhyUnknown;

fn task_run() -> RunId {
    RunId::Task(TaskRunId::new(Uuid::nil()))
}

fn workflow_run() -> WorkflowRunId {
    WorkflowRunId::new(Uuid::nil())
}

fn name(text: &str) -> RegisteredName {
    RegisteredName::new(text.to_owned()).expect("a short name is a registered name")
}

fn named_target() -> NamedTarget {
    NamedTarget {
        kind: NameKind::Task,
        name: name("billing.send"),
    }
}

fn at() -> DateTime<Utc> {
    DateTime::<Utc>::UNIX_EPOCH
}

fn lost_record() -> LostCallRecord {
    LostCallRecord::new(
        CallName::Send,
        BoundedRunIds::new(vec![task_run()]).expect("one id"),
        LostCallText::new("text".to_owned()).expect("a short text"),
        crate::core::call_site::LostCallKeying::Unkeyed,
    )
}

fn wire_values<E: CodeEnum>() -> Vec<&'static str> {
    E::VARIANTS.iter().map(CodeEnum::wire_value).collect()
}

pub(crate) type ClassSample = (&'static str, RefusalKind);

/// Domain and recovery classes 1 to 14 of v9, with their codes.
fn domain_classes_1() -> Vec<ClassSample> {
    vec![
        (
            "KEY_CONFLICT",
            RefusalKind::KeyConflict {
                existing: task_run(),
            },
        ),
        (
            "RUN_LIMIT_FULL",
            RefusalKind::RunLimitFull {
                limit: name("limit"),
                max_open: 3,
            },
        ),
        (
            "RUN_OF_ANOTHER_DEFINITION",
            RefusalKind::RunOfAnotherDefinition {
                found: named_target(),
            },
        ),
        (
            "TASK_RUN_IS_STEP_OF_WORKFLOW_RUN",
            RefusalKind::TaskRunIsStepOfWorkflowRun {
                workflow_run: workflow_run(),
            },
        ),
        (
            "SIGNAL_DEDUP_KEY_CONFLICT",
            RefusalKind::SignalDedupKeyConflict {
                first_sent_at: at(),
            },
        ),
        ("SCHEDULE_NAME_TAKEN", RefusalKind::ScheduleNameTaken),
        ("RUN_NOT_FOUND", RefusalKind::RunNotFound),
        (
            "RUN_DROPPED_BY_RETENTION",
            RefusalKind::RunDroppedByRetention,
        ),
        (
            "RUN_DROPPED_OUTSIDE_RETENTION",
            RefusalKind::RunDroppedOutsideRetention,
        ),
        (
            "RUN_ALREADY_ENDED",
            RefusalKind::RunAlreadyEnded {
                end: RunEndKind::Failed,
                ended_at: at(),
            },
        ),
        (
            "SIGNAL_REFUSED_WORKFLOW_RUN_ENDING",
            RefusalKind::SignalRefusedWorkflowRunEnding,
        ),
        ("ATTEMPT_LOST_CLAIM", RefusalKind::AttemptLostClaim),
        ("OUTPUT_AFTER_LIMIT", RefusalKind::OutputAfterLimit),
        (
            "INLINE_STEP_HAS_NO_OUTPUT",
            RefusalKind::InlineStepHasNoOutput,
        ),
    ]
}

/// Domain and recovery classes 15 to 28 of v9, with their codes.
fn domain_classes_2() -> Vec<ClassSample> {
    vec![
        (
            "SIGNAL_ALREADY_REPLIED",
            RefusalKind::SignalAlreadyReplied { replied_at: at() },
        ),
        ("SCHEDULE_WAS_REMOVED", RefusalKind::ScheduleWasRemoved),
        (
            "REPEAT_REFUSED_FIRST_CALL_NOT_COMMITTED",
            RefusalKind::RepeatRefusedFirstCallNotCommitted,
        ),
        (
            "RUN_NOT_FOUND_MAY_STILL_COMMIT",
            RefusalKind::RunNotFoundMayStillCommit,
        ),
        (
            "COMMAND_NOT_ALLOWED_IN_STATE",
            RefusalKind::CommandNotAllowedInState {
                state: RunStateCode::Task(TaskRunStateCode::Running),
            },
        ),
        (
            "CANCEL_REFUSED_TASK_RUNNING",
            RefusalKind::CancelRefusedTaskRunning,
        ),
        (
            "SIGNAL_BUFFER_FULL",
            RefusalKind::SignalBufferFull { buffer_limit: 3 },
        ),
        (
            "APPLY_REFUSED",
            RefusalKind::ApplyRefused {
                cause: ApplyRefusedCause::Deploy(DeployCode::TaskNotRegistered),
            },
        ),
        (
            "ITEM_LIMIT_REACHED",
            RefusalKind::ItemLimitReached { items: 3 },
        ),
        (
            "RERUN_SOURCE_IS_CHILD",
            RefusalKind::RerunSourceIsChild {
                root: workflow_run(),
            },
        ),
        ("TOKEN_OF_ANOTHER_RUN", RefusalKind::TokenOfAnotherRun),
        (
            "WAIT_TARGET_RUNS_INSIDE_WAKE_UP",
            RefusalKind::WaitTargetRunsInsideWakeUp,
        ),
        ("COMMAND_ON_OWN_RUN", RefusalKind::CommandOnOwnRun),
        (
            "NEW_SEGMENT_WITH_OPEN_STEPS",
            RefusalKind::NewSegmentWithOpenSteps { open_steps: 3 },
        ),
    ]
}

/// Domain and recovery classes 29 to 42 of v9, with their codes.
fn domain_classes_3() -> Vec<ClassSample> {
    vec![
        (
            "VERSION_MOVE_CHANGES_RUN_LIMIT",
            RefusalKind::VersionMoveChangesRunLimit,
        ),
        (
            "VERSION_MOVE_DROPS_BUFFERED_SIGNAL",
            RefusalKind::VersionMoveDropsBufferedSignal {
                signal: name("signal"),
            },
        ),
        (
            "FIRE_TIME_TAKEN_BY_ANOTHER_RUN",
            RefusalKind::FireTimeTakenByAnotherRun { run: task_run() },
        ),
        (
            "FEED_POSITION_AHEAD_OF_READER",
            RefusalKind::FeedPositionAheadOfReader,
        ),
        ("SCHEDULE_OWNED_BY_CODE", RefusalKind::ScheduleOwnedByCode),
        (
            "BATCH_ITEM_REFUSED",
            RefusalKind::BatchItemRefused {
                item: BatchIndex::new(0).unwrap(),
                cause: BatchItemCause::InvalidCall {
                    code: InvalidCallCode::InputRefused,
                    field: CallField::Key,
                },
            },
        ),
        (
            "BATCH_ITEM_KEY_CONFLICT",
            RefusalKind::BatchItemKeyConflict {
                item: BatchIndex::new(0).unwrap(),
                existing: task_run(),
            },
        ),
        (
            "BATCH_ITEM_RUN_LIMIT_FULL",
            RefusalKind::BatchItemRunLimitFull {
                item: BatchIndex::new(1).unwrap(),
                limit: name("limit"),
            },
        ),
        ("NOT_QUARANTINED", RefusalKind::NotQuarantined),
        (
            "QUARANTINE_NOT_CURRENT",
            RefusalKind::QuarantineNotCurrent {
                current: CurrentQuarantine::NoQuarantine,
            },
        ),
        (
            "RERUN_REFUSED_SOURCE_COMPLETED",
            RefusalKind::RerunRefusedSourceCompleted,
        ),
        ("STEP_NOT_IN_GRAPH", RefusalKind::StepNotInGraph),
        (
            "FEED_GAP",
            RefusalKind::FeedGap {
                lowest_position: FeedPositionText::end_of_group(1),
            },
        ),
        ("ID_RANGE_CLOSED", RefusalKind::IdRangeClosed),
    ]
}

/// The classes of a worker, of a kept key, of a rerun source and of a run that is not
/// built or recorded yet, with their codes.
fn domain_classes_4() -> Vec<ClassSample> {
    vec![
        ("WORKER_NOT_FOUND", RefusalKind::WorkerNotFound),
        (
            "WORKER_ALREADY_DECLARED_DEAD",
            RefusalKind::WorkerAlreadyDeclaredDead { dead_at: at() },
        ),
        ("VALUE_ERASED", RefusalKind::ValueErased),
        (
            "RERUN_REFUSED_SOURCE_NOT_ENDED",
            RefusalKind::RerunRefusedSourceNotEnded,
        ),
        (
            "KEY_RUN_ENDING",
            RefusalKind::KeyRunEnding {
                run: workflow_run(),
            },
        ),
        (
            "KEY_RUN_ENDED_INSIDE_WINDOW",
            RefusalKind::KeyRunEndedInsideWindow {
                ended_run: workflow_run(),
                window_ends_at: at(),
            },
        ),
        (
            "KEY_RUN_ENDED_KEY_KEPT_FOREVER",
            RefusalKind::KeyRunEndedKeyKeptForever {
                ended_run: workflow_run(),
            },
        ),
        ("STEP_NOT_RECORDED_YET", RefusalKind::StepNotRecordedYet),
        ("GRAPH_NOT_BUILT_YET", RefusalKind::GraphNotBuiltYet),
        (
            "FEED_READER_NOT_REGISTERED",
            RefusalKind::FeedReaderNotRegistered,
        ),
        (
            "CHILD_STEP_KEPT_RUNNING",
            RefusalKind::ChildStepKeptRunning {
                child: workflow_run(),
                parent_ended_at: at(),
            },
        ),
    ]
}

/// The classes of a lost reply, of the caller's transaction and of a reused
/// command id, with their codes.
fn domain_classes_5() -> Vec<ClassSample> {
    vec![
        (
            "OUTCOME_UNKNOWN",
            RefusalKind::OutcomeUnknown {
                why: WhyUnknown::ReplyLost,
                lost_call: lost_record(),
            },
        ),
        (
            "OUTCOME_UNKNOWN_CALL_AGAIN",
            RefusalKind::OutcomeUnknownCallAgain,
        ),
        (
            "OUTCOME_UNKNOWN_READS_THE_STATE",
            RefusalKind::OutcomeUnknownReadsTheState,
        ),
        (
            "OUTCOME_UNKNOWABLE",
            RefusalKind::OutcomeUnknowable {
                run_ids: RunsToReconcile::Runs(NonEmptyRunIds::new(vec![task_run()]).unwrap()),
            },
        ),
        (
            "CALLER_TRANSACTION_FAILED",
            RefusalKind::CallerTransactionFailed {
                cause: CallerStatementCause::Transient(TransientCode::DatabaseTransactionConflict),
            },
        ),
        ("COMMAND_ID_REUSED", RefusalKind::CommandIdReused),
    ]
}

/// One value of each of the domain and recovery classes, with its v9 code.
pub(crate) fn one_of_each_domain_class() -> Vec<ClassSample> {
    [
        domain_classes_1(),
        domain_classes_2(),
        domain_classes_3(),
        domain_classes_4(),
        domain_classes_5(),
    ]
    .concat()
}

#[test]
fn the_flat_refusal_catalog_equals_the_expected_list_member_by_member_and_in_order() {
    assert_eq!(
        wire_values::<RefusalCode>(),
        EXPECTED_REFUSAL_CODES.to_vec()
    );
}

#[test]
fn the_three_group_catalogs_map_into_the_flat_catalog_with_their_own_text() {
    fn mapped_texts<C: Copy>(
        all: &[C],
        own: fn(C) -> &'static str,
        flat: fn(C) -> RefusalCode,
    ) -> Vec<(&'static str, &'static str)> {
        all.iter()
            .map(|code| (own(*code), flat(*code).wire_value()))
            .collect()
    }
    let transient = mapped_texts(
        &TransientCode::ALL,
        TransientCode::as_str,
        RefusalCode::from,
    );
    let deploy = mapped_texts(&DeployCode::ALL, DeployCode::as_str, RefusalCode::from);
    let invalid = mapped_texts(
        &InvalidCallCode::ALL,
        InvalidCallCode::as_str,
        RefusalCode::from,
    );
    for (group, mut expected) in [
        (&transient, EXPECTED_TRANSIENT_CODES.to_vec()),
        (&deploy, EXPECTED_DEPLOY_CODES.to_vec()),
        (&invalid, EXPECTED_INVALID_CALL_CODES.to_vec()),
    ] {
        for (own, flat) in group {
            assert_eq!(own, flat);
        }
        let mut texts: Vec<&str> = group.iter().map(|(own, _)| *own).collect();
        texts.sort_unstable();
        expected.sort_unstable();
        assert_eq!(texts, expected);
    }
}

#[test]
fn the_check_problem_catalog_equals_the_expected_list_member_by_member_and_in_order() {
    assert_eq!(
        wire_values::<CheckProblemCode>(),
        EXPECTED_CHECK_PROBLEM_CODES.to_vec()
    );
}

#[test]
fn the_call_name_catalog_equals_the_expected_list_member_by_member_and_in_order() {
    assert_eq!(wire_values::<CallName>(), EXPECTED_CALL_NAMES.to_vec());
    assert_eq!(CallName::ALL.len(), EXPECTED_CALL_NAMES.len());
}

#[test]
fn the_retry_condition_catalog_equals_the_expected_list_member_by_member_and_in_order() {
    let texts: Vec<&str> = RetryCondition::ALL
        .iter()
        .map(|condition| condition.as_str())
        .collect();
    assert_eq!(texts, EXPECTED_RETRY_CONDITIONS.to_vec());
}

#[test]
fn every_database_and_call_class_has_its_code_and_the_retry_condition_of_its_group() {
    for code in TransientCode::ALL {
        let kind = RefusalKind::Transient(code);
        assert_eq!(kind.code().wire_value(), code.as_str());
        assert_eq!(kind.retry(), RetryCondition::Later);
    }
    for code in DeployCode::ALL {
        let kind = RefusalKind::Deploy(code);
        assert_eq!(kind.code().wire_value(), code.as_str());
        assert_eq!(kind.retry(), RetryCondition::AfterDeploymentChange);
    }
    for code in InvalidCallCode::ALL {
        let kind = RefusalKind::InvalidCall {
            code,
            field: CallField::Key,
        };
        assert_eq!(kind.code().wire_value(), code.as_str());
        assert_eq!(kind.retry(), RetryCondition::AfterCallChange);
    }
}

#[test]
fn every_domain_class_has_the_code_and_the_retry_condition_of_its_expected_row() {
    let classes = one_of_each_domain_class();
    assert_eq!(classes.len(), EXPECTED_DOMAIN_CLASSES.len());
    for ((code, kind), (expected_code, expected_retry)) in
        classes.iter().zip(EXPECTED_DOMAIN_CLASSES.iter().copied())
    {
        assert_eq!(code, &expected_code);
        assert_eq!(kind.code().wire_value(), expected_code, "{kind:?}");
        assert_eq!(kind.retry().as_str(), expected_retry, "{kind:?}");
    }
}

#[test]
fn the_classes_are_the_three_groups_and_the_domain_classes() {
    let domain_codes: Vec<&str> = one_of_each_domain_class()
        .iter()
        .map(|(_, kind)| kind.code().wire_value())
        .collect();
    let mut every_code: Vec<&str> = Vec::new();
    every_code.extend(
        TransientCode::ALL
            .iter()
            .map(|code| RefusalCode::from(*code).wire_value()),
    );
    every_code.extend(
        DeployCode::ALL
            .iter()
            .map(|code| RefusalCode::from(*code).wire_value()),
    );
    every_code.extend(
        InvalidCallCode::ALL
            .iter()
            .map(|code| RefusalCode::from(*code).wire_value()),
    );
    every_code.extend(domain_codes);
    every_code.push(
        CallerStatementCause::TransactionAlreadyAborted
            .code()
            .wire_value(),
    );
    let mut expected = EXPECTED_REFUSAL_CODES.to_vec();
    every_code.sort_unstable();
    expected.sort_unstable();
    assert_eq!(every_code, expected);
}

#[test]
fn a_refusal_reads_its_code_and_its_retry_from_its_class() {
    let refusal = Refusal::new(
        RefusalKind::RunNotFound,
        RefusalSubject {
            call: CallName::State,
            target: SubjectTarget::Run(task_run()),
        },
        RefusalDetail::new("no run"),
    );
    assert_eq!(refusal.code(), RefusalCode::RunNotFound);
    assert_eq!(refusal.retry(), RetryCondition::Never);
}

#[test]
fn a_detail_within_its_bound_stays_as_it_is() {
    let exact = "a".repeat(REFUSAL_DETAIL_MAXIMUM_BYTES);
    assert_eq!(RefusalDetail::new(&exact).as_str(), exact);
    assert_eq!(RefusalDetail::new("short").as_str(), "short");
}

#[test]
fn a_detail_above_its_bound_is_cut_and_ends_with_the_truncation_mark() {
    let long = "b".repeat(REFUSAL_DETAIL_MAXIMUM_BYTES + 1);
    let detail = RefusalDetail::new(&long);
    assert_eq!(detail.as_str().len(), REFUSAL_DETAIL_MAXIMUM_BYTES);
    assert!(detail.as_str().ends_with(TRUNCATION_MARK));
}

#[test]
fn a_detail_is_cut_on_a_character_boundary() {
    let long = "\u{e9}".repeat(REFUSAL_DETAIL_MAXIMUM_BYTES);
    let detail = RefusalDetail::new(&long);
    assert!(detail.as_str().len() <= REFUSAL_DETAIL_MAXIMUM_BYTES);
    assert!(detail.as_str().ends_with(TRUNCATION_MARK));
    assert!(detail.as_str().is_char_boundary(detail.as_str().len()));
}

#[test]
fn a_host_text_above_its_bound_is_cut_to_the_bound() {
    let long = "c".repeat(HOST_TEXT_MAXIMUM_BYTES + 10);
    assert_eq!(
        BoundedText::new(&long).as_str().len(),
        HOST_TEXT_MAXIMUM_BYTES
    );
    assert_eq!(BoundedText::new("short").as_str(), "short");
}

#[test]
fn a_list_of_run_ids_keeps_its_bounds() {
    let ids = |count: usize| vec![task_run(); count];
    assert!(BoundedRunIds::new(ids(0)).is_ok());
    assert!(BoundedRunIds::new(ids(1_000)).is_ok());
    assert_eq!(
        BoundedRunIds::new(ids(1_001)),
        Err(RunIdListRefused::AboveMaximum { given: 1_001 })
    );
    assert_eq!(NonEmptyRunIds::new(ids(0)), Err(RunIdListRefused::Empty));
    assert!(NonEmptyRunIds::new(ids(1)).is_ok());
    assert_eq!(
        NonEmptyRunIds::new(ids(1_001)),
        Err(RunIdListRefused::AboveMaximum { given: 1_001 })
    );
}

#[test]
fn a_batch_index_is_below_the_batch_maximum() {
    assert_eq!(BatchIndex::new(0).map(BatchIndex::get), Ok(0));
    assert_eq!(BatchIndex::new(999).map(BatchIndex::get), Ok(999));
    assert_eq!(
        BatchIndex::new(1_000),
        Err(BatchIndexRefused { given: 1_000 })
    );
    assert_eq!(
        BatchIndex::new(usize::MAX),
        Err(BatchIndexRefused { given: usize::MAX })
    );
}

#[test]
fn a_key_text_is_one_to_255_bytes() {
    assert_eq!(KeyText::new(String::new()), Err(KeyTextRefused::Empty));
    assert!(KeyText::new("k".repeat(255)).is_ok());
    assert_eq!(
        KeyText::new("k".repeat(256)),
        Err(KeyTextRefused::AboveMaximum { given: 256 })
    );
}

/// A name, a key and a reason refuse a NUL character with its own code, and
/// the length keeps the code of each.
#[test]
fn a_nul_character_has_its_own_code_apart_from_the_length() {
    let nul = TextHasNul { offset: 1 };
    let key = KeyText::new("a\0b".to_owned()).expect_err("a key");
    assert_eq!(key, KeyTextRefused::HasNul(nul));
    assert_eq!(key.invalid_call(), InvalidCallCode::TextHasNul);
    assert_eq!(
        KeyTextRefused::Empty.invalid_call(),
        InvalidCallCode::TextSizeOutOfRange
    );
    let name = RegisteredName::new("a\0b".to_owned()).expect_err("a name");
    assert_eq!(name, RegisteredNameRefused::HasNul(nul));
    assert_eq!(name.invalid_call(), InvalidCallCode::TextHasNul);
    assert_eq!(
        RegisteredNameRefused::Empty.invalid_call(),
        InvalidCallCode::NameInvalid
    );
    let reason = OperatorReason::new("a\0b".to_owned()).expect_err("a reason");
    assert_eq!(
        reason.invalid_call(),
        (InvalidCallCode::TextHasNul, CallField::Reason)
    );
    assert_eq!(
        SendOnce::forever("a\0b"),
        Err(SendOnceError::KeyHasNul(nul))
    );
}

#[test]
fn a_registered_name_is_one_to_255_bytes() {
    assert_eq!(
        RegisteredName::new(String::new()),
        Err(RegisteredNameRefused::Empty)
    );
    assert!(RegisteredName::new("n".repeat(255)).is_ok());
    assert_eq!(
        RegisteredName::new("n".repeat(256)),
        Err(RegisteredNameRefused::AboveMaximum { given: 256 })
    );
}

#[test]
fn a_call_field_has_its_snake_text_for_python_and_rust_and_its_camel_text_for_typescript() {
    assert_eq!(CallField::MaxWait.text(ClientFamily::Python), "max_wait");
    assert_eq!(CallField::MaxWait.text(ClientFamily::Rust), "max_wait");
    assert_eq!(CallField::MaxWait.text(ClientFamily::TypeScript), "maxWait");
    assert_eq!(CallField::KeyKeep.text(ClientFamily::Python), "key.keep");
    assert_eq!(
        CallField::KeyKeep.text(ClientFamily::TypeScript),
        "key.keep"
    );
    assert_eq!(
        CallField::WakeUpCrashLimit.text(ClientFamily::TypeScript),
        "wakeUpCrashLimit"
    );
    assert_eq!(CallField::Key.text(ClientFamily::TypeScript), "key");
}

#[test]
fn no_two_call_fields_share_a_text() {
    let mut seen = std::collections::HashSet::new();
    for field in CallField::ALL {
        assert!(seen.insert(field.snake_text()), "{field:?}");
    }
}

fn one_of_each_cause() -> Vec<DefectCause> {
    vec![
        DefectCause::AppCallInsideWorkerChildProcess,
        DefectCause::BlockingClientOnEventLoop,
        DefectCause::ClientCallInsideHostCallback,
        DefectCause::ClientUsedAfterClose,
        DefectCause::ClientClosedDuringCall,
        DefectCause::UnrecognizedSqlState {
            sqlstate: UnclassifiedSqlState::CodeMalformed,
        },
        DefectCause::StoredValueCorrupt {
            what: StoredWhat::RowShape,
        },
        DefectCause::ContractBroken {
            what: ContractDefect::ClaimContract,
        },
        DefectCause::RefusalOutsideCallContract {
            code: RefusalCode::RunNotFound,
        },
        DefectCause::CallShapeRefused {
            path: WirePath::new("args.items[0]"),
        },
        DefectCause::ProcessForkedAfterRuntimeStart,
        DefectCause::ProcessRuntimeStartRefused,
        DefectCause::LostReplyNotArmable,
        DefectCause::NoticeHandlerWithoutWorker,
        DefectCause::NoticeHandlerAfterServeStarted,
        DefectCause::NoticeHandlerLimitReached,
        DefectCause::DurableContextCallWhileAnotherRuns,
        DefectCause::SuspendTokenWithoutSuspend,
        DefectCause::AttemptPublishInInlineStep,
        DefectCause::NodeValueUsedOutsideInput,
        DefectCause::DeclaredErrorNotInUnion,
        DefectCause::HostCallbackTimedOut,
        DefectCause::TestRuntimeRecoveryFailed,
        DefectCause::CorePanicked {
            message: BoundedText::new("boom"),
        },
        DefectCause::CallerTransactionNotAborted {
            cause: AbortNotConfirmed::StatementSucceeded,
        },
        DefectCause::WorkerStartRefused {
            refusal: BoundedText::new("the profile is not given"),
        },
        DefectCause::CallerDriverFailed {
            message: BoundedText::new("cannot encode a set"),
        },
        DefectCause::TestRuntimeStepFailed {
            message: BoundedText::new("the begun task `pay` has no body"),
        },
    ]
}

#[test]
fn every_defect_cause_has_its_own_member_in_the_cause_catalog() {
    let causes = one_of_each_cause();
    assert_eq!(causes.len(), DefectCauseCode::VARIANTS.len());
    let codes: Vec<DefectCauseCode> = causes.iter().map(DefectCause::code).collect();
    assert_eq!(codes, DefectCauseCode::VARIANTS.to_vec());
    for cause in &causes {
        assert!(!cause.text().is_empty(), "{cause:?}");
    }
}

#[test]
fn a_defect_names_its_subject_and_its_cause_in_text() {
    let defect = PerennialDefect {
        subject: DefectSubject::Call(CallName::SignalOrStart),
        cause: DefectCause::ClientUsedAfterClose,
    };
    assert_eq!(defect.subject.text(), "SIGNAL_OR_START");
    assert_eq!(
        defect.to_string(),
        "perennial defect at SIGNAL_OR_START: the client was used after it was closed"
    );
    assert_eq!(
        DefectSubject::Component(CoreComponent::ChildHost).text(),
        "child host"
    );
    assert_eq!(DefectSubject::Definition(name("wf.main")).text(), "wf.main");
}

fn subject() -> DefectSubject {
    DefectSubject::Component(CoreComponent::Dispatch)
}

fn payload<T: Any + Send>(value: T) -> Box<dyn Any + Send> {
    Box::new(value)
}

#[test]
fn a_perennial_defect_payload_comes_back_as_it_is() {
    let raised = PerennialDefect {
        subject: DefectSubject::Call(CallName::Send),
        cause: DefectCause::ClientUsedAfterClose,
    };
    let back = defect_of_panic(payload(raised.clone()), subject());
    assert_eq!(back, raised);
}

#[test]
fn a_text_payload_becomes_a_core_panicked_defect_with_its_text() {
    for given in [payload("boom"), payload("boom".to_owned())] {
        let defect = defect_of_panic(given, subject());
        assert_eq!(defect.subject, subject());
        assert_eq!(
            defect.cause,
            DefectCause::CorePanicked {
                message: BoundedText::new("boom")
            }
        );
    }
}

#[test]
fn a_payload_that_is_not_text_becomes_a_core_panicked_defect_with_a_fixed_text() {
    let defect = defect_of_panic(payload(7_u32), subject());
    assert_eq!(
        defect.cause,
        DefectCause::CorePanicked {
            message: BoundedText::new("the panic payload is not text")
        }
    );
}

#[test]
fn a_panic_text_above_the_host_bound_is_cut() {
    let long = "d".repeat(HOST_TEXT_MAXIMUM_BYTES + 5);
    let defect = defect_of_panic(payload(long), subject());
    let DefectCause::CorePanicked { message } = defect.cause else {
        panic!("the cause is a core panic");
    };
    assert_eq!(message.as_str().len(), HOST_TEXT_MAXIMUM_BYTES);
}

#[test]
fn raising_a_defect_panics_with_the_defect_as_the_payload() {
    let raised = PerennialDefect {
        subject: DefectSubject::Call(CallName::Wait),
        cause: DefectCause::BlockingClientOnEventLoop,
    };
    let caught =
        std::panic::catch_unwind(|| raised.clone().raise()).expect_err("raise never returns");
    assert_eq!(defect_of_panic(caught, subject()), raised);
}

#[test]
fn each_cause_of_a_failed_caller_transaction_has_its_own_code() {
    for code in TransientCode::ALL {
        let cause = CallerStatementCause::Transient(code);
        assert_eq!(cause.code().wire_value(), code.as_str());
    }
    for code in DeployCode::ALL {
        let cause = CallerStatementCause::Deploy(code);
        assert_eq!(cause.code().wire_value(), code.as_str());
    }
    assert_eq!(
        CallerStatementCause::TransactionAlreadyAborted
            .code()
            .wire_value(),
        "TRANSACTION_ALREADY_ABORTED"
    );
}

#[test]
fn an_outcome_unknown_retries_by_the_keying_of_its_lost_call() {
    use crate::core::call_site::LostCallKeying;
    let record = |keying| {
        LostCallRecord::new(
            CallName::Send,
            BoundedRunIds::new(vec![task_run()]).expect("one id"),
            LostCallText::new("text".to_owned()).expect("a short text"),
            keying,
        )
    };
    let kind = |keying| RefusalKind::OutcomeUnknown {
        why: WhyUnknown::ReplyLost,
        lost_call: record(keying),
    };
    assert_eq!(
        kind(LostCallKeying::Keyed).retry(),
        RetryCondition::SameCallAgain
    );
    assert_eq!(
        kind(LostCallKeying::Unkeyed).retry(),
        RetryCondition::OnlyAsRepeat
    );
}
