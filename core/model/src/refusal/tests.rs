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

use crate::model_test_support::refusal_classes::{name, one_of_each_domain_class, task_run};
use std::any::Any;

use super::*;
use crate::catalog::{CodeEnum, DeployCode, InvalidCallCode, RetryCondition, TransientCode};
use crate::check_words::problem_code::CheckProblemCode;
use crate::core::call_name::CallName;
use crate::core::call_site::{LostCallRecord, LostCallText};
use crate::core::client_family::ClientFamily;

use crate::refusal::expected_lists::{
    EXPECTED_CALL_NAMES, EXPECTED_CHECK_PROBLEM_CODES, EXPECTED_DEPLOY_CODES,
    EXPECTED_DOMAIN_CLASSES, EXPECTED_INVALID_CALL_CODES, EXPECTED_REFUSAL_CODES,
    EXPECTED_RETRY_CONDITIONS, EXPECTED_TRANSIENT_CODES,
};
use crate::refusal::AbortNotConfirmed;
use crate::refusal::WhyUnknown;

fn wire_values<E: CodeEnum>() -> Vec<&'static str> {
    E::VARIANTS.iter().map(CodeEnum::wire_value).collect()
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
    every_code.extend(
        CAUSES_OF_THE_CALLER_TRANSACTION_ALONE.map(|(cause, _text)| cause.code().wire_value()),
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
fn the_parts_of_a_detail_within_its_bound_are_joined_in_their_order() {
    let detail = RefusalDetail::of_parts(&["SQLSTATE ", "XX000", ": ", "the text"]);
    assert_eq!(detail.as_str(), "SQLSTATE XX000: the text");
    assert_eq!(RefusalDetail::of_parts(&[]).as_str(), "");
}

/// The cut falls in the second part, inside a two-byte character. The third part
/// would fit in the byte that the boundary leaves, and it is not kept.
#[test]
fn the_parts_of_a_detail_above_its_bound_are_cut_once_on_a_character_boundary() {
    let room = REFUSAL_DETAIL_MAXIMUM_BYTES - TRUNCATION_MARK.len();
    let first = "a".repeat(room - 1);
    let long = "x".repeat(REFUSAL_DETAIL_MAXIMUM_BYTES);
    let detail = RefusalDetail::of_parts(&[&first, "\u{e9}\u{e9}", "y", &long]);
    assert_eq!(detail.as_str(), format!("{first}{TRUNCATION_MARK}"));
}

#[test]
fn a_detail_of_parts_is_the_detail_of_their_joined_text() {
    let head = "h".repeat(REFUSAL_DETAIL_MAXIMUM_BYTES / 2);
    let tail = "\u{e9}".repeat(REFUSAL_DETAIL_MAXIMUM_BYTES);
    for tail in [&tail[..0], &tail[..10], &tail[..]] {
        let joined = format!("{head}{tail}");
        assert_eq!(
            RefusalDetail::of_parts(&[&head, tail]),
            RefusalDetail::new(&joined),
            "{} bytes",
            joined.len()
        );
    }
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

/// The causes that are neither a transient code nor a deployment code.
const CAUSES_OF_THE_CALLER_TRANSACTION_ALONE: [(CallerStatementCause, &str); 3] = [
    (
        CallerStatementCause::TransactionAlreadyAborted,
        "TRANSACTION_ALREADY_ABORTED",
    ),
    (
        CallerStatementCause::SqlstateNotClassified,
        "SQLSTATE_NOT_CLASSIFIED",
    ),
    (
        CallerStatementCause::CallerDriverFailed,
        "CALLER_DRIVER_FAILED",
    ),
];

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
    for (cause, text) in CAUSES_OF_THE_CALLER_TRANSACTION_ALONE {
        assert_eq!(cause.code().wire_value(), text);
    }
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
