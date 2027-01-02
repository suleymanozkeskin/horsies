//! The conversion of each error of the family into its failure.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use crate::operations::reads::context::{read_failure, read_site};
use crate::operations::reads::convert::{
    codec_failure, page_failure, plain_of, plain_of_published, task_absent_failure,
    workflow_absent_failure,
};
use crate::operations::reads::target::{ExpectedDefinition, ExpectedForm, ExpectedWorkflow};
use crate::operations::CallName;
use perennial_core_model::catalog::{DeployCode, InvalidCallCode};
use perennial_core_model::core::id_texts::{TextFormError, TextFormKind};
use perennial_core_model::core::value_codec::{CodecRole, CodecRoot, ValueCodecError, ValueErased};
use perennial_core_model::refusal::{
    CallField, ContractDefect, DefectCause, Failure, NameKind, RefusalKind, RegisteredName,
};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::history_reads::TaskReadError;
use perennial_core_store::broker::output_chunks::OutputChunkError;
use perennial_core_store::broker::published_values::{PublishedValueData, PublishedValueError};
use perennial_core_store::broker::task_waits::TaskWaitError;
use perennial_core_store::broker::workflow_reads::{WorkflowAbsenceReason, WorkflowReadError};
use perennial_core_store::broker::workflow_waits::{ChangeWaitError, WorkflowWaitError};
use perennial_core_store::history::reads::{DecodedValue, PageRequestError, TaskAbsenceReason};
use perennial_core_store::workflow_engine::hooks::read::EndHooksReadError;
use perennial_core_store::workflow_engine::signals::ReplyWaitError;

fn refused_kind(failure: Failure) -> RefusalKind {
    match failure {
        Failure::Refused { kind, .. } => kind,
        Failure::Defect(defect) => panic!("a refusal was expected, got the defect {defect:?}"),
    }
}

fn defect_cause(failure: Failure) -> DefectCause {
    match failure {
        Failure::Defect(defect) => defect.cause,
        Failure::Refused { kind, .. } => panic!("a defect was expected, got {kind:?}"),
    }
}

fn erased() -> ValueErased {
    ValueErased {
        role: CodecRole::Input,
        root: CodecRoot::task_run(Uuid::nil()),
    }
}

fn invalid(code: InvalidCallCode, field: CallField) -> RefusalKind {
    RefusalKind::InvalidCall { code, field }
}

#[test]
fn each_absence_of_a_task_run_is_its_own_refusal() {
    let id = "run";
    assert_eq!(
        refused_kind(task_absent_failure(TaskAbsenceReason::RunNotFound, id)),
        RefusalKind::RunNotFound
    );
    assert_eq!(
        refused_kind(task_absent_failure(
            TaskAbsenceReason::RunDroppedByRetention,
            id
        )),
        RefusalKind::RunDroppedByRetention
    );
    assert_eq!(
        refused_kind(task_absent_failure(
            TaskAbsenceReason::RunDroppedOutsideRetention,
            id
        )),
        RefusalKind::RunDroppedOutsideRetention
    );
    assert_eq!(
        refused_kind(task_absent_failure(
            TaskAbsenceReason::RunNotFoundMayStillCommit,
            id
        )),
        RefusalKind::RunNotFoundMayStillCommit
    );
}

#[test]
fn each_absence_of_a_workflow_run_is_its_own_refusal() {
    let id = "run";
    assert_eq!(
        refused_kind(workflow_absent_failure(
            WorkflowAbsenceReason::RunNotFound,
            id
        )),
        RefusalKind::RunNotFound
    );
    assert_eq!(
        refused_kind(workflow_absent_failure(
            WorkflowAbsenceReason::RunDroppedByRetention,
            id
        )),
        RefusalKind::RunDroppedByRetention
    );
    assert_eq!(
        refused_kind(workflow_absent_failure(
            WorkflowAbsenceReason::RunDroppedOutsideRetention,
            id
        )),
        RefusalKind::RunDroppedOutsideRetention
    );
    assert_eq!(
        refused_kind(workflow_absent_failure(
            WorkflowAbsenceReason::RunNotFoundMayStillCommit,
            id
        )),
        RefusalKind::RunNotFoundMayStillCommit
    );
}

#[test]
fn an_erased_value_is_value_erased_and_a_decoded_value_is_plain() {
    assert_eq!(
        refused_kind(plain_of(DecodedValue::Erased(erased())).expect_err("erased")),
        RefusalKind::ValueErased
    );
    assert_eq!(
        refused_kind(plain_of_published(PublishedValueData::Erased(erased())).expect_err("erased")),
        RefusalKind::ValueErased
    );
    let plain = plain_of(DecodedValue::Decoded(b"1".to_vec())).expect("decoded");
    assert_eq!(plain.as_bytes(), b"1");
    let published =
        plain_of_published(PublishedValueData::Decoded(b"2".to_vec())).expect("decoded");
    assert_eq!(published.into_bytes(), b"2".to_vec());
}

#[test]
fn each_failure_of_the_value_codec_has_its_own_answer() {
    let root = CodecRoot::task_run(Uuid::nil());
    assert_eq!(
        refused_kind(codec_failure(&ValueCodecError::Erased(erased()))),
        RefusalKind::ValueErased
    );
    for refused in [
        ValueCodecError::CodecMissingForEncodedValue {
            role: CodecRole::Input,
            root,
        },
        ValueCodecError::MalformedHeader { header: None },
    ] {
        assert_eq!(
            refused_kind(codec_failure(&refused)),
            RefusalKind::Deploy(DeployCode::ValueCodecRefused)
        );
    }
    assert_eq!(
        refused_kind(codec_failure(&ValueCodecError::StoredSizeExceeded {
            role: CodecRole::Input,
            actual: 2,
            limit: 1,
        })),
        RefusalKind::Deploy(DeployCode::ValueOverRegisteredLimit)
    );
    assert!(matches!(
        defect_cause(codec_failure(&ValueCodecError::RecordedValueTooLarge {
            actual: 2,
            limit: 1,
        })),
        DefectCause::StoredValueCorrupt { .. }
    ));
}

#[test]
fn each_refusal_of_a_page_request_names_the_argument() {
    assert_eq!(
        refused_kind(page_failure(&PageRequestError::SizeOutOfRange { size: 0 })),
        invalid(InvalidCallCode::CountOutOfRange, CallField::PageSize)
    );
    assert_eq!(
        refused_kind(page_failure(&PageRequestError::CursorOfAnotherList)),
        invalid(InvalidCallCode::CursorOfAnotherList, CallField::After)
    );
    let text = TextFormError::WrongKind {
        expected: TextFormKind::PageCursor,
        actual: TextFormKind::ChangeToken,
    };
    assert_eq!(
        refused_kind(page_failure(&PageRequestError::InvalidCursor(text))),
        invalid(InvalidCallCode::TextOfAnotherKind, CallField::After)
    );
}

#[test]
fn each_task_read_error_has_its_own_answer() {
    let call = CallName::State;
    assert_eq!(
        refused_kind(read_failure(
            call,
            TaskReadError::InvalidTaskName { actual_bytes: 0 }
        )),
        invalid(InvalidCallCode::NameInvalid, CallField::Task)
    );
    assert_eq!(
        refused_kind(read_failure(
            call,
            TaskReadError::InvalidKey { actual_bytes: 0 }
        )),
        invalid(InvalidCallCode::TextSizeOutOfRange, CallField::Key)
    );
    assert_eq!(
        refused_kind(read_failure(
            call,
            TaskReadError::Page(PageRequestError::CursorOfAnotherList)
        )),
        invalid(InvalidCallCode::CursorOfAnotherList, CallField::After)
    );
    assert_eq!(
        refused_kind(read_failure(
            call,
            TaskReadError::Codec(ValueCodecError::Erased(erased()))
        )),
        RefusalKind::ValueErased
    );
    assert_eq!(
        refused_kind(read_failure(
            call,
            TaskReadError::OutputChunk(OutputChunkError::InvalidAfterSeq { after_seq: -1 })
        )),
        invalid(InvalidCallCode::CountOutOfRange, CallField::After)
    );
    assert!(matches!(
        defect_cause(read_failure(
            call,
            TaskReadError::OutputChunk(OutputChunkError::EmptyChunk)
        )),
        DefectCause::ContractBroken {
            what: ContractDefect::HistoryReadContract
        }
    ));
    assert_eq!(
        refused_kind(read_failure(
            call,
            TaskReadError::PublishedValue(PublishedValueError::Codec(ValueCodecError::Erased(
                erased()
            )))
        )),
        RefusalKind::ValueErased
    );
    assert!(matches!(
        defect_cause(read_failure(
            call,
            TaskReadError::PublishedValue(PublishedValueError::InvalidValueNameId {
                value_name_id: 0
            })
        )),
        DefectCause::ContractBroken { .. }
    ));
    assert_eq!(
        defect_cause(read_failure(
            call,
            TaskReadError::Broker(BrokerError::ListenerClosed)
        )),
        DefectCause::ClientUsedAfterClose
    );
}

#[test]
fn each_workflow_read_error_has_its_own_answer() {
    let call = CallName::State;
    assert_eq!(
        refused_kind(read_failure(
            call,
            WorkflowReadError::InvalidWorkflowName { actual_bytes: 0 }
        )),
        invalid(InvalidCallCode::NameInvalid, CallField::Workflow)
    );
    assert_eq!(
        refused_kind(read_failure(
            call,
            WorkflowReadError::InvalidKey { actual_bytes: 0 }
        )),
        invalid(InvalidCallCode::TextSizeOutOfRange, CallField::Key)
    );
    assert_eq!(
        refused_kind(read_failure(
            call,
            WorkflowReadError::Page(PageRequestError::SizeOutOfRange { size: 0 })
        )),
        invalid(InvalidCallCode::CountOutOfRange, CallField::PageSize)
    );
    assert_eq!(
        refused_kind(read_failure(
            call,
            WorkflowReadError::Codec(ValueCodecError::Erased(erased()))
        )),
        RefusalKind::ValueErased
    );
    assert_eq!(
        defect_cause(read_failure(
            call,
            WorkflowReadError::Broker(BrokerError::ListenerClosed)
        )),
        DefectCause::ClientUsedAfterClose
    );
}

#[test]
fn a_wait_error_wraps_a_read_error() {
    let call = CallName::Wait;
    assert_eq!(
        refused_kind(read_failure(
            call,
            TaskWaitError::Read(TaskReadError::Codec(ValueCodecError::Erased(erased())))
        )),
        RefusalKind::ValueErased
    );
    assert_eq!(
        refused_kind(read_failure(
            call,
            WorkflowWaitError::Read(WorkflowReadError::Codec(ValueCodecError::Erased(erased())))
        )),
        RefusalKind::ValueErased
    );
}

#[test]
fn each_change_wait_error_has_its_own_answer() {
    let call = CallName::WaitPublished;
    let run = Uuid::nil();
    assert_eq!(
        refused_kind(read_failure(
            call,
            ChangeWaitError::ValueNameNotDeclared {
                workflow_run_id: run,
                value_name: "x".to_owned(),
            }
        )),
        invalid(
            InvalidCallCode::PublishedValueNotDeclared,
            CallField::Published
        )
    );
    assert!(matches!(
        defect_cause(read_failure(
            call,
            ChangeWaitError::ReadContract {
                workflow_run_id: run,
                reason: "x".to_owned(),
            }
        )),
        DefectCause::ContractBroken { .. }
    ));
    assert_eq!(
        defect_cause(read_failure(
            call,
            ChangeWaitError::Broker(BrokerError::ListenerClosed)
        )),
        DefectCause::ClientUsedAfterClose
    );
    assert_eq!(
        refused_kind(read_failure(
            call,
            ChangeWaitError::Read(WorkflowReadError::Codec(ValueCodecError::Erased(erased())))
        )),
        RefusalKind::ValueErased
    );
    assert_eq!(
        refused_kind(read_failure(
            call,
            ChangeWaitError::Published(PublishedValueError::Codec(ValueCodecError::Erased(
                erased()
            )))
        )),
        RefusalKind::ValueErased
    );
}

#[test]
fn each_reply_wait_error_has_its_own_answer() {
    let call = CallName::WaitReply;
    assert_eq!(
        refused_kind(read_failure(
            call,
            ReplyWaitError::ReceiverAbsent(WorkflowAbsenceReason::RunDroppedOutsideRetention)
        )),
        RefusalKind::RunDroppedOutsideRetention
    );
    for dropped in [
        ReplyWaitError::ReceiverAbsent(WorkflowAbsenceReason::RunDroppedByRetention),
        ReplyWaitError::SignalNotFound,
    ] {
        assert_eq!(
            refused_kind(read_failure(call, dropped)),
            RefusalKind::RunDroppedByRetention
        );
    }
    assert_eq!(
        refused_kind(read_failure(
            call,
            ReplyWaitError::ReceiverAbsent(WorkflowAbsenceReason::RunNotFound)
        )),
        RefusalKind::RunNotFound
    );
    assert_eq!(
        refused_kind(read_failure(
            call,
            ReplyWaitError::ReceiverAbsent(WorkflowAbsenceReason::RunNotFoundMayStillCommit)
        )),
        RefusalKind::RunNotFoundMayStillCommit
    );
    assert_eq!(
        refused_kind(read_failure(
            call,
            ReplyWaitError::ReplyNotDecodable(ValueCodecError::Erased(erased()))
        )),
        RefusalKind::ValueErased
    );
    assert_eq!(
        defect_cause(read_failure(
            call,
            ReplyWaitError::Broker(BrokerError::ListenerClosed)
        )),
        DefectCause::ClientUsedAfterClose
    );
}

#[test]
fn an_end_hooks_error_is_its_database_failure() {
    assert_eq!(
        defect_cause(read_failure(
            CallName::EndHooks,
            EndHooksReadError::Database(BrokerError::ListenerClosed)
        )),
        DefectCause::ClientUsedAfterClose
    );
}

#[test]
fn a_read_of_a_closed_pool_site_is_read_only() {
    let site = read_site(CallName::State);
    assert_eq!(site.access, crate::operations::StatementAccess::ReadOnly);
    assert_eq!(
        site.lost_reply,
        crate::operations::LostReplyRepair::ReadOnly
    );
}

#[test]
fn the_expected_definition_passes_its_own_name_and_refuses_another() {
    let name = RegisteredName::new("orders.ship".to_owned()).expect("a name");
    let expected = ExpectedDefinition::Named(name);
    assert!(expected.check(NameKind::Task, "orders.ship").is_ok());
    match expected.check(NameKind::Task, "orders.bill") {
        Err(Failure::Refused {
            kind: RefusalKind::RunOfAnotherDefinition { found },
            ..
        }) => {
            assert_eq!(found.kind, NameKind::Task);
            assert_eq!(found.name.as_str(), "orders.bill");
        }
        other => panic!("expected RunOfAnotherDefinition, got {other:?}"),
    }
    assert!(ExpectedDefinition::Any
        .check(NameKind::Workflow, "any")
        .is_ok());
}

#[test]
fn an_expected_workflow_takes_a_run_of_its_form_and_refuses_the_other_form_with_the_name_found() {
    use perennial_core_model::core::declarations::WorkflowForm::{DurableFunction, Graph};
    let cases = [
        (ExpectedForm::Any, Graph, true),
        (ExpectedForm::Any, DurableFunction, true),
        (ExpectedForm::Graph, Graph, true),
        (ExpectedForm::DurableFunction, DurableFunction, true),
        (ExpectedForm::Graph, DurableFunction, false),
        (ExpectedForm::DurableFunction, Graph, false),
    ];
    for (form, found_form, taken) in cases {
        let expected = ExpectedWorkflow {
            definition: &ExpectedDefinition::Any,
            form,
        };
        match expected.check("orders.ship", found_form) {
            Ok(()) => assert!(taken, "{form:?} took {found_form:?}"),
            Err(Failure::Refused {
                kind: RefusalKind::RunOfAnotherDefinition { found },
                ..
            }) => {
                assert!(!taken, "{form:?} refused {found_form:?}");
                assert_eq!(found.kind, NameKind::Workflow);
                assert_eq!(found.name.as_str(), "orders.ship");
            }
            Err(other) => panic!("expected RunOfAnotherDefinition, got {other:?}"),
        }
    }
}

#[test]
fn a_stored_name_over_the_bound_is_a_corrupt_row_not_a_refusal() {
    let expected = ExpectedDefinition::Named(RegisteredName::new("a".to_owned()).expect("a name"));
    let too_long = "x".repeat(300);
    assert!(matches!(
        defect_cause(
            expected
                .check(NameKind::Task, &too_long)
                .expect_err("a defect")
        ),
        DefectCause::StoredValueCorrupt { .. }
    ));
}
