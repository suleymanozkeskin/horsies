//! The reader of the refusal record is the inverse of its writer, for every
//! class of the closed set.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde_json::json;

use super::*;
use crate::operations::wire::refusal_record::refusal_record;
use perennial_core_model::catalog::{DeployCode, InvalidCallCode, TransientCode};
use perennial_core_model::core::client_family::ClientFamily;
use perennial_core_model::model_test_support::refusal_classes::one_of_each_domain_class;
use perennial_core_model::refusal::WhyUnknown;
use perennial_core_model::refusal::{BatchIndex, RunId, TaskRunId};

fn subject() -> RefusalSubject {
    RefusalSubject {
        call: CallName::Send,
        target: SubjectTarget::Run(RunId::Task(TaskRunId::new(uuid::Uuid::from_u128(7)))),
    }
}

fn the_three_classes_of_the_call_and_the_database() -> Vec<(&'static str, RefusalKind)> {
    vec![
        (
            "TRANSIENT",
            RefusalKind::Transient(TransientCode::DatabaseStatementTimedOut),
        ),
        (
            "DEPLOY",
            RefusalKind::Deploy(DeployCode::DatabaseSchemaObjectMissing),
        ),
        (
            "INVALID_CALL",
            RefusalKind::InvalidCall {
                code: InvalidCallCode::CountOutOfRange,
                field: CallField::MaxWait,
            },
        ),
    ]
}

/// Every class of the closed set, written in the argument texts of each client
/// family, reads back as the refusal that was written.
#[test]
fn the_record_of_every_class_reads_back_as_the_refusal_that_wrote_it() {
    let kinds: Vec<(&str, RefusalKind)> = [
        the_three_classes_of_the_call_and_the_database(),
        one_of_each_domain_class(),
    ]
    .concat();
    for (code, kind) in kinds {
        for family in [
            ClientFamily::Python,
            ClientFamily::Rust,
            ClientFamily::TypeScript,
        ] {
            let refusal = Refusal::new(kind.clone(), subject(), RefusalDetail::new("the detail"));
            let record = refusal_record(&refusal, family);
            assert_eq!(
                read_refusal(&record),
                Ok(refusal),
                "{code} in the texts of {family:?}"
            );
        }
    }
}

/// A subject with no target and a subject that names a registered name read
/// back as they were written.
#[test]
fn a_subject_with_no_target_and_a_subject_with_a_named_target_read_back() {
    let named = RefusalSubject {
        call: CallName::Send,
        target: SubjectTarget::Named(NamedTarget {
            kind: NameKind::Queue,
            name: RegisteredName::new("billing".to_owned()).expect("a name"),
        }),
    };
    for subject in [
        RefusalSubject {
            call: CallName::Start,
            target: SubjectTarget::NoTarget,
        },
        named,
        RefusalSubject {
            call: CallName::Serve,
            target: SubjectTarget::SchemaVersions(perennial_core_model::refusal::SchemaVersions {
                found: 7,
                build: 3,
                oldest_served: Some(5),
            }),
        },
        RefusalSubject {
            call: CallName::State,
            target: SubjectTarget::SchemaVersions(perennial_core_model::refusal::SchemaVersions {
                found: 1,
                build: 4,
                oldest_served: None,
            }),
        },
    ] {
        let refusal = Refusal::new(
            RefusalKind::RunNotFound,
            subject,
            RefusalDetail::new("the detail"),
        );
        let record = refusal_record(&refusal, ClientFamily::Rust);
        assert_eq!(read_refusal(&record), Ok(refusal));
    }
}

/// A class that the closed set does not have is a shape failure at the class.
#[test]
fn a_class_outside_the_closed_set_is_unreadable() {
    let refusal = Refusal::new(
        RefusalKind::RunNotFound,
        subject(),
        RefusalDetail::new("the detail"),
    );
    let mut record = refusal_record(&refusal, ClientFamily::Rust);
    record["class"] = json!("NoSuchClass");
    let Err(RefusalRecordUnreadable::Shape(shape)) = read_refusal(&record) else {
        panic!("a class of no variant is a shape failure");
    };
    assert_eq!(shape.cause, ShapeCause::VariantUnknown);
    assert!(shape.path.ends_with(".class"), "{}", shape.path);
}

/// The key conflict of a batch item has a class of its own, with the index of
/// the item and the run that holds the key. The old form, a key conflict as
/// the cause of `BatchItemRefused`, is no class of the closed set.
#[test]
fn the_key_conflict_of_a_batch_item_has_its_own_record_and_is_no_cause_of_another() {
    let refusal = Refusal::new(
        RefusalKind::BatchItemKeyConflict {
            item: BatchIndex::new(2).unwrap(),
            existing: RunId::Task(TaskRunId::new(uuid::Uuid::from_u128(9))),
        },
        subject(),
        RefusalDetail::new("the detail"),
    );
    let mut record = refusal_record(&refusal, ClientFamily::Rust);
    assert_eq!(record["class"], json!("BatchItemKeyConflict"));
    assert_eq!(record["item"], json!(2));
    assert_eq!(read_refusal(&record), Ok(refusal));

    record["class"] = json!("BatchItemRefused");
    record["cause"] = json!({"class": "KeyConflict", "existing": record["existing"].clone()});
    let Err(RefusalRecordUnreadable::Shape(shape)) = read_refusal(&record) else {
        panic!("a key conflict is no cause of a refused item");
    };
    assert_eq!(shape.cause, ShapeCause::VariantUnknown);
}

/// The reason of a kept child step carries the child run and the time of
/// the release, and its retry is never.
#[test]
fn a_kept_child_step_has_its_own_record_with_the_child_and_the_time() {
    let refusal = Refusal::new(
        RefusalKind::ChildStepKeptRunning {
            child: perennial_core_model::refusal::WorkflowRunId::new(uuid::Uuid::from_u128(5)),
            parent_ended_at: chrono::DateTime::<chrono::Utc>::UNIX_EPOCH,
        },
        subject(),
        RefusalDetail::new("the detail"),
    );
    let record = refusal_record(&refusal, ClientFamily::Rust);
    assert_eq!(record["class"], json!("ChildStepKeptRunning"));
    assert!(record.get("child").is_some() && record.get("parent_ended_at").is_some());
    assert_eq!(record["retry"], json!("NEVER"));
    assert_eq!(read_refusal(&record), Ok(refusal));
}

/// A record that lacks a member that every record has is a shape failure
/// that names the member.
#[test]
fn a_record_without_its_detail_is_unreadable() {
    let record = json!({"class": "RunNotFound", "subject": {"call": "SEND", "target": null}});
    let Err(RefusalRecordUnreadable::Shape(shape)) = read_refusal(&record) else {
        panic!("a missing member is a shape failure");
    };
    assert_eq!(shape.cause, ShapeCause::MemberMissing);
    assert!(shape.path.ends_with(".detail"), "{}", shape.path);
}

/// A failed caller transaction whose cause is of the class `CallerTransaction`, written
/// in every client family, reads back as the refusal that was written, and its cause
/// names the code of the flat catalog.
#[test]
fn each_cause_of_the_class_caller_transaction_reads_back_as_written() {
    use perennial_core_model::refusal::CallerStatementCause;
    let families = [
        ClientFamily::Python,
        ClientFamily::Rust,
        ClientFamily::TypeScript,
    ];
    for (cause, code) in [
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
    ] {
        let kind = RefusalKind::CallerTransactionFailed { cause };
        for family in families {
            let refusal = Refusal::new(kind.clone(), subject(), RefusalDetail::new("the detail"));
            let record = refusal_record(&refusal, family);
            assert_eq!(
                record["cause"],
                json!({"class": "CallerTransaction", "code": code})
            );
            assert_eq!(read_refusal(&record), Ok(refusal), "{family:?}");
        }
    }
}

/// The argument of an invalid call that is the cause of another refusal has the
/// text of the client's language, as the argument of a direct one has.
#[test]
fn the_argument_inside_a_cause_has_the_text_of_the_client_family() {
    let (code, field) = (InvalidCallCode::DeadlineNotAfterDueTime, CallField::StartBy);
    let kinds = [
        RefusalKind::BatchItemRefused {
            item: BatchIndex::new(0).expect("the first item"),
            cause: BatchItemCause::InvalidCall { code, field },
        },
        RefusalKind::ApplyRefused {
            cause: ApplyRefusedCause::InvalidCall { code, field },
        },
    ];
    for kind in kinds {
        for (family, text) in [
            (ClientFamily::Python, "start_by"),
            (ClientFamily::Rust, "start_by"),
            (ClientFamily::TypeScript, "startBy"),
        ] {
            let refusal = Refusal::new(kind.clone(), subject(), RefusalDetail::new("the detail"));
            let record = refusal_record(&refusal, family);
            assert_eq!(record["cause"]["field"], json!(text), "{family:?}");
        }
    }
}

/// A cause of the class `CallerTransaction` with a code of another class is unreadable.
#[test]
fn a_caller_transaction_cause_with_another_code_is_unreadable() {
    use perennial_core_model::refusal::CallerStatementCause;
    let kind = RefusalKind::CallerTransactionFailed {
        cause: CallerStatementCause::TransactionAlreadyAborted,
    };
    let refusal = Refusal::new(kind, subject(), RefusalDetail::new("the detail"));
    let mut record = refusal_record(&refusal, ClientFamily::Python);
    record["cause"]["code"] = json!("DATABASE_UNREACHABLE");
    assert!(read_refusal(&record).is_err());
}

/// The record of an `OutcomeUnknown` carries the retry condition of its keying,
/// and reads back with the keying that wrote it.
#[test]
fn an_outcome_unknown_record_carries_the_retry_of_its_keying_and_reads_back() {
    use crate::operations::{CallName, LostCallKeying, LostCallRecord, LostCallText};
    use perennial_core_model::refusal::BoundedRunIds;
    let lost = WhyUnknown::ReplyLost;
    let ended = WhyUnknown::WorkEndedWithNoAnswer;
    for (keying, why, retry) in [
        (LostCallKeying::Keyed, lost, "SAME_CALL_AGAIN"),
        (LostCallKeying::Unkeyed, lost, "ONLY_AS_REPEAT"),
        (LostCallKeying::Unkeyed, ended, "ONLY_AS_REPEAT"),
    ] {
        let lost_call = LostCallRecord::new(
            CallName::Send,
            BoundedRunIds::new(vec![RunId::Task(TaskRunId::new(uuid::Uuid::nil()))])
                .expect("one id"),
            LostCallText::new("text".to_owned()).expect("a short text"),
            keying,
        );
        let refusal = Refusal::new(
            RefusalKind::OutcomeUnknown { lost_call, why },
            subject(),
            RefusalDetail::new("the detail"),
        );
        let record = refusal_record(&refusal, ClientFamily::Python);
        assert_eq!(record["retry"], retry);
        assert_eq!(read_refusal(&record), Ok(refusal));
    }
}

/// A lost call record without its keying is a shape failure at the keying.
#[test]
fn an_outcome_unknown_record_without_its_keying_is_unreadable() {
    use crate::operations::{CallName, LostCallKeying, LostCallRecord, LostCallText};
    use perennial_core_model::refusal::BoundedRunIds;
    let lost_call = LostCallRecord::new(
        CallName::Send,
        BoundedRunIds::new(Vec::new()).expect("no ids"),
        LostCallText::new("text".to_owned()).expect("a short text"),
        LostCallKeying::Unkeyed,
    );
    let refusal = Refusal::new(
        RefusalKind::OutcomeUnknown {
            lost_call,
            why: WhyUnknown::ReplyLost,
        },
        subject(),
        RefusalDetail::new("the detail"),
    );
    let mut record = refusal_record(&refusal, ClientFamily::Python);
    record["lost_call"]
        .as_object_mut()
        .expect("the lost call is an object")
        .remove("keying");
    let Err(RefusalRecordUnreadable::Shape(shape)) = read_refusal(&record) else {
        panic!("a missing keying is a shape failure");
    };
    assert_eq!(shape.cause, ShapeCause::MemberMissing);
    assert!(shape.path.ends_with(".keying"), "{}", shape.path);
}
