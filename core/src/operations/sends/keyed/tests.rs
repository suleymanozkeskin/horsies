//! Tests of `TaskRunForKey`, `WorkflowRunForKey` and `CallAnswer`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use super::call_answer::stored_refusal_kind;
use super::call_answer::{applied_within_verb, held_refusals, within_verb};
use super::run_for_key::{task_key_failure, workflow_key_failure};
use super::*;
use crate::operations::{
    dispatch, CallMode, CallName, CallSite, CoreOperation, LostReplyRepair, StatementAccess,
};
use perennial_core_model::catalog::{DeployCode, InvalidCallCode, TransientCode};
use perennial_core_model::core::config::app_databases::AppDatabaseName;
use perennial_core_model::core::fault_seam::FaultSeam;
use perennial_core_model::core::task::SendOnce;
use perennial_core_model::refusal::{
    ApplyRefusedCause, CallField, Failure, KeyText, NameKind, RefusalCode, RefusalKind,
    RegisteredName, RunId, SubjectTarget, TaskRunId,
};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::{
    send_task, NoticeDrain, SendItemOutcome, SendMode,
};
use perennial_core_store::broker::history_reads::{KeyedTaskRunRead, TaskReadError};
use perennial_core_store::broker::outbox::DeferredCallStorage;
use perennial_core_store::broker::outbox::{
    CallRefusedAtApply, CallerCommandKind, DeferredCallRecord, DeferredRunEntry, DeferredVerb,
    Keying, RunDefinition,
};
use perennial_core_store::broker::workflow_reads::{KeyedWorkflowRunRead, WorkflowReadError};
use perennial_core_store::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

fn name(text: &str) -> RegisteredName {
    RegisteredName::new(text.to_owned()).expect("a valid name")
}

fn key(text: &str) -> KeyText {
    KeyText::new(text.to_owned()).expect("a valid key")
}

fn site() -> CallSite {
    CallSite {
        call: CallName::RunForKey,
        access: StatementAccess::ReadOnly,
        lost_reply: LostReplyRepair::ReadOnly,
    }
}

fn refused_kind(failure: Failure) -> RefusalKind {
    match failure {
        Failure::Refused { kind, .. } => kind,
        Failure::Defect(defect) => panic!("a refusal was expected, not {defect:?}"),
    }
}

#[test]
fn run_for_key_answers_the_codes_of_an_infrastructure_refusal_only() {
    let codes = <TaskRunForKey as CoreOperation>::REFUSALS;
    assert!(codes.contains(&RefusalCode::NameInvalid));
    assert!(codes.contains(&RefusalCode::DatabaseSchemaObjectMissing));
    assert!(codes.contains(&RefusalCode::DatabaseUnreachable));
    assert!(!codes.contains(&RefusalCode::RunNotFound));
    assert_eq!(
        codes,
        <WorkflowRunForKey as CoreOperation>::REFUSALS,
        "both kinds answer one union"
    );
}

#[test]
fn run_for_key_names_the_definition_as_its_subject() {
    let task = TaskRunForKey {
        task: name("plain_task"),
        key: key("k"),
    };
    let workflow = WorkflowRunForKey {
        workflow: name("flow"),
        key: key("k"),
    };
    let SubjectTarget::Named(target) = task.target() else {
        panic!("a task key read names its task");
    };
    assert_eq!(target.kind, NameKind::Task);
    let SubjectTarget::Named(target) = workflow.target() else {
        panic!("a workflow key read names its workflow");
    };
    assert_eq!(target.kind, NameKind::Workflow);
    assert_eq!(task.lost_reply(), LostReplyRepair::ReadOnly);
}

#[test]
fn a_name_or_key_that_the_read_refused_is_an_invalid_call_of_its_argument() {
    let cases = [
        (
            refused_kind(task_key_failure(
                TaskReadError::InvalidTaskName { actual_bytes: 0 },
                &site(),
            )),
            InvalidCallCode::NameInvalid,
            CallField::Task,
        ),
        (
            refused_kind(task_key_failure(
                TaskReadError::InvalidKey { actual_bytes: 0 },
                &site(),
            )),
            InvalidCallCode::TextSizeOutOfRange,
            CallField::Key,
        ),
        (
            refused_kind(workflow_key_failure(
                WorkflowReadError::InvalidWorkflowName { actual_bytes: 0 },
                &site(),
            )),
            InvalidCallCode::NameInvalid,
            CallField::Workflow,
        ),
        (
            refused_kind(workflow_key_failure(
                WorkflowReadError::InvalidKey { actual_bytes: 0 },
                &site(),
            )),
            InvalidCallCode::TextSizeOutOfRange,
            CallField::Key,
        ),
    ];
    for (kind, code, field) in cases {
        assert_eq!(kind, RefusalKind::InvalidCall { code, field });
    }
}

#[tokio::test]
async fn a_task_key_with_no_row_answers_no_key_row() {
    let fx = TaskSendFixture::new().await;
    let connected = Connected::for_test_url(fx.pool.url()).await;
    let answer = dispatch(
        &connected,
        TaskRunForKey {
            task: name("plain_task"),
            key: key("never-written"),
        },
        CallMode::FIRST_FROM_APP,
        &FaultSeam::Production,
    )
    .await
    .expect("a key with no row is an answer");
    assert_eq!(answer, KeyedTaskRunRead::NoKeyRow);
}

#[tokio::test]
async fn a_task_key_with_an_open_run_answers_that_run() {
    let fx = TaskSendFixture::new().await;
    let connected = Connected::for_test_url(fx.pool.url()).await;
    let mut item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{\"k\":1}".to_vec());
    item.once = Some(SendOnce::new("open-key", 3_600).expect("a key"));
    let prepared = prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepare");
    let sent = send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .expect("send")
    .item;
    let SendItemOutcome::Sent { task_run_id, .. } = sent else {
        panic!("the first send of a key creates the run");
    };
    let answer = dispatch(
        &connected,
        TaskRunForKey {
            task: name("plain_task"),
            key: key("open-key"),
        },
        CallMode::FIRST_FROM_APP,
        &FaultSeam::Production,
    )
    .await
    .expect("the key row is read");
    assert_eq!(
        answer,
        KeyedTaskRunRead::Found {
            task_run_id,
            end_kind: None,
            kept_until: None,
        }
    );
}

#[tokio::test]
async fn a_workflow_key_with_no_row_answers_no_key_row() {
    let fx = TaskSendFixture::new().await;
    let connected = Connected::for_test_url(fx.pool.url()).await;
    let answer = dispatch(
        &connected,
        WorkflowRunForKey {
            workflow: name("flow"),
            key: key("never-written"),
        },
        CallMode::FIRST_FROM_APP,
        &FaultSeam::Production,
    )
    .await
    .expect("a key with no row is an answer");
    assert_eq!(answer, KeyedWorkflowRunRead::NoKeyRow);
}

fn call(kind: CallerCommandKind) -> DeferredCallRecord {
    DeferredCallRecord {
        app_database: AppDatabaseName::parse("main").expect("a database name"),
        storage: DeferredCallStorage::SameDbHeld,
        verb: DeferredVerb::of(kind, Keying::Unkeyed),
        command_id: Uuid::nil(),
        caller_transaction: None,
        run_entries: vec![DeferredRunEntry::in_class(Uuid::nil(), 1)],
        definition: RunDefinition::Task {
            task_name: "billing_task".to_owned(),
        },
    }
}

async fn stored(
    fx: &TaskSendFixture,
    kind: CallerCommandKind,
    refusal: CallRefusedAtApply,
) -> Result<RefusalKind, Failure> {
    stored_refusal_kind(&fx.core, StatementLog::Off, &call(kind), refusal).await
}

#[tokio::test]
async fn a_stored_key_conflict_is_a_key_conflict_of_a_single_call_and_an_item_of_a_batch() {
    let fx = TaskSendFixture::new().await;
    let existing = Uuid::from_u128(7);
    let refusal = || CallRefusedAtApply::KeyConflict {
        item_index: 3,
        key_digest: Uuid::nil(),
        existing_task_run_id: existing,
        existing_end_kind: perennial_core_store::broker::enqueue_task::ReplayedRunEnd::NotEnded,
        kept_until: None,
    };
    let single = stored(&fx, CallerCommandKind::TaskSend, refusal()).await;
    assert_eq!(
        single.expect("a refusal"),
        RefusalKind::KeyConflict {
            existing: RunId::Task(TaskRunId::new(existing)),
        }
    );
    let batch = stored(&fx, CallerCommandKind::TaskSendBatch, refusal())
        .await
        .expect("a refusal");
    let RefusalKind::BatchItemKeyConflict {
        item,
        existing: held,
    } = batch
    else {
        panic!("a batch names the item");
    };
    assert_eq!(item.get(), 3);
    assert_eq!(held, RunId::Task(TaskRunId::new(existing)));
}

#[tokio::test]
async fn a_stored_run_limit_refusal_names_the_limit_that_was_full() {
    let fx = TaskSendFixture::new().await;
    let limit_id = fx.ids.run_limits["refuse_whole"];
    let refusal = || CallRefusedAtApply::RunLimitFull {
        item_index: 0,
        run_limit_id: limit_id,
        limit_key_digest: Uuid::nil(),
    };
    let single = stored(&fx, CallerCommandKind::TaskSend, refusal())
        .await
        .expect("a refusal");
    assert_eq!(
        single,
        RefusalKind::RunLimitFull {
            limit: name("refuse_whole"),
            max_open: 1,
        }
    );
    let batch = stored(&fx, CallerCommandKind::TaskSendBatch, refusal())
        .await
        .expect("a refusal");
    assert_eq!(
        batch,
        RefusalKind::BatchItemRunLimitFull {
            item: perennial_core_model::refusal::BatchIndex::new(0).expect("an index"),
            limit: name("refuse_whole"),
        }
    );
}

/// The stored refusals of a call on the run `id` that is absent, each with its class.
fn refusals_of_an_absent_run(id: Uuid) -> [(CallRefusedAtApply, RefusalKind); 4] {
    [
        (
            CallRefusedAtApply::RunNotFound { target_id: id },
            RefusalKind::RunNotFound,
        ),
        (
            CallRefusedAtApply::RunDroppedByRetention { target_id: id },
            RefusalKind::RunDroppedByRetention,
        ),
        (
            CallRefusedAtApply::RunDroppedOutsideRetention { target_id: id },
            RefusalKind::RunDroppedOutsideRetention,
        ),
        (
            CallRefusedAtApply::RunNotFoundMayStillCommit { target_id: id },
            RefusalKind::RunNotFoundMayStillCommit,
        ),
    ]
}

#[tokio::test]
async fn the_other_stored_refusals_have_their_classes() {
    let fx = TaskSendFixture::new().await;
    let id = Uuid::from_u128(9);
    let cases = [
        (
            CallRefusedAtApply::IdRangeClosed {
                item_index: 0,
                retention_class_id: 1,
                range_id: 1,
            },
            RefusalKind::IdRangeClosed,
        ),
        (
            CallRefusedAtApply::DeployRefused {
                item_index: 0,
                code: DeployCode::TaskNotRegistered,
            },
            RefusalKind::ApplyRefused {
                cause: ApplyRefusedCause::Deploy(DeployCode::TaskNotRegistered),
            },
        ),
        (
            CallRefusedAtApply::InvalidCallRefused {
                item_index: 0,
                code: InvalidCallCode::ValueTooLarge,
            },
            RefusalKind::ApplyRefused {
                cause: ApplyRefusedCause::InvalidCall {
                    code: InvalidCallCode::ValueTooLarge,
                    field: CallField::Call,
                },
            },
        ),
        (
            CallRefusedAtApply::RerunSourceCompleted {
                source_task_run_id: id,
            },
            RefusalKind::RerunRefusedSourceCompleted,
        ),
        (
            CallRefusedAtApply::RerunSourceNotEnded {
                source_task_run_id: id,
            },
            RefusalKind::RerunRefusedSourceNotEnded,
        ),
        (
            CallRefusedAtApply::ValueErased {
                root: perennial_core_model::core::value_codec::CodecRoot::HeldCall(id),
            },
            RefusalKind::ValueErased,
        ),
    ];
    for (refusal, expected) in cases.into_iter().chain(refusals_of_an_absent_run(id)) {
        let kind = stored(&fx, CallerCommandKind::TaskSend, refusal)
            .await
            .expect("a refusal");
        assert_eq!(kind, expected);
    }
}

#[tokio::test]
async fn a_stored_refusal_that_no_class_holds_is_a_defect() {
    let fx = TaskSendFixture::new().await;
    let cases = [
        CallRefusedAtApply::TaskRunIdConflict {
            task_run_id: Uuid::nil(),
        },
        CallRefusedAtApply::WorkflowRunIdConflict {
            workflow_run_id: Uuid::nil(),
        },
        CallRefusedAtApply::PayloadMalformed,
    ];
    for refusal in cases {
        let answer = stored(&fx, CallerCommandKind::TaskSend, refusal).await;
        assert!(matches!(answer, Err(Failure::Defect(_))), "{answer:?}");
    }
}

#[test]
fn call_answer_answers_the_codes_of_its_expected_union() {
    let codes = <CallAnswer as CoreOperation>::REFUSALS;
    assert!(codes.contains(&RefusalCode::ApplyRefused));
    assert!(codes.contains(&RefusalCode::OutcomeUnknowable));
    assert!(codes.contains(&RefusalCode::KeyConflict));
    assert!(codes.contains(&RefusalCode::DatabaseUnreachable));
    assert!(!codes.contains(&RefusalCode::OutcomeUnknown));
    let _transient = TransientCode::DatabaseUnreachable;
}

/// The verbs whose held answer can be a key conflict of the call: the keyed
/// single verbs. A signal or start looks at a taken key again.
const VERBS_WITH_A_KEY_CONFLICT: [DeferredVerb; 4] = [
    DeferredVerb::TaskSendKeyed,
    DeferredVerb::WorkflowStartKeyed,
    DeferredVerb::TaskRerunKeyed,
    DeferredVerb::WorkflowRerunKeyed,
];

#[test]
fn the_held_answer_of_each_verb_holds_refusals_of_the_call_answer_union_only() {
    let union = <CallAnswer as CoreOperation>::REFUSALS;
    for verb in DeferredVerb::ALL {
        for code in held_refusals(verb) {
            assert!(union.contains(code), "{verb:?}: {code:?}");
        }
    }
}

#[test]
fn a_key_conflict_is_in_the_held_answer_of_a_keyed_single_verb_only() {
    for verb in DeferredVerb::ALL {
        let has_key_conflict = held_refusals(verb).contains(&RefusalCode::KeyConflict);
        assert_eq!(
            has_key_conflict,
            VERBS_WITH_A_KEY_CONFLICT.contains(&verb),
            "{verb:?}"
        );
    }
}

#[test]
fn a_batch_names_the_item_that_met_a_key_or_a_limit_and_a_single_call_does_not() {
    let batches = [
        (DeferredVerb::TaskSendBatch, false),
        (DeferredVerb::WorkflowStartBatch, false),
        (DeferredVerb::TaskSendBatchKeyed, true),
        (DeferredVerb::WorkflowStartBatchKeyed, true),
    ];
    for (verb, keyed) in batches {
        let set = held_refusals(verb);
        assert!(
            set.contains(&RefusalCode::BatchItemRunLimitFull),
            "{verb:?}"
        );
        assert!(!set.contains(&RefusalCode::RunLimitFull), "{verb:?}");
        assert_eq!(
            set.contains(&RefusalCode::BatchItemKeyConflict),
            keyed,
            "{verb:?}"
        );
    }
    for verb in DeferredVerb::ALL {
        if batches.iter().all(|(batch, _)| *batch != verb) {
            let set = held_refusals(verb);
            assert!(
                !set.contains(&RefusalCode::BatchItemRunLimitFull),
                "{verb:?}"
            );
            assert!(
                !set.contains(&RefusalCode::BatchItemKeyConflict),
                "{verb:?}"
            );
        }
    }
}

#[test]
fn a_stored_key_conflict_of_a_verb_with_no_key_is_the_defect_and_of_a_keyed_verb_is_kept() {
    let conflict = || RefusalKind::KeyConflict {
        existing: RunId::Task(TaskRunId::new(Uuid::from_u128(9))),
    };
    for verb in DeferredVerb::ALL
        .into_iter()
        .filter(|verb| !VERBS_WITH_A_KEY_CONFLICT.contains(verb))
    {
        let answer = within_verb(verb, conflict());
        assert!(
            matches!(answer, Err(Failure::Defect(_))),
            "{verb:?}: {answer:?}"
        );
    }
    for verb in VERBS_WITH_A_KEY_CONFLICT {
        assert_eq!(
            within_verb(verb, conflict()).expect("kept"),
            conflict(),
            "{verb:?}"
        );
    }
}

#[test]
fn a_run_limit_refusal_is_kept_for_a_single_start_and_refused_for_a_signal() {
    let full = || RefusalKind::RunLimitFull {
        limit: RegisteredName::new("limit".to_owned()).expect("a name"),
        max_open: 2,
    };
    assert!(within_verb(DeferredVerb::WorkflowStart, full()).is_ok());
    let signal = within_verb(DeferredVerb::Signal, full());
    assert!(matches!(signal, Err(Failure::Defect(_))), "{signal:?}");
}

#[test]
fn an_applied_answer_that_replays_a_key_is_the_answer_of_a_keyed_verb_only() {
    use perennial_core_store::broker::enqueue_task::ReplayedRunEnd;
    use perennial_core_store::broker::outbox::AppliedCommandOutcome;
    let replayed = || AppliedCommandOutcome::TaskKeyReplayed {
        task_run_id: Uuid::from_u128(5),
        end_kind: ReplayedRunEnd::NotEnded,
        kept_until: None,
    };
    let sent = || AppliedCommandOutcome::TaskSent {
        task_run_id: Uuid::from_u128(5),
    };
    for verb in DeferredVerb::ALL {
        assert_eq!(
            applied_within_verb(verb, sent()).expect("a send"),
            sent(),
            "{verb:?}"
        );
        let answer = applied_within_verb(verb, replayed());
        match verb.keying() {
            Keying::Keyed => assert_eq!(answer.expect("kept"), replayed(), "{verb:?}"),
            Keying::Unkeyed => {
                assert!(
                    matches!(answer, Err(Failure::Defect(_))),
                    "{verb:?}: {answer:?}"
                );
            }
        }
    }
}
