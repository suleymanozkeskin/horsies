//! The pure answers of the caller-transaction task rerun: the relay payload
//! of a prepared rerun and the run that an outcome names.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::Utc;

use super::*;
use crate::broker::enqueue_task::SendLimitDisposition;
use crate::broker::outbox::{
    CallerCommandKind, DeferredCallStorage, DeferredRunEntry, DeferredVerb, Keying, RunDefinition,
};
use crate::history::reads::DecodedValue;
use crate::history::rerun::steps::RerunSourceSnapshot;
use crate::history::rerun::tests::{sample_definition, sample_end, sample_run};
use perennial_core_model::catalog::RunEndKind;
use perennial_core_model::core::config::app_databases::AppDatabaseName;
use perennial_core_model::core::task::TaskRunOrigin;

fn prepared_rerun() -> PreparedTaskRerun {
    let run = sample_run(TaskRunOrigin::Send, None);
    let end = sample_end(&run, RunEndKind::Failed);
    let request = TaskRerunRequest::new(run.task_run_id, 1, "rerun for the relay");
    let outcome = prepare_task_rerun_from_source(
        &request,
        RerunSourceSnapshot::Ended {
            run: Box::new(run),
            end: Box::new(end),
            decoded_input: Some(DecodedValue::Decoded(b"{\"order\":7}".to_vec())),
            definition: sample_definition(None),
        },
        &PrepareSendConfig::default(),
    )
    .expect("a rerun of an ended source prepares");
    match outcome {
        PrepareTaskRerunOutcome::Ready(prepared) => *prepared,
        PrepareTaskRerunOutcome::Refused(refusal) => panic!("expected Ready, got {refusal:?}"),
    }
}

fn call_of(first_run: Uuid, storage: DeferredCallStorage) -> DeferredCallRecord {
    DeferredCallRecord {
        app_database: AppDatabaseName::parse("orders").expect("a valid app database name"),
        storage,
        verb: DeferredVerb::of(CallerCommandKind::TaskRerun, Keying::Unkeyed),
        command_id: Uuid::from_u128(1),
        caller_transaction: None,
        run_entries: vec![
            DeferredRunEntry::in_class(first_run, 1),
            DeferredRunEntry::in_class(Uuid::from_u128(99), 1),
        ],
        definition: RunDefinition::Task {
            task_name: "billing_task".to_owned(),
        },
    }
}

/// The relay payload of a prepared rerun carries its source, the retention
/// class of the source, the root of its chain and the prepared send.
#[test]
fn a_prepared_rerun_becomes_its_relay_command_payload() {
    let prepared = prepared_rerun();

    let payload = to_rerun_command_payload(&prepared);

    assert_eq!(
        payload,
        TaskRerunCommandPayload {
            source_task_run_id: prepared.lineage.rerun_of_task_run_id,
            source_retention_class_id: Some(prepared.source_retention_class_id),
            rerun_root_task_run_id: prepared.lineage.rerun_root_task_run_id,
            send: prepared.send.clone(),
        }
    );
}

/// A written rerun and a deferred rerun name the first run of their call; a
/// refused rerun names none.
#[test]
fn an_accepted_rerun_names_the_first_run_of_its_call_and_a_refused_one_names_none() {
    let first_run = Uuid::from_u128(7);
    let lineage = RerunLineage {
        rerun_of_task_run_id: Uuid::from_u128(2),
        rerun_root_task_run_id: Uuid::from_u128(3),
    };
    let written = CallerRerunOutcome::Written {
        outcome: SendItemOutcome::Sent {
            task_run_id: first_run,
            due_at: Utc::now(),
            deadline: None,
            route_id: 1,
            limit: SendLimitDisposition::Unlimited,
        },
        lineage,
        call: call_of(first_run, DeferredCallStorage::SameDbInline),
        notice_routes: Vec::new(),
    };
    let deferred = CallerRerunOutcome::Deferred {
        lineage,
        call: call_of(first_run, DeferredCallStorage::SameDbHeld),
        caller_transaction_xid: 5,
    };
    let refused = CallerRerunOutcome::Refused(TaskRerunRefusal::SourceCompleted {
        source_task_run_id: Uuid::from_u128(2),
    });

    assert_eq!(outcome_task_run_id(&written), Some(first_run));
    assert_eq!(outcome_task_run_id(&deferred), Some(first_run));
    assert_eq!(outcome_task_run_id(&refused), None);
}
