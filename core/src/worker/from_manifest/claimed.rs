//! A begun attempt as the child pools take it: the conversion of the claim
//! pass's [`PreparedBegunAttempt`] into the pools' [`Claimed`] (the claimed
//! task and its input text).
//!
//! The conversion reads each stored value once: the stored options text
//! into [`perennial_core_model::core::task::retry::StoredOptions`], the trace carrier into a
//! [`RunTrace`], the trace id into a [`StoredTraceId`]. A decoded input that
//! is not UTF-8 text cannot reach a child ([`ChildRun::InputNotText`]); the
//! claim loop ends that attempt.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashMap;

use crate::worker::claim_pass::PreparedBegunAttempt;
use crate::worker::executor::protocol::is_carrier_object;
use crate::worker::executor::protocol::RunWorkflow;
use crate::worker::executor::protocol::TaskInputText;
use crate::worker::executor::slots::{Claimed, ClaimedTask, RetryFacts};
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::core::task::fencing::operation_chain_root;
use perennial_core_model::core::task::retry::{
    read_stored_options_bytes, StoredOptions, StoredOptionsCache,
};
use perennial_core_model::core::trace_carrier::StoredTraceId;
use perennial_core_model::core::value_codec::CodecRoot;
use perennial_core_model::events::{RunTrace, StepNumber, TraceCarrierText};
use perennial_core_store::workflow_engine::hooks::start::{
    ORIGIN_RUN_END_HOOK, ORIGIN_STEP_END_HOOK,
};

/// The names of the queues that the worker registered, by queue id. Only
/// the builder builds it, from the registration.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct QueueNames(HashMap<i16, String>);

impl QueueNames {
    /// The names of `ids` (queue name to queue id, as the registration
    /// returns them). Pure.
    pub(crate) fn of_registered(ids: &HashMap<String, i16>) -> QueueNames {
        QueueNames(
            ids.iter()
                .map(|(name, queue_id)| (*queue_id, name.clone()))
                .collect(),
        )
    }

    /// The ids of the queues that the worker registered, in id order.
    pub(crate) fn ids(&self) -> Vec<i16> {
        let mut ids: Vec<i16> = self.0.keys().copied().collect();
        ids.sort_unstable();
        ids
    }

    /// The name of the queue `queue_id`, when the worker registered it.
    pub(crate) fn get(&self, queue_id: i16) -> Option<&str> {
        self.0.get(&queue_id).map(String::as_str)
    }

    /// The name of the queue `queue_id`.
    ///
    /// # Panics
    ///
    /// When the worker registered no queue of that id: the claim reads only
    /// the routes of the worker's own queues, so such an id is a defect.
    fn name_of(&self, queue_id: i16, attempt: &PreparedBegunAttempt) -> String {
        match self.0.get(&queue_id) {
            Some(name) => name.clone(),
            None => panic!(
                "the claimed attempt of task run {} names queue id {queue_id}, which this worker \
                 did not register",
                attempt.task_run_id
            ),
        }
    }
}

/// A begun attempt, read for the child pools.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum ChildRun {
    /// The task and its input text, for the pool of its class.
    Ready(Box<Claimed>),
    /// The decoded input is not UTF-8 text: no child can take it.
    InputNotText,
}

/// The child run of `attempt`, whose decoded input is `input`, with the
/// queue names `queues` and worker `options_cache`. The run takes the bytes
/// of the input. Pure.
pub(crate) fn child_run_of_cached(
    attempt: &PreparedBegunAttempt,
    input: Vec<u8>,
    queues: &QueueNames,
    options_cache: &StoredOptionsCache,
) -> ChildRun {
    let Ok(text) = String::from_utf8(input) else {
        return ChildRun::InputNotText;
    };
    ChildRun::Ready(Box::new(Claimed {
        task: claimed_task_of_cached(attempt, queues, options_cache),
        input: TaskInputText::new(text),
    }))
}

/// The child run of `attempt`, whose decoded input is `input`, with the
/// queue names `queues`. The run takes the bytes of the input. Pure.
pub(crate) fn child_run_of(
    attempt: &PreparedBegunAttempt,
    input: Vec<u8>,
    queues: &QueueNames,
) -> ChildRun {
    let Ok(text) = String::from_utf8(input) else {
        return ChildRun::InputNotText;
    };
    ChildRun::Ready(Box::new(Claimed {
        task: claimed_task_of(attempt, queues),
        input: TaskInputText::new(text),
    }))
}

/// The claimed task of `attempt`, reading options through `options_cache`. Pure.
pub(crate) fn claimed_task_of_cached(
    attempt: &PreparedBegunAttempt,
    queues: &QueueNames,
    options_cache: &StoredOptionsCache,
) -> ClaimedTask {
    claimed_task_with_options(
        attempt,
        queues,
        options_of_cached(options_cache, attempt.options_id, &attempt.options_encoded),
    )
}

/// The claimed task of `attempt`. Pure.
pub(crate) fn claimed_task_of(attempt: &PreparedBegunAttempt, queues: &QueueNames) -> ClaimedTask {
    claimed_task_with_options(attempt, queues, options_of(&attempt.options_encoded))
}

fn claimed_task_with_options(
    attempt: &PreparedBegunAttempt,
    queues: &QueueNames,
    options: StoredOptions,
) -> ClaimedTask {
    ClaimedTask {
        task_id: attempt.task_run_id,
        task_name: attempt.task_name.clone(),
        queue_name: queues.name_of(attempt.queue_id, attempt),
        claimed_at: attempt.claimed_at,
        claim_generation: attempt.claim_generation,
        begun_at: attempt.begun_at,
        retention_class_id: attempt.retention_class_id,
        origin: attempt.origin,
        execution: attempt.execution_mode,
        workflow: run_workflow_of(attempt),
        retry: RetryFacts {
            retry_count: i32::from(attempt.attempt) - 1,
            max_retries: i32::from(attempt.max_attempts) - 1,
        },
        options,
        trace: trace_of(attempt),
        trace_id: match attempt.trace_id {
            Some(trace_id) => StoredTraceId::TraceId(*trace_id.as_bytes()),
            None => StoredTraceId::NoTraceId,
        },
        tree_root: attempt.tree_root,
        key: attempt.key,
        operation_chain_root: operation_chain_root(
            attempt.rerun_root_task_run_id,
            attempt.task_run_id,
        ),
        lineage: attempt.lineage.clone(),
    }
}

/// The workflow node that the attempt is: a task run that names a workflow
/// run and a step number is a node of it, with the root workflow run of its
/// tree. A task run that an end hook started (`ORIGIN_STEP_END_HOOK`,
/// `ORIGIN_RUN_END_HOOK`) names the workflow run whose end started it and no
/// step number: it is no node of a workflow. Pure.
///
/// Defect (panics with its subject and cause): any other claim that names a
/// workflow run with no step number, a step number below 1, a tree that no
/// workflow run roots, or a step number with no workflow run. The begin of an
/// attempt gives back a task run whose row does not fit its origin, so no such
/// row comes here.
fn run_workflow_of(attempt: &PreparedBegunAttempt) -> RunWorkflow {
    match (attempt.workflow_run_id, attempt.step_seq, attempt.tree_root) {
        (None, None, _) => RunWorkflow::NotInWorkflow,
        (Some(_), None, _)
            if matches!(attempt.origin, ORIGIN_STEP_END_HOOK | ORIGIN_RUN_END_HOOK) =>
        {
            RunWorkflow::NotInWorkflow
        }
        (Some(workflow_id), Some(step_seq), CodecRoot::WorkflowRun(root)) => {
            let step_seq = u32::try_from(step_seq)
                .ok()
                .and_then(|number| StepNumber::try_from(number).ok())
                .unwrap_or_else(|| {
                    panic!(
                        "claim of task run {}: step number {step_seq} of its workflow node is \
                         below 1",
                        attempt.task_run_id
                    )
                });
            RunWorkflow::InWorkflow {
                workflow_id,
                step_seq,
                root_workflow_id: root.uuid(),
            }
        }
        (workflow_run_id, step_seq, tree_root) => panic!(
            "claim of task run {}: workflow run {workflow_run_id:?}, step number {step_seq:?} and \
             tree root {tree_root:?} do not describe one workflow node",
            attempt.task_run_id
        ),
    }
}

/// The stored options of the encoded options text, served through
/// `options_cache` keyed by `options_id`. Pure.
pub(super) fn options_of_cached(
    options_cache: &StoredOptionsCache,
    options_id: i32,
    encoded: &[u8],
) -> StoredOptions {
    (*options_cache.get_or_read(options_id, encoded)).clone()
}

/// The stored options of the encoded options text: unreadable when the
/// bytes are not UTF-8. Pure.
pub(super) fn options_of(encoded: &[u8]) -> StoredOptions {
    read_stored_options_bytes(encoded)
}

/// The trace carrier of the run frame: the stored carrier when it is one
/// JSON object of texts within the frame's bound, else none. A stored
/// carrier that the frame cannot carry is logged with the task run: the run
/// goes on without it.
fn trace_of(attempt: &PreparedBegunAttempt) -> RunTrace {
    let Some(stored) = &attempt.trace_carrier else {
        return RunTrace::NoCarrier;
    };
    match TraceCarrierText::new(stored.clone()) {
        Ok(text) if is_carrier_object(text.as_str()) => RunTrace::Carrier { text },
        Ok(_) | Err(_) => {
            let log = attempt.log();
            tracing::warn!(
                task_run_id = %attempt.task_run_id,
                attempt = log.attempt.get(),
                workflow_run_id = log.step.run_field(),
                step_seq = log.step.seq_field(),
                trace_id = log.trace_id.log_field(),
                "the stored trace carrier of the task run is not one JSON object of texts \
                 within the frame's bound; the attempt runs without it"
            );
            RunTrace::NoCarrier
        }
    }
}
