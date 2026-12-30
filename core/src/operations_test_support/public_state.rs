//! Helpers of the tests of `broker::public_state`.

use crate::operations::wire::families::attempts::relayed::read_reply;
use crate::operations::wire::run::encode_answer;
use crate::operations::wire::WireReply;
use chrono::{DateTime, TimeZone, Utc};
use perennial_core_model::catalog::BuiltInCode;
use perennial_core_model::core::id_texts::QuarantineId;
use perennial_core_model::core::value_codec::{CodecRole, CodecRoot, ValueErased};
use perennial_core_model::refusal::{RunId, WorkflowRunId};
use perennial_core_model::wire::code::WireCode;
use perennial_core_model::wire::read::{ReadFailure, ReadWire, Reader, ShapeCause, ValueArea};
use perennial_core_model::wire::write::WriteWire;
use perennial_core_store::broker::public_state::{
    OperationKey, PublicLiveAttempt, PublicLiveWakeUp, PublicQuarantine, PublicRunOrigin,
    PublicTaskRunEnd, PublicTaskRunFacts, PublicTaskRunLifecycle, PublicTaskRunState,
    PublicWorkflowRunEnd, PublicWorkflowRunFacts, PublicWorkflowRunState,
};
use perennial_core_store::feed::event::TaskRunEndCause;
use perennial_core_store::history::reads::detail::{DecodedValue, RunKeyText, RunQueue};
use serde_json::json;
use std::fmt::Debug;
use uuid::Uuid;

pub(crate) fn id(number: u128) -> Uuid {
    Uuid::from_u128(number)
}

pub(crate) fn at(seconds: i64) -> DateTime<Utc> {
    Utc.timestamp_opt(1_700_000_000 + seconds, 0)
        .single()
        .expect("a time")
}

/// The variant `index` of a stored enum.
pub(crate) fn any<T: WireCode>(index: usize) -> T {
    T::VARIANTS[index % T::VARIANTS.len()]
}

pub(crate) fn erased() -> ValueErased {
    ValueErased {
        role: any::<CodecRole>(2),
        root: CodecRoot::task_run(id(77)),
    }
}

/// The answer written, read back through the reply of the parent.
pub(crate) fn round_trip<A: WriteWire + ReadWire + PartialEq + Debug>(answer: &A) {
    let written = encode_answer(answer);
    let reply = WireReply::Answered {
        meta: serde_json::to_vec(&json!({ "answer": written.json })).expect("writes"),
        values: written.values,
    };
    let Ok(read) = read_reply::<A>(reply) else {
        panic!("the answer {answer:?} reads back");
    };
    assert_eq!(&read, answer);
}

/// The failure of reading `document` as `A`.
pub(crate) fn read_failure_of<A: ReadWire + Debug>(document: &serde_json::Value) -> ReadFailure {
    let reader = Reader::root(document, ValueArea::new(&[]));
    match A::read(&reader) {
        Err(failure) => failure,
        Ok(read) => panic!("the document reads as {read:?}"),
    }
}

pub(crate) fn shape_cause_of(failure: ReadFailure) -> ShapeCause {
    match failure {
        ReadFailure::Shape(shape) => shape.cause,
        ReadFailure::Value(refused) => panic!("a value refusal: {refused:?}"),
    }
}

pub(crate) fn task_facts_with_every_fact() -> PublicTaskRunFacts {
    PublicTaskRunFacts {
        task_run_id: id(1),
        task_name: "orders.charge".to_owned(),
        queue: RunQueue::Named("payments".to_owned()),
        operation_key: OperationKey::of_chain_root(id(9)),
        idempotency_key: Some(RunKeyText::Decoded("invoice-9".to_owned())),
        priority: 7,
        max_attempts: 3,
        origin: PublicRunOrigin::ScheduledFire {
            schedule: "nightly".to_owned(),
            fire_time: at(10),
        },
        invocation: any(0),
        trace_id: Some(trace_id(6)),
        sent_at: at(0),
        due_at: at(1),
        deadline: Some(at(100)),
        deadline_scope: Some(any(1)),
    }
}

pub(crate) fn live_attempt(populated: bool) -> PublicLiveAttempt {
    let some = |seconds: i64| populated.then(|| at(seconds));
    PublicLiveAttempt {
        state: any(2),
        state_code: any(3),
        attempt: 2,
        claims: 1,
        suspect_count: 0,
        due_at: at(1),
        arrives_at: some(2),
        parked_at: some(3),
        claimed_at: some(4),
        begun_at: some(5),
        lease_until: some(6),
        stop_requested_at: some(7),
        stop_cause: populated.then(|| any(1)),
        worker_id: populated.then_some(12),
        deadline: some(8),
    }
}

pub(crate) fn task_end(populated: bool, cause: TaskRunEndCause) -> PublicTaskRunEnd {
    let some = |seconds: i64| populated.then(|| at(seconds));
    PublicTaskRunEnd {
        task_run_id: id(1),
        origin: any(1),
        outcome: any(1),
        ended_by: any(1),
        ended_at: at(50),
        final_attempt: populated.then_some(3),
        claims: populated.then_some(2),
        worker_id: populated.then_some(12),
        claimed_at: some(4),
        began_at: some(5),
        ended_how: populated.then_some(BuiltInCode::AttemptCrashedItsChildProcess),
        exit_kind: populated.then(|| any(1)),
        exit_value: populated.then_some(-9),
        cause,
        error_code: populated.then(|| "CARD_DECLINED".to_owned()),
        error_message: populated.then(|| "the card was declined".to_owned()),
        result: populated.then(|| DecodedValue::Decoded(b"{\"paid\":true}".to_vec())),
        error_data: populated.then(|| DecodedValue::Erased(erased())),
    }
}

pub(crate) fn task_state(
    facts: PublicTaskRunFacts,
    state: PublicTaskRunLifecycle,
) -> PublicTaskRunState {
    PublicTaskRunState {
        run: facts,
        state,
        limit_place: any(1),
    }
}

/// The state of a live task run with every fact.
pub(crate) fn task_state_live_with_every_fact() -> PublicTaskRunState {
    task_state(
        task_facts_with_every_fact(),
        PublicTaskRunLifecycle::Live(live_attempt(true)),
    )
}

pub(crate) fn quarantine() -> PublicQuarantine {
    PublicQuarantine {
        id: QuarantineId::from_event_seq(41),
        reason: any(1),
        detail: "the step code raised: boom".to_owned(),
        since: at(30),
    }
}

pub(crate) fn trace_id(number: u128) -> perennial_core_model::core::trace_carrier::TraceIdHex {
    perennial_core_model::core::trace_carrier::TraceIdHex::of_uuid(id(number))
}

pub(crate) fn workflow_facts(populated: bool) -> PublicWorkflowRunFacts {
    let some = |seconds: i64| populated.then(|| at(seconds));
    PublicWorkflowRunFacts {
        workflow_run_id: id(1),
        root_workflow_run_id: id(2),
        workflow_name: "orders.fulfil".to_owned(),
        version: 2,
        form: any(1),
        origin: if populated {
            PublicRunOrigin::SentByRun {
                run: RunId::Workflow(WorkflowRunId::new(id(3))),
                step: Some(4),
            }
        } else {
            PublicRunOrigin::SentByCaller
        },
        idempotency_key: populated.then(|| RunKeyText::Decoded("key".to_owned())),
        depth: 1,
        state: any(2),
        state_code: any(2),
        allowed_commands: any_commands(populated),
        end_kind: populated.then(|| any(1)),
        limit_place: any(1),
        build_stage: populated.then(|| any(1)),
        segment: populated.then_some(3),
        segment_first_seq: populated.then_some(12),
        open_steps: 4,
        failed_steps: 1,
        pause_reason: populated.then(|| any(1)),
        pause_event_seq: populated.then_some(i64::MAX),
        quarantine: populated.then(quarantine),
        pending_version: populated.then_some(3),
        end_requested_at: some(20),
        intended_end: populated.then(|| any(1)),
        ending_task_policy: populated.then(|| any(1)),
        trace_id: populated.then(|| trace_id(10)),
        started_at: at(0),
        due_at: at(1),
        ended_at: some(40),
        ending_started_at: some(35),
        deadline: some(100),
        end_window_ends_at: some(60),
        wake_up_began_at: some(2),
        wake_up_worker_id: populated.then_some(12),
        wake_up_crash_count: 1,
        wake_up_suspect_count: 2,
    }
}

pub(crate) fn any_commands(populated: bool) -> Vec<perennial_core_model::catalog::WorkflowCommand> {
    match populated {
        true => (0..3).map(any).collect(),
        false => Vec::new(),
    }
}

pub(crate) fn wake_up() -> PublicLiveWakeUp {
    PublicLiveWakeUp {
        state: any(1),
        due_at: at(1),
        arrives_at: Some(at(2)),
        claimed_at: None,
        parked_at: Some(at(3)),
        deadline: None,
        worker_id: Some(5),
        priority: 3,
    }
}

pub(crate) fn workflow_state(populated: bool) -> PublicWorkflowRunState {
    PublicWorkflowRunState {
        run: workflow_facts(populated),
        live_wake_up: populated.then(wake_up),
        end: populated.then(|| PublicWorkflowRunEnd::Completed {
            value: Some(DecodedValue::Decoded(b"{\"n\":1}".to_vec())),
            ended_at: at(8),
        }),
    }
}
