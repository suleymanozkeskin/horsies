//! The public state of a run: each record and each union reads back from the
//! wire form that its writer gives, and a reader refuses a member that its
//! type does not hold.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::fmt::Debug;

use chrono::{DateTime, TimeZone, Utc};
use serde_json::json;
use uuid::Uuid;

use super::{
    OperationKey, PublicLiveAttempt, PublicLiveWakeUp, PublicQuarantine, PublicRunOrigin,
    PublicTaskRunEnd, PublicTaskRunFacts, PublicTaskRunLifecycle, PublicTaskRunState,
    PublicWorkflowRunEnd, PublicWorkflowRunFacts, PublicWorkflowRunState,
};
use crate::broker::workflow_reads::StepFailureCode;
use crate::feed::event::{DeclaredErrorCode, TaskRunEndCause};
use crate::history::reads::detail::{DecodedValue, RunKeyText, RunQueue};
use crate::operations::wire::families::attempts::relayed::read_reply;
use crate::operations::wire::run::encode_answer;
use crate::operations::wire::WireReply;
use perennial_core_model::catalog::{
    BuiltInCode, CancelCause, DeadlineCause, EndedBy, WorkflowFailureCause,
};
use perennial_core_model::core::id_texts::QuarantineId;
use perennial_core_model::core::task::error::ErrorCodeText;
use perennial_core_model::core::value_codec::{CodecRole, CodecRoot, ValueErased};
use perennial_core_model::refusal::{RunId, TaskRunId, WorkflowRunId};
use perennial_core_model::wire::code::WireCode;
use perennial_core_model::wire::read::{ReadFailure, ReadWire, Reader, ShapeCause, ValueArea};
use perennial_core_model::wire::write::WriteWire;

pub(super) fn id(number: u128) -> Uuid {
    Uuid::from_u128(number)
}

pub(super) fn at(seconds: i64) -> DateTime<Utc> {
    Utc.timestamp_opt(1_700_000_000 + seconds, 0)
        .single()
        .expect("a time")
}

/// The variant `index` of a stored enum.
pub(super) fn any<T: WireCode>(index: usize) -> T {
    T::VARIANTS[index % T::VARIANTS.len()]
}

pub(super) fn erased() -> ValueErased {
    ValueErased {
        role: any::<CodecRole>(2),
        root: CodecRoot::task_run(id(77)),
    }
}

/// The answer written, read back through the reply of the parent.
pub(super) fn round_trip<A: WriteWire + ReadWire + PartialEq + Debug>(answer: &A) {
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
pub(super) fn read_failure_of<A: ReadWire + Debug>(document: &serde_json::Value) -> ReadFailure {
    let reader = Reader::root(document, ValueArea::new(&[]));
    match A::read(&reader) {
        Err(failure) => failure,
        Ok(read) => panic!("the document reads as {read:?}"),
    }
}

pub(super) fn shape_cause_of(failure: ReadFailure) -> ShapeCause {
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

fn task_facts_with_no_optional_fact() -> PublicTaskRunFacts {
    PublicTaskRunFacts {
        task_run_id: id(1),
        task_name: "orders.charge".to_owned(),
        queue: RunQueue::InlineStep,
        operation_key: OperationKey::of_chain_root(id(1)),
        idempotency_key: None,
        priority: 0,
        max_attempts: 1,
        origin: PublicRunOrigin::SentByCaller,
        invocation: any(1),
        trace_id: None,
        sent_at: at(0),
        due_at: at(0),
        deadline: None,
        deadline_scope: None,
    }
}

fn live_attempt(populated: bool) -> PublicLiveAttempt {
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

pub(super) fn task_end(populated: bool, cause: TaskRunEndCause) -> PublicTaskRunEnd {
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

fn task_state(facts: PublicTaskRunFacts, state: PublicTaskRunLifecycle) -> PublicTaskRunState {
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

#[test]
fn a_live_task_run_with_every_fact_reads_back_as_written() {
    let state = task_state(
        task_facts_with_every_fact(),
        PublicTaskRunLifecycle::Live(live_attempt(true)),
    );
    round_trip(&state);
}

#[test]
fn a_live_task_run_with_no_optional_fact_reads_back_as_written() {
    let state = task_state(
        task_facts_with_no_optional_fact(),
        PublicTaskRunLifecycle::Live(live_attempt(false)),
    );
    round_trip(&state);
}

#[test]
fn an_ended_task_run_reads_back_as_written_for_each_cause_of_its_end() {
    let causes = [
        TaskRunEndCause::NoCause,
        TaskRunEndCause::BuiltIn(BuiltInCode::TaskTimeout),
        TaskRunEndCause::Cancel(any::<CancelCause>(0)),
        TaskRunEndCause::StoppedAtStopRequest,
        TaskRunEndCause::Deadline(any::<DeadlineCause>(0)),
        TaskRunEndCause::DeclaredError(DeclaredErrorCode {
            code: ErrorCodeText::parse("CARD_DECLINED").expect("a code"),
        }),
    ];
    for cause in causes {
        for populated in [true, false] {
            let end = task_end(populated, cause.clone());
            let state = task_state(
                task_facts_with_every_fact(),
                PublicTaskRunLifecycle::Ended(Box::new(end)),
            );
            round_trip(&state);
        }
    }
}

#[test]
fn a_stored_value_that_the_codec_erased_reads_back_as_erased() {
    let mut end = task_end(true, TaskRunEndCause::NoCause);
    end.result = Some(DecodedValue::Erased(erased()));
    let mut facts = task_facts_with_every_fact();
    facts.idempotency_key = Some(RunKeyText::Erased(erased()));
    let state = task_state(facts, PublicTaskRunLifecycle::Ended(Box::new(end)));
    round_trip(&state);
}

pub(super) fn quarantine() -> PublicQuarantine {
    PublicQuarantine {
        id: QuarantineId::from_event_seq(41),
        reason: any(1),
        detail: "the step code raised: boom".to_owned(),
        since: at(30),
    }
}

fn trace_id(number: u128) -> perennial_core_model::core::trace_carrier::TraceIdHex {
    perennial_core_model::core::trace_carrier::TraceIdHex::of_uuid(id(number))
}

fn workflow_facts(populated: bool) -> PublicWorkflowRunFacts {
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

fn any_commands(populated: bool) -> Vec<perennial_core_model::catalog::WorkflowCommand> {
    match populated {
        true => (0..3).map(any).collect(),
        false => Vec::new(),
    }
}

fn wake_up() -> PublicLiveWakeUp {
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

pub(super) fn workflow_state(populated: bool) -> PublicWorkflowRunState {
    PublicWorkflowRunState {
        run: workflow_facts(populated),
        live_wake_up: populated.then(wake_up),
        end: populated.then(|| PublicWorkflowRunEnd::Completed {
            value: Some(DecodedValue::Decoded(b"{\"n\":1}".to_vec())),
            ended_at: at(8),
        }),
    }
}

#[test]
fn a_workflow_run_with_every_fact_reads_back_as_written() {
    round_trip(&workflow_state(true));
}

#[test]
fn a_workflow_run_with_no_optional_fact_reads_back_as_written() {
    round_trip(&workflow_state(false));
}

#[test]
fn a_workflow_run_reads_back_as_written_for_each_variant_of_its_typed_end() {
    let ends = [
        PublicWorkflowRunEnd::Completed {
            value: Some(DecodedValue::Decoded(b"{\"n\":1}".to_vec())),
            ended_at: at(1),
        },
        PublicWorkflowRunEnd::Completed {
            value: None,
            ended_at: at(2),
        },
        PublicWorkflowRunEnd::Failed {
            code: "CARD_DECLINED".to_owned(),
            message: Some("declined".to_owned()),
            data: Some(DecodedValue::Decoded(b"{}".to_vec())),
            ended_at: at(3),
        },
        PublicWorkflowRunEnd::SystemFailure {
            code: StepFailureCode::BuiltIn(BuiltInCode::TaskTimeout),
            message: Some("timed out".to_owned()),
            ended_at: at(4),
        },
        PublicWorkflowRunEnd::SystemFailure {
            code: StepFailureCode::Workflow(WorkflowFailureCause::FailedByOperator),
            message: Some("stuck".to_owned()),
            ended_at: at(5),
        },
        PublicWorkflowRunEnd::Cancelled {
            cause: any::<CancelCause>(0),
            ended_at: at(6),
        },
        PublicWorkflowRunEnd::DeadlinePassed {
            cause: any::<DeadlineCause>(0),
            ended_at: at(7),
        },
        PublicWorkflowRunEnd::EndJoinNotMet {
            not_completed: vec!["pack".to_owned(), "ship".to_owned()],
            total: 5,
            ended_at: at(8),
        },
        PublicWorkflowRunEnd::EndJoinNotMetErased {
            erased: ValueErased {
                role: CodecRole::ErrorData,
                root: CodecRoot::workflow_run(id(9)),
            },
            ended_at: at(9),
        },
    ];
    for end in ends {
        let mut state = workflow_state(true);
        state.end = Some(end);
        round_trip(&state);
    }
}

#[test]
fn a_state_member_with_a_text_of_no_variant_is_a_shape_failure() {
    let written = encode_answer(&task_state(
        task_facts_with_every_fact(),
        PublicTaskRunLifecycle::Live(live_attempt(true)),
    ));
    let mut document = written.json;
    document["run"]["invocation"] = json!("NOT_AN_INVOCATION");
    let cause = shape_cause_of(read_failure_of::<PublicTaskRunState>(&document));
    assert_eq!(cause, ShapeCause::VariantUnknown);
}

#[test]
fn a_public_run_origin_reads_back_as_written_for_each_variant() {
    let origins = [
        PublicRunOrigin::SentByCaller,
        PublicRunOrigin::ScheduledFire {
            schedule: "nightly".to_owned(),
            fire_time: at(10),
        },
        PublicRunOrigin::SentByRun {
            run: RunId::Workflow(WorkflowRunId::new(id(3))),
            step: Some(2),
        },
        PublicRunOrigin::SentByRun {
            run: RunId::Task(TaskRunId::new(id(4))),
            step: None,
        },
        PublicRunOrigin::RerunOf {
            source: RunId::Task(TaskRunId::new(id(5))),
        },
        PublicRunOrigin::RerunOf {
            source: RunId::Workflow(WorkflowRunId::new(id(6))),
        },
        PublicRunOrigin::EndHookOf {
            run: WorkflowRunId::new(id(7)),
            step: None,
        },
        PublicRunOrigin::EndHookOf {
            run: WorkflowRunId::new(id(8)),
            step: Some(3),
        },
    ];
    for origin in origins {
        let mut task = task_facts_with_every_fact();
        task.origin = origin.clone();
        round_trip(&task_state(
            task,
            PublicTaskRunLifecycle::Live(live_attempt(true)),
        ));
        let mut wf = workflow_state(true);
        wf.run.origin = origin;
        round_trip(&wf);
    }
    for ended_by in EndedBy::ALL {
        let mut end = task_end(true, TaskRunEndCause::NoCause);
        end.ended_by = ended_by;
        round_trip(&task_state(
            task_facts_with_every_fact(),
            PublicTaskRunLifecycle::Ended(Box::new(end)),
        ));
    }
}

#[test]
fn an_operation_key_that_is_no_hyphenated_id_is_a_shape_failure() {
    let written = encode_answer(&task_state(
        task_facts_with_every_fact(),
        PublicTaskRunLifecycle::Live(live_attempt(true)),
    ));
    let mut document = written.json;
    document["run"]["operation_key"] = json!("not-an-id");
    let cause = shape_cause_of(read_failure_of::<PublicTaskRunState>(&document));
    assert_eq!(cause, ShapeCause::UuidMalformed);
}

#[test]
fn a_declared_error_code_that_is_no_error_code_is_a_shape_failure() {
    let document = json!({ "code": "not an error code" });
    let cause = shape_cause_of(read_failure_of::<DeclaredErrorCode>(&document));
    assert_eq!(cause, ShapeCause::TextNotOfItsType);
}

#[test]
fn a_member_that_the_state_does_not_have_is_a_shape_failure() {
    let written = encode_answer(&task_state(
        task_facts_with_every_fact(),
        PublicTaskRunLifecycle::Live(live_attempt(true)),
    ));
    let mut document = written.json;
    document["run"]["xact_id"] = json!("12");
    let cause = shape_cause_of(read_failure_of::<PublicTaskRunState>(&document));
    assert_eq!(cause, ShapeCause::MemberUnknown);
}

#[test]
fn an_ended_run_that_was_sent_with_a_run_limit_has_released_its_place() {
    use super::task::ended_limit_place;
    use perennial_core_model::catalog::LimitPlace;
    assert_eq!(ended_limit_place(Some(3)), LimitPlace::PlaceReleased);
    assert_eq!(ended_limit_place(None), LimitPlace::NoRunLimit);
}
