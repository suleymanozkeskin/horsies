//! The public state of a run: each record and each union reads back from the wire form that its writer gives, and a reader refuses a member that its type does not hold.

use crate::operations::wire::run::encode_answer;
use crate::operations_test_support::public_state::{
    any, at, erased, id, live_attempt, read_failure_of, round_trip, shape_cause_of, task_end,
    task_facts_with_every_fact, task_state, trace_id, workflow_state,
};
use perennial_core_model::catalog::{
    BuiltInCode, CancelCause, DeadlineCause, EndedBy, WorkflowFailureCause,
};
use perennial_core_model::core::task::error::ErrorCodeText;
use perennial_core_model::core::value_codec::{CodecRole, CodecRoot, ValueErased};
use perennial_core_model::refusal::{RunId, TaskRunId, WorkflowRunId};
use perennial_core_model::wire::read::ShapeCause;
use perennial_core_store::broker::public_state::{
    OperationKey, PublicRunOrigin, PublicTaskRunFacts, PublicTaskRunLifecycle, PublicTaskRunState,
    PublicWorkflowRunEnd,
};
use perennial_core_store::broker::workflow_reads::StepFailureCode;
use perennial_core_store::feed::event::{DeclaredErrorCode, TaskRunEndCause};
use perennial_core_store::history::reads::detail::{DecodedValue, RunKeyText, RunQueue};
use serde_json::json;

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
    use perennial_core_model::catalog::LimitPlace;
    use perennial_core_store::broker::public_state::task::ended_limit_place;
    assert_eq!(ended_limit_place(Some(3)), LimitPlace::PlaceReleased);
    assert_eq!(ended_limit_place(None), LimitPlace::NoRunLimit);
}
