//! Tests of the ending facts: a run in ending gives its stored end and policy;
//! a missing or unknown fact is a defect that names the run and the column,
//! never the `Cancelled` end or the `IncludeRunning` policy that the engine
//! once took in their place.

use uuid::Uuid;

use super::*;

const STATEMENT: &str = "run_ending_tests";

fn run() -> Uuid {
    Uuid::from_u128(0x0193_0000_0000_7000_8000_0000_0000_0042)
}

fn shape_reason(error: RowDecodeError) -> String {
    match error {
        RowDecodeError::Shape { statement, reason } => {
            assert_eq!(statement, STATEMENT);
            reason
        }
        other @ (RowDecodeError::NoRow { .. } | RowDecodeError::Column { .. }) => {
            panic!("expected a shape error, got {other}")
        }
    }
}

#[test]
fn a_run_in_ending_gives_its_stored_end_and_policy() {
    for (state, end, policy) in [
        (
            4,
            WorkflowRunState::Failed,
            EndingTaskPolicy::WaitingOrClaimedOnly,
        ),
        (
            4,
            WorkflowRunState::Completed,
            EndingTaskPolicy::IncludeRunning,
        ),
        (
            5,
            WorkflowRunState::Expired,
            EndingTaskPolicy::IncludeRunning,
        ),
        (
            4,
            WorkflowRunState::Cancelled,
            EndingTaskPolicy::WaitingOrClaimedOnly,
        ),
    ] {
        let facts = EndingFacts::of_run(
            STATEMENT,
            run(),
            state,
            Some(end.to_db_code()),
            Some(policy.to_db_code()),
        )
        .expect("the facts of a run in ending");
        assert_eq!(facts.intended_end(), end);
        assert_eq!(facts.task_policy(), policy);
    }
}

#[test]
fn a_run_in_ending_without_its_end_is_a_defect_not_a_cancelled_end() {
    let reason = shape_reason(
        EndingFacts::of_run(
            STATEMENT,
            run(),
            4,
            None,
            Some(EndingTaskPolicy::WaitingOrClaimedOnly.to_db_code()),
        )
        .expect_err("no end"),
    );
    assert!(reason.contains(&run().to_string()), "{reason}");
    assert!(reason.contains("no intended_end"), "{reason}");
}

#[test]
fn a_run_in_ending_without_its_policy_is_a_defect_not_include_running() {
    let reason = shape_reason(
        EndingFacts::of_run(
            STATEMENT,
            run(),
            5,
            Some(WorkflowRunState::Failed.to_db_code()),
            None,
        )
        .expect_err("no policy"),
    );
    assert!(reason.contains(&run().to_string()), "{reason}");
    assert!(reason.contains("no ending_task_policy"), "{reason}");
}

#[test]
fn an_intended_end_that_is_no_end_state_is_a_defect() {
    for code in [4, 6, 11, 0] {
        let reason = shape_reason(
            EndingFacts::of_run(STATEMENT, run(), 4, Some(code), Some(2)).expect_err("no end"),
        );
        assert!(reason.contains(&format!("intended_end {code}")), "{reason}");
    }
}

#[test]
fn a_policy_outside_its_check_is_a_defect() {
    let reason = shape_reason(
        EndingFacts::of_run(STATEMENT, run(), 4, Some(8), Some(3)).expect_err("no policy"),
    );
    assert!(reason.contains("ending_task_policy 3"), "{reason}");
}

#[test]
fn a_run_outside_ending_has_no_ending_facts() {
    for state in [1, 2, 3, 6, 7, 8, 9, 10, 11] {
        let reason = shape_reason(
            EndingFacts::of_run(STATEMENT, run(), state, Some(9), Some(2)).expect_err("not ending"),
        );
        assert!(reason.contains(&format!("in state {state}")), "{reason}");
    }
}

#[test]
fn an_ending_command_gives_its_stored_policy() {
    for policy in EndingTaskPolicy::ALL {
        assert_eq!(
            ending_command_policy(STATEMENT, run(), 7, Some(policy.to_db_code()))
                .expect("a policy"),
            policy
        );
    }
}

#[test]
fn an_ending_command_without_its_policy_is_a_defect_not_include_running() {
    let reason =
        shape_reason(ending_command_policy(STATEMENT, run(), 7, None).expect_err("no policy"));
    assert!(reason.contains("inbox item 7"), "{reason}");
    assert!(reason.contains(&run().to_string()), "{reason}");
}

#[test]
fn an_ending_command_policy_outside_its_check_is_a_defect() {
    let reason =
        shape_reason(ending_command_policy(STATEMENT, run(), 7, Some(0)).expect_err("no policy"));
    assert!(reason.contains("ending_task_policy 0"), "{reason}");
}
