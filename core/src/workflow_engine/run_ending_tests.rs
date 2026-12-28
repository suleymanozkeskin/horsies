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

/// The baseline that holds `perennial_enter_workflow_ending`.
const WORKFLOW_FUNCTIONS_SQL: &str = include_str!("../../baseline/0005_workflow_functions.sql");

/// The status texts that `perennial_enter_workflow_ending` returns, read from
/// its body in the baseline: the source of truth of its answers.
fn enter_ending_statuses() -> std::collections::BTreeSet<String> {
    let start = WORKFLOW_FUNCTIONS_SQL
        .find("CREATE FUNCTION perennial_enter_workflow_ending(")
        .expect("the baseline defines perennial_enter_workflow_ending");
    let body = &WORKFLOW_FUNCTIONS_SQL[start..];
    let end = body
        .find("$perennial$;")
        .expect("the function body ends with its dollar quote");
    body[..end]
        .split("RETURN '")
        .skip(1)
        .map(|rest| {
            let close = rest.find('\'').expect("a status text ends with a quote");
            rest[..close].to_owned()
        })
        .collect()
}

#[test]
fn every_answer_of_the_enter_ending_function_reads_as_its_own_variant() {
    let statuses = enter_ending_statuses();
    assert_eq!(statuses.len(), 5, "the function answers {statuses:?}");
    let mut answers = std::collections::BTreeSet::new();
    for status in &statuses {
        let answer = EnterEndingAnswer::of_status(STATEMENT, run(), status)
            .unwrap_or_else(|error| panic!("{status}: {error}"));
        assert!(
            answers.insert(format!("{answer:?}")),
            "{status} reads as {answer:?}, which another status gives too"
        );
    }
    assert_eq!(
        EnterEndingAnswer::of_status(STATEMENT, run(), "ENDING").ok(),
        Some(EnterEndingAnswer::Entered)
    );
    assert_eq!(
        EnterEndingAnswer::of_status(STATEMENT, run(), "POLICY_WIDENED").ok(),
        Some(EnterEndingAnswer::PolicyWidened)
    );
    assert_eq!(
        EnterEndingAnswer::of_status(STATEMENT, run(), "ALREADY_ENDING").ok(),
        Some(EnterEndingAnswer::AlreadyEnding)
    );
}

#[test]
fn an_enter_ending_answer_outside_the_function_is_a_contract_defect() {
    let error = EnterEndingAnswer::of_status(STATEMENT, run(), "ENDED")
        .expect_err("ENDED is no answer of the function");
    let BrokerError::TerminalizationContract(breach) = &error else {
        panic!("expected a terminalization contract error, got {error}");
    };
    let text = breach.to_string();
    assert!(text.contains(STATEMENT), "{text}");
    assert!(text.contains(&run().to_string()), "{text}");
    assert!(text.contains("\"ENDED\""), "{text}");
}

#[test]
fn an_answer_that_the_locked_row_does_not_give_is_a_contract_defect() {
    for (answer, expected) in [
        (EnterEndingAnswer::AlreadyEnding, EnterEndingAnswer::Entered),
        (EnterEndingAnswer::AlreadyEnded, EnterEndingAnswer::Entered),
        (EnterEndingAnswer::RunAbsent, EnterEndingAnswer::Entered),
        (
            EnterEndingAnswer::AlreadyEnding,
            EnterEndingAnswer::PolicyWidened,
        ),
        (EnterEndingAnswer::Entered, EnterEndingAnswer::PolicyWidened),
    ] {
        let refused = answer.require(expected, STATEMENT, run());
        let Err(BrokerError::TerminalizationContract(breach)) = &refused else {
            panic!("{answer:?} where {expected:?} is due: got {refused:?}");
        };
        let text = breach.to_string();
        assert!(text.contains(&format!("{answer:?}")), "{text}");
        assert!(text.contains(&format!("{expected:?}")), "{text}");
        assert!(text.contains(&run().to_string()), "{text}");
    }
    for expected in [EnterEndingAnswer::Entered, EnterEndingAnswer::PolicyWidened] {
        assert!(expected.require(expected, STATEMENT, run()).is_ok());
    }
}
