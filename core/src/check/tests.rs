//! Tests of the check types: the bounded texts and the lists of problems.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::*;

#[test]
fn a_check_text_within_its_bound_stays_and_one_above_it_is_cut_with_the_mark() {
    let exact = "a".repeat(CHECK_TEXT_MAXIMUM_BYTES);
    assert_eq!(CheckText::new(&exact).as_str(), exact);
    let cut = CheckText::new(&"b".repeat(CHECK_TEXT_MAXIMUM_BYTES + 1));
    assert_eq!(cut.as_str().len(), CHECK_TEXT_MAXIMUM_BYTES);
    assert!(cut.as_str().ends_with(" [truncated]"));
}

fn problem(subject: &str) -> CheckProblem {
    CheckProblem::new(
        CheckProblemCode::NodeIdRepeated,
        CheckSeverity::Problem,
        subject,
        "detail",
    )
}

#[test]
fn a_problem_keeps_its_code_severity_subject_and_detail() {
    let built = CheckProblem::new(
        CheckProblemCode::SynchronousReplicationOff,
        CheckSeverity::Finding,
        "server",
        "synchronous_commit is off",
    );
    assert_eq!(built.code, CheckProblemCode::SynchronousReplicationOff);
    assert_eq!(built.severity, CheckSeverity::Finding);
    assert_eq!(built.subject.as_str(), "server");
    assert_eq!(built.detail.as_str(), "synchronous_commit is off");
}

#[test]
fn a_list_of_problems_names_at_least_one_and_at_most_the_bound() {
    assert_eq!(ProblemList::new(Vec::new()), Err(ProblemListRefused::Empty));
    assert!(ProblemList::new(vec![problem("a")]).is_ok());
    let at_bound = vec![problem("a"); CHECK_PROBLEM_LIST_MAXIMUM];
    assert!(ProblemList::new(at_bound).is_ok());
    let above = vec![problem("a"); CHECK_PROBLEM_LIST_MAXIMUM + 1];
    assert_eq!(
        ProblemList::new(above),
        Err(ProblemListRefused::AboveMaximum {
            given: CHECK_PROBLEM_LIST_MAXIMUM + 1
        })
    );
}

#[test]
fn the_first_problems_of_a_longer_list_are_kept_and_the_rest_is_counted() {
    let mut problems = vec![problem("first")];
    problems.extend(vec![problem("later"); CHECK_PROBLEM_LIST_MAXIMUM + 4]);
    let (list, omitted) = ProblemList::first_of(problems).expect("the list has problems");
    assert_eq!(list.problems().len(), CHECK_PROBLEM_LIST_MAXIMUM);
    assert_eq!(list.problems()[0].subject.as_str(), "first");
    assert_eq!(omitted, OmittedProblems(5));
    assert_eq!(
        ProblemList::first_of(Vec::new()),
        Err(ProblemListRefused::Empty)
    );
}

#[test]
fn the_four_new_live_check_codes_of_the_live_check_are_members() {
    let wanted = [
        "GRAPH_BUILDER_REMOVED_WITH_UNBUILT_RUNS",
        "APP_DATABASE_IS_HORSIES_DATABASE",
        "APP_DATABASE_UNREADABLE",
        "SERVER_CONNECTION_LIMIT_UNREADABLE",
    ];
    for text in wanted {
        let found = <CheckProblemCode as crate::catalog::CodeEnum>::VARIANTS
            .iter()
            .any(|code| crate::catalog::CodeEnum::wire_value(code) == text);
        assert!(found, "{text}");
    }
}
