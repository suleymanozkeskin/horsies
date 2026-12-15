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

#[test]
fn the_four_sibling_codes_are_members_with_a_core_origin() {
    use crate::catalog::CodeEnum;
    let wanted = [
        "NODE_VALUE_NOT_REQUIRED_BY_WAITS_FOR",
        "QUORUM_NOT_ABOVE_ZERO",
        "POOLER_SESSION_URL_EQUALS_DATABASE_URL",
        "DURATION_NOT_WHOLE_MICROSECONDS",
    ];
    for text in wanted {
        let code = CheckProblemCode::VARIANTS
            .iter()
            .find(|code| CodeEnum::wire_value(*code) == text)
            .unwrap_or_else(|| panic!("{text} is a member"));
        assert_eq!(code.origin(), CheckOrigin::CoreStatic, "{text}");
    }
}

#[test]
fn the_nesting_walk_depth_is_the_depth_that_a_run_can_reach() {
    assert_eq!(
        i64::from(CHILD_NESTING_WALK_DEPTH_MAXIMUM),
        i64::from(crate::workflow_engine::start::MAX_SUBWORKFLOW_DEPTH)
    );
}

#[test]
fn the_codes_with_a_host_language_fact_are_client_rules() {
    for code in [
        CheckProblemCode::ChildNestingCannotEnd,
        CheckProblemCode::SignalPayloadIsEndRequest,
        CheckProblemCode::SignalReplyOnGraph,
        CheckProblemCode::InlineStepHasDeadline,
        CheckProblemCode::InlineStepHasPriority,
    ] {
        assert_eq!(code.origin(), CheckOrigin::Client, "{code:?}");
    }
}

#[test]
fn every_code_has_exactly_one_origin_and_the_origins_split_the_catalog() {
    use crate::catalog::CodeEnum;
    let all = CheckProblemCode::VARIANTS;
    assert_eq!(all.len(), 134);
    let count = |origin: CheckOrigin| all.iter().filter(|code| code.origin() == origin).count();
    assert_eq!(count(CheckOrigin::CoreStatic), 72);
    assert_eq!(count(CheckOrigin::Client), 31);
    // 27 live codes of the first design and the 4 codes of the live check that were added.
    assert_eq!(count(CheckOrigin::Live), 31);
    assert_eq!(
        count(CheckOrigin::CoreStatic) + count(CheckOrigin::Client) + count(CheckOrigin::Live),
        all.len()
    );
    let mut wire: Vec<&str> = all.iter().map(|code| CodeEnum::wire_value(code)).collect();
    wire.sort_unstable();
    wire.dedup();
    assert_eq!(wire.len(), 134);
}

fn host_problem(code: CheckProblemCode, subject: &str) -> CheckProblem {
    CheckProblem::new(code, CheckSeverity::Problem, subject, "d")
}

#[test]
fn merged_problems_have_one_order_whatever_the_order_of_the_host_problems() {
    let core = vec![host_problem(CheckProblemCode::NameInvalid, "b")];
    let first = host_problem(CheckProblemCode::NodeInputTypeMismatch, "x");
    let second = host_problem(CheckProblemCode::AppImportRaised, "y");
    let one = merge_problems(core.clone(), vec![first.clone(), second.clone()]);
    let other = merge_problems(core, vec![second, first]);
    assert_eq!(one, other);
    assert_eq!(one.len(), 3);
}

#[test]
fn the_same_problem_found_twice_is_listed_once() {
    let problem = host_problem(CheckProblemCode::NameInvalid, "b");
    assert_eq!(
        merge_problems(vec![problem.clone()], vec![problem]).len(),
        1
    );
}

/// `as_text` is a `const fn` and gives the wire text of the member.
#[test]
fn a_check_problem_code_gives_its_text_in_a_const_context() {
    use crate::catalog::CodeEnum;
    const TEXT: &str = CheckProblemCode::RetryPolicyHasNoCodes.as_text();
    assert_eq!(TEXT, "RETRY_POLICY_HAS_NO_CODES");
    for code in CheckProblemCode::VARIANTS {
        assert_eq!(code.as_text(), CodeEnum::wire_value(code));
    }
}
