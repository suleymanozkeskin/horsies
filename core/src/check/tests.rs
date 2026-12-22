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
        ProblemLocation::no_source(NoSourceCause::NotCaptured),
    )
}

#[test]
fn a_problem_keeps_its_code_severity_subject_detail_and_location() {
    let source = SourceLocation::new("app/app.py", 7, 3).expect("a source location");
    let built = CheckProblem::new(
        CheckProblemCode::SynchronousReplicationOff,
        CheckSeverity::Finding,
        "server",
        "synchronous_commit is off",
        ProblemLocation::at_source(source.clone()),
    );
    assert_eq!(built.code, CheckProblemCode::SynchronousReplicationOff);
    assert_eq!(built.severity, CheckSeverity::Finding);
    assert_eq!(built.subject.as_str(), "server");
    assert_eq!(built.detail.as_str(), "synchronous_commit is off");
    assert_eq!(built.location, ProblemLocation::at_source(source));
    assert_eq!(
        built.remedy(),
        "Set `synchronous_standby_names` and `synchronous_commit` on the server when commits must survive a failover."
    );
}

#[test]
fn a_source_location_refuses_an_empty_file_and_a_zero_line_or_column() {
    assert_eq!(
        SourceLocation::new("", 1, 1),
        Err(SourceLocationRefused::EmptyFile)
    );
    assert_eq!(
        SourceLocation::new("app.py", 0, 1),
        Err(SourceLocationRefused::ZeroLine)
    );
    assert_eq!(
        SourceLocation::new("app.py", 1, 0),
        Err(SourceLocationRefused::ZeroColumn)
    );
    let source = SourceLocation::new("app.py", 1, 1).expect("a source location");
    assert_eq!(source.file(), "app.py");
    assert_eq!(source.line(), 1);
    assert_eq!(source.column(), 1);
}

#[test]
fn every_problem_code_has_a_remedy_within_the_output_line_bound() {
    use crate::catalog::CodeEnum;
    for code in CheckProblemCode::VARIANTS {
        let remedy = code.remedy();
        assert!(!remedy.is_empty(), "{code:?} has no remedy");
        assert!(
            remedy.len() <= CHECK_REMEDY_MAXIMUM_BYTES,
            "{code:?} remedy is {} bytes, above {CHECK_REMEDY_MAXIMUM_BYTES}",
            remedy.len()
        );
        assert!(!remedy.contains('\n'), "{code:?} remedy has a newline");
    }
}

#[test]
fn every_problem_code_has_one_location_kind_and_the_kinds_split_the_catalog() {
    use crate::catalog::CodeEnum;
    use LocationKind as K;
    let all = CheckProblemCode::VARIANTS;
    let count = |kind: LocationKind| {
        all.iter()
            .filter(|code| code.location_kind() == kind)
            .count()
    };
    assert_eq!(count(K::Definition), 69);
    assert_eq!(count(K::Body), 25);
    assert_eq!(count(K::Node), 20);
    assert_eq!(count(K::Configuration), 19);
    assert_eq!(count(K::DefinitionsList), 4);
    assert_eq!(count(K::Import), 1);
    assert_eq!(count(K::RemovedFromThisBuild), 4);
    assert_eq!(count(K::ServerSetting), 5);
    assert_eq!(count(K::RuntimeState), 3);
    assert_eq!(count(K::BuildSetting), 1);
    let total = all.len();
    assert_eq!(
        count(K::Definition)
            + count(K::Body)
            + count(K::Node)
            + count(K::Configuration)
            + count(K::DefinitionsList)
            + count(K::Import)
            + count(K::RemovedFromThisBuild)
            + count(K::ServerSetting)
            + count(K::RuntimeState)
            + count(K::BuildSetting),
        total
    );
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
        CheckProblemCode::PanicStrategyIsAbort,
        CheckProblemCode::BodySourceNotAvailable,
    ] {
        assert_eq!(code.origin(), CheckOrigin::Client, "{code:?}");
    }
}

#[test]
fn every_code_has_exactly_one_origin_and_the_origins_split_the_catalog() {
    use crate::catalog::CodeEnum;
    let all = CheckProblemCode::VARIANTS;
    assert_eq!(all.len(), 151);
    let count = |origin: CheckOrigin| all.iter().filter(|code| code.origin() == origin).count();
    assert_eq!(count(CheckOrigin::CoreStatic), 86);
    assert_eq!(count(CheckOrigin::Client), 34);
    // 27 live codes of the first design and the 4 codes of the live check that were added.
    assert_eq!(count(CheckOrigin::Live), 31);
    assert_eq!(
        count(CheckOrigin::CoreStatic) + count(CheckOrigin::Client) + count(CheckOrigin::Live),
        all.len()
    );
    let mut wire: Vec<&str> = all.iter().map(|code| CodeEnum::wire_value(code)).collect();
    wire.sort_unstable();
    wire.dedup();
    assert_eq!(wire.len(), 151);
}

fn host_problem(code: CheckProblemCode, subject: &str) -> CheckProblem {
    CheckProblem::new(
        code,
        CheckSeverity::Problem,
        subject,
        "d",
        ProblemLocation::no_source(NoSourceCause::NotCaptured),
    )
}

#[test]
fn merged_problems_have_one_order_whatever_the_order_of_the_host_problems() {
    let core = vec![host_problem(CheckProblemCode::NameInvalid, "b")];
    let first = host_problem(CheckProblemCode::NodeValueUsedOutsideInput, "x");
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

#[test]
fn the_client_check_codes_are_the_codes_with_the_client_origin() {
    use crate::catalog::CodeEnum;
    let mut from_origin: Vec<&str> = CheckProblemCode::VARIANTS
        .iter()
        .filter(|code| code.origin() == CheckOrigin::Client)
        .map(|code| code.as_text())
        .collect();
    let mut from_type: Vec<&str> = ClientCheckCode::ALL
        .iter()
        .map(|code| code.code().as_text())
        .collect();
    from_origin.sort_unstable();
    from_type.sort_unstable();
    assert_eq!(from_type, from_origin);
}

#[test]
fn a_wire_text_of_a_core_code_or_of_no_code_is_not_a_client_check_code() {
    assert_eq!(
        ClientCheckCode::from_wire_text("DURABLE_BODY_READS_CLOCK"),
        Ok(ClientCheckCode::DurableBodyReadsClock)
    );
    assert_eq!(
        ClientCheckCode::from_wire_text("NAME_INVALID"),
        Err(ClientCheckCodeRefused::ProducedByTheCore {
            code: CheckProblemCode::NameInvalid
        })
    );
    assert_eq!(
        ClientCheckCode::from_wire_text("NODE_INPUT_TYPE_MISMATCH"),
        Err(ClientCheckCodeRefused::UnknownCode {
            text: "NODE_INPUT_TYPE_MISMATCH".to_owned()
        })
    );
}

#[test]
fn each_subject_has_one_rendering() {
    let named = |name: &str| name.to_owned();
    assert_eq!(
        CheckSubject::Task {
            name: named("send")
        }
        .rendered(),
        "task send"
    );
    assert_eq!(
        CheckSubject::WorkflowVersion {
            name: named("bill"),
            version: 3.into()
        }
        .rendered(),
        "workflow bill version 3"
    );
    assert_eq!(
        CheckSubject::CheckInput {
            name: named("bill"),
            version: 3.into(),
            index: 1
        }
        .rendered(),
        "workflow bill version 3 check input 1"
    );
    assert_eq!(
        CheckSubject::Schedule {
            name: named("nightly")
        }
        .rendered(),
        "schedule nightly"
    );
    assert_eq!(
        CheckSubject::AppModule { name: named("app") }.rendered(),
        "app module app"
    );
    assert_eq!(CheckSubject::Program.rendered(), "program");
}

#[test]
fn a_client_problem_is_listed_with_the_severity_of_its_code() {
    let blocking = ClientCheckProblem::new(
        ClientCheckCode::DurableBodyReadsClock,
        CheckSubject::WorkflowVersion {
            name: "w".to_owned(),
            version: 1.into(),
        },
        "calls now()",
    )
    .listed();
    assert_eq!(blocking.severity, CheckSeverity::Problem);
    assert_eq!(blocking.subject.as_str(), "workflow w version 1");
    let finding = ClientCheckProblem::new(
        ClientCheckCode::BodySourceNotAvailable,
        CheckSubject::WorkflowVersion {
            name: "w".to_owned(),
            version: 1.into(),
        },
        "no source",
    )
    .listed();
    assert_eq!(finding.severity, CheckSeverity::Finding);
}

#[test]
fn the_body_scan_bounds_are_the_named_values() {
    assert_eq!(BODY_SCAN_SOURCE_MAXIMUM_BYTES, 1_048_576);
    assert_eq!(BODY_SCAN_DEPTH_MAXIMUM, 256);
}

#[test]
fn the_rule_table_holds_a_rule_for_each_client_check_code_and_for_no_other() {
    let mut in_table: Vec<&str> = horsies_check_rules::RULES
        .iter()
        .map(|rule| rule.code)
        .collect();
    let mut in_type: Vec<&str> = ClientCheckCode::ALL
        .iter()
        .map(|code| code.code().as_text())
        .collect();
    in_table.sort_unstable();
    in_type.sort_unstable();
    assert_eq!(in_table, in_type);
}
