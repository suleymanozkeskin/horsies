//! The wait edges that the client sends for the programs of the wait edge tests, and what `check` answers.
//!
//! The edges are the same in every client for the same program: a durable function lists the targets of its call
//! sites and its `waits_on`; a graph lists the targets of its nodes and its `waits_on`.

use std::collections::BTreeMap;

use horsies_core::definitions::WaitTarget;

use crate::definitions::Task;
use crate::{CheckProblemCode, Definitions};

#[path = "../tests/support/wait_edge_programs.rs"]
mod programs;

/// The step and observed targets of each workflow version, by workflow name, as the core receives them.
fn sent_edges(definitions: &Definitions) -> BTreeMap<String, (Vec<String>, Vec<String>)> {
    let compiled = crate::compile::compile(
        definitions.registry(),
        None,
        None,
        crate::compile::PanicStrategy::Unwind,
    );
    let sorted_names = |targets: &[WaitTarget]| {
        let mut names: Vec<String> = targets
            .iter()
            .map(|target| target.name().to_owned())
            .collect();
        names.sort();
        names
    };
    compiled
        .definitions
        .workflow_versions
        .iter()
        .map(|version| {
            (
                version.workflow_name.clone(),
                (
                    sorted_names(&version.step_definitions),
                    sorted_names(version.observed_definitions()),
                ),
            )
        })
        .collect()
}

fn expected(entries: &[(&str, &[&str])]) -> BTreeMap<String, (Vec<String>, Vec<String>)> {
    entries
        .iter()
        .map(|(workflow, steps)| {
            (
                (*workflow).to_owned(),
                (
                    steps.iter().map(|step| (*step).to_owned()).collect(),
                    Vec::new(),
                ),
            )
        })
        .collect()
}

fn problem_codes(definitions: &Definitions) -> Vec<CheckProblemCode> {
    match crate::check(definitions) {
        Ok(_passed) => Vec::new(),
        Err(invalid) => invalid
            .problems
            .iter()
            .map(|problem| problem.code)
            .collect(),
    }
}

#[test]
fn a_durable_parent_with_no_limit_that_runs_a_limited_durable_child_lists_the_child_and_no_observed_edge()
 {
    assert_eq!(
        sent_edges(&programs::unlimited_durable_parent()),
        expected(&[
            ("we_parent", &["we_limited_child"]),
            ("we_limited_child", &["we_task"]),
        ])
    );
}

#[test]
fn a_durable_parent_with_no_limit_that_runs_a_limited_durable_child_passes_the_check() {
    assert_eq!(problem_codes(&programs::unlimited_durable_parent()), []);
}

#[test]
fn a_graph_parent_with_no_limit_that_starts_a_limited_durable_child_lists_its_nodes_and_no_observed_edge()
 {
    assert_eq!(
        sent_edges(&programs::unlimited_graph_parent()),
        expected(&[
            ("we_graph_parent", &["we_limited_child", "we_task"]),
            ("we_limited_child", &["we_task"]),
        ])
    );
}

#[test]
fn a_graph_parent_with_no_limit_that_starts_a_limited_durable_child_passes_the_check() {
    assert_eq!(problem_codes(&programs::unlimited_graph_parent()), []);
}

#[test]
fn two_limited_durable_functions_that_run_each_other_list_the_other() {
    assert_eq!(
        sent_edges(&programs::limit_cycle()),
        expected(&[
            ("we_cycle_a", &["we_cycle_b"]),
            ("we_cycle_b", &["we_cycle_a"]),
        ])
    );
}

#[test]
fn two_limited_durable_functions_that_run_each_other_fail_the_check_with_run_limit_wait_cycle_for_each_limit()
 {
    assert_eq!(
        problem_codes(&programs::limit_cycle()),
        [CheckProblemCode::RunLimitWaitCycle; 2]
    );
}

#[test]
fn a_limited_durable_function_that_runs_an_unlimited_one_that_runs_it_back_lists_each_for_the_other()
 {
    assert_eq!(
        sent_edges(&programs::limit_cycle_through_unlimited()),
        expected(&[
            ("we_through_a", &["we_through_unlimited"]),
            ("we_through_unlimited", &["we_through_a"]),
        ])
    );
}

#[test]
fn a_limited_durable_function_that_runs_an_unlimited_one_that_runs_it_back_fails_the_check() {
    assert_eq!(
        problem_codes(&programs::limit_cycle_through_unlimited()),
        [CheckProblemCode::RunLimitWaitCycle]
    );
}

#[test]
fn a_durable_function_with_an_unnameable_child_call_and_no_waits_on_is_refused() {
    assert_eq!(
        problem_codes(&programs::dynamic_parent()),
        [CheckProblemCode::WaitTargetsNotDeclared]
    );
}

#[test]
fn the_refusal_of_an_unnameable_child_call_is_at_the_definition_of_the_durable_function() {
    let Err(invalid) = crate::check(&programs::dynamic_parent()) else {
        panic!("the check passed");
    };
    let places: Vec<&crate::ProblemLocation> = invalid
        .problems
        .iter()
        .map(|problem| &problem.location)
        .collect();
    let [crate::ProblemLocation::AtSource(source)] = places.as_slice() else {
        panic!("one problem with a place in the source was expected: {places:?}");
    };
    assert!(source.file.ends_with("wait_edge_programs.rs"), "{source:?}");
}

#[test]
fn a_durable_function_with_an_unnameable_child_call_and_waits_on_passes_with_stable_edges() {
    let base = programs::dynamic_parent_with_waits_on();
    let with_extra = programs::dynamic_parent_with_waits_on_and_unrelated_task();
    assert_eq!(problem_codes(&base), []);
    assert_eq!(problem_codes(&with_extra), []);
    let expected_edges = BTreeMap::from([
        (
            "we_dynamic_parent_declared".to_owned(),
            (
                vec!["we_limited_child".to_owned()],
                vec!["we_limited_child".to_owned()],
            ),
        ),
        (
            "we_limited_child".to_owned(),
            (vec!["we_task".to_owned()], Vec::new()),
        ),
    ]);
    assert_eq!(sent_edges(&base), expected_edges);
    assert_eq!(sent_edges(&with_extra), expected_edges);
}

#[test]
fn an_unnameable_task_call_with_waits_on_keeps_its_edges_when_an_unrelated_task_is_added() {
    let base = programs::dynamic_task_parent_with_waits_on();
    let with_extra = programs::dynamic_task_parent_with_waits_on_and_unrelated_task();
    assert_eq!(problem_codes(&base), []);
    assert_eq!(problem_codes(&with_extra), []);
    let expected_edges = BTreeMap::from([(
        "we_dynamic_task_parent".to_owned(),
        (vec!["we_task".to_owned()], vec!["we_task".to_owned()]),
    )]);
    assert_eq!(sent_edges(&base), expected_edges);
    assert_eq!(sent_edges(&with_extra), expected_edges);
}

#[test]
fn a_schedule_without_the_limit_key_field_is_refused_by_check() {
    use std::time::Duration;
    #[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
    struct OtherIn {
        other: String,
    }
    struct KeyedMissingTask;
    #[crate::task]
    impl crate::Task for KeyedMissingTask {
        const NAME: &'static str = "rs_missing_key_task";
        type Input = OtherIn;
        type Output = ();
        type Error = crate::NoError;

        fn spec() -> crate::TaskSpec<Self> {
            let lim = crate::RunLimit::new("rs_lim_missing", 2, crate::WhenFull::Wait)
                .per_key("tenant", |inp: &OtherIn| inp.other.clone());
            crate::TaskSpec::new(crate::Execution::Shared, Duration::from_secs(30))
                .queue(crate::Queue::new("rs_sched_q", 1))
                .retention(crate::Retention::days(1))
                .run_limit(lim)
        }

        async fn run(
            _attempt: crate::Attempt,
            _input: OtherIn,
        ) -> Result<(), crate::AttemptStop<crate::NoError>> {
            Ok(())
        }
    }
    let defs = Definitions::new()
        .task::<KeyedMissingTask>()
        .schedules(crate::ScheduleSet::new("test").schedule(crate::Schedule::new(
            "rs_missing_sched",
            KeyedMissingTask::call(OtherIn {
                other: "acme".to_owned(),
            }),
            crate::SchedulePattern::daily(3, 0),
            chrono_tz::UTC,
            1,
        )));
    let invalid = crate::check(&defs).expect_err("missing key field must be refused");
    assert!(
        invalid.problems.iter().any(|p| {
            p.code == CheckProblemCode::ScheduleLimitKeyInvalid
                && p.subject.text == "schedule rs_missing_sched key field tenant"
        }),
        "expected SCHEDULE_LIMIT_KEY_INVALID on 'schedule rs_missing_sched key field tenant', got {:?}",
        invalid.problems
    );
}

#[test]
fn a_schedule_with_a_non_canonical_limit_key_value_is_refused_by_check() {
    use std::time::Duration;
    #[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
    struct FloatKeyIn {
        tenant: f64,
    }
    struct KeyedFloatTask;
    #[crate::task]
    impl crate::Task for KeyedFloatTask {
        const NAME: &'static str = "rs_float_key_task";
        type Input = FloatKeyIn;
        type Output = ();
        type Error = crate::NoError;

        fn spec() -> crate::TaskSpec<Self> {
            let lim = crate::RunLimit::new("rs_lim_float", 2, crate::WhenFull::Wait)
                .per_key("tenant", |inp: &FloatKeyIn| inp.tenant.to_string());
            crate::TaskSpec::new(crate::Execution::Shared, Duration::from_secs(30))
                .queue(crate::Queue::new("rs_sched_q", 1))
                .retention(crate::Retention::days(1))
                .run_limit(lim)
        }

        async fn run(
            _attempt: crate::Attempt,
            _input: FloatKeyIn,
        ) -> Result<(), crate::AttemptStop<crate::NoError>> {
            Ok(())
        }
    }
    let defs = Definitions::new()
        .task::<KeyedFloatTask>()
        .schedules(crate::ScheduleSet::new("test").schedule(crate::Schedule::new(
            "rs_float_sched",
            KeyedFloatTask::call(FloatKeyIn { tenant: 1.5 }),
            crate::SchedulePattern::daily(3, 0),
            chrono_tz::UTC,
            1,
        )));
    let invalid = crate::check(&defs).expect_err("non-canonical key value must be refused");
    assert!(
        invalid.problems.iter().any(|p| {
            p.code == CheckProblemCode::ScheduleLimitKeyInvalid
                && p.subject.text == "schedule rs_float_sched key field tenant"
        }),
        "expected SCHEDULE_LIMIT_KEY_INVALID on 'schedule rs_float_sched key field tenant', got {:?}",
        invalid.problems
    );
}
