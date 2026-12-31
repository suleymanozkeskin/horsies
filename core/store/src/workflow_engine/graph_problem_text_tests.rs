//! One sentence for each problem of a graph, with its facts, inside the bound of
//! a stored problem text.

use std::collections::BTreeSet;

use super::*;
use crate::workflow_engine::graph_blueprint_data::GraphBlueprintDataRefused;
use crate::workflow_engine::graph_runtime::{
    GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec, GraphValidationProblem as P,
};
use perennial_core_model::core::declarations::{EndHookDeadline, StoredLengthError};

/// A graph with node 1 `first` and node 2 `second`.
fn graph_of(first: &str, second: &str) -> GraphBlueprint {
    GraphBlueprint {
        nodes: vec![
            GraphNodeSpec::task(1, first, GraphTaskNodeSpec::new("t"), vec![]),
            GraphNodeSpec::task(2, second, GraphTaskNodeSpec::new("t"), vec![]),
        ],
        end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(2)]),
    }
}

/// The problems about the graph: node counts, node numbers, node ids and the builder.
fn problems_of_the_graph(name: &str) -> Vec<(P, &'static str)> {
    vec![
        (
            P::CheckInputsEmpty,
            "the graph has no check input, and the check runs the builder on at least 1",
        ),
        (
            P::GraphEmpty,
            "the graph has no node, and a graph has at least 1",
        ),
        (
            P::GraphTooManyNodes {
                count: 10_001,
                maximum: 10_000,
            },
            "the graph has 10001 nodes, and the maximum is 10000",
        ),
        (
            P::InvalidStepSeq {
                expected: 2,
                actual: 7,
            },
            "the node at place 2 of the graph has the number 7, and the number of a node is its place",
        ),
        (
            P::InvalidNodeId {
                step_seq: 2,
                node_id: "n".repeat(256),
            },
            "the id of node number 2 has 256 bytes, and a node id has 1 to 255 bytes",
        ),
        (
            P::DuplicateNodeId {
                node_id: name.to_owned(),
                first_step_seq: 1,
                second_step_seq: 2,
            },
            "node number 1 and node number 2 have the same id `x`",
        ),
        (
            P::GraphCycleDetected,
            "the nodes of the graph wait for each other in a circle, so none of them can start",
        ),
        (
            P::BuilderRaised {
                input_index: 3,
                message: "boom".to_owned(),
            },
            "the builder raised on the check input 3: boom",
        ),
        (
            P::BuilderDataRefused {
                input_index: 3,
                refused: GraphBlueprintDataRefused::FieldRefused {
                    field_path: "nodes[0].body".to_owned(),
                    cause: "the field is missing".to_owned(),
                },
            },
            "the builder answered the check input 3 with data that the core refuses: graph blueprint \
             data refused at nodes[0].body: the field is missing",
        ),
    ]
}

/// The problems about what one node waits for.
fn problems_of_the_join_of_a_node(second: &str) -> Vec<(P, &'static str)> {
    let waits_for = || JoinPlace::Node {
        step_seq: 2,
        node_id: second.to_owned(),
    };
    vec![
        (
            P::DependencyNotFound {
                step_seq: 2,
                dep_step_seq: 9,
            },
            "the node `b` waits for node number 9, and the graph has no such node",
        ),
        (
            P::DependencyNotFound {
                step_seq: 2,
                dep_step_seq: 2,
            },
            "the node `b` waits for itself",
        ),
        (
            P::DuplicateDependency {
                step_seq: 2,
                dep_step_seq: 1,
            },
            "one join that the node `b` waits for names the node `a` more than one time",
        ),
        (
            P::EmptyJoin { place: waits_for() },
            "the join that the node `b` waits for has no member",
        ),
        (
            P::QuorumNotAboveZero {
                place: waits_for(),
                member_count: 3,
            },
            "the join that the node `b` waits for has 3 members and a quorum below 1, and a quorum is \
             at least 1",
        ),
        (
            P::QuorumAboveMemberCount {
                place: waits_for(),
                min_met: 2,
                member_count: 1,
            },
            "the join that the node `b` waits for needs 2 members, and it has 1",
        ),
        (
            P::JoinTreeTooDeep {
                place: waits_for(),
                depth: 17,
                max_depth: 16,
            },
            "the join that the node `b` waits for has 17 levels of joins, and the maximum is 16",
        ),
        (
            P::JoinTreeTooLarge {
                place: waits_for(),
                items: 16_385,
                max_items: 16_384,
            },
            "the join that the node `b` waits for has 16385 joins and members in all, and the maximum \
             is 16384",
        ),
    ]
}

/// The problems about the settings of one node.
fn problems_of_the_settings_of_a_node(name: &str) -> Vec<(P, &'static str)> {
    vec![
        (
            P::InvalidPriority {
                step_seq: 2,
                priority: 200,
            },
            "the priority of the node `b` is 200, and a priority is 1 to 100",
        ),
        (
            P::TimerDurationNotPositive {
                step_seq: 2,
                duration_micros: -5,
            },
            "the wait of the node `b` is -5 microseconds long, and a wait is longer than 0",
        ),
        (
            P::InvalidDeadline {
                step_seq: 2,
                duration: Duration::ZERO,
            },
            "the deadline of the node `b` is not above 0",
        ),
        (
            P::InvalidDeadline {
                step_seq: 2,
                duration: Duration::from_secs(u64::MAX),
            },
            "the deadline of the node `b` is 18446744073709551615000000 microseconds, which is above \
             the time range of the core",
        ),
        (
            P::SignalWaitEndRequestForbidden { step_seq: 2 },
            "the node `b` waits for the signal `perennial.end_request`, which only a durable function \
             receives",
        ),
        (
            P::SignalWaitNameEmpty { step_seq: 2 },
            "the node `b` waits for a signal, and the name of the signal is empty",
        ),
        (
            P::SignalWaitMatchKeySizeOutOfRange {
                step_seq: 2,
                bytes: 300,
            },
            "the node `b` waits for a signal with a match key of 300 bytes, and a match key has 1 to 255 \
             bytes",
        ),
        (
            P::NodeDefinitionNotInDefinitions {
                step_seq: 2,
                definition: format!("the task {name}"),
            },
            "the node `b` runs the task x, which the step definitions of the version do not list",
        ),
        (
            P::NodeDefinitionNotInCandidates {
                step_seq: 2,
                definition: format!("the task {name}"),
            },
            "the node `b` runs the task x, which is not in the among list of its call",
        ),
    ]
}

/// The problems about a node that reads the value or the outcome of another node.
fn problems_of_a_read(name: &str) -> Vec<(P, &'static str)> {
    let field = || name.to_owned();
    vec![
        (
            P::ValueBindingNotDependency {
                step_seq: 2,
                field: field(),
                source_step_seq: 1,
            },
            "the node `b` reads the value of the node `a` in its input field `x`, and it does not wait \
             for that node",
        ),
        (
            P::ValueBindingNotDependency {
                step_seq: 2,
                field: String::new(),
                source_step_seq: 1,
            },
            "the node `b` reads the value of the node `a` in its whole input, and it does not wait for \
             that node",
        ),
        (
            P::ValueBindingNotGuaranteedSucceeded {
                step_seq: 2,
                field: field(),
                source_step_seq: 1,
            },
            "the node `b` reads the value of the node `a` in its input field `x`, and it can start when \
             that node did not complete",
        ),
        (
            P::BindingSourceNotFound {
                step_seq: 2,
                field: field(),
                source_step_seq: 9,
            },
            "the node `b` reads node number 9 in its input field `x`, and the graph has no such node",
        ),
        (
            P::ValueBindingOfNodeWithoutValue {
                step_seq: 2,
                field: field(),
                source_step_seq: 1,
            },
            "the node `b` reads the value of the node `a` in its input field `x`, and that node is a \
             sleep or a join, which gives no value",
        ),
        (
            P::OutcomeBindingNotDependency {
                step_seq: 2,
                field: field(),
                source_step_seq: 1,
            },
            "the node `b` reads the outcome of the node `a` in its input field `x`, and it does not \
             wait for that node",
        ),
    ]
}

/// The problems about the input of one node.
fn problems_of_an_input(name: &str) -> Vec<(P, &'static str)> {
    let field = || name.to_owned();
    vec![
        (
            P::DuplicateInputField {
                step_seq: 2,
                field: field(),
            },
            "the node `b` gets its input field `x` more than one time",
        ),
        (
            P::RunLimitFieldIsNodeReference {
                step_seq: 2,
                field: field(),
            },
            "the run limit of the node `b` takes its key from its input field `x`, and another node \
             gives that field",
        ),
        (
            P::InvalidStaticInput {
                step_seq: 2,
                reason: "expected value at line 1 column 1".to_owned(),
            },
            "the static input of the node `b` does not read as JSON: expected value at line 1 column 1",
        ),
    ]
}

/// The problems about the end of the graph.
fn problems_of_the_end(second: &str) -> Vec<(P, &'static str)> {
    vec![
        (
            P::EmptyJoin {
                place: JoinPlace::End,
            },
            "the join that completes the graph has no member",
        ),
        (
            P::QuorumAboveMemberCount {
                place: JoinPlace::End,
                min_met: u16::MAX,
                member_count: 2,
            },
            "the join that completes the graph needs 65535 or more members, and it has 2",
        ),
        (
            P::OutputNodeNotFound { output_step_seq: 9 },
            "the output of the graph is node number 9, and the graph has no such node",
        ),
        (
            P::OutputNodeHasNoValue { output_step_seq: 2 },
            "the output of the graph is the node `b`, and that node is a sleep or a join, which gives \
             no value",
        ),
        (
            P::OutputNodeNotRequiredByEndJoin { output_step_seq: 2 },
            "the output of the graph is the node `b`, and the graph can complete when that node did not",
        ),
        (
            P::EndJoinMemberNotFound { member_step_seq: 9 },
            "the join that completes the graph names node number 9, and the graph has no such node",
        ),
        (
            P::EndJoinMemberRepeated { member_step_seq: 2 },
            "one join that completes the graph names the node `b` more than one time",
        ),
        (
            P::SinkNodeNotInEndJoin {
                step_seq: 2,
                node_id: second.to_owned(),
            },
            "no node waits for the node `b`, and the join that completes the graph does not name it",
        ),
    ]
}

/// The refusals of the end hooks of one node.
fn problems_of_end_hooks(name: &str) -> Vec<(P, &'static str)> {
    use crate::workflow_engine::hooks::target_ids::EndHookDeclarationRefusal as R;
    let of_node = |refusal| P::InvalidEndHooks {
        step_seq: 2,
        refusal,
    };
    let workflow = || HookTargetSpec::WorkflowVersion {
        workflow_name: name.to_owned(),
        version: 3,
    };
    vec![
        (
            of_node(R::TooManyHooks { count: 9 }),
            "the node `b` has 9 end hooks, and the maximum is 8",
        ),
        (
            of_node(R::InvalidDeadline {
                hook_index: 1,
                cause: StoredLengthError::NotPositive,
            }),
            "end hook 1 of the node `b` has a deadline that cannot be stored: the length is not above \
             zero",
        ),
        (
            of_node(R::TargetNotRegistered {
                hook_index: 1,
                target: HookTargetSpec::Task {
                    task_name: name.to_owned(),
                    deadline: EndHookDeadline::NoDeadline,
                },
            }),
            "end hook 1 of the node `b` names the task `x`, which is not registered",
        ),
        (
            of_node(R::TaskTargetNotQueued {
                hook_index: 1,
                task_name: name.to_owned(),
            }),
            "end hook 1 of the node `b` names the task `x`, which is not a queued task",
        ),
        (
            of_node(R::TargetRunLimitKeyedByInputField {
                hook_index: 2,
                target: workflow(),
            }),
            "end hook 2 of the node `b` names the workflow `x` version 3, whose run limit takes its key \
             from an input field (RUN_LIMIT_KEY_ON_END_HOOK_TARGET)",
        ),
    ]
}

/// Each problem with its sentence, for a graph of the nodes `a` and `b` and the
/// name `x`. The problems hold the ids and names that the caller gives.
fn rows(second: &str, name: &str) -> Vec<(P, &'static str)> {
    [
        problems_of_the_graph(name),
        problems_of_the_join_of_a_node(second),
        problems_of_the_settings_of_a_node(name),
        problems_of_a_read(name),
        problems_of_an_input(name),
        problems_of_the_end(second),
        problems_of_end_hooks(name),
    ]
    .concat()
}

#[test]
fn each_problem_of_a_graph_has_a_sentence_with_its_facts_and_no_debug_form() {
    let graph = graph_of("a", "b");
    let rows = rows("b", "x");
    for (problem, wanted) in &rows {
        let sentence = problem.sentence(NodeNames::Ids(&graph));
        assert_eq!(&sentence, wanted);
        let debug = format!("{problem:?}");
        let variant = debug.split([' ', '{', '(']).next().unwrap_or_default();
        assert!(!sentence.contains(variant), "{sentence}");
        assert!(!sentence.contains(['{', '}']), "{sentence}");
        assert!(
            !sentence.contains("; "),
            "the stored detail is split there: {sentence}"
        );
    }
    let codes: BTreeSet<&str> = rows.iter().map(|(problem, _)| problem.code()).collect();
    assert_eq!(codes.len(), 39, "a problem has no row: {codes:?}");
}

#[test]
fn a_sentence_with_the_longest_names_keeps_its_facts_inside_the_stored_bound() {
    for long in ["n".repeat(255), "\"".repeat(255), "\u{1}".repeat(255)] {
        let graph = graph_of(&long, &long);
        for (problem, _) in rows(&long, &long) {
            let sentence = problem.sentence(NodeNames::Ids(&graph));
            let stored = DetailText::cut_at(&sentence, QUARANTINE_PROBLEM_TEXT_MAXIMUM);
            assert_eq!(stored.as_str(), sentence, "the bound cuts the facts");
        }
    }
}

#[test]
fn a_problem_shown_without_its_graph_names_a_node_by_its_number() {
    let problem = P::DuplicateDependency {
        step_seq: 2,
        dep_step_seq: 1,
    };
    assert_eq!(
        problem.to_string(),
        "one join that node number 2 waits for names node number 1 more than one time"
    );
}
