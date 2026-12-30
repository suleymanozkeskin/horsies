//! The sentence of each problem of a graph: the detail of a problem of
//! `check`, and the text that the quarantine of a refused graph build stores.
//!
//! A sentence gives the facts: the node or the join, the numbers, and the rule
//! that they break. It gives no remedy: each code of a check problem has one of
//! its own. The words of a sentence hold no `"; "`, because the stored detail
//! of a refused build puts it between two problems.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::fmt;
use std::time::Duration;

use crate::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphValidationProblem, JoinPlace, GRAPH_NODE_ID_MAX_BYTES,
};
use crate::workflow_engine::hooks::target_ids::EndHookDeclarationRefusal;
use crate::workflow_engine::quarantine::detail::{DetailText, QUARANTINE_PROBLEM_TEXT_MAXIMUM};
use perennial_core_model::core::declarations::{HookTargetSpec, RESERVED_END_REQUEST_SIGNAL};
use perennial_core_model::core::defaults::{HOOKS_PER_SUBJECT_MAXIMUM, MATCH_KEY_PLAIN_MAXIMUM};
use perennial_core_model::core::workflow::definition::{
    MAX_WAKE_UP_PRIORITY, MIN_WAKE_UP_PRIORITY,
};

/// How a sentence names a node of the graph.
#[derive(Debug, Clone, Copy)]
pub(crate) enum NodeNames<'a> {
    /// By its id in this graph.
    Ids(&'a GraphBlueprint),
    /// By its number, at a place that does not hold the graph. The builder
    /// numbers the nodes from 1, in the order of its calls.
    Numbers,
}

impl NodeNames<'_> {
    /// The words for the node with the number `step_seq`. A number that no node
    /// with an id has stays a number. Pure.
    pub(crate) fn of(self, step_seq: i32) -> String {
        match self {
            Self::Ids(graph) => match node_id_at(graph, step_seq) {
                Some(node_id) => node_words(node_id),
                None => numbered_node(step_seq),
            },
            Self::Numbers => numbered_node(step_seq),
        }
    }
}

/// The id of the node with the number `step_seq`; `None` for a number of no
/// node, and for an empty id. The nodes of a graph stand in the order of their
/// numbers, from 1. Pure.
fn node_id_at(graph: &GraphBlueprint, step_seq: i32) -> Option<&str> {
    let place = usize::try_from(step_seq).ok()?.checked_sub(1)?;
    let node = graph.nodes.get(place)?;
    (node.step_seq == step_seq && !node.node_id.is_empty()).then_some(node.node_id.as_str())
}

fn node_words(node_id: &str) -> String {
    format!("the node {}", shown(node_id))
}

fn numbered_node(step_seq: i32) -> String {
    format!("node number {step_seq}")
}

/// `name` as a sentence shows it. A long name is cut, so that the facts after
/// it stay inside the bound of a stored problem text: a sentence has at most
/// three names, and a fifth of the bound for each one leaves two fifths for its
/// words. Pure.
fn shown(name: &str) -> String {
    let kept = DetailText::cut_at(name, QUARANTINE_PROBLEM_TEXT_MAXIMUM / 5);
    format!("`{}`", kept.as_str())
}

/// The words for the input field `field` of a node. The empty text is the whole
/// input: one node value is then the input itself. Pure.
fn field_words(field: &str) -> String {
    match field.is_empty() {
        true => "its whole input".to_owned(),
        false => format!("its input field {}", shown(field)),
    }
}

impl JoinPlace {
    /// The words for this join. Pure.
    fn words(&self) -> String {
        match self {
            Self::Node { node_id, .. } => {
                format!("the join that {} waits for", node_words(node_id))
            }
            Self::End => "the join that completes the graph".to_owned(),
        }
    }
}

/// The words for the quorum `min_met` of a join. A client writes a quorum above
/// the largest number of the blueprint as that number. Pure.
fn quorum_words(min_met: u16) -> String {
    match min_met {
        u16::MAX => format!("{min_met} or more"),
        exact => exact.to_string(),
    }
}

/// What is wrong with the deadline `duration` of a node. A client writes a
/// deadline below zero as zero, so the words for zero hold for both. Pure.
fn deadline_words(duration: Duration) -> String {
    match duration.is_zero() {
        true => "not above 0".to_owned(),
        false => format!(
            "{} microseconds, which is above the time range of the core",
            duration.as_micros()
        ),
    }
}

fn hook_target_words(target: &HookTargetSpec) -> String {
    match target {
        HookTargetSpec::Task { task_name, .. } => format!("the task {}", shown(task_name)),
        HookTargetSpec::WorkflowVersion {
            workflow_name,
            version,
        } => format!("the workflow {} version {version}", shown(workflow_name)),
    }
}

/// The sentence of a refused list of end hooks of `node`. Pure.
fn end_hooks_sentence(node: &str, refusal: &EndHookDeclarationRefusal) -> String {
    use EndHookDeclarationRefusal as R;
    match refusal {
        R::TooManyHooks { count } => {
            format!("{node} has {count} end hooks, and the maximum is {HOOKS_PER_SUBJECT_MAXIMUM}")
        }
        R::InvalidDeadline { hook_index, cause } => {
            format!("end hook {hook_index} of {node} has a deadline that cannot be stored: {cause}")
        }
        R::TargetNotRegistered { hook_index, target } => format!(
            "end hook {hook_index} of {node} names {}, which is not registered",
            hook_target_words(target)
        ),
        R::TaskTargetNotQueued {
            hook_index,
            task_name,
        } => format!(
            "end hook {hook_index} of {node} names the task {}, which is not a queued task",
            shown(task_name)
        ),
        R::TargetRunLimitKeyedByInputField { hook_index, target } => format!(
            "end hook {hook_index} of {node} names {}, whose run limit takes its key from an input \
             field (RUN_LIMIT_KEY_ON_END_HOOK_TARGET)",
            hook_target_words(target)
        ),
    }
}

impl GraphValidationProblem {
    /// This problem as one sentence, with its nodes named as `names` says. Pure.
    #[expect(
        clippy::too_many_lines,
        reason = "one arm for each problem of the closed set; a split would hide a missing problem"
    )]
    pub(crate) fn sentence(&self, names: NodeNames<'_>) -> String {
        let node = |step_seq: &i32| names.of(*step_seq);
        match self {
            Self::CheckInputsEmpty => {
                "the graph has no check input, and the check runs the builder on at least 1".to_owned()
            }
            Self::GraphEmpty => "the graph has no node, and a graph has at least 1".to_owned(),
            Self::GraphTooManyNodes { count, maximum } => {
                format!("the graph has {count} nodes, and the maximum is {maximum}")
            }
            Self::InvalidStepSeq { expected, actual } => format!(
                "the node at place {expected} of the graph has the number {actual}, and the number of \
                 a node is its place"
            ),
            Self::InvalidNodeId { step_seq, node_id } => format!(
                "the id of {} has {} bytes, and a node id has 1 to {GRAPH_NODE_ID_MAX_BYTES} bytes",
                numbered_node(*step_seq),
                node_id.len()
            ),
            Self::DuplicateNodeId {
                node_id,
                first_step_seq,
                second_step_seq,
            } => format!(
                "node number {first_step_seq} and node number {second_step_seq} have the same id {}",
                shown(node_id)
            ),
            Self::DependencyNotFound {
                step_seq,
                dep_step_seq,
            } => match step_seq == dep_step_seq {
                true => format!("{} waits for itself", node(step_seq)),
                false => format!(
                    "{} waits for node number {dep_step_seq}, and the graph has no such node",
                    node(step_seq)
                ),
            },
            Self::DuplicateDependency {
                step_seq,
                dep_step_seq,
            } => format!(
                "one join that {} waits for names {} more than one time",
                node(step_seq),
                node(dep_step_seq)
            ),
            Self::GraphCycleDetected => {
                "the nodes of the graph wait for each other in a circle, so none of them can start"
                    .to_owned()
            }
            Self::InvalidEndHooks { step_seq, refusal } => {
                end_hooks_sentence(&node(step_seq), refusal)
            }
            Self::EmptyJoin { place } => format!("{} has no member", place.words()),
            Self::QuorumNotAboveZero {
                place,
                member_count,
            } => format!(
                "{} has {member_count} members and a quorum below 1, and a quorum is at least 1",
                place.words()
            ),
            Self::QuorumAboveMemberCount {
                place,
                min_met,
                member_count,
            } => format!(
                "{} needs {} members, and it has {member_count}",
                place.words(),
                quorum_words(*min_met)
            ),
            Self::ValueBindingNotDependency {
                step_seq,
                field,
                source_step_seq,
            } => format!(
                "{} reads the value of {} in {}, and it does not wait for that node",
                node(step_seq),
                node(source_step_seq),
                field_words(field)
            ),
            Self::ValueBindingNotGuaranteedSucceeded {
                step_seq,
                field,
                source_step_seq,
            } => format!(
                "{} reads the value of {} in {}, and it can start when that node did not complete",
                node(step_seq),
                node(source_step_seq),
                field_words(field)
            ),
            Self::BindingSourceNotFound {
                step_seq,
                field,
                source_step_seq,
            } => format!(
                "{} reads node number {source_step_seq} in {}, and the graph has no such node",
                node(step_seq),
                field_words(field)
            ),
            Self::ValueBindingOfNodeWithoutValue {
                step_seq,
                field,
                source_step_seq,
            } => format!(
                "{} reads the value of {} in {}, and that node is a sleep or a join, which gives no value",
                node(step_seq),
                node(source_step_seq),
                field_words(field)
            ),
            Self::OutcomeBindingNotDependency {
                step_seq,
                field,
                source_step_seq,
            } => format!(
                "{} reads the outcome of {} in {}, and it does not wait for that node",
                node(step_seq),
                node(source_step_seq),
                field_words(field)
            ),
            Self::DuplicateInputField { step_seq, field } => format!(
                "{} gets {} more than one time",
                node(step_seq),
                field_words(field)
            ),
            Self::InvalidPriority { step_seq, priority } => format!(
                "the priority of {} is {priority}, and a priority is {MIN_WAKE_UP_PRIORITY} to \
                 {MAX_WAKE_UP_PRIORITY}",
                node(step_seq)
            ),
            Self::TimerDurationNotPositive {
                step_seq,
                duration_micros,
            } => format!(
                "the wait of {} is {duration_micros} microseconds long, and a wait is longer than 0",
                node(step_seq)
            ),
            Self::InvalidDeadline { step_seq, duration } => format!(
                "the deadline of {} is {}",
                node(step_seq),
                deadline_words(*duration)
            ),
            Self::SignalWaitEndRequestForbidden { step_seq } => format!(
                "{} waits for the signal `{RESERVED_END_REQUEST_SIGNAL}`, which only a durable \
                 function receives",
                node(step_seq)
            ),
            Self::SignalWaitNameEmpty { step_seq } => format!(
                "{} waits for a signal, and the name of the signal is empty",
                node(step_seq)
            ),
            Self::SignalWaitMatchKeyRefused { step_seq, refused } => {
                format!("{} waits for a signal: {refused}", node(step_seq))
            }
            Self::SignalWaitMatchKeySizeOutOfRange { step_seq, bytes } => format!(
                "{} waits for a signal with a match key of {bytes} bytes, and a match key has 1 to \
                 {MATCH_KEY_PLAIN_MAXIMUM} bytes",
                node(step_seq)
            ),
            Self::RunLimitFieldIsNodeReference { step_seq, field } => format!(
                "the run limit of {} takes its key from {}, and another node gives that field",
                node(step_seq),
                field_words(field)
            ),
            Self::OutputNodeNotFound { output_step_seq } => format!(
                "the output of the graph is node number {output_step_seq}, and the graph has no such \
                 node"
            ),
            Self::OutputNodeHasNoValue { output_step_seq } => format!(
                "the output of the graph is {}, and that node is a sleep or a join, which gives no value",
                node(output_step_seq)
            ),
            Self::OutputNodeNotRequiredByEndJoin { output_step_seq } => format!(
                "the output of the graph is {}, and the graph can complete when that node did not",
                node(output_step_seq)
            ),
            Self::EndJoinMemberNotFound { member_step_seq } => format!(
                "the join that completes the graph names node number {member_step_seq}, and the graph \
                 has no such node"
            ),
            Self::EndJoinMemberRepeated { member_step_seq } => format!(
                "one join that completes the graph names {} more than one time",
                node(member_step_seq)
            ),
            Self::SinkNodeNotInEndJoin { node_id, .. } => format!(
                "no node waits for {}, and the join that completes the graph does not name it",
                node_words(node_id)
            ),
            Self::InvalidStaticInput { step_seq, reason } => format!(
                "the static input of {} does not read as JSON: {reason}",
                node(step_seq)
            ),
            Self::BuilderRaised {
                input_index,
                message,
            } => format!("the builder raised on the check input {input_index}: {message}"),
            Self::BuilderDataRefused {
                input_index,
                refused,
            } => format!(
                "the builder answered the check input {input_index} with data that the core refuses: \
                 {refused}"
            ),
            Self::NodeDefinitionNotInDefinitions {
                step_seq,
                definition,
            } => format!(
                "{} runs {}, which the step definitions of the version do not list",
                node(step_seq),
                DetailText::cut_at(definition, QUARANTINE_PROBLEM_TEXT_MAXIMUM / 5).as_str()
            ),
            Self::NodeDefinitionNotInCandidates {
                step_seq,
                definition,
            } => format!(
                "{} runs {}, which is not in the among list of its call",
                node(step_seq),
                DetailText::cut_at(definition, QUARANTINE_PROBLEM_TEXT_MAXIMUM / 5).as_str()
            ),
            Self::JoinTreeTooDeep {
                place,
                depth,
                max_depth,
            } => format!(
                "{} has {depth} levels of joins, and the maximum is {max_depth}",
                place.words()
            ),
            Self::JoinTreeTooLarge {
                place,
                items,
                max_items,
            } => format!(
                "{} has {items} joins and members in all, and the maximum is {max_items}",
                place.words()
            ),
        }
    }
}

/// The sentence of the problem for a place that does not hold the graph: a node
/// has its number ([`NodeNames::Numbers`]).
impl fmt::Display for GraphValidationProblem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.sentence(NodeNames::Numbers))
    }
}

#[cfg(test)]
#[path = "graph_problem_text_tests.rs"]
mod tests;
