//! The static rules about the graphs that the builders gave for their check
//! inputs: the structure of each blueprint, and what each blueprint names
//! against the definitions of its version.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::found::Found;
use crate::broker::registries::{
    WaitTarget, WorkflowDeclaration, WorkflowRunDeadline, WorkflowVersionDeclaration,
};
use crate::check::{BuiltBlueprint, CheckProblemCode};
use crate::worker::from_manifest::AppDefinitions;
use crate::workflow_engine::graph_runtime::{
    validate_graph_blueprint, GraphBlueprint, GraphNodeKind, GraphTimerTarget,
    GraphValidationProblem,
};

/// What a structural problem of a blueprint means to the check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum BlueprintProblemRoute {
    /// The problem has this check code.
    Code(CheckProblemCode),
    /// The blueprint is malformed in a way that no builder of a client makes:
    /// the client binding has a defect.
    ClientDefect,
}

/// The route of one structural problem of a blueprint. Pure.
pub(crate) fn route_of(problem: &GraphValidationProblem) -> BlueprintProblemRoute {
    use BlueprintProblemRoute::{ClientDefect, Code};
    match problem {
        GraphValidationProblem::GraphTooManyNodes { .. } => {
            Code(CheckProblemCode::GraphTooManyNodes)
        }
        GraphValidationProblem::InvalidNodeId { .. } => Code(CheckProblemCode::NodeIdInvalid),
        GraphValidationProblem::DuplicateNodeId { .. } => Code(CheckProblemCode::NodeIdRepeated),
        GraphValidationProblem::QuorumOutOfBounds { .. } => {
            Code(CheckProblemCode::QuorumAboveDependencyCount)
        }
        GraphValidationProblem::ValueBindingNotGuaranteedSucceeded { .. }
        | GraphValidationProblem::OutcomeBindingNotDependency { .. } => {
            Code(CheckProblemCode::NodeInputNotADependency)
        }
        GraphValidationProblem::InvalidMaxAttempts { .. }
        | GraphValidationProblem::InvalidPriority { .. } => Code(CheckProblemCode::ValueOutOfBound),
        GraphValidationProblem::TimerDurationNotPositive { .. } => {
            Code(CheckProblemCode::DurationNotAboveZero)
        }
        GraphValidationProblem::SignalWaitEndRequestForbidden { .. } => {
            Code(CheckProblemCode::GraphSignalWaitOfEndRequest)
        }
        GraphValidationProblem::RunLimitFieldIsNodeReference { .. } => {
            Code(CheckProblemCode::RunLimitKeyIsNodeReference)
        }
        GraphValidationProblem::OutputNodeNotRequiredByEndJoin { .. } => {
            Code(CheckProblemCode::OutputNodeNotRequiredByEndJoin)
        }
        GraphValidationProblem::SinkNodeNotInEndJoin { .. } => {
            Code(CheckProblemCode::SinkNodeNotInEndJoin)
        }
        GraphValidationProblem::NodeDefinitionNotInDefinitions { .. } => {
            Code(CheckProblemCode::NodeDefinitionNotInDefinitions)
        }
        GraphValidationProblem::InvalidEndHooks { .. } => {
            Code(CheckProblemCode::EndHookCountAboveMaximum)
        }
        GraphValidationProblem::CheckInputsEmpty
        | GraphValidationProblem::GraphEmpty
        | GraphValidationProblem::InvalidStepSeq { .. }
        | GraphValidationProblem::DependencyNotFound { .. }
        | GraphValidationProblem::DuplicateDependency { .. }
        | GraphValidationProblem::GraphCycleDetected
        | GraphValidationProblem::EmptyJoin { .. }
        | GraphValidationProblem::DuplicateInputField { .. }
        | GraphValidationProblem::EndJoinMemberInvalid { .. }
        | GraphValidationProblem::OutputNodeInvalid { .. }
        | GraphValidationProblem::SignalWaitNameEmpty { .. }
        | GraphValidationProblem::InvalidStaticInput { .. }
        | GraphValidationProblem::BuilderRaised { .. } => ClientDefect,
    }
}

/// The problems of the blueprints, structure first and then the names that
/// each blueprint uses against the definitions of its version.
///
/// # Panics
///
/// When a blueprint has a structural problem that no builder of a client can
/// make (a dependency on a missing node, a cycle, a repeated dependency). The
/// client binding that built it has a defect.
pub(crate) fn blueprint_problems(
    defs: &AppDefinitions,
    blueprints: &[BuiltBlueprint],
    found: &mut Found,
) {
    for built in blueprints {
        let owner = format!("workflow {} version {}", built.workflow_name, built.version);
        if let Err(problems) = validate_graph_blueprint(&built.blueprint) {
            for problem in &problems {
                match route_of(problem) {
                    BlueprintProblemRoute::Code(code) => {
                        found.add(code, &owner, &format!("{problem:?}"));
                    }
                    BlueprintProblemRoute::ClientDefect => panic!(
                        "the graph builder of {owner} gave a blueprint that no builder of a \
                         client can make: {problem:?}"
                    ),
                }
            }
        }
        match version_of(defs, built) {
            Some((workflow, version)) => {
                node_problems(&built.blueprint, (workflow, version), defs, &owner, found);
            }
            None => found.add(
                CheckProblemCode::DefinitionReferencedNotListed,
                &owner,
                "a graph builder gave a blueprint for a workflow version that the definitions do not list",
            ),
        }
    }
}

fn version_of<'a>(
    defs: &'a AppDefinitions,
    built: &BuiltBlueprint,
) -> Option<(&'a WorkflowDeclaration, &'a WorkflowVersionDeclaration)> {
    let version = defs.workflow_versions.iter().find(|candidate| {
        candidate.workflow_name == built.workflow_name && candidate.version == built.version
    })?;
    let workflow = defs
        .workflows
        .iter()
        .find(|candidate| candidate.name == built.workflow_name)?;
    Some((workflow, version))
}

/// The names that the nodes of one blueprint use, against the definitions.
fn node_problems(
    blueprint: &GraphBlueprint,
    (workflow, version): (&WorkflowDeclaration, &WorkflowVersionDeclaration),
    defs: &AppDefinitions,
    owner: &str,
    found: &mut Found,
) {
    let stored_value_limit = usize::try_from(defs.cluster_settings.stored_value_limit).unwrap_or(0);
    for node in &blueprint.nodes {
        let node_owner = format!("{owner} node {}", node.node_id);
        match &node.kind {
            GraphNodeKind::Task(spec) => {
                let listed = version
                    .step_definitions
                    .contains(&WaitTarget::Task(spec.task_name.clone()));
                step_listed(found, &node_owner, listed, &spec.task_name);
            }
            GraphNodeKind::ChildWorkflow(spec) => {
                let target = WaitTarget::Workflow(spec.workflow_name.clone());
                step_listed(
                    found,
                    &node_owner,
                    version.step_definitions.contains(&target),
                    &spec.workflow_name,
                );
            }
            GraphNodeKind::Sleep(spec) => {
                sleep_against_deadline(found, &node_owner, spec.target, version.run_deadline);
            }
            GraphNodeKind::SignalWait(spec) => {
                if !workflow
                    .signals
                    .iter()
                    .any(|signal| signal.name == spec.signal_name)
                {
                    found.add(
                        CheckProblemCode::SignalNotDeclared,
                        &node_owner,
                        &format!(
                            "the node waits for `{}` and the workflow does not declare it",
                            spec.signal_name
                        ),
                    );
                }
            }
            GraphNodeKind::Join => {}
        }
        if let Some(name) = node.kind.publish_as() {
            if !workflow
                .published_value_names
                .iter()
                .any(|declared| declared == name)
            {
                found.add(
                    CheckProblemCode::PublishedValueNotDeclared,
                    &node_owner,
                    &format!("the node publishes `{name}` and the workflow does not declare it"),
                );
            }
        }
        if let Some(input) = node.kind.static_input() {
            if input.len() > stored_value_limit {
                found.add(
                    CheckProblemCode::NodeInputTooLarge,
                    &node_owner,
                    &format!("the static input has {} bytes; the cluster stored value limit is {stored_value_limit}", input.len()),
                );
            }
        }
    }
}

fn step_listed(found: &mut Found, owner: &str, listed: bool, name: &str) {
    if !listed {
        found.add(
            CheckProblemCode::NodeDefinitionNotInDefinitions,
            owner,
            &format!("`{name}` is not in the step definitions of the version"),
        );
    }
}

/// `SLEEP_LONGER_THAN_DEADLINE`: a sleep of a fixed length that is longer than
/// the run deadline of the version.
fn sleep_against_deadline(
    found: &mut Found,
    owner: &str,
    target: GraphTimerTarget,
    deadline: WorkflowRunDeadline,
) {
    let (GraphTimerTarget::AfterDuration { duration_micros }, WorkflowRunDeadline::AfterDue(limit)) =
        (target, deadline)
    else {
        return;
    };
    let limit_micros = i64::try_from(limit.as_micros()).unwrap_or(i64::MAX);
    if duration_micros > limit_micros {
        found.add(
            CheckProblemCode::SleepLongerThanDeadline,
            owner,
            &format!("the sleep lasts {duration_micros} microseconds; the run deadline is {limit_micros}"),
        );
    }
}
