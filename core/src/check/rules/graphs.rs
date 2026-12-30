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
use super::parse::version_number;
use super::references::NodeHookRules;
use super::values::{length_code, usable_stored_value_limit};
use crate::check::{
    BuilderAnswer, BuiltBlueprint, CheckProblemCode, DefinitionSite, ProblemLocation,
};
use perennial_core_model::check_words::declared::DeclaredRunDeadline;
use perennial_core_model::check_words::declared::{
    DeclaredDefinitions, DeclaredHookTarget, DeclaredWorkflow, DeclaredWorkflowVersion,
};
use perennial_core_model::core::declarations::WaitTarget;
use perennial_core_model::core::keys::MatchKeyRefused;
use perennial_core_store::workflow_engine::ended_members::ended_members_without_effect;
use perennial_core_store::workflow_engine::graph_blueprint_data::GraphBlueprintDataRefused;
use perennial_core_store::workflow_engine::graph_problem_text::NodeNames;
use perennial_core_store::workflow_engine::graph_runtime::{
    validate_graph_blueprint, GraphBlueprint, GraphNodeKind, GraphNodeSpec, GraphTimerTarget,
    GraphValidationProblem, JoinPlace,
};
use perennial_core_store::workflow_engine::hooks::target_ids::EndHookDeclarationRefusal;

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
///
/// A step number that is no node of the graph, or that names the node itself
/// (a cycle), comes only from a node of another builder run: the builder of
/// each client refuses such a node (`NODE_OF_ANOTHER_BUILDER`) before the core
/// sees it, and a node can only name a node that the builder made before it.
/// So those, and the shapes that no builder writes, are client defects.
pub(crate) fn route_of(problem: &GraphValidationProblem) -> BlueprintProblemRoute {
    use BlueprintProblemRoute::{ClientDefect, Code};
    use CheckProblemCode as C;
    use GraphValidationProblem as P;
    match problem {
        P::GraphTooManyNodes { .. } => Code(C::GraphTooManyNodes),
        P::BuilderDataRefused { refused, .. } => match refused {
            GraphBlueprintDataRefused::TextTooLong { .. } => Code(C::GraphTooLarge),
            GraphBlueprintDataRefused::FieldRefused { .. } => ClientDefect,
        },
        P::InvalidNodeId { .. } => Code(C::NodeIdInvalid),
        P::DuplicateNodeId { .. } => Code(C::NodeIdRepeated),
        P::QuorumNotAboveZero { .. } => Code(C::QuorumNotAboveZero),
        P::QuorumAboveMemberCount { .. } => Code(C::QuorumAboveDependencyCount),
        P::ValueBindingNotDependency { .. } | P::OutcomeBindingNotDependency { .. } => {
            Code(C::NodeInputNotADependency)
        }
        P::ValueBindingNotGuaranteedSucceeded { .. } => Code(C::NodeValueNotRequiredByWaitsFor),
        P::ValueBindingOfNodeWithoutValue { .. } => Code(C::NodeValueOfNodeWithoutValue),
        P::EmptyJoin { .. } => Code(C::GraphJoinWithoutMembers),
        P::DuplicateDependency { .. } | P::EndJoinMemberRepeated { .. } => {
            Code(C::GraphJoinMemberRepeated)
        }
        P::OutputNodeHasNoValue { .. } => Code(C::OutputNodeHasNoValue),
        P::InvalidPriority { .. } => Code(C::ValueOutOfBound),
        P::InvalidDeadline { duration, .. } => Code(match duration.is_zero() {
            true => C::DurationNotAboveZero,
            false => C::ValueOutOfBound,
        }),
        P::JoinTreeTooDeep { .. } => Code(C::GraphJoinTreeTooDeep),
        P::JoinTreeTooLarge { .. } => Code(C::GraphJoinTreeTooLarge),
        P::TimerDurationNotPositive { .. } => Code(C::DurationNotAboveZero),
        P::SignalWaitEndRequestForbidden { .. } => Code(C::GraphSignalWaitOfEndRequest),
        P::SignalWaitMatchKeyRefused { refused, .. } => Code(match refused {
            MatchKeyRefused::Missing => C::SignalMatchKeyMissing,
            MatchKeyRefused::NotTaken => C::SignalMatchKeyNotTaken,
        }),
        P::SignalWaitMatchKeySizeOutOfRange { .. } => Code(C::SignalMatchKeySizeOutOfRange),
        P::RunLimitFieldIsNodeReference { .. } => Code(C::RunLimitKeyIsNodeReference),
        P::OutputNodeNotRequiredByEndJoin { .. } => Code(C::OutputNodeNotRequiredByEndJoin),
        P::SinkNodeNotInEndJoin { .. } => Code(C::SinkNodeNotInEndJoin),
        P::NodeDefinitionNotInDefinitions { .. } => Code(C::NodeDefinitionNotInDefinitions),
        P::NodeDefinitionNotInCandidates { .. } => Code(C::NodeDefinitionNotInCandidates),
        P::InvalidEndHooks { refusal, .. } => end_hook_route(refusal),
        P::DependencyNotFound { .. }
        | P::EndJoinMemberNotFound { .. }
        | P::OutputNodeNotFound { .. }
        | P::BindingSourceNotFound { .. }
        | P::GraphCycleDetected
        | P::CheckInputsEmpty
        | P::GraphEmpty
        | P::InvalidStepSeq { .. }
        | P::DuplicateInputField { .. }
        | P::SignalWaitNameEmpty { .. }
        | P::InvalidStaticInput { .. }
        | P::BuilderRaised { .. } => ClientDefect,
    }
}

/// The route of a refusal of the end hooks of a node. The count and a
/// deadline have codes; the other refusals come from the registration of the
/// targets, which the validation of a blueprint does not run. Pure.
fn end_hook_route(refusal: &EndHookDeclarationRefusal) -> BlueprintProblemRoute {
    match refusal {
        EndHookDeclarationRefusal::TooManyHooks { .. } => {
            BlueprintProblemRoute::Code(CheckProblemCode::EndHookCountAboveMaximum)
        }
        EndHookDeclarationRefusal::InvalidDeadline { cause, .. } => {
            BlueprintProblemRoute::Code(length_code(*cause))
        }
        EndHookDeclarationRefusal::TargetNotRegistered { .. }
        | EndHookDeclarationRefusal::TaskTargetNotQueued { .. }
        | EndHookDeclarationRefusal::TargetRunLimitKeyedByInputField { .. } => {
            BlueprintProblemRoute::ClientDefect
        }
    }
}

/// The problems of the graphs that the builders gave, structure first and then
/// the names that each graph uses against the definitions of its version.
/// `GRAPH_TOO_LARGE` for a builder whose data is above the bound: its graph is
/// not known, so it has no other problem.
///
/// # Panics
///
/// When a blueprint has a structural problem that no builder of a client can
/// make (a step number that is no node of the graph, a cycle, step numbers
/// that are not dense). The client binding that built it has a defect.
pub(crate) fn blueprint_problems(
    defs: &DeclaredDefinitions,
    blueprints: &[BuiltBlueprint],
    found: &mut Found,
) {
    let hook_rules = NodeHookRules::of(defs);
    for built in blueprints {
        let owner = format!("workflow {} version {}", built.workflow_name, built.version);
        match &built.answer {
            BuilderAnswer::Graph(graph) => {
                structure_problems(defs, built, graph, &owner, found);
                definition_problems(defs, built, graph, &hook_rules, &owner, found);
            }
            BuilderAnswer::DataTooLong { length, maximum } => found.add(
                CheckProblemCode::GraphTooLarge,
                &owner,
                &format!("the graph blueprint data has {length} bytes; the maximum is {maximum}"),
                version_location(defs, built),
            ),
        }
    }
}

/// The problems of the structure of `graph`.
///
/// # Panics
///
/// As [`blueprint_problems`].
fn structure_problems(
    defs: &DeclaredDefinitions,
    built: &BuiltBlueprint,
    graph: &GraphBlueprint,
    owner: &str,
    found: &mut Found,
) {
    let problems = match validate_graph_blueprint(graph) {
        Ok(()) => return ended_member_problems(built, graph, owner, found),
        Err(problems) => problems,
    };
    for problem in &problems {
        let sentence = problem.sentence(NodeNames::Ids(graph));
        match route_of(problem) {
            BlueprintProblemRoute::Code(code) => found.add(
                code,
                owner,
                &sentence,
                blueprint_problem_location(built, defs, problem),
            ),
            BlueprintProblemRoute::ClientDefect => panic!(
                "the graph builder of {owner} gave a blueprint that no builder of a \
                 client can make: {}: {sentence}",
                problem.code()
            ),
        }
    }
}

/// `ENDED_NODE_REQUIRED_BY_END_JOIN` for each member `ended()` of `graph` that
/// tolerates no failure. It is a rule of the check and not of the validation: a
/// graph with such a member runs, and a build in production is not refused for
/// it. `graph` is a graph that the validation accepted.
fn ended_member_problems(
    built: &BuiltBlueprint,
    graph: &GraphBlueprint,
    owner: &str,
    found: &mut Found,
) {
    for member in ended_members_without_effect(graph) {
        let needed = NodeNames::Ids(graph).of(member.needed_step_seq);
        found.add(
            CheckProblemCode::EndedNodeRequiredByEndJoin,
            owner,
            &format!(
                "{waiting} waits for the end of {needed}, and the join that completes the graph \
                 needs {needed} to complete: when it does not complete, the run ends, and \
                 {waiting} never runs",
                waiting = NodeNames::Ids(graph).of(member.waiting_step_seq),
            ),
            node_location(built, member.waiting_step_seq),
        );
    }
}

/// The problems of the names that `graph` uses against the definitions of its
/// version.
fn definition_problems(
    defs: &DeclaredDefinitions,
    built: &BuiltBlueprint,
    graph: &GraphBlueprint,
    hook_rules: &NodeHookRules<'_>,
    owner: &str,
    found: &mut Found,
) {
    let Some((workflow, version)) = version_of(defs, built) else {
        found.add(
            CheckProblemCode::DefinitionReferencedNotListed,
            owner,
            "a graph builder gave a blueprint for a workflow version that the definitions do not list",
            defs.site.location(),
        );
        return;
    };
    let facts = NodeFacts {
        workflow,
        version,
        defs,
        hook_rules,
    };
    for node in &graph.nodes {
        node_problem(built, &facts, owner, node, found);
    }
    self_nesting_problems(defs, built, graph, owner, found);
}

/// The site of a node of `built`, or not captured when the client gave none.
fn node_location(built: &BuiltBlueprint, step_seq: i32) -> ProblemLocation {
    built.node_sites.get(&step_seq).map_or(
        ProblemLocation::no_source(crate::check::NoSourceCause::NotCaptured),
        DefinitionSite::location,
    )
}

/// The site of the version declaration that `built` belongs to, or not captured
/// when the client gave none.
fn version_location(defs: &DeclaredDefinitions, built: &BuiltBlueprint) -> ProblemLocation {
    defs.workflow_version(&built.workflow_name, &built.version)
        .map_or_else(
            || ProblemLocation::no_source(crate::check::NoSourceCause::NotCaptured),
            |version| version.site.location(),
        )
}

/// The location of a structural problem of a graph: a graph-wide problem points
/// at the version declaration; a node problem points at the node's call.
fn blueprint_problem_location(
    built: &BuiltBlueprint,
    defs: &DeclaredDefinitions,
    problem: &GraphValidationProblem,
) -> ProblemLocation {
    use GraphValidationProblem as P;
    match problem {
        P::GraphTooManyNodes { .. } | P::BuilderDataRefused { .. } => version_location(defs, built),
        P::InvalidNodeId { step_seq, .. }
        | P::InvalidPriority { step_seq, .. }
        | P::TimerDurationNotPositive { step_seq, .. }
        | P::InvalidDeadline { step_seq, .. }
        | P::SignalWaitEndRequestForbidden { step_seq }
        | P::SignalWaitNameEmpty { step_seq }
        | P::SignalWaitMatchKeyRefused { step_seq, .. }
        | P::SignalWaitMatchKeySizeOutOfRange { step_seq, .. }
        | P::RunLimitFieldIsNodeReference { step_seq, .. }
        | P::NodeDefinitionNotInDefinitions { step_seq, .. }
        | P::NodeDefinitionNotInCandidates { step_seq, .. }
        | P::DuplicateInputField { step_seq, .. }
        | P::InvalidStaticInput { step_seq, .. }
        | P::ValueBindingNotDependency { step_seq, .. }
        | P::ValueBindingNotGuaranteedSucceeded { step_seq, .. }
        | P::BindingSourceNotFound { step_seq, .. }
        | P::ValueBindingOfNodeWithoutValue { step_seq, .. }
        | P::OutcomeBindingNotDependency { step_seq, .. } => node_location(built, *step_seq),
        P::DuplicateNodeId {
            second_step_seq, ..
        } => node_location(built, *second_step_seq),
        P::DuplicateDependency { step_seq, .. } => node_location(built, *step_seq),
        P::SinkNodeNotInEndJoin { step_seq, .. } => node_location(built, *step_seq),
        P::OutputNodeHasNoValue { output_step_seq }
        | P::OutputNodeNotRequiredByEndJoin { output_step_seq } => {
            node_location(built, *output_step_seq)
        }
        P::OutputNodeNotFound { .. } | P::EndJoinMemberNotFound { .. } => {
            version_location(defs, built)
        }
        P::EndJoinMemberRepeated { member_step_seq } => node_location(built, *member_step_seq),
        P::InvalidEndHooks { step_seq, .. } => node_location(built, *step_seq),
        P::EmptyJoin { place }
        | P::QuorumNotAboveZero { place, .. }
        | P::QuorumAboveMemberCount { place, .. }
        | P::JoinTreeTooDeep { place, .. }
        | P::JoinTreeTooLarge { place, .. } => match place {
            JoinPlace::Node { step_seq, .. } => node_location(built, *step_seq),
            JoinPlace::End => version_location(defs, built),
        },
        P::GraphEmpty
        | P::CheckInputsEmpty
        | P::InvalidStepSeq { .. }
        | P::GraphCycleDetected
        | P::BuilderRaised { .. }
        | P::DependencyNotFound { .. } => version_location(defs, built),
    }
}

fn version_of<'a>(
    defs: &'a DeclaredDefinitions,
    built: &BuiltBlueprint,
) -> Option<(&'a DeclaredWorkflow, &'a DeclaredWorkflowVersion)> {
    let version = defs.workflow_versions.iter().find(|candidate| {
        candidate.workflow_name == built.workflow_name && candidate.version == built.version
    })?;
    let workflow = defs
        .workflows
        .iter()
        .find(|candidate| candidate.name == built.workflow_name)?;
    Some((workflow, version))
}

/// The names that one node of a blueprint uses, against the definitions.
fn node_problem(
    built: &BuiltBlueprint,
    facts: &NodeFacts<'_>,
    owner: &str,
    node: &GraphNodeSpec,
    found: &mut Found,
) {
    let node_owner = format!("{owner} node {}", node.node_id);
    let location = node_location(built, node.step_seq);
    kind_name_problems(found, &node_owner, node, facts, &location);
    queue_problem(found, &node_owner, node, facts, &location);
    published_value_problem(found, &node_owner, node, facts.workflow, &location);
    input_size_problem(found, &node_owner, node, facts, location.clone());
    for hook in node.kind.end_hooks() {
        facts.hook_rules.check(
            found,
            &node_owner,
            &DeclaredHookTarget::from(hook),
            location.clone(),
        );
    }
}

/// The names that the work of one node uses, by the kind of its work.
fn kind_name_problems(
    found: &mut Found,
    node_owner: &str,
    node: &GraphNodeSpec,
    facts: &NodeFacts<'_>,
    location: &ProblemLocation,
) {
    match &node.kind {
        GraphNodeKind::Task(spec) => {
            let target = WaitTarget::Task(spec.task_name.clone());
            step_listed(
                found,
                node_owner,
                facts.version.step_definitions.contains(&target),
                &spec.task_name,
                location.clone(),
            );
        }
        GraphNodeKind::ChildWorkflow(spec) => {
            let target = WaitTarget::Workflow(spec.workflow_name.clone());
            step_listed(
                found,
                node_owner,
                facts.version.step_definitions.contains(&target),
                &spec.workflow_name,
                location.clone(),
            );
        }
        GraphNodeKind::Sleep(spec) => {
            sleep_against_deadline(
                found,
                node_owner,
                spec.target,
                &facts.version.run_deadline,
                location.clone(),
            );
        }
        GraphNodeKind::SignalWait(spec) => {
            if !facts
                .workflow
                .signals
                .iter()
                .any(|signal| signal.name == spec.signal_name)
            {
                found.add(
                    CheckProblemCode::SignalNotDeclared,
                    node_owner,
                    &format!(
                        "the node waits for `{}` and the workflow does not declare it",
                        spec.signal_name
                    ),
                    location.clone(),
                );
            }
        }
        GraphNodeKind::Join => {}
    }
}

/// `PUBLISHED_VALUE_NOT_DECLARED` for the published value of `node`, when it has one.
fn published_value_problem(
    found: &mut Found,
    node_owner: &str,
    node: &GraphNodeSpec,
    workflow: &DeclaredWorkflow,
    location: &ProblemLocation,
) {
    let Some(name) = node.kind.publish_as() else {
        return;
    };
    if !workflow.published_value_names().contains(&name) {
        found.add(
            CheckProblemCode::PublishedValueNotDeclared,
            node_owner,
            &format!("the node publishes `{name}` and the workflow does not declare it"),
            location.clone(),
        );
    }
}

/// `NODE_INPUT_TOO_LARGE` for the static input of `node`.
fn input_size_problem(
    found: &mut Found,
    owner: &str,
    node: &GraphNodeSpec,
    facts: &NodeFacts<'_>,
    location: ProblemLocation,
) {
    let limit = usable_stored_value_limit(facts.defs);
    let Some(input) = node.kind.static_input() else {
        return;
    };
    if limit.is_some_and(|limit| input.len() > limit) {
        found.add(
            CheckProblemCode::NodeInputTooLarge,
            owner,
            &format!(
                "the static input has {} bytes; the cluster stored value limit is {}",
                input.len(),
                facts.defs.cluster_settings.stored_value_limit
            ),
            location,
        );
    }
}

/// What the rules about the names of the nodes of one blueprint read.
struct NodeFacts<'a> {
    workflow: &'a DeclaredWorkflow,
    version: &'a DeclaredWorkflowVersion,
    defs: &'a DeclaredDefinitions,
    hook_rules: &'a NodeHookRules<'a>,
}

/// `GRAPH_NESTS_ITSELF_WITHOUT_WAITS_FOR`: a node starts the graph that holds
/// it, with the same input, with no `waits_for` and no input from another node.
/// The builder is deterministic, so that child builds the same node, and the
/// nesting never ends. A node that waits, or that takes an input from another
/// node, or that gives another input, can end, so it is not reported. Pure.
fn self_nesting_problems(
    defs: &DeclaredDefinitions,
    built: &BuiltBlueprint,
    graph: &GraphBlueprint,
    owner: &str,
    found: &mut Found,
) {
    let built_version = version_number(&built.version);
    let newest = defs
        .workflow_versions
        .iter()
        .filter(|candidate| candidate.workflow_name == built.workflow_name)
        .filter_map(|candidate| version_number(&candidate.version))
        .max();
    for node in &graph.nodes {
        let GraphNodeKind::ChildWorkflow(spec) = &node.kind else {
            continue;
        };
        let same_version = match spec.version {
            Some(version) => Some(version) == built_version,
            None => newest.is_some() && newest == built_version,
        };
        let starts_itself = spec.workflow_name == built.workflow_name && same_version;
        let starts_with_its_parent = node.waits_for.is_none() && spec.input_bindings.is_empty();
        let same_input = spec.static_input.as_deref() == Some(built.check_input.as_slice());
        if starts_itself && starts_with_its_parent && same_input {
            found.add(
                CheckProblemCode::GraphNestsItselfWithoutWaitsFor,
                &format!("{owner} node {}", node.node_id),
                "the node starts this graph again with the same input and waits for nothing",
                node_location(built, node.step_seq),
            );
        }
    }
}

fn step_listed(
    found: &mut Found,
    owner: &str,
    listed: bool,
    name: &str,
    location: ProblemLocation,
) {
    if !listed {
        found.add(
            CheckProblemCode::NodeDefinitionNotInDefinitions,
            owner,
            &format!("the node runs `{name}`, and the definitions do not list it"),
            location,
        );
    }
}

/// `NODE_QUEUE_NOT_IN_DEFINITIONS`: a task node names a queue that no task and
/// no workflow of the definitions names, so no worker registers the queue.
fn queue_problem(
    found: &mut Found,
    owner: &str,
    node: &GraphNodeSpec,
    facts: &NodeFacts<'_>,
    location: &ProblemLocation,
) {
    let queue = match &node.kind {
        GraphNodeKind::Task(spec) => match &spec.queue_override {
            Some(queue) => queue,
            None => return,
        },
        GraphNodeKind::ChildWorkflow(_)
        | GraphNodeKind::Sleep(_)
        | GraphNodeKind::SignalWait(_)
        | GraphNodeKind::Join => return,
    };
    if facts.defs.queues.iter().any(|named| named.name == *queue) {
        return;
    }
    found.add(
        CheckProblemCode::NodeQueueNotInDefinitions,
        owner,
        &format!(
            "the node names the queue `{queue}`, and no task and no workflow of the definitions names it"
        ),
        location.clone(),
    );
}

/// `SLEEP_LONGER_THAN_DEADLINE`: a sleep of a fixed length that is longer than
/// the run deadline of the version.
fn sleep_against_deadline(
    found: &mut Found,
    owner: &str,
    target: GraphTimerTarget,
    deadline: &DeclaredRunDeadline,
    location: ProblemLocation,
) {
    let (
        GraphTimerTarget::AfterDuration { duration_micros },
        DeclaredRunDeadline::AfterDueMicros(limit),
    ) = (target, deadline)
    else {
        return;
    };
    // A deadline outside its bound is the parse's problem, and is not
    // compared.
    let Some(limit_micros) = super::parse::deadline_length_micros(limit) else {
        return;
    };
    if duration_micros > limit_micros {
        found.add(
            CheckProblemCode::SleepLongerThanDeadline,
            owner,
            &format!("the sleep lasts {duration_micros} microseconds; the run deadline is {limit_micros}"),
            location,
        );
    }
}
