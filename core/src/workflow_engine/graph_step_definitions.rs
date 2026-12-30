//! The step-list check of a graph build: each node's definition (the task of
//! a task node, the workflow of a child node) must be in the
//! `step_definitions` of the graph's version. The registration writes that
//! list as the version's wait edges of kind 1
//! (`perennial_workflow_version_waits`), so every worker reads the same list.
//!
//! A node outside the list is a wait edge that the run limit order never
//! checked, so the build is refused (`GRAPH_BUILD_REFUSED`, one problem
//! `NODE_DEFINITION_NOT_IN_DEFINITIONS` per such node) and writes nothing;
//! the fix is a version that lists the definition. A node whose definition is
//! not registered is outside the list too. The check runs after the build's
//! shape rules and before the build writes any row (its end hook targets
//! included).
//!
//! A node whose call declares its own list (`among`) must also be in that list
//! (`NODE_DEFINITION_NOT_IN_CANDIDATES`). That rule reads no database, so it is a
//! shape rule: `perennial check` finds a wrong pick of a check input too.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeSet;

use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{column, read_on, StatementLog};
use crate::broker::error::BrokerError;
use crate::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphNodeKind, GraphValidationProblem,
};
use perennial_core_db::db::{ParameterType, PooledConnection, TypedStatement, WorkDeadline};

/// `perennial_workflow_version_waits.edge_kind` of a `step_definitions` entry.
const EDGE_KIND_STEP: i16 = 1;

static NODE_DEFINITIONS_NOT_LISTED: TypedStatement = TypedStatement::new(
    "graph_build_node_definitions_not_listed",
    "SELECT n.target_kind, n.name \
     FROM unnest($2::smallint[], $3::text[]) AS n(target_kind, name) \
     WHERE NOT EXISTS ( \
         SELECT 1 FROM perennial.perennial_workflow_version_waits e \
         WHERE e.workflow_version_id = $1 AND e.edge_kind = $4 AND e.target_kind = n.target_kind \
           AND e.target_id = CASE n.target_kind \
               WHEN 1 THEN (SELECT t.task_name_id FROM perennial.perennial_task_names t WHERE t.name = n.name) \
               ELSE (SELECT w.workflow_id FROM perennial.perennial_workflows w WHERE w.name = n.name) END \
     ) \
     ORDER BY n.target_kind, n.name",
    &[
        ParameterType::Int4,
        ParameterType::Int2Array,
        ParameterType::TextArray,
        ParameterType::Int2,
    ],
);

/// The definition of a node that runs work: a task or a child workflow.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum NodeDefinition {
    Task(String),
    Workflow(String),
}

impl NodeDefinition {
    /// The definition of a node; `None` for a node that runs no work (a
    /// sleep, a signal wait, a join). Pure.
    fn of(kind: &GraphNodeKind) -> Option<Self> {
        match kind {
            GraphNodeKind::Task(spec) => Some(Self::Task(spec.task_name.clone())),
            GraphNodeKind::ChildWorkflow(spec) => Some(Self::Workflow(spec.workflow_name.clone())),
            GraphNodeKind::Sleep(_) | GraphNodeKind::SignalWait(_) | GraphNodeKind::Join => None,
        }
    }

    /// `perennial_workflow_version_waits.target_kind` and the name. Pure.
    fn edge_target(&self) -> (i16, &str) {
        match self {
            Self::Task(name) => (1, name),
            Self::Workflow(name) => (2, name),
        }
    }

    fn describe(&self) -> String {
        match self {
            Self::Task(name) => format!("the task {name:?}"),
            Self::Workflow(name) => format!("the workflow {name:?}"),
        }
    }
}

/// One problem for each node whose definition is outside the list that its own
/// call declares (`among`), in node order. Pure.
pub(crate) fn nodes_outside_their_candidates(
    blueprint: &GraphBlueprint,
) -> impl Iterator<Item = GraphValidationProblem> + '_ {
    blueprint.nodes.iter().filter_map(|node| {
        let (name, candidates) = match &node.kind {
            GraphNodeKind::Task(spec) => (&spec.task_name, &spec.candidates),
            GraphNodeKind::ChildWorkflow(spec) => (&spec.workflow_name, &spec.candidates),
            GraphNodeKind::Sleep(_) | GraphNodeKind::SignalWait(_) | GraphNodeKind::Join => {
                return None;
            }
        };
        let definition = NodeDefinition::of(&node.kind)?;
        (!candidates.hold(name)).then(|| GraphValidationProblem::NodeDefinitionNotInCandidates {
            step_seq: node.step_seq,
            definition: definition.describe(),
        })
    })
}

/// The problems of the nodes whose definition is outside the version's
/// `step_definitions`, in node order; empty when every node is listed.
///
/// Errors: a failed statement or a row that does not decode; a row of a target
/// kind that the statement was not given ([`BrokerError::ReadContract`]).
pub(crate) async fn nodes_outside_step_definitions_on(
    conn: &mut PooledConnection,
    log: StatementLog,
    workflow_version_id: i32,
    blueprint: &GraphBlueprint,
    deadline: WorkDeadline,
) -> Result<Vec<GraphValidationProblem>, BrokerError> {
    let distinct: BTreeSet<NodeDefinition> = blueprint
        .nodes
        .iter()
        .filter_map(|node| NodeDefinition::of(&node.kind))
        .collect();
    if distinct.is_empty() {
        return Ok(Vec::new());
    }
    let (kinds, names): (Vec<i16>, Vec<&str>) =
        distinct.iter().map(NodeDefinition::edge_target).unzip();
    let statement = NODE_DEFINITIONS_NOT_LISTED
        .bind()
        .value(&workflow_version_id)
        .value(&kinds)
        .value(&names)
        .value(&EDGE_KIND_STEP)
        .finish();
    let rows = read_on(conn, log, &statement, deadline).await?;
    let not_listed = rows
        .iter()
        .map(|row| -> Result<NodeDefinition, BrokerError> {
            let kind: i16 = column(row, &NODE_DEFINITIONS_NOT_LISTED, "target_kind")?;
            let name: String = column(row, &NODE_DEFINITIONS_NOT_LISTED, "name")?;
            match kind {
                1 => Ok(NodeDefinition::Task(name)),
                2 => Ok(NodeDefinition::Workflow(name)),
                other => Err(ContractBreach::impossible(
                    format!("the step list of workflow version {workflow_version_id}"),
                    format!("its read answered the target kind {other}, which it was not given"),
                )
                .into()),
            }
        })
        .collect::<Result<BTreeSet<NodeDefinition>, BrokerError>>()?;
    Ok(problems_of(blueprint, &not_listed))
}

/// One problem per node whose definition is in `not_listed`. Pure.
fn problems_of(
    blueprint: &GraphBlueprint,
    not_listed: &BTreeSet<NodeDefinition>,
) -> Vec<GraphValidationProblem> {
    blueprint
        .nodes
        .iter()
        .filter_map(|node| {
            let definition = NodeDefinition::of(&node.kind)?;
            not_listed.contains(&definition).then(|| {
                GraphValidationProblem::NodeDefinitionNotInDefinitions {
                    step_seq: node.step_seq,
                    definition: definition.describe(),
                }
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {

    use super::*;

    use crate::workflow_engine::call_candidates::CallCandidates;
    use crate::workflow_engine::graph_runtime::{
        validate_graph_blueprint, GraphChildNodeSpec, GraphEdge, GraphEndRule, GraphNodeSpec,
        GraphTaskNodeSpec,
    };

    #[test]
    fn each_node_of_a_definition_outside_the_list_is_one_problem_and_a_listed_node_is_none() {
        let blueprint = GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(1, "a", GraphTaskNodeSpec::new("t.listed"), vec![]),
                GraphNodeSpec::task(2, "b", GraphTaskNodeSpec::new("t.other"), vec![]),
                GraphNodeSpec::child(
                    3,
                    "c",
                    GraphChildNodeSpec::new("wf.other"),
                    vec![GraphEdge::succeeded(1)],
                ),
                GraphNodeSpec::task(4, "d", GraphTaskNodeSpec::new("t.other"), vec![]),
            ],
            end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(2)]),
        };
        let not_listed: BTreeSet<NodeDefinition> = [
            NodeDefinition::Task("t.other".to_owned()),
            NodeDefinition::Workflow("wf.other".to_owned()),
        ]
        .into_iter()
        .collect();
        let problems = problems_of(&blueprint, &not_listed);
        let steps: Vec<i32> = problems
            .iter()
            .map(|problem| {
                let GraphValidationProblem::NodeDefinitionNotInDefinitions { step_seq, .. } =
                    problem
                else {
                    panic!("unexpected problem {problem:?}")
                };
                *step_seq
            })
            .collect();
        assert_eq!(steps, vec![2, 3, 4]);
        assert!(problems
            .iter()
            .all(|p| p.code() == "NODE_DEFINITION_NOT_IN_DEFINITIONS"));
        assert!(problems_of(&blueprint, &BTreeSet::new()).is_empty());
    }

    /// The node of a task and the node of a child, each with the list `among`.
    fn picks_of(among: &[&str]) -> GraphBlueprint {
        let candidates =
            || CallCandidates::Among(among.iter().map(|name| (*name).to_owned()).collect());
        let task = GraphTaskNodeSpec {
            candidates: candidates(),
            ..GraphTaskNodeSpec::new("t.a")
        };
        let child = GraphChildNodeSpec {
            candidates: candidates(),
            ..GraphChildNodeSpec::new("w.a")
        };
        GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(1, "task".to_owned(), task, vec![]),
                GraphNodeSpec::child(2, "child".to_owned(), child, vec![]),
            ],
            end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1), GraphEdge::succeeded(2)]),
        }
    }

    #[test]
    fn a_node_outside_the_list_of_its_call_is_a_problem_and_a_node_of_the_list_is_none() {
        assert_eq!(validate_graph_blueprint(&picks_of(&["t.a", "w.a"])), Ok(()));
        assert_eq!(
            validate_graph_blueprint(&picks_of(&["t.b"])),
            Err(vec![
                GraphValidationProblem::NodeDefinitionNotInCandidates {
                    step_seq: 1,
                    definition: "the task \"t.a\"".to_owned(),
                },
                GraphValidationProblem::NodeDefinitionNotInCandidates {
                    step_seq: 2,
                    definition: "the workflow \"w.a\"".to_owned(),
                },
            ])
        );
    }

    /// The stored form of a graph does not hold the list, so a changed list
    /// changes no stored shape.
    #[test]
    fn the_stored_node_does_not_hold_the_list_of_its_call() {
        let stored = |blueprint: &GraphBlueprint| {
            serde_json::to_string(&blueprint.nodes).expect("the nodes write")
        };
        assert_eq!(stored(&picks_of(&["t.a"])), stored(&picks_of(&["t.b"])));
    }
}
