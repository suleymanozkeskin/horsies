//! Graph workflows: the typed DSL, graph workflow builders, the
//! conversion to the core's spec data, the start and the handle of a run.
//!
//! A graph workflow builder is a registered function that builds a spec as
//! data, in the client: the nodes of registered tasks ([`TaskNode`], from
//! the generated `name::node()`), child graph nodes ([`GraphWorkflowNode`],
//! of another builder), their links, and the output. The builder name
//! identifies the graph. Each build gets a new [`GraphWorkflowSpecBuilder`]
//! of the registering app, which resolves each task node against the tasks
//! of that app when the node is added. `GraphWorkflowSpecBuilder::finish`
//! checks the spec with Python's rules and codes before anything is
//! written.

mod builder;
mod child_node;
mod context;
mod dependency;
mod handle;
mod input;
mod node;
mod registry;
mod spec;
mod spec_data;
mod start;

pub use builder::{
    GraphWorkflowBuilder, GraphWorkflowBuilderNotFound, GraphWorkflowBuilderRegistration,
};
pub use child_node::GraphWorkflowNode;
pub use context::{GraphContext, GraphContextError};
pub use dependency::NoGraphOutput;
pub use handle::{GraphNodeInfo, GraphWorkflowHandle, GraphWorkflowReadError, NodeResult};
pub use node::{InputField, JoinType, NodeKey, NodeRef, TaskNode, TypedNodeRef};
pub use spec::{GraphWorkflowSpec, GraphWorkflowSpecBuilder, SuccessCase, SuccessPolicy};

pub(crate) use node::NodeRegistration;
pub(crate) use registry::WorkflowRegistry;

/// Nodes and builders for the tests of other modules of the crate.
#[cfg(test)]
pub(crate) mod tests_support {
    pub(crate) use super::node::tests::add;

    /// A spec builder named `name` whose task nodes resolve against the
    /// tasks of `app`, as a build of a builder registered on `app` gets.
    pub(crate) fn app_spec_builder(
        app: &crate::Horsies,
        name: &str,
    ) -> crate::GraphWorkflowSpecBuilder {
        crate::GraphWorkflowSpecBuilder::new(name, std::sync::Arc::clone(app.functions()))
    }

    /// A task node of `task_name` with no parameters and the output `u32`.
    pub(crate) fn unit_task_node(task_name: &str) -> crate::TaskNode<u32, ()> {
        super::node::tests::task_node::<u32, ()>(task_name)
    }
}
pub(crate) use builder::{handle_on, start_not_found};
pub(crate) use start::{new_workflow_id, WorkflowStarter};
// The workflow spec data vectors of the stored forms, through the DSL.
#[cfg(test)]
mod stored_form_vector_tests;
// The stored options text of a node with its deadline, for the stored-form
// vectors (`crate::stored_form_vectors::task_options`).
#[cfg(test)]
pub(crate) use node::NodeDeadline;
// The body of a built node, for the tests of the node resolution.
#[cfg(test)]
pub(crate) use spec::SpecBody;
#[cfg(test)]
pub(crate) use spec_data::task_options_text;

/// The start errors and the handle errors of the core's catalogs, with
/// Python's codes.
pub use horsies_core::{
    HandleResult, StartRefusalCause, WorkflowHandleError, WorkflowHandleErrorCode,
    WorkflowStartError, WorkflowStartErrorCode,
};

/// The workflow types of the core: the error policy, the statuses, the
/// summary of a child graph run and the graph meta of a task. The run
/// state of the core (`RunState`) keeps its client name, `WorkflowStatus`.
pub use horsies_core::{
    OnError, RunState as WorkflowStatus, SubWorkflowSummary, WorkflowMetadata, WorkflowNodeStatus,
};

/// A JSON value kept as its stored text: the `output` of a
/// [`SubWorkflowSummary`].
pub use horsies_core::JsonText;
