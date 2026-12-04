//! The child graph node: a node whose run is a child graph run of a
//! registered graph workflow builder (Python `builder.node(...)(...)`).
//!
//! The node names the child by its builder name and carries the builder's
//! input type `I` and output type `T`. Whether it gives the child an input
//! follows from `I`: a builder without input (`I = ()`) gets none, and the
//! core stores `NOT_GIVEN`; a builder with input gets the members that the
//! node sets, and the core stores `GIVEN`. The core never reads the choice
//! from the input text.

use std::any::TypeId;
use std::marker::PhantomData;

use serde::de::DeserializeOwned;
use serde::Serialize;

use super::input::NodeInput;
use super::node::{
    decode_check, input_with_member, whole_input, AllowFailed, InputCheck, InputField, JoinType,
    NodeIdChoice, NodeKey, NodeLinks, NodeRef, TypedNodeRef,
};
use crate::{HorsiesError, TaskOutcome};

/// The input of a child graph node, encoded.
#[derive(Debug, Clone)]
pub(crate) enum NodeParams {
    /// The child's builder takes no input (`I = ()`). Its stored input is
    /// `{}`, as Python stores a node with no inputs.
    NotGiven,
    /// The input as one object; `args_from` members merge into it.
    Given(NodeInput),
}

/// A graph node whose run is a child graph run of the builder with input
/// `I` and output `T`.
///
/// Make one with the generated `name::node()` of a builder attribute, or
/// with `GraphWorkflowBuilder::node`; add it with
/// `GraphWorkflowSpecBuilder::graph_workflow`.
pub struct GraphWorkflowNode<I, T> {
    pub(crate) builder_name: String,
    pub(crate) params: NodeParams,
    pub(crate) params_check: InputCheck,
    pub(crate) links: NodeLinks,
    types: PhantomData<fn() -> (I, T)>,
}

impl<I, T> std::fmt::Debug for GraphWorkflowNode<I, T> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("GraphWorkflowNode")
            .field("builder_name", &self.builder_name)
            .field("node_id", &self.links.node_id)
            .field("join", &self.links.join)
            .finish_non_exhaustive()
    }
}

impl<I, T> GraphWorkflowNode<I, T>
where
    I: Serialize + DeserializeOwned + 'static,
    T: 'static,
{
    /// A node of the builder named `builder_name`: no input for a builder
    /// without input (`I = ()`), else an input with no member.
    pub(crate) fn of_builder(builder_name: &str) -> Self {
        let params = match TypeId::of::<I>() == TypeId::of::<()>() {
            true => NodeParams::NotGiven,
            false => NodeParams::Given(NodeInput::empty()),
        };
        Self {
            builder_name: builder_name.to_owned(),
            params,
            params_check: decode_check::<I>,
            links: NodeLinks::new(),
            types: PhantomData,
        }
    }

    fn owner(&self) -> String {
        format!("'{}' (child graph)", self.builder_name)
    }

    /// Give the child `input` as a whole; it replaces every member set
    /// before. For a builder without input (`I = ()`), the node gives no
    /// input and this changes nothing.
    ///
    /// Errors: `GRAPH_INPUT_NOT_SERIALIZABLE` (HRS-031) for an input
    /// that does not encode or read back as `I`;
    /// `GRAPH_POSITIONAL_INPUT_NOT_SUPPORTED` (HRS-026) for an input that
    /// does not encode as a JSON object.
    #[expect(
        clippy::needless_pass_by_value,
        reason = "a public builder method takes the input by value, as a start does; a reference \
                  would change every caller"
    )]
    pub fn set_input(mut self, input: I) -> Result<Self, HorsiesError> {
        match &self.params {
            NodeParams::NotGiven => {}
            NodeParams::Given(_) => {
                self.params = NodeParams::Given(whole_input(&self.owner(), &input)?);
            }
        }
        Ok(self)
    }

    /// Give the child one input member, encoded and read back as a send
    /// does.
    ///
    /// Errors: `GRAPH_INPUT_NOT_SERIALIZABLE` (HRS-031) for a value that
    /// does not encode or read back as `F`.
    #[expect(
        clippy::needless_pass_by_value,
        reason = "a public builder method takes the field value by value, as a send does; a \
                  reference would change every caller"
    )]
    pub fn set<F>(mut self, field: InputField<I, F>, value: F) -> Result<Self, HorsiesError>
    where
        F: Serialize + DeserializeOwned,
    {
        let owner = self.owner();
        let input = self.given_input();
        self.params = NodeParams::Given(input_with_member(&owner, input, field.name(), &value)?);
        Ok(self)
    }

    /// Give the child the result of `source` as the input member `field`
    /// (Python `args_from`). The node then waits for `source`.
    pub fn arg_from<S, E>(
        mut self,
        field: InputField<I, TaskOutcome<S, E>>,
        source: TypedNodeRef<S>,
    ) -> Self {
        self.params = NodeParams::Given(self.given_input());
        self.links.take_result(field.name(), source.untyped());
        self
    }

    /// The input members given so far. A field token exists only for an
    /// input type with fields, so the node of a builder without input never
    /// reaches here with `NotGiven`.
    fn given_input(&mut self) -> NodeInput {
        match std::mem::replace(&mut self.params, NodeParams::NotGiven) {
            NodeParams::Given(input) => input,
            NodeParams::NotGiven => NodeInput::empty(),
        }
    }

    /// Wait for `dependency`.
    pub fn waits_for<R: Into<NodeRef>>(mut self, dependency: R) -> Self {
        self.links.wait_for(dependency.into());
        self
    }

    /// Wait for each of `dependencies`.
    pub fn waits_for_all<D, R>(mut self, dependencies: D) -> Self
    where
        D: IntoIterator<Item = R>,
        R: Into<NodeRef>,
    {
        for dependency in dependencies {
            self.links.wait_for(dependency.into());
        }
        self
    }

    /// Set the node id, as `TaskNode::node_id`.
    pub fn node_id(mut self, id: impl Into<String>) -> Self {
        self.links.node_id = NodeIdChoice::Given(id.into());
        self
    }

    /// The failed or skipped dependencies that the node tolerates, as
    /// `TaskNode::allow_failed_dependencies`.
    pub fn allow_failed_dependencies(mut self, allow: AllowFailed) -> Self {
        self.links.allow_failed_dependencies = allow;
        self
    }

    /// Start when every dependency is terminal (the default).
    pub fn join_all(mut self) -> Self {
        self.links.join = JoinType::All;
        self
    }

    /// Start when one dependency is COMPLETED.
    pub fn join_any(mut self) -> Self {
        self.links.join = JoinType::Any;
        self
    }

    /// Start when `min_success` dependencies are COMPLETED.
    pub fn join_quorum(mut self, min_success: u32) -> Self {
        self.links.join = JoinType::Quorum { min_success };
        self
    }

    /// The key of the node's result, when the node has a given node id.
    pub fn key(&self) -> Option<NodeKey<T>> {
        match &self.links.node_id {
            NodeIdChoice::Given(id) => Some(NodeKey::new(id.clone())),
            NodeIdChoice::Auto => None,
        }
    }

    /// The builder name of the child graph.
    pub fn builder_name(&self) -> &str {
        &self.builder_name
    }
}

#[cfg(test)]
mod tests {
    use serde::Deserialize;

    use super::*;
    use crate::workflow::node::BuilderId;
    use crate::HorsiesErrorCode;

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    struct RegionInput {
        region: String,
    }

    fn region() -> InputField<RegionInput, String> {
        InputField::raw("region")
    }

    fn node() -> GraphWorkflowNode<RegionInput, u32> {
        GraphWorkflowNode::of_builder("regional")
    }

    #[test]
    fn a_node_of_a_builder_without_input_gives_none() {
        let node = GraphWorkflowNode::<(), u32>::of_builder("nightly");
        assert!(matches!(node.params, NodeParams::NotGiven));
        let node = node.set_input(()).unwrap();
        assert!(matches!(node.params, NodeParams::NotGiven));
    }

    #[test]
    fn a_node_of_a_builder_with_input_gives_an_empty_input() {
        let NodeParams::Given(input) = &node().params else {
            panic!("the node of a builder with input gives one");
        };
        assert_eq!(input.to_text(), "{}");
    }

    #[test]
    fn a_whole_input_is_stored_as_an_object() {
        let node = node()
            .set_input(RegionInput {
                region: "eu".to_owned(),
            })
            .unwrap();
        let NodeParams::Given(input) = &node.params else {
            panic!("the node gives an input");
        };
        assert_eq!(input.to_text(), r#"{"region":"eu"}"#);
    }

    #[test]
    fn set_and_arg_from_give_members() {
        let set = node().set(region(), "us".to_owned()).unwrap();
        let NodeParams::Given(input) = &set.params else {
            panic!("the node gives an input");
        };
        assert_eq!(input.to_text(), r#"{"region":"us"}"#);
        let source = TypedNodeRef::<u32>::new(NodeRef::new(BuilderId::next(), 0));
        let field: InputField<RegionInput, TaskOutcome<u32, std::convert::Infallible>> =
            InputField::raw("count");
        let taken = node().arg_from(field, source);
        assert!(matches!(taken.params, NodeParams::Given(_)));
        assert_eq!(taken.links.dependencies, vec![source.untyped()]);
    }

    #[test]
    fn an_input_that_is_not_an_object_is_refused() {
        let refused = GraphWorkflowNode::<u64, u32>::of_builder("count")
            .set_input(3)
            .unwrap_err();
        assert_eq!(
            refused.code,
            Some(HorsiesErrorCode::GraphPositionalInputNotSupported)
        );
    }
}
