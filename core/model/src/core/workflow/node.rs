use std::marker::PhantomData;

use serde::{Deserialize, Serialize};

/// Dependency join semantics for workflow tasks.
///
/// Controls when a dependent task becomes ready based on its
/// upstream dependencies' statuses.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JoinType {
    /// Wait for all dependencies to reach a terminal state.
    #[default]
    All,
    /// Run as soon as any single dependency completes successfully.
    Any,
    /// Run when at least `min_success` dependencies complete successfully.
    Quorum,
}

impl std::fmt::Display for JoinType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::All => write!(f, "all"),
            Self::Any => write!(f, "any"),
            Self::Quorum => write!(f, "quorum"),
        }
    }
}

/// Typed key for accessing a workflow task's result.
///
/// The phantom type `T` encodes the expected result type at compile time.
#[derive(Debug)]
pub struct NodeKey<T> {
    node_id: String,
    _phantom: PhantomData<T>,
}

impl<T> NodeKey<T> {
    /// Create a new typed node key.
    pub fn new(node_id: String) -> Self {
        Self {
            node_id,
            _phantom: PhantomData,
        }
    }

    /// The stable node identifier.
    pub fn node_id(&self) -> &str {
        &self.node_id
    }
}

impl<T> Clone for NodeKey<T> {
    fn clone(&self) -> Self {
        Self {
            node_id: self.node_id.clone(),
            _phantom: PhantomData,
        }
    }
}

impl<T> PartialEq for NodeKey<T> {
    fn eq(&self, other: &Self) -> bool {
        self.node_id == other.node_id
    }
}

impl<T> Eq for NodeKey<T> {}

impl<T> std::hash::Hash for NodeKey<T> {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.node_id.hash(state);
    }
}

/// Whether a sub-workflow node gives its child workflow params. The client
/// sets it when it defines the node; the core branches on it and never reads
/// the choice from the input text.
///
/// The node's input text (`AnyNode::input_json`) is required in both cases:
/// the node row stores it, and a child definition with params receives it. For
/// `NotGiven` it is `{}` from every client, Python's stored form of no
/// params.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SubWorkflowParameters {
    /// The node gives no params. A child definition without params takes
    /// such a node.
    NotGiven,
    /// The node gives params: a static input, `args_from` members, or both.
    /// A child definition without params refuses such a node.
    Given,
}

impl SubWorkflowParameters {
    /// The value that a sub-workflow node row stores in
    /// `perennial_graph_nodes.child_input_given`: `NOT_GIVEN` or `GIVEN`.
    /// A task node row stores `NULL`.
    pub fn as_stored(self) -> &'static str {
        match self {
            Self::NotGiven => "NOT_GIVEN",
            Self::Given => "GIVEN",
        }
    }

    /// The choice of a stored value; `None` for any other text.
    pub fn from_stored(value: &str) -> Option<Self> {
        match value {
            "NOT_GIVEN" => Some(Self::NotGiven),
            "GIVEN" => Some(Self::Given),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sub_workflow_params_round_trip_through_the_stored_value() {
        for params in [
            SubWorkflowParameters::NotGiven,
            SubWorkflowParameters::Given,
        ] {
            assert_eq!(
                SubWorkflowParameters::from_stored(params.as_stored()),
                Some(params)
            );
        }
        assert_eq!(
            SubWorkflowParameters::as_stored(SubWorkflowParameters::NotGiven),
            "NOT_GIVEN"
        );
        assert_eq!(
            SubWorkflowParameters::as_stored(SubWorkflowParameters::Given),
            "GIVEN"
        );
        for refused in ["", "not_given", "NotGiven", "GIVEN "] {
            assert_eq!(
                SubWorkflowParameters::from_stored(refused),
                None,
                "{refused:?}"
            );
        }
    }

    #[test]
    fn join_type_serde() {
        let jt = JoinType::Quorum;
        let json = serde_json::to_string(&jt).unwrap();
        assert_eq!(json, "\"quorum\"");
        let back: JoinType = serde_json::from_str(&json).unwrap();
        assert_eq!(back, jt);
    }

    #[test]
    fn join_type_default_is_all() {
        assert_eq!(JoinType::default(), JoinType::All);
    }

    #[test]
    fn join_type_display() {
        assert_eq!(JoinType::All.to_string(), "all");
        assert_eq!(JoinType::Any.to_string(), "any");
        assert_eq!(JoinType::Quorum.to_string(), "quorum");
    }

    #[test]
    fn node_key_typed() {
        let key_i32: NodeKey<i32> = NodeKey::new("step_a".to_owned());
        let key_str: NodeKey<String> = NodeKey::new("step_b".to_owned());
        assert_eq!(key_i32.node_id(), "step_a");
        assert_eq!(key_str.node_id(), "step_b");
    }
}
