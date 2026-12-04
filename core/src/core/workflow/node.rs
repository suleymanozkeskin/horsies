use std::collections::HashMap;
use std::marker::PhantomData;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::core::workflow::spec::MAX_WORKFLOW_NODES;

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
    /// `horsies_graph_nodes.child_input_given`: `NOT_GIVEN` or `GIVEN`.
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

/// Which dependencies that ended `FAILED` or `SKIPPED` a node runs after.
/// Only join `all` reads it; joins `any` and `quorum` do not. The stored form
/// is `horsies_graph_nodes.allow_failed_dependencies` (`NONE`, `ALL` or
/// `ONLY`) with `allow_failed_dependency_indices`, the list, set exactly on
/// `ONLY`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailedDependencyTolerance {
    /// Stored `NONE`. A dependency that ended `FAILED` or `SKIPPED` skips the
    /// node.
    None,
    /// Stored `ALL`. The node runs after every dependency ended, `FAILED`
    /// and `SKIPPED` ones included.
    All,
    /// Stored `ONLY` with the list. A listed dependency is handled as under
    /// `All`; every other one as under `None`.
    Only(ToleratedDependencies),
}

impl FailedDependencyTolerance {
    /// The stored kind: `NONE`, `ALL` or `ONLY`. Pure.
    pub fn stored_kind(&self) -> &'static str {
        match self {
            Self::None => "NONE",
            Self::All => "ALL",
            Self::Only(_) => "ONLY",
        }
    }

    /// The stored list as the start binds it: the JSON array text of the
    /// tolerated indexes (`[0,2]`) on `Only`, `None` on `None` and `All`.
    /// Pure; cannot fail.
    pub fn stored_list(&self) -> Option<String> {
        match self {
            Self::None | Self::All => None,
            Self::Only(tolerated) => Some(tolerated.stored_text()),
        }
    }

    /// The tolerance of a stored pair: the kind text and the list.
    ///
    /// Pure. Outcomes: `Ok` for `NONE` and `ALL` with no list and for `ONLY`
    /// with a list that [`ToleratedDependencies::from_stored`] reads;
    /// [`StoredToleranceRefused::UnknownKind`] for any other kind;
    /// [`StoredToleranceRefused::ListOnNoneOrAll`];
    /// [`StoredToleranceRefused::NoListOnOnly`]; the refusals of the list.
    /// It does not check that each index is a dependency of the node: the
    /// table CHECK holds that.
    pub fn from_stored(
        kind: &str,
        indices: Option<Vec<i32>>,
    ) -> Result<Self, StoredToleranceRefused> {
        match (kind, indices) {
            ("NONE", None) => Ok(Self::None),
            ("ALL", None) => Ok(Self::All),
            ("ONLY", Some(indices)) => ToleratedDependencies::from_stored(indices).map(Self::Only),
            ("NONE" | "ALL", Some(_)) => Err(StoredToleranceRefused::ListOnNoneOrAll),
            ("ONLY", None) => Err(StoredToleranceRefused::NoListOnOnly),
            (other, _) => Err(StoredToleranceRefused::UnknownKind {
                kind: other.to_owned(),
            }),
        }
    }
}

/// The tolerated dependencies of one node: node indexes, strictly ascending,
/// at least one, each below [`MAX_WORKFLOW_NODES`]. Strict ascent over that
/// range holds at most `MAX_WORKFLOW_NODES` entries. Only the spec-data parse
/// (which also requires that each index is a dependency of the node) and the
/// stored-form decode ([`Self::from_stored`], which the serde form of
/// [`AnyNode`] reads through) construct it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "Vec<i32>")]
pub struct ToleratedDependencies(Vec<usize>);

impl ToleratedDependencies {
    /// The tolerated node indexes, strictly ascending. Pure.
    pub fn indices(&self) -> &[usize] {
        &self.0
    }

    /// The list of the spec-data parse, after its checks: not empty,
    /// strictly ascending, each index a node of the spec and a dependency of
    /// the node.
    ///
    /// # Panics
    ///
    /// When `positions` is empty, not strictly ascending, or holds an index
    /// at or above [`MAX_WORKFLOW_NODES`]: the parse refuses each (a defect
    /// otherwise).
    pub(crate) fn of_parsed(positions: Vec<usize>) -> Self {
        assert!(
            !positions.is_empty()
                && positions.windows(2).all(|pair| pair[0] < pair[1])
                && positions
                    .iter()
                    .all(|position| *position < MAX_WORKFLOW_NODES),
            "the spec-data parse passed a tolerated list that is empty, not strictly ascending \
             or out of range: {positions:?}",
        );
        Self(positions)
    }

    /// The list of a stored `allow_failed_dependency_indices` value.
    ///
    /// Pure. Outcomes: `Ok`; [`StoredToleranceRefused::EmptyList`];
    /// [`StoredToleranceRefused::IndexOutOfRange`] at the first item below 0
    /// or at or above [`MAX_WORKFLOW_NODES`];
    /// [`StoredToleranceRefused::NotAscending`] at the first item that is not
    /// above the item before it. The walk stops at the first refusal, so it
    /// reads at most `MAX_WORKFLOW_NODES + 1` items.
    pub fn from_stored(indices: Vec<i32>) -> Result<Self, StoredToleranceRefused> {
        if indices.is_empty() {
            return Err(StoredToleranceRefused::EmptyList);
        }
        let mut positions: Vec<usize> = Vec::with_capacity(indices.len());
        for (item, index) in indices.into_iter().enumerate() {
            let position = match usize::try_from(index) {
                Ok(position) if position < MAX_WORKFLOW_NODES => position,
                Ok(_) | Err(_) => return Err(StoredToleranceRefused::IndexOutOfRange { item }),
            };
            if positions
                .last()
                .is_some_and(|previous| position <= *previous)
            {
                return Err(StoredToleranceRefused::NotAscending { item });
            }
            positions.push(position);
        }
        Ok(Self(positions))
    }

    /// The JSON array text of the indexes, with no space (`[0,2]`). Pure.
    fn stored_text(&self) -> String {
        let items: Vec<String> = self.0.iter().map(usize::to_string).collect();
        format!("[{}]", items.join(","))
    }
}

impl TryFrom<Vec<i32>> for ToleratedDependencies {
    type Error = StoredToleranceRefused;

    /// [`ToleratedDependencies::from_stored`].
    fn try_from(indices: Vec<i32>) -> Result<Self, Self::Error> {
        Self::from_stored(indices)
    }
}

/// A stored tolerance that no writer writes. The read that meets it names
/// its statement; the text holds an unknown kind, never the list.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum StoredToleranceRefused {
    /// The kind is not `NONE`, `ALL` or `ONLY`.
    #[error("the tolerance kind {kind:?} is not NONE, ALL or ONLY")]
    UnknownKind { kind: String },
    /// A `NONE` or `ALL` tolerance holds a list.
    #[error("a NONE or ALL tolerance holds a list of tolerated dependencies")]
    ListOnNoneOrAll,
    /// An `ONLY` tolerance holds no list.
    #[error("an ONLY tolerance holds no list of tolerated dependencies")]
    NoListOnOnly,
    /// The list is empty.
    #[error("the list of tolerated dependencies is empty")]
    EmptyList,
    /// The item is not above the item before it.
    #[error("item {item} of the tolerated dependencies is not above the item before it")]
    NotAscending { item: usize },
    /// The item is not a node index.
    #[error("item {item} of the tolerated dependencies is not a node index")]
    IndexOutOfRange { item: usize },
}

/// Type-erased node stored in `WorkflowSpec.tasks`.
///
/// Contains all fields needed for validation, DB insertion, and engine
/// execution. Built from a client's spec data
/// ([`crate::parse_workflow_spec_data`]).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AnyNode {
    /// Registered task function name.
    pub task_name: String,

    /// The encoded input of the node's task as one JSON value, as the client
    /// encoded it. Every node has one; the core never supplies a default.
    ///
    /// A node that sets no fields carries the client's encoding of an empty
    /// input: `{}` from Python (no keyword arguments), `null` from a Rust
    /// `()` input. The node row stores the text as written, and the task
    /// decodes it as stored. `args_from` and workflow context members merge
    /// into it at enqueue, so a node with members has an object input.
    pub input_json: String,

    /// Indices of upstream dependencies in the spec's task list.
    pub dependencies: Vec<usize>,

    /// Map of kwarg_name -> dependency index for result injection.
    pub args_from: HashMap<String, usize>,

    /// Node IDs of dependencies whose results should populate WorkflowContext.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub workflow_context_from: Option<Vec<String>>,

    /// Queue override (None = use default).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub queue: Option<String>,

    /// Priority override (None = use default).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub priority: Option<i32>,

    /// Which dependencies that ended `FAILED` or `SKIPPED` the node runs
    /// after.
    pub allow_failed_dependencies: FailedDependencyTolerance,

    /// Join semantics for dependency resolution.
    pub join: JoinType,

    /// Minimum successful dependencies required for `JoinType::Quorum`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub min_success: Option<i32>,

    /// Task expiry deadline.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub good_until: Option<DateTime<Utc>>,

    /// Zero-based position in the spec's task list.
    pub index: usize,

    /// Stable node identifier, as the client gave it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,

    /// Serialized TaskOptions JSON.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub task_options_json: Option<String>,

    /// Whether this node represents a sub-workflow. Always false in core scope.
    pub is_subworkflow: bool,

    /// Stable definition key for sub-workflow runtime resolution.
    /// Set when the sub-workflow's spec has a `definition_key`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sub_definition_key: Option<String>,

    /// Whether a sub-workflow node gives its child params, as the client set
    /// it. A task node has no child, so it gives none: `NotGiven`.
    pub sub_workflow_params: SubWorkflowParameters,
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

    #[test]
    fn any_node_serde_round_trip() {
        let any = AnyNode {
            task_name: "fetch".to_owned(),
            input_json: r#"{"url": "https://example.com"}"#.to_owned(),
            dependencies: vec![],
            args_from: HashMap::new(),
            workflow_context_from: None,
            queue: None,
            priority: None,
            allow_failed_dependencies: FailedDependencyTolerance::Only(
                ToleratedDependencies::from_stored(vec![0, 2]).expect("a stored list"),
            ),
            join: JoinType::All,
            min_success: None,
            good_until: None,
            index: 0,
            node_id: Some("fetch:0".to_owned()),
            task_options_json: None,
            is_subworkflow: false,
            sub_definition_key: None,
            sub_workflow_params: SubWorkflowParameters::NotGiven,
        };

        let json = serde_json::to_string(&any).unwrap();
        let back: AnyNode = serde_json::from_str(&json).unwrap();
        assert_eq!(back.task_name, "fetch");
        assert_eq!(back.input_json, r#"{"url": "https://example.com"}"#);
        assert_eq!(back.sub_workflow_params, SubWorkflowParameters::NotGiven);
        assert_eq!(back.node_id.as_deref(), Some("fetch:0"));
        assert_eq!(back.join, JoinType::All);
        assert_eq!(
            back.allow_failed_dependencies,
            any.allow_failed_dependencies
        );
        assert!(!back.is_subworkflow);
    }

    fn only(indices: Vec<i32>) -> FailedDependencyTolerance {
        FailedDependencyTolerance::Only(
            ToleratedDependencies::from_stored(indices).expect("a stored list"),
        )
    }

    #[test]
    fn each_stored_tolerance_reads_into_its_value() {
        assert_eq!(
            FailedDependencyTolerance::from_stored("NONE", None),
            Ok(FailedDependencyTolerance::None)
        );
        assert_eq!(
            FailedDependencyTolerance::from_stored("ALL", None),
            Ok(FailedDependencyTolerance::All)
        );
        let read = FailedDependencyTolerance::from_stored("ONLY", Some(vec![0, 2, 9_999]))
            .expect("a stored ONLY pair");
        match &read {
            FailedDependencyTolerance::Only(tolerated) => {
                assert_eq!(tolerated.indices(), [0, 2, 9_999]);
            }
            FailedDependencyTolerance::None | FailedDependencyTolerance::All => {
                panic!("{read:?} is not ONLY")
            }
        }
    }

    #[test]
    fn a_stored_pair_that_no_writer_writes_is_refused() {
        assert_eq!(
            FailedDependencyTolerance::from_stored("only", Some(vec![0])),
            Err(StoredToleranceRefused::UnknownKind {
                kind: "only".to_owned()
            })
        );
        for kind in ["NONE", "ALL"] {
            assert_eq!(
                FailedDependencyTolerance::from_stored(kind, Some(vec![0])),
                Err(StoredToleranceRefused::ListOnNoneOrAll),
                "{kind}"
            );
        }
        assert_eq!(
            FailedDependencyTolerance::from_stored("ONLY", None),
            Err(StoredToleranceRefused::NoListOnOnly)
        );
        assert_eq!(
            FailedDependencyTolerance::from_stored("ONLY", Some(Vec::new())),
            Err(StoredToleranceRefused::EmptyList)
        );
        for (list, item) in [(vec![2, 0], 1), (vec![0, 3, 3], 2)] {
            assert_eq!(
                FailedDependencyTolerance::from_stored("ONLY", Some(list.clone())),
                Err(StoredToleranceRefused::NotAscending { item }),
                "{list:?}"
            );
        }
        for (list, item) in [(vec![-1], 0), (vec![0, 10_000], 1)] {
            assert_eq!(
                FailedDependencyTolerance::from_stored("ONLY", Some(list.clone())),
                Err(StoredToleranceRefused::IndexOutOfRange { item }),
                "{list:?}"
            );
        }
    }

    #[test]
    fn each_tolerance_gives_its_stored_kind_and_list() {
        assert_eq!(FailedDependencyTolerance::None.stored_kind(), "NONE");
        assert_eq!(FailedDependencyTolerance::None.stored_list(), None);
        assert_eq!(FailedDependencyTolerance::All.stored_kind(), "ALL");
        assert_eq!(FailedDependencyTolerance::All.stored_list(), None);
        assert_eq!(only(vec![1, 4]).stored_kind(), "ONLY");
        assert_eq!(only(vec![1, 4]).stored_list().as_deref(), Some("[1,4]"));
        assert_eq!(only(vec![7]).stored_list().as_deref(), Some("[7]"));
    }

    #[test]
    fn the_serde_form_of_a_tolerated_list_is_read_through_the_stored_decode() {
        let refused = serde_json::from_str::<FailedDependencyTolerance>(r#"{"only":[3,1]}"#)
            .expect_err("a list out of order");
        assert!(
            refused
                .to_string()
                .contains("item 1 of the tolerated dependencies is not above the item before it"),
            "{refused}"
        );
        assert_eq!(
            serde_json::from_str::<FailedDependencyTolerance>(r#"{"only":[1,3]}"#)
                .expect("an ascending list"),
            only(vec![1, 3])
        );
    }
}
