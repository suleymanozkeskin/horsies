//! The graph that a builder gave for one of its check inputs.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;

use crate::check::declared::DeclaredNumber;
use crate::check::DefinitionSite;
use crate::workflow_engine::graph_runtime::GraphBlueprint;

/// A graph blueprint that the builder of a graph version gave for a check
/// input. The client runs the builder; the core checks the blueprint. The
/// node sites stay beside the blueprint; the stored blueprint does not change.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BuiltBlueprint {
    pub workflow_name: String,
    /// The version as the client declares it.
    pub version: DeclaredNumber,
    /// The check input that the builder ran with, in the stored form that a
    /// child start of this graph holds as its static input.
    pub check_input: Vec<u8>,
    pub blueprint: GraphBlueprint,
    /// The site of the builder call that made each node, by its step number.
    pub node_sites: BTreeMap<i32, DefinitionSite>,
}
