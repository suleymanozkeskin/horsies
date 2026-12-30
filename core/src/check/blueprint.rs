//! What a graph builder gave for one of its check inputs.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;

use crate::check::DefinitionSite;
use perennial_core_model::check_words::declared::DeclaredNumber;
use perennial_core_store::workflow_engine::graph_blueprint_data::{
    parse_graph_blueprint_data, GraphBlueprintDataRefused,
};
use perennial_core_store::workflow_engine::graph_runtime::GraphBlueprint;

/// The answer of a graph builder to a check input.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BuilderAnswer {
    /// The graph that the builder made.
    Graph(GraphBlueprint),
    /// The graph blueprint data of a builder in another language has `length`
    /// bytes, and the core reads at most `maximum`: the graph is not known.
    DataTooLong { length: usize, maximum: usize },
}

impl BuilderAnswer {
    /// The answer that the graph blueprint data `text` of a builder in another
    /// language holds. A text above the bound is an answer, which the check
    /// refuses with `GRAPH_TOO_LARGE`. Pure.
    ///
    /// Errors: [`GraphBlueprintDataRefused::FieldRefused`], for a text with a
    /// field that does not fit the form.
    pub fn of_data(text: &str) -> Result<BuilderAnswer, GraphBlueprintDataRefused> {
        match parse_graph_blueprint_data(text) {
            Ok(graph) => Ok(Self::Graph(graph)),
            Err(GraphBlueprintDataRefused::TextTooLong { length, maximum }) => {
                Ok(Self::DataTooLong { length, maximum })
            }
            Err(refused @ GraphBlueprintDataRefused::FieldRefused { .. }) => Err(refused),
        }
    }
}

/// The answer of the builder of a graph version to one check input. The client
/// runs the builder; the core checks the graph. The node sites stay beside the
/// graph; the stored blueprint does not change.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BuiltBlueprint {
    pub workflow_name: String,
    /// The version as the client declares it.
    pub version: DeclaredNumber,
    /// The check input that the builder ran with, in the stored form that a
    /// child start of this graph holds as its static input.
    pub check_input: Vec<u8>,
    pub answer: BuilderAnswer,
    /// The site of the builder call that made each node, by its step number.
    pub node_sites: BTreeMap<i32, DefinitionSite>,
}
