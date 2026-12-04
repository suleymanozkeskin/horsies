//! The catalog import: one node per chunk and no output node. It declares
//! `NoGraphOutput`; `results()` of its handle gives the outcome of every
//! chunk by node id.

use horsies::{
    graph_workflow_builder, GraphWorkflowSpec, GraphWorkflowSpecBuilder, HorsiesError,
    NoGraphOutput,
};

use crate::tasks::analytics::catalog_import_chunk;
use crate::tuning;

/// The import that the builder imports.
pub const IMPORT_ID: &str = "CHECK-IMPORT";

/// The catalog import workflow.
#[graph_workflow_builder("catalog_import")]
pub fn catalog_import(
    mut g: GraphWorkflowSpecBuilder,
) -> Result<GraphWorkflowSpec<NoGraphOutput>, HorsiesError> {
    let chunks = i32::try_from(tuning::CATALOG_IMPORT_CHUNKS)
        .map_err(|_| HorsiesError::new("CATALOG_IMPORT_CHUNKS is above i32::MAX"))?;
    for chunk_index in 0..chunks {
        let _chunk = g.task(
            catalog_import_chunk::node()
                .node_id(format!("chunk_{chunk_index:02}"))
                .set(
                    catalog_import_chunk::fields::import_id(),
                    IMPORT_ID.to_owned(),
                )?
                .set(catalog_import_chunk::fields::chunk_index(), chunk_index)?,
        )?;
    }
    g.finish_without_output()
}
