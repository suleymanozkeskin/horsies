//! The catalog import: one node per chunk. The graph ends with the last
//! chunk when every chunk completed; the step read of each chunk node gives
//! its own outcome.

use std::time::Duration;

use perennial::Task;
use perennial::{AllOf, Execution, Graph, GraphBuilder, GraphEnd, GraphSpec, RunDeadline};

use crate::domain::CatalogChunk;
use crate::tasks::analytics::{CatalogImportChunk, CatalogImportChunkInput};
use crate::tuning;

/// The import that the graph imports.
pub const IMPORT_ID: &str = "CHECK-IMPORT";

/// The catalog import workflow.
pub struct CatalogImport;

#[perennial::workflow]
impl Graph for CatalogImport {
    const NAME: &'static str = "catalog_import";
    const VERSION: u16 = 1;
    type Input = ();
    type Output = CatalogChunk;

    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(
            Execution::Shared,
            RunDeadline::After(Duration::from_secs(3_600)),
            (),
        )
    }

    fn build(g: &mut GraphBuilder, _input: ()) -> GraphEnd<CatalogChunk> {
        let chunks = i32::try_from(tuning::CATALOG_IMPORT_CHUNKS)
            .unwrap_or(i32::MAX)
            .max(1);
        let mut nodes = Vec::new();
        for chunk_index in 0..chunks {
            nodes.push(g.task(
                format!("chunk_{chunk_index:02}"),
                CatalogImportChunk::node_call(CatalogImportChunkInput {
                    import_id: IMPORT_ID.to_owned(),
                    chunk_index,
                }),
            ));
        }
        let end = AllOf::new().all_completed(&nodes);
        let Some(last) = nodes.last() else {
            unreachable!("the catalog import always has at least one chunk");
        };
        g.end(last, end)
    }
}
