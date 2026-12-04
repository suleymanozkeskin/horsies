//! Core tests ported from the Python workflow engine suite.
//!
//! Each file ports one Python test file (or a group of small ones) of the test
//! map; each test names its Python test in its doc comment.

mod support;

mod allow_failed_only;
mod claim_filter;
mod completion_branches;
mod completion_edges;
mod completion_path;
mod dataflow;
mod error_handling;
mod handle_reads;
mod joins_and_patterns;
mod node_dependents;
mod node_finalize;
mod output_skipped;
mod parent_propagation;
mod pause_resume_cancel;
mod promotion_branches;
mod promotion_rows;
mod recovery_cases;
mod recovery_limit_pass;
mod round_trips;
// The stack margin is a statement about debug builds.
#[cfg(debug_assertions)]
mod stack_margin;
mod start_and_handle_branches;
mod start_rows;
mod subworkflow_lifecycle;
mod subworkflow_matrix;
mod subworkflow_rows;
