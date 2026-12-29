//! Live PostgreSQL integration suites for the 0.9.0 graph wake-up engine:
//! first-wake-up shape build, offline `check_inputs`, joins, skip propagation,
//! dataflow between nodes, stored values under a codec and their size, durable
//! sleeps and signal waits, child workflows, pause/resume/cancel/ending drain,
//! leaf-named step reads, and the parity with the durable engine.

pub(crate) mod dropped_leaf;
pub(crate) mod support;

mod child_cascades;
mod codec_root;
mod completion_path;
mod cut_durable_slices;
mod cut_slices;
mod dataflow;
mod engine_parity;
mod error_handling;
mod failure_reasons;
mod gated_wake_ups;
mod graph_inputs;
mod graph_shapes;
mod handle_reads;
mod joins_and_patterns;
mod leaf_gone;
mod limit_key_locks;
mod limit_key_paths;
mod nested_joins;
mod output_skipped;
mod parent_propagation;
mod pause_resume_cancel;
mod refused_starts;
mod released_children;
mod root_origin_reads;
mod run_end_rules;
pub(crate) mod run_end_support;
mod run_state_notices;
mod step_events;
mod stop_notices;
mod stored_values;
mod subworkflow_lifecycle;
mod subworkflow_matrix;
mod values_on_demand;
mod waiting_wake_up_ends;
