//! Whole graphs, from the start to the end of a run.

#[cfg(test)]
mod child_cascades;
#[cfg(test)]
mod codec_root;
#[cfg(test)]
mod completion_path;
#[cfg(test)]
mod cut_durable_slices;
#[cfg(test)]
mod cut_slices;
#[cfg(test)]
mod dataflow;
#[cfg(test)]
mod error_handling;
#[cfg(test)]
mod error_handling_lost_and_failed_steps;
#[cfg(test)]
mod error_handling_text_builder;
#[cfg(test)]
mod error_handling_unregistered_targets;
#[cfg(test)]
mod failure_reasons;
#[cfg(test)]
mod graph_inputs;
#[cfg(test)]
mod graph_shapes;
#[cfg(test)]
mod handle_reads;
#[cfg(test)]
mod joins_and_patterns;
#[cfg(test)]
mod leaf_gone;
#[cfg(test)]
mod limit_key_locks;
#[cfg(test)]
mod limit_key_paths;
#[cfg(test)]
mod nested_joins;
#[cfg(test)]
mod output_skipped;
#[cfg(test)]
mod parent_propagation;
#[cfg(test)]
mod pause_resume_cancel;
#[cfg(test)]
mod refused_starts;
#[cfg(test)]
mod released_children;
#[cfg(test)]
mod root_origin_reads;
#[cfg(test)]
mod run_end_rules;
#[cfg(test)]
mod run_state_notices;
#[cfg(test)]
mod step_events;
#[cfg(test)]
mod stop_notices;
#[cfg(test)]
mod stored_values;
#[cfg(test)]
mod subworkflow_lifecycle;
#[cfg(test)]
mod subworkflow_matrix;
#[cfg(test)]
mod values_on_demand;
#[cfg(test)]
mod waiting_wake_up_ends;
