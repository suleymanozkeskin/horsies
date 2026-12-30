//! Tests of the store that use a worker.

pub(crate) mod engine_parity;
#[cfg(test)]
mod hooks_end_promise;
#[cfg(test)]
mod hooks_host_input;
#[cfg(test)]
mod hooks_refused_start_input;
#[cfg(test)]
mod join_tree;
#[cfg(test)]
mod migrations_schema_rule;
#[cfg(test)]
mod outbox_caller_timing;
#[cfg(test)]
mod outbox_two_installations;
#[cfg(test)]
mod port_tests_error_handling_lost_and_failed_steps;
#[cfg(test)]
mod port_tests_graph_shapes;
#[cfg(test)]
mod port_tests_stored_values;
#[cfg(test)]
mod registries;
#[cfg(test)]
mod registries_permit_pools;
#[cfg(test)]
mod schedules_broken_row;
#[cfg(test)]
mod schedules_removed_code_schedule;
#[cfg(test)]
mod schedules_workflow_target;
#[cfg(test)]
mod signals_calls;
#[cfg(test)]
mod signals_held_calls;
#[cfg(test)]
mod signals_wait_rule;
#[cfg(test)]
mod task_contract;
#[cfg(test)]
mod terminalization_batch_statement;
