//! Calls of the store, on runs that the engine drives.

#[cfg(test)]
mod claims_batch_plans;
#[cfg(test)]
mod claims_left_in_routes;
#[cfg(test)]
mod claims_replaced_wake_ups;
#[cfg(test)]
mod claims_take_order;
#[cfg(test)]
mod end_kind;
#[cfg(test)]
mod health;
#[cfg(test)]
mod history_reads;
#[cfg(test)]
mod history_reads_leaf_order;
#[cfg(test)]
mod list_runs;
#[cfg(test)]
mod list_runs_ended_runs;
#[cfg(test)]
mod list_runs_open_runs;
#[cfg(test)]
mod outbox_caller_timing;
#[cfg(test)]
mod pgbouncer_contract;
#[cfg(test)]
mod registered;
#[cfg(test)]
mod repeat_batch_record;
#[cfg(test)]
mod round_trip_ceilings;
#[cfg(test)]
mod schedules_first_fire;
#[cfg(test)]
mod schedules_id_range;
#[cfg(test)]
mod schedules_same_definition;
#[cfg(test)]
mod schedules_target_change;
#[cfg(test)]
mod schedules_target_kind;
#[cfg(test)]
mod schedules_workflow_target;
#[cfg(test)]
mod send_equivalence;
#[cfg(test)]
mod short_tests_of_rows;
#[cfg(test)]
mod terminalization;
#[cfg(test)]
mod terminalization_batch_statement;
#[cfg(test)]
mod terminalization_step_end_read;
#[cfg(test)]
mod workflow_reads;
#[cfg(test)]
mod workflow_start;
#[cfg(test)]
mod workflow_start_bounds;
#[cfg(test)]
mod workflow_view;
#[cfg(test)]
mod workflow_waits;
#[cfg(test)]
mod workflow_waits_change;
