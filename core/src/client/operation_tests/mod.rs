//! Tests of the operations that use this layer.

pub(crate) mod attempt_app_entry;
pub(crate) mod attempt_late_calls;
#[cfg(test)]
pub(crate) mod code_set_pins;
#[cfg(test)]
pub(crate) mod live_check_and_versions;
#[cfg(test)]
pub(crate) mod operation_list;
#[cfg(test)]
pub(crate) mod ops_install_outbox;
#[cfg(test)]
pub(crate) mod sends_remembered_class;
#[cfg(test)]
pub(crate) mod sends_remembered_options;
#[cfg(test)]
pub(crate) mod sends_rerun_input_limit;
#[cfg(test)]
pub(crate) mod sends_second_try;
#[cfg(test)]
pub(crate) mod wire_attempts;
#[cfg(test)]
pub(crate) mod wire_attempts_app;
#[cfg(test)]
pub(crate) mod wire_caller;
#[cfg(test)]
pub(crate) mod wire_caller_outbox;
#[cfg(test)]
pub(crate) mod wire_commands_every_call;
#[cfg(test)]
pub(crate) mod wire_commands_queue_limit;
#[cfg(test)]
pub(crate) mod wire_commands_run_command;
#[cfg(test)]
pub(crate) mod wire_commands_schedule;
#[cfg(test)]
pub(crate) mod wire_commands_test_support;
#[cfg(test)]
pub(crate) mod wire_feed_ops;
#[cfg(test)]
pub(crate) mod wire_forms;
pub(crate) mod wire_reads_no_raw_codes;
pub(crate) mod wire_reads_slots;
pub(crate) mod wire_reads_support;
pub(crate) mod wire_reads_task_calls;
pub(crate) mod wire_reads_wait_calls;
pub(crate) mod wire_reads_workflow_calls;
#[cfg(test)]
pub(crate) mod wire_repeat;
#[cfg(test)]
pub(crate) mod wire_repeat_command;
#[cfg(test)]
pub(crate) mod wire_run;
#[cfg(test)]
pub(crate) mod wire_sends;
#[cfg(test)]
pub(crate) mod wire_sends_test_support;
#[cfg(test)]
pub(crate) mod wire_sends_workflow;
#[cfg(test)]
pub(crate) mod wire_support;
