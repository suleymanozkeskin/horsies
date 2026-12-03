"""The names that the function rename migration gives the SQL functions, their row type and the notify channels.

The names are the signed name tables: a function `horsies_workflow_<rest>` becomes `horsies_run_<rest>`; another
function name with the word "workflow" takes the word map of the tables (`workflows` -> `runs`, `workflow` -> `run`,
`workflow_tasks` -> `graph_node_tasks`, `workflow_node` -> `graph_node`, `subworkflow` -> `child_graph`); a function
whose "run" means a claim of a task takes the word "claim(s)". Exceptions: `horsies_finish_workflow_success` (phase 1 of
the success of a graph node task) and the row type `horsies_workflow_step_row` ("step" is a word of the durable form).
`horsies_monitoring_workflow_names` keeps its name: "workflow" there names the registered workflow.
"""

from __future__ import annotations

from typing import Final

FUNCTION_RENAMES: Final[dict[str, str]] = {
    "horsies_abandon_nodes_of_paused_workflows": "horsies_abandon_nodes_of_paused_runs",
    "horsies_cancel_nodes_of_cancelled_workflow": "horsies_cancel_nodes_of_cancelled_run",
    "horsies_cancelled_runs": "horsies_cancelled_claims",
    "horsies_find_non_runnable_workflow_tasks": "horsies_find_non_runnable_graph_node_tasks",
    "horsies_finish_workflow_success": "horsies_finish_graph_node_task_success",
    "horsies_monitoring_workflow_node": "horsies_monitoring_graph_node",
    "horsies_monitoring_workflow_run": "horsies_monitoring_run",
    "horsies_monitoring_workflow_runs": "horsies_monitoring_runs",
    "horsies_node_downstream_subworkflow": "horsies_node_downstream_child_graph",
    "horsies_notify_workflow_status_change": "horsies_notify_run_status_change",
    "horsies_run_claim_states": "horsies_claim_states",
    "horsies_workflow_apply_recovery_limit": "horsies_run_apply_recovery_limit",
    "horsies_workflow_args_from_entries": "horsies_run_args_from_entries",
    "horsies_workflow_args_from_index": "horsies_run_args_from_index",
    "horsies_workflow_audit_claim_renew": "horsies_run_audit_claim_renew",
    "horsies_workflow_cancel": "horsies_run_cancel",
    "horsies_workflow_child_finish": "horsies_run_child_finish",
    "horsies_workflow_child_node_result": "horsies_run_child_node_result",
    "horsies_workflow_child_start": "horsies_run_child_start",
    "horsies_workflow_child_start_rows": "horsies_run_child_start_rows",
    "horsies_workflow_child_starts_defer": "horsies_run_child_starts_defer",
    "horsies_workflow_claimed_tasks_settle": "horsies_run_claimed_tasks_settle",
    "horsies_workflow_err_slot": "horsies_run_err_slot",
    "horsies_workflow_execution_refusal": "horsies_run_execution_refusal",
    "horsies_workflow_expire_paused": "horsies_run_expire_paused",
    "horsies_workflow_explicit_output": "horsies_run_explicit_output",
    "horsies_workflow_fail_orphaned": "horsies_run_fail_orphaned",
    "horsies_workflow_fail_unbuildable": "horsies_run_fail_unbuildable",
    "horsies_workflow_failure_error": "horsies_run_failure_error",
    "horsies_workflow_json_breaks_strict_rules": "horsies_run_json_breaks_strict_rules",
    "horsies_workflow_json_int": "horsies_run_json_int",
    "horsies_workflow_json_or_null": "horsies_run_json_or_null",
    "horsies_workflow_json_type_name": "horsies_run_json_type_name",
    "horsies_workflow_move_descendants": "horsies_run_move_descendants",
    "horsies_workflow_node_apply": "horsies_run_node_apply",
    "horsies_workflow_node_finish": "horsies_run_node_finish",
    "horsies_workflow_node_reevaluate": "horsies_run_node_reevaluate",
    "horsies_workflow_node_tasks_insert": "horsies_run_node_tasks_insert",
    "horsies_workflow_nodes_enqueue_ready": "horsies_run_nodes_enqueue_ready",
    "horsies_workflow_options_json": "horsies_run_options_json",
    "horsies_workflow_outcome_row": "horsies_run_outcome_row",
    "horsies_workflow_output_error_data": "horsies_run_output_error_data",
    "horsies_workflow_pause": "horsies_run_pause",
    "horsies_workflow_phase2_record_raise": "horsies_run_phase2_record_raise",
    "horsies_workflow_phase2_recover": "horsies_run_phase2_recover",
    "horsies_workflow_phase2_source": "horsies_run_phase2_source",
    "horsies_workflow_policy_indices_cause": "horsies_run_policy_indices_cause",
    "horsies_workflow_progress": "horsies_run_progress",
    "horsies_workflow_promote": "horsies_run_promote",
    "horsies_workflow_promote_and_complete": "horsies_run_promote_and_complete",
    "horsies_workflow_promote_level": "horsies_run_promote_level",
    "horsies_workflow_python_str_list": "horsies_run_python_str_list",
    "horsies_workflow_record_failure": "horsies_run_record_failure",
    "horsies_workflow_recover_completion": "horsies_run_recover_completion",
    "horsies_workflow_recovery_audit_page": "horsies_run_recovery_audit_page",
    "horsies_workflow_recovery_record_raise": "horsies_run_recovery_record_raise",
    "horsies_workflow_require": "horsies_run_require",
    "horsies_workflow_result_kind": "horsies_run_result_kind",
    "horsies_workflow_resume": "horsies_run_resume",
    "horsies_workflow_retry_code_entries": "horsies_run_retry_code_entries",
    "horsies_workflow_retry_codes_plain": "horsies_run_retry_codes_plain",
    "horsies_workflow_retry_interval_entries": "horsies_run_retry_interval_entries",
    "horsies_workflow_retry_policy_entries": "horsies_run_retry_policy_entries",
    "horsies_workflow_retry_policy_refusal": "horsies_run_retry_policy_refusal",
    "horsies_workflow_retry_policy_value_error": "horsies_run_retry_policy_value_error",
    "horsies_workflow_settle_ended_node": "horsies_run_settle_ended_node",
    "horsies_workflow_source_value": "horsies_run_source_value",
    "horsies_workflow_start": "horsies_run_start",
    "horsies_workflow_start_advance": "horsies_run_start_advance",
    "horsies_workflow_start_check": "horsies_run_start_check",
    "horsies_workflow_start_child_row": "horsies_run_start_child_row",
    "horsies_workflow_start_failed_node": "horsies_run_start_failed_node",
    "horsies_workflow_start_nodes": "horsies_run_start_nodes",
    "horsies_workflow_start_top_row": "horsies_run_start_top_row",
    "horsies_workflow_start_tree": "horsies_run_start_tree",
    "horsies_workflow_success_cases": "horsies_run_success_cases",
    "horsies_workflow_task_input": "horsies_run_task_input",
    "horsies_workflow_task_node_refusal": "horsies_run_task_node_refusal",
    "horsies_workflow_task_options_refusal": "horsies_run_task_options_refusal",
    "horsies_workflow_task_stop_before_start": "horsies_run_task_stop_before_start",
    "horsies_workflow_tree_check": "horsies_run_tree_check",
    "horsies_workflow_try_complete": "horsies_run_try_complete",
    "horsies_workflow_unbuildable_nodes": "horsies_run_unbuildable_nodes",
    "horsies_workflow_unreadable_result_cause": "horsies_run_unreadable_result_cause",
}

# A live function whose name holds one of these words is in FUNCTION_RENAMES or in KEPT_FUNCTION_NAMES; the script
# stops on any other (a function added to the chain later takes its name from the same tables).
RENAME_WORDS: Final[frozenset[str]] = frozenset({"workflow", "workflows", "subworkflow"})

KEPT_FUNCTION_NAMES: Final[frozenset[str]] = frozenset({"horsies_monitoring_workflow_names"})

TYPE_RENAMES: Final[dict[str, str]] = {
    "horsies_workflow_step_row": "horsies_run_advance_row",
}

CHANNEL_RENAMES: Final[dict[str, str]] = {
    "workflow_done": "horsies_run_done",
    "horsies_workflow_status": "horsies_run_status",
}

# Values that callers pass to a function: `p_lineage_kind` of `horsies_enqueue_task` names a send that is not a rerun
# `ORIGINAL`. No column and no CHECK stores the value; the function reads it in a CASE.
VALUE_RENAMES: Final[dict[str, str]] = {
    "FIRST_RUN": "ORIGINAL",
}
