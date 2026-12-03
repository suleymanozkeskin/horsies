"""The renames and the per-function edits that `generate.py` applies to the newest function texts.

Names follow the signed name tables: the six tables, their columns and the sequence. Every
other change of a function body is an `Edit` of one function, written against the text after
the renames, with the number of times its old text occurs.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Final


@dataclass(frozen=True)
class Edit:
    """Replace `old` by `new`; `old` occurs exactly `count` times in the renamed text."""

    old: str
    new: str
    count: int = 1


@dataclass(frozen=True)
class Keep:
    """`count` code tokens `token` of `RESIDUE_TOKENS` stay, for the reason given."""

    token: str
    count: int
    reason: str


@dataclass(frozen=True)
class FunctionEdits:
    edits: tuple[Edit, ...] = ()
    keeps: tuple[Keep, ...] = ()


TABLE_RENAMES: Final[dict[str, str]] = {
    "horsies_workflows": "horsies_runs",
    "horsies_workflow_tasks": "horsies_graph_nodes",
    "horsies_workflow_events": "horsies_run_events",
    "horsies_workflow_phase2_pending": "horsies_run_phase2_pending",
    "horsies_workflow_phase2_quarantine": "horsies_run_phase2_quarantine",
    "horsies_workflow_recovery_failures": "horsies_run_recovery_failures",
}

# Columns of the renamed tables. `workflow_id` and `task_index` also name function results,
# variables and a history column: an `Edit` with a `Keep` restores each of those.
COLUMN_RENAMES: Final[dict[str, str]] = {
    "workflow_id": "run_id",
    "parent_workflow_id": "parent_run_id",
    "root_workflow_id": "root_run_id",
    "output_task_index": "output_node_index",
    "parent_task_index": "parent_node_index",
    "task_index": "node_index",
    "workflow_ctx_from": "context_from",
    "downstream_subworkflow": "downstream_child_graph",
    "sub_workflow_id": "child_run_id",
    "sub_workflow_name": "child_workflow_name",
    "sub_definition_key": "child_builder_name",
    "sub_workflow_params": "child_input_given",
    "sub_workflow_summary": "child_run_summary",
    "workflow_node_row_id": "graph_node_row_id",
    "last_task_index": "last_node_index",
}

IDENTIFIER_RENAMES: Final[dict[str, str]] = {**TABLE_RENAMES, **COLUMN_RENAMES}

# The built-in task codes that name the run, and the start-miss reasons of a paused, cancelled or expired run.
# A function writes each as a whole quoted literal. `WORKFLOW_PAUSED` is also the kind of a pause event, and that
# kind takes the same new text. This is the one map of the old and the new code texts: generate.py renames the
# literals of the function texts with it, stored_codes.py makes the custom-code check and the rename function of
# the stored codes from it, and a later rewrite of stored rows reads the same map.
CODE_RENAMES: Final[dict[str, str]] = {
    "WORKFLOW_ENQUEUE_FAILED": "RUN_ENQUEUE_FAILED",
    "SUBWORKFLOW_LOAD_FAILED": "CHILD_GRAPH_LOAD_FAILED",
    "WORKFLOW_RECOVERY_LIMIT_REACHED": "RUN_RECOVERY_LIMIT_REACHED",
    "SUBWORKFLOW_DEPTH_LIMIT_REACHED": "CHILD_GRAPH_DEPTH_LIMIT_REACHED",
    "WORKFLOW_START_INCOMPLETE": "RUN_START_INCOMPLETE",
    "WORKFLOW_CONTEXT_MISSING_ID": "GRAPH_CONTEXT_MISSING_ID",
    "WORKFLOW_NOT_FOUND": "RUN_NOT_FOUND",
    "WORKFLOW_PAUSED": "RUN_PAUSED",
    "WORKFLOW_EXPIRED": "RUN_EXPIRED",
    "WORKFLOW_FAILED": "RUN_FAILED",
    "WORKFLOW_CANCELLED": "RUN_CANCELLED",
    "SUB_WORKFLOW_FAILED": "CHILD_RUN_FAILED",
    "WORKFLOW_SUCCESS_CASE_NOT_MET": "RUN_SUCCESS_CASE_NOT_MET",
    "WORKFLOW_OUTPUT_SKIPPED": "RUN_OUTPUT_SKIPPED",
}


@dataclass(frozen=True)
class ValueRename:
    """The value `old` of the data key `key` (its old text) takes the text `new`."""

    key: str
    old: str
    new: str


@dataclass(frozen=True)
class ErrorDataForm:
    """The data that the engine writes with the built-in code `code` (its new text): an object with `members`, the
    old key texts, in this order."""

    code: str
    members: tuple[str, ...]


@dataclass(frozen=True)
class StoredKeyRenames:
    """The stored keys and key values that take run names, and the places where each rename applies.

    - `keys`: every renamed key, old text to new text.
    - `engine_keys`: the reserved engine keys of `keys` (prefix `__h_`). The key is renamed wherever it opens a
      member; each key of `keys` at the top level of the object under it is renamed too.
    - `error_keys`: the keys of `keys` at the top level of a stored error object (the error of a failed child run).
      They are renamed in every error object of a result envelope and of a run error.
    - `error_data`: the data forms of the engine errors. Each key of `keys` and each value of `values` in a data
      object is renamed only when its error has the form's code and its members are the form's members in order.
    - `values`: the data values that take a new text, inside the data forms only.
    """

    keys: Mapping[str, str]
    engine_keys: tuple[str, ...]
    error_keys: tuple[str, ...]
    error_data: tuple[ErrorDataForm, ...]
    values: tuple[ValueRename, ...]


# The members of the engine data of a node: the run and the node.
NODE_DATA: Final = ("workflow_id", "task_index")
# The members of the engine data of the output node of a run.
OUTPUT_DATA: Final = ("workflow_id", "output_node_id", "output_task_index", "output_task_name")

# The stored keys and key values with a run word. This is the one map of them: generate.py renames the keys that the
# function texts write with it, stored_codes.py makes the key rewrite of the run table migration from it, and the
# rewrite of the stored task inputs and history reads the same map. `definition_key` and its relatives are not here:
# they go with the builder names.
KEY_RENAMES: Final = StoredKeyRenames(
    keys=MappingProxyType(
        {
            "__h_workflow_ctx__": "__h_graph_context__",
            "__h_workflow_meta__": "__h_graph_meta__",
            "workflow_id": "run_id",
            "task_index": "node_index",
            "output_task_index": "output_node_index",
            "sub_workflow_id": "child_run_id",
            "sub_workflow_summary": "child_run_summary",
        }
    ),
    engine_keys=("__h_workflow_ctx__", "__h_workflow_meta__"),
    error_keys=("sub_workflow_id", "sub_workflow_summary"),
    error_data=(
        ErrorDataForm("RUN_OUTPUT_SKIPPED", OUTPUT_DATA),
        ErrorDataForm("RESULT_DESERIALIZATION_ERROR", OUTPUT_DATA),
        ErrorDataForm("RESULT_DESERIALIZATION_ERROR", ("workflow_id",)),
        ErrorDataForm("CHILD_GRAPH_DEPTH_LIMIT_REACHED", NODE_DATA),
        ErrorDataForm("RUN_ENQUEUE_FAILED", NODE_DATA),
        ErrorDataForm("WORKER_SERIALIZATION_ERROR", NODE_DATA),
        ErrorDataForm(
            "RUN_RECOVERY_LIMIT_REACHED",
            ("workflow_id", "case", "task_index", "failed_passes", "exception_type"),
        ),
        ErrorDataForm("RUN_START_INCOMPLETE", ("workflow_id", "recovery")),
        ErrorDataForm("RUN_EXPIRED", ("policy", "older_than_seconds")),
    ),
    values=(
        ValueRename("case", "ready_subworkflow_not_started", "ready_child_graph_not_started"),
        ValueRename("case", "terminal_workflow_running", "all_nodes_terminal_run_active"),
        ValueRename("policy", "paused_workflow_cancel_after", "paused_run_cancel_after"),
    ),
)

# Whole quoted literals. A recovery case is also a value of the recovery failure table and of a function argument.
LITERAL_RENAMES: Final[dict[str, str]] = {
    "horsies_workflow_event_id": "horsies_run_event_id",
    **CODE_RENAMES,
    **{value.old: value.new for value in KEY_RENAMES.values},
}

# Code tokens that no re-created text may hold, unless a `Keep` names them.
RESIDUE_TOKENS: Final[tuple[str, ...]] = (
    *TABLE_RENAMES,
    *COLUMN_RENAMES,
    "is_subworkflow",
    "allow_failed_deps",
)

CHILD_GRAPH: Final = "node_kind = 'CHILD_GRAPH'"
TASK: Final = "node_kind = 'TASK'"

# Reasons of the keeps. The head of a function keeps its names (generate.py), so a body that reads
# the result of another function keeps that function's result names.
NODE_APPLY_RESULT: Final = "result column of horsies_workflow_node_apply (function results keep their names)"
UNBUILDABLE_RESULT: Final = "result column of horsies_workflow_unbuildable_nodes (function results keep their names)"
TASK_DETAIL_RESULT: Final = "result column of horsies_monitoring_task_detail (function results keep their names)"
FAILED_ATTEMPT_RESULT: Final = "result column of horsies_finish_failed_attempt (function results keep their names)"
HISTORY_COLUMN: Final = "column of horsies_task_history: its run link is renamed with the task origin, not here"
PARAMETER_ARRAY: Final = "column of the unnest of the parameter p_node_is_subworkflow (parameters keep their names)"
TOLERANCE_PARAMETER_ARRAY: Final = (
    "column of the unnest of the parameter p_node_allow_failed_deps (parameters keep their names)"
)

# allow_failed_deps becomes allow_failed_dependencies: true is ALL, false is NONE. A body reads ALL as it read true.
ALL_FAILED_ALLOWED: Final = "allow_failed_dependencies = 'ALL'"
TOLERANCE_OF_FLAG: Final = "CASE WHEN n.allow_failed_deps THEN 'ALL' ELSE 'NONE' END"

# A new run is a GRAPH run with its graph BUILT: the start writes its nodes in the same statement.
RUN_COLUMNS_END: Final = "trace_carrier, trace_id, command_fingerprint_version, command_fingerprint\n    ) VALUES ("
RUN_COLUMNS_END_NEW: Final = (
    "trace_carrier, trace_id, command_fingerprint_version, command_fingerprint, form, build_stage\n    ) VALUES ("
)

# A run-level event sets its run-level link to its run.
RUN_EVENT_COLUMNS: Final = "terminalization_kind\n{indent})\n{indent}SELECT p.id, nextval('horsies_run_event_id'), "


def run_level_event(indent: str, old_kind: str, new_kind: str) -> tuple[Edit, Edit]:
    """The edits of one run-level event insert: the link column and the renamed kind."""
    return (
        Edit(
            RUN_EVENT_COLUMNS.format(indent=indent),
            RUN_EVENT_COLUMNS.format(indent=indent).replace("terminalization_kind\n", "terminalization_kind, run_level_run_id\n"),
        ),
        Edit(f"'{old_kind}', now(), NULL, NULL, NULL, NULL\n", f"'{new_kind}', now(), NULL, NULL, NULL, NULL, p.id\n"),
    )


# The phase-2 record writers write GRAPH_NODE: no other origin has a record yet.
PENDING_COLUMNS: Final = "quarantine_task_id, created_at, attempt_count, last_attempt_at, last_failure_class\n        )"
PENDING_COLUMNS_NEW: Final = (
    "quarantine_task_id, created_at, attempt_count, last_attempt_at, last_failure_class, task_origin\n        )"
)
PENDING_VALUES: Final = "NULL, statement_timestamp(), 0, NULL, NULL\n"
PENDING_VALUES_NEW: Final = "NULL, statement_timestamp(), 0, NULL, NULL, 'GRAPH_NODE'\n"


def run_state(old: str, new: str, count: int = 1) -> Edit:
    """A run state edit: `PENDING` and `RUNNING` of a run row become `ACTIVE`."""
    return Edit(old, new, count)


FUNCTION_EDITS: Final[dict[str, FunctionEdits]] = {
    "horsies_task_error_envelope": FunctionEdits(
        edits=(Edit("set together, only for SUB_WORKFLOW_FAILED'", "set together, only for CHILD_RUN_FAILED'"),),
    ),
    # The run status is text now; RETURN QUERY needs the declared result type.
    "horsies_find_non_runnable_workflow_tasks": FunctionEdits(
        edits=(Edit("    SELECT n.id, w.status\n", "    SELECT n.id, w.status::character varying\n"),),
    ),
    # Function results keep their names.
    "horsies_workflow_node_finish": FunctionEdits(
        edits=(
            Edit("v_apply.run_id", "v_apply.workflow_id", 5),
            Edit("v_apply.node_index", "v_apply.task_index", 3),
        ),
        keeps=(Keep("workflow_id", 5, NODE_APPLY_RESULT), Keep("task_index", 3, NODE_APPLY_RESULT)),
    ),
    "horsies_workflow_phase2_recover": FunctionEdits(
        edits=(
            Edit("v_apply.run_id", "v_apply.workflow_id", 4),
            Edit("v_apply.node_index", "v_apply.task_index", 1),
        ),
        keeps=(Keep("workflow_id", 4, NODE_APPLY_RESULT), Keep("task_index", 1, NODE_APPLY_RESULT)),
    ),
    "horsies_workflow_fail_unbuildable": FunctionEdits(
        edits=(Edit("u.node_index", "u.task_index", 3),),
        keeps=(Keep("task_index", 3, UNBUILDABLE_RESULT),),
    ),
    "horsies_charge_refused_start": FunctionEdits(
        edits=(Edit("f.downstream_child_graph", "f.downstream_subworkflow", 1),),
        keeps=(Keep("downstream_subworkflow", 1, FAILED_ATTEMPT_RESULT),),
    ),
    "horsies_move_task_to_history": FunctionEdits(
        edits=(
            Edit("rerun_root_task_id, run_id, is_workflow_task,", "rerun_root_task_id, workflow_id, is_workflow_task,"),
            Edit(PENDING_COLUMNS, PENDING_COLUMNS_NEW),
            Edit(PENDING_VALUES + "        );", PENDING_VALUES_NEW + "        );"),
        ),
        keeps=(Keep("workflow_id", 1, HISTORY_COLUMN),),
    ),
    "horsies_move_tasks_to_history": FunctionEdits(
        edits=(
            Edit("rerun_root_task_id, run_id, is_workflow_task,", "rerun_root_task_id, workflow_id, is_workflow_task,"),
            Edit(PENDING_COLUMNS, PENDING_COLUMNS_NEW),
            Edit(PENDING_VALUES + "        FROM horsies_tasks AS t", PENDING_VALUES_NEW + "        FROM horsies_tasks AS t"),
        ),
        keeps=(Keep("workflow_id", 1, HISTORY_COLUMN),),
    ),
    "horsies_phase2_quarantine_one": FunctionEdits(
        edits=(
            Edit("            quarantined_at\n        ) VALUES (", "            quarantined_at, task_origin\n        ) VALUES ("),
            Edit("            statement_timestamp()\n        );", "            statement_timestamp(), 'GRAPH_NODE'\n        );"),
        ),
    ),
    # BLOCKED waits for an operator: the done notice wakes a waiting get, which answers with the blocked outcome.
    "horsies_notify_workflow_status_change": FunctionEdits(
        edits=(
            Edit(
                "NEW.status IN ('COMPLETED', 'FAILED', 'CANCELLED', 'PAUSED', 'EXPIRED')",
                "NEW.status IN ('COMPLETED', 'FAILED', 'CANCELLED', 'PAUSED', 'EXPIRED', 'BLOCKED')",
            ),
        ),
    ),
    "horsies_monitoring_workflow_node": FunctionEdits(
        edits=(
            Edit("d.run_id", "d.workflow_id"),
            Edit("n.status::text AS status, n.is_subworkflow,", "n.status::text AS status, n.node_kind,"),
            Edit("v_node.is_subworkflow, v_node.task_id,", f"v_node.{CHILD_GRAPH}, v_node.task_id,", 2),
        ),
        keeps=(Keep("workflow_id", 1, TASK_DETAIL_RESULT),),
    ),
    # is_subworkflow becomes node_kind: true is CHILD_GRAPH, false is TASK.
    "horsies_workflow_task_input": FunctionEdits(edits=(Edit("s.is_subworkflow", f"s.{CHILD_GRAPH}"),)),
    "horsies_workflow_node_tasks_insert": FunctionEdits(edits=(Edit("NOT n.is_subworkflow", f"n.{TASK}"),)),
    "horsies_workflow_task_node_refusal": FunctionEdits(edits=(Edit("p_node.is_subworkflow", f"p_node.{CHILD_GRAPH}"),)),
    "horsies_workflow_unbuildable_nodes": FunctionEdits(edits=(Edit("n.is_subworkflow", f"n.{CHILD_GRAPH}", 3),)),
    "horsies_workflow_child_start_rows": FunctionEdits(edits=(Edit("n.is_subworkflow", f"n.{CHILD_GRAPH}", 2),)),
    "horsies_workflow_child_starts_defer": FunctionEdits(edits=(Edit("n.is_subworkflow", f"n.{CHILD_GRAPH}"),)),
    "horsies_workflow_start_nodes": FunctionEdits(
        edits=(
            Edit("task_id, is_subworkflow, child_run_id,", "task_id, node_kind, child_run_id,"),
            Edit(
                "NULL, n.is_subworkflow, NULL, n.child_workflow_name,",
                "NULL, CASE WHEN n.is_subworkflow THEN 'CHILD_GRAPH' ELSE 'TASK' END, NULL, n.child_workflow_name,",
            ),
            Edit("context_from, allow_failed_deps, join_type,", "context_from, allow_failed_dependencies, join_type,"),
            Edit("n.allow_failed_deps, n.join_type,", f"{TOLERANCE_OF_FLAG}, n.join_type,"),
        ),
        keeps=(
            Keep("is_subworkflow", 3, PARAMETER_ARRAY),
            Keep("allow_failed_deps", 2, TOLERANCE_PARAMETER_ARRAY),
        ),
    ),
    "horsies_workflow_start_failed_node": FunctionEdits(edits=(Edit("n.is_subworkflow", f"n.{CHILD_GRAPH}"),)),
    "horsies_workflow_start_tree": FunctionEdits(
        edits=(
            Edit("n.is_subworkflow", f"n.{CHILD_GRAPH}"),
            run_state("w.status = 'RUNNING'", "w.status = 'ACTIVE'", 2),
        ),
    ),
    "horsies_workflow_tree_check": FunctionEdits(keeps=(Keep("is_subworkflow", 4, PARAMETER_ARRAY),)),
    "horsies_workflow_expire_paused": FunctionEdits(edits=(Edit("n.is_subworkflow", f"n.{CHILD_GRAPH}"),)),
    "horsies_workflow_nodes_enqueue_ready": FunctionEdits(
        edits=(
            Edit("NOT n.is_subworkflow", f"n.{TASK}"),
            Edit("n.is_subworkflow", f"n.{CHILD_GRAPH}"),
            run_state("IF v_status <> 'RUNNING' THEN", "IF v_status <> 'ACTIVE' THEN"),
        ),
    ),
    "horsies_workflow_promote_level": FunctionEdits(
        edits=(
            Edit("RETURNING n.id, n.node_index, n.is_subworkflow", "RETURNING n.id, n.node_index, n.node_kind"),
            Edit("q.is_subworkflow", f"q.{CHILD_GRAPH}"),
            Edit("NOT d.allow_failed_deps AS skip_after_ready", "d.allow_failed_dependencies <> 'ALL' AS skip_after_ready"),
        ),
    ),
    "horsies_workflow_promote": FunctionEdits(
        edits=(
            Edit("RETURNING n.id, n.node_index, n.is_subworkflow", "RETURNING n.id, n.node_index, n.node_kind"),
            Edit("moved.is_subworkflow", f"moved.{CHILD_GRAPH}"),
            run_state("v_wf.status <> 'RUNNING'", "v_wf.status <> 'ACTIVE'"),
        ),
    ),
    "horsies_monitoring_workflow_run": FunctionEdits(
        edits=(
            Edit("n.is_subworkflow", f"n.{CHILD_GRAPH}", 2),
            Edit("n.dependencies, n.allow_failed_deps,", f"n.dependencies, (n.{ALL_FAILED_ALLOWED}),"),
        ),
    ),
    "horsies_workflow_start_child_row": FunctionEdits(
        edits=(
            Edit("n.is_subworkflow", f"n.{CHILD_GRAPH}"),
            run_state("p_definition_keys[p_position], 'RUNNING',", "p_definition_keys[p_position], 'ACTIVE',"),
            Edit(RUN_COLUMNS_END, RUN_COLUMNS_END_NEW),
            Edit(
                "p_trace_carrier, p_trace_id, NULL, NULL\n    );",
                "p_trace_carrier, p_trace_id, NULL, NULL, 'GRAPH', 'BUILT'\n    );",
            ),
        ),
    ),
    "horsies_workflow_child_start": FunctionEdits(
        edits=(
            Edit("SELECT n.id, n.status, n.is_subworkflow, n.child_run_id", "SELECT n.id, n.status, n.node_kind, n.child_run_id"),
            Edit("NOT v_node.is_subworkflow", "v_node.node_kind <> 'CHILD_GRAPH'"),
            run_state("IF v_parent.status <> 'RUNNING' THEN", "IF v_parent.status <> 'ACTIVE' THEN"),
        ),
    ),
    "horsies_workflow_cancel": FunctionEdits(
        edits=(
            Edit("n.is_subworkflow", f"n.{CHILD_GRAPH}"),
            run_state("IF v_status NOT IN ('PENDING', 'RUNNING', 'PAUSED') THEN", "IF v_status NOT IN ('ACTIVE', 'PAUSED') THEN"),
            run_state("w.status IN ('PENDING', 'RUNNING', 'PAUSED')", "w.status IN ('ACTIVE', 'PAUSED')", 2),
        ),
    ),
    "horsies_workflow_settle_ended_node": FunctionEdits(
        edits=(
            Edit("SELECT n.id, n.status, n.is_subworkflow, n.task_id", "SELECT n.id, n.status, n.node_kind, n.task_id"),
            Edit("IF v_node.is_subworkflow THEN", f"IF v_node.{CHILD_GRAPH} THEN"),
            run_state("WHEN 'PENDING', 'RUNNING', 'PAUSED' THEN", "WHEN 'ACTIVE', 'PAUSED' THEN"),
        ),
    ),
    # Run states only.
    "horsies_workflow_apply_recovery_limit": FunctionEdits(
        edits=(
            run_state("w.status = 'RUNNING'", "w.status = 'ACTIVE'"),
            run_state("AND status = 'RUNNING';", "AND status = 'ACTIVE';", 2),
        ),
    ),
    # Case 4 fails a GRAPH run whose graph is BUILT and has no node: an AWAITING_BUILD run has no node yet.
    "horsies_workflow_fail_orphaned": FunctionEdits(
        edits=(
            run_state(
                "      AND w.status = 'RUNNING'\n",
                "      AND w.status = 'ACTIVE'\n      AND w.form = 'GRAPH'\n      AND w.build_stage = 'BUILT'\n",
            ),
        ),
    ),
    "horsies_workflow_move_descendants": FunctionEdits(
        edits=(
            run_state(
                "IN (('RUNNING', 'PAUSED'), ('PAUSED', 'RUNNING'))",
                "IN (('ACTIVE', 'PAUSED'), ('PAUSED', 'ACTIVE'))",
            ),
        ),
    ),
    "horsies_workflow_node_reevaluate": FunctionEdits(
        edits=(run_state("IF v_status <> 'RUNNING' THEN", "IF v_status <> 'ACTIVE' THEN"),),
    ),
    "horsies_workflow_pause": FunctionEdits(
        edits=(
            run_state("w.status = 'RUNNING'", "w.status = 'ACTIVE'"),
            run_state("move_descendants(p_workflow_id, 'RUNNING', 'PAUSED')", "move_descendants(p_workflow_id, 'ACTIVE', 'PAUSED')"),
            *run_level_event("    ", "RUN_PAUSED", "RUN_PAUSED"),  # the code rename wrote the kind
        ),
    ),
    "horsies_workflow_resume": FunctionEdits(
        edits=(
            run_state("SET status = 'RUNNING', updated_at = now()", "SET status = 'ACTIVE', updated_at = now()"),
            run_state("move_descendants(p_workflow_id, 'PAUSED', 'RUNNING')", "move_descendants(p_workflow_id, 'PAUSED', 'ACTIVE')"),
            *run_level_event("    ", "WORKFLOW_RESUMED", "RUN_RESUMED"),
        ),
    ),
    "horsies_workflow_record_failure": FunctionEdits(
        edits=(
            run_state("AND status = 'RUNNING';", "AND status = 'ACTIVE';", 2),
            run_state("move_descendants(p_workflow_id, 'RUNNING', 'PAUSED')", "move_descendants(p_workflow_id, 'ACTIVE', 'PAUSED')"),
            *run_level_event("                ", "RUN_PAUSED", "RUN_PAUSED"),  # the code rename wrote the kind
        ),
    ),
    "horsies_workflow_phase2_record_raise": FunctionEdits(
        edits=(
            run_state("WHEN 'RUNNING' THEN", "WHEN 'ACTIVE' THEN"),
            run_state("WHEN 'PENDING', 'PAUSED' THEN", "WHEN 'PAUSED' THEN"),
        ),
    ),
    "horsies_workflow_promote_and_complete": FunctionEdits(
        edits=(run_state("w.status = 'RUNNING'", "w.status = 'ACTIVE'"),),
    ),
    "horsies_workflow_recovery_record_raise": FunctionEdits(
        edits=(run_state("IF v_status <> 'RUNNING' THEN", "IF v_status <> 'ACTIVE' THEN"),),
    ),
    # The audit reads GRAPH runs on the recovery scan index. A run with no node is an orphan only when its graph is
    # BUILT.
    "horsies_workflow_recovery_audit_page": FunctionEdits(
        edits=(
            run_state("            WHERE c.cycle_upper_id IS NULL\n              AND w.status = 'RUNNING'\n",
                      "            WHERE c.cycle_upper_id IS NULL\n              AND w.status = 'ACTIVE'\n"
                      "              AND w.form = 'GRAPH'\n"),
            run_state("                      AND w.status = 'RUNNING'\n",
                      "                      AND w.status = 'ACTIVE'\n                      AND w.form = 'GRAPH'\n", 2),
            Edit("        SELECT page.created_at, page.id, page.name\n",
                 "        SELECT page.created_at, page.id, page.name, page.build_stage\n"),
            Edit("            SELECT bounded.created_at, bounded.id, bounded.name\n",
                 "            SELECT bounded.created_at, bounded.id, bounded.name, bounded.build_stage\n"),
            Edit("                    SELECT w.created_at, w.id, w.name\n",
                 "                    SELECT w.created_at, w.id, w.name, w.build_stage\n", 2),
            Edit("        SELECT s.created_at, s.id, s.name,\n", "        SELECT s.created_at, s.id, s.name, s.build_stage,\n"),
            Edit("FILTER (WHERE NOT k.has_tasks)", "FILTER (WHERE NOT k.has_tasks AND k.build_stage = 'BUILT')", 2),
        ),
    ),
    "horsies_workflow_start_top_row": FunctionEdits(
        edits=(
            run_state("p_definition_keys[1], 'RUNNING',", "p_definition_keys[1], 'ACTIVE',"),
            Edit(RUN_COLUMNS_END, RUN_COLUMNS_END_NEW),
            Edit(
                "p_command_fingerprint_version, p_command_fingerprint\n    )",
                "p_command_fingerprint_version, p_command_fingerprint, 'GRAPH', 'BUILT'\n    )",
            ),
        ),
    ),
    "horsies_workflow_task_stop_before_start": FunctionEdits(
        edits=(run_state("AND v_workflow_status = 'RUNNING'", "AND v_workflow_status = 'ACTIVE'"),),
    ),
    "horsies_workflow_try_complete": FunctionEdits(
        edits=(
            run_state("v_wf.status <> 'RUNNING'", "v_wf.status <> 'ACTIVE'"),
            run_state("AND status = 'RUNNING';", "AND status = 'ACTIVE';", 2),
        ),
    ),
}

