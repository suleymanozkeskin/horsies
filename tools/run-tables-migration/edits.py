"""The renames and the per-function edits that `generate.py` applies to the newest function texts.

Names follow the signed name tables: the six tables, their columns and the sequence. Every
other change of a function body is an `Edit` of one function, written against the text after
the renames, with the number of times its old text occurs.
"""

from __future__ import annotations

from dataclasses import dataclass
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

# Whole quoted literals.
LITERAL_RENAMES: Final[dict[str, str]] = {
    "horsies_workflow_event_id": "horsies_run_event_id",
}

# Code tokens that no re-created text may hold, unless a `Keep` names them.
RESIDUE_TOKENS: Final[tuple[str, ...]] = (
    *TABLE_RENAMES,
    *COLUMN_RENAMES,
    "is_subworkflow",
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


def run_state(old: str, new: str, count: int = 1) -> Edit:
    """A run state edit: `PENDING` and `RUNNING` of a run row become `ACTIVE`."""
    return Edit(old, new, count)


FUNCTION_EDITS: Final[dict[str, FunctionEdits]] = {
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
        edits=(Edit("rerun_root_task_id, run_id, is_workflow_task,", "rerun_root_task_id, workflow_id, is_workflow_task,"),),
        keeps=(Keep("workflow_id", 1, HISTORY_COLUMN),),
    ),
    "horsies_move_tasks_to_history": FunctionEdits(
        edits=(Edit("rerun_root_task_id, run_id, is_workflow_task,", "rerun_root_task_id, workflow_id, is_workflow_task,"),),
        keeps=(Keep("workflow_id", 1, HISTORY_COLUMN),),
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
    "horsies_workflow_start_nodes": FunctionEdits(
        edits=(
            Edit("task_id, is_subworkflow, child_run_id,", "task_id, node_kind, child_run_id,"),
            Edit(
                "NULL, n.is_subworkflow, NULL, n.child_workflow_name,",
                "NULL, CASE WHEN n.is_subworkflow THEN 'CHILD_GRAPH' ELSE 'TASK' END, NULL, n.child_workflow_name,",
            ),
        ),
        keeps=(Keep("is_subworkflow", 3, PARAMETER_ARRAY),),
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
        ),
    ),
    "horsies_workflow_promote": FunctionEdits(
        edits=(
            Edit("RETURNING n.id, n.node_index, n.is_subworkflow", "RETURNING n.id, n.node_index, n.node_kind"),
            Edit("moved.is_subworkflow", f"moved.{CHILD_GRAPH}"),
            run_state("v_wf.status <> 'RUNNING'", "v_wf.status <> 'ACTIVE'"),
        ),
    ),
    "horsies_monitoring_workflow_run": FunctionEdits(edits=(Edit("n.is_subworkflow", f"n.{CHILD_GRAPH}", 2),)),
    "horsies_workflow_start_child_row": FunctionEdits(
        edits=(
            Edit("n.is_subworkflow", f"n.{CHILD_GRAPH}"),
            run_state("p_definition_keys[p_position], 'RUNNING',", "p_definition_keys[p_position], 'ACTIVE',"),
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
    "horsies_workflow_fail_orphaned": FunctionEdits(edits=(run_state("AND w.status = 'RUNNING'", "AND w.status = 'ACTIVE'"),)),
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
        ),
    ),
    "horsies_workflow_resume": FunctionEdits(
        edits=(
            run_state("SET status = 'RUNNING', updated_at = now()", "SET status = 'ACTIVE', updated_at = now()"),
            run_state("move_descendants(p_workflow_id, 'PAUSED', 'RUNNING')", "move_descendants(p_workflow_id, 'PAUSED', 'ACTIVE')"),
        ),
    ),
    "horsies_workflow_record_failure": FunctionEdits(
        edits=(
            run_state("AND status = 'RUNNING';", "AND status = 'ACTIVE';", 2),
            run_state("move_descendants(p_workflow_id, 'RUNNING', 'PAUSED')", "move_descendants(p_workflow_id, 'ACTIVE', 'PAUSED')"),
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
    "horsies_workflow_recovery_audit_page": FunctionEdits(
        edits=(run_state("AND w.status = 'RUNNING'", "AND w.status = 'ACTIVE'", 3),),
    ),
    "horsies_workflow_start_top_row": FunctionEdits(
        edits=(run_state("p_definition_keys[1], 'RUNNING',", "p_definition_keys[1], 'ACTIVE',"),),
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

