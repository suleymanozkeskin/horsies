"""The renames and the per-function edits of the task origin migration (1037).

- The boolean `is_workflow_task` of `horsies_tasks` and `horsies_task_history` is the closed text `task_origin`. Each
  test of the boolean names the origin that it means:
  - a test that reads the node of the task (the node link, the node result, the phase-2 record, the orphan scan, the
    start miss) is `task_origin = 'GRAPH_NODE'`, or `task_origin <> 'GRAPH_NODE'` for its negation;
  - a test for a plain task (rerun input, the cancel of a task, the queue capacity wake) is `task_origin = 'PLAIN'`,
    or `task_origin <> 'PLAIN'` for its negation.
- Each result column `is_workflow_task boolean` is `task_origin text`; the parameter `p_is_workflow_tasks boolean[]`
  of `horsies_insert_task_rows` is `p_task_origins text[]`. Other parameters and result columns keep their names.
  A result row with no task gives `NULL::text` at the origin column (`null_origin`), as `RETURN QUERY` needs the
  declared type.
- The history run link (`workflow_id` of `horsies_task_history`) is `run_id`: on `GRAPH_NODE` copied from the node, on
  every other origin copied from the live run link.
- The phase-2 records copy the origin of the task.
- Four terminalization kinds and the value `WORKFLOW_TASK` take their run names (`KIND_RENAMES`, `VALUE_RENAMES`).
- The error code of the two orphan cancels, `WORKFLOW_CHECK_FAILED`, is `RUN_CHECK_FAILED` (`ORPHAN_CHECK_CODE`). It is
  not a built-in code, so it is not in `edits.CODE_RENAMES`; the migration rewrites it in history on the two orphan
  kinds only.
"""

from __future__ import annotations

from typing import Final

from edits import Edit, FunctionEdits

KIND_RENAMES: Final[dict[str, str]] = {
    "PAUSE_ABANDON_WORKFLOW": "PAUSE_ABANDON_SWEEP",
    "WORKFLOW_CANCEL_CLAIM": "RUN_CANCEL_CLAIM",
    "WORKFLOW_CANCEL_CLAIM_BATCH": "RUN_CANCEL_CLAIM_BATCH",
    "WORKFLOW_CANCEL_WORKFLOW": "RUN_CANCEL_SWEEP",
}

# The answer of a task that is not a plain task: the rerun refusal detail and the cancel guard.
VALUE_RENAMES: Final[dict[str, str]] = {
    "WORKFLOW_TASK": "NOT_A_PLAIN_TASK",
}

# The error code that the two orphan cancels store in history.
ORPHAN_CHECK_CODE: Final = Edit("'WORKFLOW_CHECK_FAILED'", "'RUN_CHECK_FAILED'")

OLD_COLUMN: Final = "is_workflow_task"

GRAPH_NODE: Final = "task_origin = 'GRAPH_NODE'"
NOT_GRAPH_NODE: Final = "task_origin <> 'GRAPH_NODE'"
PLAIN: Final = "task_origin = 'PLAIN'"
NOT_PLAIN: Final = "task_origin <> 'PLAIN'"

RESULT_COLUMN: Final = Edit("    is_workflow_task boolean,\n", "    task_origin text,\n")


def null_origin(after: str, count: int = 1) -> Edit:
    """The NULL at the origin column of a result row, `NULL::boolean<after>`, is `NULL::text<after>`."""
    return Edit(f"NULL::boolean{after}", f"NULL::text{after}", count=count)


# The columns after the origin column of the two finish results: queue_name, task_name, node_has_dependents and
# downstream_subworkflow.
FINISH_ORIGIN_NULL: Final = ", NULL::text, NULL::text, NULL::boolean, NULL::text"
FINISH_ORIGIN_NULL_WITH_QUEUE: Final = ", v_ctx.queue_name::text, NULL::text, NULL::boolean, NULL::text"


def column(prefix: str, after: str) -> Edit:
    """The column read `<prefix>.is_workflow_task<after>` reads `<prefix>.task_origin<after>`."""
    return Edit(f"{prefix}.is_workflow_task{after}", f"{prefix}.task_origin{after}")


PENDING_ORIGIN: Final = "NULL, statement_timestamp(), 0, NULL, NULL, 'GRAPH_NODE'\n"


def pending_origin(row: str) -> Edit:
    """The phase-2 record copies the origin of the task row `row`."""
    return Edit(PENDING_ORIGIN, f"NULL, statement_timestamp(), 0, NULL, NULL, {row}.task_origin\n")


HISTORY_COLUMNS: Final = Edit(
    "rerun_root_task_id, workflow_id, is_workflow_task,",
    "rerun_root_task_id, run_id, task_origin,",
)

FUNCTION_EDITS: Final[dict[str, FunctionEdits]] = {
    "horsies_cancel_orphaned_tasks": FunctionEdits(
        edits=(Edit("t.is_workflow_task = TRUE", f"t.{GRAPH_NODE}", count=4), ORPHAN_CHECK_CODE),
    ),
    "horsies_cancel_owned_orphan": FunctionEdits(
        edits=(Edit("AND v_task.is_workflow_task THEN", f"AND v_task.{GRAPH_NODE} THEN"), ORPHAN_CHECK_CODE),
    ),
    "horsies_cancel_task": FunctionEdits(
        edits=(
            column("t.claimed_at, t", ", t AS task"),
            Edit(
                "WHEN NOT v_provenance.is_workflow_task AND",
                f"WHEN v_provenance.{PLAIN} AND",
            ),
            Edit(
                "WHEN v_provenance.is_workflow_task THEN 'NOT_A_PLAIN_TASK'",
                f"WHEN v_provenance.{NOT_PLAIN} THEN 'NOT_A_PLAIN_TASK'",
            ),
            Edit("IF v_task.is_workflow_task THEN", f"IF v_task.{NOT_PLAIN} THEN"),
        ),
    ),
    "horsies_charge_refused_start": FunctionEdits(
        edits=(RESULT_COLUMN, column("f.good_until, f", ", f.queue_name")),
    ),
    "horsies_claim": FunctionEdits(edits=(RESULT_COLUMN,)),
    "horsies_claim_candidates": FunctionEdits(
        edits=(
            RESULT_COLUMN,
            column("t", ", t.claimed_at"),
            column("u.execution, u", ","),
            null_origin(", NULL::timestamptz, NULL::integer, NULL::integer, NULL::integer, NULL::timestamptz,"),
        ),
    ),
    "horsies_finish_failed_attempt": FunctionEdits(
        edits=(
            RESULT_COLUMN,
            column("t.good_until, t", ",\n"),
            Edit("IF NOT v_ctx.is_workflow_task AND p_wake THEN", f"IF v_ctx.{PLAIN} AND p_wake THEN"),
            column("        v_ctx", ", v_ctx.queue_name::text"),
            Edit("CASE WHEN v_ctx.is_workflow_task THEN", f"CASE WHEN v_ctx.{GRAPH_NODE} THEN", count=2),
            null_origin(FINISH_ORIGIN_NULL),
            null_origin(FINISH_ORIGIN_NULL_WITH_QUEUE, count=2),
        ),
    ),
    "horsies_finish_graph_node_task_success": FunctionEdits(
        edits=(
            column("t.worker_process_name, t", ", t.queue_name"),
            Edit("IF NOT v_ctx.is_workflow_task THEN", f"IF v_ctx.{NOT_GRAPH_NODE} THEN"),
        ),
    ),
    "horsies_finish_stale_attempt": FunctionEdits(
        edits=(
            RESULT_COLUMN,
            column("t.good_until, t", ",\n"),
            column("        v_ctx", ", v_ctx.queue_name::text"),
            Edit("CASE WHEN v_ctx.is_workflow_task THEN", f"CASE WHEN v_ctx.{GRAPH_NODE} THEN", count=2),
            null_origin(FINISH_ORIGIN_NULL, count=3),
            null_origin(FINISH_ORIGIN_NULL_WITH_QUEUE),
        ),
    ),
    "horsies_insert_task_rows": FunctionEdits(
        edits=(
            Edit("    p_is_workflow_tasks boolean[],\n", "    p_task_origins text[],\n"),
            Edit("p_is_workflow_tasks", "p_task_origins", count=4),
            Edit("good_until, is_workflow_task, updated_at", "good_until, task_origin, updated_at"),
            column("r.good_until, r", ", p_row_time"),
            Edit("sent_at, enqueued_at, is_workflow_task,\n", "sent_at, enqueued_at, task_origin,\n"),
        ),
    ),
    "horsies_enqueue_task": FunctionEdits(
        edits=(Edit("ARRAY[v_enqueued_at], ARRAY[FALSE],", "ARRAY[v_enqueued_at], ARRAY['PLAIN'],"),),
    ),
    "horsies_fire_schedule": FunctionEdits(
        edits=(
            Edit(
                "array_fill(FALSE, ARRAY[v_slot_count]),\n            array_fill(p_fingerprint_version,",
                "array_fill('PLAIN'::text, ARRAY[v_slot_count]),\n            array_fill(p_fingerprint_version,",
            ),
        ),
    ),
    "horsies_run_node_tasks_insert": FunctionEdits(
        edits=(
            Edit(
                "array_fill(TRUE, ARRAY[b.row_count]), array_fill(NULL::smallint,",
                "array_fill('GRAPH_NODE'::text, ARRAY[b.row_count]), array_fill(NULL::smallint,",
            ),
        ),
    ),
    "horsies_monitoring_graph_node": FunctionEdits(
        edits=(
            RESULT_COLUMN,
            column("d.status, d", ","),
            # The ABSENT row and the NODE row of a node with no task; the NULL::boolean of node_is_subworkflow stays.
            null_origin(", NULL::integer, NULL::integer, NULL::timestamptz", count=2),
        ),
    ),
    "horsies_monitoring_task_detail": FunctionEdits(
        edits=(
            RESULT_COLUMN,
            column("t.status::text, t", ","),
            column("v_row.status::text, v_row", ","),
            # The ABSENT row.
            null_origin(", NULL::integer, NULL::integer, NULL::timestamptz"),
        ),
    ),
    "horsies_monitoring_task_list": FunctionEdits(
        edits=(
            RESULT_COLUMN,
            column("t.max_retries, t", ","),
            column("h.max_retries, h", ","),
            column("p.max_retries, p", ","),
            # The TOTALS row.
            null_origin(", NULL::text, NULL::character varying,"),
        ),
    ),
    "horsies_render_history_reader": FunctionEdits(
        edits=(
            Edit(
                "terminalization_kind text, is_workflow_task boolean, ",
                "terminalization_kind text, task_origin text, ",
            ),
            column("                h", ", h.command_fingerprint_version"),
        ),
    ),
    "horsies_rerun_in_read": FunctionEdits(
        edits=(
            RESULT_COLUMN,
            column("s.status, s", ","),
            null_origin(", NULL::uuid, NULL::smallint, NULL::bytea, NULL::bytea, NULL::text,", count=2),
        ),
    ),
    "horsies_rerun_source_read": FunctionEdits(
        edits=(
            Edit("is_workflow_task boolean", "task_origin text"),
            column("v_row.terminal_at, v_row", ","),
            null_origin(", NULL::uuid, NULL::smallint, NULL::bytea, NULL::bytea, NULL::text,", count=2),
        ),
    ),
    "horsies_start_attempt": FunctionEdits(
        edits=(
            column("t.good_until, t", "\n"),
            Edit("IF v_task.is_workflow_task THEN", f"IF v_task.{GRAPH_NODE} THEN", count=2),
        ),
    ),
    "horsies_requeue_stale_claims": FunctionEdits(
        edits=(Edit("NOT t.is_workflow_task", f"t.{NOT_GRAPH_NODE}", count=2),),
    ),
    "horsies_move_task_to_history": FunctionEdits(
        edits=(
            Edit("IF p_task.is_workflow_task THEN", f"IF p_task.{GRAPH_NODE} THEN"),
            Edit("IF p_task.is_workflow_task OR p_terminal_status", f"IF p_task.{NOT_PLAIN} OR p_terminal_status"),
            HISTORY_COLUMNS,
            Edit(
                "        v_workflow_id, p_task.is_workflow_task,\n",
                f"        CASE WHEN p_task.{GRAPH_NODE} THEN v_workflow_id ELSE p_task.run_id END, p_task.task_origin,\n",
            ),
            Edit(
                "IF v_requires_deferred_phase2 AND p_task.is_workflow_task THEN",
                f"IF v_requires_deferred_phase2 AND p_task.{GRAPH_NODE} THEN",
            ),
            pending_origin("p_task"),
        ),
    ),
    "horsies_move_tasks_to_history": FunctionEdits(
        edits=(
            Edit("AND t.is_workflow_task", f"AND t.{GRAPH_NODE}", count=4),
            HISTORY_COLUMNS,
            Edit(
                "CASE WHEN t.is_workflow_task THEN n.run_id END, t.is_workflow_task,",
                f"CASE WHEN t.{GRAPH_NODE} THEN n.run_id ELSE t.run_id END, t.task_origin,",
            ),
            Edit(
                "WHEN t.is_workflow_task OR p_terminal_status = 'COMPLETED'",
                f"WHEN t.{NOT_PLAIN} OR p_terminal_status = 'COMPLETED'",
                count=2,
            ),
            pending_origin("t"),
        ),
    ),
}
