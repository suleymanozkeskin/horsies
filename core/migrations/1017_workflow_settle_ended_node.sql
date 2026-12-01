-- horsies schema migration 1017: the settle of a RUNNING node of an ended workflow.
--
-- The install applies this text after the migration before it in the chain (MIGRATION_SOURCES,
-- core/src/broker/migrations.rs), in one READ COMMITTED transaction with its bookkeeping row. A database that applied
-- an older text of migration 1017 is refused by the checksum.
--
-- A workflow cancel leaves a RUNNING node RUNNING while its task runs. When the task's attempt fails and the retry
-- policy retries it, the claim of the retry (horsies_workflow_claimed_tasks_settle) or the stop before its start
-- (horsies_workflow_task_stop_before_start) cancels the task with a workflow-cancel kind, which writes no phase-2
-- record, and skips the node only when it is PENDING, READY or ENQUEUED. The node then stays RUNNING, and no
-- recovery case reads it: each selects RUNNING workflows only. A sub-workflow node of a cancelled parent stays RUNNING
-- the same way: the cancel ends the child workflow and does not advance the parent node, and the parent advance
-- (horsies_workflow_child_finish, recovery case 1.6) selects RUNNING parents only. The reaper's global workflow pass
-- calls this function for each such node.
--
-- Changes:
-- - horsies_workflow_settle_ended_node: new. Writes one RUNNING node of a CANCELLED or EXPIRED workflow SKIPPED when
--   its work has ended and nothing else will write it.
--
-- Rules of the file, as migration 1000: objects in the current schema, no transaction control. The comment above the
-- function is its contract.
--
-- Locks: none on a table. CREATE FUNCTION locks only the function rows of the catalog. The migration writes no row.

------------------------------------------------------------------------------------------------------------------------
-- Settle of a RUNNING node of an ended workflow
------------------------------------------------------------------------------------------------------------------------

-- horsies_workflow_settle_ended_node(p_workflow_id uuid, p_task_index integer): write one RUNNING node of a CANCELLED
-- or EXPIRED workflow SKIPPED when its work has ended, in one statement in autocommit.
--
-- Steps:
-- 1. Lock the workflow row FOR UPDATE (every node writer of a workflow takes this row lock first). Absent: NOT_FOUND.
--    Status not CANCELLED or EXPIRED: NOT_ENDED.
-- 2. Lock the node row by (workflow, task index) FOR UPDATE. Absent: NOT_FOUND. Not RUNNING: STALE.
-- 3. A sub-workflow node:
--    - no linked child (sub_workflow_id NULL, or no workflow row for it): STALE;
--    - the child is not COMPLETED, FAILED, CANCELLED or EXPIRED: CHILD_LIVE;
--    - else the node goes SKIPPED with completed_at = the child's completed_at (the statement time when the child
--      stores none): SKIPPED_CHILD_ENDED.
-- 4. A task node:
--    - no task_id: STALE;
--    - a live row of the task: TASK_LIVE. The node drains; the end of the task writes it, or a later call settles it;
--    - a phase-2 record of the task: PHASE2_OWED. Phase 2 or phase-2 recovery writes the node;
--    - the task's history row (read through horsies_task_provenance_staged, the published reader):
--      - kind of the WORKFLOW_CANCEL family (WORKFLOW_CANCEL_CLAIM, WORKFLOW_CANCEL_CLAIM_BATCH,
--        WORKFLOW_CANCEL_WORKFLOW): the node goes SKIPPED with completed_at = the history terminal_at:
--        SKIPPED_TASK_CANCELLED. This is the rule the claim-time check applies to an ENQUEUED node whose task it
--        cancels;
--      - no history row (past its retention): the node goes SKIPPED with completed_at = the statement time:
--        SKIPPED_TASK_RECORD_ABSENT;
--      - any other kind: RAISE data_corrupted (XX001) naming the workflow, the task index, the task id and the kind;
--        nothing is written. The state is impossible: a kind with a phase-2 record writes the node in the transaction
--        that deletes the record, and no other kind ends the task of a RUNNING node.
--
-- Guarantee:
-- - The function writes at most one row: the node row of the arguments. It never writes a task row, a workflow row,
--   a node of a workflow that is not CANCELLED or EXPIRED, a node whose task is live, or a node whose phase-2 record
--   exists. It sends no wake and writes no workflow event: the workflow has ended, so nothing is promoted and no
--   completion runs.
-- - A second call on a settled node answers STALE and writes nothing.
-- Arguments: every argument is required. Refused (22023): a NULL argument.
-- Lock order: workflow row, node row (the order of horsies_workflow_node_apply and the cancel). The live task row, the
-- phase-2 record, the history row and the child workflow row are read with no lock.
-- Returns one row: outcome SKIPPED_TASK_CANCELLED, SKIPPED_TASK_RECORD_ABSENT, SKIPPED_CHILD_ENDED, TASK_LIVE,
-- CHILD_LIVE, PHASE2_OWED, STALE, NOT_ENDED or NOT_FOUND.
CREATE FUNCTION horsies_workflow_settle_ended_node(
    p_workflow_id uuid,
    p_task_index integer
) RETURNS TABLE(outcome text)
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
    AS $$
#variable_conflict use_column
DECLARE
    v_workflow_status text;
    v_node record;
    v_child record;
    v_provenance record;
BEGIN
    IF num_nulls(p_workflow_id, p_task_index) <> 0 THEN
        RAISE EXCEPTION 'horsies_workflow_settle_ended_node: every argument is required'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;

    SELECT w.status INTO v_workflow_status FROM horsies_workflows w WHERE w.id = p_workflow_id FOR UPDATE;
    IF NOT FOUND THEN
        RETURN QUERY SELECT 'NOT_FOUND'::text;
        RETURN;
    END IF;
    IF v_workflow_status NOT IN ('CANCELLED', 'EXPIRED') THEN
        RETURN QUERY SELECT 'NOT_ENDED'::text;
        RETURN;
    END IF;

    SELECT n.id, n.status, n.is_subworkflow, n.task_id, n.sub_workflow_id INTO v_node
    FROM horsies_workflow_tasks n
    WHERE n.workflow_id = p_workflow_id AND n.task_index = p_task_index
    FOR UPDATE;
    IF NOT FOUND THEN
        RETURN QUERY SELECT 'NOT_FOUND'::text;
        RETURN;
    END IF;
    IF v_node.status <> 'RUNNING' THEN
        RETURN QUERY SELECT 'STALE'::text;
        RETURN;
    END IF;

    IF v_node.is_subworkflow THEN
        SELECT cw.status, cw.completed_at INTO v_child
        FROM horsies_workflows cw
        WHERE cw.id = v_node.sub_workflow_id;
        IF NOT FOUND THEN
            RETURN QUERY SELECT 'STALE'::text;
            RETURN;
        END IF;
        IF v_child.status NOT IN ('COMPLETED', 'FAILED', 'CANCELLED', 'EXPIRED') THEN
            RETURN QUERY SELECT 'CHILD_LIVE'::text;
            RETURN;
        END IF;
        UPDATE horsies_workflow_tasks n
        SET status = 'SKIPPED', completed_at = coalesce(v_child.completed_at, statement_timestamp())
        WHERE n.id = v_node.id;
        RETURN QUERY SELECT 'SKIPPED_CHILD_ENDED'::text;
        RETURN;
    END IF;

    IF v_node.task_id IS NULL THEN
        RETURN QUERY SELECT 'STALE'::text;
        RETURN;
    END IF;
    IF EXISTS (SELECT 1 FROM horsies_tasks t WHERE t.id = v_node.task_id) THEN
        RETURN QUERY SELECT 'TASK_LIVE'::text;
        RETURN;
    END IF;
    IF EXISTS (SELECT 1 FROM horsies_workflow_phase2_pending p WHERE p.task_id = v_node.task_id) THEN
        RETURN QUERY SELECT 'PHASE2_OWED'::text;
        RETURN;
    END IF;

    SELECT p.terminal_at, p.terminalization_kind INTO v_provenance
    FROM horsies_task_provenance_staged(v_node.task_id) AS p;
    IF NOT FOUND THEN
        UPDATE horsies_workflow_tasks n
        SET status = 'SKIPPED', completed_at = statement_timestamp()
        WHERE n.id = v_node.id;
        RETURN QUERY SELECT 'SKIPPED_TASK_RECORD_ABSENT'::text;
        RETURN;
    END IF;
    IF horsies_terminalization_family(v_provenance.terminalization_kind) IS DISTINCT FROM 'WORKFLOW_CANCEL' THEN
        RAISE EXCEPTION 'workflow % node % is RUNNING with no phase-2 record, and its task % ended with kind %',
            p_workflow_id, p_task_index, v_node.task_id, v_provenance.terminalization_kind
            USING ERRCODE = 'data_corrupted';
    END IF;
    UPDATE horsies_workflow_tasks n
    SET status = 'SKIPPED', completed_at = v_provenance.terminal_at
    WHERE n.id = v_node.id;
    RETURN QUERY SELECT 'SKIPPED_TASK_CANCELLED'::text;
END
$$;
