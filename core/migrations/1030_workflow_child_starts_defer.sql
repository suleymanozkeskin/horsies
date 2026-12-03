-- horsies schema migration 1030: the deferral of owed child starts to a later unit.
--
-- The install applies this text after the migration before it in the chain (MIGRATION_SOURCES,
-- core/src/broker/migrations.rs), in one READ COMMITTED transaction with its bookkeeping row. A database that applied
-- an older text of migration 1030 is refused by the checksum.
--
-- A step that promotes sub-workflow nodes writes them ENQUEUED with no child and returns one CHILD_START row per node.
-- The core starts each child with horsies_workflow_child_start in the transaction of the step. One unit of work takes
-- a bounded number of child starts. The core writes the nodes that the unit does not start back to READY with no
-- child before the COMMIT, with this function, and starts them in later units with horsies_workflow_nodes_enqueue_ready.
-- A node that is ENQUEUED with no child after a commit is a state that no recovery case selects. A READY sub-workflow
-- node with no child is selected by recovery case 1.5, enqueued by a resume, skipped by a cancel, and counted as live by
-- the completion check.
--
-- Changes:
-- - horsies_workflow_child_starts_defer: new.
--
-- Rules of the file, as migration 1000: objects in the current schema, no transaction control. The comment above
-- each function is its contract.
--
-- Locks: none on a table. CREATE FUNCTION locks only the function rows of the catalog. The migration writes no row.

------------------------------------------------------------------------------------------------------------------------
-- Deferral of owed child starts
------------------------------------------------------------------------------------------------------------------------

-- horsies_workflow_child_starts_defer(p_workflow_id uuid, p_task_indexes integer[]): in the caller's transaction,
-- writes back to READY the owed child starts of one workflow that the caller does not start in this transaction.
--
-- Steps:
-- 1. Lock the workflow row FOR UPDATE. The step or child start that owed the nodes holds it already in this
--    transaction, so the call does not wait.
-- 2. Each node of p_task_indexes that is an ENQUEUED sub-workflow node with no child (the state of an owed child
--    start) goes to READY with started_at NULL. This is the write of horsies_workflow_child_start for a parent that is
--    not RUNNING, and of the pause gate of horsies_workflow_promote.
-- 3. Any other node of p_task_indexes is not written.
-- Guarantee: the function writes only node rows of p_workflow_id among p_task_indexes, and only the status and
-- started_at of each. It mints no task, starts no child, runs no progression and writes no workflow row. The status of
-- the workflow does not matter: a node of a workflow that is not RUNNING goes READY the same way.
-- Arguments: p_workflow_id not NULL; p_task_indexes at least one index, no NULL and no repeat. Refused (22023).
-- Lock order: workflow row, node rows.
-- Returns the indexes written, in index order; an empty array when no node of p_task_indexes is owed.
CREATE FUNCTION horsies_workflow_child_starts_defer(p_workflow_id uuid, p_task_indexes integer[])
    RETURNS integer[]
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
AS $$
DECLARE
    v_written integer[];
BEGIN
    PERFORM horsies_workflow_require(
        p_workflow_id IS NOT NULL AND cardinality(p_task_indexes) >= 1
        AND array_position(p_task_indexes, NULL) IS NULL
        AND cardinality(p_task_indexes) = (SELECT count(DISTINCT i) FROM unnest(p_task_indexes) AS i),
        'the workflow id must not be NULL, and the task indexes must be one or more distinct non-NULL values'
    );
    PERFORM 1 FROM horsies_workflows w WHERE w.id = p_workflow_id FOR UPDATE;
    WITH deferred AS (
        UPDATE horsies_workflow_tasks n
        SET status = 'READY', started_at = NULL
        WHERE n.workflow_id = p_workflow_id
          AND n.task_index = ANY(p_task_indexes)
          AND n.status = 'ENQUEUED'
          AND n.is_subworkflow
          AND n.sub_workflow_id IS NULL
        RETURNING n.task_index
    )
    SELECT coalesce(array_agg(deferred.task_index ORDER BY deferred.task_index), ARRAY[]::integer[])
    INTO v_written FROM deferred;
    RETURN v_written;
END;
$$;
