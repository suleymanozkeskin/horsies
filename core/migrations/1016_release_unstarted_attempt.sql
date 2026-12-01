-- horsies schema migration 1016: the release of an attempt whose child ran no task code.
--
-- The install applies this text after the migration before it in the chain (MIGRATION_SOURCES,
-- core/src/broker/migrations.rs), in one READ COMMITTED transaction with its bookkeeping row. A database that applied
-- an older text of migration 1016 is refused by the checksum.
--
-- A child that cannot confirm the start of its attempt (the reply of horsies_start_attempt is lost or late) runs no
-- task code and reports that to its worker. The start may have committed: then the row is RUNNING at the worker's
-- claim, and horsies_release_claims, which releases only a CLAIMED row, leaves it to stale recovery, which ends it
-- WORKER_CRASHED with no body run. This function also releases that RUNNING row.
--
-- Changes:
-- - horsies_release_unstarted_attempt: new. Returns the row of one unstarted attempt to the queue from CLAIMED, or
--   from RUNNING with no finalizing marker, at the caller's owner and claim generation.
-- - horsies_release_claims (migration 1000) stays unchanged: the release of a claim that no child took.
--
-- Rules of the file, as migration 1000: objects in the current schema, no transaction control. The comment above the
-- function is its contract.
--
-- Locks: none on a table. CREATE FUNCTION locks only the function rows of the catalog. The migration writes no row.

------------------------------------------------------------------------------------------------------------------------
-- Release of an unstarted attempt
------------------------------------------------------------------------------------------------------------------------

-- horsies_release_unstarted_attempt(p_task_id uuid, p_claimed_at timestamptz, p_worker_id text): return the row of an
-- attempt whose child ran no task code to the queue.
--
-- Guarantee:
-- - The row goes back to PENDING in its execution class, with every claim and run field cleared as
--   horsies_release_claims clears them, when it is owned by p_worker_id at the claim generation p_claimed_at and is:
--   - CLAIMED (RELEASED_CLAIMED: the start did not commit); or
--   - RUNNING with no finalizing marker (RELEASED_STARTED: the start committed and its reply was lost). The marker is
--     written only after a body ran, so a row with the marker is never released.
-- - Any other row is not touched (NOT_HELD): absent (a moved row included), PENDING, another owner, another claim
--   generation, or RUNNING with the marker.
-- - No attempt row is written. retry_count, attempt_claims and first_claimed_at are kept, as a release keeps them: no
--   attempt is charged. For a workflow task the node is not touched: a RUNNING node keeps its first started_at, and
--   the next horsies_start_attempt accepts a RUNNING node.
-- - No wake is sent (the placement SAME_CLASS of horsies_release_claims). The status event of the update trigger
--   fires, as for any release.
-- - The caller is the worker whose child reported that it ran no task code; the owner and the claim generation fence
--   every other claim, so a row of this owner at this generation is the row of that child's dispatch.
-- Arguments: every argument is required. Refused (22023): a NULL argument.
-- Locks: the task row (FOR NO KEY UPDATE, read by id alone so only the primary key serves it). Nothing moves, so no
-- advisory lock.
-- Returns one row: outcome RELEASED_CLAIMED, RELEASED_STARTED or NOT_HELD. After a lost reply the same call sent again
-- answers NOT_HELD for a row that the first call released.
CREATE FUNCTION horsies_release_unstarted_attempt(
    p_task_id uuid,
    p_claimed_at timestamp with time zone,
    p_worker_id text
) RETURNS TABLE(outcome text)
    LANGUAGE plpgsql
    AS $$
#variable_conflict use_column
DECLARE
    v_task record;
    v_outcome text;
BEGIN
    IF num_nulls(p_task_id, p_claimed_at, p_worker_id) <> 0 THEN
        RAISE EXCEPTION 'horsies_release_unstarted_attempt: every argument is required'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;

    SELECT t.status, t.claimed_by_worker_id, t.claimed_at, t.finalizing_at
    INTO v_task
    FROM horsies_tasks t
    WHERE t.id = p_task_id
    FOR NO KEY UPDATE;

    IF NOT FOUND THEN
        RETURN QUERY SELECT 'NOT_HELD'::text;
        RETURN;
    END IF;

    v_outcome := CASE
        WHEN (v_task.claimed_by_worker_id = p_worker_id AND v_task.claimed_at = p_claimed_at) IS NOT TRUE
            THEN 'NOT_HELD'
        WHEN v_task.status = 'CLAIMED' THEN 'RELEASED_CLAIMED'
        WHEN v_task.status = 'RUNNING' AND v_task.finalizing_at IS NULL THEN 'RELEASED_STARTED'
        ELSE 'NOT_HELD'
    END;

    IF v_outcome <> 'NOT_HELD' THEN
        UPDATE horsies_tasks t
        SET status = 'PENDING',
            claimed_at = NULL,
            claimed_by_worker_id = NULL,
            claim_expires_at = NULL,
            started_at = NULL,
            worker_pid = NULL,
            worker_hostname = NULL,
            worker_process_name = NULL,
            finalizing_at = NULL,
            finalizing_by_worker_id = NULL,
            updated_at = NOW()
        WHERE t.id = p_task_id;
    END IF;

    RETURN QUERY SELECT v_outcome;
END
$$;
