-- horsies schema migration 1010: the miss classification of a terminal write compares the claim generation of the
-- history row.
--
-- The install applies this text after the migration before it in the chain (MIGRATION_SOURCES,
-- core/src/broker/migrations.rs), in one READ COMMITTED transaction with its bookkeeping row. A database that applied
-- an older text of migration 1010 is refused by the checksum.
--
-- Changes:
-- - horsies_terminalization_miss: with the fence OWNER_AND_GENERATION, a history row of the caller's class whose
--   claim generation (claimed_at) differs from p_claimed_at, or whose last claimed worker differs from p_worker_id,
--   answers LOST_CLAIM. Such a row is the end of another claim of the task, so the caller's claim is lost and its own
--   end was not written. The function answered ALREADY_APPLIED for it. A history row of the caller's class at
--   p_claimed_at and p_worker_id stays ALREADY_APPLIED: it is the caller's own committed end (a send repeated after
--   a lost reply). A history row with a NULL claimed_at is the end of a task that was requeued to PENDING (the owned
--   cancel with p_accepts_requeued_pending moves such a row): it holds no claim, neither a generation nor a worker,
--   so it carries no other claim than the caller's, and the same stop sent again after a lost reply stays
--   ALREADY_APPLIED. The fences
--   NONE and OWNER do not change: they hold no claim generation.
--
-- The callers with the fence OWNER_AND_GENERATION get the new answer with no change of their own:
-- horsies_complete_task_fused, horsies_complete_tasks_fused (one call of the single function per row),
-- horsies_finish_workflow_success and horsies_finish_failed_attempt (the ends of a
-- worker), horsies_finish_stale_attempt (evidence OWNER_GONE), horsies_cancel_owned_orphan,
-- horsies_workflow_task_stop_before_start, horsies_abandon_owned_node, horsies_abandon_owned_nodes,
-- horsies_cancel_owned_node and horsies_cancel_owned_nodes. Each one returns a LOST_CLAIM of the miss as it returns
-- the LOST_CLAIM of a live row at another claim, and writes nothing on the miss.
--
-- Rows written before this migration do not change, and the migration writes no row.
--
-- Rules of the file, as migration 1000: no database default (every insert names every value), objects in the current
-- schema, no transaction control. The function keeps its argument list and its result, so it is replaced in place.
-- The comment above the function in this file is its contract from this migration on; the comment in
-- core/baseline/0008_history_maintenance_functions.sql is the contract before it.
--
-- Locks: none on a table. CREATE OR REPLACE FUNCTION locks only the function row of the catalog.

------------------------------------------------------------------------------------------------------------------------
-- Miss classification
------------------------------------------------------------------------------------------------------------------------

-- horsies_terminalization_miss(p_task_id uuid, p_kind text, p_fence_kind text, p_worker_id text,
-- p_claimed_at timestamptz): the one outcome of a terminal write of kind p_kind that did not apply. Internal: the
-- terminal writes call it, in their transaction, after their own fenced read missed.
--
-- p_fence_kind names the caller's fence, a closed set:
-- - NONE: the caller fences on no claim (p_worker_id and p_claimed_at NULL);
-- - OWNER: the caller fences on the worker only (p_worker_id given, p_claimed_at NULL);
-- - OWNER_AND_GENERATION: the caller fences on the worker and the claim generation (both given).
-- No NULL argument carries a meaning: the fence kind decides the fence.
--
-- Outcomes (horsies_terminalization_outcome rows, one row), in the order they are decided:
-- - TASK_ABSENT: no live row and no history row (published provenance reader). Also when the fence is
--   OWNER_AND_GENERATION and the history row that the provenance reader found is gone at the read of its claim
--   generation (a DETACH CONCURRENTLY of its leaf, then a republish of the readers, between the two reads): the second read finds no
--   row either.
-- - LOST_CLAIM (history): the fence is OWNER_AND_GENERATION, history holds the task with a kind of p_kind's class
--   (horsies_terminalization_family), and the history row holds a claim (claimed_at is not NULL) whose claimed_at
--   differs from p_claimed_at or whose last_claimed_worker_id differs from p_worker_id: another claim ended the task. The row carries the history
--   status, last_claimed_worker_id and claimed_at as the observed status, worker and claim generation; terminal_at, terminalization_kind, guard_kind and observed_guard are NULL, as for a
--   live LOST_CLAIM.
-- - ALREADY_APPLIED: history holds the task with a kind of p_kind's class, and the fence is NONE, OWNER, or
--   OWNER_AND_GENERATION at the history row's claimed_at and worker (or a NULL claimed_at); the row carries its terminal time, kind and status.
-- - SOURCE_STATE_CONFLICT with guard_kind FOREIGN_TERMINALIZATION: history holds the task with a kind of another
--   class, whatever its claim generation.
-- - LOST_CLAIM (live): the live row exists and the fence does not hold: OWNER, the row's claim owner differs from
--   p_worker_id; OWNER_AND_GENERATION, the owner differs or the row's claimed_at differs from p_claimed_at.
-- - SOURCE_STATE_CONFLICT: the live row exists in another state and the fence holds (always for NONE); the row
--   carries its status and claim.
-- History is read through the published readers, never through the parent: horsies_task_provenance_staged(uuid) for
-- the kind, and, only for a history row of p_kind's class under OWNER_AND_GENERATION, horsies_task_detail_staged(uuid)
-- for its claim generation and worker. The live row is read FOR UPDATE.
-- Refusals: 22023 invalid_parameter_value for a NULL task id, a kind outside the 15 kinds, a fence kind outside the
-- three, or a worker or claim generation that does not fit the fence kind. A missing published reader raises 42883
-- undefined_function: the readers are published at install and by every coverage pass.
-- Lock order: the live row FOR UPDATE (the caller holds the task advisory lock).
-- Indexes: horsies_tasks_pkey; the leaf task_id indexes (published readers).
-- Returns: one row.
CREATE OR REPLACE FUNCTION horsies_terminalization_miss(p_task_id uuid, p_kind text, p_fence_kind text, p_worker_id text, p_claimed_at timestamp with time zone) RETURNS SETOF horsies_terminalization_outcome
    LANGUAGE plpgsql
    AS $$
DECLARE
    v_family text;
    v_row horsies_tasks%ROWTYPE;
    v_provenance record;
    v_history_claimed_at timestamptz;
    v_history_worker_id varchar;
    v_held boolean;
BEGIN
    v_family := horsies_terminalization_family(p_kind);
    IF p_task_id IS NULL OR v_family IS NULL THEN
        RAISE EXCEPTION 'horsies_terminalization_miss needs a task id and one of the 15 kinds, got % and %',
            p_task_id, p_kind
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    CASE p_fence_kind
        WHEN 'NONE' THEN
            IF num_nulls(p_worker_id, p_claimed_at) <> 2 THEN
                RAISE EXCEPTION 'fence NONE takes no worker and no claim generation'
                    USING ERRCODE = 'invalid_parameter_value';
            END IF;
        WHEN 'OWNER' THEN
            IF p_worker_id IS NULL OR p_claimed_at IS NOT NULL THEN
                RAISE EXCEPTION 'fence OWNER takes a worker and no claim generation'
                    USING ERRCODE = 'invalid_parameter_value';
            END IF;
        WHEN 'OWNER_AND_GENERATION' THEN
            IF num_nulls(p_worker_id, p_claimed_at) <> 0 THEN
                RAISE EXCEPTION 'fence OWNER_AND_GENERATION takes a worker and a claim generation'
                    USING ERRCODE = 'invalid_parameter_value';
            END IF;
        ELSE
            RAISE EXCEPTION 'unknown fence kind %', p_fence_kind
                USING ERRCODE = 'invalid_parameter_value';
    END CASE;

    SELECT * INTO v_row
    FROM horsies_tasks AS t
    WHERE t.id = p_task_id
    FOR UPDATE;

    IF NOT FOUND THEN
        SELECT p.* INTO v_provenance FROM horsies_task_provenance_staged(p_task_id) AS p;
        IF NOT FOUND THEN
            RETURN QUERY SELECT
                p_task_id, NULL::bigint, 'TASK_ABSENT'::text,
                NULL::timestamptz, NULL::text,
                NULL::text, NULL::varchar, NULL::timestamptz,
                NULL::text, NULL::jsonb;
            RETURN;
        END IF;
        IF horsies_terminalization_family(v_provenance.terminalization_kind) IS NOT DISTINCT FROM v_family THEN
            IF p_fence_kind = 'OWNER_AND_GENERATION' THEN
                SELECT (d.task_row).claimed_at, (d.task_row).last_claimed_worker_id
                INTO v_history_claimed_at, v_history_worker_id
                FROM horsies_task_detail_staged(p_task_id) AS d
                WHERE d.location = 'HISTORY';
                IF NOT FOUND THEN
                    RETURN QUERY SELECT
                        p_task_id, NULL::bigint, 'TASK_ABSENT'::text,
                        NULL::timestamptz, NULL::text,
                        NULL::text, NULL::varchar, NULL::timestamptz,
                        NULL::text, NULL::jsonb;
                    RETURN;
                END IF;
                IF v_history_claimed_at IS NOT NULL
                   AND (v_history_claimed_at <> p_claimed_at
                        OR v_history_worker_id IS DISTINCT FROM p_worker_id::varchar) THEN
                    RETURN QUERY SELECT
                        p_task_id, NULL::bigint, 'LOST_CLAIM'::text,
                        NULL::timestamptz, NULL::text,
                        v_provenance.status::text, v_history_worker_id, v_history_claimed_at,
                        NULL::text, NULL::jsonb;
                    RETURN;
                END IF;
            END IF;
            RETURN QUERY SELECT
                p_task_id, NULL::bigint, 'ALREADY_APPLIED'::text,
                v_provenance.terminal_at, v_provenance.terminalization_kind,
                v_provenance.status, NULL::varchar, NULL::timestamptz,
                NULL::text, NULL::jsonb;
            RETURN;
        END IF;
        RETURN QUERY SELECT
            p_task_id, NULL::bigint, 'SOURCE_STATE_CONFLICT'::text,
            v_provenance.terminal_at, v_provenance.terminalization_kind,
            v_provenance.status, NULL::varchar, NULL::timestamptz,
            'FOREIGN_TERMINALIZATION'::text, NULL::jsonb;
        RETURN;
    END IF;

    v_held := CASE p_fence_kind
        WHEN 'NONE' THEN TRUE
        WHEN 'OWNER' THEN v_row.claimed_by_worker_id IS NOT DISTINCT FROM p_worker_id::varchar
        WHEN 'OWNER_AND_GENERATION' THEN
            v_row.claimed_by_worker_id IS NOT DISTINCT FROM p_worker_id::varchar
            AND v_row.claimed_at IS NOT DISTINCT FROM p_claimed_at
    END;
    IF NOT v_held THEN
        RETURN QUERY SELECT
            p_task_id, NULL::bigint, 'LOST_CLAIM'::text,
            NULL::timestamptz, NULL::text,
            v_row.status::text, v_row.claimed_by_worker_id, v_row.claimed_at,
            NULL::text, NULL::jsonb;
        RETURN;
    END IF;

    RETURN QUERY SELECT
        p_task_id, NULL::bigint, 'SOURCE_STATE_CONFLICT'::text,
        NULL::timestamptz, NULL::text,
        v_row.status::text, v_row.claimed_by_worker_id, v_row.claimed_at,
        NULL::text, NULL::jsonb;
END
$$;
