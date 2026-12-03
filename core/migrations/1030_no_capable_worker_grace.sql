-- horsies schema migration 1030: a claimed row that no live worker can run waits for one for a declared grace.
--
-- The install applies this text after the migration before it in the chain (MIGRATION_SOURCES,
-- core/src/broker/migrations.rs), in one READ COMMITTED transaction with its bookkeeping row. A database that applied
-- an older text of migration 1030 is refused by the checksum.
--
-- A claim selects rows by queue, class and due time, not by task name. Since migration 1020 a worker that claims a
-- row of a name that it does not register returns the row while a live, not draining worker can run it, and keeps
-- the claim otherwise: the child then fails the row with WORKER_RESOLUTION_ERROR. When producers or schedules start
-- to send a new task name before the first worker that registers it is live, every such row failed at once. Now the
-- row goes back to its queue for a grace that the claiming worker declares (no_capable_worker_grace_ms of its
-- recovery config), counted from the first return that found no worker able to run it, and the claim stays only
-- after that grace.
--
-- Changes:
-- - horsies_tasks: the nullable column no_capable_worker_since (no default, no CHECK).
-- - horsies_release_unregistered_claims: two more arguments (p_no_capable_worker_grace_ms, p_awaiting_delay_cap_ms),
--   the outcome AWAITING_CAPABLE_WORKER and the result column awaiting_since. The old form is dropped.
-- - horsies_start_attempt: replaced, same arguments and result. The RUNNING write also clears
--   no_capable_worker_since. The text is the text of migration 1017 with that change.
--
-- Column meaning:
-- - no_capable_worker_since: the database clock time (clock_timestamp()) of the first return, in the current wait of
--   the row, that found no live, not draining worker that registers the row's task name, claims its queue and serves
--   its class. NULL while the row is in no such wait. A return that finds such a worker, and the start of the row,
--   end the wait (NULL). Only horsies_release_unregistered_claims sets it.
--
-- The column carries no CHECK and no default. A constraint added to an existing table is a contract change; a
-- nullable column is not. The two functions above are its only writers.
--
-- Rules of the file, as migration 1000: objects in the current schema, no transaction control. The comment above each
-- function is its contract from this migration on.
--
-- Locks: the ADD COLUMN (nullable, no default) takes ACCESS EXCLUSIVE on horsies_tasks until the migration commits;
-- it reads no row, so the lock is held for catalog work only. The functions lock only catalog rows. The migration
-- writes no row.

ALTER TABLE horsies_tasks
    ADD COLUMN no_capable_worker_since timestamp with time zone;

------------------------------------------------------------------------------------------------------------------------
-- The return of unregistered claims
------------------------------------------------------------------------------------------------------------------------

DROP FUNCTION horsies_release_unregistered_claims(uuid[], timestamp with time zone[], text, double precision[]);

-- horsies_release_unregistered_claims: the claims of task names that the caller does not register. Each goes back to
-- the queue while a worker that can run it lives, or while it waits for such a worker within the grace; else it stays
-- with the caller, which then dispatches it.
--
-- A worker can run a row as in migration 1020: its liveness row is not draining, names a capability whose task_names
-- hold the row's task_name, whose queues hold its queue_name and whose classes hold its execution, and its liveness
-- lock is held, or is free within its regain bound from the first observation of the free lock.
--
-- Guarantee, for a row that is CLAIMED by p_worker_id at its given claim generation:
-- - A worker can run it: the row goes back to PENDING with every claim and run field cleared, as horsies_release_claims
--   (SAME_CLASS) clears them, with next_retry_at = clock_timestamp() + its reclaim delay, and with
--   no_capable_worker_since cleared (RELEASED).
-- - No worker can run it, p_no_capable_worker_grace_ms > 0, and its no_capable_worker_since is NULL or less than the
--   grace before clock_timestamp(): the row goes back to PENDING with the same clears, with no_capable_worker_since
--   set to clock_timestamp() when it was NULL and kept otherwise, and with next_retry_at = clock_timestamp() + the
--   larger of its reclaim delay and the time since no_capable_worker_since, at most p_awaiting_delay_cap_ms
--   (AWAITING_CAPABLE_WORKER, with awaiting_since = the stored no_capable_worker_since). The waits of a row so grow
--   with its wait (each about as long as the wait so far), up to the cap.
-- - No worker can run it, and the grace is 0 or passed: the row is not touched; the caller keeps its claim
--   (NO_CAPABLE_WORKER).
-- - A returned row keeps enqueued_at, execution, retry_count, attempt_claims and first_claimed_at: no attempt is
--   charged and the row keeps its place in the queue order. No attempt row is written and no wake is sent.
-- - Any other row, a re-claimed row included, is not touched (NOT_HELD).
-- - The caller is assumed not to register any of the rows' task names; this function does not read the caller's own
--   capability, so a caller that registers a name may be counted for it.
-- - A row whose good_until passes during its wait expires as any PENDING row (horsies_expire_pending_tasks).
-- Arguments: every argument is required; the arrays have one element per row, at most 1000, with no NULL element and
--   no repeated id; each delay is finite and >= 0; p_no_capable_worker_grace_ms is 0 to 86400000 (one day);
--   p_awaiting_delay_cap_ms is 1 to 86400000 (else 22023).
-- Locks: as migration 1020: the rows, read by id in task id order (FOR NO KEY UPDATE); then the liveness rows that it
--   marks, in worker id order (FOR NO KEY UPDATE), until the transaction ends. No advisory lock. It does not commit.
-- Cost: as migration 1020; the grace adds one comparison per row.
-- Returns one row per input row: its 1-based position, its id, RELEASED, AWAITING_CAPABLE_WORKER, NO_CAPABLE_WORKER or
--   NOT_HELD, and awaiting_since: the stored no_capable_worker_since for AWAITING_CAPABLE_WORKER, NULL for the others.
-- Python: none (a core addition).
CREATE FUNCTION horsies_release_unregistered_claims(
    p_task_ids uuid[],
    p_claimed_ats timestamp with time zone[],
    p_worker_id text,
    p_reclaim_delays_s double precision[],
    p_no_capable_worker_grace_ms bigint,
    p_awaiting_delay_cap_ms bigint
) RETURNS TABLE(ordinality bigint, task_id uuid, outcome text, awaiting_since timestamp with time zone)
    LANGUAGE plpgsql
    AS $$
#variable_conflict use_column
DECLARE
    v_now timestamptz;
    v_grace interval;
    v_cap interval;
    v_released uuid[];
    v_awaiting uuid[];
    v_kept uuid[];
    v_mark_workers text[];
    v_mark_generations bigint[];
BEGIN
    IF num_nulls(
        p_task_ids, p_claimed_ats, p_worker_id, p_reclaim_delays_s, p_no_capable_worker_grace_ms,
        p_awaiting_delay_cap_ms
    ) <> 0 THEN
        RAISE EXCEPTION 'horsies_release_unregistered_claims: every argument is required'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF cardinality(p_claimed_ats) <> cardinality(p_task_ids)
        OR cardinality(p_reclaim_delays_s) <> cardinality(p_task_ids) THEN
        RAISE EXCEPTION 'horsies_release_unregistered_claims: array lengths differ'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF cardinality(p_task_ids) > 1000 THEN
        RAISE EXCEPTION 'horsies_release_unregistered_claims: at most 1000 rows per call'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    -- count(DISTINCT) skips NULL, so a NULL id fails this check too.
    IF cardinality(p_task_ids) <> (SELECT count(DISTINCT u.id) FROM unnest(p_task_ids) AS u(id))
       OR array_position(p_claimed_ats, NULL) IS NOT NULL THEN
        RAISE EXCEPTION 'horsies_release_unregistered_claims: task ids must be distinct, and no element may be NULL'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF EXISTS (
        SELECT 1 FROM unnest(p_reclaim_delays_s) AS d(s)
        WHERE d.s IS NULL OR NOT (d.s >= 0 AND d.s < 'Infinity'::double precision)
    ) THEN
        RAISE EXCEPTION 'horsies_release_unregistered_claims: a reclaim delay is NULL, negative, infinite or NaN'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF p_no_capable_worker_grace_ms < 0 OR p_no_capable_worker_grace_ms > 86400000 THEN
        RAISE EXCEPTION 'horsies_release_unregistered_claims: the grace must be 0 to 86400000 ms, not %',
            p_no_capable_worker_grace_ms
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF p_awaiting_delay_cap_ms < 1 OR p_awaiting_delay_cap_ms > 86400000 THEN
        RAISE EXCEPTION 'horsies_release_unregistered_claims: the delay cap must be 1 to 86400000 ms, not %',
            p_awaiting_delay_cap_ms
            USING ERRCODE = 'invalid_parameter_value';
    END IF;

    v_now := clock_timestamp();
    v_grace := p_no_capable_worker_grace_ms * interval '1 millisecond';
    v_cap := p_awaiting_delay_cap_ms * interval '1 millisecond';
    WITH target AS MATERIALIZED (
        SELECT t.id,
               t.task_name::text AS task_name,
               t.queue_name::text AS queue_name,
               t.execution::text AS execution,
               t.no_capable_worker_since,
               (
                   t.status = 'CLAIMED'
                   AND t.claimed_by_worker_id = p_worker_id
                   AND t.claimed_at = r.claimed_at
               ) IS TRUE AS held
        FROM unnest(p_task_ids, p_claimed_ats) AS r(id, claimed_at)
        JOIN horsies_tasks t ON t.id = r.id
        ORDER BY t.id
        FOR NO KEY UPDATE OF t
    ),
    held_locks AS MATERIALIZED (
        -- A bigint advisory key is (classid << 32) | objid, with objsubid 1. One row per key: a key that two
        -- sessions hold (a shared advisory lock) must not repeat a worker in the join below.
        SELECT DISTINCT (l.classid::bigint << 32) | l.objid::bigint AS lock_key
        FROM pg_locks l
        WHERE l.locktype = 'advisory'
          AND l.objsubid = 1
          AND l.granted
          AND l.database = (SELECT d.oid FROM pg_database d WHERE d.datname = current_database())
    ),
    -- One row per worker that is not draining and names a capability: whether its lock is held, and whether it is
    -- in the grace of a brief lock loss.
    able AS MATERIALIZED (
        SELECT r.worker_id,
               r.generation,
               r.capability_hash,
               r.lock_free_seen_at,
               h.lock_key IS NOT NULL AS lock_held,
               (
                   h.lock_key IS NULL
                   AND r.regain_bound_ms IS NOT NULL
                   AND (
                       r.lock_free_seen_at IS NULL
                       OR v_now - r.lock_free_seen_at < r.regain_bound_ms * interval '1 millisecond'
                   )
               ) AS in_grace
        FROM horsies_worker_liveness r
        LEFT JOIN held_locks h ON h.lock_key = horsies_worker_liveness_key(r.worker_id)
        WHERE NOT r.draining
          AND r.capability_hash IS NOT NULL
    ),
    -- One row per capability that a live or graced worker names: workers of one build share one capability, so the
    -- match below runs per distinct capability, not per worker.
    capable AS MATERIALIZED (
        SELECT c.capability_hash,
               c.task_names,
               c.queues,
               c.classes,
               k.any_live,
               k.any_grace
        FROM (
            SELECT a.capability_hash, bool_or(a.lock_held) AS any_live, bool_or(a.in_grace) AS any_grace
            FROM able a
            GROUP BY a.capability_hash
            HAVING bool_or(a.lock_held OR a.in_grace)
        ) k
        JOIN horsies_worker_capabilities c ON c.capability_hash = k.capability_hash
    ),
    decided AS MATERIALIZED (
        SELECT g.id,
               g.held,
               EXISTS (
                   SELECT 1 FROM capable k
                   WHERE k.any_live
                     AND g.task_name = ANY (k.task_names)
                     AND g.queue_name = ANY (k.queues)
                     AND g.execution = ANY (k.classes)
               ) AS by_live,
               EXISTS (
                   SELECT 1 FROM capable k
                   WHERE k.any_grace
                     AND g.task_name = ANY (k.task_names)
                     AND g.queue_name = ANY (k.queues)
                     AND g.execution = ANY (k.classes)
               ) AS by_grace,
               (
                   p_no_capable_worker_grace_ms > 0
                   AND (g.no_capable_worker_since IS NULL OR v_now - g.no_capable_worker_since < v_grace)
               ) AS in_capability_grace,
               g.task_name,
               g.queue_name,
               g.execution
        FROM target g
    ),
    -- The graced workers that a return relies on: only for rows that no live worker can run, and only workers whose
    -- free lock no return or sweep marked yet.
    marks AS (
        SELECT DISTINCT a.worker_id, a.generation
        FROM decided d
        JOIN capable k
          ON k.any_grace
         AND d.task_name = ANY (k.task_names)
         AND d.queue_name = ANY (k.queues)
         AND d.execution = ANY (k.classes)
        JOIN able a ON a.capability_hash = k.capability_hash
        WHERE d.held
          AND NOT d.by_live
          AND d.by_grace
          AND a.in_grace
          AND a.lock_free_seen_at IS NULL
    )
    SELECT
        (SELECT COALESCE(array_agg(d.id), ARRAY[]::uuid[]) FROM decided d WHERE d.held AND (d.by_live OR d.by_grace)),
        (SELECT COALESCE(array_agg(d.id), ARRAY[]::uuid[]) FROM decided d
         WHERE d.held AND NOT d.by_live AND NOT d.by_grace AND d.in_capability_grace),
        (SELECT COALESCE(array_agg(d.id), ARRAY[]::uuid[]) FROM decided d
         WHERE d.held AND NOT d.by_live AND NOT d.by_grace AND NOT d.in_capability_grace),
        (SELECT COALESCE(array_agg(m.worker_id ORDER BY m.worker_id COLLATE "C"), ARRAY[]::text[]) FROM marks m),
        (SELECT COALESCE(array_agg(m.generation ORDER BY m.worker_id COLLATE "C"), ARRAY[]::bigint[]) FROM marks m)
    INTO v_released, v_awaiting, v_kept, v_mark_workers, v_mark_generations;

    -- The grace of each relied-on free lock starts at its first such return, once per generation; a take since then
    -- wrote a new generation and is not marked.
    IF cardinality(v_mark_workers) > 0 THEN
        PERFORM 1
        FROM horsies_worker_liveness r
        WHERE r.worker_id = ANY (v_mark_workers)
        ORDER BY r.worker_id COLLATE "C"
        FOR NO KEY UPDATE OF r;
        UPDATE horsies_worker_liveness r
        SET lock_free_seen_at = v_now
        FROM unnest(v_mark_workers, v_mark_generations) AS m(worker_id, generation)
        WHERE r.worker_id = m.worker_id
          AND r.generation = m.generation
          AND r.lock_free_seen_at IS NULL;
    END IF;

    -- A row that a worker can run ends its wait for one.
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
        next_retry_at = v_now + make_interval(secs => r.delay_s),
        no_capable_worker_since = NULL,
        updated_at = NOW()
    FROM unnest(p_task_ids, p_reclaim_delays_s) AS r(id, delay_s)
    WHERE t.id = r.id
      AND t.id = ANY (v_released);

    -- A row in its wait keeps the start of the wait; its next wait is the larger of its reclaim delay and the wait so
    -- far, at most the cap.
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
        next_retry_at = v_now + LEAST(
            v_cap,
            GREATEST(make_interval(secs => r.delay_s), v_now - COALESCE(t.no_capable_worker_since, v_now))
        ),
        no_capable_worker_since = COALESCE(t.no_capable_worker_since, v_now),
        updated_at = NOW()
    FROM unnest(p_task_ids, p_reclaim_delays_s) AS r(id, delay_s)
    WHERE t.id = r.id
      AND t.id = ANY (v_awaiting);

    RETURN QUERY
    SELECT u.position, u.id,
           CASE
               WHEN u.id = ANY (v_released) THEN 'RELEASED'
               WHEN u.id = ANY (v_awaiting) THEN 'AWAITING_CAPABLE_WORKER'
               WHEN u.id = ANY (v_kept) THEN 'NO_CAPABLE_WORKER'
               ELSE 'NOT_HELD'
           END::text,
           CASE WHEN u.id = ANY (v_awaiting) THEN t.no_capable_worker_since END
    FROM unnest(p_task_ids) WITH ORDINALITY AS u(id, position)
    LEFT JOIN horsies_tasks t ON t.id = u.id
    ORDER BY u.position;
END
$$;

------------------------------------------------------------------------------------------------------------------------
-- Start
------------------------------------------------------------------------------------------------------------------------

-- horsies_start_attempt: the RUNNING write of one claimed task, plain or workflow.
--
-- Guarantee:
-- - The row becomes RUNNING only when it is CLAIMED by p_worker_id at the claim generation p_claimed_at, its lease
--   has not expired, its good_until has not passed, and, for a workflow task, its workflow is not PAUSED, CANCELLED
--   or EXPIRED and its node is linked (node status ENQUEUED, READY, PENDING or RUNNING). is_workflow_task comes from
--   the locked row.
-- - For a workflow task, the node's RUNNING write commits with the start. A node that is RUNNING already (a retried
--   attempt) keeps its first started_at. A start that does not apply writes nothing.
-- - The start writes no runner beat. started_at is the start of this attempt: the stale RUNNING probes
--   (horsies_stale_running_scan, horsies_finish_stale_attempt) read only the runner beats sent at or after it, so a
--   beat of an earlier attempt of the task never counts for this attempt, and an attempt with no such beat is judged
--   from started_at.
-- - The start sends no status event (the update trigger skips RUNNING).
-- - The RUNNING write clears no_capable_worker_since (migration 1030): a worker that can run the row started it, so a
--   later wait of the row for such a worker starts a new grace.
-- - A miss ends its row lock with the statement, so the miss path that follows (expiry, or the stop of a workflow
--   task) never runs while this lock is held.
-- - The miss reason is the first that holds, in this order: DEADLINE_PASSED (CLAIMED by this worker at any claim
--   generation, good_until passed: the expiry applies), NOT_HELD (absent, or the status, owner or claim generation
--   differs), LEASE_EXPIRED, WORKFLOW_PAUSED, WORKFLOW_CANCELLED, WORKFLOW_EXPIRED, NODE_NOT_LINKED. A claim check
--   that read the workflow RUNNING does not keep it RUNNING until the start: a pause and then the expiry can commit
--   between them, so the start reads the status again.
--
-- Arguments: every argument is required (22023): the task, the worker, the claim generation and the process facts
-- of the row (pid, host, process name).
-- Locks: the task row (FOR NO KEY UPDATE, read by id alone so only the primary key serves it), then the linked node
-- row (FOR UPDATE), the order that the move uses. The workflow row is read with the node, unlocked. No task advisory
-- lock and no workflow lock: nothing moves.
-- Returns one row: outcome STARTED with started_at, or MISSED with miss_reason. A STARTED workflow task also returns
-- the workflow id and the task index of its node (read with the node row the start locks) and the root workflow id
-- of its tree (root_workflow_id of the workflow row that the PAUSED, CANCELLED and EXPIRED guards read, or the
-- workflow id when that is NULL); the three are NULL for a plain task and for a miss.
-- Python 0.7.0 (`v0.7.0` package): the RUNNING write (core/worker/child_runner.py:711-761, set_running_params
-- :899-925), the workflow guard (:740-748), the node write (:763-781), _confirm_ownership_and_set_running
-- (:1141-1257). Its RUNNING write also inserted a runner beat (first_beat, :753-759).
CREATE OR REPLACE FUNCTION horsies_start_attempt(
    p_task_id uuid,
    p_worker_id text,
    p_claimed_at timestamp with time zone,
    p_worker_pid integer,
    p_worker_hostname text,
    p_worker_process_name text
) RETURNS TABLE(
    outcome text,
    miss_reason text,
    started_at timestamp with time zone,
    workflow_id uuid,
    workflow_task_index integer,
    root_workflow_id uuid
)
    LANGUAGE plpgsql
    AS $$
#variable_conflict use_column
DECLARE
    v_task record;
    v_link record;
    v_workflow_id uuid;
    v_workflow_task_index integer;
    v_root_workflow_id uuid;
BEGIN
    IF num_nulls(
        p_task_id, p_worker_id, p_claimed_at, p_worker_pid, p_worker_hostname, p_worker_process_name
    ) <> 0 THEN
        RAISE EXCEPTION 'horsies_start_attempt: every argument is required'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;

    SELECT t.status, t.claimed_by_worker_id, t.claimed_at, t.claim_expires_at, t.good_until, t.is_workflow_task
    INTO v_task
    FROM horsies_tasks t
    WHERE t.id = p_task_id
    FOR NO KEY UPDATE;

    IF NOT FOUND THEN
        RETURN QUERY SELECT 'MISSED'::text, 'NOT_HELD'::text, NULL::timestamptz, NULL::uuid, NULL::integer, NULL::uuid;
        RETURN;
    END IF;
    IF v_task.status = 'CLAIMED'
       AND v_task.claimed_by_worker_id = p_worker_id
       AND v_task.good_until <= NOW() THEN
        RETURN QUERY
        SELECT 'MISSED'::text, 'DEADLINE_PASSED'::text, NULL::timestamptz, NULL::uuid, NULL::integer, NULL::uuid;
        RETURN;
    END IF;
    IF (
        v_task.status = 'CLAIMED'
        AND v_task.claimed_by_worker_id = p_worker_id
        AND v_task.claimed_at = p_claimed_at
    ) IS NOT TRUE THEN
        RETURN QUERY SELECT 'MISSED'::text, 'NOT_HELD'::text, NULL::timestamptz, NULL::uuid, NULL::integer, NULL::uuid;
        RETURN;
    END IF;
    IF v_task.claim_expires_at <= NOW() THEN
        RETURN QUERY
        SELECT 'MISSED'::text, 'LEASE_EXPIRED'::text, NULL::timestamptz, NULL::uuid, NULL::integer, NULL::uuid;
        RETURN;
    END IF;

    IF v_task.is_workflow_task THEN
        -- The node by task_id (ix_horsies_workflow_tasks_task_id), its workflow by primary key, unlocked: one probe of
        -- each, which the status guards and the root workflow id share.
        SELECT n.id AS node_id, n.status AS node_status, n.workflow_id, n.task_index,
               w.status AS workflow_status, coalesce(w.root_workflow_id, w.id) AS root_workflow_id
        INTO v_link
        FROM horsies_workflow_tasks n
        LEFT JOIN horsies_workflows w ON w.id = n.workflow_id
        WHERE n.task_id = p_task_id
        FOR UPDATE OF n;
        IF FOUND AND v_link.workflow_status = 'PAUSED' THEN
            RETURN QUERY
            SELECT 'MISSED'::text, 'WORKFLOW_PAUSED'::text, NULL::timestamptz, NULL::uuid, NULL::integer, NULL::uuid;
            RETURN;
        END IF;
        IF FOUND AND v_link.workflow_status = 'CANCELLED' THEN
            RETURN QUERY
            SELECT 'MISSED'::text, 'WORKFLOW_CANCELLED'::text, NULL::timestamptz, NULL::uuid, NULL::integer, NULL::uuid;
            RETURN;
        END IF;
        IF FOUND AND v_link.workflow_status = 'EXPIRED' THEN
            RETURN QUERY
            SELECT 'MISSED'::text, 'WORKFLOW_EXPIRED'::text, NULL::timestamptz, NULL::uuid, NULL::integer, NULL::uuid;
            RETURN;
        END IF;
        IF NOT FOUND OR v_link.node_status NOT IN ('ENQUEUED', 'READY', 'PENDING', 'RUNNING') THEN
            RETURN QUERY
            SELECT 'MISSED'::text, 'NODE_NOT_LINKED'::text, NULL::timestamptz, NULL::uuid, NULL::integer, NULL::uuid;
            RETURN;
        END IF;
        v_workflow_id := v_link.workflow_id;
        v_workflow_task_index := v_link.task_index;
        v_root_workflow_id := v_link.root_workflow_id;
    END IF;

    UPDATE horsies_tasks t
    SET status = 'RUNNING',
        claim_expires_at = NULL,
        started_at = NOW(),
        worker_pid = p_worker_pid,
        worker_hostname = p_worker_hostname,
        worker_process_name = p_worker_process_name,
        no_capable_worker_since = NULL,
        updated_at = NOW()
    WHERE t.id = p_task_id;

    IF v_task.is_workflow_task THEN
        IF v_link.node_status <> 'RUNNING' THEN
            UPDATE horsies_workflow_tasks n
            SET status = 'RUNNING',
                started_at = NOW()
            WHERE n.id = v_link.node_id;
        END IF;
    END IF;

    RETURN QUERY SELECT 'STARTED'::text, NULL::text, NOW(), v_workflow_id, v_workflow_task_index, v_root_workflow_id;
END
$$;
