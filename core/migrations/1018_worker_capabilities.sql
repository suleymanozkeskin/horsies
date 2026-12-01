-- horsies schema migration 1018: what each live worker can run, and the return of a claim of a task name that the
-- claiming worker does not register while a worker that can run it lives.
--
-- The install applies this text after the migration before it in the chain (MIGRATION_SOURCES,
-- core/src/broker/migrations.rs), in one READ COMMITTED transaction with its bookkeeping row. A database that applied
-- an older text of migration 1018 is refused by the checksum.
--
-- A claim selects rows by queue, class, status and due time, not by task name. Two builds of one release line can
-- register different task sets (a rolling deploy, or worker images that discover different tasks), so a worker can
-- claim a row whose task name it does not register. Before this migration the worker dispatched such a row, and the
-- child failed it with WORKER_RESOLUTION_ERROR also while another live worker could run it.
--
-- Changes:
-- - horsies_worker_capabilities: new table, one row per distinct capability (the registered task names, the claimed
--   queues and the claimed execution classes of a worker), keyed by the SHA-256 of its content. Workers of one build
--   and one config share one row.
-- - horsies_worker_liveness: three columns.
--   - capability_hash (nullable): the capability of the worker, written by each take. NULL in a row of a build before
--     this change: such a worker counts as able to run nothing.
--   - draining (NOT NULL, default false): the worker's stop began (horsies_mark_worker_draining). A take after a lost
--     session keeps it.
--   - lock_free_seen_at (nullable): the first time a return of an unregistered claim found this worker's liveness lock
--     free at this generation. Each take clears it.
-- - horsies_take_worker_liveness: takes the worker's capability (three text arrays) and writes it with the generation,
--   in the same statement, so a worker is never live without its capability. The five-argument form is dropped.
-- - horsies_mark_worker_draining: new.
-- - horsies_release_unregistered_claims: new. Returns the claims of task names that the caller does not register to
--   the queue, with a reclaim delay, while a live, not draining worker can run them; else answers NO_CAPABLE_WORKER and
--   leaves the claim.
-- - horsies_forget_ended_worker_liveness: keeps a row whose free lock a return found within the worker's regain
--   bound, and deletes capability rows that no liveness row names. The argument list is unchanged.
--
-- Rules of the file, as migration 1000: objects in the current schema, no transaction control. The comment above each
-- function is its contract from this migration on.
--
-- Locks: ACCESS EXCLUSIVE on horsies_worker_liveness for the ADD COLUMN, a catalog change only: two nullable columns
-- with no default, and a NOT NULL column with a constant default, which PostgreSQL 11 and later store in the catalog
-- with no rewrite and no scan. The new table, the new functions and the replaced functions lock only catalog rows.
-- The migration writes no row.

------------------------------------------------------------------------------------------------------------------------
-- Capabilities
------------------------------------------------------------------------------------------------------------------------

-- One capability: the task names that a worker registers, the queues that it claims and the execution classes whose
-- rows it claims (the classes that its claim plan serves). capability_hash is sha256 of the jsonb text of
-- [task_names, queues, classes], each array sorted (C collation) with no repeated element, so one content has one
-- hash. last_taken_at: the database clock of the latest take that named this capability; the sweep of ended workers
-- deletes a row that no liveness row names and that no take named for a day.
CREATE TABLE horsies_worker_capabilities (
    capability_hash bytea NOT NULL,
    task_names text[] NOT NULL,
    queues text[] NOT NULL,
    classes text[] NOT NULL,
    last_taken_at timestamp with time zone NOT NULL,
    CONSTRAINT horsies_worker_capabilities_pkey PRIMARY KEY (capability_hash),
    CONSTRAINT horsies_worker_capabilities_hash_length CHECK (octet_length(capability_hash) = 32),
    CONSTRAINT horsies_worker_capabilities_classes_known CHECK (
        classes <@ ARRAY['ISOLATED', 'SHARED_ASYNC', 'SHARED_THREAD']::text[]
    ),
    CONSTRAINT horsies_worker_capabilities_no_null_element CHECK (
        array_position(task_names, NULL) IS NULL
        AND array_position(queues, NULL) IS NULL
        AND array_position(classes, NULL) IS NULL
    )
);

ALTER TABLE horsies_worker_liveness
    ADD COLUMN capability_hash bytea,
    ADD COLUMN draining boolean NOT NULL DEFAULT false,
    ADD COLUMN lock_free_seen_at timestamp with time zone;

------------------------------------------------------------------------------------------------------------------------
-- The take, with the capability
------------------------------------------------------------------------------------------------------------------------

DROP FUNCTION horsies_take_worker_liveness(text, integer, bigint, bigint, bigint);

-- horsies_take_worker_liveness: one acquisition of the liveness lock of p_worker_id by this session, with its
-- generation, its release line, its bounds and its capability.
--
-- Guarantee: as migration 1012, with these changes.
-- - Taken: before the liveness row, it writes the capability row of (p_task_names, p_queues, p_classes): each array
--   sorted (C collation) with no repeated element, keyed by its hash (horsies_worker_capabilities), or sets
--   last_taken_at of the existing row. The liveness row then names that hash in capability_hash, and its
--   lock_free_seen_at is cleared. Both commit with the caller's transaction, with the generation: a worker whose take
--   committed is live with its capability, never without it.
-- - A new row starts with draining false; a take of an existing row keeps draining, so a worker that takes its lock
--   again during its stop stays draining.
-- - Held by another session, or refused by the line: nothing is written, as migration 1012.
-- Arguments: as migration 1012, and p_task_names, p_queues, p_classes not NULL with no NULL element; each class is
--   ISOLATED, SHARED_ASYNC or SHARED_THREAD (else 22023). An empty array is a worker that registers no task, claims no
--   queue, or serves no class.
-- Locks: as migration 1012, and the capability row until the transaction ends.
-- It does not commit.
-- Returns: as migration 1012.
-- Python: none (a core addition).
CREATE FUNCTION horsies_take_worker_liveness(
    p_worker_id text,
    p_release_line integer,
    p_regain_bound_ms bigint,
    p_outage_tolerance_ms bigint,
    p_lock_release_bound_ms bigint,
    p_task_names text[],
    p_queues text[],
    p_classes text[]
)
RETURNS TABLE(outcome text, state text, settled_line integer, target_line integer)
    LANGUAGE plpgsql
    AS $$
#variable_conflict use_column
DECLARE
    v_line horsies_release_line;
    v_admission text;
    v_task_names text[];
    v_queues text[];
    v_classes text[];
    v_hash bytea;
BEGIN
    IF p_worker_id IS NULL THEN
        RAISE EXCEPTION 'horsies_take_worker_liveness: the worker id must not be NULL'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF p_release_line IS NULL OR p_release_line < 1 OR p_release_line > 65535 THEN
        RAISE EXCEPTION 'horsies_take_worker_liveness: the release line must be 1 to 65535'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF p_regain_bound_ms IS NULL OR p_regain_bound_ms <= 0
        OR p_outage_tolerance_ms IS NULL OR p_outage_tolerance_ms < 0 OR p_outage_tolerance_ms > 3600000
        OR p_lock_release_bound_ms IS NULL OR p_lock_release_bound_ms <= 0 THEN
        RAISE EXCEPTION 'horsies_take_worker_liveness: the bounds must be above 0, the outage tolerance 0 to 3600000 ms'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF p_task_names IS NULL OR p_queues IS NULL OR p_classes IS NULL
        OR array_position(p_task_names, NULL) IS NOT NULL
        OR array_position(p_queues, NULL) IS NOT NULL
        OR array_position(p_classes, NULL) IS NOT NULL THEN
        RAISE EXCEPTION 'horsies_take_worker_liveness: the task names, queues and classes are required, with no NULL element'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF NOT (p_classes <@ ARRAY['ISOLATED', 'SHARED_ASYNC', 'SHARED_THREAD']::text[]) THEN
        RAISE EXCEPTION 'horsies_take_worker_liveness: a class must be ISOLATED, SHARED_ASYNC or SHARED_THREAD'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    v_admission := horsies_release_line_fence(p_release_line);
    SELECT r.* INTO v_line FROM horsies_release_line r WHERE r.only_row;
    IF NOT FOUND THEN
        RETURN QUERY SELECT 'LINE_NOT_YET_ADVANCED'::text, NULL::text, NULL::integer, NULL::integer;
        RETURN;
    END IF;
    IF v_admission <> 'ADMITTED' OR v_line.state <> 'SETTLED' OR p_release_line <> v_line.settled_line THEN
        RETURN QUERY SELECT
            CASE
                WHEN v_admission = 'LINE_ADVANCED' THEN 'LINE_SUPERSEDED'
                WHEN v_admission = 'LINE_NOT_YET_ADVANCED' THEN 'LINE_NOT_YET_ADVANCED'
                WHEN p_release_line <= v_line.settled_line THEN 'LINE_SUPERSEDED'
                ELSE 'LINE_NOT_YET_ADVANCED'
            END,
            v_line.state,
            v_line.settled_line,
            v_line.target_line;
        RETURN;
    END IF;
    IF NOT pg_try_advisory_lock(horsies_worker_liveness_key(p_worker_id)) THEN
        RETURN QUERY SELECT 'HELD_ELSEWHERE'::text, v_line.state, v_line.settled_line, v_line.target_line;
        RETURN;
    END IF;
    v_task_names := ARRAY(SELECT DISTINCT n.v COLLATE "C" FROM unnest(p_task_names) AS n(v) ORDER BY 1);
    v_queues := ARRAY(SELECT DISTINCT q.v COLLATE "C" FROM unnest(p_queues) AS q(v) ORDER BY 1);
    v_classes := ARRAY(SELECT DISTINCT c.v COLLATE "C" FROM unnest(p_classes) AS c(v) ORDER BY 1);
    v_hash := sha256(convert_to(jsonb_build_array(v_task_names, v_queues, v_classes)::text, 'UTF8'));
    INSERT INTO horsies_worker_capabilities (capability_hash, task_names, queues, classes, last_taken_at)
    VALUES (v_hash, v_task_names, v_queues, v_classes, clock_timestamp())
    ON CONFLICT (capability_hash) DO UPDATE SET last_taken_at = EXCLUDED.last_taken_at;
    INSERT INTO horsies_worker_liveness (
        worker_id, generation, release_line, regain_bound_ms, outage_tolerance_ms, lock_release_bound_ms,
        capability_hash, lock_free_seen_at
    )
    VALUES (
        p_worker_id,
        nextval('horsies_worker_liveness_generation'),
        p_release_line,
        p_regain_bound_ms,
        p_outage_tolerance_ms,
        p_lock_release_bound_ms,
        v_hash,
        NULL
    )
    ON CONFLICT (worker_id) DO UPDATE SET
        generation = EXCLUDED.generation,
        release_line = EXCLUDED.release_line,
        regain_bound_ms = EXCLUDED.regain_bound_ms,
        outage_tolerance_ms = EXCLUDED.outage_tolerance_ms,
        lock_release_bound_ms = EXCLUDED.lock_release_bound_ms,
        capability_hash = EXCLUDED.capability_hash,
        lock_free_seen_at = NULL;
    RETURN QUERY SELECT 'TAKEN'::text, v_line.state, v_line.settled_line, v_line.target_line;
END
$$;

------------------------------------------------------------------------------------------------------------------------
-- The drain flag
------------------------------------------------------------------------------------------------------------------------

-- horsies_mark_worker_draining: record that the stop of p_worker_id began.
--
-- Guarantee:
-- - The liveness row of p_worker_id exists: sets draining to true; answers DRAINING. A draining worker claims no new
--   row, so horsies_release_unregistered_claims does not count it as able to run a row.
-- - No row (the worker never took its lock, or the sweep of ended workers deleted the row during a lost session):
--   writes nothing; answers NO_LIVENESS_ROW. A take after that writes a new row with draining false.
-- - draining never goes back to false for a worker id: each process start has a new worker id.
-- Arguments: p_worker_id not NULL (else 22023).
-- Locks: the liveness row of p_worker_id, until the transaction ends. It does not commit.
-- Returns DRAINING or NO_LIVENESS_ROW.
-- Python: none (a core addition).
CREATE FUNCTION horsies_mark_worker_draining(p_worker_id text) RETURNS text
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF p_worker_id IS NULL THEN
        RAISE EXCEPTION 'horsies_mark_worker_draining: the worker id must not be NULL'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    UPDATE horsies_worker_liveness r
    SET draining = true
    WHERE r.worker_id = p_worker_id;
    IF NOT FOUND THEN
        RETURN 'NO_LIVENESS_ROW';
    END IF;
    RETURN 'DRAINING';
END
$$;

------------------------------------------------------------------------------------------------------------------------
-- The return of unregistered claims
------------------------------------------------------------------------------------------------------------------------

-- horsies_release_unregistered_claims: the claims of task names that the caller does not register. Each goes back to
-- the queue while a worker that can run it lives, or stays with the caller, which then dispatches it.
--
-- A worker can run a row when its liveness row is not draining, names a capability (capability_hash) whose
-- task_names hold the row's task_name, whose queues hold its queue_name and whose classes hold its execution, and:
-- - its liveness lock is held (one read of pg_locks for the whole statement, as horsies_unheld_worker_owners); or
-- - its lock is free, its regain bound is recorded, and no return found it free at this generation more than that
--   bound ago (the grace of a brief lock loss: the worker takes its lock again within its regain bound, or it fails
--   closed). A return that relies on such a worker writes lock_free_seen_at = clock_timestamp() on its row, once per
--   generation; the sweep of ended workers keeps a row so marked until its regain bound passed.
--
-- Guarantee:
-- - A row that is CLAIMED by p_worker_id at its given claim generation, and that a worker can run, goes back to
--   PENDING with every claim and run field cleared, as horsies_release_claims (SAME_CLASS) clears them, and with
--   next_retry_at = clock_timestamp() + its reclaim delay: no claim takes it before then (horsies_claim_candidates).
--   enqueued_at, execution, retry_count, attempt_claims and first_claimed_at are kept: no attempt is charged and the
--   row keeps its place in the queue order. No attempt row is written and no wake is sent (RELEASED).
-- - Such a row that no worker can run is not touched: the caller keeps its claim (NO_CAPABLE_WORKER).
-- - Any other row, a re-claimed row included, is not touched (NOT_HELD).
-- - The caller is assumed not to register any of the rows' task names; this function does not read the caller's own
--   capability, so a caller that registers a name may be counted for it.
-- Arguments: every argument is required; the arrays have one element per row, at most 1000, with no NULL element and
--   no repeated id; each delay is finite and >= 0 (else 22023).
-- Locks: the rows, read by id in task id order (FOR NO KEY UPDATE), as horsies_release_claims; then the liveness rows
--   that it marks, in worker id order (FOR NO KEY UPDATE), until the transaction ends. Nothing moves, so no advisory
--   lock. It does not commit.
-- Returns one row per input row: its 1-based position, its id, RELEASED, NO_CAPABLE_WORKER or NOT_HELD.
-- Python: none (a core addition).
CREATE FUNCTION horsies_release_unregistered_claims(
    p_task_ids uuid[],
    p_claimed_ats timestamp with time zone[],
    p_worker_id text,
    p_reclaim_delays_s double precision[]
) RETURNS TABLE(ordinality bigint, task_id uuid, outcome text)
    LANGUAGE plpgsql
    AS $$
#variable_conflict use_column
DECLARE
    v_now timestamptz;
    v_released uuid[];
    v_kept uuid[];
    v_mark_workers text[];
    v_mark_generations bigint[];
BEGIN
    IF num_nulls(p_task_ids, p_claimed_ats, p_worker_id, p_reclaim_delays_s) <> 0 THEN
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

    v_now := clock_timestamp();
    WITH target AS MATERIALIZED (
        SELECT t.id,
               t.task_name::text AS task_name,
               t.queue_name::text AS queue_name,
               t.execution::text AS execution,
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
        -- A bigint advisory key is (classid << 32) | objid, with objsubid 1.
        SELECT (l.classid::bigint << 32) | l.objid::bigint AS lock_key
        FROM pg_locks l
        WHERE l.locktype = 'advisory'
          AND l.objsubid = 1
          AND l.granted
          AND l.database = (SELECT d.oid FROM pg_database d WHERE d.datname = current_database())
    ),
    able AS MATERIALIZED (
        SELECT r.worker_id,
               r.generation,
               c.task_names,
               c.queues,
               c.classes,
               EXISTS (
                   SELECT 1 FROM held_locks h WHERE h.lock_key = horsies_worker_liveness_key(r.worker_id)
               ) AS lock_held,
               r.lock_free_seen_at,
               r.regain_bound_ms
        FROM horsies_worker_liveness r
        JOIN horsies_worker_capabilities c ON c.capability_hash = r.capability_hash
        WHERE NOT r.draining
    ),
    live AS MATERIALIZED (
        SELECT a.* FROM able a WHERE a.lock_held
    ),
    in_grace AS MATERIALIZED (
        SELECT a.*
        FROM able a
        WHERE NOT a.lock_held
          AND a.regain_bound_ms IS NOT NULL
          AND (
              a.lock_free_seen_at IS NULL
              OR v_now - a.lock_free_seen_at < a.regain_bound_ms * interval '1 millisecond'
          )
    ),
    decided AS MATERIALIZED (
        SELECT g.id,
               g.held,
               EXISTS (
                   SELECT 1 FROM live k
                   WHERE g.task_name = ANY (k.task_names)
                     AND g.queue_name = ANY (k.queues)
                     AND g.execution = ANY (k.classes)
               ) AS by_live,
               EXISTS (
                   SELECT 1 FROM in_grace k
                   WHERE g.task_name = ANY (k.task_names)
                     AND g.queue_name = ANY (k.queues)
                     AND g.execution = ANY (k.classes)
               ) AS by_grace,
               g.task_name,
               g.queue_name,
               g.execution
        FROM target g
    ),
    marks AS (
        SELECT DISTINCT k.worker_id, k.generation
        FROM decided d
        JOIN in_grace k
          ON d.task_name = ANY (k.task_names)
         AND d.queue_name = ANY (k.queues)
         AND d.execution = ANY (k.classes)
        WHERE d.held
          AND NOT d.by_live
          AND k.lock_free_seen_at IS NULL
    )
    SELECT
        (SELECT COALESCE(array_agg(d.id), ARRAY[]::uuid[]) FROM decided d WHERE d.held AND (d.by_live OR d.by_grace)),
        (SELECT COALESCE(array_agg(d.id), ARRAY[]::uuid[]) FROM decided d
         WHERE d.held AND NOT d.by_live AND NOT d.by_grace),
        (SELECT COALESCE(array_agg(m.worker_id ORDER BY m.worker_id COLLATE "C"), ARRAY[]::text[]) FROM marks m),
        (SELECT COALESCE(array_agg(m.generation ORDER BY m.worker_id COLLATE "C"), ARRAY[]::bigint[]) FROM marks m)
    INTO v_released, v_kept, v_mark_workers, v_mark_generations;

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
        updated_at = NOW()
    FROM unnest(p_task_ids, p_reclaim_delays_s) AS r(id, delay_s)
    WHERE t.id = r.id
      AND t.id = ANY (v_released);

    RETURN QUERY
    SELECT u.position, u.id,
           CASE
               WHEN u.id = ANY (v_released) THEN 'RELEASED'
               WHEN u.id = ANY (v_kept) THEN 'NO_CAPABLE_WORKER'
               ELSE 'NOT_HELD'
           END::text
    FROM unnest(p_task_ids) WITH ORDINALITY AS u(id, position)
    ORDER BY u.position;
END
$$;

------------------------------------------------------------------------------------------------------------------------
-- The sweep of ended workers
------------------------------------------------------------------------------------------------------------------------

-- horsies_forget_ended_worker_liveness: delete the liveness rows of ended workers, and the capabilities that no worker
-- names.
--
-- Guarantee: as the baseline, with these changes.
-- - A row whose lock_free_seen_at is set and less than its regain bound ago is kept: a return of an unregistered claim
--   counts that worker in the grace of a brief lock loss (horsies_release_unregistered_claims). A row whose
--   lock_free_seen_at changed after the snapshot of this statement is kept too: the delete checks it again on the row
--   version that it locks.
-- - Then it deletes at most p_batch_size rows of horsies_worker_capabilities that no liveness row names and whose
--   last_taken_at is more than one day ago. A take of such a capability sets last_taken_at on the row version that
--   the delete checks again, so a capability that a take names is never deleted.
-- Arguments: p_batch_size 1..10000 (else 22023).
-- Locks: the rows it deletes, until the transaction ends. It waits for a concurrent write of such a row.
-- Returns the number of deleted liveness rows. It does not commit.
-- Python: none (a core addition).
CREATE OR REPLACE FUNCTION horsies_forget_ended_worker_liveness(p_batch_size integer) RETURNS integer
    LANGUAGE plpgsql
    AS $$
DECLARE
    v_deleted integer;
BEGIN
    IF p_batch_size IS NULL OR p_batch_size < 1 OR p_batch_size > 10000 THEN
        RAISE EXCEPTION 'horsies_forget_ended_worker_liveness: the batch size must be 1 to 10000'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    WITH held AS MATERIALIZED (
        -- A bigint advisory key is (classid << 32) | objid, with objsubid 1.
        SELECT (l.classid::bigint << 32) | l.objid::bigint AS lock_key
        FROM pg_locks l
        WHERE l.locktype = 'advisory'
          AND l.objsubid = 1
          AND l.granted
          AND l.database = (SELECT d.oid FROM pg_database d WHERE d.datname = current_database())
    ),
    owners AS MATERIALIZED (
        SELECT DISTINCT t.claimed_by_worker_id::text AS owner_id
        FROM horsies_tasks t
        WHERE t.status IN ('CLAIMED', 'RUNNING')
          AND t.claimed_by_worker_id IS NOT NULL
    ),
    ended AS (
        SELECT r.worker_id, r.generation, r.lock_free_seen_at
        FROM horsies_worker_liveness r
        WHERE NOT EXISTS (SELECT 1 FROM owners o WHERE o.owner_id = r.worker_id)
          AND NOT EXISTS (
              SELECT 1 FROM held h WHERE h.lock_key = horsies_worker_liveness_key(r.worker_id)
          )
          AND NOT (
              r.lock_free_seen_at IS NOT NULL
              AND r.regain_bound_ms IS NOT NULL
              AND clock_timestamp() - r.lock_free_seen_at < r.regain_bound_ms * interval '1 millisecond'
          )
        ORDER BY r.worker_id COLLATE "C"
        LIMIT p_batch_size
    )
    DELETE FROM horsies_worker_liveness r
    USING ended e
    WHERE r.worker_id = e.worker_id
      AND r.generation = e.generation
      AND r.lock_free_seen_at IS NOT DISTINCT FROM e.lock_free_seen_at;
    GET DIAGNOSTICS v_deleted = ROW_COUNT;

    DELETE FROM horsies_worker_capabilities c
    WHERE c.capability_hash IN (
        SELECT u.capability_hash
        FROM horsies_worker_capabilities u
        WHERE u.last_taken_at < clock_timestamp() - interval '1 day'
          AND NOT EXISTS (
              SELECT 1 FROM horsies_worker_liveness r WHERE r.capability_hash = u.capability_hash
          )
        ORDER BY u.capability_hash
        LIMIT p_batch_size
    )
      AND c.last_taken_at < clock_timestamp() - interval '1 day';
    RETURN v_deleted;
END
$$;
