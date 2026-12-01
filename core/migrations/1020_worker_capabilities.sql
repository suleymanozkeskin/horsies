-- horsies schema migration 1020: what each live worker can run, and the return of a claim of a task name that the
-- claiming worker does not register while a worker that can run it lives.
--
-- The install applies this text after the migration before it in the chain (MIGRATION_SOURCES,
-- core/src/broker/migrations.rs), in one READ COMMITTED transaction with its bookkeeping row. A database that applied
-- an older text of migration 1020 is refused by the checksum.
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
--   - lock_free_seen_at (nullable): the first time a return of an unregistered claim, or a sweep of ended workers,
--     found this worker's liveness lock free at this generation. Each take clears it.
-- - horsies_take_worker_liveness: takes the worker's capability (three text arrays) and writes it with the generation,
--   in the same statement, so a worker is never live without its capability. The five-argument form is dropped.
-- - horsies_mark_worker_draining: new.
-- - horsies_claim, horsies_claim_candidates, horsies_claim_plan: take the task names that the claiming worker skips
--   (p_skip_task_names); no row of those names is planned or taken. The old forms are dropped.
-- - horsies_release_unregistered_claims: new. Returns the claims of task names that the caller does not register to
--   the queue, with a reclaim delay, while a live, not draining worker can run them; else answers NO_CAPABLE_WORKER and
--   leaves the claim.
-- - horsies_forget_ended_worker_liveness: marks the free lock of an ended worker at its first observation and deletes
--   the row only after the worker's regain bound passed from that mark; deletes capability rows that no liveness row
--   names. The argument list is unchanged.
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
-- - Taken: the liveness row names the hash of (p_task_names, p_queues, p_classes) in capability_hash, each array
--   sorted (C collation) with no repeated element, and its lock_free_seen_at is cleared. Then it writes the capability
--   row of that hash (horsies_worker_capabilities), or sets last_taken_at of the existing row. Both commit with the
--   caller's transaction, with the generation: a worker whose take committed is live with its capability, never
--   without it.
-- - A new row starts with draining false; a take of an existing row keeps draining, so a worker that takes its lock
--   again during its stop stays draining.
-- - Held by another session, or refused by the line: nothing is written, as migration 1012.
-- Arguments: as migration 1012, and p_task_names, p_queues, p_classes not NULL with no NULL element, at most 100000
--   task names, 100000 queues and 3 classes; each class is ISOLATED, SHARED_ASYNC or SHARED_THREAD (else 22023). An
--   empty array is a worker that registers no task, claims no queue, or serves no class.
-- Locks: as migration 1012: the liveness row, then the capability row, until the transaction ends.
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
    IF cardinality(p_task_names) > 100000 OR cardinality(p_queues) > 100000 OR cardinality(p_classes) > 3 THEN
        RAISE EXCEPTION 'horsies_take_worker_liveness: at most 100000 task names, 100000 queues and 3 classes'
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
    -- The liveness row first, then the capability row: the order of the sweep of ended workers, which deletes
    -- liveness rows before capability rows. There is no foreign key between the two.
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
    INSERT INTO horsies_worker_capabilities (capability_hash, task_names, queues, classes, last_taken_at)
    VALUES (v_hash, v_task_names, v_queues, v_classes, clock_timestamp())
    ON CONFLICT (capability_hash) DO UPDATE SET last_taken_at = EXCLUDED.last_taken_at;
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
-- The claim, with the task names that the worker skips
------------------------------------------------------------------------------------------------------------------------

-- A worker that returned a row of a task name to the queue because another worker can run it skips that name in its
-- next claims for a bounded span. The claim takes the skipped names (p_skip_task_names); the plan and the take leave
-- out the rows of those names. The three functions are dropped and created again with the new argument.

DROP FUNCTION horsies_claim(text, jsonb, jsonb, jsonb, boolean, jsonb, jsonb, integer, integer, integer, integer, bigint, jsonb);
DROP FUNCTION horsies_claim_candidates(integer, jsonb, jsonb, jsonb, jsonb, jsonb, jsonb, integer, text, bigint);
DROP FUNCTION horsies_claim_plan(integer, jsonb, jsonb, jsonb, jsonb, jsonb, jsonb, integer);

-- horsies_claim_plan: internal to horsies_claim_candidates.
--
-- Guarantee: as the baseline (the plan of the stream heads of a claim pass), with one change: a row whose task_name is
-- in p_skip_task_names is not a head of its stream, in both arms (due PENDING rows and CLAIMED rows whose lease
-- expired). So the plan counts only rows that the take can take, and a pass that skips names does not end SHORT for
-- the rows of those names.
-- Arguments: as the baseline, and p_skip_task_names (horsies_claim checks it).
-- Locks: none.
-- Returns one row per planned (queue, class, arm) stream with its take.
-- Python: none (a core change).
CREATE FUNCTION horsies_claim_plan(p_total integer, p_available jsonb, p_routes jsonb, p_queues jsonb, p_queue_priority jsonb, p_queue_max_concurrency jsonb, p_queue_counts jsonb, p_max_claim_batch integer, p_skip_task_names text[]) RETURNS TABLE(queue_name text, row_class text, arm text, take integer)
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
    SET jit TO 'off'
    AS $$
#variable_conflict use_column
DECLARE
    -- Room left in each queue (by position in p_queues), in each budget
    -- (by position in v_budgets), and in the pass.
    v_queue_room int[];
    v_budgets text[];
    v_budget_room int[];
    v_total_room int := p_total;
    v_picked_queue text[] := ARRAY[]::text[];
    v_picked_class text[] := ARRAY[]::text[];
    v_picked_arm text[] := ARRAY[]::text[];
    v_row record;
BEGIN
    SELECT array_agg(LEAST(
               p_total,
               CASE WHEN p_queue_max_concurrency ? q.name THEN
                   GREATEST(0, (p_queue_max_concurrency ->> q.name)::int
                       - COALESCE((p_queue_counts ->> q.name)::int, 0))
                   ELSE p_total END,
               CASE WHEN p_max_claim_batch > 0 THEN p_max_claim_batch
                   ELSE p_total END
           ) ORDER BY q.slot)
    INTO v_queue_room
    FROM jsonb_array_elements_text(p_queues) WITH ORDINALITY AS q(name, slot);

    SELECT array_agg(b.budget_class ORDER BY b.budget_class),
           array_agg(b.available::int ORDER BY b.budget_class)
    INTO v_budgets, v_budget_room
    FROM jsonb_each_text(p_available) AS b(budget_class, available);

    FOR v_row IN
        SELECT s.queue_slot, s.budget_slot, s.queue_name, s.row_class, c.arm
        FROM (
            SELECT q.slot::int AS queue_slot, q.name AS queue_name,
                   COALESCE((p_queue_priority ->> q.name)::int, 100) AS qprio,
                   r.row_class, b.budget_slot,
                   LEAST(v_queue_room[q.slot::int],
                         v_budget_room[b.budget_slot]) AS head
            FROM jsonb_array_elements_text(p_queues) WITH ORDINALITY AS q(name, slot)
            CROSS JOIN jsonb_each_text(p_routes) AS r(row_class, budget_class)
            CROSS JOIN LATERAL (
                SELECT array_position(v_budgets, r.budget_class) AS budget_slot
            ) b
            WHERE LEAST(v_queue_room[q.slot::int],
                        v_budget_room[b.budget_slot]) > 0
        ) s
        CROSS JOIN LATERAL (
            SELECT m.arm, m.priority, m.enqueued_at, m.id
            FROM (
                (SELECT 'PENDING'::text AS arm, t.priority, t.enqueued_at, t.id
                 FROM horsies_tasks t
                 WHERE t.queue_name = s.queue_name
                   AND t.execution = s.row_class
                   AND t.status = 'PENDING'
                   AND t.enqueued_at <= now()
                   AND (t.next_retry_at IS NULL OR t.next_retry_at <= now())
                   AND (t.good_until IS NULL OR t.good_until > now())
                   AND NOT (t.task_name = ANY (p_skip_task_names))
                 ORDER BY t.priority ASC, t.enqueued_at ASC, t.id ASC
                 LIMIT s.head)
                UNION ALL
                (SELECT 'EXPIRED'::text AS arm, t.priority, t.enqueued_at, t.id
                 FROM horsies_tasks t
                 WHERE t.queue_name = s.queue_name
                   AND t.execution = s.row_class
                   AND t.status = 'CLAIMED'
                   AND t.claim_expires_at IS NOT NULL
                   AND t.claim_expires_at < now()
                   AND t.enqueued_at <= now()
                   AND (t.next_retry_at IS NULL OR t.next_retry_at <= now())
                   AND (t.good_until IS NULL OR t.good_until > now())
                   AND NOT (t.task_name = ANY (p_skip_task_names))
                 ORDER BY t.priority ASC, t.enqueued_at ASC, t.id ASC
                 LIMIT s.head)
            ) m
            ORDER BY m.priority ASC, m.enqueued_at ASC, m.id ASC
            LIMIT s.head
        ) c
        ORDER BY s.qprio ASC, c.priority ASC, c.enqueued_at ASC, c.id ASC
    LOOP
        EXIT WHEN v_total_room = 0;
        CONTINUE WHEN v_queue_room[v_row.queue_slot] = 0
            OR v_budget_room[v_row.budget_slot] = 0;
        v_queue_room[v_row.queue_slot] := v_queue_room[v_row.queue_slot] - 1;
        v_budget_room[v_row.budget_slot] := v_budget_room[v_row.budget_slot] - 1;
        v_total_room := v_total_room - 1;
        v_picked_queue := v_picked_queue || v_row.queue_name;
        v_picked_class := v_picked_class || v_row.row_class;
        v_picked_arm := v_picked_arm || v_row.arm;
    END LOOP;

    RETURN QUERY
    SELECT p.queue_name, p.row_class, p.arm, count(*)::int
    FROM unnest(v_picked_queue, v_picked_class, v_picked_arm)
        AS p(queue_name, row_class, arm)
    GROUP BY p.queue_name, p.row_class, p.arm;
END;
$$;

-- horsies_claim_candidates: internal to horsies_claim.
--
-- Guarantee: as migration 1001, with one change: the take of each planned stream leaves out the rows whose task_name is
-- in p_skip_task_names, in both arms, as the plan (horsies_claim_plan) does.
-- Arguments: as migration 1001, and p_skip_task_names (horsies_claim checks it).
-- Locks: the row locks of the taken rows only.
-- Returns the CLAIMED rows in claim order and one SHORT row when fewer rows were taken than planned.
-- Python: none (a core change).
CREATE FUNCTION horsies_claim_candidates(
    p_total integer,
    p_available jsonb,
    p_routes jsonb,
    p_queues jsonb,
    p_queue_priority jsonb,
    p_queue_max_concurrency jsonb,
    p_queue_counts jsonb,
    p_max_claim_batch integer,
    p_worker_id text,
    p_lease_ms bigint,
    p_skip_task_names text[]
) RETURNS TABLE(
    row_kind text,
    id uuid,
    task_name text,
    queue_name text,
    input text,
    task_options text,
    execution text,
    is_workflow_task boolean,
    claimed_at timestamp with time zone,
    retry_count integer,
    max_retries integer,
    priority integer,
    enqueued_at timestamp with time zone,
    trace_carrier text,
    trace_id bytea,
    short_by integer
)
    LANGUAGE plpgsql
    SET plan_cache_mode TO 'force_generic_plan'
    SET jit TO 'off'
    AS $$
#variable_conflict use_column
DECLARE
    v_queue text[];
    v_class text[];
    v_arm text[];
    v_take int[];
    v_planned int;
    v_taken int;
BEGIN
    SELECT COALESCE(array_agg(p.queue_name), ARRAY[]::text[]),
           COALESCE(array_agg(p.row_class), ARRAY[]::text[]),
           COALESCE(array_agg(p.arm), ARRAY[]::text[]),
           COALESCE(array_agg(p.take), ARRAY[]::int[]),
           COALESCE(sum(p.take), 0)::int
    INTO v_queue, v_class, v_arm, v_take, v_planned
    FROM horsies_claim_plan(
        p_total, p_available, p_routes, p_queues, p_queue_priority,
        p_queue_max_concurrency, p_queue_counts, p_max_claim_batch, p_skip_task_names
    ) AS p;
    IF v_planned = 0 THEN
        RETURN;
    END IF;

    RETURN QUERY
    WITH planned AS (
        SELECT p.queue_name, p.row_class, p.arm, p.take
        FROM unnest(v_queue, v_class, v_arm, v_take) AS p(queue_name, row_class, arm, take)
    ),
    -- FOR UPDATE is not allowed on UNION operands, so each arm locks in its own CTE.
    locked_pending AS (
        SELECT l.id
        FROM planned p
        CROSS JOIN LATERAL (
            SELECT t.id
            FROM horsies_tasks t
            WHERE t.queue_name = p.queue_name
              AND t.execution = p.row_class
              AND t.status = 'PENDING'
              AND t.enqueued_at <= now()
              AND (t.next_retry_at IS NULL OR t.next_retry_at <= now())
              AND (t.good_until IS NULL OR t.good_until > now())
              AND NOT (t.task_name = ANY (p_skip_task_names))
            ORDER BY t.priority ASC, t.enqueued_at ASC, t.id ASC
            FOR UPDATE SKIP LOCKED
            LIMIT p.take
        ) l
        WHERE p.arm = 'PENDING'
    ),
    locked_expired AS (
        SELECT l.id
        FROM planned p
        CROSS JOIN LATERAL (
            SELECT t.id
            FROM horsies_tasks t
            WHERE t.queue_name = p.queue_name
              AND t.execution = p.row_class
              AND t.status = 'CLAIMED'
              AND t.claim_expires_at < now()
              AND t.enqueued_at <= now()
              AND (t.next_retry_at IS NULL OR t.next_retry_at <= now())
              AND (t.good_until IS NULL OR t.good_until > now())
              AND NOT (t.task_name = ANY (p_skip_task_names))
            ORDER BY t.priority ASC, t.enqueued_at ASC, t.id ASC
            FOR UPDATE SKIP LOCKED
            LIMIT p.take
        ) l
        WHERE p.arm = 'EXPIRED'
    ),
    -- Targets are looked up by id; the selected batch never drives a scan of the live table.
    updated AS (
        UPDATE horsies_tasks t
        SET status = 'CLAIMED',
            claimed_at = now(),
            claimed_by_worker_id = p_worker_id,
            claim_expires_at = now() + p_lease_ms * INTERVAL '1 millisecond',
            finalizing_at = NULL,
            finalizing_by_worker_id = NULL,
            -- NULL + 1 stays NULL: a count that began before migration 1001 stays not counted.
            attempt_claims = t.attempt_claims + 1,
            first_claimed_at = CASE WHEN t.attempt_claims = 0 THEN now() ELSE t.first_claimed_at END,
            updated_at = now()
        WHERE t.id = ANY(ARRAY(
            SELECT locked_pending.id FROM locked_pending
            UNION ALL
            SELECT locked_expired.id FROM locked_expired
        ))
        RETURNING t.id, t.task_name, t.queue_name, t.input, t.task_options, t.execution,
                  t.is_workflow_task, t.claimed_at, t.retry_count, t.max_retries, t.priority, t.enqueued_at,
                  t.trace_carrier, t.trace_id
    )
    SELECT 'CLAIMED'::text, u.id, u.task_name::text, u.queue_name::text, u.input, u.task_options,
           u.execution, u.is_workflow_task, u.claimed_at, u.retry_count, u.max_retries, u.priority, u.enqueued_at,
           u.trace_carrier, u.trace_id, NULL::integer
    FROM updated u
    ORDER BY COALESCE((p_queue_priority ->> u.queue_name)::int, 100) ASC,
             u.priority ASC, u.enqueued_at ASC, u.id ASC;

    GET DIAGNOSTICS v_taken = ROW_COUNT;
    IF v_taken < v_planned THEN
        RETURN QUERY
        SELECT 'SHORT'::text, NULL::uuid, NULL::text, NULL::text, NULL::text, NULL::text, NULL::text,
               NULL::boolean, NULL::timestamptz, NULL::integer, NULL::integer, NULL::integer, NULL::timestamptz,
               NULL::text, NULL::bytea, v_planned - v_taken;
    END IF;
END;
$$;

-- horsies_claim: one claim pass of one worker.
--
-- Guarantee: as the baseline, with one change: no row whose task_name is in p_skip_task_names is taken, from either
-- arm (horsies_claim_plan, horsies_claim_candidates). Such a row stays as it is for the claims of other workers.
-- Arguments: as the baseline, and p_skip_task_names: not NULL, at most 256 names, no NULL element (else 22023). An
--   empty array skips nothing.
-- Locks: as the baseline.
-- Returns: as the baseline.
-- Python: none (a core change).
CREATE FUNCTION horsies_claim(
    p_worker_id text,
    p_queues jsonb,
    p_queue_priority jsonb,
    p_queue_max_concurrency jsonb,
    p_hard_cap_mode boolean,
    p_budgets jsonb,
    p_routes jsonb,
    p_prefetch_buffer integer,
    p_max_claim_per_worker integer,
    p_max_claim_batch integer,
    p_cluster_wide_cap integer,
    p_lease_ms bigint,
    p_lock_keys jsonb,
    p_skip_task_names text[]
) RETURNS TABLE(
    row_kind text,
    id uuid,
    task_name text,
    queue_name text,
    input text,
    task_options text,
    execution text,
    is_workflow_task boolean,
    claimed_at timestamp with time zone,
    retry_count integer,
    max_retries integer,
    priority integer,
    enqueued_at timestamp with time zone,
    trace_carrier text,
    trace_id bytea,
    short_by integer
)
    LANGUAGE plpgsql
    SET jit TO 'off'
    AS $$
#variable_conflict use_column
DECLARE
    v_key bigint;
    v_capped text[];
    v_my_claimed int;
    v_my_in_flight int;
    v_global_in_flight int;
    v_queue_counts jsonb;
    v_budget_counts jsonb;
    v_capacity int;
    v_extra int;
    v_max_claimed int;
    v_local_available int;
    v_global_remaining int;
    v_total int;
    v_available jsonb;
BEGIN
    -- 0. A claim always carries a lease: the status CHECK requires one on every CLAIMED row, and a claim with no
    --    lease would never return to the queue.
    IF p_lease_ms IS NULL OR p_lease_ms <= 0 THEN
        RAISE EXCEPTION 'horsies_claim: the lease must be greater than 0 ms'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    -- The skipped task names: the names that the worker learned another worker runs, bounded per pass.
    IF p_skip_task_names IS NULL OR array_position(p_skip_task_names, NULL) IS NOT NULL
        OR cardinality(p_skip_task_names) > 256 THEN
        RAISE EXCEPTION 'horsies_claim: p_skip_task_names is required, with at most 256 names and no NULL element'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    -- The worker builds both maps from one claim plan, so a route to a budget that p_budgets does not hold is a
    -- defect of the caller.
    IF EXISTS (
        SELECT 1
        FROM jsonb_each_text(p_routes) AS r(row_class, budget_class)
        WHERE NOT (p_budgets ? r.budget_class)
    ) THEN
        RAISE EXCEPTION
            'horsies_claim: p_routes names a budget class that p_budgets does not hold'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;

    -- 1. The advisory cap locks, in ascending key order.
    FOR v_key IN
        SELECT elem::bigint AS k
        FROM jsonb_array_elements_text(p_lock_keys) AS elem
        ORDER BY 1
    LOOP
        PERFORM pg_advisory_xact_lock(v_key);
    END LOOP;

    SELECT COALESCE(array_agg(key), ARRAY[]::text[])
    INTO v_capped
    FROM jsonb_object_keys(p_queue_max_concurrency) AS key;

    -- 2. Counts under the cap locks. Per queue: hard mode counts RUNNING and CLAIMED, soft mode RUNNING. Per budget:
    --    this worker's in-flight rows, by the budget that their class routes to.
    SELECT c.my_claimed, c.my_in_flight, c.global_in_flight, c.queue_counts, c.budget_counts
    INTO v_my_claimed, v_my_in_flight, v_global_in_flight, v_queue_counts, v_budget_counts
    FROM horsies_claim_in_flight(p_worker_id, v_capped, p_hard_cap_mode, p_routes) AS c;

    -- 3. Budget math. The capacity of the worker is the sum over budgets.
    SELECT COALESCE(SUM(b.capacity::int), 0)
    INTO v_capacity
    FROM jsonb_each_text(p_budgets) AS b(budget_class, capacity);
    v_extra := CASE WHEN p_hard_cap_mode THEN 0 ELSE p_prefetch_buffer END;
    v_max_claimed := CASE
        WHEN p_max_claim_per_worker > 0 THEN p_max_claim_per_worker
        WHEN p_prefetch_buffer > 0 THEN v_capacity + p_prefetch_buffer
        ELSE v_capacity END;
    IF v_my_claimed >= v_max_claimed THEN
        RETURN;
    END IF;

    -- A worker with no capacity in service gets no prefetch.
    v_local_available := CASE
        WHEN v_capacity = 0 THEN 0
        ELSE GREATEST(0, v_capacity + v_extra - v_my_in_flight) END;

    IF p_cluster_wide_cap IS NOT NULL THEN
        v_global_remaining := GREATEST(0, p_cluster_wide_cap - v_global_in_flight);
    ELSE
        v_global_remaining := 2147483647;
    END IF;

    v_total := LEAST(v_local_available, v_max_claimed - v_my_claimed, v_global_remaining);
    IF v_total <= 0 THEN
        RETURN;
    END IF;

    -- A budget with no capacity in service gets no prefetch.
    SELECT COALESCE(jsonb_object_agg(
               b.budget_class,
               CASE WHEN b.capacity::int = 0 THEN 0
                   ELSE GREATEST(0, b.capacity::int + v_extra
                       - COALESCE((v_budget_counts ->> b.budget_class)::int, 0))
                   END
           ), '{}'::jsonb)
    INTO v_available
    FROM jsonb_each_text(p_budgets) AS b(budget_class, capacity);

    -- 4. Candidate selection runs in horsies_claim_candidates, which reuses one generic plan; the accounting above
    --    keeps parameter-specific plans. Everything stays in this transaction.
    RETURN QUERY
    SELECT * FROM horsies_claim_candidates(
        v_total, v_available, p_routes, p_queues, p_queue_priority,
        p_queue_max_concurrency, v_queue_counts, p_max_claim_batch,
        p_worker_id, p_lease_ms, p_skip_task_names
    );
END;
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
--   closed). The grace starts at the first observation of the free lock: a return that relies on such a worker, or a
--   sweep of ended workers, writes lock_free_seen_at = clock_timestamp() on its row, once per generation; the sweep
--   deletes the row only after its regain bound passed from that mark.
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
-- Cost: the lock read is one hash join of the liveness rows on pg_locks. The match runs once per distinct capability
--   that a live or graced worker names, not once per worker: rows x capabilities x elements of their arrays.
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
-- - An ended row (its worker owns no CLAIMED or RUNNING row and no session holds its lock) that records a regain
--   bound is first marked: lock_free_seen_at = clock_timestamp(), fenced on its generation, when no return or sweep
--   marked it yet. It is kept. A later sweep deletes it once the mark is at least its regain bound old: the grace of a
--   brief lock loss (horsies_release_unregistered_claims) starts at the first observation of the free lock, and the
--   row keeps its draining flag through that grace. A take since the mark wrote a new generation and cleared the mark,
--   so neither the mark nor the delete touches it.
-- - An ended row with no recorded regain bound (a build before migration 1012) is deleted at once, as before.
-- - A row whose lock_free_seen_at changed after the snapshot of this statement is not deleted: the delete checks it
--   again on the row version that it locks.
-- - Then it deletes at most p_batch_size rows of horsies_worker_capabilities that no liveness row names and whose
--   last_taken_at is more than one day ago. A take of such a capability sets last_taken_at on the row version that
--   the delete checks again, so a capability that a take names is never deleted.
-- - The batch: at most p_batch_size ended rows per call, in worker id order; a row within its grace is not one of them.
-- Arguments: p_batch_size 1..10000 (else 22023).
-- Locks: the liveness rows that it marks or deletes, then the capability rows that it deletes (the order of the take),
--   until the transaction ends. It waits for a concurrent write of such a row.
-- Returns the number of deleted liveness rows. It does not commit.
-- Python: none (a core addition).
CREATE OR REPLACE FUNCTION horsies_forget_ended_worker_liveness(p_batch_size integer) RETURNS integer
    LANGUAGE plpgsql
    AS $$
DECLARE
    v_now timestamptz;
    v_workers text[];
    v_generations bigint[];
    v_marks timestamptz[];
    v_bounds bigint[];
    v_deleted integer;
BEGIN
    IF p_batch_size IS NULL OR p_batch_size < 1 OR p_batch_size > 10000 THEN
        RAISE EXCEPTION 'horsies_forget_ended_worker_liveness: the batch size must be 1 to 10000'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    v_now := clock_timestamp();
    WITH held AS MATERIALIZED (
        -- A bigint advisory key is (classid << 32) | objid, with objsubid 1.
        SELECT DISTINCT (l.classid::bigint << 32) | l.objid::bigint AS lock_key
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
        SELECT r.worker_id, r.generation, r.lock_free_seen_at, r.regain_bound_ms
        FROM horsies_worker_liveness r
        WHERE NOT EXISTS (SELECT 1 FROM owners o WHERE o.owner_id = r.worker_id)
          AND NOT EXISTS (
              SELECT 1 FROM held h WHERE h.lock_key = horsies_worker_liveness_key(r.worker_id)
          )
          AND NOT (
              r.lock_free_seen_at IS NOT NULL
              AND r.regain_bound_ms IS NOT NULL
              AND v_now - r.lock_free_seen_at < r.regain_bound_ms * interval '1 millisecond'
          )
        ORDER BY r.worker_id COLLATE "C"
        LIMIT p_batch_size
    )
    SELECT COALESCE(array_agg(e.worker_id ORDER BY e.worker_id COLLATE "C"), ARRAY[]::text[]),
           COALESCE(array_agg(e.generation ORDER BY e.worker_id COLLATE "C"), ARRAY[]::bigint[]),
           COALESCE(array_agg(e.lock_free_seen_at ORDER BY e.worker_id COLLATE "C"), ARRAY[]::timestamptz[]),
           COALESCE(array_agg(e.regain_bound_ms ORDER BY e.worker_id COLLATE "C"), ARRAY[]::bigint[])
    INTO v_workers, v_generations, v_marks, v_bounds
    FROM ended e;

    -- Step 1: the first observation of a free lock starts the grace; the row stays.
    UPDATE horsies_worker_liveness r
    SET lock_free_seen_at = v_now
    FROM unnest(v_workers, v_generations, v_marks, v_bounds) AS e(worker_id, generation, mark, bound_ms)
    WHERE r.worker_id = e.worker_id
      AND r.generation = e.generation
      AND e.mark IS NULL
      AND e.bound_ms IS NOT NULL
      AND r.lock_free_seen_at IS NULL;

    -- Step 2: a row past its grace, or a row with no recorded bound, is deleted: its mark is still the mark that the
    -- read above found. A row that Step 1 marked holds v_now in place of the NULL mark of the read, so it stays, as
    -- does a row that a return marked after the read.
    DELETE FROM horsies_worker_liveness r
    USING unnest(v_workers, v_generations, v_marks, v_bounds) AS e(worker_id, generation, mark, bound_ms)
    WHERE r.worker_id = e.worker_id
      AND r.generation = e.generation
      AND r.lock_free_seen_at IS NOT DISTINCT FROM e.mark;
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
