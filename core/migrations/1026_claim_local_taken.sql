-- horsies schema migration 1026: the claim counts the children and seats that are taken on the claiming worker, and
-- never takes a task that a child of that worker runs or may still run.
--
-- The install applies this text after the migration before it in the chain (MIGRATION_SOURCES,
-- core/src/broker/migrations.rs), in one READ COMMITTED transaction with its bookkeeping row. A database that applied
-- an older text of migration 1026 is refused by the checksum.
--
-- Before this migration, a budget was taken by the count of the claiming worker's RUNNING and live CLAIMED rows that
-- route to it (horsies_claim_in_flight). Stale recovery or another claim can move a row while the worker's child still
-- runs its body: until the child can no longer run it, its slot or seat takes no new task, but the row no longer counts
-- for the worker. A pass then claimed rows that no free slot or seat could take; they stayed CLAIMED until their lease
-- ended, while another worker had room for them. A pass could also take the next attempt of a task whose recovered
-- attempt still ran on the same worker, and run both there at once.
--
-- Changes:
-- - horsies_claim: takes p_local_taken, the slots or seats of each budget that are taken on the worker, and
--   p_live_task_ids, the tasks that a child of the worker runs or may still run. A budget is taken by the greater of
--   the database count and p_local_taken; no row of a task in p_live_task_ids is planned or taken.
-- - horsies_claim_plan, horsies_claim_candidates: take p_live_task_ids; no row of those ids is planned or taken, from
--   either arm.
-- - The forms of migration 1020 are dropped.
--
-- Rules of the file, as migration 1000: objects in the current schema, no transaction control. The comment above each
-- function is its contract from this migration on.
--
-- Locks: the function replacements lock only catalog rows. The migration writes no row.

DROP FUNCTION horsies_claim(text, jsonb, jsonb, jsonb, boolean, jsonb, jsonb, integer, integer, integer, integer, bigint, jsonb, text[]);
DROP FUNCTION horsies_claim_candidates(integer, jsonb, jsonb, jsonb, jsonb, jsonb, jsonb, integer, text, bigint, text[]);
DROP FUNCTION horsies_claim_plan(integer, jsonb, jsonb, jsonb, jsonb, jsonb, jsonb, integer, text[]);

-- horsies_claim_plan: internal to horsies_claim_candidates.
--
-- Guarantee: as migration 1020, with one change: a row whose id is in p_live_task_ids is not a head of its stream
-- either, in both arms (due PENDING rows and CLAIMED rows whose lease expired). So the plan counts only rows that the
-- take can take, and a pass that leaves out live tasks does not end SHORT for their rows.
-- Cost: the ids are one hashed SubPlan, built once per statement (N ids: hash build O(N), then O(1) per examined row).
-- Arguments: as migration 1020, and p_live_task_ids (horsies_claim checks it).
-- Locks: none.
-- Returns one row per planned (queue, class, arm) stream with its take.
-- Python: none (a core change).
CREATE FUNCTION horsies_claim_plan(p_total integer, p_available jsonb, p_routes jsonb, p_queues jsonb, p_queue_priority jsonb, p_queue_max_concurrency jsonb, p_queue_counts jsonb, p_max_claim_batch integer, p_skip_task_names text[], p_live_task_ids uuid[]) RETURNS TABLE(queue_name text, row_class text, arm text, take integer)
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
                   AND t.id NOT IN (SELECT s.id FROM unnest(p_live_task_ids) AS s(id))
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
                   AND t.id NOT IN (SELECT s.id FROM unnest(p_live_task_ids) AS s(id))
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
-- Guarantee: as migration 1020, with one change: the take of each planned stream also leaves out the rows whose id is
-- in p_live_task_ids, in both arms, as the plan (horsies_claim_plan) does, with the same hashed SubPlan.
-- Arguments: as migration 1020, and p_live_task_ids (horsies_claim checks it).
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
    p_skip_task_names text[],
    p_live_task_ids uuid[]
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
        p_queue_max_concurrency, p_queue_counts, p_max_claim_batch, p_skip_task_names,
        p_live_task_ids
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
              AND t.id NOT IN (SELECT s.id FROM unnest(p_live_task_ids) AS s(id))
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
              AND t.id NOT IN (SELECT s.id FROM unnest(p_live_task_ids) AS s(id))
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
-- Guarantee: as migration 1020, with two changes:
-- - A budget is taken by the greater of the worker's in-flight rows that route to it (horsies_claim_in_flight) and
--   its p_local_taken: the slots or seats of the budget that are taken on the worker (by a run, by a child that may
--   still run an ended run, by a task that waits for a child, by a row held for its queue cap). A run whose row
--   recovery or another claim moved keeps its slot or seat taken until its child can no longer run it, so after such a
--   move the database count is below what is taken. The worker is taken by the greater of its in-flight rows and the
--   sum of p_local_taken. A budget takes at most its capacity + prefetch - its taken count rows, and the pass at most
--   the capacity of the worker + prefetch - the taken count of the worker.
-- - No row whose id is in p_live_task_ids is taken, from either arm (horsies_claim_plan, horsies_claim_candidates): a
--   child of the calling worker runs that task, or may still run it (its stop, or the code it left, has not ended, or
--   its exit is not seen yet). Such a row stays as it is for the claims of other workers.
-- Arguments: as migration 1020, and:
-- - p_local_taken: not NULL, a JSON object {budget class: count}. Each key is a key of p_budgets, each count an integer
--   of 0 to 2147483647 (else 22023). A budget with no key has 0 taken.
-- - p_live_task_ids: not NULL, at most 1287168 ids (the most seats of one worker profile: 1024 isolated children,
--   1024 x 1000 shared async seats and 1024 x 256 shared thread seats), no NULL element (else 22023). An empty array
--   leaves out no row. The plan and the take each hash the ids once (horsies_claim_plan).
-- Locks: as migration 1020.
-- Returns: as migration 1020.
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
    p_skip_task_names text[],
    p_local_taken jsonb,
    p_live_task_ids uuid[]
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
    v_local_taken bigint;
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
    -- The taken slots or seats: one count per budget of the pass. The CASE reads a count as a number only after its
    -- type test.
    IF p_local_taken IS NULL OR jsonb_typeof(p_local_taken) <> 'object' OR EXISTS (
        SELECT 1
        FROM jsonb_each(p_local_taken) AS l(budget_class, taken)
        WHERE NOT (p_budgets ? l.budget_class)
           OR CASE WHEN jsonb_typeof(l.taken) = 'number'
                   THEN (l.taken)::numeric NOT BETWEEN 0 AND 2147483647
                        OR (l.taken)::numeric <> trunc((l.taken)::numeric)
                   ELSE true END
    ) THEN
        RAISE EXCEPTION
            'horsies_claim: p_local_taken is required, one integer count of 0 to 2147483647 per budget of p_budgets'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    -- The live tasks: bounded by the most seats of one worker profile.
    IF p_live_task_ids IS NULL OR array_position(p_live_task_ids, NULL) IS NOT NULL
        OR cardinality(p_live_task_ids) > 1287168 THEN
        RAISE EXCEPTION 'horsies_claim: p_live_task_ids is required, with at most 1287168 ids and no NULL element'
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

    -- 3. Budget math. The capacity of the worker is the sum over budgets; its local taken count the sum of
    --    p_local_taken.
    SELECT COALESCE(SUM(b.capacity::int), 0)
    INTO v_capacity
    FROM jsonb_each_text(p_budgets) AS b(budget_class, capacity);
    SELECT COALESCE(SUM(((l.taken)::numeric)::bigint), 0)
    INTO v_local_taken
    FROM jsonb_each(p_local_taken) AS l(budget_class, taken);
    v_extra := CASE WHEN p_hard_cap_mode THEN 0 ELSE p_prefetch_buffer END;
    v_max_claimed := CASE
        WHEN p_max_claim_per_worker > 0 THEN p_max_claim_per_worker
        WHEN p_prefetch_buffer > 0 THEN v_capacity + p_prefetch_buffer
        ELSE v_capacity END;
    IF v_my_claimed >= v_max_claimed THEN
        RETURN;
    END IF;

    -- A worker with no capacity in service gets no prefetch. The worker is taken by the greater of its rows in flight
    -- and its local taken count: a run whose row moved still takes its slot or seat.
    v_local_available := CASE
        WHEN v_capacity = 0 THEN 0
        ELSE GREATEST(0, v_capacity + v_extra - GREATEST(v_my_in_flight, v_local_taken)) END;

    IF p_cluster_wide_cap IS NOT NULL THEN
        v_global_remaining := GREATEST(0, p_cluster_wide_cap - v_global_in_flight);
    ELSE
        v_global_remaining := 2147483647;
    END IF;

    v_total := LEAST(v_local_available, v_max_claimed - v_my_claimed, v_global_remaining);
    IF v_total <= 0 THEN
        RETURN;
    END IF;

    -- A budget with no capacity in service gets no prefetch. A budget is taken by the greater of its rows in flight and
    -- its p_local_taken.
    SELECT COALESCE(jsonb_object_agg(
               b.budget_class,
               CASE WHEN b.capacity::int = 0 THEN 0
                   ELSE GREATEST(0, b.capacity::int + v_extra
                       - GREATEST(COALESCE((v_budget_counts ->> b.budget_class)::int, 0),
                                  COALESCE(((p_local_taken -> b.budget_class)::numeric)::int, 0)))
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
        p_worker_id, p_lease_ms, p_skip_task_names, p_live_task_ids
    );
END;
$$;
