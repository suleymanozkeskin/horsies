-- Perennial workflow-path SQL functions.
-- Target: PostgreSQL 16 to 18.
--
-- Scope:
--   1. Leaf-name resolution helper (`perennial_workflow_fact_leaf_name`) for the
--      eight partitioned workflow-family fact tables, and the rule of a wake-up
--      that runs no code of its run (`perennial_next_wake_up_runs_no_code`).
--   2. Queue/cluster permit return helper (`perennial_return_wake_up_permits`) in
--      ascending `(pool_id, stripe)` order.
--   3. Wake-up queue lifecycle helpers (`perennial_next_wake_up_route`,
--      `perennial_steps_recorded_since`,
--      `perennial_arm_wake_up`, `perennial_begin_wake_up`,
--      `perennial_release_wake_up`,
--      `perennial_keep_wake_up_for_fresh_confirmation`,
--      `perennial_release_unreached_wake_up`,
--      `perennial_give_back_unbegun_wake_up`).
--   4. Single authoritative workflow-run terminalizer (`perennial_end_workflow_run`).
--   5. State-7 delayed/transactional run-limit arrival helper for wake-up entries
--      (`perennial_run_limit_arrive_wake_up_locked`).
--   6. The claim of a call that an inline step makes (`perennial_hold_claim_of_inline_step`).
--
-- Rules enforced throughout:
--   - Every clock read goes through `perennial_now()` or `perennial_clock_timestamp()`.
--   - A function that takes the workflow run lock `1213354823` reads its time with `perennial_clock_timestamp()` after it
--     holds the lock, once, and writes that time in every row: two operations that wait for the lock together get times
--     in the order in which they held it. `perennial_now()` is the start of the transaction, before the wait. A caller
--     that holds the lock already and writes rows of its own passes its time as `p_run_locked_at`.
--   - Strict lock order: `perennial_workflow_runs` leaf row `FOR UPDATE` ->
--     workflow run advisory lock `1213354823` -> limit key advisory lock
--     `1213354828` -> in-flight rows (`perennial_wake_up_queue`,
--     `perennial_queue_permit_stripes` in ascending `(pool_id, stripe)` order,
--     `perennial_idempotency_keys`, `perennial_run_limit_*`).
--   - Every insert into `perennial_workflow_run_wake_ups` and
--     `perennial_workflow_run_events` pairs with `perennial_feed_pending` via
--     `perennial_feed_event(...)` in the same SQL statement.
--   - Every `INSERT` supplies every column explicitly (no column defaults).

------------------------------------------------------------------------------------------------------------------------
-- Leaf-name resolution helper for partitioned workflow-family fact tables
------------------------------------------------------------------------------------------------------------------------

CREATE FUNCTION perennial_workflow_fact_leaf_name(
    p_table text,
    p_retention_class_id smallint,
    p_id uuid
) RETURNS text
LANGUAGE plpgsql
STABLE
AS $perennial$
DECLARE
    v_kind smallint;
    v_leaf_days smallint;
    v_birth_date date;
    v_days integer;
    v_width integer;
    v_lower date;
BEGIN
    IF p_table NOT IN (
        'perennial_workflow_runs',
        'perennial_workflow_run_steps',
        'perennial_workflow_run_signals',
        'perennial_workflow_run_signal_replies',
        'perennial_workflow_run_published_values',
        'perennial_workflow_run_wake_ups',
        'perennial_workflow_run_events'
    ) THEN
        RETURN NULL;
    END IF;

    SELECT rc.kind, rc.leaf_days
    INTO v_kind, v_leaf_days
    FROM perennial.perennial_retention_classes rc
    WHERE rc.retention_class_id = p_retention_class_id
      AND rc.family = 2;

    IF NOT FOUND THEN
        RETURN NULL;
    END IF;

    IF v_kind = 2 THEN
        RETURN p_table || '_c' || p_retention_class_id::text;
    END IF;

    BEGIN
        v_birth_date := (perennial.perennial_uuid_time(p_id) AT TIME ZONE 'UTC')::date;
    EXCEPTION WHEN datetime_field_overflow THEN
        RETURN NULL;
    END;

    v_days := v_birth_date - DATE '1970-01-01';
    v_width := greatest(coalesce(v_leaf_days, 1)::integer, 1);
    v_lower := DATE '1970-01-01' + ((pg_catalog.floor(v_days::numeric / v_width::numeric)::integer) * v_width);
    RETURN p_table || '_c' || p_retention_class_id::text || '_'
        || pg_catalog.to_char(v_lower::timestamp, 'YYYYMMDD');
END;
$perennial$;

------------------------------------------------------------------------------------------------------------------------
-- The rule of a wake-up that runs no code of its run
------------------------------------------------------------------------------------------------------------------------

-- Whether the next wake-up of a run runs none of its code: the run is ending (state 4); it is quarantined (states 3, 5
-- and 6: its next wake-up only moves it to its ending, at its deadline or at the end of its end window); or a cancel or
-- a fail (commands 3 and 5) waits in its inbox, which the wake-up applies before any code of the run. Such a wake-up
-- needs no child process of its own and no fresh one, whatever happened to an older one: it takes the declared route,
-- also when the placement of the run is ISOLATED. No worker may have an isolated child.
CREATE FUNCTION perennial_next_wake_up_runs_no_code(p_workflow_run_id uuid, p_state smallint) RETURNS boolean
LANGUAGE plpgsql
STABLE
SET search_path = perennial, pg_temp
AS $perennial$
BEGIN
    RETURN p_state IN (3, 4, 5, 6) OR EXISTS (
        SELECT 1
        FROM perennial_workflow_run_inbox i
        WHERE i.workflow_run_id = p_workflow_run_id
          AND i.kind = 4
          AND i.command IN (3, 5)
    );
END;
$perennial$;

------------------------------------------------------------------------------------------------------------------------
-- Internal helper: return held wake-up queue/cluster permit stripes in ascending (pool_id, stripe) order
------------------------------------------------------------------------------------------------------------------------

-- The active wake-up span id of a workflow run, for a step or wait row written inside a wake-up. The run row
-- stores the active wake-up span id while wake_up_state = 2. A row written outside an active wake-up (a direct SQL
-- test insert) gets a fresh nonzero id.
CREATE FUNCTION perennial_active_wake_up_span_id(
    p_workflow_run_id uuid,
    p_retention_class_id smallint
) RETURNS bigint
LANGUAGE plpgsql VOLATILE
SET search_path = perennial, pg_temp
AS $perennial$
DECLARE
    v_leaf text;
    v_span bigint;
BEGIN
    v_leaf := perennial_workflow_fact_leaf_name(
        'perennial_workflow_runs', p_retention_class_id, p_workflow_run_id
    );
    IF v_leaf IS NULL OR to_regclass(format('%I', v_leaf)) IS NULL THEN
        RETURN perennial_mint_span_id();
    END IF;
    EXECUTE format(
        'SELECT wake_up_span_id FROM %I WHERE id = $1 AND retention_class_id = $2',
        v_leaf
    )
    INTO v_span
    USING p_workflow_run_id, p_retention_class_id;
    RETURN coalesce(v_span, perennial_mint_span_id());
END;
$perennial$;

CREATE FUNCTION perennial_return_wake_up_permits(
    p_route_id integer,
    p_queue_stripe smallint,
    p_cluster_stripe smallint
) RETURNS void
LANGUAGE plpgsql
SET search_path = perennial, pg_temp
AS $perennial$
BEGIN
    IF p_queue_stripe IS NULL AND p_cluster_stripe IS NULL THEN
        RETURN;
    END IF;

    PERFORM perennial_return_permits(array_agg(h.pool_id), array_agg(h.stripe), array_agg(1))
    FROM (
        SELECT p.pool_id, p_queue_stripe AS stripe
        FROM perennial_claim_routes r
        JOIN perennial_queue_permit_pools p
          ON p.kind = 1 AND p.queue_id = r.queue_id
        WHERE p_queue_stripe IS NOT NULL
          AND r.route_id = p_route_id
        UNION ALL
        SELECT p.pool_id, p_cluster_stripe AS stripe
        FROM perennial_queue_permit_pools p
        WHERE p_cluster_stripe IS NOT NULL
          AND p.kind = 2
    ) h;
END;
$perennial$;

------------------------------------------------------------------------------------------------------------------------
-- The route and the priority of the next wake-up of a run
------------------------------------------------------------------------------------------------------------------------

-- The claim route and the priority of a wake-up entry for the next wake-up of its run. Each function that moves an
-- entry to another route takes both from here.
--   p_version_id: the version whose code the wake-up runs: the run's pending version, or its version with no move
--     pending.
--   p_seat: 'DECLARED': the route of the version's declared mode. 'ISOLATED': the version's ISOLATED route, on which
--     a wake-up runs alone. 'AS_THE_ENTRY': 'ISOLATED' for an entry that is on the ISOLATED route of a version of
--     another declared mode, else 'DECLARED'.
--   p_entry_route_id: the route of the entry now.
--   p_priority: the priority of the entry while it stays on the routes of one version. An entry that goes to another
--     version takes the wake-up priority of that version.
--   p_start_priority: the priority that the start of the run gave (start_priority of its row; NULL: none). It holds for
--     each wake-up of the run, on each version.
-- Writes the pair (route, priority) when it does not exist. A claim reads the pairs of perennial_route_priorities, so it
-- never finds an entry whose pair does not exist.
-- Raises for an unknown p_seat, and for a version with no such route: a registration writes both routes of a version.
CREATE FUNCTION perennial_next_wake_up_route(
    p_version_id integer,
    p_seat text,
    p_entry_route_id integer,
    p_priority smallint,
    p_start_priority smallint DEFAULT NULL,
    OUT next_route_id integer,
    OUT next_priority smallint
)
LANGUAGE plpgsql
SET search_path = perennial, pg_temp
AS $perennial$
DECLARE
    v_entry_version_id integer;
    v_entry_alone boolean;
    v_alone boolean;
BEGIN
    SELECT r.workflow_version_id, r.execution_mode = 1 AND v.execution_mode <> 1
    INTO v_entry_version_id, v_entry_alone
    FROM perennial_claim_routes r
    JOIN perennial_workflow_versions v ON v.workflow_version_id = r.workflow_version_id
    WHERE r.route_id = p_entry_route_id;

    v_alone := CASE p_seat
        WHEN 'DECLARED' THEN false
        WHEN 'ISOLATED' THEN true
        WHEN 'AS_THE_ENTRY' THEN v_entry_alone
    END;
    IF v_alone IS NULL THEN
        RAISE EXCEPTION 'perennial_next_wake_up_route: no seat % for an entry on route %', p_seat, p_entry_route_id;
    END IF;

    SELECT r.route_id,
           coalesce(
               p_start_priority,
               CASE WHEN v.workflow_version_id = v_entry_version_id THEN p_priority ELSE v.wake_up_priority END
           )
    INTO next_route_id, next_priority
    FROM perennial_workflow_versions v
    JOIN perennial_claim_routes r
      ON r.kind = 2
     AND r.workflow_version_id = v.workflow_version_id
     AND r.queue_id = v.wake_up_queue_id
     AND r.execution_mode = CASE WHEN v_alone THEN 1::smallint ELSE v.execution_mode END
    WHERE v.workflow_version_id = p_version_id;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'perennial_next_wake_up_route: workflow version % has no wake-up route for the seat %',
            p_version_id, p_seat;
    END IF;

    IF NOT EXISTS (
        SELECT 1
        FROM perennial_route_priorities rp
        WHERE rp.route_id = next_route_id
          AND rp.priority = next_priority
    ) THEN
        INSERT INTO perennial_route_priorities (route_id, priority)
        VALUES (next_route_id, next_priority)
        ON CONFLICT (route_id, priority) DO NOTHING;
    END IF;
END;
$perennial$;

------------------------------------------------------------------------------------------------------------------------
-- The steps that a wake-up recorded, counted from the steps table
------------------------------------------------------------------------------------------------------------------------

-- The step count of a wake-up record whose writer has no count: the wake-up ended before its engine reported one. The
-- caller holds the run row lock.
-- A wake-up writes started_at and ended_at of each step that it starts or ends, after its begin, and no other wake-up
-- of the run runs beside it. So its steps are those that started or ended since its begin. A step that it started and
-- ended counts once. recorded_at does not tell: a graph build writes the rows of all nodes.
--   p_segment_first_seq: segment_first_seq of the run (NULL: a graph). A wake-up works in one segment, so the read is
--     one range of the primary key.
--   p_began_at: the begin of the wake-up.
-- Raises when the steps leaf does not exist: the leaves of one class and period are made together.
CREATE FUNCTION perennial_steps_recorded_since(
    p_workflow_run_id uuid,
    p_retention_class_id smallint,
    p_segment_first_seq integer,
    p_began_at timestamptz
) RETURNS integer
LANGUAGE plpgsql
SET search_path = perennial, pg_temp
AS $perennial$
DECLARE
    v_steps_leaf text;
    v_steps integer;
BEGIN
    v_steps_leaf := perennial_workflow_fact_leaf_name(
        'perennial_workflow_run_steps', p_retention_class_id, p_workflow_run_id
    );
    IF v_steps_leaf IS NULL OR to_regclass(format('%I', v_steps_leaf)) IS NULL THEN
        RAISE EXCEPTION 'perennial_steps_recorded_since: missing steps leaf for class % run %',
            p_retention_class_id, p_workflow_run_id;
    END IF;

    EXECUTE format(
        'SELECT count(*)::integer FROM %I
         WHERE workflow_run_id = $1 AND retention_class_id = $2 AND step_seq > $3
           AND (started_at >= $4 OR ended_at >= $4)',
        v_steps_leaf
    )
    INTO v_steps
    USING p_workflow_run_id, p_retention_class_id, coalesce(p_segment_first_seq, 0), p_began_at;
    RETURN v_steps;
END;
$perennial$;

-- How many wake-ups of a run directly before the wake-up p_claim_generation ended with an engine that stopped (ended_how
-- 26, 28, 29 or 30), at most p_at_most. A wake-up that ended in another way ends the row. The records of the run hold it. Only
-- the delay of the next wake-up reads this row: the crash limit counts by wake_up_crash_count of the run.
CREATE FUNCTION perennial_failed_wake_ups_in_a_row(
    p_workflow_run_id uuid,
    p_retention_class_id smallint,
    p_claim_generation bigint,
    p_at_most integer
) RETURNS integer
LANGUAGE plpgsql
SET search_path = perennial, pg_temp
AS $perennial$
DECLARE
    v_wake_leaf text;
    v_failures integer;
BEGIN
    v_wake_leaf := perennial_workflow_fact_leaf_name(
        'perennial_workflow_run_wake_ups', p_retention_class_id, p_workflow_run_id
    );
    IF v_wake_leaf IS NULL OR to_regclass(format('%I', v_wake_leaf)) IS NULL THEN
        RAISE EXCEPTION 'perennial_failed_wake_ups_in_a_row: missing wake-up leaf for class % run %',
            p_retention_class_id, p_workflow_run_id;
    END IF;

    EXECUTE format(
        'SELECT count(*)::integer
         FROM (
             SELECT bool_and(r.ended_how IN (26, 28, 29, 30)) OVER (ORDER BY r.wake_up_generation DESC) AS is_in_the_row
             FROM (
                 SELECT wake_up_generation, ended_how
                 FROM %I
                 WHERE workflow_run_id = $1 AND retention_class_id = $2 AND wake_up_generation < $3
                 ORDER BY wake_up_generation DESC
                 LIMIT $4
             ) r
         ) f
         WHERE f.is_in_the_row',
        v_wake_leaf
    )
    INTO v_failures
    USING p_workflow_run_id, p_retention_class_id, p_claim_generation, p_at_most;
    RETURN v_failures;
END;
$perennial$;

-- The delay before the next wake-up of a run whose wake-up p_claim_generation ended with an engine that stopped: a failed
-- database call (ended_how 26), a refused statement (28), an unreadable record (29) or a value codec that failed on the end
-- of the run (30). The first such wake-up in a row gives none, the next one 1 s, and each further one twice as much, up to
-- the longest delay. A failed codec gives the longest delay each time: its key service can be away for some time, and its
-- ends count toward the crash limit, so short delays would quarantine the run in seconds. A wake-up that ended in another way starts
-- the row again. For a cause that can clear (26) the run is retried for as long as the failure lasts: the largest delay
-- only bounds the load on a database in trouble (engine tuning: a larger one finds the healthy database later, a smaller
-- one asks more often).
CREATE FUNCTION perennial_database_failure_delay(
    p_workflow_run_id uuid,
    p_retention_class_id smallint,
    p_claim_generation bigint,
    p_ended_how smallint
) RETURNS interval
LANGUAGE plpgsql
SET search_path = perennial, pg_temp
AS $perennial$
DECLARE
    c_longest_delay CONSTANT interval := interval '30 seconds';
    v_failures_before integer;
BEGIN
    IF p_ended_how = 30 THEN
        RETURN c_longest_delay;
    END IF;

    -- Six failures before this one give the largest delay already, so no more records are read.
    v_failures_before := perennial_failed_wake_ups_in_a_row(
        p_workflow_run_id, p_retention_class_id, p_claim_generation, 6
    );
    RETURN CASE v_failures_before
        WHEN 0 THEN interval '0'
        ELSE least(interval '1 second' * power(2, v_failures_before - 1), c_longest_delay)
    END;
END;
$perennial$;

------------------------------------------------------------------------------------------------------------------------
-- Wake-up queue arm helper (caller holds workflow run lock 1213354823 when run is live)
------------------------------------------------------------------------------------------------------------------------

-- p_priority: the priority of the run's wake-ups on that version: the one of its start, else the one of the version.
-- p_route_id: the route of the run's version and placement. A wake-up that runs no code of its run takes the declared
-- route of that version in its place.

CREATE FUNCTION perennial_arm_wake_up(
    p_workflow_run_id uuid,
    p_retention_class_id smallint,
    p_route_id integer,
    p_priority smallint,
    p_due_at timestamptz,
    p_run_limit_id integer DEFAULT NULL,
    p_limit_key_digest uuid DEFAULT NULL
) RETURNS text
LANGUAGE plpgsql
SET search_path = perennial, pg_temp
AS $perennial$
DECLARE
    v_entry perennial_wake_up_queue%ROWTYPE;
    v_attempt integer := 0;
    v_run_leaf text := perennial_workflow_fact_leaf_name(
        'perennial_workflow_runs', p_retention_class_id, p_workflow_run_id
    );
    v_version_id integer;
    v_is_alone boolean;
    v_runs_no_code boolean;
    v_own_route_id integer := p_route_id;  -- the route of the run, for a run with no waiting entry
    v_route_id integer;
    v_priority smallint := p_priority;
BEGIN
    IF (p_run_limit_id IS NULL) <> (p_limit_key_digest IS NULL) THEN
        RAISE EXCEPTION 'perennial_arm_wake_up: run_limit_id and limit_key_digest must be paired';
    END IF;

    SELECT r.workflow_version_id, r.execution_mode = 1 AND v.execution_mode <> 1
    INTO v_version_id, v_is_alone
    FROM perennial_claim_routes r
    JOIN perennial_workflow_versions v ON v.workflow_version_id = r.workflow_version_id
    WHERE r.route_id = p_route_id;
    IF v_is_alone THEN
        EXECUTE format(
            'SELECT perennial_next_wake_up_runs_no_code(r.id, r.state)
             FROM %I r WHERE r.id = $1 AND r.retention_class_id = $2',
            v_run_leaf
        )
        INTO v_runs_no_code
        USING p_workflow_run_id, p_retention_class_id;
        IF v_runs_no_code THEN
            SELECT n.next_route_id
            INTO v_own_route_id
            FROM perennial_next_wake_up_route(v_version_id, 'DECLARED', p_route_id, p_priority) n;
        END IF;
    END IF;
    v_route_id := v_own_route_id;

    IF NOT EXISTS (
        SELECT 1
        FROM perennial_route_priorities rp
        WHERE rp.route_id = v_own_route_id
          AND rp.priority = p_priority
    ) THEN
        INSERT INTO perennial_route_priorities (route_id, priority)
        VALUES (v_own_route_id, p_priority)
        ON CONFLICT (route_id, priority) DO NOTHING;
    END IF;

    LOOP
        v_attempt := v_attempt + 1;

        INSERT INTO perennial_wake_up_queue (
            workflow_run_id, limit_key_digest, due_at, arrives_at, claimed_at,
            parked_at, claim_generation, limit_wait_seq, deadline, route_id,
            worker_id, run_limit_id, priority, state, retention_class_id,
            queue_stripe, cluster_stripe
        )
        VALUES (
            p_workflow_run_id, p_limit_key_digest, p_due_at, NULL, NULL,
            NULL, NULL, NULL, NULL, v_own_route_id,
            NULL, p_run_limit_id, p_priority, 1::smallint, p_retention_class_id,
            NULL, NULL
        )
        ON CONFLICT (workflow_run_id) DO NOTHING;

        IF FOUND THEN
            PERFORM perennial_owe_notice('perennial_route_' || v_own_route_id, p_workflow_run_id::text);
            RETURN 'ARMED';
        END IF;

        -- FOR NO KEY UPDATE, the lock of the updates below: an arm ends no claim, so it passes beside a call of an
        -- inline step of the run, which holds the claimed entry FOR KEY SHARE.
        SELECT * INTO v_entry
        FROM perennial_wake_up_queue
        WHERE workflow_run_id = p_workflow_run_id
        FOR NO KEY UPDATE;

        IF FOUND THEN
            IF v_entry.state = 1 THEN
                -- An entry can wait on the ISOLATED route of a run with the declared placement: its next wake-up runs
                -- alone once, after a loss or a time limit on a shared seat. An arm is not that wake-up, so the entry
                -- stays on an ISOLATED route, unless the wake-up runs no code of the run.
                IF v_own_route_id <> v_entry.route_id THEN
                    EXECUTE format(
                        'SELECT perennial_next_wake_up_runs_no_code(r.id, r.state)
                         FROM %I r WHERE r.id = $1 AND r.retention_class_id = $2',
                        v_run_leaf
                    )
                    INTO v_runs_no_code
                    USING p_workflow_run_id, p_retention_class_id;

                    SELECT n.next_route_id, n.next_priority
                    INTO v_route_id, v_priority
                    FROM perennial_claim_routes r
                    CROSS JOIN LATERAL perennial_next_wake_up_route(
                        r.workflow_version_id,
                        CASE
                            WHEN r.execution_mode = 1 THEN 'ISOLATED'
                            WHEN v_runs_no_code THEN 'DECLARED'
                            ELSE 'AS_THE_ENTRY'
                        END,
                        v_entry.route_id,
                        p_priority,
                        p_priority
                    ) n
                    WHERE r.route_id = v_own_route_id;
                END IF;

                IF p_due_at < v_entry.due_at
                   OR v_route_id <> v_entry.route_id
                   OR v_priority <> v_entry.priority THEN
                    UPDATE perennial_wake_up_queue
                    SET due_at = least(due_at, p_due_at),
                        route_id = v_route_id,
                        priority = v_priority
                    WHERE workflow_run_id = p_workflow_run_id
                      AND state = 1;

                    PERFORM perennial_owe_notice('perennial_route_' || v_route_id, p_workflow_run_id::text);
                    RETURN 'UPDATED';
                END IF;
                -- a claim passes over an entry that another transaction holds locked: the entry rings
                -- again, so a claim that met this lock is followed by one after the commit
                PERFORM perennial_owe_notice('perennial_route_' || v_entry.route_id, p_workflow_run_id::text);
                RETURN 'ALREADY_ARMED';
            ELSIF v_entry.state = 2 THEN
                -- a claimed entry owes its worker a notice on the entry's route: the worker
                -- routes it to the seat that holds the wake-up, which may linger for this work. No
                -- claim can take the entry, so the claim loops pass over a payload of this form
                PERFORM perennial_owe_notice(
                    'perennial_route_' || v_entry.route_id, 'held:' || p_workflow_run_id::text
                );
                RETURN 'ALREADY_CLAIMED';
            ELSE
                -- an entry that waits for its limit place, or for its arrival at the limit, takes
                -- the route of a version move: the place puts it on the route that the entry names
                IF v_own_route_id <> v_entry.route_id OR p_priority <> v_entry.priority THEN
                    UPDATE perennial_wake_up_queue
                    SET route_id = v_own_route_id,
                        priority = p_priority
                    WHERE workflow_run_id = p_workflow_run_id
                      AND state IN (6, 7);
                END IF;
                RETURN 'PARKED_FOR_LIMIT';
            END IF;
        END IF;

        EXIT WHEN v_attempt >= 4;
    END LOOP;

    -- Each try found the entry at the insert and no entry at the read: a writer deleted it four
    -- times while the caller held the run's lock, which every delete of a live run's entry also
    -- takes. No claimed entry was read, so no seat lingers on it and no notice is owed; the
    -- broken lock rule is a defect, not an answer.
    RAISE EXCEPTION 'perennial_arm_wake_up: the wake-up entry of workflow run % was neither inserted nor read in % tries',
        p_workflow_run_id, v_attempt;
END;
$perennial$;

------------------------------------------------------------------------------------------------------------------------
-- The event "version move refused" (kind 8) of a move to ending: the move to ending clears a pending version move, and
-- writes this event with the difference kind 3 (the run entered ending before a wake-up replayed the move) as its code
-- and the run's version id and the pending version id (4 bytes each, big-endian) as its data, with its feed group.
------------------------------------------------------------------------------------------------------------------------

CREATE FUNCTION perennial_insert_version_move_refused_at_ending(
    p_event_leaf text,
    p_workflow_run_id uuid,
    p_retention_class_id smallint,
    p_from_version_id integer,
    p_pending_version_id integer,
    p_now timestamptz,
    p_xact_id bigint
) RETURNS void
LANGUAGE plpgsql
SET search_path = perennial, pg_temp
AS $perennial$
BEGIN
    EXECUTE format(
        'WITH ev AS (
            INSERT INTO %I (
                workflow_run_id, seq, at, step_seq, kind, code,
                retention_class_id, data, operator_reason
            )
            VALUES ($1, nextval(''perennial_workflow_run_event_seq''), $2, NULL, 8::smallint, 3::smallint,
                    $3, int4send($4) || int4send($5), NULL)
            RETURNING workflow_run_id, seq, at, step_seq, kind, code, data, operator_reason
        )
        INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events)
        SELECT
            $6,
            nextval(''perennial_feed_pending_seq''),
            1::smallint,
            perennial_feed_event(
                8::smallint,
                ev.workflow_run_id,
                NULL::uuid,
                ev.kind,
                ev.code,
                ev.seq,
                ev.at,
                perennial_feed_workflow_event_data(ev.data, ev.step_seq, 0::smallint),
                ev.operator_reason
            )
        FROM ev',
        p_event_leaf
    )
    USING
        p_workflow_run_id,
        p_now,
        p_retention_class_id,
        p_from_version_id,
        p_pending_version_id,
        p_xact_id;
END;
$perennial$;

------------------------------------------------------------------------------------------------------------------------
-- The detail and the event data of a quarantine at the wake-up crash limit (reason 4, WAKE_UP_CRASH_LIMIT_REACHED).
-- The detail is the core's tagged JSON of the reason: the crash count and the crash limit. The event data holds the
-- same two numbers, 2 bytes each, big-endian. The begin and the release write them; every other quarantine passes
-- its detail and its event data from the core.
------------------------------------------------------------------------------------------------------------------------

CREATE FUNCTION perennial_crash_limit_detail(p_crash_count smallint, p_crash_limit smallint) RETURNS bytea
LANGUAGE sql IMMUTABLE STRICT
SET search_path = perennial, pg_temp
AS $perennial$
    SELECT convert_to(
        json_build_object(
            'reason', 'WAKE_UP_CRASH_LIMIT_REACHED',
            'crash_count', p_crash_count,
            'crash_limit', p_crash_limit
        )::text,
        'UTF8'
    );
$perennial$;

CREATE FUNCTION perennial_crash_limit_event_data(p_crash_count smallint, p_crash_limit smallint) RETURNS bytea
LANGUAGE sql IMMUTABLE STRICT
AS $perennial$
    SELECT pg_catalog.int2send(p_crash_count) || pg_catalog.int2send(p_crash_limit);
$perennial$;

------------------------------------------------------------------------------------------------------------------------
-- Wake-up begin helper (strict lock order: run row -> 1213354823 -> wake_up_queue)
------------------------------------------------------------------------------------------------------------------------

-- A worker begins its claimed wake-ups one after the other, so the wait for one run holds back the others. Each lock wait
-- of the begin ends after 1 s with lock_not_available (55P03), and nothing is written: the worker gives that claim back
-- (perennial_give_back_unbegun_wake_up) and goes on. The bound is engine tuning: a shorter one gives back a claim whose lock
-- was about to come free, a longer one holds the other wake-ups longer.

CREATE FUNCTION perennial_begin_wake_up(
    p_workflow_run_id uuid,
    p_retention_class_id smallint,
    p_worker_id integer,
    p_claim_generation bigint,
    p_served_version_ids integer[] DEFAULT NULL,
    p_crash_limit smallint DEFAULT NULL
) RETURNS TABLE (
    begin_status text,
    began_at timestamptz,
    run_state smallint,
    workflow_version_id integer,
    pending_version_id integer,
    form smallint,
    wake_up_placement smallint,
    wake_up_crash_count smallint,
    wake_up_suspect_count smallint,
    ended_at timestamptz,
    deadline timestamptz,
    end_window_ends_at timestamptz,
    had_older_running_defect boolean,
    run_trace_id uuid,
    run_span_id bigint,
    wake_up_span_id bigint
)
LANGUAGE plpgsql
SET search_path = perennial, pg_temp
SET lock_timeout = '1s'
AS $perennial$
DECLARE
    v_now timestamptz;
    v_xact_id bigint;
    v_run_leaf text;
    v_wake_leaf text;
    v_event_leaf text;
    v_run perennial_workflow_runs%ROWTYPE;
    v_entry perennial_wake_up_queue%ROWTYPE;
    v_rowcount integer;
    v_had_older_defect boolean := false;
    v_effective_version integer;
    v_entry_version integer;
    v_target_route integer;
    v_target_priority smallint;
    v_timer timestamptz;
    v_intended_end smallint;
    v_event_code smallint;
    v_event_seq bigint;
    v_q_state smallint;
    v_q_seq bigint;
    v_began_at timestamptz;
    v_wake_up_span_id bigint;
BEGIN
    -- The function reads the waiters and the inbox of the run after it waited for the lock of the run, and only READ
    -- COMMITTED gives such a read a new snapshot. A caller that sends the begin in autocommit has the level of its
    -- session, and the session setting of the core does not hold behind PgBouncer in transaction mode. So at another
    -- level the function takes no lock and writes nothing, and the caller sends the begin again in a READ COMMITTED
    -- transaction of its own.
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RETURN QUERY SELECT
            'NEEDS_TRANSACTION'::text, NULL::timestamptz, NULL::smallint, NULL::integer,
            NULL::integer, NULL::smallint, NULL::smallint, NULL::smallint,
            NULL::smallint, NULL::timestamptz, NULL::timestamptz, NULL::timestamptz,
            false, NULL::uuid, NULL::bigint, NULL::bigint;
        RETURN;
    END IF;
    v_xact_id := pg_current_xact_id()::text::bigint;

    v_run_leaf := perennial_workflow_fact_leaf_name(
        'perennial_workflow_runs', p_retention_class_id, p_workflow_run_id
    );
    IF v_run_leaf IS NULL OR to_regclass(format('%I', v_run_leaf)) IS NULL THEN
        RETURN QUERY SELECT
            'RUN_ABSENT'::text, NULL::timestamptz, NULL::smallint, NULL::integer,
            NULL::integer, NULL::smallint, NULL::smallint, NULL::smallint,
            NULL::smallint, NULL::timestamptz, NULL::timestamptz, NULL::timestamptz,
            false, NULL::uuid, NULL::bigint, NULL::bigint;
        RETURN;
    END IF;

    -- Lock order step 1: workflow run leaf row FOR UPDATE.
    EXECUTE format(
        'SELECT * FROM %I WHERE id = $1 AND retention_class_id = $2 FOR UPDATE',
        v_run_leaf
    )
    INTO v_run
    USING p_workflow_run_id, p_retention_class_id;
    GET DIAGNOSTICS v_rowcount = ROW_COUNT;
    IF v_rowcount = 0 THEN
        RETURN QUERY SELECT
            'RUN_ABSENT'::text, NULL::timestamptz, NULL::smallint, NULL::integer,
            NULL::integer, NULL::smallint, NULL::smallint, NULL::smallint,
            NULL::smallint, NULL::timestamptz, NULL::timestamptz, NULL::timestamptz,
            false, NULL::uuid, NULL::bigint, NULL::bigint;
        RETURN;
    END IF;

    -- Lock order step 2: workflow run advisory lock X(R).
    PERFORM pg_advisory_xact_lock(1213354823, perennial_workflow_run_lock_key(p_workflow_run_id));
    v_now := perennial_clock_timestamp();

    SELECT * INTO v_entry
    FROM perennial_wake_up_queue
    WHERE workflow_run_id = p_workflow_run_id
    FOR UPDATE;
    IF NOT FOUND
       OR v_entry.state <> 2
       OR v_entry.worker_id IS DISTINCT FROM p_worker_id
       OR v_entry.claim_generation IS DISTINCT FROM p_claim_generation THEN
        RETURN QUERY SELECT
            'LOST_CLAIM'::text, NULL::timestamptz, v_run.state, v_run.workflow_version_id,
            v_run.pending_version_id, v_run.form, v_run.wake_up_placement,
            v_run.wake_up_crash_count, v_run.wake_up_suspect_count, v_run.ended_at,
            v_run.deadline, v_run.end_window_ends_at, false,
            v_run.run_trace_id, v_run.run_span_id, NULL::bigint;
        RETURN;
    END IF;

    -- Closed case 1: run already ended; remove stale wake-up entry and return permits.
    IF v_run.state BETWEEN 7 AND 10 OR v_run.ended_at IS NOT NULL THEN
        DELETE FROM perennial_wake_up_queue
        WHERE workflow_run_id = p_workflow_run_id
          AND state = 2;

        PERFORM perennial_return_wake_up_permits(
            v_entry.route_id, v_entry.queue_stripe, v_entry.cluster_stripe
        );

        RETURN QUERY SELECT
            'ENDED_OWED_E2'::text, NULL::timestamptz, v_run.state, v_run.workflow_version_id,
            v_run.pending_version_id, v_run.form, v_run.wake_up_placement,
            v_run.wake_up_crash_count, v_run.wake_up_suspect_count, v_run.ended_at,
            v_run.deadline, v_run.end_window_ends_at, false,
            v_run.run_trace_id, v_run.run_span_id, NULL::bigint;
        RETURN;
    END IF;

    -- The version whose code this wake-up runs: the worker takes the code by the route that it claimed on.
    SELECT r.workflow_version_id
    INTO v_entry_version
    FROM perennial_claim_routes r
    WHERE r.route_id = v_entry.route_id;

    -- Closed case 2: already begun by this worker and generation (idempotent replay). The pending version is the one
    -- that the first answer gave: the version of the entry's route, when it is not the run's version. A move that was
    -- recorded after the first answer belongs to a later wake-up. An ending run has no pending version.
    IF v_run.wake_up_state = 2
       AND v_run.wake_up_generation = p_claim_generation
       AND v_run.wake_up_worker_id = p_worker_id THEN
        PERFORM perennial_commit_waits_for_replication();

        RETURN QUERY SELECT
            'ALREADY_BEGUN'::text, v_run.wake_up_began_at, v_run.state, v_run.workflow_version_id,
            CASE
                WHEN v_run.state <> 4 AND v_entry_version <> v_run.workflow_version_id THEN v_entry_version
            END,
            v_run.form, v_run.wake_up_placement,
            v_run.wake_up_crash_count, v_run.wake_up_suspect_count, v_run.ended_at,
            v_run.deadline, v_run.end_window_ends_at, false,
            v_run.run_trace_id, v_run.run_span_id, v_run.wake_up_span_id;
        RETURN;
    END IF;

    -- Closed case 3: defect (newer generation already began, or different worker holds same generation).
    IF (v_run.wake_up_generation IS NOT NULL AND v_run.wake_up_generation > p_claim_generation)
       OR (v_run.wake_up_state = 2
           AND v_run.wake_up_generation = p_claim_generation
           AND v_run.wake_up_worker_id IS DISTINCT FROM p_worker_id) THEN
        UPDATE perennial_wake_up_queue
        SET state = 1::smallint,
            worker_id = NULL,
            claim_generation = NULL,
            claimed_at = NULL,
            queue_stripe = NULL,
            cluster_stripe = NULL
        WHERE workflow_run_id = p_workflow_run_id
          AND state = 2;

        PERFORM perennial_return_wake_up_permits(
            v_entry.route_id, v_entry.queue_stripe, v_entry.cluster_stripe
        );

        PERFORM perennial_owe_notice('perennial_route_' || v_entry.route_id, p_workflow_run_id::text);

        RETURN QUERY SELECT
            'DEFECT'::text, NULL::timestamptz, v_run.state, v_run.workflow_version_id,
            v_run.pending_version_id, v_run.form, v_run.wake_up_placement,
            v_run.wake_up_crash_count, v_run.wake_up_suspect_count, v_run.ended_at,
            v_run.deadline, v_run.end_window_ends_at, false,
            v_run.run_trace_id, v_run.run_span_id, NULL::bigint;
        RETURN;
    END IF;

    -- Closed case 4: older wake-up left running without a wake-up end fact; close with ended_how = 15.
    IF v_run.wake_up_state = 2
       AND v_run.wake_up_generation IS NOT NULL
       AND v_run.wake_up_generation < p_claim_generation THEN
        v_had_older_defect := true;

        v_wake_leaf := perennial_workflow_fact_leaf_name(
            'perennial_workflow_run_wake_ups', p_retention_class_id, p_workflow_run_id
        );
        IF v_wake_leaf IS NULL OR to_regclass(format('%I', v_wake_leaf)) IS NULL THEN
            RAISE EXCEPTION 'perennial_begin_wake_up: missing wake-up leaf for class % run %',
                p_retention_class_id, p_workflow_run_id;
        END IF;

        EXECUTE format(
            'WITH wu AS (
                INSERT INTO %I (
                    workflow_run_id, wake_up_generation, began_at, ended_at,
                    worker_id, steps_recorded, exit_value, ended_how,
                    exit_kind, retention_class_id, span_id
                )
                VALUES ($1, $2, $3, $4, $5, $9, NULL, 15::smallint, NULL, $6,
                        coalesce($8, perennial_mint_span_id()))
                RETURNING workflow_run_id, wake_up_generation, began_at, ended_at,
                          worker_id, steps_recorded, exit_value, ended_how, exit_kind
            )
            INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events)
            SELECT
                $7,
                nextval(''perennial_feed_pending_seq''),
                1::smallint,
                perennial_feed_event(
                    7::smallint,
                    wu.workflow_run_id,
                    NULL::uuid,
                    wu.ended_how,
                    wu.exit_kind,
                    wu.wake_up_generation,
                    wu.ended_at,
                    timestamptz_send(wu.began_at)
                        || int4send(wu.worker_id)
                        || int4send(wu.steps_recorded)
                        || int4send(coalesce(wu.exit_value, 0)),
                    NULL::text
                )
            FROM wu',
            v_wake_leaf
        )
        USING
            p_workflow_run_id,
            v_run.wake_up_generation,
            v_run.wake_up_began_at,
            greatest(v_now, v_run.wake_up_began_at),
            v_run.wake_up_worker_id,
            p_retention_class_id,
            v_xact_id,
            v_run.wake_up_span_id,
            perennial_steps_recorded_since(
                p_workflow_run_id, p_retention_class_id, v_run.segment_first_seq, v_run.wake_up_began_at
            );
    END IF;

    -- Version check: a wake-up that can run the run's code (states 1 and 2: a resume can come before the code runs)
    -- runs the code of the version of its route. That is not the run's effective version when a move was recorded,
    -- cleared or refused after the entry took its route. The entry then goes to the route of the effective version,
    -- and its permits go back. So does an entry of an effective version that the caller does not serve.
    v_effective_version := coalesce(v_run.pending_version_id, v_run.workflow_version_id);
    IF (v_run.state IN (1, 2) AND v_entry_version IS DISTINCT FROM v_effective_version)
       OR (p_served_version_ids IS NOT NULL AND NOT (v_effective_version = ANY(p_served_version_ids))) THEN
        IF v_had_older_defect THEN
            EXECUTE format(
                'UPDATE %I
                 SET wake_up_state = 1::smallint,
                     wake_up_began_at = NULL,
                     wake_up_worker_id = NULL,
                     wake_up_span_id = NULL
                 WHERE id = $1 AND retention_class_id = $2',
                v_run_leaf
            )
            USING p_workflow_run_id, p_retention_class_id;
        END IF;

        SELECT n.next_route_id, n.next_priority
        INTO v_target_route, v_target_priority
        FROM perennial_next_wake_up_route(
            v_effective_version,
            CASE
                WHEN perennial_next_wake_up_runs_no_code(p_workflow_run_id, v_run.state) THEN 'DECLARED'
                WHEN v_run.wake_up_placement = 2 THEN 'ISOLATED'
                ELSE 'AS_THE_ENTRY'
            END,
            v_entry.route_id,
            v_entry.priority,
            v_run.start_priority
        ) n;

        UPDATE perennial_wake_up_queue
        SET state = 1::smallint,
            worker_id = NULL,
            claim_generation = NULL,
            claimed_at = NULL,
            queue_stripe = NULL,
            cluster_stripe = NULL,
            route_id = v_target_route,
            priority = v_target_priority
        WHERE workflow_run_id = p_workflow_run_id
          AND state = 2;

        PERFORM perennial_return_wake_up_permits(
            v_entry.route_id, v_entry.queue_stripe, v_entry.cluster_stripe
        );

        PERFORM perennial_owe_notice('perennial_route_' || v_target_route, p_workflow_run_id::text);

        RETURN QUERY SELECT
            'RELEASED_TO_VERSION_ROUTE'::text, NULL::timestamptz, v_run.state,
            v_run.workflow_version_id, v_run.pending_version_id, v_run.form,
            v_run.wake_up_placement, v_run.wake_up_crash_count, v_run.wake_up_suspect_count,
            v_run.ended_at, v_run.deadline, v_run.end_window_ends_at, v_had_older_defect,
            v_run.run_trace_id, v_run.run_span_id, NULL::bigint;
        RETURN;
    END IF;

    -- Stopped quarantined states (3, 5, 6): only an expired deadline / end window lifts states 3/6 into ending (4).
    IF v_run.state IN (3, 5, 6) THEN
        v_timer := least(v_run.deadline, v_run.end_window_ends_at);

        IF v_run.state IN (3, 6) AND v_timer IS NOT NULL AND v_timer <= v_now THEN
            IF v_run.end_window_ends_at IS NOT NULL
               AND (v_run.deadline IS NULL OR v_run.end_window_ends_at <= v_run.deadline) THEN
                v_intended_end := 9::smallint;
                v_event_code := 19::smallint;
            ELSE
                v_intended_end := 10::smallint;
                v_event_code := 13::smallint;
            END IF;

            -- Qualified: an output column of the function may share a column name.
            DELETE FROM perennial_workflow_run_quarantines q
            WHERE q.quarantine_reason = v_run.quarantine_reason
              AND q.workflow_version_id = v_run.workflow_version_id
              AND q.quarantined_at = v_run.quarantined_at
              AND q.workflow_run_id = v_run.id;

            v_event_leaf := perennial_workflow_fact_leaf_name(
                'perennial_workflow_run_events', p_retention_class_id, p_workflow_run_id
            );
            IF v_event_leaf IS NULL OR to_regclass(format('%I', v_event_leaf)) IS NULL THEN
                RAISE EXCEPTION 'perennial_begin_wake_up: missing event leaf for class % run %',
                    p_retention_class_id, p_workflow_run_id;
            END IF;

            v_event_seq := nextval('perennial_workflow_run_event_seq');

            EXECUTE format(
                'WITH ev AS (
                    INSERT INTO %I (
                        workflow_run_id, seq, at, step_seq, kind, code,
                        retention_class_id, data, operator_reason
                    )
                    VALUES ($1, $2, $3, NULL, 1::smallint, $4, $5, NULL, NULL)
                    RETURNING workflow_run_id, seq, at, step_seq, kind, code, data, operator_reason
                )
                INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events)
                SELECT
                    $6,
                    nextval(''perennial_feed_pending_seq''),
                    1::smallint,
                    perennial_feed_event(
                        8::smallint,
                        ev.workflow_run_id,
                        NULL::uuid,
                        ev.kind,
                        ev.code,
                        ev.seq,
                        ev.at,
                        perennial_feed_workflow_event_data(ev.data, ev.step_seq, 4::smallint),
                        ev.operator_reason
                    )
                FROM ev',
                v_event_leaf
            )
            USING
                p_workflow_run_id,
                v_event_seq,
                v_now,
                v_event_code,
                p_retention_class_id,
                v_xact_id;

            IF v_run.pending_version_id IS NOT NULL THEN
                PERFORM perennial_insert_version_move_refused_at_ending(
                    v_event_leaf, p_workflow_run_id, p_retention_class_id, v_run.workflow_version_id,
                    v_run.pending_version_id, v_now, v_xact_id
                );
            END IF;

            v_began_at := greatest(v_now, v_entry.claimed_at);
            v_wake_up_span_id := perennial_mint_span_id();

            EXECUTE format(
                'UPDATE %I
                 SET state = 4::smallint,
                     state_change_seq = state_change_seq + 1,
                     intended_end = $3,
                     ending_started_at = $4,
                     ending_task_policy = 2::smallint,
                     ending_cause = $8,
                     pause_reason = NULL,
                     pause_event_seq = NULL,
                     quarantine_reason = NULL,
                     quarantine_detail = NULL,
                     quarantine_event_seq = NULL,
                     quarantined_at = NULL,
                     pending_version_id = NULL,
                     wake_up_crash_count = 0::smallint,
                     result_or_error = NULL,
                     wake_up_state = 2::smallint,
                     wake_up_generation = $5,
                     wake_up_began_at = $6,
                     wake_up_worker_id = $7,
                     wake_up_span_id = $9
                 WHERE id = $1 AND retention_class_id = $2',
                v_run_leaf
            )
            USING
                p_workflow_run_id,
                p_retention_class_id,
                v_intended_end,
                v_now,
                p_claim_generation,
                v_began_at,
                p_worker_id,
                v_event_code,
                v_wake_up_span_id;

            INSERT INTO perennial_run_change_notices (
                target_id, noticed_at, value_name_id, target_kind, fact_kind
            )
            SELECT DISTINCT w.target_id, v_now, 0, 2::smallint, 2::smallint
            FROM perennial_run_change_waiters w
            WHERE w.target_id = p_workflow_run_id
              AND w.target_kind = 2
              AND w.fact_kind = 2
            ON CONFLICT (target_id, fact_kind, value_name_id) DO NOTHING;

            PERFORM perennial_owe_run_change(p_workflow_run_id);

            RETURN QUERY SELECT
                'BEGUN'::text, v_began_at, 4::smallint, v_run.workflow_version_id,
                NULL::integer, v_run.form, v_run.wake_up_placement,
                0::smallint, v_run.wake_up_suspect_count, v_run.ended_at,
                v_run.deadline, v_run.end_window_ends_at, v_had_older_defect,
                v_run.run_trace_id, v_run.run_span_id, v_wake_up_span_id;
            RETURN;
        END IF;

        IF v_had_older_defect THEN
            EXECUTE format(
                'UPDATE %I
                 SET wake_up_state = 1::smallint,
                     wake_up_began_at = NULL,
                     wake_up_worker_id = NULL,
                     wake_up_span_id = NULL
                 WHERE id = $1 AND retention_class_id = $2',
                v_run_leaf
            )
            USING p_workflow_run_id, p_retention_class_id;
        END IF;

        IF v_run.state IN (3, 6) AND v_timer IS NOT NULL THEN
            UPDATE perennial_wake_up_queue
            SET state = 1::smallint,
                worker_id = NULL,
                claim_generation = NULL,
                claimed_at = NULL,
                queue_stripe = NULL,
                cluster_stripe = NULL,
                due_at = v_timer
            WHERE workflow_run_id = p_workflow_run_id
              AND state = 2;

            PERFORM perennial_return_wake_up_permits(
                v_entry.route_id, v_entry.queue_stripe, v_entry.cluster_stripe
            );

            PERFORM perennial_owe_notice('perennial_route_' || v_entry.route_id, p_workflow_run_id::text);
        ELSE
            DELETE FROM perennial_wake_up_queue
            WHERE workflow_run_id = p_workflow_run_id
              AND state = 2;

            PERFORM perennial_return_wake_up_permits(
                v_entry.route_id, v_entry.queue_stripe, v_entry.cluster_stripe
            );
        END IF;

        RETURN QUERY SELECT
            'STOPPED_NO_WAKE_UP'::text, NULL::timestamptz, v_run.state, v_run.workflow_version_id,
            v_run.pending_version_id, v_run.form, v_run.wake_up_placement,
            v_run.wake_up_crash_count, v_run.wake_up_suspect_count, v_run.ended_at,
            v_run.deadline, v_run.end_window_ends_at, v_had_older_defect,
            v_run.run_trace_id, v_run.run_span_id, NULL::bigint;
        RETURN;
    END IF;

    -- Defensive crash-limit gate before running body (covers a lowered worker crash limit). An active or paused run
    -- with a cancel of its parent in its inbox (command 3) passes: this wake-up applies the cancel before any code of
    -- the run, and the run ends.
    IF p_crash_limit IS NOT NULL
       AND v_run.wake_up_crash_count >= p_crash_limit
       AND (
           v_run.state = 4
           OR (
               v_run.state IN (1, 2)
               AND NOT EXISTS (
                   SELECT 1
                   FROM perennial_workflow_run_inbox i
                   WHERE i.workflow_run_id = p_workflow_run_id
                     AND i.kind = 4
                     AND i.command = 3
               )
           )
       ) THEN
        v_q_state := CASE v_run.state
            WHEN 1 THEN 3::smallint
            WHEN 2 THEN 6::smallint
            ELSE 5::smallint
        END;
        v_q_seq := nextval('perennial_workflow_run_event_seq');

        v_event_leaf := perennial_workflow_fact_leaf_name(
            'perennial_workflow_run_events', p_retention_class_id, p_workflow_run_id
        );
        IF v_event_leaf IS NULL OR to_regclass(format('%I', v_event_leaf)) IS NULL THEN
            RAISE EXCEPTION 'perennial_begin_wake_up: missing event leaf for class % run %',
                p_retention_class_id, p_workflow_run_id;
        END IF;

        EXECUTE format(
            'WITH ev AS (
                INSERT INTO %I (
                    workflow_run_id, seq, at, step_seq, kind, code,
                    retention_class_id, data, operator_reason
                )
                VALUES ($1, $2, $3, NULL, 2::smallint, 4::smallint, $4, $6, NULL)
                RETURNING workflow_run_id, seq, at, step_seq, kind, code, data, operator_reason
            )
            INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events)
            SELECT
                $5,
                nextval(''perennial_feed_pending_seq''),
                1::smallint,
                perennial_feed_event(
                    8::smallint,
                    ev.workflow_run_id,
                    NULL::uuid,
                    ev.kind,
                    ev.code,
                    ev.seq,
                    ev.at,
                    perennial_feed_workflow_event_data(ev.data, ev.step_seq, 0::smallint),
                    ev.operator_reason
                )
            FROM ev',
            v_event_leaf
        )
        USING
            p_workflow_run_id,
            v_q_seq,
            v_now,
            p_retention_class_id,
            v_xact_id,
            perennial_crash_limit_event_data(v_run.wake_up_crash_count, p_crash_limit);

        INSERT INTO perennial_workflow_run_quarantines (
            workflow_run_id, quarantined_at, quarantine_event_seq,
            workflow_version_id, quarantine_reason, retention_class_id
        )
        VALUES (
            p_workflow_run_id, v_now, v_q_seq,
            v_run.workflow_version_id, 4::smallint, p_retention_class_id
        );

        EXECUTE format(
            'UPDATE %I
             SET state = $3,
                 state_change_seq = state_change_seq + 1,
                 quarantine_reason = 4::smallint,
                 quarantine_detail = $6,
                 quarantine_event_seq = $4,
                 quarantined_at = $5,
                 wake_up_state = 1::smallint,
                 wake_up_began_at = NULL,
                 wake_up_worker_id = NULL,
                 wake_up_span_id = NULL,
                 wake_up_placement = 2::smallint
             WHERE id = $1 AND retention_class_id = $2',
            v_run_leaf
        )
        USING
            p_workflow_run_id,
            p_retention_class_id,
            v_q_state,
            v_q_seq,
            v_now,
            perennial_crash_limit_detail(v_run.wake_up_crash_count, p_crash_limit);

        v_timer := least(v_run.deadline, v_run.end_window_ends_at);
        IF v_q_state IN (3, 6) AND v_timer IS NOT NULL THEN
            SELECT n.next_route_id, n.next_priority
            INTO v_target_route, v_target_priority
            FROM perennial_next_wake_up_route(
                v_effective_version, 'DECLARED', v_entry.route_id, v_entry.priority, v_run.start_priority
            ) n;

            UPDATE perennial_wake_up_queue
            SET state = 1::smallint,
                worker_id = NULL,
                claim_generation = NULL,
                claimed_at = NULL,
                queue_stripe = NULL,
                cluster_stripe = NULL,
                route_id = v_target_route,
                priority = v_target_priority,
                due_at = v_timer
            WHERE workflow_run_id = p_workflow_run_id
              AND state = 2;

            PERFORM perennial_return_wake_up_permits(
                v_entry.route_id, v_entry.queue_stripe, v_entry.cluster_stripe
            );

            PERFORM perennial_owe_notice('perennial_route_' || v_target_route, p_workflow_run_id::text);
        ELSE
            DELETE FROM perennial_wake_up_queue
            WHERE workflow_run_id = p_workflow_run_id
              AND state = 2;

            PERFORM perennial_return_wake_up_permits(
                v_entry.route_id, v_entry.queue_stripe, v_entry.cluster_stripe
            );
        END IF;

        INSERT INTO perennial_run_change_notices (
            target_id, noticed_at, value_name_id, target_kind, fact_kind
        )
        SELECT DISTINCT w.target_id, v_now, 0, 2::smallint, 2::smallint
        FROM perennial_run_change_waiters w
        WHERE w.target_id = p_workflow_run_id
          AND w.target_kind = 2
          AND w.fact_kind = 2
        ON CONFLICT (target_id, fact_kind, value_name_id) DO NOTHING;

        PERFORM perennial_owe_run_change(p_workflow_run_id);

        RETURN QUERY SELECT
            'QUARANTINED_AT_CRASH_LIMIT'::text, NULL::timestamptz, v_q_state,
            v_run.workflow_version_id, v_run.pending_version_id, v_run.form,
            2::smallint, v_run.wake_up_crash_count, v_run.wake_up_suspect_count,
            v_run.ended_at, v_run.deadline, v_run.end_window_ends_at, v_had_older_defect,
            v_run.run_trace_id, v_run.run_span_id, NULL::bigint;
        RETURN;
    END IF;

    -- Closed case 5: NEW begin on a runnable state (1, 2, or 4).
    -- The run deadline and the end window of an active or paused run (1, 2) end the run
    -- the way they end a quarantined run (3, 6): the earlier timer decides and the end
    -- window wins a tie. The run enters ending (cause 13 or 19) and this wake-up begins in it.
    IF v_run.state IN (1, 2) THEN
        v_timer := least(v_run.deadline, v_run.end_window_ends_at);
        IF v_timer IS NOT NULL AND v_timer <= v_now THEN
            IF v_run.end_window_ends_at IS NOT NULL
               AND (v_run.deadline IS NULL OR v_run.end_window_ends_at <= v_run.deadline) THEN
                v_intended_end := 9::smallint;
                v_event_code := 19::smallint;
            ELSE
                v_intended_end := 10::smallint;
                v_event_code := 13::smallint;
            END IF;

            PERFORM perennial_enter_workflow_ending(
                p_workflow_run_id, p_retention_class_id, v_intended_end, 2::smallint, v_event_code,
                p_run_locked_at => v_now
            );
            v_run.state := 4::smallint;
            v_run.pending_version_id := NULL;
            v_run.wake_up_crash_count := 0::smallint;
        END IF;
    END IF;

    v_began_at := greatest(v_now, v_entry.claimed_at);
    v_wake_up_span_id := perennial_mint_span_id();

    EXECUTE format(
        'UPDATE %I
         SET wake_up_state = 2::smallint,
             wake_up_generation = $3,
             wake_up_began_at = $4,
             wake_up_worker_id = $5,
             wake_up_span_id = $6
         WHERE id = $1 AND retention_class_id = $2',
        v_run_leaf
    )
    USING
        p_workflow_run_id,
        p_retention_class_id,
        p_claim_generation,
        v_began_at,
        p_worker_id,
        v_wake_up_span_id;

    RETURN QUERY SELECT
        'BEGUN'::text, v_began_at, v_run.state, v_run.workflow_version_id,
        v_run.pending_version_id, v_run.form, v_run.wake_up_placement,
        v_run.wake_up_crash_count, v_run.wake_up_suspect_count, v_run.ended_at,
        v_run.deadline, v_run.end_window_ends_at, v_had_older_defect,
        v_run.run_trace_id, v_run.run_span_id, v_wake_up_span_id;
END;
$perennial$;

------------------------------------------------------------------------------------------------------------------------
-- Wake-up queue release / suspend / crash-account helper (strict lock order: run row -> 1213354823 -> wake_up_queue)
------------------------------------------------------------------------------------------------------------------------

-- p_steps_recorded: the steps that the wake-up recorded, as its engine counted them. NULL: no engine reported a count,
-- and the record of a begun wake-up gets the count of perennial_steps_recorded_since.
-- p_next_due_at: when the next wake-up is due. NULL: now. A wake-up whose engine stopped (26, 28, 29, 30) names none: this
-- function gives its delay, for each writer of such an end.
-- p_crash_limit: the count at which a blamed end (8, 9, 13, 14, 32) quarantines the run. The ends 28, 29 and 30 count too, but they
-- quarantine nothing here: the engine writes that quarantine, with its cause, in place of the end that reaches the limit.
CREATE FUNCTION perennial_release_wake_up(
    p_workflow_run_id uuid,
    p_retention_class_id smallint,
    p_worker_id integer,
    p_claim_generation bigint,
    p_ended_how smallint DEFAULT 10,
    p_exit_kind smallint DEFAULT NULL,
    p_exit_value integer DEFAULT NULL,
    p_steps_recorded integer DEFAULT NULL,
    p_next_due_at timestamptz DEFAULT NULL,
    p_next_route_id integer DEFAULT NULL,
    p_crash_limit smallint DEFAULT NULL,
    p_keep_crash_count boolean DEFAULT false, -- a clean end that did not reach the code that crashed before
    p_owed_work_waits boolean DEFAULT false   -- what stopped this wake-up stops the work that it left too: a ready step
                                              -- or an inbox item does not make the run due before p_next_due_at
) RETURNS text
LANGUAGE plpgsql
SET search_path = perennial, pg_temp
AS $perennial$
DECLARE
    v_now timestamptz;
    v_xact_id bigint := pg_current_xact_id()::text::bigint;
    v_run_leaf text;
    v_wake_leaf text;
    v_event_leaf text;
    v_run perennial_workflow_runs%ROWTYPE;
    v_entry perennial_wake_up_queue%ROWTYPE;
    v_began_at timestamptz;
    v_ended_at timestamptz;
    v_new_crash_count smallint;
    v_new_suspect_count smallint;
    v_new_placement smallint;
    v_q_state smallint;
    v_q_seq bigint;
    v_timer timestamptz;
    v_has_inbox boolean;
    v_has_ready boolean := false;
    v_has_move boolean := false;
    v_owes_wake_up boolean;
    v_next_version integer;
    v_next_seat text;
    v_next_due timestamptz;
    v_next_route integer;
    v_next_priority smallint;
    v_rowcount integer;
BEGIN
    v_run_leaf := perennial_workflow_fact_leaf_name(
        'perennial_workflow_runs', p_retention_class_id, p_workflow_run_id
    );
    IF v_run_leaf IS NULL OR to_regclass(format('%I', v_run_leaf)) IS NULL THEN
        RETURN 'RUN_ABSENT';
    END IF;

    EXECUTE format(
        'SELECT * FROM %I WHERE id = $1 AND retention_class_id = $2 FOR UPDATE',
        v_run_leaf
    )
    INTO v_run
    USING p_workflow_run_id, p_retention_class_id;
    GET DIAGNOSTICS v_rowcount = ROW_COUNT;
    IF v_rowcount = 0 THEN
        RETURN 'RUN_ABSENT';
    END IF;

    PERFORM pg_advisory_xact_lock(1213354823, perennial_workflow_run_lock_key(p_workflow_run_id));
    v_now := perennial_clock_timestamp();

    SELECT * INTO v_entry
    FROM perennial_wake_up_queue
    WHERE workflow_run_id = p_workflow_run_id
    FOR UPDATE;
    IF NOT FOUND THEN
        RETURN 'WAKE_UP_ABSENT';
    END IF;

    IF v_entry.state <> 2
       OR v_entry.worker_id IS DISTINCT FROM p_worker_id
       OR v_entry.claim_generation IS DISTINCT FROM p_claim_generation THEN
        RETURN 'LOST_CLAIM';
    END IF;

    -- Already ended: drop stale wake-up entry and return permits without writing another wake-up fact.
    IF v_run.state BETWEEN 7 AND 10 OR v_run.ended_at IS NOT NULL THEN
        DELETE FROM perennial_wake_up_queue
        WHERE workflow_run_id = p_workflow_run_id
          AND state = 2;

        PERFORM perennial_return_wake_up_permits(
            v_entry.route_id, v_entry.queue_stripe, v_entry.cluster_stripe
        );

        RETURN 'ALREADY_ENDED';
    END IF;

    -- Defect: a newer generation already began or another worker owns the same generation.
    IF (v_run.wake_up_generation IS NOT NULL AND v_run.wake_up_generation > p_claim_generation)
       OR (v_run.wake_up_state = 2
           AND v_run.wake_up_generation = p_claim_generation
           AND v_run.wake_up_worker_id IS DISTINCT FROM p_worker_id) THEN
        UPDATE perennial_wake_up_queue
        SET state = 1::smallint,
            worker_id = NULL,
            claim_generation = NULL,
            claimed_at = NULL,
            queue_stripe = NULL,
            cluster_stripe = NULL
        WHERE workflow_run_id = p_workflow_run_id
          AND state = 2;

        PERFORM perennial_return_wake_up_permits(
            v_entry.route_id, v_entry.queue_stripe, v_entry.cluster_stripe
        );

        PERFORM perennial_owe_notice('perennial_route_' || v_entry.route_id, p_workflow_run_id::text);
        RETURN 'DEFECT';
    END IF;

    v_new_crash_count := v_run.wake_up_crash_count;
    v_new_suspect_count := v_run.wake_up_suspect_count;
    v_new_placement := v_run.wake_up_placement;
    v_next_version := coalesce(v_run.pending_version_id, v_run.workflow_version_id);

    -- Record wake-up fact and feed event (kind 7) only when the wake-up actually began.
    IF v_run.wake_up_state = 2
       AND v_run.wake_up_generation = p_claim_generation
       AND v_run.wake_up_worker_id = p_worker_id THEN
        v_began_at := v_run.wake_up_began_at;
        v_ended_at := greatest(v_now, v_began_at);

        v_wake_leaf := perennial_workflow_fact_leaf_name(
            'perennial_workflow_run_wake_ups', p_retention_class_id, p_workflow_run_id
        );
        IF v_wake_leaf IS NULL OR to_regclass(format('%I', v_wake_leaf)) IS NULL THEN
            RAISE EXCEPTION 'perennial_release_wake_up: missing wake-up leaf for class % run %',
                p_retention_class_id, p_workflow_run_id;
        END IF;

        EXECUTE format(
            'WITH wu AS (
                INSERT INTO %I (
                    workflow_run_id, wake_up_generation, began_at, ended_at,
                    worker_id, steps_recorded, exit_value, ended_how,
                    exit_kind, retention_class_id, span_id
                )
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $12)
                RETURNING workflow_run_id, wake_up_generation, began_at, ended_at,
                          worker_id, steps_recorded, exit_value, ended_how, exit_kind
            )
            INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events)
            SELECT
                $11,
                nextval(''perennial_feed_pending_seq''),
                1::smallint,
                perennial_feed_event(
                    7::smallint,
                    wu.workflow_run_id,
                    NULL::uuid,
                    wu.ended_how,
                    wu.exit_kind,
                    wu.wake_up_generation,
                    wu.ended_at,
                    timestamptz_send(wu.began_at)
                        || int4send(wu.worker_id)
                        || int4send(wu.steps_recorded)
                        || int4send(coalesce(wu.exit_value, 0)),
                    NULL::text
                )
            FROM wu',
            v_wake_leaf
        )
        USING
            p_workflow_run_id,
            p_claim_generation,
            v_began_at,
            v_ended_at,
            p_worker_id,
            greatest(
                coalesce(
                    p_steps_recorded,
                    perennial_steps_recorded_since(
                        p_workflow_run_id, p_retention_class_id, v_run.segment_first_seq, v_began_at
                    )
                ),
                0
            ),
            p_exit_value,
            p_ended_how,
            p_exit_kind,
            p_retention_class_id,
            v_xact_id,
            v_run.wake_up_span_id;

        IF p_ended_how IN (1, 2, 3, 6) THEN
            IF NOT p_keep_crash_count THEN
                v_new_crash_count := 0;
            END IF;
        ELSIF p_ended_how IN (8, 9, 13, 14, 28, 29, 30, 32) THEN
            -- An ending runs none of the run's code. A wake-up that began before the ending of its run ran that code, so
            -- its end does not count against the wake-ups of the ending.
            IF v_run.ending_started_at IS NULL OR v_began_at >= v_run.ending_started_at THEN
                v_new_crash_count := v_run.wake_up_crash_count + 1;
            END IF;
            -- The culprit of 28, 29 and 30 is no child process, so the run keeps its route.
            IF p_ended_how IN (8, 9, 13, 14, 32) THEN
                v_new_placement := 2::smallint;
            END IF;
        ELSIF p_ended_how = 11 THEN
            v_new_suspect_count := least(v_run.wake_up_suspect_count + 1, 2)::smallint;
            IF v_new_suspect_count >= 2 THEN
                v_new_placement := 2::smallint;
            END IF;
        END IF;

        IF p_ended_how IN (8, 9, 13, 14, 32)
           AND p_crash_limit IS NOT NULL
           AND v_new_crash_count >= p_crash_limit
           AND v_run.state IN (1, 2, 4) THEN
            v_q_state := CASE v_run.state
                WHEN 1 THEN 3::smallint
                WHEN 2 THEN 6::smallint
                ELSE 5::smallint
            END;
            v_q_seq := nextval('perennial_workflow_run_event_seq');

            v_event_leaf := perennial_workflow_fact_leaf_name(
                'perennial_workflow_run_events', p_retention_class_id, p_workflow_run_id
            );
            IF v_event_leaf IS NULL OR to_regclass(format('%I', v_event_leaf)) IS NULL THEN
                RAISE EXCEPTION 'perennial_release_wake_up: missing event leaf for class % run %',
                    p_retention_class_id, p_workflow_run_id;
            END IF;

            EXECUTE format(
                'WITH ev AS (
                    INSERT INTO %I (
                        workflow_run_id, seq, at, step_seq, kind, code,
                        retention_class_id, data, operator_reason
                    )
                    VALUES ($1, $2, $3, NULL, 2::smallint, 4::smallint, $4, $6, NULL)
                    RETURNING workflow_run_id, seq, at, step_seq, kind, code, data, operator_reason
                )
                INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events)
                SELECT
                    $5,
                    nextval(''perennial_feed_pending_seq''),
                    1::smallint,
                    perennial_feed_event(
                        8::smallint,
                        ev.workflow_run_id,
                        NULL::uuid,
                        ev.kind,
                        ev.code,
                        ev.seq,
                        ev.at,
                        perennial_feed_workflow_event_data(ev.data, ev.step_seq, 0::smallint),
                        ev.operator_reason
                    )
                FROM ev',
                v_event_leaf
            )
            USING
                p_workflow_run_id,
                v_q_seq,
                v_ended_at,
                p_retention_class_id,
                v_xact_id,
                perennial_crash_limit_event_data(v_new_crash_count, p_crash_limit);

            INSERT INTO perennial_workflow_run_quarantines (
                workflow_run_id, quarantined_at, quarantine_event_seq,
                workflow_version_id, quarantine_reason, retention_class_id
            )
            VALUES (
                p_workflow_run_id, v_now, v_q_seq,
                v_run.workflow_version_id, 4::smallint, p_retention_class_id
            );

            EXECUTE format(
                'UPDATE %I
                 SET state = $3,
                     state_change_seq = state_change_seq + 1,
                     quarantine_reason = 4::smallint,
                     quarantine_detail = $4,
                     quarantine_event_seq = $5,
                     quarantined_at = $6,
                     wake_up_state = 1::smallint,
                     wake_up_began_at = NULL,
                     wake_up_worker_id = NULL,
                     wake_up_span_id = NULL,
                     wake_up_crash_count = $7,
                     wake_up_suspect_count = $8,
                     wake_up_placement = 2::smallint
                 WHERE id = $1 AND retention_class_id = $2',
                v_run_leaf
            )
            USING
                p_workflow_run_id,
                p_retention_class_id,
                v_q_state,
                perennial_crash_limit_detail(v_new_crash_count, p_crash_limit),
                v_q_seq,
                v_now,
                v_new_crash_count,
                v_new_suspect_count;

            v_timer := least(v_run.deadline, v_run.end_window_ends_at);
            IF v_q_state IN (3, 6) AND v_timer IS NOT NULL THEN
                SELECT n.next_route_id, n.next_priority
                INTO v_next_route, v_next_priority
                FROM perennial_next_wake_up_route(
                    v_next_version, 'DECLARED', v_entry.route_id, v_entry.priority, v_run.start_priority
                ) n;

                UPDATE perennial_wake_up_queue
                SET state = 1::smallint,
                    worker_id = NULL,
                    claim_generation = NULL,
                    claimed_at = NULL,
                    queue_stripe = NULL,
                    cluster_stripe = NULL,
                    route_id = v_next_route,
                    priority = v_next_priority,
                    due_at = v_timer
                WHERE workflow_run_id = p_workflow_run_id
                  AND state = 2;

                PERFORM perennial_return_wake_up_permits(
                    v_entry.route_id, v_entry.queue_stripe, v_entry.cluster_stripe
                );

                PERFORM perennial_owe_notice('perennial_route_' || v_next_route, p_workflow_run_id::text);
            ELSE
                DELETE FROM perennial_wake_up_queue
                WHERE workflow_run_id = p_workflow_run_id
                  AND state = 2;

                PERFORM perennial_return_wake_up_permits(
                    v_entry.route_id, v_entry.queue_stripe, v_entry.cluster_stripe
                );
            END IF;

            INSERT INTO perennial_run_change_notices (
                target_id, noticed_at, value_name_id, target_kind, fact_kind
            )
            SELECT DISTINCT w.target_id, v_ended_at, 0, 2::smallint, 2::smallint
            FROM perennial_run_change_waiters w
            WHERE w.target_id = p_workflow_run_id
              AND w.target_kind = 2
              AND w.fact_kind = 2
            ON CONFLICT (target_id, fact_kind, value_name_id) DO NOTHING;

            PERFORM perennial_owe_run_change(p_workflow_run_id);

            RETURN 'QUARANTINED';
        END IF;

        EXECUTE format(
            'UPDATE %I
             SET wake_up_state = 1::smallint,
                 wake_up_began_at = NULL,
                 wake_up_worker_id = NULL,
                 wake_up_span_id = NULL,
                 wake_up_crash_count = $3,
                 wake_up_suspect_count = $4,
                 wake_up_placement = $5
             WHERE id = $1 AND retention_class_id = $2',
            v_run_leaf
        )
        USING
            p_workflow_run_id,
            p_retention_class_id,
            v_new_crash_count,
            v_new_suspect_count,
            v_new_placement;
    END IF;

    SELECT EXISTS (
        SELECT 1
        FROM perennial_workflow_run_inbox
        WHERE workflow_run_id = p_workflow_run_id
    )
    INTO v_has_inbox;

    IF v_run.state = 1 THEN
        SELECT EXISTS (
            SELECT 1
            FROM perennial_workflow_run_ready_steps
            WHERE workflow_run_id = p_workflow_run_id
        )
        INTO v_has_ready;

        -- A move that was recorded while this wake-up ran: the wake-up ran the code of the version of its route, and it
        -- can have consumed the inbox item of the move.
        SELECT v_run.pending_version_id IS NOT NULL AND v_run.pending_version_id <> r.workflow_version_id
        INTO v_has_move
        FROM perennial_claim_routes r
        WHERE r.route_id = v_entry.route_id;
    END IF;
    -- Work that this wake-up did not do: the next wake-up is due now, whatever timer the caller names. With
    -- p_owed_work_waits it waits for that timer: due now, the run would meet the same failure again and again.
    v_owes_wake_up := (v_has_inbox OR v_has_ready OR v_has_move) AND NOT p_owed_work_waits;

    -- A run that is ending (4, or 5 quarantined while ending) has acted on its deadline and end window: a timer
    -- in the past would make its next wake-up due at once, again and again, while its children end.
    IF v_run.state IN (4, 5) THEN
        v_timer := NULL;
    ELSE
        v_timer := least(v_run.deadline, v_run.end_window_ends_at);
    END IF;

    IF p_ended_how = 1 AND p_next_due_at IS NULL AND v_timer IS NULL AND NOT v_owes_wake_up THEN
        DELETE FROM perennial_wake_up_queue
        WHERE workflow_run_id = p_workflow_run_id
          AND state = 2;

        PERFORM perennial_return_wake_up_permits(
            v_entry.route_id, v_entry.queue_stripe, v_entry.cluster_stripe
        );

        RETURN 'SUSPENDED';
    END IF;

    -- A wake-up that runs no code of its run takes the declared route.
    -- Any other next wake-up runs alone by the placement, or once: after a loss with a shared child process (11) or a time
    -- limit on a shared seat (17). A clean end gives the run back to its placement. Any other end settles nothing: a
    -- wake-up that had to run alone once still has to. A caller that names a route names its version and its seat.
    v_next_seat := CASE
        WHEN v_run.state IN (3, 4, 5, 6)
            OR (v_has_inbox AND perennial_next_wake_up_runs_no_code(p_workflow_run_id, v_run.state))
            THEN 'DECLARED'
        WHEN v_new_placement = 2 OR (p_ended_how = 11 AND v_new_suspect_count = 1) OR p_ended_how = 17
            THEN 'ISOLATED'
        WHEN p_ended_how IN (1, 2, 3, 6) THEN 'DECLARED'
        ELSE 'AS_THE_ENTRY'
    END;
    IF p_next_route_id IS NOT NULL THEN
        SELECT r.workflow_version_id, CASE WHEN r.execution_mode = 1 THEN 'ISOLATED' ELSE 'DECLARED' END
        INTO v_next_version, v_next_seat
        FROM perennial_claim_routes r
        WHERE r.route_id = p_next_route_id;
    END IF;
    SELECT n.next_route_id, n.next_priority
    INTO v_next_route, v_next_priority
    FROM perennial_next_wake_up_route(
        v_next_version, v_next_seat, v_entry.route_id, v_entry.priority, v_run.start_priority
    ) n;

    -- An item that came while the wake-up ran makes the next one due at once, also when a timer waits.
    v_next_due := CASE
        WHEN p_ended_how IN (1, 2) AND v_owes_wake_up
            THEN least(v_now, coalesce(p_next_due_at, v_now))
        WHEN p_ended_how IN (1, 2)
            THEN least(p_next_due_at, v_timer)
        WHEN p_ended_how IN (26, 28, 29, 30)
            THEN v_now + perennial_database_failure_delay(
                p_workflow_run_id, p_retention_class_id, p_claim_generation, p_ended_how
            )
        ELSE coalesce(p_next_due_at, v_now)
    END;
    -- The delay after an engine that stopped never hides the deadline or the end window of the run. One that passed is no
    -- reason to ask a database in trouble at once: the next wake-up acts on it.
    IF p_ended_how IN (26, 28, 29, 30) AND v_timer > v_now THEN
        v_next_due := least(v_next_due, v_timer);
    END IF;

    UPDATE perennial_wake_up_queue
    SET state = 1::smallint,
        worker_id = NULL,
        claim_generation = NULL,
        claimed_at = NULL,
        queue_stripe = NULL,
        cluster_stripe = NULL,
        route_id = v_next_route,
        priority = v_next_priority,
        due_at = v_next_due
    WHERE workflow_run_id = p_workflow_run_id
      AND state = 2;

    PERFORM perennial_return_wake_up_permits(
        v_entry.route_id, v_entry.queue_stripe, v_entry.cluster_stripe
    );

    PERFORM perennial_owe_notice('perennial_route_' || v_next_route, p_workflow_run_id::text);
    RETURN 'RELEASED';
END;
$perennial$;

------------------------------------------------------------------------------------------------------------------------
-- Fresh-process confirmation helper for code 16 (LostInReusedChildProcess): keeps entry claimed & permits held
------------------------------------------------------------------------------------------------------------------------

-- p_steps_recorded: as for perennial_release_wake_up.
CREATE FUNCTION perennial_keep_wake_up_for_fresh_confirmation(
    p_workflow_run_id uuid,
    p_retention_class_id smallint,
    p_worker_id integer,
    p_claim_generation bigint,
    p_exit_kind smallint,
    p_exit_value integer DEFAULT NULL,
    p_steps_recorded integer DEFAULT NULL
) RETURNS TABLE (
    keep_status text,
    new_claim_generation bigint
)
LANGUAGE plpgsql
SET search_path = perennial, pg_temp
AS $perennial$
DECLARE
    v_now timestamptz;
    v_xact_id bigint := pg_current_xact_id()::text::bigint;
    v_run_leaf text;
    v_wake_leaf text;
    v_run perennial_workflow_runs%ROWTYPE;
    v_entry perennial_wake_up_queue%ROWTYPE;
    v_ended_at timestamptz;
    v_new_gen bigint;
    v_next_route integer;
    v_next_priority smallint;
    v_rowcount integer;
BEGIN
    v_run_leaf := perennial_workflow_fact_leaf_name(
        'perennial_workflow_runs', p_retention_class_id, p_workflow_run_id
    );
    IF v_run_leaf IS NULL OR to_regclass(format('%I', v_run_leaf)) IS NULL THEN
        RETURN QUERY SELECT 'RUN_ABSENT'::text, NULL::bigint;
        RETURN;
    END IF;

    EXECUTE format(
        'SELECT * FROM %I WHERE id = $1 AND retention_class_id = $2 FOR UPDATE',
        v_run_leaf
    )
    INTO v_run
    USING p_workflow_run_id, p_retention_class_id;
    GET DIAGNOSTICS v_rowcount = ROW_COUNT;
    IF v_rowcount = 0 THEN
        RETURN QUERY SELECT 'RUN_ABSENT'::text, NULL::bigint;
        RETURN;
    END IF;

    PERFORM pg_advisory_xact_lock(1213354823, perennial_workflow_run_lock_key(p_workflow_run_id));
    v_now := perennial_clock_timestamp();

    SELECT * INTO v_entry
    FROM perennial_wake_up_queue
    WHERE workflow_run_id = p_workflow_run_id
    FOR UPDATE;
    IF NOT FOUND
       OR v_entry.state <> 2
       OR v_entry.worker_id IS DISTINCT FROM p_worker_id
       OR v_entry.claim_generation IS DISTINCT FROM p_claim_generation THEN
        RETURN QUERY SELECT 'LOST_CLAIM'::text, NULL::bigint;
        RETURN;
    END IF;

    IF v_run.state BETWEEN 7 AND 10 OR v_run.ended_at IS NOT NULL THEN
        DELETE FROM perennial_wake_up_queue
        WHERE workflow_run_id = p_workflow_run_id
          AND state = 2;

        PERFORM perennial_return_wake_up_permits(
            v_entry.route_id, v_entry.queue_stripe, v_entry.cluster_stripe
        );

        RETURN QUERY SELECT 'ALREADY_ENDED'::text, NULL::bigint;
        RETURN;
    END IF;

    IF v_run.wake_up_state = 2
       AND v_run.wake_up_generation = p_claim_generation
       AND v_run.wake_up_worker_id = p_worker_id THEN
        v_ended_at := greatest(v_now, v_run.wake_up_began_at);

        v_wake_leaf := perennial_workflow_fact_leaf_name(
            'perennial_workflow_run_wake_ups', p_retention_class_id, p_workflow_run_id
        );
        IF v_wake_leaf IS NULL OR to_regclass(format('%I', v_wake_leaf)) IS NULL THEN
            RAISE EXCEPTION 'perennial_keep_wake_up_for_fresh_confirmation: missing wake-up leaf for class % run %',
                p_retention_class_id, p_workflow_run_id;
        END IF;

        EXECUTE format(
            'WITH wu AS (
                INSERT INTO %I (
                    workflow_run_id, wake_up_generation, began_at, ended_at,
                    worker_id, steps_recorded, exit_value, ended_how,
                    exit_kind, retention_class_id, span_id
                )
                VALUES ($1, $2, $3, $4, $5, $6, $7, 16::smallint, $8, $9, $11)
                RETURNING workflow_run_id, wake_up_generation, began_at, ended_at,
                          worker_id, steps_recorded, exit_value, ended_how, exit_kind
            )
            INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events)
            SELECT
                $10,
                nextval(''perennial_feed_pending_seq''),
                1::smallint,
                perennial_feed_event(
                    7::smallint,
                    wu.workflow_run_id,
                    NULL::uuid,
                    wu.ended_how,
                    wu.exit_kind,
                    wu.wake_up_generation,
                    wu.ended_at,
                    timestamptz_send(wu.began_at)
                        || int4send(wu.worker_id)
                        || int4send(wu.steps_recorded)
                        || int4send(coalesce(wu.exit_value, 0)),
                    NULL::text
                )
            FROM wu',
            v_wake_leaf
        )
        USING
            p_workflow_run_id,
            p_claim_generation,
            v_run.wake_up_began_at,
            v_ended_at,
            p_worker_id,
            greatest(
                coalesce(
                    p_steps_recorded,
                    perennial_steps_recorded_since(
                        p_workflow_run_id, p_retention_class_id, v_run.segment_first_seq, v_run.wake_up_began_at
                    )
                ),
                0
            ),
            p_exit_value,
            p_exit_kind,
            p_retention_class_id,
            v_xact_id,
            v_run.wake_up_span_id;

        EXECUTE format(
            'UPDATE %I
             SET wake_up_state = 1::smallint,
                 wake_up_began_at = NULL,
                 wake_up_worker_id = NULL,
                 wake_up_span_id = NULL
             WHERE id = $1 AND retention_class_id = $2',
            v_run_leaf
        )
        USING p_workflow_run_id, p_retention_class_id;
    END IF;

    -- The version of the entry's route, not the run's effective version: the entry holds a permit of the queue of its
    -- route, and the permit goes back to the pool of that queue. The begin takes the entry to the route of the
    -- effective version when a move changed it, and gives the permit back.
    SELECT n.next_route_id, n.next_priority
    INTO v_next_route, v_next_priority
    FROM perennial_claim_routes r
    CROSS JOIN LATERAL perennial_next_wake_up_route(
        r.workflow_version_id, 'ISOLATED', v_entry.route_id, v_entry.priority, v_run.start_priority
    ) n
    WHERE r.route_id = v_entry.route_id;

    v_new_gen := nextval('perennial_claim_generation');

    UPDATE perennial_wake_up_queue
    SET claim_generation = v_new_gen,
        claimed_at = v_now,
        route_id = v_next_route,
        priority = v_next_priority
    WHERE workflow_run_id = p_workflow_run_id
      AND state = 2;

    RETURN QUERY SELECT 'KEPT_FOR_FRESH_CONFIRMATION'::text, v_new_gen;
END;
$perennial$;

------------------------------------------------------------------------------------------------------------------------
-- The end of the claim lease of a wake-up that never began
------------------------------------------------------------------------------------------------------------------------

-- Gives at most p_batch claimed wake-ups back to waiting whose worker neither began them nor gave a beat for its claim
-- lease, or was declared dead: a dead worker renews no claim. No code of such a run ran, and a begin that comes later
-- finds another claim (LOST_CLAIM). A begun wake-up is left as it is: its child process can still run, so it waits for
-- the death of its worker and the settle span after it.
-- It takes no lock of a run, as the claim takes none. The begin locks the entry before it writes the run, so the read of
-- the run under the lock of the entry sees each begin that this pass can meet. An entry that another session holds is
-- left to the next pass.
-- The permits of all entries go back in one return after the last entry: its stripe locks, in ascending order, are the
-- last locks of the pass.
CREATE FUNCTION perennial_wake_up_claim_expiry_pass(
    p_batch integer
) RETURNS integer
LANGUAGE plpgsql
SET search_path = perennial, pg_temp
AS $perennial$
DECLARE
    v_now timestamptz := perennial_now();
    v_returned integer := 0;
    v_rec record;
    v_entry perennial_wake_up_queue%ROWTYPE;
    v_run_leaf text;
    v_begun boolean;
    -- What the entries that went back held: one element for each entry, in each array.
    v_held_routes integer[] := '{}';
    v_held_queue_stripes smallint[] := '{}';
    v_held_cluster_stripes smallint[] := '{}';
BEGIN
    FOR v_rec IN
        SELECT q.workflow_run_id, q.retention_class_id, q.claim_generation
        FROM perennial_wake_up_queue q
        JOIN perennial_workers w ON w.worker_id = q.worker_id
        WHERE q.worker_id IS NOT NULL
          AND q.state = 2
          AND (w.dead_at IS NOT NULL OR v_now - greatest(q.claimed_at, w.alive_at) >= w.claim_lease)
        ORDER BY q.claimed_at, q.workflow_run_id
    LOOP
        EXIT WHEN v_returned >= p_batch;

        v_run_leaf := perennial_workflow_fact_leaf_name(
            'perennial_workflow_runs', v_rec.retention_class_id, v_rec.workflow_run_id
        );
        CONTINUE WHEN v_run_leaf IS NULL OR to_regclass(format('%I', v_run_leaf)) IS NULL;

        SELECT * INTO v_entry
        FROM perennial_wake_up_queue q
        WHERE q.workflow_run_id = v_rec.workflow_run_id
          AND q.state = 2
          AND q.claim_generation = v_rec.claim_generation
        FOR UPDATE SKIP LOCKED;
        CONTINUE WHEN NOT FOUND;

        EXECUTE format(
            'SELECT wake_up_state = 2 AND wake_up_generation = $3
             FROM %I WHERE id = $1 AND retention_class_id = $2',
            v_run_leaf
        )
        INTO v_begun
        USING v_rec.workflow_run_id, v_rec.retention_class_id, v_rec.claim_generation;
        CONTINUE WHEN v_begun IS DISTINCT FROM false;

        UPDATE perennial_wake_up_queue
        SET state = 1::smallint,
            worker_id = NULL,
            claim_generation = NULL,
            claimed_at = NULL,
            queue_stripe = NULL,
            cluster_stripe = NULL
        WHERE workflow_run_id = v_rec.workflow_run_id
          AND state = 2;

        v_held_routes := array_append(v_held_routes, v_entry.route_id);
        v_held_queue_stripes := array_append(v_held_queue_stripes, v_entry.queue_stripe);
        v_held_cluster_stripes := array_append(v_held_cluster_stripes, v_entry.cluster_stripe);
        PERFORM perennial_owe_notice('perennial_route_' || v_entry.route_id, v_rec.workflow_run_id::text);
        v_returned := v_returned + 1;
    END LOOP;

    PERFORM perennial_return_permits_of_entries(v_held_routes, v_held_queue_stripes, v_held_cluster_stripes);

    RETURN v_returned;
END;
$perennial$;

------------------------------------------------------------------------------------------------------------------------
-- Release of a wake-up that no child process took: no wake-up record
------------------------------------------------------------------------------------------------------------------------

-- A wake-up that no child process took ran no code. There are two kinds:
--   - a fresh-process confirmation (the wake-up after a loss in a reused child process, code 16), claimed or already
--     begun, whose fresh isolated child process never took it (`p_is_confirmation`);
--   - any other wake-up. Its worker begins it before a child process takes it, and then the pools stopped or failed, or
--     too many occupants wait for a seat.
-- The worker that holds the claim releases it with no wake-up record, no feed event and no count change. The begun
-- generation of the run goes back to the generation of its last record, or to none, so no read shows that the wake-up
-- began. The last record of a confirmation is the code-16 record of the loss, so the next begin of the run is again a
-- fresh-process confirmation.
-- The entry goes back to waiting, due at once, with its permits returned, on a route of the run's effective version:
-- the workers of the old version of a run that moved can be gone. A confirmation takes the ISOLATED route, also when the
-- claim took it from the declared route, so a worker with no isolated seat does not claim it again. Any other wake-up
-- keeps the seat that it had. A wake-up that runs no code of its run takes the declared route
-- (`perennial_next_wake_up_runs_no_code`).
-- The begun wake-ups of a dead worker are released by perennial_release_wake_up with a record (code 10): a child process
-- can have run them.
-- Outcomes: RELEASED, ALREADY_ENDED (the run ended: the entry is deleted), LOST_CLAIM, WAKE_UP_ABSENT, RUN_ABSENT.
CREATE FUNCTION perennial_release_unreached_wake_up(
    p_workflow_run_id uuid,
    p_retention_class_id smallint,
    p_worker_id integer,
    p_claim_generation bigint,
    p_is_confirmation boolean
) RETURNS text
LANGUAGE plpgsql
SET search_path = perennial, pg_temp
AS $perennial$
DECLARE
    v_run_leaf text;
    v_wake_leaf text;
    v_run perennial_workflow_runs%ROWTYPE;
    v_entry perennial_wake_up_queue%ROWTYPE;
    v_last_recorded bigint;
    v_next_route integer;
    v_next_priority smallint;
    v_rowcount integer;
    v_now timestamptz;
BEGIN
    v_run_leaf := perennial_workflow_fact_leaf_name(
        'perennial_workflow_runs', p_retention_class_id, p_workflow_run_id
    );
    IF v_run_leaf IS NULL OR to_regclass(format('%I', v_run_leaf)) IS NULL THEN
        RETURN 'RUN_ABSENT';
    END IF;

    EXECUTE format(
        'SELECT * FROM %I WHERE id = $1 AND retention_class_id = $2 FOR UPDATE',
        v_run_leaf
    )
    INTO v_run
    USING p_workflow_run_id, p_retention_class_id;
    GET DIAGNOSTICS v_rowcount = ROW_COUNT;
    IF v_rowcount = 0 THEN
        RETURN 'RUN_ABSENT';
    END IF;

    PERFORM pg_advisory_xact_lock(1213354823, perennial_workflow_run_lock_key(p_workflow_run_id));
    v_now := perennial_clock_timestamp();

    SELECT * INTO v_entry
    FROM perennial_wake_up_queue
    WHERE workflow_run_id = p_workflow_run_id
    FOR UPDATE;
    IF NOT FOUND THEN
        RETURN 'WAKE_UP_ABSENT';
    END IF;

    IF v_entry.state <> 2
       OR v_entry.worker_id IS DISTINCT FROM p_worker_id
       OR v_entry.claim_generation IS DISTINCT FROM p_claim_generation THEN
        RETURN 'LOST_CLAIM';
    END IF;

    IF v_run.state BETWEEN 7 AND 10 OR v_run.ended_at IS NOT NULL THEN
        DELETE FROM perennial_wake_up_queue
        WHERE workflow_run_id = p_workflow_run_id
          AND state = 2;

        PERFORM perennial_return_wake_up_permits(
            v_entry.route_id, v_entry.queue_stripe, v_entry.cluster_stripe
        );

        RETURN 'ALREADY_ENDED';
    END IF;

    IF v_run.wake_up_state = 2
       AND v_run.wake_up_generation = p_claim_generation
       AND v_run.wake_up_worker_id = p_worker_id THEN
        v_wake_leaf := perennial_workflow_fact_leaf_name(
            'perennial_workflow_run_wake_ups', p_retention_class_id, p_workflow_run_id
        );
        IF v_wake_leaf IS NULL OR to_regclass(format('%I', v_wake_leaf)) IS NULL THEN
            RAISE EXCEPTION 'perennial_release_unreached_wake_up: missing wake-up leaf for class % run %',
                p_retention_class_id, p_workflow_run_id;
        END IF;

        EXECUTE format(
            'SELECT max(wake_up_generation) FROM %I
             WHERE workflow_run_id = $1 AND retention_class_id = $2',
            v_wake_leaf
        )
        INTO v_last_recorded
        USING p_workflow_run_id, p_retention_class_id;
        IF p_is_confirmation AND v_last_recorded IS NULL THEN
            RAISE EXCEPTION 'perennial_release_unreached_wake_up: run % generation % is a confirmation with no record of its loss',
                p_workflow_run_id, p_claim_generation;
        END IF;

        EXECUTE format(
            'UPDATE %I
             SET wake_up_state = 1::smallint,
                 wake_up_began_at = NULL,
                 wake_up_worker_id = NULL,
                 wake_up_span_id = NULL,
                 wake_up_generation = $3
             WHERE id = $1 AND retention_class_id = $2',
            v_run_leaf
        )
        USING p_workflow_run_id, p_retention_class_id, v_last_recorded;
    END IF;

    SELECT n.next_route_id, n.next_priority
    INTO v_next_route, v_next_priority
    FROM perennial_next_wake_up_route(
        coalesce(v_run.pending_version_id, v_run.workflow_version_id),
        CASE
            WHEN perennial_next_wake_up_runs_no_code(p_workflow_run_id, v_run.state) THEN 'DECLARED'
            WHEN v_run.wake_up_placement = 2 THEN 'ISOLATED'
            WHEN p_is_confirmation THEN 'ISOLATED'
            ELSE 'AS_THE_ENTRY'
        END,
        v_entry.route_id, v_entry.priority, v_run.start_priority
    ) n;

    UPDATE perennial_wake_up_queue
    SET state = 1::smallint,
        worker_id = NULL,
        claim_generation = NULL,
        claimed_at = NULL,
        queue_stripe = NULL,
        cluster_stripe = NULL,
        route_id = v_next_route,
        priority = v_next_priority,
        due_at = v_now
    WHERE workflow_run_id = p_workflow_run_id
      AND state = 2;

    PERFORM perennial_return_wake_up_permits(
        v_entry.route_id, v_entry.queue_stripe, v_entry.cluster_stripe
    );

    PERFORM perennial_owe_notice('perennial_route_' || v_next_route, p_workflow_run_id::text);
    RETURN 'RELEASED';
END;
$perennial$;

------------------------------------------------------------------------------------------------------------------------
-- Release of a claimed wake-up whose begin did not get the lock of its run
------------------------------------------------------------------------------------------------------------------------

-- Counts a claimed wake-up whose begin the database refused, in the crash count of its run: the count that the ends of
-- wake-ups raise (perennial_release_wake_up). The wake-up never began, so it has no wake-up record, and the run keeps its
-- route. The answer is the count with this wake-up, or NULL when the caller does not hold the claim, or the run has no
-- row. At p_crash_limit nothing is written: the caller quarantines the run in the same transaction in place of the count.
-- A stored count at the limit would stop the run at its next begin as a crash (reason 4) on the ISOLATED route.
-- Below the limit the caller gives the claim back in the same transaction.
-- Lock order: the run row, X(R), the entry.
CREATE FUNCTION perennial_count_refused_wake_up(
    p_workflow_run_id uuid,
    p_retention_class_id smallint,
    p_worker_id integer,
    p_claim_generation bigint,
    p_crash_limit smallint
) RETURNS integer
LANGUAGE plpgsql
SET search_path = perennial, pg_temp
SET lock_timeout = '1s'
AS $perennial$
DECLARE
    v_run_leaf text;
    v_rowcount integer;
    v_crash_count integer;
BEGIN
    v_run_leaf := perennial_workflow_fact_leaf_name(
        'perennial_workflow_runs', p_retention_class_id, p_workflow_run_id
    );
    IF v_run_leaf IS NULL OR to_regclass(format('%I', v_run_leaf)) IS NULL THEN
        RETURN NULL;
    END IF;
    EXECUTE format(
        'SELECT wake_up_crash_count + 1 FROM %I WHERE id = $1 AND retention_class_id = $2 FOR UPDATE',
        v_run_leaf
    )
    INTO v_crash_count
    USING p_workflow_run_id, p_retention_class_id;
    GET DIAGNOSTICS v_rowcount = ROW_COUNT;
    IF v_rowcount = 0 THEN
        RETURN NULL;
    END IF;
    PERFORM pg_advisory_xact_lock(1213354823, perennial_workflow_run_lock_key(p_workflow_run_id));

    PERFORM 1
    FROM perennial_wake_up_queue q
    WHERE q.workflow_run_id = p_workflow_run_id
      AND q.state = 2
      AND q.worker_id = p_worker_id
      AND q.claim_generation = p_claim_generation
    FOR UPDATE;
    IF NOT FOUND THEN
        RETURN NULL;
    END IF;

    IF v_crash_count < p_crash_limit THEN
        EXECUTE format(
            'UPDATE %I SET wake_up_crash_count = $3 WHERE id = $1 AND retention_class_id = $2',
            v_run_leaf
        )
        USING p_workflow_run_id, p_retention_class_id, v_crash_count::smallint;
    END IF;
    RETURN v_crash_count;
END;
$perennial$;

-- Gives the claim of a wake-up back that its worker did not begin, because another session holds the run: the entry waits
-- on its route, due p_due_after from now, and its permits go back. It takes no lock of the run, as the claim took none. The
-- begin of the claim failed, so the run row has nothing of it. The entry itself can be locked too: the wait for it has the
-- bound of the begin.
-- Outcomes: RELEASED, LOST_CLAIM.
CREATE FUNCTION perennial_give_back_unbegun_wake_up(
    p_workflow_run_id uuid,
    p_worker_id integer,
    p_claim_generation bigint,
    p_due_after interval
) RETURNS text
LANGUAGE plpgsql
SET search_path = perennial, pg_temp
SET lock_timeout = '1s'
AS $perennial$
DECLARE
    v_entry perennial_wake_up_queue%ROWTYPE;
BEGIN
    SELECT * INTO v_entry
    FROM perennial_wake_up_queue
    WHERE workflow_run_id = p_workflow_run_id
      AND state = 2
      AND worker_id = p_worker_id
      AND claim_generation = p_claim_generation
    FOR UPDATE;
    IF NOT FOUND THEN
        RETURN 'LOST_CLAIM';
    END IF;

    UPDATE perennial_wake_up_queue
    SET state = 1::smallint,
        worker_id = NULL,
        claim_generation = NULL,
        claimed_at = NULL,
        queue_stripe = NULL,
        cluster_stripe = NULL,
        due_at = perennial_clock_timestamp() + p_due_after
    WHERE workflow_run_id = p_workflow_run_id
      AND state = 2;

    PERFORM perennial_return_wake_up_permits(
        v_entry.route_id, v_entry.queue_stripe, v_entry.cluster_stripe
    );

    PERFORM perennial_owe_notice('perennial_route_' || v_entry.route_id, p_workflow_run_id::text);
    RETURN 'RELEASED';
END;
$perennial$;

------------------------------------------------------------------------------------------------------------------------
-- Single authoritative workflow-run terminalizer
------------------------------------------------------------------------------------------------------------------------

CREATE FUNCTION perennial_end_workflow_run(
    p_workflow_run_id uuid,
    p_retention_class_id smallint,
    p_end_state smallint,
    p_worker_id integer DEFAULT NULL,
    p_wake_up_generation bigint DEFAULT NULL,
    p_steps_recorded integer DEFAULT 0,
    p_result_or_error bytea DEFAULT NULL,
    p_ending_task_policy smallint DEFAULT NULL,
    p_ending_cause smallint DEFAULT 18,
    p_operator_reason text DEFAULT NULL,
    p_event_data bytea DEFAULT NULL,
    p_limit_lock_already_held boolean DEFAULT false,
    p_hook_run_limit_ids integer[] DEFAULT NULL,
    p_hook_limit_key_digests uuid[] DEFAULT NULL,
    p_hook_route_ids integer[] DEFAULT NULL,
    p_hook_route_priorities smallint[] DEFAULT NULL
) RETURNS TABLE (
    write_status text,
    ended_at timestamptz
)
LANGUAGE plpgsql
SET search_path = perennial, pg_temp
AS $perennial$
DECLARE
    v_now timestamptz;
    v_xact_id bigint := pg_current_xact_id()::text::bigint;
    v_run_leaf text;
    v_wake_leaf text;
    v_event_leaf text;
    v_run perennial_workflow_runs%ROWTYPE;
    v_entry perennial_wake_up_queue%ROWTYPE;
    v_has_entry boolean := false;
    v_ended_at timestamptz;
    v_ending_started_at timestamptz;
    v_ending_policy smallint;
    v_ending_cause smallint;
    v_final_result bytea;
    v_event_seq bigint;
    v_event_code smallint := coalesce(p_ending_cause, 18::smallint);
    v_feed_code smallint;
    v_end_kind smallint;
    v_rowcount integer;
    v_child_lock_key integer;
    v_parent_lock_key integer;
    v_parent_leaf text;
    v_parent_state smallint;
    v_parent_version_id integer;
    v_parent_pending_version_id integer;
    v_parent_placement smallint;
    v_parent_start_priority smallint;
    v_parent_limit_id integer;
    v_parent_limit_key uuid;
    v_parent_route_id integer;
    v_parent_priority smallint;
    v_signal_leaf text;
BEGIN
    IF p_end_state IS NULL OR p_end_state NOT BETWEEN 7 AND 10 THEN
        RAISE EXCEPTION 'perennial_end_workflow_run: p_end_state must be in 7..10, got %', p_end_state;
    END IF;

    IF p_result_or_error IS NOT NULL AND p_end_state NOT IN (7, 8) THEN
        RAISE EXCEPTION 'perennial_end_workflow_run: p_result_or_error is allowed only for states 7 or 8';
    END IF;

    IF v_event_code NOT BETWEEN 1 AND 23 THEN
        RAISE EXCEPTION 'perennial_end_workflow_run: p_ending_cause must be in 1..23, got %', v_event_code;
    END IF;

    v_run_leaf := perennial_workflow_fact_leaf_name(
        'perennial_workflow_runs', p_retention_class_id, p_workflow_run_id
    );
    IF v_run_leaf IS NULL OR to_regclass(format('%I', v_run_leaf)) IS NULL THEN
        RETURN QUERY SELECT 'RUN_ABSENT'::text, NULL::timestamptz;
        RETURN;
    END IF;

    -- Lock order step 1: workflow run leaf row FOR UPDATE.
    EXECUTE format(
        'SELECT * FROM %I WHERE id = $1 AND retention_class_id = $2 FOR UPDATE',
        v_run_leaf
    )
    INTO v_run
    USING p_workflow_run_id, p_retention_class_id;
    GET DIAGNOSTICS v_rowcount = ROW_COUNT;
    IF v_rowcount = 0 THEN
        RETURN QUERY SELECT 'RUN_ABSENT'::text, NULL::timestamptz;
        RETURN;
    END IF;

    -- Lock order step 2: workflow run advisory locks in namespace 1213354823 in ascending key order.
    -- When ending a child workflow run, take X(child) and S(parent) before 1213354828 and before
    -- any in-flight row lock so parent inbox delivery and wake-up arming commit atomically.
    v_child_lock_key := perennial_workflow_run_lock_key(p_workflow_run_id);
    IF v_run.parent_workflow_run_id IS NOT NULL THEN
        v_parent_lock_key := perennial_workflow_run_lock_key(v_run.parent_workflow_run_id);
        IF v_parent_lock_key < v_child_lock_key THEN
            PERFORM pg_advisory_xact_lock_shared(1213354823, v_parent_lock_key);
            PERFORM pg_advisory_xact_lock(1213354823, v_child_lock_key);
        ELSIF v_parent_lock_key > v_child_lock_key THEN
            PERFORM pg_advisory_xact_lock(1213354823, v_child_lock_key);
            PERFORM pg_advisory_xact_lock_shared(1213354823, v_parent_lock_key);
        ELSE
            PERFORM pg_advisory_xact_lock(1213354823, v_child_lock_key);
        END IF;
    ELSE
        PERFORM pg_advisory_xact_lock(1213354823, v_child_lock_key);
    END IF;
    v_now := perennial_clock_timestamp();

    IF v_run.state BETWEEN 7 AND 10 THEN
        IF v_run.state = p_end_state THEN
            RETURN QUERY SELECT 'ALREADY_ENDED'::text, v_run.ended_at;
        ELSE
            RETURN QUERY SELECT 'ALREADY_ENDED_OTHER_STATE'::text, v_run.ended_at;
        END IF;
        RETURN;
    END IF;

    IF p_wake_up_generation IS NOT NULL THEN
        IF v_run.wake_up_state <> 2
           OR v_run.wake_up_generation IS DISTINCT FROM p_wake_up_generation
           OR (p_worker_id IS NOT NULL AND v_run.wake_up_worker_id IS DISTINCT FROM p_worker_id) THEN
            RETURN QUERY SELECT 'LOST_CLAIM'::text, NULL::timestamptz;
            RETURN;
        END IF;
    END IF;

    -- Lock order step 3: limit key advisory locks (1213354828) before any in-flight row lock: the run's own
    -- key and the keys of its limited run hook targets (p_hook_run_limit_ids with p_hook_limit_key_digests, by
    -- position), in ascending second key. With p_limit_lock_already_held the caller holds all of them.
    IF cardinality(coalesce(p_hook_run_limit_ids, '{}'::integer[]))
       <> cardinality(coalesce(p_hook_limit_key_digests, '{}'::uuid[])) THEN
        RAISE EXCEPTION 'perennial_end_workflow_run: % hook limit ids with % key digests',
            cardinality(p_hook_run_limit_ids), cardinality(p_hook_limit_key_digests);
    END IF;
    IF NOT coalesce(p_limit_lock_already_held, false) THEN
        PERFORM pg_advisory_xact_lock(1213354828, k.lock_key)
        FROM (
            SELECT DISTINCT perennial_run_limit_lock_key(l.run_limit_id, l.key_digest) AS lock_key
            FROM (
                SELECT v_run.run_limit_id AS run_limit_id, v_run.limit_key_digest AS key_digest
                WHERE v_run.run_limit_id IS NOT NULL
                UNION ALL
                SELECT u.run_limit_id, u.key_digest
                FROM unnest(coalesce(p_hook_run_limit_ids, '{}'::integer[]),
                            coalesce(p_hook_limit_key_digests, '{}'::uuid[])) AS u(run_limit_id, key_digest)
            ) l
            ORDER BY 1
        ) k;
    END IF;

    -- The route pairs of the run hook targets (route, priority), before any row that a send can wait for (the
    -- idempotency key row below): the hook starts after this function insert their runs on these routes.
    IF cardinality(coalesce(p_hook_route_ids, '{}'::integer[]))
       <> cardinality(coalesce(p_hook_route_priorities, '{}'::smallint[])) THEN
        RAISE EXCEPTION 'perennial_end_workflow_run: % hook routes with % priorities',
            cardinality(p_hook_route_ids), cardinality(p_hook_route_priorities);
    END IF;
    INSERT INTO perennial_route_priorities (route_id, priority)
    SELECT DISTINCT u.route_id, u.priority
    FROM unnest(coalesce(p_hook_route_ids, '{}'::integer[]),
                coalesce(p_hook_route_priorities, '{}'::smallint[])) AS u(route_id, priority)
    ORDER BY 1, 2
    ON CONFLICT (route_id, priority) DO NOTHING;

    SELECT * INTO v_entry
    FROM perennial_wake_up_queue
    WHERE workflow_run_id = p_workflow_run_id
    FOR UPDATE;
    v_has_entry := FOUND;

    IF p_wake_up_generation IS NOT NULL THEN
        IF NOT v_has_entry
           OR v_entry.state <> 2
           OR v_entry.claim_generation IS DISTINCT FROM p_wake_up_generation
           OR (p_worker_id IS NOT NULL AND v_entry.worker_id IS DISTINCT FROM p_worker_id) THEN
            RETURN QUERY SELECT 'LOST_CLAIM'::text, NULL::timestamptz;
            RETURN;
        END IF;
    END IF;

    v_ended_at := greatest(v_now, v_run.started_at, coalesce(v_run.wake_up_began_at, v_now));

    -- The cause of the end event: it is never 'ended' (18), which names no end cause. A run that went through
    -- ending carries the cause that entered it (stored on the run row). A run that ended with no ending ends by its
    -- own return (8).
    v_feed_code := v_event_code;
    IF v_event_code = 18 THEN
        v_feed_code := coalesce(v_run.ending_cause, 8::smallint);
    END IF;

    IF v_run.ending_started_at IS NOT NULL THEN
        v_ending_started_at := v_run.ending_started_at;
        v_ending_policy := v_run.ending_task_policy;
        v_ending_cause := v_run.ending_cause;
    ELSIF p_end_state = 9 AND v_run.end_window_ends_at IS NULL THEN
        v_ending_started_at := v_ended_at;
        v_ending_policy := coalesce(p_ending_task_policy, 2::smallint);
        v_ending_cause := v_feed_code;
    ELSIF p_ending_task_policy IS NOT NULL THEN
        v_ending_started_at := v_ended_at;
        v_ending_policy := p_ending_task_policy;
        v_ending_cause := v_feed_code;
    ELSE
        v_ending_started_at := NULL;
        v_ending_policy := NULL;
        v_ending_cause := NULL;
    END IF;

    -- An end to cancelled (9) or expired (10) that creates its own ending has no cause to store when the caller names
    -- none: the default 18 stands for "the cause of the run's ending", and this run has no ending. The pair would
    -- fail perennial_workflow_runs_ending_cause_shape, so the call is refused before it writes the run, with SQLSTATE
    -- 22H01 (the Rust side maps it to a named error).
    IF p_end_state IN (9, 10)
       AND v_event_code = 18
       AND v_run.ending_started_at IS NULL
       AND v_ending_started_at IS NOT NULL THEN
        RAISE EXCEPTION 'perennial_end_workflow_run: run % ends in state % with no ending cause: it is not ending and p_ending_cause is the default 18',
            p_workflow_run_id, p_end_state
            USING ERRCODE = '22H01';
    END IF;

    v_final_result := CASE
        WHEN p_end_state IN (7, 8) THEN coalesce(p_result_or_error, v_run.result_or_error)
        ELSE NULL::bytea
    END;

    IF v_run.quarantine_reason IS NOT NULL THEN
        -- Qualified: an output column of the function may share a column name.
        DELETE FROM perennial_workflow_run_quarantines q
        WHERE q.quarantine_reason = v_run.quarantine_reason
          AND q.workflow_version_id = v_run.workflow_version_id
          AND q.quarantined_at = v_run.quarantined_at
          AND q.workflow_run_id = v_run.id;
    END IF;

    EXECUTE format(
        'UPDATE %I
         SET state = $3,
             state_change_seq = state_change_seq + 1,
             ended_at = $4,
             ended_xact_id = $5,
             ending_started_at = $6,
             ending_task_policy = $7,
             ending_cause = $9,
             pause_reason = NULL,
             pause_event_seq = NULL,
             quarantine_reason = NULL,
             quarantine_detail = NULL,
             quarantine_event_seq = NULL,
             quarantined_at = NULL,
             intended_end = NULL,
             pending_version_id = NULL,
             wake_up_state = 1::smallint,
             wake_up_began_at = NULL,
             wake_up_worker_id = NULL,
             wake_up_span_id = NULL,
             -- The place still names its holder: it moves on further down in this transaction.
             limit_place_taken_at = CASE WHEN run_limit_id IS NOT NULL THEN (
                 SELECT p.taken_from FROM perennial_run_limit_places p
                 WHERE p.holder_id = $1 AND p.taken_from <= $4
             ) END,
             result_or_error = $8
         WHERE id = $1 AND retention_class_id = $2',
        v_run_leaf
    )
    USING
        p_workflow_run_id,
        p_retention_class_id,
        p_end_state,
        v_ended_at,
        v_xact_id,
        v_ending_started_at,
        v_ending_policy,
        v_final_result,
        v_ending_cause;

    -- When ended by an active wake-up, record the wake-up fact and feed event (kind 7) atomically.
    IF v_run.wake_up_state = 2
       AND v_run.wake_up_generation IS NOT NULL
       AND v_run.wake_up_worker_id IS NOT NULL THEN
        v_wake_leaf := perennial_workflow_fact_leaf_name(
            'perennial_workflow_run_wake_ups', p_retention_class_id, p_workflow_run_id
        );
        IF v_wake_leaf IS NULL OR to_regclass(format('%I', v_wake_leaf)) IS NULL THEN
            RAISE EXCEPTION 'perennial_end_workflow_run: missing wake-up leaf for class % run %',
                p_retention_class_id, p_workflow_run_id;
        END IF;

        EXECUTE format(
            'WITH wu AS (
                INSERT INTO %I (
                    workflow_run_id, wake_up_generation, began_at, ended_at,
                    worker_id, steps_recorded, exit_value, ended_how,
                    exit_kind, retention_class_id, span_id
                )
                VALUES ($1, $2, $3, $4, $5, $6, NULL, 4::smallint, NULL, $7, $9)
                RETURNING workflow_run_id, wake_up_generation, began_at, ended_at,
                          worker_id, steps_recorded, exit_value, ended_how, exit_kind
            )
            INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events)
            SELECT
                $8,
                nextval(''perennial_feed_pending_seq''),
                1::smallint,
                perennial_feed_event(
                    7::smallint,
                    wu.workflow_run_id,
                    NULL::uuid,
                    wu.ended_how,
                    wu.exit_kind,
                    wu.wake_up_generation,
                    wu.ended_at,
                    timestamptz_send(wu.began_at)
                        || int4send(wu.worker_id)
                        || int4send(wu.steps_recorded)
                        || int4send(coalesce(wu.exit_value, 0)),
                    NULL::text
                )
            FROM wu',
            v_wake_leaf
        )
        USING
            p_workflow_run_id,
            v_run.wake_up_generation,
            v_run.wake_up_began_at,
            v_ended_at,
            v_run.wake_up_worker_id,
            greatest(coalesce(p_steps_recorded, 0), 0),
            p_retention_class_id,
            v_xact_id,
            v_run.wake_up_span_id;
    END IF;

    -- Record the terminal workflow run event and feed event (kind 8) in one statement.
    v_event_leaf := perennial_workflow_fact_leaf_name(
        'perennial_workflow_run_events', p_retention_class_id, p_workflow_run_id
    );
    IF v_event_leaf IS NULL OR to_regclass(format('%I', v_event_leaf)) IS NULL THEN
        RAISE EXCEPTION 'perennial_end_workflow_run: missing event leaf for class % run %',
            p_retention_class_id, p_workflow_run_id;
    END IF;

    v_event_seq := nextval('perennial_workflow_run_event_seq');

    EXECUTE format(
        'WITH ev AS (
            INSERT INTO %I (
                workflow_run_id, seq, at, step_seq, kind, code,
                retention_class_id, data, operator_reason
            )
            VALUES ($1, $2, $3, NULL, 1::smallint, $4, $5, $6, $7)
            RETURNING workflow_run_id, seq, at, step_seq, kind, code, data, operator_reason
        )
        INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events)
        SELECT
            $8,
            nextval(''perennial_feed_pending_seq''),
            1::smallint,
            perennial_feed_event(
                8::smallint,
                ev.workflow_run_id,
                NULL::uuid,
                ev.kind,
                $10::smallint,
                ev.seq,
                ev.at,
                perennial_feed_workflow_event_data(ev.data, ev.step_seq, $9::smallint),
                ev.operator_reason
            )
        FROM ev',
        v_event_leaf
    )
    USING
        p_workflow_run_id,
        v_event_seq,
        v_ended_at,
        v_event_code,
        p_retention_class_id,
        p_event_data,
        p_operator_reason,
        v_xact_id,
        p_end_state,
        v_feed_code;

    -- Each signal that no wait consumed gets one event "signal not consumed" (kind 4) with its feed event:
    -- data holds the signal name id, the signal_seq and the dedup digest. The buffer limits bound the rows.
    v_signal_leaf := perennial_workflow_fact_leaf_name(
        'perennial_workflow_run_signals', p_retention_class_id, p_workflow_run_id
    );
    IF v_signal_leaf IS NOT NULL AND to_regclass(format('%I', v_signal_leaf)) IS NOT NULL THEN
        EXECUTE format(
            'WITH ev AS (
                INSERT INTO %I (
                    workflow_run_id, seq, at, step_seq, kind, code,
                    retention_class_id, data, operator_reason
                )
                SELECT s.workflow_run_id, nextval(''perennial_workflow_run_event_seq''),
                       greatest($3, s.arrived_at + interval ''1 microsecond''), NULL,
                       4::smallint, NULL, $2,
                       int4send(s.signal_name_id) || int8send(s.signal_seq) || uuid_send(s.dedup_digest),
                       NULL
                FROM %I s
                WHERE s.workflow_run_id = $1 AND s.retention_class_id = $2
                  AND s.consumed_by_step_seq IS NULL
                ORDER BY s.signal_seq
                RETURNING workflow_run_id, seq, at, step_seq, kind, code, data, operator_reason
            )
            INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events)
            SELECT
                $4,
                nextval(''perennial_feed_pending_seq''),
                1::smallint,
                perennial_feed_event(
                    8::smallint,
                    ev.workflow_run_id,
                    NULL::uuid,
                    ev.kind,
                    ev.code,
                    ev.seq,
                    ev.at,
                    perennial_feed_workflow_event_data(ev.data, ev.step_seq, 0::smallint),
                    ev.operator_reason
                )
            FROM ev',
            v_event_leaf,
            v_signal_leaf
        )
        USING p_workflow_run_id, p_retention_class_id, v_ended_at, v_xact_id;
    END IF;

    -- Clean up live workflow-owned in-flight rows.
    DELETE FROM perennial_workflow_run_inbox
    WHERE workflow_run_id = p_workflow_run_id;

    DELETE FROM perennial_workflow_run_open_waits
    WHERE workflow_run_id = p_workflow_run_id;

    DELETE FROM perennial_workflow_run_wait_answers
    WHERE workflow_run_id = p_workflow_run_id;

    DELETE FROM perennial_workflow_run_ready_steps
    WHERE workflow_run_id = p_workflow_run_id;

    DELETE FROM perennial_run_change_waiters
    WHERE waiter_run_id = p_workflow_run_id;

    IF v_has_entry THEN
        DELETE FROM perennial_wake_up_queue
        WHERE workflow_run_id = p_workflow_run_id;

        PERFORM perennial_return_wake_up_permits(
            v_entry.route_id, v_entry.queue_stripe, v_entry.cluster_stripe
        );
    END IF;

    -- Transition workflow idempotency key (including Once.forever: keep IS NULL -> 'infinity').
    IF v_run.key_digest IS NOT NULL THEN
        v_end_kind := (p_end_state - 6)::smallint;
        UPDATE perennial_idempotency_keys k
        SET state = 2::smallint,
            end_kind = v_end_kind,
            expires_at = CASE
                WHEN k.keep IS NULL THEN 'infinity'::timestamptz
                ELSE v_ended_at + k.keep
            END
        WHERE k.key_digest = v_run.key_digest
          AND k.subject_id = p_workflow_run_id
          AND k.subject_kind = 2
          AND k.state = 1;
    END IF;

    -- Release run-limit place or waiter (state-7 arriving runs held neither).
    IF v_run.run_limit_id IS NOT NULL THEN
        IF v_has_entry AND v_entry.state = 6 THEN
            PERFORM perennial_run_limit_remove_waiter_locked(
                v_run.run_limit_id, v_run.limit_key_digest, p_workflow_run_id
            );
        ELSIF NOT (v_has_entry AND v_entry.state = 7) THEN
            PERFORM perennial_run_limit_move_place_locked(
                v_run.run_limit_id, v_run.limit_key_digest, p_workflow_run_id
            );
        END IF;
    END IF;

    -- Atomic child-to-parent inbox delivery and wake-up arming in the same transaction.
    IF v_run.parent_workflow_run_id IS NOT NULL AND v_run.parent_step_seq IS NOT NULL THEN
        v_parent_leaf := perennial_workflow_fact_leaf_name(
            'perennial_workflow_runs', p_retention_class_id, v_run.parent_workflow_run_id
        );
        IF v_parent_leaf IS NOT NULL AND to_regclass(format('%I', v_parent_leaf)) IS NOT NULL THEN
            EXECUTE format(
                'SELECT state, workflow_version_id, pending_version_id,
                        wake_up_placement, start_priority, run_limit_id, limit_key_digest
                 FROM %I WHERE id = $1 AND retention_class_id = $2',
                v_parent_leaf
            )
            INTO
                v_parent_state,
                v_parent_version_id,
                v_parent_pending_version_id,
                v_parent_placement,
                v_parent_start_priority,
                v_parent_limit_id,
                v_parent_limit_key
            USING v_run.parent_workflow_run_id, p_retention_class_id;
            GET DIAGNOSTICS v_rowcount = ROW_COUNT;

            IF v_rowcount > 0 AND v_parent_state NOT IN (7, 8, 9, 10) THEN
                INSERT INTO perennial_workflow_run_inbox (
                    workflow_run_id, seq, other_run_id, signal_seq, step_seq,
                    kind, outcome_kind, command, fact_kind, ending_task_policy
                )
                VALUES (
                    v_run.parent_workflow_run_id,
                    nextval('perennial_workflow_run_inbox_seq'),
                    NULL,
                    NULL,
                    v_run.parent_step_seq,
                    3::smallint,
                    CASE WHEN p_end_state = 7 THEN 1::smallint ELSE 2::smallint END,
                    NULL,
                    NULL,
                    NULL
                );

                IF v_parent_state IN (1, 2, 4) THEN
                    v_parent_route_id := NULL;
                    v_parent_priority := NULL;
                    SELECT r.route_id, coalesce(v_parent_start_priority, v.wake_up_priority)
                    INTO v_parent_route_id, v_parent_priority
                    FROM perennial_workflow_versions v
                    JOIN perennial_claim_routes r
                      ON r.kind = 2
                     AND r.workflow_version_id = v.workflow_version_id
                     AND r.queue_id = v.wake_up_queue_id
                     AND r.execution_mode = CASE
                         WHEN v_parent_placement = 2 THEN 1::smallint
                         ELSE v.execution_mode
                     END
                    WHERE v.workflow_version_id = coalesce(v_parent_pending_version_id, v_parent_version_id);

                    IF v_parent_route_id IS NOT NULL THEN
                        PERFORM perennial_arm_wake_up(
                            v_run.parent_workflow_run_id,
                            p_retention_class_id,
                            v_parent_route_id,
                            v_parent_priority,
                            v_now,
                            v_parent_limit_id,
                            v_parent_limit_key
                        );
                    END IF;
                END IF;
            END IF;
        END IF;
    END IF;

    -- Separate statement after terminal write so READ COMMITTED sees newly committed change waiters
    -- across all watched fact kinds (end, state, published values).
    INSERT INTO perennial_run_change_notices (
        target_id, noticed_at, value_name_id, target_kind, fact_kind
    )
    SELECT DISTINCT w.target_id, v_ended_at, w.value_name_id, 2::smallint, w.fact_kind
    FROM perennial_run_change_waiters w
    WHERE w.target_id = p_workflow_run_id
      AND w.target_kind = 2
    ON CONFLICT (target_id, fact_kind, value_name_id) DO NOTHING;

    PERFORM perennial_owe_run_change(p_workflow_run_id);

    PERFORM perennial_owe_notice('run_done', p_workflow_run_id::text);

    RETURN QUERY SELECT 'ENDED'::text, v_ended_at;
END;
$perennial$;

------------------------------------------------------------------------------------------------------------------------
-- Quarantine helper for live workflow runs (builder/code/replay/deploy refusals)
------------------------------------------------------------------------------------------------------------------------

-- p_steps_recorded: the steps that the wake-up recorded, as its engine counted them. NULL: no engine reported a count,
-- and the record of the begun wake-up gets the count of perennial_steps_recorded_since.
-- p_crash_limit: quarantine the run only when this wake-up brings its crash count to this limit. Else nothing is written,
-- and the answer is BELOW_THE_CRASH_LIMIT. NULL: the reason quarantines the run at any count.
CREATE FUNCTION perennial_quarantine_workflow_run(
    p_workflow_run_id uuid,
    p_retention_class_id smallint,
    p_quarantine_reason smallint,
    p_quarantine_detail bytea,
    p_worker_id integer DEFAULT NULL,
    p_claim_generation bigint DEFAULT NULL,
    p_steps_recorded integer DEFAULT NULL,
    p_event_data bytea DEFAULT NULL,
    p_crash_limit smallint DEFAULT NULL
) RETURNS TABLE (
    write_status text,
    run_state smallint,
    quarantine_event_seq bigint,
    quarantined_at timestamptz
)
LANGUAGE plpgsql
SET search_path = perennial, pg_temp
AS $perennial$
DECLARE
    v_now timestamptz;
    v_xact_id bigint := pg_current_xact_id()::text::bigint;
    v_run_leaf text;
    v_wake_leaf text;
    v_event_leaf text;
    v_run perennial_workflow_runs%ROWTYPE;
    v_entry perennial_wake_up_queue%ROWTYPE;
    v_has_entry boolean := false;
    v_q_state smallint;
    v_q_seq bigint;
    v_ended_at timestamptz;
    v_timer timestamptz;
    v_next_route integer;
    v_next_priority smallint;
    v_rowcount integer;
BEGIN
    IF p_quarantine_reason IS NULL OR p_quarantine_reason NOT BETWEEN 1 AND 25 THEN
        RAISE EXCEPTION 'perennial_quarantine_workflow_run: invalid quarantine_reason %', p_quarantine_reason;
    END IF;
    IF p_quarantine_detail IS NULL OR octet_length(p_quarantine_detail) NOT BETWEEN 1 AND 65536 THEN
        RAISE EXCEPTION 'perennial_quarantine_workflow_run: quarantine_detail must be 1..65536 bytes';
    END IF;

    v_run_leaf := perennial_workflow_fact_leaf_name(
        'perennial_workflow_runs', p_retention_class_id, p_workflow_run_id
    );
    IF v_run_leaf IS NULL OR to_regclass(format('%I', v_run_leaf)) IS NULL THEN
        RETURN QUERY SELECT 'RUN_ABSENT'::text, NULL::smallint, NULL::bigint, NULL::timestamptz;
        RETURN;
    END IF;

    EXECUTE format(
        'SELECT * FROM %I WHERE id = $1 AND retention_class_id = $2 FOR UPDATE',
        v_run_leaf
    )
    INTO v_run
    USING p_workflow_run_id, p_retention_class_id;
    GET DIAGNOSTICS v_rowcount = ROW_COUNT;
    IF v_rowcount = 0 THEN
        RETURN QUERY SELECT 'RUN_ABSENT'::text, NULL::smallint, NULL::bigint, NULL::timestamptz;
        RETURN;
    END IF;

    PERFORM pg_advisory_xact_lock(1213354823, perennial_workflow_run_lock_key(p_workflow_run_id));
    v_now := perennial_clock_timestamp();

    IF v_run.state BETWEEN 7 AND 10 THEN
        RETURN QUERY SELECT 'ALREADY_ENDED'::text, v_run.state, NULL::bigint, NULL::timestamptz;
        RETURN;
    END IF;

    IF v_run.state IN (3, 5, 6) THEN
        RETURN QUERY SELECT 'ALREADY_QUARANTINED'::text, v_run.state, v_run.quarantine_event_seq,
            v_run.quarantined_at;
        RETURN;
    END IF;

    IF p_claim_generation IS NOT NULL THEN
        IF v_run.wake_up_state <> 2
           OR v_run.wake_up_generation IS DISTINCT FROM p_claim_generation
           OR (p_worker_id IS NOT NULL AND v_run.wake_up_worker_id IS DISTINCT FROM p_worker_id) THEN
            RETURN QUERY SELECT 'LOST_CLAIM'::text, NULL::smallint, NULL::bigint, NULL::timestamptz;
            RETURN;
        END IF;
    END IF;

    SELECT * INTO v_entry
    FROM perennial_wake_up_queue
    WHERE workflow_run_id = p_workflow_run_id
    FOR UPDATE;
    v_has_entry := FOUND;

    IF p_claim_generation IS NOT NULL THEN
        IF NOT v_has_entry
           OR v_entry.state <> 2
           OR v_entry.claim_generation IS DISTINCT FROM p_claim_generation
           OR (p_worker_id IS NOT NULL AND v_entry.worker_id IS DISTINCT FROM p_worker_id) THEN
            RETURN QUERY SELECT 'LOST_CLAIM'::text, NULL::smallint, NULL::bigint, NULL::timestamptz;
            RETURN;
        END IF;
    END IF;

    -- The count that the caller read at the begin of its wake-up can be old: a resume, or the ending of the run, that came
    -- while the wake-up ran set it to 0. A wake-up that began before the ending of its run does not count, by the rule of
    -- perennial_release_wake_up, so the ending goes on.
    IF p_crash_limit IS NOT NULL
       AND (
           v_run.wake_up_crash_count + 1 < p_crash_limit
           OR NOT (v_run.ending_started_at IS NULL OR v_run.wake_up_began_at >= v_run.ending_started_at)
       ) THEN
        RETURN QUERY SELECT 'BELOW_THE_CRASH_LIMIT'::text, v_run.state, NULL::bigint, NULL::timestamptz;
        RETURN;
    END IF;

    v_q_state := CASE v_run.state
        WHEN 1 THEN 3::smallint
        WHEN 2 THEN 6::smallint
        ELSE 5::smallint
    END;

    -- Only the crash limit (4), an unreadable record (7), a wake-up end not recorded (9) and a refused statement (17)
    -- stop a paused or an ending run; every other reason stops an active run only. The caller treats this answer as a
    -- defect.
    IF v_q_state IN (5, 6) AND p_quarantine_reason NOT IN (4, 7, 9, 17) THEN
        RETURN QUERY SELECT 'REASON_NOT_ALLOWED_IN_STATE'::text, v_run.state, NULL::bigint, NULL::timestamptz;
        RETURN;
    END IF;

    v_q_seq := nextval('perennial_workflow_run_event_seq');

    v_event_leaf := perennial_workflow_fact_leaf_name(
        'perennial_workflow_run_events', p_retention_class_id, p_workflow_run_id
    );
    IF v_event_leaf IS NULL OR to_regclass(format('%I', v_event_leaf)) IS NULL THEN
        RAISE EXCEPTION 'perennial_quarantine_workflow_run: missing event leaf for class % run %',
            p_retention_class_id, p_workflow_run_id;
    END IF;

    EXECUTE format(
        'WITH ev AS (
            INSERT INTO %I (
                workflow_run_id, seq, at, step_seq, kind, code,
                retention_class_id, data, operator_reason
            )
            VALUES ($1, $2, $3, NULL, 2::smallint, $4, $5, $6, NULL)
            RETURNING workflow_run_id, seq, at, step_seq, kind, code, data, operator_reason
        )
        INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events)
        SELECT
            $7,
            nextval(''perennial_feed_pending_seq''),
            1::smallint,
            perennial_feed_event(
                8::smallint,
                ev.workflow_run_id,
                NULL::uuid,
                ev.kind,
                ev.code,
                ev.seq,
                ev.at,
                perennial_feed_workflow_event_data(ev.data, ev.step_seq, 0::smallint),
                ev.operator_reason
            )
        FROM ev',
        v_event_leaf
    )
    USING
        p_workflow_run_id,
        v_q_seq,
        v_now,
        p_quarantine_reason,
        p_retention_class_id,
        p_event_data,
        v_xact_id;

    IF v_run.wake_up_state = 2
       AND v_run.wake_up_generation IS NOT NULL
       AND v_run.wake_up_worker_id IS NOT NULL THEN
        v_ended_at := greatest(v_now, v_run.wake_up_began_at);

        v_wake_leaf := perennial_workflow_fact_leaf_name(
            'perennial_workflow_run_wake_ups', p_retention_class_id, p_workflow_run_id
        );
        IF v_wake_leaf IS NULL OR to_regclass(format('%I', v_wake_leaf)) IS NULL THEN
            RAISE EXCEPTION 'perennial_quarantine_workflow_run: missing wake-up leaf for class % run %',
                p_retention_class_id, p_workflow_run_id;
        END IF;

        EXECUTE format(
            'WITH wu AS (
                INSERT INTO %I (
                    workflow_run_id, wake_up_generation, began_at, ended_at,
                    worker_id, steps_recorded, exit_value, ended_how,
                    exit_kind, retention_class_id, span_id
                )
                VALUES ($1, $2, $3, $4, $5, $6, NULL, 5::smallint, NULL, $7, $9)
                RETURNING workflow_run_id, wake_up_generation, began_at, ended_at,
                          worker_id, steps_recorded, exit_value, ended_how, exit_kind
            )
            INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events)
            SELECT
                $8,
                nextval(''perennial_feed_pending_seq''),
                1::smallint,
                perennial_feed_event(
                    7::smallint,
                    wu.workflow_run_id,
                    NULL::uuid,
                    wu.ended_how,
                    wu.exit_kind,
                    wu.wake_up_generation,
                    wu.ended_at,
                    timestamptz_send(wu.began_at)
                        || int4send(wu.worker_id)
                        || int4send(wu.steps_recorded)
                        || int4send(coalesce(wu.exit_value, 0)),
                    NULL::text
                )
            FROM wu',
            v_wake_leaf
        )
        USING
            p_workflow_run_id,
            v_run.wake_up_generation,
            v_run.wake_up_began_at,
            v_ended_at,
            v_run.wake_up_worker_id,
            coalesce(
                p_steps_recorded,
                perennial_steps_recorded_since(
                    p_workflow_run_id, p_retention_class_id, v_run.segment_first_seq, v_run.wake_up_began_at
                )
            ),
            p_retention_class_id,
            v_xact_id,
            v_run.wake_up_span_id;
    END IF;

    EXECUTE format(
        'UPDATE %I
         SET state = $3,
             state_change_seq = state_change_seq + 1,
             quarantine_reason = $4,
             quarantine_detail = $5,
             quarantine_event_seq = $6,
             quarantined_at = $7,
             wake_up_state = 1::smallint,
             wake_up_began_at = NULL,
             wake_up_worker_id = NULL,
             wake_up_span_id = NULL,
             wake_up_placement = CASE WHEN $4 = 4 THEN 2::smallint ELSE wake_up_placement END
         WHERE id = $1 AND retention_class_id = $2',
        v_run_leaf
    )
    USING
        p_workflow_run_id,
        p_retention_class_id,
        v_q_state,
        p_quarantine_reason,
        p_quarantine_detail,
        v_q_seq,
        v_now;

    INSERT INTO perennial_workflow_run_quarantines (
        workflow_run_id, quarantined_at, quarantine_event_seq,
        workflow_version_id, quarantine_reason, retention_class_id
    )
    VALUES (
        p_workflow_run_id, v_now, v_q_seq,
        v_run.workflow_version_id, p_quarantine_reason, p_retention_class_id
    );

    v_timer := least(v_run.deadline, v_run.end_window_ends_at);

    IF v_has_entry THEN
        IF v_q_state IN (3, 6) AND v_timer IS NOT NULL THEN
            -- The entry of the timer waits on the route of the effective version: after a move, workers of the old
            -- version can be gone when the timer passes. It takes the declared route: that wake-up only moves the run to
            -- its ending.
            SELECT n.next_route_id, n.next_priority
            INTO v_next_route, v_next_priority
            FROM perennial_next_wake_up_route(
                coalesce(v_run.pending_version_id, v_run.workflow_version_id),
                'DECLARED',
                v_entry.route_id,
                v_entry.priority,
                v_run.start_priority
            ) n;

            UPDATE perennial_wake_up_queue
            SET state = 1::smallint,
                worker_id = NULL,
                claim_generation = NULL,
                claimed_at = NULL,
                queue_stripe = NULL,
                cluster_stripe = NULL,
                route_id = v_next_route,
                priority = v_next_priority,
                due_at = v_timer
            WHERE workflow_run_id = p_workflow_run_id;

            PERFORM perennial_owe_notice('perennial_route_' || v_next_route, p_workflow_run_id::text);

            IF v_entry.state = 2 THEN
                PERFORM perennial_return_wake_up_permits(
                    v_entry.route_id, v_entry.queue_stripe, v_entry.cluster_stripe
                );
            END IF;
        ELSE
            DELETE FROM perennial_wake_up_queue
            WHERE workflow_run_id = p_workflow_run_id;

            IF v_entry.state = 2 THEN
                PERFORM perennial_return_wake_up_permits(
                    v_entry.route_id, v_entry.queue_stripe, v_entry.cluster_stripe
                );
            END IF;
        END IF;
    END IF;

    INSERT INTO perennial_run_change_notices (
        target_id, noticed_at, value_name_id, target_kind, fact_kind
    )
    SELECT DISTINCT w.target_id, v_now, 0, 2::smallint, 2::smallint
    FROM perennial_run_change_waiters w
    WHERE w.target_id = p_workflow_run_id
      AND w.target_kind = 2
      AND w.fact_kind = 2
    ON CONFLICT (target_id, fact_kind, value_name_id) DO NOTHING;

    PERFORM perennial_owe_run_change(p_workflow_run_id);

    RETURN QUERY SELECT 'QUARANTINED'::text, v_q_state, v_q_seq, v_now;
END;
$perennial$;

------------------------------------------------------------------------------------------------------------------------
-- Ending-state transition helper (state 1/2 -> state 4 ENDING with paired workflow event + feed row)
------------------------------------------------------------------------------------------------------------------------

-- p_run_locked_at: the time that a caller read under the run lock, when the caller holds the lock and writes rows of its
-- own in the same operation (a wake-up). NULL: this function reads the time after it takes the lock.
CREATE FUNCTION perennial_enter_workflow_ending(
    p_workflow_run_id uuid,
    p_retention_class_id smallint,
    p_intended_end smallint,
    p_ending_task_policy smallint,
    p_cause smallint,
    p_result_or_error bytea DEFAULT NULL,
    p_operator_reason text DEFAULT NULL,
    p_event_data bytea DEFAULT NULL,
    p_run_locked_at timestamptz DEFAULT NULL
) RETURNS text
LANGUAGE plpgsql
SET search_path = perennial, pg_temp
AS $perennial$
DECLARE
    v_now timestamptz;
    v_xact_id bigint := pg_current_xact_id()::text::bigint;
    v_run_leaf text;
    v_event_leaf text;
    v_run perennial_workflow_runs%ROWTYPE;
    v_event_seq bigint;
    v_rowcount integer;
BEGIN
    IF p_intended_end IS NULL OR p_intended_end NOT BETWEEN 7 AND 10 THEN
        RAISE EXCEPTION 'perennial_enter_workflow_ending: intended_end must be in 7..10, got %', p_intended_end;
    END IF;
    IF p_ending_task_policy IS NULL OR p_ending_task_policy NOT IN (1, 2) THEN
        RAISE EXCEPTION 'perennial_enter_workflow_ending: ending_task_policy must be 1 or 2, got %', p_ending_task_policy;
    END IF;
    IF p_cause IS NULL OR p_cause NOT IN (2, 8, 9, 10, 11, 13, 15, 16, 17, 19, 20, 21, 22, 23) THEN
        RAISE EXCEPTION 'perennial_enter_workflow_ending: cause must be an ending cause, got %', p_cause;
    END IF;
    IF p_result_or_error IS NOT NULL AND p_intended_end NOT IN (7, 8) THEN
        RAISE EXCEPTION 'perennial_enter_workflow_ending: result_or_error allowed only for intended_end 7 or 8';
    END IF;

    v_run_leaf := perennial_workflow_fact_leaf_name(
        'perennial_workflow_runs', p_retention_class_id, p_workflow_run_id
    );
    IF v_run_leaf IS NULL OR to_regclass(format('%I', v_run_leaf)) IS NULL THEN
        RETURN 'RUN_ABSENT';
    END IF;

    EXECUTE format(
        'SELECT * FROM %I WHERE id = $1 AND retention_class_id = $2 FOR UPDATE',
        v_run_leaf
    )
    INTO v_run
    USING p_workflow_run_id, p_retention_class_id;
    GET DIAGNOSTICS v_rowcount = ROW_COUNT;
    IF v_rowcount = 0 THEN
        RETURN 'RUN_ABSENT';
    END IF;

    PERFORM pg_advisory_xact_lock(1213354823, perennial_workflow_run_lock_key(p_workflow_run_id));
    v_now := coalesce(p_run_locked_at, perennial_clock_timestamp());

    IF v_run.state BETWEEN 7 AND 10 THEN
        RETURN 'ALREADY_ENDED';
    END IF;

    IF v_run.state = 4 THEN
        IF p_ending_task_policy = 2 AND v_run.ending_task_policy = 1 THEN
            EXECUTE format(
                'UPDATE %I SET ending_task_policy = 2::smallint WHERE id = $1 AND retention_class_id = $2',
                v_run_leaf
            )
            USING p_workflow_run_id, p_retention_class_id;
            RETURN 'POLICY_WIDENED';
        END IF;
        RETURN 'ALREADY_ENDING';
    END IF;

    IF v_run.quarantine_reason IS NOT NULL THEN
        -- Qualified: an output column of the function may share a column name.
        DELETE FROM perennial_workflow_run_quarantines q
        WHERE q.quarantine_reason = v_run.quarantine_reason
          AND q.workflow_version_id = v_run.workflow_version_id
          AND q.quarantined_at = v_run.quarantined_at
          AND q.workflow_run_id = v_run.id;
    END IF;

    v_event_leaf := perennial_workflow_fact_leaf_name(
        'perennial_workflow_run_events', p_retention_class_id, p_workflow_run_id
    );
    IF v_event_leaf IS NULL OR to_regclass(format('%I', v_event_leaf)) IS NULL THEN
        RAISE EXCEPTION 'perennial_enter_workflow_ending: missing event leaf for class % run %',
            p_retention_class_id, p_workflow_run_id;
    END IF;

    v_event_seq := nextval('perennial_workflow_run_event_seq');

    EXECUTE format(
        'WITH ev AS (
            INSERT INTO %I (
                workflow_run_id, seq, at, step_seq, kind, code,
                retention_class_id, data, operator_reason
            )
            VALUES ($1, $2, $3, NULL, 1::smallint, $4, $5, $6, $7)
            RETURNING workflow_run_id, seq, at, step_seq, kind, code, data, operator_reason
        )
        INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events)
        SELECT
            $8,
            nextval(''perennial_feed_pending_seq''),
            1::smallint,
            perennial_feed_event(
                8::smallint,
                ev.workflow_run_id,
                NULL::uuid,
                ev.kind,
                ev.code,
                ev.seq,
                ev.at,
                perennial_feed_workflow_event_data(ev.data, ev.step_seq, 4::smallint),
                ev.operator_reason
            )
        FROM ev',
        v_event_leaf
    )
    USING
        p_workflow_run_id,
        v_event_seq,
        v_now,
        p_cause,
        p_retention_class_id,
        p_event_data,
        p_operator_reason,
        v_xact_id;

    IF v_run.pending_version_id IS NOT NULL THEN
        PERFORM perennial_insert_version_move_refused_at_ending(
            v_event_leaf, p_workflow_run_id, p_retention_class_id, v_run.workflow_version_id,
            v_run.pending_version_id, v_now, v_xact_id
        );
    END IF;

    -- The crash count goes to 0: an ending runs none of the run's code, so the crashes that this code caused never
    -- stop the ending. The crash limit still bounds the wake-ups of the ending itself.
    EXECUTE format(
        'UPDATE %I
         SET state = 4::smallint,
             state_change_seq = state_change_seq + 1,
             intended_end = $3,
             ending_started_at = $4,
             ending_task_policy = $5,
             ending_cause = $7,
             pause_reason = NULL,
             pause_event_seq = NULL,
             quarantine_reason = NULL,
             quarantine_detail = NULL,
             quarantine_event_seq = NULL,
             quarantined_at = NULL,
             pending_version_id = NULL,
             wake_up_crash_count = 0::smallint,
             result_or_error = CASE WHEN $3 IN (7, 8) THEN coalesce($6, result_or_error) ELSE NULL::bytea END
         WHERE id = $1 AND retention_class_id = $2',
        v_run_leaf
    )
    USING
        p_workflow_run_id,
        p_retention_class_id,
        p_intended_end,
        v_now,
        p_ending_task_policy,
        p_result_or_error,
        p_cause;

    INSERT INTO perennial_run_change_notices (
        target_id, noticed_at, value_name_id, target_kind, fact_kind
    )
    SELECT DISTINCT w.target_id, v_now, 0, 2::smallint, 2::smallint
    FROM perennial_run_change_waiters w
    WHERE w.target_id = p_workflow_run_id
      AND w.target_kind = 2
      AND w.fact_kind = 2
    ON CONFLICT (target_id, fact_kind, value_name_id) DO NOTHING;

    PERFORM perennial_owe_run_change(p_workflow_run_id);

    RETURN 'ENDING';
END;
$perennial$;

------------------------------------------------------------------------------------------------------------------------
-- State-7 delayed/transactional run-limit arrival helper for wake-up entries
--
-- Caller holds limit key lock (1213354828). When `p_can_end_workflow = true`, caller must also have
-- locked the workflow run leaf row FOR UPDATE and acquired workflow run lock (1213354823) BEFORE
-- taking 1213354828 so a REFUSE limit can end the workflow run without inverting lock order.
------------------------------------------------------------------------------------------------------------------------

CREATE FUNCTION perennial_run_limit_arrive_wake_up_locked(
    p_workflow_run_id uuid,
    p_can_end_workflow boolean DEFAULT false
) RETURNS text
LANGUAGE plpgsql
SET search_path = perennial, pg_temp
AS $perennial$
DECLARE
    v_entry perennial_wake_up_queue%ROWTYPE;
    v_status text;
    v_due_at timestamptz;
    v_wait_seq bigint;
    v_run_leaf text;
    v_run_timer timestamptz := NULL;
BEGIN
    SELECT * INTO v_entry
    FROM perennial_wake_up_queue
    WHERE workflow_run_id = p_workflow_run_id
      AND state = 7
    FOR UPDATE;

    IF NOT FOUND THEN
        RETURN 'NOT_ARRIVING';
    END IF;

    SELECT a.status, a.due_at, a.wait_seq
    INTO v_status, v_due_at, v_wait_seq
    FROM perennial_run_limit_arrive_locked(
        v_entry.run_limit_id,
        v_entry.limit_key_digest,
        v_entry.workflow_run_id,
        2::smallint,
        v_entry.retention_class_id
    ) a;

    IF v_status = 'REFUSED' THEN
        IF coalesce(p_can_end_workflow, false) THEN
            PERFORM perennial_end_workflow_run(
                p_workflow_run_id => v_entry.workflow_run_id,
                p_retention_class_id => v_entry.retention_class_id,
                p_end_state => 9::smallint,
                p_ending_task_policy => 2::smallint,
                p_ending_cause => 23::smallint,
                p_limit_lock_already_held => true
            );
            RETURN 'REFUSED';
        END IF;
        RETURN 'REFUSED_DEFERRED';
    END IF;

    -- The next timer of the run: its deadline or the end of its end window.
    v_run_leaf := perennial_workflow_fact_leaf_name(
        'perennial_workflow_runs', v_entry.retention_class_id, v_entry.workflow_run_id
    );
    IF v_run_leaf IS NOT NULL AND to_regclass(format('%I', v_run_leaf)) IS NOT NULL THEN
        EXECUTE format(
            'SELECT least(deadline, end_window_ends_at)
             FROM %I WHERE id = $1 AND retention_class_id = $2',
            v_run_leaf
        )
        INTO v_run_timer
        USING v_entry.workflow_run_id, v_entry.retention_class_id;
    END IF;

    IF v_status = 'WAITING' THEN
        UPDATE perennial_wake_up_queue
        SET state = 6::smallint,
            arrives_at = NULL,
            limit_wait_seq = v_wait_seq,
            deadline = v_run_timer
        WHERE workflow_run_id = v_entry.workflow_run_id
          AND state = 7;

        RETURN 'WAITING';
    END IF;

    -- A place in its reuse delay may be used only later: the timer of the run can come first, and
    -- the wake-up at the timer ends the run.
    UPDATE perennial_wake_up_queue
    SET state = 1::smallint,
        parked_at = NULL,
        arrives_at = NULL,
        due_at = least(greatest(due_at, v_due_at), v_run_timer)
    WHERE workflow_run_id = v_entry.workflow_run_id
      AND state = 7;

    PERFORM perennial_owe_notice('perennial_route_' || v_entry.route_id, v_entry.workflow_run_id::text);
    RETURN 'HELD';
END;
$perennial$;

------------------------------------------------------------------------------------------------------------------------
-- The notice run_change of a caller wait
------------------------------------------------------------------------------------------------------------------------

-- perennial_owe_run_change(p_run_id): owes the notice 'run_change' with the run id as payload, so that a caller wait on
-- the run (app.wait_change, app.wait_published) reads the run again. Every statement path that changes the state of a
-- workflow run, or writes a published value of a workflow run or a task run, calls it once. It owes one notice per run
-- per transaction: the run ids that the transaction owed are kept in the transaction-local setting
-- 'perennial.run_change_owed', which a rollback (also to a savepoint) restores with the outbox row. When the list
-- reaches c_list_limit_chars characters, the function stops coalescing and owes again (a second notice is harmless;
-- the list stays bounded). It does not write a change notice row for a durable function run: the writers do that,
-- before this call. While the run has such a row, the function also owes the notice 'change' on the channel
-- perennial_waiting_runs, so that a worker delivers the change to the runs that wait for it at once.
CREATE FUNCTION perennial_owe_run_change(p_run_id uuid) RETURNS void
LANGUAGE plpgsql
SET search_path = perennial, pg_temp
AS $perennial$
DECLARE
    c_list_limit_chars CONSTANT integer := 36 * 1024;
    v_owed text := coalesce(current_setting('perennial.run_change_owed', true), '');
BEGIN
    IF p_run_id IS NULL THEN
        RAISE EXCEPTION 'perennial_owe_run_change needs a run id'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF EXISTS (SELECT 1 FROM perennial_run_change_notices n WHERE n.target_id = p_run_id) THEN
        PERFORM perennial_owe_notice('perennial_waiting_runs', 'change');
    END IF;
    IF position(p_run_id::text IN v_owed) > 0 THEN
        RETURN;
    END IF;
    IF length(v_owed) < c_list_limit_chars THEN
        PERFORM set_config('perennial.run_change_owed', v_owed || p_run_id::text || ',', true);
    END IF;
    PERFORM perennial_owe_notice('run_change', p_run_id::text);
END;
$perennial$;

------------------------------------------------------------------------------------------------------------------------
-- The claim of a call of an inline step
------------------------------------------------------------------------------------------------------------------------

-- Holds the claim of the attempt of an inline step up to the end of the transaction: the last statement before the
-- COMMIT of a call that the step makes. An inline step has no queue entry. Its claim is two rows:
--   - the wake-up entry in state 2, FOR KEY SHARE: every release, suspend and end of a wake-up locks it FOR UPDATE;
--   - the step row with the claim generation of the attempt in flight, FOR SHARE: each end, release and recovery of the
--     attempt clears that column.
--
-- p_waits and the two SQLSTATEs are those of perennial_hold_claim_of_attempt.
CREATE FUNCTION perennial_hold_claim_of_inline_step(
    p_workflow_run_id uuid,
    p_worker_id integer,
    p_claim_generation bigint,
    p_step_task_run_id uuid,
    p_waits boolean
) RETURNS void
LANGUAGE plpgsql
SET search_path = perennial, pg_temp
AS $perennial$
DECLARE
    v_retention_class_id smallint;
    v_steps_leaf text;
    v_read_step text;
    v_is_held boolean;
    v_is_there boolean;
BEGIN
    SELECT q.retention_class_id INTO v_retention_class_id
    FROM perennial_wake_up_queue q
    WHERE q.workflow_run_id = p_workflow_run_id
      AND q.worker_id = p_worker_id
      AND q.claim_generation = p_claim_generation
      AND q.state = 2;

    v_steps_leaf := perennial_workflow_fact_leaf_name(
        'perennial_workflow_run_steps', v_retention_class_id, p_workflow_run_id
    );
    IF v_steps_leaf IS NOT NULL AND to_regclass(format('%I', v_steps_leaf)) IS NOT NULL THEN
        v_read_step := format(
            'SELECT true FROM %I
             WHERE workflow_run_id = $1 AND retention_class_id = $2 AND task_run_id = $3
               AND state = 3 AND inline_attempt_claim_generation = $4',
            v_steps_leaf
        );

        IF p_waits THEN
            PERFORM 1
            FROM perennial_wake_up_queue q
            WHERE q.workflow_run_id = p_workflow_run_id
              AND q.worker_id = p_worker_id
              AND q.claim_generation = p_claim_generation
              AND q.state = 2
            FOR KEY SHARE;
        ELSE
            PERFORM 1
            FROM perennial_wake_up_queue q
            WHERE q.workflow_run_id = p_workflow_run_id
              AND q.worker_id = p_worker_id
              AND q.claim_generation = p_claim_generation
              AND q.state = 2
            FOR KEY SHARE SKIP LOCKED;
        END IF;
        v_is_held := FOUND;

        IF v_is_held THEN
            EXECUTE v_read_step || CASE WHEN p_waits THEN ' FOR SHARE' ELSE ' FOR SHARE SKIP LOCKED' END
            INTO v_is_held
            USING p_workflow_run_id, v_retention_class_id, p_step_task_run_id, p_claim_generation;
        END IF;
        IF v_is_held THEN
            RETURN;
        END IF;

        IF NOT p_waits THEN
            EXECUTE v_read_step
            INTO v_is_there
            USING p_workflow_run_id, v_retention_class_id, p_step_task_run_id, p_claim_generation;
            IF v_is_there AND EXISTS (
                SELECT 1
                FROM perennial_wake_up_queue q
                WHERE q.workflow_run_id = p_workflow_run_id
                  AND q.worker_id = p_worker_id
                  AND q.claim_generation = p_claim_generation
                  AND q.state = 2
            ) THEN
                RAISE EXCEPTION 'the claim of the inline step % of workflow run % is held by another transaction',
                    p_step_task_run_id, p_workflow_run_id
                    USING ERRCODE = '22H04';
            END IF;
        END IF;
    END IF;
    RAISE EXCEPTION 'the inline step % of workflow run % no longer holds its claim', p_step_task_run_id, p_workflow_run_id
        USING ERRCODE = '22H03';
END;
$perennial$;
