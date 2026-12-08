-- horsies 0.9.0 task-path SQL functions.
-- Target: PostgreSQL 14 to 18.
--
-- Scope:
--   1. Run-limit helpers (grow, shrink, arrive, move place, remove waiter).
--   2. The single unified task-run end function (`horsies_end_task_run`) — the
--      sole SQL writer to `horsies_task_run_ends` and
--      `horsies_task_run_superseded_attempts`.
--   3. State-7 delayed/transactional run-limit arrival helper.
--   4. Attempt lease helpers (release, renew, lease-expiry pass).
--
-- Rules enforced throughout:
--   - Every clock read goes through `horsies_now()` or `horsies_clock_timestamp()`.
--   - Advisory lock order: limit key lock (1213354828) before any in-flight row
--     write or lock; queue permit stripes updated in ascending `(pool_id, stripe)`
--     order.
--   - Every `INSERT` into `horsies_task_run_ends` and
--     `horsies_task_run_superseded_attempts` writes its matching
--     `horsies_feed_pending` group atomically in the same statement.
--   - Every `INSERT` supplies every column explicitly (no column defaults).

------------------------------------------------------------------------------------------------------------------------
-- Internal helper: return held queue/cluster permit stripes in ascending (pool_id, stripe) order
------------------------------------------------------------------------------------------------------------------------

CREATE FUNCTION horsies_return_attempt_permits(
    p_route_id integer,
    p_queue_stripe smallint,
    p_cluster_stripe smallint
) RETURNS void
LANGUAGE plpgsql
AS $horsies$
DECLARE
    v_rec record;
BEGIN
    IF p_queue_stripe IS NULL AND p_cluster_stripe IS NULL THEN
        RETURN;
    END IF;

    FOR v_rec IN
        SELECT pool_id, stripe
        FROM (
            SELECT p.pool_id, p_queue_stripe AS stripe
            FROM horsies_claim_routes r
            JOIN horsies_queue_permit_pools p
              ON p.kind = 1 AND p.queue_id = r.queue_id
            WHERE p_queue_stripe IS NOT NULL
              AND r.route_id = p_route_id
            UNION ALL
            SELECT p.pool_id, p_cluster_stripe AS stripe
            FROM horsies_queue_permit_pools p
            WHERE p_cluster_stripe IS NOT NULL
              AND p.kind = 2
        ) s
        ORDER BY pool_id, stripe
    LOOP
        UPDATE horsies_queue_permit_stripes
        SET free = free + 1
        WHERE pool_id = v_rec.pool_id
          AND stripe = v_rec.stripe;
    END LOOP;
END;
$horsies$;

------------------------------------------------------------------------------------------------------------------------
-- Internal helper: allocate next unused place number in 1..10000 under limit key lock
------------------------------------------------------------------------------------------------------------------------

CREATE FUNCTION horsies_run_limit_next_place(
    p_limit integer,
    p_key uuid
) RETURNS integer
LANGUAGE plpgsql
AS $horsies$
DECLARE
    v_next integer;
BEGIN
    SELECT coalesce(max(place), 0) + 1
    INTO v_next
    FROM horsies_run_limit_places
    WHERE run_limit_id = p_limit
      AND key_digest = p_key;

    IF v_next <= 10000 THEN
        RETURN v_next;
    END IF;

    SELECT g.p
    INTO v_next
    FROM generate_series(1, 10000) AS g(p)
    WHERE NOT EXISTS (
        SELECT 1
        FROM horsies_run_limit_places pl
        WHERE pl.run_limit_id = p_limit
          AND pl.key_digest = p_key
          AND pl.place = g.p
    )
    ORDER BY g.p
    LIMIT 1;

    IF v_next IS NULL THEN
        RAISE EXCEPTION 'horsies_run_limit_next_place: no unused place available for limit % key %',
            p_limit, p_key;
    END IF;

    RETURN v_next;
END;
$horsies$;

------------------------------------------------------------------------------------------------------------------------
-- Run-limit helpers (caller holds limit key advisory lock 1213354828)
------------------------------------------------------------------------------------------------------------------------

-- Promote oldest waiters into newly opened places while places < max_open.
CREATE FUNCTION horsies_run_limit_grow_key(
    p_limit integer,
    p_key uuid
) RETURNS integer
LANGUAGE plpgsql
AS $horsies$
DECLARE
    v_limit horsies_run_limits%ROWTYPE;
    v_key horsies_run_limit_keys%ROWTYPE;
    v_waiter record;
    v_place integer;
    v_route_id integer;
    v_now timestamptz := horsies_now();
    v_grown integer := 0;
BEGIN
    SELECT * INTO v_limit
    FROM horsies_run_limits
    WHERE run_limit_id = p_limit;
    IF NOT FOUND THEN
        RETURN 0;
    END IF;

    LOOP
        SELECT * INTO v_key
        FROM horsies_run_limit_keys
        WHERE run_limit_id = p_limit
          AND key_digest = p_key
        FOR UPDATE;
        EXIT WHEN NOT FOUND OR v_key.waiters = 0 OR v_key.places >= v_limit.max_open;

        SELECT * INTO v_waiter
        FROM horsies_run_limit_waiters
        WHERE run_limit_id = p_limit
          AND key_digest = p_key
        ORDER BY arrival_seq
        LIMIT 1
        FOR UPDATE;
        EXIT WHEN NOT FOUND;

        v_place := horsies_run_limit_next_place(p_limit, p_key);

        INSERT INTO horsies_run_limit_places (
            key_digest, holder_id, taken_from, reuse_from, run_limit_id, place, holder_kind
        )
        VALUES (
            p_key, v_waiter.subject_id, v_now, NULL, p_limit, v_place, v_waiter.subject_kind
        );

        DELETE FROM horsies_run_limit_waiters
        WHERE run_limit_id = p_limit
          AND key_digest = p_key
          AND arrival_seq = v_waiter.arrival_seq;

        UPDATE horsies_run_limit_keys
        SET places = places + 1,
            holders = holders + 1,
            waiters = waiters - 1,
            idle_from = NULL
        WHERE run_limit_id = p_limit
          AND key_digest = p_key;

        v_route_id := NULL;
        IF v_waiter.subject_kind = 1 THEN
            UPDATE horsies_attempt_queue
            SET state = 1,
                parked_at = NULL,
                limit_wait_seq = NULL,
                due_at = v_now
            WHERE task_run_id = v_waiter.subject_id
              AND state = 6
            RETURNING route_id INTO v_route_id;
        ELSIF v_waiter.subject_kind = 2 THEN
            UPDATE horsies_wake_up_queue
            SET state = 1,
                parked_at = NULL,
                limit_wait_seq = NULL,
                due_at = v_now,
                deadline = NULL
            WHERE workflow_run_id = v_waiter.subject_id
              AND state = 6
            RETURNING route_id INTO v_route_id;
        END IF;

        IF v_route_id IS NOT NULL THEN
            PERFORM horsies_owe_notice('horsies_route_' || v_route_id, v_waiter.subject_id::text);
        END IF;

        v_grown := v_grown + 1;
    END LOOP;

    RETURN v_grown;
END;
$horsies$;

-- Delete excess free places while places > max_open.
CREATE FUNCTION horsies_run_limit_shrink_free(
    p_limit integer,
    p_key uuid
) RETURNS integer
LANGUAGE plpgsql
AS $horsies$
DECLARE
    v_limit horsies_run_limits%ROWTYPE;
    v_key horsies_run_limit_keys%ROWTYPE;
    v_place integer;
    v_now timestamptz := horsies_now();
    v_shrunk integer := 0;
BEGIN
    SELECT * INTO v_limit
    FROM horsies_run_limits
    WHERE run_limit_id = p_limit;
    IF NOT FOUND THEN
        RETURN 0;
    END IF;

    LOOP
        SELECT * INTO v_key
        FROM horsies_run_limit_keys
        WHERE run_limit_id = p_limit
          AND key_digest = p_key
        FOR UPDATE;
        EXIT WHEN NOT FOUND OR v_key.places <= v_limit.max_open;

        SELECT place INTO v_place
        FROM horsies_run_limit_places
        WHERE run_limit_id = p_limit
          AND key_digest = p_key
          AND holder_id IS NULL
        ORDER BY reuse_from, place
        LIMIT 1
        FOR UPDATE;
        EXIT WHEN NOT FOUND;

        DELETE FROM horsies_run_limit_places
        WHERE run_limit_id = p_limit
          AND key_digest = p_key
          AND place = v_place;

        UPDATE horsies_run_limit_keys
        SET places = places - 1,
            idle_from = CASE
                WHEN holders = 0 AND waiters = 0 THEN
                    coalesce(
                        (
                            SELECT max(reuse_from)
                            FROM horsies_run_limit_places
                            WHERE run_limit_id = p_limit
                              AND key_digest = p_key
                        ),
                        v_now
                    )
                ELSE NULL
            END
        WHERE run_limit_id = p_limit
          AND key_digest = p_key;

        v_shrunk := v_shrunk + 1;
    END LOOP;

    RETURN v_shrunk;
END;
$horsies$;

-- Arrive one limited subject (kind 1 task run, kind 2 workflow run) under the limit key lock.
-- Returns status IN ('HELD', 'WAITING', 'REFUSED'), due_at when HELD, wait_seq when WAITING.
CREATE FUNCTION horsies_run_limit_arrive_locked(
    p_limit integer,
    p_key uuid,
    p_subject uuid,
    p_kind smallint,
    p_class smallint
) RETURNS TABLE (
    status text,
    due_at timestamptz,
    wait_seq bigint
)
LANGUAGE plpgsql
AS $horsies$
#variable_conflict use_column
DECLARE
    v_limit horsies_run_limits%ROWTYPE;
    v_key horsies_run_limit_keys%ROWTYPE;
    v_place integer;
    v_from timestamptz;
    v_seq bigint;
    v_now timestamptz := horsies_now();
BEGIN
    SELECT * INTO v_limit
    FROM horsies_run_limits
    WHERE run_limit_id = p_limit;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'horsies_run_limit_arrive_locked: run limit % is not registered', p_limit;
    END IF;

    SELECT * INTO v_key
    FROM horsies_run_limit_keys
    WHERE run_limit_id = p_limit
      AND key_digest = p_key
    FOR UPDATE;

    IF NOT FOUND THEN
        INSERT INTO horsies_run_limit_keys (
            key_digest, idle_from, run_limit_id, places, holders, waiters
        )
        VALUES (p_key, NULL, p_limit, 1, 1, 0);

        INSERT INTO horsies_run_limit_places (
            key_digest, holder_id, taken_from, reuse_from, run_limit_id, place, holder_kind
        )
        VALUES (p_key, p_subject, v_now, NULL, p_limit, 1, p_kind);

        RETURN QUERY SELECT 'HELD'::text, v_now, NULL::bigint;
        RETURN;
    END IF;

    PERFORM horsies_run_limit_shrink_free(p_limit, p_key);
    PERFORM horsies_run_limit_grow_key(p_limit, p_key);

    SELECT * INTO v_key
    FROM horsies_run_limit_keys
    WHERE run_limit_id = p_limit
      AND key_digest = p_key;

    IF v_key.waiters = 0 AND v_key.holders < v_limit.max_open THEN
        -- First prefer a free place whose reuse delay has already passed.
        SELECT place INTO v_place
        FROM horsies_run_limit_places
        WHERE run_limit_id = p_limit
          AND key_digest = p_key
          AND holder_id IS NULL
          AND reuse_from <= v_now
        ORDER BY reuse_from, place
        LIMIT 1
        FOR UPDATE;

        IF FOUND THEN
            UPDATE horsies_run_limit_places
            SET holder_id = p_subject,
                holder_kind = p_kind,
                taken_from = v_now,
                reuse_from = NULL
            WHERE run_limit_id = p_limit
              AND key_digest = p_key
              AND place = v_place;

            UPDATE horsies_run_limit_keys
            SET holders = holders + 1,
                idle_from = NULL
            WHERE run_limit_id = p_limit
              AND key_digest = p_key;

            RETURN QUERY SELECT 'HELD'::text, v_now, NULL::bigint;
            RETURN;
        ELSIF v_key.places < v_limit.max_open THEN
            v_place := horsies_run_limit_next_place(p_limit, p_key);

            INSERT INTO horsies_run_limit_places (
                key_digest, holder_id, taken_from, reuse_from, run_limit_id, place, holder_kind
            )
            VALUES (p_key, p_subject, v_now, NULL, p_limit, v_place, p_kind);

            UPDATE horsies_run_limit_keys
            SET places = places + 1,
                holders = holders + 1,
                idle_from = NULL
            WHERE run_limit_id = p_limit
              AND key_digest = p_key;

            RETURN QUERY SELECT 'HELD'::text, v_now, NULL::bigint;
            RETURN;
        ELSIF v_limit.when_full = 1 THEN
            -- For WAIT limits, a free place with a future reuse_from is taken and runs from reuse_from.
            SELECT place, reuse_from INTO v_place, v_from
            FROM horsies_run_limit_places
            WHERE run_limit_id = p_limit
              AND key_digest = p_key
              AND holder_id IS NULL
            ORDER BY reuse_from, place
            LIMIT 1
            FOR UPDATE;

            IF FOUND THEN
                UPDATE horsies_run_limit_places
                SET holder_id = p_subject,
                    holder_kind = p_kind,
                    taken_from = v_from,
                    reuse_from = NULL
                WHERE run_limit_id = p_limit
                  AND key_digest = p_key
                  AND place = v_place;

                UPDATE horsies_run_limit_keys
                SET holders = holders + 1,
                    idle_from = NULL
                WHERE run_limit_id = p_limit
                  AND key_digest = p_key;

                RETURN QUERY SELECT 'HELD'::text, v_from, NULL::bigint;
                RETURN;
            END IF;
        END IF;
    END IF;

    IF v_limit.when_full = 2 THEN
        RETURN QUERY SELECT 'REFUSED'::text, NULL::timestamptz, NULL::bigint;
        RETURN;
    END IF;

    v_seq := nextval('horsies_run_limit_arrival_seq');

    INSERT INTO horsies_run_limit_waiters (
        subject_id, key_digest, arrival_seq, run_limit_id, subject_kind, retention_class_id
    )
    VALUES (p_subject, p_key, v_seq, p_limit, p_kind, p_class);

    UPDATE horsies_run_limit_keys
    SET waiters = waiters + 1
    WHERE run_limit_id = p_limit
      AND key_digest = p_key;

    RETURN QUERY SELECT 'WAITING'::text, NULL::timestamptz, v_seq;
END;
$horsies$;

-- Release or transfer a holder's place under the limit key lock, applying shrink and grow rules.
CREATE FUNCTION horsies_run_limit_move_place_locked(
    p_limit integer,
    p_key uuid,
    p_holder uuid
) RETURNS void
LANGUAGE plpgsql
AS $horsies$
DECLARE
    v_limit horsies_run_limits%ROWTYPE;
    v_key horsies_run_limit_keys%ROWTYPE;
    v_waiter record;
    v_place integer;
    v_taken timestamptz;
    v_next timestamptz;
    v_route_id integer;
    v_now timestamptz := horsies_now();
BEGIN
    SELECT * INTO v_limit
    FROM horsies_run_limits
    WHERE run_limit_id = p_limit;
    IF NOT FOUND THEN
        RETURN;
    END IF;

    SELECT * INTO v_key
    FROM horsies_run_limit_keys
    WHERE run_limit_id = p_limit
      AND key_digest = p_key
    FOR UPDATE;
    IF NOT FOUND THEN
        RETURN;
    END IF;

    SELECT place, taken_from INTO v_place, v_taken
    FROM horsies_run_limit_places
    WHERE run_limit_id = p_limit
      AND key_digest = p_key
      AND holder_id = p_holder
    FOR UPDATE;
    IF NOT FOUND THEN
        RETURN;
    END IF;

    v_next := greatest(v_now, v_taken + coalesce(v_limit.place_reuse_after, interval '0'));

    IF v_key.places > v_limit.max_open THEN
        -- Limit was reduced: delete this excess place instead of reassigning or freeing it.
        DELETE FROM horsies_run_limit_places
        WHERE run_limit_id = p_limit
          AND key_digest = p_key
          AND place = v_place;

        UPDATE horsies_run_limit_keys
        SET places = places - 1,
            holders = holders - 1,
            idle_from = CASE
                WHEN holders - 1 = 0 AND waiters = 0 THEN
                    coalesce(
                        (
                            SELECT max(reuse_from)
                            FROM horsies_run_limit_places
                            WHERE run_limit_id = p_limit
                              AND key_digest = p_key
                        ),
                        v_next
                    )
                ELSE NULL
            END
        WHERE run_limit_id = p_limit
          AND key_digest = p_key;
    ELSE
        SELECT * INTO v_waiter
        FROM horsies_run_limit_waiters
        WHERE run_limit_id = p_limit
          AND key_digest = p_key
        ORDER BY arrival_seq
        LIMIT 1
        FOR UPDATE;

        IF FOUND THEN
            UPDATE horsies_run_limit_places
            SET holder_id = v_waiter.subject_id,
                holder_kind = v_waiter.subject_kind,
                taken_from = v_next,
                reuse_from = NULL
            WHERE run_limit_id = p_limit
              AND key_digest = p_key
              AND place = v_place;

            DELETE FROM horsies_run_limit_waiters
            WHERE run_limit_id = p_limit
              AND key_digest = p_key
              AND arrival_seq = v_waiter.arrival_seq;

            UPDATE horsies_run_limit_keys
            SET waiters = waiters - 1
            WHERE run_limit_id = p_limit
              AND key_digest = p_key;

            v_route_id := NULL;
            IF v_waiter.subject_kind = 1 THEN
                UPDATE horsies_attempt_queue
                SET state = 1,
                    parked_at = NULL,
                    limit_wait_seq = NULL,
                    due_at = v_next
                WHERE task_run_id = v_waiter.subject_id
                  AND state = 6
                RETURNING route_id INTO v_route_id;
            ELSIF v_waiter.subject_kind = 2 THEN
                UPDATE horsies_wake_up_queue
                SET state = 1,
                    parked_at = NULL,
                    limit_wait_seq = NULL,
                    due_at = v_next,
                    deadline = NULL
                WHERE workflow_run_id = v_waiter.subject_id
                  AND state = 6
                RETURNING route_id INTO v_route_id;
            END IF;

            IF v_route_id IS NOT NULL THEN
                PERFORM horsies_owe_notice('horsies_route_' || v_route_id, v_waiter.subject_id::text);
            END IF;
        ELSE
            UPDATE horsies_run_limit_places
            SET holder_id = NULL,
                holder_kind = NULL,
                taken_from = NULL,
                reuse_from = v_next
            WHERE run_limit_id = p_limit
              AND key_digest = p_key
              AND place = v_place;

            UPDATE horsies_run_limit_keys
            SET holders = holders - 1,
                idle_from = CASE
                    WHEN holders - 1 = 0 AND waiters = 0 THEN
                        greatest(
                            v_next,
                            coalesce(
                                (
                                    SELECT max(reuse_from)
                                    FROM horsies_run_limit_places
                                    WHERE run_limit_id = p_limit
                                      AND key_digest = p_key
                                ),
                                v_next
                            )
                        )
                    ELSE NULL
                END
            WHERE run_limit_id = p_limit
              AND key_digest = p_key;
        END IF;
    END IF;

    PERFORM horsies_run_limit_shrink_free(p_limit, p_key);
    PERFORM horsies_run_limit_grow_key(p_limit, p_key);

    SELECT * INTO v_key
    FROM horsies_run_limit_keys
    WHERE run_limit_id = p_limit
      AND key_digest = p_key;

    IF FOUND AND v_key.holders = 0 AND v_key.waiters = 0 AND v_limit.place_reuse_after IS NULL THEN
        DELETE FROM horsies_run_limit_places
        WHERE run_limit_id = p_limit
          AND key_digest = p_key;
        DELETE FROM horsies_run_limit_keys
        WHERE run_limit_id = p_limit
          AND key_digest = p_key;
    END IF;
END;
$horsies$;

-- Remove a waiting subject from its run-limit wait line under the limit key lock.
CREATE FUNCTION horsies_run_limit_remove_waiter_locked(
    p_limit integer,
    p_key uuid,
    p_subject uuid
) RETURNS void
LANGUAGE plpgsql
AS $horsies$
DECLARE
    v_removed integer;
    v_now timestamptz := horsies_now();
BEGIN
    PERFORM 1
    FROM horsies_run_limit_keys
    WHERE run_limit_id = p_limit
      AND key_digest = p_key
    FOR UPDATE;
    IF NOT FOUND THEN
        RETURN;
    END IF;

    DELETE FROM horsies_run_limit_waiters
    WHERE run_limit_id = p_limit
      AND key_digest = p_key
      AND subject_id = p_subject;
    GET DIAGNOSTICS v_removed = ROW_COUNT;

    IF v_removed > 0 THEN
        UPDATE horsies_run_limit_keys
        SET waiters = waiters - v_removed,
            idle_from = CASE
                WHEN holders = 0 AND waiters - v_removed = 0 THEN
                    coalesce(
                        (
                            SELECT max(reuse_from)
                            FROM horsies_run_limit_places
                            WHERE run_limit_id = p_limit
                              AND key_digest = p_key
                        ),
                        v_now
                    )
                ELSE NULL
            END
        WHERE run_limit_id = p_limit
          AND key_digest = p_key;
    END IF;
END;
$horsies$;

------------------------------------------------------------------------------------------------------------------------
-- Unified task-run end and retry function
------------------------------------------------------------------------------------------------------------------------

-- The single SQL writer to `horsies_task_run_ends` and `horsies_task_run_superseded_attempts`.
-- Handles worker fenced ends (states 3 and 5, including state-5 cancel override), retries,
-- recovery/reaper ends, operator and run cancels, workflow endings, workflow code stops,
-- deadline expirations, and state-7 run-limit refusals.
CREATE FUNCTION horsies_end_task_run(
    p_task_run_id uuid,
    p_retention_class_id smallint,
    p_ended_by smallint,
    p_outcome smallint,
    p_worker_id integer DEFAULT NULL,
    p_claim_generation bigint DEFAULT NULL,
    p_attempt smallint DEFAULT NULL,
    p_ended_how smallint DEFAULT NULL,
    p_exit_kind smallint DEFAULT NULL,
    p_exit_value integer DEFAULT NULL,
    p_error_code text DEFAULT NULL,
    p_error_message text DEFAULT NULL,
    p_result bytea DEFAULT NULL,
    p_error_data bytea DEFAULT NULL,
    p_retry boolean DEFAULT false,
    p_retry_delay interval DEFAULT NULL,
    p_retry_route_id integer DEFAULT NULL,
    p_next_suspect_count smallint DEFAULT NULL,
    p_key_digest uuid DEFAULT NULL
) RETURNS TABLE (
    write_status text,
    ended_at timestamptz,
    next_attempt smallint,
    retry_due_at timestamptz
)
LANGUAGE plpgsql
AS $horsies$
#variable_conflict use_column
DECLARE
    v_now timestamptz := horsies_now();
    v_peek_limit_id integer;
    v_peek_limit_key uuid;
    v_deleted horsies_attempt_queue%ROWTYPE;
    v_has_attempt boolean;
    v_max_attempts smallint;
    v_do_retry boolean := false;
    v_ended_at timestamptz;
    v_retry_due_at timestamptz;
    v_next_attempt smallint;
    v_next_route integer;
    v_next_suspect smallint;
    v_outcome smallint;
    v_ended_by smallint;
    v_error_code text;
    v_error_code_id integer;
    v_result bytea;
    v_error_message text;
    v_error_data bytea;
    v_key_digest uuid;
    v_live horsies_attempt_queue%ROWTYPE;
    v_sup horsies_task_run_superseded_attempts%ROWTYPE;
    v_end horsies_task_run_ends%ROWTYPE;
BEGIN
    IF p_ended_by NOT BETWEEN 1 AND 8 THEN
        RAISE EXCEPTION 'horsies_end_task_run: invalid ended_by code %', p_ended_by;
    END IF;

    -- Acquire the limit key advisory lock before locking or mutating any in-flight row.
    -- Advisory locks are re-entrant within a transaction when the caller already holds it.
    SELECT q.run_limit_id, q.limit_key_digest
    INTO v_peek_limit_id, v_peek_limit_key
    FROM horsies_attempt_queue q
    WHERE q.task_run_id = p_task_run_id;

    IF v_peek_limit_id IS NOT NULL THEN
        PERFORM pg_advisory_xact_lock(
            1213354828,
            horsies_run_limit_lock_key(v_peek_limit_id, v_peek_limit_key)
        );
    END IF;

    -- Atomically delete the matching in-flight attempt entry according to path and fence.
    IF p_ended_by IN (1, 2) THEN
        DELETE FROM horsies_attempt_queue q
        WHERE q.task_run_id = p_task_run_id
          AND q.worker_id = p_worker_id
          AND q.claim_generation = p_claim_generation
          AND q.attempt = p_attempt
          AND q.state IN (3, 5)
        RETURNING * INTO v_deleted;
    ELSIF p_ended_by IN (3, 7) THEN
        DELETE FROM horsies_attempt_queue q
        WHERE q.task_run_id = p_task_run_id
          AND q.state IN (1, 2, 4, 6, 7)
        RETURNING * INTO v_deleted;
    ELSIF p_ended_by IN (4, 6) THEN
        DELETE FROM horsies_attempt_queue q
        WHERE q.task_run_id = p_task_run_id
          AND q.origin = 4
          AND q.state IN (1, 2, 4, 6, 7)
        RETURNING * INTO v_deleted;
    ELSIF p_ended_by = 5 THEN
        IF p_claim_generation IS NOT NULL THEN
            DELETE FROM horsies_attempt_queue q
            WHERE q.task_run_id = p_task_run_id
              AND q.worker_id = p_worker_id
              AND q.claim_generation = p_claim_generation
              AND q.state = 2
            RETURNING * INTO v_deleted;
        ELSE
            DELETE FROM horsies_attempt_queue q
            WHERE q.task_run_id = p_task_run_id
              AND q.state IN (1, 4, 6, 7)
            RETURNING * INTO v_deleted;
        END IF;
    ELSIF p_ended_by = 8 THEN
        DELETE FROM horsies_attempt_queue q
        WHERE q.task_run_id = p_task_run_id
          AND q.state = 7
        RETURNING * INTO v_deleted;
    END IF;

    -- Refused-write classification when DELETE matched 0 rows:
    -- probe attempt_queue -> superseded_attempts -> task_run_ends -> task_runs.
    IF v_deleted.task_run_id IS NULL THEN
        SELECT * INTO v_live
        FROM horsies_attempt_queue q
        WHERE q.task_run_id = p_task_run_id;

        IF FOUND THEN
            IF p_ended_by IN (1, 2) THEN
                IF v_live.worker_id = p_worker_id
                   AND v_live.claim_generation = p_claim_generation THEN
                    RETURN QUERY SELECT 'SOURCE_STATE_CONFLICT'::text, NULL::timestamptz, NULL::smallint, NULL::timestamptz;
                    RETURN;
                END IF;
                -- If a newer attempt is already queued, check whether this caller's own
                -- retry write already committed into horsies_task_run_superseded_attempts.
                IF p_attempt IS NOT NULL AND v_live.attempt > p_attempt THEN
                    SELECT * INTO v_sup
                    FROM horsies_task_run_superseded_attempts s
                    WHERE s.task_run_id = p_task_run_id
                      AND s.retention_class_id = p_retention_class_id
                      AND s.attempt = p_attempt;

                    IF FOUND
                       AND v_sup.claim_generation = p_claim_generation
                       AND v_sup.worker_id = p_worker_id
                       AND v_sup.ended_by = p_ended_by THEN
                        RETURN QUERY SELECT
                            'ALREADY_APPLIED'::text,
                            v_sup.ended_at,
                            (v_sup.attempt + 1)::smallint,
                            v_sup.retry_due_at;
                        RETURN;
                    END IF;
                END IF;
                RETURN QUERY SELECT 'LOST_CLAIM'::text, NULL::timestamptz, NULL::smallint, NULL::timestamptz;
            ELSIF p_ended_by = 5 AND p_claim_generation IS NOT NULL THEN
                IF v_live.worker_id = p_worker_id
                   AND v_live.claim_generation = p_claim_generation THEN
                    RETURN QUERY SELECT 'SOURCE_STATE_CONFLICT'::text, NULL::timestamptz, NULL::smallint, NULL::timestamptz;
                ELSE
                    RETURN QUERY SELECT 'LOST_CLAIM'::text, NULL::timestamptz, NULL::smallint, NULL::timestamptz;
                END IF;
            ELSE
                RETURN QUERY SELECT 'SOURCE_STATE_CONFLICT'::text, NULL::timestamptz, NULL::smallint, NULL::timestamptz;
            END IF;
            RETURN;
        END IF;

        IF p_attempt IS NOT NULL AND p_ended_by IN (1, 2) THEN
            SELECT * INTO v_sup
            FROM horsies_task_run_superseded_attempts s
            WHERE s.task_run_id = p_task_run_id
              AND s.retention_class_id = p_retention_class_id
              AND s.attempt = p_attempt;

            IF FOUND THEN
                IF v_sup.claim_generation = p_claim_generation
                   AND v_sup.worker_id = p_worker_id
                   AND v_sup.ended_by = p_ended_by THEN
                    RETURN QUERY SELECT
                        'ALREADY_APPLIED'::text,
                        v_sup.ended_at,
                        (v_sup.attempt + 1)::smallint,
                        v_sup.retry_due_at;
                ELSE
                    RETURN QUERY SELECT 'LOST_CLAIM'::text, NULL::timestamptz, NULL::smallint, NULL::timestamptz;
                END IF;
                RETURN;
            END IF;
        END IF;

        SELECT * INTO v_end
        FROM horsies_task_run_ends e
        WHERE e.task_run_id = p_task_run_id
          AND e.retention_class_id = p_retention_class_id;

        IF FOUND THEN
            IF p_ended_by = 1 THEN
                IF v_end.claim_generation = p_claim_generation
                   AND v_end.worker_id = p_worker_id
                   AND (
                       v_end.ended_by = 1
                       OR (v_end.ended_by IN (3, 4, 6, 7) AND v_end.ended_how IS DISTINCT FROM 10)
                   ) THEN
                    RETURN QUERY SELECT 'ALREADY_APPLIED'::text, v_end.ended_at, NULL::smallint, NULL::timestamptz;
                ELSE
                    RETURN QUERY SELECT 'LOST_CLAIM'::text, v_end.ended_at, NULL::smallint, NULL::timestamptz;
                END IF;
            ELSIF p_ended_by = 2 THEN
                IF v_end.claim_generation = p_claim_generation
                   AND v_end.worker_id = p_worker_id
                   AND (
                       v_end.ended_by = 2
                       OR (v_end.ended_by IN (3, 4, 6, 7) AND v_end.ended_how = 10)
                   ) THEN
                    RETURN QUERY SELECT 'ALREADY_APPLIED'::text, v_end.ended_at, NULL::smallint, NULL::timestamptz;
                ELSE
                    RETURN QUERY SELECT 'LOST_CLAIM'::text, v_end.ended_at, NULL::smallint, NULL::timestamptz;
                END IF;
            ELSIF v_end.ended_by = p_ended_by THEN
                RETURN QUERY SELECT 'ALREADY_APPLIED'::text, v_end.ended_at, NULL::smallint, NULL::timestamptz;
            ELSIF p_ended_by = 5 AND p_claim_generation IS NOT NULL THEN
                RETURN QUERY SELECT 'LOST_CLAIM'::text, v_end.ended_at, NULL::smallint, NULL::timestamptz;
            ELSE
                RETURN QUERY SELECT 'SOURCE_STATE_CONFLICT'::text, v_end.ended_at, NULL::smallint, NULL::timestamptz;
            END IF;
            RETURN;
        END IF;

        PERFORM 1
        FROM horsies_task_runs t
        WHERE t.id = p_task_run_id
          AND t.retention_class_id = p_retention_class_id;

        IF FOUND THEN
            IF p_ended_by IN (1, 2) OR (p_ended_by = 5 AND p_claim_generation IS NOT NULL) THEN
                RETURN QUERY SELECT 'LOST_CLAIM'::text, NULL::timestamptz, NULL::smallint, NULL::timestamptz;
            ELSE
                RETURN QUERY SELECT 'SOURCE_STATE_CONFLICT'::text, NULL::timestamptz, NULL::smallint, NULL::timestamptz;
            END IF;
        ELSE
            RETURN QUERY SELECT 'TASK_ABSENT'::text, NULL::timestamptz, NULL::smallint, NULL::timestamptz;
        END IF;
        RETURN;
    END IF;

    -- Return held queue/cluster permit stripes (if any) in deterministic lock order.
    PERFORM horsies_return_attempt_permits(
        v_deleted.route_id,
        v_deleted.queue_stripe,
        v_deleted.cluster_stripe
    );

    -- Check retry eligibility: only worker/recovery ends from state 3 below max_attempts,
    -- excluding non-retryable seat end codes (20, 23) and retries due at or past deadline.
    IF p_retry IS TRUE
       AND p_ended_by IN (1, 2)
       AND v_deleted.state = 3
       AND coalesce(p_ended_how, 0::smallint) NOT IN (20::smallint, 23::smallint) THEN
        SELECT t.max_attempts INTO v_max_attempts
        FROM horsies_task_runs t
        WHERE t.id = v_deleted.task_run_id
          AND t.retention_class_id = v_deleted.retention_class_id;

        IF v_deleted.attempt < least(coalesce(v_max_attempts, 1::smallint), 32767::smallint) THEN
            v_ended_at := greatest(v_now, v_deleted.begun_at);
            v_retry_due_at := v_ended_at + greatest(coalesce(p_retry_delay, interval '0'), interval '0');
            IF v_deleted.deadline IS NULL OR v_retry_due_at < v_deleted.deadline THEN
                v_do_retry := true;
            END IF;
        END IF;
    END IF;

    -- Retry branch: write superseded attempt + feed event kind 3, re-enqueue next waiting attempt.
    IF v_do_retry THEN
        v_next_attempt := (v_deleted.attempt + 1)::smallint;
        v_next_route := coalesce(p_retry_route_id, v_deleted.route_id);
        v_next_suspect := coalesce(p_next_suspect_count, v_deleted.suspect_count);

        SELECT ec.error_code_id INTO v_error_code_id
        FROM horsies_error_codes ec
        WHERE ec.code = p_error_code;

        IF v_error_code_id IS NULL THEN
            RAISE EXCEPTION 'horsies_end_task_run: error code % is not registered in horsies_error_codes',
                coalesce(p_error_code, '<NULL>');
        END IF;

        WITH sup AS (
            INSERT INTO horsies_task_run_superseded_attempts (
                task_run_id, claimed_at, began_at, ended_at, retry_due_at,
                claim_generation, worker_id, error_code_id, exit_value,
                attempt, claims, ended_how, exit_kind, ended_by,
                retention_class_id, error_message, error_data
            )
            VALUES (
                v_deleted.task_run_id,
                v_deleted.claimed_at,
                v_deleted.begun_at,
                v_ended_at,
                v_retry_due_at,
                v_deleted.claim_generation,
                v_deleted.worker_id,
                v_error_code_id,
                p_exit_value,
                v_deleted.attempt,
                v_deleted.claims,
                p_ended_how,
                p_exit_kind,
                p_ended_by,
                v_deleted.retention_class_id,
                p_error_message,
                p_error_data
            )
            RETURNING task_run_id, attempt, ended_how, ended_by, ended_at
        )
        INSERT INTO horsies_feed_pending (xact_id, seq, event_count, events)
        SELECT
            pg_current_xact_id()::text::bigint,
            nextval('horsies_feed_pending_seq'),
            1::smallint,
            horsies_feed_event(
                3::smallint,
                s.task_run_id,
                NULL::uuid,
                s.ended_how,
                s.ended_by,
                s.attempt::bigint,
                s.ended_at,
                NULL::bytea,
                NULL::text
            )
        FROM sup s;

        INSERT INTO horsies_route_priorities (route_id, priority)
        VALUES (v_next_route, v_deleted.priority)
        ON CONFLICT (route_id, priority) DO NOTHING;

        -- Keep the held run-limit place across retries.
        INSERT INTO horsies_attempt_queue (
            task_run_id, workflow_run_id, limit_key_digest, due_at, arrives_at,
            lease_until, claimed_at, parked_at, claim_generation, limit_wait_seq,
            begun_at, stop_requested_at, deadline, route_id, worker_id,
            task_name_id, run_limit_id, priority, state, attempt, claims,
            origin, suspect_count, stop_cause, retention_class_id,
            queue_stripe, cluster_stripe
        )
        VALUES (
            v_deleted.task_run_id,
            v_deleted.workflow_run_id,
            v_deleted.limit_key_digest,
            v_retry_due_at,
            NULL,
            NULL,
            NULL,
            NULL,
            NULL,
            NULL,
            NULL,
            NULL,
            v_deleted.deadline,
            v_next_route,
            NULL,
            v_deleted.task_name_id,
            v_deleted.run_limit_id,
            v_deleted.priority,
            1::smallint,
            v_next_attempt,
            0::smallint,
            v_deleted.origin,
            v_next_suspect,
            NULL,
            v_deleted.retention_class_id,
            NULL,
            NULL
        );

        PERFORM horsies_owe_notice('horsies_route_' || v_next_route, v_deleted.task_run_id::text);

        RETURN QUERY SELECT 'APPLIED'::text, v_ended_at, v_next_attempt, v_retry_due_at;
        RETURN;
    END IF;

    -- Terminal branch: apply state-5 stop override when deleted from state 5.
    v_has_attempt := v_deleted.state IN (3, 5);

    IF v_deleted.state = 5 THEN
        v_outcome := 3::smallint;
        v_ended_by := v_deleted.stop_cause;
        v_error_code := CASE
            WHEN v_deleted.stop_cause = 7 THEN 'CANCELLED_BY_RUN'
            ELSE 'TASK_CANCELLED'
        END;
        v_result := NULL;
        v_error_message := NULL;
        v_error_data := NULL;
    ELSE
        v_outcome := p_outcome;
        v_ended_by := p_ended_by;
        v_error_code := p_error_code;
        v_result := p_result;
        v_error_message := p_error_message;
        v_error_data := p_error_data;
    END IF;

    IF v_has_attempt THEN
        v_ended_at := greatest(v_now, v_deleted.begun_at);
    ELSE
        v_ended_at := v_now;
    END IF;

    IF v_outcome = 1 THEN
        v_error_code_id := NULL;
    ELSE
        SELECT ec.error_code_id INTO v_error_code_id
        FROM horsies_error_codes ec
        WHERE ec.code = v_error_code;

        IF v_error_code_id IS NULL THEN
            RAISE EXCEPTION 'horsies_end_task_run: error code % is not registered in horsies_error_codes',
                coalesce(v_error_code, '<NULL>');
        END IF;
    END IF;

    WITH ended AS (
        INSERT INTO horsies_task_run_ends (
            task_run_id, xact_id, ended_at, claimed_at, began_at,
            claim_generation, worker_id, error_code_id, exit_value,
            task_name_id, final_attempt, claims, ended_how, exit_kind,
            outcome, ended_by, retention_class_id, origin,
            error_message, result, error_data
        )
        VALUES (
            v_deleted.task_run_id,
            pg_current_xact_id()::text::bigint,
            v_ended_at,
            CASE WHEN v_has_attempt THEN v_deleted.claimed_at END,
            CASE WHEN v_has_attempt THEN v_deleted.begun_at END,
            CASE WHEN v_has_attempt THEN v_deleted.claim_generation END,
            CASE WHEN v_has_attempt THEN v_deleted.worker_id END,
            v_error_code_id,
            CASE WHEN v_has_attempt THEN p_exit_value END,
            v_deleted.task_name_id,
            CASE WHEN v_has_attempt THEN v_deleted.attempt END,
            CASE WHEN v_has_attempt THEN v_deleted.claims END,
            CASE WHEN v_has_attempt THEN p_ended_how END,
            CASE WHEN v_has_attempt THEN p_exit_kind END,
            v_outcome,
            v_ended_by,
            v_deleted.retention_class_id,
            v_deleted.origin,
            v_error_message,
            v_result,
            v_error_data
        )
        RETURNING task_run_id, ended_at, outcome, ended_by, error_code_id
    )
    INSERT INTO horsies_feed_pending (xact_id, seq, event_count, events)
    SELECT
        pg_current_xact_id()::text::bigint,
        nextval('horsies_feed_pending_seq'),
        1::smallint,
        horsies_feed_event(
            2::smallint,
            e.task_run_id,
            v_deleted.workflow_run_id,
            e.outcome,
            e.ended_by,
            coalesce(e.error_code_id, 0)::bigint,
            e.ended_at,
            NULL::bytea,
            NULL::text
        )
    FROM ended e;

    -- Transition idempotency key to ended when present.
    v_key_digest := p_key_digest;
    IF v_key_digest IS NULL AND v_deleted.origin IN (1, 3, 7) THEN
        SELECT t.key_digest INTO v_key_digest
        FROM horsies_task_runs t
        WHERE t.id = v_deleted.task_run_id
          AND t.retention_class_id = v_deleted.retention_class_id;
    END IF;

    IF v_key_digest IS NOT NULL THEN
        UPDATE horsies_idempotency_keys
        SET state = 2,
            end_kind = v_outcome,
            expires_at = CASE
                WHEN keep IS NULL THEN 'infinity'::timestamptz
                ELSE v_ended_at + keep
            END
        WHERE key_digest = v_key_digest
          AND subject_id = v_deleted.task_run_id
          AND subject_kind = 1
          AND state = 1;
    END IF;

    -- Update run limit state: remove waiter if state 6, move/free place if holder (states 1..5).
    -- State 7 held neither a place nor a waiter row.
    IF v_deleted.run_limit_id IS NOT NULL THEN
        IF v_deleted.state = 6 THEN
            PERFORM horsies_run_limit_remove_waiter_locked(
                v_deleted.run_limit_id,
                v_deleted.limit_key_digest,
                v_deleted.task_run_id
            );
        ELSIF v_deleted.state <> 7 THEN
            PERFORM horsies_run_limit_move_place_locked(
                v_deleted.run_limit_id,
                v_deleted.limit_key_digest,
                v_deleted.task_run_id
            );
        END IF;
    END IF;

    -- Separate statement after entry deletion/end insertion so READ COMMITTED sees newly
    -- committed end-change waiters.
    INSERT INTO horsies_run_change_notices (
        target_id, noticed_at, value_name_id, target_kind, fact_kind
    )
    SELECT DISTINCT w.target_id, v_ended_at, 0, 1::smallint, 1::smallint
    FROM horsies_run_change_waiters w
    WHERE w.target_id = v_deleted.task_run_id
      AND w.target_kind = 1
      AND w.fact_kind = 1
    ON CONFLICT (target_id, fact_kind, value_name_id) DO NOTHING;

    PERFORM horsies_owe_notice('task_done', v_deleted.task_run_id::text);

    RETURN QUERY SELECT 'APPLIED'::text, v_ended_at, NULL::smallint, NULL::timestamptz;
END;
$horsies$;

------------------------------------------------------------------------------------------------------------------------
-- State-7 delayed/transactional run-limit arrival helper (caller holds limit key lock)
------------------------------------------------------------------------------------------------------------------------

CREATE FUNCTION horsies_run_limit_arrive_attempt_locked(
    p_task_run_id uuid
) RETURNS text
LANGUAGE plpgsql
AS $horsies$
DECLARE
    v_entry horsies_attempt_queue%ROWTYPE;
    v_status text;
    v_due_at timestamptz;
    v_wait_seq bigint;
BEGIN
    SELECT * INTO v_entry
    FROM horsies_attempt_queue
    WHERE task_run_id = p_task_run_id
      AND state = 7
    FOR UPDATE;

    IF NOT FOUND THEN
        RETURN 'NOT_ARRIVING';
    END IF;

    SELECT a.status, a.due_at, a.wait_seq
    INTO v_status, v_due_at, v_wait_seq
    FROM horsies_run_limit_arrive_locked(
        v_entry.run_limit_id,
        v_entry.limit_key_digest,
        v_entry.task_run_id,
        1::smallint,
        v_entry.retention_class_id
    ) a;

    IF v_status = 'REFUSED' THEN
        PERFORM horsies_end_task_run(
            p_task_run_id => v_entry.task_run_id,
            p_retention_class_id => v_entry.retention_class_id,
            p_ended_by => 8::smallint,
            p_outcome => 3::smallint,
            p_error_code => 'REFUSED_BY_RUN_LIMIT'
        );
        RETURN 'REFUSED';
    ELSIF v_status = 'WAITING' THEN
        UPDATE horsies_attempt_queue
        SET state = 6,
            arrives_at = NULL,
            limit_wait_seq = v_wait_seq
        WHERE task_run_id = v_entry.task_run_id
          AND state = 7;
        RETURN 'WAITING';
    END IF;

    UPDATE horsies_attempt_queue
    SET state = 1,
        parked_at = NULL,
        arrives_at = NULL,
        due_at = greatest(due_at, v_due_at)
    WHERE task_run_id = v_entry.task_run_id
      AND state = 7;

    PERFORM horsies_owe_notice('horsies_route_' || v_entry.route_id, v_entry.task_run_id::text);
    RETURN 'HELD';
END;
$horsies$;

------------------------------------------------------------------------------------------------------------------------
-- Attempt lease helpers (never end a task run; take no limit key lock)
------------------------------------------------------------------------------------------------------------------------

-- Return a claimed-not-begun (state 2) attempt back to waiting (state 1) under fence.
CREATE FUNCTION horsies_release_attempt(
    p_task_run_id uuid,
    p_worker_id integer,
    p_generation bigint,
    p_delay interval DEFAULT NULL
) RETURNS text
LANGUAGE plpgsql
AS $horsies$
DECLARE
    v_now timestamptz := horsies_now();
    v_entry horsies_attempt_queue%ROWTYPE;
    v_live horsies_attempt_queue%ROWTYPE;
BEGIN
    SELECT * INTO v_entry
    FROM horsies_attempt_queue
    WHERE task_run_id = p_task_run_id
      AND worker_id = p_worker_id
      AND claim_generation = p_generation
      AND state = 2
    FOR UPDATE;

    IF NOT FOUND THEN
        SELECT * INTO v_live
        FROM horsies_attempt_queue
        WHERE task_run_id = p_task_run_id;

        IF FOUND THEN
            IF v_live.worker_id = p_worker_id AND v_live.claim_generation = p_generation THEN
                RETURN 'SOURCE_STATE_CONFLICT';
            END IF;
            RETURN 'LOST_CLAIM';
        END IF;
        RETURN 'TASK_ABSENT';
    END IF;

    UPDATE horsies_attempt_queue
    SET state = 1,
        worker_id = NULL,
        claim_generation = NULL,
        claimed_at = NULL,
        lease_until = NULL,
        queue_stripe = NULL,
        cluster_stripe = NULL,
        due_at = CASE
            WHEN p_delay IS NOT NULL AND p_delay > interval '0'
                THEN greatest(due_at, v_now + p_delay)
            ELSE due_at
        END
    WHERE task_run_id = v_entry.task_run_id
      AND state = 2;

    PERFORM horsies_return_attempt_permits(
        v_entry.route_id,
        v_entry.queue_stripe,
        v_entry.cluster_stripe
    );

    PERFORM horsies_owe_notice('horsies_route_' || v_entry.route_id, v_entry.task_run_id::text);
    RETURN 'RELEASED';
END;
$horsies$;

-- Fenced lease renewal for claimed-not-begun (state 2) attempts owned by p_worker_id.
CREATE FUNCTION horsies_renew_attempt_leases(
    p_worker_id integer,
    p_task_run_ids uuid[],
    p_generations bigint[],
    p_lease interval
) RETURNS integer
LANGUAGE plpgsql
AS $horsies$
DECLARE
    v_now timestamptz := horsies_now();
    v_count integer;
BEGIN
    IF p_lease IS NULL OR p_lease <= interval '0' THEN
        RAISE EXCEPTION 'horsies_renew_attempt_leases: p_lease must be positive';
    END IF;

    IF p_task_run_ids IS NULL OR cardinality(p_task_run_ids) = 0 THEN
        RETURN 0;
    END IF;

    WITH targets AS (
        SELECT t.task_run_id, t.claim_generation
        FROM unnest(p_task_run_ids, p_generations) AS t(task_run_id, claim_generation)
        ORDER BY t.task_run_id
    ),
    locked AS (
        SELECT q.task_run_id
        FROM horsies_attempt_queue q
        JOIN targets t
          ON t.task_run_id = q.task_run_id
         AND t.claim_generation = q.claim_generation
        WHERE q.worker_id = p_worker_id
          AND q.state = 2
        ORDER BY q.task_run_id
        FOR UPDATE OF q
    ),
    updated AS (
        UPDATE horsies_attempt_queue q
        SET lease_until = greatest(v_now + p_lease, q.claimed_at + interval '1 microsecond')
        FROM locked l
        WHERE q.task_run_id = l.task_run_id
        RETURNING q.task_run_id
    )
    SELECT count(*)::integer INTO v_count FROM updated;

    RETURN v_count;
END;
$horsies$;

-- Bounded pass returning expired claimed-not-begun (state 2) attempts back to waiting (state 1).
-- Never ends a task run and acquires no limit key lock.
CREATE FUNCTION horsies_lease_expiry_pass(
    p_batch integer
) RETURNS integer
LANGUAGE plpgsql
AS $horsies$
DECLARE
    v_now timestamptz := horsies_now();
    v_returned integer := 0;
    v_route_id integer;
    v_stripe record;
    v_routes integer[] := '{}';
    v_pool_ids smallint[] := '{}';
    v_stripes smallint[] := '{}';
    v_rec record;
    v_q_pool smallint;
    v_c_pool smallint;
BEGIN
    IF p_batch IS NULL OR p_batch <= 0 THEN
        RETURN 0;
    END IF;

    SELECT p.pool_id INTO v_c_pool
    FROM horsies_queue_permit_pools p
    WHERE p.kind = 2;

    FOR v_rec IN
        SELECT q.task_run_id, q.route_id, q.queue_stripe, q.cluster_stripe
        FROM horsies_attempt_queue q
        WHERE q.claimed_at IS NOT NULL
          AND q.lease_until <= v_now
          AND q.state = 2
        ORDER BY q.lease_until, q.task_run_id
        LIMIT p_batch
        FOR UPDATE SKIP LOCKED
    LOOP
        UPDATE horsies_attempt_queue
        SET state = 1,
            worker_id = NULL,
            claim_generation = NULL,
            claimed_at = NULL,
            lease_until = NULL,
            queue_stripe = NULL,
            cluster_stripe = NULL
        WHERE task_run_id = v_rec.task_run_id
          AND state = 2;

        v_routes := array_append(v_routes, v_rec.route_id);

        IF v_rec.queue_stripe IS NOT NULL THEN
            SELECT p.pool_id INTO v_q_pool
            FROM horsies_claim_routes r
            JOIN horsies_queue_permit_pools p
              ON p.kind = 1 AND p.queue_id = r.queue_id
            WHERE r.route_id = v_rec.route_id;

            IF v_q_pool IS NOT NULL THEN
                v_pool_ids := array_append(v_pool_ids, v_q_pool);
                v_stripes := array_append(v_stripes, v_rec.queue_stripe);
            END IF;
        END IF;

        IF v_rec.cluster_stripe IS NOT NULL AND v_c_pool IS NOT NULL THEN
            v_pool_ids := array_append(v_pool_ids, v_c_pool);
            v_stripes := array_append(v_stripes, v_rec.cluster_stripe);
        END IF;

        v_returned := v_returned + 1;
    END LOOP;

    IF v_returned = 0 THEN
        RETURN 0;
    END IF;

    -- Return aggregated permits in ascending (pool_id, stripe) order.
    FOR v_stripe IN
        SELECT u.pool_id, u.stripe, count(*)::integer AS delta
        FROM unnest(v_pool_ids, v_stripes) AS u(pool_id, stripe)
        GROUP BY u.pool_id, u.stripe
        ORDER BY u.pool_id, u.stripe
    LOOP
        UPDATE horsies_queue_permit_stripes
        SET free = free + v_stripe.delta
        WHERE pool_id = v_stripe.pool_id
          AND stripe = v_stripe.stripe;
    END LOOP;

    -- Owe one route notice per distinct affected route.
    FOR v_route_id IN
        SELECT DISTINCT r_id
        FROM unnest(v_routes) AS u(r_id)
        ORDER BY r_id
    LOOP
        PERFORM horsies_owe_notice('horsies_route_' || v_route_id, v_route_id::text);
    END LOOP;

    RETURN v_returned;
END;
$horsies$;
