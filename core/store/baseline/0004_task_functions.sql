-- Perennial task-path SQL functions.
-- Target: PostgreSQL 16 to 18.
--
-- Scope:
--   1. Run-limit helpers (grow, shrink, arrive, move place, remove waiter).
--   2. Leaf-name helper (`perennial_task_fact_leaf_name`) and the single unified
--      set-based task-run end batch writer (`perennial_end_task_run_batch`, with
--      `perennial_end_task_run` delegating to it) — the sole SQL writer to
--      `perennial_task_run_ends` and `perennial_task_run_superseded_attempts`.
--   3. State-7 delayed/transactional run-limit arrival helper.
--   4. Attempt lease helpers (release, renew, lease-expiry pass).
--   5. The claim of a call that an attempt makes (`perennial_hold_claim_of_attempt`).
--   6. The digest of the registry (`perennial_registry_digest`).
--   7. The send of one task run in one call (`perennial_send_one_task_run`).
--
-- Rules enforced throughout:
--   - Every clock read goes through `perennial_now()` or `perennial_clock_timestamp()`.
--   - Advisory lock order: limit key lock (1213354828) before any in-flight row
--     write or lock; queue permit stripes updated in ascending `(pool_id, stripe)`
--     order, in one return that is the last lock of its function. A transaction of
--     several statements owes its returns up to its commit (`perennial_return_permits`).
--   - Every `INSERT` into `perennial_task_run_ends` and
--     `perennial_task_run_superseded_attempts` writes its matching
--     `perennial_feed_pending` group atomically in the same statement.
--   - Every `INSERT` supplies every column explicitly (no column defaults).

------------------------------------------------------------------------------------------------------------------------
-- Internal helpers: return held queue/cluster permits to their stripes
------------------------------------------------------------------------------------------------------------------------

-- Owes the notice that a permit of a queue (p_kind 1) or of the cluster (p_kind 2) is free. The channel names the queue
-- and not the pool: a registration gives a new pool a new id, which a worker that runs already does not know.
CREATE FUNCTION perennial_owe_permit_notice(p_kind smallint, p_queue_id smallint) RETURNS void
LANGUAGE plpgsql
AS $perennial$
BEGIN
    IF p_kind = 1 THEN
        PERFORM perennial.perennial_owe_notice('perennial_permits_queue_' || p_queue_id::text, 'permit');
    ELSE
        PERFORM perennial.perennial_owe_notice('perennial_permits_cluster', 'permit');
    END IF;
END;
$perennial$;

-- Returns p_counts[i] permits to stripe p_stripes[i] of pool p_pool_ids[i]. Each (pool, stripe) is named once.
--
-- The capacities of a pool sum to its permit limit, or to the permits in use while more entries run than the limit
-- allows: a registration lowered the limit, or it gave a cap to a queue whose entries run. Such a pool has no free
-- permit, and it gives up each returned permit above its limit, so no claim takes it. A stripe with no row belonged to
-- a pool that a registration removed: nothing is returned to it.
--
-- Locks: each named stripe in ascending (pool_id, stripe) order, then the row of each pool above its limit in ascending
-- order. A registration locks every stripe of a pool before it changes the pool, so what a statement here reads after
-- the stripe locks holds until the commit.
--
-- Every return of a permit goes through here, so here is the one place that tells the workers: one notice for each pool
-- in which a returned permit stayed free. The caller tells its notice pump after the commit.
--
-- Only perennial_return_permits and perennial_return_owed_permits call it: every other function returns its permits with
-- perennial_return_permits, so that a transaction can owe them.
CREATE FUNCTION perennial_return_permits_now(
    p_pool_ids smallint[],
    p_stripes smallint[],
    p_counts integer[]
) RETURNS void
LANGUAGE plpgsql
SET search_path = perennial, pg_temp
AS $perennial$
DECLARE
    v_rec record;
    v_pool record;
    v_pool_ids smallint[] := '{}';
    v_stripes smallint[] := '{}';
    v_counts integer[] := '{}';
    v_above bigint;
    v_given_up integer;
BEGIN
    FOR v_rec IN
        SELECT r.pool_id, r.stripe, r.returned
        FROM unnest(p_pool_ids, p_stripes, p_counts) AS r(pool_id, stripe, returned)
        ORDER BY r.pool_id, r.stripe
    LOOP
        UPDATE perennial_queue_permit_stripes
        SET free = free + v_rec.returned
        WHERE pool_id = v_rec.pool_id
          AND stripe = v_rec.stripe;
        IF FOUND THEN
            v_pool_ids := array_append(v_pool_ids, v_rec.pool_id);
            v_stripes := array_append(v_stripes, v_rec.stripe);
            v_counts := array_append(v_counts, v_rec.returned);
        END IF;
    END LOOP;

    -- One read tells for each pool its owner and whether it is above its limit.
    FOR v_pool IN
        SELECT p.pool_id, p.kind, p.queue_id,
               p.permit_limit < (
                   SELECT sum(s.capacity)
                   FROM perennial_queue_permit_stripes s
                   WHERE s.pool_id = p.pool_id
               ) AS is_above
        FROM perennial_queue_permit_pools p
        WHERE p.pool_id = ANY (v_pool_ids)
        ORDER BY p.pool_id
    LOOP
        IF NOT v_pool.is_above THEN
            PERFORM perennial_owe_permit_notice(v_pool.kind, v_pool.queue_id);
            CONTINUE;
        END IF;

        -- One return at a time counts the permits above the limit: two that read the same sum would both give up the
        -- last one, and the pool would stay below its limit.
        PERFORM 1
        FROM perennial_queue_permit_pools
        WHERE pool_id = v_pool.pool_id
        FOR UPDATE;

        SELECT sum(s.capacity) - min(p.permit_limit)
        INTO v_above
        FROM perennial_queue_permit_pools p
        JOIN perennial_queue_permit_stripes s ON s.pool_id = p.pool_id
        WHERE p.pool_id = v_pool.pool_id;

        FOR v_rec IN
            SELECT r.stripe, r.returned
            FROM unnest(v_pool_ids, v_stripes, v_counts) AS r(pool_id, stripe, returned)
            WHERE r.pool_id = v_pool.pool_id
            ORDER BY r.stripe
        LOOP
            EXIT WHEN v_above <= 0;
            v_given_up := least(v_above, v_rec.returned);
            UPDATE perennial_queue_permit_stripes
            SET capacity = capacity - v_given_up,
                free = free - v_given_up
            WHERE pool_id = v_pool.pool_id
              AND stripe = v_rec.stripe;
            v_above := v_above - v_given_up;
        END LOOP;

        IF EXISTS (
            SELECT 1
            FROM unnest(v_pool_ids, v_stripes) AS r(pool_id, stripe)
            JOIN perennial_queue_permit_stripes s ON s.pool_id = r.pool_id AND s.stripe = r.stripe
            WHERE r.pool_id = v_pool.pool_id AND s.free > 0
        ) THEN
            PERFORM perennial_owe_permit_notice(v_pool.kind, v_pool.queue_id);
        END IF;
    END LOOP;
END;
$perennial$;

-- The entries of the list p_owed of owed permit returns, summed by stripe: each (pool, stripe) is named once. An empty
-- list has no entry.
--
-- The list is text, 'pool:stripe:count,' for each entry. Only this function reads that form, and only
-- perennial_return_permits writes it.
CREATE FUNCTION perennial_owed_permit_returns_of(p_owed text)
RETURNS TABLE (pool_id smallint, stripe smallint, returned integer)
LANGUAGE sql IMMUTABLE STRICT
SET search_path = perennial, pg_temp
AS $perennial$
    SELECT split_part(e.entry, ':', 1)::smallint,
           split_part(e.entry, ':', 2)::smallint,
           sum(split_part(e.entry, ':', 3)::integer)::integer
    FROM unnest(string_to_array(rtrim(p_owed, ','), ',')) AS e(entry)
    GROUP BY 1, 2;
$perennial$;

-- Returns p_counts[i] permits to stripe p_stripes[i] of pool p_pool_ids[i]. Each (pool, stripe) is named once. It is the
-- entry of every permit return, and the transaction says when the return is made:
--   - with no setting, at once (perennial_return_permits_now);
--   - with the transaction-local setting 'perennial.permit_returns' = 'owed', at the commit. The function writes no row
--     and locks nothing: it adds its entries to the transaction-local setting 'perennial.permit_returns_owed', and
--     perennial_return_owed_permits returns the whole list as the last lock of the transaction. So no lock of the
--     transaction that waits comes after a permit stripe, however many statements it has.
--
-- The core sets 'owed' in the command that begins the transaction, and the command that commits it returns the list. A
-- session that sets it by hand must call perennial_return_owed_permits before its COMMIT, or the permits stay in use.
--
-- A rollback, also to a savepoint, restores the list with the rows. When the text is longer than c_fold_above_chars
-- characters, the function sums it by stripe and writes it again. So the count of the stripes bounds the list, and no
-- entry is dropped.
CREATE FUNCTION perennial_return_permits(
    p_pool_ids smallint[],
    p_stripes smallint[],
    p_counts integer[]
) RETURNS void
LANGUAGE plpgsql
SET search_path = perennial, pg_temp
AS $perennial$
DECLARE
    -- Engine tuning. A larger value sums the list less often and copies a longer text at each return. The answer does
    -- not change: the return sums the entries of each stripe, whether they were summed before or not.
    c_fold_above_chars CONSTANT integer := 8192;
    v_owed text;
BEGIN
    IF coalesce(current_setting('perennial.permit_returns', true), '') <> 'owed' THEN
        PERFORM perennial_return_permits_now(p_pool_ids, p_stripes, p_counts);
        RETURN;
    END IF;

    SELECT coalesce(current_setting('perennial.permit_returns_owed', true), '')
           || coalesce(string_agg(format('%s:%s:%s,', r.pool_id, r.stripe, r.returned), ''), '')
    INTO v_owed
    FROM unnest(p_pool_ids, p_stripes, p_counts) AS r(pool_id, stripe, returned);

    IF length(v_owed) > c_fold_above_chars THEN
        SELECT string_agg(format('%s:%s:%s,', f.pool_id, f.stripe, f.returned), '')
        INTO v_owed
        FROM perennial_owed_permit_returns_of(v_owed) f;
    END IF;
    PERFORM set_config('perennial.permit_returns_owed', v_owed, true);
END;
$perennial$;

-- Returns every permit that the transaction owes (perennial_return_permits), in one call and summed by stripe. The list is
-- empty after it, so a second call in the transaction finds nothing. Answers whether the transaction owed a return.
--
-- Locks: those of perennial_return_permits_now. The commit command of the core calls it as the last lock of its
-- transaction: only the COMMIT comes after it. A database step also calls it before the SQL of its body, so that the
-- transaction owes nothing while that SQL runs; no statement before the body returns a permit, so that call finds an
-- empty list and takes no lock.
CREATE FUNCTION perennial_return_owed_permits() RETURNS boolean
LANGUAGE plpgsql
SET search_path = perennial, pg_temp
AS $perennial$
DECLARE
    v_owed text := coalesce(current_setting('perennial.permit_returns_owed', true), '');
BEGIN
    IF v_owed = '' THEN
        RETURN false;
    END IF;
    PERFORM set_config('perennial.permit_returns_owed', '', true);
    PERFORM perennial_return_permits_now(array_agg(f.pool_id), array_agg(f.stripe), array_agg(f.returned))
    FROM perennial_owed_permit_returns_of(v_owed) f;
    RETURN true;
END;
$perennial$;

-- Returns the permits that one attempt entry of route p_route_id held.
CREATE FUNCTION perennial_return_attempt_permits(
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

-- Returns the permits that a set of entries held: entry i has the route p_route_ids[i], the queue stripe
-- p_queue_stripes[i] and the cluster stripe p_cluster_stripes[i] (NULL: the entry held no such permit). The three
-- arrays have one length. The entries are attempts, wake-ups or both.
--
-- It makes one call of perennial_return_permits, with one count for each (pool, stripe). Entries that held no permit, and
-- an empty set, return nothing and owe no notice.
--
-- Locks: those of perennial_return_permits, so the stripes in ascending (pool_id, stripe) order. This call is the last
-- lock of its caller: the caller has every entry and every other row that it waits for before it. A writer that waits
-- for an entry while it holds a stripe can wait for a writer that holds the entry and returns a permit to that stripe.
CREATE FUNCTION perennial_return_permits_of_entries(
    p_route_ids integer[],
    p_queue_stripes smallint[],
    p_cluster_stripes smallint[]
) RETURNS void
LANGUAGE plpgsql
SET search_path = perennial, pg_temp
AS $perennial$
BEGIN
    PERFORM perennial_return_permits(array_agg(h.pool_id), array_agg(h.stripe), array_agg(h.held))
    FROM (
        SELECT s.pool_id, s.stripe, count(*)::integer AS held
        FROM (
            SELECT p.pool_id, u.queue_stripe AS stripe
            FROM unnest(p_route_ids, p_queue_stripes) AS u(route_id, queue_stripe)
            JOIN perennial_claim_routes r ON r.route_id = u.route_id
            JOIN perennial_queue_permit_pools p
              ON p.kind = 1 AND p.queue_id = r.queue_id
            WHERE u.queue_stripe IS NOT NULL
            UNION ALL
            SELECT p.pool_id, u.cluster_stripe AS stripe
            FROM unnest(p_cluster_stripes) AS u(cluster_stripe)
            JOIN perennial_queue_permit_pools p ON p.kind = 2
            WHERE u.cluster_stripe IS NOT NULL
        ) s
        GROUP BY s.pool_id, s.stripe
    ) h
    HAVING count(*) > 0;
END;
$perennial$;

------------------------------------------------------------------------------------------------------------------------
-- Internal helper: allocate next unused place number in 1..10000 under limit key lock
------------------------------------------------------------------------------------------------------------------------

CREATE FUNCTION perennial_run_limit_next_place(
    p_limit integer,
    p_key uuid
) RETURNS integer
LANGUAGE plpgsql
SET search_path = perennial, pg_temp
AS $perennial$
DECLARE
    v_next integer;
BEGIN
    SELECT coalesce(max(place), 0) + 1
    INTO v_next
    FROM perennial_run_limit_places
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
        FROM perennial_run_limit_places pl
        WHERE pl.run_limit_id = p_limit
          AND pl.key_digest = p_key
          AND pl.place = g.p
    )
    ORDER BY g.p
    LIMIT 1;

    IF v_next IS NULL THEN
        RAISE EXCEPTION 'perennial_run_limit_next_place: no unused place available for limit % key %',
            p_limit, p_key;
    END IF;

    RETURN v_next;
END;
$perennial$;

------------------------------------------------------------------------------------------------------------------------
-- Run-limit helpers (caller holds limit key advisory lock 1213354828)
------------------------------------------------------------------------------------------------------------------------

-- Promote oldest waiters into newly opened places while places < max_open.
CREATE FUNCTION perennial_run_limit_grow_key(
    p_limit integer,
    p_key uuid
) RETURNS integer
LANGUAGE plpgsql
SET search_path = perennial, pg_temp
AS $perennial$
DECLARE
    v_limit perennial_run_limits%ROWTYPE;
    v_key perennial_run_limit_keys%ROWTYPE;
    v_waiter record;
    v_place integer;
    v_route_id integer;
    v_now timestamptz := perennial_now();
    v_grown integer := 0;
BEGIN
    SELECT * INTO v_limit
    FROM perennial_run_limits
    WHERE run_limit_id = p_limit;
    IF NOT FOUND THEN
        RETURN 0;
    END IF;

    LOOP
        SELECT * INTO v_key
        FROM perennial_run_limit_keys
        WHERE run_limit_id = p_limit
          AND key_digest = p_key
        FOR UPDATE;
        EXIT WHEN NOT FOUND OR v_key.waiters = 0 OR v_key.places >= v_limit.max_open;

        SELECT * INTO v_waiter
        FROM perennial_run_limit_waiters
        WHERE run_limit_id = p_limit
          AND key_digest = p_key
        ORDER BY arrival_seq
        LIMIT 1
        FOR UPDATE;
        EXIT WHEN NOT FOUND;

        v_place := perennial_run_limit_next_place(p_limit, p_key);

        INSERT INTO perennial_run_limit_places (
            key_digest, holder_id, taken_from, reuse_from, run_limit_id, place, holder_kind
        )
        VALUES (
            p_key, v_waiter.subject_id, v_now, NULL, p_limit, v_place, v_waiter.subject_kind
        );

        DELETE FROM perennial_run_limit_waiters
        WHERE run_limit_id = p_limit
          AND key_digest = p_key
          AND arrival_seq = v_waiter.arrival_seq;

        UPDATE perennial_run_limit_keys
        SET places = places + 1,
            holders = holders + 1,
            waiters = waiters - 1,
            idle_from = NULL
        WHERE run_limit_id = p_limit
          AND key_digest = p_key;

        v_route_id := NULL;
        IF v_waiter.subject_kind = 1 THEN
            UPDATE perennial_attempt_queue
            SET state = 1,
                parked_at = NULL,
                limit_wait_seq = NULL,
                due_at = v_now
            WHERE task_run_id = v_waiter.subject_id
              AND state = 6
            RETURNING route_id INTO v_route_id;
        ELSIF v_waiter.subject_kind = 2 THEN
            UPDATE perennial_wake_up_queue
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
            PERFORM perennial_owe_notice('perennial_route_' || v_route_id, v_waiter.subject_id::text);
        END IF;

        v_grown := v_grown + 1;
    END LOOP;

    RETURN v_grown;
END;
$perennial$;

-- Delete excess free places while places > max_open.
CREATE FUNCTION perennial_run_limit_shrink_free(
    p_limit integer,
    p_key uuid
) RETURNS integer
LANGUAGE plpgsql
SET search_path = perennial, pg_temp
AS $perennial$
DECLARE
    v_limit perennial_run_limits%ROWTYPE;
    v_key perennial_run_limit_keys%ROWTYPE;
    v_place integer;
    v_now timestamptz := perennial_now();
    v_shrunk integer := 0;
BEGIN
    SELECT * INTO v_limit
    FROM perennial_run_limits
    WHERE run_limit_id = p_limit;
    IF NOT FOUND THEN
        RETURN 0;
    END IF;

    LOOP
        SELECT * INTO v_key
        FROM perennial_run_limit_keys
        WHERE run_limit_id = p_limit
          AND key_digest = p_key
        FOR UPDATE;
        EXIT WHEN NOT FOUND OR v_key.places <= v_limit.max_open;

        SELECT place INTO v_place
        FROM perennial_run_limit_places
        WHERE run_limit_id = p_limit
          AND key_digest = p_key
          AND holder_id IS NULL
        ORDER BY reuse_from, place
        LIMIT 1
        FOR UPDATE;
        EXIT WHEN NOT FOUND;

        DELETE FROM perennial_run_limit_places
        WHERE run_limit_id = p_limit
          AND key_digest = p_key
          AND place = v_place;

        UPDATE perennial_run_limit_keys
        SET places = places - 1,
            idle_from = CASE
                WHEN holders = 0 AND waiters = 0 THEN
                    coalesce(
                        (
                            SELECT max(reuse_from)
                            FROM perennial_run_limit_places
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
$perennial$;

-- Arrive one limited subject (kind 1 task run, kind 2 workflow run) under the limit key lock.
-- Returns status IN ('HELD', 'WAITING', 'REFUSED'), due_at when HELD, wait_seq when WAITING.
CREATE FUNCTION perennial_run_limit_arrive_locked(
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
SET search_path = perennial, pg_temp
AS $perennial$
#variable_conflict use_column
DECLARE
    v_limit perennial_run_limits%ROWTYPE;
    v_key perennial_run_limit_keys%ROWTYPE;
    v_place integer;
    v_from timestamptz;
    v_seq bigint;
    v_now timestamptz := perennial_now();
BEGIN
    SELECT * INTO v_limit
    FROM perennial_run_limits
    WHERE run_limit_id = p_limit;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'perennial_run_limit_arrive_locked: run limit % is not registered', p_limit;
    END IF;

    SELECT * INTO v_key
    FROM perennial_run_limit_keys
    WHERE run_limit_id = p_limit
      AND key_digest = p_key
    FOR UPDATE;

    IF NOT FOUND THEN
        INSERT INTO perennial_run_limit_keys (
            key_digest, idle_from, run_limit_id, places, holders, waiters
        )
        VALUES (p_key, NULL, p_limit, 1, 1, 0);

        INSERT INTO perennial_run_limit_places (
            key_digest, holder_id, taken_from, reuse_from, run_limit_id, place, holder_kind
        )
        VALUES (p_key, p_subject, v_now, NULL, p_limit, 1, p_kind);

        RETURN QUERY SELECT 'HELD'::text, v_now, NULL::bigint;
        RETURN;
    END IF;

    PERFORM perennial_run_limit_shrink_free(p_limit, p_key);
    PERFORM perennial_run_limit_grow_key(p_limit, p_key);

    SELECT * INTO v_key
    FROM perennial_run_limit_keys
    WHERE run_limit_id = p_limit
      AND key_digest = p_key;

    IF v_key.waiters = 0 AND v_key.holders < v_limit.max_open THEN
        -- First prefer a free place whose reuse delay has already passed.
        SELECT place INTO v_place
        FROM perennial_run_limit_places
        WHERE run_limit_id = p_limit
          AND key_digest = p_key
          AND holder_id IS NULL
          AND reuse_from <= v_now
        ORDER BY reuse_from, place
        LIMIT 1
        FOR UPDATE;

        IF FOUND THEN
            UPDATE perennial_run_limit_places
            SET holder_id = p_subject,
                holder_kind = p_kind,
                taken_from = v_now,
                reuse_from = NULL
            WHERE run_limit_id = p_limit
              AND key_digest = p_key
              AND place = v_place;

            UPDATE perennial_run_limit_keys
            SET holders = holders + 1,
                idle_from = NULL
            WHERE run_limit_id = p_limit
              AND key_digest = p_key;

            RETURN QUERY SELECT 'HELD'::text, v_now, NULL::bigint;
            RETURN;
        ELSIF v_key.places < v_limit.max_open THEN
            v_place := perennial_run_limit_next_place(p_limit, p_key);

            INSERT INTO perennial_run_limit_places (
                key_digest, holder_id, taken_from, reuse_from, run_limit_id, place, holder_kind
            )
            VALUES (p_key, p_subject, v_now, NULL, p_limit, v_place, p_kind);

            UPDATE perennial_run_limit_keys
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
            FROM perennial_run_limit_places
            WHERE run_limit_id = p_limit
              AND key_digest = p_key
              AND holder_id IS NULL
            ORDER BY reuse_from, place
            LIMIT 1
            FOR UPDATE;

            IF FOUND THEN
                UPDATE perennial_run_limit_places
                SET holder_id = p_subject,
                    holder_kind = p_kind,
                    taken_from = v_from,
                    reuse_from = NULL
                WHERE run_limit_id = p_limit
                  AND key_digest = p_key
                  AND place = v_place;

                UPDATE perennial_run_limit_keys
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

    v_seq := nextval('perennial_run_limit_arrival_seq');

    INSERT INTO perennial_run_limit_waiters (
        subject_id, key_digest, arrival_seq, run_limit_id, subject_kind, retention_class_id
    )
    VALUES (p_subject, p_key, v_seq, p_limit, p_kind, p_class);

    UPDATE perennial_run_limit_keys
    SET waiters = waiters + 1
    WHERE run_limit_id = p_limit
      AND key_digest = p_key;

    RETURN QUERY SELECT 'WAITING'::text, NULL::timestamptz, v_seq;
END;
$perennial$;

-- Release or transfer a holder's place under the limit key lock, applying shrink and grow rules.
CREATE FUNCTION perennial_run_limit_move_place_locked(
    p_limit integer,
    p_key uuid,
    p_holder uuid
) RETURNS void
LANGUAGE plpgsql
SET search_path = perennial, pg_temp
AS $perennial$
DECLARE
    v_limit perennial_run_limits%ROWTYPE;
    v_key perennial_run_limit_keys%ROWTYPE;
    v_waiter record;
    v_place integer;
    v_taken timestamptz;
    v_next timestamptz;
    v_route_id integer;
    v_now timestamptz := perennial_now();
BEGIN
    SELECT * INTO v_limit
    FROM perennial_run_limits
    WHERE run_limit_id = p_limit;
    IF NOT FOUND THEN
        RETURN;
    END IF;

    SELECT * INTO v_key
    FROM perennial_run_limit_keys
    WHERE run_limit_id = p_limit
      AND key_digest = p_key
    FOR UPDATE;
    IF NOT FOUND THEN
        RETURN;
    END IF;

    SELECT place, taken_from INTO v_place, v_taken
    FROM perennial_run_limit_places
    WHERE run_limit_id = p_limit
      AND key_digest = p_key
      AND holder_id = p_holder
    FOR UPDATE;
    IF NOT FOUND THEN
        RETURN;
    END IF;

    -- A holder that ends before it may use its place used none of the rate: the place is free from that same time.
    v_next := CASE
        WHEN v_taken > v_now THEN v_taken
        WHEN v_limit.place_reuse_from = 1 THEN greatest(v_now, v_taken + v_limit.place_reuse_after)
        WHEN v_limit.place_reuse_from = 2 THEN v_now + v_limit.place_reuse_after
        ELSE v_now
    END;

    IF v_key.places > v_limit.max_open THEN
        -- Limit was reduced: delete this excess place instead of reassigning or freeing it.
        DELETE FROM perennial_run_limit_places
        WHERE run_limit_id = p_limit
          AND key_digest = p_key
          AND place = v_place;

        UPDATE perennial_run_limit_keys
        SET places = places - 1,
            holders = holders - 1,
            idle_from = CASE
                WHEN holders - 1 = 0 AND waiters = 0 THEN
                    coalesce(
                        (
                            SELECT max(reuse_from)
                            FROM perennial_run_limit_places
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
        FROM perennial_run_limit_waiters
        WHERE run_limit_id = p_limit
          AND key_digest = p_key
        ORDER BY arrival_seq
        LIMIT 1
        FOR UPDATE;

        IF FOUND THEN
            UPDATE perennial_run_limit_places
            SET holder_id = v_waiter.subject_id,
                holder_kind = v_waiter.subject_kind,
                taken_from = v_next,
                reuse_from = NULL
            WHERE run_limit_id = p_limit
              AND key_digest = p_key
              AND place = v_place;

            DELETE FROM perennial_run_limit_waiters
            WHERE run_limit_id = p_limit
              AND key_digest = p_key
              AND arrival_seq = v_waiter.arrival_seq;

            UPDATE perennial_run_limit_keys
            SET waiters = waiters - 1
            WHERE run_limit_id = p_limit
              AND key_digest = p_key;

            v_route_id := NULL;
            IF v_waiter.subject_kind = 1 THEN
                UPDATE perennial_attempt_queue
                SET state = 1,
                    parked_at = NULL,
                    limit_wait_seq = NULL,
                    due_at = v_next
                WHERE task_run_id = v_waiter.subject_id
                  AND state = 6
                RETURNING route_id INTO v_route_id;
            ELSIF v_waiter.subject_kind = 2 THEN
                -- the next timer of the waiting run (deadline) can come before the time from which
                -- it may use the place: the wake-up at the timer ends the run
                UPDATE perennial_wake_up_queue
                SET state = 1,
                    parked_at = NULL,
                    limit_wait_seq = NULL,
                    due_at = least(v_next, deadline),
                    deadline = NULL
                WHERE workflow_run_id = v_waiter.subject_id
                  AND state = 6
                RETURNING route_id INTO v_route_id;
            END IF;

            IF v_route_id IS NOT NULL THEN
                PERFORM perennial_owe_notice('perennial_route_' || v_route_id, v_waiter.subject_id::text);
            END IF;
        ELSE
            UPDATE perennial_run_limit_places
            SET holder_id = NULL,
                holder_kind = NULL,
                taken_from = NULL,
                reuse_from = v_next
            WHERE run_limit_id = p_limit
              AND key_digest = p_key
              AND place = v_place;

            UPDATE perennial_run_limit_keys
            SET holders = holders - 1,
                idle_from = CASE
                    WHEN holders - 1 = 0 AND waiters = 0 THEN
                        greatest(
                            v_next,
                            coalesce(
                                (
                                    SELECT max(reuse_from)
                                    FROM perennial_run_limit_places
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

    PERFORM perennial_run_limit_shrink_free(p_limit, p_key);
    PERFORM perennial_run_limit_grow_key(p_limit, p_key);

    SELECT * INTO v_key
    FROM perennial_run_limit_keys
    WHERE run_limit_id = p_limit
      AND key_digest = p_key;

    IF FOUND AND v_key.holders = 0 AND v_key.waiters = 0 AND v_limit.place_reuse_after IS NULL THEN
        DELETE FROM perennial_run_limit_places
        WHERE run_limit_id = p_limit
          AND key_digest = p_key;
        DELETE FROM perennial_run_limit_keys
        WHERE run_limit_id = p_limit
          AND key_digest = p_key;
    END IF;
END;
$perennial$;

-- Remove a waiting subject from its run-limit wait line under the limit key lock.
CREATE FUNCTION perennial_run_limit_remove_waiter_locked(
    p_limit integer,
    p_key uuid,
    p_subject uuid
) RETURNS void
LANGUAGE plpgsql
SET search_path = perennial, pg_temp
AS $perennial$
DECLARE
    v_removed integer;
    v_now timestamptz := perennial_now();
BEGIN
    PERFORM 1
    FROM perennial_run_limit_keys
    WHERE run_limit_id = p_limit
      AND key_digest = p_key
    FOR UPDATE;
    IF NOT FOUND THEN
        RETURN;
    END IF;

    DELETE FROM perennial_run_limit_waiters
    WHERE run_limit_id = p_limit
      AND key_digest = p_key
      AND subject_id = p_subject;
    GET DIAGNOSTICS v_removed = ROW_COUNT;

    IF v_removed > 0 THEN
        UPDATE perennial_run_limit_keys
        SET waiters = waiters - v_removed,
            idle_from = CASE
                WHEN holders = 0 AND waiters - v_removed = 0 THEN
                    coalesce(
                        (
                            SELECT max(reuse_from)
                            FROM perennial_run_limit_places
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
$perennial$;

------------------------------------------------------------------------------------------------------------------------
-- Leaf-name resolution helper for partitioned task-family fact tables
------------------------------------------------------------------------------------------------------------------------

-- Computes the exact leaf table name for a task-family fact table (`perennial_task_runs`,
-- `perennial_task_run_ends`, `perennial_task_run_superseded_attempts`) so point lookups
-- target the single leaf (2 relation locks) rather than locking every partition of the parent.
CREATE FUNCTION perennial_task_fact_leaf_name(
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
    SELECT rc.kind, rc.leaf_days
    INTO v_kind, v_leaf_days
    FROM perennial.perennial_retention_classes rc
    WHERE rc.retention_class_id = p_retention_class_id;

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
-- Unified set-based task-run end and retry batch function
------------------------------------------------------------------------------------------------------------------------

-- Waits for the advisory lock (p_namespace, p_key) of this transaction, which another transaction holds, up to
-- p_wait_ends. true: the lock is held now. false: the time is over, and the caller holds what it held before.
-- The block below is a subtransaction: a wait that times out gives its lock request and the setting back.
CREATE FUNCTION perennial_wait_for_held_lock(
    p_namespace integer,
    p_key integer,
    p_is_shared boolean,
    p_wait_ends timestamptz
) RETURNS boolean
LANGUAGE plpgsql
SET search_path = perennial, pg_temp
AS $perennial$
DECLARE
    v_milliseconds integer := floor(extract(epoch FROM p_wait_ends - perennial_clock_timestamp()) * 1000);
    v_lock_timeout_before text := current_setting('lock_timeout');
BEGIN
    -- 0 would be no limit for lock_timeout.
    IF v_milliseconds < 1 THEN
        RETURN false;
    END IF;
    PERFORM set_config('lock_timeout', v_milliseconds::text, true);
    IF p_is_shared THEN
        PERFORM pg_advisory_xact_lock_shared(p_namespace, p_key);
    ELSE
        PERFORM pg_advisory_xact_lock(p_namespace, p_key);
    END IF;
    PERFORM set_config('lock_timeout', v_lock_timeout_before, true);
    RETURN true;
EXCEPTION WHEN lock_not_available THEN
    RETURN false;
END;
$perennial$;

-- The single SQL writer to `perennial_task_run_ends` and `perennial_task_run_superseded_attempts`.
-- Executes up to 64 ends/retries of any mix of outcomes in one set-based statement:
--   - one packed `perennial_feed_pending` group row per batch of terminal ends (and one per
--     batch of superseded retries) via `string_agg(perennial_feed_event(...))`;
--   - leaf-targeted point lookups for retry `max_attempts`, idempotency `key_digest` fallback,
--     and refused-write classification (avoiding parent-table partition lock fan-out);
--   - one set-based `perennial_run_change_notices` probe after entry deletion;
--   - one return of the permits of the deleted entries, in ascending `(pool_id, stripe)` order, as the last lock.
-- The batch writes one time. The end of a workflow step is written under the lock of its run, so a batch with a step
-- reads the wall clock after it holds the lock: the start of the transaction can be before a command that held the lock
-- first. A batch with no step takes no run lock and writes the start of its transaction.
-- The shared lock S of the run of each queued step is held from before the first write until the commit. A change of the
-- state of a run takes the exclusive lock, so it waits for the batch, and the state, the version, the placement, the
-- priority and the limit of a run are read once for all its steps in the batch.
-- p_run_locked_at: the time that a caller read under lock X of the run that owns every item, when the caller writes rows
-- of its own in the same operation (a wake-up that ends its open steps).
-- p_held_lock_wait_ms: how long the batch waits, in all, for the locks of workflow runs and of limit keys that other
-- transactions hold. An item whose lock is still held after it answers LOCK_HELD and nothing of it is written; the
-- other items are written. NULL: the batch waits until each lock is free, and no item answers LOCK_HELD.
CREATE FUNCTION perennial_end_task_run_batch(
    p_task_run_ids uuid[],
    p_retention_class_ids smallint[],
    p_ended_bys smallint[],
    p_outcomes smallint[],
    p_worker_ids integer[] DEFAULT NULL,
    p_claim_generations bigint[] DEFAULT NULL,
    p_attempts smallint[] DEFAULT NULL,
    p_ended_hows smallint[] DEFAULT NULL,
    p_exit_kinds smallint[] DEFAULT NULL,
    p_exit_values integer[] DEFAULT NULL,
    p_error_codes text[] DEFAULT NULL,
    p_error_messages text[] DEFAULT NULL,
    p_results bytea[] DEFAULT NULL,
    p_error_datas bytea[] DEFAULT NULL,
    p_retries boolean[] DEFAULT NULL,
    p_retry_delay_us bigint[] DEFAULT NULL,
    p_retry_route_ids integer[] DEFAULT NULL,
    p_next_suspect_counts smallint[] DEFAULT NULL,
    p_key_digests uuid[] DEFAULT NULL,
    p_lookup_key_digests boolean[] DEFAULT NULL,
    p_direct_invocations smallint[] DEFAULT NULL,
    p_direct_claimed_ats timestamptz[] DEFAULT NULL,
    p_direct_began_ats timestamptz[] DEFAULT NULL,
    p_direct_task_name_ids integer[] DEFAULT NULL,
    p_direct_workflow_run_ids uuid[] DEFAULT NULL,
    p_run_locked_at timestamptz DEFAULT NULL,
    p_held_lock_wait_ms integer DEFAULT NULL
) RETURNS TABLE (
    task_run_id uuid,
    write_status text,
    ended_at timestamptz,
    next_attempt smallint,
    retry_due_at timestamptz,
    missing_leaf text
)
LANGUAGE plpgsql
SET search_path = perennial, pg_temp
AS $perennial$
#variable_conflict use_column
DECLARE
    v_n integer := coalesce(cardinality(p_task_run_ids), 0);
    v_now timestamptz;
    v_xact_id bigint;
    v_i integer;
    v_lock_key integer;
    v_has_any_retry boolean := false;
    v_has_any_error_code boolean := false;
    v_needs_code_check boolean := false;
    v_has_any_direct boolean := false;
    v_is_run_locked boolean := false;
    v_lock_wait_ends timestamptz;
    v_held_run_keys integer[] := '{}';
    v_held_limit_keys integer[] := '{}';
    v_direct_admitted boolean[];
    v_max_attempts_arr smallint[];
    v_run_states smallint[];
    v_retry_wf_id uuid;
    v_error_code_ids integer[];
    v_leaf text;
    v_rc_kind smallint;
    v_rc_leaf_days smallint;
    v_birth_date date;
    v_leaf_width integer;
    v_lower_date date;
    v_upper_date date;
    v_today date;
    v_range_state smallint;
    v_range_purged_at timestamptz;
    v_ma smallint;
    v_kd uuid;
    v_ord integer;
    v_tid uuid;
    v_cls smallint;
    v_eb smallint;
    v_wid integer;
    v_gen bigint;
    v_att smallint;
    v_live perennial_attempt_queue%ROWTYPE;
    v_sup perennial_task_run_superseded_attempts%ROWTYPE;
    v_end perennial_task_run_ends%ROWTYPE;
    v_found boolean;
    v_rowcount integer;
    v_exists boolean;

    -- The values of the one direct item that the early branch ends.
    v_direct_error_code_id integer;
    v_direct_final_error_code_id integer;
    v_direct_claimed_at timestamptz;
    v_direct_begun_at timestamptz;
    v_direct_ended_at timestamptz;

    -- Deleted-item summary arrays populated by the single set-based CTE.
    v_del_ords integer[];
    v_del_ids uuid[];
    v_del_is_direct boolean[];
    v_del_will_retry boolean[];
    v_del_ended_ats timestamptz[];
    v_del_next_attempts smallint[];
    v_del_retry_due_ats timestamptz[];
    v_del_states smallint[];
    v_del_origins smallint[];
    v_del_classes smallint[];
    v_del_routes integer[];
    v_del_priorities smallint[];
    v_del_qstripes smallint[];
    v_del_cstripes smallint[];
    v_del_limit_ids integer[];
    v_del_limit_keys uuid[];
    v_del_wf_ids uuid[];
    v_del_step_seqs integer[];
    v_del_task_name_ids integer[];
    v_del_deadlines timestamptz[];
    v_del_next_routes integer[];
    v_del_next_suspects smallint[];
    v_del_failed_begins smallint[];
    v_del_ended_bys smallint[];
    v_del_outcomes smallint[];
    v_del_key_digests uuid[];
    v_del_lookup_keys boolean[];
    v_del_sent_alone smallint[];
    v_del_ended_hows smallint[];

    v_del_count integer := 0;
    v_has_permits boolean := false;
    v_has_retries boolean := false;
    v_has_limits boolean := false;
    v_has_key_work boolean := false;
    v_has_step_ends boolean := false;
    v_has_step_retries boolean := false;
    v_tells_about_task boolean := false;
    v_retry_parked boolean[];
    v_step_seq integer;
    v_wf_leaf text;
    v_wf_state smallint;
    v_wf_version_id integer;
    v_wf_pending_version_id integer;
    v_wf_placement smallint;
    v_wf_start_priority smallint;
    v_wf_limit_id integer;
    v_wf_limit_key uuid;
    -- The workflow runs of the ended steps, each once, and the state of each (NULL: its row is gone).
    v_fact_run_ids uuid[] := '{}';
    v_fact_states smallint[] := '{}';
    v_fact integer;
    v_arm_wf_ids uuid[] := '{}';
    v_arm_classes smallint[] := '{}';
    v_arm_eff_versions integer[] := '{}';
    v_arm_placements smallint[] := '{}';
    v_arm_start_priorities smallint[] := '{}';
    v_arm_limit_ids integer[] := '{}';
    v_arm_limit_keys uuid[] := '{}';
    v_arm_rec record;
    v_arm_route_id integer;
    v_arm_priority smallint;
    v_ended_ids uuid[] := '{}';
    v_ended_ats timestamptz[] := '{}';
    v_key_update_digests uuid[] := '{}';
    v_key_update_ids uuid[] := '{}';
    v_key_update_outcomes smallint[] := '{}';
    v_key_update_ats timestamptz[] := '{}';

    -- Output arrays indexed 1..v_n matching input ordinal order.
    v_out_statuses text[];
    v_out_ended_ats timestamptz[];
    v_out_next_attempts smallint[];
    v_out_retry_due_ats timestamptz[];
    v_out_missing_leaves text[];
BEGIN
    IF v_n = 0 THEN
        RETURN;
    END IF;

    -- The function reads rows after it waited for a lock, and only READ COMMITTED gives such a read a new snapshot. A
    -- caller that sends the end in autocommit has the level of its session, and the session setting of the core does
    -- not hold behind PgBouncer in transaction mode. So at another level the function takes no lock and writes
    -- nothing, and the caller sends the end again in a READ COMMITTED transaction of its own.
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RETURN QUERY
        SELECT u.tid, 'NEEDS_TRANSACTION'::text, NULL::timestamptz, NULL::smallint, NULL::timestamptz, NULL::text
        FROM unnest(p_task_run_ids) AS u(tid);
        RETURN;
    END IF;
    v_xact_id := pg_current_xact_id()::text::bigint;

    -- One direct step attempt that asks for no retry: the end that a wake-up writes for a step that it ran itself.
    -- A direct item has no queue entry. So it takes no lock of a run or of a limit key, returns no permit, starts no
    -- next attempt and wakes no parent, and the statements below would read the queue for nothing. An item that has
    -- no end and no superseded attempt yet gets its end row with its feed event and the notices of an end here, with
    -- the values that the statements below give it, and the function returns.
    -- Every other case goes on below: a batch of more than one item, a queued item, an item that asks for a retry,
    -- and an item that is there already (its answer comes from the classification at the end of the function).
    IF v_n = 1
       AND p_direct_invocations IS NOT NULL
       AND p_direct_invocations[1] IS NOT NULL
       AND (p_retries IS NULL OR p_retries[1] IS NOT TRUE) THEN
        IF p_ended_bys[1] IS NULL OR p_ended_bys[1] NOT BETWEEN 1 AND 10 THEN
            RAISE EXCEPTION 'perennial_end_task_run: invalid ended_by code %', p_ended_bys[1];
        END IF;
        IF p_direct_invocations[1] NOT IN (2, 3) THEN
            RAISE EXCEPTION 'perennial_end_task_run: invalid direct invocation %', p_direct_invocations[1];
        END IF;
        v_tid := p_task_run_ids[1];
        v_cls := p_retention_class_ids[1];
        v_att := CASE WHEN p_attempts IS NOT NULL THEN p_attempts[1] END;

        -- The wake-up holds the lock of the run: the end time is read now, or it is the time that the caller read.
        v_now := CASE
            WHEN p_run_locked_at IS NOT NULL THEN p_run_locked_at
            ELSE perennial.perennial_clock_timestamp()
        END;

        v_direct_error_code_id := NULL;
        IF p_error_codes IS NOT NULL AND p_error_codes[1] IS NOT NULL THEN
            SELECT ec.error_code_id
            INTO v_direct_error_code_id
            FROM perennial.perennial_error_codes ec
            WHERE ec.code = p_error_codes[1];
        END IF;

        -- The admission of a direct item, as below: it has no end, and no superseded attempt of its number. Each
        -- look names one leaf, so it locks one leaf and not every partition of the parent.
        v_exists := false;
        v_leaf := perennial.perennial_task_fact_leaf_name('perennial_task_run_ends', v_cls, v_tid);
        IF v_leaf IS NOT NULL AND to_regclass(format('perennial.%I', v_leaf)) IS NOT NULL THEN
            EXECUTE format(
                'SELECT EXISTS (SELECT 1 FROM perennial.%I WHERE task_run_id = $1 AND retention_class_id = $2)',
                v_leaf
            )
            INTO v_exists
            USING v_tid, v_cls;
        END IF;
        IF NOT v_exists AND v_att IS NOT NULL THEN
            v_leaf := perennial.perennial_task_fact_leaf_name('perennial_task_run_superseded_attempts', v_cls, v_tid);
            IF v_leaf IS NOT NULL AND to_regclass(format('perennial.%I', v_leaf)) IS NOT NULL THEN
                EXECUTE format(
                    'SELECT EXISTS (SELECT 1 FROM perennial.%I '
                    'WHERE task_run_id = $1 AND retention_class_id = $2 AND attempt = $3)',
                    v_leaf
                )
                INTO v_exists
                USING v_tid, v_cls, v_att;
            END IF;
        END IF;

        IF NOT v_exists THEN
            -- SQLSTATE 22H02, as below: an end with an error needs a registered code.
            IF p_outcomes[1] <> 1 AND v_direct_error_code_id IS NULL THEN
                RAISE EXCEPTION 'perennial_end_task_run: error code % is not registered in perennial_error_codes',
                    coalesce(CASE WHEN p_error_codes IS NOT NULL THEN p_error_codes[1] END, '<NULL>')
                    USING ERRCODE = '22H02';
            END IF;

            v_direct_final_error_code_id := CASE WHEN p_outcomes[1] = 1 THEN NULL ELSE v_direct_error_code_id END;
            v_direct_claimed_at := CASE WHEN p_direct_claimed_ats IS NOT NULL THEN p_direct_claimed_ats[1] END;
            v_direct_begun_at := greatest(
                CASE WHEN p_direct_began_ats IS NOT NULL THEN p_direct_began_ats[1] END,
                v_direct_claimed_at
            );
            v_direct_ended_at := greatest(v_now, v_direct_begun_at);

            -- The end row and its feed event in one statement. A step whose task run ends between two attempts
            -- names no attempt: then the row holds no fact of an attempt. The value of the step is on this row.
            WITH ended AS (
                INSERT INTO perennial.perennial_task_run_ends (
                    task_run_id, xact_id, ended_at, claimed_at, began_at,
                    claim_generation, worker_id, error_code_id, exit_value,
                    task_name_id, final_attempt, claims, ended_how, exit_kind,
                    outcome, ended_by, retention_class_id, origin,
                    error_message, result, error_data
                )
                VALUES (
                    v_tid,
                    v_xact_id,
                    v_direct_ended_at,
                    CASE WHEN v_att IS NOT NULL THEN v_direct_claimed_at END,
                    CASE WHEN v_att IS NOT NULL THEN v_direct_begun_at END,
                    CASE WHEN v_att IS NOT NULL AND p_claim_generations IS NOT NULL THEN p_claim_generations[1] END,
                    CASE WHEN v_att IS NOT NULL AND p_worker_ids IS NOT NULL THEN p_worker_ids[1] END,
                    v_direct_final_error_code_id,
                    CASE WHEN v_att IS NOT NULL AND p_exit_values IS NOT NULL THEN p_exit_values[1] END,
                    CASE WHEN p_direct_task_name_ids IS NOT NULL THEN p_direct_task_name_ids[1] END,
                    v_att,
                    CASE WHEN v_att IS NOT NULL THEN 1::smallint END,
                    CASE WHEN v_att IS NOT NULL AND p_ended_hows IS NOT NULL THEN p_ended_hows[1] END,
                    CASE WHEN v_att IS NOT NULL AND p_exit_kinds IS NOT NULL THEN p_exit_kinds[1] END,
                    p_outcomes[1],
                    p_ended_bys[1],
                    v_cls,
                    4::smallint,
                    CASE WHEN p_outcomes[1] IN (2, 4) AND p_error_messages IS NOT NULL THEN p_error_messages[1] END,
                    CASE WHEN p_outcomes[1] = 1 THEN
                        coalesce(CASE WHEN p_results IS NOT NULL THEN p_results[1] END, '\x006e756c6c'::bytea) END,
                    CASE WHEN p_outcomes[1] = 2 AND p_error_datas IS NOT NULL THEN p_error_datas[1] END
                )
            )
            INSERT INTO perennial.perennial_feed_pending (xact_id, seq, event_count, events)
            VALUES (
                v_xact_id,
                nextval('perennial.perennial_feed_pending_seq'),
                1::smallint,
                perennial.perennial_feed_event(
                    2::smallint,
                    v_tid,
                    CASE WHEN p_direct_workflow_run_ids IS NOT NULL THEN p_direct_workflow_run_ids[1] END,
                    p_outcomes[1],
                    p_ended_bys[1],
                    coalesce(v_direct_final_error_code_id, 0)::bigint,
                    v_direct_ended_at,
                    NULL::bytea,
                    NULL::text
                )
            );

            -- The look for a waiter is a statement of its own after the end row, as below: it reads with a snapshot
            -- of its own, so it sees a waiter that committed while the insert of the end row waited.
            INSERT INTO perennial.perennial_run_change_notices (
                target_id, noticed_at, value_name_id, target_kind, fact_kind
            )
            SELECT u.task_run_id, u.ended_at, 0, 1::smallint, 1::smallint
            FROM (SELECT v_tid AS task_run_id, v_direct_ended_at AS ended_at) AS u
            CROSS JOIN LATERAL (
                SELECT 1
                FROM perennial.perennial_run_change_waiters w
                WHERE w.target_id = u.task_run_id
                  AND w.target_kind = 1
                  AND w.fact_kind = 1
                LIMIT 1
            ) AS waited_for
            ON CONFLICT (target_id, fact_kind, value_name_id) DO NOTHING;
            IF FOUND THEN
                PERFORM perennial.perennial_owe_notice('perennial_waiting_runs', 'change');
            END IF;
            PERFORM perennial.perennial_owe_notice('task_done', v_tid::text);

            task_run_id := v_tid;
            write_status := 'APPLIED';
            ended_at := v_direct_ended_at;
            next_attempt := NULL;
            retry_due_at := NULL;
            missing_leaf := NULL;
            RETURN NEXT;
            RETURN;
        END IF;
    END IF;

    v_max_attempts_arr := array_fill(NULL::smallint, ARRAY[v_n]);
    v_run_states := array_fill(NULL::smallint, ARRAY[v_n]);
    v_error_code_ids := array_fill(NULL::integer, ARRAY[v_n]);
    v_direct_admitted := array_fill(false, ARRAY[v_n]);
    v_out_statuses := array_fill(NULL::text, ARRAY[v_n]);
    v_out_ended_ats := array_fill(NULL::timestamptz, ARRAY[v_n]);
    v_out_next_attempts := array_fill(NULL::smallint, ARRAY[v_n]);
    v_out_retry_due_ats := array_fill(NULL::timestamptz, ARRAY[v_n]);
    v_out_missing_leaves := array_fill(NULL::text, ARRAY[v_n]);

    FOR v_i IN 1..v_n LOOP
        IF p_ended_bys[v_i] IS NULL OR p_ended_bys[v_i] NOT BETWEEN 1 AND 10 THEN
            RAISE EXCEPTION 'perennial_end_task_run: invalid ended_by code %', p_ended_bys[v_i];
        END IF;
        IF p_direct_invocations IS NOT NULL AND p_direct_invocations[v_i] IS NOT NULL THEN
            IF p_direct_invocations[v_i] NOT IN (2, 3) THEN
                RAISE EXCEPTION 'perennial_end_task_run: invalid direct invocation %', p_direct_invocations[v_i];
            END IF;
            v_has_any_direct := true;
        END IF;
        IF p_retries IS NOT NULL AND p_retries[v_i] IS TRUE THEN
            v_has_any_retry := true;
            v_needs_code_check := true;
        END IF;
        IF p_outcomes[v_i] <> 1 THEN
            v_needs_code_check := true;
        END IF;
        IF p_error_codes IS NOT NULL AND p_error_codes[v_i] IS NOT NULL THEN
            v_has_any_error_code := true;
        END IF;
    END LOOP;

    IF p_held_lock_wait_ms IS NOT NULL THEN
        v_lock_wait_ends := perennial_clock_timestamp() + p_held_lock_wait_ms * interval '1 millisecond';
    END IF;

    -- Acquire shared workflow run advisory locks S(R) (1213354823) in ascending order
    -- BEFORE limit key locks (1213354828) and before locking/mutating any queue row.
    FOR v_lock_key IN
        SELECT DISTINCT perennial_workflow_run_lock_key(q.workflow_run_id)
        FROM perennial_attempt_queue q
        WHERE q.task_run_id = ANY(p_task_run_ids)
          AND q.origin = 4
          AND q.workflow_run_id IS NOT NULL
        ORDER BY 1
    LOOP
        IF p_held_lock_wait_ms IS NULL THEN
            PERFORM pg_advisory_xact_lock_shared(1213354823, v_lock_key);
        ELSIF NOT pg_try_advisory_xact_lock_shared(1213354823, v_lock_key)
              AND NOT perennial_wait_for_held_lock(1213354823, v_lock_key, true, v_lock_wait_ends) THEN
            v_held_run_keys := array_append(v_held_run_keys, v_lock_key);
            CONTINUE;
        END IF;
        v_is_run_locked := true;
    END LOOP;

    -- Acquire limit key advisory locks in ascending order before locking/mutating any queue row.
    -- Advisory locks are re-entrant within a transaction when the caller already holds them.
    FOR v_lock_key IN
        SELECT DISTINCT perennial_run_limit_lock_key(q.run_limit_id, q.limit_key_digest)
        FROM perennial_attempt_queue q
        WHERE q.task_run_id = ANY(p_task_run_ids)
          AND q.run_limit_id IS NOT NULL
          -- An item of a held run is not written, so it needs no lock of its limit key.
          AND NOT (
              cardinality(v_held_run_keys) > 0
              AND q.origin = 4
              AND q.workflow_run_id IS NOT NULL
              AND perennial_workflow_run_lock_key(q.workflow_run_id) = ANY(v_held_run_keys)
          )
        ORDER BY 1
    LOOP
        IF p_held_lock_wait_ms IS NULL THEN
            PERFORM pg_advisory_xact_lock(1213354828, v_lock_key);
        ELSIF NOT pg_try_advisory_xact_lock(1213354828, v_lock_key)
              AND NOT perennial_wait_for_held_lock(1213354828, v_lock_key, false, v_lock_wait_ends) THEN
            v_held_limit_keys := array_append(v_held_limit_keys, v_lock_key);
        END IF;
    END LOOP;

    -- Two runs or limit keys with one hash share a lock, so the hash decides here as it does above.
    IF cardinality(v_held_run_keys) > 0 OR cardinality(v_held_limit_keys) > 0 THEN
        FOR v_i IN
            SELECT u.ord::integer
            FROM unnest(p_task_run_ids) WITH ORDINALITY AS u(task_run_id, ord)
            JOIN perennial_attempt_queue q ON q.task_run_id = ANY(ARRAY[u.task_run_id])
            WHERE (
                q.origin = 4
                AND q.workflow_run_id IS NOT NULL
                AND perennial_workflow_run_lock_key(q.workflow_run_id) = ANY(v_held_run_keys)
            )
            OR (
                q.run_limit_id IS NOT NULL
                AND perennial_run_limit_lock_key(q.run_limit_id, q.limit_key_digest) = ANY(v_held_limit_keys)
            )
        LOOP
            v_out_statuses[v_i] := 'LOCK_HELD';
        END LOOP;
    END IF;

    -- An insert into a missing leaf fails the whole batch. So an entry whose leaf is missing is not ended, and the
    -- other items of the batch are written. The answer tells apart a leaf of a window that maintenance covers
    -- (LEAF_NOT_MADE: try again later) from a leaf of a window that maintenance does not cover (LEAF_GONE: upper date
    -- at or before today, or range closed-purged, detaching, or dropped).
    FOR v_i, v_leaf IN
        SELECT DISTINCT ON (u.ord) u.ord::integer, leaf.leaf_name
        FROM unnest(p_task_run_ids, p_retention_class_ids)
             WITH ORDINALITY AS u(task_run_id, retention_class_id, ord)
        JOIN perennial_attempt_queue q ON q.task_run_id = ANY(ARRAY[u.task_run_id])
        CROSS JOIN LATERAL (
            SELECT 1 AS place,
                   perennial_task_fact_leaf_name(
                       'perennial_task_run_ends', u.retention_class_id, u.task_run_id
                   ) AS leaf_name
            UNION ALL
            SELECT 2,
                   perennial_task_fact_leaf_name(
                       'perennial_task_run_superseded_attempts', u.retention_class_id, u.task_run_id
                   )
            WHERE p_retries IS NOT NULL AND p_retries[u.ord] IS TRUE
        ) leaf
        WHERE v_out_statuses[u.ord] IS NULL
          AND leaf.leaf_name IS NOT NULL
          AND to_regclass(format('perennial.%I', leaf.leaf_name)) IS NULL
        ORDER BY u.ord, leaf.place
    LOOP
        v_tid := p_task_run_ids[v_i];
        v_cls := p_retention_class_ids[v_i];
        SELECT rc.kind, rc.leaf_days
        INTO v_rc_kind, v_rc_leaf_days
        FROM perennial_retention_classes rc
        WHERE rc.retention_class_id = v_cls;

        IF v_rc_kind = 2 THEN
            v_out_statuses[v_i] := 'LEAF_NOT_MADE';
        ELSIF v_rc_kind = 1 THEN
            v_birth_date := (perennial_uuid_time(v_tid) AT TIME ZONE 'UTC')::date;
            v_leaf_width := greatest(coalesce(v_rc_leaf_days, 1)::integer, 1);
            v_lower_date := DATE '1970-01-01'
                + ((floor((v_birth_date - DATE '1970-01-01')::numeric / v_leaf_width)::integer) * v_leaf_width);
            v_upper_date := v_lower_date + v_leaf_width;
            v_today := (perennial_now() AT TIME ZONE 'UTC')::date;

            SELECT r.state, r.purged_at
            INTO v_range_state, v_range_purged_at
            FROM perennial_partition_ranges r
            WHERE r.retention_class_id = v_cls
              AND r.lower_id <= v_tid
              AND r.upper_id > v_tid;

            IF v_upper_date > v_today
               AND (
                   NOT FOUND
                   OR v_range_state IN (1, 5)
                   OR (v_range_state = 2 AND v_range_purged_at IS NULL)
               ) THEN
                v_out_statuses[v_i] := 'LEAF_NOT_MADE';
            ELSE
                v_out_statuses[v_i] := 'LEAF_GONE';
            END IF;
        ELSE
            v_out_statuses[v_i] := 'LEAF_GONE';
        END IF;
        v_out_missing_leaves[v_i] := v_leaf;
    END LOOP;

    -- The pairs of the retries come before the queue rows, in ascending order: two batches that retry into the same
    -- new pairs wait for each other here, and neither holds a queue row that the other one needs.
    IF v_has_any_retry THEN
        INSERT INTO perennial_route_priorities (route_id, priority)
        SELECT DISTINCT coalesce(CASE WHEN p_retry_route_ids IS NOT NULL THEN p_retry_route_ids[u.ord] END, q.route_id),
               q.priority
        FROM unnest(p_task_run_ids) WITH ORDINALITY AS u(task_run_id, ord)
        JOIN perennial_attempt_queue q ON q.task_run_id = ANY(ARRAY[u.task_run_id])
        WHERE p_retries[u.ord] IS TRUE
        ORDER BY 1, 2
        ON CONFLICT (route_id, priority) DO NOTHING;
    END IF;

    -- A direct step attempt ends in the transaction of its wake-up, which holds the lock of the run.
    v_now := CASE
        WHEN p_run_locked_at IS NOT NULL THEN p_run_locked_at
        WHEN v_is_run_locked OR v_has_any_direct THEN perennial_clock_timestamp()
        ELSE perennial_now()
    END;

    -- Resolve registered error codes once for the batch (skipped completely when all items succeed).
    IF v_has_any_error_code THEN
        SELECT array_agg(ec.error_code_id ORDER BY u.ord)
        INTO v_error_code_ids
        FROM unnest(p_error_codes) WITH ORDINALITY AS u(code, ord)
        LEFT JOIN perennial_error_codes ec ON ec.code = u.code;
    END IF;

    -- Leaf-targeted idempotency admission check for direct (inline / database) step attempts.
    IF v_has_any_direct THEN
        FOR v_i IN 1..v_n LOOP
            IF p_direct_invocations IS NULL OR p_direct_invocations[v_i] IS NULL THEN
                CONTINUE;
            END IF;
            v_tid := p_task_run_ids[v_i];
            v_cls := p_retention_class_ids[v_i];
            v_att := CASE WHEN p_attempts IS NOT NULL THEN p_attempts[v_i] END;
            v_exists := false;

            v_leaf := perennial_task_fact_leaf_name('perennial_task_run_ends', v_cls, v_tid);
            IF v_leaf IS NOT NULL AND to_regclass(format('%I', v_leaf)) IS NOT NULL THEN
                EXECUTE format(
                    'SELECT EXISTS (SELECT 1 FROM %I WHERE task_run_id = $1 AND retention_class_id = $2)',
                    v_leaf
                )
                INTO v_exists
                USING v_tid, v_cls;
            END IF;

            IF NOT v_exists AND v_att IS NOT NULL THEN
                v_leaf := perennial_task_fact_leaf_name('perennial_task_run_superseded_attempts', v_cls, v_tid);
                IF v_leaf IS NOT NULL AND to_regclass(format('%I', v_leaf)) IS NOT NULL THEN
                    EXECUTE format(
                        'SELECT EXISTS (SELECT 1 FROM %I WHERE task_run_id = $1 AND retention_class_id = $2 AND attempt = $3)',
                        v_leaf
                    )
                    INTO v_exists
                    USING v_tid, v_cls, v_att;
                END IF;
            END IF;

            IF NOT v_exists THEN
                v_direct_admitted[v_i] := true;
            END IF;
        END LOOP;
    END IF;

    -- Validate error codes for any live candidate that requires one (SQLSTATE 22H02: no registered
    -- definition declares the code; the Rust side reads it), and look up leaf-targeted max_attempts
    -- and the state of the workflow run only for items requesting retry.
    IF v_has_any_retry OR v_needs_code_check THEN
        FOR v_i IN 1..v_n LOOP
            IF v_out_statuses[v_i] IS NOT NULL THEN
                CONTINUE;
            END IF;
            IF (p_outcomes[v_i] <> 1 OR (p_retries IS NOT NULL AND p_retries[v_i] IS TRUE))
               AND v_error_code_ids[v_i] IS NULL THEN
                IF v_direct_admitted[v_i] IS TRUE OR EXISTS (
                    SELECT 1 FROM perennial_attempt_queue q
                    WHERE q.task_run_id = p_task_run_ids[v_i]
                      AND q.state <> 5
                ) THEN
                    RAISE EXCEPTION 'perennial_end_task_run: error code % is not registered in perennial_error_codes',
                        coalesce(CASE WHEN p_error_codes IS NOT NULL THEN p_error_codes[v_i] END, '<NULL>')
                        USING ERRCODE = '22H02';
                END IF;
            END IF;

            IF p_retries IS NOT NULL
               AND p_retries[v_i] IS TRUE
               AND p_ended_bys[v_i] IN (1, 2)
               AND coalesce(CASE WHEN p_ended_hows IS NOT NULL THEN p_ended_hows[v_i] END, 0::smallint)
                   NOT IN (20::smallint, 23::smallint) THEN
                v_ma := NULL;
                v_leaf := perennial_task_fact_leaf_name(
                    'perennial_task_runs',
                    p_retention_class_ids[v_i],
                    p_task_run_ids[v_i]
                );
                IF v_leaf IS NOT NULL AND to_regclass(format('%I', v_leaf)) IS NOT NULL THEN
                    EXECUTE format(
                        'SELECT max_attempts FROM %I WHERE id = $1 AND retention_class_id = $2',
                        v_leaf
                    )
                    INTO v_ma
                    USING p_task_run_ids[v_i], p_retention_class_ids[v_i];
                END IF;
                v_max_attempts_arr[v_i] := v_ma;

                -- The workflow run of a step attempt. Its shared lock (a direct step: its exclusive
                -- lock) is held, so the state stays until the commit.
                IF v_has_any_direct AND p_direct_invocations[v_i] IS NOT NULL THEN
                    v_retry_wf_id := p_direct_workflow_run_ids[v_i];
                ELSE
                    SELECT q.workflow_run_id INTO v_retry_wf_id
                    FROM perennial_attempt_queue q
                    WHERE q.task_run_id = p_task_run_ids[v_i]
                      AND q.origin = 4;
                END IF;
                IF v_retry_wf_id IS NOT NULL THEN
                    v_wf_leaf := perennial_workflow_fact_leaf_name(
                        'perennial_workflow_runs', p_retention_class_ids[v_i], v_retry_wf_id
                    );
                    IF v_wf_leaf IS NOT NULL AND to_regclass(format('%I', v_wf_leaf)) IS NOT NULL THEN
                        EXECUTE format(
                            'SELECT state FROM %I WHERE id = $1 AND retention_class_id = $2',
                            v_wf_leaf
                        )
                        INTO v_wf_state
                        USING v_retry_wf_id, p_retention_class_ids[v_i];
                        v_run_states[v_i] := v_wf_state;
                    END IF;
                END IF;
            END IF;
        END LOOP;
    END IF;

    -- Single set-based CTE: fenced DELETE from perennial_attempt_queue, INSERT into
    -- perennial_task_run_superseded_attempts + packed feed group (kind 3), and INSERT into
    -- perennial_task_run_ends + packed feed group (kind 2).
    -- No step carries the result or the error data of an item: a step that keeps its rows would write each large value
    -- once more. `ord` is the place of the item in the parameters, and a value is read from there where it is stored.
    -- Each insert reads it above the sort of its rows: a sort keeps every column that is read below it.
    WITH inp AS (
        SELECT
            u.ord::integer AS ord,
            u.task_run_id,
            u.retention_class_id,
            u.ended_by,
            u.outcome,
            CASE WHEN p_worker_ids IS NOT NULL THEN p_worker_ids[u.ord] END AS worker_id,
            CASE WHEN p_claim_generations IS NOT NULL THEN p_claim_generations[u.ord] END AS claim_generation,
            CASE WHEN p_attempts IS NOT NULL THEN p_attempts[u.ord] END AS attempt,
            CASE WHEN p_ended_hows IS NOT NULL THEN p_ended_hows[u.ord] END AS ended_how,
            CASE WHEN p_exit_kinds IS NOT NULL THEN p_exit_kinds[u.ord] END AS exit_kind,
            CASE WHEN p_exit_values IS NOT NULL THEN p_exit_values[u.ord] END AS exit_value,
            v_error_code_ids[u.ord] AS error_code_id,
            CASE WHEN p_error_messages IS NOT NULL THEN p_error_messages[u.ord] END AS error_message,
            coalesce(CASE WHEN p_retries IS NOT NULL THEN p_retries[u.ord] END, false) AS do_retry,
            CASE
                WHEN p_retry_delay_us IS NOT NULL AND p_retry_delay_us[u.ord] IS NOT NULL
                    THEN greatest(p_retry_delay_us[u.ord], 0::bigint) * interval '1 microsecond'
                ELSE interval '0'
            END AS retry_delay,
            CASE WHEN p_retry_route_ids IS NOT NULL THEN p_retry_route_ids[u.ord] END AS retry_route_id,
            CASE WHEN p_next_suspect_counts IS NOT NULL THEN p_next_suspect_counts[u.ord] END AS next_suspect_count,
            CASE WHEN p_key_digests IS NOT NULL THEN p_key_digests[u.ord] END AS key_digest,
            coalesce(
                CASE WHEN p_lookup_key_digests IS NOT NULL THEN p_lookup_key_digests[u.ord] END,
                (p_key_digests IS NULL OR p_key_digests[u.ord] IS NULL)
            ) AS lookup_key_digest,
            v_max_attempts_arr[u.ord] AS max_attempts,
            -- An ending or ended workflow run (states 4, 5 and 7 to 10) starts no attempt: the failure
            -- of its step attempt ends the task run. An attempt of no workflow run has no state here.
            coalesce(v_run_states[u.ord] IN (1, 2, 3, 6), true) AS run_goes_on,
            CASE WHEN p_direct_invocations IS NOT NULL THEN p_direct_invocations[u.ord] END AS direct_invocation,
            CASE WHEN p_direct_claimed_ats IS NOT NULL THEN p_direct_claimed_ats[u.ord] END AS direct_claimed_at,
            CASE WHEN p_direct_began_ats IS NOT NULL THEN p_direct_began_ats[u.ord] END AS direct_began_at,
            CASE WHEN p_direct_task_name_ids IS NOT NULL THEN p_direct_task_name_ids[u.ord] END AS direct_task_name_id,
            CASE WHEN p_direct_workflow_run_ids IS NOT NULL THEN p_direct_workflow_run_ids[u.ord] END AS direct_workflow_run_id,
            v_direct_admitted[u.ord] AS direct_admitted
        FROM unnest(p_task_run_ids, p_retention_class_ids, p_ended_bys, p_outcomes)
             WITH ORDINALITY AS u(task_run_id, retention_class_id, ended_by, outcome, ord)
        WHERE v_out_statuses[u.ord] IS NULL
    ),
    del AS (
        DELETE FROM perennial_attempt_queue q
        USING inp
        -- A lookup in the primary key for each item: an array of one element is an index condition and no join
        -- condition, so no plan compares every entry with every item.
        WHERE q.task_run_id = ANY(ARRAY[inp.task_run_id])
          AND inp.direct_invocation IS NULL
          AND (
              (inp.ended_by IN (1, 2)
               AND q.worker_id = inp.worker_id
               AND q.claim_generation = inp.claim_generation
               AND q.attempt = inp.attempt
               AND q.state IN (3, 5))
              OR (inp.ended_by IN (3, 7)
                  AND q.state IN (1, 2, 4, 6, 7))
              OR (inp.ended_by IN (4, 6)
                  AND q.origin = 4
                  AND q.state IN (1, 2, 4, 6, 7))
              OR (inp.ended_by = 5
                  AND inp.claim_generation IS NOT NULL
                  AND q.worker_id = inp.worker_id
                  AND q.claim_generation = inp.claim_generation
                  AND q.state = 2)
              OR (inp.ended_by = 5
                  AND inp.claim_generation IS NULL
                  AND q.state IN (1, 4, 6, 7))
              OR (inp.ended_by = 8
                  AND q.state = 7)
              OR (inp.ended_by IN (9, 10)
                  AND q.worker_id = inp.worker_id
                  AND q.claim_generation = inp.claim_generation
                  AND q.state = 2)
          )
        RETURNING
            q.task_run_id,
            q.workflow_run_id,
            q.step_seq,
            q.limit_key_digest,
            q.claimed_at,
            q.begun_at,
            q.claim_generation,
            q.worker_id,
            q.deadline,
            q.route_id,
            q.task_name_id,
            q.run_limit_id,
            q.priority,
            q.state,
            q.attempt,
            q.claims,
            q.origin,
            q.suspect_count,
            q.failed_begins,
            q.stop_cause,
            q.retention_class_id,
            q.queue_stripe,
            q.cluster_stripe,
            q.sent_alone,
            inp.ord AS item_ord,
            inp.ended_by AS item_ended_by,
            inp.outcome AS item_outcome,
            inp.ended_how AS item_ended_how,
            inp.exit_kind AS item_exit_kind,
            inp.exit_value AS item_exit_value,
            inp.error_code_id AS item_error_code_id,
            inp.error_message AS item_error_message,
            inp.do_retry AS item_do_retry,
            inp.retry_delay AS item_retry_delay,
            inp.retry_route_id AS item_retry_route_id,
            inp.next_suspect_count AS item_next_suspect_count,
            inp.key_digest AS item_key_digest,
            inp.lookup_key_digest AS item_lookup_key_digest,
            inp.max_attempts AS item_max_attempts,
            inp.run_goes_on AS item_run_goes_on
    ),
    classified AS (
        SELECT
            d.task_run_id,
            d.workflow_run_id,
            d.step_seq,
            d.limit_key_digest,
            d.claimed_at,
            d.begun_at,
            d.claim_generation,
            d.worker_id,
            d.deadline,
            d.route_id,
            d.task_name_id,
            d.run_limit_id,
            d.priority,
            d.state,
            d.attempt,
            d.claims,
            d.origin,
            d.suspect_count,
            d.failed_begins,
            d.stop_cause,
            d.retention_class_id,
            d.queue_stripe,
            d.cluster_stripe,
            d.sent_alone,
            d.item_ord AS ord,
            d.item_ended_by AS req_ended_by,
            d.item_outcome AS req_outcome,
            d.item_ended_how AS ended_how,
            d.item_exit_kind AS exit_kind,
            d.item_exit_value AS exit_value,
            d.item_error_code_id AS req_error_code_id,
            CASE
                WHEN d.state = 5 THEN ec_cancel.error_code_id
                WHEN d.item_outcome = 1 THEN NULL
                ELSE d.item_error_code_id
            END AS final_error_code_id,
            d.item_error_message AS req_error_message,
            d.item_retry_delay AS retry_delay,
            coalesce(d.item_retry_route_id, d.route_id) AS next_route_id,
            coalesce(d.item_next_suspect_count, d.suspect_count) AS next_suspect_count,
            d.item_key_digest AS req_key_digest,
            -- the origins that may hold an idempotency key (perennial_task_runs_key_by_origin)
            -- An end of a run that no claim could begin (9, 10) gives its key: the record is not read here.
            (d.item_lookup_key_digest AND d.origin IN (1, 3, 7, 8) AND d.item_ended_by NOT IN (9, 10)) AS lookup_key_digest,
            (d.state IN (3, 5)) AS has_attempt,
            CASE WHEN d.state IN (3, 5) THEN greatest(v_now, d.begun_at) ELSE v_now END AS final_ended_at,
            (
                d.item_do_retry IS TRUE
                AND d.item_ended_by IN (1, 2)
                AND d.state = 3
                AND coalesce(d.item_ended_how, 0::smallint) NOT IN (20::smallint, 23::smallint)
                AND d.item_run_goes_on
                AND d.attempt < least(coalesce(d.item_max_attempts, 1::smallint), 32767::smallint)
                AND (d.deadline IS NULL OR (greatest(v_now, d.begun_at) + d.item_retry_delay) < d.deadline)
            ) AS will_retry,
            CASE WHEN d.state = 5 THEN 3::smallint ELSE d.item_outcome END AS final_outcome,
            CASE WHEN d.state = 5 THEN d.stop_cause ELSE d.item_ended_by END AS final_ended_by,
            false AS is_direct
        FROM del d
        LEFT JOIN perennial_error_codes ec_cancel
          ON d.state = 5
         AND ec_cancel.code = CASE WHEN d.stop_cause = 7 THEN 'CANCELLED_BY_RUN' ELSE 'TASK_CANCELLED' END
        UNION ALL
        SELECT
            inp.task_run_id,
            inp.direct_workflow_run_id AS workflow_run_id,
            NULL::integer AS step_seq,
            NULL::uuid AS limit_key_digest,
            inp.direct_claimed_at AS claimed_at,
            greatest(inp.direct_began_at, inp.direct_claimed_at) AS begun_at,
            inp.claim_generation,
            inp.worker_id,
            NULL::timestamptz AS deadline,
            NULL::integer AS route_id,
            inp.direct_task_name_id AS task_name_id,
            NULL::integer AS run_limit_id,
            NULL::smallint AS priority,
            3::smallint AS state,
            inp.attempt,
            1::smallint AS claims,
            4::smallint AS origin,
            0::smallint AS suspect_count,
            0::smallint AS failed_begins,
            NULL::smallint AS stop_cause,
            inp.retention_class_id,
            NULL::smallint AS queue_stripe,
            NULL::smallint AS cluster_stripe,
            NULL::smallint AS sent_alone,
            inp.ord,
            inp.ended_by AS req_ended_by,
            inp.outcome AS req_outcome,
            inp.ended_how,
            inp.exit_kind,
            inp.exit_value,
            inp.error_code_id AS req_error_code_id,
            CASE WHEN inp.outcome = 1 THEN NULL ELSE inp.error_code_id END AS final_error_code_id,
            inp.error_message AS req_error_message,
            inp.retry_delay,
            NULL::integer AS next_route_id,
            0::smallint AS next_suspect_count,
            NULL::uuid AS req_key_digest,
            false AS lookup_key_digest,
            -- a step whose task run ends between two attempts names no attempt
            (inp.attempt IS NOT NULL) AS has_attempt,
            greatest(v_now, greatest(inp.direct_began_at, inp.direct_claimed_at)) AS final_ended_at,
            (
                inp.do_retry IS TRUE
                AND inp.ended_by IN (1, 2)
                AND coalesce(inp.ended_how, 0::smallint) NOT IN (20::smallint, 23::smallint)
                AND inp.run_goes_on
                AND inp.attempt < least(coalesce(inp.max_attempts, 1::smallint), 32767::smallint)
            ) AS will_retry,
            inp.outcome AS final_outcome,
            inp.ended_by AS final_ended_by,
            true AS is_direct
        FROM inp
        WHERE inp.direct_invocation IN (2, 3)
          AND inp.direct_admitted IS TRUE
    ),
    sup AS (
        INSERT INTO perennial_task_run_superseded_attempts (
            task_run_id, claimed_at, began_at, ended_at, retry_due_at,
            claim_generation, worker_id, error_code_id, exit_value,
            attempt, claims, ended_how, exit_kind, ended_by,
            retention_class_id, error_message, error_data
        )
        SELECT
            c.task_run_id,
            c.claimed_at,
            c.begun_at,
            c.final_ended_at,
            c.final_ended_at + c.retry_delay,
            c.claim_generation,
            c.worker_id,
            c.req_error_code_id,
            c.exit_value,
            c.attempt,
            c.claims,
            c.ended_how,
            c.exit_kind,
            c.req_ended_by,
            c.retention_class_id,
            c.req_error_message,
            p_error_datas[c.ord]
        FROM (SELECT * FROM classified WHERE will_retry ORDER BY task_run_id) c
        RETURNING task_run_id, attempt, ended_how, ended_by, ended_at, error_code_id
    ),
    sup_feed AS (
        INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events)
        SELECT
            v_xact_id,
            nextval('perennial_feed_pending_seq'),
            count(*)::smallint,
            string_agg(
                perennial_feed_event(
                    3::smallint,
                    s.task_run_id,
                    NULL::uuid,
                    s.ended_how,
                    s.ended_by,
                    s.attempt::bigint,
                    s.ended_at,
                    int4send(s.error_code_id),
                    NULL::text
                ),
                ''::bytea ORDER BY s.task_run_id
            )
        FROM sup s
        HAVING count(*) > 0
    ),
    ended AS (
        INSERT INTO perennial_task_run_ends (
            task_run_id, xact_id, ended_at, claimed_at, began_at,
            claim_generation, worker_id, error_code_id, exit_value,
            task_name_id, final_attempt, claims, ended_how, exit_kind,
            outcome, ended_by, retention_class_id, origin,
            error_message, result, error_data
        )
        SELECT
            c.task_run_id,
            v_xact_id,
            c.final_ended_at,
            CASE WHEN c.has_attempt THEN c.claimed_at END,
            CASE WHEN c.has_attempt THEN c.begun_at END,
            CASE WHEN c.has_attempt THEN c.claim_generation END,
            CASE WHEN c.has_attempt THEN c.worker_id END,
            c.final_error_code_id,
            CASE WHEN c.has_attempt THEN c.exit_value END,
            c.task_name_id,
            CASE WHEN c.has_attempt THEN c.attempt END,
            CASE WHEN c.has_attempt THEN c.claims END,
            CASE WHEN c.has_attempt THEN c.ended_how END,
            CASE WHEN c.has_attempt THEN c.exit_kind END,
            c.final_outcome,
            c.final_ended_by,
            c.retention_class_id,
            c.origin,
            -- A step (origin 4) stores what its outcome has, as in the early branch: a completed one its result, where a
            -- result of no value is the stored null; a failed or expired one its message; a cancelled one nothing.
            CASE WHEN c.state = 5 OR (c.origin = 4 AND c.final_outcome NOT IN (2, 4)) THEN NULL
                 ELSE c.req_error_message END,
            CASE WHEN c.state = 5 OR (c.origin = 4 AND c.final_outcome <> 1) THEN NULL
                 WHEN c.origin = 4 THEN coalesce(p_results[c.ord], '\x006e756c6c'::bytea)
                 ELSE p_results[c.ord] END,
            CASE WHEN c.state = 5 OR (c.origin = 4 AND c.final_outcome <> 2) THEN NULL ELSE p_error_datas[c.ord] END
        FROM (SELECT * FROM classified WHERE NOT will_retry ORDER BY task_run_id) c
    ),
    -- The events come from the rows that `ended` inserts. A join of the two parts would compare every end with every
    -- item.
    end_feed AS (
        INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events)
        SELECT
            v_xact_id,
            nextval('perennial_feed_pending_seq'),
            count(*)::smallint,
            string_agg(
                perennial_feed_event(
                    2::smallint,
                    c.task_run_id,
                    c.workflow_run_id,
                    c.final_outcome,
                    c.final_ended_by,
                    coalesce(c.final_error_code_id, 0)::bigint,
                    c.final_ended_at,
                    NULL::bytea,
                    NULL::text
                ),
                ''::bytea ORDER BY c.task_run_id
            )
        FROM classified c
        WHERE NOT c.will_retry
        HAVING count(*) > 0
    )
    SELECT
        count(*)::integer,
        array_agg(c.ord ORDER BY c.task_run_id),
        array_agg(c.task_run_id ORDER BY c.task_run_id),
        array_agg(c.is_direct ORDER BY c.task_run_id),
        array_agg(c.will_retry ORDER BY c.task_run_id),
        array_agg(c.final_ended_at ORDER BY c.task_run_id),
        array_agg(CASE WHEN c.will_retry THEN (c.attempt + 1)::smallint END ORDER BY c.task_run_id),
        array_agg(CASE WHEN c.will_retry THEN c.final_ended_at + c.retry_delay END ORDER BY c.task_run_id),
        array_agg(c.state ORDER BY c.task_run_id),
        array_agg(c.origin ORDER BY c.task_run_id),
        array_agg(c.retention_class_id ORDER BY c.task_run_id),
        array_agg(c.route_id ORDER BY c.task_run_id),
        array_agg(c.priority ORDER BY c.task_run_id),
        array_agg(c.queue_stripe ORDER BY c.task_run_id),
        array_agg(c.cluster_stripe ORDER BY c.task_run_id),
        array_agg(c.run_limit_id ORDER BY c.task_run_id),
        array_agg(c.limit_key_digest ORDER BY c.task_run_id),
        array_agg(c.workflow_run_id ORDER BY c.task_run_id),
        array_agg(c.step_seq ORDER BY c.task_run_id),
        array_agg(c.task_name_id ORDER BY c.task_run_id),
        array_agg(c.deadline ORDER BY c.task_run_id),
        array_agg(c.next_route_id ORDER BY c.task_run_id),
        array_agg(c.next_suspect_count ORDER BY c.task_run_id),
        array_agg(c.failed_begins ORDER BY c.task_run_id),
        array_agg(c.final_ended_by ORDER BY c.task_run_id),
        array_agg(c.final_outcome ORDER BY c.task_run_id),
        array_agg(c.req_key_digest ORDER BY c.task_run_id),
        array_agg(c.lookup_key_digest ORDER BY c.task_run_id),
        array_agg(c.sent_alone ORDER BY c.task_run_id),
        array_agg(CASE WHEN c.has_attempt THEN c.ended_how END ORDER BY c.task_run_id),
        coalesce(bool_or(c.sent_alone IS NOT NULL OR (NOT c.is_direct AND c.has_attempt AND c.ended_how IN (8, 13, 14, 32))), false),
        coalesce(bool_or(c.queue_stripe IS NOT NULL OR c.cluster_stripe IS NOT NULL), false),
        coalesce(bool_or(c.will_retry AND NOT c.is_direct), false),
        coalesce(bool_or(NOT c.will_retry AND NOT c.is_direct AND c.run_limit_id IS NOT NULL), false),
        coalesce(
            bool_or(
                NOT c.will_retry
                AND NOT c.is_direct
                AND (c.req_key_digest IS NOT NULL OR c.lookup_key_digest)
            ),
            false
        ),
        coalesce(bool_or(NOT c.will_retry AND NOT c.is_direct AND c.origin = 4 AND c.workflow_run_id IS NOT NULL), false),
        coalesce(bool_or(c.will_retry AND NOT c.is_direct AND c.origin = 4 AND c.workflow_run_id IS NOT NULL), false)
    INTO
        v_del_count,
        v_del_ords,
        v_del_ids,
        v_del_is_direct,
        v_del_will_retry,
        v_del_ended_ats,
        v_del_next_attempts,
        v_del_retry_due_ats,
        v_del_states,
        v_del_origins,
        v_del_classes,
        v_del_routes,
        v_del_priorities,
        v_del_qstripes,
        v_del_cstripes,
        v_del_limit_ids,
        v_del_limit_keys,
        v_del_wf_ids,
        v_del_step_seqs,
        v_del_task_name_ids,
        v_del_deadlines,
        v_del_next_routes,
        v_del_next_suspects,
        v_del_failed_begins,
        v_del_ended_bys,
        v_del_outcomes,
        v_del_key_digests,
        v_del_lookup_keys,
        v_del_sent_alone,
        v_del_ended_hows,
        v_tells_about_task,
        v_has_permits,
        v_has_retries,
        v_has_limits,
        v_has_key_work,
        v_has_step_ends,
        v_has_step_retries
    FROM classified c;

    IF v_del_count > 0 THEN
        -- Record APPLIED outputs and partition deleted IDs into terminal ends.
        FOR v_i IN 1..v_del_count LOOP
            v_ord := v_del_ords[v_i];
            v_out_statuses[v_ord] := 'APPLIED';
            v_out_ended_ats[v_ord] := v_del_ended_ats[v_i];
            v_out_next_attempts[v_ord] := v_del_next_attempts[v_i];
            v_out_retry_due_ats[v_ord] := v_del_retry_due_ats[v_i];
            IF NOT v_del_will_retry[v_i] THEN
                v_ended_ids := array_append(v_ended_ids, v_del_ids[v_i]);
                v_ended_ats := array_append(v_ended_ats, v_del_ended_ats[v_i]);
            END IF;
        END LOOP;

        IF v_tells_about_task THEN
            PERFORM perennial_settle_sent_alone(
                array_agg(v_del_task_name_ids[u.i]),
                array_agg(v_del_ids[u.i]),
                array_agg(v_del_sent_alone[u.i]),
                array_agg(v_del_ended_hows[u.i]),
                array_agg(p_error_codes[v_del_ords[u.i]])
            )
            FROM generate_series(1, v_del_count) AS u(i)
            WHERE v_del_sent_alone[u.i] IS NOT NULL
               OR (NOT v_del_is_direct[u.i] AND v_del_ended_hows[u.i] IN (8, 13, 14, 32));
        END IF;

        -- Re-enqueue retrying attempts in a subsequent command ID (after DELETE) while keeping
        -- held run-limit places intact. Retrying workflow step tasks whose owning workflow run
        -- is paused or quarantined are parked (state 4) until the run resumes.
        IF v_has_retries THEN
            v_retry_parked := array_fill(false, ARRAY[v_del_count]);
            IF v_has_step_retries THEN
                FOR v_i IN 1..v_del_count LOOP
                    v_retry_parked[v_i] := v_del_will_retry[v_i]
                        AND NOT v_del_is_direct[v_i]
                        AND coalesce(v_run_states[v_del_ords[v_i]] IN (2, 3, 6), false);
                END LOOP;
            END IF;

            INSERT INTO perennial_route_priorities (route_id, priority)
            SELECT DISTINCT u.next_route, u.prio
            FROM unnest(v_del_will_retry, v_del_is_direct, v_del_next_routes, v_del_priorities)
                 AS u(will_retry, is_direct, next_route, prio)
            WHERE u.will_retry AND NOT u.is_direct
            ORDER BY 1, 2
            ON CONFLICT (route_id, priority) DO NOTHING;

            INSERT INTO perennial_attempt_queue (
                task_run_id, workflow_run_id, limit_key_digest, due_at, arrives_at,
                lease_until, claimed_at, parked_at, claim_generation, limit_wait_seq,
                begun_at, stop_requested_at, deadline, route_id, worker_id,
                task_name_id, run_limit_id, step_seq, priority, state, attempt, claims,
                origin, suspect_count, failed_begins, stop_cause, retention_class_id,
                queue_stripe, cluster_stripe
            )
            SELECT
                u.tid,
                u.wf_id,
                u.lkey,
                u.due_at,
                NULL,
                NULL,
                NULL,
                CASE WHEN u.parked THEN v_now ELSE NULL END,
                NULL,
                NULL,
                NULL,
                NULL,
                u.dl,
                u.next_route,
                NULL,
                u.tname_id,
                u.lim_id,
                u.step_seq,
                u.prio,
                CASE WHEN u.parked THEN 4::smallint ELSE 1::smallint END,
                u.next_att,
                0::smallint,
                u.orig,
                u.next_susp,
                u.failed_begins,
                NULL,
                u.cls,
                NULL,
                NULL
            FROM unnest(
                v_del_will_retry, v_del_is_direct, v_del_ids, v_del_wf_ids, v_del_limit_keys,
                v_del_retry_due_ats, v_del_deadlines, v_del_next_routes,
                v_del_task_name_ids, v_del_limit_ids, v_del_step_seqs, v_del_priorities,
                v_del_next_attempts, v_del_origins, v_del_next_suspects, v_del_failed_begins, v_del_classes,
                v_retry_parked
            ) AS u(
                will_retry, is_direct, tid, wf_id, lkey, due_at, dl, next_route,
                tname_id, lim_id, step_seq, prio, next_att, orig, next_susp, failed_begins, cls,
                parked
            )
            WHERE u.will_retry AND NOT u.is_direct
            ORDER BY u.tid;

            FOR v_i IN 1..v_del_count LOOP
                IF v_del_will_retry[v_i] AND NOT v_del_is_direct[v_i] AND NOT v_retry_parked[v_i] THEN
                    PERFORM perennial_owe_notice(
                        'perennial_route_' || v_del_next_routes[v_i],
                        v_del_ids[v_i]::text
                    );
                END IF;
            END LOOP;
        END IF;

        -- The inbox item and the armed wake-up of each ended step task (origin 4). The end row holds its value.
        IF v_has_step_ends THEN
            FOR v_i IN 1..v_del_count LOOP
                IF v_del_will_retry[v_i]
                   OR v_del_is_direct[v_i]
                   OR v_del_origins[v_i] <> 4
                   OR v_del_wf_ids[v_i] IS NULL THEN
                    CONTINUE;
                END IF;

                v_step_seq := v_del_step_seqs[v_i];

                -- The facts of a workflow run are read once, at its first step of the batch. They stay until the
                -- commit: this transaction holds the shared lock of the run, and a change of its state takes the
                -- exclusive one.
                v_fact := array_position(v_fact_run_ids, v_del_wf_ids[v_i]);
                IF v_fact IS NULL THEN
                    v_wf_state := NULL;
                    v_wf_leaf := perennial_workflow_fact_leaf_name(
                        'perennial_workflow_runs', v_del_classes[v_i], v_del_wf_ids[v_i]
                    );
                    IF v_wf_leaf IS NOT NULL AND to_regclass(format('%I', v_wf_leaf)) IS NOT NULL THEN
                        EXECUTE format(
                            'SELECT state, workflow_version_id, pending_version_id,
                                    wake_up_placement, start_priority, run_limit_id, limit_key_digest
                             FROM %I WHERE id = $1 AND retention_class_id = $2',
                            v_wf_leaf
                        )
                        INTO
                            v_wf_state,
                            v_wf_version_id,
                            v_wf_pending_version_id,
                            v_wf_placement,
                            v_wf_start_priority,
                            v_wf_limit_id,
                            v_wf_limit_key
                        USING v_del_wf_ids[v_i], v_del_classes[v_i];
                    END IF;
                    v_fact_run_ids := array_append(v_fact_run_ids, v_del_wf_ids[v_i]);
                    v_fact_states := array_append(v_fact_states, v_wf_state);
                    v_fact := cardinality(v_fact_run_ids);

                    IF v_wf_state IN (1, 2, 4) THEN
                        v_arm_wf_ids := array_append(v_arm_wf_ids, v_del_wf_ids[v_i]);
                        v_arm_classes := array_append(v_arm_classes, v_del_classes[v_i]);
                        v_arm_eff_versions := array_append(
                            v_arm_eff_versions,
                            coalesce(v_wf_pending_version_id, v_wf_version_id)
                        );
                        v_arm_placements := array_append(v_arm_placements, v_wf_placement);
                        v_arm_start_priorities := array_append(v_arm_start_priorities, v_wf_start_priority);
                        v_arm_limit_ids := array_append(v_arm_limit_ids, v_wf_limit_id);
                        v_arm_limit_keys := array_append(v_arm_limit_keys, v_wf_limit_key);
                    END IF;
                END IF;

                -- No state: the row of the run is gone. A run that has ended takes no item.
                IF v_fact_states[v_fact] IS NOT NULL AND v_fact_states[v_fact] NOT IN (7, 8, 9, 10) THEN
                    INSERT INTO perennial_workflow_run_inbox (
                        workflow_run_id, seq, other_run_id, signal_seq, step_seq,
                        kind, outcome_kind, command, fact_kind, ending_task_policy
                    )
                    VALUES (
                        v_del_wf_ids[v_i],
                        nextval('perennial_workflow_run_inbox_seq'),
                        NULL,
                        NULL,
                        v_step_seq,
                        1::smallint,
                        CASE v_del_outcomes[v_i]
                            WHEN 1 THEN 1::smallint
                            WHEN 3 THEN 3::smallint
                            ELSE 2::smallint
                        END,
                        NULL,
                        NULL,
                        NULL
                    );
                END IF;
            END LOOP;

            -- Arm each affected workflow run in ascending workflow_run_id order.
            IF cardinality(v_arm_wf_ids) > 0 THEN
                FOR v_arm_rec IN
                    SELECT
                        u.wf_id,
                        u.cls,
                        u.eff_ver,
                        u.placement,
                        u.start_priority,
                        u.lim_id,
                        u.lim_key
                    FROM unnest(
                        v_arm_wf_ids,
                        v_arm_classes,
                        v_arm_eff_versions,
                        v_arm_placements,
                        v_arm_start_priorities,
                        v_arm_limit_ids,
                        v_arm_limit_keys
                    ) AS u(wf_id, cls, eff_ver, placement, start_priority, lim_id, lim_key)
                    ORDER BY u.wf_id
                LOOP
                    v_arm_route_id := NULL;
                    v_arm_priority := NULL;
                    SELECT r.route_id, coalesce(v_arm_rec.start_priority, v.wake_up_priority)
                    INTO v_arm_route_id, v_arm_priority
                    FROM perennial_workflow_versions v
                    JOIN perennial_claim_routes r
                      ON r.kind = 2
                     AND r.workflow_version_id = v.workflow_version_id
                     AND r.queue_id = v.wake_up_queue_id
                     AND r.execution_mode = CASE
                         WHEN v_arm_rec.placement = 2 THEN 1::smallint
                         ELSE v.execution_mode
                     END
                    WHERE v.workflow_version_id = v_arm_rec.eff_ver;

                    IF v_arm_route_id IS NOT NULL THEN
                        PERFORM perennial_arm_wake_up(
                            v_arm_rec.wf_id,
                            v_arm_rec.cls,
                            v_arm_route_id,
                            v_arm_priority,
                            v_now,
                            v_arm_rec.lim_id,
                            v_arm_rec.lim_key
                        );
                    END IF;
                END LOOP;
            END IF;
        END IF;

        -- Transition idempotency keys to ended using explicit hint or leaf-targeted lookup.
        IF v_has_key_work THEN
            FOR v_i IN 1..v_del_count LOOP
                IF v_del_will_retry[v_i] THEN
                    CONTINUE;
                END IF;
                v_kd := v_del_key_digests[v_i];
                IF v_kd IS NULL AND v_del_lookup_keys[v_i] THEN
                    v_leaf := perennial_task_fact_leaf_name(
                        'perennial_task_runs',
                        v_del_classes[v_i],
                        v_del_ids[v_i]
                    );
                    IF v_leaf IS NOT NULL AND to_regclass(format('%I', v_leaf)) IS NOT NULL THEN
                        EXECUTE format(
                            'SELECT key_digest FROM %I WHERE id = $1 AND retention_class_id = $2',
                            v_leaf
                        )
                        INTO v_kd
                        USING v_del_ids[v_i], v_del_classes[v_i];
                    END IF;
                END IF;
                IF v_kd IS NOT NULL THEN
                    v_key_update_digests := array_append(v_key_update_digests, v_kd);
                    v_key_update_ids := array_append(v_key_update_ids, v_del_ids[v_i]);
                    v_key_update_outcomes := array_append(v_key_update_outcomes, v_del_outcomes[v_i]);
                    v_key_update_ats := array_append(v_key_update_ats, v_del_ended_ats[v_i]);
                END IF;
            END LOOP;

            IF cardinality(v_key_update_digests) > 0 THEN
                UPDATE perennial_idempotency_keys k
                SET state = 2,
                    end_kind = u.outcome,
                    expires_at = CASE
                        WHEN k.keep IS NULL THEN 'infinity'::timestamptz
                        ELSE u.ended_at + k.keep
                    END
                FROM (
                    SELECT key_digest, subject_id, outcome, ended_at
                    FROM unnest(
                        v_key_update_digests,
                        v_key_update_ids,
                        v_key_update_outcomes,
                        v_key_update_ats
                    ) AS x(key_digest, subject_id, outcome, ended_at)
                    ORDER BY key_digest
                ) u
                WHERE k.key_digest = ANY(ARRAY[u.key_digest])
                  AND k.subject_id = u.subject_id
                  AND k.subject_kind = 1
                  AND k.state = 1;
            END IF;
        END IF;

        -- Update run-limit places/waiters for terminal limited items (state 7 held neither). Every
        -- waiter of the batch leaves its line before the first place moves: a place goes to the
        -- oldest waiter of its key, and that must be a run that still waits.
        IF v_has_limits THEN
            FOR v_i IN 1..v_del_count LOOP
                IF v_del_will_retry[v_i] OR v_del_limit_ids[v_i] IS NULL OR v_del_states[v_i] <> 6 THEN
                    CONTINUE;
                END IF;
                PERFORM perennial_run_limit_remove_waiter_locked(
                    v_del_limit_ids[v_i],
                    v_del_limit_keys[v_i],
                    v_del_ids[v_i]
                );
            END LOOP;
            FOR v_i IN 1..v_del_count LOOP
                IF v_del_will_retry[v_i] OR v_del_limit_ids[v_i] IS NULL OR v_del_states[v_i] IN (6, 7) THEN
                    CONTINUE;
                END IF;
                PERFORM perennial_run_limit_move_place_locked(
                    v_del_limit_ids[v_i],
                    v_del_limit_keys[v_i],
                    v_del_ids[v_i]
                );
            END LOOP;
        END IF;

        -- Separate statement after entry deletion/end insertion so READ COMMITTED sees newly
        -- committed end-change waiters, followed by owed `task_done` notices.
        IF cardinality(v_ended_ids) > 0 THEN
            INSERT INTO perennial_run_change_notices (
                target_id, noticed_at, value_name_id, target_kind, fact_kind
            )
            SELECT u.task_run_id, u.ended_at, 0, 1::smallint, 1::smallint
            FROM unnest(v_ended_ids, v_ended_ats) AS u(task_run_id, ended_at)
            -- LIMIT keeps this a lookup for each ended task run. With EXISTS a plan can read the index by fact_kind
            -- alone and compare every waiter with every ended task run.
            CROSS JOIN LATERAL (
                SELECT 1
                FROM perennial_run_change_waiters w
                WHERE w.target_id = u.task_run_id
                  AND w.target_kind = 1
                  AND w.fact_kind = 1
                LIMIT 1
            ) AS waited_for
            ON CONFLICT (target_id, fact_kind, value_name_id) DO NOTHING;
            IF FOUND THEN
                -- a worker delivers the ends to the runs that wait for them at once
                PERFORM perennial_owe_notice('perennial_waiting_runs', 'change');
            END IF;

            PERFORM perennial_owe_notice('task_done', u.id::text)
            FROM unnest(v_ended_ids) AS u(id);
        END IF;
    END IF;

    -- Refused-write classification for any item not deleted above (leaf-targeted probes).
    IF v_del_count < v_n THEN
        FOR v_i IN 1..v_n LOOP
            IF v_out_statuses[v_i] IS NOT NULL THEN
                CONTINUE;
            END IF;

            v_tid := p_task_run_ids[v_i];
            v_cls := p_retention_class_ids[v_i];
            v_eb := p_ended_bys[v_i];
            v_wid := CASE WHEN p_worker_ids IS NOT NULL THEN p_worker_ids[v_i] END;
            v_gen := CASE WHEN p_claim_generations IS NOT NULL THEN p_claim_generations[v_i] END;
            v_att := CASE WHEN p_attempts IS NOT NULL THEN p_attempts[v_i] END;

            SELECT * INTO v_live
            FROM perennial_attempt_queue q
            WHERE q.task_run_id = v_tid;

            IF FOUND THEN
                IF v_eb IN (1, 2) THEN
                    IF v_live.worker_id = v_wid AND v_live.claim_generation = v_gen THEN
                        v_out_statuses[v_i] := 'SOURCE_STATE_CONFLICT';
                        CONTINUE;
                    END IF;

                    IF v_att IS NOT NULL AND v_live.attempt > v_att THEN
                        v_found := false;
                        v_leaf := perennial_task_fact_leaf_name(
                            'perennial_task_run_superseded_attempts', v_cls, v_tid
                        );
                        IF v_leaf IS NOT NULL AND to_regclass(format('%I', v_leaf)) IS NOT NULL THEN
                            EXECUTE format(
                                'SELECT * FROM %I WHERE task_run_id = $1 AND retention_class_id = $2 AND attempt = $3',
                                v_leaf
                            )
                            INTO v_sup
                            USING v_tid, v_cls, v_att;
                            GET DIAGNOSTICS v_rowcount = ROW_COUNT;
                            v_found := v_rowcount > 0;
                        END IF;
                        IF v_found
                           AND v_sup.claim_generation = v_gen
                           AND v_sup.worker_id = v_wid
                           AND v_sup.ended_by = v_eb THEN
                            v_out_statuses[v_i] := 'ALREADY_APPLIED';
                            v_out_ended_ats[v_i] := v_sup.ended_at;
                            v_out_next_attempts[v_i] := (v_sup.attempt + 1)::smallint;
                            v_out_retry_due_ats[v_i] := v_sup.retry_due_at;
                            CONTINUE;
                        END IF;
                    END IF;
                    v_out_statuses[v_i] := 'LOST_CLAIM';
                ELSIF v_eb IN (5, 9) AND v_gen IS NOT NULL THEN
                    IF v_live.worker_id = v_wid AND v_live.claim_generation = v_gen THEN
                        v_out_statuses[v_i] := 'SOURCE_STATE_CONFLICT';
                    ELSE
                        v_out_statuses[v_i] := 'LOST_CLAIM';
                    END IF;
                ELSE
                    v_out_statuses[v_i] := 'SOURCE_STATE_CONFLICT';
                END IF;
                CONTINUE;
            END IF;

            IF v_att IS NOT NULL AND v_eb IN (1, 2) THEN
                v_found := false;
                v_leaf := perennial_task_fact_leaf_name(
                    'perennial_task_run_superseded_attempts', v_cls, v_tid
                );
                IF v_leaf IS NOT NULL AND to_regclass(format('%I', v_leaf)) IS NOT NULL THEN
                    EXECUTE format(
                        'SELECT * FROM %I WHERE task_run_id = $1 AND retention_class_id = $2 AND attempt = $3',
                        v_leaf
                    )
                    INTO v_sup
                    USING v_tid, v_cls, v_att;
                    GET DIAGNOSTICS v_rowcount = ROW_COUNT;
                    v_found := v_rowcount > 0;
                END IF;
                IF v_found THEN
                    IF v_sup.claim_generation = v_gen
                       AND v_sup.worker_id = v_wid
                       AND v_sup.ended_by = v_eb THEN
                        v_out_statuses[v_i] := 'ALREADY_APPLIED';
                        v_out_ended_ats[v_i] := v_sup.ended_at;
                        v_out_next_attempts[v_i] := (v_sup.attempt + 1)::smallint;
                        v_out_retry_due_ats[v_i] := v_sup.retry_due_at;
                    ELSE
                        v_out_statuses[v_i] := 'LOST_CLAIM';
                    END IF;
                    CONTINUE;
                END IF;
            END IF;

            v_found := false;
            v_leaf := perennial_task_fact_leaf_name('perennial_task_run_ends', v_cls, v_tid);
            IF v_leaf IS NOT NULL AND to_regclass(format('%I', v_leaf)) IS NOT NULL THEN
                EXECUTE format(
                    'SELECT * FROM %I WHERE task_run_id = $1 AND retention_class_id = $2',
                    v_leaf
                )
                INTO v_end
                USING v_tid, v_cls;
                GET DIAGNOSTICS v_rowcount = ROW_COUNT;
                v_found := v_rowcount > 0;
            END IF;

            IF v_found THEN
                v_out_ended_ats[v_i] := v_end.ended_at;
                IF v_eb = 1 THEN
                    IF v_end.claim_generation = v_gen
                       AND v_end.worker_id = v_wid
                       AND (
                           v_end.ended_by = 1
                           OR (v_end.ended_by IN (3, 4, 6, 7) AND (v_end.ended_how IN (10, 31)) IS NOT TRUE)
                       ) THEN
                        v_out_statuses[v_i] := 'ALREADY_APPLIED';
                    ELSE
                        v_out_statuses[v_i] := 'LOST_CLAIM';
                    END IF;
                ELSIF v_eb = 2 THEN
                    IF v_end.claim_generation = v_gen
                       AND v_end.worker_id = v_wid
                       AND (
                           v_end.ended_by = 2
                           OR (v_end.ended_by IN (3, 4, 6, 7) AND v_end.ended_how IN (10, 31))
                       ) THEN
                        v_out_statuses[v_i] := 'ALREADY_APPLIED';
                    ELSE
                        v_out_statuses[v_i] := 'LOST_CLAIM';
                    END IF;
                ELSIF v_end.ended_by = v_eb THEN
                    v_out_statuses[v_i] := 'ALREADY_APPLIED';
                ELSIF v_eb IN (5, 9) AND v_gen IS NOT NULL THEN
                    v_out_statuses[v_i] := 'LOST_CLAIM';
                ELSE
                    v_out_statuses[v_i] := 'SOURCE_STATE_CONFLICT';
                END IF;
                CONTINUE;
            END IF;

            v_exists := false;
            v_leaf := perennial_task_fact_leaf_name('perennial_task_runs', v_cls, v_tid);
            IF v_leaf IS NOT NULL AND to_regclass(format('%I', v_leaf)) IS NOT NULL THEN
                EXECUTE format(
                    'SELECT EXISTS (SELECT 1 FROM %I WHERE id = $1 AND retention_class_id = $2)',
                    v_leaf
                )
                INTO v_exists
                USING v_tid, v_cls;
            END IF;

            IF v_exists THEN
                IF v_eb IN (1, 2) OR (v_eb IN (5, 9) AND v_gen IS NOT NULL) THEN
                    v_out_statuses[v_i] := 'LOST_CLAIM';
                ELSE
                    v_out_statuses[v_i] := 'SOURCE_STATE_CONFLICT';
                END IF;
            ELSE
                v_out_statuses[v_i] := 'TASK_ABSENT';
            END IF;
        END LOOP;
    END IF;

    -- Return the permits of the deleted entries: the last lock of the function. The statements above can wait for the
    -- wake-up entry of a run, for a new route priority, for a key and for a waiter of a run limit. A writer that holds
    -- one of them can wait for a permit stripe.
    IF v_del_count > 0 AND v_has_permits THEN
        PERFORM perennial_return_permits_of_entries(v_del_routes, v_del_qstripes, v_del_cstripes);
    END IF;

    -- The caller learns of an end that an earlier call wrote: this commit waits until the standbys have it.
    IF 'ALREADY_APPLIED' = ANY(v_out_statuses) THEN
        PERFORM perennial_commit_waits_for_replication();
    END IF;

    RETURN QUERY
    SELECT
        u.tid,
        u.st,
        u.eat,
        u.natt,
        u.rdat,
        u.leaf
    FROM unnest(
        p_task_run_ids,
        v_out_statuses,
        v_out_ended_ats,
        v_out_next_attempts,
        v_out_retry_due_ats,
        v_out_missing_leaves
    ) AS u(tid, st, eat, natt, rdat, leaf);
END;
$perennial$;

-- The end of one item over `perennial_end_task_run_batch`, for the SQL functions and the statements that end one run.
-- It raises where the batch answers LEAF_NOT_MADE, LEAF_GONE, or NEEDS_TRANSACTION: these callers have written rows of
-- the same transaction or do not read the answer, and an end that was not written must undo them.
CREATE FUNCTION perennial_end_task_run(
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
SET search_path = perennial, pg_temp
AS $perennial$
#variable_conflict use_column
DECLARE
    v_end record;
BEGIN
    SELECT b.write_status, b.ended_at, b.next_attempt, b.retry_due_at, b.missing_leaf
    INTO v_end
    FROM perennial_end_task_run_batch(
        p_task_run_ids => ARRAY[p_task_run_id],
        p_retention_class_ids => ARRAY[p_retention_class_id],
        p_ended_bys => ARRAY[p_ended_by],
        p_outcomes => ARRAY[p_outcome],
        p_worker_ids => ARRAY[p_worker_id],
        p_claim_generations => ARRAY[p_claim_generation],
        p_attempts => ARRAY[p_attempt],
        p_ended_hows => ARRAY[p_ended_how],
        p_exit_kinds => ARRAY[p_exit_kind],
        p_exit_values => ARRAY[p_exit_value],
        p_error_codes => ARRAY[p_error_code],
        p_error_messages => ARRAY[p_error_message],
        p_results => ARRAY[p_result],
        p_error_datas => ARRAY[p_error_data],
        p_retries => ARRAY[coalesce(p_retry, false)],
        p_retry_delay_us => ARRAY[
            CASE
                WHEN p_retry_delay IS NULL THEN NULL
                ELSE (extract(epoch FROM p_retry_delay) * 1000000)::bigint
            END
        ],
        p_retry_route_ids => ARRAY[p_retry_route_id],
        p_next_suspect_counts => ARRAY[p_next_suspect_count],
        p_key_digests => ARRAY[p_key_digest],
        p_lookup_key_digests => ARRAY[p_key_digest IS NULL]
    ) b;

    IF v_end.write_status IN ('LEAF_NOT_MADE', 'LEAF_GONE') THEN
        RAISE EXCEPTION 'perennial_end_task_run: task run % is not ended, its leaf % is missing (%)',
            p_task_run_id, v_end.missing_leaf, v_end.write_status
            USING ERRCODE = 'check_violation';
    ELSIF v_end.write_status = 'NEEDS_TRANSACTION' THEN
        RAISE EXCEPTION 'perennial_end_task_run: task run % is not ended, the transaction is not READ COMMITTED',
            p_task_run_id
            USING ERRCODE = 'invalid_transaction_state';
    END IF;

    RETURN QUERY SELECT v_end.write_status, v_end.ended_at, v_end.next_attempt, v_end.retry_due_at;
END;
$perennial$;

------------------------------------------------------------------------------------------------------------------------
-- State-7 delayed/transactional run-limit arrival helper (caller holds limit key lock)
------------------------------------------------------------------------------------------------------------------------

CREATE FUNCTION perennial_run_limit_arrive_attempt_locked(
    p_task_run_id uuid
) RETURNS text
LANGUAGE plpgsql
SET search_path = perennial, pg_temp
AS $perennial$
DECLARE
    v_entry perennial_attempt_queue%ROWTYPE;
    v_status text;
    v_due_at timestamptz;
    v_wait_seq bigint;
BEGIN
    SELECT * INTO v_entry
    FROM perennial_attempt_queue
    WHERE task_run_id = p_task_run_id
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
        v_entry.task_run_id,
        1::smallint,
        v_entry.retention_class_id
    ) a;

    IF v_status = 'REFUSED' THEN
        PERFORM perennial_end_task_run(
            p_task_run_id => v_entry.task_run_id,
            p_retention_class_id => v_entry.retention_class_id,
            p_ended_by => 8::smallint,
            p_outcome => 3::smallint,
            p_error_code => 'REFUSED_BY_RUN_LIMIT'
        );
        RETURN 'REFUSED';
    ELSIF v_status = 'WAITING' THEN
        UPDATE perennial_attempt_queue
        SET state = 6,
            arrives_at = NULL,
            limit_wait_seq = v_wait_seq
        WHERE task_run_id = v_entry.task_run_id
          AND state = 7;
        RETURN 'WAITING';
    END IF;

    UPDATE perennial_attempt_queue
    SET state = 1,
        parked_at = NULL,
        arrives_at = NULL,
        due_at = greatest(due_at, v_due_at)
    WHERE task_run_id = v_entry.task_run_id
      AND state = 7;

    PERFORM perennial_owe_notice('perennial_route_' || v_entry.route_id, v_entry.task_run_id::text);
    RETURN 'HELD';
END;
$perennial$;

------------------------------------------------------------------------------------------------------------------------
-- Attempt lease helpers (never end a task run; take no limit key lock)
------------------------------------------------------------------------------------------------------------------------

-- Return a claimed-not-begun (state 2) attempt back to waiting (state 1) under fence.
CREATE FUNCTION perennial_release_attempt(
    p_task_run_id uuid,
    p_worker_id integer,
    p_generation bigint,
    p_delay interval DEFAULT NULL
) RETURNS text
LANGUAGE plpgsql
SET search_path = perennial, pg_temp
AS $perennial$
DECLARE
    v_now timestamptz := perennial_now();
    v_entry perennial_attempt_queue%ROWTYPE;
    v_live perennial_attempt_queue%ROWTYPE;
BEGIN
    SELECT * INTO v_entry
    FROM perennial_attempt_queue
    WHERE task_run_id = p_task_run_id
      AND worker_id = p_worker_id
      AND claim_generation = p_generation
      AND state = 2
    FOR UPDATE;

    IF NOT FOUND THEN
        SELECT * INTO v_live
        FROM perennial_attempt_queue
        WHERE task_run_id = p_task_run_id;

        IF FOUND THEN
            IF v_live.worker_id = p_worker_id AND v_live.claim_generation = p_generation THEN
                RETURN 'SOURCE_STATE_CONFLICT';
            END IF;
            RETURN 'LOST_CLAIM';
        END IF;
        RETURN 'TASK_ABSENT';
    END IF;

    UPDATE perennial_attempt_queue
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

    PERFORM perennial_return_attempt_permits(
        v_entry.route_id,
        v_entry.queue_stripe,
        v_entry.cluster_stripe
    );

    PERFORM perennial_owe_notice('perennial_route_' || v_entry.route_id, v_entry.task_run_id::text);
    RETURN 'RELEASED';
END;
$perennial$;

-- Counts one begin that failed because of the claimed task run itself, under fence, and settles the claim (state 2). The
-- cause is p_ended_by: 9, the stored record of the run could not be read; 10, the database refused the begin for a
-- value of the run's own row.
--   - below the max_attempts of the run: the attempt goes back to waiting as perennial_release_attempt puts it, not
--     due before p_delay. The answer is RELEASED;
--   - at the max_attempts: the task run ends failed (p_ended_by) with p_error_code and p_error_message. The end names
--     no attempt, because none began. The answer is ENDED;
--   - on a database that holds a schema version above p_schema_version, the version of the caller's build: a newer
--     build can have written the record in a form that the caller does not know. The attempt goes back to waiting and
--     nothing is counted. The answer is NOT_COUNTED.
-- A claim that is not held answers as perennial_release_attempt does (LOST_CLAIM, TASK_ABSENT, SOURCE_STATE_CONFLICT)
-- and changes nothing.
-- Of the broken record it reads max_attempts and key_digest alone. When the server cannot give them, the run has one
-- attempt, and the key comes from the row of the key.
-- Lock order: only the holder of the claim changes the count of a claimed entry, so the count is read with no row lock.
-- The end then takes its locks in its own order: the workflow run, the limit key, the entry.
CREATE FUNCTION perennial_count_failed_begin(
    p_task_run_id uuid,
    p_worker_id integer,
    p_generation bigint,
    p_schema_version bigint,
    p_ended_by smallint,
    p_error_code text,
    p_error_message text,
    p_delay interval
) RETURNS text
LANGUAGE plpgsql
SET search_path = perennial, pg_temp
AS $perennial$
DECLARE
    v_entry perennial_attempt_queue%ROWTYPE;
    v_leaf text;
    v_failed_begins integer;
    v_max_attempts smallint;
    v_key_digest uuid;
    v_record_read boolean := false;
    v_status text;
BEGIN
    SELECT * INTO v_entry
    FROM perennial_attempt_queue
    WHERE task_run_id = p_task_run_id
      AND worker_id = p_worker_id
      AND claim_generation = p_generation
      AND state = 2;

    IF NOT FOUND THEN
        RETURN perennial_release_attempt(p_task_run_id, p_worker_id, p_generation, p_delay);
    END IF;

    IF EXISTS (SELECT 1 FROM perennial_migrations m WHERE m.version > p_schema_version) THEN
        v_status := perennial_release_attempt(p_task_run_id, p_worker_id, p_generation, p_delay);
        RETURN CASE WHEN v_status = 'RELEASED' THEN 'NOT_COUNTED' ELSE v_status END;
    END IF;

    v_leaf := perennial_task_fact_leaf_name('perennial_task_runs', v_entry.retention_class_id, p_task_run_id);
    IF v_leaf IS NOT NULL AND to_regclass(format('%I', v_leaf)) IS NOT NULL THEN
        BEGIN
            EXECUTE format(
                'SELECT true, max_attempts, key_digest FROM %I WHERE id = $1 AND retention_class_id = $2',
                v_leaf
            )
            INTO v_record_read, v_max_attempts, v_key_digest
            USING p_task_run_id, v_entry.retention_class_id;
        EXCEPTION WHEN data_corrupted THEN
            v_record_read := false;
            v_max_attempts := NULL;
            v_key_digest := NULL;
        END;
    END IF;

    v_failed_begins := v_entry.failed_begins + 1;
    IF v_failed_begins < coalesce(v_max_attempts, 1) THEN
        UPDATE perennial_attempt_queue
        SET failed_begins = v_failed_begins
        WHERE task_run_id = p_task_run_id
          AND worker_id = p_worker_id
          AND claim_generation = p_generation
          AND state = 2;
        RETURN perennial_release_attempt(p_task_run_id, p_worker_id, p_generation, p_delay);
    END IF;

    -- The key of a run whose record gives none. No index serves this read: it runs one time for such a run.
    IF v_record_read IS NOT TRUE AND v_entry.origin IN (1, 3, 7, 8) THEN
        SELECT k.key_digest INTO v_key_digest
        FROM perennial_idempotency_keys k
        WHERE k.subject_id = p_task_run_id
          AND k.subject_kind = 1
          AND k.state = 1;
    END IF;

    SELECT e.write_status INTO v_status
    FROM perennial_end_task_run(
        p_task_run_id => p_task_run_id,
        p_retention_class_id => v_entry.retention_class_id,
        p_ended_by => p_ended_by,
        p_outcome => 2::smallint,
        p_worker_id => p_worker_id,
        p_claim_generation => p_generation,
        p_error_code => p_error_code,
        p_error_message => p_error_message,
        p_key_digest => v_key_digest
    ) e;
    RETURN CASE WHEN v_status = 'APPLIED' THEN 'ENDED' ELSE v_status END;
END;
$perennial$;

-- Return a claimed-not-begun (state 2) attempt back to waiting (state 1) under fence, on the ISOLATED route of its
-- queue. The worker that claimed it registers a body that the seats of the entry's route do not run; an isolated seat
-- runs every body. The attempt number, the due time and the priority stay, so the entry takes its turn on the new
-- route. A retry stays on the route of the entry that it replaces.
-- Writes the pair (route, priority) when it does not exist: a claim reads the pairs of perennial_route_priorities.
-- Raises for a queue with no ISOLATED attempt route: a registration writes one beside each shared route.
-- Lock order: the entry, then the new pair, then the permit stripes. The insert of the pair can wait for a writer of
-- the same pair, and that writer can wait for a stripe, so perennial_release_attempt returns the permits as the last lock.
-- The entry has its new route by then: both routes belong to one queue, so the permit goes to the same pool, and the
-- notice names the new route.
CREATE FUNCTION perennial_release_attempt_to_isolated_route(
    p_task_run_id uuid,
    p_worker_id integer,
    p_generation bigint
) RETURNS text
LANGUAGE plpgsql
SET search_path = perennial, pg_temp
AS $perennial$
DECLARE
    v_outcome text;
    v_route_id integer;
    v_priority smallint;
BEGIN
    UPDATE perennial_attempt_queue q
    SET route_id = alone.route_id
    FROM perennial_claim_routes claimed
    JOIN perennial_claim_routes alone
      ON alone.kind = 1
     AND alone.queue_id = claimed.queue_id
     AND alone.execution_mode = 1
    WHERE q.task_run_id = p_task_run_id
      AND q.worker_id = p_worker_id
      AND q.claim_generation = p_generation
      AND q.state = 2
      AND claimed.route_id = q.route_id
    RETURNING q.route_id, q.priority INTO v_route_id, v_priority;
    IF NOT FOUND THEN
        -- The claim is not held: the release changes nothing and names the reason. Or the claim is held and its queue
        -- has no ISOLATED route: the release succeeds, and the error takes it back.
        v_outcome := perennial_release_attempt(p_task_run_id, p_worker_id, p_generation);
        IF v_outcome = 'RELEASED' THEN
            RAISE EXCEPTION 'perennial_release_attempt_to_isolated_route: the queue of task run % has no ISOLATED route',
                p_task_run_id;
        END IF;
        RETURN v_outcome;
    END IF;

    IF NOT EXISTS (
        SELECT 1
        FROM perennial_route_priorities rp
        WHERE rp.route_id = v_route_id
          AND rp.priority = v_priority
    ) THEN
        INSERT INTO perennial_route_priorities (route_id, priority)
        VALUES (v_route_id, v_priority)
        ON CONFLICT (route_id, priority) DO NOTHING;
    END IF;

    RETURN perennial_release_attempt(p_task_run_id, p_worker_id, p_generation);
END;
$perennial$;

------------------------------------------------------------------------------------------------------------------------
-- Tasks that crash shared child processes
------------------------------------------------------------------------------------------------------------------------

-- Writes the feed event of a changed placement of a task (feed event kind 12), in the transaction of the change.
CREATE FUNCTION perennial_feed_task_placement(
    p_task_name_id integer,
    p_task_run_id uuid,
    p_placement smallint,
    p_cause smallint,
    p_at timestamptz,
    p_reason text
) RETURNS void
LANGUAGE sql
SET search_path = perennial, pg_temp
AS $perennial$
    INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events)
    VALUES (
        pg_current_xact_id()::text::bigint,
        nextval('perennial_feed_pending_seq'),
        1,
        perennial_feed_event(12::smallint, p_task_run_id, NULL, p_placement, p_cause, p_task_name_id, p_at, NULL, p_reason)
    );
$perennial$;

-- Puts the shared tasks that stood in a child process incident on test, in the transaction that writes the incident. A
-- task with k incidents since it last proved itself owes at least 2^(k-1) attempts alone, at most 32.
-- An incident says nothing about a task that did not stand in it, which can run in another process on another worker. So
-- it changes nothing of such a task: neither the tests that it owes nor its count of incidents. The count goes back to 0
-- when the task passes its 32 tests (perennial_settle_sent_alone) and when an operator shares it again. An incident of
-- wake-ups alone names no task (an empty list).
-- A task that runs alone (placements 3 and 4) keeps its placement.
-- With suspected_tasks 2 it changes nothing. It reads the setting after it has the rows: a registration that turns the
-- tests off holds every row of the task names up to its commit.
-- Locks the rows of the named tasks in the order of their ids, and no other row.
CREATE FUNCTION perennial_suspect_tasks(p_task_name_ids integer[]) RETURNS void
LANGUAGE plpgsql
SET search_path = perennial, pg_temp
AS $perennial$
BEGIN
    PERFORM 1
    FROM perennial_task_names tn
    WHERE tn.task_name_id = ANY(p_task_name_ids)
    ORDER BY tn.task_name_id
    FOR NO KEY UPDATE;

    IF EXISTS (SELECT 1 FROM perennial_cluster_settings WHERE suspected_tasks = 2) THEN
        RETURN;
    END IF;

    UPDATE perennial_task_names tn
    SET placement = 2,
        incident_streak = least(tn.incident_streak + 1, 6),
        tests_owed = greatest(tn.tests_owed, 1 << least(tn.incident_streak, 5)),
        placed_at = coalesce(tn.placed_at, perennial_now())
    WHERE tn.task_name_id = ANY(p_task_name_ids)
      AND tn.placement IN (1, 2)
      AND tn.execution_mode IN (2, 3);
END;
$perennial$;

-- Sends the claimed attempts p_task_run_ids[i] with the generation p_generations[i], which have not begun (state 2), to
-- the ISOLATED route of their queue under fence, when their task is on test and owes a test, or runs alone. No body
-- began, so nothing runs twice. Each run is named once.
-- A task has as many open tests as its count of incidents, at least one. Its other attempts share a process
-- meanwhile. So the tests of an innocent task do not fill the isolated seat of a worker, and a task that stands in each
-- incident shares a process less and less.
-- One row for each attempt. outcome is SHARES: the task owes no test now, or enough are open, and nothing changed: the
-- caller begins the attempt where it is. Else it is an answer of perennial_release_attempt: RELEASED, or why the claim is
-- not held, and then nothing changed. Raises for a queue with no ISOLATED attempt route.
-- Lock order: the entries by run id, the rows of the task names by id, the new pairs (route, priority), then the permit
-- stripes in one return, which is the last lock.
CREATE FUNCTION perennial_send_attempts_alone(
    p_task_run_ids uuid[],
    p_worker_id integer,
    p_generations bigint[]
) RETURNS TABLE (task_run_id uuid, outcome text)
LANGUAGE plpgsql
SET search_path = perennial, pg_temp
AS $perennial$
#variable_conflict use_column
DECLARE
    v_task_name_ids integer[];
    v_claim record;
    v_placement smallint;
    v_may_test boolean;
    v_moved_ids uuid[] := '{}';
    v_moved_marks smallint[] := '{}';
    v_moved_routes integer[] := '{}';
    v_moved_queue_stripes smallint[] := '{}';
    v_moved_cluster_stripes smallint[] := '{}';
    v_moved integer;
BEGIN
    SELECT array_agg(held.task_name_id) INTO v_task_name_ids
    FROM (
        SELECT q.task_name_id
        FROM perennial_attempt_queue q
        WHERE q.task_run_id = ANY(p_task_run_ids)
        ORDER BY q.task_run_id
        FOR UPDATE
    ) held;

    PERFORM 1
    FROM perennial_task_names tn
    WHERE tn.task_name_id = ANY(v_task_name_ids)
    ORDER BY tn.task_name_id
    FOR NO KEY UPDATE;

    FOR v_claim IN
        SELECT u.task_run_id, q.task_name_id, q.route_id, q.queue_stripe, q.cluster_stripe,
               CASE
                   WHEN q.task_run_id IS NULL THEN 'TASK_ABSENT'
                   WHEN q.worker_id IS DISTINCT FROM p_worker_id OR q.claim_generation <> u.generation THEN 'LOST_CLAIM'
                   WHEN q.state <> 2 THEN 'SOURCE_STATE_CONFLICT'
                   ELSE 'HELD'
               END AS held
        FROM unnest(p_task_run_ids, p_generations) AS u(task_run_id, generation)
        LEFT JOIN perennial_attempt_queue q ON q.task_run_id = u.task_run_id
        ORDER BY q.task_name_id, u.task_run_id
    LOOP
        IF v_claim.held <> 'HELD' THEN
            RETURN QUERY SELECT v_claim.task_run_id, v_claim.held;
            CONTINUE;
        END IF;

        SELECT tn.placement, tn.tests_owed > 0 AND tn.tests_open < greatest(tn.incident_streak, 1)
        INTO v_placement, v_may_test
        FROM perennial_task_names tn
        WHERE tn.task_name_id = v_claim.task_name_id;

        IF v_placement = 1 OR (v_placement = 2 AND NOT v_may_test) THEN
            RETURN QUERY SELECT v_claim.task_run_id, 'SHARES'::text;
            CONTINUE;
        END IF;

        -- An operator's placement (4) counts nothing: only the operator ends it.
        IF v_placement IN (2, 3) THEN
            UPDATE perennial_task_names tn
            SET tests_open = tn.tests_open + 1,
                tests_owed = CASE WHEN v_placement = 2 THEN tn.tests_owed - 1 ELSE 0 END
            WHERE tn.task_name_id = v_claim.task_name_id;
        END IF;

        v_moved_ids := array_append(v_moved_ids, v_claim.task_run_id);
        v_moved_marks := array_append(v_moved_marks, CASE WHEN v_placement IN (2, 3) THEN v_placement - 1 END::smallint);
        v_moved_routes := array_append(v_moved_routes, v_claim.route_id);
        v_moved_queue_stripes := array_append(v_moved_queue_stripes, v_claim.queue_stripe);
        v_moved_cluster_stripes := array_append(v_moved_cluster_stripes, v_claim.cluster_stripe);
        RETURN QUERY SELECT v_claim.task_run_id, 'RELEASED'::text;
    END LOOP;

    IF cardinality(v_moved_ids) = 0 THEN
        RETURN;
    END IF;

    UPDATE perennial_attempt_queue q
    SET route_id = alone.route_id,
        sent_alone = m.sent_alone,
        state = 1,
        worker_id = NULL,
        claim_generation = NULL,
        claimed_at = NULL,
        lease_until = NULL,
        queue_stripe = NULL,
        cluster_stripe = NULL
    FROM unnest(v_moved_ids, v_moved_marks, v_moved_routes) AS m(task_run_id, sent_alone, route_id)
    JOIN perennial_claim_routes claimed ON claimed.route_id = m.route_id
    JOIN perennial_claim_routes alone
      ON alone.kind = 1
     AND alone.queue_id = claimed.queue_id
     AND alone.execution_mode = 1
    WHERE q.task_run_id = m.task_run_id;
    GET DIAGNOSTICS v_moved = ROW_COUNT;
    IF v_moved <> cardinality(v_moved_ids) THEN
        RAISE EXCEPTION 'perennial_send_attempts_alone: the queue of one of the task runs % has no ISOLATED route', v_moved_ids;
    END IF;

    INSERT INTO perennial_route_priorities (route_id, priority)
    SELECT DISTINCT q.route_id, q.priority
    FROM perennial_attempt_queue q
    WHERE q.task_run_id = ANY(v_moved_ids)
      AND NOT EXISTS (
          SELECT 1
          FROM perennial_route_priorities rp
          WHERE rp.route_id = q.route_id
            AND rp.priority = q.priority
      )
    ORDER BY q.route_id, q.priority
    ON CONFLICT (route_id, priority) DO NOTHING;

    PERFORM perennial_owe_notice('perennial_route_' || q.route_id, q.task_run_id::text)
    FROM perennial_attempt_queue q
    WHERE q.task_run_id = ANY(v_moved_ids);

    PERFORM perennial_return_permits_of_entries(v_moved_routes, v_moved_queue_stripes, v_moved_cluster_stripes);
END;
$perennial$;

-- Parks the step attempts of the workflow run that wait for a claim (state 1 to 4): the run is paused. Answers their
-- count. A parked attempt can wait for days, so it gives back a test that it was sent for (undecided in
-- perennial_settle_sent_alone), and another attempt of the task makes the test. It stays on the ISOLATED route.
-- Locks the entries by run id, then the rows of the task names that had an attempt sent alone, by id.
CREATE FUNCTION perennial_park_waiting_step_tasks(p_workflow_run_id uuid, p_at timestamptz) RETURNS integer
LANGUAGE plpgsql
SET search_path = perennial, pg_temp
AS $perennial$
DECLARE
    v_task_run_ids uuid[];
    v_task_name_ids integer[];
    v_sent_alone smallint[];
BEGIN
    SELECT array_agg(w.task_run_id), array_agg(w.task_name_id), array_agg(w.sent_alone)
    INTO v_task_run_ids, v_task_name_ids, v_sent_alone
    FROM (
        SELECT q.task_run_id, q.task_name_id, q.sent_alone
        FROM perennial_attempt_queue q
        WHERE q.workflow_run_id = p_workflow_run_id
          AND q.origin = 4
          AND q.state = 1
        ORDER BY q.task_run_id
        FOR UPDATE
    ) w;
    IF v_task_run_ids IS NULL THEN
        RETURN 0;
    END IF;

    UPDATE perennial_attempt_queue q
    SET state = 4,
        parked_at = p_at,
        sent_alone = NULL
    WHERE q.task_run_id = ANY(v_task_run_ids);

    PERFORM perennial_give_back_sent_alone(v_task_name_ids, v_task_run_ids, v_sent_alone);
    RETURN cardinality(v_task_run_ids);
END;
$perennial$;

-- Settles the ends of attempts that say something about their task: the ends of the attempts that were sent alone, and
-- the ends that prove a culprit. The arrays have one element for each such end. perennial_end_task_run_batch calls it in
-- its transaction, and only for a batch that holds such an end.
-- What an end says:
--   - proof: seat end 8 (crashed alone in a fresh child process), 13 (blocked the event loop of its child process), 14
--     (its body was stuck; not TASK_STUCK_AFTER_RETURN, where the body had returned) and 32 (alone in a fresh child
--     process that passed its memory limit). The task runs alone from now on;
--   - pass: seat ends 9, 17 and 19: the body ran to its end or to its time limit, and it did not end its process. A task on test that has no test left shares a
--     process again. It keeps its incident_streak, but the streak 6 becomes 0: it passed 32 tests, so its crash share is
--     below 9 percent with 95 percent confidence. A task that runs alone shares again after c_runs_to_share_again such
--     ends in sequence: its crash share is then below 3 percent with 95 percent confidence. Its incident_streak is 6, so
--     the next incident asks for 32 tests at once;
--   - undecided: every other end, for example of a worker that died, and no end (NULL): the attempt was parked. A task
--     on test owes the test again.
-- An operator's placement (4) stays. Locks the rows of the task names in the order of their ids.
CREATE FUNCTION perennial_settle_sent_alone(
    p_task_name_ids integer[],
    p_task_run_ids uuid[],
    p_sent_alone smallint[],
    p_ended_hows smallint[],
    p_error_codes text[]
) RETURNS void
LANGUAGE plpgsql
SET search_path = perennial, pg_temp
AS $perennial$
DECLARE
    -- Engine tuning. A larger value finds a rarer crash of a task that was a culprit, and it runs alone for longer. No
    -- guarantee depends on it: a task that crashes again is found again.
    c_runs_to_share_again CONSTANT integer := 100;
    v_end record;
    v_found_by smallint;
    v_now timestamptz := perennial_now();
    v_was smallint;
    v_is smallint;
BEGIN
    FOR v_end IN
        SELECT u.task_name_id, u.task_run_id, u.sent_alone, u.ended_how, u.error_code
        FROM unnest(p_task_name_ids, p_task_run_ids, p_sent_alone, p_ended_hows, p_error_codes)
             AS u(task_name_id, task_run_id, sent_alone, ended_how, error_code)
        ORDER BY u.task_name_id, u.task_run_id
    LOOP
        v_found_by := CASE
            WHEN v_end.ended_how = 8 THEN 1
            WHEN v_end.ended_how = 13 THEN 2
            WHEN v_end.ended_how = 14 AND v_end.error_code IS DISTINCT FROM 'TASK_STUCK_AFTER_RETURN' THEN 3
            WHEN v_end.ended_how = 32 THEN 4
        END;

        UPDATE perennial_task_names tn
        SET tests_open = CASE WHEN v_end.sent_alone IS NULL THEN tn.tests_open ELSE greatest(tn.tests_open - 1, 0) END
        WHERE tn.task_name_id = v_end.task_name_id
        RETURNING tn.placement INTO v_was;

        CASE
            WHEN v_found_by IS NOT NULL THEN
                UPDATE perennial_task_names tn
                SET placement = 3,
                    tests_owed = 0,
                    incident_streak = 6,
                    runs_without_crash = 0,
                    found_by = v_found_by,
                    found_in_task_run_id = v_end.task_run_id,
                    placed_at = CASE WHEN tn.placement = 3 THEN tn.placed_at ELSE v_now END
                WHERE tn.task_name_id = v_end.task_name_id
                  AND tn.placement <> 4
                  AND tn.execution_mode IN (2, 3)
                  AND NOT EXISTS (SELECT 1 FROM perennial_cluster_settings WHERE suspected_tasks = 2);
            WHEN v_end.sent_alone IS NOT NULL AND v_end.ended_how IN (9, 17, 19) THEN
                UPDATE perennial_task_names tn
                SET placement = 1,
                    incident_streak = CASE WHEN tn.incident_streak = 6 THEN 0 ELSE tn.incident_streak END,
                    placed_at = NULL
                WHERE tn.task_name_id = v_end.task_name_id
                  AND tn.placement = 2
                  AND tn.tests_owed = 0
                  AND tn.tests_open = 0;

                UPDATE perennial_task_names tn
                SET placement = CASE WHEN tn.runs_without_crash + 1 = c_runs_to_share_again THEN 1 ELSE 3 END,
                    runs_without_crash = CASE WHEN tn.runs_without_crash + 1 = c_runs_to_share_again THEN 0 ELSE tn.runs_without_crash + 1 END,
                    found_by = CASE WHEN tn.runs_without_crash + 1 = c_runs_to_share_again THEN NULL ELSE tn.found_by END,
                    found_in_task_run_id = CASE WHEN tn.runs_without_crash + 1 = c_runs_to_share_again THEN NULL ELSE tn.found_in_task_run_id END,
                    placed_at = CASE WHEN tn.runs_without_crash + 1 = c_runs_to_share_again THEN NULL ELSE tn.placed_at END
                WHERE tn.task_name_id = v_end.task_name_id
                  AND tn.placement = 3;
            ELSE
                UPDATE perennial_task_names tn
                SET tests_owed = least(tn.tests_owed + 1, 32)
                WHERE tn.task_name_id = v_end.task_name_id
                  AND tn.placement = 2
                  AND v_end.sent_alone = 1;
        END CASE;

        SELECT tn.placement INTO v_is FROM perennial_task_names tn WHERE tn.task_name_id = v_end.task_name_id;
        IF v_was <> 3 AND v_is = 3 THEN
            -- The feed names the cause of found_by 4 with its own code 7: its code 4 is the run_alone of an operator.
            PERFORM perennial_feed_task_placement(
                v_end.task_name_id, v_end.task_run_id, 3::smallint,
                CASE v_found_by WHEN 4 THEN 7::smallint ELSE v_found_by END, v_now, NULL
            );
        ELSIF v_was = 3 AND v_is = 1 THEN
            PERFORM perennial_feed_task_placement(v_end.task_name_id, NULL, 1::smallint, 5::smallint, v_now, NULL);
        END IF;
    END LOOP;
END;
$perennial$;

-- Gives back the tests of the attempts p_task_run_ids[i] that were sent alone (p_sent_alone[i] not NULL) and that wait
-- now for something else than a seat. The caller has set sent_alone of each entry to NULL. Locks as
-- perennial_settle_sent_alone.
CREATE FUNCTION perennial_give_back_sent_alone(
    p_task_name_ids integer[],
    p_task_run_ids uuid[],
    p_sent_alone smallint[]
) RETURNS void
LANGUAGE sql
SET search_path = perennial, pg_temp
AS $perennial$
    SELECT perennial_settle_sent_alone(
        array_agg(u.task_name_id), array_agg(u.task_run_id), array_agg(u.sent_alone), array_agg(NULL::smallint), array_agg(NULL::text)
    )
    FROM unnest(p_task_name_ids, p_task_run_ids, p_sent_alone) AS u(task_name_id, task_run_id, sent_alone)
    WHERE u.sent_alone IS NOT NULL
    HAVING count(*) > 0;
$perennial$;

-- An operator's placement of a queued task: p_kind 21, its attempts run alone until the command 22; 22, they share a
-- process again and nothing is known against the task. Writes the placement, the command record and the feed event
-- together, under the lock of the row of the task name. An attempt that runs goes on where it is.
-- One row, by outcome:
--   APPLIED: at is the time of the change;
--   ALREADY_APPLIED: this command id is recorded for the same command; at is its time;
--   ALREADY_IN_TARGET_STATE: nothing was written; at is the time now. A task that shares a process, but was suspected
--     before, is not in the target state of 22: the command forgets the incidents;
--   TASK_NOT_REGISTERED: no queued task has this name;
--   COMMAND_ID_REUSED: the id is recorded for another command or task (stored_kind, stored_subject);
--   RECORD_LOST: the record of the id can be gone (its time is below the sweep mark, deleted_below).
-- A repeat waits, like the first call, until its commit is replicated (perennial_commit_waits_for_replication).
CREATE FUNCTION perennial_place_task(
    p_command_id uuid,
    p_task_name text,
    p_kind smallint,
    p_reason text,
    p_clock_skew interval
) RETURNS TABLE (outcome text, at timestamptz, stored_kind smallint, stored_subject integer, deleted_below timestamptz)
LANGUAGE plpgsql
SET search_path = perennial, pg_temp
AS $perennial$
#variable_conflict use_column
DECLARE
    v_task_name_id integer;
    v_placement smallint;
    v_incident_streak smallint;
    v_now timestamptz := perennial_now();
    v_command perennial_operator_commands%ROWTYPE;
    v_deleted_below timestamptz;
BEGIN
    IF p_kind NOT IN (21, 22) THEN
        RAISE EXCEPTION 'perennial_place_task: unknown command kind %', p_kind;
    END IF;

    SELECT tn.task_name_id, tn.placement, tn.incident_streak INTO v_task_name_id, v_placement, v_incident_streak
    FROM perennial_task_names tn
    WHERE tn.name = p_task_name
      AND tn.kind = 1
    FOR NO KEY UPDATE;
    IF NOT FOUND THEN
        RETURN QUERY SELECT 'TASK_NOT_REGISTERED', v_now, NULL::smallint, NULL::integer, NULL::timestamptz;
        RETURN;
    END IF;

    SELECT * INTO v_command FROM perennial_operator_commands c WHERE c.command_id = p_command_id;
    IF FOUND THEN
        IF v_command.kind = p_kind AND v_command.subject_number = v_task_name_id THEN
            PERFORM perennial_commit_waits_for_replication();
            RETURN QUERY SELECT 'ALREADY_APPLIED', v_command.applied_at, NULL::smallint, NULL::integer, NULL::timestamptz;
        ELSE
            RETURN QUERY SELECT 'COMMAND_ID_REUSED', v_command.applied_at, v_command.kind, v_command.subject_number, NULL::timestamptz;
        END IF;
        RETURN;
    END IF;

    SELECT m.deleted_below INTO v_deleted_below FROM perennial_sweep_marks m WHERE m.record_kind = 2;
    IF perennial_uuid_time(p_command_id) - p_clock_skew < v_deleted_below THEN
        RETURN QUERY SELECT 'RECORD_LOST', v_now, NULL::smallint, NULL::integer, v_deleted_below;
        RETURN;
    END IF;

    IF (p_kind = 21 AND v_placement = 4) OR (p_kind = 22 AND v_placement = 1 AND v_incident_streak = 0) THEN
        RETURN QUERY SELECT 'ALREADY_IN_TARGET_STATE', v_now, NULL::smallint, NULL::integer, NULL::timestamptz;
        RETURN;
    END IF;

    -- Two calls with one id for two tasks hold two rows of the task names. The second waits here for the first.
    INSERT INTO perennial_operator_commands (command_id, applied_at, subject_number, kind, answer, operator_reason)
    VALUES (p_command_id, v_now, v_task_name_id, p_kind, 1, p_reason)
    ON CONFLICT (command_id) DO NOTHING;
    IF NOT FOUND THEN
        SELECT * INTO STRICT v_command FROM perennial_operator_commands c WHERE c.command_id = p_command_id;
        RETURN QUERY SELECT 'COMMAND_ID_REUSED', v_command.applied_at, v_command.kind, v_command.subject_number, NULL::timestamptz;
        RETURN;
    END IF;

    UPDATE perennial_task_names tn
    SET placement = CASE WHEN p_kind = 21 THEN 4 ELSE 1 END,
        tests_owed = 0,
        incident_streak = 0,
        runs_without_crash = 0,
        found_by = NULL,
        found_in_task_run_id = NULL,
        placed_at = CASE WHEN p_kind = 21 THEN v_now END,
        placed_reason = CASE WHEN p_kind = 21 THEN p_reason END
    WHERE tn.task_name_id = v_task_name_id;

    PERFORM perennial_feed_task_placement(
        v_task_name_id,
        NULL,
        CASE WHEN p_kind = 21 THEN 4::smallint ELSE 1::smallint END,
        CASE WHEN p_kind = 21 THEN 4::smallint ELSE 6::smallint END,
        v_now,
        p_reason
    );
    RETURN QUERY SELECT 'APPLIED', v_now, NULL::smallint, NULL::integer, NULL::timestamptz;
END;
$perennial$;

-- Return a begun (state 3) attempt back to waiting (state 1) under fence: the release of a body that returned at a
-- worker drain. The attempt number, the retry count and the due time stay, so no retry is used; the begin facts
-- (begun_at) are cleared, and the next claim begins the same attempt again. The run keeps its limit place and takes no
-- limit key lock, as the release of a claimed attempt. A row in state 5 (stop requested) is not released: the answer
-- STOP_REQUESTED tells the worker to write the end that the stop owes. Writes no end row. On RELEASED, before the
-- queue row returns to waiting, it writes one row of perennial_attempt_drain_releases: the attempt began, and this
-- worker released it. A stop, a lost claim, a state conflict and an absent task write no such row.
CREATE FUNCTION perennial_release_begun_attempt(
    p_task_run_id uuid,
    p_worker_id integer,
    p_generation bigint
) RETURNS text
LANGUAGE plpgsql
SET search_path = perennial, pg_temp
AS $perennial$
DECLARE
    v_entry perennial_attempt_queue%ROWTYPE;
    v_live perennial_attempt_queue%ROWTYPE;
BEGIN
    SELECT * INTO v_entry
    FROM perennial_attempt_queue
    WHERE task_run_id = p_task_run_id
      AND worker_id = p_worker_id
      AND claim_generation = p_generation
      AND state = 3
    FOR UPDATE;

    IF NOT FOUND THEN
        SELECT * INTO v_live
        FROM perennial_attempt_queue
        WHERE task_run_id = p_task_run_id;

        IF FOUND THEN
            IF v_live.worker_id = p_worker_id AND v_live.claim_generation = p_generation THEN
                IF v_live.state = 5 THEN
                    RETURN 'STOP_REQUESTED';
                END IF;
                RETURN 'SOURCE_STATE_CONFLICT';
            END IF;
            RETURN 'LOST_CLAIM';
        END IF;
        RETURN 'TASK_ABSENT';
    END IF;

    INSERT INTO perennial_attempt_drain_releases (
        task_run_id, retention_class_id, attempt, claims, worker_id,
        claim_generation, claimed_at, began_at, released_at
    ) VALUES (
        v_entry.task_run_id,
        v_entry.retention_class_id,
        v_entry.attempt,
        v_entry.claims,
        v_entry.worker_id,
        v_entry.claim_generation,
        v_entry.claimed_at,
        v_entry.begun_at,
        greatest(perennial_now(), v_entry.begun_at)
    );

    UPDATE perennial_attempt_queue
    SET state = 1,
        worker_id = NULL,
        claim_generation = NULL,
        claimed_at = NULL,
        begun_at = NULL,
        lease_until = NULL,
        queue_stripe = NULL,
        cluster_stripe = NULL
    WHERE task_run_id = v_entry.task_run_id
      AND state = 3;

    PERFORM perennial_return_attempt_permits(
        v_entry.route_id,
        v_entry.queue_stripe,
        v_entry.cluster_stripe
    );

    PERFORM perennial_owe_notice('perennial_route_' || v_entry.route_id, v_entry.task_run_id::text);
    RETURN 'RELEASED';
END;
$perennial$;

-- Return an attempt that no child process took back to waiting (state 1) under fence: a claimed one (state 2), or one
-- that the worker began before it looked for a child (state 3). No body of the attempt ran, so nothing of the begin
-- stays: no end row, no row of perennial_attempt_drain_releases, the same attempt number, and the deadline before the
-- first attempt (scope 1), which the begin of attempt 1 cleared, applies again. One function takes both states: after a
-- begin whose reply was lost the worker does not know which one the row has. The run keeps its limit place and takes no
-- limit key lock, as the release of a claimed attempt. A row in state 5 (stop requested) is not released: the answer
-- STOP_REQUESTED tells the worker to write the end that the stop owes. Only a claimed, a begun and a stop-requested row
-- hold a worker (the CHECK perennial_attempt_queue_worker_by_state), so a row of this fence has one of these three states.
CREATE FUNCTION perennial_release_unreached_attempt(
    p_task_run_id uuid,
    p_worker_id integer,
    p_generation bigint,
    p_delay interval DEFAULT NULL
) RETURNS text
LANGUAGE plpgsql
SET search_path = perennial, pg_temp
AS $perennial$
DECLARE
    v_now timestamptz := perennial_now();
    v_entry perennial_attempt_queue%ROWTYPE;
    v_leaf text;
    v_deadline timestamptz;
BEGIN
    SELECT * INTO v_entry
    FROM perennial_attempt_queue
    WHERE task_run_id = p_task_run_id
    FOR UPDATE;

    IF NOT FOUND THEN
        RETURN 'TASK_ABSENT';
    END IF;
    IF v_entry.worker_id IS DISTINCT FROM p_worker_id
       OR v_entry.claim_generation IS DISTINCT FROM p_generation THEN
        RETURN 'LOST_CLAIM';
    END IF;
    IF v_entry.state = 5 THEN
        RETURN 'STOP_REQUESTED';
    END IF;

    -- The deadline before the first attempt applies again, for the body did not start. A drain release of the same
    -- attempt says that its body started in an earlier claim: the deadline is met then.
    v_deadline := v_entry.deadline;
    IF v_entry.state = 3 AND v_entry.attempt = 1 AND v_deadline IS NULL
       AND NOT EXISTS (
           SELECT 1 FROM perennial_attempt_drain_releases d
           WHERE d.task_run_id = v_entry.task_run_id
             AND d.retention_class_id = v_entry.retention_class_id
             AND d.attempt = v_entry.attempt
       ) THEN
        v_leaf := perennial_task_fact_leaf_name(
            'perennial_task_runs', v_entry.retention_class_id, v_entry.task_run_id
        );
        IF v_leaf IS NOT NULL AND to_regclass(format('%I', v_leaf)) IS NOT NULL THEN
            EXECUTE format(
                'SELECT deadline FROM %I WHERE id = $1 AND retention_class_id = $2 AND deadline_scope = 1',
                v_leaf
            )
            INTO v_deadline
            USING v_entry.task_run_id, v_entry.retention_class_id;
        END IF;
    END IF;

    UPDATE perennial_attempt_queue
    SET state = 1,
        worker_id = NULL,
        claim_generation = NULL,
        claimed_at = NULL,
        begun_at = NULL,
        lease_until = NULL,
        queue_stripe = NULL,
        cluster_stripe = NULL,
        deadline = v_deadline,
        due_at = CASE
            WHEN p_delay IS NOT NULL AND p_delay > interval '0'
                THEN greatest(due_at, v_now + p_delay)
            ELSE due_at
        END
    WHERE task_run_id = v_entry.task_run_id
      AND state = v_entry.state;

    PERFORM perennial_return_attempt_permits(
        v_entry.route_id,
        v_entry.queue_stripe,
        v_entry.cluster_stripe
    );

    PERFORM perennial_owe_notice('perennial_route_' || v_entry.route_id, v_entry.task_run_id::text);
    RETURN 'RELEASED';
END;
$perennial$;

-- Fenced lease renewal for claimed-not-begun (state 2) attempts owned by p_worker_id.
CREATE FUNCTION perennial_renew_attempt_leases(
    p_worker_id integer,
    p_task_run_ids uuid[],
    p_generations bigint[],
    p_lease interval
) RETURNS integer
LANGUAGE plpgsql
SET search_path = perennial, pg_temp
AS $perennial$
DECLARE
    v_now timestamptz := perennial_now();
    v_count integer;
BEGIN
    IF p_lease IS NULL OR p_lease <= interval '0' THEN
        RAISE EXCEPTION 'perennial_renew_attempt_leases: p_lease must be positive';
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
        FROM perennial_attempt_queue q
        -- a lookup in the primary key for each target, in the order of the targets
        JOIN targets t
          ON q.task_run_id = ANY(ARRAY[t.task_run_id])
         AND q.claim_generation = t.claim_generation
        WHERE q.worker_id = p_worker_id
          AND q.state = 2
        ORDER BY t.task_run_id
        FOR UPDATE OF q
    ),
    updated AS (
        UPDATE perennial_attempt_queue q
        SET lease_until = greatest(v_now + p_lease, q.claimed_at + interval '1 microsecond')
        FROM locked l
        WHERE q.task_run_id = ANY(ARRAY[l.task_run_id])
        RETURNING q.task_run_id
    )
    SELECT count(*)::integer INTO v_count FROM updated;

    RETURN v_count;
END;
$perennial$;

-- Bounded pass returning expired claimed-not-begun (state 2) attempts back to waiting (state 1).
-- Never ends a task run and acquires no limit key lock.
CREATE FUNCTION perennial_lease_expiry_pass(
    p_batch integer
) RETURNS integer
LANGUAGE plpgsql
SET search_path = perennial, pg_temp
AS $perennial$
DECLARE
    v_now timestamptz := perennial_now();
    v_returned integer := 0;
    v_route_id integer;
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
    FROM perennial_queue_permit_pools p
    WHERE p.kind = 2;

    FOR v_rec IN
        SELECT q.task_run_id, q.route_id, q.queue_stripe, q.cluster_stripe
        FROM perennial_attempt_queue q
        WHERE q.claimed_at IS NOT NULL
          AND q.lease_until <= v_now
          AND q.state = 2
        ORDER BY q.lease_until, q.task_run_id
        LIMIT p_batch
        FOR UPDATE SKIP LOCKED
    LOOP
        UPDATE perennial_attempt_queue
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
            FROM perennial_claim_routes r
            JOIN perennial_queue_permit_pools p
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

    PERFORM perennial_return_permits(array_agg(h.pool_id), array_agg(h.stripe), array_agg(h.held))
    FROM (
        SELECT u.pool_id, u.stripe, count(*)::integer AS held
        FROM unnest(v_pool_ids, v_stripes) AS u(pool_id, stripe)
        GROUP BY u.pool_id, u.stripe
    ) h;

    -- Owe one route notice per distinct affected route.
    FOR v_route_id IN
        SELECT DISTINCT r_id
        FROM unnest(v_routes) AS u(r_id)
        ORDER BY r_id
    LOOP
        PERFORM perennial_owe_notice('perennial_route_' || v_route_id, v_route_id::text);
    END LOOP;

    RETURN v_returned;
END;
$perennial$;

------------------------------------------------------------------------------------------------------------------------
-- The claim of a call of an attempt
------------------------------------------------------------------------------------------------------------------------

-- Holds the claim of a begun attempt (state 3, or 5 with a stop request) up to the end of the transaction: the last
-- statement before the COMMIT of a call that the attempt makes. FOR KEY SHARE keeps away the DELETE of an end and the
-- FOR UPDATE of a release, and lets a stop request and a publish pass. An entry is replaced by a retry, not changed, so
-- the fence names one attempt.
--
-- p_waits false: the lock is tried, so a call that holds other locks never waits here. p_waits true: the caller holds
-- no lock and waits for the transaction that holds the entry.
--
-- Raises 22H03 when the claim is gone, and 22H04 when another transaction holds the entry (p_waits false only).
CREATE FUNCTION perennial_hold_claim_of_attempt(
    p_task_run_id uuid,
    p_worker_id integer,
    p_claim_generation bigint,
    p_attempt smallint,
    p_waits boolean
) RETURNS void
LANGUAGE plpgsql
SET search_path = perennial, pg_temp
AS $perennial$
BEGIN
    IF p_waits THEN
        PERFORM 1
        FROM perennial_attempt_queue
        WHERE task_run_id = p_task_run_id
          AND worker_id = p_worker_id
          AND claim_generation = p_claim_generation
          AND attempt = p_attempt
          AND state IN (3, 5)
        FOR KEY SHARE;
    ELSE
        PERFORM 1
        FROM perennial_attempt_queue
        WHERE task_run_id = p_task_run_id
          AND worker_id = p_worker_id
          AND claim_generation = p_claim_generation
          AND attempt = p_attempt
          AND state IN (3, 5)
        FOR KEY SHARE SKIP LOCKED;
    END IF;
    IF FOUND THEN
        RETURN;
    END IF;

    IF NOT p_waits AND EXISTS (
        SELECT 1
        FROM perennial_attempt_queue
        WHERE task_run_id = p_task_run_id
          AND worker_id = p_worker_id
          AND claim_generation = p_claim_generation
          AND attempt = p_attempt
          AND state IN (3, 5)
    ) THEN
        RAISE EXCEPTION 'the claim of attempt % of task run % is held by another transaction', p_attempt, p_task_run_id
            USING ERRCODE = '22H04';
    END IF;
    RAISE EXCEPTION 'attempt % of task run % no longer holds its claim', p_attempt, p_task_run_id
        USING ERRCODE = '22H03';
END;
$perennial$;

------------------------------------------------------------------------------------------------------------------------
-- The digest of the registry
------------------------------------------------------------------------------------------------------------------------

-- The digest of each row and column from which a send takes an id or an option: every queued task with its stored
-- options, its queue, mode, retention class and run limit; every queue with its priority; every attempt route. Two equal
-- digests mean equal rows. So a send may write the ids that its process read with a digest while
-- perennial_cluster_settings holds that digest, also after a failover that lost a registration and gave the ids to other
-- names.
--
-- The last step of each write of these rows stores it, under the registry order lock. Before that step the same transaction
-- gives the route of every queued task the priority of its queue (perennial_route_priorities): the digest tells a send
-- that this row is there, and the send does not look for it. A database step task is not in the digest, because no call
-- sends one. The limit of a stored value is not in it: a send reads that limit in the row that holds the digest.
CREATE FUNCTION perennial_registry_digest() RETURNS uuid
LANGUAGE sql STABLE
SET search_path = perennial, pg_temp
AS $perennial$
    SELECT encode(substr(sha256(convert_to(jsonb_build_array(
        (SELECT jsonb_agg(
                    jsonb_build_array(t.task_name_id, t.name, t.options_id, o.options_digest, t.queue_id, t.execution_mode,
                        t.retention_class_id, t.run_limit_id)
                    ORDER BY t.task_name_id)
         FROM perennial_task_names t
         JOIN perennial_task_options o ON o.options_id = t.options_id
         WHERE t.kind = 1),
        (SELECT jsonb_agg(jsonb_build_array(q.queue_id, q.name, q.priority) ORDER BY q.queue_id)
         FROM perennial_queues q),
        (SELECT jsonb_agg(jsonb_build_array(r.route_id, r.queue_id, r.execution_mode) ORDER BY r.route_id)
         FROM perennial_claim_routes r
         WHERE r.kind = 1)
    )::text, 'UTF8')), 1, 16), 'hex')::uuid;
$perennial$;

------------------------------------------------------------------------------------------------------------------------
-- The send of one task run in one call
------------------------------------------------------------------------------------------------------------------------

-- Sends one task run that has no key and no run limit, or writes nothing. It does what the statement
-- enqueue_send_one_item of the core does, for a call that cannot send that statement: a call in the transaction of an
-- application, and a call of an attempt. The test send_equivalence holds both to the same rows. It does not commit.
--
-- It returns the run that it wrote, with the id of the transaction. No row means that nothing is written: the caller
-- then sends with the statements of the send transaction, which name each refusal and write a missing route priority.
-- That is the answer for:
--   - a transaction that is not at READ COMMITTED, and another installation than p_installation_id;
--   - a registry with another digest than p_registry_digest;
--   - a route that has no row for the priority;
--   - a value over the limit of the cluster, and a deadline that is not after the due time;
--   - a due time or a deadline after p_latest_time;
--   - an id that is too old or too far ahead, a closed id range, and a call lock that a repeat holds.
-- It takes the lock of the id range only when no other check stops the send. The transaction of the caller holds that
-- lock up to its end, and the close of the range comes later then.
--
-- The notice of the route is owed in the outbox: only a drain after the commit may send it.
--
-- p_due_at or p_due_after_micros, p_deadline or p_deadline_after_micros: an instant, or a time after the call.
-- p_has_id_ranges: whether the retention class of the run has id ranges, so that its range must be open. NULL: the
--   sender does not know; then a class with no id ranges gives no row, because its partitions may not exist yet.
-- p_registry_digest: the digest of the registry (perennial_registry_digest) that gave the sender the next three ids.
-- p_task_name_id, p_options_id, p_route_id: a queued task with no run limit, its stored options, and its attempt route on
--   the queue of the run.
-- p_route_has_priority: whether p_priority is the priority of the queue of the task, which the registration gave the
--   route. false: the function looks for the row.
-- p_installation_id: the installation that the sender is connected to; NULL: not compared.
-- p_call_lock: the class of the advisory lock on p_id, for a call that commits by itself: a repeat asks for that lock
--   to know whether the call still runs. NULL in the transaction of an application, which has no such repeat and
--   would keep one lock for each send.
-- p_id_time, p_clock_skew_micros: the time in p_id, and how far the clock of a client may be off.
-- p_origin: 1 an application, 7 a durable function, 8 an attempt. p_sent_by_run_id: the run that sends (7 and 8).
--   p_sent_by_step_seq: its step (7).
-- p_claim_worker_id, p_claim_generation, p_claim_attempt: the claim of the attempt of p_sent_by_run_id that makes the
--   call (8). The function holds it up to the end of the transaction, as its last step. NULL: no claim.
-- p_latest_time: the latest time that every client reads.
--
-- Raises 22H03 and 22H04 as perennial_hold_claim_of_attempt does: the transaction must roll back.
CREATE FUNCTION perennial_send_one_task_run(
    p_id uuid,
    p_request_digest uuid,
    p_trace_id uuid,
    p_sent_at timestamptz,
    p_due_at timestamptz,
    p_due_after_micros bigint,
    p_deadline timestamptz,
    p_deadline_after_micros bigint,
    p_deadline_scope smallint,
    p_priority smallint,
    p_max_attempts smallint,
    p_retention_class_id smallint,
    p_has_id_ranges boolean,
    p_input bytea,
    p_trace_carrier text,
    p_stored_bytes bigint,
    p_registry_digest uuid,
    p_task_name_id integer,
    p_options_id integer,
    p_route_id integer,
    p_route_has_priority boolean,
    p_installation_id uuid,
    p_call_lock integer,
    p_id_time timestamptz,
    p_clock_skew_micros bigint,
    p_origin smallint,
    p_sent_by_run_id uuid,
    p_sent_by_step_seq integer,
    p_claim_worker_id integer,
    p_claim_generation bigint,
    p_claim_attempt smallint,
    p_doorbell_payload text,
    p_latest_time timestamptz
) RETURNS TABLE (
    sent_run_id uuid,
    sent_due_at timestamptz,
    sent_deadline timestamptz,
    sent_route_id integer,
    sent_transaction_id bigint
)
LANGUAGE plpgsql
SET search_path = perennial, pg_temp
AS $perennial$
BEGIN
    WITH held AS MATERIALIZED (
        SELECT CASE WHEN current_setting('transaction_isolation') <> 'read committed' THEN NULL
            WHEN p_call_lock IS NULL OR pg_try_advisory_xact_lock(p_call_lock, hashtext(p_id::text))
            THEN perennial_clock_timestamp() END AS at
    ), checked AS MATERIALIZED (
        SELECT d.due_at, d.deadline
        FROM (SELECT perennial_now() AS db_now, perennial_clock_timestamp() AS called_at) c
        CROSS JOIN LATERAL (
            SELECT coalesce(p_due_at, greatest(c.called_at, c.db_now) + p_due_after_micros::float8 * interval '1 microsecond') AS due_at,
                coalesce(p_deadline, greatest(c.called_at, c.db_now) + p_deadline_after_micros::float8 * interval '1 microsecond') AS deadline
        ) d
        CROSS JOIN held
        JOIN perennial_cluster_settings s ON s.registry_digest = p_registry_digest
        WHERE (s.stored_value_limit_kind = 2 OR p_stored_bytes <= s.stored_value_limit)
            AND (d.deadline IS NULL OR d.deadline > d.due_at)
            AND greatest(d.due_at, d.deadline) <= p_latest_time
            AND held.at IS NOT NULL
            AND (p_id_time IS NULL
                OR (held.at - p_id_time <= p_clock_skew_micros::float8 * interval '1 microsecond'
                    AND p_id_time - c.called_at <= p_clock_skew_micros::float8 * interval '1 microsecond'))
            AND CASE WHEN current_setting('transaction_isolation') <> 'read committed' THEN false
                WHEN p_installation_id IS NOT NULL AND NOT EXISTS (
                    SELECT 1 FROM perennial_installation i WHERE i.installation_id = p_installation_id) THEN false
                WHEN NOT p_route_has_priority AND NOT EXISTS (
                    SELECT 1 FROM perennial_route_priorities pair
                    WHERE pair.route_id = p_route_id AND pair.priority = p_priority) THEN false
                WHEN p_has_id_ranges IS NULL AND NOT EXISTS (
                    SELECT 1 FROM perennial_retention_classes k
                    WHERE k.retention_class_id = p_retention_class_id AND k.family = 1 AND k.kind = 1) THEN false
                ELSE true END
    ), go AS MATERIALIZED (
        -- The admission of the id range takes a lock up to the end of the transaction. The step before is materialized,
        -- so no plan takes the lock for a send that another check stops.
        SELECT c.due_at, c.deadline
        FROM checked c
        WHERE CASE WHEN p_has_id_ranges IS NOT FALSE THEN perennial_id_range_admit_one((
                    SELECT p.range_id
                    FROM (SELECT g.* FROM perennial_partition_ranges g
                          WHERE g.retention_class_id = p_retention_class_id AND g.lower_id <= p_id
                          ORDER BY g.lower_id DESC LIMIT 1) p
                    WHERE p.upper_id > p_id))
                ELSE true END
    ), run AS (
        INSERT INTO perennial_task_runs (
            id, workflow_run_id, sent_by_workflow_run_id, limit_key_digest, request_digest, key_digest,
            rerun_of_task_run_id, rerun_root_task_run_id, fire_command_id, trace_id, sent_at, due_at, deadline,
            task_name_id, route_id, options_id, step_seq, sent_by_step_seq, run_limit_id, schedule_name_id,
            skipped_before, rerun_epoch, priority, max_attempts, retention_class_id, origin, hook_index, fired_by,
            deadline_scope, answer_due_at, answer_limit_kind, answer_limit_wait_seq, answer_limit_arrives_at,
            invocation, input, trace_carrier, key_text)
        SELECT p_id, NULL, p_sent_by_run_id, NULL, p_request_digest, NULL,
            NULL, NULL, NULL, p_trace_id, p_sent_at, go.due_at, go.deadline,
            p_task_name_id, p_route_id, p_options_id, NULL, p_sent_by_step_seq, NULL, NULL,
            NULL, NULL, p_priority, p_max_attempts, p_retention_class_id, p_origin, NULL, NULL,
            p_deadline_scope, go.due_at, 1::smallint, NULL, NULL,
            1::smallint, p_input, p_trace_carrier, NULL
        FROM go
        RETURNING perennial_task_runs.id, perennial_task_runs.due_at, perennial_task_runs.deadline,
            perennial_task_runs.task_name_id, perennial_task_runs.route_id, perennial_task_runs.sent_at
    ), feed AS (
        INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events)
        SELECT pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'::regclass), 1::smallint,
            perennial_feed_event(1::smallint, run.id, p_sent_by_run_id, p_origin, 1::smallint, run.task_name_id::bigint,
                run.sent_at, CASE p_origin WHEN 7 THEN int4send(p_sent_by_step_seq) END, NULL::text)
        FROM run
    ), entry AS (
        INSERT INTO perennial_attempt_queue (
            task_run_id, workflow_run_id, limit_key_digest, due_at, arrives_at, lease_until, claimed_at, parked_at,
            claim_generation, limit_wait_seq, begun_at, stop_requested_at, deadline, route_id, worker_id, task_name_id,
            run_limit_id, step_seq, priority, state, attempt, claims, origin, suspect_count, failed_begins, stop_cause,
            retention_class_id, queue_stripe, cluster_stripe, sent_alone)
        SELECT run.id, NULL, NULL, run.due_at, NULL, NULL, NULL, NULL,
            NULL, NULL, NULL, NULL, run.deadline, run.route_id, NULL, run.task_name_id,
            NULL, NULL, p_priority, 1::smallint, 1::smallint, 0::smallint, p_origin, 0::smallint, 0::smallint, NULL,
            p_retention_class_id, NULL, NULL, NULL
        FROM run
    )
    SELECT run.id, run.due_at, run.deadline, run.route_id, pg_current_xact_id()::text::bigint
    INTO sent_run_id, sent_due_at, sent_deadline, sent_route_id, sent_transaction_id
    FROM run;
    IF NOT FOUND THEN
        RETURN;
    END IF;
    PERFORM perennial_owe_notice('perennial_route_' || sent_route_id, p_doorbell_payload);
    IF p_claim_attempt IS NOT NULL THEN
        PERFORM perennial_hold_claim_of_attempt(
            p_sent_by_run_id, p_claim_worker_id, p_claim_generation, p_claim_attempt, false);
    END IF;
    RETURN NEXT;
END;
$perennial$;
