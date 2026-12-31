-- test suite,: the path statements in form
-- (the attempt queue and the wake-up queue, no xact_id where removed it and a feed group row with
-- every insert of a feed fact, the schedule state by schedule_name_id with its firing state, the
-- hook target version, the codes). paths_v56_part.sql:
-- copy: the end-wait functions use the change waiter tables, the
-- change-waiter pass deletes a notice by a statement that states no waiter row is left, the
-- reply read answers ReplyNotComing, the answer read of a call follows the clock is perennial_now
-- . Run after, v56_setup.sql and paths_v56_lib.sql.
-- The statements of the path cases. Run after,
-- v55_setup.sql and paths_v55_lib.sql. Each function is the statement of a section of,
-- run as one transaction by its caller. Used by amendments_v55.sql and the
-- demonstrations. Limits of the cases: 5 'grow-test' (max_open 1, whole limit, task 5), 6 'arrival-test'
-- (max_open 1, whole limit, task 6), 7 'per-creator' (max_open 2, the creating run, task 7).
\set ON_ERROR_STOP on

INSERT INTO perennial_run_limits (run_limit_id, max_open, place_reuse_after, name, when_full, initial_max_open) VALUES (5, 1, NULL, 'grow-test', 1, 1), (6, 1, NULL, 'arrival-test', 1, 1) ON CONFLICT DO NOTHING;
INSERT INTO perennial_run_limits (run_limit_id, max_open, place_reuse_after, name, when_full, key_field, scope, initial_max_open) VALUES (7, 2, NULL, 'per-creator', 1, NULL, 3, 1) ON CONFLICT DO NOTHING;
INSERT INTO perennial_task_names (task_name_id, options_id, registered_by, run_limit_id, queue_id, kind, execution_mode,
    run_limit_scope, name, retention_class_id)
VALUES (5, 1, 1, 5, 1, 1, 1, 1, 'bench.grow', 1), (6, 1, 1, 6, 1, 1, 1, 1, 'bench.arrive', 1),
       (7, 1, 1, 7, 1, 1, 1, 3, 'bench.per_creator', 1) ON CONFLICT DO NOTHING;

------------------------------------------------------------------------------------------------------------------------
-- and the arrival with the grow rule; the place move with the shrink rule; the arrival pass; set_max_open
------------------------------------------------------------------------------------------------------------------------

-- The grow rule under the key lock: while the key has waiters and fewer places than max_open, the
-- oldest waiter takes a new place and its entry goes from state 6 to waiting, due now. The caller holds the key lock and
-- the key row. Returns the number of waiters that took a new place.
CREATE FUNCTION a55_grow_key(p_limit int, p_key uuid) RETURNS int LANGUAGE plpgsql AS $f$
DECLARE l perennial_run_limits%ROWTYPE; k perennial_run_limit_keys%ROWTYPE; w record; v_n int := 0;
BEGIN
    SELECT * INTO l FROM perennial_run_limits WHERE run_limit_id = p_limit;
    LOOP
        SELECT * INTO k FROM perennial_run_limit_keys WHERE run_limit_id = p_limit AND key_digest = p_key;
        EXIT WHEN NOT FOUND OR k.waiters = 0 OR k.places >= l.max_open;
        SELECT * INTO w FROM perennial_run_limit_waiters WHERE run_limit_id = p_limit AND key_digest = p_key
        ORDER BY arrival_seq LIMIT 1;
        INSERT INTO perennial_run_limit_places (key_digest, holder_id, taken_from, reuse_from, run_limit_id, place,
            holder_kind) VALUES (p_key, w.subject_id, perennial_now(), NULL, p_limit,
                                 (SELECT max(place) + 1 FROM perennial_run_limit_places
                                  WHERE run_limit_id = p_limit AND key_digest = p_key), w.subject_kind);
        DELETE FROM perennial_run_limit_waiters WHERE subject_id = w.subject_id;
        UPDATE perennial_run_limit_keys SET places = places + 1, holders = holders + 1, waiters = waiters - 1,
            idle_from = NULL WHERE run_limit_id = p_limit AND key_digest = p_key;
        -- the waiter's entry is in the table of its subject kind
        UPDATE perennial_attempt_queue SET state = 1, parked_at = NULL, limit_wait_seq = NULL, due_at = perennial_now()
        WHERE w.subject_kind = 1 AND task_run_id = w.subject_id AND state = 6;
        UPDATE perennial_wake_up_queue SET state = 1, parked_at = NULL, limit_wait_seq = NULL, due_at = perennial_now(),
            deadline = NULL
        WHERE w.subject_kind = 2 AND workflow_run_id = w.subject_id AND state = 6;
        v_n := v_n + 1;
    END LOOP;
    RETURN v_n;
END $f$;

-- The shrink rule for free places under the key lock: while the key has more places than max_open, a free place
-- is deleted (a place with a holder is deleted only at its holder's end). Returns the places deleted.
CREATE FUNCTION a55_shrink_free(p_limit int, p_key uuid) RETURNS int LANGUAGE plpgsql AS $f$
DECLARE l perennial_run_limits%ROWTYPE; k perennial_run_limit_keys%ROWTYPE; v_place int; v_n int := 0;
BEGIN
    SELECT * INTO l FROM perennial_run_limits WHERE run_limit_id = p_limit;
    LOOP
        SELECT * INTO k FROM perennial_run_limit_keys WHERE run_limit_id = p_limit AND key_digest = p_key;
        EXIT WHEN NOT FOUND OR k.places <= l.max_open;
        SELECT place INTO v_place FROM perennial_run_limit_places
        WHERE run_limit_id = p_limit AND key_digest = p_key AND holder_id IS NULL ORDER BY reuse_from LIMIT 1;
        EXIT WHEN NOT FOUND;
        DELETE FROM perennial_run_limit_places WHERE run_limit_id = p_limit AND key_digest = p_key AND place = v_place;
        UPDATE perennial_run_limit_keys SET places = places - 1 WHERE run_limit_id = p_limit AND key_digest = p_key;
        v_n := v_n + 1;
    END LOOP;
    RETURN v_n;
END $f$;

-- The arrival rule of one run at its key, under the key lock that the caller holds (2.18; the grow rule first,
-- then the rule: a place only when the wait line is empty, max_open is read in this statement under the key
-- lock). Returns 'holds <place>' or 'waits <arrival number>'.
CREATE FUNCTION a55_arrive_locked(p_limit int, p_key uuid, p_subject uuid, p_kind smallint, p_class smallint)
RETURNS text LANGUAGE plpgsql AS $f$
DECLARE k perennial_run_limit_keys%ROWTYPE; l perennial_run_limits%ROWTYPE; v_place int; v_from timestamptz; v_seq bigint;
BEGIN
    SELECT * INTO l FROM perennial_run_limits WHERE run_limit_id = p_limit;
    SELECT * INTO k FROM perennial_run_limit_keys WHERE run_limit_id = p_limit AND key_digest = p_key FOR UPDATE;
    IF NOT FOUND THEN
        INSERT INTO perennial_run_limit_keys (key_digest, idle_from, run_limit_id, places, holders, waiters)
        VALUES (p_key, NULL, p_limit, 1, 1, 0);
        INSERT INTO perennial_run_limit_places (key_digest, holder_id, taken_from, reuse_from, run_limit_id, place,
            holder_kind) VALUES (p_key, p_subject, perennial_now(), NULL, p_limit, 1, p_kind);
        RETURN 'holds 1';
    END IF;
    PERFORM a55_shrink_free(p_limit, p_key);
    PERFORM a55_grow_key(p_limit, p_key);
    SELECT * INTO k FROM perennial_run_limit_keys WHERE run_limit_id = p_limit AND key_digest = p_key;
    IF k.waiters = 0 THEN
        SELECT place, reuse_from INTO v_place, v_from FROM perennial_run_limit_places
        WHERE run_limit_id = p_limit AND key_digest = p_key AND holder_id IS NULL ORDER BY reuse_from LIMIT 1 FOR UPDATE;
        IF FOUND AND k.places <= l.max_open THEN
            UPDATE perennial_run_limit_places SET holder_id = p_subject, holder_kind = p_kind,
                taken_from = greatest(perennial_now(), v_from), reuse_from = NULL
            WHERE run_limit_id = p_limit AND key_digest = p_key AND place = v_place;
            UPDATE perennial_run_limit_keys SET holders = holders + 1, idle_from = NULL
            WHERE run_limit_id = p_limit AND key_digest = p_key;
            RETURN 'holds ' || v_place;
        ELSIF k.places < l.max_open THEN
            INSERT INTO perennial_run_limit_places (key_digest, holder_id, taken_from, reuse_from, run_limit_id, place,
                holder_kind) VALUES (p_key, p_subject, perennial_now(), NULL, p_limit,
                                     (SELECT max(place) + 1 FROM perennial_run_limit_places
                                      WHERE run_limit_id = p_limit AND key_digest = p_key), p_kind);
            UPDATE perennial_run_limit_keys SET places = places + 1, holders = holders + 1, idle_from = NULL
            WHERE run_limit_id = p_limit AND key_digest = p_key;
            RETURN 'holds ' || (k.places + 1);
        END IF;
    END IF;
    v_seq := nextval('perennial_run_limit_arrival_seq');
    INSERT INTO perennial_run_limit_waiters (subject_id, key_digest, arrival_seq, run_limit_id, subject_kind,
        retention_class_id) VALUES (p_subject, p_key, v_seq, p_limit, p_kind, p_class);
    UPDATE perennial_run_limit_keys SET waiters = waiters + 1 WHERE run_limit_id = p_limit AND key_digest = p_key;
    RETURN 'waits ' || v_seq;
END $f$;

-- A task run of a limited task and its attempt entry with no arrival yet (state 7, arrives at p_due): the form of a
-- delayed limited send and of a limited send in a caller's transaction. No lock.
CREATE FUNCTION a55_send_arriving(p_id uuid, p_task int, p_limit int, p_key uuid, p_due timestamptz) RETURNS void
LANGUAGE sql AS $f$
WITH feed_w AS (INSERT INTO perennial_task_runs (id, workflow_run_id, sent_by_workflow_run_id, limit_key_digest, request_digest, key_digest, rerun_of_task_run_id, rerun_root_task_run_id, trace_id, sent_at, due_at, deadline, deadline_scope, task_name_id, route_id, options_id, step_seq, sent_by_step_seq, run_limit_id, schedule_name_id, priority, max_attempts, retention_class_id, origin, hook_index, invocation, input, trace_carrier, key_text, fire_command_id, skipped_before, fired_by) VALUES (p_id, NULL, NULL, p_key, md5(p_id::text)::uuid, NULL, NULL, NULL, NULL, perennial_now(), p_due, NULL, NULL, p_task, 1, 1, NULL, NULL, p_limit, NULL, 50, 3, 1, 1, NULL, 1, '\x00', NULL, NULL, NULL, NULL, NULL) RETURNING id AS feed_subject, sent_at AS feed_at)
INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) SELECT pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'), count(*)::smallint, string_agg(perennial_feed_event(1::smallint, feed_subject, NULL, NULL, NULL, NULL, feed_at, NULL, NULL), ''::bytea) FROM feed_w HAVING count(*) > 0;
INSERT INTO perennial_attempt_queue (task_run_id, workflow_run_id, limit_key_digest, due_at, arrives_at, lease_until, claimed_at, parked_at, claim_generation, begun_at, stop_requested_at, deadline, limit_wait_seq, route_id, worker_id, task_name_id, run_limit_id, priority, state, attempt, claims, origin, suspect_count, stop_cause, retention_class_id, queue_stripe, cluster_stripe) VALUES (p_id, NULL, p_key, p_due, p_due, NULL, NULL, perennial_now(), NULL, NULL, NULL, NULL, NULL, 1, NULL, p_task, p_limit, 50, 7, 1, 0, 1, 0, NULL, 1, NULL, NULL);
$f$;

-- The arrival of one state-7 entry under its key lock (the caller holds it): the arrival rule, then the entry moves to
-- waiting (a place, due at its take time) or to state 6 (the wait line), arrives_at cleared.
CREATE FUNCTION a55_arrive_entry_locked(p_id uuid, p_limit int, p_key uuid) RETURNS text LANGUAGE plpgsql AS $f$
DECLARE v text; v_seq bigint; v_from timestamptz;
BEGIN
    v := a55_arrive_locked(p_limit, p_key, p_id, 1::smallint, 1::smallint);
    SELECT arrival_seq INTO v_seq FROM perennial_run_limit_waiters WHERE subject_id = p_id;
    SELECT taken_from INTO v_from FROM perennial_run_limit_places WHERE holder_id = p_id;
    UPDATE perennial_attempt_queue SET state = CASE WHEN v_seq IS NULL THEN 1 ELSE 6 END,
        parked_at = CASE WHEN v_seq IS NULL THEN NULL ELSE parked_at END, arrives_at = NULL, limit_wait_seq = v_seq,
        due_at = CASE WHEN v_seq IS NULL THEN greatest(due_at, coalesce(v_from, perennial_now())) ELSE due_at END
    WHERE task_run_id = p_id AND state = 7;
    RETURN v;
END $f$;

-- The arrival pass: the due state-7 attempts, oldest first, at most p_batch (the arrival_due index, a
-- range with both ends); every limit key lock of the batch in ascending second key, before the first in-flight row;
-- then each entry in due order. Returns the arrivals as text, in due order.
CREATE FUNCTION a55_arrival_pass(p_batch int, p_hold double precision DEFAULT 0) RETURNS text LANGUAGE plpgsql AS $f$
DECLARE r record; v text := ''; v_lock int;
BEGIN
    FOR v_lock IN SELECT DISTINCT perennial_run_limit_lock_key(run_limit_id, limit_key_digest) AS lk
                  FROM (SELECT run_limit_id, limit_key_digest FROM perennial_attempt_queue
                        WHERE arrives_at IS NOT NULL AND arrives_at >= '-infinity' AND arrives_at <= perennial_now()
                        ORDER BY arrives_at, task_run_id LIMIT p_batch) s ORDER BY lk LOOP
        PERFORM pg_advisory_xact_lock(1213354828, v_lock);
    END LOOP;
    IF p_hold > 0 THEN PERFORM pg_sleep(p_hold); END IF;
    FOR r IN SELECT task_run_id AS subject_id, run_limit_id, limit_key_digest FROM perennial_attempt_queue
             WHERE arrives_at IS NOT NULL AND arrives_at >= '-infinity' AND arrives_at <= perennial_now()
             ORDER BY arrives_at, task_run_id LIMIT p_batch FOR UPDATE LOOP
        v := v || CASE WHEN v = '' THEN '' ELSE '; ' END || right(r.subject_id::text, 4) || ' '
             || a55_arrive_entry_locked(r.subject_id, r.run_limit_id, r.limit_key_digest);
    END LOOP;
    RETURN v;
END $f$;

-- A direct arrival (a limited send with no delay, outside a caller's transaction): the key lock; first the due
-- state-7 entries of the same key, in due order (the arrival_by_key index), so the arrivals of one key are in due order;
-- then its own arrival; then its task run and entry. Returns its own arrival, and the earlier arrivals it made.
CREATE FUNCTION a55_direct_send(p_id uuid, p_task int, p_limit int, p_key uuid, p_hold double precision DEFAULT 0)
RETURNS text LANGUAGE plpgsql AS $f$
DECLARE r record; v_before text := ''; v text; v_seq bigint; v_from timestamptz;
BEGIN
    PERFORM pg_advisory_xact_lock(1213354828, perennial_run_limit_lock_key(p_limit, p_key));
    IF p_hold > 0 THEN PERFORM pg_sleep(p_hold); END IF;
    FOR r IN SELECT task_run_id AS subject_id FROM perennial_attempt_queue
             WHERE run_limit_id = p_limit AND limit_key_digest = p_key AND arrives_at IS NOT NULL
               AND arrives_at >= '-infinity' AND arrives_at <= perennial_now()
             ORDER BY arrives_at, task_run_id FOR UPDATE LOOP
        v_before := v_before || right(r.subject_id::text, 4) || ' ' || a55_arrive_entry_locked(r.subject_id, p_limit, p_key)
                    || '; ';
    END LOOP;
    v := a55_arrive_locked(p_limit, p_key, p_id, 1::smallint, 1::smallint);
    SELECT arrival_seq INTO v_seq FROM perennial_run_limit_waiters WHERE subject_id = p_id;
    SELECT taken_from INTO v_from FROM perennial_run_limit_places WHERE holder_id = p_id;
    WITH feed_w AS (INSERT INTO perennial_task_runs (id, workflow_run_id, sent_by_workflow_run_id, limit_key_digest, request_digest, key_digest, rerun_of_task_run_id, rerun_root_task_run_id, trace_id, sent_at, due_at, deadline, deadline_scope, task_name_id, route_id, options_id, step_seq, sent_by_step_seq, run_limit_id, schedule_name_id, priority, max_attempts, retention_class_id, origin, hook_index, invocation, input, trace_carrier, key_text, fire_command_id, skipped_before, fired_by) VALUES (p_id, NULL, NULL, p_key, md5(p_id::text)::uuid, NULL, NULL, NULL, NULL, perennial_now(), perennial_now(), NULL, NULL, p_task, 1, 1, NULL, NULL, p_limit, NULL, 50, 3, 1, 1, NULL, 1, '\x00', NULL, NULL, NULL, NULL, NULL) RETURNING id AS feed_subject, sent_at AS feed_at)
INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) SELECT pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'), count(*)::smallint, string_agg(perennial_feed_event(1::smallint, feed_subject, NULL, NULL, NULL, NULL, feed_at, NULL, NULL), ''::bytea) FROM feed_w HAVING count(*) > 0;
    INSERT INTO perennial_attempt_queue (task_run_id, workflow_run_id, limit_key_digest, due_at, arrives_at, lease_until, claimed_at, parked_at, claim_generation, begun_at, stop_requested_at, deadline, limit_wait_seq, route_id, worker_id, task_name_id, run_limit_id, priority, state, attempt, claims, origin, suspect_count, stop_cause, retention_class_id, queue_stripe, cluster_stripe) VALUES (p_id, NULL, p_key, coalesce(v_from, perennial_now()), NULL, NULL, NULL, CASE WHEN v_seq IS NOT NULL THEN perennial_now() END,
            NULL, NULL, NULL, NULL, v_seq, 1, NULL, p_task, p_limit, 50, CASE WHEN v_seq IS NOT NULL THEN 6 ELSE 1 END,
            1, 0, 1, 0, NULL, 1, NULL, NULL);
    RETURN v_before || 'own: ' || v;
END $f$;

-- The place move at a holder's end: the key lock; the holder's place; when the key has more places
-- than max_open (a cut), the place is deleted and no waiter takes it (the shrink rule); else the oldest waiter takes it
-- , or it is free; then the grow rule (a raise that the grow pass has not reached yet). Returns what happened.
CREATE FUNCTION a55_limit_end(p_limit int, p_key uuid, p_holder uuid, p_hold double precision DEFAULT 0)
RETURNS text LANGUAGE plpgsql AS $f$
DECLARE l perennial_run_limits%ROWTYPE; k perennial_run_limit_keys%ROWTYPE; v_place int; w record; v text; v_grown int;
BEGIN
    PERFORM pg_advisory_xact_lock(1213354828, perennial_run_limit_lock_key(p_limit, p_key));
    IF p_hold > 0 THEN PERFORM pg_sleep(p_hold); END IF;
    SELECT * INTO l FROM perennial_run_limits WHERE run_limit_id = p_limit;
    SELECT * INTO k FROM perennial_run_limit_keys WHERE run_limit_id = p_limit AND key_digest = p_key FOR UPDATE;
    SELECT place INTO v_place FROM perennial_run_limit_places WHERE holder_id = p_holder FOR UPDATE;
    IF NOT FOUND THEN RETURN 'no place held'; END IF;
    IF k.places > l.max_open THEN
        DELETE FROM perennial_run_limit_places WHERE run_limit_id = p_limit AND key_digest = p_key AND place = v_place;
        UPDATE perennial_run_limit_keys SET places = places - 1, holders = holders - 1,
            idle_from = CASE WHEN holders - 1 = 0 AND waiters = 0 THEN perennial_now() END
        WHERE run_limit_id = p_limit AND key_digest = p_key;
        v := 'place ' || v_place || ' deleted (places above max_open)';
    ELSE
        SELECT * INTO w FROM perennial_run_limit_waiters WHERE run_limit_id = p_limit AND key_digest = p_key
        ORDER BY arrival_seq LIMIT 1 FOR UPDATE;
        IF FOUND THEN
            UPDATE perennial_run_limit_places SET holder_id = w.subject_id, holder_kind = w.subject_kind, taken_from = perennial_now()
            WHERE run_limit_id = p_limit AND key_digest = p_key AND place = v_place;
            DELETE FROM perennial_run_limit_waiters WHERE subject_id = w.subject_id;
            UPDATE perennial_run_limit_keys SET waiters = waiters - 1 WHERE run_limit_id = p_limit AND key_digest = p_key;
            -- the waiter's entry is in the table of its subject kind
            UPDATE perennial_attempt_queue SET state = 1, parked_at = NULL, limit_wait_seq = NULL, due_at = perennial_now()
            WHERE w.subject_kind = 1 AND task_run_id = w.subject_id AND state = 6;
            UPDATE perennial_wake_up_queue SET state = 1, parked_at = NULL, limit_wait_seq = NULL, due_at = perennial_now(),
                deadline = NULL
            WHERE w.subject_kind = 2 AND workflow_run_id = w.subject_id AND state = 6;
            v := 'place ' || v_place || ' moved to waiter ' || w.arrival_seq;
        ELSE
            UPDATE perennial_run_limit_places SET holder_id = NULL, holder_kind = NULL, taken_from = NULL, reuse_from = perennial_now()
            WHERE run_limit_id = p_limit AND key_digest = p_key AND place = v_place;
            UPDATE perennial_run_limit_keys SET holders = holders - 1,
                idle_from = CASE WHEN holders - 1 = 0 AND waiters = 0 THEN perennial_now() END
            WHERE run_limit_id = p_limit AND key_digest = p_key;
            v := 'place ' || v_place || ' free';
        END IF;
    END IF;
    PERFORM a55_shrink_free(p_limit, p_key);
    v_grown := a55_grow_key(p_limit, p_key);
    RETURN v || CASE WHEN v_grown > 0 THEN '; grew ' || v_grown ELSE '' END;
END $f$;

-- set_max_open: the limit registry row and, for a raise, the growth row (the grow pass walks
-- the keys with waiters); the command row. An arrival reads max_open under its key lock with no lock of this row.
CREATE FUNCTION a55_set_max_open(p_limit int, p_n int, p_command uuid) RETURNS text LANGUAGE plpgsql AS $f$
DECLARE v_old int;
BEGIN
    SELECT max_open INTO v_old FROM perennial_run_limits WHERE run_limit_id = p_limit FOR UPDATE;
    IF NOT FOUND THEN RETURN 'refused: RUN_LIMIT_NOT_REGISTERED'; END IF;
    IF v_old = p_n THEN RETURN 'AlreadyInTargetState'; END IF;
    UPDATE perennial_run_limits SET max_open = p_n WHERE run_limit_id = p_limit;
    IF p_n > v_old THEN
        INSERT INTO perennial_run_limit_growths (run_limit_id, command_id, grown_below) VALUES (p_limit, p_command, NULL)
        ON CONFLICT (run_limit_id) DO UPDATE SET command_id = excluded.command_id, grown_below = NULL;
    END IF;
    INSERT INTO perennial_operator_commands (command_id, subject_id, applied_at, subject_number, kind, answer,
        answer_detail, operator_reason) VALUES (p_command, NULL, perennial_now(), p_limit, 19, 1, NULL, 'operator reason');
    RETURN format('MaxOpenChanged %s -> %s', v_old, p_n);
END $f$;

-- The grow pass: the next keys with waiters above the cursor, in digest order (the waiters' primary key, one
-- probe per key), at most p_batch; their key locks in ascending second key; the grow rule for each; the cursor moves;
-- with no key left, the growth row is deleted. Returns the keys grown and whether the row is gone.
CREATE FUNCTION a55_grow_pass(p_limit int, p_batch int) RETURNS text LANGUAGE plpgsql AS $f$
DECLARE g perennial_run_limit_growths%ROWTYPE; v_keys uuid[] := '{}'; v_key uuid; v_lock int; v_n int := 0; v_cur uuid;
BEGIN
    SELECT * INTO g FROM perennial_run_limit_growths WHERE run_limit_id = p_limit FOR UPDATE;
    IF NOT FOUND THEN RETURN 'no growth'; END IF;
    v_cur := coalesce(g.grown_below, '00000000-0000-0000-0000-000000000000');
    FOR i IN 1..p_batch LOOP
        SELECT key_digest INTO v_key FROM perennial_run_limit_waiters
        WHERE run_limit_id = p_limit AND key_digest > v_cur ORDER BY key_digest LIMIT 1;
        EXIT WHEN NOT FOUND;
        v_keys := v_keys || v_key; v_cur := v_key;
    END LOOP;
    FOR v_lock IN SELECT DISTINCT perennial_run_limit_lock_key(p_limit, x) AS lk FROM unnest(v_keys) x ORDER BY lk LOOP
        PERFORM pg_advisory_xact_lock(1213354828, v_lock);
    END LOOP;
    FOREACH v_key IN ARRAY v_keys LOOP
        PERFORM 1 FROM perennial_run_limit_keys WHERE run_limit_id = p_limit AND key_digest = v_key FOR UPDATE;
        v_n := v_n + a55_grow_key(p_limit, v_key);
    END LOOP;
    IF cardinality(v_keys) < p_batch THEN
        DELETE FROM perennial_run_limit_growths WHERE run_limit_id = p_limit;
        RETURN format('grew %s waiters over %s keys; growth row deleted', v_n, cardinality(v_keys));
    END IF;
    UPDATE perennial_run_limit_growths SET grown_below = v_cur WHERE run_limit_id = p_limit;
    RETURN format('grew %s waiters over %s keys; cursor moved', v_n, cardinality(v_keys));
END $f$;

-- A limited send that arrives at once: the arrival under the key lock, then the task run and entry.
CREATE FUNCTION a55_send_now(p_id uuid, p_task int, p_limit int, p_key uuid) RETURNS text LANGUAGE plpgsql AS $f$
BEGIN
    RETURN a55_direct_send(p_id, p_task, p_limit, p_key);
END $f$;

------------------------------------------------------------------------------------------------------------------------
-- the deadline pass of an attempt in state 6 and in state 1; the ending cause of a waiting workflow run
------------------------------------------------------------------------------------------------------------------------

-- The deadline pass of one attempt: the key lock of a limited entry; the entry deleted; the end with
-- DEADLINE_PASSED_WAITING_FOR_LIMIT_PLACE when it waited in the wait line (state 6, its waiter row deleted), else
-- DEADLINE_PASSED_BEFORE_ATTEMPT (states 1, 4 and 7: it was not claimed in time). Returns the code written.
CREATE FUNCTION a55_deadline_end(p_id uuid) RETURNS text LANGUAGE plpgsql AS $f$
DECLARE e record; v_code text;
BEGIN
    SELECT task_run_id, state, run_limit_id, limit_key_digest, task_name_id, origin, retention_class_id, route_id INTO e
    FROM perennial_attempt_queue WHERE task_run_id = p_id;
    IF e.run_limit_id IS NOT NULL THEN
        PERFORM pg_advisory_xact_lock(1213354828, perennial_run_limit_lock_key(e.run_limit_id, e.limit_key_digest));
    END IF;
    SELECT task_run_id, state INTO e.task_run_id, e.state FROM perennial_attempt_queue WHERE task_run_id = p_id
    FOR UPDATE;
    v_code := CASE WHEN e.state = 6 THEN 'DEADLINE_PASSED_WAITING_FOR_LIMIT_PLACE'
                   WHEN EXISTS (SELECT 1 FROM perennial_queue_pauses qp JOIN perennial_claim_routes r ON r.queue_id = qp.queue_id
                                WHERE r.route_id = e.route_id) THEN 'DEADLINE_PASSED_WHILE_QUEUE_PAUSED'
                   ELSE 'DEADLINE_PASSED_BEFORE_ATTEMPT' END;
    IF e.state = 6 THEN
        DELETE FROM perennial_run_limit_waiters WHERE subject_id = p_id;
        UPDATE perennial_run_limit_keys SET waiters = waiters - 1
        WHERE run_limit_id = e.run_limit_id AND key_digest = e.limit_key_digest;
    END IF;
    DELETE FROM perennial_attempt_queue WHERE task_run_id = p_id;
    WITH feed_w AS (INSERT INTO perennial_task_run_ends (task_run_id, xact_id, ended_at, claimed_at, began_at, claim_generation, worker_id,
        error_code_id, exit_value, task_name_id, final_attempt, claims, ended_how, exit_kind, outcome, ended_by,
        retention_class_id, origin, error_message, result, error_data)
    VALUES (p_id, pg_current_xact_id()::text::bigint, perennial_now(), NULL, NULL, NULL, NULL,
            (SELECT error_code_id FROM perennial_error_codes WHERE code = v_code), NULL, e.task_name_id, NULL, NULL, NULL,
            NULL, 4, 5, e.retention_class_id, e.origin, NULL, NULL, NULL) RETURNING task_run_id AS feed_subject, ended_at AS feed_at)
INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) SELECT pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'), count(*)::smallint, string_agg(perennial_feed_event(2::smallint, feed_subject, NULL, NULL, NULL, NULL, feed_at, NULL, NULL), ''::bytea) FROM feed_w HAVING count(*) > 0;
    INSERT INTO perennial_run_change_notices (target_id, noticed_at, value_name_id, target_kind, fact_kind)
    SELECT DISTINCT w.target_id, perennial_now(), 0, 1, 1 FROM perennial_run_change_waiters w WHERE w.target_id = p_id AND w.fact_kind = 1
    ON CONFLICT DO NOTHING;
    RETURN v_code;
END $f$;

-- The ending cause of a waiting workflow run at its begin: a limited run that has not ended and holds
-- no place was taken out of the wait line by a timer; the cause is 21 (run deadline) or 22 (end window); a run that
-- holds a place gets the plain cause 13 or 19 (R14 of the design: it did hold one). One probe of the holder index.
CREATE FUNCTION a55_ending_cause(p_run uuid, p_limit int, p_timer text) RETURNS int LANGUAGE sql AS $f$
SELECT CASE WHEN p_limit IS NOT NULL AND NOT EXISTS (SELECT 1 FROM perennial_run_limit_places WHERE holder_id = p_run)
            THEN CASE p_timer WHEN 'deadline' THEN 21 ELSE 22 END
            ELSE CASE p_timer WHEN 'deadline' THEN 13 ELSE 19 END END
$f$;

------------------------------------------------------------------------------------------------------------------------
-- end waits: the registration in a frontier, the notice at the end, the end-waiter pass, the waiter's E1
------------------------------------------------------------------------------------------------------------------------

-- The registration of one end-wait member: for a workflow run target, lock S(target) in the
-- frontier's ascending order of workflow run locks; for a task run target, the target's attempt entry FOR SHARE after
-- the advisory locks. Under that lock it reads the target: an ended target answers at once; an open target gets one
-- waiter row (ON CONFLICT updates the step). A task run with no entry and no end (an inline or a database step) is a
-- recorded refusal. Returns 'answered: <end>', 'registered' or the refusal.
CREATE FUNCTION a55_end_wait_register(p_waiter uuid, p_step int, p_target uuid, p_kind smallint,
                                      p_hold double precision DEFAULT 0) RETURNS text LANGUAGE plpgsql AS $f$
-- the registration of a ChangeOf.end member, fact 1, under the target's lock: S(target) for a workflow
-- run; for a task run, first its invocation by the id (2 or 3: the recorded refusal WAIT_TARGET_RUNS_INSIDE_A_WAKE_UP,
-- ended or not), then its attempt entry FOR SHARE. An ended target answers at once; an open one gets one waiter row
-- (ON CONFLICT updates the step).
DECLARE v_outcome int; v_found boolean; v_invocation smallint;
BEGIN
    IF p_kind = 2 THEN
        PERFORM pg_advisory_xact_lock_shared(1213354823, perennial_workflow_run_lock_key(p_target));
        IF p_hold > 0 THEN PERFORM pg_sleep(p_hold); END IF;
        SELECT CASE state WHEN 7 THEN 1 WHEN 8 THEN 2 WHEN 9 THEN 3 WHEN 10 THEN 4 END INTO v_outcome
        FROM perennial_workflow_runs WHERE id = p_target AND retention_class_id = 3;
        IF NOT FOUND THEN RETURN 'refused: RUN_NOT_FOUND'; END IF;
    ELSE
        SELECT invocation INTO v_invocation FROM perennial_task_runs WHERE id = p_target AND retention_class_id = 1;
        IF FOUND AND v_invocation IN (2, 3) THEN RETURN 'refused: WAIT_TARGET_RUNS_INSIDE_A_WAKE_UP'; END IF;
        PERFORM 1 FROM perennial_attempt_queue WHERE task_run_id = p_target FOR SHARE;
        v_found := FOUND;
        IF p_hold > 0 THEN PERFORM pg_sleep(p_hold); END IF;
        IF NOT v_found THEN
            SELECT outcome INTO v_outcome FROM perennial_task_run_ends WHERE task_run_id = p_target AND retention_class_id = 1;
            IF NOT FOUND THEN
                RETURN CASE WHEN v_invocation IS NULL THEN 'refused: RUN_NOT_FOUND'
                            ELSE 'refused: WAIT_TARGET_RUNS_INSIDE_A_WAKE_UP' END;
            END IF;
        END IF;
    END IF;
    IF v_outcome IS NOT NULL THEN RETURN 'answered: outcome ' || v_outcome; END IF;
    INSERT INTO perennial_run_change_waiters (target_id, waiter_run_id, waiter_step_seq, value_name_id, seen_publish_count,
        waiter_retention_class_id, target_kind, fact_kind)
    VALUES (p_target, p_waiter, p_step, 0, NULL, 3, p_kind, 1)
    ON CONFLICT (target_id, fact_kind, value_name_id, waiter_run_id) DO UPDATE SET waiter_step_seq = excluded.waiter_step_seq;
    RETURN 'registered';
END $f$;

-- The end of a queued task run in an end batch: statement 1 deletes the entry (it waits for an entry lock
-- of a registration FOR SHARE) and writes the end; statement 2, in a new snapshot, writes the notice when a waiter row
-- exists (it sees every waiter row that committed while statement 1 waited). p_one_statement: the rejected form, the
-- notice probe in the same statement as the delete (its snapshot is older than a waiter that committed during the
-- wait). Returns 'notice' or 'no notice'.
CREATE FUNCTION a55_end_task_run(p_id uuid, p_one_statement boolean DEFAULT false) RETURNS text LANGUAGE plpgsql AS $f$
-- statement 1 deletes the entry and writes the end; statement 2, in a new snapshot, writes the change notice
-- of fact 1 when a waiter row exists (ON CONFLICT DO NOTHING). p_one_statement: the rejected form of.
DECLARE v_n int;
BEGIN
    IF p_one_statement THEN
        WITH d AS (DELETE FROM perennial_attempt_queue e WHERE e.task_run_id = p_id
                   RETURNING e.task_run_id, e.task_name_id, e.origin),
        en AS (INSERT INTO perennial_task_run_ends (task_run_id, xact_id, ended_at, claimed_at, began_at, claim_generation,
                   worker_id, error_code_id, exit_value, task_name_id, final_attempt, claims, ended_how, exit_kind,
                   outcome, ended_by, retention_class_id, origin, error_message, result, error_data)
               SELECT d.task_run_id, pg_current_xact_id()::text::bigint, perennial_now(), NULL, NULL, NULL, NULL, 1, NULL,
                      d.task_name_id, NULL, NULL, NULL, NULL, 3, 3, 1, d.origin, NULL, NULL, NULL FROM d RETURNING 1, task_run_id AS feed_subject, ended_at AS feed_at),
en_feed AS (INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) SELECT pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'), count(*)::smallint, string_agg(perennial_feed_event(2::smallint, feed_subject, NULL, NULL, NULL, NULL, feed_at, NULL, NULL), ''::bytea) FROM en HAVING count(*) > 0),
        n AS (INSERT INTO perennial_run_change_notices (target_id, noticed_at, value_name_id, target_kind, fact_kind)
              SELECT DISTINCT w.target_id, perennial_now(), 0, 1, 1 FROM perennial_run_change_waiters w, d
              WHERE w.target_id = d.task_run_id AND w.fact_kind = 1
              ON CONFLICT DO NOTHING RETURNING 1)
        SELECT count(*) INTO v_n FROM n;
    ELSE
        WITH d AS (DELETE FROM perennial_attempt_queue e WHERE e.task_run_id = p_id
                   RETURNING e.task_run_id, e.task_name_id, e.origin),
feed_w AS (INSERT INTO perennial_task_run_ends (task_run_id, xact_id, ended_at, claimed_at, began_at, claim_generation,
            worker_id, error_code_id, exit_value, task_name_id, final_attempt, claims, ended_how, exit_kind, outcome,
            ended_by, retention_class_id, origin, error_message, result, error_data)
        SELECT d.task_run_id, pg_current_xact_id()::text::bigint, perennial_now(), NULL, NULL, NULL, NULL, 1, NULL,
               d.task_name_id, NULL, NULL, NULL, NULL, 3, 3, 1, d.origin, NULL, NULL, NULL FROM d RETURNING task_run_id AS feed_subject, ended_at AS feed_at)
INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) SELECT pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'), count(*)::smallint, string_agg(perennial_feed_event(2::smallint, feed_subject, NULL, NULL, NULL, NULL, feed_at, NULL, NULL), ''::bytea) FROM feed_w HAVING count(*) > 0;
        INSERT INTO perennial_run_change_notices (target_id, noticed_at, value_name_id, target_kind, fact_kind)
        SELECT DISTINCT w.target_id, perennial_now(), 0, 1, 1 FROM perennial_run_change_waiters w
        WHERE w.target_id = p_id AND w.fact_kind = 1
        ON CONFLICT DO NOTHING;
        GET DIAGNOSTICS v_n = ROW_COUNT;
    END IF;
    RETURN CASE WHEN v_n > 0 THEN 'notice' ELSE 'no notice' END;
END $f$;

-- E1 of a workflow run target: X(target), the end, then the notice when a waiter row exists; and E1 of a
-- waiter run deletes its own waiter rows. Returns 'notice' or 'no notice'.
CREATE FUNCTION a55_e1(p_run uuid, p_hold double precision DEFAULT 0) RETURNS text LANGUAGE plpgsql AS $f$
-- X(target), the end, then one change notice per fact that has a
-- waiter row; E1 of a waiter run deletes its own waiter rows. Returns 'notice' or 'no notice'.
DECLARE v_n int;
BEGIN
    PERFORM pg_advisory_xact_lock(1213354823, perennial_workflow_run_lock_key(p_run));
    IF p_hold > 0 THEN PERFORM pg_sleep(p_hold); END IF;
    UPDATE perennial_workflow_runs SET state = 7, ended_at = perennial_now(),
        ended_xact_id = pg_current_xact_id()::text::bigint, open_steps = 0, pending_version_id = NULL
    WHERE id = p_run AND retention_class_id = 3 AND ended_at IS NULL;
    DELETE FROM perennial_run_change_waiters WHERE waiter_run_id = p_run;
    INSERT INTO perennial_run_change_notices (target_id, noticed_at, value_name_id, target_kind, fact_kind)
    SELECT DISTINCT w.target_id, perennial_now(), w.value_name_id, 2, w.fact_kind FROM perennial_run_change_waiters w
    WHERE w.target_id = p_run
    ON CONFLICT DO NOTHING;
    GET DIAGNOSTICS v_n = ROW_COUNT;
    RETURN CASE WHEN v_n > 0 THEN 'notice' ELSE 'no notice' END;
END $f$;

-- The end-waiter pass: the oldest notices (at most p_notices); for each, at most p_waiters waiter rows; S(R) of
-- each waiter run in ascending second key; the waiter rows deleted by key; for each deleted row one inbox item of kind
-- 5 and the wake of R (an entry insert that a live entry absorbs); a notice whose target has no waiter row left is
-- deleted. A waiter run that ended gets nothing written (its E1 deleted its rows). Returns 'items N, notices deleted M'.
CREATE FUNCTION a55_end_waiter_pass(p_notices int, p_waiters int, p_hold double precision DEFAULT 0) RETURNS text
LANGUAGE plpgsql AS $f$
-- the oldest change notices (at most p_notices, CHANGE_NOTICE_BATCH);
-- for each, at most p_waiters waiter rows of its fact (CHANGE_WAITER_BATCH); S(R) of each waiter run in ascending
-- second key; the waiter rows deleted by key; for each deleted row one inbox item of kind 5 with its fact and the wake
-- of R; the notice is deleted by a statement that states that no waiter row of its fact is left (that statement's
-- snapshot sees every waiter that committed before a change that found the notice). Returns
-- 'items N, notices deleted M'.
DECLARE nt record; w record; v_items int := 0; v_deleted int := 0; v_lock int; v_n int;
BEGIN
    FOR nt IN SELECT target_id, fact_kind, value_name_id FROM perennial_run_change_notices
              WHERE noticed_at >= '-infinity' AND noticed_at <= perennial_now()
              ORDER BY noticed_at, target_id LIMIT p_notices LOOP
        FOR v_lock IN SELECT DISTINCT perennial_workflow_run_lock_key(waiter_run_id) AS lk FROM (
                          SELECT waiter_run_id FROM perennial_run_change_waiters
                          WHERE target_id = nt.target_id AND fact_kind = nt.fact_kind AND value_name_id = nt.value_name_id
                          ORDER BY waiter_run_id LIMIT p_waiters) s ORDER BY lk LOOP
            PERFORM pg_advisory_xact_lock_shared(1213354823, v_lock);
        END LOOP;
        IF p_hold > 0 THEN PERFORM pg_sleep(p_hold); END IF;
        FOR w IN DELETE FROM perennial_run_change_waiters
                 WHERE (target_id, fact_kind, value_name_id, waiter_run_id) IN (
                     SELECT target_id, fact_kind, value_name_id, waiter_run_id FROM perennial_run_change_waiters
                     WHERE target_id = nt.target_id AND fact_kind = nt.fact_kind AND value_name_id = nt.value_name_id
                     ORDER BY waiter_run_id LIMIT p_waiters)
                 RETURNING waiter_run_id LOOP
            IF EXISTS (SELECT 1 FROM perennial_workflow_runs WHERE id = w.waiter_run_id AND retention_class_id = 3
                       AND ended_at IS NULL) THEN
                INSERT INTO perennial_workflow_run_inbox (workflow_run_id, seq, other_run_id, signal_seq, step_seq, kind, outcome_kind, command, ending_task_policy, fact_kind)
                VALUES (w.waiter_run_id, nextval('perennial_workflow_run_inbox_seq'), nt.target_id, NULL, NULL, 5, NULL, NULL, NULL, nt.fact_kind);
                v_items := v_items + 1;
            END IF;
        END LOOP;
        DELETE FROM perennial_run_change_notices n
        WHERE n.target_id = nt.target_id AND n.fact_kind = nt.fact_kind AND n.value_name_id = nt.value_name_id
          AND NOT EXISTS (SELECT 1 FROM perennial_run_change_waiters x WHERE x.target_id = nt.target_id
                          AND x.fact_kind = nt.fact_kind AND x.value_name_id = nt.value_name_id);
        GET DIAGNOSTICS v_n = ROW_COUNT;
        v_deleted := v_deleted + v_n;
    END LOOP;
    RETURN format('items %s, notices deleted %s', v_items, v_deleted);
END $f$;

------------------------------------------------------------------------------------------------------------------------
-- the reply to a received signal; the caller's wait read
------------------------------------------------------------------------------------------------------------------------

-- The reply frontier: the reply row (ON CONFLICT DO NOTHING RETURNING) and the completed reply step (kind 10); a second
-- reply finds the row and writes nothing (SIGNAL_ALREADY_REPLIED); for a signal that a durable function sent, S(requester) in
-- ascending order and the requester's inbox item of kind 6 (nothing for a requester that ended). Returns the answer.
CREATE FUNCTION a55_reply(p_run uuid, p_dedup uuid, p_step int) RETURNS text LANGUAGE plpgsql AS $f$
DECLARE s record; v_n int;
BEGIN
    SELECT signal_seq, sent_by_workflow_run_id INTO s FROM perennial_workflow_run_signals
    WHERE workflow_run_id = p_run AND dedup_digest = p_dedup AND retention_class_id = 3;
    IF s.sent_by_workflow_run_id IS NOT NULL THEN
        PERFORM pg_advisory_xact_lock_shared(1213354823, perennial_workflow_run_lock_key(s.sent_by_workflow_run_id));
    END IF;
    INSERT INTO perennial_workflow_run_signal_replies (workflow_run_id, dedup_digest, signal_seq, replied_at, step_seq,
        retention_class_id) VALUES (p_run, p_dedup, s.signal_seq, perennial_now(), p_step, 3)
    ON CONFLICT DO NOTHING;
    GET DIAGNOSTICS v_n = ROW_COUNT;
    IF v_n = 0 THEN RETURN 'refused, nothing written: SIGNAL_ALREADY_REPLIED'; END IF;
    INSERT INTO perennial_workflow_run_steps (workflow_run_id, task_run_id, child_workflow_run_id, input_digest, target_workflow_run_id, due_at, started_at, ended_at, inline_attempt_claimed_at, inline_attempt_began_at, inline_attempt_claim_generation, step_seq, ended_rank, input_rank_bound, segment, remaining_members, remaining_dependencies, succeeded_dependencies, failed_dependencies, kind, state, retention_class_id, static_input, signal_name_ids, wait_member_step_seqs, hook_target_ids, change_target_ids, change_fact_kinds, change_value_name_ids, signal_match_key_digests, span_id, wake_up_span_id, envelope)
    VALUES (p_run, NULL, NULL, md5('reply' || p_step)::uuid, NULL, NULL, perennial_now(), perennial_now(), NULL, NULL, NULL, p_step, p_step, NULL, 1, NULL, NULL, NULL, NULL, 10, 4, 3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, perennial_mint_span_id(), perennial_mint_span_id(), '\x03');  -- the reply step is kind 10
    IF s.sent_by_workflow_run_id IS NOT NULL AND EXISTS (SELECT 1 FROM perennial_workflow_runs
            WHERE id = s.sent_by_workflow_run_id AND retention_class_id = 3 AND ended_at IS NULL) THEN
        INSERT INTO perennial_workflow_run_inbox (workflow_run_id, seq, other_run_id, signal_seq, step_seq, kind, outcome_kind, command, ending_task_policy, fact_kind)
        VALUES (s.sent_by_workflow_run_id, nextval('perennial_workflow_run_inbox_seq'), p_run, s.signal_seq, NULL, 6, NULL, NULL, NULL, NULL);
    END IF;
    RETURN 'SignalReplied';
END $f$;

-- The caller's wait read (wait_for_reply, one snapshot): the reply row by its primary key, else the run's end, else
-- not replied yet. A repeat of the read gives the same answer (L3).
CREATE FUNCTION a55_wait_for_reply(p_run uuid, p_dedup uuid) RETURNS text LANGUAGE sql AS $f$
-- one snapshot: the reply row by its primary key; else, when the receiving run ended, ReplyNotComing with
-- the fact (SignalNotConsumed or ConsumedWithNoReply, by consumed_by_step_seq) and the receiver's end; else not replied
-- yet. A repeat of the read gives the same answer (L3).
SELECT coalesce(
    (SELECT 'SignalReplied step ' || step_seq FROM perennial_workflow_run_signal_replies
     WHERE workflow_run_id = p_run AND dedup_digest = p_dedup AND retention_class_id = 3),
    (SELECT 'ReplyNotComing ' || CASE WHEN s.consumed_by_step_seq IS NULL THEN 'SignalNotConsumed'
                                      ELSE 'ConsumedWithNoReply' END || ' (receiver ended in state ' || r.state || ')'
     FROM perennial_workflow_runs r LEFT JOIN perennial_workflow_run_signals s
          ON s.workflow_run_id = r.id AND s.retention_class_id = 3 AND s.dedup_digest = p_dedup
     WHERE r.id = p_run AND r.retention_class_id = 3 AND r.ended_at IS NOT NULL),
    'NotRepliedWithinBound')
$f$;

------------------------------------------------------------------------------------------------------------------------
-- stored schedule definitions; a refused fire writes its event
------------------------------------------------------------------------------------------------------------------------

-- create: the schedule name (no path deletes it), the state row (the first row), the definition
-- (owner 2) and the command row. A name that holds a definition refuses SCHEDULE_NAME_TAKEN.
CREATE FUNCTION a55_schedule_create(p_name text, p_name_id int, p_command uuid, p_task int) RETURNS text
LANGUAGE plpgsql AS $f$
BEGIN
    INSERT INTO perennial_schedule_names (schedule_name_id, name) VALUES (p_name_id, p_name) ON CONFLICT DO NOTHING;
    INSERT INTO perennial_schedule_state (schedule_name_id, next_fire_at, last_fire_at, resumed_at, last_fire_subject_id, fire_count, skipped_since_fire, config_hash, updated_at, firing_state, paused_at, pause_command_id, fire_deferred) VALUES ((SELECT n.schedule_name_id FROM perennial_schedule_names n WHERE n.name = p_name), perennial_now() + interval '1 hour', NULL, NULL, NULL, 0, 0, decode(repeat('00', 32), 'hex'), perennial_now(), 1, NULL, NULL, false)
    ON CONFLICT DO NOTHING;
    PERFORM 1 FROM perennial_schedule_state WHERE schedule_name_id = p_name_id FOR UPDATE;
    IF EXISTS (SELECT 1 FROM perennial_schedule_definitions WHERE schedule_name_id = p_name_id) THEN
        RETURN 'refused: SCHEDULE_NAME_TAKEN';
    END IF;
    INSERT INTO perennial_schedule_definitions (schedule_name_id, command_id, request_digest, created_at, deadline_after, task_name_id, workflow_id, catch_up, priority, retention_class_id, owner, target_kind, input, pattern, time_zone)
    VALUES (p_name_id, p_command, md5('\x00')::uuid, perennial_now(), interval '10 minutes', p_task, NULL, 1, 50, 1, 2, 1, '\x00', '0 * * * *', 'UTC');
    INSERT INTO perennial_operator_commands (command_id, subject_id, applied_at, subject_number, kind, answer,
        answer_detail, operator_reason) VALUES (p_command, NULL, perennial_now(), p_name_id, 20, 1, NULL, 'operator reason');
    RETURN 'ScheduleCreated';
END $f$;

-- remove (kind 21): the state row first (a fire that holds it completes first); a code schedule refuses
-- SCHEDULE_OWNED_BY_CODE; the definition row deleted; the command row.
CREATE FUNCTION a55_schedule_remove(p_name text, p_name_id int, p_command uuid, p_hold double precision DEFAULT 0)
RETURNS text LANGUAGE plpgsql AS $f$
DECLARE v_owner int;
BEGIN
    PERFORM 1 FROM perennial_schedule_state WHERE schedule_name_id = p_name_id FOR UPDATE;
    IF p_hold > 0 THEN PERFORM pg_sleep(p_hold); END IF;
    SELECT owner INTO v_owner FROM perennial_schedule_definitions WHERE schedule_name_id = p_name_id;
    IF NOT FOUND THEN RETURN 'AlreadyInTargetState'; END IF;
    IF v_owner = 1 THEN RETURN 'refused: SCHEDULE_OWNED_BY_CODE'; END IF;
    DELETE FROM perennial_schedule_definitions WHERE schedule_name_id = p_name_id;
    INSERT INTO perennial_operator_commands (command_id, subject_id, applied_at, subject_number, kind, answer,
        answer_detail, operator_reason) VALUES (p_command, NULL, perennial_now(), p_name_id, 8, 1, NULL, 'operator reason');
    -- operator command kind 8, a schedule remove
    RETURN 'ScheduleRemoved';
END $f$;

-- The registration of a code schedule: the registry order lock; the definition row with owner 1; a name
-- that data holds refuses SCHEDULE_NAME_OWNED_BY_DATA (the registration rolls back). Returns the answer.
CREATE FUNCTION a55_register_schedule(p_name text, p_name_id int, p_pattern text, p_hold double precision DEFAULT 0)
RETURNS text LANGUAGE plpgsql AS $f$
DECLARE v_owner int;
BEGIN
    PERFORM pg_advisory_xact_lock(1213354829, 0);
    INSERT INTO perennial_schedule_names (schedule_name_id, name) VALUES (p_name_id, p_name) ON CONFLICT DO NOTHING;
    INSERT INTO perennial_schedule_state (schedule_name_id, next_fire_at, last_fire_at, resumed_at, last_fire_subject_id, fire_count, skipped_since_fire, config_hash, updated_at, firing_state, paused_at, pause_command_id, fire_deferred) VALUES ((SELECT n.schedule_name_id FROM perennial_schedule_names n WHERE n.name = p_name), perennial_now() + interval '1 hour', NULL, NULL, NULL, 0, 0, decode(repeat('00', 32), 'hex'), perennial_now(), 1, NULL, NULL, false)
    ON CONFLICT DO NOTHING;
    PERFORM 1 FROM perennial_schedule_state WHERE schedule_name_id = p_name_id FOR UPDATE;
    IF p_hold > 0 THEN PERFORM pg_sleep(p_hold); END IF;
    SELECT owner INTO v_owner FROM perennial_schedule_definitions WHERE schedule_name_id = p_name_id;
    IF FOUND AND v_owner = 2 THEN
        RAISE EXCEPTION 'SCHEDULE_NAME_OWNED_BY_DATA' USING ERRCODE = 'P0001';
    END IF;
    INSERT INTO perennial_schedule_definitions (schedule_name_id, command_id, request_digest, created_at, deadline_after, task_name_id, workflow_id, catch_up, priority, retention_class_id, owner, target_kind, input, pattern, time_zone, schedule_set)
    VALUES (p_name_id, NULL, md5('\x00')::uuid, perennial_now(), NULL, 1, NULL, 1, NULL, 1, 1, 1, '\x00', p_pattern, 'UTC', 'set')
    ON CONFLICT (schedule_name_id) DO UPDATE SET pattern = excluded.pattern;
    RETURN 'registered';
END $f$;

-- The fixed fire id of a schedule and a fire time: the 48-bit time of the fire time, version 7, the rest from a
-- digest of the schedule name and the fire time, so a fire time is one run and its id falls in the range of its time.
CREATE FUNCTION a55_fire_id(p_name text, p_fire_time timestamptz) RETURNS uuid LANGUAGE sql IMMUTABLE AS $f$
SELECT (substr(t, 1, 8) || '-' || substr(t, 9, 4) || '-7' || substr(h, 1, 3) || '-8' || substr(h, 4, 3) || '-'
        || substr(h, 7, 12))::uuid
FROM (SELECT lpad(to_hex(floor(extract(epoch FROM p_fire_time) * 1000)::bigint), 12, '0') AS t,
             md5('fire|' || p_name || '|' || p_fire_time) AS h) s
$f$;

-- A fire of one data schedule fire time: the state row first; the definition read in a statement after the
-- lock; no definition: no fire (removed); a target that is not registered: the refused-fire event (
-- cause 2) with the skipped count; else the run (origin 2, fired_by 1, skipped_before) with the fire options of the
-- definition (priority, the deadline after the fire time, the class). Returns the outcome.
CREATE FUNCTION a55_fire_data(p_name text, p_name_id int, p_fire_time timestamptz, p_hold double precision DEFAULT 0)
RETURNS text LANGUAGE plpgsql AS $f$
DECLARE st perennial_schedule_state%ROWTYPE; d perennial_schedule_definitions%ROWTYPE; v_id uuid;
BEGIN
    SELECT * INTO st FROM perennial_schedule_state WHERE schedule_name_id = p_name_id FOR UPDATE;
    IF p_hold > 0 THEN PERFORM pg_sleep(p_hold); END IF;
    SELECT * INTO d FROM perennial_schedule_definitions WHERE schedule_name_id = p_name_id;
    IF NOT FOUND THEN RETURN 'no definition: no fire'; END IF;
    -- no branch for an unregistered target: the definition references its task (the
    -- registry foreign key), so the target is registered; wrote refusal cause 2 here, a cause that retired
    v_id := a55_fire_id(p_name, p_fire_time);
    WITH feed_w AS (INSERT INTO perennial_task_runs (id, workflow_run_id, sent_by_workflow_run_id, limit_key_digest, request_digest, key_digest, rerun_of_task_run_id, rerun_root_task_run_id, trace_id, sent_at, due_at, deadline, deadline_scope, task_name_id, route_id, options_id, step_seq, sent_by_step_seq, run_limit_id, schedule_name_id, priority, max_attempts, retention_class_id, origin, hook_index, invocation, input, trace_carrier, key_text, fire_command_id, skipped_before, fired_by) VALUES (v_id, NULL, NULL, NULL, md5(v_id::text)::uuid, NULL, NULL, NULL, NULL, perennial_now(), perennial_now(), perennial_now() + d.deadline_after, CASE WHEN (perennial_now() + d.deadline_after) IS NULL THEN NULL ELSE 2 END, d.task_name_id, 1, 1, NULL, NULL, NULL, p_name_id, coalesce(d.priority, 50), 3, d.retention_class_id, 2, NULL, 1, d.input, NULL, NULL, NULL, st.skipped_since_fire, 1)
    ON CONFLICT DO NOTHING RETURNING id AS feed_subject, sent_at AS feed_at)
INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) SELECT pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'), count(*)::smallint, string_agg(perennial_feed_event(1::smallint, feed_subject, NULL, NULL, NULL, NULL, feed_at, NULL, NULL), ''::bytea) FROM feed_w HAVING count(*) > 0;
    UPDATE perennial_schedule_state SET skipped_since_fire = 0, last_fire_at = p_fire_time, last_fire_subject_id = v_id,
        fire_count = fire_count + 1, updated_at = perennial_now() WHERE schedule_name_id = p_name_id;
    RETURN 'fired';
END $f$;

------------------------------------------------------------------------------------------------------------------------
-- the matching of a signal to a wait by name and match key; the output read; the call answer read
------------------------------------------------------------------------------------------------------------------------

-- The oldest buffered signal of a name and a match key: a key matches only the same key, no key only no
-- key (no wildcard); the order is (match_key_digest, signal_seq), the index order.
CREATE FUNCTION a55_match(p_run uuid, p_name int, p_key uuid) RETURNS bigint LANGUAGE sql AS $f$
SELECT signal_seq FROM perennial_workflow_run_signals
WHERE retention_class_id = 3 AND workflow_run_id = p_run AND signal_name_id = p_name
  AND (match_key_digest = p_key OR (p_key IS NULL AND match_key_digest IS NULL)) AND consumed_by_step_seq IS NULL
ORDER BY match_key_digest, signal_seq LIMIT 1
$f$;

-- The output read: one statement, one snapshot: the chunks after the position, a range with both ends, and
-- the end facts of the attempt. Returns 'chunks a..b' with the kinds, or 'attempt ended (superseded)', 'task run ended',
-- 'no new chunk'.
CREATE FUNCTION a55_output_read(p_id uuid, p_attempt int, p_after int) RETURNS text LANGUAGE sql AS $f$
WITH r AS (
    SELECT o.seq, o.kind, NULL::smallint AS ended
    FROM (SELECT seq, kind FROM perennial_task_run_output
          WHERE task_run_id = p_id AND retention_class_id = 1 AND attempt = p_attempt AND seq > p_after
            AND seq <= p_after + 100 ORDER BY seq LIMIT 100) o
    UNION ALL
    SELECT NULL, NULL,
           CASE WHEN EXISTS (SELECT 1 FROM perennial_task_run_superseded_attempts s
                             WHERE s.task_run_id = p_id AND s.retention_class_id = 1 AND s.attempt = p_attempt)
                THEN 1::smallint
                WHEN EXISTS (SELECT 1 FROM perennial_task_run_ends e WHERE e.task_run_id = p_id AND e.retention_class_id = 1)
                THEN 2::smallint END)
SELECT CASE WHEN count(seq) > 0 THEN 'chunks ' || min(seq) || '..' || max(seq)
                 || CASE WHEN bool_or(kind = 2) THEN ' (end marker)' ELSE '' END
            WHEN max(ended) = 1 THEN 'attempt ended (superseded)'
            WHEN max(ended) = 2 THEN 'task run ended'
            ELSE 'no new chunk' END
FROM r
$f$;

-- The answer read of a call of a caller's transaction, one statement: the record (a task run of an
-- inline send, a caller command row of a held call), the sweep mark and the state of the range of the call id in its
-- class. A record answers; no record and an id older than the mark: the record was lost to retention; no record and
-- the range open: not committed yet (the caller's transaction may still commit: it holds the id range lock); closed:
-- not committed.
CREATE FUNCTION a55_call_answer(p_call uuid, p_class smallint, p_held boolean) RETURNS text LANGUAGE sql AS $f$
-- the record (a task run of an inline send, a caller command row of a held call); a range in state 3 or 4
-- (detaching, dropped) answers the loss to retention before the range test; the sweep mark applies only to held calls
-- (an inline call's record is its run row, which lives by its retention class); no record and the range open: not
-- committed yet; closed: not committed.
SELECT CASE
    WHEN NOT p_held AND EXISTS (SELECT 1 FROM perennial_task_runs WHERE id = p_call AND retention_class_id = p_class)
        THEN 'CallApplied'
    WHEN p_held AND EXISTS (SELECT 1 FROM perennial_caller_commands WHERE command_id = p_call AND state = 2)
        THEN 'CallApplied (or CallRefusedAtApply)'
    WHEN p_held AND EXISTS (SELECT 1 FROM perennial_caller_commands WHERE command_id = p_call AND state = 1)
        THEN 'CallNotYetApplied'
    WHEN (SELECT state IN (3, 4) FROM perennial_partition_ranges
          WHERE retention_class_id = p_class AND lower_id <= p_call AND upper_id > p_call)
        THEN 'REQUEST_RECORD_LOST_TO_RETENTION'
    WHEN p_held AND (SELECT to_timestamp((('x' || lpad(replace(left(p_call::text, 13), '-', ''), 16, '0'))::bit(64)::bigint) / 1000.0)
          - interval '5 minutes' < deleted_below FROM perennial_sweep_marks WHERE record_kind = 1)
        THEN 'REQUEST_RECORD_LOST_TO_RETENTION'
    WHEN (SELECT state = 1 FROM perennial_partition_ranges
          WHERE retention_class_id = p_class AND lower_id <= p_call AND upper_id > p_call)
        THEN 'CallNotCommittedYet'
    ELSE 'CallNotCommitted' END
$f$;

------------------------------------------------------------------------------------------------------------------------
-- a step start that meets a deployment cause quarantines the run and writes no step
------------------------------------------------------------------------------------------------------------------------

-- The frontier of a recorded send whose task is not registered: no step, no task run; the run
-- quarantined with reason 14 (state 3), the quarantine row and the typed event (kind 2, code 14), under X(R).
CREATE FUNCTION a55_frontier_deploy_quarantine(p_run uuid, p_step int) RETURNS text LANGUAGE plpgsql AS $f$
DECLARE v_seq bigint;
BEGIN
    PERFORM 1 FROM perennial_workflow_runs WHERE id = p_run AND retention_class_id = 3 FOR UPDATE;
    PERFORM pg_advisory_xact_lock(1213354823, perennial_workflow_run_lock_key(p_run));
    IF EXISTS (SELECT 1 FROM perennial_task_names WHERE name = 'not.registered') THEN RETURN 'registered'; END IF;
    v_seq := nextval('perennial_workflow_run_event_seq');
    WITH feed_w AS (INSERT INTO perennial_workflow_run_events (workflow_run_id, seq, at, step_seq, kind, code, retention_class_id, data, operator_reason) VALUES (p_run, v_seq, perennial_now(), p_step, 2, 14, 3,
                                       '\x01', NULL) RETURNING workflow_run_id AS feed_subject, at AS feed_at)
INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) SELECT pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'), count(*)::smallint, string_agg(perennial_feed_event(8::smallint, feed_subject, NULL, NULL, NULL, NULL, feed_at, NULL, NULL), ''::bytea) FROM feed_w HAVING count(*) > 0;
    UPDATE perennial_workflow_runs SET state = 3, quarantine_reason = 14, quarantine_detail = '\x01',
        quarantine_event_seq = v_seq, quarantined_at = perennial_now()
    WHERE id = p_run AND retention_class_id = 3;
    INSERT INTO perennial_workflow_run_quarantines (workflow_run_id, quarantined_at, quarantine_event_seq,
        workflow_version_id, quarantine_reason, retention_class_id)
    VALUES (p_run, perennial_now(), v_seq, 2, 14, 3);
    RETURN 'quarantined: STEP_START_DEPLOYMENT_PROBLEM';
END $f$;
