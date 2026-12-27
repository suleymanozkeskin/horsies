-- The new paths as SQL functions: the statements of the
-- mechanisms of of that the two-session demonstrations and the new cases
-- (amendments_v57.sql) run. Run after and v57_setup.sql. Each function is one transaction when it
-- is called alone (psql autocommit); p_hold keeps the transaction open that many seconds after its writes, before its
-- commit. Every time read is perennial_now or perennial_clock_timestamp. Names start with z57_. A function that shows
-- a rejected form says so in its name or in a parameter (p_old_form). Every writer of a feed fact also writes its
-- group row into perennial_feed_pending in the same transaction (z57_feed1: one event per group here).

-- Registries of the cases: the reserved end request name of the durable workflow only, a user signal of each
-- workflow, a published value name of task 1 and of the durable workflow, two run limits of max_open 1 (1
-- REFUSE, 2 WAIT) with one task name each, a newer version 3 of the durable workflow, a durable workflow 3
-- whose version 4 names the REFUSE limit (one key), and two schedule names.
CREATE FUNCTION z57_registry() RETURNS void LANGUAGE sql AS $$
INSERT INTO perennial_signal_names (signal_name_id, workflow_id, buffer_limit, match_key_rule, name) VALUES
    (1, 2, 1, 1, 'perennial.end_request'), (3, 2, 10, 1, 'go'), (4, 1, 10, 1, 'go')
ON CONFLICT DO NOTHING;
INSERT INTO perennial_value_names (value_name_id, workflow_id, task_name_id, owner_kind, name) VALUES
    (1, NULL, 1, 1, 'progress'), (2, 2, NULL, 2, 'progress') ON CONFLICT DO NOTHING;
INSERT INTO perennial_run_limits (run_limit_id, max_open, place_reuse_after, when_full, name, key_field, scope, initial_max_open) VALUES
    (1, 1, NULL, 2, 'refuse.one', 'tenant', 2, 1), (2, 1, NULL, 1, 'wait.one', 'tenant', 2, 1) ON CONFLICT DO NOTHING;
INSERT INTO perennial_task_names (task_name_id, options_id, registered_by, run_limit_id, queue_id, kind, execution_mode,
    run_limit_scope, name, retention_class_id)
VALUES (4, 1, 1, 1, 1, 1, 1, 2, 'bench.refused', 1), (5, 1, 1, 2, 1, 1, 1, 2, 'bench.waited', 1) ON CONFLICT DO NOTHING;
INSERT INTO perennial_workflow_versions (workflow_version_id, workflow_id, run_limit_id, wake_up_queue_id,
    wake_up_priority, version, execution_mode, run_limit_scope, hook_target_ids,
    run_deadline_kind, registered_at, retention_class_id)
VALUES (3, 2, NULL, 2, 50, 2, 2, NULL, NULL, 2, perennial_now(), 3) ON CONFLICT DO NOTHING;
INSERT INTO perennial_workflows VALUES (3, 2, 'bench.refused_flow') ON CONFLICT DO NOTHING;
INSERT INTO perennial_workflow_versions (workflow_version_id, workflow_id, run_limit_id, wake_up_queue_id,
    wake_up_priority, version, execution_mode, run_limit_scope, hook_target_ids,
    run_deadline_kind, registered_at, retention_class_id)
VALUES (4, 3, 1, 2, 50, 1, 2, 2, NULL, 2, perennial_now(), 3) ON CONFLICT DO NOTHING;
INSERT INTO perennial_claim_routes VALUES (7, 3, 2, 2, 2), (8, 4, 2, 2, 2) ON CONFLICT DO NOTHING;
INSERT INTO perennial_route_priorities VALUES (7, 50), (8, 50) ON CONFLICT DO NOTHING;
INSERT INTO perennial_schedule_names (schedule_name_id, name) VALUES (1, 'nightly'), (2, 'removed.one')
ON CONFLICT DO NOTHING;
$$;

-- One feed group of one event: the writer's own transaction id and next group seq.
CREATE FUNCTION z57_feed1(p_kind smallint, p_subject uuid, p_other uuid, p_code smallint, p_number bigint,
                          p_reason text DEFAULT NULL) RETURNS void LANGUAGE sql AS $$
INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events)
VALUES (pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'), 1,
    perennial_feed_event(p_kind, p_subject, p_other, p_code, NULL, p_number, perennial_now(), NULL, p_reason));
$$;

-- A workflow run of class 3 of a version (form 2: a durable function, segment 1; form 1: a built graph), with a
-- waiting wake-up entry on route p_route.
CREATE FUNCTION z57_run(p_id uuid, p_form smallint DEFAULT 2, p_version int DEFAULT 2, p_route int DEFAULT 4,
                        p_gen bigint DEFAULT 1) RETURNS void LANGUAGE sql AS $$
INSERT INTO perennial_workflow_runs (id, root_workflow_run_id, request_digest, started_at, due_at, wake_up_generation,
    workflow_version_id, shape_id, open_steps, failed_steps, next_ended_rank, segment, segment_first_seq, state, form,
    depth, wake_up_state, wake_up_crash_count, wake_up_suspect_count, wake_up_placement, build_stage, origin,
    retention_class_id, input, state_change_seq, run_trace_id, run_span_id)
VALUES (p_id, p_id, md5(p_id::text)::uuid, perennial_now() - interval '1 minute', perennial_now() - interval '1 minute',
    p_gen, p_version, CASE WHEN p_form = 1 THEN 1 END, 0, 0, 1, CASE WHEN p_form = 2 THEN 1 END,
    CASE WHEN p_form = 2 THEN 0 END, 1, p_form, 0, 1, 0, 0, 1, CASE WHEN p_form = 1 THEN 1 END, 1, 3, '\x00', 1, perennial_mint_trace_id(), perennial_mint_span_id());
INSERT INTO perennial_wake_up_queue (workflow_run_id, due_at, route_id, priority, state, retention_class_id)
VALUES (p_id, perennial_now(), p_route, 50, 1, 3);
SELECT z57_feed1(4::smallint, p_id, NULL, 1::smallint, p_version::bigint);
$$;

-- A plain task run of task 1 (origin 1) with its attempt entry: state 1 waiting, or state 3 begun by worker 1 with
-- claim generation p_gen (a live attempt that may publish).
CREATE FUNCTION z57_task(p_id uuid, p_begun boolean DEFAULT false, p_gen bigint DEFAULT 1) RETURNS void
LANGUAGE sql AS $$
INSERT INTO perennial_task_runs (id, request_digest, sent_at, due_at, task_name_id, route_id, options_id, priority,
    max_attempts, retention_class_id, origin, invocation, input)
VALUES (p_id, md5(p_id::text)::uuid, perennial_now(), perennial_now(), 1, 1, 1, 50, 3, 1, 1, 1, '\x00');
INSERT INTO perennial_attempt_queue (task_run_id, due_at, lease_until, claimed_at, claim_generation, begun_at, route_id,
    worker_id, task_name_id, priority, state, attempt, claims, origin, suspect_count, retention_class_id)
VALUES (p_id, perennial_now() - interval '1 second',
    CASE WHEN p_begun THEN perennial_now() + interval '60 seconds' END,
    CASE WHEN p_begun THEN perennial_now() - interval '1 second' END, CASE WHEN p_begun THEN p_gen END,
    CASE WHEN p_begun THEN perennial_now() END, 1, CASE WHEN p_begun THEN 1 END, 1, 50,
    CASE WHEN p_begun THEN 3 ELSE 1 END, 1, CASE WHEN p_begun THEN 1 ELSE 0 END, 1, 0, 1);
SELECT z57_feed1(1::smallint, p_id, NULL, 1::smallint, 1);
$$;

------------------------------------------------------------------------------------------------------------------------
-- the run limit declares WAIT (1) or REFUSE (2)
------------------------------------------------------------------------------------------------------------------------

-- The arrival rule (2.18) under the limit key lock, read in the deciding statement: a free place whose reuse time
-- passed, while the wait line is empty and fewer than max_open places have holders; else a new place while fewer than
-- max_open places exist and the line is empty; else, for WAIT, a place that is free from a later reuse time (the run
-- takes it and may run from that time: taken_from = that time), and else the next arrival number and a waiter row;
-- for REFUSE,
-- 'refused: RUN_LIMIT_FULL' and no write. Returns 'holds <place>', 'holds <place> from its reuse time',
-- 'waits <arrival>' or the refusal.
CREATE FUNCTION z57_arrive(p_limit int, p_key uuid, p_subject uuid, p_kind smallint, p_class smallint)
RETURNS text LANGUAGE plpgsql AS $f$
DECLARE k perennial_run_limit_keys%ROWTYPE; l perennial_run_limits%ROWTYPE; v_place int; v_seq bigint;
        v_from timestamptz;
BEGIN
    PERFORM pg_advisory_xact_lock(1213354828, perennial_run_limit_lock_key(p_limit, p_key));
    SELECT * INTO l FROM perennial_run_limits WHERE run_limit_id = p_limit;
    SELECT * INTO k FROM perennial_run_limit_keys WHERE run_limit_id = p_limit AND key_digest = p_key FOR UPDATE;
    IF NOT FOUND THEN
        INSERT INTO perennial_run_limit_keys (key_digest, idle_from, run_limit_id, places, holders, waiters)
        VALUES (p_key, NULL, p_limit, 1, 1, 0);
        INSERT INTO perennial_run_limit_places (key_digest, holder_id, taken_from, reuse_from, run_limit_id, place,
            holder_kind) VALUES (p_key, p_subject, perennial_now(), NULL, p_limit, 1, p_kind);
        RETURN 'holds 1';
    END IF;
    IF k.waiters = 0 AND k.holders < l.max_open THEN
        SELECT place INTO v_place FROM perennial_run_limit_places
        WHERE run_limit_id = p_limit AND key_digest = p_key AND holder_id IS NULL AND reuse_from <= perennial_now()
        ORDER BY reuse_from LIMIT 1 FOR UPDATE;
        IF FOUND THEN
            UPDATE perennial_run_limit_places SET holder_id = p_subject, holder_kind = p_kind, taken_from = perennial_now(),
                reuse_from = NULL
            WHERE run_limit_id = p_limit AND key_digest = p_key AND place = v_place;
            UPDATE perennial_run_limit_keys SET holders = holders + 1, idle_from = NULL
            WHERE run_limit_id = p_limit AND key_digest = p_key;
            RETURN 'holds ' || v_place;
        ELSIF k.places < l.max_open THEN
            INSERT INTO perennial_run_limit_places (key_digest, holder_id, taken_from, reuse_from, run_limit_id, place,
                holder_kind) VALUES (p_key, p_subject, perennial_now(), NULL, p_limit, k.places + 1, p_kind);
            UPDATE perennial_run_limit_keys SET places = places + 1, holders = holders + 1, idle_from = NULL
            WHERE run_limit_id = p_limit AND key_digest = p_key;
            RETURN 'holds ' || (k.places + 1);
        ELSIF l.when_full = 1 THEN
            SELECT place, reuse_from INTO v_place, v_from FROM perennial_run_limit_places
            WHERE run_limit_id = p_limit AND key_digest = p_key AND holder_id IS NULL
            ORDER BY reuse_from LIMIT 1 FOR UPDATE;
            IF FOUND THEN
                UPDATE perennial_run_limit_places SET holder_id = p_subject, holder_kind = p_kind, taken_from = v_from,
                    reuse_from = NULL
                WHERE run_limit_id = p_limit AND key_digest = p_key AND place = v_place;
                UPDATE perennial_run_limit_keys SET holders = holders + 1, idle_from = NULL
                WHERE run_limit_id = p_limit AND key_digest = p_key;
                RETURN 'holds ' || v_place || ' from its reuse time';
            END IF;
        END IF;
    END IF;
    IF l.when_full = 2 THEN
        RETURN 'refused: RUN_LIMIT_FULL';
    END IF;
    v_seq := nextval('perennial_run_limit_arrival_seq');
    INSERT INTO perennial_run_limit_waiters (subject_id, key_digest, arrival_seq, run_limit_id, subject_kind,
        retention_class_id) VALUES (p_subject, p_key, v_seq, p_limit, p_kind, p_class);
    UPDATE perennial_run_limit_keys SET waiters = waiters + 1 WHERE run_limit_id = p_limit AND key_digest = p_key;
    RETURN 'waits ' || v_seq;
END $f$;

-- The task run of a limited send and its attempt entry: state 1, state 6 (waits) or state 7 (arrives when due).
CREATE FUNCTION z57_limited_rows(p_id uuid, p_task int, p_limit int, p_key uuid, p_state smallint, p_due timestamptz)
RETURNS void LANGUAGE sql AS $f$
INSERT INTO perennial_task_runs (id, limit_key_digest, request_digest, sent_at, due_at, task_name_id, route_id,
    options_id, run_limit_id, priority, max_attempts, retention_class_id, origin, invocation, input)
VALUES (p_id, p_key, md5(p_id::text)::uuid, perennial_now(), p_due, p_task, 1, 1, p_limit, 50, 3, 1, 1, 1, '\x00');
INSERT INTO perennial_attempt_queue (task_run_id, limit_key_digest, due_at, arrives_at, parked_at, limit_wait_seq,
    route_id, task_name_id, run_limit_id, priority, state, attempt, claims, origin, suspect_count, retention_class_id)
VALUES (p_id, p_key, p_due, CASE WHEN p_state = 7 THEN p_due END,
    CASE WHEN p_state IN (6, 7) THEN perennial_now() END,
    CASE WHEN p_state = 6 THEN (SELECT arrival_seq FROM perennial_run_limit_waiters WHERE subject_id = p_id) END,
    1, p_task, p_limit, 50, p_state, 1, 0, 1, 0, 1);
SELECT z57_feed1(1::smallint, p_id, NULL, 1::smallint, p_task::bigint);
$f$;

-- A send of a limited task (2.1.1, 2.18): the task name's limit and when_full read in the deciding statement; a delay
-- makes the run arrive when due (state 7, no place, no waiter), for WAIT and REFUSE alike (it decides at its arrival:
-- z57_arrive_entry); else the arrival under the key lock; a refusal (RUN_LIMIT_FULL) writes nothing. A run that takes
-- a place is due at the place's take time (later than now for a WAIT place that is free from a later reuse time).
CREATE FUNCTION z57_limited_send(p_id uuid, p_task int, p_key uuid, p_delay interval DEFAULT NULL,
                                 p_hold float DEFAULT 0) RETURNS text LANGUAGE plpgsql AS $f$
DECLARE v_limit int; v_full smallint; v text;
BEGIN
    SELECT t.run_limit_id, l.when_full INTO v_limit, v_full FROM perennial_task_names t
    JOIN perennial_run_limits l ON l.run_limit_id = t.run_limit_id WHERE t.task_name_id = p_task;
    IF p_delay IS NOT NULL THEN
        PERFORM z57_limited_rows(p_id, p_task, v_limit, p_key, 7::smallint, perennial_now() + p_delay);
        PERFORM pg_sleep(p_hold);
        RETURN 'arrives when due';
    END IF;
    v := z57_arrive(v_limit, p_key, p_id, 1::smallint, 1::smallint);
    IF v LIKE 'refused%' THEN
        PERFORM pg_sleep(p_hold);
        RETURN v;
    END IF;
    PERFORM z57_limited_rows(p_id, p_task, v_limit, p_key, CASE WHEN v LIKE 'waits%' THEN 6 ELSE 1 END::smallint,
                             coalesce((SELECT taken_from FROM perennial_run_limit_places WHERE holder_id = p_id),
                                      perennial_now()));
    PERFORM pg_sleep(p_hold);
    RETURN v;
END $f$;

-- The arrival of one state-7 attempt entry (the arrival pass or a direct arrival of its key; 2.18), under its key lock:
-- the arrival rule; a place: the entry goes to waiting, due now; WAIT at a full key: state 6 and a waiter row; REFUSE at
-- a full key: the run ends in this transaction, cancelled, with ended_by 8 and the error code REFUSED_BY_RUN_LIMIT
-- (35): the entry deleted, the task run end with no attempt, and its feed group (kind 2). p_hold keeps it open.
CREATE FUNCTION z57_arrive_entry(p_id uuid, p_hold float DEFAULT 0) RETURNS text LANGUAGE plpgsql AS $f$
DECLARE e perennial_attempt_queue%ROWTYPE; v text; v_seq bigint;
BEGIN
    SELECT * INTO e FROM perennial_attempt_queue WHERE task_run_id = p_id;
    IF NOT FOUND OR e.state <> 7 THEN RETURN 'not arriving'; END IF;
    PERFORM pg_advisory_xact_lock(1213354828, perennial_run_limit_lock_key(e.run_limit_id, e.limit_key_digest));
    SELECT * INTO e FROM perennial_attempt_queue WHERE task_run_id = p_id AND state = 7 FOR UPDATE;
    IF NOT FOUND THEN RETURN 'not arriving'; END IF;
    v := z57_arrive(e.run_limit_id, e.limit_key_digest, p_id, 1::smallint, e.retention_class_id);
    IF v LIKE 'refused%' THEN
        DELETE FROM perennial_attempt_queue WHERE task_run_id = p_id;
        INSERT INTO perennial_task_run_ends (task_run_id, xact_id, ended_at, task_name_id, error_code_id, outcome, ended_by,
            retention_class_id, origin)
        VALUES (p_id, pg_current_xact_id()::text::bigint, perennial_now(), e.task_name_id, 35, 3, 8, e.retention_class_id,
                e.origin);
        PERFORM z57_feed1(2::smallint, p_id, NULL, 3::smallint, 35);
        PERFORM pg_sleep(p_hold);
        RETURN 'ended cancelled at its arrival: REFUSED_BY_RUN_LIMIT (ended_by 8)';
    ELSIF v LIKE 'waits%' THEN
        v_seq := substr(v, 7)::bigint;
        UPDATE perennial_attempt_queue SET state = 6, arrives_at = NULL, limit_wait_seq = v_seq WHERE task_run_id = p_id;
    ELSE
        UPDATE perennial_attempt_queue SET state = 1, arrives_at = NULL, parked_at = NULL,
            due_at = (SELECT taken_from FROM perennial_run_limit_places WHERE holder_id = p_id)
        WHERE task_run_id = p_id;
    END IF;
    PERFORM pg_sleep(p_hold);
    RETURN 'arrived: ' || v;
END $f$;

-- A delayed root start of a run of the REFUSE-limited workflow version 4 (2.7.0): the run row and its wake-up entry in
-- state 7 (arrives when due; no place).
CREATE FUNCTION z57_limited_start_delayed(p_id uuid, p_key uuid) RETURNS void LANGUAGE sql AS $f$
INSERT INTO perennial_workflow_runs (id, root_workflow_run_id, request_digest, limit_key_digest, started_at, due_at,
    workflow_version_id, open_steps, failed_steps, next_ended_rank, segment, segment_first_seq, run_limit_id, state, form,
    depth, wake_up_state, wake_up_crash_count, wake_up_suspect_count, wake_up_placement, origin, retention_class_id,
    input, state_change_seq, run_trace_id, run_span_id)
VALUES (p_id, p_id, md5(p_id::text)::uuid, p_key, perennial_now(), perennial_now(), 4, 0, 0, 1, 1, 0, 1, 1, 2, 0, 1, 0, 0, 1,
        1, 3, '\x00', 1, perennial_mint_trace_id(), perennial_mint_span_id());
INSERT INTO perennial_wake_up_queue (workflow_run_id, limit_key_digest, due_at, arrives_at, parked_at, route_id,
    run_limit_id, priority, state, retention_class_id)
VALUES (p_id, p_key, perennial_now(), perennial_now(), perennial_now(), 8, 1, 50, 7, 3);
SELECT z57_feed1(4::smallint, p_id, NULL, 1::smallint, 4);
$f$;

-- The arrival of a state-7 wake-up entry of a workflow run of a REFUSE limit: the run row and X(R) first (its
-- end may follow), then its key lock; a place: the entry goes to waiting; a full key: the run enters ending (intended
-- end cancelled) with the state change cause 23, then ends at once, cancelled (no wake-up ran, no step is open): the
-- wake-up entry deleted; the events of both state changes. (A run hook of the version would start here; version 4 has
-- none.)
CREATE FUNCTION z57_arrive_run(p_id uuid) RETURNS text LANGUAGE plpgsql AS $f$
DECLARE e perennial_wake_up_queue%ROWTYPE; v text;
BEGIN
    PERFORM 1 FROM perennial_workflow_runs WHERE id = p_id FOR UPDATE;
    PERFORM pg_advisory_xact_lock(1213354823, perennial_workflow_run_lock_key(p_id));
    SELECT * INTO e FROM perennial_wake_up_queue WHERE workflow_run_id = p_id AND state = 7;
    IF NOT FOUND THEN RETURN 'not arriving'; END IF;
    PERFORM pg_advisory_xact_lock(1213354828, perennial_run_limit_lock_key(e.run_limit_id, e.limit_key_digest));
    v := z57_arrive(e.run_limit_id, e.limit_key_digest, p_id, 2::smallint, e.retention_class_id);
    IF v NOT LIKE 'refused%' THEN
        UPDATE perennial_wake_up_queue SET state = 1, arrives_at = NULL, parked_at = NULL, due_at = perennial_now()
        WHERE workflow_run_id = p_id;
        RETURN 'arrived: ' || v;
    END IF;
    UPDATE perennial_workflow_runs SET state = 4, intended_end = 9, ending_started_at = perennial_now(), ending_task_policy = 2, ending_cause = 10
    WHERE id = p_id AND state = 1;
    INSERT INTO perennial_workflow_run_events (workflow_run_id, seq, at, kind, code, retention_class_id)
    VALUES (p_id, nextval('perennial_workflow_run_event_seq'), perennial_now(), 1, 23, 3);
    UPDATE perennial_workflow_runs SET state = 9, intended_end = NULL, ended_at = perennial_now(),
        ended_xact_id = pg_current_xact_id()::text::bigint
    WHERE id = p_id AND state = 4;
    INSERT INTO perennial_workflow_run_events (workflow_run_id, seq, at, kind, code, retention_class_id)
    VALUES (p_id, nextval('perennial_workflow_run_event_seq'), perennial_now(), 1, 18, 3);
    DELETE FROM perennial_wake_up_queue WHERE workflow_run_id = p_id;
    PERFORM z57_feed1(8::smallint, p_id, NULL, 1::smallint, NULL);
    RETURN 'ended cancelled at its arrival: cause 23 (REFUSED_BY_RUN_LIMIT)';
END $f$;

-- A send batch: the key locks in ascending second key, then each arrival; a
-- refusal of one item rolls the whole batch back (a subtransaction) and the batch answers the refusal.
CREATE FUNCTION z57_limited_send_batch(p_ids uuid[], p_task int, p_keys uuid[]) RETURNS text LANGUAGE plpgsql AS $f$
DECLARE i int; v text; v_limit int;
BEGIN
    SELECT run_limit_id INTO v_limit FROM perennial_task_names WHERE task_name_id = p_task;
    BEGIN
        PERFORM pg_advisory_xact_lock(1213354828, k)
        FROM (SELECT DISTINCT perennial_run_limit_lock_key(v_limit, x) AS k FROM unnest(p_keys) x ORDER BY 1) s;
        FOR i IN 1 .. cardinality(p_ids) LOOP
            v := z57_limited_send(p_ids[i], p_task, p_keys[i]);
            IF v LIKE 'refused%' THEN
                RAISE EXCEPTION USING ERRCODE = 'P0001', MESSAGE = 'batch refused at item ' || i || ': ' || v;
            END IF;
        END LOOP;
    EXCEPTION WHEN raise_exception THEN
        GET STACKED DIAGNOSTICS v = MESSAGE_TEXT;
        RETURN v || ' (nothing written)';
    END;
    RETURN 'batch of ' || cardinality(p_ids) || ' written';
END $f$;

-- The relay's apply of a held send of a limited task: the arrival in the apply's own engine transaction;
-- the stored answer of the caller command (state 2): 1 the new run, or the refusal RUN_LIMIT_FULL with its code
-- in answer_detail (answer 3: a refusal, the detail names the error code id 34).
CREATE FUNCTION z57_held_apply(p_command uuid, p_task int, p_key uuid) RETURNS text LANGUAGE plpgsql AS $f$
DECLARE v text;
BEGIN
    v := z57_limited_send(p_command, p_task, p_key);
    INSERT INTO perennial_caller_commands (command_id, queued_at, applied_at, kind, state, answer, payload, answer_detail)
    VALUES (p_command, perennial_now(), perennial_now(), 3, 2, CASE WHEN v LIKE 'refused%' THEN 3 ELSE 1 END, NULL,
            CASE WHEN v LIKE 'refused%' THEN int4send(34) END);
    RETURN 'stored answer: ' || CASE WHEN v LIKE 'refused%' THEN 'RUN_LIMIT_FULL' ELSE 'run ' || v END;
END $f$;

-- A fire of a schedule whose target is the limited task (2.12): the state row first; a full REFUSE key writes the
-- refused fire with cause 2 RUN_LIMIT_FULL (and its feed group, kind 10); else the run. ('s
-- cause 2, target not registered, had no writer and is retired; RUN_LIMIT_FULL moved from 6 to 2.)
CREATE FUNCTION z57_fire_limited(p_name_id int, p_fire_time timestamptz, p_task int, p_key uuid) RETURNS text
LANGUAGE plpgsql AS $f$
DECLARE v text; v_id uuid := uuidv7();
BEGIN
    PERFORM 1 FROM perennial_schedule_state WHERE schedule_name_id = p_name_id FOR UPDATE;
    v := z57_limited_send(v_id, p_task, p_key);
    IF v LIKE 'refused%' THEN
        INSERT INTO perennial_schedule_fire_refusals (fire_time, refused_at, schedule_name_id, skipped_before, refusal_cause)
        VALUES (p_fire_time, perennial_now(), p_name_id, 0, 2);
        PERFORM z57_feed1(10::smallint, NULL, NULL, 2::smallint, p_name_id::bigint);
        RETURN 'refused fire, cause 2';
    END IF;
    RETURN 'fired: ' || v;
END $f$;

-- A durable step start of the limited task (2.3): a full REFUSE key records the step failed (state 5) with the
-- refusal RUN_LIMIT_FULL on its outcome (error code 34); no task run and no entry are written.
CREATE FUNCTION z57_step_start_limited(p_run uuid, p_step int, p_task int, p_key uuid) RETURNS text
LANGUAGE plpgsql AS $f$
DECLARE v text; v_id uuid := uuidv7(); v_rank int;
BEGIN
    PERFORM 1 FROM perennial_workflow_runs WHERE id = p_run FOR UPDATE;
    PERFORM pg_advisory_xact_lock(1213354823, perennial_workflow_run_lock_key(p_run));
    v := z57_limited_send(v_id, p_task, p_key);
    IF v LIKE 'refused%' THEN
        SELECT next_ended_rank INTO v_rank FROM perennial_workflow_runs WHERE id = p_run;
        INSERT INTO perennial_workflow_run_steps (workflow_run_id, step_seq, kind, state, retention_class_id, segment,
            started_at, ended_at, ended_rank, span_id, wake_up_span_id)
        VALUES (p_run, p_step, 1, 5, 3, 1, perennial_now(), perennial_now(), v_rank, perennial_mint_span_id(), perennial_mint_span_id());
        INSERT INTO perennial_workflow_run_step_outcomes (workflow_run_id, recorded_at, step_seq, error_code_id,
            outcome_kind, retention_class_id, envelope) VALUES (p_run, perennial_now(), p_step, 34, 2, 3, '\x00');
        UPDATE perennial_workflow_runs SET next_ended_rank = next_ended_rank + 1, failed_steps = failed_steps + 1
        WHERE id = p_run;
        RETURN 'step ' || p_step || ' recorded failed: RUN_LIMIT_FULL';
    END IF;
    INSERT INTO perennial_workflow_run_steps (workflow_run_id, task_run_id, step_seq, kind, state, retention_class_id,
        segment, started_at, span_id, wake_up_span_id) VALUES (p_run, v_id, p_step, 1, 3, 3, 1, perennial_now(), perennial_mint_span_id(), perennial_mint_span_id());
    RETURN 'step ' || p_step || ' started: ' || v;
END $f$;

-- set_max_open: the command answers the holders above the new bound (they keep their places).
CREATE FUNCTION z57_set_max_open(p_limit int, p_n int, p_command uuid) RETURNS text LANGUAGE plpgsql AS $f$
DECLARE v_old int; v_over bigint;
BEGIN
    SELECT max_open INTO v_old FROM perennial_run_limits WHERE run_limit_id = p_limit FOR UPDATE;
    IF NOT FOUND THEN RETURN 'refused: RUN_LIMIT_NOT_REGISTERED'; END IF;
    IF v_old = p_n THEN RETURN 'AlreadyInTargetState'; END IF;
    UPDATE perennial_run_limits SET max_open = p_n WHERE run_limit_id = p_limit;
    SELECT coalesce(sum(greatest(holders - p_n, 0)), 0) INTO v_over FROM perennial_run_limit_keys
    WHERE run_limit_id = p_limit;
    IF p_n > v_old THEN
        INSERT INTO perennial_run_limit_growths (run_limit_id, command_id, grown_below) VALUES (p_limit, p_command, NULL)
        ON CONFLICT (run_limit_id) DO UPDATE SET command_id = excluded.command_id, grown_below = NULL;
    END IF;
    INSERT INTO perennial_operator_commands (command_id, subject_id, applied_at, subject_number, kind, answer,
        answer_detail, operator_reason) VALUES (p_command, NULL, perennial_now(), p_limit, 19, 1, NULL, 'operator reason');
    RETURN format('MaxOpenChanged %s -> %s; holders over the new maximum: %s', v_old, p_n, v_over);
END $f$;

-- The registration of a run limit (1.1): a new name is written; a found name with another place_reuse_after or
-- another when_full is refused (RUN_LIMIT_DEFINITION_CONFLICT); max_open is the seed only.
CREATE FUNCTION z57_register_limit(p_limit int, p_seed int, p_reuse interval, p_when_full smallint, p_name text,
                                   p_key_field text DEFAULT NULL, p_scope smallint DEFAULT 1)
RETURNS text LANGUAGE plpgsql AS $f$
DECLARE l perennial_run_limits%ROWTYPE;
BEGIN
    SELECT * INTO l FROM perennial_run_limits WHERE name = p_name;
    IF NOT FOUND THEN
        INSERT INTO perennial_run_limits VALUES (p_limit, p_seed, p_reuse, p_when_full, p_name, p_key_field, p_scope, p_seed,
            CASE WHEN p_reuse IS NOT NULL THEN 1 END);
        RETURN 'registered';
    END IF;
    IF l.place_reuse_after IS DISTINCT FROM p_reuse OR l.when_full <> p_when_full THEN
        RETURN 'refused: RUN_LIMIT_DEFINITION_CONFLICT';
    END IF;
    RETURN 'same definition' || CASE WHEN l.max_open <> p_seed THEN '; finding RUN_LIMIT_LIVE_MAX_OPEN_DIFFERS_FROM_SEED'
                                     ELSE '' END;
END $f$;

-- The end of a holder (2.18; the cases use it with no waiter on the key): its place is free from the next take time,
-- the later of now and the place's take time plus the reuse delay. With no holder and no waiter left: no reuse delay,
-- the key's rows go; a reuse delay, the rows stay and idle_from is the last reuse time of its places.
CREATE FUNCTION z57_limit_end(p_limit int, p_key uuid, p_holder uuid) RETURNS text LANGUAGE plpgsql AS $f$
DECLARE k record; v_reuse interval;
BEGIN
    PERFORM pg_advisory_xact_lock(1213354828, perennial_run_limit_lock_key(p_limit, p_key));
    PERFORM 1 FROM perennial_run_limit_keys WHERE run_limit_id = p_limit AND key_digest = p_key FOR UPDATE;
    SELECT place_reuse_after INTO v_reuse FROM perennial_run_limits WHERE run_limit_id = p_limit;
    UPDATE perennial_run_limit_places SET holder_id = NULL, holder_kind = NULL, taken_from = NULL,
        reuse_from = greatest(perennial_now(), taken_from + coalesce(v_reuse, interval '0'))
    WHERE holder_id = p_holder;
    IF NOT FOUND THEN RETURN 'no place held'; END IF;
    UPDATE perennial_run_limit_keys SET holders = holders - 1,
        idle_from = CASE WHEN holders - 1 = 0 AND waiters = 0 THEN
            (SELECT max(p.reuse_from) FROM perennial_run_limit_places p
             WHERE p.run_limit_id = p_limit AND p.key_digest = p_key) END
    WHERE run_limit_id = p_limit AND key_digest = p_key RETURNING holders, waiters INTO k;
    DELETE FROM perennial_attempt_queue WHERE task_run_id = p_holder;
    IF k.holders = 0 AND k.waiters = 0 AND v_reuse IS NOT NULL THEN
        RETURN 'place free from its reuse time; the key rows kept (idle_from set)';
    END IF;
    IF k.holders = 0 AND k.waiters = 0 THEN
        DELETE FROM perennial_run_limit_places WHERE run_limit_id = p_limit AND key_digest = p_key;
        DELETE FROM perennial_run_limit_keys WHERE run_limit_id = p_limit AND key_digest = p_key;
        RETURN 'place free; the key rows deleted';
    END IF;
    RETURN 'place free';
END $f$;

-- The end E1 of a workflow run that starts a run hook of a limited task: the run row, X(R), the end;
-- then the hook start: the arrival under the hook task run's key lock; a full key of a REFUSE limit starts no hook run,
-- and the end writes the event "hook not started" (kind 10) with code 2 RUN_LIMIT_FULL and the hook index in its data
-- (code 1 is the depth limit); the end itself goes on. Else the hook task run (origin 6) and its attempt entry.
CREATE FUNCTION z57_end_with_hook(p_run uuid, p_hook_index smallint, p_task int, p_key uuid) RETURNS text
LANGUAGE plpgsql AS $f$
DECLARE v text; v_hook uuid := uuidv7(); v_limit int;
BEGIN
    PERFORM 1 FROM perennial_workflow_runs WHERE id = p_run FOR UPDATE;
    PERFORM pg_advisory_xact_lock(1213354823, perennial_workflow_run_lock_key(p_run));
    UPDATE perennial_workflow_runs SET state = 7, ended_at = perennial_now(), ended_xact_id = pg_current_xact_id()::text::bigint,
        wake_up_state = 1, wake_up_span_id = NULL, wake_up_began_at = NULL, wake_up_worker_id = NULL
    WHERE id = p_run AND state IN (1, 2, 3, 4, 5, 6);
    IF NOT FOUND THEN RETURN 'already ended'; END IF;
    DELETE FROM perennial_wake_up_queue WHERE workflow_run_id = p_run;
    SELECT run_limit_id INTO v_limit FROM perennial_task_names WHERE task_name_id = p_task;
    v := z57_arrive(v_limit, p_key, v_hook, 1::smallint, 3::smallint);
    IF v LIKE 'refused%' THEN
        INSERT INTO perennial_workflow_run_events (workflow_run_id, seq, at, step_seq, kind, code, retention_class_id, data)
        VALUES (p_run, nextval('perennial_workflow_run_event_seq'), perennial_now(), NULL, 10, 2, 3, int2send(p_hook_index));
        PERFORM z57_feed1(8::smallint, p_run, NULL, 10::smallint, NULL);
        RETURN 'ended (state 7); hook ' || p_hook_index || ' not started: RUN_LIMIT_FULL (event kind 10, code 2)';
    END IF;
    INSERT INTO perennial_task_runs (id, workflow_run_id, limit_key_digest, sent_at, due_at, task_name_id, route_id,
        options_id, run_limit_id, priority, max_attempts, retention_class_id, origin, hook_index, invocation, input)
    VALUES (v_hook, p_run, p_key, perennial_now(), perennial_now(), p_task, 1, 1, v_limit, 50, 3, 3, 6, p_hook_index, 1,
            '\x00');
    INSERT INTO perennial_attempt_queue (task_run_id, workflow_run_id, limit_key_digest, due_at, route_id, task_name_id,
        run_limit_id, priority, state, attempt, claims, origin, suspect_count, retention_class_id)
    VALUES (v_hook, p_run, p_key, perennial_now(), 1, p_task, v_limit, 50, 1, 1, 0, 6, 0, 3);
    PERFORM z57_feed1(1::smallint, v_hook, p_run, 6::smallint, p_task::bigint);
    RETURN 'ended (state 7); hook ' || p_hook_index || ' started: ' || v;
END $f$;

------------------------------------------------------------------------------------------------------------------------
-- one key window, keep
------------------------------------------------------------------------------------------------------------------------

-- A keyed call (2.1.1) at the database time p_at, under the key row lock: an open key replays the same request and
-- refuses another (KEY_CONFLICT); an ended key inside its window (before expires_at = the end + keep) replays the same
-- request with its end kind and refuses another; after the window the call makes a new run and moves the key.
CREATE FUNCTION z57_key_call(p_key uuid, p_digest uuid, p_keep interval, p_at timestamptz DEFAULT NULL,
                             p_hold float DEFAULT 0) RETURNS text LANGUAGE plpgsql AS $f$
DECLARE k perennial_idempotency_keys%ROWTYPE; v_new uuid := uuidv7(); v_at timestamptz := coalesce(p_at, perennial_now());
    v text;
BEGIN
    SELECT * INTO k FROM perennial_idempotency_keys WHERE key_digest = p_key FOR UPDATE;
    IF NOT FOUND THEN
        INSERT INTO perennial_idempotency_keys (key_digest, subject_id, request_digest, expires_at, keep, subject_kind,
            state, end_kind) VALUES (p_key, v_new, p_digest, NULL, p_keep, 1, 1, NULL);
        v := 'new run';
    ELSIF k.state = 1 THEN
        v := CASE WHEN k.request_digest = p_digest THEN 'KEY_REPLAYED (open)' ELSE 'KEY_CONFLICT' END;
    ELSIF v_at < k.expires_at THEN
        v := CASE WHEN k.request_digest = p_digest THEN 'KEY_REPLAYED (end ' || k.end_kind || ')' ELSE 'KEY_CONFLICT' END;
    ELSE
        UPDATE perennial_idempotency_keys SET subject_id = v_new, request_digest = p_digest, expires_at = NULL,
            keep = p_keep, state = 1, end_kind = NULL WHERE key_digest = p_key;
        v := 'new run; the key moved';
    END IF;
    PERFORM pg_sleep(p_hold);
    RETURN v;
END $f$;

-- The end of the key's run (the end batch, 2.1.4): the key row with state 2, the end kind and expires_at = the end +
-- keep, in the transaction of the end.
CREATE FUNCTION z57_key_end(p_key uuid, p_end_kind smallint DEFAULT 1, p_at timestamptz DEFAULT NULL,
                            p_hold float DEFAULT 0) RETURNS text LANGUAGE plpgsql AS $f$
BEGIN
    UPDATE perennial_idempotency_keys SET state = 2, end_kind = p_end_kind,
        expires_at = coalesce(p_at, perennial_now()) + keep
    WHERE key_digest = p_key AND state = 1;
    IF NOT FOUND THEN RETURN 'no open key'; END IF;
    PERFORM pg_sleep(p_hold);
    RETURN 'ended (end kind ' || p_end_kind || ')';
END $f$;

------------------------------------------------------------------------------------------------------------------------
-- and the end request;
------------------------------------------------------------------------------------------------------------------------

-- An open durable wait for first (kind 13, state 3) with signal members and an until, and its open wait row.
CREATE FUNCTION z57_open_wait(p_run uuid, p_step int, p_names int[], p_until timestamptz) RETURNS void
LANGUAGE sql AS $$
INSERT INTO perennial_workflow_run_steps (workflow_run_id, step_seq, kind, state, retention_class_id, segment,
    started_at, due_at, signal_name_ids, span_id, wake_up_span_id)
VALUES (p_run, p_step, 13, 3, 3, 1, perennial_now(), p_until, p_names, perennial_mint_span_id(), perennial_mint_span_id());
INSERT INTO perennial_workflow_run_open_waits (workflow_run_id, due_at, step_seq, kind)
VALUES (p_run, p_until, p_step, 13);
$$;

-- The matching of 2.6.2: every unconsumed signal of the run in signal order, then the new one, each to the
-- first open wait that takes its name and that no earlier signal of this matching took.
CREATE FUNCTION z57_match_new(p_run uuid, p_name int, p_arrived timestamptz) RETURNS int LANGUAGE plpgsql AS $$
DECLARE
    v_taken int[] := '{}';
    s record;
    v_wait int;
BEGIN
    FOR s IN SELECT g.signal_name_id AS name, g.arrived_at, false AS is_new FROM perennial_workflow_run_signals g
             WHERE g.workflow_run_id = p_run AND g.consumed_by_step_seq IS NULL
             UNION ALL SELECT p_name, p_arrived, true
             ORDER BY is_new, arrived_at LOOP
        SELECT o.step_seq INTO v_wait FROM perennial_workflow_run_open_waits o
        JOIN perennial_workflow_run_steps st ON st.workflow_run_id = o.workflow_run_id AND st.step_seq = o.step_seq
        WHERE o.workflow_run_id = p_run AND o.kind IN (6, 13, 14) AND s.name = ANY (st.signal_name_ids)
          AND NOT (o.step_seq = ANY (v_taken)) AND (o.due_at IS NULL OR o.due_at > s.arrived_at)
        ORDER BY o.step_seq LIMIT 1;
        IF s.is_new THEN
            RETURN v_wait;
        END IF;
        IF v_wait IS NOT NULL THEN
            v_taken := v_taken || v_wait;
        END IF;
    END LOOP;
    RETURN NULL;
END $$;

-- A signal send (2.6.1): X(R), the matching, the signal row, its inbox item and its feed group (kind 5); the
-- answer holds the buffer count after the insert (the unconsumed signals of the name).
CREATE FUNCTION z57_signal_send(p_run uuid, p_name int, p_hold float DEFAULT 0) RETURNS text LANGUAGE plpgsql AS $$
DECLARE
    v_wait int;
    v_seq bigint;
    v_at timestamptz;
    v_buffered bigint;
BEGIN
    PERFORM pg_advisory_xact_lock(1213354823, perennial_workflow_run_lock_key(p_run));
    v_at := perennial_clock_timestamp();
    v_wait := z57_match_new(p_run, p_name, v_at);
    PERFORM pg_sleep(p_hold);
    v_seq := nextval('perennial_workflow_run_signal_seq');
    INSERT INTO perennial_workflow_run_signals (workflow_run_id, dedup_digest, request_id, payload_digest, signal_seq,
        arrived_at, signal_name_id, retention_class_id, accept_answer, buffered_count, payload)
    VALUES (p_run, md5('request id|' || v_seq)::uuid, uuidv7(), md5('\x01')::uuid, v_seq, v_at, p_name, 3,
            CASE WHEN v_wait IS NULL THEN 2 ELSE 1 END, CASE WHEN v_wait IS NULL THEN 1 ELSE NULL END, '\x01');
    INSERT INTO perennial_workflow_run_inbox (workflow_run_id, seq, signal_seq, kind)
    VALUES (p_run, nextval('perennial_workflow_run_inbox_seq'), v_seq, 2);
    PERFORM z57_feed1(5::smallint, p_run, NULL, CASE WHEN v_wait IS NULL THEN 2 ELSE 1 END::smallint, v_seq);
    SELECT count(*) INTO v_buffered FROM perennial_workflow_run_signals
    WHERE workflow_run_id = p_run AND signal_name_id = p_name AND consumed_by_step_seq IS NULL;
    RETURN CASE WHEN v_wait IS NULL THEN 'Buffered (buffered ' || v_buffered || ')'
                ELSE 'Delivered (to wait ' || v_wait || ')' END;
END $$;

-- request_end(window): the form is read first; a graph run refuses RUN_OF_ANOTHER_DEFINITION with
-- nothing
-- written (no lock waited for: a run's form never changes). A durable function run: the run row, X(R), the command id
-- probe, the state test, the dedup row of the end request; then the window, the operator command row (kind 11, with
-- the reason), the signal row of the reserved name with the matching, its inbox item and its feed group (kind 5 with
-- the reason).
CREATE FUNCTION z57_request_end(p_run uuid, p_window interval, p_command uuid, p_hold float DEFAULT 0)
RETURNS text LANGUAGE plpgsql AS $$
DECLARE
    v_form smallint;
    v_state smallint;
    v_workflow int;
    v_name int;
    v_dedup uuid := md5('end request|' || p_run::text)::uuid;
    v_seq bigint;
    v_wait int;
    v_answer smallint;
BEGIN
    SELECT form INTO v_form FROM perennial_workflow_runs WHERE id = p_run;
    IF NOT FOUND THEN RETURN 'refused: RUN_NOT_FOUND'; END IF;
    IF v_form = 1 THEN
        PERFORM pg_sleep(p_hold);
        RETURN 'refused: RUN_OF_ANOTHER_DEFINITION (nothing written)';
    END IF;
    SELECT r.state, v.workflow_id INTO v_state, v_workflow FROM perennial_workflow_runs r
    JOIN perennial_workflow_versions v ON v.workflow_version_id = r.workflow_version_id WHERE r.id = p_run FOR UPDATE OF r;
    PERFORM pg_advisory_xact_lock(1213354823, perennial_workflow_run_lock_key(p_run));
    IF EXISTS (SELECT 1 FROM perennial_operator_commands WHERE command_id = p_command) THEN
        RETURN 'AlreadyApplied';
    END IF;
    IF v_state BETWEEN 7 AND 10 THEN
        RETURN 'refused: command target ended';
    END IF;
    IF EXISTS (SELECT 1 FROM perennial_workflow_run_signals WHERE workflow_run_id = p_run AND dedup_digest = v_dedup) THEN
        PERFORM pg_sleep(p_hold);
        RETURN 'EndAlreadyRequested';
    END IF;
    SELECT signal_name_id INTO v_name FROM perennial_signal_names
    WHERE workflow_id = v_workflow AND name = 'perennial.end_request';
    UPDATE perennial_workflow_runs SET end_window_ends_at = coalesce(end_window_ends_at, perennial_now() + p_window)
    WHERE id = p_run;
    INSERT INTO perennial_operator_commands (command_id, subject_id, applied_at, kind, answer, operator_reason)
    VALUES (p_command, p_run, perennial_now(), 11, 1, 'demo reason');
    v_wait := z57_match_new(p_run, v_name, perennial_clock_timestamp());
    v_answer := CASE WHEN v_wait IS NULL THEN 2 ELSE 1 END;
    v_seq := nextval('perennial_workflow_run_signal_seq');
    INSERT INTO perennial_workflow_run_signals (workflow_run_id, dedup_digest, request_id, payload_digest, signal_seq,
        arrived_at, signal_name_id, retention_class_id, accept_answer, buffered_count, payload)
    VALUES (p_run, v_dedup, p_command, md5('EndRequest|' || p_command::text)::uuid, v_seq, perennial_clock_timestamp(),
            v_name, 3, v_answer, CASE WHEN v_answer = 2 THEN 1 ELSE NULL END, convert_to('EndRequest ' || p_command::text, 'UTF8'));
    INSERT INTO perennial_workflow_run_inbox (workflow_run_id, seq, signal_seq, kind)
    VALUES (p_run, nextval('perennial_workflow_run_inbox_seq'), v_seq, 2);
    PERFORM z57_feed1(5::smallint, p_run, NULL, v_answer, v_seq, 'demo reason');
    PERFORM pg_sleep(p_hold);
    RETURN 'EndRequestRecorded (' || CASE WHEN v_answer = 1 THEN 'delivered to step ' || v_wait ELSE 'buffered' END || ')';
END $$;

-- the wake-up statement that records a step that a buffered signal resolved: the signal's consumed_by_step_seq,
-- one event row of kind 11 (no code; step_seq the step; data the signal seq) and its feed group (kind 6), in the
-- transaction that records the step.
CREATE FUNCTION z57_consume(p_run uuid, p_step int, p_signal_seq bigint) RETURNS text LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_advisory_xact_lock(1213354823, perennial_workflow_run_lock_key(p_run));
    UPDATE perennial_workflow_run_signals SET consumed_by_step_seq = p_step
    WHERE workflow_run_id = p_run AND signal_seq = p_signal_seq AND consumed_by_step_seq IS NULL;
    IF NOT FOUND THEN RETURN 'no buffered signal'; END IF;
    INSERT INTO perennial_workflow_run_events (workflow_run_id, seq, at, step_seq, kind, code, retention_class_id, data)
    VALUES (p_run, nextval('perennial_workflow_run_event_seq'), perennial_now(), p_step, 11, NULL, 3, int8send(p_signal_seq));
    PERFORM z57_feed1(6::smallint, p_run, NULL, NULL, p_signal_seq);
    RETURN 'consumed by step ' || p_step || '; event kind 11 written';
END $$;

-- the end window timer of a durable function run (2.1.5, 2.8.2): at end_window_ends_at an open run moves to
-- ending, intended end cancelled, with cause 19; when its wake-up queue is paused (the claim gate, read in the
-- statement), cause 2 END_WINDOW_PASSED_WHILE_QUEUE_PAUSED.
CREATE FUNCTION z57_end_window_timer(p_run uuid) RETURNS text LANGUAGE plpgsql AS $$
DECLARE v_cause smallint;
BEGIN
    PERFORM 1 FROM perennial_workflow_runs WHERE id = p_run FOR UPDATE;
    PERFORM pg_advisory_xact_lock(1213354823, perennial_workflow_run_lock_key(p_run));
    SELECT CASE WHEN EXISTS (SELECT 1 FROM perennial_queue_pauses qp
                             JOIN perennial_workflow_versions v ON v.wake_up_queue_id = qp.queue_id
                             WHERE v.workflow_version_id = r.workflow_version_id) THEN 2 ELSE 19 END
    INTO v_cause FROM perennial_workflow_runs r WHERE r.id = p_run;
    UPDATE perennial_workflow_runs SET state = 4, intended_end = 9, ending_started_at = perennial_now(),
        ending_task_policy = 2, ending_cause = 10, pause_reason = NULL, pause_event_seq = NULL, pending_version_id = NULL
    WHERE id = p_run AND state IN (1, 2, 3, 6) AND end_window_ends_at <= perennial_now() AND quarantine_reason IS NULL;
    IF NOT FOUND THEN
        RETURN 'window not passed';
    END IF;
    INSERT INTO perennial_workflow_run_events (workflow_run_id, seq, at, kind, code, retention_class_id)
    VALUES (p_run, nextval('perennial_workflow_run_event_seq'), perennial_now(), 1, v_cause, 3);
    PERFORM z57_feed1(8::smallint, p_run, NULL, 1::smallint, NULL);
    RETURN 'ending by the end window (cause ' || v_cause || ')';
END $$;

------------------------------------------------------------------------------------------------------------------------
-- the published values of a task run
------------------------------------------------------------------------------------------------------------------------

-- The publish of a live attempt (1.3.5): the attempt entry FOR NO KEY UPDATE by the task run, the attempt and the
-- claim generation, in state begun or stop requested (the fence); then the upsert (publish_count + 1); then, in a
-- statement after the write (a new snapshot), the change notice of fact 3 for that value when a waiter row exists.
-- p_old_form: no entry lock (the rejected form: a publish and a registration do not serialize).
CREATE FUNCTION z57_publish_task(p_task uuid, p_attempt smallint, p_gen bigint, p_value int, p_hold float DEFAULT 0,
                                 p_old_form boolean DEFAULT false) RETURNS text LANGUAGE plpgsql AS $$
DECLARE v_count int; v_n int;
BEGIN
    IF NOT p_old_form THEN
        PERFORM 1 FROM perennial_attempt_queue
        WHERE task_run_id = p_task AND attempt = p_attempt AND claim_generation = p_gen AND state IN (3, 5)
        FOR NO KEY UPDATE;
        IF NOT FOUND THEN
            RETURN 'refused: the attempt does not hold its claim (stale attempt; nothing written)';
        END IF;
    END IF;
    INSERT INTO perennial_task_run_published_values (task_run_id, published_at, claim_generation, value_name_id,
        publish_count, attempt, retention_class_id, value)
    VALUES (p_task, perennial_now(), p_gen, p_value, 1, p_attempt, 1, '\x2a')
    ON CONFLICT (task_run_id, value_name_id, retention_class_id) DO UPDATE
        SET publish_count = perennial_task_run_published_values.publish_count + 1, published_at = excluded.published_at,
            claim_generation = excluded.claim_generation, attempt = excluded.attempt, value = excluded.value
    RETURNING publish_count INTO v_count;
    INSERT INTO perennial_run_change_notices (target_id, noticed_at, value_name_id, target_kind, fact_kind)
    SELECT DISTINCT w.target_id, perennial_now(), p_value, 1, 3 FROM perennial_run_change_waiters w
    WHERE w.target_id = p_task AND w.fact_kind = 3 AND w.value_name_id = p_value
    ON CONFLICT (target_id, fact_kind, value_name_id) DO NOTHING;
    GET DIAGNOSTICS v_n = ROW_COUNT;
    PERFORM pg_sleep(p_hold);
    RETURN 'published (count ' || v_count || '); notices written ' || v_n;
END $$;

-- The registration of ChangeOf.published_value on a task run (2.21): the task run by its invocation; its attempt entry
-- FOR SHARE (no entry: the run ended, answer from the stored value); a publish count past the token answers at once;
-- else one waiter row (target kind 1, fact 3, seen_publish_count).
CREATE FUNCTION z57_register_task_value(p_waiter uuid, p_step int, p_task uuid, p_value int, p_seen int,
                                        p_hold float DEFAULT 0) RETURNS text LANGUAGE plpgsql AS $$
DECLARE v_inv smallint; v_count int; v text;
BEGIN
    SELECT invocation INTO v_inv FROM perennial_task_runs WHERE id = p_task;
    IF NOT FOUND THEN RETURN 'refused: RunNotFoundMayStillCommit'; END IF;
    IF v_inv IN (2, 3) THEN RETURN 'refused: WAIT_TARGET_RUNS_INSIDE_A_WAKE_UP'; END IF;
    PERFORM 1 FROM perennial_attempt_queue WHERE task_run_id = p_task FOR SHARE;
    SELECT publish_count INTO v_count FROM perennial_task_run_published_values
    WHERE task_run_id = p_task AND value_name_id = p_value;
    IF coalesce(v_count, 0) <> p_seen THEN
        v := 'answered: PublishedValueChanged (count ' || coalesce(v_count, 0) || ')';
    ELSE
        INSERT INTO perennial_run_change_waiters (target_id, waiter_run_id, waiter_step_seq, value_name_id,
            seen_publish_count, waiter_retention_class_id, target_kind, fact_kind)
        VALUES (p_task, p_waiter, p_step, p_value, p_seen, 3, 1, 3)
        ON CONFLICT (target_id, fact_kind, value_name_id, waiter_run_id)
        DO UPDATE SET waiter_step_seq = excluded.waiter_step_seq, seen_publish_count = excluded.seen_publish_count;
        v := 'waiting (one waiter row)';
    END IF;
    PERFORM pg_sleep(p_hold);
    RETURN v;
END $$;

-- The change-waiter pass: the oldest notices; per notice its waiter rows, S of each waiter
-- run, the rows deleted and one inbox item of kind 5 each; the notice deleted only by a statement that states that no
-- waiter row of its fact is left.
CREATE FUNCTION z57_pass(p_notices int, p_waiters int) RETURNS text LANGUAGE plpgsql AS $$
DECLARE v_notice record; v_waiter record; v_items int := 0; v_deleted int := 0; v_n int;
BEGIN
    FOR v_notice IN SELECT target_id, fact_kind, value_name_id FROM perennial_run_change_notices
                    ORDER BY noticed_at, target_id LIMIT p_notices LOOP
        FOR v_waiter IN SELECT w.waiter_run_id FROM perennial_run_change_waiters w
                        WHERE w.target_id = v_notice.target_id AND w.fact_kind = v_notice.fact_kind
                          AND w.value_name_id = v_notice.value_name_id
                        ORDER BY perennial_workflow_run_lock_key(w.waiter_run_id) LIMIT p_waiters LOOP
            PERFORM pg_advisory_xact_lock_shared(1213354823, perennial_workflow_run_lock_key(v_waiter.waiter_run_id));
            DELETE FROM perennial_run_change_waiters
            WHERE target_id = v_notice.target_id AND fact_kind = v_notice.fact_kind
              AND value_name_id = v_notice.value_name_id AND waiter_run_id = v_waiter.waiter_run_id;
            INSERT INTO perennial_workflow_run_inbox (workflow_run_id, seq, other_run_id, kind, fact_kind)
            VALUES (v_waiter.waiter_run_id, nextval('perennial_workflow_run_inbox_seq'), v_notice.target_id, 5,
                    v_notice.fact_kind);
            v_items := v_items + 1;
        END LOOP;
        DELETE FROM perennial_run_change_notices n
        WHERE n.target_id = v_notice.target_id AND n.fact_kind = v_notice.fact_kind
          AND n.value_name_id = v_notice.value_name_id
          AND NOT EXISTS (SELECT 1 FROM perennial_run_change_waiters w
                          WHERE w.target_id = n.target_id AND w.fact_kind = n.fact_kind
                            AND w.value_name_id = n.value_name_id);
        GET DIAGNOSTICS v_n = ROW_COUNT;
        v_deleted := v_deleted + v_n;
    END LOOP;
    RETURN 'items ' || v_items || '; notices deleted ' || v_deleted;
END $$;

------------------------------------------------------------------------------------------------------------------------
-- ,: schedules, hook targets, sweep marks
------------------------------------------------------------------------------------------------------------------------

-- A schedule command's lookup of its name: no name row: SCHEDULE_NOT_REGISTERED; a name row with no definition
-- row: SCHEDULE_WAS_REMOVED (no path deletes a name row); else the definition's owner.
CREATE FUNCTION z57_schedule_lookup(p_name text) RETURNS text LANGUAGE sql STABLE AS $$
SELECT CASE WHEN n.schedule_name_id IS NULL THEN 'refused: SCHEDULE_NOT_REGISTERED'
            WHEN d.schedule_name_id IS NULL THEN 'refused: SCHEDULE_WAS_REMOVED'
            ELSE 'found (owner ' || d.owner || ')' END
FROM (SELECT p_name AS name) q
LEFT JOIN perennial_schedule_names n ON n.name = q.name
LEFT JOIN perennial_schedule_definitions d ON d.schedule_name_id = n.schedule_name_id
$$;

-- The state row of a schedule (firing state 1), as a registration or a create writes it.
CREATE FUNCTION z57_schedule_state(p_name_id int) RETURNS void LANGUAGE sql AS $$
INSERT INTO perennial_schedule_state (schedule_name_id, next_fire_at, last_fire_at, resumed_at, paused_at,
    last_fire_subject_id, pause_command_id, fire_count, skipped_since_fire, firing_state, config_hash, updated_at,
    fire_deferred)
VALUES (p_name_id, perennial_now() - interval '1 second', NULL, NULL, NULL, NULL, NULL, 0, 0, 1,
        sha256('\x00'::bytea), perennial_now(), false);
$$;

-- The pause of a schedule: the state row FOR UPDATE first; firing
-- state 2 with paused_at and the command id; the operator command row (kind 14). A paused schedule answers
-- AlreadyInTargetState.
CREATE FUNCTION z57_schedule_pause(p_name_id int, p_command uuid, p_hold float DEFAULT 0) RETURNS text
LANGUAGE plpgsql AS $$
DECLARE v_state smallint;
BEGIN
    SELECT firing_state INTO v_state FROM perennial_schedule_state WHERE schedule_name_id = p_name_id FOR UPDATE;
    IF NOT FOUND THEN RETURN 'refused: SCHEDULE_NOT_REGISTERED'; END IF;
    IF v_state = 2 THEN RETURN 'AlreadyInTargetState'; END IF;
    UPDATE perennial_schedule_state SET firing_state = 2, paused_at = perennial_now(), pause_command_id = p_command,
        updated_at = perennial_now() WHERE schedule_name_id = p_name_id;
    INSERT INTO perennial_operator_commands (command_id, applied_at, subject_number, kind, answer, operator_reason)
    VALUES (p_command, perennial_now(), p_name_id, 14, 1, 'pause');
    PERFORM pg_sleep(p_hold);
    RETURN 'paused';
END $$;

CREATE FUNCTION z57_schedule_resume(p_name_id int, p_command uuid) RETURNS text LANGUAGE plpgsql AS $$
BEGIN
    UPDATE perennial_schedule_state SET firing_state = 1, paused_at = NULL, pause_command_id = NULL,
        resumed_at = perennial_now(), updated_at = perennial_now()
    WHERE schedule_name_id = p_name_id AND firing_state = 2;
    IF NOT FOUND THEN RETURN 'AlreadyInTargetState'; END IF;
    INSERT INTO perennial_operator_commands (command_id, applied_at, subject_number, kind, answer, operator_reason)
    VALUES (p_command, perennial_now(), p_name_id, 15, 1, 'resume');
    RETURN 'resumed';
END $$;

-- A fire (2.12): the state row FOR UPDATE as its first row; the firing state is read from the locked row (after a
-- wait, PostgreSQL returns the newest version of the row), so a pause that committed while the fire waited is seen. A
-- paused schedule fires nothing and counts the fire time as skipped; else one task run of task 1 and its entry.
CREATE FUNCTION z57_fire(p_name_id int, p_hold float DEFAULT 0) RETURNS text LANGUAGE plpgsql AS $$
DECLARE s perennial_schedule_state%ROWTYPE; v_id uuid := uuidv7();
BEGIN
    SELECT * INTO s FROM perennial_schedule_state WHERE schedule_name_id = p_name_id FOR UPDATE;
    IF s.firing_state = 2 THEN
        UPDATE perennial_schedule_state SET skipped_since_fire = skipped_since_fire + 1, next_fire_at = perennial_now()
            + interval '1 minute', updated_at = perennial_now() WHERE schedule_name_id = p_name_id;
        PERFORM pg_sleep(p_hold);
        RETURN 'paused: no run (skipped ' || (s.skipped_since_fire + 1) || ')';
    END IF;
    INSERT INTO perennial_task_runs (id, request_digest, sent_at, due_at, task_name_id, route_id, options_id,
        schedule_name_id, skipped_before, priority, max_attempts, retention_class_id, origin, fired_by, invocation, input)
    VALUES (v_id, md5(v_id::text)::uuid, perennial_now(), perennial_now(), 1, 1, 1, p_name_id, s.skipped_since_fire, 50, 3,
            1, 2, 1, 1, '\x00');
    INSERT INTO perennial_attempt_queue (task_run_id, due_at, route_id, task_name_id, priority, state, attempt, claims,
        origin, suspect_count, retention_class_id)
    VALUES (v_id, perennial_now(), 1, 1, 50, 1, 1, 0, 2, 0, 1);
    PERFORM z57_feed1(1::smallint, v_id, NULL, 2::smallint, 1);
    UPDATE perennial_schedule_state SET last_fire_at = perennial_now(), last_fire_subject_id = v_id,
        fire_count = fire_count + 1, skipped_since_fire = 0, next_fire_at = perennial_now() + interval '1 minute',
        updated_at = perennial_now() WHERE schedule_name_id = p_name_id;
    PERFORM pg_sleep(p_hold);
    RETURN 'fired one run';
END $$;

-- the version that an end hook's workflow target starts: the hook target row's workflow_version_id (the
-- newest registered version of its workflow).
CREATE FUNCTION z57_hook_run_version(p_target int) RETURNS int LANGUAGE sql STABLE AS $$
SELECT workflow_version_id FROM perennial_hook_targets WHERE hook_target_id = p_target AND kind = 2
$$;

-- The sweep of applied caller commands: it deletes past the window and
-- raises its own mark, never lowers it.
CREATE FUNCTION z57_sweep_caller_commands(p_below timestamptz) RETURNS text LANGUAGE plpgsql AS $$
DECLARE v_n int;
BEGIN
    DELETE FROM perennial_caller_commands WHERE applied_at < p_below;
    GET DIAGNOSTICS v_n = ROW_COUNT;
    UPDATE perennial_sweep_marks SET deleted_below = greatest(deleted_below, p_below) WHERE record_kind = 1;
    RETURN 'deleted ' || v_n || '; mark ' || (SELECT deleted_below FROM perennial_sweep_marks WHERE record_kind = 1);
END $$;

------------------------------------------------------------------------------------------------------------------------
-- : perennial_limit_wait_cycle and the registration
------------------------------------------------------------------------------------------------------------------------

-- The function, unchanged (the joins of read every version ever registered), under the name z56_... for the
-- comparison of case (a).
CREATE FUNCTION z56_limit_wait_cycle() RETURNS text LANGUAGE sql STABLE AS $$
WITH RECURSIVE
defs AS (
    SELECT 1 AS dk, task_name_id AS did, run_limit_id, run_limit_scope FROM perennial_task_names
    UNION ALL
    SELECT 2, workflow_version_id, run_limit_id, run_limit_scope FROM perennial_workflow_versions),
edges AS (
    SELECT 2 AS fk, w.workflow_version_id AS fid, 1 AS tk, w.target_id AS tid, w.edge_kind
    FROM perennial_workflow_version_waits w WHERE w.target_kind = 1
    UNION ALL
    SELECT 2, w.workflow_version_id, 2, v.workflow_version_id, w.edge_kind
    FROM perennial_workflow_version_waits w JOIN perennial_workflow_versions v ON v.workflow_id = w.target_id
    WHERE w.target_kind = 2),
reach AS (
    SELECT d.run_limit_id AS from_limit, e.tk, e.tid, (e.edge_kind = 1) AS all_create
    FROM defs d JOIN edges e ON e.fk = d.dk AND e.fid = d.did WHERE d.run_limit_id IS NOT NULL
    UNION
    SELECT r.from_limit, e.tk, e.tid, (r.all_create AND e.edge_kind = 1)
    FROM reach r JOIN edges e ON e.fk = r.tk AND e.fid = r.tid),
limit_edges AS (
    SELECT r.from_limit AS a, d.run_limit_id AS b, bool_and(r.all_create AND d.run_limit_scope = 3) AS safe
    FROM reach r JOIN defs d ON d.dk = r.tk AND d.did = r.tid
    WHERE d.run_limit_id IS NOT NULL GROUP BY 1, 2),
lreach AS (
    SELECT b AS start_limit, b AS node FROM limit_edges WHERE NOT safe
    UNION
    SELECT l.start_limit, e.b FROM lreach l JOIN limit_edges e ON e.a = l.node)
SELECT string_agg(format('%s -> %s', la.name, lb.name), '; ' ORDER BY la.name, lb.name)
FROM limit_edges e JOIN lreach l ON l.start_limit = e.b AND l.node = e.a
JOIN perennial_run_limits la ON la.run_limit_id = e.a JOIN perennial_run_limits lb ON lb.run_limit_id = e.b
WHERE NOT e.safe
$$;

-- The registries of the cycle cases: limits L1 (11) and L2 (12), both WAIT and scope 1 (one key: not
-- tree-safe); workflow B (11, durable) with (111, limit L1, retired: not the newest) and (112, no limit, the
-- newest); workflow A (10, durable) with (110, limit L2). The registration order is B, B, A. B has an
-- edge of kind 1 to workflow A with lowest_target_version 1. A gets its edge to workflow B by the case: kind 1 with lowest_target_version 2 (B was the newest
-- version of B when A registered), or kind 2 (no lowest version: an observed run can be of any version).
CREATE FUNCTION z57_cycle_base(p_edge_kind smallint) RETURNS void LANGUAGE sql AS $$
INSERT INTO perennial_run_limits VALUES (11, 1, NULL, 1, 'L1', NULL, 1, 1), (12, 1, NULL, 1, 'L2', NULL, 1, 1);
INSERT INTO perennial_workflows VALUES (10, 2, 'cycle.A'), (11, 2, 'cycle.B');
INSERT INTO perennial_workflow_versions (workflow_version_id, workflow_id, run_limit_id, wake_up_queue_id,
    wake_up_priority, version, execution_mode, run_limit_scope, hook_target_ids,
    run_deadline_kind, registered_at, retention_class_id)
VALUES (111, 11, 11, 2, 50, 1, 2, 1, NULL, 2, perennial_now(), 3), (112, 11, NULL, 2, 50, 2, 2, NULL, NULL, 2, perennial_now(), 3),
       (110, 10, 12, 2, 50, 1, 2, 1, NULL, 2, perennial_now(), 3);
INSERT INTO perennial_workflow_version_waits (workflow_version_id, target_id, edge_kind, target_kind, lowest_target_version)
VALUES (111, 10, 1, 2, 1), (110, 11, p_edge_kind, 2, CASE WHEN p_edge_kind = 1 THEN 2::smallint END);
-- worker 1 serves the newest version of each workflow
INSERT INTO perennial_worker_workflow_versions (workflow_version_id, worker_id) VALUES (110, 1), (112, 1);
$$;

-- A worker's registration: the registry order lock (alone in its transaction), its versions written, the
-- cycle check read after the writes; a result that is not NULL refuses the registration and rolls back its rows (a
-- subtransaction here).
CREATE FUNCTION z57_register_worker(p_worker int, p_versions int[], p_hold float DEFAULT 0) RETURNS text
LANGUAGE plpgsql AS $$
DECLARE v text;
BEGIN
    PERFORM pg_advisory_xact_lock(1213354829, 0);
    BEGIN
        INSERT INTO perennial_worker_workflow_versions (workflow_version_id, worker_id)
        SELECT unnest(p_versions), p_worker ON CONFLICT DO NOTHING;
        v := perennial_limit_wait_cycle();
        IF v IS NOT NULL THEN
            RAISE EXCEPTION USING ERRCODE = 'P0001', MESSAGE = 'RUN_LIMIT_WAIT_CYCLE: ' || v;
        END IF;
    EXCEPTION WHEN raise_exception THEN
        GET STACKED DIAGNOSTICS v = MESSAGE_TEXT;
        PERFORM pg_sleep(p_hold);
        RETURN 'refused: ' || v;
    END;
    PERFORM pg_sleep(p_hold);
    RETURN 'registered';
END $$;

-- The registration of a new version by worker 1, which serves it: the registry order lock, the version row and its edges to workflows
-- (an edge of kind 1 stores lowest_target_version: the newest version of the target other than this new version,
-- read under the lock; 1 when the target has no version), then the cycle check; a refusal rolls the rows back.
CREATE FUNCTION z57_register_version(p_version int, p_workflow int, p_number smallint, p_limit int,
                                     p_edges int[], p_edge_kind smallint, p_hold float DEFAULT 0) RETURNS text
LANGUAGE plpgsql AS $$
DECLARE v text;
BEGIN
    PERFORM pg_advisory_xact_lock(1213354829, 0);
    BEGIN
        INSERT INTO perennial_workflow_versions (workflow_version_id, workflow_id, run_limit_id, wake_up_queue_id,
            wake_up_priority, version, execution_mode, run_limit_scope, hook_target_ids, run_deadline_kind, registered_at, retention_class_id)
        VALUES (p_version, p_workflow, p_limit, 2, 50, p_number, 2, CASE WHEN p_limit IS NOT NULL THEN 1 END, NULL, 2, perennial_now(), 3);
        INSERT INTO perennial_workflow_version_waits (workflow_version_id, target_id, edge_kind, target_kind,
            lowest_target_version)
        SELECT p_version, t.target_id, p_edge_kind, 2,
               CASE WHEN p_edge_kind = 1 THEN
                   (SELECT coalesce(max(wv.version), 1)::smallint FROM perennial_workflow_versions wv
                    WHERE wv.workflow_id = t.target_id AND wv.workflow_version_id <> p_version) END
        FROM unnest(p_edges) AS t(target_id);
        INSERT INTO perennial_worker_workflow_versions (workflow_version_id, worker_id) VALUES (p_version, 1);
        v := perennial_limit_wait_cycle();
        IF v IS NOT NULL THEN
            RAISE EXCEPTION USING ERRCODE = 'P0001', MESSAGE = 'RUN_LIMIT_WAIT_CYCLE: ' || v;
        END IF;
    EXCEPTION WHEN raise_exception THEN
        GET STACKED DIAGNOSTICS v = MESSAGE_TEXT;
        PERFORM pg_sleep(p_hold);
        RETURN 'refused: ' || v;
    END;
    PERFORM pg_sleep(p_hold);
    RETURN 'registered';
END $$;

-- A root start of a run of a version (2.7.0; no registry lock): the run row (open) and its wake-up entry.
CREATE FUNCTION z57_start_version(p_id uuid, p_version int, p_hold float DEFAULT 0) RETURNS text LANGUAGE plpgsql AS $$
BEGIN
    PERFORM z57_run(p_id, 2::smallint, p_version, 4);
    PERFORM pg_sleep(p_hold);
    RETURN 'started a run of version ' || p_version;
END $$;
