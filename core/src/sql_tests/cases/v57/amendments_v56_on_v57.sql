-- copy of amendments_v56.sql: the path statements are paths_v57_lib.sql and paths_v57_part.sql (
-- form: the attempt queue and the wake-up queue, no xact_id where removed it and a feed group row with every insert of a feed fact, the schedule state by schedule_name_id with its firing state, the hook target version, the codes); the cases whose answer changes are
-- marked ''; a case of a removed mechanism shows the removal. Run after, v57_setup.sql
-- and v57_compat.sql.
-- The cases of the amendments: run on and
-- v56_setup.sql. The statements are in paths_v56_new.sql and in the case functions below;
-- each case prints "CHECK ok <label>" or stops the file. Sections: K the two key windows and the key replays (
-- ); H held keyed calls; C the close; W change waits; I the refusal by invocation;
-- E the end request signal; F the fire content check; M the version move (
-- ); D the deadline scope; S the code schedules of a registration; O the outbox answer read;
-- U the due time maximum; T the clock functions; Q the deadline pass of a paused queue; R the run
-- limit order with the three lists; X a recorded command. The races of these mechanisms are the
-- two-session demonstrations to.
\set ON_ERROR_STOP on
\set VERBOSITY terse
\ir paths_v56_new_on_v57.sql
-- a test view of the entries of both queue tables, read by the check expressions that name an entry by
-- its run id alone (never by a path statement: every path statement names its table).
CREATE VIEW bench_entries AS
SELECT task_run_id AS subject_id, 1::smallint AS kind, workflow_run_id, limit_key_digest, due_at, arrives_at, lease_until,
       claimed_at, parked_at, claim_generation, limit_wait_seq, begun_at, stop_requested_at, deadline, route_id, worker_id,
       task_name_id, run_limit_id, priority, state, attempt, claims, origin, suspect_count, stop_cause, retention_class_id,
       queue_stripe, cluster_stripe
FROM perennial_attempt_queue
UNION ALL
SELECT workflow_run_id, 2::smallint, NULL::uuid, limit_key_digest, due_at, arrives_at, NULL::timestamptz, claimed_at,
       parked_at, claim_generation, limit_wait_seq, NULL::timestamptz, NULL::timestamptz, deadline, route_id, worker_id,
       NULL::integer, run_limit_id, priority, state, NULL::smallint, NULL::smallint, NULL::smallint, NULL::smallint,
       NULL::smallint, retention_class_id, queue_stripe, cluster_stripe
FROM perennial_wake_up_queue;
SELECT y56_registry();

CREATE FUNCTION y56_check(p_label text, p_ok boolean) RETURNS text LANGUAGE plpgsql AS $$
BEGIN
    IF p_ok IS NOT TRUE THEN
        RAISE EXCEPTION 'CHECK FAILED %', p_label;
    END IF;
    RETURN 'CHECK ok ' || p_label;
END $$;

-- one key window, keep. A keyed call at the database time p_at: the key row decides. Inside
-- keep after the end, the same request answers KEY_REPLAYED and another request refuses KEY_CONFLICT; after it, a keyed
-- call makes a new run and moves the key. The key replay table of is gone: with one window the key never
-- moves while the replay of its run is open.
CREATE FUNCTION y56_key_call(p_key uuid, p_digest uuid, p_keep interval, p_unused interval,
                             p_at timestamptz DEFAULT perennial_now()) RETURNS text LANGUAGE plpgsql AS $$
DECLARE
    k record;
    v_end timestamptz;
    v_new uuid := uuidv7();
BEGIN
    SELECT * INTO k FROM perennial_idempotency_keys WHERE key_digest = p_key FOR UPDATE;
    IF NOT FOUND THEN
        INSERT INTO perennial_idempotency_keys (key_digest, subject_id, request_digest, expires_at, keep, subject_kind,
            state, end_kind)
        VALUES (p_key, v_new, p_digest, NULL, p_keep, 1, 1, NULL);
        RETURN 'new run ' || v_new;
    END IF;
    IF k.state = 1 THEN
        RETURN CASE WHEN k.request_digest = p_digest THEN 'KEY_REPLAYED ' || k.subject_id || ' (open)'
                    ELSE 'KEY_CONFLICT' END;
    END IF;
    v_end := k.expires_at - k.keep;
    IF p_at < v_end + k.keep THEN
        RETURN CASE WHEN k.request_digest = p_digest THEN 'KEY_REPLAYED ' || k.subject_id || ' end ' || k.end_kind
                    ELSE 'KEY_CONFLICT' END;
    END IF;
    UPDATE perennial_idempotency_keys SET subject_id = v_new, request_digest = p_digest, expires_at = NULL,
        keep = p_keep, state = 1, end_kind = NULL
    WHERE key_digest = p_key;
    RETURN 'new run ' || v_new || ' (key moved)';
END $$;

-- K: the end of the key's run at p_ended_at (2.1.4: the end writes the end kind and the expiry, the end plus keep)
CREATE FUNCTION y56_key_end(p_key uuid, p_end smallint, p_ended_at timestamptz) RETURNS void LANGUAGE sql AS $$
UPDATE perennial_idempotency_keys SET state = 2, end_kind = p_end, expires_at = p_ended_at + keep
WHERE key_digest = p_key AND state = 1;
$$;

\echo '== K: one key window'
SELECT md5('k1')::uuid AS k1, md5('A')::uuid AS da, md5('B')::uuid AS db \gset
SELECT y56_check('K0 a first keyed call makes a run', y56_key_call(:'k1', :'da', '7 days', '0', perennial_now()) LIKE 'new run %');
SELECT y56_key_end(:'k1', 2::smallint, perennial_now() - interval '1 hour');
SELECT y56_check('K1 the same request inside keep answers KEY_REPLAYED with its end kind (failed)',
    y56_key_call(:'k1', :'da', '7 days', '0') LIKE 'KEY_REPLAYED % end 2');
SELECT y56_check('K2 expires_at is the end plus keep (one window)',
    (SELECT expires_at BETWEEN perennial_now() - interval '1 hour' + interval '7 days' - interval '1 minute'
                           AND perennial_now() - interval '1 hour' + interval '7 days'
     FROM perennial_idempotency_keys WHERE key_digest = :'k1'));
SELECT y56_check('K3 another request inside keep refuses KEY_CONFLICT (the refusal window is the replay window, a refuse window of 0 moved the key)',
    y56_key_call(:'k1', :'db', '1 day', '1 day') = 'KEY_CONFLICT');
SELECT y56_check('K4, K5, K6, K9 removed: the key replay table of is gone; with one window the key does not move while its replay is open (K3)',
    to_regclass('perennial_idempotency_key_replays') IS NULL
    AND NOT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = 'perennial_idempotency_keys'::regclass
                    AND attname IN ('replays_for', 'refuses_others_for', 'window_kind') AND NOT attisdropped));
SELECT md5('k2')::uuid AS k2 \gset
SELECT y56_key_call(:'k2', :'da', '1 day', '0', perennial_now()) IS NOT NULL AS made \gset
SELECT y56_key_end(:'k2', 1::smallint, perennial_now() - interval '2 days');
SELECT y56_check('K7 the same request after keep (1 day): no replay, a new run, the key moved',
    y56_key_call(:'k2', :'da', '1 day', '0') LIKE 'new run % (key moved)');
SELECT md5('k3')::uuid AS k3 \gset
SELECT y56_key_call(:'k3', :'da', '1 day', '0') IS NOT NULL AS made \gset
SELECT y56_key_end(:'k3', 3::smallint, perennial_now() - interval '2 days');
SELECT y56_check('K8 another request after keep: a new run, the key moved',
    y56_key_call(:'k3', :'db', '1 day', '0') LIKE 'new run % (key moved)');

\echo '== H: held keyed calls of a caller transaction'
SELECT uuidv7() AS c1, md5('hk')::uuid AS hk \gset
SELECT y56_held_send(:'c1', :'hk', :'da');
SELECT y56_check('a held keyed send writes one queued caller command row and no key row before the apply',
    (SELECT count(*) = 1 FROM perennial_caller_commands WHERE command_id = :'c1' AND state = 1 AND kind = 3)
    AND NOT EXISTS (SELECT 1 FROM perennial_idempotency_keys WHERE key_digest = :'hk'));
SELECT y56_relay_apply() AS h2 \gset
SELECT y56_check('the relay applies it: a new run with the command id, answer stored',
    :'h2' LIKE 'applied: a new run%'
    AND EXISTS (SELECT 1 FROM perennial_task_runs WHERE id = :'c1')
    AND (SELECT state = 2 AND answer = 1 AND payload IS NULL FROM perennial_caller_commands WHERE command_id = :'c1'));
SELECT uuidv7() AS c2 \gset
SELECT y56_held_send(:'c2', :'hk', :'da');
SELECT y56_relay_apply() AS h3 \gset
SELECT y56_check('a second held call of the same request: KeyReplayed, no run',
    :'h3' LIKE 'KeyReplayed%' AND NOT EXISTS (SELECT 1 FROM perennial_task_runs WHERE id = :'c2'));
SELECT uuidv7() AS c3 \gset
SELECT y56_held_send(:'c3', :'hk', :'db');
SELECT y56_relay_apply() AS h4 \gset
SELECT y56_check('a held call of another request: refused at apply, KEY_CONFLICT stored (answer 3), no run',
    :'h4' LIKE 'refused at apply: KEY_CONFLICT%'
    AND (SELECT answer = 3 FROM perennial_caller_commands WHERE command_id = :'c3')
    AND NOT EXISTS (SELECT 1 FROM perennial_task_runs WHERE id = :'c3'));

\echo '== C: the close of a range'
INSERT INTO perennial_partition_ranges (lower_id, upper_id, closed_at, dropped_at, range_id, retention_class_id, state) VALUES ('f0000001-0000-7000-8000-000000000000', 'f0000002-0000-7000-8000-000000000000', NULL, NULL, 201, 1, 1);
SELECT y56_check('C1 a try with no open creator closes the range', y56_close(201, true) = 'closed');
SELECT y56_check('C2 an admission after the close is refused', y56_admit(201) = 'refused: range not open');

\echo '== W: change waits'
SELECT uuidv7() AS w, uuidv7() AS w2, uuidv7() AS x \gset
SELECT y56_run(:'w'); SELECT y56_run(:'w2'); SELECT y56_run(:'x');
SELECT y56_check('a state wait whose token is past answers at once (no row)',
    y56_register(:'w', 3, :'x', 2::smallint, 2::smallint, 0, 2::smallint) LIKE 'answered: StateChanged%');
SELECT y56_check('a state wait with the current state as token waits (one row)',
    y56_register(:'w', 4, :'x', 2::smallint, 2::smallint, 0, 1::smallint) = 'waiting (one waiter row)');
SELECT y56_register(:'w', 6, :'x', 2::smallint, 2::smallint, 0, 1::smallint) AS w3 \gset
SELECT y56_check('the same member registered again updates the row (a loop adds no row)',
    :'w3' = 'waiting (one waiter row)'
    AND (SELECT count(*) = 1 AND max(waiter_step_seq) = 6 FROM perennial_run_change_waiters WHERE target_id = :'x'));
SELECT y56_register(:'w2', 4, :'x', 2::smallint, 3::smallint, 1, NULL, 0);
SELECT y56_register(:'w2', 4, :'x', 2::smallint, 1::smallint);
SELECT y56_check('E1 writes one notice per fact group that has a waiter (end, state, published value 1)',
    y56_e1(:'x') LIKE '%notices written 3%');
SELECT y56_check('a pass of one waiter per notice delivers 3 items and deletes the 3 notices',
    y56_pass(16, 1) = 'items 3; notices deleted 3; notices kept 0');
SELECT uuidv7() AS x2 \gset
SELECT y56_run(:'x2');
SELECT y56_register(:'w', 8, :'x2', 2::smallint, 2::smallint, 0, 1::smallint);
SELECT y56_register(:'w2', 8, :'x2', 2::smallint, 2::smallint, 0, 1::smallint);
SELECT y56_set_state(:'x2', 2::smallint);
SELECT y56_check('CHANGE_WAITER_BATCH 1 with two waiters: the notice stays (one waiter row left)',
    y56_pass(16, 1) = 'items 1; notices deleted 0; notices kept 1');
SELECT y56_check('the next pass delivers the second and deletes the notice',
    y56_pass(16, 1) = 'items 1; notices deleted 1; notices kept 0');
SELECT y56_check('the inbox items of kind 5 carry the fact', (SELECT count(*) = 2 FROM perennial_workflow_run_inbox
    WHERE other_run_id = :'x2' AND kind = 5 AND fact_kind = 2));
SELECT y56_register(:'w', 9, :'x2', 2::smallint, 2::smallint, 0, 2::smallint) IS NOT NULL AS w9a \gset
SELECT y56_e1(:'w') IS NOT NULL AS w9b \gset
SELECT y56_check('the waiter''s E1 deletes its own rows', NOT EXISTS (SELECT 1 FROM perennial_run_change_waiters WHERE waiter_run_id = :'w'));

\echo '== I: a wait on a task run that runs inside a wake-up'
SELECT uuidv7() AS i2, uuidv7() AS i3, uuidv7() AS t1 \gset
SELECT y56_task(:'i2', 2::smallint, :'x'); SELECT y56_task(:'i3', 3::smallint, :'x'); SELECT y56_task(:'t1');
SELECT y56_check('I1 an inline step task run: refused by its invocation',
    y56_register(:'w2', 10, :'i2', 1::smallint, 1::smallint) LIKE 'refused: WAIT_TARGET_RUNS_INSIDE_A_WAKE_UP%');
SELECT y56_check('I2 a database step task run: refused by its invocation',
    y56_register(:'w2', 11, :'i3', 1::smallint, 1::smallint) LIKE 'refused: WAIT_TARGET_RUNS_INSIDE_A_WAKE_UP%');
SELECT y56_check('I3 a queued task run waits (one row)', y56_register(:'w2', 12, :'t1', 1::smallint, 1::smallint)
    = 'waiting (one waiter row)');
SELECT y56_check('I4 a queued task run that ended answers at once', y56_end_task(:'t1') IS NOT NULL
    AND y56_register(:'w2', 13, :'t1', 1::smallint, 1::smallint) = 'answered: RunEnded');

\echo '== E: the end request signal'
SELECT uuidv7() AS r, uuidv7() AS g \gset
SELECT y56_run(:'r'); SELECT y56_run(:'g', 1::smallint, 1::smallint);
SELECT y56_check('E1 a request is one signal of the reserved name, buffered with no open wait',
    y56_request_end(:'r', '1 minute', uuidv7()) = 'EndRequestRecorded (buffered)');
SELECT y56_check('E2 a second request (another command id) answers EndAlreadyRequested',
    y56_request_end(:'r', '1 hour', uuidv7()) = 'EndAlreadyRequested');
SELECT y56_check('E3 the window was not moved by the second request', (SELECT end_window_ends_at < perennial_now() + interval '2 minutes'
    FROM perennial_workflow_runs WHERE id = :'r'));
SELECT y56_check('E4 the end request digest has its own domain: a user dedup key of the same text has another digest',
    md5('end request|' || :'r')::uuid <> md5('dedup key|' || :'r')::uuid
    AND md5('end request|' || :'r')::uuid <> md5('request id|' || :'r')::uuid);
SELECT y56_request_end(:'g', '1 minute', uuidv7()) AS e5 \gset
SELECT y56_check('E5 a graph run refuses the request; no window, no signal', :'e5'
    = 'refused: RUN_OF_ANOTHER_DEFINITION' AND (SELECT end_window_ends_at IS NULL FROM perennial_workflow_runs WHERE id = :'g')
    AND NOT EXISTS (SELECT 1 FROM perennial_workflow_run_signals WHERE workflow_run_id = :'g'));
SELECT y56_check('E6 the request woke the durable run by inbox kind 2 (no command code of its own); the graph run has no item',
    (SELECT count(*) = 1 FROM perennial_workflow_run_inbox WHERE workflow_run_id IN (:'r', :'g') AND kind = 2)
    AND NOT EXISTS (SELECT 1 FROM perennial_workflow_run_inbox WHERE command = 11));
SELECT y56_check('E7 the payload digest is stored for the dedup compare', (SELECT bool_and(payload_digest IS NOT NULL)
    FROM perennial_workflow_run_signals WHERE workflow_run_id IN (:'r', :'g')));

\echo '== F: the content check of a fire time'
CREATE FUNCTION y56_fire_id(p_schedule int, p_time timestamptz) RETURNS uuid LANGUAGE sql IMMUTABLE AS $$
    SELECT (substr(h, 1, 8) || '-' || substr(h, 9, 4) || '-7' || substr(m, 1, 3) || '-8' || substr(m, 4, 3) || '-'
            || substr(m, 7, 12))::uuid
    FROM (SELECT lpad(to_hex((extract(epoch FROM p_time) * 1000)::bigint), 12, '0') AS h,
                 md5(p_schedule::text || '|' || p_time::text) AS m) s
$$;
-- the fire of one fire time (2.12): the probe of the fixed id; found: compare the request digest
CREATE FUNCTION y56_fire_time(p_schedule int, p_time timestamptz, p_by smallint) RETURNS text LANGUAGE plpgsql AS $$
DECLARE
    d record;
    v_id uuid := y56_fire_id(p_schedule, p_time);
    v_found uuid;
BEGIN
    SELECT * INTO d FROM perennial_schedule_definitions WHERE schedule_name_id = p_schedule;
    SELECT request_digest INTO v_found FROM perennial_task_runs WHERE id = v_id;
    IF FOUND THEN
        IF v_found = d.request_digest THEN
            RETURN 'SlotAlreadyFired (no write)';
        END IF;
        IF p_by = 2 THEN
            RETURN 'refused: FireTimeTakenByAnotherRun (nothing written)';
        END IF;
        WITH feed_w AS (INSERT INTO perennial_schedule_fire_refusals (fire_time, refused_at, schedule_name_id, skipped_before, refusal_cause) VALUES (p_time, perennial_now(), p_schedule, 0, 5)
        ON CONFLICT (schedule_name_id, fire_time) DO NOTHING RETURNING NULL::uuid AS feed_subject, fire_time AS feed_at)
INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) SELECT pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'), count(*)::smallint, string_agg(perennial_feed_event(10::smallint, feed_subject, NULL, NULL, NULL, NULL, feed_at, NULL, NULL), ''::bytea) FROM feed_w HAVING count(*) > 0;
        RETURN 'refused-fire event, cause 5 FIRE_TIME_TAKEN_BY_ANOTHER_RUN';
    END IF;
    WITH feed_w AS (INSERT INTO perennial_task_runs (id, request_digest, sent_at, due_at, task_name_id, route_id, options_id, priority, max_attempts, retention_class_id, origin, invocation, input, schedule_name_id, skipped_before, fired_by, fire_command_id) VALUES (v_id, d.request_digest, perennial_now(), perennial_now(), 1, 1, 1, 50, 3, 1, 2, 1, d.input, p_schedule, 0,
            p_by, CASE WHEN p_by = 2 THEN uuidv7() END) RETURNING id AS feed_subject, sent_at AS feed_at)
INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) SELECT pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'), count(*)::smallint, string_agg(perennial_feed_event(1::smallint, feed_subject, NULL, NULL, NULL, NULL, feed_at, NULL, NULL), ''::bytea) FROM feed_w HAVING count(*) > 0;
    RETURN 'fired: run with the request digest of the definition';
END $$;
INSERT INTO perennial_schedule_names (schedule_name_id, name) VALUES (7, 'report');
INSERT INTO perennial_schedule_definitions (schedule_name_id, command_id, request_digest, created_at, deadline_after,
    task_name_id, workflow_id, catch_up, priority, retention_class_id, owner, target_kind, input, pattern, time_zone)
VALUES (7, uuidv7(), md5('task 1|input A')::uuid, perennial_now(), NULL, 1, NULL, 1, 50, 1, 2, 1,
        '\x01aa'::bytea, '0 * * * *', 'UTC');
SELECT date_trunc('hour', perennial_now()) AS ft \gset
SELECT y56_check('F1 the first fire of a fire time makes the run with the definition''s request digest (the input bytes are opaque)',
    y56_fire_time(7, :'ft', 1::smallint) LIKE 'fired:%');
SELECT y56_check('F2 a second fire of the same content: SlotAlreadyFired, no write', y56_fire_time(7, :'ft', 1::smallint)
    = 'SlotAlreadyFired (no write)');
UPDATE perennial_schedule_definitions SET request_digest = md5('task 1|input B')::uuid, input = '\x01bb' WHERE schedule_name_id = 7;
SELECT y56_check('F3 a fire_slot of a new definition (another request digest) on the same fire time: refused, nothing written',
    y56_fire_time(7, :'ft', 2::smallint) = 'refused: FireTimeTakenByAnotherRun (nothing written)');
SELECT y56_fire_time(7, :'ft', 1::smallint) AS f4 \gset
SELECT y56_check('F4 the scheduler''s fire of it: one refused-fire event of cause 5',
    :'f4' LIKE 'refused-fire event, cause 5%'
    AND (SELECT count(*) = 1 FROM perennial_schedule_fire_refusals WHERE schedule_name_id = 7 AND refusal_cause = 5));

\echo '== M: the version move'
SELECT uuidv7() AS m1, uuidv7() AS mg \gset
SELECT y56_run(:'m1'); SELECT y56_run(:'mg', 1::smallint, 1::smallint);
SELECT y56_check('M1 a graph run: refused', y56_move_command(:'mg', 3, uuidv7()) LIKE 'refused: CallerMistake (a graph%');
SELECT y56_check('M2 a version of another workflow: refused', y56_move_command(:'m1', 1, uuidv7()) LIKE 'refused: CallerMistake (another%');
SELECT y56_move_command(:'m1', 3, uuidv7()) AS m3 \gset
SELECT y56_check('M3 a move records the pending version and wakes the run (inbox command 6; 12)',
    :'m3' = 'VersionMoveRecorded'
    AND EXISTS (SELECT 1 FROM perennial_workflow_run_inbox WHERE workflow_run_id = :'m1' AND command = 6));
SELECT y56_check('M4 the waiting entry moved to the route of the pending version (route 7)',
    (SELECT route_id = 7 FROM perennial_wake_up_queue WHERE workflow_run_id = :'m1'));
SELECT y56_check('M5 a move to the pending version: AlreadyInTargetState', y56_move_command(:'m1', 3, uuidv7()) = 'AlreadyInTargetState');
SELECT y56_move_command(:'m1', 2, uuidv7()) AS m6 \gset
SELECT y56_check('M6 a move to the current version clears the pending move', :'m6'
    = 'CommandApplied (pending move cleared)' AND (SELECT pending_version_id IS NULL FROM perennial_workflow_runs WHERE id = :'m1'));
SELECT y56_check('M7 a repeat of a command id: AlreadyApplied', y56_move_command(:'m1', 3, (SELECT command_id FROM
    perennial_operator_commands WHERE subject_id = :'m1' AND kind = 6 ORDER BY applied_at LIMIT 1)) = 'AlreadyApplied');
-- the version move command is kind 6
SELECT y56_move_command(:'m1', 3, uuidv7());
SELECT y56_e1(:'m1') IS NOT NULL AS m8 \gset
SELECT y56_check('M8 E1 clears a pending move', (SELECT pending_version_id IS NULL AND state = 7 FROM perennial_workflow_runs WHERE id = :'m1'));

\echo '== D: the deadline scope'
CREATE FUNCTION y56_task_deadline(p_id uuid, p_scope smallint) RETURNS void LANGUAGE sql AS $$
WITH feed_w AS (INSERT INTO perennial_task_runs (id, request_digest, sent_at, due_at, deadline, deadline_scope, task_name_id, route_id, options_id, priority, max_attempts, retention_class_id, origin, invocation, input) VALUES (p_id, md5(p_id::text)::uuid, perennial_now(), perennial_now(), perennial_now() + interval '2 seconds', p_scope, 1,
    1, 1, 50, 3, 1, 1, 1, '\x00') RETURNING id AS feed_subject, sent_at AS feed_at)
INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) SELECT pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'), count(*)::smallint, string_agg(perennial_feed_event(1::smallint, feed_subject, NULL, NULL, NULL, NULL, feed_at, NULL, NULL), ''::bytea) FROM feed_w HAVING count(*) > 0;
INSERT INTO perennial_attempt_queue (task_run_id, due_at, deadline, route_id, task_name_id, priority, state, attempt, claims, origin, suspect_count, retention_class_id, worker_id, claim_generation, claimed_at, lease_until) VALUES (p_id, perennial_now(), perennial_now() + interval '2 seconds', 1, 1, 50, 2, 1, 1, 1, 0, 1, 1, 1, perennial_now(),
    perennial_now() + interval '1 minute');
$$;
-- the begin (2.1.3): attempt 1 of a deadline of scope 1 clears the entry's deadline in the same update
CREATE FUNCTION y56_begin(p_id uuid) RETURNS void LANGUAGE sql AS $$
UPDATE perennial_attempt_queue e SET state = 3, begun_at = greatest(perennial_now(), e.claimed_at),
    deadline = CASE WHEN t.deadline_scope = 1 AND e.attempt = 1 THEN NULL ELSE e.deadline END
FROM perennial_task_runs t WHERE e.task_run_id = p_id AND t.id = p_id;
$$;
SELECT uuidv7() AS d1, uuidv7() AS d2 \gset
SELECT y56_task_deadline(:'d1', 1::smallint); SELECT y56_task_deadline(:'d2', 2::smallint);
SELECT y56_begin(:'d1'); SELECT y56_begin(:'d2');
SELECT y56_check('scope 1 (before the first attempt): the begin of attempt 1 cleared the entry''s deadline',
    (SELECT deadline IS NULL FROM bench_entries WHERE subject_id = :'d1'));
SELECT y56_check('scope 2 (before every attempt): the entry keeps its deadline',
    (SELECT deadline IS NOT NULL FROM bench_entries WHERE subject_id = :'d2'));
CREATE FUNCTION y56_refused(p_sql text) RETURNS text LANGUAGE plpgsql AS $$
DECLARE
    v_name text;
BEGIN
    EXECUTE p_sql;
    RETURN 'accepted';
EXCEPTION WHEN check_violation THEN
    GET STACKED DIAGNOSTICS v_name = CONSTRAINT_NAME;
    RETURN v_name;
END $$;
SELECT y56_check('a deadline with no scope is refused by the CHECK deadline_scope',
    y56_refused($q$INSERT INTO perennial_task_runs (id, request_digest, sent_at, due_at, deadline, deadline_scope, task_name_id, route_id, options_id, priority, max_attempts, retention_class_id, origin, invocation, input) VALUES (uuidv7(), uuidv7(), perennial_now(), perennial_now(), perennial_now() + interval '1 hour', NULL, 1, 1, 1, 50,
        3, 1, 1, 1, '\x00')$q$) = 'perennial_task_runs_deadline_scope');

\echo '== S: a registration removes the code schedules that it does not list'
INSERT INTO perennial_schedule_names (schedule_name_id, name) VALUES (8, 'code-a'), (9, 'code-b');
INSERT INTO perennial_schedule_definitions (schedule_name_id, command_id, request_digest, created_at, deadline_after,
    task_name_id, workflow_id, catch_up, priority, retention_class_id, owner, target_kind, input, pattern, time_zone, schedule_set)
VALUES (8, NULL, md5('a')::uuid, perennial_now(), NULL, 1, NULL, 1, NULL, 1, 1, 1, '\x00', '* * * * *', 'UTC', 'set'),
       (9, NULL, md5('b')::uuid, perennial_now(), NULL, 1, NULL, 1, NULL, 1, 1, 1, '\x00', '* * * * *', 'UTC', 'set');
INSERT INTO perennial_schedule_state (schedule_name_id, next_fire_at, last_fire_at, resumed_at, last_fire_subject_id, fire_count, skipped_since_fire, config_hash, updated_at, firing_state, paused_at, pause_command_id, fire_deferred) VALUES ((SELECT n.schedule_name_id FROM perennial_schedule_names n WHERE n.name = 'code-a'), perennial_now(), NULL, NULL, NULL, 0, 0, sha256('a'), perennial_now(), 1, NULL, NULL, false), ((SELECT n.schedule_name_id FROM perennial_schedule_names n WHERE n.name = 'code-b'), perennial_now(), NULL, NULL, NULL, 0, 0, sha256('b'), perennial_now(), 1, NULL, NULL, false);
-- the pause of code-b is the firing state of its state row; the delete of the row removes it
UPDATE perennial_schedule_state SET firing_state = 2, paused_at = perennial_now(), pause_command_id = uuidv7()
WHERE schedule_name_id = 9;
DELETE FROM perennial_schedule_state s USING perennial_schedule_definitions d, perennial_schedule_names n
WHERE n.schedule_name_id = d.schedule_name_id AND s.schedule_name_id = n.schedule_name_id AND d.owner = 1
  AND d.schedule_name_id <> ALL (ARRAY[8]);
DELETE FROM perennial_schedule_definitions d WHERE d.owner = 1 AND d.schedule_name_id <> ALL (ARRAY[8]);
SELECT y56_check('S1 the unlisted code schedule goes with its state row (which holds its pause); the listed one stays',
    (SELECT array_agg(schedule_name_id ORDER BY schedule_name_id) = ARRAY[7, 8] FROM perennial_schedule_definitions)
    AND NOT EXISTS (SELECT 1 FROM perennial_schedule_state WHERE schedule_name_id = (SELECT n.schedule_name_id FROM perennial_schedule_names n WHERE n.name = 'code-b'))
    AND to_regclass('perennial_schedule_pauses') IS NULL);
SELECT y56_check('S2 a data schedule (owner 2) stays, and the name rows stay (no path deletes a name)',
    EXISTS (SELECT 1 FROM perennial_schedule_definitions WHERE schedule_name_id = 7 AND owner = 2)
    AND (SELECT count(*) = 3 FROM perennial_schedule_names WHERE schedule_name_id IN (7, 8, 9)));

\echo '== O: the answer read of an outbox call'
CREATE TABLE app_outbox (command_id uuid PRIMARY KEY, payload bytea NOT NULL);
CREATE FUNCTION y56_call_answer(p_command uuid) RETURNS text LANGUAGE plpgsql AS $$
DECLARE
    v_answer smallint;
BEGIN
    IF NOT pg_try_advisory_xact_lock(1213354830, hashtext(p_command::text)) THEN
        RETURN 'CallNotCommittedYet';
    END IF;
    IF EXISTS (SELECT 1 FROM app_outbox WHERE command_id = p_command) THEN
        RETURN 'CallNotYetApplied';
    END IF;
    SELECT answer INTO v_answer FROM perennial_caller_commands WHERE command_id = p_command;
    IF FOUND THEN
        RETURN 'answer ' || v_answer;
    END IF;
    IF (SELECT deleted_below FROM perennial_sweep_marks WHERE record_kind = 1) <= to_timestamp(('x' || substr(replace(p_command::text,
        '-', ''), 1, 12))::bit(48)::bigint / 1000.0) THEN
        RETURN 'CallNotCommitted';
    END IF;
    RETURN 'RequestRecordLostToRetention';
END $$;
SELECT uuidv7() AS o1, uuidv7() AS o2 \gset
INSERT INTO app_outbox VALUES (:'o1', '\x00');
SELECT y56_check('O1 an outbox row present after the caller''s commit: CallNotYetApplied', y56_call_answer(:'o1') = 'CallNotYetApplied');
DELETE FROM app_outbox WHERE command_id = :'o1';
INSERT INTO perennial_caller_commands (command_id, queued_at, applied_at, kind, state, answer, payload, answer_detail)
VALUES (:'o1', perennial_now(), perennial_now(), 3, 2, 1, NULL, NULL);
SELECT y56_check('O2 applied by the relay (the Perennial row first, then the outbox delete): the stored answer',
    y56_call_answer(:'o1') = 'answer 1');
SELECT y56_check('O3 no outbox row and no Perennial row, an id at or above the sweep mark: CallNotCommitted',
    y56_call_answer(:'o2') = 'CallNotCommitted');
UPDATE perennial_sweep_marks SET deleted_below = perennial_now() + interval '1 hour' WHERE record_kind = 1;
SELECT y56_check('O4 the same below the sweep mark: RequestRecordLostToRetention', y56_call_answer(:'o2') = 'RequestRecordLostToRetention');
UPDATE perennial_sweep_marks SET deleted_below = '-infinity' WHERE record_kind = 1;

\echo '== U: the due time maximum on the database clock'
CREATE FUNCTION y56_due_check(p_due timestamptz) RETURNS text LANGUAGE sql STABLE AS $$
SELECT CASE WHEN p_due > perennial_now() + interval '30 days' THEN 'DUE_TIME_OVER_MAXIMUM' ELSE 'accepted' END
$$;
SELECT y56_check('U1 a due time 29 days away is accepted', y56_due_check(perennial_now() + interval '29 days') = 'accepted');
SELECT y56_check('U2 a due time 31 days away is refused before any write', y56_due_check(perennial_now() + interval '31 days')
    = 'DUE_TIME_OVER_MAXIMUM');

\echo '== T: the clock functions'
SELECT y56_check('T1 the production perennial_now is the transaction time', perennial_now() = now());
SELECT y56_check('T2 perennial_clock_timestamp moves inside a transaction', perennial_clock_timestamp() <= clock_timestamp());
SELECT y56_check('T3 the production bodies are SQL of one SELECT with no FROM (inlined)',
    (SELECT bool_and(prosrc IN ('SELECT pg_catalog.now()', 'SELECT pg_catalog.clock_timestamp()') AND prolang = (SELECT oid FROM pg_language WHERE lanname = 'sql'))
     FROM pg_proc WHERE proname IN ('perennial_now', 'perennial_clock_timestamp')
       AND pronamespace = current_schema()::regnamespace));
-- T3 reads the functions of its own schema ( runs this file in a database whose schema eq
-- holds the test clock of plans_equiv_v57.sql)

\echo '== Q: the deadline pass of a paused queue'
INSERT INTO perennial_queue_pauses (command_id, paused_at, queue_id) VALUES (uuidv7(), perennial_now(), 1);
SELECT y56_check('Q1 the route of an attempt names a paused queue: the sibling code', (SELECT CASE WHEN EXISTS (
    SELECT 1 FROM perennial_queue_pauses qp JOIN perennial_claim_routes r ON r.queue_id = qp.queue_id WHERE r.route_id = 1)
    THEN 'DEADLINE_PASSED_WHILE_QUEUE_PAUSED' ELSE 'DEADLINE_PASSED_BEFORE_ATTEMPT' END) = 'DEADLINE_PASSED_WHILE_QUEUE_PAUSED'
    AND EXISTS (SELECT 1 FROM perennial_error_codes WHERE code = 'DEADLINE_PASSED_WHILE_QUEUE_PAUSED'));
DELETE FROM perennial_queue_pauses WHERE queue_id = 1;

\echo '== R: the run limit order with the three lists'
INSERT INTO perennial_run_limits (run_limit_id, max_open, place_reuse_after, name, when_full, initial_max_open) VALUES (12, 1, NULL, 'L', 1, 1);
INSERT INTO perennial_run_limits (run_limit_id, max_open, place_reuse_after, name, when_full, key_field, scope, initial_max_open) VALUES (11, 1, NULL, 'P', 1, NULL, 3, 1);
INSERT INTO perennial_workflows VALUES (10, 2, 'r.self'), (11, 2, 'r.sender'), (12, 2, 'r.sent'), (13, 2, 'r.replier'),
    (14, 2, 'r.signal_waiter');
INSERT INTO perennial_workflow_versions (workflow_version_id, workflow_id, run_limit_id, wake_up_queue_id,
    wake_up_priority, version, execution_mode, run_limit_scope, hook_target_ids,
    run_deadline_kind, registered_at, retention_class_id)
VALUES (10, 10, 11, 2, 50, 1, 2, 3, NULL, 2, perennial_now(), 3), (11, 11, 12, 2, 50, 1, 2, 1, NULL, 2, perennial_now(), 3), (12, 12, 12, 2, 50, 1, 2, 1, NULL, 2, perennial_now(), 3),
       (13, 13, 12, 2, 50, 1, 2, 1, NULL, 2, perennial_now(), 3), (14, 14, 12, 2, 50, 1, 2, 1, NULL, 2, perennial_now(), 3);
-- worker 1 serves each of them: the cycle check follows the edges of served versions
INSERT INTO perennial_worker_workflow_versions (workflow_version_id, worker_id) SELECT v, 1 FROM generate_series(10, 14) v;
-- step_definitions of r.self: itself (kind 1); lowest_target_version 1, the newest version of
-- r.self at the registration of version 10
INSERT INTO perennial_workflow_version_waits VALUES (10, 10, 1, 2, 1);
SELECT y56_check('R1 a version with limit P (CreatingRun) runs itself as a child (step_definitions): accepted (J4)',
    perennial_limit_wait_cycle() IS NULL);
INSERT INTO perennial_workflow_version_waits VALUES (10, 10, 2, 2);
SELECT y56_check('R2 the same version also observes runs of itself (observed_definitions, kind 2): refused P -> P',
    perennial_limit_wait_cycle() = 'P -> P');
DELETE FROM perennial_workflow_version_waits WHERE workflow_version_id = 10 AND edge_kind = 2;
-- r.sender (limit L) sends runs of r.sent (limit L): sent_definitions write no edge
SELECT y56_check('R3 a version with limit L sends runs of a definition with limit L and never waits: accepted',
    perennial_limit_wait_cycle() IS NULL);
-- r.replier (limit L) waits for the reply of a run of r.sent (limit L): r.sent in observed_definitions (kind 2)
INSERT INTO perennial_workflow_version_waits VALUES (13, 12, 2, 2);
SELECT y56_check('R4 a version with limit L waits for the reply of a run of a definition that names L: refused L -> L',
    perennial_limit_wait_cycle() = 'L -> L');
DELETE FROM perennial_workflow_version_waits WHERE workflow_version_id = 13;
SELECT y56_check('R5 a version with limit L waits for a signal from anyone: no edge, accepted (its wait requires until)',
    perennial_limit_wait_cycle() IS NULL);

\echo '== X: a recorded command'
SELECT uuidv7() AS xi, uuidv7() AS xt \gset
SELECT y56_run(:'xi'); SELECT y56_run(:'xt');
SELECT y56_recorded_cancel(:'xi', 5, :'xt') AS x1 \gset
SELECT y56_check('a recorded cancel applies with cause 16 and names its issuer and step',
    :'x1' LIKE 'cancel applied%'
    AND (SELECT issued_by_run_id = :'xi' AND issued_by_step_seq = 5 FROM perennial_operator_commands WHERE subject_id = :'xt')
    AND EXISTS (SELECT 1 FROM perennial_workflow_run_events WHERE workflow_run_id = :'xt' AND kind = 1 AND code = 16));
SELECT y56_check('the step of the command is kind 7, written ended, with its target',
    (SELECT kind = 7 AND state = 4 AND target_workflow_run_id = :'xt' FROM perennial_workflow_run_steps
     WHERE workflow_run_id = :'xi' AND step_seq = 5));
SELECT y56_check('the frontier made again (the same engine-made command id): AlreadyApplied',
    y56_recorded_cancel(:'xi', 5, :'xt') = 'AlreadyApplied');
SELECT y56_check('the code of a task run that a run cancelled exists (CANCELLED_BY_RUN, ended_by 7)',
    EXISTS (SELECT 1 FROM perennial_error_codes WHERE code = 'CANCELLED_BY_RUN'));
\echo 'AMENDMENTS baseline DONE'
