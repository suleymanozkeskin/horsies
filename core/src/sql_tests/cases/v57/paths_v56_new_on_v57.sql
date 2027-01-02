-- test suite,: the path statements of the
-- cases in form (the attempt queue and the wake-up queue, no xact_id where removed it and a feed group row with
-- every insert of a feed fact, the schedule state by schedule_name_id with its firing state, the
-- hook target version, the codes). paths_v56_new.sql:
-- The new paths as SQL functions: the statements of the
-- mechanisms that the two-session demonstrations and the new cases (amendments_v56.sql) run. Run after
-- and v56_setup.sql. Each function is one transaction when it is called alone (psql autocommit);
-- p_hold keeps the transaction open that many seconds after its writes, before its commit. Every time read is
-- perennial_now or perennial_clock_timestamp. Names start with y56_. A function that shows a rejected form
-- says so in its name or in a parameter (p_old_form).

-- Registries of the demonstrations: the reserved end request name of both workflows, a user signal, a
-- published value name, a second version of the durable workflow on its own route, and a limited task.
CREATE FUNCTION y56_registry() RETURNS void LANGUAGE sql AS $$
INSERT INTO perennial_signal_names (signal_name_id, workflow_id, buffer_limit, match_key_rule, name) VALUES
    (1, 2, 1, 1, 'perennial.end_request'), (2, 1, 1, 1, 'perennial.end_request'), (3, 2, 10, 1, 'go')
ON CONFLICT DO NOTHING;
INSERT INTO perennial_value_names (value_name_id, workflow_id, name, owner_kind) VALUES (1, 2, 'progress', 2) ON CONFLICT DO NOTHING;
INSERT INTO perennial_workflow_versions (workflow_version_id, workflow_id, run_limit_id, wake_up_queue_id,
    wake_up_priority, version, execution_mode, run_limit_scope, hook_target_ids,
    run_deadline_kind, registered_at, retention_class_id)
VALUES (3, 2, NULL, 2, 50, 2, 2, NULL, NULL, 2, perennial_now(), 3), (4, 2, NULL, 2, 50, 3, 2, NULL, NULL, 2, perennial_now(), 3) ON CONFLICT DO NOTHING;
INSERT INTO perennial_claim_routes VALUES (7, 3, 2, 2, 2), (8, 4, 2, 2, 2) ON CONFLICT DO NOTHING;
INSERT INTO perennial_route_priorities VALUES (7, 50), (8, 50) ON CONFLICT DO NOTHING;
$$;

-- A workflow run of class 3 (form 2: version 2 of bench.durable; form 1: version 1 of bench.graph, built), with a
-- waiting wake-up entry on the route of its version.
CREATE FUNCTION y56_run(p_id uuid, p_state smallint DEFAULT 1, p_form smallint DEFAULT 2, p_gen bigint DEFAULT 1)
RETURNS void LANGUAGE sql AS $$
WITH feed_w AS (INSERT INTO perennial_workflow_runs (id, root_workflow_run_id, request_digest, started_at, due_at, wake_up_generation, workflow_version_id, shape_id, open_steps, failed_steps, next_ended_rank, segment, segment_first_seq, state, pause_reason, pause_event_seq, form, depth, wake_up_state, wake_up_crash_count, wake_up_suspect_count, wake_up_placement, build_stage, origin, retention_class_id, input, state_change_seq, run_trace_id, run_span_id) VALUES (p_id, p_id, md5(p_id::text)::uuid, perennial_now() - interval '1 minute', perennial_now() - interval '1 minute',
    p_gen, CASE WHEN p_form = 2 THEN 2 ELSE 1 END, CASE WHEN p_form = 1 THEN 1 END, 0, 0, 1,
    CASE WHEN p_form = 2 THEN 1 END, CASE WHEN p_form = 2 THEN 0 END, p_state,
    CASE WHEN p_state = 2 THEN 1 END, CASE WHEN p_state = 2 THEN nextval('perennial_workflow_run_event_seq') END,
    p_form, 0, 1, 0, 0, 1, CASE WHEN p_form = 1 THEN 1 END, 1, 3, '\x00', 1, perennial_mint_trace_id(), perennial_mint_span_id()) RETURNING id AS feed_subject, started_at AS feed_at)
INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) SELECT pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'), count(*)::smallint, string_agg(perennial_feed_event(4::smallint, feed_subject, NULL, NULL, NULL, NULL, feed_at, NULL, NULL), ''::bytea) FROM feed_w HAVING count(*) > 0;
INSERT INTO perennial_wake_up_queue (workflow_run_id, due_at, route_id, priority, state, retention_class_id) VALUES (p_id, perennial_now(), CASE WHEN p_form = 2 THEN 4 ELSE 3 END, 50, 1, 3);
$$;

-- A task run: invocation 1 (a plain send, origin 1, with its waiting attempt entry) or invocation 2 or 3 (an inline or
-- a database step of p_owner, origin 4, no entry).
CREATE FUNCTION y56_task(p_id uuid, p_invocation smallint DEFAULT 1, p_owner uuid DEFAULT NULL) RETURNS void
LANGUAGE sql AS $$
WITH feed_w AS (INSERT INTO perennial_task_runs (id, workflow_run_id, request_digest, sent_at, due_at, task_name_id, route_id, options_id, step_seq, priority, max_attempts, retention_class_id, origin, invocation, input) VALUES (p_id, CASE WHEN p_invocation <> 1 THEN p_owner END, CASE WHEN p_invocation = 1 THEN md5(p_id::text)::uuid END, perennial_now(), perennial_now(), 1, CASE WHEN p_invocation = 1 THEN 1 END, 1,
    CASE WHEN p_invocation <> 1 THEN 1 END, 50, 3, CASE WHEN p_invocation = 1 THEN 1 ELSE 3 END,
    CASE WHEN p_invocation = 1 THEN 1 ELSE 4 END, p_invocation, '\x00') RETURNING id AS feed_subject, sent_at AS feed_at)
INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) SELECT pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'), count(*)::smallint, string_agg(perennial_feed_event(1::smallint, feed_subject, NULL, NULL, NULL, NULL, feed_at, NULL, NULL), ''::bytea) FROM feed_w HAVING count(*) > 0;
INSERT INTO perennial_attempt_queue (task_run_id, due_at, route_id, task_name_id, priority, state, attempt, claims, origin, suspect_count, retention_class_id)
SELECT p_id, perennial_now(), 1, 1, 50, 1, 1, 0, 1, 0, 1 WHERE p_invocation = 1;
$$;

-- the registration of one ChangeOf member in the frontier that records the wait, under the target's lock:
-- S(target) for a workflow run; for a task run, by its invocation first (2, 3: the recorded refusal), then its entry
-- FOR SHARE. Answers at once when the target's fact is past the token; else one waiter row.
CREATE FUNCTION y56_register(p_waiter uuid, p_step int, p_target uuid, p_target_kind smallint, p_fact smallint,
                             p_value int DEFAULT 0, p_seen_state smallint DEFAULT NULL, p_seen_step int DEFAULT NULL,
                             p_hold float DEFAULT 0) RETURNS text LANGUAGE plpgsql AS $$
DECLARE
    v_state smallint;
    v_invocation smallint;
    v_step int;
    v_answer text;
BEGIN
    IF p_target_kind = 2 THEN
        PERFORM pg_advisory_xact_lock_shared(1213354823, perennial_workflow_run_lock_key(p_target));
        SELECT state INTO v_state FROM perennial_workflow_runs WHERE id = p_target;
        IF NOT FOUND THEN
            v_answer := 'refused: RunNotFound';
        ELSIF v_state BETWEEN 7 AND 10 THEN
            v_answer := 'answered: RunEnded (state ' || v_state || ')';
        ELSIF p_fact = 2 AND v_state <> p_seen_state THEN
            v_answer := 'answered: StateChanged (' || p_seen_state || ' -> ' || v_state || ')';
        ELSIF p_fact = 3 THEN
            SELECT step_seq INTO v_step FROM perennial_workflow_run_published_values
            WHERE workflow_run_id = p_target AND value_name_id = p_value;
            IF coalesce(v_step, 0) <> p_seen_step THEN
                v_answer := 'answered: PublishedValueChanged (step ' || coalesce(v_step, 0) || ')';
            END IF;
        END IF;
    ELSE
        SELECT invocation INTO v_invocation FROM perennial_task_runs WHERE id = p_target;
        IF NOT FOUND THEN
            v_answer := 'refused: RunNotFoundMayStillCommit (the id range is open)';
        ELSIF v_invocation IN (2, 3) THEN
            v_answer := 'refused: WAIT_TARGET_RUNS_INSIDE_A_WAKE_UP (invocation ' || v_invocation || ')';
        ELSE
            PERFORM 1 FROM perennial_attempt_queue WHERE task_run_id = p_target FOR SHARE;
            IF NOT FOUND THEN
                v_answer := 'answered: RunEnded';
            END IF;
        END IF;
    END IF;
    IF v_answer IS NULL THEN
        INSERT INTO perennial_run_change_waiters (target_id, waiter_run_id, waiter_step_seq, value_name_id,
            seen_state_change_seq, seen_publish_count, waiter_retention_class_id, target_kind, fact_kind)
        VALUES (p_target, p_waiter, p_step, p_value, p_seen_state, p_seen_step, 3, p_target_kind, p_fact)
        ON CONFLICT (target_id, fact_kind, value_name_id, waiter_run_id)
        DO UPDATE SET waiter_step_seq = EXCLUDED.waiter_step_seq,
                      seen_state_change_seq = EXCLUDED.seen_state_change_seq,
                      seen_publish_count = EXCLUDED.seen_publish_count;
        v_answer := 'waiting (one waiter row)';
    END IF;
    PERFORM pg_sleep(p_hold);
    RETURN v_answer;
END $$;

-- A state change of a workflow run (pause 1 -> 2, resume 2 -> 1), under its row and X(R); then, in a statement after
-- the write (a new snapshot), the change notice of fact 2 when a waiter row exists.
CREATE FUNCTION y56_set_state(p_run uuid, p_to smallint, p_hold float DEFAULT 0) RETURNS text LANGUAGE plpgsql AS $$
DECLARE
    v_n int;
BEGIN
    PERFORM 1 FROM perennial_workflow_runs WHERE id = p_run FOR UPDATE;
    PERFORM pg_advisory_xact_lock(1213354823, perennial_workflow_run_lock_key(p_run));
    UPDATE perennial_workflow_runs SET state = p_to,
        pause_reason = CASE WHEN p_to = 2 THEN 1 END,
        pause_event_seq = CASE WHEN p_to = 2 THEN nextval('perennial_workflow_run_event_seq') END
    WHERE id = p_run;
    INSERT INTO perennial_run_change_notices (target_id, noticed_at, value_name_id, target_kind, fact_kind)
    SELECT DISTINCT w.target_id, perennial_now(), 0, 2, 2 FROM perennial_run_change_waiters w
    WHERE w.target_id = p_run AND w.fact_kind = 2
    ON CONFLICT (target_id, fact_kind, value_name_id) DO NOTHING;
    GET DIAGNOSTICS v_n = ROW_COUNT;
    PERFORM pg_sleep(p_hold);
    RETURN 'state ' || p_to || '; notices written ' || v_n;
END $$;

-- a write of a published value by the frontier of R: the run row first, then its own lock X(R); the
-- value row; then the change notice of fact 3 for that name in a statement after the write. p_take_x false is the
-- form (no X(R)).
CREATE FUNCTION y56_publish(p_run uuid, p_value int, p_step int, p_hold float DEFAULT 0, p_take_x boolean DEFAULT true)
RETURNS text LANGUAGE plpgsql AS $$
DECLARE
    v_n int;
BEGIN
    PERFORM 1 FROM perennial_workflow_runs WHERE id = p_run FOR UPDATE;
    IF p_take_x THEN
        PERFORM pg_advisory_xact_lock(1213354823, perennial_workflow_run_lock_key(p_run));
    END IF;
    INSERT INTO perennial_workflow_run_published_values AS pv (workflow_run_id, set_at, value_name_id, step_seq,
        publish_count, retention_class_id) VALUES (p_run, perennial_now(), p_value, p_step, 1, 3)
    ON CONFLICT (workflow_run_id, value_name_id, retention_class_id)
    DO UPDATE SET set_at = EXCLUDED.set_at, step_seq = EXCLUDED.step_seq, publish_count = pv.publish_count + 1;
    INSERT INTO perennial_run_change_notices (target_id, noticed_at, value_name_id, target_kind, fact_kind)
    SELECT DISTINCT w.target_id, perennial_now(), p_value, 2, 3 FROM perennial_run_change_waiters w
    WHERE w.target_id = p_run AND w.fact_kind = 3 AND w.value_name_id = p_value
    ON CONFLICT (target_id, fact_kind, value_name_id) DO NOTHING;
    GET DIAGNOSTICS v_n = ROW_COUNT;
    PERFORM pg_sleep(p_hold);
    RETURN 'published step ' || p_step || '; notices written ' || v_n;
END $$;

-- The end of a queued task run (the end batch's two statements, 2.1.4): the entry delete and the end; then the change
-- notice of fact 1 in a new snapshot.
CREATE FUNCTION y56_end_task(p_task uuid, p_hold float DEFAULT 0) RETURNS text LANGUAGE plpgsql AS $$
DECLARE
    v_n int;
BEGIN
    WITH d AS (DELETE FROM perennial_attempt_queue WHERE task_run_id = p_task RETURNING task_run_id),
feed_w AS (INSERT INTO perennial_task_run_ends (task_run_id, xact_id, ended_at, task_name_id, outcome, ended_by,
        retention_class_id, origin, error_code_id)
    SELECT task_run_id, pg_current_xact_id()::text::bigint, perennial_now(), 1, 3, 3, 1, 1, 1 FROM d RETURNING task_run_id AS feed_subject, ended_at AS feed_at)
INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) SELECT pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'), count(*)::smallint, string_agg(perennial_feed_event(2::smallint, feed_subject, NULL, NULL, NULL, NULL, feed_at, NULL, NULL), ''::bytea) FROM feed_w HAVING count(*) > 0;
    INSERT INTO perennial_run_change_notices (target_id, noticed_at, value_name_id, target_kind, fact_kind)
    SELECT DISTINCT w.target_id, perennial_now(), 0, 1, 1 FROM perennial_run_change_waiters w
    WHERE w.target_id = p_task AND w.fact_kind = 1
    ON CONFLICT (target_id, fact_kind, value_name_id) DO NOTHING;
    GET DIAGNOSTICS v_n = ROW_COUNT;
    PERFORM pg_sleep(p_hold);
    RETURN 'ended; notices written ' || v_n;
END $$;

-- E1 of a workflow run (2.7.2): the row, X(R), the end (completed, or cancelled with the window or an ending); a
-- pending move is cleared; the run's own waiter rows go; a notice for every fact that has a waiter row;
-- every signal that the matching left buffered is recorded not consumed (event kind 4). No inbox item of kind 6 is
-- written: a reply wait waits on the receiver's end (fact 1).
CREATE FUNCTION y56_e1(p_run uuid, p_end smallint DEFAULT 7, p_hold float DEFAULT 0) RETURNS text LANGUAGE plpgsql AS $$
DECLARE
    v_n int;
    v_s int;
BEGIN
    PERFORM 1 FROM perennial_workflow_runs WHERE id = p_run FOR UPDATE;
    PERFORM pg_advisory_xact_lock(1213354823, perennial_workflow_run_lock_key(p_run));
    UPDATE perennial_workflow_runs SET state = p_end, ended_at = perennial_now(),
        ended_xact_id = pg_current_xact_id()::text::bigint, pause_reason = NULL, pause_event_seq = NULL,
        pending_version_id = NULL, wake_up_state = 1, wake_up_span_id = NULL, wake_up_began_at = NULL, wake_up_worker_id = NULL
    WHERE id = p_run AND state BETWEEN 1 AND 6;  -- the open states 1 to 6
    IF NOT FOUND THEN
        RETURN 'already ended';
    END IF;
    DELETE FROM perennial_wake_up_queue WHERE workflow_run_id = p_run;
    DELETE FROM perennial_run_change_waiters WHERE waiter_run_id = p_run;
    INSERT INTO perennial_run_change_notices (target_id, noticed_at, value_name_id, target_kind, fact_kind)
    SELECT DISTINCT w.target_id, perennial_now(), w.value_name_id, 2, w.fact_kind FROM perennial_run_change_waiters w
    WHERE w.target_id = p_run
    ON CONFLICT (target_id, fact_kind, value_name_id) DO NOTHING;
    GET DIAGNOSTICS v_n = ROW_COUNT;
    WITH feed_w AS (INSERT INTO perennial_workflow_run_events (workflow_run_id, seq, at, kind, code, retention_class_id, data)
    SELECT p_run, nextval('perennial_workflow_run_event_seq'), perennial_now(), 4,
        NULL, 3, int8send(s.signal_seq)
    FROM perennial_workflow_run_signals s WHERE s.workflow_run_id = p_run AND s.consumed_by_step_seq IS NULL RETURNING workflow_run_id AS feed_subject, at AS feed_at),
feed_g AS (INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) SELECT pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'), count(*)::smallint, string_agg(perennial_feed_event(8::smallint, feed_subject, NULL, NULL, NULL, NULL, feed_at, NULL, NULL), ''::bytea) FROM feed_w HAVING count(*) > 0)
SELECT count(*) INTO v_s FROM feed_w;
    -- v_s holds the count of the inserted fact rows (read from feed_w above)
    NULL;
    PERFORM pg_sleep(p_hold);
    RETURN 'ended state ' || p_end || '; notices written ' || v_n || '; signals not consumed ' || v_s;
END $$;

-- The change-waiter pass (2.21): the oldest notices; for each, at most p_waiters waiter rows, S of each waiter run in
-- ascending second key, the rows deleted by key and one inbox item of kind 5 each; then (after p_hold) the notice.
-- the notice is deleted by a statement that states that no waiter row of its fact is left, in that
-- statement's snapshot. p_old_form: the notice is deleted by its key alone, after the waiter rows were read in an
-- earlier snapshot (the rejected form).
CREATE FUNCTION y56_pass(p_notices int, p_waiters int, p_hold float DEFAULT 0, p_old_form boolean DEFAULT false)
RETURNS text LANGUAGE plpgsql AS $$
DECLARE
    v_notice record;
    v_waiter record;
    v_items int := 0;
    v_deleted int := 0;
    v_kept int := 0;
    v_n int;
    v_noticed record;
BEGIN
    CREATE TEMP TABLE IF NOT EXISTS y56_pass_notices (target_id uuid, fact_kind smallint, value_name_id integer)
        ON COMMIT DROP;
    INSERT INTO y56_pass_notices SELECT target_id, fact_kind, value_name_id FROM perennial_run_change_notices
    ORDER BY noticed_at, target_id LIMIT p_notices;
    FOR v_notice IN SELECT * FROM y56_pass_notices LOOP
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
    END LOOP;
    PERFORM pg_sleep(p_hold);
    FOR v_notice IN SELECT * FROM y56_pass_notices LOOP
        IF p_old_form THEN
            DELETE FROM perennial_run_change_notices
            WHERE target_id = v_notice.target_id AND fact_kind = v_notice.fact_kind
              AND value_name_id = v_notice.value_name_id;
        ELSE
            DELETE FROM perennial_run_change_notices n
            WHERE n.target_id = v_notice.target_id AND n.fact_kind = v_notice.fact_kind
              AND n.value_name_id = v_notice.value_name_id
              AND NOT EXISTS (SELECT 1 FROM perennial_run_change_waiters w
                              WHERE w.target_id = n.target_id AND w.fact_kind = n.fact_kind
                                AND w.value_name_id = n.value_name_id);
        END IF;
        GET DIAGNOSTICS v_n = ROW_COUNT;
        IF v_n > 0 THEN v_deleted := v_deleted + 1; ELSE v_kept := v_kept + 1; END IF;
    END LOOP;
    RETURN 'items ' || v_items || '; notices deleted ' || v_deleted || '; notices kept ' || v_kept;
END $$;

-- An open durable wait for first (kind 13, state 3) with signal members and an until, and its open wait row.
CREATE FUNCTION y56_open_wait(p_run uuid, p_step int, p_names int[], p_until timestamptz) RETURNS void
LANGUAGE sql AS $$
INSERT INTO perennial_workflow_run_steps (workflow_run_id, step_seq, kind, state, retention_class_id, segment,
    started_at, due_at, signal_name_ids, span_id, wake_up_span_id)
VALUES (p_run, p_step, 13, 3, 3, 1, perennial_now(), p_until, p_names, perennial_mint_span_id(), perennial_mint_span_id());
INSERT INTO perennial_workflow_run_open_waits (workflow_run_id, due_at, step_seq, kind)
VALUES (p_run, p_until, p_step, 13);
$$;

-- The matching of 2.6.2 (one rule for the sender, request_end and the wake-up): every unconsumed signal of the run,
-- the end request signal included, in signal_seq order, then the new signal last, each to the first open wait
-- that takes signals, in step_seq order, that accepts its name, that no earlier signal of this matching took, whose
-- due time is NULL or after the signal's arrival, and that no unconsumed inbox item answers first (a work member's
-- end item of a wait for first). Returns the wait of the new signal, or NULL (Buffered).
CREATE FUNCTION y56_match_new(p_run uuid, p_name int, p_arrived timestamptz) RETURNS int LANGUAGE plpgsql AS $$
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
          AND NOT EXISTS (SELECT 1 FROM perennial_workflow_run_inbox i WHERE i.workflow_run_id = p_run AND st.kind = 13
                          AND i.kind IN (1, 3) AND i.step_seq = ANY (coalesce(st.wait_member_step_seqs, '{}')))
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

-- A signal send (2.6.1) with the full matching: X(R), the signal row, its inbox item; p_hold after the matching.
CREATE FUNCTION y56_signal_send(p_run uuid, p_name int, p_hold float DEFAULT 0) RETURNS text LANGUAGE plpgsql AS $$
DECLARE
    v_wait int;
    v_seq bigint;
    v_at timestamptz;
BEGIN
    PERFORM pg_advisory_xact_lock(1213354823, perennial_workflow_run_lock_key(p_run));
    v_at := perennial_clock_timestamp();
    v_wait := y56_match_new(p_run, p_name, v_at);
    PERFORM pg_sleep(p_hold);
    v_seq := nextval('perennial_workflow_run_signal_seq');
    WITH feed_w AS (INSERT INTO perennial_workflow_run_signals (workflow_run_id, dedup_digest, request_id, payload_digest, signal_seq, arrived_at, signal_name_id, retention_class_id, accept_answer, buffered_count, payload) VALUES (p_run, md5('request id|' || v_seq)::uuid, uuidv7(), md5('\x01')::uuid, v_seq, v_at, p_name, 3, CASE WHEN v_wait IS NULL THEN 2 ELSE 1 END, CASE WHEN v_wait IS NULL THEN 1 ELSE NULL END, '\x01') RETURNING workflow_run_id AS feed_subject, arrived_at AS feed_at)
INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) SELECT pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'), count(*)::smallint, string_agg(perennial_feed_event(5::smallint, feed_subject, NULL, NULL, NULL, NULL, feed_at, NULL, NULL), ''::bytea) FROM feed_w HAVING count(*) > 0;
    INSERT INTO perennial_workflow_run_inbox (workflow_run_id, seq, signal_seq, kind)
    VALUES (p_run, nextval('perennial_workflow_run_inbox_seq'), v_seq, 2);
    RETURN CASE WHEN v_wait IS NULL THEN 'Buffered' ELSE 'Delivered (to wait ' || v_wait || ')' END;
END $$;

CREATE FUNCTION y56_wait_names(p_run uuid, p_wait int) RETURNS int[] LANGUAGE sql STABLE AS $$
    SELECT signal_name_ids FROM perennial_workflow_run_steps WHERE workflow_run_id = p_run AND step_seq = p_wait
$$;

-- Phase 1 of the next wake-up for one open wait: the items in inbox order; a signal goes to the wait when the wait is
-- open at that point and accepts its name. Returns the answer and the count of signals answered Delivered and not
-- consumed (a broken delivery).
CREATE FUNCTION y56_phase1(p_run uuid, p_wait int) RETURNS text LANGUAGE plpgsql AS $$
DECLARE
    i record;
    v_open boolean := true;
    v_answer text := 'the wait stays open';
    v_name int;
    v_broken bigint;
BEGIN
    FOR i IN SELECT seq, signal_seq FROM perennial_workflow_run_inbox WHERE workflow_run_id = p_run AND kind = 2 ORDER BY seq LOOP
        SELECT signal_name_id INTO v_name FROM perennial_workflow_run_signals WHERE workflow_run_id = p_run AND signal_seq = i.signal_seq;
        IF v_open AND v_name = ANY (y56_wait_names(p_run, p_wait)) THEN
            UPDATE perennial_workflow_run_signals SET consumed_by_step_seq = p_wait WHERE workflow_run_id = p_run AND signal_seq = i.signal_seq;
            v_open := false;
            v_answer := CASE WHEN v_name IN (SELECT signal_name_id FROM perennial_signal_names WHERE name = 'perennial.end_request')
                             THEN 'SignalReceived END_REQUEST' ELSE 'SignalReceived (name ' || v_name || ')' END;
        END IF;
        DELETE FROM perennial_workflow_run_inbox WHERE workflow_run_id = p_run AND seq = i.seq;
    END LOOP;
    SELECT count(*) INTO v_broken FROM perennial_workflow_run_signals WHERE workflow_run_id = p_run AND accept_answer = 1
        AND consumed_by_step_seq IS NULL;
    RETURN v_answer || '; signals answered Delivered and not consumed: ' || v_broken;
END $$;

-- request_end(window): the run row, X(R), the command id probe, the state test, the dedup row of the end request
-- ; then the window (never shortened), the operator command row (kind 11), the signal
-- row of the reserved name and the matching: an open wait that takes the name and has no earlier answer takes it
-- (delivered), else it stays buffered; the inbox item of kind 2.
CREATE FUNCTION y56_request_end(p_run uuid, p_window interval, p_command uuid, p_hold float DEFAULT 0)
RETURNS text LANGUAGE plpgsql AS $$
DECLARE
    v_state smallint;
    v_workflow int;
    v_name int;
    v_dedup uuid := md5('end request|' || p_run::text)::uuid;
    v_seq bigint;
    v_wait int;
    v_answer smallint;
BEGIN
    SELECT r.state, v.workflow_id INTO v_state, v_workflow FROM perennial_workflow_runs r
    JOIN perennial_workflow_versions v ON v.workflow_version_id = r.workflow_version_id WHERE r.id = p_run FOR UPDATE OF r;
    PERFORM pg_advisory_xact_lock(1213354823, perennial_workflow_run_lock_key(p_run));
    IF EXISTS (SELECT 1 FROM perennial_operator_commands WHERE command_id = p_command) THEN
        RETURN 'AlreadyApplied';
    END IF;
    -- a graph run refuses request_end; nothing is written
    IF (SELECT form FROM perennial_workflow_runs WHERE id = p_run) = 1 THEN
        RETURN 'refused: RUN_OF_ANOTHER_DEFINITION';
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
    VALUES (p_command, p_run, perennial_now(), 11, 1, 'demo');
    v_wait := y56_match_new(p_run, v_name, perennial_clock_timestamp());
    v_answer := CASE WHEN v_wait IS NULL THEN 2 ELSE 1 END;
    v_seq := nextval('perennial_workflow_run_signal_seq');
    WITH feed_w AS (INSERT INTO perennial_workflow_run_signals (workflow_run_id, dedup_digest, request_id, payload_digest, signal_seq, arrived_at, signal_name_id, retention_class_id, accept_answer, buffered_count, payload) VALUES (p_run, v_dedup, p_command, md5('EndRequest|' || p_command::text)::uuid, v_seq, perennial_clock_timestamp(), v_name, 3, v_answer, CASE WHEN v_answer = 2 THEN 1 ELSE NULL END,
        convert_to('EndRequest ' || p_command::text, 'UTF8')) RETURNING workflow_run_id AS feed_subject, arrived_at AS feed_at)
INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) SELECT pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'), count(*)::smallint, string_agg(perennial_feed_event(5::smallint, feed_subject, NULL, NULL, NULL, NULL, feed_at, NULL, NULL), ''::bytea) FROM feed_w HAVING count(*) > 0;
    INSERT INTO perennial_workflow_run_inbox (workflow_run_id, seq, signal_seq, kind)
    VALUES (p_run, nextval('perennial_workflow_run_inbox_seq'), v_seq, 2);
    PERFORM pg_sleep(p_hold);
    RETURN 'EndRequestRecorded (' || CASE WHEN v_answer = 1 THEN 'delivered to step ' || v_wait ELSE 'buffered' END || ')';
END $$;

-- The end window timer: at end_window_ends_at an open run moves to ending with the intended end
-- cancelled (cause 19); a pending move is cleared with event 13, difference kind 3.
CREATE FUNCTION y56_end_window_timer(p_run uuid) RETURNS text LANGUAGE plpgsql AS $$
DECLARE
    v_pending int;
BEGIN
    SELECT pending_version_id INTO v_pending FROM perennial_workflow_runs WHERE id = p_run FOR UPDATE;
    PERFORM pg_advisory_xact_lock(1213354823, perennial_workflow_run_lock_key(p_run));
    UPDATE perennial_workflow_runs SET state = 4, intended_end = 9, ending_started_at = perennial_now(),
        ending_task_policy = 2, ending_cause = 10, pause_reason = NULL, pause_event_seq = NULL, pending_version_id = NULL
    WHERE id = p_run AND state IN (1, 2, 3, 11) AND end_window_ends_at <= perennial_now() AND quarantine_reason IS NULL;
    IF NOT FOUND THEN
        RETURN 'window not passed';
    END IF;
    WITH feed_w AS (INSERT INTO perennial_workflow_run_events (workflow_run_id, seq, at, kind, code, retention_class_id) VALUES (p_run, nextval('perennial_workflow_run_event_seq'), perennial_now(), 1, 19, 3) RETURNING workflow_run_id AS feed_subject, at AS feed_at)
INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) SELECT pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'), count(*)::smallint, string_agg(perennial_feed_event(8::smallint, feed_subject, NULL, NULL, NULL, NULL, feed_at, NULL, NULL), ''::bytea) FROM feed_w HAVING count(*) > 0;
    IF v_pending IS NOT NULL THEN
        WITH feed_w AS (INSERT INTO perennial_workflow_run_events (workflow_run_id, seq, at, kind, code, retention_class_id, data) VALUES (p_run, nextval('perennial_workflow_run_event_seq'), perennial_now(), 8,
                NULL, 3, int4send(v_pending) || int2send(3::smallint)) RETURNING workflow_run_id AS feed_subject, at AS feed_at)
INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) SELECT pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'), count(*)::smallint, string_agg(perennial_feed_event(8::smallint, feed_subject, NULL, NULL, NULL, NULL, feed_at, NULL, NULL), ''::bytea) FROM feed_w HAVING count(*) > 0;
    END IF;
    RETURN 'ending by the end window (cause 19)' || CASE WHEN v_pending IS NOT NULL THEN '; pending move cleared' ELSE '' END;
END $$;

-- move_to_version(version): the run row, X(R), the command id probe, the static checks (a durable function, the
-- same workflow, the same limit facts, a registered version, state 1 or 2); a move to the pending version answers
-- AlreadyInTargetState; a move to the current version clears a pending move; else pending_version_id, the operator
-- command row (kind 23), the inbox command 12 and the wake: a waiting, unclaimed entry moves to the route of the
-- pending version.
CREATE FUNCTION y56_move_command(p_run uuid, p_version int, p_command uuid, p_hold float DEFAULT 0)
RETURNS text LANGUAGE plpgsql AS $$
DECLARE
    r record;
    v_answer text;
BEGIN
    SELECT w.*, v.workflow_id AS wf, v.run_limit_id AS lim INTO r FROM perennial_workflow_runs w
    JOIN perennial_workflow_versions v ON v.workflow_version_id = w.workflow_version_id WHERE w.id = p_run FOR UPDATE OF w;
    PERFORM pg_advisory_xact_lock(1213354823, perennial_workflow_run_lock_key(p_run));
    IF EXISTS (SELECT 1 FROM perennial_operator_commands WHERE command_id = p_command) THEN
        RETURN 'AlreadyApplied';
    END IF;
    IF r.form <> 2 THEN RETURN 'refused: CallerMistake (a graph does not change)'; END IF;
    IF r.state NOT IN (1, 2) THEN RETURN 'refused: CallerMistake (state ' || r.state || ')'; END IF;
    IF NOT EXISTS (SELECT 1 FROM perennial_workflow_versions v WHERE v.workflow_version_id = p_version
                   AND v.workflow_id = r.wf AND v.run_limit_id IS NOT DISTINCT FROM r.lim) THEN
        RETURN 'refused: CallerMistake (another workflow, other limit facts or not registered)';
    END IF;
    IF r.pending_version_id = p_version THEN
        v_answer := 'AlreadyInTargetState';
    ELSIF p_version = r.workflow_version_id THEN
        UPDATE perennial_workflow_runs SET pending_version_id = NULL WHERE id = p_run;
        INSERT INTO perennial_operator_commands (command_id, subject_id, applied_at, kind, answer, operator_reason)
        VALUES (p_command, p_run, perennial_now(), 6, 1, 'demo');  -- kind 6
        v_answer := 'CommandApplied (pending move cleared)';
    ELSE
        UPDATE perennial_workflow_runs SET pending_version_id = p_version WHERE id = p_run;
        INSERT INTO perennial_operator_commands (command_id, subject_id, applied_at, kind, answer, operator_reason)
        VALUES (p_command, p_run, perennial_now(), 6, 1, 'demo');  -- kind 6
        INSERT INTO perennial_workflow_run_inbox (workflow_run_id, seq, kind, command)
        VALUES (p_run, nextval('perennial_workflow_run_inbox_seq'), 4, 6);  -- command 6
        UPDATE perennial_wake_up_queue e SET route_id = rt.route_id
        FROM perennial_claim_routes rt
        WHERE e.workflow_run_id = p_run AND e.claimed_at IS NULL
          AND rt.kind = 2 AND rt.workflow_version_id = p_version AND rt.execution_mode = 2;
        v_answer := 'VersionMoveRecorded';
    END IF;
    PERFORM pg_sleep(p_hold);
    RETURN v_answer;
END $$;

-- The claim of a wake-up entry by a worker (no run lock; SKIP LOCKED), on a given route.
CREATE FUNCTION y56_claim_wake_up(p_run uuid, p_route int, p_worker int) RETURNS text LANGUAGE sql AS $$
UPDATE perennial_wake_up_queue SET state = 2, claimed_at = perennial_now(), worker_id = p_worker,
    claim_generation = nextval('perennial_claim_generation')
WHERE workflow_run_id = p_run AND route_id = p_route AND claimed_at IS NULL AND parked_at IS NULL
RETURNING 'claimed on route ' || route_id || ' (generation ' || claim_generation || ')';
$$;

-- The begin of a claimed wake-up: the run row; a pending move and a worker that does not run the pending
-- version: the claim is released with no wake-up begun, onto the route of the pending version; else the wake-up begins
-- with the code of coalesce(pending_version_id, workflow_version_id).
CREATE FUNCTION y56_wake_up_begin(p_run uuid, p_worker_versions int[], p_hold float DEFAULT 0) RETURNS text
LANGUAGE plpgsql AS $$
DECLARE
    r record;
    v_gen bigint;
BEGIN
    SELECT * INTO r FROM perennial_workflow_runs WHERE id = p_run FOR UPDATE;
    SELECT claim_generation INTO v_gen FROM perennial_wake_up_queue WHERE workflow_run_id = p_run;
    IF r.pending_version_id IS NOT NULL AND NOT (r.pending_version_id = ANY (p_worker_versions)) THEN
        PERFORM pg_advisory_xact_lock(1213354823, perennial_workflow_run_lock_key(p_run));
        UPDATE perennial_wake_up_queue e SET state = 1, claimed_at = NULL, worker_id = NULL, claim_generation = NULL,
            route_id = rt.route_id
        FROM perennial_claim_routes rt
        WHERE e.workflow_run_id = p_run AND rt.kind = 2 AND rt.workflow_version_id = r.pending_version_id
          AND rt.execution_mode = 2;
        PERFORM pg_sleep(p_hold);
        RETURN 'released with no wake-up begun, to the route of version ' || r.pending_version_id;
    END IF;
    UPDATE perennial_workflow_runs SET wake_up_generation = v_gen, wake_up_state = 2, wake_up_span_id = perennial_mint_span_id(), wake_up_began_at = perennial_now(),
        wake_up_worker_id = 1 WHERE id = p_run;
    PERFORM pg_sleep(p_hold);
    RETURN 'begun with the code of version ' || coalesce(r.pending_version_id, r.workflow_version_id)
        || ' (generation ' || v_gen || ')';
END $$;

-- One frontier of a wake-up in flight: the run row by its fence (the wake-up generation), one recorded step.
CREATE FUNCTION y56_frontier(p_run uuid, p_gen bigint, p_step int, p_hold float DEFAULT 0) RETURNS text
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM 1 FROM perennial_workflow_runs WHERE id = p_run AND wake_up_generation = p_gen FOR UPDATE;
    IF NOT FOUND THEN
        RETURN 'fenced: nothing written';
    END IF;
    INSERT INTO perennial_workflow_run_steps (workflow_run_id, step_seq, kind, state, retention_class_id, segment,
        started_at, ended_at, ended_rank, span_id, wake_up_span_id, envelope)
    VALUES (p_run, p_step, 9, 4, 3, 1, perennial_now(), perennial_now(), p_step + 1, perennial_mint_span_id(), perennial_mint_span_id(), '\x03');
    PERFORM pg_sleep(p_hold);
    RETURN 'frontier committed step ' || p_step;
END $$;

-- The end of a move replay: one compare-and-swap on the fence and on the version that the replay ran;
-- a match moves the run (event 12), a mismatch clears the move (event 13, difference kind 1); a pending version that
-- changed during the replay makes the replay write nothing of the move.
CREATE FUNCTION y56_move_end(p_run uuid, p_gen bigint, p_replayed int, p_match boolean) RETURNS text
LANGUAGE plpgsql AS $$
DECLARE
    v_from int;
BEGIN
    SELECT workflow_version_id INTO v_from FROM perennial_workflow_runs WHERE id = p_run FOR UPDATE;
    UPDATE perennial_workflow_runs
    SET workflow_version_id = CASE WHEN p_match THEN p_replayed ELSE workflow_version_id END, pending_version_id = NULL
    WHERE id = p_run AND wake_up_generation = p_gen AND pending_version_id = p_replayed;
    IF NOT FOUND THEN
        RETURN 'nothing of the move written (the pending version or the fence changed)';
    END IF;
    WITH feed_w AS (INSERT INTO perennial_workflow_run_events (workflow_run_id, seq, at, kind, code, retention_class_id, data) VALUES (p_run, nextval('perennial_workflow_run_event_seq'), perennial_now(),
            CASE WHEN p_match THEN 9 ELSE 8 END, NULL, 3,  -- event kinds 9 and 8
            int4send(v_from) || int4send(p_replayed) || CASE WHEN p_match THEN '\x'::bytea ELSE int2send(1::smallint) END) RETURNING workflow_run_id AS feed_subject, at AS feed_at)
INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) SELECT pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'), count(*)::smallint, string_agg(perennial_feed_event(8::smallint, feed_subject, NULL, NULL, NULL, NULL, feed_at, NULL, NULL), ''::bytea) FROM feed_w HAVING count(*) > 0;
    RETURN CASE WHEN p_match THEN 'VersionMoved ' || v_from || ' -> ' || p_replayed
                ELSE 'VersionMoveRefused (journal mismatch); the run stays on ' || v_from END;
END $$;

-- the inline keyed send of a caller's transaction: the key row, the task run and its entry, in the caller's
-- transaction (held p_hold seconds: the caller's own work).
CREATE FUNCTION y56_inline_keyed_send(p_key uuid, p_digest uuid, p_hold float DEFAULT 0) RETURNS text
LANGUAGE plpgsql AS $$
DECLARE
    v_id uuid := uuidv7();
BEGIN
    PERFORM perennial_id_range_admit(ARRAY[bench_range_id(1::smallint, v_id)]);
    INSERT INTO perennial_idempotency_keys (key_digest, subject_id, request_digest, expires_at, keep, subject_kind, state, end_kind) VALUES (p_key, v_id, p_digest, NULL, interval '1 day', 1, 1, NULL);
    PERFORM y56_task(v_id);
    PERFORM pg_sleep(p_hold);
    RETURN 'inline keyed send: key row written in the caller''s transaction';
END $$;

-- a held keyed send: the caller's transaction writes one caller command row (kind 3), nothing else (its own id
-- range lock in shared mode for the call id).
CREATE FUNCTION y56_held_send(p_command uuid, p_key uuid, p_digest uuid, p_hold float DEFAULT 0) RETURNS text
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM perennial_id_range_admit(ARRAY[bench_range_id(1::smallint, p_command)]);
    INSERT INTO perennial_caller_commands (command_id, queued_at, applied_at, kind, state, answer, payload, answer_detail)
    VALUES (p_command, perennial_now(), NULL, 3, 1, NULL, convert_to(p_key::text || '|' || p_digest::text, 'UTF8'), NULL);
    PERFORM pg_sleep(p_hold);
    RETURN 'held keyed send: one caller command row';
END $$;

-- A frontier (or any engine writer) that holds a limit key lock and sends with the same key: it inserts the key row
-- with ON CONFLICT DO NOTHING (it waits for an uncommitted insert of the same key).
CREATE FUNCTION y56_engine_keyed_send(p_key uuid, p_digest uuid, p_limit_key int, p_hold float DEFAULT 0) RETURNS text
LANGUAGE plpgsql AS $$
DECLARE
    v_id uuid := uuidv7();
    v_n int;
BEGIN
    PERFORM pg_advisory_xact_lock(1213354828, p_limit_key);
    INSERT INTO perennial_idempotency_keys (key_digest, subject_id, request_digest, expires_at, keep, subject_kind, state, end_kind) VALUES (p_key, v_id, p_digest, NULL, interval '1 day', 1, 1, NULL)
    ON CONFLICT (key_digest) DO NOTHING;
    GET DIAGNOSTICS v_n = ROW_COUNT;
    PERFORM pg_sleep(p_hold);
    RETURN CASE WHEN v_n = 1 THEN 'key written: a new run' ELSE 'key found: replayed or conflict' END;
END $$;

-- the relay applies the oldest queued caller command (FOR UPDATE SKIP LOCKED) in one engine transaction: the key
-- row (insert, or the found row compared by request digest), the new run, and the stored answer.
CREATE FUNCTION y56_relay_apply(p_hold float DEFAULT 0) RETURNS text LANGUAGE plpgsql AS $$
DECLARE
    c record;
    v_key uuid;
    v_digest uuid;
    v_n int;
    v_found record;
    v_answer smallint;
    v_text text;
BEGIN
    SELECT * INTO c FROM perennial_caller_commands WHERE applied_at IS NULL ORDER BY queued_at
    LIMIT 1 FOR UPDATE SKIP LOCKED;
    IF NOT FOUND THEN
        RETURN 'no queued command';
    END IF;
    v_key := split_part(convert_from(c.payload, 'UTF8'), '|', 1)::uuid;
    v_digest := split_part(convert_from(c.payload, 'UTF8'), '|', 2)::uuid;
    PERFORM perennial_id_range_admit(ARRAY[bench_range_id(1::smallint, c.command_id)]);
    INSERT INTO perennial_idempotency_keys (key_digest, subject_id, request_digest, expires_at, keep, subject_kind, state, end_kind) VALUES (v_key, c.command_id, v_digest, NULL, interval '1 day', 1, 1, NULL)
    ON CONFLICT (key_digest) DO NOTHING;
    GET DIAGNOSTICS v_n = ROW_COUNT;
    IF v_n = 1 THEN
        PERFORM y56_task(c.command_id);
        v_answer := 1;
        v_text := 'applied: a new run';
    ELSE
        SELECT * INTO v_found FROM perennial_idempotency_keys WHERE key_digest = v_key FOR UPDATE;
        IF v_found.request_digest = v_digest THEN
            v_answer := 2;
            v_text := 'KeyReplayed';
        ELSE
            v_answer := 3;
            v_text := 'refused at apply: KEY_CONFLICT';
        END IF;
    END IF;
    UPDATE perennial_caller_commands SET state = 2, applied_at = perennial_now(), answer = v_answer, payload = NULL
    WHERE command_id = c.command_id;
    PERFORM pg_sleep(p_hold);
    RETURN v_text || ' (command ' || left(c.command_id::text, 8) || ')';
END $$;

-- an admission of a creator into one id range (shared mode), held p_hold seconds.
CREATE FUNCTION y56_admit(p_range int, p_hold float DEFAULT 0) RETURNS text LANGUAGE plpgsql AS $$
DECLARE
    v_not_open integer[];
BEGIN
    v_not_open := perennial_id_range_admit(ARRAY[p_range]);
    PERFORM pg_sleep(p_hold);
    RETURN CASE WHEN cardinality(v_not_open) = 0 THEN 'admitted' ELSE 'refused: range not open' END;
END $$;

-- the close of a range. p_try true: the lock is tried; false: nothing written. p_try false: the
-- close waits for the lock.
CREATE FUNCTION y56_close(p_range int, p_try boolean, p_hold float DEFAULT 0) RETURNS text LANGUAGE plpgsql AS $$
BEGIN
    IF p_try THEN
        IF NOT pg_try_advisory_xact_lock(1213354825, p_range) THEN
            RETURN 'try answered false: nothing written';
        END IF;
    ELSE
        PERFORM pg_advisory_xact_lock(1213354825, p_range);
    END IF;
    -- the close writes no xact_id_max (a range drops by its period alone)
    UPDATE perennial_partition_ranges SET state = 2, closed_at = perennial_clock_timestamp()
    WHERE range_id = p_range AND state = 1;
    PERFORM pg_sleep(p_hold);
    RETURN 'closed';
END $$;

-- a recorded cancel of workflow run p_target by the durable function run p_issuer (step kind 24). p_old_form
-- : the issuer's row, X(target), then the target's row for its compare-and-swap.
-- : the run rows of the issuer and of the target in ascending id order first, then X(target).
CREATE FUNCTION y56_recorded_cancel(p_issuer uuid, p_step int, p_target uuid, p_old_form boolean DEFAULT false,
                                    p_pause_between float DEFAULT 0, p_hold float DEFAULT 0) RETURNS text
LANGUAGE plpgsql AS $$
DECLARE
    v_n int;
    v_command uuid := md5(p_issuer::text || '|' || p_step)::uuid;
BEGIN
    IF p_old_form THEN
        PERFORM 1 FROM perennial_workflow_runs WHERE id = p_issuer FOR UPDATE;
        PERFORM pg_advisory_xact_lock(1213354823, perennial_workflow_run_lock_key(p_target));
        PERFORM pg_sleep(p_pause_between);
        PERFORM 1 FROM perennial_workflow_runs WHERE id = p_target FOR UPDATE;
    ELSE
        PERFORM 1 FROM perennial_workflow_runs WHERE id IN (p_issuer, p_target) ORDER BY id FOR UPDATE;
        PERFORM pg_sleep(p_pause_between);
        PERFORM pg_advisory_xact_lock(1213354823, perennial_workflow_run_lock_key(p_target));
    END IF;
    IF EXISTS (SELECT 1 FROM perennial_operator_commands WHERE command_id = v_command) THEN
        RETURN 'AlreadyApplied';
    END IF;
    UPDATE perennial_workflow_runs SET state = 4, intended_end = 9, ending_started_at = perennial_now(),
        ending_task_policy = 2, ending_cause = 10, pause_reason = NULL, pause_event_seq = NULL, pending_version_id = NULL
    WHERE id = p_target AND state IN (1, 2);
    GET DIAGNOSTICS v_n = ROW_COUNT;
    IF v_n = 1 THEN
        INSERT INTO perennial_operator_commands (command_id, subject_id, issued_by_run_id, applied_at,
            issued_by_step_seq, kind, answer, operator_reason)
        VALUES (v_command, p_target, p_issuer, perennial_now(), p_step, 5, 1, 'recorded cancel');
        WITH feed_w AS (INSERT INTO perennial_workflow_run_events (workflow_run_id, seq, at, kind, code, retention_class_id, data) VALUES (p_target, nextval('perennial_workflow_run_event_seq'), perennial_now(),
                1, 16, 3, uuid_send(p_issuer) || int4send(p_step) || uuid_send(v_command)) RETURNING workflow_run_id AS feed_subject, at AS feed_at)
INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) SELECT pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'), count(*)::smallint, string_agg(perennial_feed_event(8::smallint, feed_subject, NULL, NULL, NULL, NULL, feed_at, NULL, NULL), ''::bytea) FROM feed_w HAVING count(*) > 0;  -- cause 16
    END IF;
    INSERT INTO perennial_workflow_run_steps (workflow_run_id, step_seq, kind, state, retention_class_id, segment,
        started_at, ended_at, ended_rank, target_workflow_run_id, span_id, wake_up_span_id, outcome_error_code_id, envelope)
    VALUES (p_issuer, p_step, 7, CASE WHEN v_n = 1 THEN 4 ELSE 5 END, 3, 1, perennial_now(), perennial_now(), p_step + 1,
            p_target, perennial_mint_span_id(), perennial_mint_span_id(), CASE WHEN v_n = 1 THEN NULL ELSE 19 END, '\x03');
    PERFORM pg_sleep(p_hold);
    RETURN CASE WHEN v_n = 1 THEN 'cancel applied (cause 16 CANCELLED_BY_RUN)' ELSE 'refused: compare-and-swap found another state' END;
END $$;

-- An operator command on workflow run p_target (pause 1 -> 2): its row, then X(target) (2.11).
CREATE FUNCTION y56_operator_pause(p_target uuid, p_hold_after_row float DEFAULT 0, p_hold float DEFAULT 0)
RETURNS text LANGUAGE plpgsql AS $$
DECLARE
    v_n int;
BEGIN
    PERFORM 1 FROM perennial_workflow_runs WHERE id = p_target FOR UPDATE;
    PERFORM pg_sleep(p_hold_after_row);
    PERFORM pg_advisory_xact_lock(1213354823, perennial_workflow_run_lock_key(p_target));
    UPDATE perennial_workflow_runs SET state = 2, pause_reason = 1, pause_event_seq = nextval('perennial_workflow_run_event_seq')
    WHERE id = p_target AND state = 1;
    GET DIAGNOSTICS v_n = ROW_COUNT;
    PERFORM pg_sleep(p_hold);
    RETURN CASE WHEN v_n = 1 THEN 'pause applied' ELSE 'pause refused: compare-and-swap found another state' END;
END $$;
