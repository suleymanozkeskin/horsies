-- test suite,: the path statements in form
-- (the attempt queue and the wake-up queue, no xact_id where removed it and a feed group row with
-- every insert of a feed fact, the schedule state by schedule_name_id with its firing state, the
-- hook target version, the codes). paths_v56_lib.sql:
-- copy. Every statement names the
-- columns: no end request column on a run and no names_end_request on a step (a step whose form named the
-- end request names the reserved signal name 'perennial.end_request' of its workflow instead); a signal names
-- payload_digest; a key names its two windows and its end kind; a wait that names a signal has its until
-- . The clock is perennial_now and perennial_clock_timestamp.
-- request_end (a_request_end) is the command: the end window and one signal of the reserved name; the
-- matching (a_signal_send, a_phase1_wait) has no end request item and no rank. The end-wait functions of
-- paths_v56_part.sql use the change waiter tables with fact 1, and the answer read of a call
-- follows.
-- copy: the schedule fire writes its run with fired_by and skipped_before (origin 2) and no
-- fire record; nothing else changes. Run after and v55_setup.sql.
-- The statements of the path cases. Run after and
-- v54_setup.sql. Part 1 is attack_v53_lib.sql on the rows: a hook list names hook targets
-- ; the cancel request is the end request, a wait member:
-- no delivery record (kind 12), no window shortening, phase 1 consumes command 11 and gives the request its rank;
-- the signal matching tests the end request item too. The bounded start (part L of the
-- library) is removed with. Part 2 holds the statements of the X and Y paths on rows: a run limit by key,
-- the recorded calls to other runs, a delayed start, a workflow run rerun, a schedule fire with a
-- pause and a resume, a drain request, a join node. Class 3 (workflow
-- family, 30 days) and class 1 (task family); workflow version 2 is a durable function, version 1 a graph
-- (v54_setup.sql); task name 1 is the hook task (queue 1, isolated: attempt route 1).
-- Used by amendments_v53_on_v54.sql, amendments_v54.sql and the demonstrations J, K and M.
\set ON_ERROR_STOP on

-- every registered workflow has the reserved signal name of the end request (buffer 1).
INSERT INTO perennial_signal_names (signal_name_id, workflow_id, buffer_limit, match_key_rule, name)
SELECT 900 + workflow_id, workflow_id, 1, 1, 'perennial.end_request' FROM perennial_workflows
ON CONFLICT (workflow_id, name) DO NOTHING;

-- The hook targets of the cases: 1 task 1 with a 1 hour deadline, 2 task 1 with no deadline, 3 task 1 with a
-- 2 hour deadline, 4 workflow 2 (a durable function; its newest version is 2).
-- a workflow hook target names its version (version 2 of workflow 2 here)
INSERT INTO perennial_hook_targets (hook_target_id, task_name_id, workflow_version_id, deadline_length, kind, deadline_kind)
VALUES (1, 1, NULL, interval '1 hour', 1, 1), (2, 1, NULL, NULL, 1, 2), (3, 1, NULL, interval '2 hours', 1, 1),
       (4, NULL, 2, NULL, 2, NULL)
ON CONFLICT DO NOTHING;

-- An engine-made id in the range of the run tree: the 48-bit time of the owner's id, version 8,
-- the rest from a digest of the tagged value. p_kind: 4 a step task run, 5 step hook task run, 6 run hook task run,
-- 7 child run, 8 step hook workflow run, 9 run hook workflow run.
CREATE FUNCTION a_hook_id(p_kind int, p_run uuid, p_step int, p_index int) RETURNS uuid LANGUAGE sql IMMUTABLE AS $$
    SELECT (left(p_run::text, 13) || '-8' || substr(h, 1, 3) || '-8' || substr(h, 4, 3) || '-' || substr(h, 7, 12))::uuid
    FROM (SELECT md5(p_kind || '|' || p_run || '|' || coalesce(p_step::text, '-') || '|' || p_index) AS h) s
$$;

-- A workflow run with every column named. Durable (form 2) unless p_form = 1 (a built graph). Origin 1, a root.
CREATE FUNCTION a_run(p_id uuid, p_state smallint, p_open_steps int, p_gen bigint, p_wake_state smallint,
                      p_form smallint DEFAULT 2, p_deadline timestamptz DEFAULT NULL) RETURNS void LANGUAGE sql AS $$
WITH feed_w AS (INSERT INTO perennial_workflow_runs (id, root_workflow_run_id, parent_workflow_run_id, request_digest, key_digest, limit_key_digest, rerun_of_workflow_run_id, rerun_root_workflow_run_id, started_by_workflow_run_id, hook_of_workflow_run_id, trace_id, started_at, due_at, ended_at, ending_started_at, deadline, end_window_ends_at, pause_event_seq, quarantine_event_seq, quarantined_at, ended_xact_id, wake_up_generation, wake_up_began_at, workflow_version_id, shape_id, parent_step_seq, open_steps, failed_steps, next_ended_rank, segment, segment_first_seq, wake_up_worker_id, run_limit_id, started_by_step_seq, hook_of_step_seq, schedule_name_id, state, pause_reason, quarantine_reason, intended_end, form, depth, wake_up_state, wake_up_crash_count, wake_up_suspect_count, wake_up_placement, build_stage, origin, hook_index, ending_task_policy, retention_class_id, input, result_or_error, key_text, quarantine_detail, trace_carrier, state_change_seq, wake_up_span_id, run_trace_id, run_span_id) VALUES (p_id, p_id, NULL, p_id, NULL, NULL, NULL, NULL, NULL, NULL, NULL, perennial_now() - interval '1 minute', perennial_now() - interval '1 minute', NULL, NULL, p_deadline, NULL, NULL, NULL, NULL, NULL, p_gen, CASE WHEN p_wake_state = 2 THEN perennial_now() END, CASE WHEN p_form = 2 THEN 2 ELSE 1 END, CASE WHEN p_form = 1 THEN 1 END, NULL, p_open_steps, 0, 1, CASE WHEN p_form = 2 THEN 1 END, CASE WHEN p_form = 2 THEN 0 END, CASE WHEN p_wake_state = 2 THEN 7 END, NULL, NULL, NULL, NULL, p_state, NULL, NULL, NULL, p_form, 0, p_wake_state, 0, 0, 1, CASE WHEN p_form = 1 THEN 1 END, 1, NULL, NULL, 3, '\x00', NULL, NULL, NULL, NULL, 1, CASE WHEN p_wake_state = 2 THEN perennial_mint_span_id() END, perennial_mint_trace_id(), perennial_mint_span_id()) RETURNING id AS feed_subject, started_at AS feed_at)
INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) SELECT pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'), count(*)::smallint, string_agg(perennial_feed_event(4::smallint, feed_subject, NULL, NULL, NULL, NULL, feed_at, NULL, NULL), ''::bytea) FROM feed_w HAVING count(*) > 0
$$;

-- A step with every column named. p_hooks: the hook target ids of a durable task or child step (NULL: none).
-- p_end_request: kinds 13 and 14, the end request is a member (false when not given).
CREATE FUNCTION a_step(p_run uuid, p_seq int, p_kind smallint, p_state smallint, p_hooks int[] DEFAULT NULL,
                       p_members int[] DEFAULT NULL, p_signals int[] DEFAULT NULL, p_due timestamptz DEFAULT NULL,
                       p_form smallint DEFAULT 2, p_end_request boolean DEFAULT NULL) RETURNS void LANGUAGE sql AS $$
INSERT INTO perennial_workflow_run_steps (workflow_run_id, task_run_id, child_workflow_run_id, input_digest, target_workflow_run_id, due_at, started_at, ended_at, inline_attempt_claimed_at, inline_attempt_began_at, inline_attempt_claim_generation, step_seq, ended_rank, input_rank_bound, segment, remaining_members, remaining_dependencies, succeeded_dependencies, failed_dependencies, kind, state, retention_class_id, static_input, signal_name_ids, wait_member_step_seqs, hook_target_ids, span_id, wake_up_span_id)
VALUES (p_run, CASE WHEN p_kind IN (1, 2, 3) AND p_state >= 3 THEN a_hook_id(4, p_run, p_seq, 0) END, CASE WHEN p_kind = 4 AND p_state >= 3 AND p_state <> 5 THEN a_hook_id(7, p_run, p_seq, 0) END, CASE WHEN p_form = 2 THEN md5(p_seq::text)::uuid END, NULL, coalesce(p_due, CASE WHEN p_kind IN (13, 14) AND (p_signals IS NOT NULL OR p_end_request IS TRUE)
                             THEN perennial_now() + interval '1 day' END), CASE WHEN p_state >= 3 THEN perennial_now() END, CASE WHEN p_state >= 4 THEN perennial_now() END, NULL, NULL, NULL, p_seq, CASE WHEN p_state >= 4 THEN p_seq END, CASE WHEN p_form = 1 AND p_kind IN (1, 2, 3) AND p_state >= 3 THEN 1 END, CASE WHEN p_form = 2 THEN 1 END, CASE WHEN p_kind IN (14, 15) THEN cardinality(p_members) END, CASE WHEN p_form = 1 THEN 0 END, CASE WHEN p_form = 1 THEN 0 END, CASE WHEN p_form = 1 THEN 0 END, p_kind, p_state, 3, NULL, (CASE WHEN CASE WHEN p_kind IN (13, 14) THEN coalesce(p_end_request, false) END IS TRUE THEN coalesce(p_signals, '{}'::integer[]) || (SELECT n.signal_name_id FROM perennial_signal_names n JOIN perennial_workflow_versions v ON v.workflow_id = n.workflow_id JOIN perennial_workflow_runs r ON r.workflow_version_id = v.workflow_version_id WHERE r.id = p_run AND r.retention_class_id = 3 AND n.name = 'perennial.end_request') ELSE p_signals END), p_members, p_hooks, perennial_mint_span_id(), perennial_mint_span_id())
$$;

-- The task run and the attempt entry of a durable queued step (origin 4), so a stop or an end has rows to act on.
CREATE FUNCTION a_step_work(p_run uuid, p_seq int, p_entry_state smallint) RETURNS void LANGUAGE sql AS $$
WITH feed_w AS (INSERT INTO perennial_task_runs (id, workflow_run_id, sent_by_workflow_run_id, limit_key_digest, request_digest, key_digest, rerun_of_task_run_id, rerun_root_task_run_id, trace_id, sent_at, due_at, deadline, deadline_scope, task_name_id, route_id, options_id, step_seq, sent_by_step_seq, run_limit_id, schedule_name_id, priority, max_attempts, retention_class_id, origin, hook_index, invocation, input, trace_carrier, key_text) VALUES (a_hook_id(4, p_run, p_seq, 0), p_run, NULL, NULL, NULL, NULL, NULL, NULL, NULL, perennial_now(), perennial_now(), NULL, NULL, 2, 1, 1, p_seq, NULL, NULL, NULL, 50, 3, 3, 4, NULL, 1, '\x00', NULL, NULL) RETURNING id AS feed_subject, sent_at AS feed_at)
INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) SELECT pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'), count(*)::smallint, string_agg(perennial_feed_event(1::smallint, feed_subject, NULL, NULL, NULL, NULL, feed_at, NULL, NULL), ''::bytea) FROM feed_w HAVING count(*) > 0;
INSERT INTO perennial_attempt_queue (task_run_id, workflow_run_id, limit_key_digest, due_at, lease_until, claimed_at, parked_at, claim_generation, begun_at, stop_requested_at, deadline, limit_wait_seq, route_id, worker_id, task_name_id, run_limit_id, priority, state, attempt, claims, origin, suspect_count, stop_cause, retention_class_id, queue_stripe, cluster_stripe, step_seq) VALUES (a_hook_id(4, p_run, p_seq, 0), p_run, NULL, perennial_now(), CASE WHEN p_entry_state IN (2, 3) THEN perennial_now() + interval '1 minute' END,
        CASE WHEN p_entry_state IN (2, 3) THEN perennial_now() END, NULL, CASE WHEN p_entry_state IN (2, 3) THEN 7 END,
        CASE WHEN p_entry_state = 3 THEN perennial_now() END, NULL, NULL, NULL, 1, CASE WHEN p_entry_state IN (2, 3) THEN 7 END, 2,
        NULL, 50, p_entry_state, 1, CASE WHEN p_entry_state IN (2, 3) THEN 1 ELSE 0 END, 4, 0, NULL, 3, NULL, NULL, p_seq)
$$;

------------------------------------------------------------------------------------------------------------------------
-- J. The hook start inside the transaction that writes the end
------------------------------------------------------------------------------------------------------------------------

-- The hook runs of one ended subject (a step, or the run when p_step is NULL), written in the caller's transaction:
-- for each hook target in index order, a task run (origin 5 or 6) with its attempt entry, or a workflow run of the
-- target workflow's newest version (origin 6) in the subject's run tree at depth + 1 with its wake-up entry; a hook
-- workflow run past the depth bound (32) is not started and event kind 11 records it. Fixed ids and ON CONFLICT
-- DO NOTHING: a repeated end writes nothing. Returns (task runs written, workflow runs written, not started).
CREATE FUNCTION a_hook_runs(p_run uuid, p_step int, p_targets int[]) RETURNS int[] LANGUAGE plpgsql AS $f$
DECLARE
    r perennial_workflow_runs%ROWTYPE; h record; v_tasks int := 0; v_flows int := 0; v_skipped int := 0; v_n int;
    v_id uuid; v_version int;
BEGIN
    SELECT * INTO r FROM perennial_workflow_runs WHERE id = p_run AND retention_class_id = 3;
    FOR h IN SELECT t.*, x.ord::smallint AS hook_index FROM unnest(p_targets) WITH ORDINALITY AS x(target_id, ord)
             JOIN perennial_hook_targets t ON t.hook_target_id = x.target_id ORDER BY x.ord LOOP
        IF h.kind = 1 THEN
            v_id := a_hook_id(CASE WHEN p_step IS NULL THEN 6 ELSE 5 END, p_run, p_step, h.hook_index);
            WITH feed_w AS (INSERT INTO perennial_task_runs (id, workflow_run_id, sent_by_workflow_run_id, limit_key_digest, request_digest, key_digest, rerun_of_task_run_id, rerun_root_task_run_id, trace_id, sent_at, due_at, deadline, deadline_scope, task_name_id, route_id, options_id, step_seq, sent_by_step_seq, run_limit_id, schedule_name_id, priority, max_attempts, retention_class_id, origin, hook_index, invocation, input, trace_carrier, key_text)
            SELECT v_id, p_run, NULL, NULL, NULL, NULL, NULL, NULL, NULL, perennial_now(), perennial_now(), perennial_now() + h.deadline_length, CASE WHEN (perennial_now() + h.deadline_length) IS NULL THEN NULL ELSE 2 END, h.task_name_id, 1, 1, p_step, NULL, NULL, NULL, v.wake_up_priority, 3, 3, CASE WHEN p_step IS NULL THEN 6 ELSE 5 END, h.hook_index, 1, decode(md5('ref|' || p_run || '|' || coalesce(p_step::text, '-')), 'hex'), NULL, NULL FROM perennial_workflow_versions v WHERE v.workflow_version_id = r.workflow_version_id
            ON CONFLICT (id, retention_class_id) DO NOTHING RETURNING id AS feed_subject, sent_at AS feed_at),
feed_g AS (INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) SELECT pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'), count(*)::smallint, string_agg(perennial_feed_event(1::smallint, feed_subject, NULL, NULL, NULL, NULL, feed_at, NULL, NULL), ''::bytea) FROM feed_w HAVING count(*) > 0)
SELECT count(*) INTO v_n FROM feed_w;
    -- v_n holds the count of the inserted fact rows (read from feed_w above)
    NULL;
            IF v_n = 1 THEN
                INSERT INTO perennial_attempt_queue (task_run_id, workflow_run_id, due_at, lease_until, claimed_at, parked_at, claim_generation, begun_at, stop_requested_at, deadline, route_id, worker_id, task_name_id, priority, state, attempt, claims, origin, suspect_count, stop_cause, retention_class_id, queue_stripe, cluster_stripe)
                SELECT t.id, p_run, perennial_now(), NULL, NULL, NULL, NULL, NULL, NULL, t.deadline, t.route_id, NULL,
                       t.task_name_id, t.priority, 1, 1, 0, t.origin, 0, NULL, 3, NULL, NULL
                FROM perennial_task_runs t WHERE t.id = v_id AND t.retention_class_id = 3
                ON CONFLICT (task_run_id) DO NOTHING;
                v_tasks := v_tasks + 1;
            END IF;
        ELSE
            IF r.depth + 1 > 32 THEN
                WITH feed_w AS (INSERT INTO perennial_workflow_run_events (workflow_run_id, seq, at, step_seq, kind, code, retention_class_id, data, operator_reason) VALUES (p_run, nextval('perennial_workflow_run_event_seq'), perennial_now(),
                        p_step, 10, 1, 3, decode(lpad(to_hex(h.hook_index::integer), 4, '0'), 'hex'), NULL) RETURNING workflow_run_id AS feed_subject, at AS feed_at)
INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) SELECT pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'), count(*)::smallint, string_agg(perennial_feed_event(8::smallint, feed_subject, NULL, NULL, NULL, NULL, feed_at, NULL, NULL), ''::bytea) FROM feed_w HAVING count(*) > 0;
                -- event kind 10, code 1: the depth limit
                v_skipped := v_skipped + 1;
                CONTINUE;
            END IF;
            v_version := h.workflow_version_id;  -- the version that the hook declaration names
            v_id := a_hook_id(CASE WHEN p_step IS NULL THEN 9 ELSE 8 END, p_run, p_step, h.hook_index);
            WITH feed_w AS (INSERT INTO perennial_workflow_runs (id, root_workflow_run_id, parent_workflow_run_id, request_digest, key_digest, limit_key_digest, rerun_of_workflow_run_id, rerun_root_workflow_run_id, started_by_workflow_run_id, hook_of_workflow_run_id, trace_id, started_at, due_at, ended_at, ending_started_at, deadline, end_window_ends_at, pause_event_seq, quarantine_event_seq, quarantined_at, ended_xact_id, wake_up_generation, wake_up_began_at, workflow_version_id, shape_id, parent_step_seq, open_steps, failed_steps, next_ended_rank, segment, segment_first_seq, wake_up_worker_id, run_limit_id, started_by_step_seq, hook_of_step_seq, schedule_name_id, state, pause_reason, quarantine_reason, intended_end, form, depth, wake_up_state, wake_up_crash_count, wake_up_suspect_count, wake_up_placement, build_stage, origin, hook_index, ending_task_policy, retention_class_id, input, result_or_error, key_text, quarantine_detail, trace_carrier, state_change_seq, run_trace_id, run_span_id) VALUES (v_id, r.root_workflow_run_id, NULL, md5('hook|' || v_id)::uuid, NULL, NULL, NULL, NULL, NULL, p_run, NULL, perennial_now(), perennial_now(), NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, v_version, NULL, NULL, 0, 0, 1, 1, 0, NULL, NULL, NULL, p_step, NULL, 1, NULL, NULL, NULL, 2, r.depth + 1, 1, 0, 0, 1, NULL, 6, h.hook_index, NULL, 3, decode(md5('ref|' || p_run || '|' || coalesce(p_step::text, '-')), 'hex'), NULL, NULL, NULL, NULL, 1, perennial_mint_trace_id(), perennial_mint_span_id())
            ON CONFLICT (id, retention_class_id) DO NOTHING RETURNING id AS feed_subject, started_at AS feed_at),
feed_g AS (INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) SELECT pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'), count(*)::smallint, string_agg(perennial_feed_event(4::smallint, feed_subject, NULL, NULL, NULL, NULL, feed_at, NULL, NULL), ''::bytea) FROM feed_w HAVING count(*) > 0)
SELECT count(*) INTO v_n FROM feed_w;
    -- v_n holds the count of the inserted fact rows (read from feed_w above)
    NULL;
            IF v_n = 1 THEN
                INSERT INTO perennial_wake_up_queue (workflow_run_id, due_at, claimed_at, parked_at, claim_generation, deadline, route_id, worker_id, priority, state, retention_class_id, queue_stripe, cluster_stripe) VALUES (v_id, perennial_now(), NULL, NULL, NULL, NULL, 4, NULL, 50, 1, 3, NULL, NULL)
                ON CONFLICT (workflow_run_id) DO NOTHING;
                v_flows := v_flows + 1;
            END IF;
        END IF;
    END LOOP;
    RETURN ARRAY[v_tasks, v_flows, v_skipped];
END $f$;

-- A wake-up slice, phase 1, for 'step ended' items: the CAS of each ended step from state 3 and, in the same
-- transaction, the hook runs of each ended step that has work (a_hook_runs). The workflow run fence comes first; a
-- fence that fails writes nothing. p_graph_hooks: for a graph step, the node's hook target list from the shape.
CREATE FUNCTION a_slice_record_ends(p_run uuid, p_gen bigint, p_steps int[], p_outcomes int[],
                                    p_graph_hooks int[] DEFAULT NULL, p_hold double precision DEFAULT 0)
RETURNS text LANGUAGE plpgsql AS $f$
DECLARE v_rank int; v_ended int := 0; s record; v_w int[]; v_tasks int := 0; v_flows int := 0; v_skipped int := 0;
BEGIN
    SELECT next_ended_rank INTO v_rank FROM perennial_workflow_runs
    WHERE id = p_run AND retention_class_id = 3 AND wake_up_generation = p_gen AND wake_up_state = 2 FOR UPDATE;
    IF NOT FOUND THEN RETURN 'fence failed: nothing written'; END IF;
    FOR s IN
        UPDATE perennial_workflow_run_steps st
        SET state = CASE x.outcome_kind WHEN 1 THEN 4 WHEN 2 THEN 5 ELSE 7 END, ended_at = perennial_now(),
            ended_rank = v_rank + x.ord - 1
        FROM unnest(p_steps, p_outcomes) WITH ORDINALITY AS x(step_seq, outcome_kind, ord)
        WHERE st.workflow_run_id = p_run AND st.retention_class_id = 3 AND st.step_seq = ANY (p_steps)
          AND st.step_seq = x.step_seq AND st.state = 3
        RETURNING st.step_seq, coalesce(st.hook_target_ids, p_graph_hooks) AS hooks, st.kind
    LOOP
        v_ended := v_ended + 1;
        IF s.kind IN (1, 2, 3, 4) AND s.hooks IS NOT NULL THEN
            v_w := a_hook_runs(p_run, s.step_seq, s.hooks);
            v_tasks := v_tasks + v_w[1]; v_flows := v_flows + v_w[2]; v_skipped := v_skipped + v_w[3];
        END IF;
    END LOOP;
    UPDATE perennial_workflow_runs SET open_steps = open_steps - v_ended, next_ended_rank = next_ended_rank + v_ended
    WHERE id = p_run AND retention_class_id = 3;
    PERFORM pg_sleep(p_hold);
    RETURN format('steps ended %s, hook task runs %s, hook workflow runs %s, not started %s', v_ended, v_tasks, v_flows,
                  v_skipped);
END $f$;

-- E1 with the run hooks of the version: the fence, lock X(R), the CAS state IN (1, 4) to completed
-- with the end position, then the hook runs of the version's list, in the same transaction.
CREATE FUNCTION a_e1(p_run uuid, p_gen bigint, p_hold double precision DEFAULT 0) RETURNS text LANGUAGE plpgsql AS $f$
DECLARE v_changed int; v_w int[] := ARRAY[0, 0, 0]; v_list int[];
BEGIN
    PERFORM 1 FROM perennial_workflow_runs
    WHERE id = p_run AND retention_class_id = 3 AND wake_up_generation = p_gen AND wake_up_state = 2 FOR UPDATE;
    IF NOT FOUND THEN RETURN 'E1: fence failed: nothing written'; END IF;
    PERFORM pg_advisory_xact_lock(1213354823, perennial_workflow_run_lock_key(p_run));
    UPDATE perennial_workflow_runs SET state = 7, ended_at = perennial_now(), ended_xact_id = pg_current_xact_id()::text::bigint,
        wake_up_state = 1, wake_up_span_id = NULL, wake_up_began_at = NULL, wake_up_worker_id = NULL
    WHERE id = p_run AND retention_class_id = 3 AND wake_up_generation = p_gen AND state IN (1, 4) AND open_steps = 0;
    GET DIAGNOSTICS v_changed = ROW_COUNT;
    IF v_changed = 1 THEN
        SELECT v.hook_target_ids INTO v_list FROM perennial_workflow_runs w
        JOIN perennial_workflow_versions v ON v.workflow_version_id = w.workflow_version_id
        WHERE w.id = p_run AND w.retention_class_id = 3;
        IF v_list IS NOT NULL THEN v_w := a_hook_runs(p_run, NULL, v_list); END IF;
    END IF;
    PERFORM pg_sleep(p_hold);
    RETURN format('E1: run rows changed %s, run hook task runs %s, run hook workflow runs %s', v_changed, v_w[1], v_w[2]);
END $f$;

-- The probes of the retention close (2.13) on the range of one run tree, with no update: are there attempt entries
-- (hook task runs) in the range, and open workflow runs?
CREATE FUNCTION a_close_probe(p_run uuid) RETURNS text LANGUAGE sql AS $$
SELECT format('hook entries in range %s, open runs %s',
    EXISTS (SELECT 1 FROM perennial_attempt_queue WHERE retention_class_id = 3
            AND task_run_id >= (left(p_run::text, 13) || '-0000-0000-000000000000')::uuid
            AND task_run_id <= (left(p_run::text, 13) || '-ffff-ffff-ffffffffffff')::uuid)::text,
    EXISTS (SELECT 1 FROM perennial_workflow_runs WHERE retention_class_id = 3 AND ended_at IS NULL
            AND id >= (left(p_run::text, 13) || '-0000-0000-000000000000')::uuid
            AND id <= (left(p_run::text, 13) || '-ffff-ffff-ffffffffffff')::uuid)::text)
$$;

------------------------------------------------------------------------------------------------------------------------
-- K. The end request as a wait member: the command, its consumption by phase 1, the signal matching
------------------------------------------------------------------------------------------------------------------------

-- request_end: the row lock, lock X(R), the command id probe, the CAS state = 1 AND form = 2, the facts, the event
-- (kind 8), the inbox item (command 11), the command row (kind 11, answer 1), the wake. A second request changes
-- nothing (EndAlreadyRequested; no window shortening). A run that waits for a limit place: its wake-up in state 6
-- takes the least of its timers in deadline.
CREATE FUNCTION a_request_end(p_run uuid, p_command uuid, p_window interval, p_hold double precision DEFAULT 0)
RETURNS text LANGUAGE plpgsql AS $f$
-- the row lock, lock X(R), the command id probe, the state test, the dedup probe of the end request signal
-- (one per run: EndAlreadyRequested), the end window (both forms), the signal row of the reserved name with the
-- matching of 2.6.2 (its answer Delivered or Buffered), its inbox item (kind 2), the command row (kind 11, answer 1),
-- the wake. No event kind 8, no inbox command 11, no rank.
DECLARE r perennial_workflow_runs%ROWTYPE; v_found smallint; v_name int; v_wait int; v_answer smallint; v_seq bigint;
        v_dedup uuid := md5('end request|' || p_run)::uuid; v_payload bytea;
BEGIN
    SELECT * INTO r FROM perennial_workflow_runs WHERE id = p_run AND retention_class_id = 3 FOR UPDATE;
    PERFORM pg_advisory_xact_lock(1213354823, perennial_workflow_run_lock_key(p_run));
    SELECT answer INTO v_found FROM perennial_operator_commands WHERE command_id = p_command;
    IF FOUND THEN RETURN 'AlreadyApplied (answer ' || v_found || ')'; END IF;
    -- a graph run refuses request_end; nothing is written
    IF r.form = 1 THEN RETURN 'refused: RUN_OF_ANOTHER_DEFINITION'; END IF;
    IF r.state BETWEEN 7 AND 10 THEN RETURN 'refused: WORKFLOW_RUN_ALREADY_ENDED'; END IF;
    IF r.state <> 1 THEN RETURN 'refused: COMMAND_NOT_ALLOWED_IN_STATE (state ' || r.state || ')'; END IF;
    IF EXISTS (SELECT 1 FROM perennial_workflow_run_signals WHERE workflow_run_id = p_run AND retention_class_id = 3
               AND dedup_digest = v_dedup) THEN
        RETURN 'EndAlreadyRequested (window ends ' || r.end_window_ends_at || '); nothing written';
    END IF;
    SELECT n.signal_name_id INTO v_name FROM perennial_signal_names n JOIN perennial_workflow_versions v
        ON v.workflow_id = n.workflow_id WHERE v.workflow_version_id = r.workflow_version_id AND n.name = 'perennial.end_request';
    v_wait := a_match_new(p_run, v_name, perennial_clock_timestamp(), true);
    v_answer := CASE WHEN v_wait IS NULL THEN 2 ELSE 1 END;
    v_payload := convert_to(format('{"requested_at":"%s","window_ends_at":"%s","command_id":"%s","reason":"operator reason"}',
                                   perennial_clock_timestamp(), perennial_clock_timestamp() + p_window, p_command), 'UTF8');
    UPDATE perennial_workflow_runs SET end_window_ends_at = perennial_clock_timestamp() + p_window
    WHERE id = p_run AND retention_class_id = 3 AND state = 1;
    v_seq := nextval('perennial_workflow_run_signal_seq');
    WITH feed_w AS (INSERT INTO perennial_workflow_run_signals (workflow_run_id, dedup_digest, request_id, payload_digest, signal_seq, arrived_at, signal_name_id, consumed_by_step_seq, retention_class_id, accept_answer, buffered_count, payload) VALUES (p_run, v_dedup, p_command, md5(v_payload)::uuid, v_seq, perennial_clock_timestamp(), v_name, NULL, 3, v_answer, CASE WHEN v_answer = 2 THEN 1 ELSE NULL END, v_payload) RETURNING workflow_run_id AS feed_subject, arrived_at AS feed_at)
INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) SELECT pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'), count(*)::smallint, string_agg(perennial_feed_event(5::smallint, feed_subject, NULL, NULL, NULL, NULL, feed_at, NULL, NULL), ''::bytea) FROM feed_w HAVING count(*) > 0;
    INSERT INTO perennial_workflow_run_inbox (workflow_run_id, seq, signal_seq, step_seq, kind, outcome_kind, command, ending_task_policy, fact_kind)
    VALUES (p_run, nextval('perennial_workflow_run_inbox_seq'), v_seq, NULL, 2, NULL, NULL, NULL, NULL);
    INSERT INTO perennial_operator_commands (command_id, subject_id, applied_at, subject_number, kind, answer,
        answer_detail, operator_reason) VALUES (p_command, p_run, perennial_now(), NULL, 11, 1, NULL, 'operator reason');
    -- a waiting run: its entry in state 6 holds the least of its timers; else the wake (2.2.1)
    UPDATE perennial_wake_up_queue SET deadline = least(r.deadline, perennial_clock_timestamp() + p_window)
    WHERE workflow_run_id = p_run AND state = 6;
    UPDATE perennial_wake_up_queue SET due_at = perennial_now()
    WHERE workflow_run_id = p_run AND state = 1 AND due_at > perennial_now();
    INSERT INTO perennial_wake_up_queue (workflow_run_id, due_at, claimed_at, parked_at, claim_generation, deadline, route_id, worker_id, priority, state, retention_class_id, queue_stripe, cluster_stripe) VALUES (p_run, perennial_now(), NULL, NULL, NULL, NULL, 4, NULL, 50, 1, 3, NULL, NULL)
    ON CONFLICT (workflow_run_id) DO NOTHING;
    PERFORM pg_sleep(p_hold);
    RETURN 'EndRequestRecorded';
END $f$;

-- The suspend (2.4) of a durable wake-up: the fence, lock X(R), the entry fence, the inbox test; the next timer is the
-- least of the open waits, the workflow run deadline and the end window end; the entry is re-armed to it, or deleted
-- when there is none; the wake-up idle. p_hold: seconds before the commit.
CREATE FUNCTION a_suspend(p_run uuid, p_gen bigint, p_hold double precision DEFAULT 0) RETURNS text LANGUAGE plpgsql AS $f$
DECLARE r perennial_workflow_runs%ROWTYPE; v_next timestamptz;
BEGIN
    SELECT * INTO r FROM perennial_workflow_runs
    WHERE id = p_run AND retention_class_id = 3 AND wake_up_generation = p_gen AND wake_up_state = 2 FOR UPDATE;
    IF NOT FOUND THEN RETURN 'fence failed'; END IF;
    PERFORM pg_advisory_xact_lock(1213354823, perennial_workflow_run_lock_key(p_run));
    PERFORM 1 FROM perennial_wake_up_queue WHERE workflow_run_id = p_run AND claim_generation = p_gen AND state = 2
    FOR UPDATE;
    IF NOT FOUND THEN RETURN 'entry fence failed'; END IF;
    IF EXISTS (SELECT 1 FROM perennial_workflow_run_inbox WHERE workflow_run_id = p_run) THEN
        RETURN 'not suspended: inbox items wait; the next slice';
    END IF;
    SELECT least((SELECT min(due_at) FROM perennial_workflow_run_open_waits WHERE workflow_run_id = p_run AND due_at IS NOT NULL),
                 r.deadline, r.end_window_ends_at) INTO v_next;
    IF v_next IS NULL THEN
        DELETE FROM perennial_wake_up_queue WHERE workflow_run_id = p_run;
    ELSE
        UPDATE perennial_wake_up_queue SET state = 1, due_at = v_next, claimed_at = NULL, claim_generation = NULL,
            worker_id = NULL
        WHERE workflow_run_id = p_run;
    END IF;
    UPDATE perennial_workflow_runs SET wake_up_state = 1, wake_up_span_id = NULL, wake_up_began_at = NULL, wake_up_worker_id = NULL
    WHERE id = p_run AND retention_class_id = 3;
    PERFORM pg_sleep(p_hold);
    RETURN 'suspended; next timer ' || coalesce(v_next::text, 'none');
END $f$;

-- A claimed wake-up entry of run p_run with generation p_gen (the wake-up that runs).
CREATE FUNCTION a_wake_entry(p_run uuid, p_gen bigint) RETURNS void LANGUAGE sql AS $$
INSERT INTO perennial_wake_up_queue (workflow_run_id, due_at, claimed_at, parked_at, claim_generation, deadline, route_id, worker_id, priority, state, retention_class_id, queue_stripe, cluster_stripe) VALUES (p_run, perennial_now(), perennial_now(), NULL, p_gen, NULL, 4, 7, 50, 2, 3, NULL, NULL)
$$;

-- the matching of 2.6.2 for one new signal. Every unconsumed signal
-- of the run (any first answer, the end request too) in signal_seq order, then the new one last, takes the first open
-- wait (kinds 6, 13, 14) in step_seq order that accepts its name, that no earlier signal of this matching took, whose due
-- time is NULL or after the signal's arrival, and that no unconsumed member-end item of a wait for first
-- answers first. Returns the wait of the new signal, or NULL (Buffered).
CREATE FUNCTION a_match_new(p_run uuid, p_name int, p_arrived timestamptz, p_p3 boolean) RETURNS int
LANGUAGE plpgsql AS $f$
DECLARE v_taken int[] := '{}'; g record; v_wait int;
BEGIN
    FOR g IN SELECT x.signal_name_id AS name, x.arrived_at, false AS is_new, x.signal_seq
             FROM perennial_workflow_run_signals x
             WHERE x.workflow_run_id = p_run AND x.retention_class_id = 3 AND x.consumed_by_step_seq IS NULL
             UNION ALL SELECT p_name, p_arrived, true, NULL
             ORDER BY is_new, signal_seq LOOP
        SELECT o.step_seq INTO v_wait
        FROM perennial_workflow_run_open_waits o JOIN perennial_workflow_run_steps s
             ON s.workflow_run_id = o.workflow_run_id AND s.retention_class_id = 3 AND s.step_seq = o.step_seq
        WHERE o.workflow_run_id = p_run AND o.kind IN (6, 13, 14) AND g.name = ANY (s.signal_name_ids)
          AND NOT (o.step_seq = ANY (v_taken)) AND (o.due_at IS NULL OR o.due_at > g.arrived_at)
          AND (NOT p_p3 OR NOT EXISTS (SELECT 1 FROM perennial_workflow_run_inbox i
                                       WHERE i.workflow_run_id = p_run AND s.kind = 13 AND i.kind IN (1, 3)
                                         AND i.step_seq = ANY (coalesce(s.wait_member_step_seqs, '{}'))))
        ORDER BY o.step_seq LIMIT 1;
        IF g.is_new THEN
            RETURN v_wait;
        END IF;
        IF v_wait IS NOT NULL THEN
            v_taken := v_taken || v_wait;
        END IF;
    END LOOP;
    RETURN NULL;
END $f$;

-- A signal send (2.6.1) with the matching of 2.6.2 on an open wait (kind 6, 13, or 14 with early signal members):
-- lock X(R), the open waits, the answer, the signal row, the inbox item. p_p3: apply
-- the extended an open wait takes no signal while an unconsumed inbox item answers it first: the end of one
-- of its work members (kind 13 only: a wait for all answers on its last member or an early member), or an end
-- request item (command 11) when the wait names the end request. p_hold: seconds between the read of the open waits
-- and the commit (a slow sender).
CREATE FUNCTION a_signal_send(p_run uuid, p_name int, p_request uuid, p_dedup uuid, p_p3 boolean,
                              p_hold double precision DEFAULT 0) RETURNS text LANGUAGE plpgsql AS $f$
DECLARE v_wait int; v_answer smallint; v_seq bigint; v_found perennial_workflow_run_signals%ROWTYPE;
BEGIN
    PERFORM pg_advisory_xact_lock(1213354823, perennial_workflow_run_lock_key(p_run));
    SELECT * INTO v_found FROM perennial_workflow_run_signals
    WHERE workflow_run_id = p_run AND retention_class_id = 3 AND dedup_digest = coalesce(p_dedup, md5('request|' || p_request)::uuid);
    IF FOUND THEN
        IF v_found.request_id = p_request THEN
            RETURN 'AlreadyApplied (first answer ' || CASE v_found.accept_answer WHEN 1 THEN 'Delivered' ELSE 'Buffered' END || ')';
        END IF;
        RETURN 'SignalDuplicate (another request with this dedup key was accepted)';
    END IF;
    v_wait := a_match_new(p_run, p_name, perennial_clock_timestamp(), p_p3);
    v_answer := CASE WHEN v_wait IS NULL THEN 2 ELSE 1 END;
    PERFORM pg_sleep(p_hold);
    v_seq := nextval('perennial_workflow_run_signal_seq');
    WITH feed_w AS (INSERT INTO perennial_workflow_run_signals (workflow_run_id, dedup_digest, request_id, payload_digest, signal_seq, arrived_at, signal_name_id, consumed_by_step_seq, retention_class_id, accept_answer, buffered_count, payload) VALUES (p_run, coalesce(p_dedup, md5('request|' || p_request)::uuid), p_request, md5('\x01')::uuid, v_seq, perennial_clock_timestamp(), p_name, NULL, 3, v_answer, CASE WHEN v_answer = 2 THEN 1 ELSE NULL END, '\x01') RETURNING workflow_run_id AS feed_subject, arrived_at AS feed_at)
INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) SELECT pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'), count(*)::smallint, string_agg(perennial_feed_event(5::smallint, feed_subject, NULL, NULL, NULL, NULL, feed_at, NULL, NULL), ''::bytea) FROM feed_w HAVING count(*) > 0;
    INSERT INTO perennial_workflow_run_inbox (workflow_run_id, seq, signal_seq, step_seq, kind, outcome_kind, command, ending_task_policy, fact_kind)
    VALUES (p_run, nextval('perennial_workflow_run_inbox_seq'), v_seq, NULL, 2, NULL, NULL, NULL, NULL);
    RETURN CASE v_answer WHEN 1 THEN 'Delivered (to wait ' || v_wait || ')' ELSE 'Buffered' END;
END $f$;

-- The end batch of a member's attempt (2.2.1): lock S(R), the 'step ended' inbox item. p_hold: seconds before the commit.
CREATE FUNCTION a_member_end(p_run uuid, p_step int, p_hold double precision DEFAULT 0) RETURNS text LANGUAGE plpgsql AS $f$
BEGIN
    PERFORM pg_advisory_xact_lock_shared(1213354823, perennial_workflow_run_lock_key(p_run));
    INSERT INTO perennial_workflow_run_inbox (workflow_run_id, seq, signal_seq, step_seq, kind, outcome_kind, command, ending_task_policy, fact_kind)
    VALUES (p_run, nextval('perennial_workflow_run_inbox_seq'), NULL, p_step, 1, 1, NULL, NULL, NULL);
    PERFORM pg_sleep(p_hold);
    RETURN 'member ' || p_step || ' ended (item written under lock S)';
END $f$;

-- Phase 1 of the next slice for the open wait p_wait_step: the items in inbox order.
-- - A member end records the member's end; a wait for first answers with it; a wait for all lowers
-- remaining_members and answers AllEnded at 0.
-- - A signal goes to the wait when the wait is open at that point and names it (a wait for all: an early member).
-- - An end request item (command 11) gives the request its rank; when the wait is open and names
-- the end request, it answers EndRequested and the run records end_request_received_step_seq.
-- Returns what answered the wait.
CREATE FUNCTION a_phase1_wait(p_run uuid, p_wait_step int) RETURNS text LANGUAGE plpgsql AS $f$
DECLARE i record; w perennial_workflow_run_steps%ROWTYPE; v_open boolean := true; v_answer text := 'the wait stays open';
        v_arrived timestamptz; v_name int; v_rank int;
BEGIN
    SELECT * INTO w FROM perennial_workflow_run_steps
    WHERE workflow_run_id = p_run AND retention_class_id = 3 AND step_seq = p_wait_step;
    FOR i IN SELECT seq, kind, step_seq, signal_seq, command FROM perennial_workflow_run_inbox
             WHERE workflow_run_id = p_run ORDER BY seq LOOP
        DELETE FROM perennial_workflow_run_inbox WHERE workflow_run_id = p_run AND seq = i.seq;
        IF i.kind = 1 THEN
            UPDATE perennial_workflow_run_steps SET state = 4, ended_at = perennial_now(), ended_rank = i.seq
            WHERE workflow_run_id = p_run AND retention_class_id = 3 AND step_seq = i.step_seq AND state = 3;
            IF v_open AND i.step_seq = ANY (coalesce(w.wait_member_step_seqs, '{}')) THEN
                IF w.kind = 13 THEN
                    v_open := false; v_answer := 'StepEnded (member ' || i.step_seq || ', item ' || i.seq || ')';
                ELSE
                    UPDATE perennial_workflow_run_steps SET remaining_members = remaining_members - 1
                    WHERE workflow_run_id = p_run AND retention_class_id = 3 AND step_seq = p_wait_step
                    RETURNING remaining_members INTO w.remaining_members;
                    IF w.remaining_members = 0 THEN v_open := false; v_answer := 'AllEnded (item ' || i.seq || ')'; END IF;
                END IF;
            END IF;
        ELSIF i.kind = 2 THEN
            SELECT signal_name_id, arrived_at INTO v_name, v_arrived FROM perennial_workflow_run_signals
            WHERE workflow_run_id = p_run AND retention_class_id = 3 AND signal_seq = i.signal_seq;
            IF v_open AND v_name = ANY (coalesce(w.signal_name_ids, '{}')) AND (w.due_at IS NULL OR v_arrived < w.due_at) THEN
                UPDATE perennial_workflow_run_signals SET consumed_by_step_seq = p_wait_step
                WHERE workflow_run_id = p_run AND retention_class_id = 3 AND signal_seq = i.signal_seq;
                v_open := false;
                v_answer := CASE WHEN EXISTS (SELECT 1 FROM perennial_signal_names WHERE signal_name_id = v_name
                                              AND name = 'perennial.end_request')
                                 THEN 'SignalReceived END_REQUEST (signal ' ELSE 'SignalReceived (signal ' END
                            || i.signal_seq || ', item ' || i.seq || ')';
            END IF;
        END IF;
    END LOOP;
    IF NOT v_open THEN
        UPDATE perennial_workflow_run_steps SET state = 4, ended_at = perennial_now(), ended_rank = 1000
        WHERE workflow_run_id = p_run AND retention_class_id = 3 AND step_seq = p_wait_step AND state = 3;
        DELETE FROM perennial_workflow_run_open_waits WHERE workflow_run_id = p_run AND step_seq = p_wait_step;
    END IF;
    RETURN v_answer;
END $f$;

-- The signals that a sender answered Delivered and that no wait consumed: each one breaks the promise "a signal
-- answered Delivered is consumed by a wait" (2.6.2).
CREATE FUNCTION a_broken_deliveries(p_run uuid) RETURNS bigint LANGUAGE sql AS $$
    SELECT count(*) FROM perennial_workflow_run_signals
    WHERE workflow_run_id = p_run AND retention_class_id = 3 AND accept_answer = 1 AND consumed_by_step_seq IS NULL
$$;

------------------------------------------------------------------------------------------------------------------------
-- . A run limit by key: the arrival, the move of a place at a member's end, a waiter that leaves the line
------------------------------------------------------------------------------------------------------------------------

-- Limits of the cases: 1: max_open 1, a place is free at its holder's end; 2: max_open 2, a reuse delay of 2 s. Task 4
-- names limit 1 by an input field (scope 2).
INSERT INTO perennial_run_limits (run_limit_id, max_open, place_reuse_after, place_reuse_from, name, when_full, initial_max_open) VALUES (2, 2, interval '2 seconds', 1, 'two-per-2s', 1, 1) ON CONFLICT DO NOTHING;
INSERT INTO perennial_run_limits (run_limit_id, max_open, place_reuse_after, name, when_full, key_field, scope, initial_max_open) VALUES (1, 1, NULL, 'one-at-a-time', 1, 'tenant', 2, 1) ON CONFLICT DO NOTHING;
INSERT INTO perennial_task_names (task_name_id, options_id, registered_by, run_limit_id, queue_id, kind, execution_mode,
    run_limit_scope, name, retention_class_id)
VALUES (4, 1, 1, 1, 1, 1, 1, 2, 'bench.limited', 1) ON CONFLICT DO NOTHING;

-- The arrival of a limited run: the limit key lock first (after every other advisory lock,
-- before any in-flight row), the key row (inserted with one place for the first member), then: a free place whose
-- reuse time passed; else a new place when fewer than max_open and the wait line is empty; else a place free
-- from a later time (the member may run from then); else the next arrival number and a waiter row. Returns
-- 'holds <place> from <time>' or 'waits <arrival>'. The caller writes the member's entry: state 1 due at the take
-- time, or state 6 with the arrival number.
CREATE FUNCTION a_limit_arrive(p_limit int, p_key uuid, p_subject uuid, p_kind smallint, p_class smallint)
RETURNS text LANGUAGE plpgsql AS $f$
DECLARE k perennial_run_limit_keys%ROWTYPE; l perennial_run_limits%ROWTYPE; v_place int; v_from timestamptz; v_seq bigint;
BEGIN
    PERFORM pg_advisory_xact_lock(1213354828, perennial_run_limit_lock_key(p_limit, p_key));
    SELECT * INTO l FROM perennial_run_limits WHERE run_limit_id = p_limit;
    SELECT * INTO k FROM perennial_run_limit_keys WHERE run_limit_id = p_limit AND key_digest = p_key FOR UPDATE;
    IF NOT FOUND THEN
        INSERT INTO perennial_run_limit_keys (key_digest, idle_from, run_limit_id, places, holders, waiters)
        VALUES (p_key, NULL, p_limit, 1, 1, 0);
        INSERT INTO perennial_run_limit_places (key_digest, holder_id, taken_from, reuse_from, run_limit_id, place,
            holder_kind) VALUES (p_key, p_subject, perennial_now(), NULL, p_limit, 1, p_kind);
        RETURN 'holds 1 from now';
    END IF;
    SELECT place, reuse_from INTO v_place, v_from FROM perennial_run_limit_places
    WHERE run_limit_id = p_limit AND key_digest = p_key AND holder_id IS NULL
    ORDER BY reuse_from LIMIT 1 FOR UPDATE;
    IF FOUND AND k.waiters = 0 THEN
        UPDATE perennial_run_limit_places SET holder_id = p_subject, holder_kind = p_kind,
            taken_from = greatest(perennial_now(), v_from), reuse_from = NULL
        WHERE run_limit_id = p_limit AND key_digest = p_key AND place = v_place;
        UPDATE perennial_run_limit_keys SET holders = holders + 1, idle_from = NULL
        WHERE run_limit_id = p_limit AND key_digest = p_key;
        RETURN 'holds ' || v_place || CASE WHEN v_from > perennial_now() THEN ' from later' ELSE ' from now' END;
    ELSIF k.places < l.max_open AND k.waiters = 0 THEN
        INSERT INTO perennial_run_limit_places (key_digest, holder_id, taken_from, reuse_from, run_limit_id, place,
            holder_kind) VALUES (p_key, p_subject, perennial_now(), NULL, p_limit, k.places + 1, p_kind);
        UPDATE perennial_run_limit_keys SET places = places + 1, holders = holders + 1, idle_from = NULL
        WHERE run_limit_id = p_limit AND key_digest = p_key;
        RETURN 'holds ' || (k.places + 1) || ' from now';
    END IF;
    v_seq := nextval('perennial_run_limit_arrival_seq');
    INSERT INTO perennial_run_limit_waiters (subject_id, key_digest, arrival_seq, run_limit_id, subject_kind,
        retention_class_id) VALUES (p_subject, p_key, v_seq, p_limit, p_kind, p_class);
    UPDATE perennial_run_limit_keys SET waiters = waiters + 1 WHERE run_limit_id = p_limit AND key_digest = p_key;
    RETURN 'waits ' || v_seq;
END $f$;

-- A limited send of task 4: the task run (its limit facts) and its attempt entry, in the arrival's transaction:
-- state 1 due at the take time, or state 6 (parked_at, limit_wait_seq) when it waits. Returns the arrival's answer.
CREATE FUNCTION a_limited_send(p_id uuid, p_key uuid) RETURNS text LANGUAGE plpgsql AS $f$
DECLARE v text; v_seq bigint; v_from timestamptz;
BEGIN
    v := a_limit_arrive(1, p_key, p_id, 1::smallint, 1::smallint);
    WITH feed_w AS (INSERT INTO perennial_task_runs (id, workflow_run_id, sent_by_workflow_run_id, limit_key_digest, request_digest, key_digest, rerun_of_task_run_id, rerun_root_task_run_id, trace_id, sent_at, due_at, deadline, deadline_scope, task_name_id, route_id, options_id, step_seq, sent_by_step_seq, run_limit_id, schedule_name_id, priority, max_attempts, retention_class_id, origin, hook_index, invocation, input, trace_carrier, key_text) VALUES (p_id, NULL, NULL, p_key, md5(p_id::text)::uuid, NULL, NULL, NULL, NULL, perennial_now(), perennial_now(), NULL, NULL, 4, 1, 1, NULL, NULL, 1, NULL, 50, 3, 1, 1, NULL, 1, '\x00', NULL, NULL) RETURNING id AS feed_subject, sent_at AS feed_at)
INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) SELECT pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'), count(*)::smallint, string_agg(perennial_feed_event(1::smallint, feed_subject, NULL, NULL, NULL, NULL, feed_at, NULL, NULL), ''::bytea) FROM feed_w HAVING count(*) > 0;
    SELECT arrival_seq INTO v_seq FROM perennial_run_limit_waiters WHERE subject_id = p_id;
    SELECT taken_from INTO v_from FROM perennial_run_limit_places WHERE holder_id = p_id;
    INSERT INTO perennial_attempt_queue (task_run_id, workflow_run_id, limit_key_digest, due_at, lease_until, claimed_at, parked_at, claim_generation, begun_at, stop_requested_at, deadline, limit_wait_seq, route_id, worker_id, task_name_id, run_limit_id, priority, state, attempt, claims, origin, suspect_count, stop_cause, retention_class_id, queue_stripe, cluster_stripe) VALUES (p_id, NULL, p_key, coalesce(v_from, perennial_now()), NULL, NULL, CASE WHEN v_seq IS NOT NULL THEN perennial_now() END, NULL,
            NULL, NULL, NULL, v_seq, 1, NULL, 4, 1, 50, CASE WHEN v_seq IS NOT NULL THEN 6 ELSE 1 END, 1, 0, 1, 0, NULL,
            1, NULL, NULL);
    RETURN v;
END $f$;

-- The move of a place at the end of its holder: the limit key lock, the holder's place, the next take time
-- (the later of now and the take plus the reuse delay); the oldest waiter takes the place and its entry goes from
-- state 6 to waiting, due at the next take time (a wake-up also clears its timer); else the place is free from the
-- next take time; a key with no holder and no waiter is deleted with its places when it has no reuse delay, or idle
-- from the last reuse time. Returns what happened.
CREATE FUNCTION a_limit_end(p_limit int, p_key uuid, p_holder uuid) RETURNS text LANGUAGE plpgsql AS $f$
DECLARE l perennial_run_limits%ROWTYPE; v_place int; v_taken timestamptz; v_next timestamptz; w record; k record;
BEGIN
    PERFORM pg_advisory_xact_lock(1213354828, perennial_run_limit_lock_key(p_limit, p_key));
    SELECT * INTO l FROM perennial_run_limits WHERE run_limit_id = p_limit;
    PERFORM 1 FROM perennial_run_limit_keys WHERE run_limit_id = p_limit AND key_digest = p_key FOR UPDATE;
    SELECT place, taken_from INTO v_place, v_taken FROM perennial_run_limit_places WHERE holder_id = p_holder FOR UPDATE;
    IF NOT FOUND THEN RETURN 'no place held'; END IF;
    v_next := greatest(perennial_now(), v_taken + coalesce(l.place_reuse_after, interval '0'));
    SELECT * INTO w FROM perennial_run_limit_waiters WHERE run_limit_id = p_limit AND key_digest = p_key
    ORDER BY arrival_seq LIMIT 1 FOR UPDATE;
    IF FOUND THEN
        UPDATE perennial_run_limit_places SET holder_id = w.subject_id, holder_kind = w.subject_kind, taken_from = v_next
        WHERE run_limit_id = p_limit AND key_digest = p_key AND place = v_place;
        DELETE FROM perennial_run_limit_waiters WHERE subject_id = w.subject_id;
        UPDATE perennial_run_limit_keys SET waiters = waiters - 1 WHERE run_limit_id = p_limit AND key_digest = p_key;
        -- the waiter's entry is in the table of its subject kind
        UPDATE perennial_attempt_queue SET state = 1, parked_at = NULL, limit_wait_seq = NULL, due_at = v_next
        WHERE w.subject_kind = 1 AND task_run_id = w.subject_id AND state = 6;
        UPDATE perennial_wake_up_queue SET state = 1, parked_at = NULL, limit_wait_seq = NULL, due_at = v_next,
            deadline = NULL
        WHERE w.subject_kind = 2 AND workflow_run_id = w.subject_id AND state = 6;
        RETURN 'place ' || v_place || ' moved to waiter ' || w.arrival_seq
               || CASE WHEN v_next > perennial_now() THEN ' (may run later)' ELSE ' (may run now)' END;
    END IF;
    UPDATE perennial_run_limit_places SET holder_id = NULL, holder_kind = NULL, taken_from = NULL, reuse_from = v_next
    WHERE run_limit_id = p_limit AND key_digest = p_key AND place = v_place;
    UPDATE perennial_run_limit_keys SET holders = holders - 1,
        idle_from = CASE WHEN holders - 1 = 0 AND waiters = 0 THEN v_next END
    WHERE run_limit_id = p_limit AND key_digest = p_key RETURNING holders, waiters INTO k;
    IF k.holders = 0 AND k.waiters = 0 AND l.place_reuse_after IS NULL THEN
        DELETE FROM perennial_run_limit_places WHERE run_limit_id = p_limit AND key_digest = p_key;
        DELETE FROM perennial_run_limit_keys WHERE run_limit_id = p_limit AND key_digest = p_key;
        RETURN 'place ' || v_place || ' free; no holder and no waiter: the key rows deleted';
    END IF;
    RETURN 'place ' || v_place || ' free from ' || CASE WHEN v_next > perennial_now() THEN 'later' ELSE 'now' END;
END $f$;

-- A waiter leaves the line: the limit key lock, the waiter row, the
-- counts, the entry deleted (its task run ends cancelled: not written here).
CREATE FUNCTION a_limit_cancel_waiter(p_limit int, p_key uuid, p_subject uuid) RETURNS text LANGUAGE plpgsql AS $f$
DECLARE v_n int; v_kind smallint;
BEGIN
    PERFORM pg_advisory_xact_lock(1213354828, perennial_run_limit_lock_key(p_limit, p_key));
    PERFORM 1 FROM perennial_run_limit_keys WHERE run_limit_id = p_limit AND key_digest = p_key FOR UPDATE;
    DELETE FROM perennial_run_limit_waiters WHERE subject_id = p_subject RETURNING subject_kind INTO v_kind;
    GET DIAGNOSTICS v_n = ROW_COUNT;
    IF v_n = 0 THEN RETURN 'not a waiter'; END IF;
    UPDATE perennial_run_limit_keys SET waiters = waiters - 1 WHERE run_limit_id = p_limit AND key_digest = p_key;
    -- the waiter's entry is in the table of its subject kind
    DELETE FROM perennial_attempt_queue WHERE v_kind = 1 AND task_run_id = p_subject AND state = 6;
    DELETE FROM perennial_wake_up_queue WHERE v_kind = 2 AND workflow_run_id = p_subject AND state = 6;
    RETURN 'left the line';
END $f$;

------------------------------------------------------------------------------------------------------------------------
-- . Recorded calls to other runs (written ended in the frontier, with their effect); a started root run
------------------------------------------------------------------------------------------------------------------------

-- The frontier record of a call to another run (kinds 18 to 21): the step written ended with its outcome row and a
-- rank; the run's next_ended_rank + 1 (open_steps does not change: the step never opened).
CREATE FUNCTION a_reach_step(p_run uuid, p_seq int, p_kind smallint, p_state smallint, p_task_run uuid,
                             p_target uuid, p_error int DEFAULT NULL) RETURNS void LANGUAGE sql AS $$
INSERT INTO perennial_workflow_run_steps (workflow_run_id, task_run_id, child_workflow_run_id, input_digest, target_workflow_run_id, due_at, started_at, ended_at, inline_attempt_claimed_at, inline_attempt_began_at, inline_attempt_claim_generation, step_seq, ended_rank, input_rank_bound, segment, remaining_members, remaining_dependencies, succeeded_dependencies, failed_dependencies, kind, state, retention_class_id, static_input, signal_name_ids, wait_member_step_seqs, hook_target_ids, span_id, wake_up_span_id)
SELECT p_run, p_task_run, NULL, md5(p_seq::text)::uuid, p_target, NULL, perennial_now(), perennial_now(), NULL, NULL, NULL, p_seq, w.next_ended_rank, NULL, 1, NULL, NULL, NULL, NULL, p_kind, p_state, 3, NULL, NULL, NULL, NULL, perennial_mint_span_id(), perennial_mint_span_id()
FROM perennial_workflow_runs w WHERE w.id = p_run AND w.retention_class_id = 3;
INSERT INTO perennial_workflow_run_step_outcomes (workflow_run_id, recorded_at, signal_seq, step_seq, error_code_id,
    outcome_kind, retention_class_id, envelope)
VALUES (p_run, perennial_now(), NULL, p_seq, p_error, CASE WHEN p_state = 4 THEN 1 ELSE 2 END, 3, '\x0a');
UPDATE perennial_workflow_runs SET next_ended_rank = next_ended_rank + 1 WHERE id = p_run AND retention_class_id = 3;
$$;

-- ctx.send (kind 18): the task run (origin 7: its own family and class, lineage, no owner) and its attempt entry.
CREATE FUNCTION a_record_send(p_run uuid, p_seq int, p_task_run uuid) RETURNS void LANGUAGE sql AS $$
WITH feed_w AS (INSERT INTO perennial_task_runs (id, workflow_run_id, sent_by_workflow_run_id, limit_key_digest, request_digest, key_digest, rerun_of_task_run_id, rerun_root_task_run_id, trace_id, sent_at, due_at, deadline, deadline_scope, task_name_id, route_id, options_id, step_seq, sent_by_step_seq, run_limit_id, schedule_name_id, priority, max_attempts, retention_class_id, origin, hook_index, invocation, input, trace_carrier, key_text) VALUES (p_task_run, NULL, p_run, NULL, NULL, NULL, NULL, NULL, NULL, perennial_now(), perennial_now(), NULL, NULL, 1, 1, 1, NULL, p_seq, NULL, NULL, 50, 3, 1, 7, NULL, 1, '\x00', NULL, NULL) RETURNING id AS feed_subject, sent_at AS feed_at)
INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) SELECT pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'), count(*)::smallint, string_agg(perennial_feed_event(1::smallint, feed_subject, NULL, NULL, NULL, NULL, feed_at, NULL, NULL), ''::bytea) FROM feed_w HAVING count(*) > 0;
INSERT INTO perennial_attempt_queue (task_run_id, workflow_run_id, due_at, lease_until, claimed_at, parked_at, claim_generation, begun_at, stop_requested_at, deadline, route_id, worker_id, task_name_id, priority, state, attempt, claims, origin, suspect_count, stop_cause, retention_class_id, queue_stripe, cluster_stripe) VALUES (p_task_run, NULL, perennial_now(), NULL, NULL, NULL, NULL, NULL, NULL, NULL, 1, NULL, 1, 50, 1, 1, 0, 7, 0, NULL, 1,
        NULL, NULL);
SELECT a_reach_step(p_run, p_seq, 18::smallint, 4::smallint, p_task_run, NULL);
$$;

-- A root workflow run start: origin 1 (a caller) or 5 (a durable function: p_by, p_by_step), a delay
-- (due_at later than the start; the deadline counts from it), and its first wake-up entry due at due_at.
CREATE FUNCTION a_root_start(p_id uuid, p_origin smallint, p_by uuid, p_by_step int, p_delay interval,
                             p_deadline interval) RETURNS void LANGUAGE sql AS $$
WITH feed_w AS (INSERT INTO perennial_workflow_runs (id, root_workflow_run_id, parent_workflow_run_id, request_digest, key_digest, limit_key_digest, rerun_of_workflow_run_id, rerun_root_workflow_run_id, started_by_workflow_run_id, hook_of_workflow_run_id, trace_id, started_at, due_at, ended_at, ending_started_at, deadline, end_window_ends_at, pause_event_seq, quarantine_event_seq, quarantined_at, ended_xact_id, wake_up_generation, wake_up_began_at, workflow_version_id, shape_id, parent_step_seq, open_steps, failed_steps, next_ended_rank, segment, segment_first_seq, wake_up_worker_id, run_limit_id, started_by_step_seq, hook_of_step_seq, schedule_name_id, state, pause_reason, quarantine_reason, intended_end, form, depth, wake_up_state, wake_up_crash_count, wake_up_suspect_count, wake_up_placement, build_stage, origin, hook_index, ending_task_policy, retention_class_id, input, result_or_error, key_text, quarantine_detail, trace_carrier, state_change_seq, run_trace_id, run_span_id) VALUES (p_id, p_id, NULL, md5(p_id::text)::uuid, NULL, NULL, NULL, NULL, p_by, NULL, NULL, perennial_now(), perennial_now() + p_delay, NULL, NULL, perennial_now() + p_delay + p_deadline, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 2, NULL, NULL, 0, 0, 1, 1, 0, NULL, NULL, p_by_step, NULL, NULL, 1, NULL, NULL, NULL, 2, 0, 1, 0, 0, 1, NULL, p_origin, NULL, NULL, 3, '\x00', NULL, NULL, NULL, NULL, 1, perennial_mint_trace_id(), perennial_mint_span_id()) RETURNING id AS feed_subject, started_at AS feed_at)
INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) SELECT pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'), count(*)::smallint, string_agg(perennial_feed_event(4::smallint, feed_subject, NULL, NULL, NULL, NULL, feed_at, NULL, NULL), ''::bytea) FROM feed_w HAVING count(*) > 0;
INSERT INTO perennial_wake_up_queue (workflow_run_id, due_at, claimed_at, parked_at, claim_generation, deadline, route_id, worker_id, priority, state, retention_class_id, queue_stripe, cluster_stripe) VALUES (p_id, perennial_now() + p_delay, NULL, NULL, NULL, NULL, 4, NULL, 50, 1, 3, NULL, NULL);
$$;

-- ctx.signal (kind 20): the signal row and the target's inbox item; a target that ended: the recorded refusal (the
-- step failed with its outcome row), the target still named.
CREATE FUNCTION a_record_signal(p_run uuid, p_seq int, p_target uuid, p_name int) RETURNS text LANGUAGE plpgsql AS $f$
DECLARE v_state smallint; v_seq bigint;
BEGIN
    PERFORM pg_advisory_xact_lock(1213354823, perennial_workflow_run_lock_key(p_target));
    SELECT state INTO v_state FROM perennial_workflow_runs WHERE id = p_target AND retention_class_id = 3;
    IF v_state BETWEEN 7 AND 10 THEN
        PERFORM a_reach_step(p_run, p_seq, 16::smallint, 5::smallint, NULL, p_target, 4);  -- signal kind 16
        RETURN 'recorded refusal: TargetGone';
    END IF;
    v_seq := nextval('perennial_workflow_run_signal_seq');
    WITH feed_w AS (INSERT INTO perennial_workflow_run_signals (workflow_run_id, dedup_digest, request_id, payload_digest, signal_seq, arrived_at, signal_name_id, consumed_by_step_seq, retention_class_id, accept_answer, buffered_count, payload) VALUES (p_target, md5('request|' || p_run || '|' || p_seq)::uuid, md5(p_run || '|' || p_seq)::uuid, md5('\x01')::uuid, v_seq, perennial_clock_timestamp(), p_name, NULL, 3, 2, 1, '\x01') RETURNING workflow_run_id AS feed_subject, arrived_at AS feed_at)
INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) SELECT pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'), count(*)::smallint, string_agg(perennial_feed_event(5::smallint, feed_subject, NULL, NULL, NULL, NULL, feed_at, NULL, NULL), ''::bytea) FROM feed_w HAVING count(*) > 0;
    INSERT INTO perennial_workflow_run_inbox (workflow_run_id, seq, signal_seq, step_seq, kind, outcome_kind, command, ending_task_policy, fact_kind)
    VALUES (p_target, nextval('perennial_workflow_run_inbox_seq'), v_seq, NULL, 2, NULL, NULL, NULL, NULL);
    PERFORM a_reach_step(p_run, p_seq, 16::smallint, 4::smallint, NULL, p_target);  -- signal kind 16
    RETURN 'SignalBuffered';
END $f$;

-- A workflow run rerun: a root of its own tree, origin 4, the source's version and
-- input, the chain root of the source (or the source), its wake-up entry and the command row (answer 3).
CREATE FUNCTION a_rerun_run(p_source uuid, p_new uuid, p_command uuid) RETURNS text LANGUAGE plpgsql AS $f$
DECLARE s perennial_workflow_runs%ROWTYPE;
BEGIN
    SELECT * INTO s FROM perennial_workflow_runs WHERE id = p_source AND retention_class_id = 3;
    IF s.state = 7 THEN RETURN 'refused: RERUN_SOURCE_COMPLETED'; END IF;
    IF s.state NOT BETWEEN 8 AND 10 THEN RETURN 'refused: RERUN_SOURCE_NOT_ENDED'; END IF;
    IF s.depth > 0 AND s.origin = 3 THEN RETURN 'refused: RERUN_SOURCE_IS_CHILD'; END IF;
    WITH feed_w AS (INSERT INTO perennial_workflow_runs (id, root_workflow_run_id, parent_workflow_run_id, request_digest, key_digest, limit_key_digest, rerun_of_workflow_run_id, rerun_root_workflow_run_id, started_by_workflow_run_id, hook_of_workflow_run_id, trace_id, started_at, due_at, ended_at, ending_started_at, deadline, end_window_ends_at, pause_event_seq, quarantine_event_seq, quarantined_at, ended_xact_id, wake_up_generation, wake_up_began_at, workflow_version_id, shape_id, parent_step_seq, open_steps, failed_steps, next_ended_rank, segment, segment_first_seq, wake_up_worker_id, run_limit_id, started_by_step_seq, hook_of_step_seq, schedule_name_id, state, pause_reason, quarantine_reason, intended_end, form, depth, wake_up_state, wake_up_crash_count, wake_up_suspect_count, wake_up_placement, build_stage, origin, hook_index, ending_task_policy, retention_class_id, input, result_or_error, key_text, quarantine_detail, trace_carrier, state_change_seq, run_trace_id, run_span_id) VALUES (p_new, p_new, NULL, s.request_digest, NULL, NULL, p_source, coalesce(s.rerun_root_workflow_run_id, p_source), NULL, NULL, NULL, perennial_now(), perennial_now(), NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, s.workflow_version_id, NULL, NULL, 0, 0, 1, CASE WHEN s.form = 2 THEN 1 END, CASE WHEN s.form = 2 THEN 0 END, NULL, NULL, NULL, NULL, NULL, 1, NULL, NULL, NULL, s.form, 0, 1, 0, 0, 1, CASE WHEN s.form = 1 THEN 2 END, 4, NULL, NULL, 3, s.input, NULL, NULL, NULL, NULL, 1, perennial_mint_trace_id(), perennial_mint_span_id()) RETURNING id AS feed_subject, started_at AS feed_at)
INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) SELECT pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'), count(*)::smallint, string_agg(perennial_feed_event(4::smallint, feed_subject, NULL, NULL, NULL, NULL, feed_at, NULL, NULL), ''::bytea) FROM feed_w HAVING count(*) > 0;
    INSERT INTO perennial_wake_up_queue (workflow_run_id, due_at, claimed_at, parked_at, claim_generation, deadline, route_id, worker_id, priority, state, retention_class_id, queue_stripe, cluster_stripe) VALUES (p_new, perennial_now(), NULL, NULL, NULL, NULL, 4, NULL, 50, 1, 3, NULL, NULL);
    INSERT INTO perennial_operator_commands (command_id, subject_id, applied_at, subject_number, kind, answer,
        answer_detail, operator_reason)
    VALUES (p_command, p_source, perennial_now(), NULL, 12, 3, decode(replace(p_new::text, '-', ''), 'hex'), 'operator reason');
    RETURN 'WorkflowRunRerunSent';
END $f$;

------------------------------------------------------------------------------------------------------------------------
-- . A schedule fire with a pause and a resume; a drain request; a join node
------------------------------------------------------------------------------------------------------------------------

-- The fire of schedule p_name (name id p_name_id), with fire times every p_every from next_fire_at (a stand-in for the
-- pattern), in one transaction (2.12): the state row lock first, with its firing state (: the row read
-- after the lock wait is the newest committed version, so a pause that committed meanwhile is seen); each due
-- fire time up to now: paused, or before resumed_at: skipped and counted; else the fire: a task run (origin 2,
-- its fixed fire id, fired_by 1 and the skipped count: the run is the one record of the fire) and its
-- entry. Returns 'fired N, skipped M'.
CREATE FUNCTION a_fire(p_name text, p_name_id int, p_every interval) RETURNS text LANGUAGE plpgsql AS $f$
DECLARE st perennial_schedule_state%ROWTYPE; v_paused boolean; v_t timestamptz; v_fired int := 0; v_skipped int := 0;
        v_id uuid;
BEGIN
    SELECT * INTO st FROM perennial_schedule_state WHERE schedule_name_id = p_name_id FOR UPDATE;
    v_paused := st.firing_state = 2;
    v_t := st.next_fire_at;
    WHILE v_t <= perennial_now() LOOP
        IF v_paused OR (st.resumed_at IS NOT NULL AND v_t < st.resumed_at) THEN
            st.skipped_since_fire := st.skipped_since_fire + 1;
            v_skipped := v_skipped + 1;
        ELSE
            v_id := md5('fire|' || p_name || '|' || v_t)::uuid;
            WITH feed_w AS (INSERT INTO perennial_task_runs (id, workflow_run_id, sent_by_workflow_run_id, limit_key_digest, request_digest, key_digest, rerun_of_task_run_id, rerun_root_task_run_id, trace_id, sent_at, due_at, deadline, deadline_scope, task_name_id, route_id, options_id, step_seq, sent_by_step_seq, run_limit_id, schedule_name_id, priority, max_attempts, retention_class_id, origin, hook_index, invocation, input, trace_carrier, key_text, fire_command_id, skipped_before, fired_by) VALUES (v_id, NULL, NULL, NULL, md5(v_id::text)::uuid, NULL, NULL, NULL, NULL, perennial_now(), perennial_now(), NULL, NULL, 1, 1, 1, NULL, NULL, NULL, p_name_id, 50, 3, 2, 2, NULL, 1, '\x00', NULL, NULL, NULL, st.skipped_since_fire, 1)
            ON CONFLICT DO NOTHING RETURNING id AS feed_subject, sent_at AS feed_at)
INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) SELECT pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'), count(*)::smallint, string_agg(perennial_feed_event(1::smallint, feed_subject, NULL, NULL, NULL, NULL, feed_at, NULL, NULL), ''::bytea) FROM feed_w HAVING count(*) > 0;
            st.skipped_since_fire := 0;
            st.last_fire_at := v_t; st.last_fire_subject_id := v_id; st.fire_count := st.fire_count + 1;
            v_fired := v_fired + 1;
        END IF;
        v_t := v_t + p_every;
    END LOOP;
    UPDATE perennial_schedule_state SET next_fire_at = v_t, last_fire_at = st.last_fire_at,
        last_fire_subject_id = st.last_fire_subject_id, fire_count = st.fire_count,
        skipped_since_fire = st.skipped_since_fire, updated_at = perennial_now()
    WHERE schedule_name_id = p_name_id;
    RETURN format('fired %s, skipped %s', v_fired, v_skipped);
END $f$;

-- The pause and the resume of a schedule: the state row lock, its firing state (item
-- 3: 2 paused with the pause facts, 1 firing), the command row; the resume writes resumed_at.
CREATE FUNCTION a_schedule_command(p_name text, p_name_id int, p_pause boolean, p_command uuid) RETURNS text
LANGUAGE plpgsql AS $f$
DECLARE v_n int;
BEGIN
    PERFORM 1 FROM perennial_schedule_state WHERE schedule_name_id = p_name_id FOR UPDATE;
    IF p_pause THEN
        UPDATE perennial_schedule_state SET firing_state = 2, paused_at = perennial_now(), pause_command_id = p_command,
            updated_at = perennial_now()
        WHERE schedule_name_id = p_name_id AND firing_state = 1;
    ELSE
        UPDATE perennial_schedule_state SET firing_state = 1, paused_at = NULL, pause_command_id = NULL,
            resumed_at = perennial_clock_timestamp(), updated_at = perennial_now()
        WHERE schedule_name_id = p_name_id AND firing_state = 2;
    END IF;
    GET DIAGNOSTICS v_n = ROW_COUNT;
    IF v_n = 0 THEN RETURN 'AlreadyInTargetState'; END IF;
    INSERT INTO perennial_operator_commands (command_id, subject_id, applied_at, subject_number, kind, answer,
        answer_detail, operator_reason)
    VALUES (p_command, NULL, perennial_now(), p_name_id, CASE WHEN p_pause THEN 14 ELSE 15 END, 1, NULL, 'operator reason');
    RETURN CASE WHEN p_pause THEN 'SchedulePauseApplied' ELSE 'ScheduleResumeApplied' END;
END $f$;

-- The drain request of a worker: a compare-and-swap on a live worker with no request, and its
-- command row.
CREATE FUNCTION a_drain(p_worker int, p_command uuid) RETURNS text LANGUAGE plpgsql AS $f$
DECLARE v_n int; v_dead timestamptz;
BEGIN
    UPDATE perennial_workers SET drain_requested_at = perennial_now(), drain_command_id = p_command
    WHERE worker_id = p_worker AND dead_at IS NULL AND drain_requested_at IS NULL;
    GET DIAGNOSTICS v_n = ROW_COUNT;
    IF v_n = 0 THEN
        SELECT dead_at INTO v_dead FROM perennial_workers WHERE worker_id = p_worker;
        RETURN CASE WHEN v_dead IS NOT NULL THEN 'refused: WorkerDeclaredDead' ELSE 'AlreadyInTargetState' END;
    END IF;
    INSERT INTO perennial_operator_commands (command_id, subject_id, applied_at, subject_number, kind, answer,
        answer_detail, operator_reason) VALUES (p_command, NULL, perennial_now(), p_worker, 13, 1, NULL, 'operator reason');
    RETURN 'WorkerStopRequested';
END $f$;

-- A graph node end that a join node depends on: the dependency ends (state 4 or 5) with a rank; the join's
-- counters move (remaining - 1; succeeded + 1, or failed + 1 for a plain dependency of an AllOf); the join resolves in
-- the same slice: met (no remaining, no failed): succeeded (4); can no longer be met (a failed plain dependency):
-- skipped (6); each with a rank, open_steps - 1. Returns the join's state.
CREATE FUNCTION a_join_dependency_end(p_run uuid, p_dep int, p_join int, p_succeeded boolean) RETURNS text
LANGUAGE plpgsql AS $f$
DECLARE j perennial_workflow_run_steps%ROWTYPE; v_rank int;
BEGIN
    SELECT next_ended_rank INTO v_rank FROM perennial_workflow_runs WHERE id = p_run AND retention_class_id = 3 FOR UPDATE;
    UPDATE perennial_workflow_run_steps SET state = CASE WHEN p_succeeded THEN 4 ELSE 5 END, ended_at = perennial_now(),
        ended_rank = v_rank
    WHERE workflow_run_id = p_run AND retention_class_id = 3 AND step_seq = p_dep AND state = 3;
    v_rank := v_rank + 1;
    UPDATE perennial_workflow_run_steps SET remaining_dependencies = remaining_dependencies - 1,
        succeeded_dependencies = succeeded_dependencies + CASE WHEN p_succeeded THEN 1 ELSE 0 END,
        failed_dependencies = failed_dependencies + CASE WHEN p_succeeded THEN 0 ELSE 1 END
    WHERE workflow_run_id = p_run AND retention_class_id = 3 AND step_seq = p_join AND state = 1
    RETURNING * INTO j;
    IF j.failed_dependencies > 0 OR j.remaining_dependencies = 0 THEN
        UPDATE perennial_workflow_run_steps SET state = CASE WHEN j.failed_dependencies > 0 THEN 6 ELSE 4 END,
            ended_at = perennial_now(), ended_rank = v_rank
        WHERE workflow_run_id = p_run AND retention_class_id = 3 AND step_seq = p_join AND state = 1;
        v_rank := v_rank + 1;
        UPDATE perennial_workflow_runs SET open_steps = open_steps - 2, next_ended_rank = v_rank
        WHERE id = p_run AND retention_class_id = 3;
    ELSE
        UPDATE perennial_workflow_runs SET open_steps = open_steps - 1, next_ended_rank = v_rank
        WHERE id = p_run AND retention_class_id = 3;
    END IF;
    RETURN (SELECT CASE state WHEN 1 THEN 'join pending' WHEN 4 THEN 'join succeeded' WHEN 6 THEN 'join skipped' END
            FROM perennial_workflow_run_steps WHERE workflow_run_id = p_run AND retention_class_id = 3 AND step_seq = p_join);
END $f$;

-- A pending graph node of the given kind with the counters (graph: no segment); a join node (kind 17) has no task run
-- and no static input.
CREATE FUNCTION a_graph_node(p_run uuid, p_seq int, p_kind smallint, p_state smallint, p_deps smallint)
RETURNS void LANGUAGE sql AS $$
INSERT INTO perennial_workflow_run_steps (workflow_run_id, task_run_id, child_workflow_run_id, input_digest, target_workflow_run_id, due_at, started_at, ended_at, inline_attempt_claimed_at, inline_attempt_began_at, inline_attempt_claim_generation, step_seq, ended_rank, input_rank_bound, segment, remaining_members, remaining_dependencies, succeeded_dependencies, failed_dependencies, kind, state, retention_class_id, static_input, signal_name_ids, wait_member_step_seqs, hook_target_ids, span_id, wake_up_span_id)
VALUES (p_run, CASE WHEN p_kind = 1 AND p_state >= 3 THEN a_hook_id(4, p_run, p_seq, 0) END, NULL, NULL, NULL, NULL, CASE WHEN p_state >= 3 THEN perennial_now() END, NULL, NULL, NULL, NULL, p_seq, NULL, CASE WHEN p_kind = 1 AND p_state >= 3 THEN 1 END, NULL, NULL, p_deps, 0, 0, p_kind, p_state, 3, NULL, NULL, NULL, NULL, perennial_mint_span_id(), perennial_mint_span_id())
$$;
