-- copy of amendments_v53_on_v56.sql: the path statements are paths_v57_lib.sql and paths_v57_part.sql (
-- form: the attempt queue and the wake-up queue, no xact_id where removed it and a feed group row with every insert of a feed fact, the schedule state by schedule_name_id with its firing state, the hook target version, the codes); the cases whose answer changes are
-- marked ''; a case of a removed mechanism shows the removal. Run after, v57_setup.sql
-- and v57_compat.sql.
-- copy of amendments_v53_on_v55.sql: every insert names its columns, every time read is perennial_now
-- or perennial_clock_timestamp, the path statements are paths_v56_lib.sql and paths_v56_part.sql, and the
-- cases whose answer changes are marked ''. Run after and v56_setup.sql
-- .
-- copy: run on and v55_setup.sql with paths_v55_lib.sql; the class names
-- its leaf width, the cluster settings row names batches_at_once and no fire record window, a run
-- of origin 2 names who fired it and its skipped count. Nothing else changes.
-- test suite, written by: the cases of the and amendments on the rows,
-- in one session, after and v54_setup.sql (run.sh item ddl), with no compatibility trigger.
-- Part 1: amendments_v52_on_v53.sql with every insert cut to the columns (no scope_digest, no bounded
-- start columns; the end request names; the new step columns; due_at; the new
-- columns); no case tests a fact, so every check keeps its claim. Part 2 (at the end): the cases of
-- amendments_v53.sql on the rows (paths_v54_lib.sql). amendments_v52_on_v53.sql:
-- test suite,: the cases of the to
-- 44 on the rows, in one session. Run in a schema after
-- and v53_setup.sql (zsh amend52 amendments_v52_on_v53.sql setup), with no compatibility
-- trigger: every insert names every column of its table. Each check prints "CHECK ok: <name>"; a failed check
-- raises and stops the script. A check whose expected result changes has a label that starts with "" and
-- names the reason. What changes here:
-- - Hooks: no failed_hook_step_seq, no ending_hooks, no state 6. The stopped selection has no hook term.
--   The cancel request columns of a run are NULL here.
-- - step kind 7 (the group wait) is retired. The code stops its open work with a stop steps call (kind 15),
-- which counts the members not ended. is shown on it.
-- - a quarantine writes its time (quarantined_at) with its reason.
-- - one window for every side record of a request (request_record_days). A repeat whose record exists answers
-- AlreadyApplied with the first answer. A record that is gone and older than the sweep mark answers
-- REQUEST_RECORD_LOST_TO_RETENTION. A signal stores its request id and its first answer.
-- - a fire writes its schedule name id on the run (perennial_schedule_names). reads the name by one key read.
-- - a rerun always takes the source's chain root. The NEW branch of is gone.
-- - the worker snapshot has no probation column; child_processes has shape version 2.
-- - no on_error. The build of writes the shape and the steps only.
-- - every graph run is built by its first wake-up. GRAPH_BUILD_REFUSED is a quarantine reason only (no error
-- code: v53_setup.sql gives id 25 to VALUE_TOO_LARGE_TO_RECORD). The failed child step of is gone: a
-- refused child build quarantines the child with reason 11, and the parent step stays started.
-- -: the event kinds have numbers: 1 state change (code: the cause), 2 quarantined (code: the reason).
-- -: a repeated operator command that finds no record reads perennial_operator_command_sweep_mark.
-- The races of are shown with two sessions in and
-- .
\set ON_ERROR_STOP on
\pset pager off
CREATE FUNCTION am_check(p_name text, p_ok boolean) RETURNS text LANGUAGE plpgsql AS $$
BEGIN
    IF p_ok IS NOT TRUE THEN RAISE EXCEPTION 'CHECK FAILED: %', p_name; END IF;
    RETURN 'CHECK ok: ' || p_name;
END $$;
CREATE TABLE perennial_workflow_runs_c3x PARTITION OF perennial_workflow_runs FOR VALUES IN (5);
CREATE TABLE perennial_task_runs_c5x PARTITION OF perennial_task_runs FOR VALUES IN (5);
CREATE TABLE perennial_workflow_run_steps_c3x PARTITION OF perennial_workflow_run_steps FOR VALUES IN (5);
CREATE TABLE perennial_workflow_run_events_c3x PARTITION OF perennial_workflow_run_events FOR VALUES IN (5);
CREATE TABLE perennial_workflow_run_step_outcomes_c3x PARTITION OF perennial_workflow_run_step_outcomes FOR VALUES IN (5);
CREATE TABLE perennial_workflow_run_signals_c3x PARTITION OF perennial_workflow_run_signals FOR VALUES IN (5);
INSERT INTO perennial_retention_classes (retention_class_id, family, kind, period_days, leaf_days)
VALUES (5, 2, 1, 7, CASE WHEN (1) = 1 THEN greatest(1, ceil((7)::numeric / 1825))::smallint END);
-- the schedule name that the fires of this file name (schedule name id 1).
INSERT INTO perennial_schedule_names (schedule_name_id, name) VALUES (1, 'nightly');
-- A workflow run with every column named (class 5). p_schedule is the schedule name id of a fire;
-- a quarantine writes its feed position; the end request columns are NULL.
CREATE FUNCTION am_run(p_id uuid, p_state int, p_form int, p_build int, p_shape int, p_origin int, p_schedule int,
                       p_parent uuid, p_pause int, p_pause_seq bigint, p_quarantine int, p_q_seq bigint,
                       p_open int DEFAULT 0) RETURNS void LANGUAGE sql AS $f$
WITH feed_w AS (INSERT INTO perennial_workflow_runs (id, root_workflow_run_id, parent_workflow_run_id, request_digest, key_digest, started_at, ended_at, ending_started_at, deadline, pause_event_seq, quarantine_event_seq, wake_up_generation, wake_up_began_at, workflow_version_id, shape_id, parent_step_seq, open_steps, failed_steps, next_ended_rank, segment, segment_first_seq, wake_up_worker_id, state, pause_reason, quarantine_reason, intended_end, form, depth, wake_up_state, wake_up_crash_count, wake_up_suspect_count, wake_up_placement, build_stage, origin, ending_task_policy, retention_class_id, input, result_or_error, key_text, quarantine_detail, end_window_ends_at, quarantined_at, schedule_name_id, due_at, ended_xact_id, limit_key_digest, rerun_of_workflow_run_id, rerun_root_workflow_run_id, started_by_workflow_run_id, hook_of_workflow_run_id, trace_id, run_limit_id, started_by_step_seq, hook_of_step_seq, hook_index, trace_carrier, fire_command_id, skipped_before, fired_by, state_change_seq, run_trace_id, run_span_id) VALUES (p_id, coalesce(p_parent, p_id), p_parent, p_id, NULL, perennial_now(), NULL, NULL, NULL, p_pause_seq, p_q_seq, NULL, NULL, CASE WHEN p_form = 1 THEN 1 ELSE 2 END, p_shape, CASE WHEN p_parent IS NULL THEN NULL ELSE 1 END, p_open, 0, 1, CASE WHEN p_form = 2 THEN 1 END, CASE WHEN p_form = 2 THEN 0 END, NULL, p_state, p_pause, p_quarantine, NULL, p_form, CASE WHEN p_parent IS NULL THEN 0 ELSE 1 END, 1, 0, 0, 1, p_build, p_origin, NULL, 5, '\x00', NULL, NULL, CASE WHEN p_quarantine IS NOT NULL THEN '\x00'::bytea END, NULL, CASE WHEN p_quarantine IS NOT NULL THEN perennial_now() END, p_schedule, perennial_now(), NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, CASE WHEN (p_origin) = 2 THEN 0 END, CASE WHEN (p_origin) = 2 THEN 1 END, 1, perennial_mint_trace_id(), perennial_mint_span_id()) RETURNING id AS feed_subject, started_at AS feed_at)
INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) SELECT pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'), count(*)::smallint, string_agg(perennial_feed_event(4::smallint, feed_subject, NULL, NULL, NULL, NULL, feed_at, NULL, NULL), ''::bytea) FROM feed_w HAVING count(*) > 0
$f$;

\echo '== the health list and the snapshot shapes'
-- the snapshot has no probation column; child_processes holds one list (shape version 2).
-- the typed snapshot; tasks_without_body is an integer list with its total
INSERT INTO perennial_worker_states (worker_id, snapshot_at, worker_started_at, memory_bytes, children_memory_bytes, pid,
    cpu_millicores, attempts_running, attempts_claimed, wake_ups_running, seats_isolated, seats_shared_async,
    seats_shared_thread, seats_down, child_process_count, tasks_without_body_count, telemetry_state, handler_child_state, queue_ids,
    child_pids, child_modes, child_states, child_occupants, child_stuck, child_drain_started_at,
    child_drain_deadline, tasks_without_body, hostname, profile_name, app_databases_without_listen,
    app_databases_without_listen_since)
VALUES (21, perennial_now(), perennial_now(), NULL, NULL, 1, NULL, 0, 0, 0, 4, 0, 0, 0, 0, 1, 1, 1, '{1}', '{}', '{}', '{}', '{}',
        '{}', '{}', '{}', '{3}', 'h', 'default', '{}', '{}'),
       (22, perennial_now(), perennial_now(), NULL, NULL, 2, NULL, 0, 0, 0, 4, 0, 0, 0, 0, 2, 1, 1, '{1}', '{}', '{}', '{}', '{}',
        '{}', '{}', '{}', '{3, 2}', 'h', 'default', '{}', '{}');
SELECT am_check('the health read lists the task names without a body of the live workers (names, once each; the typed list)',
    (SELECT array_agg(DISTINCT n.name ORDER BY n.name) FROM perennial_worker_states s
     CROSS JOIN LATERAL unnest(s.tasks_without_body) x(id)
     JOIN perennial_task_names n ON n.task_name_id = x.id) = ARRAY['bench.join', 'bench.step']);

\echo '== the cluster settings row and the sweep mark'
SELECT am_check('the setup registered one row', (SELECT count(*) = 1 FROM perennial_cluster_settings));
-- one window for every side record of a request, request_record_days; the cluster cap: none here.
INSERT INTO perennial_cluster_settings (registered_at, stored_value_limit_kind, stored_value_limit, registered_by, cluster_cap, worker_snapshot_days,
    incident_record_days, request_record_days, batches_at_once)
VALUES (perennial_now(), 1, 1048576, 2, NULL, 30, 30, 2, 0)
ON CONFLICT ((true)) DO UPDATE SET registered_at = excluded.registered_at,
    stored_value_limit_kind = excluded.stored_value_limit_kind, stored_value_limit = excluded.stored_value_limit,
    registered_by = excluded.registered_by, cluster_cap = excluded.cluster_cap,
    worker_snapshot_days = excluded.worker_snapshot_days, incident_record_days = excluded.incident_record_days,
    request_record_days = excluded.request_record_days;
SELECT am_check('the newest registration wins (one row, worker 2 values)',
    (SELECT count(*) = 1 AND bool_and(registered_by = 2 AND request_record_days = 2) FROM perennial_cluster_settings));
-- on the settings row: a live registrant keeps the row; a dead registrant's row is rewritten by a compare-and-swap
UPDATE perennial_cluster_settings SET request_record_days = 7, registered_by = 3
WHERE registered_by = 2 AND EXISTS (SELECT 1 FROM perennial_workers WHERE worker_id = 2 AND dead_at IS NOT NULL);
SELECT am_check('a live registrant''s row is not rewritten', (SELECT registered_by = 2 FROM perennial_cluster_settings));
UPDATE perennial_workers SET dead_at = greatest(perennial_now(), alive_at) WHERE worker_id = 2;
UPDATE perennial_cluster_settings SET request_record_days = 7, registered_by = 3
WHERE registered_by = 2 AND EXISTS (SELECT 1 FROM perennial_workers WHERE worker_id = 2 AND dead_at IS NOT NULL);
SELECT am_check('a dead registrant''s row is rewritten once (the second rewriter finds another registrant)',
    (SELECT registered_by = 3 FROM perennial_cluster_settings));
-- the sweep mark makes "not committed" exact, also after a window change
INSERT INTO perennial_caller_commands (command_id, queued_at, applied_at, kind, state, answer, payload, answer_detail)
SELECT ('00000000-0000-7000-8000-0000000c' || lpad(d::text, 4, '0'))::uuid, perennial_now() - d * interval '1 day' + interval '1 hour',
       perennial_now() - d * interval '1 day' + interval '1 hour', 3, 2, 1, NULL, NULL FROM generate_series(1, 6) d;
-- the sweep (window read in its statement; request_record_days): delete below perennial_now - window, raise the
-- mark, in one transaction
CREATE FUNCTION am_sweep() RETURNS bigint LANGUAGE sql AS $f$
WITH s AS MATERIALIZED (SELECT perennial_now() - make_interval(days => request_record_days) AS below
                        FROM perennial_cluster_settings),
d AS (DELETE FROM perennial_caller_commands c USING s
      WHERE c.applied_at >= '-infinity' AND c.applied_at < s.below RETURNING 1),
m AS (UPDATE perennial_sweep_marks k SET deleted_below = greatest(k.deleted_below, s.below) FROM s WHERE k.record_kind = 1 RETURNING 1)
SELECT count(*) FROM d
$f$;
-- the answer read: no row and (id time - skew) >= deleted_below: not committed; no row and older: the record may
-- be gone
CREATE FUNCTION am_answer(p_id uuid, p_id_time timestamptz) RETURNS text LANGUAGE sql AS $f$
SELECT CASE WHEN c.command_id IS NOT NULL THEN 'APPLIED'
            WHEN p_id_time - interval '5 minutes' >= m.deleted_below THEN 'NOT_COMMITTED'
            ELSE 'REQUEST_RECORD_LOST_TO_RETENTION' END
FROM perennial_sweep_marks m LEFT JOIN perennial_caller_commands c ON c.command_id = p_id
WHERE m.record_kind = 1
$f$;
UPDATE perennial_cluster_settings SET request_record_days = 2;
SELECT am_check('the sweep with a 2-day window deletes the rows applied 3 to 6 days ago', am_sweep() = 4);
UPDATE perennial_cluster_settings SET request_record_days = 7;
SELECT am_check('after the window grows to 7 days, a swept call 3 days old reads REQUEST_RECORD_LOST_TO_RETENTION, never "not committed"',
    am_answer('00000000-0000-7000-8000-0000000c0003', perennial_now() - interval '3 days') = 'REQUEST_RECORD_LOST_TO_RETENTION');
SELECT am_check('the mark is not lowered by a sweep with the larger window',
    am_sweep() = 0 AND (SELECT deleted_below > perennial_now() - interval '2 days 1 minute' FROM perennial_sweep_marks WHERE record_kind = 1));
SELECT am_check('a call 1 day old that has no row did not commit (the mark proves it)',
    am_answer('00000000-0000-7000-8000-0000000c9999', perennial_now() - interval '1 day') = 'NOT_COMMITTED');
SELECT am_check('a kept call answers from its row', am_answer('00000000-0000-7000-8000-0000000c0001', perennial_now() - interval '1 day') = 'APPLIED');

\echo '== the key text of a task run; the operation chain of a rerun'
-- every rerun takes its source's chain root: d0004, a second rerun of d0002, too. The task runs name
-- hook_index and schedule_name_id.
WITH feed_w AS (INSERT INTO perennial_task_runs (id, workflow_run_id, request_digest, key_digest, rerun_of_task_run_id, rerun_root_task_run_id, trace_id, sent_at, due_at, deadline, deadline_scope, task_name_id, route_id, options_id, step_seq, priority, max_attempts, retention_class_id, origin, invocation, input, trace_carrier, key_text, hook_index, schedule_name_id, sent_by_workflow_run_id, sent_by_step_seq, run_limit_id, limit_key_digest, rerun_epoch) VALUES ('00000000-0000-7000-8000-0000000d0001', NULL, uuidv7(), md5('order-7')::uuid, NULL, NULL, NULL, perennial_now(), perennial_now(), NULL, NULL, 1, 1, 1, NULL, 50, 3, 5, 1, 1, '\x00', NULL, 'order-7', NULL, NULL, NULL, NULL, NULL, NULL, NULL), ('00000000-0000-7000-8000-0000000d0002', NULL, uuidv7(), NULL, '00000000-0000-7000-8000-0000000d0001', '00000000-0000-7000-8000-0000000d0001', NULL, perennial_now(), perennial_now(), NULL, NULL, 1, 1, 1, NULL, 50, 3, 5, 3, 1, '\x00', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 1), ('00000000-0000-7000-8000-0000000d0003', NULL, uuidv7(), NULL, '00000000-0000-7000-8000-0000000d0002', '00000000-0000-7000-8000-0000000d0001', NULL, perennial_now(), perennial_now(), NULL, NULL, 1, 1, 1, NULL, 50, 3, 5, 3, 1, '\x00', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 2), ('00000000-0000-7000-8000-0000000d0004', NULL, uuidv7(), NULL, '00000000-0000-7000-8000-0000000d0002', '00000000-0000-7000-8000-0000000d0001', NULL, perennial_now(), perennial_now(), NULL, NULL, 1, 1, 1, NULL, 50, 3, 5, 3, 1, '\x00', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 3) RETURNING id AS feed_subject, sent_at AS feed_at)
INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) SELECT pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'), count(*)::smallint, string_agg(perennial_feed_event(1::smallint, feed_subject, NULL, NULL, NULL, NULL, feed_at, NULL, NULL), ''::bytea) FROM feed_w HAVING count(*) > 0;
SELECT am_check('a keyed task run reads its key text with its key (one read form for both subjects)',
    (SELECT key_text = 'order-7' AND key_digest IS NOT NULL FROM perennial_task_runs WHERE id = '00000000-0000-7000-8000-0000000d0001'));
SELECT am_check('the rerun of a rerun keeps the operation key of the first task run of the chain (a rerun has no other choice)',
    (SELECT coalesce(rerun_root_task_run_id, id) = '00000000-0000-7000-8000-0000000d0001'
     FROM perennial_task_runs WHERE id = '00000000-0000-7000-8000-0000000d0003'));
-- the NEW branch of (a rerun that starts its own chain) is gone. A new operation is a send.
SELECT am_check('a second rerun of the same source also takes the chain root; the lineage keeps its source; no rerun is its own chain root',
    (SELECT coalesce(rerun_root_task_run_id, id) = '00000000-0000-7000-8000-0000000d0001'
            AND rerun_of_task_run_id = '00000000-0000-7000-8000-0000000d0002'
     FROM perennial_task_runs WHERE id = '00000000-0000-7000-8000-0000000d0004')
    AND NOT EXISTS (SELECT 1 FROM perennial_task_runs WHERE retention_class_id = 5 AND origin = 3 AND rerun_root_task_run_id = id));

\echo '== the send reads the route and the options from the task name row'
INSERT INTO perennial_queues (queue_id, priority, permit_cap_kind, name)
VALUES (3, 50, 1, 'q.new');
INSERT INTO perennial_task_options (options_id, options_digest, options)
VALUES (2, '00000000-0000-0000-0000-000000000002', '\x0b');
INSERT INTO perennial_task_names (task_name_id, options_id, registered_by, queue_id, kind, execution_mode, name, run_limit_id, run_limit_scope, retention_class_id)
VALUES (9, 1, 2, NULL, 2, NULL, 'bench.dbstep', NULL, NULL, NULL);
-- the send statement's registry part (2.1.1 step 2a): the route by the row's queue or the per-send queue, and the mode
CREATE FUNCTION am_send_reg(p_task int, p_queue smallint) RETURNS TABLE (route_id int, options_id int) LANGUAGE sql AS $f$
SELECT r.route_id, t.options_id FROM perennial_task_names t
JOIN perennial_claim_routes r ON r.kind = 1 AND r.queue_id = coalesce(p_queue, t.queue_id) AND r.execution_mode = t.execution_mode
WHERE t.task_name_id = p_task
$f$;
SELECT am_check('a send of bench.step reads route 2 (queue 1, shared async) and options 1 from the row',
    (SELECT route_id = 2 AND options_id = 1 FROM am_send_reg(2, NULL)));
-- a registration moves bench.step to queue 3 with options 2: the route of (3, shared async) and the row, one transaction
BEGIN;
INSERT INTO perennial_claim_routes (route_id, workflow_version_id, queue_id, kind, execution_mode)
VALUES (7, NULL, 3, 1, 2) ON CONFLICT DO NOTHING;
UPDATE perennial_task_names SET queue_id = 3, options_id = 2, registered_by = 5 WHERE task_name_id = 2;
COMMIT;
SELECT am_check('the next send reads the new route (7) and options (2): no process cache decides it',
    (SELECT route_id = 7 AND options_id = 2 FROM am_send_reg(2, NULL)));
SELECT am_check('a per-send queue with no route for the task''s mode finds no route: QUEUE_NOT_SERVED_FOR_TASK_MODE, no write',
    (SELECT count(*) = 0 FROM am_send_reg(2, 2::smallint)));
SELECT am_check('a database step task name (kind 2) has no route: a send of it writes nothing',
    (SELECT count(*) = 0 FROM am_send_reg(9, NULL)));
SELECT am_check('an unregistered task name finds no row: TASK_NOT_REGISTERED, no write', (SELECT count(*) = 0 FROM am_send_reg(404, NULL)));
-- the rewrite after a dead registrant
UPDATE perennial_task_names SET queue_id = 1, options_id = 1, registered_by = 6
WHERE task_name_id = 2 AND registered_by = 5 AND EXISTS (SELECT 1 FROM perennial_workers WHERE worker_id = 5 AND dead_at IS NOT NULL);
SELECT am_check('a live registrant''s task name row stays', (SELECT registered_by = 5 AND queue_id = 3 FROM perennial_task_names WHERE task_name_id = 2));
UPDATE perennial_workers SET dead_at = greatest(perennial_now(), alive_at) WHERE worker_id = 5;
UPDATE perennial_task_names SET queue_id = 1, options_id = 1, registered_by = 6
WHERE task_name_id = 2 AND registered_by = 5 AND EXISTS (SELECT 1 FROM perennial_workers WHERE worker_id = 5 AND dead_at IS NOT NULL);
UPDATE perennial_task_names SET queue_id = 1, options_id = 1, registered_by = 7
WHERE task_name_id = 2 AND registered_by = 5 AND EXISTS (SELECT 1 FROM perennial_workers WHERE worker_id = 5 AND dead_at IS NOT NULL);
SELECT am_check('the first rewriter wins; the second finds another registrant and writes nothing',
    (SELECT registered_by = 6 AND queue_id = 1 FROM perennial_task_names WHERE task_name_id = 2));

\echo '== the pause facts; a scheduled graph built by its first wake-up'
SELECT nextval('perennial_workflow_run_event_seq') AS pseq \gset
SELECT am_run('00000000-0000-7000-8000-0000000e0001', 1, 2, NULL, NULL, 1, NULL, NULL, NULL, NULL, NULL, NULL);
SELECT am_run('00000000-0000-7000-8000-0000000e0002', 2, 2, NULL, NULL, 3, NULL, '00000000-0000-7000-8000-0000000e0001',
              3, :pseq, NULL, NULL);
-- event kind 1 is a state change; its code is the cause (3: paused by parent).
WITH feed_w AS (INSERT INTO perennial_workflow_run_events (workflow_run_id, seq, at, step_seq, kind, code, retention_class_id, data, operator_reason) VALUES ('00000000-0000-7000-8000-0000000e0002', :pseq, perennial_now(), NULL, 1, 3, 5,
    uuid_send('00000000-0000-7000-8000-0000000e0001'), NULL) RETURNING workflow_run_id AS feed_subject, at AS feed_at)
INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) SELECT pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'), count(*)::smallint, string_agg(perennial_feed_event(8::smallint, feed_subject, NULL, NULL, NULL, NULL, feed_at, NULL, NULL), ''::bytea) FROM feed_w HAVING count(*) > 0;
SELECT am_check('/a pause by the parent: the run names its pause event; the event names the parent (one key read)',
    (SELECT e.code = 3 AND e.data = uuid_send(r.parent_workflow_run_id)
     FROM perennial_workflow_runs r JOIN perennial_workflow_run_events e
       ON e.workflow_run_id = r.id AND e.retention_class_id = r.retention_class_id AND e.seq = r.pause_event_seq
     WHERE r.id = '00000000-0000-7000-8000-0000000e0002'));
-- the fire inserts the root in build stage 2, active, with its input, and its wake-up entry due now; no shape, no step.
-- every graph run starts so; the fire writes its schedule name id on the run; no on_error.
SELECT am_run('00000000-0000-7000-8000-0000000e0003', 1, 1, 2, NULL, 2, 1, NULL, NULL, NULL, NULL, NULL);
INSERT INTO perennial_wake_up_queue (workflow_run_id, due_at, claimed_at, parked_at, claim_generation, deadline, route_id, worker_id, priority, state, retention_class_id, queue_stripe, cluster_stripe, run_limit_id, limit_key_digest, limit_wait_seq) VALUES ('00000000-0000-7000-8000-0000000e0003', perennial_now(), NULL, NULL, NULL, NULL, 3, NULL, 50, 1, 5, NULL, NULL, NULL, NULL, NULL);
SELECT am_check('the fire wrote a root graph awaiting its build: no shape, no step, a wake-up due now, and its schedule name id',
    (SELECT build_stage = 2 AND shape_id IS NULL AND origin = 2 AND schedule_name_id = 1 AND open_steps = 0
     FROM perennial_workflow_runs WHERE id = '00000000-0000-7000-8000-0000000e0003')
    AND NOT EXISTS (SELECT 1 FROM perennial_workflow_run_steps WHERE workflow_run_id = '00000000-0000-7000-8000-0000000e0003')
    AND (SELECT due_at <= perennial_now() FROM perennial_wake_up_queue WHERE workflow_run_id = '00000000-0000-7000-8000-0000000e0003'));
-- the first wake-up's build transaction (after the builder ran on the seat): the shape by digest, the steps, and the
-- build facts in one statement, only while the run is active and still awaits its build
-- the build writes no on_error; the steps name the columns.
CREATE FUNCTION am_build(p_run uuid, p_nodes int) RETURNS bigint LANGUAGE plpgsql AS $f$
DECLARE v_shape int; v_n bigint;
BEGIN
    INSERT INTO perennial_graph_shapes (shape_id, shape_digest, created_at, node_count, nodes, edges, policy)
    VALUES (100 + p_nodes, md5('shape' || p_nodes)::uuid, perennial_now(), p_nodes, '\x00', '\x00', '\x00')
    ON CONFLICT (shape_digest) DO NOTHING;
    SELECT shape_id INTO v_shape FROM perennial_graph_shapes WHERE shape_digest = md5('shape' || p_nodes)::uuid;
    UPDATE perennial_workflow_runs SET build_stage = 1, shape_id = v_shape, open_steps = p_nodes
    WHERE id = p_run AND retention_class_id = 5 AND state = 1 AND build_stage = 2;
    GET DIAGNOSTICS v_n = ROW_COUNT;
    IF v_n = 1 THEN
        INSERT INTO perennial_workflow_run_steps (workflow_run_id, task_run_id, child_workflow_run_id, input_digest, due_at, started_at, ended_at, inline_attempt_claimed_at, inline_attempt_began_at, inline_attempt_claim_generation, step_seq, ended_rank, input_rank_bound, segment, remaining_members, remaining_dependencies, succeeded_dependencies, failed_dependencies, kind, state, retention_class_id, static_input, signal_name_ids, wait_member_step_seqs, target_workflow_run_id, hook_target_ids, span_id, wake_up_span_id)
        SELECT p_run, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, k, NULL, NULL, NULL, NULL, CASE WHEN k = 1 THEN 0 ELSE 1 END, 0, 0, 1, 1, 5, NULL, (CASE WHEN CASE WHEN (1) IN (13, 14) THEN false END IS TRUE THEN coalesce(NULL, '{}'::integer[]) || (SELECT n.signal_name_id FROM perennial_signal_names n JOIN perennial_workflow_versions v ON v.workflow_id = n.workflow_id JOIN perennial_workflow_runs r ON r.workflow_version_id = v.workflow_version_id WHERE r.id = p_run AND r.retention_class_id = 3 AND n.name = 'perennial.end_request') ELSE NULL END), NULL, NULL, NULL, perennial_mint_span_id(), perennial_mint_span_id() FROM generate_series(1, p_nodes) k;
    END IF;
    RETURN v_n;
END $f$;
SELECT am_build('00000000-0000-7000-8000-0000000e0003', 5) AS built \gset
SELECT am_check('the build writes the shape and the steps in one transaction', :built = 1
    AND (SELECT build_stage = 1 AND shape_id IS NOT NULL AND open_steps = 5
         FROM perennial_workflow_runs WHERE id = '00000000-0000-7000-8000-0000000e0003')
    AND (SELECT count(*) = 5 FROM perennial_workflow_run_steps WHERE workflow_run_id = '00000000-0000-7000-8000-0000000e0003'));
SELECT am_check('a second build of the same run writes nothing (build_stage 1)', am_build('00000000-0000-7000-8000-0000000e0003', 5) = 0);
SELECT am_run('00000000-0000-7000-8000-0000000e0004', 2, 1, 2, NULL, 2, 1, NULL, 1, 999, NULL, NULL);
SELECT am_check('a run that is not active (here paused before its first wake-up) is not built', am_build('00000000-0000-7000-8000-0000000e0004', 5) = 0);
-- a refused build quarantines with reason 11; the event holds the code and the problem count only
SELECT nextval('perennial_workflow_run_event_seq') AS qseq \gset
SELECT am_run('00000000-0000-7000-8000-0000000e0005', 3, 1, 2, NULL, 2, 1, NULL, NULL, NULL, 11, :qseq);
UPDATE perennial_workflow_runs SET quarantine_detail = (SELECT string_agg(int4send(k) || int4send(3), ''::bytea) FROM generate_series(1, 8192) k)
WHERE id = '00000000-0000-7000-8000-0000000e0005' AND retention_class_id = 5;
-- event kind 2 is a quarantine; its code is the reason (11).
WITH feed_w AS (INSERT INTO perennial_workflow_run_events (workflow_run_id, seq, at, step_seq, kind, code, retention_class_id, data, operator_reason) VALUES ('00000000-0000-7000-8000-0000000e0005', :qseq, perennial_now(), NULL, 2, 11, 5,
    int2send(11::smallint) || int4send(10000), NULL) RETURNING workflow_run_id AS feed_subject, at AS feed_at)
INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) SELECT pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'), count(*)::smallint, string_agg(perennial_feed_event(8::smallint, feed_subject, NULL, NULL, NULL, NULL, feed_at, NULL, NULL), ''::bytea) FROM feed_w HAVING count(*) > 0;
SELECT am_check('10,000 problems: the detail on the run (capped at 65,536 bytes); the event data of the quarantine is 6 bytes',
    (SELECT octet_length(quarantine_detail) = 65536 FROM perennial_workflow_runs WHERE id = '00000000-0000-7000-8000-0000000e0005')
    AND (SELECT octet_length(data) = 6 AND seq = :qseq FROM perennial_workflow_run_events WHERE workflow_run_id = '00000000-0000-7000-8000-0000000e0005'));
SELECT am_check('the quarantine event''s seq is the quarantine id that the run holds (the feed form carries it)',
    (SELECT r.quarantine_event_seq = e.seq FROM perennial_workflow_runs r JOIN perennial_workflow_run_events e
       ON e.workflow_run_id = r.id AND e.seq = r.quarantine_event_seq WHERE r.id = '00000000-0000-7000-8000-0000000e0005'));

\echo '== the fixed fire id of a workflow target, with no key; the origin fact'
-- the fire id: a uuid of the fire time whose other bits are a hash of (schedule name, fire time) (6.4)
CREATE FUNCTION am_fire_id(p_schedule text, p_fire timestamptz) RETURNS uuid LANGUAGE sql IMMUTABLE AS $f$
SELECT (lpad(to_hex((extract(epoch FROM p_fire) * 1000)::bigint), 12, '0')
        || '7' || substr(md5(p_schedule || '|' || p_fire::text), 1, 3)
        || '8' || substr(md5(p_schedule || '|' || p_fire::text), 4, 15))::uuid
$f$;
SELECT am_fire_id('nightly', '2026-12-05 02:00:00+00') AS fid \gset
SELECT am_check('the fire id is fixed by (schedule name, fire time)',
    am_fire_id('nightly', '2026-12-05 02:00:00+00') = :'fid' AND am_fire_id('weekly', '2026-12-05 02:00:00+00') <> :'fid');
SELECT am_run(:'fid', 1, 2, NULL, NULL, 2, 1, NULL, NULL, NULL, NULL, NULL);
SELECT am_check('a repeated fire runs as a marked resend: the probe finds the run first and writes nothing',
    EXISTS (SELECT 1 FROM perennial_workflow_runs WHERE id = :'fid'));
-- the fire writes its schedule name id on the run. The client reads the name by one key read, also after the
-- app renamed or dropped the schedule. The hash of every schedule name of the app is gone.
SELECT am_check('the run holds the fact that a fire started it, with no key, and its schedule name id; one key read gives the name',
    (SELECT r.origin = 2 AND r.key_digest IS NULL AND n.name = 'nightly'
     FROM perennial_workflow_runs r JOIN perennial_schedule_names n ON n.schedule_name_id = r.schedule_name_id
     WHERE r.id = :'fid' AND r.retention_class_id = 5));

\echo '== the relay apply of an old id: admission alone'
SELECT range_id AS rid FROM perennial_partition_ranges WHERE retention_class_id = 1 AND state = 1 ORDER BY lower_id LIMIT 1 \gset
SELECT am_check('an id made an hour ago by a queued call is admitted in its open range at apply (no skew test)',
    perennial_id_range_admit(ARRAY[:rid]) = '{}');

\echo '== the stopped selection pages by id'
-- the stopped predicate has no hook term (state 6 and its hook step column are gone).
SELECT am_run(('00000000-0000-7000-8000-0000000f' || lpad(k::text, 4, '0'))::uuid, 2, 2, NULL, NULL, 1, NULL, NULL, 1, k, NULL, NULL)
FROM generate_series(1, 25) k;
SELECT am_check('three pages of 10 by id return the 25 paused runs once each, in id order',
    (WITH p1 AS (SELECT id FROM perennial_workflow_runs WHERE workflow_version_id = 2 AND state = 2
                 AND (pause_reason IS NOT NULL OR quarantine_reason IS NOT NULL)
                 AND id > '00000000-0000-0000-0000-000000000000' AND id < 'ffffffff-ffff-ffff-ffff-ffffffffffff'
                 AND id >= '00000000-0000-7000-8000-0000000f0000' ORDER BY id LIMIT 10),
          p2 AS (SELECT id FROM perennial_workflow_runs WHERE workflow_version_id = 2 AND state = 2
                 AND (pause_reason IS NOT NULL OR quarantine_reason IS NOT NULL)
                 AND id > (SELECT id FROM p1 ORDER BY id DESC LIMIT 1) AND id < 'ffffffff-ffff-ffff-ffff-ffffffffffff' ORDER BY id LIMIT 10),
          p3 AS (SELECT id FROM perennial_workflow_runs WHERE workflow_version_id = 2 AND state = 2
                 AND (pause_reason IS NOT NULL OR quarantine_reason IS NOT NULL)
                 AND id > (SELECT id FROM p2 ORDER BY id DESC LIMIT 1) AND id < 'ffffffff-ffff-ffff-ffff-ffffffffffff' ORDER BY id LIMIT 10)
     SELECT count(*) = 25 AND count(DISTINCT id) = 25 FROM (SELECT id FROM p1 UNION ALL SELECT id FROM p2 UNION ALL SELECT id FROM p3) x
     WHERE id >= '00000000-0000-7000-8000-0000000f0000' AND id <= '00000000-0000-7000-8000-0000000f0025'));

\echo '== the end closes a workflow key with the caller''s window'
INSERT INTO perennial_idempotency_keys (key_digest, subject_id, request_digest, expires_at, keep, subject_kind, state, end_kind) VALUES (md5('wk')::uuid, uuidv7(), uuidv7(), NULL, interval '3 days', 2, 1, NULL);
UPDATE perennial_idempotency_keys SET state = 2, end_kind = 1,
    expires_at = perennial_now() + keep WHERE key_digest = md5('wk')::uuid;
SELECT am_check('a workflow key ends with expires_at = the end + keep (one window, the greater of two windows) and its end kind (one rule for both subjects)',
    (SELECT expires_at - keep BETWEEN perennial_now() - interval '1 minute' AND perennial_now()
            AND keep = interval '3 days' AND end_kind = 1
     FROM perennial_idempotency_keys WHERE key_digest = md5('wk')::uuid));

\echo '== the registry names'
SELECT am_check('the public names ATTEMPT_LOST_AT_WORKER_SHUTDOWN and DEADLINE_PASSED_BEFORE_ATTEMPT; no ATTEMPT_LOST_WORKER_PROCESS_GONE',
    (SELECT count(*) = 2 FROM perennial_error_codes WHERE code IN ('ATTEMPT_LOST_AT_WORKER_SHUTDOWN', 'DEADLINE_PASSED_BEFORE_ATTEMPT'))
    AND NOT EXISTS (SELECT 1 FROM perennial_error_codes WHERE code IN ('ATTEMPT_LOST_WORKER_PROCESS_GONE', 'TASK_EXPIRED',
                                                                   'ATTEMPT_ENDED_BY_WORKER_SHUTDOWN')));

\echo '== a stop steps call answers only after every stopped member ended'
-- step kind 7 is retired, and a wait never stops work. The code stops its open work with a stop steps call:
-- one step of kind 15 that names its members (wait_member_step_seqs) and counts the members not ended
-- (remaining_members). Its open wait row has no time. The durable run R: the stop steps call (step 3) over members 1
-- (begun: a stop request reached it, stop_cause 6) and 2 (waiting: cancelled at once in the call's transaction).
SELECT am_run('00000000-0000-7000-8000-0000000a0001', 1, 2, NULL, NULL, 1, NULL, NULL, NULL, NULL, NULL, NULL, 3);
INSERT INTO perennial_workflow_run_steps (workflow_run_id, task_run_id, child_workflow_run_id, input_digest, due_at, started_at, ended_at, inline_attempt_claimed_at, inline_attempt_began_at, inline_attempt_claim_generation, step_seq, ended_rank, input_rank_bound, segment, remaining_members, remaining_dependencies, succeeded_dependencies, failed_dependencies, kind, state, retention_class_id, static_input, signal_name_ids, wait_member_step_seqs, target_workflow_run_id, hook_target_ids, span_id, wake_up_span_id)
VALUES ('00000000-0000-7000-8000-0000000a0001', uuidv7(), NULL, NULL, NULL, perennial_now(), NULL, NULL, NULL, NULL, 1, NULL, NULL, 1, NULL, NULL, NULL, NULL, 1, 3, 5, NULL, (CASE WHEN CASE WHEN (1) IN (13, 14) THEN false END IS TRUE THEN coalesce(NULL, '{}'::integer[]) || (SELECT n.signal_name_id FROM perennial_signal_names n JOIN perennial_workflow_versions v ON v.workflow_id = n.workflow_id JOIN perennial_workflow_runs r ON r.workflow_version_id = v.workflow_version_id WHERE r.id = '00000000-0000-7000-8000-0000000a0001' AND r.retention_class_id = 3 AND n.name = 'perennial.end_request') ELSE NULL END), NULL, NULL, NULL, perennial_mint_span_id(), perennial_mint_span_id()),
       ('00000000-0000-7000-8000-0000000a0001', NULL, NULL, NULL, NULL, perennial_now(), perennial_now(), NULL, NULL, NULL, 2, 1, NULL, 1, NULL, NULL, NULL, NULL, 1, 7, 5, NULL, (CASE WHEN CASE WHEN (1) IN (13, 14) THEN false END IS TRUE THEN coalesce(NULL, '{}'::integer[]) || (SELECT n.signal_name_id FROM perennial_signal_names n JOIN perennial_workflow_versions v ON v.workflow_id = n.workflow_id JOIN perennial_workflow_runs r ON r.workflow_version_id = v.workflow_version_id WHERE r.id = '00000000-0000-7000-8000-0000000a0001' AND r.retention_class_id = 3 AND n.name = 'perennial.end_request') ELSE NULL END), NULL, NULL, NULL, perennial_mint_span_id(), perennial_mint_span_id()),
       ('00000000-0000-7000-8000-0000000a0001', NULL, NULL, NULL, NULL, perennial_now(), NULL, NULL, NULL, NULL, 3, NULL, NULL, 1, 1, NULL, NULL, NULL, 15, 3, 5, NULL, (CASE WHEN CASE WHEN (15) IN (13, 14) THEN false END IS TRUE THEN coalesce(NULL, '{}'::integer[]) || (SELECT n.signal_name_id FROM perennial_signal_names n JOIN perennial_workflow_versions v ON v.workflow_id = n.workflow_id JOIN perennial_workflow_runs r ON r.workflow_version_id = v.workflow_version_id WHERE r.id = '00000000-0000-7000-8000-0000000a0001' AND r.retention_class_id = 3 AND n.name = 'perennial.end_request') ELSE NULL END), '{1,2}', NULL, NULL, perennial_mint_span_id(), perennial_mint_span_id());
INSERT INTO perennial_workflow_run_open_waits (workflow_run_id, due_at, step_seq, kind)
VALUES ('00000000-0000-7000-8000-0000000a0001', NULL, 3, 15);
-- the rule of the stop steps call: it answers when its count of members not ended is 0 and no member that it
-- names is still started, so no code runs beside a stopped body
CREATE FUNCTION am_stop_may_answer(p_run uuid, p_stop_step int) RETURNS boolean LANGUAGE sql AS $f$
SELECT w.remaining_members = 0
       AND NOT EXISTS (SELECT 1 FROM perennial_workflow_run_steps m WHERE m.workflow_run_id = p_run
                       AND m.retention_class_id = 5 AND m.step_seq = ANY (w.wait_member_step_seqs) AND m.state = 3)
FROM perennial_workflow_run_steps w
WHERE w.workflow_run_id = p_run AND w.retention_class_id = 5 AND w.step_seq = p_stop_step AND w.kind = 15
$f$;
SELECT am_check('after the stop call''s transaction: member 2 cancelled, member 1 still started (its body runs): the stop steps call does not answer',
    NOT am_stop_may_answer('00000000-0000-7000-8000-0000000a0001', 3));
-- member 1's body stopped: its end arrives as 'step ended' (outcome_kind 3). The wake-up records it cancelled and
-- lowers the count of the stop steps call in the same slice.
UPDATE perennial_workflow_run_steps SET state = 7, ended_at = perennial_now(), ended_rank = 2
WHERE workflow_run_id = '00000000-0000-7000-8000-0000000a0001' AND retention_class_id = 5 AND step_seq = 1;
UPDATE perennial_workflow_run_steps SET remaining_members = remaining_members - 1
WHERE workflow_run_id = '00000000-0000-7000-8000-0000000a0001' AND retention_class_id = 5 AND step_seq = 3;
SELECT am_check('after the last stopped member ended: the stop steps call answers in that slice (one wake)',
    am_stop_may_answer('00000000-0000-7000-8000-0000000a0001', 3));

\echo '== a repeated task run cancel probes its command id when it finds no entry; with no record, the mark decides'
INSERT INTO perennial_operator_commands (command_id, subject_id, applied_at, kind, answer, answer_detail, operator_reason, subject_number)
VALUES ('00000000-0000-7000-8000-0000000b0001', '00000000-0000-7000-8000-0000000b0099', perennial_now(), 9, 1, NULL, 'cancel it', NULL);
-- the probe of a repeat reads the record and the sweep mark in one statement. A record answers
-- AlreadyApplied with the stored answer. No record, and the id time minus the clock skew at or above deleted_below: the
-- first call did not commit, and the repeat applies the command now (its state check runs then). No record and an
-- older id: REQUEST_RECORD_LOST_TO_RETENTION.
CREATE FUNCTION am_command_repeat(p_id uuid, p_id_time timestamptz) RETURNS text LANGUAGE sql AS $f$
SELECT CASE WHEN c.command_id IS NOT NULL THEN 'ALREADY_APPLIED'
            WHEN p_id_time - interval '5 minutes' >= m.deleted_below THEN 'NOT_COMMITTED_APPLY_NOW'
            ELSE 'REQUEST_RECORD_LOST_TO_RETENTION' END
FROM perennial_sweep_marks m LEFT JOIN perennial_operator_commands c ON c.command_id = p_id
WHERE m.record_kind = 2
$f$;
SELECT am_check('no entry: the probe finds this command id: AlreadyApplied with the stored answer (not "already ended")',
    NOT EXISTS (SELECT 1 FROM perennial_attempt_queue WHERE task_run_id = '00000000-0000-7000-8000-0000000b0099')
    AND am_command_repeat('00000000-0000-7000-8000-0000000b0001', perennial_now()) = 'ALREADY_APPLIED'
    AND (SELECT kind = 9 AND answer = 1 AND subject_id = '00000000-0000-7000-8000-0000000b0099'
         FROM perennial_operator_commands WHERE command_id = '00000000-0000-7000-8000-0000000b0001'));
-- : the sweep of operator command records reads request_record_days in its statement, deletes the
-- records below perennial_now minus the window, and raises the mark, in one transaction (never lower)
INSERT INTO perennial_operator_commands (command_id, subject_id, applied_at, kind, answer, answer_detail, operator_reason, subject_number)
SELECT ('00000000-0000-7000-8000-00000b10' || lpad(d::text, 4, '0'))::uuid, uuidv7(),
       perennial_now() - d * interval '1 day' + interval '1 hour', 9, 1, NULL, 'cancel it', NULL
FROM generate_series(1, 6) d;
CREATE FUNCTION am_operator_sweep() RETURNS bigint LANGUAGE sql AS $f$
WITH s AS MATERIALIZED (SELECT perennial_now() - make_interval(days => request_record_days) AS below
                        FROM perennial_cluster_settings),
d AS (DELETE FROM perennial_operator_commands c USING s WHERE c.applied_at < s.below RETURNING 1),
m AS (UPDATE perennial_sweep_marks k SET deleted_below = greatest(k.deleted_below, s.below) FROM s WHERE k.record_kind = 2 RETURNING 1)
SELECT count(*) FROM d
$f$;
UPDATE perennial_cluster_settings SET request_record_days = 2;
-- the sweep runs in its own statement: a later statement sees the mark that it raised
SELECT am_operator_sweep() AS operator_swept \gset
SELECT am_check('the operator command sweep with a 2-day window deletes the records applied 3 to 6 days ago and raises the mark',
    :operator_swept = 4
    AND (SELECT deleted_below > perennial_now() - interval '2 days 1 minute' FROM perennial_sweep_marks WHERE record_kind = 2)
    AND EXISTS (SELECT 1 FROM perennial_operator_commands WHERE command_id = '00000000-0000-7000-8000-0000000b0001'));
SELECT am_check('a repeat of a command swept 3 days ago finds no record: REQUEST_RECORD_LOST_TO_RETENTION, never a second apply',
    am_command_repeat('00000000-0000-7000-8000-00000b100003', perennial_now() - interval '3 days') = 'REQUEST_RECORD_LOST_TO_RETENTION');
SELECT am_check('a repeat 1 day old that finds no record did not commit (the mark proves it): it applies the command now',
    am_command_repeat('00000000-0000-7000-8000-00000b109999', perennial_now() - interval '1 day') = 'NOT_COMMITTED_APPLY_NOW');

\echo '== a child graph whose built graph breaks a rule: the child is quarantined, the parent step stays started'
-- every graph run is built by its first wake-up on a worker. The parent's wake-up writes the child step
-- (kind 4, started, with its fixed child id) and the child in build stage 2. The child's first wake-up builds it. A
-- built graph that breaks a rule quarantines the child with reason 11 (GRAPH_BUILD_REFUSED: a quarantine reason only);
-- the problems stay in quarantine_detail, and the event holds the reason and the problem count. The parent step stays
-- started and has no outcome: the parent waits (G10p, G11p: a builder failure is never a failed node). The failed child
-- step of is gone.
INSERT INTO perennial_workflow_run_steps (workflow_run_id, task_run_id, child_workflow_run_id, input_digest, due_at, started_at, ended_at, inline_attempt_claimed_at, inline_attempt_began_at, inline_attempt_claim_generation, step_seq, ended_rank, input_rank_bound, segment, remaining_members, remaining_dependencies, succeeded_dependencies, failed_dependencies, kind, state, retention_class_id, static_input, signal_name_ids, wait_member_step_seqs, target_workflow_run_id, hook_target_ids, span_id, wake_up_span_id)
VALUES ('00000000-0000-7000-8000-0000000a0001', NULL, '00000000-0000-7000-8000-0000000a0042', md5('child-input')::uuid, NULL, perennial_now(), NULL, NULL, NULL, NULL, 4, NULL, NULL, 1, NULL, NULL, NULL, NULL, 4, 3, 5, NULL, (CASE WHEN CASE WHEN (4) IN (13, 14) THEN false END IS TRUE THEN coalesce(NULL, '{}'::integer[]) || (SELECT n.signal_name_id FROM perennial_signal_names n JOIN perennial_workflow_versions v ON v.workflow_id = n.workflow_id JOIN perennial_workflow_runs r ON r.workflow_version_id = v.workflow_version_id WHERE r.id = '00000000-0000-7000-8000-0000000a0001' AND r.retention_class_id = 3 AND n.name = 'perennial.end_request') ELSE NULL END), NULL, NULL, NULL, perennial_mint_span_id(), perennial_mint_span_id());
SELECT nextval('perennial_workflow_run_event_seq') AS cqseq \gset
SELECT am_run('00000000-0000-7000-8000-0000000a0042', 3, 1, 2, NULL, 3, NULL, '00000000-0000-7000-8000-0000000a0001',
              NULL, NULL, 11, :cqseq);
-- the child of step 4 (am_run writes step 1 for a child)
UPDATE perennial_workflow_runs SET parent_step_seq = 4
WHERE id = '00000000-0000-7000-8000-0000000a0042' AND retention_class_id = 5;
WITH feed_w AS (INSERT INTO perennial_workflow_run_events (workflow_run_id, seq, at, step_seq, kind, code, retention_class_id, data, operator_reason) VALUES ('00000000-0000-7000-8000-0000000a0042', :cqseq, perennial_now(), NULL, 2, 11, 5, int2send(11::smallint) || int4send(2), NULL) RETURNING workflow_run_id AS feed_subject, at AS feed_at)
INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) SELECT pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'), count(*)::smallint, string_agg(perennial_feed_event(8::smallint, feed_subject, NULL, NULL, NULL, NULL, feed_at, NULL, NULL), ''::bytea) FROM feed_w HAVING count(*) > 0;
SELECT am_check('a child whose built graph breaks a rule is quarantined with reason 11 (build stage 2, no shape); the parent step stays started with its child id and has no outcome; GRAPH_BUILD_REFUSED is no error code',
    (SELECT state = 3 AND quarantine_reason = 11 AND quarantine_event_seq = :cqseq AND build_stage = 2 AND shape_id IS NULL
            AND parent_workflow_run_id = '00000000-0000-7000-8000-0000000a0001' AND parent_step_seq = 4
     FROM perennial_workflow_runs WHERE id = '00000000-0000-7000-8000-0000000a0042' AND retention_class_id = 5)
    AND (SELECT state = 3 AND child_workflow_run_id = '00000000-0000-7000-8000-0000000a0042' AND ended_at IS NULL
         FROM perennial_workflow_run_steps
         WHERE workflow_run_id = '00000000-0000-7000-8000-0000000a0001' AND retention_class_id = 5 AND step_seq = 4)
    AND NOT EXISTS (SELECT 1 FROM perennial_workflow_run_step_outcomes
                    WHERE workflow_run_id = '00000000-0000-7000-8000-0000000a0001' AND retention_class_id = 5 AND step_seq = 4)
    AND NOT EXISTS (SELECT 1 FROM perennial_error_codes WHERE code = 'GRAPH_BUILD_REFUSED'));

\echo '== a signal repeat compares its request id, then the canonical payload bytes'
-- the signal row stores the request id of the accepted send and its first answer (2: buffered, no wait
-- consumed it).
WITH feed_w AS (INSERT INTO perennial_workflow_run_signals (workflow_run_id, dedup_digest, request_id, payload_digest, signal_seq, arrived_at, signal_name_id, consumed_by_step_seq, retention_class_id, accept_answer, buffered_count, payload) VALUES ('00000000-0000-7000-8000-0000000a0001', md5('dedup-1')::uuid, '00000000-0000-7000-8000-0000000a4301', md5('\x0a0b')::uuid, 1, perennial_now(), 1, NULL, 5, 2, 1, '\x0a0b') RETURNING workflow_run_id AS feed_subject, arrived_at AS feed_at)
INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) SELECT pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'), count(*)::smallint, string_agg(perennial_feed_event(5::smallint, feed_subject, NULL, NULL, NULL, NULL, feed_at, NULL, NULL), ''::bytea) FROM feed_w HAVING count(*) > 0;
-- a send with a used dedup key finds the row by the key. Its own request id: AlreadyApplied with the first answer.
-- Another request id: the canonical payload bytes decide.
CREATE FUNCTION am_signal_repeat(p_run uuid, p_dedup uuid, p_request uuid, p_payload bytea) RETURNS text LANGUAGE sql AS $f$
SELECT CASE WHEN s.request_id = p_request
                 THEN 'ALREADY_APPLIED_' || CASE s.accept_answer WHEN 1 THEN 'DELIVERED' WHEN 2 THEN 'BUFFERED' END
            WHEN s.payload = p_payload THEN 'SIGNAL_DUPLICATE'
            ELSE 'SIGNAL_DEDUP_KEY_CONFLICT' END
FROM perennial_workflow_run_signals s
WHERE s.workflow_run_id = p_run AND s.dedup_digest = p_dedup AND s.retention_class_id = 5
$f$;
SELECT am_check('a repeat of the same request answers AlreadyApplied with its first answer (buffered); another request with the same key and the same canonical payload bytes: SIGNAL_DUPLICATE; another payload: SIGNAL_DEDUP_KEY_CONFLICT',
    am_signal_repeat('00000000-0000-7000-8000-0000000a0001', md5('dedup-1')::uuid, '00000000-0000-7000-8000-0000000a4301',
                     '\x0a0b') = 'ALREADY_APPLIED_BUFFERED'
    AND am_signal_repeat('00000000-0000-7000-8000-0000000a0001', md5('dedup-1')::uuid, '00000000-0000-7000-8000-0000000a4302',
                         '\x0a0b') = 'SIGNAL_DUPLICATE'
    AND am_signal_repeat('00000000-0000-7000-8000-0000000a0001', md5('dedup-1')::uuid, '00000000-0000-7000-8000-0000000a4302',
                         '\x0a0c') = 'SIGNAL_DEDUP_KEY_CONFLICT');
\echo 'AMENDMENTS V52 CASES ON baseline DONE'

-- Part 2: the cases of the amendments and of its attack (amendments_v53.sql) on the rows, with the statements
-- of paths_v54_lib.sql. Sections: J the hook start inside the transaction that writes the end (hook
-- targets); K the end request; M a wait for
-- first with a work member and a signal; R the request identity of a signal (attack
-- finding ); T the timer of a stopped run. Section B of (the bounded start, 8 cases) is
-- dropped: removes the bounded start. Each case prints "CHECK ok <label>"; a label that starts with ""
-- marks a case whose claim changes.
\ir paths_v57_lib.sql
CREATE FUNCTION a_id(p_k int, p_tail text) RETURNS uuid LANGUAGE sql AS $$
    SELECT (substr(h, 1, 8) || '-' || substr(h, 9, 4) || '-7000-8000-' || p_tail)::uuid
    FROM (SELECT lpad(to_hex((floor(extract(epoch FROM perennial_now()) * 1000))::bigint + p_k * 1000), 12, '0') AS h) s
$$;
CREATE FUNCTION a_check(p_label text, p_ok boolean) RETURNS text LANGUAGE plpgsql AS $$
BEGIN
    IF p_ok IS NOT TRUE THEN RAISE EXCEPTION 'CHECK FAILED %', p_label; END IF;
    RETURN 'CHECK ok ' || p_label;
END $$;
\pset tuples_only on

\echo 'J. the hook start inside the transaction that writes the end'
SELECT a_id(1, '0000000000a1') AS r1 \gset
SELECT a_run(:'r1', 1::smallint, 10, 5, 2::smallint);
SELECT a_step(:'r1', 1, 1::smallint, 3::smallint, ARRAY[1, 2]);
SELECT a_step(:'r1', 2, 1::smallint, 3::smallint);
SELECT a_step(:'r1', 3, 1::smallint, 4::smallint, ARRAY[1]);
SELECT a_check('J1 a stale slice (another generation) fails its fence and writes nothing',
    a_slice_record_ends(:'r1', 4, ARRAY[1, 2], ARRAY[1, 1]) = 'fence failed: nothing written'
    AND (SELECT count(*) FROM perennial_task_runs WHERE workflow_run_id = :'r1') = 0);
BEGIN;
SELECT a_slice_record_ends(:'r1', 5, ARRAY[1, 2], ARRAY[1, 1]);
ROLLBACK;
SELECT a_check('J2 a slice that does not commit leaves no end and no hook: both steps started, no hook task run',
    (SELECT count(*) FROM perennial_workflow_run_steps WHERE workflow_run_id = :'r1' AND state = 3) = 2
    AND (SELECT count(*) FROM perennial_task_runs WHERE workflow_run_id = :'r1') = 0);
SELECT a_check('J3 the slice ends steps 1 and 2 and drops the duplicate item of step 3 (ended before): 2 hook task runs of step 1',
    a_slice_record_ends(:'r1', 5, ARRAY[1, 2, 3], ARRAY[1, 2, 1])
    = 'steps ended 2, hook task runs 2, hook workflow runs 0, not started 0');
SELECT a_check('J4 each hook task run: origin 5, its step, its hook index, owned by the run, an engine-made id in the run tree''s range, the written deadline of its hook target (target 1: 1 hour; target 2: none) and the wake-up priority of its run''s version',
    (SELECT count(*) = 2 AND bool_and(origin = 5 AND step_seq = 1 AND workflow_run_id = :'r1' AND priority = 50
                                      AND left(id::text, 13) = left(:'r1'::text, 13))
            AND array_agg(hook_index ORDER BY hook_index) = '{1,2}'
            AND bool_and((hook_index = 1 AND deadline = due_at + interval '1 hour') OR (hook_index = 2 AND deadline IS NULL))
     FROM perennial_task_runs WHERE workflow_run_id = :'r1' AND origin = 5));
SELECT a_check('J5 each hook entry waits on the hook task''s route, origin 5, with the owner for retention',
    (SELECT count(*) = 2 AND bool_and(state = 1 AND origin = 5 AND route_id = 1 AND workflow_run_id = :'r1')
     FROM perennial_attempt_queue WHERE workflow_run_id = :'r1' AND origin = 5));
SELECT a_check('J6 a second copy of the same end (a repeated item) changes no step and writes no hook',
    a_slice_record_ends(:'r1', 5, ARRAY[1], ARRAY[1]) = 'steps ended 0, hook task runs 0, hook workflow runs 0, not started 0');
SELECT a_step(:'r1', 4, 1::smallint, 3::smallint, ARRAY[1]);
SELECT a_check('J7 a step that ends cancelled (stopped) starts its hook too: every end of a step that has work',
    a_slice_record_ends(:'r1', 5, ARRAY[4], ARRAY[3]) = 'steps ended 1, hook task runs 1, hook workflow runs 0, not started 0');
SELECT a_step(:'r1', 5, 5::smallint, 3::smallint, NULL, NULL, NULL, perennial_now());
SELECT a_check('J8 a sleep (no work outside the record) carries no hook list and starts no hook',
    a_slice_record_ends(:'r1', 5, ARRAY[5], ARRAY[1]) = 'steps ended 1, hook task runs 0, hook workflow runs 0, not started 0');
SELECT a_id(2, '0000000000a2') AS r2 \gset
SELECT a_run(:'r2', 1::smallint, 1, 5, 2::smallint, 1::smallint);
SELECT a_graph_node(:'r2', 1, 1::smallint, 3::smallint, 0::smallint);
SELECT a_check('J9 a graph step takes its node''s hook target list from the shape (no list on the step row)',
    a_slice_record_ends(:'r2', 5, ARRAY[1], ARRAY[2], ARRAY[1]) = 'steps ended 1, hook task runs 1, hook workflow runs 0, not started 0');
UPDATE perennial_workflow_versions SET hook_target_ids = ARRAY[1, 2, 3] WHERE workflow_version_id = 2;
SELECT a_id(3, '0000000000a3') AS r3 \gset
SELECT a_run(:'r3', 1::smallint, 0, 8, 2::smallint);
SELECT a_e1(:'r3', 8) AS res \gset
SELECT a_check('J10 E1 writes the end and the three run hooks of the version in one transaction, with their deadlines (one none)',
    :'res' = 'E1: run rows changed 1, run hook task runs 3, run hook workflow runs 0'
    AND (SELECT count(*) = 3 AND bool_and(origin = 6 AND step_seq IS NULL AND hook_index BETWEEN 1 AND 3)
                AND count(*) FILTER (WHERE deadline IS NULL) = 1
         FROM perennial_task_runs WHERE workflow_run_id = :'r3'));
UPDATE perennial_workflow_runs SET wake_up_state = 2, wake_up_span_id = perennial_mint_span_id(), wake_up_began_at = perennial_now(), wake_up_worker_id = 7
WHERE id = :'r3' AND retention_class_id = 3;
SELECT a_check('J11 E1 again (a stale copy): the CAS finds the run ended and changes 0 rows; 0 run hooks',
    a_e1(:'r3', 8) = 'E1: run rows changed 0, run hook task runs 0, run hook workflow runs 0');
UPDATE perennial_workflow_runs SET wake_up_state = 1, wake_up_span_id = NULL, wake_up_began_at = NULL, wake_up_worker_id = NULL
WHERE id = :'r3' AND retention_class_id = 3;
SELECT a_check('J12 after E1 the close probe sees the run hook entries in the range: the range stays open',
    a_close_probe(:'r3') = 'hook entries in range true, open runs false');
DELETE FROM perennial_attempt_queue WHERE workflow_run_id = :'r3';
SELECT a_check('J13 after the run hooks ended (their entries gone) the probes find nothing: the range may close',
    a_close_probe(:'r3') = 'hook entries in range false, open runs false');
UPDATE perennial_workflow_versions SET hook_target_ids = NULL WHERE workflow_version_id = 2;

\echo 'K. the end request'
SELECT a_id(4, '0000000000b1') AS k1 \gset
SELECT a_run(:'k1', 1::smallint, 1, 5, 2::smallint);
SELECT a_step(:'k1', 1, 13::smallint, 3::smallint, NULL, NULL, ARRAY[1], NULL, 2::smallint, true);
INSERT INTO perennial_workflow_run_open_waits VALUES (:'k1', NULL, 1, 13);
SELECT a_request_end(:'k1', '00000000-0000-7000-8000-0000000c0001', interval '10 minutes') AS res \gset
SELECT a_check('K1 request_end records the request: the end window, one signal of the reserved name with the command id as its request id and its inbox item (kind 2), the command row (kind 11, answer 1); no event kind 8 and no inbox command 11',
    :'res' = 'EndRequestRecorded'
    AND (SELECT end_window_ends_at > perennial_now() FROM perennial_workflow_runs WHERE id = :'k1' AND retention_class_id = 3)
    AND (SELECT count(*) = 1 FROM perennial_workflow_run_signals g JOIN perennial_signal_names n ON n.signal_name_id = g.signal_name_id
         WHERE g.workflow_run_id = :'k1' AND n.name = 'perennial.end_request'
           AND g.request_id = '00000000-0000-7000-8000-0000000c0001' AND g.dedup_digest = md5('end request|' || :'k1')::uuid
           AND EXISTS (SELECT 1 FROM perennial_workflow_run_inbox i WHERE i.workflow_run_id = :'k1' AND i.kind = 2
                       AND i.signal_seq = g.signal_seq))
    AND NOT EXISTS (SELECT 1 FROM perennial_workflow_run_inbox WHERE workflow_run_id = :'k1' AND kind = 4)
    AND (SELECT kind = 11 AND answer = 1 FROM perennial_operator_commands WHERE command_id = '00000000-0000-7000-8000-0000000c0001')
    AND NOT EXISTS (SELECT 1 FROM perennial_workflow_run_events WHERE workflow_run_id = :'k1' AND kind = 8));
SELECT a_check('K2 a repeat with the same command id answers AlreadyApplied with the stored answer',
    a_request_end(:'k1', '00000000-0000-7000-8000-0000000c0001', interval '10 minutes') = 'AlreadyApplied (answer 1)');
SELECT a_request_end(:'k1', '00000000-0000-7000-8000-0000000c0002', interval '1 hour') AS res \gset
SELECT a_check('K3 a second request: EndAlreadyRequested, no row written',
    :'res' LIKE 'EndAlreadyRequested%'
    AND NOT EXISTS (SELECT 1 FROM perennial_operator_commands WHERE command_id = '00000000-0000-7000-8000-0000000c0002'));
SELECT a_request_end(:'k1', '00000000-0000-7000-8000-0000000c0003', interval '1 minute') AS res \gset
SELECT a_check('K4 a second request with an earlier window end: EndAlreadyRequested; the window is unchanged',
    :'res' LIKE 'EndAlreadyRequested%'
    AND NOT EXISTS (SELECT 1 FROM perennial_operator_commands WHERE command_id = '00000000-0000-7000-8000-0000000c0003')
    AND (SELECT end_window_ends_at > perennial_now() + interval '9 minutes' FROM perennial_workflow_runs WHERE id = :'k1' AND retention_class_id = 3));
SELECT a_id(5, '0000000000b2') AS k2 \gset
SELECT a_run(:'k2', 1::smallint, 0, NULL, 1::smallint, 1::smallint);
SELECT a_request_end(:'k2', '00000000-0000-7000-8000-0000000c0004', interval '1 minute') AS res \gset
SELECT a_check('K5 request_end to a graph run is refused; nothing is written',
    :'res' = 'refused: RUN_OF_ANOTHER_DEFINITION'
    AND (SELECT end_window_ends_at IS NULL FROM perennial_workflow_runs WHERE id = :'k2' AND retention_class_id = 3)
    AND NOT EXISTS (SELECT 1 FROM perennial_operator_commands WHERE command_id = '00000000-0000-7000-8000-0000000c0004'));
SELECT a_phase1_wait(:'k1', 1) AS res \gset
SELECT a_check('K6 phase 1 takes the signal item of the request; the open wait names the reserved name, so it answers with the END_REQUEST signal; the signal records the wait that took it (consumed_by_step_seq; no rank, no kind 12 record)',
    :'res' LIKE 'SignalReceived END_REQUEST%'
    AND (SELECT consumed_by_step_seq = 1 FROM perennial_workflow_run_signals
         WHERE workflow_run_id = :'k1' AND dedup_digest = md5('end request|' || :'k1')::uuid)
    AND (SELECT state = 4 FROM perennial_workflow_run_steps WHERE workflow_run_id = :'k1' AND step_seq = 1)
    AND NOT EXISTS (SELECT 1 FROM perennial_workflow_run_steps WHERE workflow_run_id = :'k1' AND kind = 12));
SELECT a_step(:'k1', 2, 13::smallint, 3::smallint, NULL, NULL, ARRAY[1], NULL, 2::smallint, true);
INSERT INTO perennial_workflow_run_open_waits VALUES (:'k1', NULL, 2, 13);
SELECT a_phase1_wait(:'k1', 2) AS res \gset
SELECT a_check('K7 the request answers one wait: a later wait that names it is not answered (its one signal is consumed; no item comes)',
    :'res' = 'the wait stays open'
    AND (SELECT consumed_by_step_seq = 1 FROM perennial_workflow_run_signals
         WHERE workflow_run_id = :'k1' AND dedup_digest = md5('end request|' || :'k1')::uuid));
DELETE FROM perennial_workflow_run_open_waits WHERE workflow_run_id = :'k1';
SELECT a_check('K8 a signal sent after the wait closed finds no open wait: Buffered',
    a_signal_send(:'k1', 1, '00000000-0000-7000-8000-0000000d0001', NULL, true) = 'Buffered');
SELECT a_id(6, '0000000000b3') AS k3 \gset
SELECT a_run(:'k3', 1::smallint, 2, 5, 2::smallint);
SELECT a_step(:'k3', 1, 1::smallint, 3::smallint);
SELECT a_step(:'k3', 2, 13::smallint, 3::smallint, NULL, ARRAY[1], ARRAY[1], NULL, 2::smallint, true);
INSERT INTO perennial_workflow_run_open_waits VALUES (:'k3', NULL, 2, 13);
SELECT a_signal_send(:'k3', 1, '00000000-0000-7000-8000-0000000d0002', NULL, true);
SELECT a_request_end(:'k3', '00000000-0000-7000-8000-0000000c0005', interval '10 minutes');
SELECT a_phase1_wait(:'k3', 2) AS res \gset
SELECT a_check('K9 a signal matched to the wait comes before the request signal: phase 1 answers that signal (signal order); the request signal stays buffered, not consumed',
    :'res' LIKE 'SignalReceived (signal%' AND a_broken_deliveries(:'k3') = 0
    AND (SELECT consumed_by_step_seq IS NULL AND accept_answer = 2 FROM perennial_workflow_run_signals
         WHERE workflow_run_id = :'k3' AND dedup_digest = md5('end request|' || :'k3')::uuid));
SELECT a_id(7, '0000000000b4') AS k4 \gset
SELECT a_run(:'k4', 1::smallint, 2, 5, 2::smallint);
SELECT a_step(:'k4', 1, 1::smallint, 3::smallint);
SELECT a_step(:'k4', 2, 13::smallint, 3::smallint, NULL, ARRAY[1], ARRAY[1], NULL, 2::smallint, true);
INSERT INTO perennial_workflow_run_open_waits VALUES (:'k4', NULL, 2, 13);
SELECT a_member_end(:'k4', 1);
SELECT a_request_end(:'k4', '00000000-0000-7000-8000-0000000c0006', interval '10 minutes');
SELECT a_check('K10 the end of a work member comes before the request item: phase 1 answers StepEnded',
    a_phase1_wait(:'k4', 2) LIKE 'StepEnded%');
DO $$
BEGIN
    BEGIN
        UPDATE perennial_workflow_runs SET state = 9, ended_at = perennial_now(), ended_xact_id = 1, wake_up_state = 1, wake_up_span_id = NULL,
            wake_up_began_at = NULL, wake_up_worker_id = NULL
        WHERE retention_class_id = 3 AND id = (SELECT id FROM perennial_workflow_runs WHERE form = 2 AND state = 1
                                                 AND end_window_ends_at IS NULL LIMIT 1);
        RAISE EXCEPTION 'CHECK FAILED K11b: a cancelled end with no ending and no end request was accepted';
    EXCEPTION WHEN check_violation THEN
        RAISE NOTICE 'CHECK ok K11b the CHECK end_window_shape refuses a cancelled end with no ending and no end request';
    END;
END $$;
WITH u AS (UPDATE perennial_workflow_runs SET state = 9, ended_at = perennial_now(), ended_xact_id = pg_current_xact_id()::text::bigint,
               wake_up_state = 1, wake_up_span_id = NULL, wake_up_began_at = NULL, wake_up_worker_id = NULL, open_steps = 0
           WHERE id = :'k1' AND retention_class_id = 3 RETURNING 1)
SELECT count(*) AS res FROM u \gset
SELECT a_check('K12 a run whose received request the code accepted ends cancelled with no ending (a direct end)',
    :'res' = '1');
SELECT a_id(16, '0000000000b5') AS k5 \gset
SELECT a_run(:'k5', 1::smallint, 0, 5, 2::smallint);
SELECT a_step(:'k5', 1, 13::smallint, 3::smallint, NULL, NULL, ARRAY[1], NULL, 2::smallint, true);
INSERT INTO perennial_workflow_run_open_waits VALUES (:'k5', NULL, 1, 13);
SELECT a_request_end(:'k5', '00000000-0000-7000-8000-0000000c0007', interval '10 minutes');
SELECT a_check('the request signal took the open wait (Delivered); a later signal to that wait answers Buffered (an earlier signal of the matching took it); phase 1 answers the END_REQUEST signal; no signal answered Delivered stays unconsumed',
    a_signal_send(:'k5', 1, '00000000-0000-7000-8000-0000000d0003', NULL, true) = 'Buffered'
    AND a_phase1_wait(:'k5', 1) LIKE 'SignalReceived END_REQUEST%' AND a_broken_deliveries(:'k5') = 0);

\echo 'M. a wait for first with a work member and a signal'
SELECT a_id(8, '0000000000c1') AS m1 \gset
SELECT a_run(:'m1', 1::smallint, 2, 5, 2::smallint);
SELECT a_step(:'m1', 1, 1::smallint, 3::smallint);
SELECT a_step(:'m1', 2, 13::smallint, 3::smallint, NULL, ARRAY[1], ARRAY[1]);
INSERT INTO perennial_workflow_run_open_waits VALUES (:'m1', NULL, 2, 13);
SELECT a_member_end(:'m1', 1);
SELECT a_check('M1 without the member''s end is in the inbox; the sender sees the open wait and answers Delivered',
    a_signal_send(:'m1', 1, '00000000-0000-7000-8000-0000000d0011', NULL, false) LIKE 'Delivered%');
SELECT a_check('M2 without phase 1 takes the member end first; the signal answered Delivered is not consumed (the broken promise)',
    a_phase1_wait(:'m1', 2) LIKE 'StepEnded%' AND a_broken_deliveries(:'m1') = 1);
SELECT a_id(9, '0000000000c2') AS m2 \gset
SELECT a_run(:'m2', 1::smallint, 2, 5, 2::smallint);
SELECT a_step(:'m2', 1, 1::smallint, 3::smallint);
SELECT a_step(:'m2', 2, 13::smallint, 3::smallint, NULL, ARRAY[1], ARRAY[1]);
INSERT INTO perennial_workflow_run_open_waits VALUES (:'m2', NULL, 2, 13);
SELECT a_member_end(:'m2', 1);
SELECT a_check('M3 the member''s end is in the inbox; the sender treats the wait as closed for signals: Buffered',
    a_signal_send(:'m2', 1, '00000000-0000-7000-8000-0000000d0012', NULL, true) = 'Buffered');
SELECT a_check('M4 phase 1 answers StepEnded; no signal answered Delivered stays unconsumed',
    a_phase1_wait(:'m2', 2) LIKE 'StepEnded%' AND a_broken_deliveries(:'m2') = 0);
SELECT a_id(10, '0000000000c3') AS m3 \gset
SELECT a_run(:'m3', 1::smallint, 2, 5, 2::smallint);
SELECT a_step(:'m3', 1, 1::smallint, 3::smallint);
SELECT a_step(:'m3', 2, 13::smallint, 3::smallint, NULL, ARRAY[1], ARRAY[1]);
INSERT INTO perennial_workflow_run_open_waits VALUES (:'m3', NULL, 2, 13);
SELECT a_check('M5 the signal comes first (Delivered); the member end comes after; phase 1 answers SignalReceived',
    a_signal_send(:'m3', 1, '00000000-0000-7000-8000-0000000d0013', NULL, true) LIKE 'Delivered%'
    AND a_member_end(:'m3', 1) LIKE 'member%' AND a_phase1_wait(:'m3', 2) LIKE 'SignalReceived%'
    AND a_broken_deliveries(:'m3') = 0);

\echo 'R. the request identity of a signal'
SELECT a_id(11, '0000000000d1') AS q1 \gset
SELECT a_run(:'q1', 1::smallint, 0, NULL, 1::smallint);
SELECT a_signal_send(:'q1', 1, '00000000-0000-7000-8000-0000000e0001', NULL, true) AS res \gset
SELECT a_check('R1 a signal with no dedup key: the dedup column holds the digest of the request id; the first answer is stored',
    :'res' = 'Buffered'
    AND (SELECT accept_answer = 2 AND request_id = '00000000-0000-7000-8000-0000000e0001'
         FROM perennial_workflow_run_signals WHERE workflow_run_id = :'q1'));
SELECT a_signal_send(:'q1', 1, '00000000-0000-7000-8000-0000000e0001', NULL, true) AS res \gset
SELECT a_check('R2 the repeat of the same request (a lost reply) answers AlreadyApplied with the first answer',
    :'res' = 'AlreadyApplied (first answer Buffered)'
    AND (SELECT count(*) = 1 FROM perennial_workflow_run_signals WHERE workflow_run_id = :'q1'));
SELECT a_check('R3 request B with dedup key K is accepted; request C with the same key answers SignalDuplicate',
    a_signal_send(:'q1', 1, '00000000-0000-7000-8000-0000000e0002', md5('key|K')::uuid, true) = 'Buffered'
    AND a_signal_send(:'q1', 1, '00000000-0000-7000-8000-0000000e0003', md5('key|K')::uuid, true) LIKE 'SignalDuplicate%');
SELECT a_check('R4 the repeat of request B answers AlreadyApplied; the dedup key of a user never meets a request id digest (tagged inputs)',
    a_signal_send(:'q1', 1, '00000000-0000-7000-8000-0000000e0002', md5('key|K')::uuid, true) LIKE 'AlreadyApplied%'
    AND md5('key|K')::uuid <> md5('request|' || '00000000-0000-7000-8000-0000000e0002')::uuid);

\echo 'T. the timer of a stopped run'
SELECT a_id(15, '0000000000f1') AS t1 \gset
SELECT a_run(:'t1', 1::smallint, 0, 5, 2::smallint);
SELECT a_request_end(:'t1', '00000000-0000-7000-8000-0000000c0011', interval '10 minutes');
SELECT a_check('T1 the rule (deadline only) finds no timer for a run with a pending request and no deadline',
    (SELECT deadline IS NULL FROM perennial_workflow_runs WHERE id = :'t1' AND retention_class_id = 3));
SELECT a_check('T2 the rule (least of the deadline and the window end) gives the window end: the entry stays, due at the window end',
    (SELECT least(deadline, end_window_ends_at) = end_window_ends_at FROM perennial_workflow_runs
     WHERE id = :'t1' AND retention_class_id = 3));
\echo 'AMENDMENTS baseline CASES ON baseline DONE'
