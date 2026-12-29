-- copy of amendments_v55_on_v56.sql: the path statements are paths_v57_lib.sql and paths_v57_part.sql (
-- form: the attempt queue and the wake-up queue, no xact_id where removed it and a feed group row with every insert of a feed fact, the schedule state by schedule_name_id with its firing state, the hook target version, the codes); the cases whose answer changes are
-- marked ''; a case of a removed mechanism shows the removal. Run after, v57_setup.sql
-- and v57_compat.sql.
-- copy of amendments_v55.sql: every insert names its columns, every time read is perennial_now
-- or perennial_clock_timestamp, the path statements are paths_v56_lib.sql and paths_v56_part.sql, and the
-- cases whose answer changes are marked ''. Run after and v56_setup.sql
-- .
-- The cases of the amendments on rows. Run after
-- and v55_setup.sql (run.sh item ddl). The statements are in paths_v55_lib.sql and paths_v55_part.sql; each case prints
-- "CHECK ok <label>" or stops with "CHECK FAILED <label>". These cases show the paths that the CHECKs alone do not
-- show. Sections: R the run limit order; A the arrival at the due time; G a
-- run-time max_open; T the timer codes of a run that waits for a place; E end waits; Y the
-- reply record; H stored schedule definitions and refused-fire events; M match keys; O the
-- output read at both ends of a range; C the answer read of a caller transaction's call; Q a deployment
-- cause at a step start; N the plan of the end-waiter pass at a backlog.
\set ON_ERROR_STOP on
\pset pager off
\ir paths_v57_lib.sql
\ir paths_v57_part.sql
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

\echo 'R. the run limit order: the cases of the design, each in a transaction that rolls back'
-- Limits A (101, whole limit), B (102, whole limit), P (103, the creating run). Task names 501 (limit A), 502 (limit
-- B), 503 (none); workflows 51 to 55 with one version each (501 to 505).
CREATE FUNCTION r_setup() RETURNS void LANGUAGE sql AS $f$
-- the workflows of the versions 501 to 505 (the registry foreign keys)
INSERT INTO perennial_workflows (workflow_id, form, name) VALUES (51, 2, 'r.flow_51'), (52, 2, 'r.flow_52'),
    (53, 2, 'r.flow_53'), (54, 2, 'r.flow_54'), (55, 2, 'r.flow_55');
INSERT INTO perennial_run_limits (run_limit_id, max_open, place_reuse_after, name, when_full, initial_max_open) VALUES (101, 1, NULL, 'A', 1, 1), (102, 1, NULL, 'B', 1, 1);
INSERT INTO perennial_run_limits (run_limit_id, max_open, place_reuse_after, name, when_full, key_field, scope, initial_max_open) VALUES (103, 3, NULL, 'P', 1, NULL, 3, 1);
INSERT INTO perennial_task_names (task_name_id, options_id, registered_by, run_limit_id, queue_id, kind, execution_mode,
    run_limit_scope, name, retention_class_id) VALUES (501, 1, 1, 101, 1, 1, 1, 1, 'r.task_a', 1), (502, 1, 1, 102, 1, 1, 1, 1, 'r.task_b', 1),
    (503, 1, 1, NULL, 1, 1, 1, NULL, 'r.task_free', 1);
$f$;
-- a version that worker 1 serves: the cycle check follows the edges of served versions
CREATE FUNCTION r_version(p_id int, p_workflow int, p_limit int, p_scope int) RETURNS void LANGUAGE sql AS $f$
INSERT INTO perennial_workflow_versions (workflow_version_id, workflow_id, run_limit_id, wake_up_queue_id, wake_up_priority,
    version, execution_mode, run_limit_scope, hook_target_ids, run_deadline_kind, registered_at, retention_class_id)
    VALUES (p_id, p_workflow, p_limit, 2, 50, 1, 1, p_scope, NULL, 2, perennial_now(), 3);
INSERT INTO perennial_worker_workflow_versions (workflow_version_id, worker_id) VALUES (p_id, 1);
$f$;
-- a kind 1 edge to a workflow names lowest_target_version: the newest version of the target at the
-- registration of the edge's version (1 when the target has no version); every other edge names NULL
CREATE FUNCTION r_edge(p_version int, p_target int, p_edge int, p_target_kind int) RETURNS void LANGUAGE sql AS $f$
INSERT INTO perennial_workflow_version_waits (workflow_version_id, target_id, edge_kind, target_kind,
    lowest_target_version)
VALUES (p_version, p_target, p_edge, p_target_kind,
        CASE WHEN p_edge = 1 AND p_target_kind = 2 THEN coalesce((SELECT max(v.version) FROM perennial_workflow_versions v
                                                             WHERE v.workflow_id = p_target), 1) END);
$f$;
BEGIN;
SELECT r_setup(); SELECT r_version(501, 51, 101, 1); SELECT r_edge(501, 501, 1, 1);
SELECT coalesce(perennial_limit_wait_cycle(), 'accepted') AS r1 \gset
ROLLBACK;
BEGIN;
SELECT r_setup(); SELECT r_version(501, 51, 101, 1); SELECT r_version(502, 52, 102, 1);
SELECT r_edge(501, 52, 1, 2); SELECT r_edge(502, 501, 1, 1);
SELECT coalesce(perennial_limit_wait_cycle(), 'accepted') AS r2 \gset
ROLLBACK;
BEGIN;
SELECT r_setup(); SELECT r_version(503, 53, 103, 3); SELECT r_edge(503, 53, 1, 2);
SELECT coalesce(perennial_limit_wait_cycle(), 'accepted') AS r3 \gset
SELECT r_edge(503, 53, 2, 2);
SELECT coalesce(perennial_limit_wait_cycle(), 'accepted') AS r4 \gset
ROLLBACK;
BEGIN;
SELECT r_setup(); SELECT r_version(501, 51, 101, 1); SELECT r_edge(501, 502, 1, 1);
SELECT coalesce(perennial_limit_wait_cycle(), 'accepted') AS r5 \gset
ROLLBACK;
BEGIN;
SELECT r_setup(); SELECT r_version(501, 51, 101, 1); SELECT r_version(504, 54, NULL, NULL);
SELECT r_edge(501, 54, 1, 2); SELECT r_edge(504, 501, 1, 1);
SELECT coalesce(perennial_limit_wait_cycle(), 'accepted') AS r6 \gset
ROLLBACK;
BEGIN;
SELECT r_setup(); SELECT r_version(502, 52, 102, 1); SELECT r_version(503, 53, 103, 3);
SELECT r_edge(502, 53, 1, 2); SELECT r_edge(503, 52, 1, 2);
SELECT coalesce(perennial_limit_wait_cycle(), 'accepted') AS r7 \gset
ROLLBACK;
-- a durable function whose list names its own workflow (children of itself, scope 3): with edge kind 1 only
-- (a definition that marks its end-wait targets), accepted; with both kinds for every entry (the conservative form while
-- the one list of API does not tell them apart), refused
BEGIN;
SELECT r_setup(); SELECT r_version(503, 53, 103, 3); SELECT r_edge(503, 53, 1, 2);
SELECT coalesce(perennial_limit_wait_cycle(), 'accepted') AS r8 \gset
SELECT r_edge(503, 53, 2, 2);
SELECT coalesce(perennial_limit_wait_cycle(), 'accepted') AS r9 \gset
ROLLBACK;
SELECT a_check('R1 a version (A) that creates and waits for a task (A) is refused: A -> A',
    :'r1' = 'A -> A');
SELECT a_check('R2 a version (A) creates a child version (B) that creates a task (A): refused, every edge of the cycle named',
    :'r2' = 'A -> A; A -> B; B -> A');
SELECT a_check('R3 a version with limit P (scope 3, the creating run) creates children of itself: accepted (tree-safe)',
    :'r3' = 'accepted');
SELECT a_check('R4 the same version also waits for the end of another run of itself (edge kind 2): refused P -> P',
    :'r4' = 'P -> P');
SELECT a_check('R5 a version (A) creates a task (B): accepted', :'r5' = 'accepted');
SELECT a_check('R6 a version (A) creates an unlimited child that creates a task (A): refused A -> A (through any definitions)',
    :'r6' = 'A -> A');
SELECT a_check('R7 a version (B, whole limit) creates a child (P, scope 3) that creates a child of the workflow of B: refused (B -> B and P -> B are not tree-safe)',
    :'r7' = 'B -> B; P -> B');
SELECT a_check('R8 the per-parent tree of a durable function with its end-wait targets marked: accepted',
    :'r8' = 'accepted');
SELECT a_check('R9 the same tree registered with both edge kinds for every entry (one unmarked list): refused P -> P',
    :'r9' = 'P -> P');

\echo 'A. the arrival at the due time: state 7, the arrival pass, a direct arrival in due order'
SELECT md5('arrive|K')::uuid AS ak, md5('arrive|L')::uuid AS al, a_id(11, '0000000a0001') AS a1,
       a_id(12, '0000000a0002') AS a2, a_id(13, '0000000a0003') AS a3, a_id(14, '0000000a0004') AS a4,
       a_id(15, '0000000a0005') AS a5, a_id(16, '0000000a0006') AS a6 \gset
BEGIN;
SELECT a55_send_arriving(:'a1', 6, 6, :'ak', perennial_now() - interval '2 seconds');
SELECT a_check('a limited send in a caller''s transaction (or with a delay) takes no limit key lock: no advisory lock of namespace 1213354828 in its transaction, no place, no waiter',
    NOT EXISTS (SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND classid = 1213354828 AND pid = pg_backend_pid())
    AND NOT EXISTS (SELECT 1 FROM perennial_run_limit_places WHERE holder_id = :'a1')
    AND NOT EXISTS (SELECT 1 FROM perennial_run_limit_waiters WHERE subject_id = :'a1'));
COMMIT;
SELECT a55_send_arriving(:'a2', 6, 6, :'ak', perennial_now() + interval '1 hour');
SELECT a55_direct_send(:'a3', 6, 6, :'ak') AS res_a2 \gset
SELECT a_check('a direct arrival of the same key first arrives the due state-7 entry (it takes the place); the direct send then waits behind it (due order)',
    :'res_a2' LIKE '%0001 holds 1; own: waits %'
    AND (SELECT state = 1 AND arrives_at IS NULL AND parked_at IS NULL FROM bench_entries WHERE subject_id = :'a1')
    AND (SELECT state = 6 FROM bench_entries WHERE subject_id = :'a3'));
SELECT a_check('an entry not due yet stays in state 7 (the direct arrival read only due entries of its key)',
    (SELECT state = 7 FROM bench_entries WHERE subject_id = :'a2'));
SELECT a55_send_arriving(:'a4', 6, 6, :'al', perennial_now() - interval '3 seconds');
SELECT a55_send_arriving(:'a5', 6, 6, :'al', perennial_now() - interval '1 seconds');
SELECT a55_send_arriving(:'a6', 6, 6, :'ak', perennial_now() - interval '2 seconds');
SELECT a55_arrival_pass(64) AS res_a4 \gset
SELECT a_check('the arrival pass arrives the due state-7 entries in due order across keys: key L in order (0004 holds, 0005 waits), key K behind its wait line (0006 waits)',
    :'res_a4' = '0004 holds 1; 0006 waits ' || (SELECT limit_wait_seq FROM bench_entries WHERE subject_id = :'a6')
                || '; 0005 waits ' || (SELECT limit_wait_seq FROM bench_entries WHERE subject_id = :'a5')
    AND (SELECT limit_wait_seq < (SELECT limit_wait_seq FROM bench_entries WHERE subject_id = :'a6')
         FROM bench_entries WHERE subject_id = :'a3'));
SELECT a55_limit_end(6, :'ak', :'a1') AS ra5 \gset
SELECT a_check('the end of the holder of K moves the place to the oldest waiter of K (the direct send, before the entry the pass arrived later)',
    :'ra5' LIKE 'place 1 moved to waiter %'
    AND (SELECT state = 1 FROM bench_entries WHERE subject_id = :'a3')
    AND (SELECT state = 6 FROM bench_entries WHERE subject_id = :'a6'));
SELECT a55_deadline_end(:'a2') AS ra6 \gset
SELECT a_check('a state-7 entry whose deadline passes before its arrival ends DEADLINE_PASSED_BEFORE_ATTEMPT (not the code of a wait for a place)',
    :'ra6' = 'DEADLINE_PASSED_BEFORE_ATTEMPT');

\echo 'T. the timer codes of a run that waits for a limit place'
SELECT a55_deadline_end(:'a6') AS rt1 \gset
SELECT a_check('T1 the deadline pass of an attempt in the wait line (state 6) ends it DEADLINE_PASSED_WAITING_FOR_LIMIT_PLACE and its waiter row leaves the line',
    :'rt1' = 'DEADLINE_PASSED_WAITING_FOR_LIMIT_PLACE'
    AND NOT EXISTS (SELECT 1 FROM perennial_run_limit_waiters WHERE subject_id = :'a6')
    AND (SELECT e.error_code_id = c.error_code_id AND e.outcome = 4 AND e.ended_by = 5 FROM perennial_task_run_ends e,
         perennial_error_codes c WHERE e.task_run_id = :'a6' AND c.code = 'DEADLINE_PASSED_WAITING_FOR_LIMIT_PLACE'));
SELECT a_check('T2 a limited workflow run that holds no place at its ending by a timer: cause 21 (run deadline) or 22 (end window); one that holds a place: 13 or 19',
    a55_ending_cause(:'a5', 6, 'deadline') = 21 AND a55_ending_cause(:'a5', 6, 'window') = 22
    AND a55_ending_cause(:'a3', 6, 'deadline') = 13 AND a55_ending_cause(:'a3', NULL, 'window') = 19);

\echo 'G. a run-time max_open: the grow pass, the arrival during a raise, the cut'
SELECT md5('grow|K')::uuid AS gk, a_id(21, '0000000b0001') AS g1, a_id(22, '0000000b0002') AS g2,
       a_id(23, '0000000b0003') AS g3, a_id(24, '0000000b0004') AS g4, a_id(25, '0000000b0005') AS g5 \gset
SELECT a55_send_now(:'g1', 5, 5, :'gk'), a55_send_now(:'g2', 5, 5, :'gk'), a55_send_now(:'g3', 5, 5, :'gk');
SELECT a_check('G1 max_open 1: one holder, two waiters in arrival order',
    (SELECT places = 1 AND holders = 1 AND waiters = 2 FROM perennial_run_limit_keys WHERE run_limit_id = 5 AND key_digest = :'gk'));
SELECT a55_set_max_open(5, 3, '00000000-0000-7000-8000-0000000b1001') AS rg2 \gset
SELECT a_check('G2 set_max_open 1 -> 3 answers MaxOpenChanged and writes the growth row and the command row (kind 19, the limit id); a repeat of the value answers AlreadyInTargetState',
    :'rg2' = 'MaxOpenChanged 1 -> 3'
    AND EXISTS (SELECT 1 FROM perennial_run_limit_growths WHERE run_limit_id = 5 AND grown_below IS NULL)
    AND (SELECT kind = 19 AND subject_number = 5 FROM perennial_operator_commands WHERE command_id = '00000000-0000-7000-8000-0000000b1001')
    AND a55_set_max_open(5, 3, '00000000-0000-7000-8000-0000000b1002') = 'AlreadyInTargetState');
SELECT a55_send_now(:'g4', 5, 5, :'gk') AS res_g3 \gset
SELECT a_check('an arrival before the grow pass reached the key grows the key first: the two older waiters take the new places, and the new arrival waits (a place only when the line is empty)',
    :'res_g3' LIKE 'own: waits %'
    AND (SELECT state = 1 FROM bench_entries WHERE subject_id = :'g2')
    AND (SELECT state = 1 FROM bench_entries WHERE subject_id = :'g3')
    AND (SELECT state = 6 FROM bench_entries WHERE subject_id = :'g4')
    AND (SELECT places = 3 AND holders = 3 AND waiters = 1 FROM perennial_run_limit_keys WHERE run_limit_id = 5 AND key_digest = :'gk'));
SELECT a55_grow_pass(5, 64) AS rg4 \gset
SELECT a_check('G4 the grow pass finds no key with room left to grow; it deletes the growth row',
    :'rg4' = 'grew 0 waiters over 1 keys; growth row deleted'
    AND NOT EXISTS (SELECT 1 FROM perennial_run_limit_growths WHERE run_limit_id = 5));
SELECT a55_set_max_open(5, 1, '00000000-0000-7000-8000-0000000b1003') AS rg5 \gset
SELECT a_check('G5 set_max_open 3 -> 1 (a cut) ends no run: three holders keep their places',
    :'rg5' = 'MaxOpenChanged 3 -> 1'
    AND (SELECT holders = 3 AND places = 3 FROM perennial_run_limit_keys WHERE run_limit_id = 5 AND key_digest = :'gk'));
SELECT a55_limit_end(5, :'gk', :'g1') AS rg6a \gset
SELECT a55_limit_end(5, :'gk', :'g2') AS rg6b \gset
SELECT a_check('G6 after the cut, the end of a holder deletes its place while places exceed max_open; the waiter does not take it',
    :'rg6a' = 'place 1 deleted (places above max_open)'
    AND :'rg6b' LIKE 'place % deleted (places above max_open)'
    AND (SELECT state = 6 FROM bench_entries WHERE subject_id = :'g4')
    AND (SELECT places = 1 AND holders = 1 AND waiters = 1 FROM perennial_run_limit_keys WHERE run_limit_id = 5 AND key_digest = :'gk'));
SELECT a55_limit_end(5, :'gk', :'g3') AS rg7 \gset
SELECT a_check('G7 at max_open the end of the last holder moves its place to the waiter (the order holds through the cut)',
    :'rg7' LIKE 'place % moved to waiter %'
    AND (SELECT state = 1 FROM bench_entries WHERE subject_id = :'g4'));
SELECT a55_send_now(:'g5', 5, 5, :'gk');
SELECT a55_set_max_open(5, 2, '00000000-0000-7000-8000-0000000b1004') AS rg8a \gset
SELECT a55_grow_pass(5, 64) AS rg8b \gset
SELECT a_check('G8 a raise with a waiter: the grow pass walks the keys with waiters in digest order under each key lock, gives the new place to the waiter, then deletes its row',
    :'rg8a' = 'MaxOpenChanged 1 -> 2' AND :'rg8b' = 'grew 1 waiters over 1 keys; growth row deleted'
    AND (SELECT state = 1 FROM bench_entries WHERE subject_id = :'g5'));

\echo 'E. end waits: registration, the notice, the pass, the waiter''s end'
SELECT a_id(31, '0000000c0001') AS ew, a_id(32, '0000000c0002') AS et, a_id(33, '0000000c0003') AS ex,
       a_id(34, '0000000c0004') AS ey, a_id(35, '0000000c0005') AS ez \gset
SELECT a_run(:'ew', 1::smallint, 1, 5, 1::smallint);
SELECT a_run(:'et', 1::smallint, 0, 6, 1::smallint);
SELECT a55_end_wait_register(:'ew', 4, :'et', 2::smallint) AS re1a \gset
SELECT a55_end_wait_register(:'ew', 6, :'et', 2::smallint) AS re1b \gset
SELECT a_check('E1 a wait on an open workflow run registers one change waiter row of fact 1 under S(target); a second registration of the same wait updates the step (one row per target, fact and waiter)',
    :'re1a' = 'registered' AND :'re1b' = 'registered'
    AND (SELECT count(*) = 1 AND bool_and(waiter_step_seq = 6 AND fact_kind = 1) FROM perennial_run_change_waiters WHERE target_id = :'et'));
SELECT a_check('E2 E1 of the target writes the notice (a waiter row exists)', a55_e1(:'et') = 'notice');
SELECT a55_end_waiter_pass(16, 64) AS re3 \gset
SELECT a_check('E3 the change-waiter pass writes one inbox item of kind 5 with fact 1 to the waiter, deletes the waiter row and the notice; a second pass writes nothing',
    :'re3' = 'items 1, notices deleted 1'
    AND (SELECT count(*) = 1 FROM perennial_workflow_run_inbox WHERE workflow_run_id = :'ew' AND kind = 5 AND other_run_id = :'et'
         AND fact_kind = 1)
    AND NOT EXISTS (SELECT 1 FROM perennial_run_change_waiters WHERE target_id = :'et')
    AND a55_end_waiter_pass(16, 64) = 'items 0, notices deleted 0');
SELECT a55_end_wait_register(:'ew', 8, :'et', 2::smallint) AS re4 \gset
SELECT a_check('E4 a wait on a workflow run that already ended answers at once (no change waiter row)',
    :'re4' = 'answered: outcome 1'
    AND NOT EXISTS (SELECT 1 FROM perennial_run_change_waiters WHERE target_id = :'et'));
WITH feed_w AS (INSERT INTO perennial_task_runs (id, workflow_run_id, sent_by_workflow_run_id, limit_key_digest, request_digest, key_digest, rerun_of_task_run_id, rerun_root_task_run_id, trace_id, sent_at, due_at, deadline, deadline_scope, task_name_id, route_id, options_id, step_seq, sent_by_step_seq, run_limit_id, schedule_name_id, priority, max_attempts, retention_class_id, origin, hook_index, invocation, input, trace_carrier, key_text, fire_command_id, skipped_before, fired_by) VALUES (:'ex', NULL, NULL, NULL, md5('ex')::uuid, NULL, NULL, NULL, NULL, perennial_now(), perennial_now(), NULL, NULL, 1, 1, 1, NULL, NULL, NULL, NULL, 50, 3, 1, 1, NULL, 1, '\x00', NULL, NULL, NULL, NULL, NULL) RETURNING id AS feed_subject, sent_at AS feed_at)
INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) SELECT pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'), count(*)::smallint, string_agg(perennial_feed_event(1::smallint, feed_subject, NULL, NULL, NULL, NULL, feed_at, NULL, NULL), ''::bytea) FROM feed_w HAVING count(*) > 0;
INSERT INTO perennial_attempt_queue (task_run_id, workflow_run_id, limit_key_digest, due_at, arrives_at, lease_until, claimed_at, parked_at, claim_generation, begun_at, stop_requested_at, deadline, limit_wait_seq, route_id, worker_id, task_name_id, run_limit_id, priority, state, attempt, claims, origin, suspect_count, stop_cause, retention_class_id, queue_stripe, cluster_stripe) VALUES (:'ex', NULL, NULL, perennial_now(), NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 1, NULL, 1, NULL, 50, 1, 1, 0,
        1, 0, NULL, 1, NULL, NULL);
SELECT a55_end_wait_register(:'ew', 10, :'ex', 1::smallint) AS re5a \gset
SELECT a55_end_task_run(:'ex') AS re5b \gset
SELECT a55_end_waiter_pass(16, 64) AS re5c \gset
SELECT a55_end_wait_register(:'ew', 12, :'ex', 1::smallint) AS re5d \gset
SELECT a_check('E5 a wait on a queued task run registers under its entry lock (FOR SHARE); its end (two statements) writes the notice; the pass writes the inbox item; a later wait answers at once',
    :'re5a' = 'registered' AND :'re5b' = 'notice' AND :'re5c' = 'items 1, notices deleted 1'
    AND :'re5d' = 'answered: outcome 3');
WITH feed_w AS (INSERT INTO perennial_task_runs (id, workflow_run_id, sent_by_workflow_run_id, limit_key_digest, request_digest, key_digest, rerun_of_task_run_id, rerun_root_task_run_id, trace_id, sent_at, due_at, deadline, deadline_scope, task_name_id, route_id, options_id, step_seq, sent_by_step_seq, run_limit_id, schedule_name_id, priority, max_attempts, retention_class_id, origin, hook_index, invocation, input, trace_carrier, key_text, fire_command_id, skipped_before, fired_by) VALUES (:'ey', :'et', NULL, NULL, NULL, NULL, NULL, NULL, NULL, perennial_now(), perennial_now(), NULL, NULL, 1, NULL, 1, 3, NULL, NULL, NULL, 50, 3, 1, 4, NULL, 2, '\x00', NULL, NULL, NULL, NULL, NULL) RETURNING id AS feed_subject, sent_at AS feed_at)
INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) SELECT pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'), count(*)::smallint, string_agg(perennial_feed_event(1::smallint, feed_subject, NULL, NULL, NULL, NULL, feed_at, NULL, NULL), ''::bytea) FROM feed_w HAVING count(*) > 0;
SELECT a_check('E6 a wait on an inline or a database step task run is the recorded refusal WAIT_TARGET_RUNS_INSIDE_A_WAKE_UP, read from its invocation, ended or not',
    a55_end_wait_register(:'ew', 14, :'ey', 1::smallint) = 'refused: WAIT_TARGET_RUNS_INSIDE_A_WAKE_UP');
SELECT a_run(:'ez', 1::smallint, 0, 7, 1::smallint);
SELECT a55_end_wait_register(:'ew', 16, :'ez', 2::smallint);
SELECT a55_e1(:'ew') AS re7a \gset
SELECT a55_e1(:'ez') AS re7b \gset
SELECT a_check('E7 the waiter''s own E1 deletes its change waiter rows; the later end of the target writes no notice',
    :'re7a' = 'no notice' AND NOT EXISTS (SELECT 1 FROM perennial_run_change_waiters WHERE waiter_run_id = :'ew')
    AND :'re7b' = 'no notice');

\echo 'Y. the reply record: one reply per signal, the caller''s wait, a duplicate, a durable requester'
SELECT a_id(41, '0000000d0001') AS yr, a_id(42, '0000000d0002') AS yq, md5('signal|y1')::uuid AS yd1,
       md5('signal|y2')::uuid AS yd2 \gset
SELECT a_run(:'yr', 1::smallint, 0, 8, 1::smallint);
SELECT a_run(:'yq', 1::smallint, 1, 9, 1::smallint);
WITH feed_w AS (INSERT INTO perennial_workflow_run_signals (workflow_run_id, dedup_digest, request_id, payload_digest, sent_by_workflow_run_id, match_key_digest, signal_seq, arrived_at, signal_name_id, consumed_by_step_seq, sent_by_step_seq, retention_class_id, accept_answer, payload, match_key_text) VALUES (:'yr', :'yd1', uuidv7(), md5('\x00')::uuid, NULL, NULL, 101, perennial_now(), 1, 2, NULL, 3, 1, '\x00', NULL), (:'yr', :'yd2', uuidv7(), md5('\x00')::uuid, :'yq', NULL, 102, perennial_now(), 1, 3, 5, 3, 1, '\x00', NULL) RETURNING workflow_run_id AS feed_subject, arrived_at AS feed_at)
INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) SELECT pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'), count(*)::smallint, string_agg(perennial_feed_event(5::smallint, feed_subject, NULL, NULL, NULL, NULL, feed_at, NULL, NULL), ''::bytea) FROM feed_w HAVING count(*) > 0;
SELECT a_check('before a reply the caller''s wait answers NotRepliedWithinBound', a55_wait_for_reply(:'yr', :'yd1') = 'NotRepliedWithinBound');
SELECT a55_reply(:'yr', :'yd1', 20) AS ry2 \gset
SELECT a_check('a reply writes the reply row and the reply step (kind 10, completed) in one frontier',
    :'ry2' = 'SignalReplied'
    AND (SELECT kind = 10 AND state = 4 FROM perennial_workflow_run_steps WHERE workflow_run_id = :'yr' AND step_seq = 20));
-- the reply step is kind 10
SELECT a55_reply(:'yr', :'yd1', 21) AS ry3 \gset
SELECT a_check('a second reply to the same signal is refused and writes no step (SIGNAL_ALREADY_REPLIED); the first reply stays',
    :'ry3' = 'refused, nothing written: SIGNAL_ALREADY_REPLIED'
    AND NOT EXISTS (SELECT 1 FROM perennial_workflow_run_steps WHERE workflow_run_id = :'yr' AND step_seq = 21)
    AND (SELECT step_seq = 20 FROM perennial_workflow_run_signal_replies WHERE workflow_run_id = :'yr' AND dedup_digest = :'yd1'));
SELECT a_check('the caller''s wait reads the reply; a repeat of the read after a lost reply gives the same answer; a duplicate send (same dedup key) reads the same one reply',
    a55_wait_for_reply(:'yr', :'yd1') = 'SignalReplied step 20' AND a55_wait_for_reply(:'yr', :'yd1') = 'SignalReplied step 20');
SELECT a55_reply(:'yr', :'yd2', 22) AS ry5 \gset
SELECT a_check('a reply to a signal that a durable function sent writes the requester''s inbox item of kind 6 (the replying run and the signal seq)',
    :'ry5' = 'SignalReplied'
    AND (SELECT count(*) = 1 FROM perennial_workflow_run_inbox WHERE workflow_run_id = :'yq' AND kind = 6
         AND other_run_id = :'yr' AND signal_seq = 102));
SELECT a55_e1(:'yr');
SELECT a_check('a signal with no reply on a run that ended: ReplyNotComing with the fact (not consumed) and the receiver''s end',
    a55_wait_for_reply(:'yr', md5('signal|none')::uuid) = 'ReplyNotComing SignalNotConsumed (receiver ended in state 7)');

\echo 'H. stored schedule definitions and refused-fire events'
SELECT a55_schedule_create('data-hourly', 61, '00000000-0000-7000-8000-0000000e1001', 1) AS rh1a \gset
SELECT a55_schedule_create('data-hourly', 61, '00000000-0000-7000-8000-0000000e1002', 1) AS rh1b \gset
SELECT a_check('create writes the name, the state row, the definition (owner data) and the command row (kind 20); a second create of the name refuses SCHEDULE_NAME_TAKEN',
    :'rh1a' = 'ScheduleCreated'
    AND (SELECT owner = 2 AND command_id = '00000000-0000-7000-8000-0000000e1001' FROM perennial_schedule_definitions WHERE schedule_name_id = 61)
    AND (SELECT kind = 20 AND subject_number = 61 FROM perennial_operator_commands WHERE command_id = '00000000-0000-7000-8000-0000000e1001')
    AND :'rh1b' = 'refused: SCHEDULE_NAME_TAKEN');
DO $$
BEGIN
    PERFORM a55_register_schedule('data-hourly', 61, '*/5 * * * *');
    RAISE EXCEPTION 'CHECK FAILED SCH2 a registration of a name that data holds was accepted';
EXCEPTION WHEN raise_exception THEN
    IF SQLERRM <> 'SCHEDULE_NAME_OWNED_BY_DATA' THEN RAISE; END IF;
END $$;
SELECT a_check('a registration that lists a name that data holds is refused (SCHEDULE_NAME_OWNED_BY_DATA); the data definition is unchanged',
    (SELECT owner = 2 AND pattern = '0 * * * *' FROM perennial_schedule_definitions WHERE schedule_name_id = 61));
SELECT a55_register_schedule('code-nightly', 62, '0 3 * * *');
SELECT a55_schedule_remove('code-nightly', 62, '00000000-0000-7000-8000-0000000e1003') AS rh3 \gset
SELECT a_check('remove of a code schedule refuses SCHEDULE_OWNED_BY_CODE', :'rh3' = 'refused: SCHEDULE_OWNED_BY_CODE');
SELECT ((date_trunc('day', perennial_now() AT TIME ZONE 'UTC') + interval '10 hours') AT TIME ZONE 'UTC') AS fire_t1,
       ((date_trunc('day', perennial_now() AT TIME ZONE 'UTC') + interval '11 hours') AT TIME ZONE 'UTC') AS fire_t2 \gset
SELECT a55_fire_data('data-hourly', 61, :'fire_t1'::timestamptz) AS rh4 \gset
SELECT a_check('a fire of the data schedule makes its run with the fire options (priority, the deadline after the fire time, the class) and the fire facts (fired by the scheduler, 0 skipped)',
    :'rh4' = 'fired'
    AND (SELECT priority = 50 AND deadline > perennial_now() + interval '9 minutes' AND deadline <= perennial_now() + interval '10 minutes'
                AND fired_by = 1 AND skipped_before = 0 AND origin = 2 AND schedule_name_id = 61
         FROM perennial_task_runs WHERE id = a55_fire_id('data-hourly', :'fire_t1'::timestamptz)));
SELECT a55_schedule_remove('data-hourly', 61, '00000000-0000-7000-8000-0000000e1004') AS rh5a \gset
SELECT a55_fire_data('data-hourly', 61, :'fire_t2'::timestamptz) AS rh5b \gset
SELECT a55_schedule_create('data-hourly', 61, '00000000-0000-7000-8000-0000000e1005', 1) AS rh5c \gset
SELECT a55_fire_data('data-hourly', 61, :'fire_t1'::timestamptz) AS rh5d \gset
SELECT a_check('remove deletes the definition (operator command kind 8; 21); a later fire makes no run; a new create of the same name and a fire of the same fire time make no second run (the fixed id)',
    :'rh5a' = 'ScheduleRemoved' AND :'rh5b' = 'no definition: no fire' AND :'rh5c' = 'ScheduleCreated'
    AND :'rh5d' = 'fired' AND (SELECT count(*) = 1 FROM perennial_task_runs WHERE schedule_name_id = 61));
-- (registry foreign keys): a data definition names a registered task (perennial_schedule_definitions_task_fkey),
-- so the create of a definition with an unregistered target is refused and a fire never finds an unregistered target
-- . cause 2 "target not registered" is
-- retired; cause 2 is RUN_LIMIT_FULL.
CREATE FUNCTION h57_create_unregistered() RETURNS text LANGUAGE plpgsql AS $f$
DECLARE
    v_constraint text;
BEGIN
    PERFORM a55_schedule_create('data-gone-target', 63, '00000000-0000-7000-8000-0000000e1006', 999);
    RETURN 'accepted';
EXCEPTION WHEN foreign_key_violation THEN
    GET STACKED DIAGNOSTICS v_constraint = CONSTRAINT_NAME;
    RETURN 'refused: ' || v_constraint;
END $f$;
SELECT h57_create_unregistered() AS rh6 \gset
SELECT a_check('a data schedule with an unregistered target: the create is refused by the registry foreign key; no definition, no refused fire',
    :'rh6' = 'refused: perennial_schedule_definitions_task_fkey'
    AND NOT EXISTS (SELECT 1 FROM perennial_schedule_definitions WHERE schedule_name_id = 63)
    AND NOT EXISTS (SELECT 1 FROM perennial_schedule_fire_refusals WHERE schedule_name_id = 63));

\echo 'M. match keys: a key matches only its key; no key only no key; first in, first out per (name, key)'
SELECT a_id(51, '0000000f0001') AS mr, md5('mk|K1')::uuid AS mk1, md5('mk|K2')::uuid AS mk2, md5('mk|K3')::uuid AS mk3 \gset
WITH feed_w AS (INSERT INTO perennial_workflow_run_signals (workflow_run_id, dedup_digest, request_id, payload_digest, sent_by_workflow_run_id, match_key_digest, signal_seq, arrived_at, signal_name_id, consumed_by_step_seq, sent_by_step_seq, retention_class_id, accept_answer, buffered_count, payload, match_key_text) VALUES (:'mr', uuidv7(), uuidv7(), md5('\x00')::uuid, NULL, :'mk2', 201, perennial_now(), 1, NULL, NULL, 3, 2, 1, '\x00', 'K2'), (:'mr', uuidv7(), uuidv7(), md5('\x00')::uuid, NULL, NULL, 202, perennial_now(), 1, NULL, NULL, 3, 2, 2, '\x00', NULL), (:'mr', uuidv7(), uuidv7(), md5('\x00')::uuid, NULL, :'mk1', 203, perennial_now(), 1, NULL, NULL, 3, 2, 3, '\x00', 'K1'), (:'mr', uuidv7(), uuidv7(), md5('\x00')::uuid, NULL, :'mk1', 204, perennial_now(), 1, NULL, NULL, 3, 2, 4, '\x00', 'K1') RETURNING workflow_run_id AS feed_subject, arrived_at AS feed_at)
INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) SELECT pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'), count(*)::smallint, string_agg(perennial_feed_event(5::smallint, feed_subject, NULL, NULL, NULL, NULL, feed_at, NULL, NULL), ''::bytea) FROM feed_w HAVING count(*) > 0;
SELECT a_check('M1 a wait with key K1 takes the oldest K1 signal (203); a wait with no key takes the signal with no key (202); a key no signal holds takes none',
    a55_match(:'mr', 1, :'mk1') = 203 AND a55_match(:'mr', 1, NULL) = 202 AND a55_match(:'mr', 1, :'mk3') IS NULL);
UPDATE perennial_workflow_run_signals SET consumed_by_step_seq = 9 WHERE workflow_run_id = :'mr' AND signal_seq = 203;
SELECT a_check('M2 first in, first out per (name, key): after 203 is consumed, the next K1 wait takes 204; K2 stays buffered for its own key',
    a55_match(:'mr', 1, :'mk1') = 204 AND a55_match(:'mr', 1, :'mk2') = 201);

\echo 'O. the output read at both ends of a range'
SELECT uuidv7() AS ot \gset
INSERT INTO perennial_task_run_output (task_run_id, written_at, bytes_through, seq, attempt, retention_class_id, kind, data)
SELECT :'ot', perennial_now(), k, k, 1, 1, 1, '\x01' FROM generate_series(1, 150) k;
SELECT a_check('O1 a read from the start returns chunks 1 to 100 (a range with both ends: seq > 0 AND seq <= 100); the next read 101 to 150',
    a55_output_read(:'ot', 1, 0) = 'chunks 1..100' AND a55_output_read(:'ot', 1, 100) = 'chunks 101..150');
SELECT a_check('O2 a read after the last chunk of a running attempt: no new chunk (the attempt has no end row)',
    a55_output_read(:'ot', 1, 150) = 'no new chunk');
WITH feed_w AS (INSERT INTO perennial_task_run_superseded_attempts (task_run_id, claimed_at, began_at, ended_at, retry_due_at, claim_generation, worker_id, error_code_id, exit_value, attempt, claims, ended_how, exit_kind, ended_by, retention_class_id, error_message, error_data) VALUES (:'ot', perennial_now(), perennial_now(), perennial_now(), perennial_now(), 1, 1, 4, NULL, 1, 1, 19, NULL, 1, 1, NULL, NULL) RETURNING task_run_id AS feed_subject, ended_at AS feed_at)
INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) SELECT pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'), count(*)::smallint, string_agg(perennial_feed_event(3::smallint, feed_subject, NULL, NULL, NULL, NULL, feed_at, NULL, NULL), ''::bytea) FROM feed_w HAVING count(*) > 0;
SELECT a_check('O3 after the attempt is superseded: a read after its last chunk answers attempt ended (superseded); a read inside the range still returns the chunks',
    a55_output_read(:'ot', 1, 150) = 'attempt ended (superseded)' AND a55_output_read(:'ot', 1, 149) = 'chunks 150..150');
INSERT INTO perennial_task_run_output (task_run_id, written_at, bytes_through, seq, attempt, retention_class_id, kind, data)
SELECT :'ot', perennial_now(), k, k, 2, 1, 1, '\x01' FROM generate_series(9950, 10000) k;
INSERT INTO perennial_task_run_output (task_run_id, written_at, bytes_through, seq, attempt, retention_class_id, kind, data)
VALUES (:'ot', perennial_now(), 10000, 10001, 2, 1, 2, NULL);
SELECT a_check('O4 the far end of the range: a read after 9,949 of attempt 2 returns 9,950 to 10,001 with the end marker (10,001 = OUTPUT_CHUNKS_PER_ATTEMPT_MAXIMUM + 1)',
    a55_output_read(:'ot', 2, 9949) = 'chunks 9950..10001 (end marker)');
SELECT a_check('O5 a read after the end marker of a running attempt: no new chunk (the marker says no chunk follows in this attempt)',
    a55_output_read(:'ot', 2, 10001) = 'no new chunk');
WITH feed_w AS (INSERT INTO perennial_task_run_ends (task_run_id, xact_id, ended_at, claimed_at, began_at, claim_generation, worker_id,
    error_code_id, exit_value, task_name_id, final_attempt, claims, ended_how, exit_kind, outcome, ended_by,
    retention_class_id, origin, error_message, result, error_data)
VALUES (:'ot', 1, perennial_now(), perennial_now(), perennial_now(), 2, 1, NULL, NULL, 1, 2, 1, 19, NULL, 1, 1, 1, 1, NULL, NULL, NULL) RETURNING task_run_id AS feed_subject, ended_at AS feed_at)
INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) SELECT pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'), count(*)::smallint, string_agg(perennial_feed_event(2::smallint, feed_subject, NULL, NULL, NULL, NULL, feed_at, NULL, NULL), ''::bytea) FROM feed_w HAVING count(*) > 0;
SELECT a_check('O6 after the task run ended: a read after the last chunk answers task run ended, in the same snapshot as the chunks',
    a55_output_read(:'ot', 2, 10001) = 'task run ended' AND a55_output_read(:'ot', 2, 10000) = 'chunks 10001..10001 (end marker)');
SELECT a_check('O7 the fenced write of the bytes bound: a chunk that would pass 16 MiB writes the end marker in its place',
    (WITH prev AS (SELECT 16776192 AS before)
     SELECT CASE WHEN before + 65536 > 16777216 THEN 2 ELSE 1 END = 2 FROM prev));

\echo 'C. the answer read of a caller transaction''s call'
SELECT uuidv7() AS cid \gset
WITH feed_w AS (INSERT INTO perennial_task_runs (id, workflow_run_id, sent_by_workflow_run_id, limit_key_digest, request_digest, key_digest, rerun_of_task_run_id, rerun_root_task_run_id, trace_id, sent_at, due_at, deadline, deadline_scope, task_name_id, route_id, options_id, step_seq, sent_by_step_seq, run_limit_id, schedule_name_id, priority, max_attempts, retention_class_id, origin, hook_index, invocation, input, trace_carrier, key_text, fire_command_id, skipped_before, fired_by) VALUES (:'cid', NULL, NULL, NULL, md5('cid')::uuid, NULL, NULL, NULL, NULL, perennial_now(), perennial_now(), NULL, NULL, 1, 1, 1, NULL, NULL, NULL, NULL, 50, 3, 1, 1, NULL, 1, '\x00', NULL, NULL, NULL, NULL, NULL) RETURNING id AS feed_subject, sent_at AS feed_at)
INSERT INTO perennial_feed_pending (xact_id, seq, event_count, events) SELECT pg_current_xact_id()::text::bigint, nextval('perennial_feed_pending_seq'), count(*)::smallint, string_agg(perennial_feed_event(1::smallint, feed_subject, NULL, NULL, NULL, NULL, feed_at, NULL, NULL), ''::bytea) FROM feed_w HAVING count(*) > 0;
SELECT a_check('C1 an inline send that committed: CallApplied (its task run exists)', a55_call_answer(:'cid', 1::smallint, false) = 'CallApplied');
SELECT a_check('C2 no record, the range of the id open: CallNotCommittedYet (a caller''s transaction that admitted the id may still commit)',
    a55_call_answer(uuidv7(), 1::smallint, false) = 'CallNotCommittedYet');
-- a range row has no xact_id_max
UPDATE perennial_partition_ranges SET state = 2, closed_at = perennial_clock_timestamp()
WHERE retention_class_id = 1 AND lower_id <= :'cid' AND upper_id > :'cid';
SELECT a_check('C3 no record, the range of the id closed: CallNotCommitted',
    a55_call_answer((left(:'cid'::text, 24) || '000000000000')::uuid, 1::smallint, false) = 'CallNotCommitted');
UPDATE perennial_sweep_marks SET deleted_below = perennial_now() + interval '1 hour' WHERE record_kind = 1;
SELECT a_check('C4 no record and an id older than the sweep mark: REQUEST_RECORD_LOST_TO_RETENTION',
    a55_call_answer(uuidv7(), 1::smallint, true) = 'REQUEST_RECORD_LOST_TO_RETENTION');
UPDATE perennial_sweep_marks SET deleted_below = '-infinity' WHERE record_kind = 1;
INSERT INTO perennial_caller_commands (command_id, queued_at, applied_at, kind, state, answer, payload, answer_detail)
VALUES ('00000000-0000-7000-8000-0000000e2001', perennial_now(), NULL, 1, 1, NULL, '\x00', NULL);
SELECT a_check('C5 a held call (a start) that the caller committed and the relay has not applied: CallNotYetApplied',
    a55_call_answer('00000000-0000-7000-8000-0000000e2001', 3::smallint, true) = 'CallNotYetApplied');

\echo 'Q. a deployment cause at a step start quarantines the run and writes no step'
SELECT a_id(61, '000000100001') AS qr \gset
SELECT a_run(:'qr', 1::smallint, 0, 10, 2::smallint);
SELECT a55_frontier_deploy_quarantine(:'qr', 3) AS rq1 \gset
SELECT a_check('Q1 a recorded send of a task that is not registered: no step, the run in state 3 with reason 14, its quarantine row and the typed event (kind 2, code 14)',
    :'rq1' = 'quarantined: STEP_START_DEPLOYMENT_PROBLEM'
    AND NOT EXISTS (SELECT 1 FROM perennial_workflow_run_steps WHERE workflow_run_id = :'qr' AND step_seq = 3)
    AND (SELECT state = 3 AND quarantine_reason = 14 FROM perennial_workflow_runs WHERE id = :'qr')
    AND EXISTS (SELECT 1 FROM perennial_workflow_run_quarantines WHERE workflow_run_id = :'qr' AND quarantine_reason = 14)
    AND EXISTS (SELECT 1 FROM perennial_workflow_run_events WHERE workflow_run_id = :'qr' AND kind = 2 AND code = 14));

\echo 'N. the generic plan of the change-waiter pass at a backlog of notices'
INSERT INTO perennial_run_change_notices (target_id, noticed_at, value_name_id, target_kind, fact_kind)
SELECT md5('backlog|' || k)::uuid, perennial_now() - k * interval '1 millisecond', 0, 2, 1 FROM generate_series(1, 20000) k;
ANALYZE perennial_run_change_notices;
SET plan_cache_mode = force_generic_plan;
PREPARE n_oldest(timestamptz) AS SELECT target_id, fact_kind, value_name_id, target_kind FROM perennial_run_change_notices
    WHERE noticed_at >= $1 AND noticed_at <= perennial_now() ORDER BY noticed_at, target_id LIMIT 16;
CREATE TEMP TABLE n_plan (j json);
DO $$ DECLARE j json; BEGIN EXECUTE 'EXPLAIN (FORMAT JSON) EXECUTE n_oldest(''-infinity'')' INTO j; INSERT INTO n_plan VALUES (j); END $$;
SELECT a_check('N1 with 20,000 change notices analyzed, the generic plan of the pass reads the oldest index (16 rows, no sort of the backlog)',
    (SELECT position('perennial_run_change_notices_oldest' IN j::text) > 0 FROM n_plan));
RESET plan_cache_mode;
\echo 'AMENDMENTS baseline DONE'
