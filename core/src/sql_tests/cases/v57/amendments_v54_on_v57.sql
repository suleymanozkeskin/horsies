-- copy of amendments_v54_on_v56.sql: the path statements are paths_v57_lib.sql and paths_v57_part.sql (
-- form: the attempt queue and the wake-up queue, no xact_id where removed it and a feed group row with every insert of a feed fact, the schedule state by schedule_name_id with its firing state, the hook target version, the codes); the cases whose answer changes are
-- marked ''; a case of a removed mechanism shows the removal. Run after, v57_setup.sql
-- and v57_compat.sql.
-- copy of amendments_v54_on_v55.sql: every insert names its columns, every time read is perennial_now
-- or perennial_clock_timestamp, the path statements are paths_v56_lib.sql and paths_v56_part.sql, and the
-- cases whose answer changes are marked ''. Run after and v56_setup.sql
-- .
-- copy: run on and v55_setup.sql with paths_v55_lib.sql; the cases of
-- section S read the fire facts of the runs, each marked ''.
-- The cases of the amendments on rows. Run after
-- and v54_setup.sql (run.sh item ddl). The statements are in paths_v54_lib.sql; each case prints "CHECK ok <label>" or
-- stops with "CHECK FAILED <label>". These cases show the paths that the CHECKs alone do not show. Sections: L a run
-- limit by key; C the recorded calls to other runs; H a hook that starts a
-- workflow; D a delayed start; W a workflow run rerun; S a schedule fire with a pause and a resume
-- ; V a drain request; P the progress save count; N a join node.
\set ON_ERROR_STOP on
\pset pager off
\ir paths_v57_lib.sql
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

\echo 'L. a run limit by key'
SELECT md5('key|A')::uuid AS ka, md5('key|B')::uuid AS kb, a_id(1, '0000000001a1') AS t1, a_id(2, '0000000001a2') AS t2,
       a_id(3, '0000000001a3') AS t3, a_id(4, '0000000001a4') AS t4 \gset
SELECT a_limited_send(:'t1', :'ka') AS res \gset
SELECT a_check('L1 a limited send takes a free place: the key row (1 place, 1 holder), the place names the task run, the entry waits in state 1 with the limit facts',
    :'res' = 'holds 1 from now'
    AND (SELECT places = 1 AND holders = 1 AND waiters = 0 AND idle_from IS NULL FROM perennial_run_limit_keys
         WHERE run_limit_id = 1 AND key_digest = :'ka')
    AND (SELECT holder_kind = 1 AND taken_from <= perennial_now() FROM perennial_run_limit_places WHERE holder_id = :'t1')
    AND (SELECT state = 1 AND parked_at IS NULL AND run_limit_id = 1 AND limit_key_digest = :'ka'
         FROM perennial_attempt_queue WHERE task_run_id = :'t1'));
SELECT a_limited_send(:'t2', :'ka') AS r2 \gset
SELECT a_limited_send(:'t3', :'ka') AS r3 \gset
SELECT a_check('L2 a second and a third send of the full key wait: entries in state 6 (parked_at set: out of the claim index) with their arrival numbers in order; the key counts 2 waiters',
    :'r2' LIKE 'waits %' AND :'r3' LIKE 'waits %'
    AND (SELECT bool_and(state = 6 AND parked_at IS NOT NULL AND claimed_at IS NULL AND limit_wait_seq IS NOT NULL)
         FROM bench_entries WHERE subject_id IN (:'t2', :'t3') AND kind = 1)
    AND (SELECT a.limit_wait_seq < b.limit_wait_seq FROM bench_entries a, bench_entries b
         WHERE a.subject_id = :'t2' AND a.kind = 1 AND b.subject_id = :'t3' AND b.kind = 1)
    AND (SELECT waiters = 2 AND holders = places FROM perennial_run_limit_keys WHERE run_limit_id = 1 AND key_digest = :'ka'));
SELECT a_check('L3 another key has its own places: a send of key B takes a place at once (fair share per key)',
    a_limited_send(:'t4', :'kb') = 'holds 1 from now');
SELECT a_limit_end(1, :'ka', :'t1') AS res \gset
SELECT a_check('L4 the end of the holder moves its place to the oldest waiter: the waiter row goes, its entry goes from state 6 to waiting, due now; the newer waiter stays',
    :'res' LIKE 'place 1 moved to waiter % (may run now)'
    AND (SELECT holder_id = :'t2' FROM perennial_run_limit_places WHERE run_limit_id = 1 AND key_digest = :'ka' AND place = 1)
    AND (SELECT state = 1 AND parked_at IS NULL AND limit_wait_seq IS NULL AND due_at <= perennial_now() FROM perennial_attempt_queue
         WHERE task_run_id = :'t2')
    AND NOT EXISTS (SELECT 1 FROM perennial_run_limit_waiters WHERE subject_id = :'t2')
    AND (SELECT waiters = 1 FROM perennial_run_limit_keys WHERE run_limit_id = 1 AND key_digest = :'ka'));
SELECT a_limit_cancel_waiter(1, :'ka', :'t3') AS res_l5 \gset
SELECT a_check('L5 a waiter leaves the line (a task run cancel of a waiting member): its waiter row and its entry go; the key counts 0 waiters',
    :'res_l5' = 'left the line'
    AND NOT EXISTS (SELECT 1 FROM bench_entries WHERE subject_id = :'t3')
    AND (SELECT waiters = 0 FROM perennial_run_limit_keys WHERE run_limit_id = 1 AND key_digest = :'ka'));
SELECT a_limit_end(1, :'ka', :'t2') AS res \gset
SELECT a_check('L6 the end of the last holder with no waiter and no reuse delay: the key row and its places are deleted',
    :'res' LIKE '%the key rows deleted'
    AND NOT EXISTS (SELECT 1 FROM perennial_run_limit_keys WHERE run_limit_id = 1 AND key_digest = :'ka')
    AND NOT EXISTS (SELECT 1 FROM perennial_run_limit_places WHERE run_limit_id = 1 AND key_digest = :'ka'));
SELECT md5('key|R')::uuid AS kr, a_id(5, '0000000001b1') AS u1, a_id(6, '0000000001b2') AS u2,
       a_id(7, '0000000001b3') AS u3 \gset
SELECT a_limit_arrive(2, :'kr', :'u1', 1::smallint, 1::smallint) AS a1 \gset
SELECT a_limit_arrive(2, :'kr', :'u2', 1::smallint, 1::smallint) AS a2 \gset
SELECT a_limit_end(2, :'kr', :'u1') AS e1 \gset
SELECT a_limit_arrive(2, :'kr', :'u3', 1::smallint, 1::smallint) AS a3 \gset
SELECT a_check('L7 a reuse delay (2 s, max_open 2): two members take places 1 and 2; the end of the first frees place 1 from its take plus 2 s; a third arrival takes it and may run only from then (a rate)',
    :'a1' = 'holds 1 from now' AND :'a2' = 'holds 2 from now' AND :'e1' = 'place 1 free from later'
    AND :'a3' = 'holds 1 from later'
    AND (SELECT taken_from > perennial_now() + interval '1 second' FROM perennial_run_limit_places WHERE holder_id = :'u3'));
SELECT a_limit_end(2, :'kr', :'u2') AS e2 \gset
SELECT a_limit_end(2, :'kr', :'u3') AS e3 \gset
SELECT a_check('with a reuse delay, a key with no holder and no waiter stays idle until its last reuse time (the idle sweep deletes it later)',
    (SELECT holders = 0 AND waiters = 0 AND idle_from > perennial_now() FROM perennial_run_limit_keys WHERE run_limit_id = 2 AND key_digest = :'kr'));
-- a waiting workflow run: its wake-up entry in state 6 holds its next timer
SELECT md5('key|W')::uuid AS kw, a_id(8, '0000000001c1') AS w1, a_id(9, '0000000001c2') AS w2 \gset
SELECT a_run(:'w1', 1::smallint, 0, NULL, 1::smallint, 2::smallint, perennial_now() + interval '1 day');
SELECT a_run(:'w2', 1::smallint, 0, NULL, 1::smallint, 2::smallint, perennial_now() + interval '1 day');
SELECT a_limit_arrive(1, :'kw', :'w1', 2::smallint, 3::smallint) AS b1 \gset
SELECT a_limit_arrive(1, :'kw', :'w2', 2::smallint, 3::smallint) AS b2 \gset
INSERT INTO perennial_wake_up_queue (workflow_run_id, limit_key_digest, due_at, claimed_at, parked_at, claim_generation,
    deadline, limit_wait_seq, route_id, worker_id, run_limit_id, priority, state, retention_class_id, queue_stripe,
    cluster_stripe)
SELECT :'w2', :'kw', perennial_now(), NULL, perennial_now(), NULL, perennial_now() + interval '1 day', w.arrival_seq, 4, NULL,
       1, 50, 6, 3, NULL, NULL
FROM perennial_run_limit_waiters w WHERE w.subject_id = :'w2';
SELECT a_request_end(:'w2', '00000000-0000-7000-8000-0000000c1001', interval '10 minutes') AS res \gset
SELECT a_check('L9 an end request to a waiting workflow run: the entry stays in state 6 (no wake-up runs), and its timer becomes the least of the run deadline and the end window end',
    :'b1' = 'holds 1 from now' AND :'b2' LIKE 'waits %' AND :'res' = 'EndRequestRecorded'
    AND (SELECT state = 6 AND deadline < perennial_now() + interval '11 minutes' FROM perennial_wake_up_queue
         WHERE workflow_run_id = :'w2'));
SELECT a_limit_end(1, :'kw', :'w1') AS res \gset
SELECT a_check('L10 the end of the holding workflow run moves the place to the waiting run: its wake-up entry goes to waiting and clears its timer (the wake-up then reads the run''s timers)',
    :'res' LIKE 'place 1 moved to waiter %'
    AND (SELECT state = 1 AND deadline IS NULL AND parked_at IS NULL FROM perennial_wake_up_queue WHERE workflow_run_id = :'w2'));

\echo 'C. the recorded calls to other runs'
SELECT a_id(10, '0000000002a1') AS c1, a_id(11, '0000000002a2') AS c2, a_id(12, '0000000002a3') AS c3,
       a_id(13, '0000000002a4') AS c4 \gset
SELECT a_run(:'c1', 1::smallint, 0, 5, 2::smallint);
SELECT a_record_send(:'c1', 1, :'c2');
SELECT a_check('C1 ctx.send: the frontier writes a send step (kind 18) ended, naming its task run, with its value; the task run has origin 7, names its sender run and step, has no owner and its own class; its entry has origin 7',
    (SELECT kind = 18 AND state = 4 AND task_run_id = :'c2' AND ended_rank = 1 FROM perennial_workflow_run_steps
     WHERE workflow_run_id = :'c1' AND step_seq = 1)
    AND EXISTS (SELECT 1 FROM perennial_workflow_run_steps WHERE workflow_run_id = :'c1' AND step_seq = 1 AND envelope IS NOT NULL)
    AND (SELECT origin = 7 AND workflow_run_id IS NULL AND sent_by_workflow_run_id = :'c1' AND sent_by_step_seq = 1
                AND retention_class_id = 1 FROM perennial_task_runs WHERE id = :'c2')
    AND (SELECT origin = 7 AND workflow_run_id IS NULL FROM perennial_attempt_queue WHERE task_run_id = :'c2')
    AND (SELECT next_ended_rank = 2 AND open_steps = 0 FROM perennial_workflow_runs WHERE id = :'c1' AND retention_class_id = 3));
SELECT a_root_start(:'c3', 5::smallint, :'c1', 2, interval '0', interval '1 hour');
SELECT a_reach_step(:'c1', 2, 19::smallint, 4::smallint, NULL, :'c3');
SELECT a_check('C2 ctx.start: a start step (kind 19) ended, naming the started run; the run is a root of its own tree (origin 5, depth 0) that names its starter run and step; its first wake-up entry',
    (SELECT kind = 19 AND state = 4 AND target_workflow_run_id = :'c3' FROM perennial_workflow_run_steps
     WHERE workflow_run_id = :'c1' AND step_seq = 2)
    AND (SELECT origin = 5 AND depth = 0 AND root_workflow_run_id = id AND started_by_workflow_run_id = :'c1'
                AND started_by_step_seq = 2 FROM perennial_workflow_runs WHERE id = :'c3' AND retention_class_id = 3)
    AND EXISTS (SELECT 1 FROM perennial_wake_up_queue WHERE workflow_run_id = :'c3'));
SELECT a_reach_step(:'c1', 3, 19::smallint, 5::smallint, NULL, NULL, 21);
SELECT a_check('C3 a start that the target refuses (its version is not registered): the step is written failed with no run and its error (WORKFLOW_VERSION_NOT_REGISTERED); a replay reads the same refusal',
    (SELECT kind = 19 AND state = 5 AND target_workflow_run_id IS NULL FROM perennial_workflow_run_steps
     WHERE workflow_run_id = :'c1' AND step_seq = 3)
    AND (SELECT o.envelope IS NOT NULL AND c.code = 'WORKFLOW_VERSION_NOT_REGISTERED'
         FROM perennial_workflow_run_steps o JOIN perennial_error_codes c ON c.error_code_id = o.outcome_error_code_id
         WHERE o.workflow_run_id = :'c1' AND o.step_seq = 3));
SELECT a_record_signal(:'c1', 4, :'c3', 1) AS res \gset
SELECT a_check('C4 ctx.signal: a signal step (kind 16; kind 20) ended, naming its target; the signal row and the target''s inbox item',
    :'res' = 'SignalBuffered'
    AND (SELECT kind = 16 AND state = 4 AND target_workflow_run_id = :'c3' FROM perennial_workflow_run_steps
         WHERE workflow_run_id = :'c1' AND step_seq = 4)
    AND (SELECT count(*) = 1 FROM perennial_workflow_run_inbox WHERE workflow_run_id = :'c3' AND kind = 2));
SELECT a_run(:'c4', 1::smallint, 0, NULL, 1::smallint);
UPDATE perennial_workflow_runs SET state = 8, ended_at = perennial_now(), ended_xact_id = 1 WHERE id = :'c4' AND retention_class_id = 3;
SELECT a_record_signal(:'c1', 5, :'c4', 1) AS res \gset
SELECT a_check('C5 ctx.signal to an ended run: the recorded refusal (the step failed, the target named, no signal row)',
    :'res' = 'recorded refusal: TargetGone'
    AND (SELECT kind = 16 AND state = 5 AND target_workflow_run_id = :'c4' FROM perennial_workflow_run_steps
         WHERE workflow_run_id = :'c1' AND step_seq = 5)
    AND NOT EXISTS (SELECT 1 FROM perennial_workflow_run_signals WHERE workflow_run_id = :'c4'));

\echo 'H. a hook that starts a workflow'
SELECT a_id(14, '0000000003a1') AS h1 \gset
SELECT a_run(:'h1', 1::smallint, 2, 5, 2::smallint);
SELECT a_step(:'h1', 1, 1::smallint, 3::smallint, ARRAY[4]);
SELECT a_slice_record_ends(:'h1', 5, ARRAY[1], ARRAY[1]) AS res_h1 \gset
SELECT a_check('a step whose hook target is a workflow ends: one hook workflow run in the subject''s tree: origin 6, depth 1, the subject''s root, no parent, the step and the hook index, the newest version of the workflow; its wake-up entry due now',
    :'res_h1' = 'steps ended 1, hook task runs 0, hook workflow runs 1, not started 0'
    AND (SELECT origin = 6 AND depth = 1 AND root_workflow_run_id = :'h1' AND parent_workflow_run_id IS NULL
                AND hook_of_workflow_run_id = :'h1' AND hook_of_step_seq = 1 AND hook_index = 1 AND workflow_version_id = 2
                AND left(id::text, 13) = left(:'h1'::text, 13)
         FROM perennial_workflow_runs WHERE hook_of_workflow_run_id = :'h1' AND retention_class_id = 3)
    AND (SELECT count(*) = 1 FROM perennial_wake_up_queue e JOIN perennial_workflow_runs w ON w.id = e.workflow_run_id
         WHERE w.hook_of_workflow_run_id = :'h1'));
SELECT a_check('a second copy of the same end writes no second hook workflow run (its fixed id, ON CONFLICT DO NOTHING)',
    a_hook_runs(:'h1', 1, ARRAY[4]) = ARRAY[0, 0, 0]
    AND (SELECT count(*) = 1 FROM perennial_workflow_runs WHERE hook_of_workflow_run_id = :'h1'));
SELECT a_check('the close probe sees the open hook workflow run in the range of the tree: the range stays open while it lives',
    a_close_probe(:'h1') LIKE '%open runs true');
UPDATE perennial_workflow_versions SET hook_target_ids = ARRAY[4] WHERE workflow_version_id = 2;
SELECT a_id(15, '0000000003a2') AS h2 \gset
SELECT a_run(:'h2', 1::smallint, 0, 8, 2::smallint);
SELECT a_e1(:'h2', 8) AS res \gset
SELECT a_check('E1 with a workflow run hook: the end and one hook workflow run (origin 6, no step) in one transaction',
    :'res' = 'E1: run rows changed 1, run hook task runs 0, run hook workflow runs 1'
    AND (SELECT hook_of_step_seq IS NULL AND depth = 1 FROM perennial_workflow_runs WHERE hook_of_workflow_run_id = :'h2'));
UPDATE perennial_workflow_versions SET hook_target_ids = NULL WHERE workflow_version_id = 2;
SELECT a_id(16, '0000000003a3') AS h3 \gset
SELECT a_run(:'h3', 1::smallint, 1, 5, 2::smallint);
UPDATE perennial_workflow_runs SET origin = 6, depth = 32, root_workflow_run_id = :'h1', hook_of_workflow_run_id = :'h1',
    hook_index = 1 WHERE id = :'h3' AND retention_class_id = 3;
SELECT a_step(:'h3', 1, 1::smallint, 3::smallint, ARRAY[4]);
SELECT a_slice_record_ends(:'h3', 5, ARRAY[1], ARRAY[1]) AS res_h5 \gset
SELECT a_check('a subject at depth 32: its workflow hook is not started (the depth bound ends every hook chain); the end commits and event kind 10 records it with code 1, the depth limit',
    :'res_h5' = 'steps ended 1, hook task runs 0, hook workflow runs 0, not started 1'
    AND (SELECT count(*) = 1 FROM perennial_workflow_run_events WHERE workflow_run_id = :'h3' AND kind = 10 AND code = 1 AND step_seq = 1));

\echo 'D. a delayed start'
SELECT a_id(17, '0000000004a1') AS d1 \gset
SELECT a_root_start(:'d1', 1::smallint, NULL, NULL, interval '1 day', interval '1 hour');
SELECT a_check('a delayed start: the run exists at once (active), due_at one day later; the deadline counts from due_at; its first wake-up entry is due at due_at, so no claim takes it now',
    (SELECT state = 1 AND due_at > perennial_now() + interval '23 hours' AND deadline = due_at + interval '1 hour'
     FROM perennial_workflow_runs WHERE id = :'d1' AND retention_class_id = 3)
    AND (SELECT due_at > perennial_now() + interval '23 hours' FROM perennial_wake_up_queue WHERE workflow_run_id = :'d1'));
DO $$
BEGIN
    BEGIN
        UPDATE perennial_workflow_runs SET deadline = due_at - interval '1 minute'
        WHERE retention_class_id = 3 AND due_at > perennial_now() + interval '23 hours';
        RAISE EXCEPTION 'CHECK FAILED DUE2: a deadline before the due time was accepted';
    EXCEPTION WHEN check_violation THEN
        RAISE NOTICE 'CHECK ok DUE2 the CHECK due_shape refuses a deadline at or before the due time';
    END;
END $$;

\echo 'W. a workflow run rerun'
SELECT a_id(18, '0000000005a1') AS s1, a_id(19, '0000000005a2') AS n1, a_id(20, '0000000005a3') AS n2,
       a_id(21, '0000000005a4') AS s2 \gset
SELECT a_run(:'s1', 1::smallint, 0, NULL, 1::smallint);
UPDATE perennial_workflow_runs SET state = 8, ended_at = perennial_now(), ended_xact_id = 1, input = '\x0abc' WHERE id = :'s1' AND retention_class_id = 3;
SELECT a_rerun_run(:'s1', :'n1', '00000000-0000-7000-8000-0000000c2001') AS res \gset
SELECT a_check('the rerun of a failed run: a root of its own tree, origin 4, the source''s version and stored input, the source as its chain root; its wake-up entry; the command row (kind 12, answer 3, the new run in the detail)',
    :'res' = 'WorkflowRunRerunSent'
    AND (SELECT origin = 4 AND root_workflow_run_id = id AND rerun_of_workflow_run_id = :'s1'
                AND rerun_root_workflow_run_id = :'s1' AND workflow_version_id = 2 AND input = '\x0abc'
         FROM perennial_workflow_runs WHERE id = :'n1' AND retention_class_id = 3)
    AND EXISTS (SELECT 1 FROM perennial_wake_up_queue WHERE workflow_run_id = :'n1')
    AND (SELECT kind = 12 AND answer = 3 AND subject_id = :'s1' FROM perennial_operator_commands
         WHERE command_id = '00000000-0000-7000-8000-0000000c2001'));
UPDATE perennial_workflow_runs SET state = 9, ended_at = perennial_now(), ended_xact_id = 2, ending_started_at = perennial_now(),
    ending_task_policy = 2, ending_cause = 10 WHERE id = :'n1' AND retention_class_id = 3;
SELECT a_rerun_run(:'n1', :'n2', '00000000-0000-7000-8000-0000000c2002') AS res_w2 \gset
SELECT a_check('the rerun of a rerun keeps the chain root of the first run (the step operation keys continue from it)',
    :'res_w2' = 'WorkflowRunRerunSent'
    AND (SELECT rerun_of_workflow_run_id = :'n1' AND rerun_root_workflow_run_id = :'s1' FROM perennial_workflow_runs
         WHERE id = :'n2' AND retention_class_id = 3));
SELECT a_run(:'s2', 1::smallint, 0, NULL, 1::smallint);
SELECT a_check('a source that has not ended is refused (RERUN_SOURCE_NOT_ENDED); the refusal writes nothing',
    a_rerun_run(:'s2', uuidv7(), '00000000-0000-7000-8000-0000000c2004') = 'refused: RERUN_SOURCE_NOT_ENDED'
    AND NOT EXISTS (SELECT 1 FROM perennial_operator_commands WHERE command_id = '00000000-0000-7000-8000-0000000c2004'));
UPDATE perennial_workflow_runs SET state = 7, ended_at = perennial_now(), ended_xact_id = 3 WHERE id = :'s2' AND retention_class_id = 3;
SELECT a_check('W3b a completed source is refused (RERUN_SOURCE_COMPLETED), and no command row is written',
    a_rerun_run(:'s2', uuidv7(), '00000000-0000-7000-8000-0000000c2003') = 'refused: RERUN_SOURCE_COMPLETED'
    AND NOT EXISTS (SELECT 1 FROM perennial_operator_commands WHERE command_id = '00000000-0000-7000-8000-0000000c2003'));

\echo 'S. a schedule fire with a pause and a resume'
INSERT INTO perennial_schedule_names (schedule_name_id, name) VALUES (41, 'every-minute'), (42, 'every-minute-v53-form');
INSERT INTO perennial_schedule_state (schedule_name_id, next_fire_at, last_fire_at, resumed_at, last_fire_subject_id, fire_count, skipped_since_fire, config_hash, updated_at, firing_state, paused_at, pause_command_id, fire_deferred) VALUES ((SELECT n.schedule_name_id FROM perennial_schedule_names n WHERE n.name = 'every-minute'), perennial_now() - interval '150 seconds', NULL, NULL, NULL, 0, 0, decode(repeat('00', 32), 'hex'), perennial_now(), 1, NULL, NULL, false), ((SELECT n.schedule_name_id FROM perennial_schedule_names n WHERE n.name = 'every-minute-v53-form'), perennial_now() - interval '150 seconds', NULL, NULL, NULL, 0, 0, decode(repeat('00', 32), 'hex'),
        perennial_now(), 1, NULL, NULL, false);
SELECT a_fire('every-minute', 41, interval '1 minute') AS res \gset
SELECT a_check('S1 a fire of three due fire times: three runs (origin 2, the schedule name id), each the record of its fire (fired by the scheduler, nothing skipped); next_fire_at passes now',
    :'res' = 'fired 3, skipped 0'
    AND (SELECT count(*) = 3 AND bool_and(fired_by = 1 AND skipped_before = 0 AND fire_command_id IS NULL)
         FROM perennial_task_runs WHERE schedule_name_id = 41 AND origin = 2)
    AND (SELECT next_fire_at > perennial_now() FROM perennial_schedule_state WHERE schedule_name_id = (SELECT n.schedule_name_id FROM perennial_schedule_names n WHERE n.name = 'every-minute')));
SELECT a_schedule_command('every-minute', 41, true, '00000000-0000-7000-8000-0000000c3001') AS res_s2 \gset
SELECT a_check('S2 the pause: the pause row and the command row (kind 14, the schedule name id as its subject)',
    :'res_s2' = 'SchedulePauseApplied'
    AND (SELECT kind = 14 AND subject_number = 41 AND subject_id IS NULL FROM perennial_operator_commands
         WHERE command_id = '00000000-0000-7000-8000-0000000c3001'));
UPDATE perennial_schedule_state SET next_fire_at = perennial_now() - interval '90 seconds' WHERE schedule_name_id = (SELECT n.schedule_name_id FROM perennial_schedule_names n WHERE n.name = 'every-minute');
SELECT a_fire('every-minute', 41, interval '1 minute') AS res \gset
SELECT a_check('S3 a fire while paused writes no run: it counts the two passed fire times as skipped (skipped_since_fire) and moves next_fire_at past now',
    :'res' = 'fired 0, skipped 2'
    AND (SELECT skipped_since_fire = 2 AND next_fire_at > perennial_now() FROM perennial_schedule_state WHERE schedule_name_id = (SELECT n.schedule_name_id FROM perennial_schedule_names n WHERE n.name = 'every-minute'))
    AND (SELECT count(*) = 3 FROM perennial_task_runs WHERE schedule_name_id = 41 AND origin = 2));
-- two fire times pass during the pause with no fire (the scheduler is down): next_fire_at stays in the pause
UPDATE perennial_schedule_state SET next_fire_at = perennial_now() - interval '90 seconds' WHERE schedule_name_id = (SELECT n.schedule_name_id FROM perennial_schedule_names n WHERE n.name = 'every-minute');
SELECT a_schedule_command('every-minute', 41, false, '00000000-0000-7000-8000-0000000c3002') AS res_s4 \gset
SELECT a_check('S4 the resume writes resumed_at and its command row (kind 15)',
    :'res_s4' = 'ScheduleResumeApplied'
    AND (SELECT resumed_at IS NOT NULL FROM perennial_schedule_state WHERE schedule_name_id = (SELECT n.schedule_name_id FROM perennial_schedule_names n WHERE n.name = 'every-minute')));
SELECT a_fire('every-minute', 41, interval '1 minute') AS res \gset
SELECT a_check('S5 after the resume, the fire times of the pause (before resumed_at) never fire: skipped and counted, no backlog',
    :'res' = 'fired 0, skipped 2'
    AND (SELECT skipped_since_fire = 4 FROM perennial_schedule_state WHERE schedule_name_id = (SELECT n.schedule_name_id FROM perennial_schedule_names n WHERE n.name = 'every-minute')));
SELECT pg_sleep(0.2);
UPDATE perennial_schedule_state SET next_fire_at = resumed_at + interval '0.1 second' WHERE schedule_name_id = (SELECT n.schedule_name_id FROM perennial_schedule_names n WHERE n.name = 'every-minute');
SELECT a_fire('every-minute', 41, interval '1 minute') AS res \gset
SELECT a_check('S6 the first fire time after the resume fires; its run carries the skipped count (4) and the count starts again',
    :'res' = 'fired 1, skipped 0'
    AND (SELECT count(*) = 1 FROM perennial_task_runs WHERE schedule_name_id = 41 AND origin = 2 AND skipped_before = 4)
    AND (SELECT skipped_since_fire = 0 FROM perennial_schedule_state WHERE schedule_name_id = (SELECT n.schedule_name_id FROM perennial_schedule_names n WHERE n.name = 'every-minute')));
-- the form of the design: a resume after a pause with no fire leaves next_fire_at at a
-- paused fire time, and the fire fires it
SELECT a_fire('every-minute-v53-form', 42, interval '1 minute');
SELECT a_schedule_command('every-minute-v53-form', 42, true, '00000000-0000-7000-8000-0000000c3003');
UPDATE perennial_schedule_state SET next_fire_at = perennial_now() - interval '90 seconds' WHERE schedule_name_id = (SELECT n.schedule_name_id FROM perennial_schedule_names n WHERE n.name = 'every-minute-v53-form');
SELECT a_schedule_command('every-minute-v53-form', 42, false, '00000000-0000-7000-8000-0000000c3004');
UPDATE perennial_schedule_state SET resumed_at = NULL WHERE schedule_name_id = (SELECT n.schedule_name_id FROM perennial_schedule_names n WHERE n.name = 'every-minute-v53-form');
SELECT a_fire('every-minute-v53-form', 42, interval '1 minute') AS res \gset
SELECT a_check('S7 without resumed_at (the design''s form): the two fire times of the pause fire after the resume (the broken rule "a paused fire time never fires later")',
    :'res' = 'fired 2, skipped 0');

\echo 'V. a drain request'
SELECT a_drain(7, '00000000-0000-7000-8000-0000000c4001') AS res_v1 \gset
SELECT a_check('V1 the drain request of a live worker: a compare-and-swap on the worker row and the command row (kind 13, the worker id as its subject)',
    :'res_v1' = 'WorkerStopRequested'
    AND (SELECT drain_requested_at IS NOT NULL AND drain_command_id = '00000000-0000-7000-8000-0000000c4001'
         FROM perennial_workers WHERE worker_id = 7)
    AND (SELECT kind = 13 AND subject_number = 7 AND subject_id IS NULL AND answer = 1 FROM perennial_operator_commands
         WHERE command_id = '00000000-0000-7000-8000-0000000c4001'));
SELECT a_check('V2 a second request (another command id): AlreadyInTargetState; no second command row',
    a_drain(7, '00000000-0000-7000-8000-0000000c4002') = 'AlreadyInTargetState'
    AND NOT EXISTS (SELECT 1 FROM perennial_operator_commands WHERE command_id = '00000000-0000-7000-8000-0000000c4002'));
UPDATE perennial_workers SET dead_at = greatest(perennial_now(), alive_at) WHERE worker_id = 8;
SELECT a_check('V3 a request to a dead worker is refused (WorkerDeclaredDead)',
    a_drain(8, '00000000-0000-7000-8000-0000000c4003') = 'refused: WorkerDeclaredDead');

\echo 'P. the publish count of a task run published value'
-- the publish is fenced by the attempt entry (FOR NO KEY UPDATE by the claim generation, begun or stop requested);
-- the value row counts the publishes (the reader's token). The progress row of is gone.
SELECT uuidv7() AS p5 \gset
INSERT INTO perennial_attempt_queue (task_run_id, workflow_run_id, limit_key_digest, due_at, arrives_at, lease_until,
    claimed_at, parked_at, claim_generation, limit_wait_seq, begun_at, stop_requested_at, deadline, route_id, worker_id,
    task_name_id, run_limit_id, priority, state, attempt, claims, origin, suspect_count, stop_cause, retention_class_id,
    queue_stripe, cluster_stripe)
VALUES (:'p5', NULL, NULL, perennial_now(), NULL, perennial_now() + interval '1 minute', perennial_now(), NULL, 11, NULL,
        perennial_now(), NULL, NULL, 1, 7, 1, NULL, 50, 3, 1, 1, 1, 0, NULL, 1, NULL, NULL);
CREATE FUNCTION p57_publish(p_id uuid, p_gen bigint, p_value bytea) RETURNS bigint LANGUAGE sql AS $f$
WITH f AS (SELECT task_run_id, attempt FROM perennial_attempt_queue
           WHERE task_run_id = p_id AND claim_generation = p_gen AND state IN (3, 5) FOR NO KEY UPDATE),
w AS (INSERT INTO perennial_task_run_published_values (task_run_id, published_at, claim_generation, value_name_id,
          publish_count, attempt, retention_class_id, value)
      SELECT f.task_run_id, perennial_now(), p_gen, 1, 1, f.attempt, 1, p_value FROM f
      ON CONFLICT (task_run_id, value_name_id, retention_class_id) DO UPDATE
      SET value = EXCLUDED.value, published_at = EXCLUDED.published_at, claim_generation = EXCLUDED.claim_generation,
          attempt = EXCLUDED.attempt, publish_count = perennial_task_run_published_values.publish_count + 1
      RETURNING 1)
SELECT count(*) FROM w
$f$;
SELECT p57_publish(:'p5', 11, '\x01') + p57_publish(:'p5', 11, '\x02') AS p_fresh, p57_publish(:'p5', 10, '\x03') AS p_stale \gset
SELECT a_check('a fenced publish adds 1 to the publish count in the same statement; a stale attempt''s publish (an older claim generation finds no entry) changes nothing, so a waiter never sees an older value after a newer one',
    :p_fresh = 2 AND :p_stale = 0
    AND (SELECT publish_count = 2 AND value = '\x02' FROM perennial_task_run_published_values
         WHERE task_run_id = :'p5' AND value_name_id = 1));

\echo 'N. a join node'
SELECT a_id(22, '0000000006a1') AS g1, a_id(23, '0000000006a2') AS g2 \gset
SELECT a_run(:'g1', 1::smallint, 3, 5, 2::smallint, 1::smallint);
SELECT a_graph_node(:'g1', 1, 1::smallint, 3::smallint, 0::smallint);
SELECT a_graph_node(:'g1', 2, 1::smallint, 3::smallint, 0::smallint);
SELECT a_graph_node(:'g1', 3, 17::smallint, 1::smallint, 2::smallint);
SELECT a_join_dependency_end(:'g1', 1, 3, true) AS j1 \gset
SELECT a_check('N1 a join node over two nodes: after the first ends it stays pending, and the run still counts it as open (the graph end rule waits for it)',
    :'j1' = 'join pending'
    AND (SELECT open_steps = 2 FROM perennial_workflow_runs WHERE id = :'g1' AND retention_class_id = 3));
SELECT a_join_dependency_end(:'g1', 2, 3, true) AS j2 \gset
SELECT a_check('N2 the second node ends: the join resolves in the same slice, succeeded (state 4) with its rank and no task run, no value; open_steps reaches 0 only now',
    :'j2' = 'join succeeded'
    AND (SELECT state = 4 AND ended_rank IS NOT NULL AND task_run_id IS NULL FROM perennial_workflow_run_steps
         WHERE workflow_run_id = :'g1' AND step_seq = 3)
    AND NOT EXISTS (SELECT 1 FROM perennial_workflow_run_steps WHERE workflow_run_id = :'g1' AND step_seq = 3 AND envelope IS NOT NULL)
    AND (SELECT open_steps = 0 FROM perennial_workflow_runs WHERE id = :'g1' AND retention_class_id = 3));
SELECT a_run(:'g2', 1::smallint, 2, 5, 2::smallint, 1::smallint);
SELECT a_graph_node(:'g2', 1, 1::smallint, 3::smallint, 0::smallint);
SELECT a_graph_node(:'g2', 2, 17::smallint, 1::smallint, 2::smallint);
SELECT a_join_dependency_end(:'g2', 1, 2, false) AS res_n3 \gset
SELECT a_check('N3 a plain dependency of a join fails: the join can no longer be met and is skipped (state 6) in the same slice',
    :'res_n3' = 'join skipped'
    AND (SELECT state = 6 AND ended_rank IS NOT NULL FROM perennial_workflow_run_steps WHERE workflow_run_id = :'g2' AND step_seq = 2));
\echo 'AMENDMENTS baseline DONE'
