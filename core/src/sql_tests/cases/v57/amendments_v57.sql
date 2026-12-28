-- The cases of the mechanisms of of run on
-- and v57_setup.sql. The statements are in paths_v57_new.sql; each case
-- prints "CHECK ok <label>" or stops the file. Sections: L the run limit's WAIT and REFUSE; K one key
-- window; E the end request and graphs; C the signal consumed event and the buffer count;
-- P the published values of a task run; W the end window of a paused queue; S a removed schedule;
-- H the hook target version; R perennial_limit_wait_cycle; Q the schedule pause as a firing state, the
-- sweep marks, the typed worker snapshot and the registry foreign keys. The races are the two-session
-- demonstrations to.
\set ON_ERROR_STOP on
\set VERBOSITY terse
\ir paths_v57_new.sql
SELECT z57_registry();

CREATE FUNCTION z57_check(p_label text, p_ok boolean) RETURNS text LANGUAGE plpgsql AS $$
BEGIN
    IF p_ok IS NOT TRUE THEN
        RAISE EXCEPTION 'CHECK FAILED %', p_label;
    END IF;
    RETURN 'CHECK ok ' || p_label;
END $$;

-- One statement in a subtransaction: ACCEPT, or REFUSE with the constraint that refused it.
CREATE FUNCTION z57_try(p_sql text) RETURNS text LANGUAGE plpgsql AS $$
DECLARE v text;
BEGIN
    BEGIN
        EXECUTE p_sql;
    EXCEPTION WHEN check_violation OR foreign_key_violation OR unique_violation OR not_null_violation THEN
        GET STACKED DIAGNOSTICS v = CONSTRAINT_NAME;
        RETURN 'REFUSE ' || coalesce(v, '');
    END;
    RETURN 'ACCEPT';
END $$;

CREATE TABLE z57_ids (name text PRIMARY KEY, id uuid NOT NULL);
INSERT INTO z57_ids SELECT n, uuidv7() FROM unnest(ARRAY['a1', 'a2', 'a3', 'a4', 'a5', 'a6', 'a7', 'a8', 'a9', 'a10',
    'b1', 'b2', 'k1', 'k2', 'k3', 'k4', 'k5', 'k6', 'r1', 'r2', 'r3', 'g1', 'd1', 'd2', 'd3', 't1', 't2', 'w1', 'w2', 'w3',
    'c1', 'c2', 'c3', 'h1', 'h2', 'm1', 'm2', 'm3', 'm4', 'm5']) n;
CREATE FUNCTION z57_id(p text) RETURNS uuid LANGUAGE sql STABLE AS $$ SELECT id FROM z57_ids WHERE name = p $$;

------------------------------------------------------------------------------------------------------------------------
-- L: the run limit declares WAIT or REFUSE
------------------------------------------------------------------------------------------------------------------------
SELECT z57_check('L1a REFUSE: the first arrival takes the one place',
    z57_limited_send(z57_id('a1'), 4, md5('key A')::uuid) = 'holds 1');
SELECT z57_check('L1b REFUSE: the second arrival at the full key refuses RUN_LIMIT_FULL',
    z57_limited_send(z57_id('a2'), 4, md5('key A')::uuid) = 'refused: RUN_LIMIT_FULL');
SELECT z57_check('L1c REFUSE: the refusal wrote nothing: no task run, no entry, no waiter, one holder',
    NOT EXISTS (SELECT 1 FROM perennial_task_runs WHERE id = z57_id('a2'))
    AND NOT EXISTS (SELECT 1 FROM perennial_attempt_queue WHERE task_run_id = z57_id('a2'))
    AND NOT EXISTS (SELECT 1 FROM perennial_run_limit_waiters WHERE run_limit_id = 1)
    AND (SELECT holders || '/' || waiters FROM perennial_run_limit_keys WHERE run_limit_id = 1
         AND key_digest = md5('key A')::uuid) = '1/0');
SELECT z57_check('L2a WAIT: the first arrival takes the one place',
    z57_limited_send(z57_id('a3'), 5, md5('key A')::uuid) = 'holds 1');
SELECT z57_check('L2b WAIT: the second arrival at the full key waits in the line',
    z57_limited_send(z57_id('a4'), 5, md5('key A')::uuid) LIKE 'waits %');
SELECT z57_check('L2c the waiting run has its entry in state 6 and its waiter row',
    (SELECT state FROM perennial_attempt_queue WHERE task_run_id = z57_id('a4')) = 6
    AND EXISTS (SELECT 1 FROM perennial_run_limit_waiters WHERE subject_id = z57_id('a4')));
SELECT z57_check('L3a a batch with one item at a full REFUSE key refuses the whole batch',
    z57_limited_send_batch(ARRAY[z57_id('a5'), z57_id('a6')], 4, ARRAY[md5('key B')::uuid, md5('key A')::uuid])
    LIKE 'batch refused at item 2: refused: RUN_LIMIT_FULL (nothing written)');
SELECT z57_check('L3b the refused batch wrote nothing: no task run of either item, no key row of the free key',
    NOT EXISTS (SELECT 1 FROM perennial_task_runs WHERE id IN (z57_id('a5'), z57_id('a6')))
    AND NOT EXISTS (SELECT 1 FROM perennial_run_limit_keys WHERE run_limit_id = 1 AND key_digest = md5('key B')::uuid));
SELECT z57_check('L4a a delayed creation of a run of a REFUSE limit arrives when due (state 7), as for WAIT',
    z57_limited_send(z57_id('a7'), 4, md5('key A')::uuid, interval '1 hour') = 'arrives when due');
SELECT z57_check('L4a2 the delayed REFUSE run holds no place and no waiter row before its arrival',
    (SELECT state FROM perennial_attempt_queue WHERE task_run_id = z57_id('a7')) = 7
    AND NOT EXISTS (SELECT 1 FROM perennial_run_limit_places WHERE holder_id = z57_id('a7')));
SELECT z57_check('L4a3 its arrival at the full key ends it cancelled in the arrival transaction: REFUSED_BY_RUN_LIMIT',
    z57_arrive_entry(z57_id('a7')) = 'ended cancelled at its arrival: REFUSED_BY_RUN_LIMIT (ended_by 8)');
SELECT z57_check('L4a4 the end: no entry; outcome 3, ended_by 8, error code 35, no attempt; its feed group (kind 2)',
    NOT EXISTS (SELECT 1 FROM perennial_attempt_queue WHERE task_run_id = z57_id('a7'))
    AND (SELECT outcome = 3 AND ended_by = 8 AND error_code_id = 35 AND final_attempt IS NULL
         FROM perennial_task_run_ends WHERE task_run_id = z57_id('a7'))
    AND EXISTS (SELECT 1 FROM perennial_feed_pending WHERE substring(events, 1, 18) = int2send(2::smallint) || uuid_send(z57_id('a7'))));
SELECT z57_check('L4a5 a delayed REFUSE run that arrives at a free key takes the place',
    z57_limited_send(z57_id('a10'), 4, md5('key D')::uuid, interval '1 hour') = 'arrives when due'
    AND z57_arrive_entry(z57_id('a10')) = 'arrived: holds 1');
SELECT z57_check('L4a6 the arrived run: state 1, no arrival time, the holder of the place',
    (SELECT state = 1 AND arrives_at IS NULL AND parked_at IS NULL FROM perennial_attempt_queue
     WHERE task_run_id = z57_id('a10'))
    AND (SELECT holder_id FROM perennial_run_limit_places WHERE run_limit_id = 1 AND key_digest = md5('key D')::uuid)
        = z57_id('a10'));
SELECT z57_check('L4a7 the CHECK: an end with ended_by 8 is cancelled',
    z57_try(format($q$INSERT INTO perennial_task_run_ends (task_run_id, xact_id, ended_at, task_name_id, error_code_id,
             outcome, ended_by, retention_class_id, origin) VALUES (%L, 1, perennial_now(), 4, 35, 2, 8, 1, 1)$q$, uuidv7()))
    LIKE 'REFUSE perennial_task_run_ends_%');
SELECT z57_limited_start_delayed(z57_id('w2'), md5('key A')::uuid);
SELECT z57_limited_start_delayed(z57_id('w3'), md5('key E')::uuid);
SELECT z57_check('L4a8 a delayed workflow run of a REFUSE limit arriving at a full key ends cancelled with cause 23',
    z57_arrive_run(z57_id('w2')) = 'ended cancelled at its arrival: cause 23 (REFUSED_BY_RUN_LIMIT)');
SELECT z57_check('L4a9 the run: state 9 (cancelled), ending started, the events of causes 23 and 18, no wake-up entry',
    (SELECT state = 9 AND ending_started_at IS NOT NULL AND ended_at IS NOT NULL FROM perennial_workflow_runs
     WHERE id = z57_id('w2'))
    AND (SELECT array_agg(code ORDER BY seq) FROM perennial_workflow_run_events WHERE workflow_run_id = z57_id('w2')
         AND kind = 1) = ARRAY[23, 18]::smallint[]
    AND NOT EXISTS (SELECT 1 FROM perennial_wake_up_queue WHERE workflow_run_id = z57_id('w2')));
SELECT z57_check('L4a10 a delayed workflow run of a REFUSE limit arriving at a free key takes the place',
    z57_arrive_run(z57_id('w3')) = 'arrived: holds 1');
SELECT z57_check('L4b a delayed creation of a run of a WAIT limit arrives when due (state 7, no place, no waiter)',
    z57_limited_send(z57_id('a8'), 5, md5('key C')::uuid, interval '1 hour') = 'arrives when due');
SELECT z57_check('L4b2 the delayed WAIT run: state 7, no key row',
    (SELECT state FROM perennial_attempt_queue WHERE task_run_id = z57_id('a8')) = 7
    AND NOT EXISTS (SELECT 1 FROM perennial_run_limit_keys WHERE run_limit_id = 2 AND key_digest = md5('key C')::uuid));
SELECT z57_check('L5 a held call at a full REFUSE key stores RUN_LIMIT_FULL at its apply (answer 3, code 34); no run',
    z57_held_apply(z57_id('a9'), 4, md5('key A')::uuid) = 'stored answer: RUN_LIMIT_FULL');
SELECT z57_check('L5b the stored answer and no run',
    (SELECT answer = 3 AND answer_detail = int4send(34) FROM perennial_caller_commands WHERE command_id = z57_id('a9'))
    AND NOT EXISTS (SELECT 1 FROM perennial_task_runs WHERE id = z57_id('a9')));
SELECT z57_schedule_state(1);
SELECT z57_check('L6 a fire at a full REFUSE key writes the refused fire with cause 2 and its'
                 || 'feed group (kind 10)',
    z57_fire_limited(1, date_trunc('minute', perennial_now()), 4, md5('key A')::uuid) = 'refused fire, cause 2');
SELECT z57_check('L6b the refused-fire row (cause 2) and its feed group',
    (SELECT refusal_cause FROM perennial_schedule_fire_refusals WHERE schedule_name_id = 1) = 2
    AND EXISTS (SELECT 1 FROM perennial_feed_pending WHERE substring(events, 1, 2) = int2send(10::smallint)));
SELECT z57_run(z57_id('r1'));
SELECT z57_check('L7 a durable step start at a full REFUSE key records the step failed with RUN_LIMIT_FULL; no task run',
    z57_step_start_limited(z57_id('r1'), 1, 4, md5('key A')::uuid) = 'step 1 recorded failed: RUN_LIMIT_FULL');
SELECT z57_check('L7b the failed step has no task run and its outcome holds code 34',
    (SELECT s.state = 5 AND s.task_run_id IS NULL AND o.error_code_id = 34 AND o.outcome_kind = 2
         FROM perennial_workflow_run_steps s JOIN perennial_workflow_run_step_outcomes o
           ON o.workflow_run_id = s.workflow_run_id AND o.step_seq = s.step_seq
         WHERE s.workflow_run_id = z57_id('r1') AND s.step_seq = 1));
UPDATE perennial_run_limits SET max_open = 3 WHERE run_limit_id = 1;
SELECT z57_check('L8a two more places of the raised REFUSE limit are taken on key A (three holders)',
    z57_limited_send(z57_id('b1'), 4, md5('key A')::uuid) = 'holds 2'
    AND z57_limited_send(z57_id('b2'), 4, md5('key A')::uuid) = 'holds 3');
SELECT z57_check('L8b set_max_open 1 answers the holders over the new maximum; they keep their places',
    z57_set_max_open(1, 1, uuidv7()) = 'MaxOpenChanged 3 -> 1; holders over the new maximum: 2'
    AND (SELECT holders FROM perennial_run_limit_keys WHERE run_limit_id = 1 AND key_digest = md5('key A')::uuid) = 3);
SELECT z57_check('L8c an arrival on key A while its holders are over the new maximum refuses RUN_LIMIT_FULL',
    z57_limited_send(uuidv7(), 4, md5('key A')::uuid) = 'refused: RUN_LIMIT_FULL');
SELECT z57_check('L8d after two holders end, the key has one holder: still full at max_open 1',
    z57_limit_end(1, md5('key A')::uuid, z57_id('b1')) = 'place free'
    AND z57_limit_end(1, md5('key A')::uuid, z57_id('b2')) = 'place free'
    AND z57_limited_send(uuidv7(), 4, md5('key A')::uuid) = 'refused: RUN_LIMIT_FULL');
SELECT z57_check('L8e after the last holder ends, the next REFUSE arrival takes a place',
    z57_limit_end(1, md5('key A')::uuid, z57_id('a1')) = 'place free; the key rows deleted'
    AND z57_limited_send(uuidv7(), 4, md5('key A')::uuid) = 'holds 1');
SELECT z57_run(z57_id('r2'));
SELECT z57_check('L10a a run hook of a REFUSE-limited task at a full key starts no hook run; the end goes on',
    z57_end_with_hook(z57_id('r2'), 1::smallint, 4, md5('key A')::uuid)
    = 'ended (state 7); hook 1 not started: RUN_LIMIT_FULL (event kind 10, code 2)');
SELECT z57_check('L10b the end wrote event kind 10 with code 2 and the hook index; no hook task run exists',
    (SELECT count(*) FROM perennial_workflow_run_events WHERE workflow_run_id = z57_id('r2') AND kind = 10 AND code = 2
     AND data = int2send(1::smallint)) = 1
    AND NOT EXISTS (SELECT 1 FROM perennial_task_runs WHERE workflow_run_id = z57_id('r2'))
    AND (SELECT state FROM perennial_workflow_runs WHERE id = z57_id('r2')) = 7);
SELECT z57_run(z57_id('r3'));
SELECT z57_check('L10c a run hook of a REFUSE-limited task at a free key starts its hook task run (origin 6)',
    z57_end_with_hook(z57_id('r3'), 2::smallint, 4, md5('key H')::uuid) = 'ended (state 7); hook 2 started: holds 1');
SELECT z57_check('L10d the CHECK: event kind 10 takes code 1 (the depth limit), 2 (RUN_LIMIT_FULL) or 3 (TARGET_IS_NOT_A_QUEUED_TASK) only',
    z57_try(format($q$INSERT INTO perennial_workflow_run_events VALUES (%L, 999003, perennial_now(), NULL, 10, 4, 3, NULL, NULL)$q$,
                   z57_id('r3'))) = 'REFUSE perennial_workflow_run_events_code_by_kind'
    AND z57_try(format($q$INSERT INTO perennial_workflow_run_events VALUES (%L, 999004, perennial_now(), NULL, 10, NULL, 3, NULL, NULL)$q$,
                   z57_id('r3'))) = 'REFUSE perennial_workflow_run_events_code_by_kind');
SELECT z57_check('L9a a registration that finds the limit with another when_full is refused',
    z57_register_limit(1, 1, NULL, 1::smallint, 'refuse.one') = 'refused: RUN_LIMIT_DEFINITION_CONFLICT');
SELECT z57_check('L9b a registration with the same definition is accepted (the seed differs: a finding only)',
    z57_register_limit(1, 5, NULL, 2::smallint, 'refuse.one')
    = 'same definition; finding RUN_LIMIT_LIVE_MAX_OPEN_DIFFERS_FROM_SEED');
SELECT z57_check('L9c the CHECK refuses a when_full outside 1 and 2',
    z57_try($q$INSERT INTO perennial_run_limits VALUES (90, 1, NULL, 3, 'bad.when_full', NULL, 1, 1)$q$)
    = 'REFUSE perennial_run_limits_when_full_known');

-- L11: a place is free only when it has no holder and its reuse time has passed. REFUSE
-- refuses RUN_LIMIT_FULL when no place is free; WAIT takes a place that is free from a later time and runs from it.
-- One transaction with the test clock (test_clock_install.sql: perennial_now is now plus an offset that only grows;
-- now is fixed in the transaction), rolled back, so the clock and the rows do not reach the later cases.
BEGIN;
\ir test_clock_install.sql
SELECT z57_register_limit(21, 1, interval '1 hour', 2::smallint, 'refuse.reuse', 'tenant', 2::smallint)
    || ' / ' || z57_register_limit(22, 1, interval '1 hour', 1::smallint, 'wait.reuse', 'tenant', 2::smallint);
INSERT INTO perennial_task_names (task_name_id, options_id, registered_by, run_limit_id, queue_id, kind, execution_mode,
    run_limit_scope, name, retention_class_id)
VALUES (21, 1, 1, 21, 1, 1, 1, 2, 'bench.refused_reuse', 1), (22, 1, 1, 22, 1, 1, 1, 2, 'bench.waited_reuse', 1);
SELECT z57_check('L11 setup: the holders take the places and end: each place is free from its reuse time (take time'
                 || 'plus 1 hour), and the key rows stay with idle_from = that time',
    z57_limited_send(z57_id('m1'), 21, md5('key R')::uuid) = 'holds 1'
    AND z57_limited_send(z57_id('m3'), 22, md5('key W')::uuid) = 'holds 1'
    AND z57_limit_end(21, md5('key R')::uuid, z57_id('m1')) = 'place free from its reuse time; the key rows kept (idle_from set)'
    AND z57_limit_end(22, md5('key W')::uuid, z57_id('m3')) = 'place free from its reuse time; the key rows kept (idle_from set)');
SELECT z57_check('L11 setup: reuse_from = idle_from = perennial_now + 1 hour on both keys',
    (SELECT bool_and(p.reuse_from = perennial_now() + interval '1 hour' AND p.holder_id IS NULL
                     AND k.idle_from = p.reuse_from AND k.holders = 0 AND k.waiters = 0)
     FROM perennial_run_limit_places p JOIN perennial_run_limit_keys k USING (run_limit_id, key_digest)
     WHERE p.run_limit_id IN (21, 22)) AND (SELECT count(*) FROM perennial_run_limit_places WHERE run_limit_id IN (21, 22)) = 2);
SELECT z57_check('L11a REFUSE, max_open 1, place_reuse_after 1 hour, the holder ended: an arrival before the reuse time'
                 || 'is refused with RUN_LIMIT_FULL',
    z57_limited_send(z57_id('m2'), 21, md5('key R')::uuid) = 'refused: RUN_LIMIT_FULL');
SELECT z57_check('L11a2 nothing written: no task run, no entry, no waiter; the place keeps its reuse_from and the key'
                 || 'row its counters and idle_from',
    NOT EXISTS (SELECT 1 FROM perennial_task_runs WHERE id = z57_id('m2'))
    AND NOT EXISTS (SELECT 1 FROM perennial_attempt_queue WHERE task_run_id = z57_id('m2'))
    AND NOT EXISTS (SELECT 1 FROM perennial_run_limit_waiters WHERE run_limit_id = 21)
    AND (SELECT reuse_from = perennial_now() + interval '1 hour' AND holder_id IS NULL
         FROM perennial_run_limit_places WHERE run_limit_id = 21 AND key_digest = md5('key R')::uuid)
    AND (SELECT holders = 0 AND waiters = 0 AND places = 1 AND idle_from = perennial_now() + interval '1 hour'
         FROM perennial_run_limit_keys WHERE run_limit_id = 21 AND key_digest = md5('key R')::uuid));
SELECT 'CLOCK advanced to ' || to_char(perennial_test_clock_advance(interval '1 hour 1 second') - now(), 'HH24:MI:SS')
    || ' after now()';
SELECT z57_check('L11b after the test clock passed the reuse time: the next REFUSE arrival takes the place',
    z57_limited_send(z57_id('m2'), 21, md5('key R')::uuid) = 'holds 1');
SELECT z57_check('L11b2 the place holds the run from perennial_now; its entry is due now (state 1); the key has 1 holder',
    (SELECT holder_id = z57_id('m2') AND taken_from = perennial_now() AND reuse_from IS NULL
     FROM perennial_run_limit_places WHERE run_limit_id = 21 AND key_digest = md5('key R')::uuid)
    AND (SELECT state = 1 AND due_at = perennial_now() FROM perennial_attempt_queue WHERE task_run_id = z57_id('m2'))
    AND (SELECT holders = 1 AND idle_from IS NULL FROM perennial_run_limit_keys
         WHERE run_limit_id = 21 AND key_digest = md5('key R')::uuid));
SELECT z57_check('L11c setup: a new WAIT holder on key takes the place and ends (place free from now + 1 hour)',
    z57_limited_send(z57_id('m4'), 22, md5('key W2')::uuid) = 'holds 1'
    AND z57_limit_end(22, md5('key W2')::uuid, z57_id('m4')) = 'place free from its reuse time; the key rows kept (idle_from set)');
SELECT z57_check('L11c WAIT, the holder ended, the reuse time not passed: the arrival takes the place that is free from'
                 || ' the later time (unchanged for WAIT)',
    z57_limited_send(z57_id('m5'), 22, md5('key W2')::uuid) = 'holds 1 from its reuse time');
SELECT z57_check('L11c2 its run is due at the reuse time (entry state 1, task run due_at), no waiter row; the place holds'
                 || 'it from that time; the key has 1 holder and no waiter',
    (SELECT state = 1 AND due_at = perennial_now() + interval '1 hour' AND parked_at IS NULL AND limit_wait_seq IS NULL
     FROM perennial_attempt_queue WHERE task_run_id = z57_id('m5'))
    AND (SELECT due_at = perennial_now() + interval '1 hour' FROM perennial_task_runs WHERE id = z57_id('m5'))
    AND NOT EXISTS (SELECT 1 FROM perennial_run_limit_waiters WHERE run_limit_id = 22)
    AND (SELECT holder_id = z57_id('m5') AND taken_from = perennial_now() + interval '1 hour' AND reuse_from IS NULL
         FROM perennial_run_limit_places WHERE run_limit_id = 22 AND key_digest = md5('key W2')::uuid)
    AND (SELECT holders = 1 AND waiters = 0 AND idle_from IS NULL FROM perennial_run_limit_keys
         WHERE run_limit_id = 22 AND key_digest = md5('key W2')::uuid));
ROLLBACK;

------------------------------------------------------------------------------------------------------------------------
-- K: one key window
------------------------------------------------------------------------------------------------------------------------
SELECT z57_check('K1a keep 0: the first call makes a run',
    z57_key_call(md5('k1')::uuid, md5('req 1')::uuid, interval '0') = 'new run');
SELECT z57_check('K1b keep 0: the same request while the run is open replays it',
    z57_key_call(md5('k1')::uuid, md5('req 1')::uuid, interval '0') = 'KEY_REPLAYED (open)');
SELECT z57_check('K1c keep 0: another request while the run is open refuses KEY_CONFLICT',
    z57_key_call(md5('k1')::uuid, md5('req 2')::uuid, interval '0') = 'KEY_CONFLICT');
SELECT z57_check('K1d keep 0: after the end the same request makes a new run and moves the key (no replay window)',
    z57_key_end(md5('k1')::uuid) = 'ended (end kind 1)'
    AND z57_key_call(md5('k1')::uuid, md5('req 1')::uuid, interval '0') = 'new run; the key moved');
SELECT z57_check('K2a keep 1 hour: a run, then its end',
    z57_key_call(md5('k2')::uuid, md5('req 1')::uuid, interval '1 hour') = 'new run'
    AND z57_key_end(md5('k2')::uuid, 2::smallint) = 'ended (end kind 2)');
SELECT z57_check('K2b inside keep the same request replays the ended run with its end kind',
    z57_key_call(md5('k2')::uuid, md5('req 1')::uuid, interval '1 hour', perennial_now() + interval '30 minutes')
    = 'KEY_REPLAYED (end 2)');
SELECT z57_check('K2c inside keep another request refuses KEY_CONFLICT (the key does not move inside the window)',
    z57_key_call(md5('k2')::uuid, md5('req 2')::uuid, interval '1 hour', perennial_now() + interval '30 minutes')
    = 'KEY_CONFLICT');
SELECT z57_check('K2d after keep another request makes a new run and moves the key',
    z57_key_call(md5('k2')::uuid, md5('req 2')::uuid, interval '1 hour', perennial_now() + interval '2 hours')
    = 'new run; the key moved');
SELECT z57_check('K2e the first request after the move: KEY_CONFLICT; its replay window had passed before the move'
                 || ' so no replay was lost (the move comes only at the end of the one window)',
    z57_key_call(md5('k2')::uuid, md5('req 1')::uuid, interval '1 hour', perennial_now() + interval '2 hours')
    = 'KEY_CONFLICT');
SELECT z57_check('K3 the CHECK accepts keep >= 0 (including > 30 days) and NULL (Once.forever), refusing negative keep',
    z57_try($q$INSERT INTO perennial_idempotency_keys VALUES (md5('kx')::uuid, uuidv7(), md5('r')::uuid, NULL,
             interval '31 days', 1, 1, NULL)$q$) = 'ACCEPT'
    AND z57_try($q$INSERT INTO perennial_idempotency_keys VALUES (md5('kf')::uuid, uuidv7(), md5('r')::uuid, NULL,
             NULL, 1, 1, NULL)$q$) = 'ACCEPT'
    AND z57_try($q$INSERT INTO perennial_idempotency_keys VALUES (md5('ky')::uuid, uuidv7(), md5('r')::uuid, NULL,
             interval '-1 second', 1, 1, NULL)$q$) = 'REFUSE perennial_idempotency_keys_keep_range');
SELECT z57_check('K4 an ended key has its expiry and its end kind; an open key has neither (the CHECKs)',
    z57_try($q$INSERT INTO perennial_idempotency_keys VALUES (md5('kz')::uuid, uuidv7(), md5('r')::uuid, NULL,
             interval '1 day', 1, 2, 1)$q$) = 'REFUSE perennial_idempotency_keys_expiry_by_state');

------------------------------------------------------------------------------------------------------------------------
-- E: graphs refuse request_end; the end request of a durable function run
------------------------------------------------------------------------------------------------------------------------
SELECT z57_run(z57_id('g1'), 1::smallint, 1, 3);
SELECT z57_check('E1a request_end on a graph run refuses RUN_OF_ANOTHER_DEFINITION',
    z57_request_end(z57_id('g1'), interval '1 hour', uuidv7()) = 'refused: RUN_OF_ANOTHER_DEFINITION (nothing written)');
SELECT z57_check('E1b the refusal wrote nothing: no signal, no command row, no end window',
    NOT EXISTS (SELECT 1 FROM perennial_workflow_run_signals WHERE workflow_run_id = z57_id('g1'))
    AND NOT EXISTS (SELECT 1 FROM perennial_operator_commands WHERE subject_id = z57_id('g1'))
    AND (SELECT end_window_ends_at FROM perennial_workflow_runs WHERE id = z57_id('g1')) IS NULL);
SELECT z57_check('E2 a graph workflow has no row of the reserved name (no graph signal wait can name END_REQUEST)'
                 || 'the durable workflow has one',
    NOT EXISTS (SELECT 1 FROM perennial_signal_names WHERE workflow_id = 1 AND name = 'perennial.end_request')
    AND EXISTS (SELECT 1 FROM perennial_signal_names WHERE workflow_id = 2 AND name = 'perennial.end_request'));
SELECT z57_check('E3 the CHECK refuses an end window on a graph run',
    z57_try(format($q$UPDATE perennial_workflow_runs SET end_window_ends_at = perennial_now() WHERE id = %L$q$, z57_id('g1')))
    = 'REFUSE perennial_workflow_runs_end_window_shape');
SELECT z57_run(z57_id('d1'));
SELECT z57_check('E4a request_end on a durable function run records the request (buffered: no open wait)',
    z57_request_end(z57_id('d1'), interval '1 hour', z57_id('c1')) = 'EndRequestRecorded (buffered)');
SELECT z57_check('E4b the window, the signal of the reserved name, the command row (kind 11, with its reason) and the'
                 || ' feed group with the reason',
    (SELECT end_window_ends_at IS NOT NULL FROM perennial_workflow_runs WHERE id = z57_id('d1'))
    AND (SELECT count(*) FROM perennial_workflow_run_signals WHERE workflow_run_id = z57_id('d1') AND signal_name_id = 1) = 1
    AND (SELECT kind = 11 AND operator_reason = 'demo reason' FROM perennial_operator_commands
         WHERE command_id = z57_id('c1'))
    AND EXISTS (SELECT 1 FROM perennial_feed_pending WHERE substring(events, 1, 18) = int2send(5::smallint) || uuid_send(z57_id('d1'))
                AND position(convert_to('demo reason', 'UTF8') IN events) > 0));
SELECT z57_check('E4c a second request answers EndAlreadyRequested',
    z57_request_end(z57_id('d1'), interval '1 hour', uuidv7()) = 'EndAlreadyRequested');
SELECT z57_run(z57_id('d2'));
SELECT z57_open_wait(z57_id('d2'), 1, ARRAY[1, 3], perennial_now() + interval '1 day');
SELECT z57_check('E4d an open durable wait that names END_REQUEST takes the request (delivered)',
    z57_request_end(z57_id('d2'), interval '1 hour', uuidv7()) = 'EndRequestRecorded (delivered to step 1)');

------------------------------------------------------------------------------------------------------------------------
-- C: the signal consumed event and the buffer count
------------------------------------------------------------------------------------------------------------------------
SELECT z57_run(z57_id('d3'));
SELECT z57_check('C1 a signal send answers the buffer count after its insert',
    z57_signal_send(z57_id('d3'), 3) = 'Buffered (buffered 1)'
    AND z57_signal_send(z57_id('d3'), 3) = 'Buffered (buffered 2)');
SELECT z57_check('C2 the wake-up that takes a buffered signal writes one event of kind 11 with the step and no code'
                 || 'and its feed group (kind 6)',
    z57_consume(z57_id('d3'), 5, (SELECT min(signal_seq) FROM perennial_workflow_run_signals
                                  WHERE workflow_run_id = z57_id('d3'))) = 'consumed by step 5; event kind 11 written');
SELECT z57_check('C2b the event row and the feed group',
    (SELECT count(*) FROM perennial_workflow_run_events WHERE workflow_run_id = z57_id('d3') AND kind = 11
         AND step_seq = 5 AND code IS NULL) = 1
    AND EXISTS (SELECT 1 FROM perennial_feed_pending WHERE substring(events, 1, 18) = int2send(6::smallint) || uuid_send(z57_id('d3'))));
SELECT z57_check('C3 the CHECK refuses an event of kind 11 with a code or with no step',
    z57_try(format($q$INSERT INTO perennial_workflow_run_events VALUES (%L, 999001, perennial_now(), 5, 11, 1, 3, NULL, NULL)$q$,
                   z57_id('d3'))) = 'REFUSE perennial_workflow_run_events_code_by_kind'
    AND z57_try(format($q$INSERT INTO perennial_workflow_run_events VALUES (%L, 999002, perennial_now(), NULL, 11, NULL, 3, NULL, NULL)$q$,
                   z57_id('d3'))) = 'REFUSE perennial_workflow_run_events_code_by_kind');

------------------------------------------------------------------------------------------------------------------------
-- P: the published values of a task run
------------------------------------------------------------------------------------------------------------------------
SELECT z57_task(z57_id('t1'), true, 5);
SELECT z57_check('a stale attempt (another claim generation) publishes nothing',
    z57_publish_task(z57_id('t1'), 1::smallint, 4, 1) LIKE 'refused: the attempt does not hold its claim%');
SELECT z57_check('P1b nothing was written',
    NOT EXISTS (SELECT 1 FROM perennial_task_run_published_values WHERE task_run_id = z57_id('t1')));
SELECT z57_check('the live attempt publishes; publish_count is 1, then 2',
    z57_publish_task(z57_id('t1'), 1::smallint, 5, 1) = 'published (count 1); notices written 0'
    AND z57_publish_task(z57_id('t1'), 1::smallint, 5, 1) = 'published (count 2); notices written 0');
SELECT z57_run(z57_id('w1'));
SELECT z57_check('a change waiter of the value with the current token waits (one row, target kind 1, fact 3)',
    z57_register_task_value(z57_id('w1'), 2, z57_id('t1'), 1, 2) = 'waiting (one waiter row)');
SELECT z57_check('P3b the waiter row',
    (SELECT target_kind = 1 AND fact_kind = 3 AND seen_publish_count = 2 FROM perennial_run_change_waiters
         WHERE target_id = z57_id('t1')));
SELECT z57_check('the next publish writes one change notice of fact 3; the pass writes one inbox item (kind 5, fact 3)',
    z57_publish_task(z57_id('t1'), 1::smallint, 5, 1) = 'published (count 3); notices written 1'
    AND z57_pass(16, 64) = 'items 1; notices deleted 1');
SELECT z57_check('P4b the inbox item',
    (SELECT count(*) FROM perennial_workflow_run_inbox WHERE workflow_run_id = z57_id('w1') AND kind = 5
         AND fact_kind = 3 AND other_run_id = z57_id('t1')) = 1);
SELECT z57_check('a waiter with an older token answers at once (no row)',
    z57_register_task_value(z57_id('w1'), 3, z57_id('t1'), 1, 1) = 'answered: PublishedValueChanged (count 3)'
    AND NOT EXISTS (SELECT 1 FROM perennial_run_change_waiters WHERE target_id = z57_id('t1')));
DELETE FROM perennial_attempt_queue WHERE task_run_id = z57_id('t1');
SELECT z57_check('after the end the value stays (it lives as long as the task run record); a publish is refused',
    (SELECT publish_count FROM perennial_task_run_published_values WHERE task_run_id = z57_id('t1')) = 3
    AND z57_publish_task(z57_id('t1'), 1::smallint, 5, 1) LIKE 'refused%');
SELECT z57_check('the CHECKs: a task run waiter needs seen_publish_count and no state change token; a notice of fact 3'
                 || 'may name a task run',
    z57_try(format($q$INSERT INTO perennial_run_change_waiters VALUES (%L, %L, 1, 1, 1, NULL, 3, 1, 3)$q$,
                   z57_id('t1'), z57_id('w1'))) = 'REFUSE perennial_run_change_waiters_fact_shape'
    AND z57_try(format($q$INSERT INTO perennial_run_change_notices VALUES (%L, perennial_now(), 1, 1, 3)$q$, z57_id('t1')))
        = 'ACCEPT');

------------------------------------------------------------------------------------------------------------------------
-- W: the end window of a durable function run whose wake-up queue is paused
------------------------------------------------------------------------------------------------------------------------
SELECT z57_run(z57_id('k3'));
SELECT z57_run(z57_id('k4'));
UPDATE perennial_workflow_runs SET end_window_ends_at = perennial_now() - interval '1 second'
WHERE id IN (z57_id('k3'), z57_id('k4'));
SELECT z57_check('a passed end window with no paused queue: ending with cause 19',
    z57_end_window_timer(z57_id('k3')) = 'ending by the end window (cause 19)');
INSERT INTO perennial_queue_pauses (command_id, paused_at, queue_id) VALUES (uuidv7(), perennial_now(), 2);
SELECT z57_check('a passed end window while its wake-up queue is paused: cause 2 (END_WINDOW_PASSED_WHILE_QUEUE_PAUSED)',
    z57_end_window_timer(z57_id('k4')) = 'ending by the end window (cause 2)');
SELECT z57_check('W2b the event of the state change holds cause 2',
    (SELECT code FROM perennial_workflow_run_events WHERE workflow_run_id = z57_id('k4') AND kind = 1) = 2);
DELETE FROM perennial_queue_pauses WHERE queue_id = 2;

------------------------------------------------------------------------------------------------------------------------
-- S: a removed data schedule keeps its name row; H: the hook target version
------------------------------------------------------------------------------------------------------------------------
INSERT INTO perennial_schedule_definitions (schedule_name_id, command_id, request_digest, created_at, deadline_after,
    task_name_id, workflow_id, catch_up, priority, retention_class_id, owner, target_kind, input, pattern, time_zone, schedule_set)
VALUES (1, NULL, md5('nightly')::uuid, perennial_now(), NULL, 1, NULL, 1, 50, 1, 1, 1, '\x00', '0 2 * * *', 'UTC', 'set');
SELECT z57_check('S1 a name with a definition is found; a name row with no definition refuses SCHEDULE_WAS_REMOVED'
                 || 'an unknown name refuses SCHEDULE_NOT_REGISTERED',
    z57_schedule_lookup('nightly') = 'found (owner 1)'
    AND z57_schedule_lookup('removed.one') = 'refused: SCHEDULE_WAS_REMOVED'
    AND z57_schedule_lookup('never.registered') = 'refused: SCHEDULE_NOT_REGISTERED');
INSERT INTO perennial_hook_targets (hook_target_id, task_name_id, workflow_version_id, deadline_length, kind, deadline_kind)
VALUES (1, NULL, 2, NULL, 2, NULL);
SELECT z57_check('an end hook workflow target starts the version that it names (2), not the newest (3)',
    z57_hook_run_version(1) = 2
    AND (SELECT max(version) FROM perennial_workflow_versions WHERE workflow_id = 2) = 2
    AND (SELECT workflow_version_id FROM perennial_workflow_versions WHERE workflow_id = 2 AND version = 2) = 3);
SELECT z57_check('the foreign key refuses a hook target of a version that does not exist',
    z57_try($q$INSERT INTO perennial_hook_targets VALUES (2, NULL, 999, NULL, 2, NULL)$q$)
    = 'REFUSE perennial_hook_targets_version_fkey');

------------------------------------------------------------------------------------------------------------------------
-- R: perennial_limit_wait_cycle follows the edges of the source versions only: the
-- versions with a row in perennial_worker_workflow_versions; an edge of kind 1
-- to a workflow reaches the versions at or above its lowest_target_version, an edge of kind 2 every version; the
-- edges of a target count only when the target is a source too. Each case rolls back.
------------------------------------------------------------------------------------------------------------------------
BEGIN;
SELECT z57_cycle_base(2::smallint);
SELECT 'CYCLE Ra legacy: ' || coalesce(z56_limit_wait_cycle(), 'NULL') || ' | current: ' || coalesce(perennial_limit_wait_cycle(), 'NULL');
SELECT z57_check('Ra the phantom: B (L1) is retired and unserved; the function refuses, the function'
                 || 'accepts (A v1 reaches B v1, but B v1 is not a source, so its edge to A does not count)',
    z56_limit_wait_cycle() LIKE '%L1 -> L2; L2 -> L1%' AND perennial_limit_wait_cycle() IS NULL);
ROLLBACK;
BEGIN;
SELECT z57_cycle_base(2::smallint);
INSERT INTO perennial_worker_workflow_versions VALUES (111, 2);
SELECT z57_check('Rb B served by a live worker is a source: refused',
    perennial_limit_wait_cycle() LIKE '%L1 -> L2; L2 -> L1%');
UPDATE perennial_workers SET dead_at = perennial_now() WHERE worker_id = 2;
SELECT z57_check('Rb2 the same worker dead but not reaped (dead_at set, its rows kept): B is still a source: refused',
    perennial_limit_wait_cycle() LIKE '%L1 -> L2; L2 -> L1%');
UPDATE perennial_workers SET reaped_at = perennial_now() WHERE worker_id = 2;
DELETE FROM perennial_worker_workflow_versions WHERE worker_id = 2;
SELECT z57_check('Rb3 the reap deletes the worker''s rows: B is not a source: accepted',
    perennial_limit_wait_cycle() IS NULL);
ROLLBACK;
BEGIN;
SELECT z57_cycle_base(2::smallint);
SELECT z57_run(z57_id('h1'), 2::smallint, 111, 4);
SELECT z57_check('Rc an open run of the retired, unserved B does not make it a source: accepted',
    perennial_limit_wait_cycle() IS NULL);
ROLLBACK;
BEGIN;
SELECT z57_cycle_base(2::smallint);
INSERT INTO perennial_hook_targets VALUES (60, NULL, 111, NULL, 2, NULL);
UPDATE perennial_workflow_versions SET hook_target_ids = ARRAY[60] WHERE workflow_version_id = 110;
SELECT z57_check('Rd an end hook target of the source A that names B does not make B a source: accepted',
    perennial_limit_wait_cycle() IS NULL);
ROLLBACK;
BEGIN;
SELECT z57_cycle_base(2::smallint);
SELECT z57_check('Re a cycle among sources: the registration of B (L1, edge of kind 1 to A) is refused',
    z57_register_version(113, 11, 3::smallint, 11, ARRAY[10], 1::smallint) LIKE 'refused: RUN_LIMIT_WAIT_CYCLE: %L1 -> L2; L2 -> L1%');
SELECT z57_check('Re2 the refused registration wrote no row',
    NOT EXISTS (SELECT 1 FROM perennial_workflow_versions WHERE workflow_version_id = 113)
    AND NOT EXISTS (SELECT 1 FROM perennial_workflow_version_waits WHERE workflow_version_id = 113));
ROLLBACK;
BEGIN;
SELECT z57_cycle_base(1::smallint);
INSERT INTO perennial_workflows VALUES (12, 2, 'cycle.C');
SELECT z57_check('Re3 the registration of a version stores lowest_target_version = the newest version of the target'
                 || 'C v1 (no limit, kind 1 to B, whose newest is v2) and C v2 (kind 2 to A) are registered',
    z57_register_version(120, 12, 1::smallint, NULL, ARRAY[11], 1::smallint) = 'registered'
    AND z57_register_version(121, 12, 2::smallint, NULL, ARRAY[10], 2::smallint) = 'registered');
SELECT z57_check('Re4 the stored lowest versions: 2 for the kind 1 edge to B, NULL for the kind 2 edge to A',
    (SELECT lowest_target_version FROM perennial_workflow_version_waits WHERE workflow_version_id = 120) = 2
    AND (SELECT lowest_target_version FROM perennial_workflow_version_waits WHERE workflow_version_id = 121) IS NULL);
SELECT z57_check('Re5 the CHECK lowest_version_shape refuses a kind 1 edge to a workflow with no lowest version',
    z57_try($$INSERT INTO perennial_workflow_version_waits (workflow_version_id, target_id, edge_kind, target_kind,
                  lowest_target_version) VALUES (112, 10, 1, 2, NULL)$$)
        = 'REFUSE perennial_workflow_version_waits_lowest_version_shape');
SELECT z57_check('Re6 the CHECK lowest_version_shape refuses a lowest version on an edge to a task name',
    z57_try($$INSERT INTO perennial_workflow_version_waits (workflow_version_id, target_id, edge_kind, target_kind,
                  lowest_target_version) VALUES (112, 1, 1, 1, 1)$$)
        = 'REFUSE perennial_workflow_version_waits_lowest_version_shape');
ROLLBACK;
BEGIN;
SELECT z57_cycle_base(1::smallint);
INSERT INTO perennial_worker_workflow_versions VALUES (111, 2);
SELECT z57_check('Rf an edge of kind 1 with lowest_target_version 2 does not reach of the target: A creates runs'
                 || ' of B v2 (no limit) only, so B v1 served by a live worker makes no cycle: current accepts, legacy refuses',
    perennial_limit_wait_cycle() IS NULL AND z56_limit_wait_cycle() LIKE '%L1 -> L2; L2 -> L1%');
UPDATE perennial_workflow_version_waits SET lowest_target_version = 1 WHERE workflow_version_id = 110;
SELECT z57_check('Rf2 the same edge with lowest_target_version 1 (A registered before B ) reaches B refused',
    perennial_limit_wait_cycle() LIKE '%L1 -> L2; L2 -> L1%');
ROLLBACK;
BEGIN;
SELECT z57_cycle_base(2::smallint);
SELECT z57_check('Rg the registration of a worker that serves the retired B makes it a source: refused, no row',
    z57_register_worker(3, ARRAY[111, 110]) LIKE 'refused: RUN_LIMIT_WAIT_CYCLE: %L1 -> L2; L2 -> L1%');
SELECT z57_check('Rg2 the refused registration wrote no row',
    NOT EXISTS (SELECT 1 FROM perennial_worker_workflow_versions WHERE worker_id = 3));
SELECT z57_check('Rh the registration of a worker that serves only the newest versions is accepted',
    z57_register_worker(4, ARRAY[110, 112]) = 'registered');
SELECT z57_run(z57_id('h2'), 2::smallint, 111, 4);
SELECT z57_check('Rh2 with an open run of B, the registration of a worker that serves only A is accepted',
    z57_register_worker(5, ARRAY[110]) = 'registered');
ROLLBACK;

------------------------------------------------------------------------------------------------------------------------
-- Q: the schedule pause as the firing state; the sweep marks; the typed worker snapshot; registry foreign keys
------------------------------------------------------------------------------------------------------------------------
SELECT z57_schedule_state(2);
SELECT z57_check('Q1a a firing schedule fires one run (the state row is its first row)',
    z57_fire(2) = 'fired one run');
SELECT z57_check('Q1b the pause writes firing state 2 with its time and its command id',
    z57_schedule_pause(2, z57_id('c2')) = 'paused');
SELECT z57_check('Q1b2 the paused state row',
    (SELECT firing_state = 2 AND paused_at IS NOT NULL AND pause_command_id = z57_id('c2')
         FROM perennial_schedule_state WHERE schedule_name_id = 2));
SELECT z57_check('Q1c a fire of the paused schedule reads the state from its locked row: no run, one skipped fire time',
    z57_fire(2) = 'paused: no run (skipped 1)');
SELECT z57_check('Q1d a second pause answers AlreadyInTargetState; the resume returns firing state 1 with resumed_at',
    z57_schedule_pause(2, uuidv7()) = 'AlreadyInTargetState'
    AND z57_schedule_resume(2, z57_id('c3')) = 'resumed');
SELECT z57_check('Q1d2 the resumed state row',
    (SELECT firing_state = 1 AND paused_at IS NULL AND resumed_at IS NOT NULL FROM perennial_schedule_state
         WHERE schedule_name_id = 2));
SELECT z57_check('Q1e the next fire makes a run with skipped_before 1',
    z57_fire(2) = 'fired one run');
SELECT z57_check('Q1e2 the run holds skipped_before 1',
    (SELECT max(skipped_before) FROM perennial_task_runs WHERE schedule_name_id = 2) = 1);
SELECT z57_check('Q1f the CHECK: the pause facts exactly in firing state 2',
    z57_try($q$UPDATE perennial_schedule_state SET firing_state = 2 WHERE schedule_name_id = 2$q$)
    = 'REFUSE perennial_schedule_state_pause_by_state');
SELECT z57_check('Q2a the sweep marks: one table, two rows (record kinds 1 and 2)',
    (SELECT array_agg(record_kind ORDER BY record_kind) FROM perennial_sweep_marks) = ARRAY[1, 2]::smallint[]);
SELECT z57_check('Q2b a sweep raises its own mark and never lowers it',
    z57_sweep_caller_commands(perennial_now() - interval '1 hour') LIKE 'deleted %'
    AND z57_sweep_caller_commands(perennial_now() - interval '2 hours') LIKE 'deleted %');
SELECT z57_check('Q2c the marks',
    (SELECT deleted_below FROM perennial_sweep_marks WHERE record_kind = 1) > perennial_now() - interval '61 minutes'
    AND (SELECT deleted_below FROM perennial_sweep_marks WHERE record_kind = 2) = '-infinity');
SELECT z57_check('Q3a a typed worker snapshot with one child process and one task without body is accepted',
    z57_try($q$INSERT INTO perennial_worker_states VALUES (1, perennial_now(), perennial_now(), 104857600, NULL, 4001, 250, 500, 1,
             0, 0, 2, 4, 0, 0, 1, 1, 3, 3, ARRAY[1]::smallint[], ARRAY[5001], ARRAY[2]::smallint[], ARRAY[1]::smallint[],
             ARRAY[4]::smallint[], ARRAY[0]::smallint[], '{}', '{}', ARRAY[3], 'host', NULL, '{}', '{}')$q$) = 'ACCEPT');
SELECT z57_check('Q3b the typed lists: a child list of unequal lengths and an unknown telemetry state and an unknown handler child state are refused',
    z57_try($q$INSERT INTO perennial_worker_states VALUES (1, perennial_now() + interval '1 second', perennial_now(), NULL,
             NULL, 4001, NULL, NULL, 0, 0, 0, 1, 0, 0, 0, 1, 0, 3, 3, '{}', ARRAY[5001, 5002], ARRAY[2]::smallint[],
             ARRAY[1]::smallint[], ARRAY[0]::smallint[], ARRAY[0]::smallint[], '{}', '{}', '{}', 'host', NULL, '{}', '{}')$q$)
        = 'REFUSE perennial_worker_states_child_list'
    AND z57_try($q$INSERT INTO perennial_worker_states VALUES (1, perennial_now() + interval '2 seconds', perennial_now(), NULL,
             NULL, 4001, NULL, NULL, 0, 0, 0, 1, 0, 0, 0, 0, 0, 5, 3, '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}',
             'host', NULL, '{}', '{}')$q$) = 'REFUSE perennial_worker_states_telemetry_known'
    AND z57_try($q$INSERT INTO perennial_worker_states VALUES (1, perennial_now() + interval '3 seconds', perennial_now(), NULL,
             NULL, 4001, NULL, NULL, 0, 0, 0, 1, 0, 0, 0, 0, 0, 3, 5, '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}',
             'host', NULL, '{}', '{}')$q$) = 'REFUSE perennial_worker_states_handler_child_known');
SELECT z57_check('Q4 the registry foreign keys refuse a dangling id (a queue, a schedule name, a worker)',
    z57_try($q$INSERT INTO perennial_task_names VALUES (90, 1, 1, NULL, 99, 1, 1, NULL, 'dangling.queue', 1)$q$)
        = 'REFUSE perennial_task_names_queue_fkey'
    AND z57_try($q$INSERT INTO perennial_schedule_state VALUES (999, perennial_now(), NULL, NULL, NULL, NULL, NULL, 0, 0, 1,
             sha256('\x00'::bytea), perennial_now(), false)$q$) = 'REFUSE perennial_schedule_state_name_fkey'
    AND z57_try($q$INSERT INTO perennial_worker_workflow_versions VALUES (2, 9999)$q$)
        = 'REFUSE perennial_worker_workflow_versions_worker_fkey');
SELECT z57_check('Q5 every feed group that the cases wrote passed the pending CHECK (one event each)',
    (SELECT count(*) > 0 AND bool_and(event_count = 1) FROM perennial_feed_pending));

SELECT 'AMENDSUM baseline cases done';
