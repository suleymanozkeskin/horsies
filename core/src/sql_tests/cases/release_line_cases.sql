-- The release line of migration 1012 on the migration chain with no line row (the state before the install writes
-- the first line): the table before and after the first settle, the write fence before and after each transition,
-- the fence of each producer write, each answer of each function of the line, the release line and the bounds of the
-- liveness rows, and the regain bound of the reaper's owner read. Single-session cases only; the two-session cases (a
-- held lock, a snapshot older than a transition, a transition that waits for a fence caller, a take that races the
-- start of the migrations) are in sql_tests/release_line_sql.rs. The caller runs the script in one transaction and
-- rolls it back.
--
-- The lines of this file are its own fixture: the first settle below records line 2, and every case reads lines
-- relative to it. The line of the build is not read here.
--
-- Every check calls rl_expect or rl_expect_sqlstate, which raise on a mismatch with the case label.

CREATE FUNCTION rl_expect(p_label text, p_actual text, p_expected text) RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    IF p_actual IS DISTINCT FROM p_expected THEN
        RAISE EXCEPTION 'case %: expected %, got %', p_label, p_expected, p_actual;
    END IF;
END
$$;

-- Runs one statement and checks that it fails with the given SQLSTATE. The block rolls back what it wrote.
CREATE FUNCTION rl_expect_sqlstate(p_label text, p_statement text, p_sqlstate text) RETURNS void
LANGUAGE plpgsql AS $$
BEGIN
    BEGIN
        EXECUTE p_statement;
    EXCEPTION WHEN OTHERS THEN
        IF SQLSTATE <> p_sqlstate THEN
            RAISE EXCEPTION 'case %: expected SQLSTATE %, got % (%)', p_label, p_sqlstate, SQLSTATE, SQLERRM;
        END IF;
        RETURN;
    END;
    RAISE EXCEPTION 'case %: expected SQLSTATE %, the statement succeeded', p_label, p_sqlstate;
END
$$;

-- The stored line as one text: state, settled line, target line, and which of the times and the requester are set.
CREATE FUNCTION rl_state() RETURNS text LANGUAGE sql AS $$
    SELECT concat_ws(':', s.state, s.settled_line, COALESCE(s.target_line::text, '-'),
        (s.requested_at IS NOT NULL)::text, (s.requested_by IS NOT NULL)::text, (s.migrating_at IS NOT NULL)::text,
        s.advance_holder)
    FROM horsies_release_line_state() s
$$;

-- The fence answers of lines 1 to 4, in order.
CREATE FUNCTION rl_fence() RETURNS text LANGUAGE sql AS $$
    SELECT concat_ws(',', horsies_release_line_fence(1), horsies_release_line_fence(2),
        horsies_release_line_fence(3), horsies_release_line_fence(4))
$$;

-- The take of worker p_worker_id of line p_line with fixed bounds: the outcome and the stored line it read.
CREATE FUNCTION rl_take(p_worker_id text, p_line integer) RETURNS text LANGUAGE sql AS $$
    SELECT concat_ws(':', t.outcome, t.state, t.settled_line, COALESCE(t.target_line::text, '-'))
    FROM horsies_take_worker_liveness(p_worker_id, p_line, 60000, 25000, 400000, ARRAY[]::text[], ARRAY[]::text[], ARRAY[]::text[]) t
$$;

------------------------------------------------------------------------------------------------------------------------
-- The table before the first settle, and the first settle
------------------------------------------------------------------------------------------------------------------------

SELECT rl_expect('table: the migration writes no line row',
    (SELECT count(*)::text FROM horsies_release_line), '0');
SELECT rl_expect('state: no line row returns no row',
    (SELECT count(*)::text FROM horsies_release_line_state()), '0');
SELECT rl_expect('stage: no line row returns no row',
    (SELECT count(*)::text FROM horsies_release_line_stage()), '0');
SELECT rl_expect('fence: no line settled: every line is not yet advanced',
    rl_fence(), 'LINE_NOT_YET_ADVANCED,LINE_NOT_YET_ADVANCED,LINE_NOT_YET_ADVANCED,LINE_NOT_YET_ADVANCED');
SELECT rl_expect_sqlstate('admit write: no line settled is 55H02',
    $q$SELECT horsies_release_line_admit_write(2, 'rl')$q$, '55H02');
SELECT rl_expect('take: no line row answers not yet advanced, with no stored line',
    (SELECT concat_ws(':', t.outcome, COALESCE(t.state, '-'), COALESCE(t.settled_line::text, '-'),
        COALESCE(t.target_line::text, '-'))
     FROM horsies_take_worker_liveness('R-z', 2, 60000, 25000, 400000, ARRAY[]::text[], ARRAY[]::text[], ARRAY[]::text[]) t),
    'LINE_NOT_YET_ADVANCED:-:-:-');
SELECT rl_expect('take: no line row writes no liveness row and holds no lock',
    (SELECT count(*)::text FROM horsies_worker_liveness w WHERE w.worker_id = 'R-z'), '0');
SELECT rl_expect('request: no line row answers not settled at the source, with no stored line',
    (SELECT concat_ws(':', r.outcome, COALESCE(r.state, '-'), COALESCE(r.settled_line::text, '-'),
        COALESCE(r.target_line::text, '-'))
     FROM horsies_request_line_advance(2, 3, 'host-a 7 t0') r),
    'NOT_SETTLED_AT_FROM:-:-:-');
SELECT rl_expect('withdraw: no line row answers not requested', horsies_withdraw_line_advance(3), 'NOT_REQUESTED');
SET LOCAL lock_timeout = '5s';
SELECT rl_expect('begin: no line row answers not requested', horsies_begin_line_migration(3), 'NOT_REQUESTED');
SELECT rl_expect('settle: no line row answers not migrating', horsies_settle_line_advance(3), 'NOT_MIGRATING');
SELECT rl_expect('table: the empty-table answers write no line row',
    (SELECT count(*)::text FROM horsies_release_line), '0');
SELECT rl_expect_sqlstate('first settle: line 0', $q$SELECT horsies_settle_first_line(0)$q$, '22023');
SELECT rl_expect_sqlstate('first settle: line 65536', $q$SELECT horsies_settle_first_line(65536)$q$, '22023');
SELECT rl_expect('first settle: an empty table records the line', horsies_settle_first_line(2), 'SETTLED');
SELECT rl_expect('first settle: the settle holds ACCESS EXCLUSIVE on the line table',
    (SELECT count(*)::text FROM pg_locks l
     WHERE l.locktype = 'relation' AND l.relation = 'horsies_release_line'::regclass AND l.pid = pg_backend_pid()
       AND l.mode = 'AccessExclusiveLock' AND l.granted),
    '1');
SELECT rl_expect('first settle: a recorded line changes nothing', horsies_settle_first_line(3), 'LINE_RECORDED');

------------------------------------------------------------------------------------------------------------------------
-- The stored line and the fence after the first settle
------------------------------------------------------------------------------------------------------------------------

SELECT rl_expect('state: the first settle records line 2 with no advance and no holder', rl_state(),
    'SETTLED:2:-:false:false:false:ABANDONED');
SELECT rl_expect('stage: the stored state, settled line and target line, with no holder column',
    (SELECT concat_ws(':', s.state, s.settled_line, COALESCE(s.target_line::text, '-'))
     FROM horsies_release_line_stage() s),
    'SETTLED:2:-');
SELECT rl_expect('advance key: hashtextextended of the fixed text',
    (horsies_release_line_advance_key() = hashtextextended('horsies-release-line-advance', 0))::text, 'true');
SELECT rl_expect('fence: settled at 2, an older line is advanced, 2 is admitted, a newer line is not yet advanced',
    rl_fence(), 'LINE_ADVANCED,ADMITTED,LINE_NOT_YET_ADVANCED,LINE_NOT_YET_ADVANCED');
SELECT rl_expect_sqlstate('fence: line 0', $q$SELECT horsies_release_line_fence(0)$q$, '22023');
SELECT rl_expect_sqlstate('fence: line 65536', $q$SELECT horsies_release_line_fence(65536)$q$, '22023');
SELECT rl_expect_sqlstate('fence: a NULL line', $q$SELECT horsies_release_line_fence(NULL)$q$, '22023');

SELECT rl_expect('admit write: the admitted line returns', horsies_release_line_admit_write(2, 'rl')::text, '');
SELECT rl_expect_sqlstate('admit write: an older line is HR001', $q$SELECT horsies_release_line_admit_write(1, 'rl')$q$,
    'HR001');
SELECT rl_expect_sqlstate('admit write: a newer line is 55H02', $q$SELECT horsies_release_line_admit_write(3, 'rl')$q$,
    '55H02');
SELECT rl_expect_sqlstate('admit write: a NULL writer', $q$SELECT horsies_release_line_admit_write(2, NULL)$q$, '22023');

------------------------------------------------------------------------------------------------------------------------
-- The fence of each producer write: before any other check (every other argument is NULL)
------------------------------------------------------------------------------------------------------------------------

SELECT rl_expect_sqlstate('send: an older line is HR001',
    $q$SELECT * FROM horsies_enqueue_task(NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
        NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 1)$q$, 'HR001');
SELECT rl_expect_sqlstate('send: a newer line is 55H02',
    $q$SELECT * FROM horsies_enqueue_task(NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
        NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 3)$q$, '55H02');
SELECT rl_expect_sqlstate('send: the admitted line reaches the argument checks',
    $q$SELECT * FROM horsies_enqueue_task(NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
        NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 2)$q$, '22023');
SELECT rl_expect_sqlstate('cancel: an older line is HR001',
    $q$SELECT * FROM horsies_cancel_task(NULL, NULL, 1)$q$, 'HR001');
SELECT rl_expect_sqlstate('cancel: a newer line is 55H02',
    $q$SELECT * FROM horsies_cancel_task(NULL, NULL, 3)$q$, '55H02');
SELECT rl_expect_sqlstate('cancel: the admitted line reaches the argument checks',
    $q$SELECT * FROM horsies_cancel_task(NULL, NULL, 2)$q$, '22023');
SELECT rl_expect_sqlstate('schedule fire: an older line is HR001',
    $q$SELECT * FROM horsies_fire_schedule(NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
        NULL, NULL, NULL, 1)$q$, 'HR001');
SELECT rl_expect_sqlstate('schedule fire: a newer line is 55H02',
    $q$SELECT * FROM horsies_fire_schedule(NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
        NULL, NULL, NULL, 3)$q$, '55H02');
SELECT rl_expect_sqlstate('schedule fire: the admitted line reaches the argument checks',
    $q$SELECT * FROM horsies_fire_schedule(NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
        NULL, NULL, NULL, 2)$q$, '22004');
SELECT rl_expect_sqlstate('workflow start: an older line is HR001',
    $q$SELECT * FROM horsies_workflow_start(NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
        NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
        NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 1)$q$, 'HR001');
SELECT rl_expect_sqlstate('workflow start: a newer line is 55H02',
    $q$SELECT * FROM horsies_workflow_start(NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
        NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
        NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 3)$q$, '55H02');
SELECT rl_expect_sqlstate('workflow start: the admitted line reaches the argument checks',
    $q$SELECT * FROM horsies_workflow_start(NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
        NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
        NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 2)$q$, '22023');
SELECT rl_expect_sqlstate('workflow pause: an older line is HR001',
    $q$SELECT * FROM horsies_workflow_pause(NULL, 1)$q$, 'HR001');
SELECT rl_expect_sqlstate('workflow pause: a newer line is 55H02',
    $q$SELECT * FROM horsies_workflow_pause(NULL, 3)$q$, '55H02');
SELECT rl_expect_sqlstate('workflow pause: the admitted line reaches the argument checks',
    $q$SELECT * FROM horsies_workflow_pause(NULL, 2)$q$, '22023');
SELECT rl_expect_sqlstate('workflow resume: an older line is HR001',
    $q$SELECT * FROM horsies_workflow_resume(NULL, 1)$q$, 'HR001');
SELECT rl_expect_sqlstate('workflow resume: a newer line is 55H02',
    $q$SELECT * FROM horsies_workflow_resume(NULL, 3)$q$, '55H02');
SELECT rl_expect_sqlstate('workflow resume: the admitted line reaches the argument checks',
    $q$SELECT * FROM horsies_workflow_resume(NULL, 2)$q$, '22023');
SELECT rl_expect_sqlstate('workflow cancel: an older line is HR001',
    $q$SELECT * FROM horsies_workflow_cancel(NULL, 1)$q$, 'HR001');
SELECT rl_expect_sqlstate('workflow cancel: a newer line is 55H02',
    $q$SELECT * FROM horsies_workflow_cancel(NULL, 3)$q$, '55H02');
SELECT rl_expect_sqlstate('workflow cancel: the admitted line reaches the argument checks',
    $q$SELECT * FROM horsies_workflow_cancel(NULL, 2)$q$, '22023');
SELECT rl_expect('producers: the forms without the line are gone',
    (SELECT string_agg(p.proname || '/' || p.pronargs, ',' ORDER BY p.proname) FROM pg_proc p
     WHERE p.proname IN ('horsies_enqueue_task', 'horsies_cancel_task', 'horsies_fire_schedule',
                         'horsies_workflow_start', 'horsies_workflow_pause', 'horsies_workflow_resume',
                         'horsies_workflow_cancel')),
    'horsies_cancel_task/3,horsies_enqueue_task/29,horsies_fire_schedule/16,horsies_workflow_cancel/2,'
        || 'horsies_workflow_pause/2,horsies_workflow_resume/2,horsies_workflow_start/41');

------------------------------------------------------------------------------------------------------------------------
-- The liveness take at the seeded state, and the recorded line and bounds
------------------------------------------------------------------------------------------------------------------------

SELECT rl_expect('take: the settled line takes the lock', rl_take('R-a', 2), 'TAKEN:SETTLED:2:-');
SELECT rl_expect('take: the row records the line and the bounds next to the generation',
    (SELECT concat_ws(':', r.release_line, r.regain_bound_ms, r.outage_tolerance_ms, r.lock_release_bound_ms)
     FROM horsies_worker_liveness r WHERE r.worker_id = 'R-a'),
    '2:60000:25000:400000');
SELECT rl_expect('take: an older line is superseded', rl_take('R-b', 1), 'LINE_SUPERSEDED:SETTLED:2:-');
SELECT rl_expect('take: a newer line is not yet advanced', rl_take('R-b', 3), 'LINE_NOT_YET_ADVANCED:SETTLED:2:-');
SELECT rl_expect('take: a refused take writes no row and tries no lock',
    (SELECT count(*) FROM horsies_worker_liveness r WHERE r.worker_id = 'R-b')::text || ':'
        || (SELECT count(*) FROM pg_locks l
            WHERE l.locktype = 'advisory' AND l.granted AND l.objsubid = 1 AND l.pid = pg_backend_pid()
              AND ((l.classid::bigint << 32) | l.objid::bigint) = horsies_worker_liveness_key('R-b'))::text,
    '0:0');
SELECT rl_expect_sqlstate('take: line 0',
    $q$SELECT * FROM horsies_take_worker_liveness('R-c', 0, 60000, 25000, 400000, ARRAY[]::text[], ARRAY[]::text[], ARRAY[]::text[])$q$, '22023');
SELECT rl_expect_sqlstate('take: a regain bound of 0',
    $q$SELECT * FROM horsies_take_worker_liveness('R-c', 2, 0, 25000, 400000, ARRAY[]::text[], ARRAY[]::text[], ARRAY[]::text[])$q$, '22023');
SELECT rl_expect_sqlstate('take: a negative outage tolerance',
    $q$SELECT * FROM horsies_take_worker_liveness('R-c', 2, 60000, -1, 400000, ARRAY[]::text[], ARRAY[]::text[], ARRAY[]::text[])$q$, '22023');
SELECT rl_expect_sqlstate('take: an outage tolerance above 3600000 ms',
    $q$SELECT * FROM horsies_take_worker_liveness('R-c', 2, 60000, 3600001, 400000, ARRAY[]::text[], ARRAY[]::text[], ARRAY[]::text[])$q$, '22023');
SELECT rl_expect_sqlstate('take: a lock release bound of 0',
    $q$SELECT * FROM horsies_take_worker_liveness('R-c', 2, 60000, 25000, 0, ARRAY[]::text[], ARRAY[]::text[], ARRAY[]::text[])$q$, '22023');
SELECT rl_expect_sqlstate('take: no task names',
    $q$SELECT * FROM horsies_take_worker_liveness('R-c', 2, 60000, 25000, 400000, NULL, ARRAY[]::text[], ARRAY[]::text[])$q$, '22023');
SELECT rl_expect_sqlstate('take: a NULL queue',
    $q$SELECT * FROM horsies_take_worker_liveness('R-c', 2, 60000, 25000, 400000, ARRAY[]::text[], ARRAY[NULL]::text[], ARRAY[]::text[])$q$, '22023');
SELECT rl_expect_sqlstate('take: an unknown class',
    $q$SELECT * FROM horsies_take_worker_liveness('R-c', 2, 60000, 25000, 400000, ARRAY[]::text[], ARRAY[]::text[], ARRAY['SHARED']::text[])$q$, '22023');
SELECT rl_expect_sqlstate('take: more than 100000 task names',
    $q$SELECT * FROM horsies_take_worker_liveness('R-c', 2, 60000, 25000, 400000, ARRAY(SELECT 'n' || g FROM generate_series(1, 100001) g), ARRAY[]::text[], ARRAY[]::text[])$q$, '22023');
SELECT rl_expect_sqlstate('take: more than 100000 queues',
    $q$SELECT * FROM horsies_take_worker_liveness('R-c', 2, 60000, 25000, 400000, ARRAY[]::text[], ARRAY(SELECT 'q' || g FROM generate_series(1, 100001) g), ARRAY[]::text[])$q$, '22023');
SELECT rl_expect_sqlstate('take: more than 3 classes',
    $q$SELECT * FROM horsies_take_worker_liveness('R-c', 2, 60000, 25000, 400000, ARRAY[]::text[], ARRAY[]::text[], ARRAY['ISOLATED', 'ISOLATED', 'ISOLATED', 'ISOLATED']::text[])$q$, '22023');
SELECT rl_expect('take: no tolerance (0 ms) is recorded as 0', rl_take('R-c', 2), 'TAKEN:SETTLED:2:-');
UPDATE horsies_worker_liveness SET outage_tolerance_ms = 0 WHERE worker_id = 'R-c';
SELECT rl_expect_sqlstate('liveness row: a partial record is refused',
    $q$UPDATE horsies_worker_liveness SET regain_bound_ms = NULL WHERE worker_id = 'R-c'$q$, '23514');
SELECT rl_expect_sqlstate('liveness row: a line outside 1..65535 is refused',
    $q$UPDATE horsies_worker_liveness SET release_line = 0 WHERE worker_id = 'R-c'$q$, '23514');
SELECT rl_expect_sqlstate('liveness row: a lock release bound of 0 is refused',
    $q$UPDATE horsies_worker_liveness SET lock_release_bound_ms = 0 WHERE worker_id = 'R-c'$q$, '23514');

-- A row of a build before migration 1012: a generation and no record.
INSERT INTO horsies_worker_liveness (worker_id, generation)
VALUES ('R-old', nextval('horsies_worker_liveness_generation'));

------------------------------------------------------------------------------------------------------------------------
-- The drain read and the reaper's owner read
------------------------------------------------------------------------------------------------------------------------

-- R-a holds its lock (this session); R-c took its lock and releases it; R-old never held one.
SELECT pg_advisory_unlock(horsies_worker_liveness_key('R-c'));
SELECT rl_expect('workers below line 3: every row below the line or with no line, held or free, in worker id order',
    (SELECT string_agg(concat_ws(':', w.worker_id, COALESCE(w.release_line::text, '-'), w.liveness_lock,
                 COALESCE(w.lock_release_bound_ms::text, '-'), COALESCE(w.regain_bound_ms::text, '-')),
             ',' ORDER BY w.worker_id COLLATE "C")
     FROM horsies_live_workers_below_line(3, 10000) w WHERE w.worker_id LIKE 'R-%'),
    'R-a:2:HELD:400000:60000,R-c:2:FREE:400000:60000,R-old:-:FREE:-:-');
SELECT rl_expect('workers below line 2: only the row with no line',
    (SELECT string_agg(w.worker_id, ',') FROM horsies_live_workers_below_line(2, 10000) w WHERE w.worker_id LIKE 'R-%'),
    'R-old');
SELECT rl_expect('workers below line: the batch bound takes the first rows in worker id order',
    (SELECT string_agg(w.worker_id, ',') FROM horsies_live_workers_below_line(3, 1) w),
    (SELECT min(r.worker_id COLLATE "C") FROM horsies_worker_liveness r));
SELECT rl_expect_sqlstate('workers below line: line 0', $q$SELECT * FROM horsies_live_workers_below_line(0, 1)$q$,
    '22023');
SELECT rl_expect_sqlstate('workers below line: a batch of 0', $q$SELECT * FROM horsies_live_workers_below_line(3, 0)$q$,
    '22023');
SELECT rl_expect_sqlstate('workers below line: a batch over 10000',
    $q$SELECT * FROM horsies_live_workers_below_line(3, 10001)$q$, '22023');

-- R-c, R-old and R-none own RUNNING rows; their locks are free. R-none has no liveness row.
INSERT INTO horsies_tasks (
    id, task_name, queue_name, priority, input, task_options, execution, retention_class_key, sent_at,
    created_at, command_fingerprint_version, command_fingerprint, idempotency_key_digest, status, enqueued_at,
    claimed_at, claimed_by_worker_id, claim_expires_at, started_at, finalizing_at, finalizing_by_worker_id,
    worker_pid, worker_hostname, worker_process_name, retry_count, max_retries, next_retry_at, good_until,
    is_workflow_task, updated_at, retain_rerun_input, rerun_of_task_id, rerun_root_task_id
)
SELECT v.id, 'rl.task', 'q_rl', 100, '{"x":1}', NULL, 'ISOLATED', 'forever', now(),
    now(), 1::smallint, sha256('rl'::bytea), NULL, 'RUNNING', now() - interval '1 minute',
    now() - interval '1 second', v.worker_id, NULL, now() - interval '1 second', NULL, NULL,
    7, 'host-a', 'worker-7', 0, 3, NULL, NULL,
    FALSE, now(), TRUE, NULL, NULL
FROM (VALUES
    ('00000000-0000-7000-8000-00000000f001'::uuid, 'R-c'),
    ('00000000-0000-7000-8000-00000000f002'::uuid, 'R-old'),
    ('00000000-0000-7000-8000-00000000f003'::uuid, 'R-none')
) AS v(id, worker_id);
SELECT rl_expect('unheld owners: the recorded regain bound; NULL for a row with no record and for no row',
    (SELECT string_agg(u.worker_id || ':' || COALESCE(u.regain_bound_ms::text, '-'), ',' ORDER BY u.worker_id COLLATE "C")
     FROM horsies_unheld_worker_owners(10000) u WHERE u.worker_id LIKE 'R-%'),
    'R-c:60000,R-none:-,R-old:-');
DELETE FROM horsies_tasks WHERE id IN (
    '00000000-0000-7000-8000-00000000f001', '00000000-0000-7000-8000-00000000f002',
    '00000000-0000-7000-8000-00000000f003'
);

------------------------------------------------------------------------------------------------------------------------
-- The clean end of a liveness row
------------------------------------------------------------------------------------------------------------------------

SELECT rl_expect('end liveness: another generation is not held',
    horsies_end_worker_liveness('R-a', (SELECT r.generation + 1 FROM horsies_worker_liveness r WHERE r.worker_id = 'R-a')),
    'NOT_HELD');
SELECT rl_expect('end liveness: a lock that this session does not hold is not held',
    horsies_end_worker_liveness('R-c', (SELECT r.generation FROM horsies_worker_liveness r WHERE r.worker_id = 'R-c')),
    'NOT_HELD');
-- R-a owns a CLAIMED row, then a RUNNING row: its stop left work, and its liveness row stays for the owner-gone rule.
INSERT INTO horsies_tasks (
    id, task_name, queue_name, priority, input, task_options, execution, retention_class_key, sent_at,
    created_at, command_fingerprint_version, command_fingerprint, idempotency_key_digest, status, enqueued_at,
    claimed_at, claimed_by_worker_id, claim_expires_at, started_at, finalizing_at, finalizing_by_worker_id,
    worker_pid, worker_hostname, worker_process_name, retry_count, max_retries, next_retry_at, good_until,
    is_workflow_task, updated_at, retain_rerun_input, rerun_of_task_id, rerun_root_task_id
) VALUES (
    '00000000-0000-7000-8000-00000000f011', 'rl.task', 'q_rl', 100, '{"x":1}', NULL, 'ISOLATED', 'forever', now(),
    now(), 1::smallint, sha256('rl'::bytea), NULL, 'CLAIMED', now() - interval '1 minute',
    now() - interval '1 second', 'R-a', now() + interval '1 minute', NULL, NULL, NULL,
    NULL, NULL, NULL, 0, 3, NULL, NULL,
    FALSE, now(), TRUE, NULL, NULL
);
SELECT rl_expect('end liveness: a worker that owns a CLAIMED row keeps its row',
    horsies_end_worker_liveness('R-a', (SELECT r.generation FROM horsies_worker_liveness r WHERE r.worker_id = 'R-a')),
    'OWNS_ROWS');
UPDATE horsies_tasks SET status = 'RUNNING', claim_expires_at = NULL, started_at = now(), worker_pid = 7,
    worker_hostname = 'host-a', worker_process_name = 'worker-7'
WHERE id = '00000000-0000-7000-8000-00000000f011';
SELECT rl_expect('end liveness: a worker that owns a RUNNING row keeps its row',
    horsies_end_worker_liveness('R-a', (SELECT r.generation FROM horsies_worker_liveness r WHERE r.worker_id = 'R-a')),
    'OWNS_ROWS');
SELECT rl_expect('end liveness: the row of a worker that owns rows stays',
    (SELECT count(*)::text FROM horsies_worker_liveness r WHERE r.worker_id = 'R-a'), '1');
DELETE FROM horsies_tasks WHERE id = '00000000-0000-7000-8000-00000000f011';
SELECT rl_expect('end liveness: the own lock and generation end the row',
    horsies_end_worker_liveness('R-a', (SELECT r.generation FROM horsies_worker_liveness r WHERE r.worker_id = 'R-a')),
    'ENDED');
SELECT rl_expect('end liveness: the ended row is deleted',
    (SELECT count(*)::text FROM horsies_worker_liveness r WHERE r.worker_id = 'R-a'), '0');
SELECT rl_expect('end liveness: the lock stays held after the end',
    (SELECT count(*)::text FROM pg_locks l
     WHERE l.locktype = 'advisory' AND l.granted AND l.objsubid = 1 AND l.pid = pg_backend_pid()
       AND ((l.classid::bigint << 32) | l.objid::bigint) = horsies_worker_liveness_key('R-a')),
    '1');
SELECT rl_expect('end liveness: a row that is gone is not held',
    horsies_end_worker_liveness('R-a', 1), 'NOT_HELD');
SELECT rl_expect_sqlstate('end liveness: a NULL generation', $q$SELECT horsies_end_worker_liveness('R-a', NULL)$q$,
    '22023');
SELECT pg_advisory_unlock(horsies_worker_liveness_key('R-a'));

------------------------------------------------------------------------------------------------------------------------
-- Request, withdraw
------------------------------------------------------------------------------------------------------------------------

SELECT rl_expect('request: from a line that is not the settled line',
    (SELECT concat_ws(':', r.outcome, r.state, r.settled_line, COALESCE(r.target_line::text, '-'))
     FROM horsies_request_line_advance(1, 3, 'host-a 7 t0') r),
    'NOT_SETTLED_AT_FROM:SETTLED:2:-');
SELECT rl_expect_sqlstate('request: a target not above the source',
    $q$SELECT * FROM horsies_request_line_advance(2, 2, 'host-a 7 t0')$q$, '22023');
SELECT rl_expect_sqlstate('request: an empty requester',
    $q$SELECT * FROM horsies_request_line_advance(2, 3, '')$q$, '22023');
SELECT rl_expect_sqlstate('request: a requester over 512 characters',
    $q$SELECT * FROM horsies_request_line_advance(2, 3, repeat('h', 513))$q$, '22023');
SELECT rl_expect('withdraw: no request', horsies_withdraw_line_advance(3), 'NOT_REQUESTED');
SET LOCAL lock_timeout = 0;
SELECT rl_expect_sqlstate('begin: an unbounded lock wait is refused', $q$SELECT horsies_begin_line_migration(3)$q$,
    '25000');
SELECT rl_expect_sqlstate('settle: an unbounded lock wait is refused', $q$SELECT horsies_settle_line_advance(3)$q$,
    '25000');
-- The transitions below run with a bounded lock wait, as the operator command runs them.
SET LOCAL lock_timeout = '5s';
SELECT rl_expect('begin: no request', horsies_begin_line_migration(3), 'NOT_REQUESTED');
SELECT rl_expect('settle: not migrating', horsies_settle_line_advance(3), 'NOT_MIGRATING');

SELECT rl_expect('request: settled at the source writes the request',
    (SELECT concat_ws(':', r.outcome, r.state, r.settled_line, r.target_line)
     FROM horsies_request_line_advance(2, 3, 'host-a 7 t0') r),
    'REQUESTED:ADVANCE_REQUESTED:2:3');
SELECT rl_expect('request: the same request again', (SELECT r.outcome FROM horsies_request_line_advance(2, 3, 'host-b 8 t1') r),
    'ALREADY_REQUESTED');
SELECT rl_expect('request: a request of another target',
    (SELECT concat_ws(':', r.outcome, r.target_line) FROM horsies_request_line_advance(2, 4, 'host-b 8 t1') r),
    'NOT_SETTLED_AT_FROM:3');
SELECT rl_expect('state: requested, with no holder', rl_state(), 'ADVANCE_REQUESTED:2:3:true:true:false:ABANDONED');
SELECT rl_expect('fence: a request does not change the fence: writers of the settled line are admitted',
    rl_fence(), 'LINE_ADVANCED,ADMITTED,LINE_NOT_YET_ADVANCED,LINE_NOT_YET_ADVANCED');
SELECT rl_expect('take: a worker of the line that drains is superseded', rl_take('R-d', 2),
    'LINE_SUPERSEDED:ADVANCE_REQUESTED:2:3');
SELECT rl_expect('take: a worker of the target line is not yet advanced', rl_take('R-d', 3),
    'LINE_NOT_YET_ADVANCED:ADVANCE_REQUESTED:2:3');
SELECT rl_expect('withdraw: a request of another target', horsies_withdraw_line_advance(4), 'NOT_REQUESTED');
SELECT rl_expect('settle: not migrating while requested', horsies_settle_line_advance(3), 'NOT_MIGRATING');

SELECT pg_advisory_lock(horsies_release_line_advance_key());
SELECT rl_expect('state: a session holds the advance holder lock', rl_state(),
    'ADVANCE_REQUESTED:2:3:true:true:false:LIVE');
SELECT rl_expect('withdraw: a request with a live holder', horsies_withdraw_line_advance(3), 'HOLDER_LIVE');
SELECT pg_advisory_unlock(horsies_release_line_advance_key());
SELECT rl_expect('withdraw: an abandoned request', horsies_withdraw_line_advance(3), 'WITHDRAWN');
SELECT rl_expect('state: the withdraw settles the same line again', rl_state(),
    'SETTLED:2:-:false:false:false:ABANDONED');
SELECT rl_expect('fence: the withdraw does not change the fence',
    rl_fence(), 'LINE_ADVANCED,ADMITTED,LINE_NOT_YET_ADVANCED,LINE_NOT_YET_ADVANCED');

------------------------------------------------------------------------------------------------------------------------
-- Begin, settle
------------------------------------------------------------------------------------------------------------------------

-- R-w, a worker of line 2, takes its lock before the request; R-v has no recorded line and holds its lock.
SELECT rl_expect('take: a worker of the settled line before the request', rl_take('R-w', 2), 'TAKEN:SETTLED:2:-');
SELECT r.outcome FROM horsies_request_line_advance(2, 3, 'host-a 7 t2') r;
SELECT rl_expect('begin: a worker of the drained line holds its lock', horsies_begin_line_migration(3),
    'WORKERS_LIVE');
SELECT rl_expect('begin: a refused begin changes nothing', rl_state(), 'ADVANCE_REQUESTED:2:3:true:true:false:ABANDONED');
SELECT pg_advisory_unlock(horsies_worker_liveness_key('R-w'));
INSERT INTO horsies_worker_liveness (worker_id, generation)
VALUES ('R-v', nextval('horsies_worker_liveness_generation'));
SELECT pg_advisory_lock(horsies_worker_liveness_key('R-v'));
SELECT rl_expect('begin: a worker with no recorded line holds its lock', horsies_begin_line_migration(3),
    'WORKERS_LIVE');
SELECT pg_advisory_unlock(horsies_worker_liveness_key('R-v'));
SELECT rl_expect('begin: a request of another target', horsies_begin_line_migration(4), 'OTHER_TARGET');
SELECT rl_expect_sqlstate('begin: line 0', $q$SELECT horsies_begin_line_migration(0)$q$, '22023');
SELECT rl_expect('begin: the requested target starts the migrations', horsies_begin_line_migration(3), 'MIGRATING');
SELECT rl_expect('begin: the transition holds ACCESS EXCLUSIVE on the line table',
    (SELECT count(*)::text FROM pg_locks l
     WHERE l.locktype = 'relation' AND l.relation = 'horsies_release_line'::regclass AND l.pid = pg_backend_pid()
       AND l.mode = 'AccessExclusiveLock' AND l.granted),
    '1');
SELECT rl_expect('state: migrating', rl_state(), 'MIGRATING:2:3:true:true:true:ABANDONED');
SELECT rl_expect('fence: migrating admits no line: the settled line and below are advanced, the rest not yet',
    rl_fence(), 'LINE_ADVANCED,LINE_ADVANCED,LINE_NOT_YET_ADVANCED,LINE_NOT_YET_ADVANCED');
SELECT rl_expect_sqlstate('admit write: the drained line is HR001 while migrating',
    $q$SELECT horsies_release_line_admit_write(2, 'rl')$q$, 'HR001');
SELECT rl_expect_sqlstate('admit write: the target line is 55H02 while migrating',
    $q$SELECT horsies_release_line_admit_write(3, 'rl')$q$, '55H02');
SELECT rl_expect('take: the drained line is superseded while migrating', rl_take('R-d', 2),
    'LINE_SUPERSEDED:MIGRATING:2:3');
SELECT rl_expect('take: the target line is not yet advanced while migrating', rl_take('R-d', 3),
    'LINE_NOT_YET_ADVANCED:MIGRATING:2:3');
SELECT rl_expect('withdraw: a migrating advance is never withdrawn', horsies_withdraw_line_advance(3),
    'MIGRATION_STARTED');
SELECT rl_expect('begin: already migrating', horsies_begin_line_migration(3), 'NOT_REQUESTED');
SELECT rl_expect('request: while migrating',
    (SELECT r.outcome FROM horsies_request_line_advance(2, 3, 'host-a 7 t3') r), 'NOT_SETTLED_AT_FROM');
SELECT rl_expect('settle: another target', horsies_settle_line_advance(4), 'OTHER_TARGET');
SELECT rl_expect_sqlstate('settle: line 0', $q$SELECT horsies_settle_line_advance(0)$q$, '22023');

SELECT rl_expect('settle: the target settles', horsies_settle_line_advance(3), 'SETTLED');
SELECT rl_expect('state: settled at the target with no advance', rl_state(), 'SETTLED:3:-:false:false:false:ABANDONED');
SELECT rl_expect('fence: settled at 3 admits 3 only',
    rl_fence(), 'LINE_ADVANCED,LINE_ADVANCED,ADMITTED,LINE_NOT_YET_ADVANCED');
SELECT rl_expect('take: the settled target takes the lock', rl_take('R-d', 3), 'TAKEN:SETTLED:3:-');
SELECT rl_expect('take: the old line is superseded after the settle', rl_take('R-e', 2), 'LINE_SUPERSEDED:SETTLED:3:-');
SELECT rl_expect_sqlstate('send: the old line is HR001 after the settle',
    $q$SELECT * FROM horsies_enqueue_task(NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
        NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 2)$q$, 'HR001');
SELECT rl_expect('settle: settled', horsies_settle_line_advance(3), 'NOT_MIGRATING');
SELECT rl_expect('begin: settled', horsies_begin_line_migration(4), 'NOT_REQUESTED');
SELECT pg_advisory_unlock(horsies_worker_liveness_key('R-d'));

------------------------------------------------------------------------------------------------------------------------
-- The shape of the line row
------------------------------------------------------------------------------------------------------------------------

SELECT rl_expect_sqlstate('line row: a second row',
    $q$INSERT INTO horsies_release_line (only_row, state, settled_line, settled_at) VALUES (true, 'SETTLED', 3, now())$q$,
    '23505');
SELECT rl_expect_sqlstate('line row: only_row false',
    $q$INSERT INTO horsies_release_line (only_row, state, settled_line, settled_at) VALUES (false, 'SETTLED', 3, now())$q$,
    '23514');
SELECT rl_expect_sqlstate('line row: an unknown state',
    $q$UPDATE horsies_release_line SET state = 'PAUSED'$q$, '23514');
SELECT rl_expect_sqlstate('line row: SETTLED with a target',
    $q$UPDATE horsies_release_line SET target_line = 4$q$, '23514');
SELECT rl_expect_sqlstate('line row: MIGRATING with no migration time',
    $q$UPDATE horsies_release_line SET state = 'MIGRATING', target_line = 4, requested_at = now(), requested_by = 'h'$q$,
    '23514');
SELECT rl_expect_sqlstate('line row: a target not above the settled line',
    $q$UPDATE horsies_release_line SET state = 'ADVANCE_REQUESTED', target_line = 3, requested_at = now(),
        requested_by = 'h'$q$,
    '23514');
SELECT rl_expect_sqlstate('line row: a settled line outside 1..65535',
    $q$UPDATE horsies_release_line SET settled_line = 0$q$, '23514');

------------------------------------------------------------------------------------------------------------------------
-- The abandonment grace of a request and the record of a refused advance migration (migration 1024)
------------------------------------------------------------------------------------------------------------------------

-- The two records as one text: whether the first read with no holder is recorded, whether a failure is recorded,
-- and the failure's version, SQLSTATE and text.
CREATE FUNCTION rl_records() RETURNS text LANGUAGE sql AS $$
    SELECT concat_ws(':', (r.holder_free_seen_at IS NOT NULL)::text, (r.migration_failed_at IS NOT NULL)::text,
        COALESCE(r.migration_failed_version::text, '-'), COALESCE(r.migration_failed_sqlstate, '-'),
        COALESCE(r.migration_failure, '-'))
    FROM horsies_release_line_records() r
$$;

-- The worker's judgement of the request to p_to with the grace p_grace_ms: the answer, and which times it carries.
CREATE FUNCTION rl_judge(p_to integer, p_grace_ms bigint) RETURNS text LANGUAGE sql AS $$
    SELECT concat_ws(':', j.answer, (j.holder_free_seen_at IS NOT NULL)::text, (j.judged_at IS NOT NULL)::text)
    FROM horsies_withdraw_abandoned_line_advance(p_to, p_grace_ms) j
$$;

SELECT rl_expect('records: settled, nothing recorded', rl_records(), 'false:false:-:-:-');
SELECT rl_expect('judge: settled is not requested', rl_judge(4, 600000), 'NOT_REQUESTED:false:false');
SELECT rl_expect_sqlstate('judge: line 0',
    $q$SELECT * FROM horsies_withdraw_abandoned_line_advance(0, 1000)$q$, '22023');
SELECT rl_expect_sqlstate('judge: a grace of 0',
    $q$SELECT * FROM horsies_withdraw_abandoned_line_advance(4, 0)$q$, '22023');
SELECT rl_expect_sqlstate('judge: a grace over one day',
    $q$SELECT * FROM horsies_withdraw_abandoned_line_advance(4, 86400001)$q$, '22023');

SELECT rl_expect('request: settled at 3 requests 4',
    (SELECT r.outcome FROM horsies_request_line_advance(3, 4, 'host-a 7 t4') r), 'REQUESTED');
SELECT rl_expect('judge: a request of another target', rl_judge(5, 600000), 'NOT_REQUESTED:false:false');
SELECT rl_expect('judge: the first read with no holder is recorded', rl_judge(4, 600000),
    'FIRST_SEEN_ABANDONED:true:true');
SELECT rl_expect('records: the first read with no holder', rl_records(), 'true:false:-:-:-');
SELECT rl_expect('judge: within the grace changes nothing', rl_judge(4, 600000), 'WITHIN_GRACE:true:true');
SELECT rl_expect('judge: within the grace answers the first read',
    (SELECT (j.holder_free_seen_at = r.holder_free_seen_at)::text
     FROM horsies_withdraw_abandoned_line_advance(4, 600000) j, horsies_release_line_records() r),
    'true');
SELECT rl_expect('state: within the grace the request stays', rl_state(),
    'ADVANCE_REQUESTED:3:4:true:true:false:ABANDONED');

SELECT rl_expect('request: the same request again holds it again',
    (SELECT r.outcome FROM horsies_request_line_advance(3, 4, 'host-b 8 t5') r), 'ALREADY_REQUESTED');
SELECT rl_expect('records: the request again clears the first read', rl_records(), 'false:false:-:-:-');

SELECT rl_expect('judge: the first read again', rl_judge(4, 600000), 'FIRST_SEEN_ABANDONED:true:true');
SELECT pg_advisory_lock(horsies_release_line_advance_key());
SELECT rl_expect('judge: a live holder', rl_judge(4, 600000), 'HOLDER_LIVE:false:false');
SELECT rl_expect('records: a live holder clears the first read', rl_records(), 'false:false:-:-:-');
SELECT pg_advisory_unlock(horsies_release_line_advance_key());

SELECT rl_expect('judge: the first read after the holder', rl_judge(4, 1000), 'FIRST_SEEN_ABANDONED:true:true');
UPDATE horsies_release_line SET holder_free_seen_at = holder_free_seen_at - interval '2 seconds';
SELECT rl_expect('judge: past the grace withdraws', rl_judge(4, 1000), 'WITHDRAWN:false:false');
SELECT rl_expect('state: the withdraw after the grace settles the same line again', rl_state(),
    'SETTLED:3:-:false:false:false:ABANDONED');
SELECT rl_expect('records: the withdraw clears the first read', rl_records(), 'false:false:-:-:-');
SELECT rl_expect('fence: the withdraw after the grace does not change the fence',
    rl_fence(), 'LINE_ADVANCED,LINE_ADVANCED,ADMITTED,LINE_NOT_YET_ADVANCED');

SELECT rl_expect('request: 4 again', (SELECT r.outcome FROM horsies_request_line_advance(3, 4, 'host-a 7 t6') r),
    'REQUESTED');
SELECT rl_expect('judge: the first read before the operator withdraw', rl_judge(4, 600000),
    'FIRST_SEEN_ABANDONED:true:true');
SELECT rl_expect('withdraw: the operator withdraw is at once', horsies_withdraw_line_advance(4), 'WITHDRAWN');
SELECT rl_expect('records: the operator withdraw clears the first read', rl_records(), 'false:false:-:-:-');

SELECT rl_expect('request: 4 once more', (SELECT r.outcome FROM horsies_request_line_advance(3, 4, 'host-a 7 t7') r),
    'REQUESTED');
SELECT rl_expect('judge: the first read before the migrations', rl_judge(4, 600000),
    'FIRST_SEEN_ABANDONED:true:true');
SELECT rl_expect('begin: the start of the migrations', horsies_begin_line_migration(4), 'MIGRATING');
SELECT rl_expect('records: the start of the migrations clears the first read', rl_records(), 'false:false:-:-:-');
SELECT rl_expect('judge: migrating', rl_judge(4, 600000), 'MIGRATION_STARTED:false:false');

SELECT rl_expect_sqlstate('record: a version below 1000',
    $q$SELECT horsies_record_line_migration_failure(4, 999, '23505', 't')$q$, '22023');
SELECT rl_expect_sqlstate('record: a SQLSTATE of four characters',
    $q$SELECT horsies_record_line_migration_failure(4, 1023, '2350', 't')$q$, '22023');
SELECT rl_expect_sqlstate('record: an empty text',
    $q$SELECT horsies_record_line_migration_failure(4, 1023, '23505', '')$q$, '22023');
SELECT rl_expect_sqlstate('record: a text over 1024 characters',
    $q$SELECT horsies_record_line_migration_failure(4, 1023, '23505', repeat('x', 1025))$q$, '22023');
SELECT rl_expect('record: another target', horsies_record_line_migration_failure(5, 1023, '23505', 't'),
    'OTHER_TARGET');
SELECT rl_expect('record: migrating to the target', horsies_record_line_migration_failure(4, 1023, '23505', 'a refusal'),
    'RECORDED');
SELECT rl_expect('records: the refused migration', rl_records(), 'false:true:1023:23505:a refusal');
SELECT rl_expect('record: a later failure replaces it', horsies_record_line_migration_failure(4, 1024, '42P07', 'another'),
    'RECORDED');
SELECT rl_expect('records: the later refused migration', rl_records(), 'false:true:1024:42P07:another');
SELECT rl_expect_sqlstate('line row: a partial failure record',
    $q$UPDATE horsies_release_line SET migration_failure = NULL$q$, '23514');
SELECT rl_expect_sqlstate('line row: an abandonment record while migrating',
    $q$UPDATE horsies_release_line SET holder_free_seen_at = now()$q$, '23514');
SELECT rl_expect('settle: the settle of the target', horsies_settle_line_advance(4), 'SETTLED');
SELECT rl_expect('records: the settle clears the failure', rl_records(), 'false:false:-:-:-');
SELECT rl_expect('record: settled is not migrating', horsies_record_line_migration_failure(4, 1023, '23505', 't'),
    'NOT_MIGRATING');
SELECT rl_expect_sqlstate('line row: a failure record outside MIGRATING',
    $q$UPDATE horsies_release_line SET migration_failed_at = now(), migration_failed_version = 1023,
        migration_failed_sqlstate = '23505', migration_failure = 't'$q$,
    '23514');
SELECT rl_expect_sqlstate('line row: an abandonment record outside a request',
    $q$UPDATE horsies_release_line SET holder_free_seen_at = now()$q$, '23514');
