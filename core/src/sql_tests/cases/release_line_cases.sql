-- Single-session SQL tests for the release line and write fence on the 0.9.0 baseline with no
-- initial line row (the state before the installer settles the first line):
-- - table and functions before the first settle, and horsies_settle_first_line;
-- - state, stage, fence, fence stage, and admit_write across SETTLED / ADVANCE_REQUESTED / MIGRATING;
-- - horsies_begin_line_migration live-worker guard against horsies_workers (dead_at IS NULL);
-- - horsies_release_line CHECK constraints;
-- - abandonment grace (horsies_withdraw_abandoned_line_advance) and migration-failure records
--   (horsies_record_line_migration_failure, horsies_release_line_records).
--
-- Two-session cases (old REPEATABLE READ snapshots, lock waits on active fence callers, isolation
-- refusal on horsies_begin_line_migration) live in sql_tests/release_line_sql.rs. The caller runs
-- this script in one transaction and rolls it back.
--
-- The lines of this file are its own fixture: the first settle records line 2, and every case reads
-- lines relative to it.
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

-- The catalog-backed fence stage as state:settled_line:target_line (or empty when no row).
CREATE FUNCTION rl_fence_stage() RETURNS text LANGUAGE sql AS $$
    SELECT COALESCE(
        (SELECT concat_ws(':', s.state, s.settled_line, COALESCE(s.target_line::text, '-'))
         FROM horsies_release_line_fence_stage() s),
        'NONE'
    )
$$;

------------------------------------------------------------------------------------------------------------------------
-- The table before the first settle, and the first settle
------------------------------------------------------------------------------------------------------------------------

SELECT rl_expect('table: the baseline DDL writes no line row',
    (SELECT count(*)::text FROM horsies_release_line), '0');
SELECT rl_expect('state: no line row returns no row',
    (SELECT count(*)::text FROM horsies_release_line_state()), '0');
SELECT rl_expect('stage: no line row returns no row',
    (SELECT count(*)::text FROM horsies_release_line_stage()), '0');
SELECT rl_expect('fence stage: no line row returns no row', rl_fence_stage(), 'NONE');
SELECT rl_expect('fence: no line settled: every line is not yet advanced',
    rl_fence(), 'LINE_NOT_YET_ADVANCED,LINE_NOT_YET_ADVANCED,LINE_NOT_YET_ADVANCED,LINE_NOT_YET_ADVANCED');
SELECT rl_expect_sqlstate('admit write: no line settled is 55H02',
    $q$SELECT horsies_release_line_admit_write(2, 'rl')$q$, '55H02');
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
SELECT rl_expect('fence stage: settled at 2', rl_fence_stage(), 'SETTLED:2:-');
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
-- Begin (including live worker guard on horsies_workers), settle
------------------------------------------------------------------------------------------------------------------------

INSERT INTO horsies_workers (
    worker_id, beat_count, booted_at, alive_at, dead_at, reaped_at,
    drain_requested_at, drain_command_id, pid, hostname, process_name, capabilities
) VALUES (
    1, 0, now(), now(), NULL, NULL,
    NULL, NULL, 1001, 'host-a', 'worker-1', '\x00'::bytea
);
SELECT r.outcome FROM horsies_request_line_advance(2, 3, 'host-a 7 t2') r;
SELECT rl_expect('begin: a live row in horsies_workers blocks migration start', horsies_begin_line_migration(3),
    'WORKERS_LIVE');
SELECT rl_expect('begin: a refused begin changes nothing', rl_state(), 'ADVANCE_REQUESTED:2:3:true:true:false:ABANDONED');
UPDATE horsies_workers SET dead_at = greatest(now(), alive_at) WHERE worker_id = 1;

SELECT rl_expect('begin: a request of another target', horsies_begin_line_migration(4), 'OTHER_TARGET');
SELECT rl_expect_sqlstate('begin: line 0', $q$SELECT horsies_begin_line_migration(0)$q$, '22023');
SELECT rl_expect('begin: the requested target starts the migrations once no live worker remains',
    horsies_begin_line_migration(3), 'MIGRATING');
SELECT rl_expect('begin: the transition holds ACCESS EXCLUSIVE on the line table',
    (SELECT count(*)::text FROM pg_locks l
     WHERE l.locktype = 'relation' AND l.relation = 'horsies_release_line'::regclass AND l.pid = pg_backend_pid()
       AND l.mode = 'AccessExclusiveLock' AND l.granted),
    '1');
SELECT rl_expect('state: migrating', rl_state(), 'MIGRATING:2:3:true:true:true:ABANDONED');
SELECT rl_expect('fence stage: migrating from 2 to 3', rl_fence_stage(), 'MIGRATING:2:3');
SELECT rl_expect('fence: migrating admits no line: the settled line and below are advanced, the rest not yet',
    rl_fence(), 'LINE_ADVANCED,LINE_ADVANCED,LINE_NOT_YET_ADVANCED,LINE_NOT_YET_ADVANCED');
SELECT rl_expect_sqlstate('admit write: the drained line is HR001 while migrating',
    $q$SELECT horsies_release_line_admit_write(2, 'rl')$q$, 'HR001');
SELECT rl_expect_sqlstate('admit write: the target line is 55H02 while migrating',
    $q$SELECT horsies_release_line_admit_write(3, 'rl')$q$, '55H02');
SELECT rl_expect('withdraw: a migrating advance is never withdrawn', horsies_withdraw_line_advance(3),
    'MIGRATION_STARTED');
SELECT rl_expect('begin: already migrating', horsies_begin_line_migration(3), 'NOT_REQUESTED');
SELECT rl_expect('request: while migrating',
    (SELECT r.outcome FROM horsies_request_line_advance(2, 3, 'host-a 7 t3') r), 'NOT_SETTLED_AT_FROM');
SELECT rl_expect('settle: another target', horsies_settle_line_advance(4), 'OTHER_TARGET');
SELECT rl_expect_sqlstate('settle: line 0', $q$SELECT horsies_settle_line_advance(0)$q$, '22023');

SELECT rl_expect('settle: the target settles', horsies_settle_line_advance(3), 'SETTLED');
SELECT rl_expect('state: settled at the target with no advance', rl_state(), 'SETTLED:3:-:false:false:false:ABANDONED');
SELECT rl_expect('fence stage: settled at 3', rl_fence_stage(), 'SETTLED:3:-');
SELECT rl_expect('fence: settled at 3 admits 3 only',
    rl_fence(), 'LINE_ADVANCED,LINE_ADVANCED,ADMITTED,LINE_NOT_YET_ADVANCED');
SELECT rl_expect_sqlstate('admit write: the old line is HR001 after the settle',
    $q$SELECT horsies_release_line_admit_write(2, 'rl')$q$, 'HR001');
SELECT rl_expect('settle: settled', horsies_settle_line_advance(3), 'NOT_MIGRATING');
SELECT rl_expect('begin: settled', horsies_begin_line_migration(4), 'NOT_REQUESTED');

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
-- The abandonment grace of a request and the record of a refused advance migration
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
