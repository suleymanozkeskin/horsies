-- The send in the caller's transaction of migration 1019 on a fresh install: each outcome of horsies_send_in, the
-- fence before every other check, the refusal of a command id that is used already, the answers it records and their
-- expiry, horsies_command_result for each source, horsies_command_answer_cleanup, and the shape of
-- horsies_command_answers. Single-session cases only; the
-- two-session cases (a read before the caller's commit, a rollback, two transactions that send one key) are in
-- sql_tests/send_in_sql.rs. The caller runs the script in one transaction and rolls it back, so statement_timestamp()
-- moves between statements and now() is one instant.
--
-- The release line of the build is build_release_line(); the cases advance the line past it at the end.
--
-- Every check calls sin_expect or sin_expect_sqlstate, which raise on a mismatch with the case label.

------------------------------------------------------------------------------------------------------------------------
-- Fixtures
------------------------------------------------------------------------------------------------------------------------

-- The published provenance reader is rendered by horsies_publish_history_readers. This stand-in answers one history
-- row for the id 00000000-0000-7000-8000-00000000f001 and no row for every other id.
CREATE FUNCTION horsies_task_provenance_staged(p_task_id uuid)
RETURNS TABLE (
    task_id uuid, status text, terminal_at timestamptz, terminalization_kind text, is_workflow_task boolean,
    command_fingerprint_version smallint, command_fingerprint bytea, sent_at timestamptz
)
LANGUAGE sql STABLE AS $$
    SELECT p_task_id, 'COMPLETED'::text, now(), 'COMPLETE'::text, FALSE, 1::smallint, sha256('h'::bytea), now()
    WHERE p_task_id = '00000000-0000-7000-8000-00000000f001'::uuid
$$;

CREATE FUNCTION sin_expect(p_label text, p_actual text, p_expected text) RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    IF p_actual IS DISTINCT FROM p_expected THEN
        RAISE EXCEPTION 'case %: expected %, got %', p_label, p_expected, p_actual;
    END IF;
END
$$;

-- Runs one statement and checks that it fails with the given SQLSTATE. The block rolls back what it wrote.
CREATE FUNCTION sin_expect_sqlstate(p_label text, p_statement text, p_sqlstate text) RETURNS void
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

-- The stored installation id.
CREATE FUNCTION sin_installation() RETURNS uuid LANGUAGE sql STABLE AS $$
    SELECT installation_id FROM horsies_installation
$$;

-- The command id of case number p_case: a UUIDv7-shaped id that no other case uses.
CREATE FUNCTION sin_id(p_case integer) RETURNS uuid LANGUAGE sql IMMUTABLE AS $$
    SELECT ('00000000-0000-7000-8000-' || lpad(to_hex(p_case), 12, '0'))::uuid
$$;

-- One send in the caller's transaction of the task sin.task to q_sin with the fingerprint sha256(p_fingerprint_seed),
-- keyed with the digest sha256(p_key_seed) and a window of one hour when p_key_seed is not NULL. Returns every column
-- of the row as one text: outcome, holder, class key, found installation, stored state, settled line, target line,
-- each '-' when NULL; a holder or a found id is 'stored' when it is the stored installation id.
CREATE FUNCTION sin_send(
    p_line integer, p_installation uuid, p_command uuid, p_class text, p_key_seed text, p_fingerprint_seed text
) RETURNS text LANGUAGE sql AS $$
    SELECT concat_ws(':', s.outcome, COALESCE(s.holder_task_id::text, '-'), COALESCE(s.class_key, '-'),
        CASE
            WHEN s.found_installation_id IS NULL THEN '-'
            WHEN s.found_installation_id = sin_installation() THEN 'stored'
            ELSE s.found_installation_id::text
        END,
        COALESCE(s.stored_state, '-'), COALESCE(s.stored_settled_line::text, '-'),
        COALESCE(s.stored_target_line::text, '-'))
    FROM horsies_send_in(
        p_line, p_installation, p_command, 'sin.task', 'q_sin', 100, '{"x":1}', NULL, 'ISOLATED', p_class, TRUE, 3,
        NULL, now(), 'NOW', NULL, NULL, 1::smallint, sha256(p_fingerprint_seed::bytea),
        CASE WHEN p_key_seed IS NULL THEN 'UNKEYED' ELSE 'KEYED' END,
        CASE WHEN p_key_seed IS NOT NULL THEN sha256(p_key_seed::bytea) END,
        CASE WHEN p_key_seed IS NOT NULL THEN 1::smallint END,
        CASE WHEN p_key_seed IS NOT NULL THEN interval '1 hour' END,
        'NO_CARRIER', NULL, NULL
    ) s
$$;

-- One keyed plain send (horsies_enqueue_task) of sin.task with the given id, fingerprint seed and key seed.
CREATE FUNCTION sin_plain_keyed(p_id uuid, p_fingerprint_seed text, p_key_seed text) RETURNS text LANGUAGE sql AS $$
    SELECT outcome FROM horsies_enqueue_task(
        p_id, 'sin.task', 'q_sin', 100, '{"x":1}', NULL, 'ISOLATED', 'forever', TRUE, 3, NULL,
        now(), 'NOW', NULL, NULL, 1::smallint, sha256(p_fingerprint_seed::bytea),
        'FIRST_RUN', NULL, NULL, 'KEYED', sha256(p_key_seed::bytea), 1::smallint, interval '1 hour', 'FIRST',
        'NO_CARRIER', NULL, NULL, build_release_line()
    )
$$;

-- The answer row of p_command as one text: kind, answer, subject, and the expiry as the interval after recorded_at
-- ('-' for none); 'none' when no row.
CREATE FUNCTION sin_answer(p_command uuid) RETURNS text LANGUAGE sql AS $$
    SELECT COALESCE(
        (SELECT concat_ws(':', a.command_kind, a.answer, COALESCE(a.subject_task_id::text, '-'),
            COALESCE((a.expires_at - a.recorded_at)::text, '-'))
         FROM horsies_command_answers a WHERE a.command_id = p_command),
        'none')
$$;

-- What horsies_command_result answers for p_command, as one text.
CREATE FUNCTION sin_result(p_command uuid) RETURNS text LANGUAGE sql AS $$
    SELECT concat_ws(':', r.source, COALESCE(r.command_kind, '-'), COALESCE(r.answer, '-'),
        COALESCE(r.subject_task_id::text, '-'))
    FROM horsies_command_result(p_command) r
$$;

-- What a send wrote for p_command: task rows, answer rows, and key reservations that name it.
CREATE FUNCTION sin_written(p_command uuid) RETURNS text LANGUAGE sql AS $$
    SELECT concat_ws(':',
        (SELECT count(*) FROM horsies_tasks t WHERE t.id = p_command),
        (SELECT count(*) FROM horsies_command_answers a WHERE a.command_id = p_command),
        (SELECT count(*) FROM horsies_key_reservations r WHERE r.task_id = p_command))
$$;

-- A registered period class and the heartbeat class (the first coverage pass writes them on a real install).
INSERT INTO horsies_retention_classes (class_key, class_kind, retention_days, heartbeat_horizon_hours, created_at)
VALUES ('standard_7d', 'PERIOD', 7, NULL, now()), ('heartbeats', 'HEARTBEAT', NULL, 6, now());

------------------------------------------------------------------------------------------------------------------------
-- ENQUEUED: the task row is the answer
------------------------------------------------------------------------------------------------------------------------

SELECT sin_expect('enqueued: an unkeyed send of a registered class',
    sin_send(build_release_line(), sin_installation(), sin_id(1), 'forever', NULL, 'f1'), 'ENQUEUED:-:-:-:-:-:-');
SELECT sin_expect('enqueued: one PENDING task with the command id, no answer, no reservation',
    sin_written(sin_id(1)) || ':' || (SELECT status FROM horsies_tasks WHERE id = sin_id(1)), '1:0:0:PENDING');
SELECT sin_expect('enqueued: the task row carries the send',
    (SELECT concat_ws(':', task_name, queue_name, retention_class_key, idempotency_key_digest IS NULL, rerun_of_task_id IS NULL)
     FROM horsies_tasks WHERE id = sin_id(1)),
    'sin.task:q_sin:forever:t:t');
SELECT sin_expect('enqueued: the result reads the task', sin_result(sin_id(1)), 'TASK:-:-:-');

SELECT sin_expect('enqueued: a keyed send claims its key for the command',
    sin_send(build_release_line(), sin_installation(), sin_id(2), 'standard_7d', 'k2', 'f2'), 'ENQUEUED:-:-:-:-:-:-');
SELECT sin_expect('enqueued: keyed: the task and its LIVE reservation',
    sin_written(sin_id(2)) || ':' || (SELECT disposition FROM horsies_key_reservations WHERE task_id = sin_id(2)),
    '1:0:1:LIVE');

------------------------------------------------------------------------------------------------------------------------
-- KEY_REPLAYED: the key holds the same command
------------------------------------------------------------------------------------------------------------------------

SELECT sin_expect('replay: a plain keyed send holds the key', sin_plain_keyed(sin_id(3), 'f3', 'k3'), 'INSERTED');
SELECT sin_expect('replay: the same command under the key is KEY_REPLAYED with the holder',
    sin_send(build_release_line(), sin_installation(), sin_id(4), 'forever', 'k3', 'f3'),
    'KEY_REPLAYED:' || sin_id(3) || ':-:-:-:-:-');
SELECT sin_expect('replay: no task and no reservation of the command, one answer',
    sin_written(sin_id(4)), '0:1:0');
SELECT sin_expect('replay: the answer names the holder; the forever class does not expire',
    sin_answer(sin_id(4)), 'TASK_SEND:KEY_REPLAYED:' || sin_id(3) || ':-');
SELECT sin_expect('replay: the result reads the answer',
    sin_result(sin_id(4)), 'ANSWER:TASK_SEND:KEY_REPLAYED:' || sin_id(3));
SELECT sin_expect('replay: a registered period class expires the answer after its period',
    sin_send(build_release_line(), sin_installation(), sin_id(5), 'standard_7d', 'k3', 'f3')
        || '|' || sin_answer(sin_id(5)),
    'KEY_REPLAYED:' || sin_id(3) || ':-:-:-:-:-|TASK_SEND:KEY_REPLAYED:' || sin_id(3) || ':7 days');

------------------------------------------------------------------------------------------------------------------------
-- REFUSED_KEY_CONFLICT: the key holds another command
------------------------------------------------------------------------------------------------------------------------

SELECT sin_expect('conflict: another command under the key is refused with the holder',
    sin_send(build_release_line(), sin_installation(), sin_id(6), 'forever', 'k3', 'other'),
    'REFUSED_KEY_CONFLICT:' || sin_id(3) || ':-:-:-:-:-');
SELECT sin_expect('conflict: no task and no reservation of the command, one answer',
    sin_written(sin_id(6)), '0:1:0');
SELECT sin_expect('conflict: the answer names the holder',
    sin_answer(sin_id(6)), 'TASK_SEND:KEY_CONFLICT:' || sin_id(3) || ':-');
SELECT sin_expect('conflict: the result reads the refusal',
    sin_result(sin_id(6)), 'ANSWER:TASK_SEND:KEY_CONFLICT:' || sin_id(3));
SELECT sin_expect('conflict: the holder keeps its one reservation',
    (SELECT count(*)::text FROM horsies_key_reservations WHERE idempotency_key_digest = sha256('k3'::bytea)), '1');

------------------------------------------------------------------------------------------------------------------------
-- REFUSED_RETENTION_CLASS_NOT_REGISTERED
------------------------------------------------------------------------------------------------------------------------

SELECT sin_expect('class: a class that is not registered is refused with its key',
    sin_send(build_release_line(), sin_installation(), sin_id(7), 'standard_9d', 'k7', 'f7'),
    'REFUSED_RETENTION_CLASS_NOT_REGISTERED:-:standard_9d:-:-:-:-');
SELECT sin_expect('class: no task, no key claimed and no answer', sin_written(sin_id(7)), '0:0:0');
SELECT sin_expect('class: no reservation of the key',
    (SELECT count(*)::text FROM horsies_key_reservations WHERE idempotency_key_digest = sha256('k7'::bytea)), '0');
SELECT sin_expect('class: the refusal is not recorded', sin_answer(sin_id(7)), 'none');
SELECT sin_expect('class: the result reads nothing', sin_result(sin_id(7)), 'NOT_RECORDED:-:-:-');
SELECT sin_expect('class: a refused command',
    sin_send(build_release_line(), sin_installation(), sin_id(15), 'standard_8d', 'k15', 'f15'),
    'REFUSED_RETENTION_CLASS_NOT_REGISTERED:-:standard_8d:-:-:-:-');
INSERT INTO horsies_retention_classes (class_key, class_kind, retention_days, heartbeat_horizon_hours, created_at)
VALUES ('standard_8d', 'PERIOD', 8, NULL, now());
SELECT sin_expect('class: the same command id is sent once the class is registered',
    sin_send(build_release_line(), sin_installation(), sin_id(15), 'standard_8d', 'k15', 'f15'),
    'ENQUEUED:-:-:-:-:-:-');
SELECT sin_expect('class: the command after the class is registered: its task and its key',
    sin_written(sin_id(15)), '1:0:1');

------------------------------------------------------------------------------------------------------------------------
-- OTHER_INSTALLATION
------------------------------------------------------------------------------------------------------------------------

SELECT sin_expect('installation: another id answers with the stored id',
    sin_send(build_release_line(), '00000000-0000-4000-8000-000000000001', sin_id(8), 'forever', 'k8', 'f8'),
    'OTHER_INSTALLATION:-:-:stored:-:-:-');
SELECT sin_expect('installation: nothing is written', sin_written(sin_id(8)), '0:0:0');
SELECT sin_expect('installation: no reservation of the key',
    (SELECT count(*)::text FROM horsies_key_reservations WHERE idempotency_key_digest = sha256('k8'::bytea)), '0');
SELECT sin_expect('installation: OTHER_INSTALLATION is checked before the class',
    sin_send(build_release_line(), '00000000-0000-4000-8000-000000000001', sin_id(8), 'standard_9d', NULL, 'f8'),
    'OTHER_INSTALLATION:-:-:stored:-:-:-');
SELECT sin_expect('installation: OTHER_INSTALLATION is checked before the command id',
    sin_send(build_release_line(), '00000000-0000-4000-8000-000000000001', sin_id(1), 'forever', NULL, 'f1'),
    'OTHER_INSTALLATION:-:-:stored:-:-:-');
CREATE TEMPORARY TABLE sin_saved_installation AS SELECT * FROM horsies_installation;
DELETE FROM horsies_installation;
SELECT sin_expect('installation: no row answers with no found id',
    sin_send(build_release_line(), (SELECT installation_id FROM sin_saved_installation), sin_id(9), 'forever', NULL,
        'f9'),
    'OTHER_INSTALLATION:-:-:-:-:-:-');
SELECT sin_expect('installation: no row: nothing is written', sin_written(sin_id(9)), '0:0:0');
INSERT INTO horsies_installation SELECT * FROM sin_saved_installation;

------------------------------------------------------------------------------------------------------------------------
-- Argument checks after the fence
------------------------------------------------------------------------------------------------------------------------

SELECT sin_expect_sqlstate('arguments: no installation id',
    $q$SELECT sin_send(build_release_line(), NULL, sin_id(10), 'forever', NULL, 'f10')$q$, '22023');
SELECT sin_expect_sqlstate('arguments: no command id',
    $q$SELECT sin_send(build_release_line(), sin_installation(), NULL, 'forever', NULL, 'f10')$q$, '22023');
SELECT sin_expect_sqlstate('arguments: no class key',
    $q$SELECT sin_send(build_release_line(), sin_installation(), sin_id(10), NULL, NULL, 'f10')$q$, '22023');
SELECT sin_expect_sqlstate('arguments: a class key that is not registered and has no task class form',
    $q$SELECT sin_send(build_release_line(), sin_installation(), sin_id(10), 'weekly', NULL, 'f10')$q$, '22023');
SELECT sin_expect_sqlstate('arguments: a period above 1825 days has no task class form',
    $q$SELECT sin_send(build_release_line(), sin_installation(), sin_id(10), 'standard_1826d', NULL, 'f10')$q$,
    '22023');
SELECT sin_expect_sqlstate('arguments: the heartbeat class is not a task class',
    $q$SELECT sin_send(build_release_line(), sin_installation(), sin_id(10), 'heartbeats', 'k10', 'f10')$q$,
    '22023');
SELECT sin_expect_sqlstate('arguments: line 0', $q$SELECT sin_send(0, NULL, NULL, NULL, NULL, 'f10')$q$, '22023');
SELECT sin_expect_sqlstate('arguments: the checks of horsies_enqueue_task apply',
    $q$SELECT * FROM horsies_send_in(build_release_line(), sin_installation(), sin_id(10), 'sin.task', 'q_sin', 100,
        '{}', NULL, 'ISOLATED', 'forever', TRUE, 3, NULL, now(), 'LATER', NULL, NULL, 1::smallint,
        sha256('f10'::bytea), 'UNKEYED', NULL, NULL, NULL, 'NO_CARRIER', NULL, NULL)$q$,
    '22023');
SELECT sin_expect('arguments: a refused call writes nothing', sin_written(sin_id(10)), '0:0:0');

------------------------------------------------------------------------------------------------------------------------
-- A command id that a task or an answer holds already is a defect: 23505, before any write
------------------------------------------------------------------------------------------------------------------------

SELECT sin_expect_sqlstate('reuse: the id of an enqueued command',
    $q$SELECT sin_send(build_release_line(), sin_installation(), sin_id(1), 'forever', NULL, 'f1')$q$, '23505');
SELECT sin_expect_sqlstate('reuse: the id of a plain task with another command',
    $q$SELECT sin_send(build_release_line(), sin_installation(), sin_id(3), 'forever', NULL, 'other')$q$, '23505');
SELECT sin_expect_sqlstate('reuse: an answered command id answered again',
    $q$SELECT sin_send(build_release_line(), sin_installation(), sin_id(6), 'forever', 'k3', 'other')$q$, '23505');
SELECT sin_expect_sqlstate('reuse: the id of a live task, with a class that is not registered',
    $q$SELECT sin_send(build_release_line(), sin_installation(), sin_id(1), 'standard_9d', NULL, 'f1')$q$, '23505');
SELECT sin_expect_sqlstate('reuse: the id of an answer, with a registered class and no key',
    $q$SELECT sin_send(build_release_line(), sin_installation(), sin_id(4), 'forever', NULL, 'f4')$q$, '23505');
SELECT sin_expect_sqlstate('reuse: the id of a task in history',
    $q$SELECT sin_send(build_release_line(), sin_installation(), '00000000-0000-7000-8000-00000000f001', 'forever',
        NULL, 'h')$q$,
    '23505');
SELECT sin_expect('reuse: a refused reuse writes nothing',
    sin_written(sin_id(1)) || '/' || sin_written(sin_id(4)) || '/'
        || sin_written('00000000-0000-7000-8000-00000000f001'),
    '1:0:0/0:1:0/0:0:0');

------------------------------------------------------------------------------------------------------------------------
-- horsies_command_result
------------------------------------------------------------------------------------------------------------------------

SELECT sin_expect_sqlstate('result: no command id', $q$SELECT * FROM horsies_command_result(NULL)$q$, '22023');
SELECT sin_expect('result: an id that no source holds is not recorded',
    sin_result(sin_id(99)), 'NOT_RECORDED:-:-:-');
SELECT sin_expect('result: a task in history is the answer',
    sin_result('00000000-0000-7000-8000-00000000f001'), 'TASK:-:-:-');
INSERT INTO horsies_command_answers (command_id, command_kind, answer, subject_task_id, recorded_at, expires_at)
VALUES (sin_id(11), 'TASK_SEND', 'KEY_REPLAYED', sin_id(3), now() - interval '2 days', now() - interval '1 day');
SELECT sin_expect('result: an answer past its expiry is not recorded, before the cleanup deletes it',
    sin_result(sin_id(11)), 'NOT_RECORDED:-:-:-');
SELECT sin_expect_sqlstate('reuse: the id of an expired answer that the cleanup has not deleted',
    $q$SELECT sin_send(build_release_line(), sin_installation(), sin_id(11), 'forever', NULL, 'f11')$q$, '23505');
INSERT INTO horsies_command_answers (command_id, command_kind, answer, subject_task_id, recorded_at, expires_at)
VALUES (sin_id(12), 'TASK_SEND', 'KEY_CONFLICT', sin_id(3), now() - interval '1 day', now() + interval '1 day');
SELECT sin_expect('result: an answer before its expiry is read',
    sin_result(sin_id(12)), 'ANSWER:TASK_SEND:KEY_CONFLICT:' || sin_id(3));
-- An answer row and a task with one id: horsies_send_in never writes both (the command id check), so the case writes
-- the answer row by hand, and deletes it after the check.
INSERT INTO horsies_command_answers (command_id, command_kind, answer, subject_task_id, recorded_at, expires_at)
VALUES (sin_id(1), 'TASK_SEND', 'KEY_REPLAYED', sin_id(3), now(), NULL);
SELECT sin_expect('result: the answer row is read before the task',
    sin_result(sin_id(1)), 'ANSWER:TASK_SEND:KEY_REPLAYED:' || sin_id(3));
DELETE FROM horsies_command_answers WHERE command_id = sin_id(1);

------------------------------------------------------------------------------------------------------------------------
-- horsies_command_answer_cleanup
------------------------------------------------------------------------------------------------------------------------

SELECT sin_expect_sqlstate('cleanup: a batch of 0', $q$SELECT horsies_command_answer_cleanup(0)$q$, '22023');
SELECT sin_expect_sqlstate('cleanup: no batch size', $q$SELECT horsies_command_answer_cleanup(NULL)$q$, '22023');
INSERT INTO horsies_command_answers (command_id, command_kind, answer, subject_task_id, recorded_at, expires_at)
VALUES (sin_id(13), 'TASK_SEND', 'KEY_REPLAYED', sin_id(3), now() - interval '3 days', now() - interval '2 days');
SELECT sin_expect('cleanup: one batch of 1 deletes the oldest expired answer', horsies_command_answer_cleanup(1)::text,
    '1');
SELECT sin_expect('cleanup: the oldest expiry went first', sin_written(sin_id(13)) || '/' || sin_written(sin_id(11)),
    '0:0:0/0:1:0');
SELECT sin_expect('cleanup: the next call deletes the other expired answer', horsies_command_answer_cleanup(10)::text,
    '1');
SELECT sin_expect('cleanup: no expired answer is left', horsies_command_answer_cleanup(10)::text, '0');
SELECT sin_expect('cleanup: unexpired answers and answers with no expiry stay',
    concat_ws(',', sin_written(sin_id(12)), sin_written(sin_id(4)), sin_written(sin_id(5)), sin_written(sin_id(6))),
    '0:1:0,0:1:0,0:1:0,0:1:0');

------------------------------------------------------------------------------------------------------------------------
-- The shape of horsies_command_answers
------------------------------------------------------------------------------------------------------------------------

SELECT sin_expect_sqlstate('table: a key answer names its subject',
    $q$INSERT INTO horsies_command_answers VALUES (sin_id(20), 'TASK_SEND', 'KEY_REPLAYED', NULL, now(), NULL)$q$,
    '23514');
SELECT sin_expect_sqlstate('table: a class that is not registered has no stored answer',
    $q$INSERT INTO horsies_command_answers VALUES (sin_id(20), 'TASK_SEND', 'RETENTION_CLASS_NOT_REGISTERED',
        sin_id(3), now(), NULL)$q$,
    '23514');
SELECT sin_expect_sqlstate('table: an unknown answer',
    $q$INSERT INTO horsies_command_answers VALUES (sin_id(20), 'TASK_SEND', 'ENQUEUED', sin_id(3), now(), NULL)$q$,
    '23514');
SELECT sin_expect_sqlstate('table: an unknown kind',
    $q$INSERT INTO horsies_command_answers VALUES (sin_id(20), 'RUN_START', 'KEY_REPLAYED', sin_id(3), now(), NULL)$q$,
    '23514');
SELECT sin_expect_sqlstate('table: an expiry not after the record',
    $q$INSERT INTO horsies_command_answers VALUES (sin_id(20), 'TASK_SEND', 'KEY_REPLAYED', sin_id(3), now(), now())$q$,
    '23514');
SELECT sin_expect_sqlstate('table: one answer per command',
    $q$INSERT INTO horsies_command_answers VALUES (sin_id(4), 'TASK_SEND', 'KEY_REPLAYED', sin_id(3), now(), NULL)$q$,
    '23505');

------------------------------------------------------------------------------------------------------------------------
-- The fence, before every other check
------------------------------------------------------------------------------------------------------------------------

SELECT sin_expect('line: a newer line is not yet advanced, with the stored line',
    sin_send(build_release_line() + 1, sin_installation(), sin_id(30), 'forever', 'k30', 'f30'),
    'RELEASE_LINE_NOT_YET_ADVANCED:-:-:-:SETTLED:' || build_release_line() || ':-');
SELECT sin_expect('line: not yet advanced writes nothing', sin_written(sin_id(30)), '0:0:0');
SELECT sin_expect('line: the fence answers before the installation, the class and every other argument',
    (SELECT concat_ws(':', s.outcome, COALESCE(s.found_installation_id::text, '-'), COALESCE(s.class_key, '-'))
     FROM horsies_send_in(build_release_line() + 1, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
        NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL) s),
    'RELEASE_LINE_NOT_YET_ADVANCED:-:-');
SELECT sin_expect('line: the fence answers before a wrong installation and a class that is not registered',
    sin_send(build_release_line() + 1, '00000000-0000-4000-8000-000000000001', sin_id(31), 'standard_9d', NULL, 'f31'),
    'RELEASE_LINE_NOT_YET_ADVANCED:-:-:-:SETTLED:' || build_release_line() || ':-');
SELECT sin_expect('line: a refusal of the fence writes nothing', sin_written(sin_id(31)), '0:0:0');

-- The advance past the line of the build: request, the start of the migrations, the settle.
SET LOCAL lock_timeout = '5s';
SELECT sin_expect('advance: requested',
    (SELECT outcome FROM horsies_request_line_advance(build_release_line(), build_release_line() + 1, 'sin test')),
    'REQUESTED');
SELECT sin_expect('advance requested: the settled line still sends',
    sin_send(build_release_line(), sin_installation(), sin_id(32), 'forever', NULL, 'f32'), 'ENQUEUED:-:-:-:-:-:-');
SELECT sin_expect('advance: migrating', horsies_begin_line_migration(build_release_line() + 1), 'MIGRATING');
SELECT sin_expect('migrating: the build line (the source of the advance) is advanced, with the stored advance',
    sin_send(build_release_line(), sin_installation(), sin_id(33), 'forever', 'k33', 'f33'),
    'RELEASE_LINE_ADVANCED:-:-:-:MIGRATING:' || build_release_line() || ':' || (build_release_line() + 1));
SELECT sin_expect('migrating: nothing is written', sin_written(sin_id(33)), '0:0:0');
SELECT sin_expect('migrating: the target line is not yet advanced, with the stored advance',
    sin_send(build_release_line() + 1, sin_installation(), sin_id(37), 'forever', 'k37', 'f37'),
    'RELEASE_LINE_NOT_YET_ADVANCED:-:-:-:MIGRATING:' || build_release_line() || ':' || (build_release_line() + 1));
SELECT sin_expect('migrating: the target line writes nothing', sin_written(sin_id(37)), '0:0:0');
SELECT sin_expect('advance: settled', horsies_settle_line_advance(build_release_line() + 1), 'SETTLED');
SELECT sin_expect('advanced: the build line is advanced, with the stored line',
    sin_send(build_release_line(), sin_installation(), sin_id(34), 'forever', 'k34', 'f34'),
    'RELEASE_LINE_ADVANCED:-:-:-:SETTLED:' || (build_release_line() + 1) || ':-');
SELECT sin_expect('advanced: nothing is written', sin_written(sin_id(34)), '0:0:0');
SELECT sin_expect('advanced: no reservation of the key',
    (SELECT count(*)::text FROM horsies_key_reservations WHERE idempotency_key_digest = sha256('k34'::bytea)), '0');
SELECT sin_expect('advanced: the fence answers before a wrong installation, a NULL command and a class that is not '
    || 'registered',
    sin_send(build_release_line(), '00000000-0000-4000-8000-000000000001', NULL, 'standard_9d', 'k35', 'f35'),
    'RELEASE_LINE_ADVANCED:-:-:-:SETTLED:' || (build_release_line() + 1) || ':-');
SELECT sin_expect('advanced: the new line sends',
    sin_send(build_release_line() + 1, sin_installation(), sin_id(36), 'forever', NULL, 'f36'), 'ENQUEUED:-:-:-:-:-:-');
