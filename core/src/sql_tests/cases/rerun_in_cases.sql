-- The rerun in the caller's transaction of migration 1021 on a fresh install: each outcome of horsies_rerun_in_read,
-- horsies_rerun_in and horsies_rerun_in_refusal, the fence before every other check, the refusal of a command id that
-- is used already, the answers of kind TASK_RERUN with their details and their expiry, horsies_rerun_command_result
-- for each source, and the answer shape CHECK of horsies_command_answers. Single-session cases only. The caller runs
-- the script in one transaction and rolls it back.
--
-- The release line of the build is build_release_line(); the cases advance the line past it at the end.
--
-- Every check calls rin_expect or rin_expect_sqlstate, which raise on a mismatch with the case label.

------------------------------------------------------------------------------------------------------------------------
-- Fixtures
------------------------------------------------------------------------------------------------------------------------

-- The published readers are rendered by horsies_publish_history_readers. These stand-ins hold no history row: the
-- provenance reader answers no row, and the detail reader answers LIVE for a live task and no row otherwise.
CREATE FUNCTION horsies_task_provenance_staged(p_task_id uuid)
RETURNS TABLE (
    task_id uuid, status text, terminal_at timestamptz, terminalization_kind text, is_workflow_task boolean,
    command_fingerprint_version smallint, command_fingerprint bytea, sent_at timestamptz
)
LANGUAGE sql STABLE AS $$
    SELECT NULL::uuid, NULL::text, NULL::timestamptz, NULL::text, NULL::boolean, NULL::smallint, NULL::bytea,
        NULL::timestamptz
    WHERE FALSE
$$;

CREATE FUNCTION horsies_task_detail_staged(p_task_id uuid)
RETURNS TABLE (location text, task_row horsies_task_history)
LANGUAGE sql STABLE AS $$
    SELECT 'LIVE'::text, NULL::horsies_task_history
    WHERE EXISTS (SELECT 1 FROM horsies_tasks t WHERE t.id = p_task_id)
$$;

CREATE FUNCTION rin_expect(p_label text, p_actual text, p_expected text) RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    IF p_actual IS DISTINCT FROM p_expected THEN
        RAISE EXCEPTION 'case %: expected %, got %', p_label, p_expected, p_actual;
    END IF;
END
$$;

-- Runs one statement and checks that it fails with the given SQLSTATE. The block rolls back what it wrote.
CREATE FUNCTION rin_expect_sqlstate(p_label text, p_statement text, p_sqlstate text) RETURNS void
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

CREATE FUNCTION rin_installation() RETURNS uuid LANGUAGE sql STABLE AS $$
    SELECT installation_id FROM horsies_installation
$$;

-- The id of case number p_case: a UUIDv7-shaped id that no other case uses.
CREATE FUNCTION rin_id(p_case integer) RETURNS uuid LANGUAGE sql IMMUTABLE AS $$
    SELECT ('00000000-0000-7000-8000-' || lpad(to_hex(p_case), 12, '0'))::uuid
$$;

-- The read of the source p_source: outcome, found installation ('stored' for the stored id), stored state, settled
-- line, target line, class_registered, location, absence reason; each '-' when NULL.
CREATE FUNCTION rin_read(p_line integer, p_installation uuid, p_source uuid, p_class text) RETURNS text
LANGUAGE sql AS $$
    SELECT concat_ws(':', r.outcome,
        CASE
            WHEN r.found_installation_id IS NULL THEN '-'
            WHEN r.found_installation_id = rin_installation() THEN 'stored'
            ELSE r.found_installation_id::text
        END,
        COALESCE(r.stored_state, '-'), COALESCE(r.stored_settled_line::text, '-'),
        COALESCE(r.stored_target_line::text, '-'), COALESCE(r.class_registered::text, '-'),
        COALESCE(r.location, '-'), COALESCE(r.absence_reason, '-'))
    FROM horsies_rerun_in_read(p_line, p_installation, p_source, p_class) r
$$;

-- The rerun of the source p_source as the command p_command with the fingerprint sha256(p_fingerprint_seed), keyed
-- with sha256(p_key_seed) and a window of one hour when p_key_seed is not NULL. Returns every column of the row:
-- outcome, subject, class key, found installation, stored state, settled line, target line; each '-' when NULL.
CREATE FUNCTION rin_rerun(
    p_line integer, p_installation uuid, p_command uuid, p_class text, p_source uuid, p_key_seed text,
    p_fingerprint_seed text
) RETURNS text LANGUAGE sql AS $$
    SELECT concat_ws(':', r.outcome, COALESCE(r.subject_task_id::text, '-'), COALESCE(r.class_key, '-'),
        CASE
            WHEN r.found_installation_id IS NULL THEN '-'
            WHEN r.found_installation_id = rin_installation() THEN 'stored'
            ELSE r.found_installation_id::text
        END,
        COALESCE(r.stored_state, '-'), COALESCE(r.stored_settled_line::text, '-'),
        COALESCE(r.stored_target_line::text, '-'))
    FROM horsies_rerun_in(
        p_line, p_installation, p_command, 'rin.task', 'q_rin', 100, '{"x":1}', NULL, 'ISOLATED', p_class, TRUE, 3,
        NULL, now(), 1::smallint, sha256(p_fingerprint_seed::bytea), p_source, p_source,
        CASE WHEN p_key_seed IS NULL THEN 'UNKEYED' ELSE 'KEYED' END,
        CASE WHEN p_key_seed IS NOT NULL THEN sha256(p_key_seed::bytea) END,
        CASE WHEN p_key_seed IS NOT NULL THEN 1::smallint END,
        CASE WHEN p_key_seed IS NOT NULL THEN interval '1 hour' END,
        'NO_CARRIER', NULL, NULL
    ) r
$$;

-- The recorded refusal p_answer with p_detail of the source p_source as the command p_command. Returns the columns of
-- the row as rin_rerun does.
CREATE FUNCTION rin_refuse(
    p_line integer, p_installation uuid, p_command uuid, p_class text, p_source uuid, p_answer text, p_detail text
) RETURNS text LANGUAGE sql AS $$
    SELECT concat_ws(':', r.outcome, COALESCE(r.subject_task_id::text, '-'), COALESCE(r.class_key, '-'),
        CASE
            WHEN r.found_installation_id IS NULL THEN '-'
            WHEN r.found_installation_id = rin_installation() THEN 'stored'
            ELSE r.found_installation_id::text
        END,
        COALESCE(r.stored_state, '-'), COALESCE(r.stored_settled_line::text, '-'),
        COALESCE(r.stored_target_line::text, '-'))
    FROM horsies_rerun_in_refusal(p_line, p_installation, p_command, p_class, p_source, p_answer, p_detail) r
$$;

-- The answer row of p_command: kind, answer, subject, detail, source, and the expiry as the interval after
-- recorded_at ('-' for none); 'none' when no row.
CREATE FUNCTION rin_answer(p_command uuid) RETURNS text LANGUAGE sql AS $$
    SELECT COALESCE(
        (SELECT concat_ws(':', a.command_kind, a.answer, COALESCE(a.subject_task_id::text, '-'),
            COALESCE(a.answer_detail, '-'), COALESCE(a.source_task_id::text, '-'),
            COALESCE((a.expires_at - a.recorded_at)::text, '-'))
         FROM horsies_command_answers a WHERE a.command_id = p_command),
        'none')
$$;

-- What horsies_rerun_command_result answers for p_command, as one text.
CREATE FUNCTION rin_result(p_command uuid) RETURNS text LANGUAGE sql AS $$
    SELECT concat_ws(':', r.source, COALESCE(r.command_kind, '-'), COALESCE(r.answer, '-'),
        COALESCE(r.subject_task_id::text, '-'), COALESCE(r.answer_detail, '-'), COALESCE(r.source_task_id::text, '-'),
        COALESCE(r.rerun_of_task_id::text, '-'), COALESCE(r.rerun_root_task_id::text, '-'))
    FROM horsies_rerun_command_result(p_command) r
$$;

-- What a rerun wrote for p_command: task rows, answer rows, and key reservations that name it.
CREATE FUNCTION rin_written(p_command uuid) RETURNS text LANGUAGE sql AS $$
    SELECT concat_ws(':',
        (SELECT count(*) FROM horsies_tasks t WHERE t.id = p_command),
        (SELECT count(*) FROM horsies_command_answers a WHERE a.command_id = p_command),
        (SELECT count(*) FROM horsies_key_reservations r WHERE r.task_id = p_command))
$$;

-- A registered period class (the first coverage pass writes it on a real install), and one live task, the source of
-- the cases that read a live source.
INSERT INTO horsies_retention_classes (class_key, class_kind, retention_days, heartbeat_horizon_hours, created_at)
VALUES ('standard_7d', 'PERIOD', 7, NULL, now());

SELECT rin_expect('fixture: the live source',
    (SELECT outcome FROM horsies_enqueue_task(
        rin_id(900), 'rin.task', 'q_rin', 100, '{"x":1}', NULL, 'ISOLATED', 'forever', TRUE, 3, NULL,
        now(), 'NOW', NULL, NULL, 1::smallint, sha256('live'::bytea),
        'FIRST_RUN', NULL, NULL, 'UNKEYED', NULL, NULL, NULL, 'FIRST', 'NO_CARRIER', NULL, NULL, build_release_line()
    )),
    'INSERTED');

------------------------------------------------------------------------------------------------------------------------
-- horsies_rerun_in_read
------------------------------------------------------------------------------------------------------------------------

SELECT rin_expect('read: a live source',
    rin_read(build_release_line(), rin_installation(), rin_id(900), 'forever'),
    'SOURCE_READ:-:-:-:-:true:LIVE:-');
SELECT rin_expect('read: an absent source carries its reason',
    rin_read(build_release_line(), rin_installation(), rin_id(901), 'forever'),
    'SOURCE_READ:-:-:-:-:true:ABSENT:WITHIN_RETAINED_HISTORY');
SELECT rin_expect('read: a class that is not registered',
    rin_read(build_release_line(), rin_installation(), rin_id(901), 'standard_9d'),
    'SOURCE_READ:-:-:-:-:false:ABSENT:WITHIN_RETAINED_HISTORY');
SELECT rin_expect('read: another installation, before the source read',
    rin_read(build_release_line(), '00000000-0000-4000-8000-000000000001', rin_id(900), 'forever'),
    'OTHER_INSTALLATION:stored:-:-:-:-:-:-');
SELECT rin_expect('read: the fence answers before the installation and every other argument',
    rin_read(build_release_line() + 1, NULL, NULL, NULL),
    'RELEASE_LINE_NOT_YET_ADVANCED:-:SETTLED:' || build_release_line() || ':-:-:-:-');
SELECT rin_expect_sqlstate('read: a NULL source after the fence',
    $q$SELECT * FROM horsies_rerun_in_read(build_release_line(), rin_installation(), NULL, 'forever')$q$, '22023');

------------------------------------------------------------------------------------------------------------------------
-- horsies_rerun_in
------------------------------------------------------------------------------------------------------------------------

SELECT rin_expect('rerun: ENQUEUED, the task row is the answer',
    rin_rerun(build_release_line(), rin_installation(), rin_id(1), 'standard_7d', rin_id(900), NULL, 'f1'),
    'ENQUEUED:-:-:-:-:-:-');
SELECT rin_expect('rerun: the task carries the lineage',
    (SELECT concat_ws(':', t.status, t.rerun_of_task_id = rin_id(900), t.rerun_root_task_id = rin_id(900))
     FROM horsies_tasks t WHERE t.id = rin_id(1)),
    'PENDING:t:t');
SELECT rin_expect('rerun: no answer row for ENQUEUED', rin_answer(rin_id(1)), 'none');
SELECT rin_expect('rerun: the result is the task with its lineage', rin_result(rin_id(1)),
    'TASK:-:-:-:-:-:' || rin_id(900) || ':' || rin_id(900));

SELECT rin_expect('rerun: a keyed first rerun',
    rin_rerun(build_release_line(), rin_installation(), rin_id(2), 'standard_7d', rin_id(900), 'k2', 'f2'),
    'ENQUEUED:-:-:-:-:-:-');
SELECT rin_expect('rerun: KEY_REPLAYED with the same command names the first task',
    rin_rerun(build_release_line(), rin_installation(), rin_id(3), 'standard_7d', rin_id(900), 'k2', 'f2'),
    'KEY_REPLAYED:' || rin_id(2) || ':-:-:-:-:-');
SELECT rin_expect('rerun: the replay is recorded as TASK_RERUN, expiring with the class', rin_answer(rin_id(3)),
    'TASK_RERUN:KEY_REPLAYED:' || rin_id(2) || ':-:' || rin_id(900) || ':7 days');
SELECT rin_expect('rerun: the replay wrote no task and no reservation', rin_written(rin_id(3)), '0:1:0');
SELECT rin_expect('rerun: REFUSED_KEY_CONFLICT with another command names the holder',
    rin_rerun(build_release_line(), rin_installation(), rin_id(4), 'forever', rin_id(900), 'k2', 'other'),
    'REFUSED_KEY_CONFLICT:' || rin_id(2) || ':-:-:-:-:-');
SELECT rin_expect('rerun: the conflict is recorded with no expiry for forever', rin_answer(rin_id(4)),
    'TASK_RERUN:KEY_CONFLICT:' || rin_id(2) || ':-:' || rin_id(900) || ':-');
SELECT rin_expect('rerun: the result of the conflict', rin_result(rin_id(4)),
    'ANSWER:TASK_RERUN:KEY_CONFLICT:' || rin_id(2) || ':-:' || rin_id(900) || ':-:-');

SELECT rin_expect('rerun: a class that is not registered writes nothing',
    rin_rerun(build_release_line(), rin_installation(), rin_id(5), 'standard_9d', rin_id(900), 'k5', 'f5'),
    'REFUSED_RETENTION_CLASS_NOT_REGISTERED:-:standard_9d:-:-:-:-');
SELECT rin_expect('rerun: the unregistered class wrote nothing', rin_written(rin_id(5)), '0:0:0');
SELECT rin_expect('rerun: the unregistered class is not recorded', rin_result(rin_id(5)),
    'NOT_RECORDED:-:-:-:-:-:-:-');
SELECT rin_expect('rerun: another installation writes nothing',
    rin_rerun(build_release_line(), '00000000-0000-4000-8000-000000000001', rin_id(6), 'forever', rin_id(900), NULL,
        'f6'),
    'OTHER_INSTALLATION:-:-:stored:-:-:-');
SELECT rin_expect('rerun: the other installation wrote nothing', rin_written(rin_id(6)), '0:0:0');
SELECT rin_expect_sqlstate('rerun: a command id that a task holds is refused',
    $q$SELECT rin_rerun(build_release_line(), rin_installation(), rin_id(1), 'forever', rin_id(900), NULL, 'f7')$q$,
    '23505');
SELECT rin_expect_sqlstate('rerun: a command id that an answer holds is refused',
    $q$SELECT rin_rerun(build_release_line(), rin_installation(), rin_id(3), 'forever', rin_id(900), NULL, 'f8')$q$,
    '23505');

------------------------------------------------------------------------------------------------------------------------
-- horsies_rerun_in_refusal
------------------------------------------------------------------------------------------------------------------------

SELECT rin_expect('refusal: SOURCE_LIVE is recorded',
    rin_refuse(build_release_line(), rin_installation(), rin_id(10), 'standard_7d', rin_id(900), 'SOURCE_LIVE', NULL),
    'REFUSAL_RECORDED:-:-:-:-:-:-');
SELECT rin_expect('refusal: SOURCE_LIVE names the source, no subject, and expires with the class',
    rin_answer(rin_id(10)), 'TASK_RERUN:SOURCE_LIVE:-:-:' || rin_id(900) || ':7 days');
SELECT rin_expect('refusal: the result of SOURCE_LIVE', rin_result(rin_id(10)),
    'ANSWER:TASK_RERUN:SOURCE_LIVE:-:-:' || rin_id(900) || ':-:-');
SELECT rin_expect('refusal: SOURCE_ABSENT with its reason',
    rin_refuse(build_release_line(), rin_installation(), rin_id(11), 'forever', rin_id(901), 'SOURCE_ABSENT',
        'NOT_CLASSIFIED'),
    'REFUSAL_RECORDED:-:-:-:-:-:-');
SELECT rin_expect('refusal: the result of SOURCE_ABSENT carries the reason', rin_result(rin_id(11)),
    'ANSWER:TASK_RERUN:SOURCE_ABSENT:-:NOT_CLASSIFIED:' || rin_id(901) || ':-:-');
SELECT rin_expect('refusal: NOT_ELIGIBLE with its reason',
    rin_refuse(build_release_line(), rin_installation(), rin_id(12), 'forever', rin_id(901), 'NOT_ELIGIBLE',
        'WORKFLOW_TASK'),
    'REFUSAL_RECORDED:-:-:-:-:-:-');
SELECT rin_expect('refusal: SOURCE_CORRUPT with its detail',
    rin_refuse(build_release_line(), rin_installation(), rin_id(13), 'forever', rin_id(901), 'SOURCE_CORRUPT',
        'a detail'),
    'REFUSAL_RECORDED:-:-:-:-:-:-');
SELECT rin_expect('refusal: INPUT_UNAVAILABLE with its disposition',
    rin_refuse(build_release_line(), rin_installation(), rin_id(14), 'forever', rin_id(901), 'INPUT_UNAVAILABLE',
        'DECLINED_BY_POLICY'),
    'REFUSAL_RECORDED:-:-:-:-:-:-');
SELECT rin_expect('refusal: INPUT_CORRUPT with its detail',
    rin_refuse(build_release_line(), rin_installation(), rin_id(15), 'forever', rin_id(901), 'INPUT_CORRUPT',
        'digest mismatch'),
    'REFUSAL_RECORDED:-:-:-:-:-:-');
SELECT rin_expect('refusal: the details are stored as given',
    concat_ws('|', rin_answer(rin_id(12)), rin_answer(rin_id(13)), rin_answer(rin_id(14)), rin_answer(rin_id(15))),
    concat_ws('|',
        'TASK_RERUN:NOT_ELIGIBLE:-:WORKFLOW_TASK:' || rin_id(901) || ':-',
        'TASK_RERUN:SOURCE_CORRUPT:-:a detail:' || rin_id(901) || ':-',
        'TASK_RERUN:INPUT_UNAVAILABLE:-:DECLINED_BY_POLICY:' || rin_id(901) || ':-',
        'TASK_RERUN:INPUT_CORRUPT:-:digest mismatch:' || rin_id(901) || ':-'));
SELECT rin_expect_sqlstate('refusal: a disposition outside the closed set breaks the CHECK',
    $q$SELECT rin_refuse(build_release_line(), rin_installation(), rin_id(24), 'forever', rin_id(901),
        'INPUT_UNAVAILABLE', 'INLINE')$q$,
    '23514');
SELECT rin_expect_sqlstate('refusal: a detail over 1024 bytes breaks the CHECK',
    $q$SELECT rin_refuse(build_release_line(), rin_installation(), rin_id(25), 'forever', rin_id(901),
        'SOURCE_CORRUPT', repeat('x', 1025))$q$,
    '23514');
SELECT rin_expect('refusal: a detail of 1024 bytes is recorded',
    rin_refuse(build_release_line(), rin_installation(), rin_id(26), 'forever', rin_id(901), 'INPUT_CORRUPT',
        repeat('x', 1024)),
    'REFUSAL_RECORDED:-:-:-:-:-:-');
SELECT rin_expect_sqlstate('refusal: an answer that is not a source refusal',
    $q$SELECT rin_refuse(build_release_line(), rin_installation(), rin_id(16), 'forever', rin_id(901), 'KEY_CONFLICT',
        NULL)$q$,
    '22023');
SELECT rin_expect_sqlstate('refusal: a detail that does not fit the answer breaks the CHECK',
    $q$SELECT rin_refuse(build_release_line(), rin_installation(), rin_id(17), 'forever', rin_id(901), 'SOURCE_ABSENT',
        'SOMEWHERE')$q$,
    '23514');
SELECT rin_expect_sqlstate('refusal: SOURCE_LIVE with a detail breaks the CHECK',
    $q$SELECT rin_refuse(build_release_line(), rin_installation(), rin_id(17), 'forever', rin_id(900), 'SOURCE_LIVE',
        'x')$q$,
    '23514');
SELECT rin_expect_sqlstate('refusal: a command id that an answer holds is refused',
    $q$SELECT rin_refuse(build_release_line(), rin_installation(), rin_id(10), 'forever', rin_id(900), 'SOURCE_LIVE',
        NULL)$q$,
    '23505');
SELECT rin_expect('refusal: a class that is not registered writes nothing',
    rin_refuse(build_release_line(), rin_installation(), rin_id(18), 'standard_9d', rin_id(900), 'SOURCE_LIVE', NULL),
    'REFUSED_RETENTION_CLASS_NOT_REGISTERED:-:standard_9d:-:-:-:-');
SELECT rin_expect('refusal: another installation writes nothing',
    rin_refuse(build_release_line(), '00000000-0000-4000-8000-000000000001', rin_id(19), 'forever', rin_id(900),
        'SOURCE_LIVE', NULL),
    'OTHER_INSTALLATION:-:-:stored:-:-:-');
SELECT rin_expect('refusal: nothing written for 18 and 19',
    rin_written(rin_id(18)) || '|' || rin_written(rin_id(19)), '0:0:0|0:0:0');

------------------------------------------------------------------------------------------------------------------------
-- horsies_rerun_command_result and the answer shape
------------------------------------------------------------------------------------------------------------------------

SELECT rin_expect('result: no source holds the id', rin_result(rin_id(20)), 'NOT_RECORDED:-:-:-:-:-:-:-');
SELECT rin_expect('result: a task that is not a rerun has no lineage',
    rin_result(rin_id(900)), 'TASK:-:-:-:-:-:-:-');
UPDATE horsies_command_answers SET recorded_at = now() - interval '8 days', expires_at = now() - interval '1 day'
WHERE command_id = rin_id(10);
SELECT rin_expect('result: an expired answer reads as not recorded', rin_result(rin_id(10)),
    'NOT_RECORDED:-:-:-:-:-:-:-');
SELECT rin_expect_sqlstate('result: a NULL command id',
    $q$SELECT * FROM horsies_rerun_command_result(NULL)$q$, '22023');
SELECT rin_expect_sqlstate('shape: a TASK_SEND answer with a detail',
    $q$INSERT INTO horsies_command_answers (command_id, command_kind, answer, subject_task_id, answer_detail,
        recorded_at, expires_at) VALUES (rin_id(21), 'TASK_SEND', 'KEY_REPLAYED', rin_id(1), 'x', now(), NULL)$q$,
    '23514');
SELECT rin_expect_sqlstate('shape: a TASK_SEND answer of a rerun refusal',
    $q$INSERT INTO horsies_command_answers (command_id, command_kind, answer, subject_task_id, answer_detail,
        recorded_at, expires_at) VALUES (rin_id(22), 'TASK_SEND', 'SOURCE_LIVE', rin_id(1), NULL, now(), NULL)$q$,
    '23514');
SELECT rin_expect_sqlstate('shape: a corrupt source without its detail',
    $q$INSERT INTO horsies_command_answers (command_id, command_kind, answer, subject_task_id, answer_detail,
        source_task_id, recorded_at, expires_at)
        VALUES (rin_id(23), 'TASK_RERUN', 'SOURCE_CORRUPT', NULL, NULL, rin_id(1), now(), NULL)$q$,
    '23514');
SELECT rin_expect_sqlstate('shape: a rerun answer without its source',
    $q$INSERT INTO horsies_command_answers (command_id, command_kind, answer, subject_task_id, answer_detail,
        source_task_id, recorded_at, expires_at)
        VALUES (rin_id(27), 'TASK_RERUN', 'SOURCE_LIVE', NULL, NULL, NULL, now(), NULL)$q$,
    '23514');
SELECT rin_expect_sqlstate('shape: a source refusal with a subject',
    $q$INSERT INTO horsies_command_answers (command_id, command_kind, answer, subject_task_id, answer_detail,
        source_task_id, recorded_at, expires_at)
        VALUES (rin_id(28), 'TASK_RERUN', 'SOURCE_LIVE', rin_id(1), NULL, rin_id(1), now(), NULL)$q$,
    '23514');
SELECT rin_expect_sqlstate('shape: a send answer with a source',
    $q$INSERT INTO horsies_command_answers (command_id, command_kind, answer, subject_task_id, answer_detail,
        source_task_id, recorded_at, expires_at)
        VALUES (rin_id(29), 'TASK_SEND', 'KEY_REPLAYED', rin_id(1), NULL, rin_id(1), now(), NULL)$q$,
    '23514');
SELECT rin_expect('shape: the constraint is validated',
    (SELECT convalidated::text FROM pg_constraint WHERE conname = 'horsies_command_answers_answer_shape'), 'true');

------------------------------------------------------------------------------------------------------------------------
-- The release line
------------------------------------------------------------------------------------------------------------------------

SET LOCAL lock_timeout = '5s';
SELECT rin_expect('advance: requested',
    (SELECT outcome FROM horsies_request_line_advance(build_release_line(), build_release_line() + 1, 'rin test')),
    'REQUESTED');
SELECT rin_expect('advance: migrating', horsies_begin_line_migration(build_release_line() + 1), 'MIGRATING');
SELECT rin_expect('migrating: the read of the build line (the source of the advance) is superseded',
    rin_read(build_release_line(), rin_installation(), rin_id(901), 'forever'),
    'RELEASE_LINE_SUPERSEDED:-:MIGRATING:' || build_release_line() || ':' || (build_release_line() + 1) || ':-:-:-');
SELECT rin_expect('migrating: the rerun of the build line is superseded and writes nothing',
    rin_rerun(build_release_line(), rin_installation(), rin_id(902), 'forever', rin_id(900), 'k902', 'f902'),
    'RELEASE_LINE_SUPERSEDED:-:-:-:MIGRATING:' || build_release_line() || ':' || (build_release_line() + 1));
SELECT rin_expect('advance: settled', horsies_settle_line_advance(build_release_line() + 1), 'SETTLED');
SELECT rin_expect('advanced: the read answers the advance before the installation',
    rin_read(build_release_line(), '00000000-0000-4000-8000-000000000001', rin_id(900), 'forever'),
    'RELEASE_LINE_NEWER:-:SETTLED:' || (build_release_line() + 1) || ':-:-:-:-');
SELECT rin_expect('advanced: the rerun answers the advance and writes nothing',
    rin_rerun(build_release_line(), rin_installation(), rin_id(30), 'forever', rin_id(900), 'k30', 'f30'),
    'RELEASE_LINE_NEWER:-:-:-:SETTLED:' || (build_release_line() + 1) || ':-');
SELECT rin_expect('advanced: the refusal answers the advance and writes nothing',
    rin_refuse(build_release_line(), rin_installation(), rin_id(31), 'forever', rin_id(900), 'SOURCE_LIVE', NULL),
    'RELEASE_LINE_NEWER:-:-:-:SETTLED:' || (build_release_line() + 1) || ':-');
SELECT rin_expect('advanced: nothing written', rin_written(rin_id(30)) || '|' || rin_written(rin_id(31)),
    '0:0:0|0:0:0');
SELECT rin_expect('advanced: the new line reruns',
    rin_rerun(build_release_line() + 1, rin_installation(), rin_id(32), 'forever', rin_id(900), NULL, 'f32'),
    'ENQUEUED:-:-:-:-:-:-');
