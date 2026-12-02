-- horsies schema migration 1021: the rerun of a terminal task in a transaction that the caller owns, as a command.
--
-- The install applies this text after the migration before it in the chain (MIGRATION_SOURCES,
-- core/src/broker/migrations.rs), in one READ COMMITTED transaction with its bookkeeping row. A database that applied
-- an older text of migration 1021 is refused by the checksum.
--
-- A rerun in the caller's transaction runs two statements on the caller's connection, inside the caller's
-- transaction, and the core decides between them:
-- 1. horsies_rerun_in_read: the write fence, the installation check, then the source read of a rerun
--    (horsies_rerun_source_read). It writes nothing.
-- 2. For an eligible source, horsies_rerun_in: the new task with the lineage RERUN, as the command whose id is the id
--    of the new task. For a source that the core refuses (a live, absent or corrupt source, a source that is not
--    eligible, an input that is not available or is corrupt), horsies_rerun_in_refusal: the answer of the command.
-- Each statement proves the write fence and the installation before it reads or writes, and every answer is a
-- returned row, never an SQL error, so the caller's transaction stays usable after a refusal.
--
-- The id of a command is the id of the task that it creates, and it is used once. A rerun that enqueued has its task
-- row as its answer. Every other answer of a rerun is one row of horsies_command_answers of kind TASK_RERUN: a key
-- replay, a key conflict, and each refusal of the source. A rerun whose retention class is not registered writes
-- nothing. A recorded answer never changes; it lives for the retention period of the rerun's class (no expiry for the
-- forever class).
--
-- Changes:
-- - horsies_command_answers: the nullable columns answer_detail (the detail that a rerun refusal carries) and
--   source_task_id (the source task of a rerun command), and the CHECK horsies_command_answers_answer_shape admits
--   the answers of the kind TASK_RERUN. The constraint is dropped
--   and added again under its name as NOT VALID: new rows are checked at once, and no row is scanned. Migration 1022
--   validates it in its own transaction. Every stored row is of kind TASK_SEND with no detail and no source, which
--   the new constraint admits, so the validation cannot fail.
-- - horsies_rerun_in_read: new. The first statement of a rerun in the caller's transaction.
-- - horsies_rerun_in: new. The new task of an eligible source.
-- - horsies_rerun_in_refusal: new. The recorded refusal of a source.
-- - horsies_rerun_command_result: new. The recorded answer of one rerun command, with the lineage of its task.
--
-- Rules of the file, as migration 1000: objects in the current schema, no transaction control. The comment above each
-- function is its contract.
--
-- Locks: the two ADD COLUMN (nullable, no default), DROP CONSTRAINT and ADD CONSTRAINT ... NOT VALID take ACCESS
-- EXCLUSIVE on horsies_command_answers until the migration commits; none of them reads a row, so the lock is held for
-- catalog work only. CREATE FUNCTION locks only its own catalog rows. The migration writes no row.

------------------------------------------------------------------------------------------------------------------------
-- The answers of rerun commands
------------------------------------------------------------------------------------------------------------------------

-- answer_detail: the detail of a rerun refusal; NULL for every other answer. At most 1024 bytes
-- (REFUSAL_DETAIL_MAX_BYTES of the core, which escapes control characters and shortens a longer text before the
-- statement: the bound fires only on a defect of the core).
-- source_task_id: the source task of a rerun command (kind TASK_RERUN); NULL for every other kind.
-- The CHECK, per kind:
-- - TASK_SEND (horsies_send_in): KEY_REPLAYED (subject: the task of the key), KEY_CONFLICT (subject: the holder of
--   the key); no detail, no source.
-- - TASK_RERUN (horsies_rerun_in, horsies_rerun_in_refusal), each with its source:
--   - KEY_REPLAYED: the idempotency key holds the task subject_task_id with the same rerun command; no detail.
--   - KEY_CONFLICT: the key holds the task subject_task_id with another command; no detail.
--   - SOURCE_LIVE: the source is live; no subject, no detail.
--   - SOURCE_ABSENT: no live or history row holds the source; no subject; the detail is the absence reason
--     (PREDATES_RETAINED_HISTORY, WITHIN_RETAINED_HISTORY, NOT_CLASSIFIED).
--   - NOT_ELIGIBLE: the source cannot be rerun; no subject; the detail is the reason (COMPLETED_SOURCE,
--     WORKFLOW_TASK).
--   - INPUT_UNAVAILABLE: the source stores no input envelope; no subject; the detail is its stored disposition
--     (OVER_BOUND, DECLINED_BY_POLICY, NEVER_ELIGIBLE).
--   - SOURCE_CORRUPT: the history row of the source does not decode; no subject; the detail names why.
--   - INPUT_CORRUPT: the stored envelope, its input or its options fail their checks; no subject; the detail names
--     why.
ALTER TABLE horsies_command_answers ADD COLUMN answer_detail text;

ALTER TABLE horsies_command_answers ADD COLUMN source_task_id uuid;

ALTER TABLE horsies_command_answers DROP CONSTRAINT horsies_command_answers_answer_shape;

ALTER TABLE horsies_command_answers ADD CONSTRAINT horsies_command_answers_answer_shape CHECK (
    (answer_detail IS NULL OR octet_length(answer_detail) <= 1024)
    AND (
        (
            command_kind = 'TASK_SEND'
            AND answer IN ('KEY_REPLAYED', 'KEY_CONFLICT')
            AND subject_task_id IS NOT NULL
            AND answer_detail IS NULL
            AND source_task_id IS NULL
        )
        OR (
            command_kind = 'TASK_RERUN'
            AND source_task_id IS NOT NULL
            AND (
                (answer IN ('KEY_REPLAYED', 'KEY_CONFLICT') AND subject_task_id IS NOT NULL AND answer_detail IS NULL)
                OR (
                    subject_task_id IS NULL
                    AND (
                        (answer = 'SOURCE_LIVE' AND answer_detail IS NULL)
                        OR (
                            answer = 'SOURCE_ABSENT'
                            AND answer_detail IN (
                                'PREDATES_RETAINED_HISTORY', 'WITHIN_RETAINED_HISTORY', 'NOT_CLASSIFIED'
                            )
                        )
                        OR (answer = 'NOT_ELIGIBLE' AND answer_detail IN ('COMPLETED_SOURCE', 'WORKFLOW_TASK'))
                        OR (
                            answer = 'INPUT_UNAVAILABLE'
                            AND answer_detail IN ('OVER_BOUND', 'DECLINED_BY_POLICY', 'NEVER_ELIGIBLE')
                        )
                        OR (answer IN ('SOURCE_CORRUPT', 'INPUT_CORRUPT') AND answer_detail IS NOT NULL)
                    )
                )
            )
        )
    )
) NOT VALID;

------------------------------------------------------------------------------------------------------------------------
-- The read of a rerun in the caller's transaction
------------------------------------------------------------------------------------------------------------------------

-- horsies_rerun_in_read: the first statement of a rerun in the transaction of the caller.
--
-- Guarantee, in this order:
-- 1. The write fence (horsies_release_line_fence(p_release_line)) runs before any other check, read or lock.
--    A refusal takes its outcome and its line from the stage that the fence answer was built from
--    (horsies_release_line_fence_stage), never from the row of the caller's snapshot. LINE_ADVANCED returns
--    RELEASE_LINE_SUPERSEDED while the advance away from p_release_line migrates (stage MIGRATING, settled line =
--    p_release_line) and RELEASE_LINE_NEWER otherwise (the database is at a line above p_release_line);
--    LINE_NOT_YET_ADVANCED returns RELEASE_LINE_NOT_YET_ADVANCED. Each carries that stage (stored_state,
--    stored_settled_line, stored_target_line; SETTLED or MIGRATING; all NULL when no line has settled).
--    RELEASE_LINE_NOT_YET_ADVANCED also carries the failure columns of the release line (migration_failed_at,
--    migration_failed_version, migration_failed_sqlstate, migration_failure) when, and only when, the stage is
--    MIGRATING from a line below p_release_line and the row of horsies_release_line in the caller's snapshot is
--    MIGRATING for the same two lines and records a failed advance migration. They are read in the same SELECT as the
--    stage, so one snapshot gives both. In every other case they are NULL: the refusal stands.
-- 2. The installation: the stored id of horsies_installation must be p_installation_id. Another id, or no row,
--    returns OTHER_INSTALLATION with the stored id in found_installation_id (NULL when the table holds no row).
-- 3. SOURCE_READ with the row of horsies_rerun_source_read(p_source_task_id, p_retention_class_key), less its
--    terminalization_kind and terminal_at: the class check of the new task, the recorded client family, the location
--    of the source and, for a history source, its facts.
-- Every column that its outcome does not name is NULL. The function writes nothing, never commits, never rolls back
-- and changes no setting of the session or the transaction.
--
-- Arguments: p_release_line, the reader's release line (1..65535, else 22023 by the fence). p_installation_id,
-- p_source_task_id and p_retention_class_key: each NOT NULL, else 22023 (after the fence).
-- Locks: ACCESS SHARE on horsies_release_line until the caller's transaction ends (the fence): an advance of the line
--   waits for that end, at most the lock_timeout of the advance. Then the locks of horsies_rerun_source_read: ACCESS
--   SHARE on the history leaf of the source until the caller's transaction ends.
-- Snapshot: steps 2 and 3 read in the snapshot of the caller's statement (READ COMMITTED: the start of the statement;
--   REPEATABLE READ or SERIALIZABLE: the snapshot of the caller's transaction). A line answer reads no row: its
--   outcome and its stage come from the bodies of the fence functions as the current catalog holds them, so they name
--   the last transition also when the caller's snapshot is older than it.
-- Precondition: the history readers are published; a missing reader raises 42883 undefined_function.
CREATE FUNCTION horsies_rerun_in_read(
    p_release_line integer,
    p_installation_id uuid,
    p_source_task_id uuid,
    p_retention_class_key text
) RETURNS TABLE(
    outcome text,
    found_installation_id uuid,
    stored_state text,
    stored_settled_line integer,
    stored_target_line integer,
    migration_failed_at timestamp with time zone,
    migration_failed_version bigint,
    migration_failed_sqlstate text,
    migration_failure text,
    class_registered boolean,
    client_family text,
    location text,
    absence_reason text,
    task_id uuid,
    task_name text,
    queue_name text,
    priority integer,
    max_retries integer,
    status text,
    is_workflow_task boolean,
    rerun_root_task_id uuid,
    attempt_archive_version smallint,
    attempt_snapshot bytea,
    attempt_snapshot_digest bytea,
    rerun_input_disposition text,
    rerun_input_version smallint,
    rerun_input_digest bytea,
    rerun_input_inline bytea
)
    LANGUAGE plpgsql VOLATILE
    AS $$
#variable_conflict use_column
DECLARE
    v_fence text;
    v_stage_state text;
    v_stage_settled integer;
    v_stage_target integer;
    v_failed_at timestamptz;
    v_failed_version bigint;
    v_failed_sqlstate text;
    v_failure text;
    v_stored_installation uuid;
BEGIN
    -- 1. The write fence, before any other check.
    v_fence := horsies_release_line_fence(p_release_line);
    IF v_fence IN ('LINE_ADVANCED', 'LINE_NOT_YET_ADVANCED') THEN
        SELECT f.state, f.settled_line, f.target_line,
            r.migration_failed_at, r.migration_failed_version, r.migration_failed_sqlstate, r.migration_failure
        INTO v_stage_state, v_stage_settled, v_stage_target,
            v_failed_at, v_failed_version, v_failed_sqlstate, v_failure
        FROM horsies_release_line_fence_stage() f
        LEFT JOIN horsies_release_line r
            ON f.state = 'MIGRATING' AND f.settled_line < p_release_line
            AND r.only_row AND r.state = 'MIGRATING'
            AND r.settled_line = f.settled_line AND r.target_line = f.target_line;
        RETURN QUERY SELECT
            CASE
                WHEN v_fence = 'LINE_ADVANCED' AND v_stage_state = 'MIGRATING'
                     AND v_stage_settled = p_release_line THEN 'RELEASE_LINE_SUPERSEDED'
                WHEN v_fence = 'LINE_ADVANCED' THEN 'RELEASE_LINE_NEWER'
                ELSE 'RELEASE_LINE_NOT_YET_ADVANCED'
            END::text,
            NULL::uuid, v_stage_state, v_stage_settled, v_stage_target,
            v_failed_at, v_failed_version, v_failed_sqlstate, v_failure,
            NULL::boolean, NULL::text, NULL::text, NULL::text, NULL::uuid, NULL::text, NULL::text, NULL::integer,
            NULL::integer, NULL::text, NULL::boolean, NULL::uuid, NULL::smallint, NULL::bytea, NULL::bytea, NULL::text,
            NULL::smallint, NULL::bytea, NULL::bytea;
        RETURN;
    END IF;
    IF num_nulls(p_installation_id, p_source_task_id, p_retention_class_key) <> 0 THEN
        RAISE EXCEPTION 'horsies_rerun_in_read: the installation id, the source and the class key are required'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;

    -- 2. The installation of the caller's handle.
    SELECT i.installation_id INTO v_stored_installation FROM horsies_installation i WHERE i.only_row;
    IF v_stored_installation IS DISTINCT FROM p_installation_id THEN
        RETURN QUERY SELECT 'OTHER_INSTALLATION'::text, v_stored_installation, NULL::text, NULL::integer,
            NULL::integer, NULL::timestamptz, NULL::bigint, NULL::text, NULL::text,
            NULL::boolean, NULL::text, NULL::text, NULL::text, NULL::uuid, NULL::text, NULL::text, NULL::integer,
            NULL::integer, NULL::text, NULL::boolean, NULL::uuid, NULL::smallint, NULL::bytea, NULL::bytea, NULL::text,
            NULL::smallint, NULL::bytea, NULL::bytea;
        RETURN;
    END IF;

    -- 3. The source read.
    RETURN QUERY SELECT 'SOURCE_READ'::text, NULL::uuid, NULL::text, NULL::integer, NULL::integer,
        NULL::timestamptz, NULL::bigint, NULL::text, NULL::text,
        s.class_registered, s.client_family, s.location, s.absence_reason, s.task_id, s.task_name, s.queue_name,
        s.priority, s.max_retries, s.status, s.is_workflow_task, s.rerun_root_task_id, s.attempt_archive_version,
        s.attempt_snapshot, s.attempt_snapshot_digest, s.rerun_input_disposition, s.rerun_input_version,
        s.rerun_input_digest, s.rerun_input_inline
    FROM horsies_rerun_source_read(p_source_task_id, p_retention_class_key) AS s;
END
$$;

------------------------------------------------------------------------------------------------------------------------
-- The new task of a rerun in the caller's transaction
------------------------------------------------------------------------------------------------------------------------

-- horsies_rerun_in: the new task of a rerun, in the transaction of the caller, as the command p_command_id.
--
-- Guarantee, in this order:
-- 1. The write fence, as horsies_rerun_in_read: RELEASE_LINE_NEWER, RELEASE_LINE_SUPERSEDED or RELEASE_LINE_NOT_YET_ADVANCED with the
--    stage of the fence and, for RELEASE_LINE_NOT_YET_ADVANCED, the failure columns of a recorded failed advance. Nothing
--    is written.
-- 2. The installation, as horsies_rerun_in_read: OTHER_INSTALLATION with found_installation_id. Nothing is written.
-- 3. The command id is new: a row of horsies_tasks, a history row (through the published reader
--    horsies_task_provenance_staged) or a row of horsies_command_answers (expired or not) whose id is p_command_id
--    raises 23505 (unique_violation) before any write, and the caller's transaction is aborted.
-- 4. The retention class p_retention_class_key: a class that the database does not hold returns
--    REFUSED_RETENTION_CLASS_NOT_REGISTERED with class_key and writes nothing (no answer, no task, no key).
-- 5. The rerun: horsies_enqueue_task with the task id p_command_id, start NOW, lineage RERUN of p_rerun_of_task_id
--    with the root p_rerun_root_task_id, and send kind FIRST.
--    - INSERTED returns ENQUEUED: the new PENDING task row is the answer; no answer row is written.
--    - KEY_REPLAY writes the answer KEY_REPLAYED of kind TASK_RERUN (source p_rerun_of_task_id) and returns
--      KEY_REPLAYED, each with the holder in subject_task_id.
--    - KEY_CONFLICT writes the answer KEY_CONFLICT of kind TASK_RERUN (source p_rerun_of_task_id) and returns
--      REFUSED_KEY_CONFLICT, each with the holder in subject_task_id.
--    - SAME_COMMAND, PAYLOAD_MISMATCH and CONFLICT_UNVERIFIABLE: a task with the command id committed after step 3
--      read. The function raises 23505, and the caller's transaction is aborted.
-- - An answer row expires at its recorded_at plus the retention period of the rerun's class, as whole periods of 24
--   hours. The forever class has no expiry.
-- - Every answer is a returned row, so the caller's transaction stays usable. The caller's commit keeps the task or
--   the answer, and the key reservation; a rollback removes them.
-- The function never commits, never rolls back and changes no setting of the session or the transaction.
--
-- Arguments: p_release_line (1..65535, else 22023 by the fence). p_installation_id, p_command_id and
-- p_retention_class_key: each NOT NULL, else 22023 (after the fence). The other arguments are those of
-- horsies_enqueue_task for a rerun, with its checks. Unlike horsies_send_in, a class key that is not registered is
-- not checked for the form of a task class: the clients build it from a retention period (EnqueueRetention), so it
-- always has that form.
-- Locks: ACCESS SHARE on horsies_release_line until the caller's transaction ends (the fence), then the locks of
--   horsies_enqueue_task: a keyed rerun that claims its key holds the new reservation row until the caller's
--   transaction ends; a keyed rerun that replays the key or is refused by it holds the found reservation FOR KEY
--   SHARE. horsies_rerun_in sets no timeout: the caller's own lock_timeout and statement_timeout apply.
-- Returns one row: outcome (ENQUEUED, KEY_REPLAYED, REFUSED_KEY_CONFLICT, REFUSED_RETENTION_CLASS_NOT_REGISTERED,
--   RELEASE_LINE_NEWER, RELEASE_LINE_SUPERSEDED, RELEASE_LINE_NOT_YET_ADVANCED, OTHER_INSTALLATION), subject_task_id (KEY_REPLAYED,
--   REFUSED_KEY_CONFLICT), class_key (REFUSED_RETENTION_CLASS_NOT_REGISTERED), found_installation_id
--   (OTHER_INSTALLATION), stored_state, stored_settled_line, stored_target_line (the three line answers),
--   migration_failed_at, migration_failed_version, migration_failed_sqlstate, migration_failure
--   (RELEASE_LINE_NOT_YET_ADVANCED with a recorded failed advance). Every column that its outcome does not name is
--   NULL.
-- Snapshot: steps 2 to 5 read in the snapshot of the caller's statement, as horsies_send_in.
CREATE FUNCTION horsies_rerun_in(
    p_release_line integer,
    p_installation_id uuid,
    p_command_id uuid,
    p_task_name text,
    p_queue_name text,
    p_priority integer,
    p_input text,
    p_task_options text,
    p_execution text,
    p_retention_class_key text,
    p_retain_rerun_input boolean,
    p_max_retries integer,
    p_good_until timestamp with time zone,
    p_sent_at timestamp with time zone,
    p_fingerprint_version smallint,
    p_fingerprint bytea,
    p_rerun_of_task_id uuid,
    p_rerun_root_task_id uuid,
    p_key_kind text,
    p_key_digest bytea,
    p_key_scope_version smallint,
    p_key_window interval,
    p_trace_kind text,
    p_trace_carrier text,
    p_trace_id bytea
) RETURNS TABLE(
    outcome text,
    subject_task_id uuid,
    class_key text,
    found_installation_id uuid,
    stored_state text,
    stored_settled_line integer,
    stored_target_line integer,
    migration_failed_at timestamp with time zone,
    migration_failed_version bigint,
    migration_failed_sqlstate text,
    migration_failure text
)
    LANGUAGE plpgsql VOLATILE
    AS $$
#variable_conflict use_column
DECLARE
    v_fence text;
    v_stage_state text;
    v_stage_settled integer;
    v_stage_target integer;
    v_failed_at timestamptz;
    v_failed_version bigint;
    v_failed_sqlstate text;
    v_failure text;
    v_stored_installation uuid;
    v_class_kind text;
    v_class_days integer;
    v_expires_at timestamptz;
    v_send_outcome text;
    v_send_task_id uuid;
BEGIN
    -- 1. The write fence, before any other check.
    v_fence := horsies_release_line_fence(p_release_line);
    IF v_fence IN ('LINE_ADVANCED', 'LINE_NOT_YET_ADVANCED') THEN
        SELECT f.state, f.settled_line, f.target_line,
            r.migration_failed_at, r.migration_failed_version, r.migration_failed_sqlstate, r.migration_failure
        INTO v_stage_state, v_stage_settled, v_stage_target,
            v_failed_at, v_failed_version, v_failed_sqlstate, v_failure
        FROM horsies_release_line_fence_stage() f
        LEFT JOIN horsies_release_line r
            ON f.state = 'MIGRATING' AND f.settled_line < p_release_line
            AND r.only_row AND r.state = 'MIGRATING'
            AND r.settled_line = f.settled_line AND r.target_line = f.target_line;
        RETURN QUERY SELECT
            CASE
                WHEN v_fence = 'LINE_ADVANCED' AND v_stage_state = 'MIGRATING'
                     AND v_stage_settled = p_release_line THEN 'RELEASE_LINE_SUPERSEDED'
                WHEN v_fence = 'LINE_ADVANCED' THEN 'RELEASE_LINE_NEWER'
                ELSE 'RELEASE_LINE_NOT_YET_ADVANCED'
            END::text,
            NULL::uuid, NULL::text, NULL::uuid,
            v_stage_state, v_stage_settled, v_stage_target,
            v_failed_at, v_failed_version, v_failed_sqlstate, v_failure;
        RETURN;
    END IF;
    IF num_nulls(p_installation_id, p_command_id, p_retention_class_key) <> 0 THEN
        RAISE EXCEPTION 'horsies_rerun_in: the installation id, the command id and the class key are required'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;

    -- 2. The installation of the caller's handle.
    SELECT i.installation_id INTO v_stored_installation FROM horsies_installation i WHERE i.only_row;
    IF v_stored_installation IS DISTINCT FROM p_installation_id THEN
        RETURN QUERY SELECT 'OTHER_INSTALLATION'::text, NULL::uuid, NULL::text, v_stored_installation,
            NULL::text, NULL::integer, NULL::integer,
            NULL::timestamptz, NULL::bigint, NULL::text, NULL::text;
        RETURN;
    END IF;

    -- 3. The command id is new.
    IF EXISTS (SELECT 1 FROM horsies_command_answers a WHERE a.command_id = p_command_id)
       OR EXISTS (SELECT 1 FROM horsies_tasks t WHERE t.id = p_command_id)
       OR EXISTS (SELECT 1 FROM horsies_task_provenance_staged(p_command_id)) THEN
        RAISE EXCEPTION 'horsies_rerun_in: the command id % is used already', p_command_id
            USING ERRCODE = 'unique_violation',
                HINT = 'Mint a new command id for every rerun.';
    END IF;

    -- 4. The retention class, and the expiry of an answer of this rerun.
    SELECT c.class_kind, c.retention_days INTO v_class_kind, v_class_days
    FROM horsies_retention_classes c
    WHERE c.class_key = p_retention_class_key;
    IF NOT FOUND THEN
        RETURN QUERY SELECT 'REFUSED_RETENTION_CLASS_NOT_REGISTERED'::text, NULL::uuid, p_retention_class_key,
            NULL::uuid, NULL::text, NULL::integer, NULL::integer,
            NULL::timestamptz, NULL::bigint, NULL::text, NULL::text;
        RETURN;
    END IF;
    CASE v_class_kind
        WHEN 'FOREVER' THEN
            v_expires_at := NULL;
        WHEN 'PERIOD' THEN
            v_expires_at := statement_timestamp() + make_interval(hours => 24 * v_class_days);
        ELSE
            RAISE EXCEPTION 'horsies_rerun_in: the retention class is of kind %, not a task class', v_class_kind
                USING ERRCODE = 'invalid_parameter_value';
    END CASE;

    -- 5. The rerun. horsies_enqueue_task calls the fence again: this transaction holds ACCESS SHARE on
    -- horsies_release_line since step 1, so no transition committed in between and the answer is ADMITTED again.
    SELECT e.outcome, e.task_id INTO STRICT v_send_outcome, v_send_task_id
    FROM horsies_enqueue_task(
        p_command_id, p_task_name, p_queue_name, p_priority, p_input, p_task_options, p_execution,
        p_retention_class_key, p_retain_rerun_input, p_max_retries, p_good_until, p_sent_at, 'NOW', NULL, NULL,
        p_fingerprint_version, p_fingerprint, 'RERUN', p_rerun_of_task_id, p_rerun_root_task_id, p_key_kind,
        p_key_digest, p_key_scope_version, p_key_window, 'FIRST', p_trace_kind, p_trace_carrier, p_trace_id,
        p_release_line
    ) AS e;
    CASE v_send_outcome
        WHEN 'INSERTED' THEN
            RETURN QUERY SELECT 'ENQUEUED'::text, NULL::uuid, NULL::text, NULL::uuid,
                NULL::text, NULL::integer, NULL::integer,
            NULL::timestamptz, NULL::bigint, NULL::text, NULL::text;
        WHEN 'KEY_REPLAY' THEN
            INSERT INTO horsies_command_answers (
                command_id, command_kind, answer, subject_task_id, answer_detail, source_task_id, recorded_at,
                expires_at
            ) VALUES (
                p_command_id, 'TASK_RERUN', 'KEY_REPLAYED', v_send_task_id, NULL, p_rerun_of_task_id,
                statement_timestamp(), v_expires_at
            );
            RETURN QUERY SELECT 'KEY_REPLAYED'::text, v_send_task_id, NULL::text, NULL::uuid,
                NULL::text, NULL::integer, NULL::integer,
            NULL::timestamptz, NULL::bigint, NULL::text, NULL::text;
        WHEN 'KEY_CONFLICT' THEN
            INSERT INTO horsies_command_answers (
                command_id, command_kind, answer, subject_task_id, answer_detail, source_task_id, recorded_at,
                expires_at
            ) VALUES (
                p_command_id, 'TASK_RERUN', 'KEY_CONFLICT', v_send_task_id, NULL, p_rerun_of_task_id,
                statement_timestamp(), v_expires_at
            );
            RETURN QUERY SELECT 'REFUSED_KEY_CONFLICT'::text, v_send_task_id, NULL::text, NULL::uuid,
                NULL::text, NULL::integer, NULL::integer,
            NULL::timestamptz, NULL::bigint, NULL::text, NULL::text;
        ELSE
            RAISE EXCEPTION 'horsies_rerun_in: a task already holds the command id (send outcome %)', v_send_outcome
                USING ERRCODE = 'unique_violation';
    END CASE;
END
$$;

------------------------------------------------------------------------------------------------------------------------
-- The refusal of a rerun in the caller's transaction
------------------------------------------------------------------------------------------------------------------------

-- horsies_rerun_in_refusal: the recorded refusal p_answer of the rerun command p_command_id, whose source is
-- p_source_task_id, in the transaction of the caller. The core decides the refusal from the row of
-- horsies_rerun_in_read in the same transaction.
--
-- Guarantee, in this order:
-- 1. The write fence, as horsies_rerun_in_read: RELEASE_LINE_NEWER, RELEASE_LINE_SUPERSEDED or RELEASE_LINE_NOT_YET_ADVANCED with the
--    stage of the fence and, for RELEASE_LINE_NOT_YET_ADVANCED, the failure columns of a recorded failed advance. Nothing
--    is written.
-- 2. The installation, as horsies_rerun_in_read: OTHER_INSTALLATION with found_installation_id. Nothing is written.
-- 3. The command id is new, as horsies_rerun_in step 3 (23505 before any write).
-- 4. The retention class p_retention_class_key of the rerun: a class that the database does not hold returns
--    REFUSED_RETENTION_CLASS_NOT_REGISTERED with class_key and writes nothing.
-- 5. One answer row of kind TASK_RERUN: the answer p_answer, the source p_source_task_id, no subject, the detail
--    p_answer_detail; it expires as an answer of horsies_rerun_in. Returns REFUSAL_RECORDED.
-- - The answer is a returned row, so the caller's transaction stays usable. The caller's commit keeps the answer; a
--   rollback removes it.
-- The function never commits, never rolls back and changes no setting of the session or the transaction.
--
-- Arguments: p_release_line (1..65535, else 22023 by the fence). p_installation_id, p_command_id,
-- p_retention_class_key, p_source_task_id and p_answer: each NOT NULL, else 22023 (after the fence). p_answer is one
-- of SOURCE_LIVE, SOURCE_ABSENT, SOURCE_CORRUPT, NOT_ELIGIBLE, INPUT_UNAVAILABLE, INPUT_CORRUPT, else 22023. A detail
-- that does not fit the answer (the CHECK horsies_command_answers_answer_shape) raises 23514 at the insert.
-- Locks: ACCESS SHARE on horsies_release_line until the caller's transaction ends (the fence); the inserted row.
-- Returns one row: outcome (REFUSAL_RECORDED, REFUSED_RETENTION_CLASS_NOT_REGISTERED, RELEASE_LINE_NEWER,
--   RELEASE_LINE_SUPERSEDED, RELEASE_LINE_NOT_YET_ADVANCED, OTHER_INSTALLATION), subject_task_id (NULL for every outcome), class_key
--   (REFUSED_RETENTION_CLASS_NOT_REGISTERED), found_installation_id (OTHER_INSTALLATION), stored_state,
--   stored_settled_line, stored_target_line (the three line answers), migration_failed_at, migration_failed_version,
--   migration_failed_sqlstate, migration_failure (RELEASE_LINE_NOT_YET_ADVANCED with a recorded failed advance).
--   Every column that its outcome does not name is NULL. The columns are those of horsies_rerun_in.
CREATE FUNCTION horsies_rerun_in_refusal(
    p_release_line integer,
    p_installation_id uuid,
    p_command_id uuid,
    p_retention_class_key text,
    p_source_task_id uuid,
    p_answer text,
    p_answer_detail text
) RETURNS TABLE(
    outcome text,
    subject_task_id uuid,
    class_key text,
    found_installation_id uuid,
    stored_state text,
    stored_settled_line integer,
    stored_target_line integer,
    migration_failed_at timestamp with time zone,
    migration_failed_version bigint,
    migration_failed_sqlstate text,
    migration_failure text
)
    LANGUAGE plpgsql VOLATILE
    AS $$
#variable_conflict use_column
DECLARE
    v_fence text;
    v_stage_state text;
    v_stage_settled integer;
    v_stage_target integer;
    v_failed_at timestamptz;
    v_failed_version bigint;
    v_failed_sqlstate text;
    v_failure text;
    v_stored_installation uuid;
    v_class_kind text;
    v_class_days integer;
    v_expires_at timestamptz;
BEGIN
    -- 1. The write fence, before any other check.
    v_fence := horsies_release_line_fence(p_release_line);
    IF v_fence IN ('LINE_ADVANCED', 'LINE_NOT_YET_ADVANCED') THEN
        SELECT f.state, f.settled_line, f.target_line,
            r.migration_failed_at, r.migration_failed_version, r.migration_failed_sqlstate, r.migration_failure
        INTO v_stage_state, v_stage_settled, v_stage_target,
            v_failed_at, v_failed_version, v_failed_sqlstate, v_failure
        FROM horsies_release_line_fence_stage() f
        LEFT JOIN horsies_release_line r
            ON f.state = 'MIGRATING' AND f.settled_line < p_release_line
            AND r.only_row AND r.state = 'MIGRATING'
            AND r.settled_line = f.settled_line AND r.target_line = f.target_line;
        RETURN QUERY SELECT
            CASE
                WHEN v_fence = 'LINE_ADVANCED' AND v_stage_state = 'MIGRATING'
                     AND v_stage_settled = p_release_line THEN 'RELEASE_LINE_SUPERSEDED'
                WHEN v_fence = 'LINE_ADVANCED' THEN 'RELEASE_LINE_NEWER'
                ELSE 'RELEASE_LINE_NOT_YET_ADVANCED'
            END::text,
            NULL::uuid, NULL::text, NULL::uuid,
            v_stage_state, v_stage_settled, v_stage_target,
            v_failed_at, v_failed_version, v_failed_sqlstate, v_failure;
        RETURN;
    END IF;
    IF num_nulls(p_installation_id, p_command_id, p_retention_class_key, p_source_task_id, p_answer) <> 0 THEN
        RAISE EXCEPTION 'horsies_rerun_in_refusal: the installation, command, class, source and answer are required'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF p_answer NOT IN (
        'SOURCE_LIVE', 'SOURCE_ABSENT', 'SOURCE_CORRUPT', 'NOT_ELIGIBLE', 'INPUT_UNAVAILABLE', 'INPUT_CORRUPT'
    ) THEN
        RAISE EXCEPTION 'horsies_rerun_in_refusal: % is not a refusal of a rerun source', p_answer
            USING ERRCODE = 'invalid_parameter_value';
    END IF;

    -- 2. The installation of the caller's handle.
    SELECT i.installation_id INTO v_stored_installation FROM horsies_installation i WHERE i.only_row;
    IF v_stored_installation IS DISTINCT FROM p_installation_id THEN
        RETURN QUERY SELECT 'OTHER_INSTALLATION'::text, NULL::uuid, NULL::text, v_stored_installation,
            NULL::text, NULL::integer, NULL::integer,
            NULL::timestamptz, NULL::bigint, NULL::text, NULL::text;
        RETURN;
    END IF;

    -- 3. The command id is new.
    IF EXISTS (SELECT 1 FROM horsies_command_answers a WHERE a.command_id = p_command_id)
       OR EXISTS (SELECT 1 FROM horsies_tasks t WHERE t.id = p_command_id)
       OR EXISTS (SELECT 1 FROM horsies_task_provenance_staged(p_command_id)) THEN
        RAISE EXCEPTION 'horsies_rerun_in_refusal: the command id % is used already', p_command_id
            USING ERRCODE = 'unique_violation',
                HINT = 'Mint a new command id for every rerun.';
    END IF;

    -- 4. The retention class, and the expiry of the answer.
    SELECT c.class_kind, c.retention_days INTO v_class_kind, v_class_days
    FROM horsies_retention_classes c
    WHERE c.class_key = p_retention_class_key;
    IF NOT FOUND THEN
        RETURN QUERY SELECT 'REFUSED_RETENTION_CLASS_NOT_REGISTERED'::text, NULL::uuid, p_retention_class_key,
            NULL::uuid, NULL::text, NULL::integer, NULL::integer,
            NULL::timestamptz, NULL::bigint, NULL::text, NULL::text;
        RETURN;
    END IF;
    CASE v_class_kind
        WHEN 'FOREVER' THEN
            v_expires_at := NULL;
        WHEN 'PERIOD' THEN
            v_expires_at := statement_timestamp() + make_interval(hours => 24 * v_class_days);
        ELSE
            RAISE EXCEPTION 'horsies_rerun_in_refusal: the retention class is of kind %, not a task class',
                v_class_kind
                USING ERRCODE = 'invalid_parameter_value';
    END CASE;

    -- 5. The answer.
    INSERT INTO horsies_command_answers (
        command_id, command_kind, answer, subject_task_id, answer_detail, source_task_id, recorded_at, expires_at
    ) VALUES (
        p_command_id, 'TASK_RERUN', p_answer, NULL, p_answer_detail, p_source_task_id, statement_timestamp(),
        v_expires_at
    );
    RETURN QUERY SELECT 'REFUSAL_RECORDED'::text, NULL::uuid, NULL::text, NULL::uuid,
        NULL::text, NULL::integer, NULL::integer,
            NULL::timestamptz, NULL::bigint, NULL::text, NULL::text;
END
$$;

------------------------------------------------------------------------------------------------------------------------
-- The answer of a rerun command
------------------------------------------------------------------------------------------------------------------------

-- horsies_rerun_command_result: the recorded answer of the rerun command p_command_id.
--
-- Guarantee: one row, from the first source that holds the command, in this order:
-- - ANSWER: an answer row whose expires_at is NULL or later than statement_timestamp(). command_kind, answer,
--   subject_task_id, answer_detail and source_task_id are its columns.
-- - TASK: no unexpired answer row, and a task holds the id: the live table, else history (through the published
--   reader horsies_task_detail_staged). rerun_of_task_id and rerun_root_task_id are the lineage of that task (both
--   NULL for a task that is not a rerun); the other columns are NULL.
-- - NOT_RECORDED: no source holds the id: the command's transaction has not committed, it rolled back, it wrote
--   nothing (a retention class that is not registered), or the answer is past its retention. The other columns are
--   NULL.
-- A task moves only from the live table to history, and the live table is read first, so a task that moves during the
-- call is found in one of the two.
-- Arguments: p_command_id NOT NULL (else 22023).
-- Reads only. Locks: the ACCESS SHARE locks of the reads, until the caller's transaction ends.
CREATE FUNCTION horsies_rerun_command_result(p_command_id uuid)
RETURNS TABLE(
    source text,
    command_kind text,
    answer text,
    subject_task_id uuid,
    answer_detail text,
    source_task_id uuid,
    rerun_of_task_id uuid,
    rerun_root_task_id uuid
)
    LANGUAGE plpgsql STABLE
    AS $$
#variable_conflict use_column
DECLARE
    v_answer horsies_command_answers;
    v_rerun_of uuid;
    v_rerun_root uuid;
    v_detail record;
BEGIN
    IF p_command_id IS NULL THEN
        RAISE EXCEPTION 'horsies_rerun_command_result: the command id is required'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    SELECT a.* INTO v_answer
    FROM horsies_command_answers a
    WHERE a.command_id = p_command_id
      AND (a.expires_at IS NULL OR a.expires_at > statement_timestamp());
    IF FOUND THEN
        RETURN QUERY SELECT 'ANSWER'::text, v_answer.command_kind::text, v_answer.answer::text,
            v_answer.subject_task_id, v_answer.answer_detail, v_answer.source_task_id, NULL::uuid, NULL::uuid;
        RETURN;
    END IF;
    SELECT t.rerun_of_task_id, t.rerun_root_task_id INTO v_rerun_of, v_rerun_root
    FROM horsies_tasks t
    WHERE t.id = p_command_id;
    IF FOUND THEN
        RETURN QUERY SELECT 'TASK'::text, NULL::text, NULL::text, NULL::uuid, NULL::text, NULL::uuid, v_rerun_of,
            v_rerun_root;
        RETURN;
    END IF;
    SELECT d.location, d.task_row INTO v_detail FROM horsies_task_detail_staged(p_command_id) AS d;
    IF FOUND AND v_detail.location = 'HISTORY' THEN
        RETURN QUERY SELECT 'TASK'::text, NULL::text, NULL::text, NULL::uuid, NULL::text, NULL::uuid,
            (v_detail.task_row).rerun_of_task_id, (v_detail.task_row).rerun_root_task_id;
        RETURN;
    END IF;
    RETURN QUERY SELECT 'NOT_RECORDED'::text, NULL::text, NULL::text, NULL::uuid, NULL::text, NULL::uuid, NULL::uuid,
        NULL::uuid;
END
$$;
