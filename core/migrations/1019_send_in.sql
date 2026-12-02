-- horsies schema migration 1019: the send of a task in a transaction that the caller owns, and the answers of
-- commands.
--
-- The install applies this text after the migration before it in the chain (MIGRATION_SOURCES,
-- core/src/broker/migrations.rs), in one READ COMMITTED transaction with its bookkeeping row. A database that applied
-- an older text of migration 1019 is refused by the checksum.
--
-- A send in the caller's transaction (horsies_send_in) runs on the caller's connection, inside the caller's
-- transaction: the command commits or rolls back with the caller's own writes. The statement writes only after it
-- proved two facts: the database admits the writer's release line (the write fence), and the database is the
-- installation that the caller's handle read (horsies_installation). Every answer is a returned row, never an SQL
-- error, so the caller's transaction stays usable after a refusal.
--
-- The id of a command is the id of the task that it creates, and it is used once. A send that enqueued has its task
-- row as its answer. A send that the statement answers with a key replay or a key conflict writes one row of
-- horsies_command_answers. A send whose retention class is not registered writes nothing, so a new transaction can
-- send the same command once the class is registered. A recorded answer never changes; it lives for the retention
-- period of the send's class (no expiry for the forever class).
--
-- Changes:
-- - horsies_command_answers: new table, one row per answered command, and its expiry index.
-- - horsies_send_in: new. One task send in the caller's transaction.
-- - horsies_command_result: new. The recorded answer of one command.
-- - horsies_command_answer_cleanup: new. Deletes expired answers, at most one batch per call.
-- - horsies_key_reservation_claim: reads the found reservation FOR KEY SHARE (it read it FOR UPDATE), so a send that
--   replays a key or is refused by it holds no lock that the end of the key's task waits for. Every other rule of the
--   function is kept. It keeps its argument list and its result, so it is replaced in place. The comment above it in
--   this file is its contract from this migration on; the comment in core/migrations/1014_key_horizon.sql is the
--   contract before it.
--
-- Rules of the file, as migration 1000: objects in the current schema, no transaction control. The comment above each
-- function is its contract.
--
-- Locks: none on an existing table. CREATE TABLE, CREATE INDEX on the new table, CREATE FUNCTION and CREATE OR
-- REPLACE FUNCTION lock only their own objects and catalog rows. The migration writes no row.

------------------------------------------------------------------------------------------------------------------------
-- The answers of commands
------------------------------------------------------------------------------------------------------------------------

-- One answer per command that a statement answered with something other than its own new row.
-- - command_id: the id of the command; for a task send, the id of the task that the send would create.
-- - command_kind TASK_SEND: a task send in the caller's transaction (horsies_send_in). The kind and its answers are
--   one CHECK: a later kind adds its own arm.
-- - answer, per kind TASK_SEND:
--   - KEY_REPLAYED: the idempotency key holds the task subject_task_id with the same command; the send created no
--     task.
--   - KEY_CONFLICT: the key holds the task subject_task_id with another command; the send was refused.
-- - recorded_at: statement_timestamp() of the answering statement.
-- - expires_at: recorded_at plus the retention period of the send's class; NULL for the forever class (the answer does
--   not expire, as the history of a forever task does not). An answer past expires_at reads as not recorded
--   (horsies_command_result), also before horsies_command_answer_cleanup deletes it.
CREATE TABLE horsies_command_answers (
    command_id uuid NOT NULL,
    command_kind character varying(16) NOT NULL,
    answer character varying(32) NOT NULL,
    subject_task_id uuid,
    recorded_at timestamp with time zone NOT NULL,
    expires_at timestamp with time zone,
    CONSTRAINT horsies_command_answers_pkey PRIMARY KEY (command_id),
    CONSTRAINT horsies_command_answers_answer_shape CHECK (
        command_kind = 'TASK_SEND'
        AND answer IN ('KEY_REPLAYED', 'KEY_CONFLICT')
        AND subject_task_id IS NOT NULL
    ),
    CONSTRAINT horsies_command_answers_expiry_after_record CHECK (expires_at IS NULL OR expires_at > recorded_at)
);

-- horsies_command_answer_cleanup (the expired answers, oldest first).
CREATE INDEX horsies_command_answers_expiry_idx
    ON horsies_command_answers USING btree (expires_at)
    WHERE expires_at IS NOT NULL;

------------------------------------------------------------------------------------------------------------------------
-- The send in the caller's transaction
------------------------------------------------------------------------------------------------------------------------

-- horsies_send_in: one first send of a task, in the transaction of the caller, as the command p_command_id.
--
-- Guarantee, in this order:
-- 1. The write fence (horsies_release_line_fence(p_release_line)) runs before any other check, read or lock.
--    A refusal takes its outcome and its line from the stage that the fence answer was built from
--    (horsies_release_line_fence_stage), never from the row of the caller's snapshot. LINE_ADVANCED returns
--    RELEASE_LINE_SUPERSEDED while the advance away from p_release_line migrates (stage MIGRATING, settled line =
--    p_release_line) and RELEASE_LINE_NEWER otherwise (the database is at a line above p_release_line);
--    LINE_NOT_YET_ADVANCED returns RELEASE_LINE_NOT_YET_ADVANCED. Each carries that stage (stored_state,
--    stored_settled_line, stored_target_line; SETTLED or MIGRATING; all NULL when no line has settled). Nothing is
--    written.
--    RELEASE_LINE_NOT_YET_ADVANCED also carries the failure columns of the release line (migration_failed_at,
--    migration_failed_version, migration_failed_sqlstate, migration_failure) when, and only when, the stage is
--    MIGRATING from a line below p_release_line and the row of horsies_release_line in the caller's snapshot is
--    MIGRATING for the same two lines and records a failed advance migration. They are read in the same SELECT as the
--    stage, so one snapshot gives both. In every other case they are NULL: the refusal stands.
-- 2. The installation: the stored id of horsies_installation must be p_installation_id. Another id, or no row,
--    returns OTHER_INSTALLATION with the stored id in found_installation_id (NULL when the table holds no row).
--    Nothing is written.
-- 3. The command id is new: a row of horsies_tasks, a history row (through the published reader
--    horsies_task_provenance_staged) or a row of horsies_command_answers (expired or not) whose id is p_command_id
--    raises 23505 (unique_violation) before any write, and the caller's transaction is aborted. A command id is used
--    once; a second use is a defect of the id source.
-- 4. The retention class p_retention_class_key: a class that the database does not hold returns
--    REFUSED_RETENTION_CLASS_NOT_REGISTERED with class_key and writes nothing (no answer, no task, no key). The
--    command id stays unused: a new transaction can send the same command once the class is registered.
-- 5. The send: horsies_enqueue_task with the task id p_command_id, lineage FIRST_RUN and send kind FIRST.
--    - INSERTED returns ENQUEUED: the new PENDING task row is the answer; no answer row is written.
--    - KEY_REPLAY writes the answer KEY_REPLAYED and returns KEY_REPLAYED, each with the holder in holder_task_id.
--    - KEY_CONFLICT writes the answer KEY_CONFLICT and returns REFUSED_KEY_CONFLICT, each with the holder.
--    - SAME_COMMAND, PAYLOAD_MISMATCH and CONFLICT_UNVERIFIABLE: a task with the command id committed after step 3
--      read. The function raises 23505, and the caller's transaction is aborted.
-- - Two transactions that send one command id at once: when both write a task row, or both write an answer row, the
--   second waits for the first and raises 23505 after the first commits. When one writes a task row and the other an
--   answer row, neither is refused. The function takes no lock on the command id: such a lock lives until the
--   caller's transaction ends, so a transaction with many sends would hold one lock table entry per send.
-- - An answer row expires at its recorded_at plus the retention period of the send's class, as whole periods of 24
--   hours, so the session time zone of the caller does not move it. The forever class has no expiry.
-- - Every answer is a returned row, so the caller's transaction stays usable. The caller's commit keeps the task or
--   the answer, and the key reservation; a rollback removes them.
-- - The insert trigger of a new task sends its wake-ups at the caller's commit. A delayed send counts its delay from
--   this statement (statement_timestamp()), not from the commit.
-- The function never commits, never rolls back and changes no setting of the session or the transaction.
--
-- Arguments: p_release_line, the writer's release line (1..65535, else 22023 by the fence). p_installation_id, the id
-- that the caller's handle read; p_command_id, a new id that no task and no answer holds; p_retention_class_key: each
-- NOT NULL, else 22023 (after the fence). A class key whose class is not registered must have the form of a task class
-- ('forever' or 'standard_<1..1825>d'), else 22023; a registered class of kind HEARTBEAT is not a task class: 22023.
-- The other arguments are those of horsies_enqueue_task, with its checks.
-- Locks: ACCESS SHARE on horsies_release_line until the caller's transaction ends (the fence): an advance of the
--   line waits for that end, at most the lock_timeout of the advance. Then the locks of horsies_enqueue_task. A keyed
--   send that claims its key holds the new reservation row until the caller's transaction ends, so another send of the
--   key waits for that end. A keyed send that replays the key or is refused by it holds the found reservation FOR KEY
--   SHARE (horsies_key_reservation_claim): the end of the key's task, a plain send and another send in a caller's
--   transaction of the key do not wait for it. horsies_send_in sets no timeout: the caller's own lock_timeout and
--   statement_timeout apply.
-- Returns one row: outcome (ENQUEUED, KEY_REPLAYED, REFUSED_KEY_CONFLICT, REFUSED_RETENTION_CLASS_NOT_REGISTERED,
--   RELEASE_LINE_NEWER, RELEASE_LINE_SUPERSEDED, RELEASE_LINE_NOT_YET_ADVANCED, OTHER_INSTALLATION), holder_task_id (KEY_REPLAYED,
--   REFUSED_KEY_CONFLICT), class_key (REFUSED_RETENTION_CLASS_NOT_REGISTERED), found_installation_id
--   (OTHER_INSTALLATION), stored_state, stored_settled_line, stored_target_line (the three line answers),
--   migration_failed_at, migration_failed_version, migration_failed_sqlstate, migration_failure (RELEASE_LINE_NOT_YET_ADVANCED
--   with a recorded failed advance, as step 1 says). Every column that its outcome does not name is NULL.
-- Snapshot: steps 2 to 5 read in the snapshot of the caller's statement. Under READ COMMITTED it is taken at the start
--   of the statement. Under REPEATABLE READ or SERIALIZABLE it is the snapshot of the caller's transaction: an
--   installation row, a retention class or a task committed after it is not seen. A class registered after that
--   snapshot answers REFUSED_RETENTION_CLASS_NOT_REGISTERED; a new transaction sees it. A line answer reads no row:
--   its outcome and its stage come from the bodies of the fence functions as the current catalog holds them, so they
--   name the last transition also when the caller's snapshot is older than it.
CREATE FUNCTION horsies_send_in(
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
    p_start_kind text,
    p_start_at timestamp with time zone,
    p_start_delay_s integer,
    p_fingerprint_version smallint,
    p_fingerprint bytea,
    p_key_kind text,
    p_key_digest bytea,
    p_key_scope_version smallint,
    p_key_window interval,
    p_trace_kind text,
    p_trace_carrier text,
    p_trace_id bytea
) RETURNS TABLE(
    outcome text,
    holder_task_id uuid,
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
        RAISE EXCEPTION 'horsies_send_in: the installation id, the command id and the retention class key are required'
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
        RAISE EXCEPTION 'horsies_send_in: the command id % is used already', p_command_id
            USING ERRCODE = 'unique_violation',
                HINT = 'Mint a new command id for every send.';
    END IF;

    -- 4. The retention class, and the expiry of an answer of this send.
    SELECT c.class_kind, c.retention_days INTO v_class_kind, v_class_days
    FROM horsies_retention_classes c
    WHERE c.class_key = p_retention_class_key;
    IF NOT FOUND THEN
        IF p_retention_class_key <> 'forever'
           AND p_retention_class_key !~ '^standard_([1-9][0-9]{0,2}|1[0-7][0-9]{2}|18[01][0-9]|182[0-5])d$' THEN
            RAISE EXCEPTION 'horsies_send_in: the retention class key has no form of a task class'
                USING ERRCODE = 'invalid_parameter_value';
        END IF;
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
            RAISE EXCEPTION 'horsies_send_in: the retention class is of kind %, not a task class', v_class_kind
                USING ERRCODE = 'invalid_parameter_value';
    END CASE;

    -- 5. The send. horsies_enqueue_task calls the fence again: this transaction holds ACCESS SHARE on
    -- horsies_release_line since step 1, so no transition committed in between and the answer is ADMITTED again.
    SELECT e.outcome, e.task_id INTO STRICT v_send_outcome, v_send_task_id
    FROM horsies_enqueue_task(
        p_command_id, p_task_name, p_queue_name, p_priority, p_input, p_task_options, p_execution,
        p_retention_class_key, p_retain_rerun_input, p_max_retries, p_good_until, p_sent_at, p_start_kind,
        p_start_at, p_start_delay_s, p_fingerprint_version, p_fingerprint, 'FIRST_RUN', NULL, NULL, p_key_kind,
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
                command_id, command_kind, answer, subject_task_id, recorded_at, expires_at
            ) VALUES (
                p_command_id, 'TASK_SEND', 'KEY_REPLAYED', v_send_task_id, statement_timestamp(), v_expires_at
            );
            RETURN QUERY SELECT 'KEY_REPLAYED'::text, v_send_task_id, NULL::text, NULL::uuid,
                NULL::text, NULL::integer, NULL::integer,
            NULL::timestamptz, NULL::bigint, NULL::text, NULL::text;
        WHEN 'KEY_CONFLICT' THEN
            INSERT INTO horsies_command_answers (
                command_id, command_kind, answer, subject_task_id, recorded_at, expires_at
            ) VALUES (
                p_command_id, 'TASK_SEND', 'KEY_CONFLICT', v_send_task_id, statement_timestamp(), v_expires_at
            );
            RETURN QUERY SELECT 'REFUSED_KEY_CONFLICT'::text, v_send_task_id, NULL::text, NULL::uuid,
                NULL::text, NULL::integer, NULL::integer,
            NULL::timestamptz, NULL::bigint, NULL::text, NULL::text;
        ELSE
            RAISE EXCEPTION 'horsies_send_in: a task already holds the command id (send outcome %)', v_send_outcome
                USING ERRCODE = 'unique_violation';
    END CASE;
END
$$;

------------------------------------------------------------------------------------------------------------------------
-- The answer of a command
------------------------------------------------------------------------------------------------------------------------

-- horsies_command_result: the recorded answer of the command p_command_id.
--
-- Guarantee: one row, from the first source that holds the command, in this order:
-- - ANSWER: an answer row whose expires_at is NULL or later than statement_timestamp(). command_kind, answer and
--   subject_task_id are its columns.
-- - TASK: no unexpired answer row, and a task holds the id: the live table, else history (through the published
--   reader horsies_task_provenance_staged). The task is the answer of the command. The other columns are NULL.
-- - NOT_RECORDED: no source holds the id: the command's transaction has not committed, it rolled back, it wrote
--   nothing (a retention class that is not registered), or the answer is past its retention. The other columns are
--   NULL.
-- A task moves only from the live table to history, and the live table is read first, so a task that moves during the
-- call is found in one of the two.
-- Arguments: p_command_id NOT NULL (else 22023).
-- Reads only. Locks: the ACCESS SHARE locks of the reads, until the caller's transaction ends.
CREATE FUNCTION horsies_command_result(p_command_id uuid)
RETURNS TABLE(source text, command_kind text, answer text, subject_task_id uuid)
    LANGUAGE plpgsql STABLE
    AS $$
#variable_conflict use_column
DECLARE
    v_answer horsies_command_answers;
BEGIN
    IF p_command_id IS NULL THEN
        RAISE EXCEPTION 'horsies_command_result: the command id is required'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    SELECT a.* INTO v_answer
    FROM horsies_command_answers a
    WHERE a.command_id = p_command_id
      AND (a.expires_at IS NULL OR a.expires_at > statement_timestamp());
    IF FOUND THEN
        RETURN QUERY SELECT 'ANSWER'::text, v_answer.command_kind::text, v_answer.answer::text,
            v_answer.subject_task_id;
        RETURN;
    END IF;
    IF EXISTS (SELECT 1 FROM horsies_tasks t WHERE t.id = p_command_id)
       OR EXISTS (SELECT 1 FROM horsies_task_provenance_staged(p_command_id)) THEN
        RETURN QUERY SELECT 'TASK'::text, NULL::text, NULL::text, NULL::uuid;
        RETURN;
    END IF;
    RETURN QUERY SELECT 'NOT_RECORDED'::text, NULL::text, NULL::text, NULL::uuid;
END
$$;

-- horsies_command_answer_cleanup: deletes at most p_batch_size answers whose expires_at is not later than
-- statement_timestamp(), oldest expiry first, and returns how many it deleted.
--
-- Guarantee: an answer with no expiry, or with an expiry later than the statement, is never deleted. Rows that
-- another session holds are skipped (SKIP LOCKED), so two cleanups never wait for each other.
-- Arguments: p_batch_size 1 or more (else 22023).
-- Locks: the deleted rows.
CREATE FUNCTION horsies_command_answer_cleanup(p_batch_size integer) RETURNS integer
    LANGUAGE plpgsql
    AS $$
DECLARE
    v_deleted integer;
BEGIN
    IF p_batch_size IS NULL OR p_batch_size <= 0 THEN
        RAISE EXCEPTION 'horsies_command_answer_cleanup: the batch size must be 1 or more'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    WITH targets AS (
        SELECT a.command_id
        FROM horsies_command_answers a
        WHERE a.expires_at IS NOT NULL
          AND a.expires_at <= statement_timestamp()
        ORDER BY a.expires_at
        LIMIT p_batch_size
        FOR UPDATE SKIP LOCKED
    )
    DELETE FROM horsies_command_answers AS answers
    USING targets
    WHERE answers.command_id = targets.command_id;
    GET DIAGNOSTICS v_deleted = ROW_COUNT;
    RETURN v_deleted;
END
$$;

------------------------------------------------------------------------------------------------------------------------
-- The key claim
------------------------------------------------------------------------------------------------------------------------

-- The claim of an idempotency key by one send.
-- - A LIVE reservation of the key, or a TERMINAL one that expires after statement_timestamp(), answers REPLAY when
--   its fingerprint version and fingerprint equal the sent ones, else CONFLICT; both name its task_id and fingerprint
--   version. An expired TERMINAL reservation counts as absent: the claim deletes it. With no reservation the claim
--   inserts a LIVE one for p_task_id: APPLIED.
-- - Concurrent first claims of one key: the insert does nothing on a conflict. An insert that meets the uncommitted
--   reservation of another transaction waits for it; after a commit the next round reads that reservation in a new
--   statement (READ COMMITTED: a new snapshot) and answers REPLAY or CONFLICT, after a rollback the insert goes on.
--   One claim applies; every other claim is classified against it.
-- - A round is the read, the delete and the insert. A round ends with no answer only when the reservation that
--   stopped its insert was deleted or expired before the next read. After c_claim_rounds rounds with no answer the
--   claim raises 40001 (serialization_failure); a resend of the command claims again.
-- - Under REPEATABLE READ or SERIALIZABLE, an insert that meets a reservation committed after the transaction
--   snapshot raises 40001 (PostgreSQL's ON CONFLICT rule).
-- Refuses with 22023, before any write: a digest or fingerprint that is not 32 bytes; a window outside
-- (0, 1825 days];
-- a window with a year, month or day field (terminal time plus such a window depends on the session time zone; the
-- clients send a time interval, made from microseconds).
-- Locks, each until the caller's transaction ends:
-- - The found reservation FOR KEY SHARE. A REPLAY or CONFLICT answer reads task_id, fingerprint_version and
--   command_fingerprint, which no statement updates. The end of the reservation's task
--   (horsies_key_reservation_terminalize and horsies_key_reservation_terminalize_batch) updates only disposition and
--   expires_at, which are in no unique index, so its UPDATE takes FOR NO KEY UPDATE and does not wait for the claim;
--   another claim that reads the reservation does not wait either. A delete of the reservation waits for the claim: a
--   later claim that deletes it once expired waits, the cleanup skips it (SKIP LOCKED).
-- - The deleted expired reservation and the inserted reservation (row locks of the DELETE and the INSERT).
-- Concurrent claims of one key are ordered by their writes: the insert by the primary key (an insert that meets an
-- uncommitted reservation waits for its transaction), the delete of an expired reservation by its row lock. Two claims
-- that both find the reservation write nothing and answer from the same columns.
-- It does not commit.
CREATE OR REPLACE FUNCTION horsies_key_reservation_claim(p_key_digest bytea, p_key_scope_version smallint, p_reservation_window interval, p_fingerprint_version smallint, p_fingerprint bytea, p_task_id uuid) RETURNS horsies_key_reservation_outcome
    LANGUAGE plpgsql
    AS $$
DECLARE
    c_claim_rounds CONSTANT integer := 3;
    v_task_id uuid;
    v_fingerprint_version smallint;
    v_fingerprint bytea;
BEGIN
    IF octet_length(p_key_digest) <> 32 THEN
        RAISE EXCEPTION USING ERRCODE = 'invalid_parameter_value',
            MESSAGE = 'key digest must be 32 bytes';
    END IF;
    IF octet_length(p_fingerprint) <> 32 THEN
        RAISE EXCEPTION USING ERRCODE = 'invalid_parameter_value',
            MESSAGE = 'fingerprint must be 32 bytes';
    END IF;
    IF p_reservation_window <= interval '0'
       OR p_reservation_window > interval '1825 days' THEN
        RAISE EXCEPTION USING ERRCODE = 'invalid_parameter_value',
            MESSAGE = 'reservation window must be positive and at most 1825 days';
    END IF;
    IF extract(year FROM p_reservation_window) <> 0 OR extract(month FROM p_reservation_window) <> 0
       OR extract(day FROM p_reservation_window) <> 0 THEN
        RAISE EXCEPTION USING ERRCODE = 'invalid_parameter_value',
            MESSAGE = 'reservation window must be a time interval with no year, month or day field',
            HINT = 'Make it from microseconds: <microseconds>::bigint * interval ''1 microsecond''.';
    END IF;

    FOR v_round IN 1..c_claim_rounds LOOP
        SELECT task_id, fingerprint_version, command_fingerprint
        INTO v_task_id, v_fingerprint_version, v_fingerprint
        FROM horsies_key_reservations
        WHERE idempotency_key_digest = p_key_digest
          AND (disposition = 'LIVE' OR expires_at > statement_timestamp())
        FOR KEY SHARE;
        IF FOUND THEN
            IF v_fingerprint = p_fingerprint
               AND v_fingerprint_version = p_fingerprint_version THEN
                RETURN ROW('REPLAY', v_task_id, v_fingerprint_version)
                    ::horsies_key_reservation_outcome;
            END IF;
            RETURN ROW('CONFLICT', v_task_id, v_fingerprint_version)
                ::horsies_key_reservation_outcome;
        END IF;

        DELETE FROM horsies_key_reservations
        WHERE idempotency_key_digest = p_key_digest
          AND disposition = 'TERMINAL'
          AND expires_at <= statement_timestamp();

        INSERT INTO horsies_key_reservations (
            idempotency_key_digest, key_scope_version,
            fingerprint_version, command_fingerprint, task_id,
            disposition, reservation_window, expires_at
        ) VALUES (
            p_key_digest, p_key_scope_version,
            p_fingerprint_version, p_fingerprint, p_task_id,
            'LIVE', p_reservation_window, NULL
        )
        ON CONFLICT (idempotency_key_digest) DO NOTHING;
        IF FOUND THEN
            RETURN ROW('APPLIED', p_task_id, NULL)
                ::horsies_key_reservation_outcome;
        END IF;
    END LOOP;

    RAISE EXCEPTION USING ERRCODE = 'serialization_failure',
        MESSAGE = 'key reservation claim: the reservation of the key changed in every round',
        DETAIL = format('key digest %s, %s rounds', encode(p_key_digest, 'hex'), c_claim_rounds),
        HINT = 'Send again: the next claim reads the reservation that is committed then.';
END
$$;
