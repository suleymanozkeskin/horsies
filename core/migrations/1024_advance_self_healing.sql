-- horsies schema migration 1024: an advance of the release line that recovers by itself: the abandonment grace of a
-- request, and the record of a failed advance migration.
--
-- The install applies this text after the migration before it in the chain (MIGRATION_SOURCES,
-- core/src/broker/migrations.rs), in one READ COMMITTED transaction with its bookkeeping row. A database that applied
-- an older text of migration 1024 is refused by the checksum.
--
-- An advance request whose holder (the operator command) ended stays with no holder. A worker of the older line that
-- restarts is refused while a holder lives. When it finds the request with no holder, it records the first time a
-- read saw no holder (holder_free_seen_at), and withdraws the request only after the abandonment grace passed from
-- that time with no holder. A rerun of the command that holds the request again clears that time, so the grace counts
-- only a span with no holder. A newer-line worker that finds MIGRATING to its own line with no holder finishes the
-- advance; a migration of the advance that the server refuses with a permanent error is recorded (migration_failed_*),
-- and a recorded failure stops every automatic try until a settle clears it.
--
-- Changes:
-- - horsies_release_line: the nullable columns holder_free_seen_at, migration_failed_at, migration_failed_version,
--   migration_failed_sqlstate and migration_failure, and the CHECK horsies_release_line_advance_records (added NOT
--   VALID; migration 1025 validates it): holder_free_seen_at only in ADVANCE_REQUESTED; the four failure columns all
--   set or all NULL, and set only in MIGRATING.
-- - horsies_release_line_records: new. The read of the two records; horsies_release_line_state keeps its
--   columns.
-- - horsies_request_line_advance: ADVANCE_REQUESTED from p_from_line to p_to_line also clears holder_free_seen_at (a
--   run of the command holds the request again).
-- - horsies_begin_line_migration, horsies_withdraw_line_advance: the state they leave clears holder_free_seen_at.
-- - horsies_settle_line_advance: the settle clears the failure record.
-- - horsies_withdraw_abandoned_line_advance: new. The worker's withdraw after the abandonment grace.
-- - horsies_record_line_migration_failure: new. The record of a refused advance migration.
--
-- Rules of the file, as migration 1000: objects in the current schema, no transaction control. The comment above each
-- function is its contract.
--
-- Locks: the five ADD COLUMN (nullable, no default) and ADD CONSTRAINT ... NOT VALID take ACCESS EXCLUSIVE on
-- horsies_release_line until the migration commits; none of them reads a row, so the lock is held for catalog work
-- only. Fence calls and liveness takes wait behind it for that time. The function replacements lock only their own
-- catalog rows. The migration writes no row.

ALTER TABLE horsies_release_line
    ADD COLUMN holder_free_seen_at timestamp with time zone,
    ADD COLUMN migration_failed_at timestamp with time zone,
    ADD COLUMN migration_failed_version bigint,
    ADD COLUMN migration_failed_sqlstate text,
    ADD COLUMN migration_failure text;

-- holder_free_seen_at: the first time a read of a worker found the advance request with no holder; NULL while no
-- such read happened since the request, or since a run of the command held it again. Set only in ADVANCE_REQUESTED.
-- migration_failed_*: the last advance migration that the server refused with a permanent error, in MIGRATING: when,
-- its version, its SQLSTATE (five characters) and the error text (1 to 1024 characters). All four or none.
ALTER TABLE horsies_release_line
    ADD CONSTRAINT horsies_release_line_advance_records CHECK (
        (holder_free_seen_at IS NULL OR state = 'ADVANCE_REQUESTED')
        AND num_nulls(migration_failed_at, migration_failed_version, migration_failed_sqlstate, migration_failure)
            IN (0, 4)
        AND (migration_failed_at IS NULL OR state = 'MIGRATING')
        AND (migration_failed_version IS NULL OR migration_failed_version >= 1000)
        AND (migration_failed_sqlstate IS NULL OR migration_failed_sqlstate ~ '^[0-9A-Z]{5}$')
        AND (migration_failure IS NULL OR char_length(migration_failure) BETWEEN 1 AND 1024)
    ) NOT VALID;

-- horsies_release_line_records: the abandonment record and the failure record of the stored release line.
--
-- Guarantee: one row: holder_free_seen_at and the four failure columns of horsies_release_line in the snapshot of
-- this statement (NULL when not recorded). horsies_release_line_state keeps its columns; a reader that needs these
-- records reads them here.
-- Locks: ACCESS SHARE on horsies_release_line (its SELECT) until the caller's transaction ends, as
--   horsies_release_line_stage.
-- Returns no row when the table holds no row: no line has settled.
CREATE FUNCTION horsies_release_line_records()
RETURNS TABLE(
    holder_free_seen_at timestamp with time zone,
    migration_failed_at timestamp with time zone,
    migration_failed_version bigint,
    migration_failed_sqlstate text,
    migration_failure text
)
    LANGUAGE sql STABLE
    AS $$
SELECT r.holder_free_seen_at, r.migration_failed_at, r.migration_failed_version, r.migration_failed_sqlstate,
    r.migration_failure
FROM horsies_release_line r
WHERE r.only_row
$$;

-- horsies_request_line_advance: request the advance from p_from_line to p_to_line.
--
-- Guarantee:
-- - SETTLED at p_from_line: writes ADVANCE_REQUESTED with target p_to_line, requested_at = statement_timestamp() and
--   requested_by; answers REQUESTED. The fence does not change: writers of p_from_line stay admitted.
-- - ADVANCE_REQUESTED from p_from_line to p_to_line: clears holder_free_seen_at (the caller holds the request again:
--   the abandonment grace counts again from the next read that finds no holder); writes nothing else; answers
--   ALREADY_REQUESTED.
-- - Any other state (another settled line, another target, MIGRATING), or no row (no line has settled): writes
--   nothing; answers NOT_SETTLED_AT_FROM.
-- - Every answer returns the stored state after the call: state, settled_line, target_line (all NULL when the table
--   holds no row).
-- Arguments: p_from_line and p_to_line 1..65535 with p_to_line > p_from_line; p_requested_by 1..512 characters (else
--   22023).
-- Locks: the line row (FOR UPDATE), until the transaction ends. It does not commit.
CREATE OR REPLACE FUNCTION horsies_request_line_advance(p_from_line integer, p_to_line integer, p_requested_by text)
RETURNS TABLE(outcome text, state text, settled_line integer, target_line integer)
    LANGUAGE plpgsql
    AS $$
#variable_conflict use_column
DECLARE
    v_line horsies_release_line;
BEGIN
    IF p_from_line IS NULL OR p_to_line IS NULL OR p_from_line < 1 OR p_to_line > 65535
        OR p_to_line <= p_from_line THEN
        RAISE EXCEPTION 'horsies_request_line_advance: the lines must be 1 to 65535 with the target above the source'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF p_requested_by IS NULL OR char_length(p_requested_by) NOT BETWEEN 1 AND 512 THEN
        RAISE EXCEPTION 'horsies_request_line_advance: the requester must be 1 to 512 characters'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    SELECT r.* INTO v_line FROM horsies_release_line r WHERE r.only_row FOR UPDATE;
    IF NOT FOUND THEN
        RETURN QUERY SELECT 'NOT_SETTLED_AT_FROM'::text, NULL::text, NULL::integer, NULL::integer;
        RETURN;
    END IF;
    IF v_line.state = 'SETTLED' AND v_line.settled_line = p_from_line THEN
        UPDATE horsies_release_line r
        SET state = 'ADVANCE_REQUESTED',
            target_line = p_to_line,
            requested_at = statement_timestamp(),
            requested_by = p_requested_by
        WHERE r.only_row;
        RETURN QUERY SELECT 'REQUESTED'::text, 'ADVANCE_REQUESTED'::text, p_from_line, p_to_line;
    ELSIF v_line.state = 'ADVANCE_REQUESTED' AND v_line.settled_line = p_from_line
        AND v_line.target_line = p_to_line THEN
        IF v_line.holder_free_seen_at IS NOT NULL THEN
            UPDATE horsies_release_line r SET holder_free_seen_at = NULL WHERE r.only_row;
        END IF;
        RETURN QUERY SELECT 'ALREADY_REQUESTED'::text, v_line.state, v_line.settled_line, v_line.target_line;
    ELSE
        RETURN QUERY SELECT 'NOT_SETTLED_AT_FROM'::text, v_line.state, v_line.settled_line, v_line.target_line;
    END IF;
END
$$;

-- horsies_begin_line_migration: start the advance migrations to p_to_line.
--
-- Guarantee:
-- - ADVANCE_REQUESTED to p_to_line, and no session of this database holds the liveness lock of a worker whose
--   recorded line is below p_to_line or not recorded: writes MIGRATING (migrating_at = statement_timestamp(),
--   holder_free_seen_at NULL) and replaces the body of horsies_release_line_fence_answer so that it admits no line: a
--   line up to the settled line answers LINE_ADVANCED, a higher line LINE_NOT_YET_ADVANCED. Answers MIGRATING. State
--   and body commit together.
-- - ADVANCE_REQUESTED to p_to_line, and such a worker holds its lock: answers WORKERS_LIVE; changes nothing. The
--   check runs after the ACCESS EXCLUSIVE lock below is granted, on a snapshot taken after it: a take
--   (horsies_take_worker_liveness) holds ACCESS SHARE on horsies_release_line until its transaction ends, so every
--   take that read the line before this lock has committed its row by then, and every later take waits for this
--   transaction and then reads MIGRATING. A drain read that ran before a take committed therefore cannot let the
--   migrations start while that worker holds its lock.
-- - ADVANCE_REQUESTED to another line: answers OTHER_TARGET; changes nothing.
-- - SETTLED, MIGRATING, or no row (no line has settled): answers NOT_REQUESTED; changes nothing.
-- Preconditions (else 25000, invalid_transaction_state; nothing changes):
-- - The transaction is READ COMMITTED, so the check above reads a snapshot taken after the lock.
-- - lock_timeout is not 0: the caller bounds its wait for the lock (the operator command sets lock_timeout to its
--   caller deadline, and runs the step again after a lock timeout, 55P03).
-- Arguments: p_to_line 1..65535 (else 22023).
-- Locks: ACCESS EXCLUSIVE on horsies_release_line first, until the transaction ends: it waits until every transaction
--   that called the fence or took a liveness lock ended, and later fence calls and takes wait for this transaction.
--   While it waits in the lock queue, every later fence call waits behind it: a producer write waits at most this
--   lock_timeout. It does not commit.
CREATE OR REPLACE FUNCTION horsies_begin_line_migration(p_to_line integer) RETURNS text
    LANGUAGE plpgsql
    AS $$
DECLARE
    v_line horsies_release_line;
BEGIN
    IF p_to_line IS NULL OR p_to_line < 1 OR p_to_line > 65535 THEN
        RAISE EXCEPTION 'horsies_begin_line_migration: the target line must be 1 to 65535'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'horsies_begin_line_migration: the transaction must be READ COMMITTED, it is %',
            current_setting('transaction_isolation')
            USING ERRCODE = 'invalid_transaction_state';
    END IF;
    IF current_setting('lock_timeout') = '0' THEN
        RAISE EXCEPTION 'horsies_begin_line_migration: lock_timeout is 0; set it to bound the wait for the lock'
            USING ERRCODE = 'invalid_transaction_state';
    END IF;
    LOCK TABLE horsies_release_line IN ACCESS EXCLUSIVE MODE;
    SELECT r.* INTO v_line FROM horsies_release_line r WHERE r.only_row;
    IF NOT FOUND THEN
        RETURN 'NOT_REQUESTED';
    END IF;
    IF v_line.state <> 'ADVANCE_REQUESTED' THEN
        RETURN 'NOT_REQUESTED';
    END IF;
    IF v_line.target_line <> p_to_line THEN
        RETURN 'OTHER_TARGET';
    END IF;
    IF EXISTS (
        WITH held AS MATERIALIZED (
            -- A bigint advisory key is (classid << 32) | objid, with objsubid 1.
            SELECT (l.classid::bigint << 32) | l.objid::bigint AS lock_key
            FROM pg_locks l
            WHERE l.locktype = 'advisory'
              AND l.objsubid = 1
              AND l.granted
              AND l.database = (SELECT d.oid FROM pg_database d WHERE d.datname = current_database())
        )
        SELECT 1
        FROM horsies_worker_liveness w
        WHERE (w.release_line IS NULL OR w.release_line < p_to_line)
          AND EXISTS (SELECT 1 FROM held h WHERE h.lock_key = horsies_worker_liveness_key(w.worker_id))
    ) THEN
        RETURN 'WORKERS_LIVE';
    END IF;
    UPDATE horsies_release_line r
    SET state = 'MIGRATING',
        migrating_at = statement_timestamp(),
        holder_free_seen_at = NULL
    WHERE r.only_row;
    EXECUTE format(
        $body$CREATE OR REPLACE FUNCTION horsies_release_line_fence_answer(p_line integer) RETURNS text
    LANGUAGE plpgsql VOLATILE
    AS $answer$
BEGIN
    IF p_line <= %s THEN
        RETURN 'LINE_ADVANCED';
    ELSE
        RETURN 'LINE_NOT_YET_ADVANCED';
    END IF;
END
$answer$
$body$,
        v_line.settled_line
    );
    RETURN 'MIGRATING';
END
$$;

-- horsies_settle_line_advance: settle the advance to p_to_line.
--
-- Guarantee:
-- - MIGRATING to p_to_line: writes SETTLED at p_to_line (settled_at = statement_timestamp(); target_line,
--   requested_at, requested_by, migrating_at and the failure record NULL) and replaces the body of
--   horsies_release_line_fence_answer so that it admits p_to_line (horsies_release_line_fence_admitting). Answers
--   SETTLED. The caller runs it in the transaction of the last advance migration, so the settled line, the fence and
--   the schema of the line commit together.
-- - MIGRATING to another line: answers OTHER_TARGET; changes nothing.
-- - SETTLED, ADVANCE_REQUESTED, or no row (no line has settled): answers NOT_MIGRATING; changes nothing.
-- Precondition (else 25000, invalid_transaction_state; nothing changes): lock_timeout is not 0, as
--   horsies_begin_line_migration.
-- Arguments: p_to_line 1..65535 (else 22023).
-- Locks: ACCESS EXCLUSIVE on horsies_release_line first, until the transaction ends (as horsies_begin_line_migration).
--   It does not commit.
CREATE OR REPLACE FUNCTION horsies_settle_line_advance(p_to_line integer) RETURNS text
    LANGUAGE plpgsql
    AS $$
DECLARE
    v_line horsies_release_line;
BEGIN
    IF p_to_line IS NULL OR p_to_line < 1 OR p_to_line > 65535 THEN
        RAISE EXCEPTION 'horsies_settle_line_advance: the target line must be 1 to 65535'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF current_setting('lock_timeout') = '0' THEN
        RAISE EXCEPTION 'horsies_settle_line_advance: lock_timeout is 0; set it to bound the wait for the lock'
            USING ERRCODE = 'invalid_transaction_state';
    END IF;
    LOCK TABLE horsies_release_line IN ACCESS EXCLUSIVE MODE;
    SELECT r.* INTO v_line FROM horsies_release_line r WHERE r.only_row;
    IF NOT FOUND THEN
        RETURN 'NOT_MIGRATING';
    END IF;
    IF v_line.state <> 'MIGRATING' THEN
        RETURN 'NOT_MIGRATING';
    END IF;
    IF v_line.target_line <> p_to_line THEN
        RETURN 'OTHER_TARGET';
    END IF;
    UPDATE horsies_release_line r
    SET state = 'SETTLED',
        settled_line = p_to_line,
        settled_at = statement_timestamp(),
        target_line = NULL,
        requested_at = NULL,
        requested_by = NULL,
        migrating_at = NULL,
        migration_failed_at = NULL,
        migration_failed_version = NULL,
        migration_failed_sqlstate = NULL,
        migration_failure = NULL
    WHERE r.only_row;
    PERFORM horsies_release_line_fence_admitting(p_to_line);
    RETURN 'SETTLED';
END
$$;

-- horsies_withdraw_line_advance: withdraw an abandoned advance request to p_expected_to_line at once (the operator
-- command: horsies upgrade --withdraw, and its withdraw of a request to another line).
--
-- Guarantee:
-- - ADVANCE_REQUESTED to p_expected_to_line, and no session of this database holds the advance holder lock: writes
--   SETTLED at the settled line (settled_at unchanged; target_line, requested_at, requested_by and
--   holder_free_seen_at NULL); answers WITHDRAWN. The fence does not change: the settled line stayed admitted.
-- - ADVANCE_REQUESTED to p_expected_to_line with a live holder: answers HOLDER_LIVE; changes nothing.
-- - MIGRATING: answers MIGRATION_STARTED; changes nothing (a migrating advance is never withdrawn).
-- - SETTLED, ADVANCE_REQUESTED to another line, or no row (no line has settled): answers NOT_REQUESTED; changes
--   nothing.
-- Arguments: p_expected_to_line 1..65535 (else 22023).
-- Locks: the line row (FOR UPDATE), until the transaction ends. It does not commit.
CREATE OR REPLACE FUNCTION horsies_withdraw_line_advance(p_expected_to_line integer) RETURNS text
    LANGUAGE plpgsql
    AS $$
DECLARE
    v_line horsies_release_line;
BEGIN
    IF p_expected_to_line IS NULL OR p_expected_to_line < 1 OR p_expected_to_line > 65535 THEN
        RAISE EXCEPTION 'horsies_withdraw_line_advance: the target line must be 1 to 65535'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    SELECT r.* INTO v_line FROM horsies_release_line r WHERE r.only_row FOR UPDATE;
    IF NOT FOUND THEN
        RETURN 'NOT_REQUESTED';
    END IF;
    IF v_line.state = 'MIGRATING' THEN
        RETURN 'MIGRATION_STARTED';
    END IF;
    IF v_line.state <> 'ADVANCE_REQUESTED' OR v_line.target_line <> p_expected_to_line THEN
        RETURN 'NOT_REQUESTED';
    END IF;
    IF EXISTS (
        -- A bigint advisory key is (classid << 32) | objid, with objsubid 1.
        SELECT 1
        FROM pg_locks l
        WHERE l.locktype = 'advisory'
          AND l.objsubid = 1
          AND l.granted
          AND l.database = (SELECT d.oid FROM pg_database d WHERE d.datname = current_database())
          AND ((l.classid::bigint << 32) | l.objid::bigint) = horsies_release_line_advance_key()
    ) THEN
        RETURN 'HOLDER_LIVE';
    END IF;
    UPDATE horsies_release_line r
    SET state = 'SETTLED',
        target_line = NULL,
        requested_at = NULL,
        requested_by = NULL,
        holder_free_seen_at = NULL
    WHERE r.only_row;
    RETURN 'WITHDRAWN';
END
$$;

-- horsies_withdraw_abandoned_line_advance: the withdraw of a worker of the older line: an advance request to
-- p_expected_to_line with no holder is withdrawn only after the abandonment grace p_grace_ms passed, counted from the
-- first read that found it with no holder (holder_free_seen_at), on the database clock.
--
-- Guarantee (each answer returns answer, holder_free_seen_at and judged_at = statement_timestamp(); the two times are
-- NULL for every answer but FIRST_SEEN_ABANDONED and WITHIN_GRACE):
-- - ADVANCE_REQUESTED to p_expected_to_line with a live holder: clears holder_free_seen_at; answers HOLDER_LIVE.
-- - ADVANCE_REQUESTED to p_expected_to_line, no holder, holder_free_seen_at NULL: writes holder_free_seen_at =
--   statement_timestamp(); answers FIRST_SEEN_ABANDONED.
-- - ADVANCE_REQUESTED to p_expected_to_line, no holder, statement_timestamp() before holder_free_seen_at + the grace:
--   writes nothing; answers WITHIN_GRACE.
-- - ADVANCE_REQUESTED to p_expected_to_line, no holder, the grace passed: writes SETTLED at the settled line
--   (settled_at unchanged; target_line, requested_at, requested_by and holder_free_seen_at NULL); answers WITHDRAWN.
--   The fence does not change: the settled line stayed admitted.
-- - MIGRATING: answers MIGRATION_STARTED; changes nothing.
-- - SETTLED, ADVANCE_REQUESTED to another line, or no row: answers NOT_REQUESTED; changes nothing.
-- Arguments: p_expected_to_line 1..65535; p_grace_ms 1..86400000 (one day, declared) (else 22023).
-- Locks: the line row (FOR UPDATE), until the transaction ends. It does not commit.
CREATE FUNCTION horsies_withdraw_abandoned_line_advance(p_expected_to_line integer, p_grace_ms bigint)
RETURNS TABLE(answer text, holder_free_seen_at timestamp with time zone, judged_at timestamp with time zone)
    LANGUAGE plpgsql
    AS $$
#variable_conflict use_column
DECLARE
    v_line horsies_release_line;
    v_now timestamp with time zone := statement_timestamp();
BEGIN
    IF p_expected_to_line IS NULL OR p_expected_to_line < 1 OR p_expected_to_line > 65535 THEN
        RAISE EXCEPTION 'horsies_withdraw_abandoned_line_advance: the target line must be 1 to 65535'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF p_grace_ms IS NULL OR p_grace_ms < 1 OR p_grace_ms > 86400000 THEN
        RAISE EXCEPTION 'horsies_withdraw_abandoned_line_advance: the grace must be 1 to 86400000 ms, got %',
            p_grace_ms
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    SELECT r.* INTO v_line FROM horsies_release_line r WHERE r.only_row FOR UPDATE;
    IF NOT FOUND THEN
        RETURN QUERY SELECT 'NOT_REQUESTED'::text, NULL::timestamptz, NULL::timestamptz;
        RETURN;
    END IF;
    IF v_line.state = 'MIGRATING' THEN
        RETURN QUERY SELECT 'MIGRATION_STARTED'::text, NULL::timestamptz, NULL::timestamptz;
        RETURN;
    END IF;
    IF v_line.state <> 'ADVANCE_REQUESTED' OR v_line.target_line <> p_expected_to_line THEN
        RETURN QUERY SELECT 'NOT_REQUESTED'::text, NULL::timestamptz, NULL::timestamptz;
        RETURN;
    END IF;
    IF EXISTS (
        -- A bigint advisory key is (classid << 32) | objid, with objsubid 1.
        SELECT 1
        FROM pg_locks l
        WHERE l.locktype = 'advisory'
          AND l.objsubid = 1
          AND l.granted
          AND l.database = (SELECT d.oid FROM pg_database d WHERE d.datname = current_database())
          AND ((l.classid::bigint << 32) | l.objid::bigint) = horsies_release_line_advance_key()
    ) THEN
        IF v_line.holder_free_seen_at IS NOT NULL THEN
            UPDATE horsies_release_line r SET holder_free_seen_at = NULL WHERE r.only_row;
        END IF;
        RETURN QUERY SELECT 'HOLDER_LIVE'::text, NULL::timestamptz, NULL::timestamptz;
        RETURN;
    END IF;
    IF v_line.holder_free_seen_at IS NULL THEN
        UPDATE horsies_release_line r SET holder_free_seen_at = v_now WHERE r.only_row;
        RETURN QUERY SELECT 'FIRST_SEEN_ABANDONED'::text, v_now, v_now;
        RETURN;
    END IF;
    IF v_now < v_line.holder_free_seen_at + p_grace_ms * interval '1 millisecond' THEN
        RETURN QUERY SELECT 'WITHIN_GRACE'::text, v_line.holder_free_seen_at, v_now;
        RETURN;
    END IF;
    UPDATE horsies_release_line r
    SET state = 'SETTLED',
        target_line = NULL,
        requested_at = NULL,
        requested_by = NULL,
        holder_free_seen_at = NULL
    WHERE r.only_row;
    RETURN QUERY SELECT 'WITHDRAWN'::text, NULL::timestamptz, NULL::timestamptz;
END
$$;

-- horsies_record_line_migration_failure: record that the server refused advance migration p_version of the advance
-- to p_to_line with the permanent SQLSTATE p_sqlstate and the text p_failure. A recorded failure stops the automatic
-- tries of the workers; horsies upgrade still tries, and its settle clears the record.
--
-- Guarantee:
-- - MIGRATING to p_to_line: writes the four failure columns (migration_failed_at = statement_timestamp(); an earlier
--   record is replaced); answers RECORDED.
-- - MIGRATING to another line: answers OTHER_TARGET; changes nothing.
-- - SETTLED, ADVANCE_REQUESTED, or no row: answers NOT_MIGRATING; changes nothing.
-- Arguments: p_to_line 1..65535; p_version >= 1000; p_sqlstate five characters of 0-9 and A-Z; p_failure 1..1024
--   characters (else 22023).
-- Locks: the line row (FOR UPDATE), until the transaction ends. It does not commit.
CREATE FUNCTION horsies_record_line_migration_failure(
    p_to_line integer,
    p_version bigint,
    p_sqlstate text,
    p_failure text
) RETURNS text
    LANGUAGE plpgsql
    AS $$
DECLARE
    v_line horsies_release_line;
BEGIN
    IF p_to_line IS NULL OR p_to_line < 1 OR p_to_line > 65535 THEN
        RAISE EXCEPTION 'horsies_record_line_migration_failure: the target line must be 1 to 65535'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF p_version IS NULL OR p_version < 1000 THEN
        RAISE EXCEPTION 'horsies_record_line_migration_failure: the version must be 1000 or more'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF p_sqlstate IS NULL OR p_sqlstate !~ '^[0-9A-Z]{5}$' THEN
        RAISE EXCEPTION 'horsies_record_line_migration_failure: the SQLSTATE must be five characters of 0-9 and A-Z'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF p_failure IS NULL OR char_length(p_failure) NOT BETWEEN 1 AND 1024 THEN
        RAISE EXCEPTION 'horsies_record_line_migration_failure: the failure text must be 1 to 1024 characters'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    SELECT r.* INTO v_line FROM horsies_release_line r WHERE r.only_row FOR UPDATE;
    IF NOT FOUND OR v_line.state <> 'MIGRATING' THEN
        RETURN 'NOT_MIGRATING';
    END IF;
    IF v_line.target_line <> p_to_line THEN
        RETURN 'OTHER_TARGET';
    END IF;
    UPDATE horsies_release_line r
    SET migration_failed_at = statement_timestamp(),
        migration_failed_version = p_version,
        migration_failed_sqlstate = p_sqlstate,
        migration_failure = p_failure
    WHERE r.only_row;
    RETURN 'RECORDED';
END
$$;
